#!/usr/bin/env python3
"""Build and check the prebuilt dependency layers of the ConnectorFunction template.

The ConnectorFunction template can deploy without remote build. For every
Python version it supports, ``<template>/Python-<version>/`` holds:

* ``dependencies.zip`` - ``.python_packages/lib/site-packages``: the template's
  requirements installed for that Python version, with the connector SDK wheel
  from ``<template>/wheels/`` in place of the full SDK, then trimmed (see
  ``build``).
* ``manifest.json`` - the inputs the layer was built from, what was installed
  and the hash of ``dependencies.zip``.
* ``Deploy.zip`` - written by ``tools/repack.py``: the template plus the layer.

A folder is the opt-in for a Python version. To add one, commit
``Python-<version>/manifest.json`` containing ``{}``; the ``Build connector
packages`` workflow builds the rest. Delete the folder to drop the version.

Usage:
    python tools/build_connector_layer.py check [--python-version X.Y]
        Any OS and Python. Exit 1 if a layer no longer matches its inputs: the
        requirements in SourceCode.zip, _ACN_CONNECTORS in function_app.py or
        the connector wheel.
    python3.X tools/build_connector_layer.py build --python-version X.Y
        Linux x86_64 with Python X.Y, for example in
        mcr.microsoft.com/azure-functions/python:4-pythonX.Y. Rebuild the layer.
    python3.X tools/build_connector_layer.py verify --python-version X.Y
        Linux x86_64 with Python X.Y. Import function_app.py against the layer
        and compare the indexed functions with functions.metadata.
    python tools/build_connector_layer.py requirement <name>
        Print the template's requirement line for <name>.
"""
from __future__ import annotations

import argparse
import ast
import base64
import csv
import hashlib
import importlib.util
import io
import json
import os
import platform
import py_compile
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
TEMPLATE = REPO_ROOT / "Templates" / "Python" / "ConnectorFunction" / "HelloFabric"
LAYER_FOLDER_PREFIX = "Python-"
DEPENDENCIES_ZIP = "dependencies.zip"
MANIFEST_FILE = "manifest.json"
WHEELS_FOLDER = "wheels"
SITE_PACKAGES = ".python_packages/lib/site-packages"
RUNTIME_ROOT = "/home/site/wwwroot"
FULL_SDK = "fabric-user-data-functions"
CONNECTOR_WHEEL_GLOB = "fabric_user_data_functions_connector-*.whl"
SCAFFOLD_ARCHIVE = "SourceCode.zip"
SCRIPT_FILE = "function_app.py"
METADATA_FILE = "functions.metadata"
REQUIREMENTS_FILE = "requirements.txt"
# Raise when a change to this script changes what it writes, so check() asks for a rebuild.
BUILDER_VERSION = 1
# The template gets its ACN token from the Functions managed identity endpoint, so
# the Azure Identity stack must not be pulled in by any requirement.
FORBIDDEN_DISTRIBUTIONS = frozenset({"azure-identity", "msal", "msal-extensions", "cryptography", "cffi", "pycparser"})
# These ship source next to their bytecode so stack traces through them stay readable.
KEEP_SOURCE = ("fabric/", "azure/connectors/", "anyio/")
ACN_PACKAGE = Path("azure") / "connectors"
ACN_REGISTRY = "_client_registry.py"
ACN_STUB = "__init__.pyi"
# Same member attributes as tools/repack.py.
FIXED_DATE_TIME = (2026, 8, 21, 0, 0, 0)
UNIX_SYSTEM = 3
FILE_MODE = 0o100644
UNCHECKED_HASH = py_compile.PycInvalidationMode.UNCHECKED_HASH
NATIVE_LIBRARY = re.compile(r"\.so(\.\d+)*$")
ELF_MAGIC = b"\x7fELF"


class BuildError(Exception):
    pass


def fail_unless(condition, message):
    if not condition:
        raise BuildError(message)


def log(message):
    sys.stderr.write(message + "\n")


def canonical_name(name):
    return re.sub(r"[-_.]+", "-", name).lower()


def requirement_name(line):
    match = re.match(r"\s*([A-Za-z0-9][A-Za-z0-9._-]*)", line)
    return canonical_name(match.group(1)) if match else None


def connector_requirements(requirements, wheel):
    """Replace the full SDK requirement with the connector wheel, keeping every other line."""
    lines, replaced = [], 0
    for line in requirements.splitlines():
        if requirement_name(line) == FULL_SDK:
            lines.append(wheel.as_posix())
            replaced += 1
        else:
            lines.append(line)
    fail_unless(replaced == 1, f"{REQUIREMENTS_FILE} must request {FULL_SDK} exactly once, found {replaced}")
    return "\n".join(lines) + "\n"


def assigned_literal(tree, name):
    for node in tree.body:
        targets = []
        if isinstance(node, ast.Assign):
            targets = node.targets
        elif isinstance(node, ast.AnnAssign):
            targets = [node.target]
        if any(isinstance(target, ast.Name) and target.id == name for target in targets):
            return node, ast.literal_eval(node.value)
    raise BuildError(f"{name} is not assigned a literal at module level")


# --- template inputs -----------------------------------------------------------


def layer_folders(template, version=None):
    folders = sorted(p for p in template.glob(f"{LAYER_FOLDER_PREFIX}*") if p.is_dir())
    if version is not None:
        folders = [p for p in folders if p.name == f"{LAYER_FOLDER_PREFIX}{version}"]
    return folders


def parse_version(text):
    match = re.fullmatch(r"(\d+)\.(\d+)", text)
    fail_unless(match is not None, f"expected a Python version like 3.11, got {text!r}")
    return int(match.group(1)), int(match.group(2))


def connector_wheel(template):
    wheels = sorted((template / WHEELS_FOLDER).glob(CONNECTOR_WHEEL_GLOB))
    fail_unless(
        len(wheels) == 1,
        f"expected exactly one {CONNECTOR_WHEEL_GLOB} in {WHEELS_FOLDER}/, found {[w.name for w in wheels]}",
    )
    return wheels[0]


def template_requirements(template):
    with zipfile.ZipFile(template / SCAFFOLD_ARCHIVE) as archive:
        fail_unless(REQUIREMENTS_FILE in archive.namelist(), f"{SCAFFOLD_ARCHIVE} has no {REQUIREMENTS_FILE}")
        return archive.read(REQUIREMENTS_FILE).decode("utf-8")


def significant_lines(requirements):
    return [line.strip() for line in requirements.splitlines() if line.strip() and not line.lstrip().startswith("#")]


def function_app_source(template):
    # Windows checkouts with core.autocrlf hold CRLF copies of LF-committed files.
    return (template / SCRIPT_FILE).read_bytes().replace(b"\r\n", b"\n")


def acn_connectors(function_app):
    _, selected = assigned_literal(ast.parse(function_app), "_ACN_CONNECTORS")
    return {slug: list(target) for slug, target in sorted(selected.items())}


def template_inputs(template):
    """Everything the layer's contents depend on, in the form manifest.json records it."""
    wheel = connector_wheel(template)
    return {
        "builderVersion": BUILDER_VERSION,
        "connectorWheel": {"name": wheel.name, "sha256": hashlib.sha256(wheel.read_bytes()).hexdigest()},
        "requirements": significant_lines(template_requirements(template)),
        "acnConnectors": acn_connectors(function_app_source(template)),
    }


def read_manifest(folder):
    path = folder / MANIFEST_FILE
    if not path.is_file():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def stale_reasons(folder, inputs):
    """Why the layer in ``folder`` has to be rebuilt; empty when it is current."""
    manifest = read_manifest(folder)
    recorded = manifest.get("inputs")
    if not recorded:
        return ["not built yet"]
    reasons = []
    labels = {
        "builderVersion": "tools/build_connector_layer.py changed its output (BUILDER_VERSION)",
        "connectorWheel": f"the connector wheel in {WHEELS_FOLDER}/ changed",
        "requirements": f"the requirements in {SCAFFOLD_ARCHIVE} changed",
        "acnConnectors": f"_ACN_CONNECTORS in {SCRIPT_FILE} changed",
    }
    for key, label in labels.items():
        if recorded.get(key) != inputs[key]:
            reasons.append(label)
    layer = folder / DEPENDENCIES_ZIP
    if not layer.is_file():
        reasons.append(f"{DEPENDENCIES_ZIP} is missing")
    elif hashlib.sha256(layer.read_bytes()).hexdigest() != manifest.get("dependenciesZip", {}).get("sha256"):
        reasons.append(f"{DEPENDENCIES_ZIP} does not match {MANIFEST_FILE}")
    return reasons


# --- building the layer ------------------------------------------------------------


def trim_acn_clients(site, function_app):
    """Delete the azure-connectors clients that the template's _ACN_CONNECTORS does not list."""
    package = site / ACN_PACKAGE
    _, selected = assigned_literal(ast.parse(function_app), "_ACN_CONNECTORS")
    registry_path = package / ACN_REGISTRY
    registry_source = registry_path.read_text(encoding="utf-8")
    registry_node, registry = assigned_literal(ast.parse(registry_source), "CLIENT_REGISTRY")
    keep = {}
    for module, client in selected.values():
        short = module.removeprefix("azure.connectors.")
        fail_unless(registry.get(client) == short, f"azure-connectors does not register {client} in {short}")
        tree = ast.parse((package / f"{short}.py").read_text(encoding="utf-8"))
        fail_unless(
            any(isinstance(node, ast.ClassDef) and node.name == client for node in tree.body),
            f"{client} is not defined in {short}",
        )
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and (node.module or "").startswith("azure.connectors."):
                fail_unless(node.module.startswith("azure.connectors.sdk"), f"{short} imports another client")
        keep[client] = short
    unused = sorted(set(registry.values()) - set(keep.values()))
    for module in unused:
        (package / f"{module}.py").unlink()

    lines = registry_source.splitlines(keepends=True)
    registry_literal = json.dumps(dict(sorted(keep.items())), indent=4)
    parts = [
        *lines[:registry_node.lineno - 1],
        f"CLIENT_REGISTRY: Final[dict[str, str]] = {registry_literal}\n",
        *lines[registry_node.end_lineno:],
    ]
    registry_path.write_text("".join(parts), encoding="utf-8")
    stub_path = package / ACN_STUB
    stub_source = stub_path.read_text(encoding="utf-8")
    dropped = set()
    for node in ast.parse(stub_source).body:
        if isinstance(node, ast.ImportFrom) and node.level == 1 and node.module in unused:
            dropped.update(range(node.lineno - 1, node.end_lineno))
    stub_lines = stub_source.splitlines(keepends=True)
    stub_path.write_text("".join(line for index, line in enumerate(stub_lines) if index not in dropped), encoding="utf-8")
    ast.parse(registry_path.read_text(encoding="utf-8"))
    ast.parse(stub_path.read_text(encoding="utf-8"))
    return {"kept": sorted(keep.values()), "removed": unused}


def is_native_library(path):
    if not path.is_file() or not NATIVE_LIBRARY.search(path.name):
        return False
    with path.open("rb") as stream:
        return stream.read(4) == ELF_MAGIC


def strip_native(site, mode):
    """Remove debug sections from native libraries; they are never used at runtime."""
    libraries = sorted(path for path in site.rglob("*") if is_native_library(path))
    result = {"mode": mode, "libraries": len(libraries), "stripped": 0, "savedBytes": 0}
    if mode == "off" or not libraries:
        return result
    tool = shutil.which("strip")
    if tool is None:
        fail_unless(mode == "auto", "strip was requested but is not installed")
        log("strip is not installed; native libraries keep their debug sections")
        result["skipped"] = "strip is not installed"
        return result
    before = sum(path.stat().st_size for path in libraries)
    subprocess.run([tool, "--strip-debug", *map(str, libraries)], check=True)
    for path in libraries:
        fail_unless(is_native_library(path), f"strip damaged {path}")
    result["stripped"] = len(libraries)
    result["savedBytes"] = before - sum(path.stat().st_size for path in libraries)
    return result


def compile_bytecode(site):
    """Compile every module with unchecked-hash bytecode and drop third-party sources."""
    kept, converted, failed = 0, 0, []
    for path in sorted(site.rglob("*.py")):
        relative = path.relative_to(site).as_posix()
        runtime_path = f"{RUNTIME_ROOT}/{SITE_PACKAGES}/{relative}"
        if relative.startswith(KEEP_SOURCE):
            py_compile.compile(
                str(path), cfile=importlib.util.cache_from_source(str(path)), dfile=runtime_path,
                doraise=True, invalidation_mode=UNCHECKED_HASH,
            )
            kept += 1
            continue
        try:
            py_compile.compile(
                str(path), cfile=str(path.with_suffix(".pyc")), dfile=runtime_path,
                doraise=True, invalidation_mode=UNCHECKED_HASH,
            )
        except py_compile.PyCompileError:
            failed.append(relative)
            continue
        path.unlink()
        converted += 1
    return {"sourceKept": kept, "sourceRemoved": converted, "notCompiled": failed}


def record_hash(data):
    encoded = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=")
    return f"sha256={encoded.decode()}"


def rewrite_records(site):
    """Point each distribution's RECORD at the files that now exist, with fresh hashes."""
    for record in site.glob("*.dist-info/RECORD"):
        out = io.StringIO(newline="")
        writer = csv.writer(out, lineterminator="\n")
        for row in csv.reader(io.StringIO(record.read_text(encoding="utf-8"))):
            name = row[0]
            target = Path(os.path.normpath(site / name))
            if target == record:
                writer.writerow([name, "", ""])
                continue
            compiled = target.with_suffix(".pyc")
            if not target.exists() and target.suffix == ".py" and compiled.exists():
                target, name = compiled, name[:-3] + ".pyc"
            if target.exists():
                data = target.read_bytes()
                writer.writerow([name, record_hash(data), str(len(data))])
        record.write_text(out.getvalue(), encoding="utf-8")


def installed_distributions(site):
    versions = {}
    for metadata in site.glob("*.dist-info/METADATA"):
        fields = {}
        for line in metadata.read_text(encoding="utf-8").splitlines():
            if not line:
                break
            key, _, value = line.partition(": ")
            fields.setdefault(key, value)
        versions[canonical_name(fields["Name"])] = fields["Version"]
    return dict(sorted(versions.items()))


def verify_layer(site, version):
    magic = importlib.util.MAGIC_NUMBER
    tag = f"cpython-{version[0]}{version[1]}"
    for path in site.rglob("*"):
        relative = path.relative_to(site).as_posix()
        if path.suffix == ".pyc":
            header = path.read_bytes()[:8]
            fail_unless(header[:4] == magic, f"bytecode for another Python version: {relative}")
            fail_unless(int.from_bytes(header[4:8], "little") == 1, f"bytecode is not unchecked-hash: {relative}")
        mismatched = re.search(r"cpython-(\d+)", relative)
        if mismatched:
            fail_unless(mismatched.group(0) == tag, f"built for another Python version: {relative}")
    for record in site.glob("*.dist-info/RECORD"):
        for name, digest, size in csv.reader(io.StringIO(record.read_text(encoding="utf-8"))):
            if digest:
                data = Path(os.path.normpath(site / name)).read_bytes()
                fail_unless(digest == record_hash(data) and size == str(len(data)), f"RECORD mismatch: {name}")


def check_indexing(site, function_app, metadata):
    """Import function_app.py against the layer and compare the indexed functions to functions.metadata."""
    expected = sorted(entry["name"] for entry in json.loads(metadata))
    script = (
        "import json, function_app; "
        "print(json.dumps(sorted(f.get_function_name() for f in function_app.udf.get_functions())))"
    )
    with tempfile.TemporaryDirectory(prefix="connector-app-") as directory:
        app_dir = Path(directory)
        (app_dir / SCRIPT_FILE).write_bytes(function_app)
        environment = {
            **os.environ, "PYTHONPATH": os.pathsep.join([str(site), str(app_dir)]), "PYTHONDONTWRITEBYTECODE": "1",
        }
        # -S leaves out the interpreter's own site-packages, so only the layer can satisfy imports.
        result = subprocess.run(
            [sys.executable, "-S", "-c", script], cwd=app_dir, env=environment, capture_output=True, text=True,
            check=False,
        )
    fail_unless(result.returncode == 0, f"{SCRIPT_FILE} does not import against the layer:\n{result.stderr}")
    indexed = json.loads(result.stdout.strip().splitlines()[-1])
    fail_unless(indexed == expected, f"indexed {indexed}, {METADATA_FILE} lists {expected}")
    return indexed


def canonical_info(name):
    info = zipfile.ZipInfo(name, date_time=FIXED_DATE_TIME)
    info.create_system = UNIX_SYSTEM
    info.compress_type = zipfile.ZIP_DEFLATED
    info.external_attr = FILE_MODE << 16
    return info


def write_archive(path, members):
    """Write members with fixed attributes so identical inputs give identical bytes."""
    unpacked = 0
    with zipfile.ZipFile(path, "w") as archive:
        for name, data in members:
            archive.writestr(canonical_info(name), data)
            unpacked += len(data)
    with zipfile.ZipFile(path) as archive:
        fail_unless(archive.testzip() is None, f"{path.name} failed its CRC check")
        files = len(archive.infolist())
    data = path.read_bytes()
    return {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data), "files": files, "unpackedBytes": unpacked}


def install(site, requirements, pip_options):
    command = [
        sys.executable, "-m", "pip", "install", "--target", str(site), "--only-binary=:all:", "--no-compile",
        "--disable-pip-version-check", "--no-cache-dir", "--requirement", str(requirements), *pip_options,
    ]
    subprocess.run(command, check=True)
    installed = installed_distributions(site)
    fail_unless(FULL_SDK not in installed, f"{FULL_SDK} was installed next to the connector SDK")
    unexpected = sorted(FORBIDDEN_DISTRIBUTIONS & set(installed))
    fail_unless(not unexpected, f"The template's requirements pull in {unexpected}; it must not use azure-identity")
    return installed


def check_host(version):
    fail_unless(
        sys.version_info[:2] == version,
        f"Run with Python {version[0]}.{version[1]}, not {platform.python_version()}",
    )
    fail_unless(sys.platform == "linux", "Run on Linux; the layer holds Linux native libraries")
    fail_unless(platform.machine() == "x86_64", "Run on x86_64; the layer holds x86_64 native libraries")


def build(template, version_text, strip_mode="auto", pip_options=(), built_by=""):
    version = parse_version(version_text)
    check_host(version)
    inputs = template_inputs(template)
    wheel = connector_wheel(template)
    function_app = function_app_source(template)
    folder = template / f"{LAYER_FOLDER_PREFIX}{version_text}"
    folder.mkdir(exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="connector-layer-") as directory:
        work = Path(directory)
        site = work / "site-packages"
        requirements = work / REQUIREMENTS_FILE
        requirements.write_text(connector_requirements(template_requirements(template), wheel), encoding="utf-8")
        installed = install(site, requirements, list(pip_options))
        trimmed = trim_acn_clients(site, function_app)
        stripped = strip_native(site, strip_mode)
        compiled = compile_bytecode(site)
        rewrite_records(site)
        verify_layer(site, version)
        indexed = check_indexing(site, function_app, (template / METADATA_FILE).read_bytes())
        members = [
            (f"{SITE_PACKAGES}/{path.relative_to(site).as_posix()}", path.read_bytes())
            for path in sorted(site.rglob("*")) if path.is_file()
        ]
        dependencies = write_archive(folder / DEPENDENCIES_ZIP, members)

    manifest = {
        "python": platform.python_version(),
        "platform": f"{sys.platform}-{platform.machine()}",
        "bytecodeMagic": importlib.util.MAGIC_NUMBER.hex(),
        "builtBy": built_by,
        "inputs": inputs,
        "functions": indexed,
        "installed": installed,
        "acnClients": trimmed,
        "strip": stripped,
        "bytecode": compiled,
        "dependenciesZip": dependencies,
    }
    (folder / MANIFEST_FILE).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8", newline="\n")
    return manifest


def verify(template, version_text):
    version = parse_version(version_text)
    check_host(version)
    folder = template / f"{LAYER_FOLDER_PREFIX}{version_text}"
    with tempfile.TemporaryDirectory(prefix="connector-layer-") as directory:
        with zipfile.ZipFile(folder / DEPENDENCIES_ZIP) as archive:
            archive.extractall(directory)
        site = Path(directory) / SITE_PACKAGES
        verify_layer(site, version)
        return check_indexing(site, function_app_source(template), (template / METADATA_FILE).read_bytes())


# --- command line ------------------------------------------------------------------


def run_check(template, version):
    folders = layer_folders(template, version)
    if not folders:
        print("No Python-<version> folders; nothing to check.")
        return 0
    inputs = template_inputs(template)
    stale = {folder.name: stale_reasons(folder, inputs) for folder in folders}
    stale = {name: reasons for name, reasons in stale.items() if reasons}
    if not stale:
        print(f"Checked {', '.join(f.name for f in folders)}; the dependency layers match their inputs.")
        return 0
    print("Dependency layers that no longer match their inputs:")
    for name, reasons in stale.items():
        print(f"  {name}")
        for reason in reasons:
            print(f"    - {reason}")
    print(
        "\nFix: the 'Build connector packages' workflow rebuilds them on pull requests. To build one locally, run\n"
        "`python3.X tools/build_connector_layer.py build --python-version X.Y` on Linux x86_64 with Python X.Y,\n"
        "for example in mcr.microsoft.com/azure-functions/python:4-pythonX.Y, then `python tools/repack.py`."
    )
    return 1


def parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--template", type=Path, default=TEMPLATE, help="template folder (default: %(default)s)")
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser("check", help="exit 1 if a layer no longer matches its inputs")
    check.add_argument("--python-version", help="only this Python-<version> folder")
    build_parser = commands.add_parser("build", help="rebuild a layer")
    build_parser.add_argument("--python-version", required=True)
    build_parser.add_argument(
        "--strip", choices=("auto", "on", "off"), default="auto",
        help="strip debug sections from native libraries; auto skips when strip is not installed",
    )
    build_parser.add_argument(
        "--pip-option", action="append", default=[], dest="pip_options",
        help="extra pip install option, for example --pip-option=--index-url=<url>",
    )
    build_parser.add_argument("--built-by", default="", help="recorded in manifest.json, for example a workflow run URL")
    verify_parser = commands.add_parser("verify", help="import function_app.py against a layer")
    verify_parser.add_argument("--python-version", required=True)
    requirement = commands.add_parser("requirement", help="print the template's requirement line for a package")
    requirement.add_argument("name")
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    template = args.template.resolve()
    try:
        if args.command == "check":
            return run_check(template, args.python_version)
        if args.command == "requirement":
            wanted = canonical_name(args.name)
            lines = [line for line in significant_lines(template_requirements(template)) if requirement_name(line) == wanted]
            fail_unless(len(lines) == 1, f"{REQUIREMENTS_FILE} requests {args.name} {len(lines)} times")
            print(lines[0])
            return 0
        if args.command == "verify":
            indexed = verify(template, args.python_version)
            print(f"{SCRIPT_FILE} indexes {len(indexed)} functions against {LAYER_FOLDER_PREFIX}{args.python_version}.")
            return 0
        manifest = build(template, args.python_version, args.strip, args.pip_options, args.built_by)
    except BuildError as error:
        log(f"error: {error}")
        return 2
    summary = {
        "dependenciesZip": manifest["dependenciesZip"],
        "acnClientsKept": manifest["acnClients"]["kept"],
        "acnClientsRemoved": len(manifest["acnClients"]["removed"]),
        "strip": manifest["strip"],
        "functions": len(manifest["functions"]),
    }
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
