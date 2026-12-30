#!/usr/bin/env python3
"""Rebuild a template's functions.metadata, Deploy.zip and SourceCode.zip.

A template folder (for example ``Templates/Python/ConnectorFunction/HelloFabric``)
ships ``function_app.py`` next to three derived artifacts:

* ``functions.metadata`` - one entry per ``@udf.function()`` /
  ``@udf.streaming_function()`` in ``function_app.py``, generated from the
  decorators and the signature.
* ``Deploy.zip`` and ``SourceCode.zip`` - the Functions project scaffold
  (``host.json``, ``requirements.txt``, ``.vscode/`` and so on) plus copies of
  ``function_app.py`` and ``fabric_lib/functions.metadata``.

The scaffold files only exist inside the archives, so each archive is its own
source of truth for them. This tool keeps every scaffold member and its order,
replaces ``function_app.py`` and ``functions.metadata`` with the current
sources, and writes every member with fixed attributes (timestamp, Unix mode,
deflate). Rerunning it on unchanged sources leaves every file untouched.

A template can also hold prebuilt packages, one ``Python-<version>/`` folder per
Python version, whose ``dependencies.zip`` and ``manifest.json`` come from
``tools/build_connector_layer.py``. For each, this tool writes
``Python-<version>/Deploy.zip``: the ``SourceCode.zip`` scaffold without
``requirements.txt`` (nothing installs it), the current ``function_app.py`` with
its checked-hash bytecode, ``functions.metadata`` and the layer. The bytecode is
compiled only when the running Python matches the folder; otherwise the
committed one is kept while it still matches ``function_app.py``. When it does
not, writing skips that ``Deploy.zip`` and ``--check`` reports it, so run the
tool again with that Python version.

Usage:
    python tools/repack.py [template_dir ...]          # regenerate in place
    python tools/repack.py --check [template_dir ...]  # fail if anything is stale

Without a template_dir, every folder under ``Templates/`` that holds a
``function_app.py``, a ``functions.metadata`` and an archive containing a
``functions.metadata`` is processed.

Limitations: metadata generation understands ``@udf.function()``,
``@udf.streaming_function()`` and ``@udf.generic_connection(argName=...,
audienceType=...)``, with parameters annotated by a plain type name. Any other
``@udf.*`` decorator or annotation stops the tool with an error rather than
guessing; extend ``_function_entry`` (and verify the output against a
Fabric-generated functions.metadata) before relying on it.
"""
from __future__ import annotations

import _imp
import argparse
import ast
import importlib.util
import io
import json
import posixpath
import py_compile
import re
import sys
import tempfile
import zipfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPT_FILE = "function_app.py"
METADATA_FILE = "functions.metadata"
METADATA_MEMBER = "fabric_lib/" + METADATA_FILE
REQUIREMENTS_FILE = "requirements.txt"
SCAFFOLD_ARCHIVE = "SourceCode.zip"
PREBUILT_ARCHIVE = "Deploy.zip"
LAYER_FOLDER = re.compile(r"Python-(\d+)\.(\d+)")
DEPENDENCIES_ZIP = "dependencies.zip"
MANIFEST_FILE = "manifest.json"
RUNTIME_SCRIPT = "/home/site/wwwroot/" + SCRIPT_FILE
# PEP 552 flags: hash-based, checked against the source on import, so a stale copy is recompiled, never run.
CHECKED_HASH_FLAGS = 0b11

# Every member is stamped with the timestamp the committed archives already use,
# so repacking never churns bytes just because the clock moved.
FIXED_DATE_TIME = (2026, 8, 21, 0, 0, 0)
UNIX_SYSTEM = 3
FILE_MODE = 0o100644
DIR_MODE = 0o040755
MSDOS_DIRECTORY = 0x10


class RepackError(Exception):
    pass


def _lf(data: bytes) -> bytes:
    # Windows checkouts with core.autocrlf hold CRLF copies of LF-committed files.
    return data.replace(b"\r\n", b"\n")


# --- functions.metadata ----------------------------------------------------


def _udf_instance_names(tree: ast.Module) -> set[str]:
    names = set()
    for node in tree.body:
        if not isinstance(node, (ast.Assign, ast.AnnAssign)) or not isinstance(node.value, ast.Call):
            continue
        func = node.value.func
        callee = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
        if callee != "UserDataFunctions":
            continue
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        names.update(t.id for t in targets if isinstance(t, ast.Name))
    return names or {"udf"}


def _udf_decorator(decorator: ast.expr, udf_names: set[str]) -> tuple[str, ast.Call | None] | None:
    target = decorator.func if isinstance(decorator, ast.Call) else decorator
    if (
        isinstance(target, ast.Attribute)
        and isinstance(target.value, ast.Name)
        and target.value.id in udf_names
    ):
        return target.attr, decorator if isinstance(decorator, ast.Call) else None
    return None


def _type_name(annotation: ast.expr | None, where: str) -> str:
    if isinstance(annotation, ast.Name):
        return annotation.id
    if isinstance(annotation, ast.Attribute):
        return annotation.attr
    if annotation is None:
        raise RepackError(f"{where}: missing type annotation")
    raise RepackError(f"{where}: unsupported annotation '{ast.unparse(annotation)}'")


def _call_kwargs(call: ast.Call | None, where: str) -> dict:
    if call is None:
        return {}
    if call.args:
        raise RepackError(f"{where}: positional decorator arguments are not supported")
    try:
        return {kw.arg: ast.literal_eval(kw.value) for kw in call.keywords}
    except (ValueError, TypeError) as exc:
        raise RepackError(f"{where}: decorator arguments must be literals ({exc})") from None


def _function_entry(node: ast.FunctionDef | ast.AsyncFunctionDef, udf_names: set[str], script: str) -> dict | None:
    decorators = [d for d in (_udf_decorator(d, udf_names) for d in node.decorator_list) if d]
    if not decorators:
        return None
    where = f"{script}:{node.lineno} {node.name}"

    kinds = [kind for kind, _ in decorators if kind in ("function", "streaming_function")]
    if len(kinds) != 1:
        raise RepackError(f"{where}: expected exactly one @udf.function()/@udf.streaming_function()")

    bindings = [{
        "name": "req",
        "direction": "In",
        "type": "httpTrigger",
        "methods": ["post"],
        "route": node.name,
        "authLevel": "Anonymous",
    }]
    connection_args = set()
    for kind, call in decorators:
        if kind in ("function", "streaming_function"):
            continue
        if kind != "generic_connection":
            raise RepackError(f"{where}: @udf.{kind} is not supported by tools/repack.py yet")
        kwargs = _call_kwargs(call, where)
        unknown = set(kwargs) - {"argName", "audienceType"}
        if "argName" not in kwargs or unknown:
            raise RepackError(f"{where}: @udf.generic_connection needs argName (and optionally audienceType) only")
        binding = {"name": kwargs["argName"], "direction": "In", "type": "FabricItem"}
        if "audienceType" in kwargs:
            binding["audienceType"] = kwargs["audienceType"]
        bindings.append(binding)
        connection_args.add(kwargs["argName"])

    args = node.args
    if args.vararg or args.kwarg:
        raise RepackError(f"{where}: *args/**kwargs are not supported")
    parameters = []
    seen = set()
    for arg in [*args.posonlyargs, *args.args, *args.kwonlyargs]:
        seen.add(arg.arg)
        if arg.arg in connection_args:
            continue
        parameters.append({"name": arg.arg, "dataType": _type_name(arg.annotation, f"{where}({arg.arg})")})
    missing = connection_args - seen
    if missing:
        raise RepackError(f"{where}: connection argName not in signature: {', '.join(sorted(missing))}")

    return {
        "name": node.name,
        "scriptFile": script,
        "bindings": bindings,
        "fabricProperties": {
            "fabricFunctionReturnType": _type_name(node.returns, f"{where} return"),
            "fabricFunctionParameters": parameters,
        },
    }


def generate_metadata(source: bytes, existing: bytes | None, script: str = SCRIPT_FILE) -> bytes:
    """Build functions.metadata; existing entries keep their order, new ones follow in source order."""
    try:
        tree = ast.parse(source.decode("utf-8-sig"), filename=script)
    except SyntaxError as exc:
        raise RepackError(f"{script}: cannot parse ({exc})") from None
    udf_names = _udf_instance_names(tree)
    entries = {}
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            entry = _function_entry(node, udf_names, script)
            if entry is None:
                continue
            if entry["name"] in entries:
                raise RepackError(f"{script}: '{entry['name']}' is declared more than once")
            entries[entry["name"]] = entry

    order = []
    if existing:
        try:
            order = [e.get("name") for e in json.loads(existing.decode("utf-8-sig")) if isinstance(e, dict)]
        except (ValueError, TypeError):
            order = []
    names = [n for n in order if n in entries]
    names += [n for n in entries if n not in names]
    return (json.dumps([entries[n] for n in names]) + "\n").encode("utf-8")


# --- archives ----------------------------------------------------------------


def _canonical_info(name: str) -> zipfile.ZipInfo:
    info = zipfile.ZipInfo(name, date_time=FIXED_DATE_TIME)
    info.create_system = UNIX_SYSTEM
    if name.endswith("/"):
        info.compress_type = zipfile.ZIP_STORED
        info.external_attr = (DIR_MODE << 16) | MSDOS_DIRECTORY
    else:
        info.compress_type = zipfile.ZIP_DEFLATED
        info.external_attr = FILE_MODE << 16
    return info


def rebuild_zip(original: bytes, script: bytes, metadata: bytes) -> bytes:
    """Keep the scaffold members and their order; swap in the generated sources."""
    with zipfile.ZipFile(io.BytesIO(original)) as zf:
        members = [(i.filename, zf.read(i)) for i in zf.infolist()]
    replaced = set()
    rebuilt = []
    for name, content in members:
        if name == SCRIPT_FILE:
            content = script
            replaced.add(SCRIPT_FILE)
        elif posixpath.basename(name) == METADATA_FILE:
            content = metadata
            replaced.add(METADATA_FILE)
        rebuilt.append((name, content))
    if METADATA_FILE not in replaced:
        rebuilt.append((METADATA_MEMBER, metadata))
    if SCRIPT_FILE not in replaced:
        rebuilt.append((SCRIPT_FILE, script))

    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as zf:
        for name, content in rebuilt:
            zf.writestr(_canonical_info(name), content)
    return out.getvalue()


def _zip_signature(data: bytes) -> list[tuple]:
    """Everything that matters about an archive except deflate stream bytes (zlib builds differ)."""
    with zipfile.ZipFile(io.BytesIO(data)) as zf:
        return [
            (i.filename, zf.read(i), i.date_time, i.create_system, i.external_attr, i.compress_type)
            for i in zf.infolist()
        ]


# --- prebuilt packages ------------------------------------------------------------


class NeedsPython(Exception):
    """The function_app.py bytecode of a prebuilt package can only be compiled by another Python version."""


def _bytecode_name(version: tuple[int, int]) -> str:
    return f"__pycache__/{posixpath.splitext(SCRIPT_FILE)[0]}.cpython-{version[0]}{version[1]}.pyc"


def _bytecode_matches(pyc: bytes, source: bytes, magic: bytes) -> bool:
    if len(pyc) < 16 or pyc[:4] != magic or int.from_bytes(pyc[4:8], "little") != CHECKED_HASH_FLAGS:
        return False
    # The source hash is keyed by the magic number, so any Python version can check another's bytecode.
    return pyc[8:16] == _imp.source_hash(int.from_bytes(magic, "little"), source)


def _compile_bytecode(source: bytes) -> bytes:
    with tempfile.TemporaryDirectory() as tmp:
        script = Path(tmp) / SCRIPT_FILE
        script.write_bytes(source)
        compiled = Path(tmp) / "compiled.pyc"
        py_compile.compile(
            str(script), cfile=str(compiled), dfile=RUNTIME_SCRIPT, doraise=True,
            invalidation_mode=py_compile.PycInvalidationMode.CHECKED_HASH,
        )
        return compiled.read_bytes()


def _function_app_bytecode(folder: Path, version: tuple[int, int], source: bytes, magic: bytes) -> bytes:
    """Keep the committed bytecode while it matches the source; compile only when this Python can."""
    name = _bytecode_name(version)
    committed = folder / PREBUILT_ARCHIVE
    if committed.is_file():
        try:
            with zipfile.ZipFile(committed) as zf:
                pyc = zf.read(name) if name in zf.namelist() else b""
        except zipfile.BadZipFile:
            pyc = b""
        if _bytecode_matches(pyc, source, magic):
            return pyc
    if sys.version_info[:2] == version and importlib.util.MAGIC_NUMBER == magic:
        return _compile_bytecode(source)
    raise NeedsPython(
        f"{SCRIPT_FILE} changed, so its bytecode needs Python {version[0]}.{version[1]}: "
        f"run `python{version[0]}.{version[1]} tools/repack.py`"
    )


def prebuilt_zip(scaffold: bytes, script: bytes, metadata: bytes, layer: bytes, bytecode: tuple[str, bytes]) -> bytes:
    """SourceCode.zip's scaffold without requirements.txt, the current sources, their bytecode and the layer."""
    with zipfile.ZipFile(io.BytesIO(scaffold)) as zf:
        members = [
            (i.filename, zf.read(i)) for i in zf.infolist()
            if not i.is_dir()
            and i.filename not in (REQUIREMENTS_FILE, SCRIPT_FILE)
            and posixpath.basename(i.filename) != METADATA_FILE
        ]
    members += [(SCRIPT_FILE, script), bytecode, (METADATA_MEMBER, metadata)]
    with zipfile.ZipFile(io.BytesIO(layer)) as zf:
        members += [(i.filename, zf.read(i)) for i in zf.infolist() if not i.is_dir()]
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as zf:
        for name, content in members:
            zf.writestr(_canonical_info(name), content)
    return out.getvalue()


def _layer_folders(template: Path) -> list[tuple[Path, tuple[int, int]]]:
    found = []
    for folder in sorted(template.iterdir()):
        match = LAYER_FOLDER.fullmatch(folder.name)
        if match and folder.is_dir() and (folder / DEPENDENCIES_ZIP).is_file():
            found.append((folder, (int(match.group(1)), int(match.group(2)))))
    return found


def build_prebuilt(template: Path, scaffold: bytes, script: bytes, metadata: bytes) -> tuple[dict, dict]:
    """Return ({path: expected bytes}, {path: why it cannot be built here}) for the Python-<version> folders."""
    outputs, pending = {}, {}
    for folder, version in _layer_folders(template):
        target = folder / PREBUILT_ARCHIVE
        try:
            magic = bytes.fromhex(json.loads((folder / MANIFEST_FILE).read_text(encoding="utf-8"))["bytecodeMagic"])
        except (OSError, ValueError, KeyError) as exc:
            raise RepackError(f"{folder}: {MANIFEST_FILE} has no bytecodeMagic ({exc}); rebuild the layer") from None
        try:
            bytecode = _function_app_bytecode(folder, version, script, magic)
        except NeedsPython as exc:
            pending[target] = str(exc)
            continue
        layer = (folder / DEPENDENCIES_ZIP).read_bytes()
        outputs[target] = prebuilt_zip(scaffold, script, metadata, layer, (_bytecode_name(version), bytecode))
    return outputs, pending


def _zip_diff(old: bytes, new: bytes) -> list[str]:
    old_sig = {s[0]: s for s in _zip_signature(old)}
    new_sig = {s[0]: s for s in _zip_signature(new)}
    lines = [f"added {n}" for n in new_sig if n not in old_sig]
    lines += [f"removed {n}" for n in old_sig if n not in new_sig]
    for name in new_sig.keys() & old_sig.keys():
        if old_sig[name][1] != new_sig[name][1]:
            lines.append(f"content changed: {name}")
        elif old_sig[name] != new_sig[name]:
            lines.append(f"attributes changed (timestamp/mode/compression): {name}")
    if not lines and list(old_sig) != list(new_sig):
        lines.append("member order changed")
    return sorted(lines)


def _metadata_diff(old: bytes | None, new: bytes) -> list[str]:
    if old is None:
        return ["missing"]
    try:
        old_entries = {e["name"]: e for e in json.loads(old.decode("utf-8-sig"))}
    except (ValueError, KeyError, TypeError):
        return ["committed file is not valid functions.metadata JSON"]
    new_entries = {e["name"]: e for e in json.loads(new)}
    lines = [f"missing function {n}" for n in new_entries if n not in old_entries]
    lines += [f"stale function {n}" for n in old_entries if n not in new_entries]
    lines += [f"entry differs: {n}" for n in new_entries if n in old_entries and old_entries[n] != new_entries[n]]
    return lines or ["formatting/order differs"]


# --- driver ------------------------------------------------------------------


def _archives(template: Path) -> list[Path]:
    found = []
    for path in sorted(template.glob("*.zip")):
        try:
            with zipfile.ZipFile(path) as zf:
                if any(posixpath.basename(n) == METADATA_FILE for n in zf.namelist()):
                    found.append(path)
        except zipfile.BadZipFile:
            raise RepackError(f"{path}: not a valid zip archive") from None
    return found


def discover_templates() -> list[Path]:
    return sorted(
        p.parent
        for p in (REPO_ROOT / "Templates").rglob(SCRIPT_FILE)
        if (p.parent / METADATA_FILE).is_file() and _archives(p.parent)
    )


def build(template: Path) -> tuple[dict[Path, bytes], dict[Path, str]]:
    """Return ({path: expected bytes}, {path: why it cannot be built here}) for every derived artifact."""
    script = template / SCRIPT_FILE
    if not script.is_file():
        raise RepackError(f"{template}: no {SCRIPT_FILE}")
    source = _lf(script.read_bytes())
    metadata_path = template / METADATA_FILE
    existing = metadata_path.read_bytes() if metadata_path.is_file() else None
    metadata = generate_metadata(source, existing)

    archives = _archives(template)
    if not archives:
        raise RepackError(f"{template}: no archive containing {METADATA_FILE}")
    outputs = {metadata_path: metadata}
    for archive in archives:
        outputs[archive] = rebuild_zip(archive.read_bytes(), source, metadata)
    pending = {}
    if _layer_folders(template):
        scaffold = outputs.get(template / SCAFFOLD_ARCHIVE)
        if scaffold is None:
            raise RepackError(f"{template}: prebuilt packages need {SCAFFOLD_ARCHIVE} for their scaffold")
        prebuilt, pending = build_prebuilt(template, scaffold, source, metadata)
        outputs.update(prebuilt)
    return outputs, pending


def _stale(path: Path, expected: bytes) -> list[str]:
    current = path.read_bytes() if path.is_file() else None
    if path.suffix == ".zip":
        return _zip_diff(current, expected) if current is not None else ["missing"]
    if current is not None and _lf(current) == expected:
        return []
    return _metadata_diff(current, expected)


def _display(path: Path) -> str:
    try:
        return path.relative_to(REPO_ROOT).as_posix()
    except ValueError:
        return str(path)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Rebuild functions.metadata, Deploy.zip and SourceCode.zip from source.")
    parser.add_argument("templates", nargs="*", type=Path, help="template folder(s); default: discover under Templates/")
    parser.add_argument("--check", action="store_true", help="do not write; exit 1 if any artifact is stale")
    args = parser.parse_args(argv)

    templates = [t.resolve() for t in args.templates] or discover_templates()
    if not templates:
        print("No templates with packaged artifacts found.")
        return 0

    stale, pending = {}, {}
    try:
        for template in templates:
            outputs, unbuildable = build(template)
            pending.update(unbuildable)
            for path, expected in outputs.items():
                problems = _stale(path, expected)
                if not problems:
                    continue
                stale[path] = problems
                if not args.check:
                    path.write_bytes(expected)
    except RepackError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    if args.check:
        if stale or pending:
            print("Packaged artifacts are out of date with their sources:")
            for path, problems in stale.items():
                print(f"  {_display(path)}")
                for p in problems:
                    print(f"    - {p}")
            for path, reason in pending.items():
                print(f"  {_display(path)}")
                print(f"    - {reason}")
            if pending:
                print("\nFix: run the commands above, then `python tools/repack.py`, and commit the result.")
            else:
                print("\nFix: run `python tools/repack.py` and commit the result.")
            return 1
        print(f"Checked {len(templates)} template(s); packaged artifacts are up to date.")
        return 0

    for path, problems in stale.items():
        print(f"updated {_display(path)} ({'; '.join(problems)})")
    for path, reason in pending.items():
        print(f"skipped {_display(path)}: {reason}", file=sys.stderr)
    if not stale and not pending:
        print("All packaged artifacts already up to date.")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
