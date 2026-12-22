"""Run with python -B -m unittest discover -s tools -p "test_*.py"."""
import ast
import contextlib
import hashlib
import io
import json
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import build_connector_layer as layer  # noqa: E402

REGISTRY = '''from typing import Final

CLIENT_REGISTRY: Final[dict[str, str]] = {
    "OutlookClient": "outlook",
    "SqlClient": "sql",
    "TeamsClient": "teams",
}


def resolve(name):
    return CLIENT_REGISTRY[name]
'''

STUB = '''from .outlook import OutlookClient as OutlookClient
from .sql import (
    SqlClient as SqlClient,
)
from .teams import TeamsClient as TeamsClient
from .sdk import BaseClient as BaseClient
'''

FUNCTION_APP = '_ACN_CONNECTORS = {"teams": ("azure.connectors.teams", "TeamsClient")}\n'
REQUIREMENTS = "# generated\n\nfabric-user-data-functions ~= 1.0\naiohttp==3.14.1\nazure-connectors==1.1.0\n"


def quiet(function, *args):
    with contextlib.redirect_stdout(io.StringIO()):
        return function(*args)


def write_template(root, requirements=REQUIREMENTS, function_app=FUNCTION_APP, wheel=b"wheel"):
    with zipfile.ZipFile(root / layer.SCAFFOLD_ARCHIVE, "w") as archive:
        archive.writestr(layer.REQUIREMENTS_FILE, requirements)
    (root / layer.SCRIPT_FILE).write_text(function_app, encoding="utf-8")
    wheels = root / layer.WHEELS_FOLDER
    wheels.mkdir(exist_ok=True)
    for old in wheels.glob("*.whl"):
        old.unlink()
    (wheels / "fabric_user_data_functions_connector-1.0.0-py3-none-any.whl").write_bytes(wheel)


def write_layer(root, version="3.11"):
    """Record the template's current inputs as a built Python-<version> layer."""
    folder = root / f"{layer.LAYER_FOLDER_PREFIX}{version}"
    folder.mkdir(exist_ok=True)
    (folder / layer.DEPENDENCIES_ZIP).write_bytes(b"layer")
    manifest = {
        "inputs": layer.template_inputs(root),
        "dependenciesZip": {"sha256": hashlib.sha256(b"layer").hexdigest()},
    }
    (folder / layer.MANIFEST_FILE).write_text(json.dumps(manifest), encoding="utf-8")
    return folder


class ConnectorLayerTests(unittest.TestCase):
    def test_requirements_swap_only_the_full_sdk_for_the_connector_wheel(self):
        wheel = Path("/build/fabric_user_data_functions_connector-1.2.3-py3-none-any.whl")
        requirements = "# generated\n\nFabric_User_Data_Functions ~= 1.0\naiohttp==3.14.1\nazure-connectors==1.1.0\n"

        result = layer.connector_requirements(requirements, wheel)

        self.assertEqual(
            result.splitlines(),
            ["# generated", "", wheel.as_posix(), "aiohttp==3.14.1", "azure-connectors==1.1.0"],
        )
        with self.assertRaisesRegex(layer.BuildError, "exactly once"):
            layer.connector_requirements("aiohttp==3.14.1\n", wheel)

    def test_trim_keeps_only_the_clients_the_template_lists(self):
        with tempfile.TemporaryDirectory() as tmp:
            site = Path(tmp)
            package = site / "azure" / "connectors"
            package.mkdir(parents=True)
            (package / "_client_registry.py").write_text(REGISTRY, encoding="utf-8")
            (package / "__init__.pyi").write_text(STUB, encoding="utf-8")
            for module, client in (("outlook", "OutlookClient"), ("sql", "SqlClient"), ("teams", "TeamsClient")):
                (package / f"{module}.py").write_text(
                    f"from azure.connectors.sdk import BaseClient\n\n\nclass {client}(BaseClient):\n    pass\n",
                    encoding="utf-8",
                )

            result = layer.trim_acn_clients(site, FUNCTION_APP)

            self.assertEqual(result, {"kept": ["teams"], "removed": ["outlook", "sql"]})
            self.assertEqual(sorted(p.name for p in package.glob("*.py")), ["_client_registry.py", "teams.py"])
            registry = (package / "_client_registry.py").read_text(encoding="utf-8")
            _, clients = layer.assigned_literal(ast.parse(registry), "CLIENT_REGISTRY")
            self.assertEqual(clients, {"TeamsClient": "teams"})
            self.assertIn("def resolve(name):", registry)
            self.assertEqual(
                (package / "__init__.pyi").read_text(encoding="utf-8"),
                "from .teams import TeamsClient as TeamsClient\nfrom .sdk import BaseClient as BaseClient\n",
            )

    def test_trim_rejects_a_client_azure_connectors_does_not_register(self):
        with tempfile.TemporaryDirectory() as tmp:
            package = Path(tmp) / "azure" / "connectors"
            package.mkdir(parents=True)
            (package / "_client_registry.py").write_text(REGISTRY, encoding="utf-8")
            function_app = '_ACN_CONNECTORS = {"forms": ("azure.connectors.forms", "FormsClient")}\n'

            with self.assertRaisesRegex(layer.BuildError, "does not register FormsClient"):
                layer.trim_acn_clients(Path(tmp), function_app)

    def test_archives_are_reproducible_and_world_readable(self):
        members = [("b.txt", b"second"), (".python_packages/lib/site-packages/a.py", b"first")]
        with tempfile.TemporaryDirectory() as tmp:
            first = layer.write_archive(Path(tmp) / "first.zip", members)
            second = layer.write_archive(Path(tmp) / "second.zip", members)

            self.assertEqual(first, second)
            self.assertEqual((Path(tmp) / "first.zip").read_bytes(), (Path(tmp) / "second.zip").read_bytes())
            with zipfile.ZipFile(Path(tmp) / "first.zip") as archive:
                infos = archive.infolist()
        self.assertEqual([info.filename for info in infos], [name for name, _ in members])
        self.assertEqual({(i.external_attr >> 16, i.date_time) for i in infos}, {(0o100644, layer.FIXED_DATE_TIME)})

    def test_a_layer_is_stale_once_an_input_or_its_zip_changes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_template(root)
            folder = write_layer(root)
            self.assertEqual(layer.stale_reasons(folder, layer.template_inputs(root)), [])
            self.assertEqual(quiet(layer.run_check, root, None), 0)

            # Comments and blank lines in requirements.txt do not matter; a pin does.
            write_template(root, requirements="# other comment\n" + REQUIREMENTS)
            self.assertEqual(layer.stale_reasons(folder, layer.template_inputs(root)), [])
            write_template(root, requirements=REQUIREMENTS.replace("3.14.1", "3.14.5"))
            self.assertEqual(
                layer.stale_reasons(folder, layer.template_inputs(root)),
                [f"the requirements in {layer.SCAFFOLD_ARCHIVE} changed"],
            )

            write_template(root, wheel=b"other wheel")
            self.assertIn(
                f"the connector wheel in {layer.WHEELS_FOLDER}/ changed",
                layer.stale_reasons(folder, layer.template_inputs(root)),
            )

            write_template(root, function_app=FUNCTION_APP.replace("teams", "planner"))
            self.assertIn(
                f"_ACN_CONNECTORS in {layer.SCRIPT_FILE} changed",
                layer.stale_reasons(folder, layer.template_inputs(root)),
            )

            write_template(root)
            (folder / layer.DEPENDENCIES_ZIP).write_bytes(b"tampered")
            self.assertEqual(
                layer.stale_reasons(folder, layer.template_inputs(root)),
                [f"{layer.DEPENDENCIES_ZIP} does not match {layer.MANIFEST_FILE}"],
            )
            self.assertEqual(quiet(layer.run_check, root, None), 1)

    def test_an_empty_manifest_asks_for_a_build(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_template(root)
            folder = root / "Python-3.12"
            folder.mkdir()
            (folder / layer.MANIFEST_FILE).write_text("{}", encoding="utf-8")

            self.assertEqual(layer.stale_reasons(folder, layer.template_inputs(root)), ["not built yet"])

    def test_requirement_prints_the_pinned_line(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_template(root)
            with mock.patch("builtins.print") as printed:
                self.assertEqual(layer.main(["--template", str(root), "requirement", "Azure_Connectors"]), 0)
        printed.assert_called_once_with("azure-connectors==1.1.0")


if __name__ == "__main__":
    unittest.main()
