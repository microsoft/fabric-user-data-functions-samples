"""Run with python -B -m unittest discover -s tools -p "test_*.py"."""
import _imp
import contextlib
import importlib.util
import io
import json
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import repack  # noqa: E402

SCAFFOLD = [("host.json", b"{}"), ("requirements.txt", b"aiohttp==3.14.1\n"), ("function_app.py", b"old\n")]
LAYER = [(".python_packages/lib/site-packages/aiohttp/__init__.pyc", b"layer")]


def archive(members):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as zf:
        for name, content in members:
            zf.writestr(name, content)
    return out.getvalue()


def members(path):
    with zipfile.ZipFile(path) as zf:
        return {i.filename: zf.read(i) for i in zf.infolist()}


def run(*argv):
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()) as err:
        status = repack.main([*argv])
    return status, err.getvalue()


class PrebuiltPackageTests(unittest.TestCase):
    def make_template(self, root, source, version, magic):
        (root / "function_app.py").write_bytes(source)
        (root / "functions.metadata").write_text("[]\n", encoding="utf-8")
        scaffold = archive([*SCAFFOLD, ("fabric_lib/functions.metadata", b"[]\n")])
        (root / "SourceCode.zip").write_bytes(scaffold)
        (root / "Deploy.zip").write_bytes(scaffold)
        folder = root / f"Python-{version[0]}.{version[1]}"
        folder.mkdir()
        (folder / "dependencies.zip").write_bytes(archive(LAYER))
        (folder / "manifest.json").write_text(json.dumps({"bytecodeMagic": magic.hex()}), encoding="utf-8")
        return folder

    def test_prebuilt_package_is_the_scaffold_without_requirements_plus_bytecode_and_layer(self):
        version = sys.version_info[:2]
        source = b"x = 1\n"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            folder = self.make_template(root, source, version, importlib.util.MAGIC_NUMBER)

            self.assertEqual(run(str(root))[0], 0)
            self.assertEqual(run("--check", str(root))[0], 0)

            built = members(folder / "Deploy.zip")
        pyc = f"__pycache__/function_app.cpython-{version[0]}{version[1]}.pyc"
        self.assertEqual(
            list(built),
            ["host.json", "function_app.py", pyc, "fabric_lib/functions.metadata", LAYER[0][0]],
        )
        self.assertEqual(built["function_app.py"], source)
        self.assertEqual(built[LAYER[0][0]], b"layer")
        self.assertTrue(repack._bytecode_matches(built[pyc], source, importlib.util.MAGIC_NUMBER))

    def test_any_python_keeps_matching_bytecode_and_reports_stale_bytecode(self):
        # A version this interpreter is not, with a made-up magic number.
        version, magic = (3, 99), b"\x01\x02\r\n"
        source = b"x = 1\n"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            folder = self.make_template(root, source, version, magic)
            source_hash = _imp.source_hash(int.from_bytes(magic, "little"), source)
            pyc = magic + repack.CHECKED_HASH_FLAGS.to_bytes(4, "little") + source_hash + b"code"
            bytecode = ("__pycache__/function_app.cpython-399.pyc", pyc)
            scaffold = (root / "SourceCode.zip").read_bytes()
            committed = repack.prebuilt_zip(scaffold, source, b"[]\n", archive(LAYER), bytecode)
            (folder / "Deploy.zip").write_bytes(committed)

            self.assertEqual(run(str(root))[0], 0)
            self.assertEqual((folder / "Deploy.zip").read_bytes(), committed)
            self.assertEqual(run("--check", str(root))[0], 0)

            (root / "function_app.py").write_bytes(b"x = 2\n")
            status, err = run(str(root))
            self.assertEqual(status, 0)
            self.assertIn("needs Python 3.99", err)
            self.assertEqual((folder / "Deploy.zip").read_bytes(), committed)
            self.assertEqual(members(root / "Deploy.zip")["function_app.py"], b"x = 2\n")
            self.assertEqual(run("--check", str(root))[0], 1)


if __name__ == "__main__":
    unittest.main()
