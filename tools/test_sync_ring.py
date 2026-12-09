"""Run with python -B -m unittest discover -s tools -p "test_*.py"."""
import io
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import sync_ring  # noqa: E402

V1_BRANCH, V1_URL = sync_ring.RINGS["v1"]
DAILY_BRANCH, DAILY_URL = sync_ring.RINGS["daily"]


def source(url=V1_URL, eol=b"\n"):
    return eol.join([
        b"import os",
        b"",
        b'_POWERBI_BASE = os.environ.get("POWERBI_API_BASE", "' + url.encode() + b'")',
        b'_OTHER = "' + V1_URL.encode() + b'"',
        b"",
    ])


class SyncRingTests(unittest.TestCase):
    def test_set_default_rewrites_only_the_default_string(self):
        for eol in (b"\n", b"\r\n"):
            before = source(V1_URL, eol)
            after = sync_ring.set_default(before, DAILY_URL)
            self.assertEqual(after, source(DAILY_URL, eol))
            changed = [i for i, (a, b) in enumerate(zip(before.split(eol), after.split(eol))) if a != b]
            self.assertEqual(changed, [2])
            self.assertEqual(sync_ring.read_default(after), DAILY_URL)

    def test_zero_or_several_matches_fail(self):
        for text in (b"import os\n", source() + source()):
            with self.subTest(text=text), self.assertRaises(sync_ring.SyncError):
                sync_ring.set_default(text, DAILY_URL)
            with self.assertRaises(sync_ring.SyncError):
                sync_ring.check(text, V1_BRANCH)

    def test_check(self):
        self.assertTrue(sync_ring.check(source(V1_URL), V1_BRANCH)[0])
        self.assertTrue(sync_ring.check(source(DAILY_URL), DAILY_BRANCH)[0])
        ok, message = sync_ring.check(source(V1_URL), DAILY_BRANCH)
        self.assertFalse(ok)
        self.assertIn("--ring daily", message)
        self.assertFalse(sync_ring.check(source(DAILY_URL), V1_BRANCH)[0])
        ok, message = sync_ring.check(b"no default here", "dev/someone/feature")
        self.assertTrue(ok)
        self.assertIn("not a ring branch", message)

    def test_plan_targets_the_other_ring(self):
        self.assertEqual(sync_ring.plan(V1_BRANCH)["target_branch"], DAILY_BRANCH)
        self.assertEqual(sync_ring.plan(DAILY_BRANCH)["target_ring"], "v1")
        with self.assertRaises(sync_ring.SyncError):
            sync_ring.plan("connector-function-prod")

    def test_apply_ring_round_trip(self):
        with tempfile.TemporaryDirectory() as tmp:
            script = Path(tmp) / "function_app.py"
            script.write_bytes(source(V1_URL))
            self.assertTrue(sync_ring.apply_ring("daily", script))
            self.assertFalse(sync_ring.apply_ring("daily", script))
            self.assertTrue(sync_ring.apply_ring("v1", script))
            self.assertEqual(script.read_bytes(), source(V1_URL))

    def test_prefer_equivalent_ignores_deflate_differences_only(self):
        def archive(content, level):
            out = io.BytesIO()
            with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED, compresslevel=level) as zf:
                zf.writestr(zipfile.ZipInfo("function_app.py", (2026, 8, 21, 0, 0, 0)), content,
                            compress_type=zipfile.ZIP_DEFLATED, compresslevel=level)
            return out.getvalue()

        text = b"x = 1\n" * 200
        current, baseline = archive(text, 9), archive(text, 1)
        self.assertNotEqual(current, baseline)
        self.assertIs(sync_ring.prefer_equivalent(current, baseline), baseline)
        changed = archive(b"y = 2\n" * 200, 1)
        self.assertIs(sync_ring.prefer_equivalent(current, changed), current)
        self.assertIs(sync_ring.prefer_equivalent(current, None), current)

    def test_repository_template_matches_a_ring(self):
        default = sync_ring.read_default(sync_ring.SCRIPT.read_bytes())
        self.assertIn(default, [url for _, url in sync_ring.RINGS.values()])


if __name__ == "__main__":
    unittest.main()
