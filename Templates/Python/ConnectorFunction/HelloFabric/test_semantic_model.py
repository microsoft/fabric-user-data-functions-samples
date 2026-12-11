"""Run with python -m unittest test_semantic_model; requires aiohttp, not Fabric."""

import ast
from pathlib import Path
import unittest
from unittest.mock import AsyncMock, patch
import zipfile

from test_function_app import _FakeResponse, _FakeSession, _load_function_app


class SemanticModelRowLimitTests(unittest.IsolatedAsyncioTestCase):
    async def invoke(self, extra, internal):
        mod = _load_function_app()
        chunks = [b"first-arrow-chunk", b"second-arrow-chunk"]
        response = _FakeResponse(chunks)
        session = _FakeSession(response)
        inputs = {"workspaceId": "test-workspace", "itemId": "test-model", "query": "EVALUATE GENERATESERIES(1, 3)"}
        if internal:
            inputs["baasItemId"] = "test-app"
        inputs.update(extra)
        with patch.object(mod, "_get_session", new=AsyncMock(return_value=session)):
            result = await mod.rayfin_semantic_model_v1({"operation": "executeQuery", "input": inputs}, "test-token")
        self.assertEqual([chunk async for chunk in result.body], chunks)
        self.assertFalse(response.text_called)
        self.assertTrue(response.released)
        self.assertEqual(result.media_type, mod._ARROW_MEDIA_TYPE)
        expected_url = (
            f"https://dailyapi.powerbi.com/{mod._INTERNAL_ROUTE_PREFIX}/models/test-model/executeDaxQueriesInternal"
            if internal else f"{mod._POWERBI_BASE}/datasets/test-model/executeDaxQueries"
        )
        self.assertEqual(session.captured_url, expected_url)
        self.assertEqual(session.captured_headers.get(mod._RAYFIN_ARTIFACT_OBJECT_ID_HEADER), "test-app" if internal else None)
        return session.captured_json

    async def test_forwards_positive_integer_limit_on_both_routes(self):
        for internal in (False, True):
            for limit in (1, 10, 1000000):
                with self.subTest(internal=internal, limit=limit):
                    body = await self.invoke({"resultSetRowCountLimit": limit}, internal)
                    self.assertEqual(body, {"query": "EVALUATE GENERATESERIES(1, 3)", "resultSetRowCountLimit": limit})

    async def test_omitted_limit_preserves_existing_request(self):
        for internal in (False, True):
            with self.subTest(internal=internal):
                self.assertEqual(await self.invoke({}, internal), {"query": "EVALUATE GENERATESERIES(1, 3)"})

    async def test_unusable_limits_match_the_sdk_ignore_contract(self):
        for internal in (False, True):
            for limit in (None, True, False, 0, -1, 1.5, "1", {}, []):
                with self.subTest(internal=internal, limit=limit):
                    self.assertEqual(await self.invoke({"resultSetRowCountLimit": limit}, internal), {"query": "EVALUATE GENERATESERIES(1, 3)"})


class SemanticModelArchiveTests(unittest.TestCase):
    def test_both_shipped_archives_contain_the_tested_semantic_function(self):
        root = Path(__file__).resolve().parent

        def semantic_function(source):
            return next(node for node in ast.parse(source).body
                        if isinstance(node, ast.AsyncFunctionDef) and node.name == "rayfin_semantic_model_v1")

        expected = ast.dump(semantic_function((root / "function_app.py").read_bytes()))
        for name in ("Deploy.zip", "SourceCode.zip"):
            with self.subTest(archive=name), zipfile.ZipFile(root / name) as archive:
                self.assertEqual(ast.dump(semantic_function(archive.read("function_app.py"))), expected)


if __name__ == "__main__":
    unittest.main()
