"""Run with python -B test_miq_agent.py."""

import asyncio
import importlib.util
import json
import logging
import os
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import AsyncMock, patch

import aiohttp
from aiohttp import web
from multidict import CIMultiDict

ROOT = Path(__file__).resolve().parent
WORKSPACE = "11111111-1111-4111-8111-111111111111"
PLANNER = "44444444-4444-4444-8444-444444444444"
TOKEN = "caller-fabric-token"
PROMPT = "a private question"
CONVERSATIONS = f"/v1/workspaces/{WORKSPACE}/iqagents/{PLANNER}/__private/conversations"


def _load_function_app():
    fabric, functions = types.ModuleType("fabric"), types.ModuleType("fabric.functions")

    class UserDataFunctions:
        def generic_connection(self, **_kwargs):
            return lambda function: function

        def streaming_function(self):
            return lambda function: function

    class StreamResponse:
        def __init__(self, body, media_type=None, status_code=200, headers=None):
            self.body, self.media_type, self.status_code = body, media_type, status_code
            self.headers = CIMultiDict(headers or {})

    functions.UserDataFunctions, functions.StreamResponse = UserDataFunctions, StreamResponse
    functions.FabricItem = type("FabricItem", (), {})
    fabric.functions = functions
    sys.modules["fabric"], sys.modules["fabric.functions"] = fabric, functions
    spec = importlib.util.spec_from_file_location("function_app", ROOT / "function_app.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


os.environ.pop("POWERBI_API_BASE", None)
APP = _load_function_app()


class Client:
    def __init__(self, token=TOKEN):
        self.token, self.calls = token, 0

    def get_access_token(self):
        self.calls += 1
        return self

    def get_token(self):
        return self


def payload(operation, **values):
    return {"operation": operation, "input": {"workspaceId": WORKSPACE, "itemId": PLANNER, **values}}


async def body_bytes(response):
    if hasattr(response.body, "__aiter__"):
        return b"".join([chunk async for chunk in response.body])
    return b"".join(response.body)


class MiqAgentAdapterTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.requests, self.overrides = [], {}
        self.info = self.enterContext(patch.object(logging, "info"))
        self.warning = self.enterContext(patch.object(logging, "warning"))

        async def handler(request):
            body = await request.read()
            self.requests.append((request.method, request.path, dict(request.query), body, dict(request.headers)))
            key = (request.method, request.path)
            if key in self.overrides:
                return await self.overrides[key](request)
            if request.path.endswith("/responses") and json.loads(body).get("stream"):
                response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
                await response.prepare(request)
                for event in (b"event: response.created\ndata: {}\n\n", b"event: response.completed\ndata: {}\n\n"):
                    await response.write(event)
                await response.write_eof()
                return response
            return web.json_response({"path": request.path}, status=201 if request.method == "POST" else 200)

        app = web.Application()
        app.router.add_route("*", "/{tail:.*}", handler)
        self.runner = web.AppRunner(app, access_log=None)
        await self.runner.setup()
        await web.TCPSite(self.runner, "127.0.0.1", 0).start()
        origin = f"http://127.0.0.1:{self.runner.addresses[0][1]}"
        self.enterContext(patch.object(APP, "_miq_agent_origin", return_value=origin))
        self.shared = aiohttp.ClientSession(cookies={"shared": "must-not-forward"})
        self.enterContext(patch.object(APP, "_get_session", AsyncMock(return_value=self.shared)))

    async def asyncTearDown(self):
        try:
            await self.runner.cleanup()
            self.assertFalse(self.shared.connector._acquired)
        finally:
            await self.shared.close()

    async def invoke(self, body, client=None):
        response = await APP.rayfin_miq_agent_v1(body, client or Client())
        return response, await body_bytes(response)

    def assert_error(self, response, raw, status, code):
        self.assertEqual(response.status_code, status)
        self.assertEqual(json.loads(raw)["code"], code)

    async def test_operations_call_the_configured_agent_route(self):
        cases = [
            ("createConversation", {}, "POST", "", {}, {}),
            ("listConversations", {}, "GET", "", {}, None),
            ("listConversations", {"limit": 5, "order": "desc", "after": "cnv-1", "before": "cnv-9"}, "GET", "",
             {"limit": "5", "order": "desc", "after": "cnv-1", "before": "cnv-9"}, None),
            ("getConversationTurns", {"conversationId": "conv_1"}, "GET", "/conv_1/turns", {}, None),
            ("getConversationTurns", {"conversationId": "conv_1", "limit": 2, "after": "turn-1"}, "GET",
             "/conv_1/turns", {"limit": "2", "after": "turn-1"}, None),
            ("deleteConversation", {"conversationId": "conv_1"}, "DELETE", "/conv_1", {}, None),
            ("getConversationTitle", {"conversationId": "conv_1"}, "GET", "/conv_1/title", {}, None),
            ("setConversationTitle", {"conversationId": "conv_1", "title": "Trip plan"}, "PUT", "/conv_1/title", {},
             {"title": "Trip plan"}),
            ("createResponse", {"request": {"input": PROMPT}}, "POST", "/responses", {}, {"input": PROMPT}),
            ("getResponse", {"responseId": "resp_1"}, "GET", "/responses/resp_1", {}, None),
            ("getResponse", {"responseId": "resp_1", "stream": True, "startingAfter": 7}, "GET", "/responses/resp_1",
             {"stream": "true", "starting_after": "7"}, None),
            ("cancelResponse", {"responseId": "resp_1"}, "POST", "/responses/resp_1/cancel", {}, None),
        ]
        for operation, values, method, suffix, query, body in cases:
            with self.subTest(operation=operation, values=values):
                self.requests.clear()
                response, _ = await self.invoke(payload(operation, clientRequestId="req-1", **values))

                self.assertLess(response.status_code, 300)
                [(sent_method, sent_path, sent_query, sent_body, headers)] = self.requests
                self.assertEqual((sent_method, sent_path, sent_query), (method, CONVERSATIONS + suffix, query))
                self.assertEqual(json.loads(sent_body) if sent_body else None, body)
                self.assertEqual(headers["Authorization"], f"Bearer {TOKEN}")
                self.assertEqual(headers["x-ms-client-request-id"], "req-1")
                self.assertNotIn("Cookie", headers)

    async def test_streamed_response_is_relayed_with_its_content_type(self):
        response, raw = await self.invoke(payload("createResponse", request={"input": PROMPT, "stream": True}))

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.media_type, "text/event-stream")
        self.assertIn(b"event: response.completed", raw)
        logged = repr(self.info.call_args_list) + repr(self.warning.call_args_list)
        self.assertNotIn(TOKEN, logged)
        self.assertNotIn(PROMPT, logged)

    async def test_agent_errors_are_relayed_unchanged(self):
        for status in (403, 404, 502, 503):
            with self.subTest(status=status):
                async def failing(_request, status=status):
                    return web.json_response({"error": {"code": f"E{status}"}}, status=status)

                self.requests.clear()
                self.overrides[("POST", CONVERSATIONS)] = failing

                response, raw = await self.invoke(payload("createConversation"))

                self.assertEqual(response.status_code, status)
                self.assertEqual(json.loads(raw), {"error": {"code": f"E{status}"}})
                self.assertEqual(len(self.requests), 1)

    async def test_title_not_ready_is_relayed_unchanged(self):
        error = {"error": {"code": "conversation_title_not_ready", "message": "Titles aren't available yet."}}

        async def not_ready(_request):
            return web.json_response(error, status=503)

        self.overrides[("PUT", CONVERSATIONS + "/conv_1/title")] = not_ready

        response, raw = await self.invoke(payload("setConversationTitle", conversationId="conv_1", title="Trip"))

        self.assertEqual(response.status_code, 503)
        self.assertEqual(json.loads(raw), error)

    async def test_redirects_are_not_followed(self):
        async def redirect(_request):
            raise web.HTTPFound("https://elsewhere.example/steal")

        self.overrides[("POST", CONVERSATIONS)] = redirect

        response, raw = await self.invoke(payload("createConversation"))

        self.assert_error(response, raw, 502, "UPSTREAM_REDIRECT")
        self.assertEqual(len(self.requests), 1)

    async def test_invalid_input_fails_before_any_call_or_token(self):
        cases = [
            ("payload is not an object", "not-a-dict"),
            ("unknown operation", payload("deleteAgent")),
            ("missing itemId", {"operation": "listConversations", "input": {"workspaceId": WORKSPACE}}),
            ("missing workspaceId", {"operation": "listConversations", "input": {"itemId": PLANNER}}),
            ("itemId is not a GUID", payload("listConversations", itemId="../x")),
            ("workspaceId is not a GUID", payload("listConversations", workspaceId="ws/../x")),
            ("conversation ID with a path", payload("deleteConversation", conversationId="../conv")),
            ("response ID with a query", payload("cancelResponse", responseId="resp?x=1")),
            ("request is not an object", payload("createResponse", request="hi")),
            ("stream is not a boolean", payload("getResponse", responseId="r", stream="yes")),
            ("negative startingAfter", payload("getResponse", responseId="r", startingAfter=-1)),
            ("limit is zero", payload("listConversations", limit=0)),
            ("limit is a string", payload("listConversations", limit="5")),
            ("unknown order", payload("listConversations", order="newest")),
            ("cursor with a query", payload("getConversationTurns", conversationId="c", after="t&limit=1")),
            ("missing title", payload("setConversationTitle", conversationId="c")),
            ("blank title", payload("setConversationTitle", conversationId="c", title="  ")),
            ("title is not a string", payload("setConversationTitle", conversationId="c", title=["x"])),
            ("title without a conversation", payload("getConversationTitle")),
            ("header injection", payload("listConversations", clientRequestId="a\r\nb")),
        ]
        for name, body in cases:
            with self.subTest(name):
                client = Client()
                response, raw = await self.invoke(body, client)

                self.assertEqual(response.status_code, 400)
                self.assertIn(json.loads(raw)["code"], ("INVALID_INPUT", "INVALID_OPERATION"))
                self.assertEqual(client.calls, 0)
        self.assertEqual(self.requests, [])

    async def test_missing_token_is_unauthorized(self):
        response, raw = await self.invoke(payload("listConversations"), Client(token=""))

        self.assert_error(response, raw, 401, "AUTHENTICATION_FAILED")
        self.assertEqual(self.requests, [])


class MiqAgentOriginTests(unittest.TestCase):
    def test_each_ring_maps_to_its_fabric_origin(self):
        for powerbi, fabric in (
            ("https://powerbiapi.analysis-df.windows.net", "https://powerbiapi.analysis-df.windows.net"),
            ("https://dailyapi.powerbi.com", "https://dailyapi.fabric.microsoft.com"),
            ("https://dxtapi.powerbi.com", "https://dxtapi.fabric.microsoft.com"),
            ("https://api.powerbi.com", "https://api.fabric.microsoft.com"),
        ):
            with self.subTest(powerbi), patch.object(APP, "_POWERBI_BASE", f"{powerbi}/v1.0/myorg"):
                self.assertEqual(APP._miq_agent_origin(), fabric)

    def test_unknown_origin_is_refused(self):
        for base in ("https://evil.example/v1.0/myorg", "http://api.powerbi.com/v1.0/myorg",
                     "https://api.powerbi.com/v1.0/myorg?x=1"):
            with self.subTest(base), patch.object(APP, "_POWERBI_BASE", base):
                with self.assertRaises(APP._MiqAgentError) as raised:
                    APP._miq_agent_origin()
                self.assertEqual(raised.exception.status, 503)

    def test_default_base_is_a_known_ring(self):
        self.assertTrue(APP._miq_agent_origin().startswith("https://"))


if __name__ == "__main__":
    unittest.main()
