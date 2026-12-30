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
APP_BACKEND = "22222222-2222-4222-8222-222222222222"
IQ_APPLICATION = "33333333-3333-4333-8333-333333333333"
PLANNER = "44444444-4444-4444-8444-444444444444"
TOKEN = "caller-fabric-token"
PROMPT = "a private question"
AGENTS = {"agents": [
    {"name": "Planner", "description": "Plans work", "iqAgentId": PLANNER},
    {"name": "Writer", "description": "Writes", "iqAgentId": "55555555-5555-4555-8555-555555555555"},
]}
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
    return {"operation": operation, "input": {
        "workspaceId": WORKSPACE, "appBackendId": APP_BACKEND, "iqApplicationId": IQ_APPLICATION, **values,
    }}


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
            if request.path.endswith("/agents"):
                return web.json_response(AGENTS)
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

    async def test_list_agents_uses_host_fields_and_relays_the_list(self):
        response, raw = await self.invoke(payload("listAgents", clientRequestId="req-1"))

        self.assertEqual(response.status_code, 200)
        self.assertEqual(json.loads(raw), AGENTS)
        [(method, path, _, _, headers)] = self.requests
        self.assertEqual((method, path), (
            "GET", f"/v1/workspaces/{WORKSPACE}/iqapplications/{IQ_APPLICATION}/__private/apps/{APP_BACKEND}/agents"))
        self.assertEqual(headers["Authorization"], f"Bearer {TOKEN}")
        self.assertEqual(headers["x-ms-client-request-id"], "req-1")
        self.assertNotIn("Cookie", headers)

    async def test_operations_resolve_the_agent_then_call_its_route(self):
        cases = [
            ("createConversation", {}, "POST", "", {}, {}),
            ("listConversations", {}, "GET", "", {}, None),
            ("getConversationTurns", {"conversationId": "conv_1"}, "GET", "/conv_1/turns", {}, None),
            ("deleteConversation", {"conversationId": "conv_1"}, "DELETE", "/conv_1", {}, None),
            ("createResponse", {"request": {"input": PROMPT}}, "POST", "/responses", {}, {"input": PROMPT}),
            ("getResponse", {"responseId": "resp_1"}, "GET", "/responses/resp_1", {}, None),
            ("getResponse", {"responseId": "resp_1", "stream": True, "startingAfter": 7}, "GET", "/responses/resp_1",
             {"stream": "true", "starting_after": "7"}, None),
            ("cancelResponse", {"responseId": "resp_1"}, "POST", "/responses/resp_1/cancel", {}, None),
        ]
        for operation, values, method, suffix, query, body in cases:
            with self.subTest(operation=operation, values=values):
                self.requests.clear()
                response, _ = await self.invoke(payload(operation, agent="Planner", **values))

                self.assertLess(response.status_code, 300)
                self.assertEqual(len(self.requests), 2)
                self.assertTrue(self.requests[0][1].endswith("/agents"))
                sent_method, sent_path, sent_query, sent_body, headers = self.requests[1]
                self.assertEqual((sent_method, sent_path, sent_query), (method, CONVERSATIONS + suffix, query))
                self.assertEqual(json.loads(sent_body) if sent_body else None, body)
                self.assertEqual(headers["Authorization"], f"Bearer {TOKEN}")

    async def test_streamed_response_is_relayed_with_its_content_type(self):
        response, raw = await self.invoke(payload("createResponse", agent="Planner", request={"input": PROMPT, "stream": True}))

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.media_type, "text/event-stream")
        self.assertIn(b"event: response.completed", raw)
        logged = repr(self.info.call_args_list) + repr(self.warning.call_args_list)
        self.assertNotIn(TOKEN, logged)
        self.assertNotIn(PROMPT, logged)

    async def test_unknown_agent_is_not_found_without_calling_an_agent(self):
        response, raw = await self.invoke(payload("createConversation", agent="planner"))

        self.assert_error(response, raw, 404, "AGENT_NOT_FOUND")
        self.assertEqual(len(self.requests), 1)

    async def test_list_failure_is_relayed_for_agent_operations(self):
        async def forbidden(_request):
            return web.json_response({"error": "app not in this IQ application"}, status=404)

        list_path = f"/v1/workspaces/{WORKSPACE}/iqapplications/{IQ_APPLICATION}/__private/apps/{APP_BACKEND}/agents"
        self.overrides[("GET", list_path)] = forbidden

        response, raw = await self.invoke(payload("createConversation", agent="Planner"))

        self.assertEqual(response.status_code, 404)
        self.assertEqual(json.loads(raw), {"error": "app not in this IQ application"})
        self.assertEqual(len(self.requests), 1)

    async def test_invalid_list_is_a_bad_gateway(self):
        async def invalid(_request):
            return web.json_response({"agents": [{"name": "Planner", "iqAgentId": "../other"}]})

        list_path = f"/v1/workspaces/{WORKSPACE}/iqapplications/{IQ_APPLICATION}/__private/apps/{APP_BACKEND}/agents"
        self.overrides[("GET", list_path)] = invalid

        response, raw = await self.invoke(payload("createConversation", agent="Planner"))

        self.assert_error(response, raw, 502, "UPSTREAM_INVALID_RESPONSE")
        self.assertEqual(len(self.requests), 1)

    async def test_redirects_are_not_followed(self):
        async def redirect(_request):
            raise web.HTTPFound("https://elsewhere.example/steal")

        self.overrides[("POST", CONVERSATIONS)] = redirect

        response, raw = await self.invoke(payload("createConversation", agent="Planner"))

        self.assert_error(response, raw, 502, "UPSTREAM_REDIRECT")
        self.assertEqual(len(self.requests), 2)

    async def test_invalid_input_fails_before_any_call_or_token(self):
        cases = [
            ("payload is not an object", "not-a-dict"),
            ("unknown operation", payload("deleteAgent", agent="Planner")),
            ("missing host field", {"operation": "listAgents", "input": {"workspaceId": WORKSPACE}}),
            ("host field is not a GUID", payload("listAgents", iqApplicationId="../x")),
            ("missing agent", payload("createConversation")),
            ("conversation ID with a path", payload("deleteConversation", agent="Planner", conversationId="../conv")),
            ("response ID with a query", payload("cancelResponse", agent="Planner", responseId="resp?x=1")),
            ("request is not an object", payload("createResponse", agent="Planner", request="hi")),
            ("stream is not a boolean", payload("getResponse", agent="Planner", responseId="r", stream="yes")),
            ("negative startingAfter", payload("getResponse", agent="Planner", responseId="r", startingAfter=-1)),
            ("header injection", payload("listAgents", clientRequestId="a\r\nb")),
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
        response, raw = await self.invoke(payload("listAgents"), Client(token=""))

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
