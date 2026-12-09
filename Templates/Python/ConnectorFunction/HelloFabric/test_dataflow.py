"""Run with python -B test_dataflow.py.

A local aiohttp server stands in for the Fabric REST API. ARROW and
MISSING_QUERY are real responses captured from a Dataflow Gen2 executeQuery
call (pq-arrow-version=1). Failures are asserted as HTTP 200 error results
(x-fabric-udf-status plus the UDFInvokeResponse envelope), the only error shape
that survives FuncSet.
"""

import asyncio
import base64
from contextlib import contextmanager
import importlib.util
import inspect
import json
import logging
import os
from pathlib import Path
import socket
import sys
import types
import unittest
from unittest.mock import AsyncMock, patch
import uuid
import zipimport

import aiohttp
from aiohttp import web
from multidict import CIMultiDict

ROOT = Path(__file__).resolve().parent
TEST_ORIGIN = "https://powerbiapi.analysis-df.windows.net"
RING_ROUTES = (
    ("TEST/EDOG", TEST_ORIGIN, TEST_ORIGIN),
    ("Daily", "https://dailyapi.powerbi.com", "https://dailyapi.fabric.microsoft.com"),
    ("DXT/BCDR", "https://dxtapi.powerbi.com", "https://dxtapi.fabric.microsoft.com"),
    ("MSIT and production", "https://api.powerbi.com", "https://api.fabric.microsoft.com"),
)
WORKSPACE = "11111111-1111-4111-8111-111111111111"
ITEM = "22222222-2222-4222-8222-222222222222"
QUERY = "sample_orders"
ACCEPT = "application/vnd.apache.arrow.stream;pq-arrow-version=1"
ARROW_TYPE = "application/vnd.apache.arrow.stream"
EXECUTE = ("POST", f"/v1/workspaces/{WORKSPACE}/dataflows/{ITEM}/executeQuery")
OPERATION = "/v1/operations/op-1"
# 5 rows: order_id int32, region string, amount decimal128(14,10),
# ordered_at timestamp[s, tz=+00:00] and the all-null "PQ Arrow Metadata" column.
ARROW = base64.b64decode("".join((
    "/////5ACAAAQAAAAAAAKAAwABgAFAAgACgAAAAABBAAEAAAASP///wQAAAAFAAAA2AEAAEwBAADQAAAAQAAAABAAAAAMABAA",
    "CAAGAAcADAAMAAAAAAABBQwAAAAEAAAAgP7//xEAAABQUSBBcnJvdyBNZXRhZGF0YQAAAIb+//8AAAEKdAAAAFwAAAAEAAAA",
    "AQAAAAQAAAB0/v//HAAAAAQAAAAPAAAAU3lzdGVtLkRhdGVUaW1lABwAAABwcm92aWRlclNwZWNpZmljRGF0YVR5cGVOYW1l",
    "AAAAAAgACAAAAAQACAAAAAQAAAAGAAAAKzAwOjAwAAAKAAAAb3JkZXJlZF9hdAAAEv///wAAAQdkAAAAVAAAAAQAAAABAAAA",
    "BAAAAAD///8cAAAABAAAAA4AAABTeXN0ZW0uRGVjaW1hbAAAHAAAAHByb3ZpZGVyU3BlY2lmaWNEYXRhVHlwZU5hbWUAAAAA",
    "RP///w4AAAAKAAAABgAAAGFtb3VudAAAiv///wAAAQVgAAAAWAAAAAQAAAABAAAABAAAAHj///8cAAAABAAAAA0AAABTeXN0",
    "ZW0uU3RyaW5nAAAAHAAAAHByb3ZpZGVyU3BlY2lmaWNEYXRhVHlwZU5hbWUAAAAABAAEAAQAAAAGAAAAcmVnaW9uAAAAABIA",
    "FAAIAAYABwAMAAAAAAAQABIAAAAAAAECdAAAAGQAAAAEAAAAAQAAAAwAAAAIAAwABAAIAAgAAAAcAAAABAAAAAwAAABTeXN0",
    "ZW0uSW50MzIAAAAAHAAAAHByb3ZpZGVyU3BlY2lmaWNEYXRhVHlwZU5hbWUAAAAACAAMAAgABwAIAAAAAAAAASAAAAAIAAAA",
    "b3JkZXJfaWQAAAAAAAAAAP////9oAQAAFAAAAAAAAAAMABYABgAFAAgADAAMAAAAAAMEABgAAADQAQAAAAAAAAAACgAYAAwA",
    "BAAIAAoAAADcAAAAEAAAAAUAAAAAAAAAAAAAAAwAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABAAAAAAAAAAEAAAAAAAAAA",
    "AAAAAAAAAABAAAAAAAAAAEAAAAAAAAAAgAAAAAAAAABAAAAAAAAAAMAAAAAAAAAAAAAAAAAAAADAAAAAAAAAAFAAAAAAAAAA",
    "EAEAAAAAAAAAAAAAAAAAABABAAAAAAAAQAAAAAAAAABQAQAAAAAAAEAAAAAAAAAAkAEAAAAAAABAAAAAAAAAANABAAAAAAAA",
    "AAAAAAAAAAAAAAAABQAAAAUAAAAAAAAAAAAAAAAAAAAFAAAAAAAAAAAAAAAAAAAABQAAAAAAAAAAAAAAAAAAAAUAAAAAAAAA",
    "AAAAAAAAAAAFAAAAAAAAAAUAAAAAAAAAAQAAAAIAAAADAAAABAAAAAUAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    "AAAAAAAAAAAAAAAAAAAAAAAAAAAFAAAACgAAAA4AAAASAAAAFwAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    "AAAAAAAAAABOb3J0aFNvdXRoRWFzdFdlc3ROb3J0aAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    "AN0O6QIAAAAAAAAAAAAAAAC6HdIFAAAAAAAAAAAAAAAAlyy7CAAAAAAAAAAAAAAAAHQ7pAsAAAAAAAAAAAAAAABRSo0OAAAA",
    "AAAAAAAAAAAAuVVpAAAAAIAKV2kAAAAAAFxYaQAAAACArVlpAAAAAAD/WmkAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAD/////AAAAAA==",
)))
# HTTP 400 for a queryName that the Dataflow does not contain.
REQUEST_ID = "888a3d39-2534-4b56-8143-94a8b0a7e84d"
MISSING_QUERY = (b'{"requestId":"888a3d39-2534-4b56-8143-94a8b0a7e84d","errorCode":"UnknownError",'
                 b'"message":"Query name not found","isRetriable":false}')
# (x-fabric-udf-status, code, category, details) of each adapter error result.
INVALID_INPUT = ("BadRequest", "DATAFLOW_INVALID_INPUT", "query", "400")
UNAUTHORIZED = ("BadRequest", "DATAFLOW_UNAUTHORIZED", "unknown", "401")
UNSUPPORTED_ENVIRONMENT = ("Failed", "DATAFLOW_UNSUPPORTED_ENVIRONMENT", "unknown", "503")
INVALID_RESPONSE = ("Failed", "DATAFLOW_INVALID_RESPONSE", "api", "502")
QUERY_FAILED = ("Failed", "DATAFLOW_QUERY_FAILED", "api", "502")
TIMEOUT = ("Timeout", "Timeout", "network", "504")


@contextmanager
def _without_api_environment():
    previous = os.environ.pop("POWERBI_API_BASE", None)
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop("POWERBI_API_BASE", None)
        else:
            os.environ["POWERBI_API_BASE"] = previous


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


with _without_api_environment():
    APP = _load_function_app()


def payload(**values):
    return {"operation": "executeQuery",
            "input": {"queryName": QUERY, "workspaceId": WORKSPACE, "itemId": ITEM, **values}}


class Client:
    def __init__(self, token="test-token"):
        self.token, self.calls = token, 0

    def get_access_token(self):
        self.calls += 1
        return self

    def get_token(self):
        return self


class FailingClient(Client):
    def get_access_token(self):
        raise RuntimeError("private detail")


class RecordingAsyncio:
    """Stands in for the adapter's asyncio module so poll delays are recorded, not slept."""

    def __init__(self, sleeps):
        self.sleeps = sleeps

    def __getattr__(self, name):
        return getattr(asyncio, name)

    async def sleep(self, delay):
        self.sleeps.append(delay)
        await asyncio.sleep(0)


async def body_bytes(response):
    if hasattr(response.body, "__aiter__"):
        return b"".join([chunk async for chunk in response.body])
    return b"".join(response.body)


async def arrow(request, chunks=(ARROW[:600], ARROW[600:]), content_type=ARROW_TYPE):
    response = web.StreamResponse(headers={"Content-Type": content_type})
    await response.prepare(request)
    for chunk in chunks:
        await response.write(chunk)
    return response


def accepted(location=OPERATION, retry_after="0"):
    headers = {} if location is None else {"Location": location}
    if retry_after is not None:
        headers["Retry-After"] = retry_after
    return lambda _request: web.Response(status=202, headers=headers)


def fabric_error(status, body, headers=None):
    return lambda _request: web.Response(status=status, body=body, content_type="application/json",
                                         headers=headers)


class AdapterTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.records, self.sessions, self.resolved, self.sleeps = [], [], [], []
        self.routes = {EXECUTE: arrow}
        self.unblock, self.blocked = asyncio.Event(), asyncio.Event()
        self.info = self.enterContext(patch.object(logging, "info"))
        self.warning = self.enterContext(patch.object(logging, "warning"))
        self.error = self.enterContext(patch.object(logging, "error"))

        async def handler(request):
            self.records.append((request.method, request.path_qs, CIMultiDict(request.headers),
                                 await request.read()))
            route = self.routes.get((request.method, request.path))
            if route is None:
                return web.Response(status=404, text="unexpected request")
            result = route(request)
            return await result if inspect.isawaitable(result) else result

        app = web.Application()
        app.router.add_route("*", "/{tail:.*}", handler)
        self.runner = web.AppRunner(app, access_log=None)
        await self.runner.setup()
        await web.TCPSite(self.runner, "127.0.0.1", 0).start()
        self.origin = f"http://127.0.0.1:{self.runner.addresses[0][1]}"
        self.shared = aiohttp.ClientSession(headers={"Authorization": "shared-token"},
                                            cookies={"shared": "must-not-forward"})
        self.enterContext(patch.object(APP, "_get_session", AsyncMock(return_value=self.shared)))
        fabric_origin = APP._fabric_origin

        def local_origin():
            origin = fabric_origin()
            self.resolved.append(origin)
            return origin and self.origin

        self.enterContext(patch.object(APP, "_fabric_origin", side_effect=local_origin))
        self.enterContext(patch.object(APP, "asyncio", RecordingAsyncio(self.sleeps)))
        session_class = aiohttp.ClientSession

        def session(**kwargs):
            result = session_class(**kwargs)
            self.sessions.append(result)
            return result

        self.enterContext(patch.object(APP.aiohttp, "ClientSession", side_effect=session))

    async def asyncTearDown(self):
        self.unblock.set()
        try:
            await self.runner.cleanup()
            self.assertTrue(all(session.closed for session in self.sessions))
            self.assertFalse(self.shared.connector._acquired)
        finally:
            for session in self.sessions:
                await session.close()
            await self.shared.close()

    async def invoke(self, data=None, client=None):
        response = await APP.rayfin_dataflow_v1(payload() if data is None else data, client or Client())
        return response, await body_bytes(response)

    def requests(self):
        return [(method, path) for method, path, _, _ in self.records]

    def assertErrorResult(self, response, body, expected, message=None):
        """Errors are HTTP 200 error results, because FuncSet drops non-2xx bodies."""
        status, code, category, details = expected
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.media_type, "application/json")
        self.assertEqual(response.headers["x-fabric-udf-status"], status)
        result = json.loads(body)
        error = result["errors"][0]
        self.assertEqual(result["status"], status)
        self.assertEqual(error["errorCode"], "UserThrown" if status == "BadRequest" else code)
        self.assertEqual(error["subErrorCode"], code)
        self.assertEqual(result["error"], {"message": error["message"], "code": code,
                                           "category": category, "details": details})
        if message is not None:
            self.assertEqual(error["message"], message)
        self.assertNotIn(b"test-token", body)
        return error["message"]

    async def test_saved_query_is_posted_and_arrow_bytes_are_relayed_unchanged(self):
        response, body = await self.invoke()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.media_type, ARROW_TYPE)
        self.assertNotIn("x-fabric-udf-status", response.headers)
        self.assertEqual(body, ARROW)
        self.assertEqual(self.requests(), [EXECUTE])
        _, _, headers, sent = self.records[0]
        self.assertEqual(json.loads(sent), {"queryName": QUERY})
        self.assertEqual(headers["Authorization"], "Bearer test-token")
        self.assertEqual(headers["Accept"], ACCEPT)
        self.assertEqual(headers["Content-Type"], "application/json")
        self.assertEqual(uuid.UUID(headers["x-ms-client-request-id"]).version, 4)
        self.assertNotIn("Cookie", headers)
        self.assertEqual(len(self.resolved), 1)
        signature = inspect.signature(APP.rayfin_dataflow_v1)
        self.assertEqual(list(signature.parameters), ["payload", "fabricClient"])
        self.assertTrue(all(p.default is inspect.Parameter.empty for p in signature.parameters.values()))

    async def test_relay_is_unbuffered_and_closing_it_releases_the_connection(self):
        async def stalled(request):
            response = web.StreamResponse(headers={"Content-Type": ARROW_TYPE})
            await response.prepare(request)
            await response.write(ARROW[:8])
            self.blocked.set()
            await self.unblock.wait()
            return response

        self.routes[EXECUTE] = stalled
        response = await APP.rayfin_dataflow_v1(payload(), Client())
        self.assertEqual(await anext(response.body), ARROW[:8])
        self.assertFalse(self.sessions[-1].closed)
        await response.body.aclose()
        self.assertTrue(self.sessions[-1].closed)

    async def test_configured_powerbi_origins_route_to_fabric_hosts(self):
        for ring, powerbi, fabric in RING_ROUTES:
            with self.subTest(ring=ring), patch.object(APP, "_POWERBI_BASE", powerbi + "/v1.0/myorg"):
                response, body = await self.invoke()
                self.assertEqual((response.status_code, body), (200, ARROW))
                self.assertEqual(self.resolved[-1], fabric)
                self.assertEqual(self.records[-1][:2], EXECUTE)
        for origin in ("", "http://api.powerbi.com", "https://api.powerbi.com.evil.test",
                       "https://user@api.powerbi.com", TEST_ORIGIN + "?x=y", TEST_ORIGIN + "#x",
                       TEST_ORIGIN + "\\@evil.test", "https://[", "https://api.fabric.microsoft.com"):
            with self.subTest(origin=origin), patch.object(APP, "_POWERBI_BASE", origin):
                client = Client()
                response, body = await self.invoke(client=client)
                self.assertErrorResult(response, body, UNSUPPORTED_ENVIRONMENT,
                                       "POWERBI_API_BASE must use a supported Power BI HTTPS origin.")
                self.assertEqual(client.calls, 0)

    async def test_invalid_requests_fail_before_credentials(self):
        missing_item, missing_query = payload(), payload()
        del missing_item["input"]["itemId"], missing_query["input"]["queryName"]
        unsupported = "is not supported; input accepts only queryName, workspaceId and itemId."
        cases = (
            ([], "payload must be an object."),
            ({}, "operation must be executeQuery."),
            ({**payload(), "operation": "executeCommand"}, "operation must be executeQuery."),
            ({"operation": "executeQuery"}, "input must be an object."),
            ({"operation": "executeQuery", "input": []}, "input must be an object."),
            (payload(customMashupDocument="section Section1; shared Q = 1;"),
             f"input.customMashupDocument {unsupported}"),
            (payload(clientRequestId="caller-id"), f"input.clientRequestId {unsupported}"),
            (payload(**{"not a field\n": 1}), f"An input field {unsupported}"),
            (missing_query, "input.queryName must be a non-empty string."),
            (payload(queryName=1), "input.queryName must be a non-empty string."),
            (payload(queryName=""), "input.queryName must be a non-empty string."),
            (payload(queryName="q" * 257), "input.queryName must be at most 256 characters."),
            (payload(queryName="\U0001F600" * 129), "input.queryName must be at most 256 characters."),
            (payload(queryName="line\nbreak"), "input.queryName must not contain control characters."),
            (payload(queryName="nul\x00"), "input.queryName must not contain control characters."),
            (payload(queryName="c1\x85"), "input.queryName must not contain control characters."),
            (missing_item, "input.itemId must be a GUID."),
            (payload(itemId="not-a-guid"), "input.itemId must be a GUID."),
            (payload(workspaceId=WORKSPACE + "/../"), "input.workspaceId must be a GUID."),
        )
        for data, message in cases:
            with self.subTest(message=message, data=data):
                client = Client()
                response, body = await self.invoke(data, client)
                self.assertErrorResult(response, body, INVALID_INPUT, message)
                self.assertEqual(client.calls, 0)
        self.assertEqual(self.records, [])
        for name in ("q" * 256, "\U0001F600" * 128, "Orders by region (2026) - ünïcode"):
            with self.subTest(queryName=name):
                _, body = await self.invoke(payload(queryName=name))
                self.assertEqual(body, ARROW)
                self.assertEqual(json.loads(self.records[-1][3]), {"queryName": name})

    async def test_missing_or_failing_credentials_return_error_results(self):
        for token in ("", "bad\r\ntoken"):
            with self.subTest(token=token):
                response, body = await self.invoke(client=Client(token))
                self.assertErrorResult(response, body, UNAUTHORIZED,
                                       "The Fabric connection did not provide an access token.")
        client = FailingClient()
        response, body = await self.invoke(client=client)
        self.assertErrorResult(response, body, ("Failed", "InternalError", "unknown", "RuntimeError"),
                               "The Dataflow request failed unexpectedly.")
        self.assertEqual(self.records, [])
        self.assertNotIn("private detail", str(self.error.call_args_list))

    async def test_long_running_query_polls_the_operation_then_fetches_its_result(self):
        states = iter((("NotStarted", "0"), ("Running", None), ("Succeeded", None)))

        def poll(_request):
            status, retry_after = next(states)
            return web.json_response({"status": status, "percentComplete": None},
                                     headers={} if retry_after is None else {"Retry-After": retry_after})

        self.routes[EXECUTE] = accepted(self.origin + OPERATION, retry_after="7")
        self.routes[("GET", OPERATION)] = poll
        self.routes[("GET", OPERATION + "/result")] = lambda request: arrow(
            request, content_type=ARROW_TYPE + "; pq-arrow-version=1")
        response, body = await self.invoke()
        self.assertEqual((response.status_code, body), (200, ARROW))
        self.assertEqual(response.media_type, ARROW_TYPE)
        self.assertEqual(self.requests(), [EXECUTE] + [("GET", OPERATION)] * 3 + [("GET", OPERATION + "/result")])
        self.assertEqual(self.sleeps, [7, 0, 2])
        request_id = self.records[0][2]["x-ms-client-request-id"]
        for _, _, headers, sent in self.records[1:]:
            self.assertEqual(headers["Authorization"], "Bearer test-token")
            self.assertEqual(headers["x-ms-client-request-id"], request_id)
            self.assertNotIn("Content-Type", headers)
            self.assertEqual(sent, b"")
        self.assertEqual(self.records[1][2]["Accept"], "application/json")
        self.assertEqual(self.records[-1][2]["Accept"], ACCEPT)

    async def test_relative_operation_location_and_bounded_retry_after(self):
        self.routes[EXECUTE] = accepted(OPERATION, retry_after="3600")
        self.routes[("GET", OPERATION)] = lambda _request: web.json_response({"status": "Succeeded"})
        self.routes[("GET", OPERATION + "/result")] = arrow
        _, body = await self.invoke()
        self.assertEqual(body, ARROW)
        self.assertEqual(self.sleeps, [30])
        for value, expected in (("5", 5), ("0", 0), ("31", 30), ("3600", 30), ("123456789012", 30), (None, 2)):
            self.assertEqual(APP._dataflow_retry_after(value), expected, value)

    async def test_invalid_retry_after_is_an_invalid_response(self):
        for value in ("-3", "soon", "1.5", "Wed, 21 Oct 2026 07:28:00 GMT", "\u0663"):
            with self.subTest(value=value):
                with self.assertRaises(APP._DataflowError) as raised:
                    APP._dataflow_retry_after(value)
                self.assertEqual(raised.exception.code, "DATAFLOW_INVALID_RESPONSE")
        self.routes[EXECUTE] = accepted(retry_after="soon")
        response, body = await self.invoke()
        self.assertErrorResult(response, body, INVALID_RESPONSE, "Dataflow returned an invalid Retry-After header.")
        self.routes[EXECUTE] = accepted()
        self.routes[("GET", OPERATION)] = lambda _request: web.json_response(
            {"status": "Running"}, headers={"Retry-After": "-1"})
        response, body = await self.invoke()
        self.assertErrorResult(response, body, INVALID_RESPONSE, "Dataflow returned an invalid Retry-After header.")
        self.assertEqual(self.sleeps, [0])

    async def test_untrusted_operation_locations_are_never_requested(self):
        port = self.runner.addresses[0][1]
        for location in (None, "", "https://evil.test/v1/operations/op", "//evil.test/v1/operations/op",
                         f"http://localhost:{port}{OPERATION}", f"http://127.0.0.1:{port + 1}{OPERATION}",
                         f"https://127.0.0.1:{port}{OPERATION}", f"http://user:secret@127.0.0.1:{port}{OPERATION}",
                         f"{self.origin}/v1/../admin", OPERATION + "#fragment", OPERATION + " x",
                         "/v1/operations/../../admin", "/v2/operations/op", "/operations/op", "/v1",
                         "\\v1\\operations\\op"):
            with self.subTest(location=location):
                self.records.clear()
                self.routes[EXECUTE] = accepted(location)
                response, body = await self.invoke()
                self.assertErrorResult(response, body, INVALID_RESPONSE,
                                       "Dataflow returned an untrusted operation location.")
                self.assertEqual(self.requests(), [EXECUTE])
        self.assertEqual(self.sleeps, [])

    async def test_failed_or_unreadable_operation_states_are_error_results(self):
        failed = {"status": "Failed", "error": {"errorCode": "QueryFailed", "message": "Query failed",
                                                "requestId": REQUEST_ID, "moreDetails": [{"x": 1}]}}
        invalid_status = (INVALID_RESPONSE, "Dataflow returned an invalid operation status.")
        cases = (
            (lambda: web.json_response(failed), QUERY_FAILED,
             f"The Dataflow query operation ended with status Failed: Query failed (request ID {REQUEST_ID})"),
            (lambda: web.json_response({"status": "Cancelled"}), QUERY_FAILED,
             "The Dataflow query operation ended with status Cancelled: no error details were returned."),
            (lambda: web.json_response({"status": "Undefined"}), INVALID_RESPONSE,
             "Dataflow returned an unexpected operation status 'Undefined'."),
            (lambda: web.json_response({"percentComplete": 50}), *invalid_status),
            (lambda: web.Response(text="Running", content_type="text/plain"), *invalid_status),
            (lambda: web.json_response({"status": "Running", "padding": "x" * 64 * 1024}), *invalid_status),
        )
        self.routes[EXECUTE] = accepted()
        for reply, expected, message in cases:
            with self.subTest(message=message):
                self.records.clear()
                self.routes[("GET", OPERATION)] = lambda _request, reply=reply: reply()
                response, body = await self.invoke()
                self.assertErrorResult(response, body, expected, message)
                self.assertEqual(self.requests(), [EXECUTE, ("GET", OPERATION)])

    async def test_fabric_errors_become_error_results_with_the_upstream_code(self):
        self.routes[EXECUTE] = fabric_error(400, MISSING_QUERY)
        response, body = await self.invoke()
        self.assertErrorResult(response, body, ("BadRequest", "UnknownError", "api", "400"),
                               f"Query name not found (request ID {REQUEST_ID})")
        self.assertNotIn(b"isRetriable", body)
        for status, udf_status in ((401, "BadRequest"), (403, "BadRequest"), (404, "BadRequest"),
                                   (500, "Failed"), (503, "Failed")):
            with self.subTest(status=status):
                error = {"errorCode": f"E{status}", "message": "failed", "requestId": "not-a-guid"}
                self.routes[EXECUTE] = fabric_error(status, json.dumps(error).encode())
                response, body = await self.invoke()
                self.assertErrorResult(response, body, (udf_status, f"E{status}", "api", str(status)), "failed")
        long_message = {"errorCode": "BadThing", "message": "m" * 1500, "requestId": REQUEST_ID}
        self.routes[EXECUTE] = fabric_error(400, json.dumps(long_message).encode())
        response, body = await self.invoke()
        self.assertErrorResult(response, body, ("BadRequest", "BadThing", "api", "400"),
                               "m" * 1000 + f"... (request ID {REQUEST_ID})")
        for raw in (b"<html>gateway</html>", b"", b'{"message": "' + b"x" * 64 * 1024 + b'"}', b'["x"]'):
            with self.subTest(raw=raw[:20]):
                self.routes[EXECUTE] = fabric_error(500, raw)
                response, body = await self.invoke()
                self.assertErrorResult(response, body, ("Failed", "Http500", "api", "500"),
                                       "The Dataflow request failed with HTTP 500.")
        self.routes[EXECUTE] = accepted()
        self.routes[("GET", OPERATION)] = fabric_error(404, MISSING_QUERY)
        response, body = await self.invoke()
        self.assertErrorResult(response, body, ("BadRequest", "UnknownError", "api", "404"),
                               f"Query name not found (request ID {REQUEST_ID})")

    async def test_throttling_becomes_a_bad_request_error_result(self):
        throttled = json.dumps({"errorCode": "RequestBlocked", "message": "Too many requests"}).encode()
        self.routes[EXECUTE] = fabric_error(429, throttled, {"Retry-After": "17"})
        response, body = await self.invoke()
        self.assertErrorResult(response, body, ("BadRequest", "RequestBlocked", "api", "429"), "Too many requests")
        self.assertNotIn("Retry-After", response.headers)
        self.routes[EXECUTE] = accepted()
        self.routes[("GET", OPERATION)] = fabric_error(429, b"", {"Retry-After": "9"})
        response, body = await self.invoke()
        self.assertErrorResult(response, body, ("BadRequest", "Http429", "api", "429"),
                               "Fabric throttled the Dataflow request; retry later.")

    async def test_unexpected_responses_are_not_relayed(self):
        cases = (
            (EXECUTE, lambda _request: web.Response(status=307, headers={"Location": self.origin + "/v1/x"}),
             "Dataflow redirects are not supported."),
            (EXECUTE, lambda _request: web.Response(status=204),
             "Dataflow returned an unexpected HTTP 204 response."),
            (EXECUTE, lambda _request: web.json_response({"rows": []}),
             "Dataflow did not return an Arrow stream."),
            (("GET", OPERATION + "/result"), lambda _request: web.Response(status=202),
             "Dataflow returned an unexpected HTTP 202 response."),
            (("GET", OPERATION + "/result"), lambda _request: web.Response(body=ARROW),
             "Dataflow did not return an Arrow stream."),
        )
        self.routes[("GET", OPERATION)] = lambda _request: web.json_response({"status": "Succeeded"})
        for route, reply, message in cases:
            with self.subTest(route=route, message=message):
                self.records.clear()
                self.routes[EXECUTE] = accepted()
                self.routes[route] = reply
                response, body = await self.invoke()
                self.assertErrorResult(response, body, INVALID_RESPONSE, message)
                self.assertNotIn(("GET", "/v1/x"), self.requests())

    async def test_deadline_bounds_the_relayed_stream(self):
        async def stalled(request):
            response = web.StreamResponse(headers={"Content-Type": ARROW_TYPE})
            await response.prepare(request)
            await response.write(ARROW[:8])
            await self.unblock.wait()
            return response

        self.routes[EXECUTE] = stalled
        with patch.object(APP, "_DATAFLOW_TIMEOUT_SECONDS", 1):
            response = await APP.rayfin_dataflow_v1(payload(), Client())
            self.assertEqual(await anext(response.body), ARROW[:8])
            with self.assertRaises(asyncio.TimeoutError):
                await anext(response.body)
        self.assertTrue(self.sessions[-1].closed)

    async def test_deadline_bounds_the_request(self):
        async def silent(_request):
            await self.unblock.wait()
            return web.Response()

        self.routes[EXECUTE] = silent
        with patch.object(APP, "_DATAFLOW_TIMEOUT_SECONDS", 1):
            response, body = await self.invoke()
        self.assertErrorResult(response, body, TIMEOUT, "The Dataflow query did not finish within 1 seconds.")

    async def test_poll_delay_beyond_the_deadline_times_out_without_waiting(self):
        self.routes[EXECUTE] = accepted(retry_after="30")
        with patch.object(APP, "_DATAFLOW_TIMEOUT_SECONDS", 10):
            response, body = await self.invoke()
        self.assertErrorResult(response, body, TIMEOUT)
        self.assertEqual(self.sleeps, [])
        self.assertEqual(self.requests(), [EXECUTE])

    async def test_transport_failure_is_an_unreachable_error_result(self):
        with socket.socket() as unused:
            unused.bind(("127.0.0.1", 0))
            self.origin = f"http://127.0.0.1:{unused.getsockname()[1]}"
        response, body = await self.invoke()
        self.assertErrorResult(response, body, ("Failed", "DATAFLOW_UNREACHABLE", "network", "502"),
                               "The Dataflow endpoint could not be reached. Try again later.")

    async def test_responses_over_the_size_limit_abort_the_stream(self):
        with patch.object(APP, "_DATAFLOW_MAX_RESPONSE_BYTES", len(ARROW)):
            _, body = await self.invoke()
        self.assertEqual(body, ARROW)
        with patch.object(APP, "_DATAFLOW_MAX_RESPONSE_BYTES", 1000):
            response = await APP.rayfin_dataflow_v1(payload(), Client())
            relayed = bytearray()
            with self.assertRaisesRegex(RuntimeError, "64 MiB"):
                async for chunk in response.body:
                    relayed.extend(chunk)
        self.assertLessEqual(len(relayed), 1000)
        self.assertTrue(self.sessions[-1].closed)

    async def test_cancellation_propagates_and_closes_the_session(self):
        async def stalled(_request):
            self.blocked.set()
            await self.unblock.wait()
            return web.Response()

        self.routes[EXECUTE] = stalled
        task = asyncio.create_task(APP.rayfin_dataflow_v1(payload(), Client()))
        await self.blocked.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(self.sessions[-1].closed)
        self.info.assert_any_call("rayfin_dataflow_v1: invocation cancelled")

    async def test_logs_do_not_contain_the_token(self):
        await self.invoke(client=Client("private-token"))
        self.routes[EXECUTE] = fabric_error(429, MISSING_QUERY)
        await self.invoke(client=Client("private-token"))
        await self.invoke(payload(queryName=""), Client("private-token"))
        logs = str(self.info.call_args_list) + str(self.warning.call_args_list)
        self.assertIn("rayfin_dataflow_v1", logs)
        self.assertNotIn("private-token", logs)


class ArchiveTests(unittest.TestCase):
    def test_metadata_declares_the_fabric_connection(self):
        definitions = json.loads((ROOT / "functions.metadata").read_bytes())
        entry = next(d for d in definitions if d["name"] == "rayfin_dataflow_v1")
        self.assertEqual(entry, {
            "name": "rayfin_dataflow_v1", "scriptFile": "function_app.py",
            "bindings": [
                {"name": "req", "direction": "In", "type": "httpTrigger", "methods": ["post"],
                 "route": "rayfin_dataflow_v1", "authLevel": "Anonymous"},
                {"name": "fabricClient", "direction": "In", "type": "FabricItem", "audienceType": "Fabric"},
            ],
            "fabricProperties": {"fabricFunctionReturnType": "StreamResponse",
                                 "fabricFunctionParameters": [{"name": "payload", "dataType": "dict"}]},
        })

    def test_archives_import_the_adapter(self):
        for name in ("SourceCode.zip", "Deploy.zip"):
            loader = zipimport.zipimporter(str(ROOT / name))
            spec = importlib.util.spec_from_loader("function_app", loader)
            module = importlib.util.module_from_spec(spec)
            with _without_api_environment():
                loader.exec_module(module)
            self.assertTrue(inspect.iscoroutinefunction(module.rayfin_dataflow_v1), name)


if __name__ == "__main__":
    unittest.main()
