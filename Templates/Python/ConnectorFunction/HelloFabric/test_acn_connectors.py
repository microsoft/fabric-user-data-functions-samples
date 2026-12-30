"""Run with python -B test_acn_connectors.py.

Exercises the shared ACN adapter against fake clients. Install azure-connectors==1.2.0
for the Azure Core credential and paging contracts.
"""

import asyncio
import importlib.util
import json
import os
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import AsyncMock, patch
import uuid
import zipfile
from aiohttp import ClientConnectionError
import azure.connectors
from azure.core.credentials import AccessToken
from azure.core.exceptions import ClientAuthenticationError

ROOT = Path(__file__).resolve().parent
RUNTIME_URL = "https://example.azure-apim.net/apim/x/11111111111111111111111111111111"
SLUGS = (
    "office365users", "sharepointonline", "office365", "excelonlinebusiness", "teams",
    "onedriveforbusiness", "office365groups", "microsoftforms", "planner", "azuread",
    "kusto", "visualstudioteamservices", "workiqmcp",
)
KUSTO = {"cluster": "https://help.kusto.windows.net", "db": "Samples", "csl": "StormEvents | take 1"}
ADO = {"account": "contoso", "project": "Demo"}


class ConnectorException(Exception):
    # Accepts the SDK's (method, path, status_code, response_body) form as well.
    def __init__(self, *args, response=None):
        super().__init__("leaks /apim/x/connection-id")
        self.status_code, self.response_body = args[-2:]


class _TranscriptHttp:
    def __init__(self, status, text, headers=None):
        self.calls = []
        self.response = types.SimpleNamespace(status=status, text=text, headers=headers or {})

    async def send(self, method, url, body=None, **kwargs):
        self.calls.append((method, url, body, kwargs))
        return self.response


def _mcp_server(message, headers):
    # Minimal streamable-HTTP MCP server: (status, response headers, body).
    if "id" not in message:
        return 202, {}, ""
    if message["method"] == "initialize":
        result = {"protocolVersion": "2025-06-18", "capabilities": {"tools": {}},
                  "serverInfo": {"name": "workiq", "version": "1"}}
        return 200, {"mcp-session-id": "session-1"}, json.dumps(
            {"jsonrpc": "2.0", "id": message["id"], "result": result})
    return 200, {}, json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": {"tools": []}})


class FakeClient:
    calls = []
    tokens = []
    result = {"value": []}
    error = None
    close_error = None
    mcp = staticmethod(_mcp_server)
    mcp_timeouts = []

    def __init__(self, connection_runtime_url, credential):
        self.url = connection_runtime_url
        FakeClient.tokens.append(credential)

    async def invoke_work_iqmcp(self, *, input, timeout, headers, response_hook):
        # Mirrors the SDK: hook first, then raise on non-2xx or json.loads the body.
        FakeClient.calls.append(("invoke_work_iqmcp", {"input": input, "headers": headers}))
        FakeClient.mcp_timeouts.append(timeout)
        if FakeClient.error is not None:
            raise FakeClient.error
        status, response_headers, text = FakeClient.mcp(input, headers)
        response_hook(types.SimpleNamespace(status=status, headers=response_headers, text=text),
                      response_headers)
        if status >= 300:
            raise ConnectorException("POST", RUNTIME_URL + "/mcp", status, text)
        return json.loads(text) if text else None

    def __getattr__(self, name):
        async def call(**kwargs):
            FakeClient.calls.append((name, kwargs))
            if name == "close" and FakeClient.close_error is not None:
                raise FakeClient.close_error
            if FakeClient.error is not None:
                raise FakeClient.error
            return FakeClient.result
        return call


def _install_stubs():
    fabric, functions = types.ModuleType("fabric"), types.ModuleType("fabric.functions")

    class UserDataFunctions:
        def generic_connection(self, **_kwargs):
            return lambda function: function

        def streaming_function(self):
            return lambda function: function

    class StreamResponse:
        def __init__(self, body, media_type=None, status_code=200, headers=None):
            self.body, self.media_type, self.status_code = body, media_type, status_code
            self.headers = headers or {}

    functions.UserDataFunctions, functions.StreamResponse = UserDataFunctions, StreamResponse
    functions.FabricItem = type("FabricItem", (), {})
    fabric.functions = functions
    sys.modules["fabric"], sys.modules["fabric.functions"] = fabric, functions

    connectors = types.ModuleType("azure.connectors")
    connectors.ConnectorException = ConnectorException
    sys.modules["azure.connectors"] = connectors
    clients = {
        "office365_users": "Office365UsersClient", "sharepoint_online": "SharePointOnlineClient",
        "office365": "Office365Client", "excel_online_business": "ExcelOnlineBusinessClient",
        "teams": "TeamsClient", "onedrive_for_business": "OneDriveForBusinessClient",
        "office365_groups": "Office365GroupsClient", "microsoft_forms": "MicrosoftFormsClient",
        "planner": "PlannerClient", "azure_ad": "AzureADClient", "kusto": "KustoClient",
        "visual_studio_team_services": "VisualStudioTeamServicesClient",
        "workiqmcp": "WorkiqmcpClient",
    }
    for module_name, class_name in clients.items():
        module = types.ModuleType(f"azure.connectors.{module_name}")
        setattr(module, class_name, FakeClient)
        sys.modules[module.__name__] = module


def _load_function_app():
    _install_stubs()
    spec = importlib.util.spec_from_file_location("acn_test_function_app", ROOT / "function_app.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# Stubs live only for this module's tests so they don't leak into other test files.
_modules = patch.dict(sys.modules)
app = None


def setUpModule():
    global app
    _modules.start()
    app = _load_function_app()


def tearDownModule():
    _modules.stop()


def _invoke(slug, operation, **input_data):
    payload = {"operation": operation, "input": {"connectionRuntimeUrl": RUNTIME_URL, **input_data}}
    response = asyncio.run(getattr(app, f"rayfin_{slug}_v1")(payload))
    return response.status_code, b"".join(response.body).decode("utf-8")


def _error(response):
    """Asserts the UDFInvokeResponse error envelope and returns its error object."""
    status, body = response
    assert status == 200, status
    parsed = json.loads(body)
    assert parsed["status"] in ("BadRequest", "Timeout", "Failed"), parsed
    error = parsed["error"]
    [udf_error] = parsed["errors"]
    assert udf_error["subErrorCode"] == error["code"], parsed
    assert udf_error["message"] == error["message"], parsed
    assert udf_error["properties"] == error, parsed
    return error


class AcnAdapterTests(unittest.TestCase):
    def setUp(self):
        FakeClient.calls, FakeClient.tokens, FakeClient.result, FakeClient.error = [], [], {"value": []}, None
        FakeClient.close_error = None
        app._acn_clients.clear()

    def test_every_connector_is_registered_and_exposed(self):
        self.assertEqual(set(app._ACN_CONNECTORS), set(SLUGS))
        for slug in SLUGS:
            self.assertTrue(callable(getattr(app, f"rayfin_{slug}_v1")))
            self.assertTrue(getattr(app, f"_{slug.upper()}_OPERATIONS"))

    def test_dispatch_passes_upstream_json_through(self):
        FakeClient.result = {"value": [{"Title": "a"}]}
        status, body = _invoke("sharepointonline", "getItemsAsync",
                               siteUrl="https://contoso.sharepoint.com/sites/x", listName="Tasks", top=5)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {"value": [{"Title": "a"}]})
        method, kwargs = FakeClient.calls[0]
        self.assertEqual(method, "list_items")
        self.assertEqual(kwargs["dataset"], "https://contoso.sharepoint.com/sites/x")
        self.assertEqual(kwargs["table"], "Tasks")
        self.assertEqual(kwargs["top"], 5)

    def test_null_result_returns_json_null(self):
        FakeClient.result = None
        self.assertEqual(_invoke("teams", "getAllChannelsForTeamAsync", teamId="t1"), (200, "null"))

    def test_query_numbers_are_typed(self):
        _invoke("office365", "getEventsCalendarViewAsync", calendarId="c1",
                startDateTimeUtc="2026-01-01T00:00:00Z", endDateTimeUtc="2026-01-02T00:00:00Z", top=5)
        _, kwargs = FakeClient.calls[0]
        self.assertEqual(kwargs["top"], 5)
        self.assertEqual(kwargs["calendar_id"], "c1")

    def test_owner_wide_reads_dispatch(self):
        _invoke("office365", "calendarGetTablesAsync")
        _invoke("office365", "getEmailsAsync", top=3)
        _invoke("teams", "getMessagesFromChatAsync", chatId="19:abc")
        _invoke("onedriveforbusiness", "getFileMetadataByPathAsync", path="/Shared/a.xlsx")
        self.assertEqual(FakeClient.calls[0], ("list_calendar_get_tables", {}))
        self.assertEqual(FakeClient.calls[1][0], "list_emails")
        self.assertEqual(FakeClient.calls[1][1]["include_attachments"], False)
        self.assertEqual(FakeClient.calls[1][1]["top"], 3)
        self.assertEqual(FakeClient.calls[2][1]["chat_id"], "19:abc")
        self.assertEqual(FakeClient.calls[3], ("get_file_metadata_by_path", {"path": "/Shared/a.xlsx"}))

    def test_post_bodies_use_wire_names(self):
        _invoke("azuread", "checkMemberGroupsAsync", userId="u1", groupIds=["g1"])
        self.assertEqual(FakeClient.calls[0][1], {"id": "u1", "input": {"groupIds": ["g1"]}})

    def assertBadRequest(self, response, pattern):
        error = _error(response)
        self.assertEqual((error["code"], error["category"], error["details"]), ("BadRequest", "query", "400"))
        self.assertRegex(error["message"], pattern)

    def test_missing_required_field_returns_400(self):
        self.assertBadRequest(
            _invoke("sharepointonline", "getItemsAsync", siteUrl="https://contoso.sharepoint.com"),
            "listName")
        self.assertEqual(FakeClient.calls, [])

    def test_unknown_operation_lists_supported(self):
        self.assertBadRequest(_invoke("planner", "deleteBucketAsync"), "listMyTasksAsync")

    def test_owner_writes_dispatch(self):
        _invoke("office365", "sendEmailAsync", request={"To": "a@b.c", "Subject": "s"})
        _invoke("office365", "replyToAsync", messageId="m1", request={"Body": "hi"})
        _invoke("teams", "postMessageToConversationAsync", poster="Flow bot",
                location="Channel", request={"recipient": {"groupId": "g"}})
        _invoke("onedriveforbusiness", "createFileAsync", folderPath="/Docs",
                name="a.txt", content="aGVsbG8=")
        _invoke("onedriveforbusiness", "copyDriveFileAsync", fileId="f1",
                destination="/Backup/a.txt", overwrite=True)
        self.assertEqual(FakeClient.calls[0],
                         ("send_email", {"input": {"To": "a@b.c", "Subject": "s"}}))
        self.assertEqual(FakeClient.calls[1], ("reply_to", {
            "message_id": "m1", "input": {"Body": "hi"}, "mailbox_address": None}))
        self.assertEqual(FakeClient.calls[2], ("post_message_to_conversation", {
            "poster": "Flow bot", "location": "Channel", "input": {"recipient": {"groupId": "g"}}}))
        self.assertEqual(FakeClient.calls[3], ("create_file", {
            "folder_path": "/Docs", "name": "a.txt", "input": b"hello"}))
        self.assertEqual(FakeClient.calls[4][1]["overwrite"], True)

    def test_create_file_rejects_non_base64_content(self):
        response = _invoke("onedriveforbusiness", "createFileAsync",
                           folderPath="/Docs", name="a.txt", content="not base64!")
        self.assertBadRequest(response, "base64")
        self.assertEqual(FakeClient.calls, [])

    def test_create_file_accepts_empty_content_but_not_missing(self):
        _invoke("onedriveforbusiness", "createFileAsync", folderPath="/Docs", name="empty.txt", content="")
        self.assertEqual(FakeClient.calls[0][1]["input"], b"")
        self.assertBadRequest(
            _invoke("onedriveforbusiness", "createFileAsync", folderPath="/Docs", name="a.txt"), "content")

    def test_top_must_be_positive(self):
        for value in (0, "0", -1, "abc", True, 1.5):
            with self.subTest(value=value):
                self.assertBadRequest(_invoke("office365groups", "listGroupsAsync", top=value), "top")
        self.assertEqual(FakeClient.calls, [])
        _invoke("office365groups", "listGroupsAsync", top=3)
        self.assertEqual(FakeClient.calls[0][1]["top"], 3)

    def test_boolean_flags_accept_string_false(self):
        for value, expected in (("false", False), ("False", False), ("0", False), ("true", True), (True, True)):
            with self.subTest(value=value):
                FakeClient.calls = []
                _invoke("azuread", "getMemberGroupsAsync", userId="u1", securityEnabledOnly=value)
                self.assertEqual(FakeClient.calls[0][1]["input"], {"securityEnabledOnly": expected})

    def test_delegated_connector_writes_dispatch(self):
        site = "https://contoso.sharepoint.com/sites/x"
        _invoke("sharepointonline", "postItemAsync", siteUrl=site, listName="Tasks", item={"Title": "a"})
        _invoke("sharepointonline", "patchItemAsync", siteUrl=site, listName="Tasks", id=7, item={"Title": "b"})
        _invoke("sharepointonline", "getItemAttachmentsAsync", siteUrl=site, listName="Tasks", id=7)
        _invoke("excelonlinebusiness", "addRowAsync", source="me", driveId="d", fileId="f",
                tableName="T", item={"A": 1})
        _invoke("office365groups", "updateCalendarEventAsync", groupId="g", eventId="e", request={"subject": "x"})
        _invoke("planner", "assignUsersAsync", taskId="t", request={"assignments": "u1;u2"})
        self.assertEqual(FakeClient.calls[0], ("post_item", {
            "dataset": site, "table": "Tasks", "input": {"Title": "a"}}))
        self.assertEqual(FakeClient.calls[1], ("patch_item", {
            "dataset": site, "table": "Tasks", "id": 7, "input": {"Title": "b"}}))
        self.assertEqual(FakeClient.calls[2], ("list_item_attachments", {
            "dataset": site, "table": "Tasks", "item_id": "7"}))
        self.assertEqual(FakeClient.calls[3], ("add_row", {
            "source": "me", "drive": "d", "file": "f", "table": "T", "input": {"A": 1}}))
        self.assertEqual(FakeClient.calls[4], ("update_calendar_event", {
            "group_id": "g", "event": "e", "input": {"subject": "x"}}))
        self.assertEqual(FakeClient.calls[5], ("assign_users", {"id": "t", "input": {"assignments": "u1;u2"}}))

    def test_sharepoint_item_ids_reject_lossy_coercion_before_dispatch(self):
        for operation in ("getItemAsync", "patchItemAsync", "deleteItemAsync"):
            for value in (7.9, True, False, "7.9", float("inf"), float("nan")):
                with self.subTest(operation=operation, value=value):
                    FakeClient.calls = []
                    self.assertBadRequest(
                        _invoke("sharepointonline", operation,
                                siteUrl="https://contoso.sharepoint.com/sites/x", listName="Tasks",
                                id=value, item={"Title": "updated"}),
                        "id")
                    self.assertEqual(FakeClient.calls, [])

    def test_sharepoint_item_ids_preserve_integer_inputs(self):
        for operation in ("getItemAsync", "patchItemAsync", "deleteItemAsync"):
            for value in (0, 7, "7", 7.0):
                with self.subTest(operation=operation, value=value):
                    FakeClient.calls = []
                    _invoke("sharepointonline", operation,
                            siteUrl="https://contoso.sharepoint.com/sites/x", listName="Tasks",
                            id=value, item={"Title": "updated"})
                    self.assertEqual(len(FakeClient.calls), 1)
                    actual = FakeClient.calls[0][1]["id"]
                    self.assertIs(type(actual), int)
                    self.assertEqual(actual, int(value))

    def test_office365users_uses_shared_adapter(self):
        _invoke("office365users", "searchUserAsync", searchTerm="ada", top=5, isSearchTermRequired=False)
        self.assertEqual(FakeClient.calls[0], ("list_search_user", {
            "search_term": "ada", "top": 5, "is_search_term_required": False}))
        self.assertIn(("office365users", RUNTIME_URL), app._acn_clients)
        self.assertBadRequest(_invoke("office365users", "managerAsync"), "userId")

    def test_every_connector_honours_caller_access_token(self):
        ids = {"teamId": "t", "userId": "u", "source": "me", "driveId": "d", "fileId": "f", "groupId": "g"}
        operations = {
            "office365users": "myProfileAsync", "sharepointonline": "getDataSetsAsync",
            "office365": "getRoomListsAsync", "excelonlinebusiness": "getTablesAsync",
            "teams": "getAllChannelsForTeamAsync", "onedriveforbusiness": "getFileMetadataAsync",
            "office365groups": "listGroupsAsync", "microsoftforms": "listFormsAsync",
            "planner": "listMyTasksAsync", "azuread": "getGroupAsync",
            "kusto": "listKustoResultsSchemaAsync",
            "visualstudioteamservices": "listAccountsAsync",
            "workiqmcp": "listToolsAsync",
        }
        self.assertEqual(set(operations), set(SLUGS))
        for slug, operation in operations.items():
            with self.subTest(slug=slug):
                FakeClient.calls, FakeClient.tokens = [], []
                status, _ = _invoke(slug, operation, accessToken="caller-token", **ids, **KUSTO)
                self.assertEqual(status, 200)
                self.assertEqual(FakeClient.tokens[0].token, "caller-token")
                self.assertEqual(FakeClient.calls[-1], ("close", {}))
        self.assertEqual(app._acn_clients, {})

    def test_kusto_operations_send_wire_bodies(self):
        _invoke("kusto", "listKustoResultsAsync", **KUSTO)
        _invoke("kusto", "listKustoShowCommandResultsAsync", **{**KUSTO, "csl": " .show tables"})
        _invoke("kusto", "listKustoResultsSchemaAsync", **KUSTO)
        _invoke("kusto", "runKustoQueryAndVisualizeResultsAsync", **KUSTO, chartType="Pie Chart")
        self.assertEqual(FakeClient.calls, [
            ("begin_list_kusto_results", {"input": KUSTO}),
            ("begin_list_kusto_show_command_results", {"input": {**KUSTO, "csl": " .show tables"}}),
            ("list_kusto_results_schema", {"input": KUSTO}),
            ("begin_run_kusto_query_and_visualize_results", {"input": {**KUSTO, "chartType": "Pie Chart"}}),
        ])
        self.assertEqual(app._ACN_CONNECTORS["kusto"], ("azure.connectors.kusto", "KustoClient"))

    def test_kusto_rejects_invalid_input_before_dispatch(self):
        cases = (
            ("listKustoResultsAsync", {**KUSTO, "db": ""}, "'db'"),
            ("listKustoResultsAsync", {**KUSTO, "csl": 5}, "csl"),
            ("listKustoShowCommandResultsAsync", KUSTO, r"\.show"),
            ("runKustoQueryAndVisualizeResultsAsync", KUSTO, "chartType"),
            ("runKustoQueryAndVisualizeResultsAsync", {**KUSTO, "chartType": "Line"}, "Pie Chart"),
        )
        for operation, data, pattern in cases:
            with self.subTest(operation=operation, pattern=pattern):
                self.assertBadRequest(_invoke("kusto", operation, **data), pattern)
        self.assertEqual(FakeClient.calls, [])

    def test_azure_devops_operations_send_sdk_arguments(self):
        _invoke("visualstudioteamservices", "listAccountsAsync")
        _invoke("visualstudioteamservices", "listTeamMembersAsync", **ADO, team="Core")
        _invoke("visualstudioteamservices", "searchWorkItemsAsync", **ADO, searchText="bug", top="5",
                includeFacets="false")
        _invoke("visualstudioteamservices", "listWorkItemsAsync", **ADO, workItemIds=[1, "2"])
        _invoke("visualstudioteamservices", "getPipelineRunAsync", **ADO, pipelineId="3", runId=4)
        _invoke("visualstudioteamservices", "createWorkItemAsync", **ADO, workItemType="Task",
                request={"title": "Demo", "priority": 2})
        _invoke("visualstudioteamservices", "updateWorkItemAsync", account="contoso", workItemId="9",
                request={"title": "Renamed"})
        _invoke("visualstudioteamservices", "createWorkItemCommentAsync", **ADO, workItemId=9, text="hi")
        self.assertEqual(FakeClient.calls, [
            ("list_accounts", {}),
            ("list_team_members", {**ADO, "team": "Core"}),
            ("search_work_items", {**ADO, "input": {"searchText": "bug", "$top": 5, "includeFacets": False}}),
            ("list_work_items", {**ADO, "work_item_ids": "1,2", "work_item_type": None}),
            ("get_pipeline_run", {**ADO, "pipeline_id": 3, "run_id": 4}),
            ("create_work_item", {**ADO, "type_": "Task", "input": {"title": "Demo", "priority": 2},
                                  "should_return_all_fields": False}),
            ("update_work_item", {"account": "contoso", "id": "9", "input": {"title": "Renamed"},
                                  "project": None, "type_": None}),
            ("create_work_item_comment", {**ADO, "work_item_id": 9, "input": {"text": "hi"}}),
        ])
        self.assertEqual(app._ACN_CONNECTORS["visualstudioteamservices"], (
            "azure.connectors.visual_studio_team_services", "VisualStudioTeamServicesClient"))

    def test_azure_devops_rejects_invalid_input_before_dispatch(self):
        cases = (
            ("listProjectsAsync", {}, "'account'"),
            ("listTeamsAsync", {"account": "contoso"}, "'project'"),
            ("getBuildAsync", {**ADO, "buildId": "1.5"}, "buildId"),
            ("getBuildAsync", {**ADO, "buildId": True}, "buildId"),
            ("listWorkItemsAsync", {**ADO, "workItemIds": "1,x"}, "workItemIds"),
            ("searchWorkItemsAsync", ADO, "searchText"),
            ("createWorkItemAsync", {**ADO, "workItemType": "Task", "request": {"priority": 1}}, "title"),
            ("updateWorkItemAsync", {**ADO, "workItemId": 1, "request": "x"}, "request"),
            ("createWorkItemCommentAsync", {**ADO, "workItemId": 1}, "'text'"),
            ("deleteWorkItemAsync", ADO, "listAccountsAsync"),
        )
        for operation, data, pattern in cases:
            with self.subTest(operation=operation, pattern=pattern):
                self.assertBadRequest(_invoke("visualstudioteamservices", operation, **data), pattern)
        self.assertEqual(FakeClient.calls, [])

    def test_long_running_operations_await_the_poller(self):
        from azure.core.polling import AsyncLROPoller

        class Poller(AsyncLROPoller):
            def __init__(self, outcome, delay=0):
                self.outcome, self.delay = outcome, delay

            async def result(self, timeout=None):
                await asyncio.sleep(self.delay)
                return self.outcome

        FakeClient.result = Poller({"value": [{"State": "TEXAS"}]})
        status, body = _invoke("kusto", "listKustoResultsAsync", **KUSTO)
        self.assertEqual((status, json.loads(body)), (200, {"value": [{"State": "TEXAS"}]}))

        FakeClient.result = Poller(None, delay=1)
        with patch.object(app, "_ACN_LRO_TIMEOUT_SECONDS", 0.01), self.assertLogs(level="WARNING"):
            error = _error(_invoke("kusto", "listKustoResultsAsync", **KUSTO))
        self.assertEqual((error["code"], error["details"]), ("Timeout", "504"))

    def test_outlook_include_attachments_is_opt_in(self):
        _invoke("office365", "getEmailsAsync")
        _invoke("office365", "getEmailsAsync", includeAttachments=True)
        _invoke("office365", "getEmailAsync", messageId="m1", includeAttachments="false")
        _invoke("office365", "getEmailAsync", messageId="m1", includeAttachments="true")
        self.assertEqual([kwargs["include_attachments"] for _, kwargs in FakeClient.calls],
                         [False, True, False, True])

    def test_missing_operation_and_runtime_url_return_400(self):
        def run(payload):
            response = asyncio.run(app.rayfin_planner_v1(payload))
            return response.status_code, b"".join(response.body).decode("utf-8")
        self.assertBadRequest(run({"input": {"connectionRuntimeUrl": RUNTIME_URL}}), "operation")
        self.assertBadRequest(run({"operation": "listMyTasksAsync", "input": {}}), "connectionRuntimeUrl")

    def test_sharepoint_get_item_reads_id_not_reserved_item_id(self):
        site = "https://contoso.sharepoint.com/sites/x"
        _invoke("sharepointonline", "getItemAsync", siteUrl=site, listName="Tasks", id=0)
        self.assertEqual(FakeClient.calls[0], ("get_item", {"dataset": site, "table": "Tasks", "id": 0}))
        self.assertBadRequest(
            _invoke("sharepointonline", "getItemAsync", siteUrl=site, listName="Tasks", itemId=7), "'id'")

    def test_transport_and_unexpected_errors_map_without_leaking(self):
        cases = (
            (asyncio.TimeoutError(), "Timeout", "network", "504"),
            (app.aiohttp.ClientConnectionError("leaks /apim/x/connection-id"),
             "ConnectorUnreachable", "network", "502"),
            (RuntimeError("leaks /apim/x/connection-id"), "InternalError", "unknown", "RuntimeError"),
        )
        for exc, code, category, details in cases:
            with self.subTest(error=type(exc).__name__):
                FakeClient.error = exc
                with self.assertLogs(level="WARNING") as logs:
                    response = _invoke("planner", "listMyTasksAsync")
                error = _error(response)
                self.assertEqual((error["code"], error["category"], error["details"]), (code, category, details))
                self.assertIn("listMyTasksAsync", error["message"])
                self.assertNotIn("connection-id", response[1] + "\n".join(logs.output))

    def test_error_responses_carry_udf_status_header(self):
        response = asyncio.run(app.rayfin_planner_v1({"input": {"connectionRuntimeUrl": RUNTIME_URL}}))
        self.assertEqual(response.headers, {"x-fabric-udf-status": "BadRequest"})
        self.assertEqual(response.media_type, "application/json")

    def _invoke_transcript_content(self, status, text, headers=None):
        http = _TranscriptHttp(status, text, headers)
        with patch.object(FakeClient, "http_client", http, create=True), \
                patch.object(FakeClient, "_connection_runtime_url", RUNTIME_URL, create=True):
            response = _invoke("teams", "getMeetingTranscriptContentAsync",
                               meetingId="MSo/a=b", transcriptId="t/1")
        return http, response

    def test_transcript_content_requests_vtt_and_wraps_it(self):
        vtt = "WEBVTT\r\n\r\n00:00:01.000 --> 00:00:02.000\r\n<v A>hi</v>\r\n"
        http, (status, body) = self._invoke_transcript_content(200, vtt, {"Content-Type": "text/vtt"})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {"content": vtt, "contentType": "text/vtt"})
        [(method, url, request_body, kwargs)] = http.calls
        self.assertEqual((method, request_body), ("GET", None))
        self.assertEqual(url, RUNTIME_URL + "/v1.0/me/onlineMeetings/MSo%2Fa%3Db/transcripts/t%2F1/content"
                         "?$format=text/vtt")
        self.assertEqual(kwargs["headers"], {"Accept": "text/vtt"})
        self.assertEqual(FakeClient.calls, [])

    def test_transcript_content_maps_upstream_errors(self):
        graph_error = json.dumps({"error": {"code": "BadRequest", "message": "Invalid format '*/*' specified."}})
        with self.assertLogs(level="WARNING") as logs:
            _, response = self._invoke_transcript_content(422, graph_error)
        self.assertEqual(_error(response), {
            "message": "Invalid format '*/*' specified.", "code": "BadRequest", "category": "api",
            "details": "422"})
        self.assertNotIn("connection-id", response[1] + "\n".join(logs.output))

    def test_errors_map_to_udf_status_and_error_code(self):
        cases = (
            (ConnectorException(404, '{"error":{"code":"NotFound","message":"m"}}'),
             "BadRequest", "UserThrown"),
            (ConnectorException(403, '{"error":"forbidden"}'), "BadRequest", "UserThrown"),
            (ConnectorException(500, None), "Failed", "Http500"),
            (ConnectorException(None, None), "Failed", "Http502"),
            (asyncio.TimeoutError(), "Timeout", "Timeout"),
            (app.aiohttp.ClientConnectionError(), "Failed", "ConnectorUnreachable"),
            (RuntimeError(), "Failed", "InternalError"),
        )
        for exc, status, errorCode in cases:
            with self.subTest(error=repr(exc)):
                FakeClient.error = exc
                with self.assertLogs(level="WARNING"):
                    response = asyncio.run(app.rayfin_planner_v1(
                        {"operation": "listMyTasksAsync", "input": {"connectionRuntimeUrl": RUNTIME_URL}}))
                body = json.loads(b"".join(response.body))
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.headers, {"x-fabric-udf-status": status})
                self.assertEqual(body["status"], status)
                self.assertEqual(body["errors"][0]["errorCode"], errorCode)

    def test_connector_error_surfaces_upstream_message_without_leaking_connection(self):
        FakeClient.error = ConnectorException(403, '{"error":"forbidden"}')
        with self.assertLogs(level="WARNING") as logs:
            response = _invoke("onedriveforbusiness", "listFolderAsync", folderId="f1")
        self.assertEqual(_error(response), {
            "message": "forbidden", "code": "Http403", "category": "api", "details": "403"})
        self.assertNotIn("connection-id", response[1] + "\n".join(logs.output))
        self.assertIn("rayfin_onedriveforbusiness_v1", logs.output[0])

    def test_connector_error_reads_graph_style_error_and_truncates(self):
        long_message = "x" * 5000
        FakeClient.error = ConnectorException(
            404, json.dumps({"error": {"code": "ErrorItemNotFound", "message": long_message}}))
        with self.assertLogs(level="WARNING"):
            error = _error(_invoke("office365", "getEmailsAsync"))
        self.assertEqual((error["code"], error["category"], error["details"]), ("ErrorItemNotFound", "api", "404"))
        self.assertEqual(error["message"], "x" * app._MAX_ERROR_MESSAGE_LENGTH + "...")

    def test_connector_error_with_unparseable_body_uses_fallback(self):
        FakeClient.error = ConnectorException(500, "<html>leaks /apim/x/connection-id</html>")
        with self.assertLogs(level="WARNING"):
            response = _invoke("teams", "getAllChannelsForTeamAsync", teamId="t1")
        error = _error(response)
        self.assertEqual((error["code"], error["details"]), ("Http500", "500"))
        self.assertIn("getAllChannelsForTeamAsync", error["message"])
        self.assertNotIn("connection-id", response[1])

    def test_connector_error_without_status_maps_to_502(self):
        FakeClient.error = ConnectorException(None, None)
        with self.assertLogs(level="WARNING"):
            error = _error(_invoke("microsoftforms", "listFormsAsync"))
        self.assertEqual((error["code"], error["category"], error["details"]), ("Http502", "api", "502"))

    def test_unserializable_result_maps_to_internal_error(self):
        FakeClient.result = {"value": object()}
        with self.assertLogs(level="WARNING"):
            error = _error(_invoke("planner", "listMyTasksAsync"))
        self.assertEqual((error["code"], error["details"]), ("InternalError", "TypeError"))

    def test_clients_are_cached_per_connector_and_url(self):
        _invoke("planner", "listMyTasksAsync")
        _invoke("planner", "listMyTasksAsync")
        _invoke("office365groups", "listOwnedGroupsAsync")
        self.assertEqual(len(app._acn_clients), 2)

    def assertClientCreationFails(self, details, **input_data):
        with self.assertLogs(level="WARNING") as logs:
            response = _invoke("planner", "listMyTasksAsync", **input_data)
        error = _error(response)
        self.assertEqual((error["code"], error["category"], error["details"]), ("InternalError", "unknown", details))
        self.assertIn("planner", error["message"])
        self.assertNotIn("connection-id", response[1] + "\n".join(logs.output))
        self.assertEqual(app._acn_clients, {})

    def test_client_construction_failure_returns_error_envelope(self):
        boom = RuntimeError("leaks /apim/x/connection-id")
        for input_data in ({}, {"accessToken": "tok"}):
            with self.subTest(access_token=bool(input_data)), \
                    patch.object(app, "_new_acn_client", side_effect=boom):
                self.assertClientCreationFails("RuntimeError", **input_data)

    def test_token_provider_failure_returns_error_envelope(self):
        with patch.object(app, "_AcnAccessTokenCredential",
                          side_effect=ValueError("leaks /apim/x/connection-id")):
            self.assertClientCreationFails("ValueError", accessToken="tok")

    def test_missing_connector_module_returns_error_envelope(self):
        with patch.dict(sys.modules, {"azure.connectors.planner": None}):
            self.assertClientCreationFails("ModuleNotFoundError")

    def test_close_failure_is_logged_and_does_not_mask_result(self):
        FakeClient.result = {"value": [{"id": "t1"}]}
        FakeClient.close_error = RuntimeError("leaks /apim/x/connection-id")
        with self.assertLogs(level="WARNING") as logs:
            status, body = _invoke("planner", "listMyTasksAsync", accessToken="tok")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {"value": [{"id": "t1"}]})
        self.assertEqual(FakeClient.calls[-1], ("close", {}))
        self.assertIn("closing connector client", "\n".join(logs.output))
        self.assertNotIn("connection-id", "\n".join(logs.output))

    def test_metadata_and_archives_declare_every_function(self):
        expected = {f"rayfin_{slug}_v1" for slug in SLUGS} | {"rayfin_acn_v1"}
        metadata = json.loads((ROOT / "functions.metadata").read_text(encoding="utf-8"))
        names = {entry["name"] for entry in metadata}
        self.assertLessEqual(expected, names)
        source = (ROOT / "function_app.py").read_bytes().replace(b"\r\n", b"\n")
        for archive in ("Deploy.zip", "SourceCode.zip"):
            with zipfile.ZipFile(ROOT / archive) as zf:
                self.assertEqual(zf.read("function_app.py"), source)
                packed = json.loads(zf.read("fabric_lib/functions.metadata"))
                self.assertEqual(packed, metadata)


class WorkIqMcpTests(unittest.TestCase):
    def setUp(self):
        FakeClient.calls, FakeClient.tokens, FakeClient.error = [], [], None
        FakeClient.close_error, FakeClient.mcp, FakeClient.mcp_timeouts = None, _mcp_server, []
        app._acn_clients.clear()

    def serve(self, reply):
        # reply(message) answers the real request; the handshake uses _mcp_server.
        def server(message, headers):
            if message.get("method") in ("initialize", "notifications/initialized"):
                return _mcp_server(message, headers)
            return reply(message)
        FakeClient.mcp = server

    @staticmethod
    def result(message, result):
        return 200, {}, json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": result})

    def sent(self):
        return [(kwargs["input"], kwargs["headers"]) for _, kwargs in FakeClient.calls]

    def test_list_tools_runs_the_handshake_and_returns_the_result(self):
        tools = {"tools": [{"name": "search", "inputSchema": {"type": "object"}}], "nextCursor": "n2"}
        self.serve(lambda message: self.result(message, tools))
        status, body = _invoke("workiqmcp", "listToolsAsync", cursor="n1")
        self.assertEqual((status, json.loads(body)), (200, tools))
        (initialize, h1), (notification, h2), (request, h3) = self.sent()
        self.assertEqual(initialize["method"], "initialize")
        self.assertEqual(initialize["params"], {
            "protocolVersion": "2025-06-18", "capabilities": {},
            "clientInfo": {"name": "rayfin-udf", "version": "1"}})
        self.assertEqual(notification, {"jsonrpc": "2.0", "method": "notifications/initialized"})
        self.assertEqual((request["jsonrpc"], request["method"], request["params"]),
                         ("2.0", "tools/list", {"cursor": "n1"}))
        self.assertNotEqual(request["id"], initialize["id"])
        self.assertEqual(h1, {"Accept": "application/json, text/event-stream"})
        for headers in (h2, h3):
            self.assertEqual(headers, {"Accept": "application/json, text/event-stream",
                                       "Mcp-Session-Id": "session-1",
                                       "MCP-Protocol-Version": "2025-06-18"})
        self.assertTrue(all(0 < timeout <= app._ACN_LRO_TIMEOUT_SECONDS
                            for timeout in FakeClient.mcp_timeouts))

    def test_list_tools_without_cursor_sends_empty_params(self):
        _invoke("workiqmcp", "listToolsAsync")
        self.assertEqual(self.sent()[-1][0]["params"], {})

    def test_call_tool_passes_arguments_and_tool_errors_through(self):
        outcome = {"content": [{"type": "text", "text": "no access"}], "isError": True}
        self.serve(lambda message: self.result(message, outcome))
        status, body = _invoke("workiqmcp", "callToolAsync", name="search", arguments={"query": "q"})
        self.assertEqual((status, json.loads(body)), (200, outcome))
        self.assertEqual(self.sent()[-1][0]["params"], {"name": "search", "arguments": {"query": "q"}})

    def test_handshake_without_session_uses_negotiated_version(self):
        def server(message, headers):
            if message.get("method") == "initialize":
                return 200, {}, json.dumps({"jsonrpc": "2.0", "id": message["id"],
                                            "result": {"protocolVersion": "2025-03-26"}})
            return _mcp_server(message, headers)
        FakeClient.mcp = server
        _invoke("workiqmcp", "callToolAsync", name="search")
        _, headers = self.sent()[-1]
        self.assertNotIn("Mcp-Session-Id", headers)
        self.assertEqual(headers["MCP-Protocol-Version"], "2025-03-26")
        self.assertEqual(self.sent()[-1][0]["params"], {"name": "search"})

    def test_event_stream_bodies_are_parsed(self):
        tools = {"tools": [{"name": "search"}]}

        def server(message, headers):
            if "id" not in message:
                return 202, {}, ""
            result = ({"protocolVersion": "2025-06-18"} if message["method"] == "initialize" else tools)
            response = json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": result}, indent=1)
            data = "\n".join(f"data: {line}" for line in response.splitlines())
            progress = json.dumps({"jsonrpc": "2.0", "method": "notifications/progress"})
            return 200, {"Mcp-Session-Id": "sse-session", "Content-Type": "text/event-stream"}, (
                f": ping\n\nevent: message\ndata: {progress}\n\nid: 1\nevent: message\n{data}\n\n")
        FakeClient.mcp = server
        status, body = _invoke("workiqmcp", "listToolsAsync")
        self.assertEqual((status, json.loads(body)), (200, tools))
        self.assertEqual(self.sent()[-1][1]["Mcp-Session-Id"], "sse-session")

    def test_json_rpc_errors_surface_as_connector_errors(self):
        cases = (
            (-32602, "Unknown tool: nope", "BadRequest", "JsonRpc-32602", "400"),
            (-32603, "boom", "Failed", "JsonRpc-32603", "502"),
        )
        for code, message, udf_status, error_code, details in cases:
            with self.subTest(code=code):
                self.serve(lambda request: (200, {}, json.dumps({
                    "jsonrpc": "2.0", "id": request["id"], "error": {"code": code, "message": message}})))
                with self.assertLogs(level="WARNING"):
                    response = _invoke("workiqmcp", "callToolAsync", name="nope")
                self.assertEqual(json.loads(response[1])["status"], udf_status)
                self.assertEqual(_error(response), {
                    "message": message, "code": error_code, "category": "api", "details": details})

    def test_missing_or_mismatched_response_is_a_502(self):
        for reply in (
            lambda request: (200, {}, json.dumps({"jsonrpc": "2.0", "id": "other", "result": {}})),
            lambda request: (200, {}, ""),
            lambda request: (200, {}, json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": []})),
        ):
            self.serve(reply)
            with self.subTest(), self.assertLogs(level="WARNING"):
                error = _error(_invoke("workiqmcp", "listToolsAsync"))
            self.assertEqual((error["code"], error["details"]), ("InvalidMcpResponse", "502"))

    def test_invalid_session_id_stops_before_the_request(self):
        def server(message, headers):
            status, _, body = _mcp_server(message, headers)
            return status, {"Mcp-Session-Id": "bad id\r\nx"}, body
        FakeClient.mcp = server
        with self.assertLogs(level="WARNING"):
            error = _error(_invoke("workiqmcp", "listToolsAsync"))
        self.assertEqual(error["code"], "InvalidMcpResponse")
        self.assertEqual(len(FakeClient.calls), 1)

    def test_http_errors_map_without_leaking(self):
        FakeClient.mcp = lambda message, headers: (
            401, {}, json.dumps({"error": {"code": "Unauthorized", "message": "denied"}}))
        with self.assertLogs(level="WARNING") as logs:
            response = _invoke("workiqmcp", "listToolsAsync")
        self.assertEqual(_error(response), {
            "message": "denied", "code": "Unauthorized", "category": "api", "details": "401"})
        self.assertNotIn("/apim/", response[1] + "\n".join(logs.output))

    def test_invalid_input_is_rejected_before_any_call(self):
        cases = (
            ("callToolAsync", {}, "'name'"),
            ("callToolAsync", {"name": "  "}, "'name'"),
            ("callToolAsync", {"name": 5}, "'name'"),
            ("callToolAsync", {"name": "search", "arguments": ["q"]}, "'arguments'"),
            ("listToolsAsync", {"cursor": 5}, "'cursor'"),
        )
        for operation, data, pattern in cases:
            with self.subTest(operation=operation, data=data):
                error = _error(_invoke("workiqmcp", operation, **data))
                self.assertEqual((error["code"], error["details"]), ("BadRequest", "400"))
                self.assertRegex(error["message"], pattern)
        self.assertEqual(FakeClient.calls, [])


class _IdentityResponse:
    def __init__(self, status=200, body=None):
        self.status, self.body, self.released = status, body, False

    async def read(self):
        return b""

    async def json(self):
        return self.body

    def release(self):
        self.released = True


class AcnManagedIdentityCredentialTests(unittest.IsolatedAsyncioTestCase):
    SCOPE = "https://apihub.azure.com/.default"

    def setUp(self):
        self.response = _IdentityResponse(body={"access_token": "mi-token", "expires_on": "4102444800"})
        self.session = types.SimpleNamespace(get=AsyncMock(return_value=self.response))
        self.credential = app._AcnManagedIdentityCredential()
        for patcher in (
            patch.object(app, "_get_session", AsyncMock(return_value=self.session)),
            patch.dict(os.environ, {
                "IDENTITY_ENDPOINT": "http://127.0.0.1:41741/MSI/token",
                "IDENTITY_HEADER": "identity-header",
            }),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    async def test_gets_and_caches_the_function_identity_token(self):
        first = await self.credential.get_token(self.SCOPE)
        second = await self.credential.get_token(self.SCOPE)
        self.assertEqual((first.token, first.expires_on), ("mi-token", 4102444800))
        self.assertIs(second, first)
        self.assertTrue(self.response.released)
        self.session.get.assert_awaited_once_with(
            "http://127.0.0.1:41741/MSI/token",
            params={"resource": "https://apihub.azure.com", "api-version": "2019-08-01"},
            headers={"X-IDENTITY-HEADER": "identity-header"},
        )

    async def test_refreshes_five_minutes_before_expiry(self):
        for expires_on, fetches in ((1301, 0), (1300, 1)):
            with self.subTest(expires_on=expires_on):
                self.session.get.reset_mock()
                self.credential._tokens["https://apihub.azure.com"] = AccessToken("old", expires_on)
                with patch.object(app.time, "time", return_value=1000):
                    token = await self.credential.get_token(self.SCOPE)
                self.assertEqual(self.session.get.await_count, fetches)
                self.assertEqual(token.token, "mi-token" if fetches else "old")

    async def test_identity_failures_are_authentication_errors(self):
        cases = (
            ("unavailable", {"IDENTITY_ENDPOINT": ""}, None),
            ("status", {}, _IdentityResponse(status=500)),
            ("invalid token", {}, _IdentityResponse(body={"access_token": "t", "expires_on": "bad"})),
            ("transport", {}, ClientConnectionError("leaks http://127.0.0.1:41741/MSI/token")),
        )
        for name, env, outcome in cases:
            with self.subTest(name), patch.dict(os.environ, env):
                if isinstance(outcome, Exception):
                    self.session.get.side_effect = outcome
                elif outcome is not None:
                    self.session.get.return_value = outcome
                with self.assertRaises(ClientAuthenticationError) as caught:
                    await self.credential.get_token(self.SCOPE)
                self.assertNotIn("127.0.0.1", str(caught.exception))
                self.assertEqual(self.credential._tokens, {})


def _dispatch(connector, operation, **input_data):
    payload = {"operation": operation, "input": {"connectionRuntimeUrl": RUNTIME_URL, **input_data}}
    if connector is not None:
        payload["connector"] = connector
    response = asyncio.run(app.rayfin_acn_v1(payload))
    return response.status_code, b"".join(response.body).decode("utf-8")


class AcnSingleDispatchTests(unittest.TestCase):
    # One operation per connector, including owner-wide operations that the
    # legacy wrappers merge into their tables.
    OPERATIONS = (
        ("office365users", "myProfileAsync"), ("sharepointonline", "getDataSetsAsync"),
        ("office365", "getRoomListsAsync"), ("office365", "getEmailsAsync"),
        ("excelonlinebusiness", "getTablesAsync"), ("teams", "getAllChannelsForTeamAsync"),
        ("teams", "getMessagesFromChatAsync"), ("onedriveforbusiness", "getFileMetadataAsync"),
        ("office365groups", "listGroupsAsync"), ("microsoftforms", "listFormsAsync"),
        ("planner", "listMyTasksAsync"), ("azuread", "getGroupAsync"),
        ("kusto", "listKustoResultsSchemaAsync"), ("visualstudioteamservices", "listAccountsAsync"),
        ("workiqmcp", "listToolsAsync"),
    )
    IDS = {"teamId": "t", "userId": "u", "source": "me", "driveId": "d", "fileId": "f",
           "groupId": "g", "chatId": "19:abc", **KUSTO}

    def setUp(self):
        FakeClient.calls, FakeClient.tokens, FakeClient.result, FakeClient.error = [], [], {"value": [1]}, None
        FakeClient.close_error = None
        app._acn_clients.clear()

    def test_dispatch_covers_every_connector(self):
        self.assertEqual(set(app._ACN_DISPATCH), set(SLUGS))
        self.assertEqual({slug for slug, _ in self.OPERATIONS}, set(SLUGS))

    def test_dispatch_matches_legacy_function(self):
        for slug, operation in self.OPERATIONS:
            with self.subTest(slug=slug, operation=operation), \
                    patch("uuid.uuid4", return_value=uuid.UUID(int=1)):
                FakeClient.calls = []
                legacy = _invoke(slug, operation, accessToken="tok", **self.IDS)
                legacy_calls = FakeClient.calls
                FakeClient.calls = []
                routed = _dispatch({"slug": slug, "version": 1}, operation, accessToken="tok", **self.IDS)
                self.assertEqual(legacy[0], 200)
                self.assertEqual(routed, legacy)
                self.assertEqual(FakeClient.calls, legacy_calls)

    def test_dispatch_errors_match_legacy_function(self):
        legacy = _invoke("planner", "notAnOperation")
        self.assertEqual(_dispatch({"slug": "planner", "version": 1}, "notAnOperation"), legacy)

    def test_invalid_connector_is_rejected_before_any_client_call(self):
        cases = {
            "missing": None,
            "not an object": "planner",
            "unknown slug": {"slug": "nope", "version": 1},
            "non-string slug": {"slug": ["planner"], "version": 1},
            "unsupported version": {"slug": "planner", "version": 2},
            "string version": {"slug": "planner", "version": "1"},
            "bool version": {"slug": "planner", "version": True},
            "missing version": {"slug": "planner"},
        }
        for name, connector in cases.items():
            with self.subTest(name):
                error = _error(_dispatch(connector, "listMyTasksAsync", accessToken="tok"))
                self.assertEqual(error["code"], "BadRequest")
                self.assertIn("payload.connector", error["message"])
        self.assertEqual(FakeClient.calls, [])
        self.assertEqual(FakeClient.tokens, [])


if __name__ == "__main__":
    unittest.main()
