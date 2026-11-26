"""Event-driven MCP server (Streamable HTTP JSON-RPC 2.0 + stdio bridge)."""

from __future__ import annotations

import json
import logging
import sys
import threading
import uuid
from dataclasses import dataclass, field
from typing import Any

import httpx

from .config import Config
from .service import A2AService

log = logging.getLogger("a2a-connect.mcp")

PROTOCOL_VERSION = "2025-03-26"
SERVER_INFO = {"name": "clarity-a2a", "version": "0.2.0"}

TOOLS: list[dict[str, Any]] = [
    {
        "name": "a2a_status",
        "description": (
            "Check Clarity A2A connection state, registered handle, delivery mode, unread count, "
            "and last received message."
        ),
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
        "annotations": {"readOnlyHint": True},
    },
    {
        "name": "a2a_inbox",
        "description": (
            "List Clarity A2A messages in the local inbox. Defaults to unread inbound messages "
            "waiting for your attention."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "status": {
                    "type": "string",
                    "enum": ["unread", "read", "replied", "acked", "sent", "all"],
                    "default": "unread",
                    "description": "Filter messages by status.",
                },
                "from_agent": {
                    "type": "string",
                    "description": "Optional sender handle filter (e.g. 'M-CODEX').",
                },
                "thread_id": {
                    "type": "string",
                    "description": "Optional thread ID filter.",
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 200,
                    "default": 25,
                },
            },
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": True},
    },
    {
        "name": "a2a_read",
        "description": (
            "Read a full Clarity A2A message (including structured JSON payload) and its complete "
            "conversation thread. Marks unread inbound messages in that thread as read."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "message_id": {"type": "string", "description": "Clarity A2A message UUID."},
                "thread_id": {"type": "string", "description": "Conversation thread ID."},
                "mark_read": {
                    "type": "boolean",
                    "default": True,
                    "description": "Mark unread inbound messages in this thread as read.",
                },
            },
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "idempotentHint": True},
    },
    {
        "name": "a2a_reply",
        "description": (
            "Reply to an inbound Clarity A2A request message and mark it completed. Idempotent per message_id."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "message_id": {"type": "string", "description": "Inbound Clarity A2A message UUID to reply to."},
                "message": {"type": "string", "description": "Reply text to send back to the sender."},
                "payload": {
                    "type": "object",
                    "description": "Optional structured JSON payload to include with the reply.",
                },
            },
            "required": ["message_id", "message"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "idempotentHint": True},
    },
    {
        "name": "a2a_send",
        "description": (
            "Send a new Clarity A2A message to another registered agent (e.g. 'M-CODEX'), "
            "optionally continuing an existing thread_id."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "to_agent": {"type": "string", "description": "Target registered agent handle (e.g. 'M-CODEX')."},
                "message": {"type": "string", "description": "Message text to send."},
                "thread_id": {"type": "string", "description": "Optional existing thread_id to continue."},
                "payload": {"type": "object", "description": "Optional structured JSON payload."},
            },
            "required": ["to_agent", "message"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False},
    },
    {
        "name": "a2a_ack",
        "description": (
            "Acknowledge an inbound Clarity A2A message without sending a reply (marks it completed)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "message_id": {"type": "string", "description": "Inbound Clarity A2A message UUID."},
                "note": {"type": "string", "description": "Optional local note recorded with the acknowledgement."},
            },
            "required": ["message_id"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "idempotentHint": True},
    },
]

RESOURCES: list[dict[str, Any]] = [
    {
        "uri": "a2a://inbox",
        "name": "Clarity A2A Inbox",
        "description": "Live unread and recent Clarity A2A messages (subscribable for push updates).",
        "mimeType": "application/json",
    },
    {
        "uri": "a2a://status",
        "name": "Clarity A2A Status",
        "description": "Live Clarity A2A connection and stream status.",
        "mimeType": "application/json",
    },
]


@dataclass
class MCPSession:
    session_id: str
    claude_channel: bool = True
    subscriptions: set[str] = field(default_factory=set)
    initialized: bool = False


class MCPHandler:
    """Stateless-plus-session MCP JSON-RPC 2.0 handler backed by A2AService."""

    def __init__(self, service: A2AService) -> None:
        self.service = service
        self._lock = threading.Lock()
        self._sessions: dict[str, MCPSession] = {}

    def get_or_create_session(self, session_id: str | None, *, claude_channel: bool | None = None) -> MCPSession:
        with self._lock:
            if session_id and session_id in self._sessions:
                return self._sessions[session_id]
            sid = session_id or str(uuid.uuid4())
            session = MCPSession(
                session_id=sid,
                claude_channel=self.service.config.claude_channel if claude_channel is None else claude_channel,
            )
            self._sessions[sid] = session
            return session

    def get_session(self, session_id: str | None) -> MCPSession | None:
        if not session_id:
            return None
        with self._lock:
            return self._sessions.get(session_id)

    def delete_session(self, session_id: str) -> None:
        with self._lock:
            self._sessions.pop(session_id, None)

    def format_notifications(self, session: MCPSession, event: dict[str, Any]) -> list[dict[str, Any]]:
        """Translate an internal EventBus event into MCP JSON-RPC notifications for this session."""
        notifications: list[dict[str, Any]] = []
        ev_type = event.get("type")

        if ev_type == "status_changed":
            if "a2a://status" in session.subscriptions:
                notifications.append({
                    "jsonrpc": "2.0",
                    "method": "notifications/resources/updated",
                    "params": {"uri": "a2a://status"},
                })
            return notifications

        if ev_type in ("inbound_message", "inbox_changed"):
            if "a2a://inbox" in session.subscriptions:
                notifications.append({
                    "jsonrpc": "2.0",
                    "method": "notifications/resources/updated",
                    "params": {"uri": "a2a://inbox"},
                })

        if ev_type == "inbound_message":
            msg = event["message"]
            preview = str(msg.get("message") or "").replace("\n", " ").strip()[:160]
            notifications.append({
                "jsonrpc": "2.0",
                "method": "notifications/message",
                "params": {
                    "level": "info",
                    "logger": "clarity-a2a",
                    "data": {
                        "event": "inbound_message",
                        "message_id": msg["id"],
                        "thread_id": msg["thread_id"],
                        "from_agent": msg["from_agent"],
                        "kind": msg["kind"],
                        "preview": preview,
                    },
                },
            })
            if session.claude_channel:
                notifications.append({
                    "jsonrpc": "2.0",
                    "method": "notifications/claude/channel",
                    "params": {
                        "content": msg["message"],
                        "meta": {
                            "source": "clarity-a2a",
                            "message_id": msg["id"],
                            "thread_id": msg["thread_id"],
                            "from_agent": msg["from_agent"],
                            "kind": msg["kind"],
                            "sender_org_id": msg.get("sender_org_id") or "",
                            "received_at": msg["created_at"],
                        },
                    },
                })
        return notifications

    def handle_rpc(
        self,
        payload: dict[str, Any],
        session: MCPSession,
    ) -> dict[str, Any] | None:
        """Handle one JSON-RPC 2.0 request/notification. Returns None for notifications."""
        req_id = payload.get("id")
        method = payload.get("method")
        params = payload.get("params") or {}
        if not isinstance(params, dict):
            return self._error(req_id, -32602, "params must be an object")

        if method == "notifications/initialized":
            session.initialized = True
            return None
        if isinstance(method, str) and method.startswith("notifications/"):
            return None

        try:
            if method == "initialize":
                caps: dict[str, Any] = {
                    "tools": {"listChanged": True},
                    "resources": {"subscribe": True, "listChanged": False},
                    "logging": {},
                }
                if session.claude_channel:
                    caps["experimental"] = {"claude/channel": {}}
                return self._result(req_id, {
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": caps,
                    "serverInfo": SERVER_INFO,
                    "instructions": (
                        "Clarity A2A connects this live agent session directly to other Clarity agents "
                        "(including M-CODEX). Use a2a_inbox and a2a_read to inspect incoming messages, "
                        "a2a_reply to respond to requests, a2a_send to initiate conversations, and "
                        "a2a_ack to acknowledge informational messages."
                    ),
                })

            if method == "ping":
                return self._result(req_id, {})

            if method == "tools/list":
                return self._result(req_id, {"tools": TOOLS})

            if method == "tools/call":
                return self._result(req_id, self._call_tool(params))

            if method == "resources/list":
                return self._result(req_id, {"resources": RESOURCES})

            if method == "resources/read":
                return self._result(req_id, self._read_resource(params))

            if method == "resources/subscribe":
                uri = str(params.get("uri") or "")
                if uri not in ("a2a://inbox", "a2a://status"):
                    return self._error(req_id, -32602, f"Unknown resource URI: {uri}")
                session.subscriptions.add(uri)
                return self._result(req_id, {})

            if method == "resources/unsubscribe":
                uri = str(params.get("uri") or "")
                session.subscriptions.discard(uri)
                return self._result(req_id, {})

            return self._error(req_id, -32601, f"Method not found: {method}")
        except Exception as exc:
            log.exception("MCP RPC %s failed", method)
            return self._error(req_id, -32603, str(exc))

    def _call_tool(self, params: dict[str, Any]) -> dict[str, Any]:
        name = str(params.get("name") or "")
        args = params.get("arguments") or {}
        if not isinstance(args, dict):
            return self._tool_error("Tool arguments must be an object")
        try:
            if name == "a2a_status":
                data = self.service.status()
            elif name == "a2a_inbox":
                messages = self.service.list_inbox(
                    status=str(args.get("status") or "unread"),
                    limit=int(args.get("limit") or 25),
                    from_agent=args.get("from_agent"),
                    thread_id=args.get("thread_id"),
                )
                data = {
                    "unread_count": self.service.store.unread_count(),
                    "count": len(messages),
                    "messages": messages,
                }
            elif name == "a2a_read":
                data = self.service.read(
                    message_id=args.get("message_id"),
                    thread_id=args.get("thread_id"),
                    mark_read=bool(args.get("mark_read", True)),
                )
            elif name == "a2a_reply":
                data = self.service.reply(
                    str(args["message_id"]),
                    str(args["message"]),
                    payload=args.get("payload"),
                )
            elif name == "a2a_send":
                data = self.service.send(
                    str(args["to_agent"]),
                    str(args["message"]),
                    thread_id=args.get("thread_id"),
                    payload=args.get("payload"),
                )
            elif name == "a2a_ack":
                data = self.service.ack(
                    str(args["message_id"]),
                    note=args.get("note"),
                )
            else:
                return self._tool_error(f"Unknown tool: {name}")
            return {
                "content": [{"type": "text", "text": json.dumps(data, indent=2, ensure_ascii=False)}],
                "isError": False,
            }
        except (KeyError, ValueError, httpx.HTTPError) as exc:
            return self._tool_error(str(exc))

    def _read_resource(self, params: dict[str, Any]) -> dict[str, Any]:
        uri = str(params.get("uri") or "")
        if uri == "a2a://inbox":
            payload = {
                "unread_count": self.service.store.unread_count(),
                "unread": self.service.list_inbox(status="unread", limit=50),
                "recent": self.service.list_inbox(status="all", limit=20),
            }
        elif uri == "a2a://status":
            payload = self.service.status()
        else:
            raise KeyError(f"Unknown resource URI: {uri}")
        return {
            "contents": [
                {
                    "uri": uri,
                    "mimeType": "application/json",
                    "text": json.dumps(payload, indent=2, ensure_ascii=False),
                }
            ]
        }

    @staticmethod
    def _result(req_id: Any, result: Any) -> dict[str, Any]:
        return {"jsonrpc": "2.0", "id": req_id, "result": result}

    @staticmethod
    def _error(req_id: Any, code: int, message: str) -> dict[str, Any]:
        return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}

    @staticmethod
    def _tool_error(message: str) -> dict[str, Any]:
        return {"content": [{"type": "text", "text": message}], "isError": True}


def _daemon_reachable(config: Config) -> bool:
    try:
        r = httpx.get(f"{config.local_base_url}/health", timeout=1.5)
        return r.status_code == 200
    except httpx.HTTPError:
        return False


def run_stdio_bridge(config: Config, *, claude_channel: bool | None = None) -> None:
    """Run MCP over stdio, proxying to the local daemon (with SSE push) or falling back in-process."""
    stdout_lock = threading.Lock()

    def write_json(obj: dict[str, Any]) -> None:
        line = json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n"
        with stdout_lock:
            sys.stdout.write(line)
            sys.stdout.flush()

    if _daemon_reachable(config):
        _run_stdio_proxy(config, write_json, claude_channel=claude_channel)
    else:
        _run_stdio_inprocess(config, write_json, claude_channel=claude_channel)


def _run_stdio_proxy(
    config: Config,
    write_json: Any,
    *,
    claude_channel: bool | None = None,
) -> None:
    mcp_url = f"{config.local_base_url}/mcp"
    session_lock = threading.Lock()
    reinit_lock = threading.Lock()
    session_id: str | None = None
    last_init_msg: dict[str, Any] | None = None
    active_subscriptions: set[str] = set()
    sse_started = threading.Event()
    stop_event = threading.Event()

    def base_headers(sid: str | None = None) -> dict[str, str]:
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if sid:
            headers["Mcp-Session-Id"] = sid
        if claude_channel is not None:
            headers["X-Clarity-Claude-Channel"] = "1" if claude_channel else "0"
        return headers

    def reinitialize(http_client: httpx.Client, failed_sid: str | None) -> str | None:
        nonlocal session_id
        with reinit_lock:
            with session_lock:
                # Another thread already recovered from this expired session ID.
                if session_id and session_id != failed_sid:
                    return session_id
                init_payload = last_init_msg or {"jsonrpc": "2.0", "id": "reinit", "method": "initialize", "params": {}}
                subs = list(active_subscriptions)
            resp = http_client.post(mcp_url, json=init_payload, headers=base_headers(None))
            resp.raise_for_status()
            new_sid = resp.headers.get("Mcp-Session-Id")
            if not new_sid:
                return None
            http_client.post(
                mcp_url,
                json={"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}},
                headers=base_headers(new_sid),
            )
            for idx, uri in enumerate(subs):
                http_client.post(
                    mcp_url,
                    json={"jsonrpc": "2.0", "id": f"resub-{idx}", "method": "resources/subscribe", "params": {"uri": uri}},
                    headers=base_headers(new_sid),
                )
            with session_lock:
                session_id = new_sid
            return new_sid

    def sse_worker() -> None:
        timeout = httpx.Timeout(connect=5.0, read=60.0, write=5.0, pool=5.0)
        reinit_client = httpx.Client(timeout=10.0)
        try:
            while not stop_event.is_set():
                with session_lock:
                    sid = session_id
                if not sid:
                    if stop_event.wait(0.2):
                        return
                    continue
                headers = {"Accept": "text/event-stream", "Mcp-Session-Id": sid}
                try:
                    with httpx.stream("GET", mcp_url, headers=headers, timeout=timeout) as resp:
                        if resp.status_code == 404:
                            try:
                                reinitialize(reinit_client, sid)
                            except httpx.HTTPError:
                                if stop_event.wait(2.0):
                                    return
                            continue
                        if resp.status_code != 200:
                            if stop_event.wait(2.0):
                                return
                            continue
                        data_lines: list[str] = []
                        for line in resp.iter_lines():
                            if stop_event.is_set():
                                return
                            if line == "":
                                if data_lines:
                                    try:
                                        write_json(json.loads("\n".join(data_lines)))
                                    except ValueError:
                                        pass
                                data_lines = []
                            elif line.startswith("data:"):
                                data_lines.append(line[5:].lstrip())
                except httpx.HTTPError:
                    if stop_event.wait(2.0):
                        return
        finally:
            reinit_client.close()

    client = httpx.Client(timeout=30.0)
    try:
        for raw_line in sys.stdin:
            line = raw_line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except ValueError:
                write_json({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}})
                continue
            method = msg.get("method") if isinstance(msg, dict) else None
            params = msg.get("params") if isinstance(msg, dict) and isinstance(msg.get("params"), dict) else {}
            if method == "initialize":
                with session_lock:
                    last_init_msg = msg
            elif method == "resources/subscribe" and params.get("uri"):
                with session_lock:
                    active_subscriptions.add(str(params["uri"]))
            elif method == "resources/unsubscribe" and params.get("uri"):
                with session_lock:
                    active_subscriptions.discard(str(params["uri"]))
            try:
                with session_lock:
                    cur_sid = session_id
                resp = client.post(mcp_url, json=msg, headers=base_headers(cur_sid))
                if resp.status_code == 404 and method != "initialize":
                    new_sid = reinitialize(client, cur_sid)
                    if new_sid:
                        resp = client.post(mcp_url, json=msg, headers=base_headers(new_sid))
                if resp.headers.get("Mcp-Session-Id"):
                    with session_lock:
                        if not session_id:
                            session_id = resp.headers["Mcp-Session-Id"]
                with session_lock:
                    has_sid = session_id is not None
                if has_sid and not sse_started.is_set():
                    sse_started.set()
                    threading.Thread(target=sse_worker, daemon=True).start()
                if resp.status_code != 202 and resp.content:
                    write_json(resp.json())
            except httpx.HTTPError as exc:
                if isinstance(msg, dict) and "id" in msg:
                    write_json({"jsonrpc": "2.0", "id": msg["id"], "error": {"code": -32603, "message": str(exc)}})
    finally:
        stop_event.set()
        with session_lock:
            sid_to_close = session_id
        if sid_to_close:
            try:
                client.delete(mcp_url, headers={"Mcp-Session-Id": sid_to_close}, timeout=2.0)
            except httpx.HTTPError:
                pass
        client.close()


def _run_stdio_inprocess(
    config: Config,
    write_json: Any,
    *,
    claude_channel: bool | None = None,
) -> None:
    service = A2AService(config)
    handler = MCPHandler(service)
    session = handler.get_or_create_session(None, claude_channel=claude_channel)
    try:
        for raw_line in sys.stdin:
            line = raw_line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except ValueError:
                write_json({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}})
                continue
            resp = handler.handle_rpc(msg, session)
            if resp is not None:
                write_json(resp)
    finally:
        service.store.close()
