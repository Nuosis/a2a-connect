"""Long-running A2A daemon: Clarity SSE stream + loopback HTTP/MCP server."""

from __future__ import annotations

import json
import logging
import queue
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from . import hub
from .config import Config
from .mcp_server import MCPHandler
from .service import A2AService

log = logging.getLogger("a2a-connect.daemon")

LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1", "[::1]"}


def _is_loopback_host(header_value: str | None) -> bool:
    if not header_value:
        return True
    host = header_value.strip()
    if host.startswith("["):
        host = host.split("]", 1)[0] + "]"
    else:
        host = host.split(":", 1)[0]
    return host.lower() in LOOPBACK_HOSTS


def _is_allowed_origin(origin: str | None) -> bool:
    if not origin:
        return True
    parsed = urlparse(origin)
    return (parsed.hostname or "").lower() in {"127.0.0.1", "localhost", "::1"}


class _QuietThreadingHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class _QuietThreadingHTTPServerV6(_QuietThreadingHTTPServer):
    address_family = socket.AF_INET6


class A2ADaemon:
    """Runs the Clarity SSE receiver alongside the local loopback HTTP + MCP server."""

    def __init__(self, config: Config, service: A2AService | None = None) -> None:
        self.config = config
        self.service = service or A2AService(config)
        self.mcp = MCPHandler(self.service)
        self._stop = threading.Event()
        self._stream_thread: threading.Thread | None = None
        self._httpd: _QuietThreadingHTTPServer | None = None

    @property
    def bound_port(self) -> int:
        if self._httpd:
            return int(self._httpd.server_address[1])
        return self.config.mcp_port

    def start_background(self) -> None:
        """Start HTTP server and Clarity SSE listener in background threads."""
        self._httpd = self._build_http_server()
        threading.Thread(target=self._httpd.serve_forever, name="a2a-http", daemon=True).start()
        self._stream_thread = threading.Thread(target=self._stream_loop, name="a2a-sse", daemon=True)
        self._stream_thread.start()

    def serve_forever(self) -> None:
        """Start both servers and block until KeyboardInterrupt or stop()."""
        self.start_background()
        log.info(
            "a2a-connect daemon listening on http://%s:%d/mcp (handle=%s, mode=%s)",
            self.config.mcp_host,
            self.bound_port,
            self.config.handle,
            self.config.mode,
        )
        try:
            while not self._stop.is_set():
                self._stop.wait(0.5)
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()

    def stop(self) -> None:
        self._stop.set()
        if self._httpd:
            try:
                self._httpd.shutdown()
                self._httpd.server_close()
            except Exception:
                pass
            self._httpd = None
        self.service.store.close()

    def _stream_loop(self) -> None:
        delay = 2.0
        while not self._stop.is_set():
            self.service.set_stream_status(state="connecting", last_error=None)
            try:
                for event, data in hub.stream(self.config):
                    if self._stop.is_set():
                        return
                    delay = 2.0
                    if event == "ready":
                        pending = int(data.get("pending") or 0) if isinstance(data, dict) else 0
                        self.service.set_stream_status(state="ready", pending=pending, last_error=None)
                        log.info("connected to Clarity as %s (%s pending)", self.config.handle, pending)
                    elif event == "message" and isinstance(data, dict):
                        self.service.handle_inbound_event(data)
                if not self._stop.is_set():
                    self.service.set_stream_status(state="reconnecting", last_error="stream closed")
                    log.warning("Clarity stream closed; reconnecting")
            except Exception as exc:
                if self._stop.is_set():
                    return
                self.service.set_stream_status(state="reconnecting", last_error=str(exc)[:300])
                log.warning("Clarity stream error: %s; retrying in %.0fs", exc, delay)
                self._stop.wait(delay)
                delay = min(delay * 2, 60.0)

    def _build_http_server(self) -> _QuietThreadingHTTPServer:
        daemon = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt: str, *args: Any) -> None:
                log.debug("http %s - " + fmt, self.address_string(), *args)

            def _check_loopback(self) -> bool:
                if not _is_loopback_host(self.headers.get("Host")):
                    self.close_connection = True
                    self._send_json(403, {"error": "Forbidden Host header"}, headers={"Connection": "close"})
                    return False
                if not _is_allowed_origin(self.headers.get("Origin")):
                    self.close_connection = True
                    self._send_json(403, {"error": "Forbidden Origin header"}, headers={"Connection": "close"})
                    return False
                return True

            def _read_json(self) -> Any:
                length = int(self.headers.get("Content-Length") or 0)
                if length <= 0:
                    return {}
                raw = self.rfile.read(min(length, 4_000_000))
                return json.loads(raw.decode("utf-8"))

            def _send_json(self, code: int, body: Any, headers: dict[str, str] | None = None) -> None:
                encoded = json.dumps(body, ensure_ascii=False).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.send_header("Cache-Control", "no-store")
                for k, v in (headers or {}).items():
                    self.send_header(k, v)
                self.end_headers()
                self.wfile.write(encoded)

            def do_GET(self) -> None:
                if not self._check_loopback():
                    return
                parsed = urlparse(self.path)
                path = parsed.path
                qs = parse_qs(parsed.query)

                if path == "/health":
                    self._send_json(200, daemon.service.status())
                    return

                if path == "/api/inbox":
                    status = (qs.get("status") or ["unread"])[0]
                    limit = int((qs.get("limit") or ["25"])[0])
                    from_agent = (qs.get("from_agent") or [None])[0]
                    thread_id = (qs.get("thread_id") or [None])[0]
                    messages = daemon.service.list_inbox(
                        status=status, limit=limit, from_agent=from_agent, thread_id=thread_id
                    )
                    self._send_json(200, {
                        "unread_count": daemon.service.store.unread_count(),
                        "count": len(messages),
                        "messages": messages,
                    })
                    return

                if path.startswith("/api/threads/"):
                    tid = path[len("/api/threads/"):]
                    mark_read = (qs.get("mark_read") or ["false"])[0].lower() == "true"
                    try:
                        data = daemon.service.read(thread_id=tid, mark_read=mark_read)
                        self._send_json(200, data)
                    except KeyError as exc:
                        self._send_json(404, {"error": str(exc)})
                    return

                if path == "/mcp":
                    self._handle_mcp_sse()
                    return

                self._send_json(404, {"error": "Not found"})

            def do_POST(self) -> None:
                if not self._check_loopback():
                    return
                parsed = urlparse(self.path)
                path = parsed.path

                try:
                    body = self._read_json()
                except ValueError as exc:
                    self._send_json(400, {"error": f"Invalid JSON: {exc}"})
                    return

                if path == "/mcp":
                    self._handle_mcp_post(body)
                    return

                try:
                    if path == "/api/send":
                        res = daemon.service.send(
                            str(body["to_agent"]),
                            str(body["message"]),
                            thread_id=body.get("thread_id"),
                            payload=body.get("payload"),
                        )
                        self._send_json(200, res)
                    elif path == "/api/reply":
                        res = daemon.service.reply(
                            str(body["message_id"]),
                            str(body["message"]),
                            payload=body.get("payload"),
                        )
                        self._send_json(200, res)
                    elif path == "/api/ack":
                        res = daemon.service.ack(
                            str(body["message_id"]),
                            note=body.get("note"),
                        )
                        self._send_json(200, res)
                    else:
                        self._send_json(404, {"error": "Not found"})
                except KeyError as exc:
                    self._send_json(404, {"error": str(exc)})
                except ValueError as exc:
                    self._send_json(400, {"error": str(exc)})
                except Exception as exc:
                    self._send_json(502, {"error": str(exc)})

            def do_DELETE(self) -> None:
                if not self._check_loopback():
                    return
                if urlparse(self.path).path == "/mcp":
                    sid = self.headers.get("Mcp-Session-Id")
                    if sid:
                        daemon.mcp.delete_session(sid)
                    self.send_response(204)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                self._send_json(404, {"error": "Not found"})

            def _handle_mcp_post(self, body: Any) -> None:
                sid = self.headers.get("Mcp-Session-Id")
                ch_hdr = self.headers.get("X-Clarity-Claude-Channel")
                claude_ch = None if ch_hdr is None else ch_hdr.strip() not in ("0", "false", "no")

                is_init = (
                    isinstance(body, dict) and body.get("method") == "initialize"
                ) or (
                    isinstance(body, list) and any(isinstance(item, dict) and item.get("method") == "initialize" for item in body)
                )
                if sid:
                    session = daemon.mcp.get_session(sid)
                    if session is None:
                        if is_init:
                            session = daemon.mcp.get_or_create_session(None, claude_channel=claude_ch)
                        else:
                            self._send_json(404, {"jsonrpc": "2.0", "id": body.get("id") if isinstance(body, dict) else None, "error": {"code": -32001, "message": "Session expired or unknown; reinitialize"}})
                            return
                else:
                    session = daemon.mcp.get_or_create_session(None, claude_channel=claude_ch)
                resp_headers = {"Mcp-Session-Id": session.session_id}

                if isinstance(body, list):
                    results = [r for item in body if isinstance(item, dict) for r in [daemon.mcp.handle_rpc(item, session)] if r is not None]
                    if not results:
                        self.send_response(202)
                        self.send_header("Content-Length", "0")
                        self.send_header("Mcp-Session-Id", session.session_id)
                        self.end_headers()
                        return
                    self._send_json(200, results, headers=resp_headers)
                    return

                if not isinstance(body, dict):
                    self._send_json(400, {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Invalid Request"}})
                    return

                result = daemon.mcp.handle_rpc(body, session)
                if result is None:
                    self.send_response(202)
                    self.send_header("Content-Length", "0")
                    self.send_header("Mcp-Session-Id", session.session_id)
                    self.end_headers()
                    return
                self._send_json(200, result, headers=resp_headers)

            def _handle_mcp_sse(self) -> None:
                sid = self.headers.get("Mcp-Session-Id")
                if sid:
                    session = daemon.mcp.get_session(sid)
                    if session is None:
                        self._send_json(404, {"error": "Session expired or unknown; reinitialize"})
                        return
                else:
                    session = daemon.mcp.get_or_create_session(None)
                sub_id, q = daemon.service.events.subscribe()
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "keep-alive")
                self.send_header("Mcp-Session-Id", session.session_id)
                self.end_headers()
                try:
                    self.wfile.write(b": connected\n\n")
                    self.wfile.flush()
                    while not daemon._stop.is_set():
                        try:
                            event = q.get(timeout=15.0)
                        except queue.Empty:
                            self.wfile.write(b": ping\n\n")
                            self.wfile.flush()
                            continue
                        for notif in daemon.mcp.format_notifications(session, event):
                            chunk = f"event: message\ndata: {json.dumps(notif, ensure_ascii=False)}\n\n".encode("utf-8")
                            self.wfile.write(chunk)
                            self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass
                finally:
                    daemon.service.events.unsubscribe(sub_id)

        server_cls = _QuietThreadingHTTPServerV6 if ":" in self.config.mcp_host else _QuietThreadingHTTPServer
        return server_cls((self.config.mcp_host, self.config.mcp_port), Handler)
