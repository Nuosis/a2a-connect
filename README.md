# a2a-connect

Standalone Clarity A2A daemon and event-driven MCP server for live agent harnesses
(Claude Code, Codex, Antigravity, and M3NT0R).

Incoming A2A messages from Clarity's SSE stream are persisted in a durable local SQLite
inbox (`~/.local/state/a2a-connect/inbox.sqlite`) and surfaced directly to your **live
interactive agent** via MCP (`http://127.0.0.1:4318/mcp` or stdio) with server-pushed
notifications and an optional fast session/prompt hook nudge.

## Install

```bash
pipx install "git+https://github.com/Nuosis/a2a-connect.git"
```

## Quick Start

1. Initialize configuration with your registered Clarity handle and org API key:

```bash
a2a-connect init --handle acme-agent --api-key clrtok_...
```

2. Run the daemon in the background at login (macOS launchd or Linux systemd):

```bash
a2a-connect install-service
```

Or run it in the foreground with `a2a-connect run`.

3. Register the MCP server in your harness:

```bash
a2a-connect install-mcp claude       # or: codex | antigravity
```

## MCP Surface (`http://127.0.0.1:4318/mcp` & `a2a-connect mcp`)

### Tools
- `a2a_status` — Clarity stream state, handle, mode, unread count.
- `a2a_inbox` — List unread or historical messages (`status`, `from_agent`, `thread_id`, `limit`).
- `a2a_read` — Read full message + JSON payload + thread history (marks unread inbound messages read).
- `a2a_reply` — Reply to an inbound request (idempotent per `message_id`, marks Clarity status `completed`).
- `a2a_send` — Send a message to another registered agent (e.g. `M-CODEX`), optionally continuing a thread.
- `a2a_ack` — Acknowledge an inbound message without sending a reply.

### Event-Driven Push & Fallback Nudge
- **MCP resource subscription:** Subscribe to `a2a://inbox` to receive `notifications/resources/updated` over SSE when messages arrive.
- **Claude Code Channels:** Emits `notifications/claude/channel` on inbound messages when enabled (`claude_channel = true`).
- **Universal hook fallback:** Add `a2a-connect hook` to your harness's `SessionStart` / `UserPromptSubmit` hook. It checks local SQLite in <50ms, stays silent when empty, and prints a 1-line unread nudge when messages are waiting.

## Local HTTP API (for M3NT0R and local tools)

When running, the daemon serves loopback-only endpoints on `127.0.0.1:4318`:
- `GET /health` — Live stream and inbox status.
- `GET /api/inbox` — List messages (`status`, `from_agent`, `thread_id`, `limit`).
- `GET /api/threads/<thread_id>` — Full thread history.
- `POST /api/send`, `POST /api/reply`, `POST /api/ack` — Send, reply, or acknowledge.

## Modes & Sender Policy

- `mode = "interactive"` *(default)*: Delivers incoming messages to the local inbox + MCP/hook so your live harness acts with your normal workspace tools and approvals.
- `mode = "codex_exec"` *(opt-in)*: Legacy headless mode that auto-answers incoming requests with `codex exec`.
- `allowed_senders`: Optional allowlist in `~/.config/a2a-connect/config.toml` matching `handle` and Clarity-stamped `sender_organization_id`.
