# Outside agents

Connect external agents (Claude Code or Codex in your terminal, ChatGPT, or any OAuth-capable MCP client) to your T3 Code environment over MCP to read projects/threads, launch and message threads, and monitor events.

## Quick setup

Open the command palette (`Cmd/Ctrl+K`) and run **Use T3 Code in another app (MCP)** (or open **Settings → Sharing & access**), pick your app, and follow the prompts.

- Cloud assistants (like ChatGPT or Claude) require **T3 Connect** enabled on the environment.
- To also reach other machines through the same connection, [link them](./remote-access.md#link-another-environment).
- On a headless host, run `t3 mcp url` to print the running server's MCP endpoint. Use `t3 mcp url --json` to also see whether the URL uses T3 Connect.
- To copy the raw MCP endpoint (`https://<environment-address>/mcp`) of the machine you are on, use **MCP URL** in **Settings → Sharing & access**: it is the T3 Connect address when the tunnel is on, otherwise a `localhost` or `https://` address. For a saved remote environment, open its menu in **Settings → Environments → Copy MCP URL**. OAuth requires `https://` or `localhost` (plain `http://` LAN/Tailscale addresses cannot complete OAuth).

### CLI clients and ChatGPT

- **Claude Code**:
  ```sh
  claude mcp add --transport http t3 https://<environment-address>/mcp
  claude mcp login t3   # add --no-browser on headless hosts
  ```
- **Codex**:
  ```sh
  codex mcp add t3 --url https://<environment-address>/mcp
  codex mcp login t3    # add --no-browser on headless hosts
  ```
- **ChatGPT / other OAuth MCP clients**: Add a custom remote MCP server pointing to `https://<environment-address>/mcp` with **OAuth** authentication (no client ID or secret needed).

## Approve access and permissions

The first time an outside agent connects, approve its sign-in page (via your T3 Connect account, an already-authorized browser, or a one-time pairing code from **Settings → Sharing & access** / `t3 auth pairing create`).

- **Read only**: Inspect projects, threads, providers, and models.
- **Supervised → Full access**: Also launch, message, and stop threads up to the granted permission mode. Managing [workflow runs](./workflows.md) or using approval-skipping agent modes requires **Full access** (or your policy's maximum mode).
- Sign-ins last **30 days**; revoke anytime in **Settings → Sharing & access**.

## Available tools and limits

Tools that act as a running T3 thread (`delegate_task`, `create_threads`, `request_secret`, `html_render`, `preview_*`, `device_*`, `t3_worktree_handoff`) only work for agents running **inside** T3 Code.

- Use `t3_thread_launch` + `t3_thread_wait` / `t3_thread_read` to run and follow work.
- T3 Code can't wake an outside agent when a run ends. The launch reply tells the agent how to wait for the run and any work it delegated. If you only want the thread started, or want the agent to stop waiting after a set time, say so.
- If a launch reply is lost, call `t3_thread_list` from the same session with the original `clientRequestId`, project and environment. Use `allProjects: true` for Scratch. An empty list can mean the launch is still in flight. Retrying `t3_thread_launch` can start work if the first request never arrived.
- Pass `projectId` or `threadId` explicitly (or `allProjects: true` on `t3_thread_list`).
- **MCP Events (`io.modelcontextprotocol/events`)**: Bots can poll, stream, or subscribe via HTTPS webhooks (up to 1-hour leases; latest 1,000 milestones buffered in memory) for turn, approval, guest, PR watch, and workflow events. For local webhook testing, set `T3CODE_MCP_WEBHOOK_ALLOWED_HOSTS=localhost,127.0.0.1` on the server.

## Host scripts (`t3 thread`)

On the server machine itself, drive threads directly without OAuth:

```sh
id=$(t3 thread start . "Find why the tests are slow")
t3 thread send "$id" "Now fix it" --wait
t3 thread send "$id" "Start over: review the diff" --fresh
t3 thread show "$id"
t3 thread configure "$id" --provider codex --model gpt-5.5
t3 thread settle "$id"
t3 thread list
```

- Pass `--worktree <base-branch>`, `--title` / `--generate-title`, `--provider <id> --model <slug>`, `--option id=value` (e.g. `reasoningEffort=high` for Codex, `effort=high` for Claude), or `-` to read the prompt from stdin.
- Without `--worktree`, a thread starts where the project's new threads do by default. Pass `--local` to start it in the project folder even when that default is a new worktree.
- `--wait` prints the reply and exits `1` on failure/stop or `2` when waiting for user input. Add `--json` for structured output including the thread ID.
- `t3 thread configure` prints a thread's provider and model. With `--provider` and `--model` (and `--option`), it saves them right away, as the `t3_thread_configure` tool does. A running turn keeps its model, and the next turn uses the new one. A running turn blocks a provider change.
- To start a fresh provider session in the same thread, pass `--fresh` to `t3 thread send`. The composer's `/clear` does not work here: `t3 thread send` passes it to the provider as ordinary message text.
- `t3 thread list` shows a thread that asked a question as `needs input`. `t3 thread send` answers that question instead of queuing a new turn. With `--fresh` it exits with an error until the question is answered.
- `t3 thread settle` moves a finished thread out of the active list, as Settle does in the app. A new message brings it back, or run `t3 thread unsettle`.
- `t3 thread show --json` gives each message `createdBy` (`user`, `agent`, or `system`), `creationSource`, and `senderThreadId`. `creationSource` records how the message reached the thread (`web`, `mobile`, `mcp`, `provider`, or `server`). For messages sent from the composer, the web and desktop apps use `web` and the mobile app uses `mobile`. The Nitro mobile trial uses `mobile` for new chats and `web` for follow-ups. `mcp` covers sends from another thread, an outside agent, or a `t3 thread` command. A person's answer to an agent's question can have `creationSource` set to `server`. A `null` `createdBy` or `creationSource` means that detail is unknown. A `null` `senderThreadId` means no thread on this machine is recorded as the sender. A sender on a linked machine is not shown.

## Send workflow warnings to an agent

Capture the thread ID inside the agent's shell when starting the workflow. Pass it to your program as an argument, for example `my-check --thread-id "$(t3 thread id)"`. The command reads `T3CODE_THREAD_ID` and fails outside a T3 agent shell. Treat the ID as an opaque string. Some threads have a UUID, others have a prefix or a longer ID.

On the server host, a workflow running as the T3 owner can send a warning directly. Use `-` to read the message from stdin.

```sh
t3 thread notify "$thread_id" "Build failed in the parser tests" --request-id "build-782:parser" --json
```

For a separate service, issue a dedicated bearer token on the host with `t3 auth session issue --scope threads:notify --label build-checks --ttl 30d --token-only`. Store it in the service's secret storage. This grant can send messages to writable threads across the environment and trigger provider work. It does not grant transcript access. The thread ID alone grants no access.

```python
import json, os, urllib.parse, urllib.request

target = urllib.parse.quote(os.environ["THREAD_ID"], safe="")
url = os.environ["T3_URL"].rstrip("/") + "/api/orchestration/threads/" + target + "/messages"
request = urllib.request.Request(url, data=json.dumps({
    "message": "Build failed in the parser tests",
    "clientRequestId": "build-782:parser",
    "mode": "auto",
}).encode(), headers={
    "Authorization": "Bearer " + os.environ["T3_NOTIFY_TOKEN"],
    "Content-Type": "application/json",
})
with urllib.request.urlopen(request, timeout=30) as response:
    print(json.load(response))
```

Use the server's base URL for `T3_URL`. The default `auto` mode starts an idle thread, steers a running turn when possible, or queues the warning. A pending question or approval stays unanswered. Use `queue` for a new turn or `steer` to require an active target. The CLI accepts the same modes through `--mode`.

Messages carry an `[External notification]` prefix. A successful response includes `threadId`, `messageId`, `runId`, `status`, and `delivery`. Acceptance does not guarantee that the agent has read the warning. For retries, reuse the same optional `clientRequestId` and message within a thread. Use a different ID for each distinct event. Messages are limited to 32,768 characters and request IDs to 256.

### Look up a thread title by ID

Use the `threads:read-title` scope to resolve a thread's title without granting transcript access. If the thread is a subagent, the response also identifies its parent thread and parent title.

On the server host:

```sh
t3 thread title "$thread_id" --json
```

For an external service, issue a bearer token with `--scope threads:read-title` (or repeat `--scope` to combine it with `threads:notify`):

```sh
t3 auth session issue --scope threads:read-title --label build-checks --ttl 30d --token-only
```

Then query `GET /api/orchestration/threads/{threadId}/title` with `Authorization: Bearer <token>`:

```json
{
  "threadId": "subagent-1",
  "title": "Run parser tests",
  "isSubagent": true,
  "parent": {
    "threadId": "parent-1",
    "title": "Fix parser regression"
  }
}
```

For top-level or forked threads, `isSubagent` is `false` and `parent` is `null`. For cross-environment delegated subagents, `parent` also includes `environmentId`.
