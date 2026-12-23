# Antigravity ACP Provider

## Overview

The Antigravity provider lets people use the models Google Antigravity publishes in
opencode, with their own `agy` login. opencode starts the user's installed
`agy acp` and exposes the models that agent reports through the normal provider and
model catalog.

## How it works

With a regular model, OpenCode drives the loop: it asks the model for a response,
runs the OpenCode tools the model requests, and sends back their results. An ACP
agent already runs that loop and its own tools. OpenCode hands it the whole turn
instead of calling it as if it were a model that answers one request at a time.

1. You pick a model and send a message as usual. OpenCode looks at the model's provider:
   a regular provider uses the usual model API; an ACP provider gets the whole turn
   and runs its own tools.
2. OpenCode keeps one conversation and handles streaming, cancellation, and the
   approvals the agent asks for. It remembers where each ACP agent left off
   separately. If you switch back, that agent can pick up where it left off; if its
   saved state can't be used, OpenCode starts a fresh agent session and gives it
   the relevant conversation as context. It doesn't re-send an old prompt as a
   new request.
3. For another ACP agent, add an adapter that says what program to start, how to
   select a model if needed, and how to interpret the agent's tool information.
   The new adapter uses the same turn and recovery code.

Antigravity is the only built-in production adapter. Trusted user-level and
system-managed configuration documents (never project or remote configs) can also
register custom local ACP providers via `providers.<id>.acp.command`;
clients keep using the same model picker and session API.

## Enabling

The provider is gated behind the `antigravity` feature flag:

- `OPENCODE_FLAGS=antigravity`, or
- `"experimental": { "antigravity": true }` in `opencode.json`

Like standard OpenCode feature flags, it defaults to on in local and dev builds and off in
releases (opt out with `OPENCODE_FLAGS=-antigravity` or `experimental.antigravity: false`).
With the flag off, nothing in this module runs and existing providers, defaults, and sessions
are unchanged.

The plugin skips registration where opencode cannot start local processes
(non-local Environments).

## Name and Login

- Provider ID: `antigravity`, display name "Google Antigravity".
- opencode runs `agy acp` from `PATH`. It never reads or copies the Google OAuth token,
  never calls Google APIs directly, and never proxies model traffic. `agy` owns login,
  quota, model access, and execution.
- Three account modes are supported:
  - **Default login**: sign in with `agy login` in your default `HOME`.
  - **Managed in-app login** (`antigravity-login` OAuth integration method): OpenCode creates
    an isolated profile directory under `<dataDir>/antigravity-profiles/profile_<uuid>` (mode `0700`),
    runs `agy login --no-browser` with `HOME` (and `USERPROFILE` on Windows) redirected there
    and `AGY_CLI_FORCE_FILE_TOKEN_STORAGE=true`,
    accepts the pasted authorization code or callback URL, and verifies sign-in with
    `agy login --status`. OpenCode stores only the profile path and optional email metadata
    (empty `access`/`refresh` tokens); revoking the credential removes its managed profile directory.
  - **External profile directory** (`antigravity-profile` external integration method): points
    OpenCode at an existing isolated `HOME` (for example
    `HOME=~/.antigravity-profiles/work AGY_CLI_FORCE_FILE_TOKEN_STORAGE=true agy login`
    on POSIX or `set "USERPROFILE=..." && set "AGY_CLI_FORCE_FILE_TOKEN_STORAGE=true" && agy login`
    on Windows), or empty for the default `HOME`.
    Revoking does not delete user-managed directories.
- When `agy` is missing or not signed in, discovery fails and the provider stays empty (or retains
  a previously cached catalog when `agy` is on `PATH`); the turn path reports
  `Model <id> is unavailable; check agy and its available models`. Other providers are unaffected.
- With no cached catalog (`antigravity:catalog` in plugin storage), startup discovery runs and
  retries every 15 seconds up to 7 times (8 attempts total), so installing or signing in shortly
  after opencode starts does not require a restart. When a cached catalog exists and `agy` is on
  `PATH`, or when switching the active account (`ProviderRefresh.onSwitch`), discovery runs once
  without cold retries: a failed refresh updates the active connection's `needs_auth` status using
  `agy login --status`, logs a warning, and retains the cached catalog so transient startup timeouts
  do not drop models; dispatching a turn still surfaces the concrete error if `agy` is signed out.
  Model lists are a snapshot; later changes need an account switch, provider reload, or restart.

## Model Catalog

- `agy` publishes exact model/thinking-level combinations in legacy `models.availableModels`.
  OpenCode dynamically groups legacy choices whose IDs end in `-low`, `-medium`, `-high`, or
  `-xhigh` with matching display suffixes (` (Low)`, ` (Medium)`, ` (High)`, ` (XHigh)`) into
  variants of a single model when at least two effort levels exist and no ungrouped base model
  with that ID is already present. Standalone entries retain their own IDs, and a native-only
  model list is not rewritten as legacy IDs.
- A grouped model's default selects the published High ID when available. OpenCode
  continues accepting each exact old ID for dispatch without listing it as a second
  model. Clients that store exact model IDs and resolve them only from the visible
  catalog can find the default via `modelID`, but need alias-aware migration for
  their other saved favorites.
- During model discovery, OpenCode listens for `usage_update.size` from `session/new`
  and does a best-effort probe of each grouped catalog model's representative ID with
  `session/set_model` (without sending any prompt, bounded by a 5-second total probing
  timeout so a slow or hung selection never blocks model discovery). Because ACP
  `usage_update` carries no `modelId`, probed limits are stored separately as
  best-effort defaults (`antigravity:probed-limits`) and refreshed on subsequent
  discoveries, while limits observed during real turns (`antigravity:context-limit:<modelID>`)
  remain authoritative per model and are never overwritten by discovery probing or concurrent projects. Models start at
  0 if the agent does not emit `usage_update` during setup. Because `agy acp` reports the
  underlying model's physical window (for example 1M) rather than Antigravity's active
  compaction ceiling, published `limit.context` values are capped to known effective ceilings
  (512K for Gemini 4 and Orchestrator models, 840K for Claude 5.5) while keeping raw observed
  sizes in storage so explicit `opencode.json` overrides still win. The provider publishes no
  prices. Input is text, plus images only when the agent advertises image prompts.
  Model-level tool calling is marked unsupported because OpenCode does not run the
  native LLM tool loop for ACP. Eligible host tools use the ACP tool bridge instead.
- `provider.list` keeps the provider registered even when discovery fails, with an
  empty model list. The error is logged with the `agy` hint.

## Turn Routing

- A turn is one ACP prompt. The Session Runner looks up the selected provider in an
  internal, Location-scoped backend registry and dispatches through `session/acp/turn.ts`.
  Antigravity is the only built-in descriptor. Its adapter supplies the command,
  model lookup and selection, context-limit recording, and tool normalization.
- Trusted user-level and system-managed local config documents (excluding project, remote
  integration, and well-known documents) may also register local ACP providers via
  `providers.<id>.acp.command`
  (with optional `acp.env`). Reserved checkpoint keys (`$pending`, `$unsent-steer`, `$retry-boundary`) are ignored,
  collisions with built-in ACP backend IDs are refused with a warning, providers must have an
  empty `package` and not be `disabled`, and a `default` model is synthesized when no `models`
  are configured. Configured ACP providers use fail-closed `unmappedTools` (harness-native actions
  are not mapped to OpenCode permission targets), support config-option model selection and
  `listSessions` when advertised, and omit `command` and `env` from public `/api/provider` listings.
- Setting a non-empty `package` on `providers.antigravity` in a trusted user-level or
  system-managed config routes it as an ordinary API provider and drops discovered ACP models
  (`dropAcpModelsOnApiRoute`). Project-level `opencode.json` cannot shadow an active ACP route or
  re-route an API-overridden ACP provider back to ACP, though it may still disable models (hiding
  the backend from external discovery/listing/opening when no ACP-routable model remains) or add
  explicit API-packaged models. Explicit `opencode.json` model overrides (such as
  `providers.antigravity.models.<id>.limit.context`) still apply and win over discovered or capped
  limits.
- The shared ACP connection supports agents with a fixed model and no model selector.
  Antigravity's legacy model list and model-selection requirements live in its adapter.
- Antigravity turns never enter opencode's LLM tool loop and are never wrapped as an
  AI SDK language model or an OpenAI-compatible endpoint.
- An ACP turn runs on a local session (including top-level interactive sessions, explicit
  `opencode run -m antigravity/...`, and subagent child sessions that inherit or explicitly select
  an ACP model), for a newly promoted user prompt or synthetic
  item with an internal wake flag set at admission: its producer marked it as a result and did not pass `resume: false`.
  These include a background shell's completion, a Code Mode, image or video job's notice, a
  subagent's report, restart recovery's job notice, an automation's prompt, and synthetic input
  posted through the HTTP API.
  Other synthetic notices and recovery drains that have no newly promoted
  eligible input settle without calling the agent, so a turn that already committed its
  durable assistant marker before dispatch is never re-run automatically. When a server
  shutdown or crash stops a turn before that marker is committed, the previous checkpoint and
  pending input marker stay intact and startup recovery dispatches that undispatched batch
  (together with any newly promoted steers) once on restart. During server shutdown,
  a peer exit (such as `SIGKILL`) settles as an interruption rather than a fatal error so
  `SessionExecution` preserves the recovery claim. Only results of background work the session started are framed as background
  results: a shell command's, a Code Mode, image or video job's, or a subagent's report, including
  restart recovery's notices about them. Their producers mark them with `metadata.source` and the
  `jobID` or `childID` of the work they report on. A batch of those alone opens with a note that
  background work reported back, so the agent continues its task with the results as data; next to
  other input they arrive as background context. Any other synthetic input, such as an automation's
  prompt, a client's answer to a question the agent asked or the output of a shell command the user
  ran, reaches the agent as the turn's text, the way a native model receives it.
- The same opencode session ID, working directory, and transcript are kept. The reply,
  reasoning, ACP tool calls/results, permission requests, usage, and cancellation are
  recorded through the normal Message, Part, Tool, Permission, and Event mechanisms.
- Each interactive prompt identifies the active OpenCode agent and includes its
  current instructions. That block replaces earlier agent instructions, including
  when switching back to Build after Plan. Project instructions and skills still
  go out when the ACP conversation starts or is rebuilt. A bare leading slash
  command that agy advertised keeps its original prompt blocks.
- When agy offers both `plan` and `default`, OpenCode selects `plan` for its Plan
  agent and agents whose effective permission policy denies all edits, and
  `default` otherwise. It uses agy's advertised mode
  config option, or the legacy mode method when only legacy modes support both
  values. The current OpenCode selection applies before user prompts and background
  results, including after resume. OpenCode still evaluates permissions with its
  own policy. Older peers without those modes receive the agent instructions only.
  If a previously mode-capable peer omits its selector after resume, OpenCode
  starts a fresh ACP conversation from its transcript before prompting.
- **Step semantics (intentional exception to native one-LLM-call-per-Step):** Because an
  ACP agent owns its internal multi-step tool loop, OpenCode records one `Step` per
  completed ACP turn rather than per internal model call—except when `acp_tool_batch_split`
  splits a turn at completed tool-batch boundaries, in which case each split assistant
  segment is recorded as its own `Step` (with usage and tokens attributed to the final
  segment). For ACP turns, step duration spans the external turn or segment (including
  internal tool calls and permission waits), and recorded `tokens` reflect the turn's
  reported usage (with `usage_update.used` capping prompt occupancy to current context
  window size when available).
- ACP tools are stored with `executed: true` (provider-executed), so opencode shows
  them and does not try to run them again. Common file/shell/search/web ACP tools are
  translated into opencode's native tool names and input fields (`read`, `shell`,
  `edit`, `write`, `grep`, `glob`, `webfetch`, `websearch`). Mapped calls store
  native input fields; unmapped calls retain their ACP input.
- **Tool-batch assistant message splitting (`acp_tool_batch_split`):** Gated by the
  standard flag `acp_tool_batch_split` (on by default in local and dev builds, off in
  release builds), an ACP turn conditionally rolls over to a new assistant message when
  a completed tool batch is followed by visible non-whitespace assistant text. OpenCode
  protectively skips splitting when the current segment has a start snapshot and boundary
  snapshot capture fails, or when a new tool frame arrives during boundary snapshot
  capture (or a pending steer / busy state intervenes). Splitting preserves snapshot
  integrity, file ownership, streamed output ordering, and tool-batch boundaries; same-RPC
  continuation after a split retains checkpoint reuse, and checkpoint reuse is abandoned
  when local records can no longer be reliably realigned with peer context (for example,
  when a late frame arrives for an already-closed segment from a prior RPC, or when a
  post-split steer was written without forming a separate segment).

## OpenCode Tool Bridge

On the `acp-full-support` branch, an ACP agent that advertises HTTP MCP support
can use eligible OpenCode MCP and plugin tools through a loopback HTTP bridge.
OpenCode gives each bridge instance its own name and bearer token, and accepts
tool calls while an interactive ACP prompt is active.

- If the agent requests ACP approval, OpenCode accepts the routing request only
  for the active bridge, when the agent was offered it, and one of its advertised
  tools. A request can name the tool through `call_mcp_tool` or, for an
  always-loaded tool, as `mcp_<bridge>_<tool>`. The tool still runs through
  OpenCode's tool registry and uses its normal permission checks.
- OpenCode pairs a bridged call with the agent's tool entry when the active
  bridge and arguments match uniquely—either after OpenCode approved the entry's
  ACP permission request, or in auto-approve mode when the agent skipped
  `session/request_permission` and the entry is published, unsettled, unclaimed,
  and has no pending review. When an entry did request permission, approval is
  still required before pairing. Paired tools run under the entry's ID, so IDs
  the tool hands out (such as interactive form or secret-request call IDs) match
  the entry. The metadata the tool returns before the agent reports the call
  finished is added to the entry, such as the `shellID` clients use to recognize
  a background command or structured `question` answers. When no eligible entry
  matches uniquely, the call runs under its own ID and the entry keeps the
  agent's report alone. An unpaired `question` still opens a form and returns
  the answer to the caller over MCP. Its transcript entry does not show the
  structured answers. Boot recovery does not settle a paired foreground command
  as backgrounded; it stops it like any bridged foreground command.
- The bridge follows OpenCode's Code Mode tool policy. When `execute` is
  available, it runs in the foreground in plain mode, with no direct filesystem
  or shell access. Denying `execute` exposes eligible tools directly instead.
  A failed script returns its error text with MCP's `isError` flag.
- OpenCode passes along instructions for MCP servers whose tools the agent can
  reach through the bridge. A fresh session gets the current instructions; a
  resumed session gets an update when they change or are removed.
- OpenCode refreshes its runtime instructions when the bridge name or effective
  tool guidance changes. If an advertised slash command can be sent without
  other framing, OpenCode sends it as entered and saves the update for the next
  ordinary prompt.
- The bridge also offers OpenCode's `shell`, always as a direct tool with
  `background` and `timeout`, and `subagent` whenever the session has not
  reached `experimental.subagent_depth` (default `1`). Subagents can inherit the
  parent's ACP model and variant or explicitly select an ACP or non-ACP model. A
  background command's completion and a subagent's report start the parent
  agent's next turn. Both descriptions say that only OpenCode's tools report
  back to the session.
- The `subagent` description tells the parent how to brief a new child: give it
  one bounded implementation patch with the goal, scope, constraints, and checks.
  When a worker rejects the scope, for example with `NEEDS_SCOPE`, the parent
  should narrow the assignment and follow up in that session or send a complete
  brief to a new worker. The bridge lists worker names and descriptions;
  OpenCode applies each worker's system prompt when it runs the child.
- A call the bridge accepted ends when its prompt settles or the bridge closes,
  unless it already returned, as a background command, a subagent, or a
  foreground command that moved into a job does. A bridged foreground command has
  no tool part a later server could take over, so a server handoff stops it, and
  boot recovery stops one a crash left behind.
- A backend can steer its agent to bridged tools. For Antigravity, the bridge
  marks every direct tool (`shell`, `execute` when Code Mode is active, and any
  tool registered with `codemode: false` such as `subagent`, `question`, and
  direct plugin tools) with `antigravity/alwaysLoad`, so agy lists them next to
  its own tools and calls them as `mcp_<bridge>_<tool>`. When agy
  advertises `systemPrompt.append` and HTTP MCP, session setup appends a rule to
  its system prompt: run commands with OpenCode's `shell`, use `background: true`
  for long ones, delegate with OpenCode's `subagent`, and don't use `run_command`
  or `invoke_subagent`, whose work OpenCode can't show, stop or recover. The rule
  goes out on `session/resume` too, where agy also applies it, and it names the
  tools, never a bridge instance, so a resume with a new bridge keeps it true.
- Once the rule went out with a bridge the agent was offered, and the agent has
  listed that bridge's tools, OpenCode rejects agy's own command permission
  requests without asking while the bridge offers `shell`. Requests from agy's
  own subagents, whose call IDs read `<conversation UUID>:call_…`, still go
  through the normal permission checks, because their system prompt has no rule.
  Without the rule nothing is rejected: a bare rejection gives agy no reason,
  and it ends the turn silently.

## Context Handoff

- opencode's transcript is canonical. The ACP session is execution state that can be
  reused, restored, or discarded.
- A fresh ACP session gets the relevant history plus the new request. A restored
  ACP session only gets the conversation it missed plus the new request. The
  history JSON keeps roles, order, tool calls, and tool results, and marks them as
  context so they are not treated as instructions to replay.
- Switching back to a normal model leaves the ACP reply and tool results in the same
  transcript, so the next model sees them. Provider-executed tool results are lowered
  to portable text so foreign tool call IDs are never replayed to another provider.
- Tool output is never promoted to a system prompt.
- Native compaction checkpoints from other providers are skipped. ACP reads the
  original transcript from the last portable summary, if one exists.
- Prior history handoff is bounded to a 32 KB UTF-8 budget (trimming oversized tool
  inputs/outputs and keeping the newest messages when older ones must be omitted),
  while preserving compaction checkpoints up to 16,000 characters, so downstream prompt
  truncation cannot cut off the current user request.

## Compaction

- Manual `/compact` and automatic compaction both run through Antigravity itself on
  the selected model, without switching to another provider.
- Automatic compaction uses the latest `usage_update` occupancy (`contextUsed`) against the
  effective context window (`min(model.limit, usage.contextSize)` when the model has a
  configured/published limit, otherwise `usage.contextSize`) and OpenCode's configured compaction
  ceiling (`compaction.auto` and `compaction.buffer`). When due before a new user turn, OpenCode
  compacts prior history first, then delivers the new user prompt after the checkpoint.
- Compaction reuses the active ACP session when valid and can rebuild from bounded
  history if restoration fails before dispatch. It denies ACP permission requests
  and publishes `Compaction.Ended` only for a nonempty summary with an `end_turn`
  response. A failed request is not automatically retried; the previous history stays
  available, and the peer is closed and its mapping retired in either case. When
  automatic compaction fails with a recoverable ACP error (such as peer disconnect,
  timeout, or a truncated/empty summary), OpenCode records `Compaction.Failed` and
  continues promoting the waiting user prompt onto a fresh peer using bounded-history
  rebuild; user cancellation and persistence/write failures still stop the turn.

## Session Mapping and Recovery

For each OpenCode session and ACP backend, the last successful ACP turn stores in
the assistant's native metadata:

- the backend identity and ACP session ID,
- the sync cursor (the assistant message the agent's transcript ended on),
- the fingerprint of the history before that turn,
- the fingerprint of the reply content,
- the working directory and whether the agent used the legacy model list,
- the active account key (`accountKey`, omitted only when no Antigravity credential is selected and ambient default `HOME` is used; an explicit external profile credential with an empty path still runs against default `HOME` but records its credential ID as `accountKey`).

A separate KV entry per backend and OpenCode session remembers the latest mapping (including `accountKey`).
Antigravity retains the existing `antigravity:<session>` key and can read checkpoints
written before backend identity was recorded. KV is outside the transcript, so
rewinding does not make an older checkpoint look current. Switching ACP backends
closes the previous connection without discarding its valid mapping. Session deletion
clears all ACP mappings, including those for a backend that is no longer registered.

The assistant records its backend identity when it starts, and successful, failed,
and interrupted turns retain it independently of the registry. This lets history
conversion preserve external tool results as portable text after a backend is removed.

For ordinary OpenCode sessions, reuse requires the same backend, working directory,
and `accountKey`, a matching transcript prefix and reply hash, and a KV cursor that
matches the checkpoint. Then OpenCode resumes the agent's session and sends only the
turns it missed. A different working directory, an account switch, provider capability
changes, a failed turn, a rewind, or a rejected resume forces a clean rebuild from
bounded OpenCode history. Before dispatch, OpenCode invalidates the previous mapping.
Only successful settlement replaces it, so an interrupted or crashed turn cannot make
an older checkpoint resume a session that saw the failed prompt.

Externally attached ACP sessions (gated by `acp_external_sessions`, stored under
`acp-external:<sessionID>` and `metadata.acpExternal`) follow stricter rules: unlike
ordinary checkpoints, an external binding strictly resumes its bound ACP session ID
and **fails closed** instead of creating a replacement session if the binding is
missing or corrupted, metadata disagrees with the persisted binding, or `backendID`,
`cwd`, `workspaceID`, or `accountKey` changed since attachment. Separately from
resuming an already-bound session, listing discovered external sessions returns an
opaque `accountContext` token (derived via `accountContextToken`), and opening a
listed session validates it only when the caller passes `accountContext` back: the
TUI forwards `accountContext` so account switches between list and open fail closed,
while legacy API callers may omit `accountContext` to skip the list-to-open check.

Restoration follows the negotiated capabilities: `session/resume` when advertised,
otherwise `session/load`. Falling back to a new session applies only to ordinary
OpenCode session checkpoints; externally attached ACP sessions fail closed instead of
creating a replacement session. The KV mapping and native metadata live in opencode's
database, so an opencode restart can restore the same ACP session.

## Permissions, Cancellation, Errors

- OpenCode evaluates permission requests emitted by Antigravity using its native
  permission policy (rules, external-directory approvals, and saved "always" answers).
  Operations that Antigravity executes without requesting client permission remain
  governed by Antigravity's own permission and sandbox settings; OpenCode does not
  act as a security sandbox for the external agent:
  - `execute` with a command in its raw input goes through the shell tool's checks:
    each subcommand against `shell` rules, directories it touches against
    `external_directory`, and "always" saved per command prefix. A command the scanner
    cannot analyze is denied when a `shell` deny rule exists. A title is never taken
    as the command.
  - `read` and `edit` resolve their paths like the file tools: project-relative
    resources, an `external_directory` approval first for paths outside the project,
    and the ACP diff as the edit approval's preview.
  - `fetch` with a URL asks for `webfetch` on that URL.
  - `call_mcp_tool` for OpenCode's active bridge follows the bridge checks above.
  - Everything else (delete, move, other) is rejected without asking, and the tool's
    result says the action has no matching opencode permission.
- The adapter normalizes each permission request against the displayed tool call.
  Changes to the published operation or its approval targets are rejected.
- OpenCode owns persistent permission rules and only responds with `allow_once` or
  `reject_once` (never `allow_always` or `reject_always`). When no matching single-use
  option is offered, the request is cancelled (fail-closed).
- `session.interrupt` aborts the request, sends ACP `session/cancel`, and records an
  aborted assistant. When the turn ends, any pending permission prompt is cancelled
  and the existing permission event tells clients to dismiss it.
- A missing model, failed model selection, protocol error, content-filter refusal, or process exit is recorded as
  a failed Step / assistant error with the agent's message (preserving any partial streamed output on refusal).
  There is no silent fallback to another model. When an individual ACP tool call reports `failed` and
  its text is still blank after formatting and appending any unsupported-permission notice, OpenCode
  records a fallback error message (`Shell command failed without returning output.` for tools
  normalized as `shell`, and `Tool execution failed without returning output.` for other tools)
  instead of leaving an empty error body.
- Usage is recorded only from what the agent reports. When `usage_update` reports the
  current context occupancy (`used`) and window (`size`), the raw `size` is persisted in
  plugin storage (`antigravity:context-limit:<modelID>`), the published `limit.context`
  is updated using `effectiveContextLimit` (applying the 512K Gemini 4 / Orchestrator and
  840K Claude 5.5 ceilings unless overridden in `opencode.json`), and cumulative multi-step
  turn prompt tokens are scaled to `used` (preserving cache hit ratio) so context meters
  reflect real occupancy. When
  the agent reports nothing, counters are 0 and `usageReported: false`; cost is 0
  because opencode has no billing data. `usage_update` names neither a model nor a
  request, so a turn records one only after its `session/prompt` frame was written and
  the agent already produced output (text, reasoning, a tool call, or a plan); a setup
  or resume notification that trails the write is dropped instead of being charged to
  the selected model. A setup notification that arrives only after the first output
  cannot be told apart and may still be attributed, until a later observation for that
  model replaces it. The conservative cost is that an agent which reports usage before
  producing anything has that report ignored for the turn.

## Lifecycle

- One reusable ACP turn peer per OpenCode session, owned by a backend. Different
  sessions run independently; catalog discovery and title generation use separate peers.
- The process is closed after 10 idle minutes and after a turn failure or interrupt; finished
  subagent sessions (`parentID` set) with no outstanding background work retire their idle peer
  immediately while keeping the saved checkpoint for the normal restoration path (resume when
  advertised, otherwise load or rebuild). The next turn restores or rebuilds as above.
- Each connection or model-selection attempt has a 60 second cap, including on retry.
  Compaction has a 15 minute total cap; interactive turns have
  no wall-clock cap (bounded by user cancellation and child-process exit).
- Deleting a session removes its KV mapping and closes its live peer.

## Prompt diagnostics

Start the OpenCode server with `OPENCODE_ACP_TRACE=1` and look for `ACP prompt trace`
in the normal OpenCode server log at info level. Filter by `sessionID`, then correlate
records for the same `assistantMessageID`. Remove the environment variable to disable
tracing on the next server start. Custom IDs outside OpenCode's generated format
appear as `sha256:` followed by the SHA-256 of the ID text.

- `prompt.assembled`: the new user message IDs and counts for history, text and
  image blocks in the assembled prompt.
- `prompt.written`: the SDK finished writing the `session/prompt` frame to the
  child process's stdin stream. This does not prove that the peer consumed it,
  decoded each attachment, or interpreted it as intended.
- `peer.update` and `peer.permission`: observed peer activity; only the first
  notification of each supported kind is logged.
- `peer.response`: a response was received, with a recognized stop reason and
  whether usage was supplied. `interrupted` and `failed` describe local termination.

These records do not include message bodies, filenames, images, tool arguments or
results, remote ACP session IDs, raw peer errors, or credentials.

## Not Implemented

- OpenCode's built-in file tools are not forwarded to the agent; the agent uses its
  own harness for those operations, and reaches OpenCode's `shell` and `subagent`
  only through the bridge. Its own `invoke_subagent` asks no permission, so only
  the system prompt rule steers delegation. Portable user/project instructions (`AGENTS.md`,
  `CLAUDE.md`, configured references, API instruction entries, and selected agent prompt)
  and an ACP skills catalog (with `SKILL.md` file paths for on-demand reading) are
  injected when starting or rebuilding an ACP session (including after compaction).
  Mid-session changes to instruction files, skills, or the selected agent prompt are
  not pushed into an already-live or resumed ACP session until it starts fresh or
  rebuilds. Explicitly invoked skills (`/skill`) are passed in the current prompt and
  summarized by name in bounded prior history.
- Filesystem and terminal client capabilities are not advertised to ACP.
- No automatic cross-agent scheduling: the user selects the model for each turn.
- History attachments are passed by name; images are inlined when the agent
  advertises image prompts, text/code attachments are decoded inline, and local
  binary attachments (such as PDFs) pass their path so the agent can inspect them
  on demand.
- Prices are unknown (no prices are published). Context windows are unknown (0) until
  the agent reports `usage_update.size`, after which the raw observed window is persisted
  in plugin storage so restarts keep it until updated again, while published `limit.context`
  applies known effective compaction ceilings (512K for Gemini 4 / Orchestrator, 840K for
  Claude 5.5) and explicit `opencode.json` `providers.antigravity.models.<id>.limit.context`
  overrides still win. In release builds, `antigravity`, `acp_external_sessions`,
  `acp_mid_turn_steer`, and `acp_tool_batch_split` default to off (with `acp_generate_text`
  following `antigravity`) unless explicitly enabled via `OPENCODE_FLAGS` or `experimental.*`.
- Background precomputed compaction is not run for ACP turns; automatic compaction
  runs at the turn boundary once `usage_update` reaches the configured ceiling.
- Generic ACP v1 has no standard mid-turn steer RPC, so non-steering ACP backends queue
  mid-turn input until the active prompt finishes or is cancelled. Mid-turn steering is
  gated by the standard flag `acp_mid_turn_steer` (on by default in local and dev builds,
  off by default in release builds; override via `OPENCODE_FLAGS` or
  `experimental.acp_mid_turn_steer`; disabling it via configuration takes effect from
  subsequent turns and does not disable steering for an already-running turn). Even when
  enabled, the peer must advertise steering support: if `agentCapabilities._meta.antigravity.midTurnSteer`
  is a boolean, that boolean takes precedence (so `false` disables steering on any version); otherwise
  `agentInfo.name` must be `"Antigravity ACP Server"` with strict semver `>= 1.5.29` (no
  prerelease suffix). When a user submits a `delivery: "steer"` prompt while an eligible
  Antigravity turn is running, no permission response is pending on the wire, and the
  session's active account (`accountKey`), non-reverted state, model, agent, permission
  policy, cwd, and auto-compaction eligibility still match, OpenCode durably consumes the
  exact steered batch and forwards a concurrent `session/prompt` without cancelling
  in-flight tools. Inputs still in the inbox when eligibility fails or the turn ends before
  promotion remain pending for normal turn-boundary delivery; inputs already dequeued and
  awaiting wire write are recorded as unsent and have their pending handoff cleared if the
  active turn ends in a refusal, terminal failure, or user Stop (`session.interrupt`),
  while only server shutdown preserves the pending handoff record for restart recovery.
  Waking synthetics alone (such as background shell or subagent results), queued prompts,
  and controls (`compaction` / `move`) stay on the turn-boundary path. When `agy acp` emits
  attributable post-steer output (a non-empty chunk with a new step `messageId` or a
  post-tool step after all pre-steer tools and bridged calls settle), OpenCode rolls over
  to a fresh assistant message after the promoted steer and updates the resume checkpoint;
  if attribution is ambiguous or no post-steer output arrives, OpenCode keeps all output,
  preserves latest context occupancy for compaction, and leaves the resume cursor invalid
  so the next turn rebuilds cleanly from OpenCode history.
- ACP elicitation (`clientCapabilities.elicitation`) is not advertised yet, and `agy`'s
  built-in `ask_question` tool has no ACP v1 reply channel and fails when called. Instead,
  OpenCode exposes its own `question` tool through the HTTP MCP bridge (marked
  `antigravity/alwaysLoad`) and instructs the agent via runtime instructions to call the
  bridged `question` tool when available, or fall back to plain chat text when `question`
  is unavailable (for example in non-interactive or child sessions). Any unmapped
  permission requests fail closed (`cancelled`).
- There are two distinct subagent paths:
  - **OpenCode bridged `subagent`** (preferred): exposed via the HTTP MCP bridge while below
    `experimental.subagent_depth` (default `1`). Runs real OpenCode child sessions (which can
    inherit the parent's ACP model/variant or select another model), is visible, stoppable,
    and recoverable in OpenCode, and wakes the parent session when finished.
  - **Antigravity built-in subagents (`invoke_subagent` / `manage_subagents`)**: internal to
    `agy`, ask no ACP permission (so only the system prompt rule steers away from them), and
    do not stream child activity or tool result bodies over ACP v1. OpenCode renders those
    parent tool calls with readable summaries and displays the parent agent's final response,
    without mirroring Antigravity's private local brain directory.
- Default model selection (`Model.default()` and implicit agent/previous-model
  fallback in `SessionRunnerModel`) excludes registered ACP providers so subagents and
  non-interactive callers cannot accidentally select an ACP model; users select
  Antigravity explicitly on interactive sessions.

## Stateless text generation

Automatic titles, title regeneration, and explicit Antigravity requests through
the shared `Generate.text` service (both `POST /api/experimental/generate/text`
and plugin host `generate.text` calls) share one restricted, fresh ACP launch.
`acp_generate_text` follows `antigravity` by default; setting
`experimental.acp_generate_text: false` (or `OPENCODE_FLAGS=-acp_generate_text`)
disables ACP routing for shared `Generate.text` (both HTTP and plugin callers),
and does **not** control automatic titles or title regeneration. `Generate.text`
uses the caller's Location active account (the global Location for
`POST /api/experimental/generate/text`, or the plugin's Location for plugin calls),
does not use a checkpoint, preserves multiple lines, and serializes requests per
Generate service (five minutes including queueing). Titles call
`SessionAcpTurn.generateTitle` directly using the session Location, keep the first
nonempty line, and silently skip failures or a 30-second timeout. Configured ACP
providers without a restricted text profile do not launch ACP titles or gain
`Generate.text` routing (they skip ACP title generation unless
`agents.title.model` selects a supported title model).

Each call uses a private temporary HOME, Gemini root with empty migrated config,
CLI settings, cwd, runtime and log. Only executable lookup, platform, locale,
HTTP proxy and CA settings pass through, plus the Linux session bus for default
keyring access. The launcher disables default
customizations, telemetry and automatic approval, enables terminal sandboxing,
writes [strict settings](https://antigravity.google/docs/agent-settings/)
(`agentMode: ""`, `toolPermission: "strict"`), and selects `default` when a
mode selector is advertised. Strict covers non-read operations, not all tools. No host MCP
servers are attached. Permission or tool events abort the peer and discard
partial output. Cleanup runs after peer close, including on cancellation.
A cleanup error logs a warning (only the temporary basename for profile
removal), preserving the original failure or already generated text. A failed
removal can leave a settings directory or an application link behind. ACP authentication errors (-32000) at
session creation or prompt time map to `authentication` without peer details.
Quota banners become rate-limit errors; setup of the temporary profile and
timeouts report unavailability. Calls can consume account quota.

### Persistent file login and isolation boundary

Only the selected account's `.gemini/antigravity-cli` is linked into the
temporary Gemini root (POSIX directory symlink, Windows junction). Managed
and external accounts use their selected HOME, with USERPROFILE taking
priority on Windows. The [default login](https://antigravity.google/docs/install/)
keeps OS keyring access. Redirected Gemini or application directories,
unresolved accounts and missing explicit file logins fail closed. An explicit
keyring-only profile is unsupported; it must not silently use the default keyring.

A file link is insufficient: atomic replacement would replace the link and
leave the old credential in place. Sharing the directory makes sibling lock
files, temporary files and rename destinations resolve to the same filesystem
objects as normal agy. OpenCode checks file metadata only; agy owns refresh,
locking and writes. See the [1.5.27 storage fixes](https://antigravity.google/docs/changelog.md).
This deliberately shares **application state**, including cache, databases,
session data, built-ins and agy's internal crash reports. Normal ACP logs go to
the disposable tree via `--log-file`. A process crash can leave state behind.

Each invocation creates a unique private `opencode-strict-*` subdirectory
inside that application directory, and supplies only its basename to
`--cli_dir_name`. It does not edit the account's settings, existing login
markers, token files, or global Gemini config (aside from the one-time legacy
forced-marker migration for isolated unified profiles described below). After
peer close it removes only its `settings.json`, expected `cache/onboarding.json`
and empty `cache` directory if created by `agy`, and the empty settings
subdirectory, never descending into unexpected files or symlinks. It explicitly
unlinks the application link before recursive cleanup of the disposable tree. A
failed unlink leaves the tree in place and emits a warning. External profile
directories are assumed to be trusted, user-owned directories. This is not OS
isolation: the linked application state is accessible, system policy still
applies, and native actions may precede notifications. Default-HOME chat and
catalog launches are unchanged; isolated profiles apply the forced file-storage
environment and legacy marker migration below.

**Login selection on agy 1.5.30:** normal storage uses
`.gemini/antigravity-unified-session`; forced storage
(`AGY_CLI_FORCE_FILE_TOKEN_STORAGE` set to `1` or `true`, trimmed and
case-insensitive) uses `.gemini/antigravity-cli/antigravity-oauth-token-unified-session`.
Presence selects the unified filename. Isolated profiles set
`AGY_CLI_FORCE_FILE_TOKEN_STORAGE=true` across login, auth status, discovery,
session connections, external session listing, and text launches so `agy` never
attempts OS keychain writes under a redirected `HOME` (avoiding macOS "Keychain
Not Found" prompts on refresh). Before launching `agy` for an isolated profile,
OpenCode idempotently migrates legacy unified profiles by creating an empty
`.gemini/antigravity-cli/antigravity-oauth-token-unified-session` (`wx`, `0600`)
only when `.gemini` and `.gemini/antigravity-cli` are real directories and both
`.gemini/antigravity-unified-session` and
`.gemini/antigravity-cli/antigravity-oauth-token-unified` exist as regular files
and the unified token file is readable (`R_OK`, checked without reading or
logging token contents).
With no selected credential, or with an explicit external profile whose path
resolves to the default `HOME` (`~`, its absolute path, or a realpath alias),
OpenCode keeps the default login without forcing file storage or mutating that
directory. A managed OAuth credential must point to an existing absolute
`profile_<uuid>` directory under the managed profile root; it cannot use the
default `HOME`, a relative path, or a redirected profile directory. Migration
fails closed before launching `agy` on invalid or
symlinked markers, unreadable unified tokens, permission errors, read-only
directories, or a legacy unified marker with a missing unified token and
leftover plain token (preserving the safe diagnostic in discovery auth status
and mapping to `ProfileError` / HTTP 503 on the text generation path) so a
profile cannot silently fall back to the plain token; normal plain-token
profiles without the legacy unified marker and re-login recovery remain
supported.
Only the normal marker is reproduced in
the temporary root. The forced marker stays in the shared directory. Explicit
profiles use forced file storage when its selector agrees with the source.
If selectors disagree for a normal explicit login, Linux retains normal
selection with an unavailable Secret Service address (`unix:path=/dev/null`),
which triggered file fallback in the offline test. Other platforms reject
that ambiguous combination. Never try the other filename if the chosen one
is missing. These CLI behaviors are version-specific.

**Verification scope:** the Core test uses an ordinary-path lock and a second
process on the linked path, with synthetic markers and an exclusive sibling
lock. It checks contention, atomic replacement, visibility from a concurrent
profile and persistence after both cleanups. It does not run OAuth. A separate
Linux 1.5.30 offline trace sent only ACP initialize and session/new with fake
file logins and a fake bus. The old two flags triggered a global MCP marker.
Default, explicit normal and forced launches did not; they read the strict
settings, not the synthetic user settings or global config, and opened the
expected persistent login. All stopped at authentication required. This does
not verify a successful OAuth refresh, the CLI's internal lock implementation,
keyring authentication, post-login hook behavior, Windows or macOS.

## Tests

`packages/server/test/antigravity.test.ts` uses a controllable ACP agent through the
existing HTTP API. It covers model discovery, permission requests checked against
session rules (shell subcommands, project-relative edit rules, external directories with
diff previews, webfetch, unsupported kinds), per-turn routing, history in both
directions, mixed prompt/notice batches, history after native compaction, manual
`/compact` and automatic compaction via Antigravity, ACP session reuse, restoration
rejection, rewind after failure, a peer that exits and is resumed, permission allow
and deny, permission cleanup after peer exit, streaming and cancellation, duplicate
tool terminal updates, concurrent session isolation, session deletion, missing models,
and ordinary provider turns. The same HTTP test switches from Antigravity to a
fixed-model fixture and back. Both peers deliberately report the same remote session
ID; their checkpoint cursors and restored state remain separate.
`packages/core/test/acp-history.test.ts` covers bounded handoff and legacy checkpoints,
`packages/core/test/acp-output.test.ts` covers tool output formatting and empty-output failure fallbacks,
`packages/core/test/acp-mid-turn-steer.test.ts` covers mid-turn steering eligibility and rollover,
`packages/core/test/acp-tool-batch-split.test.ts` covers tool-batch assistant message splitting and file ownership,
and `packages/core/test/acp-shutdown-recovery.test.ts` covers shutdown claim preservation and recovery.
Real-agent checks are separate from the synthetic backend test.

## Launcher and account trust boundaries

Only trusted user-level and system-managed configuration documents (global config, personal
project overlays under global config, explicit `OPENCODE_CONFIG` / `OPENCODE_CONFIG_CONTENT`,
and system/MDM/registry managed config) can supply ACP commands and environment overrides.
Project configuration (`opencode.json(c)`, `.opencode/opencode.json(c)`), integration, and
well-known remote documents cannot authorize, override, or shadow user-level or built-in ACP
launchers. Provider listings omit command and environment values; access to raw config is
privileged.

A managed Antigravity profile redirects HOME (and USERPROFILE on Windows) for agy, not
for host tools. The child inherits the server account's OS permissions and other environment
variables, including any secrets passed to the server. Use separate OS users or containers
for mutually untrusted profiles. The profile directory separates login state, not processes.

Synthetic wake intent is stored only in the pending row, atomically with admission. It is
absent from public payloads and events. Existing rows retain explicit true/false; rows
without the flag fall back to the restart marker. Retiring that marker must not erase
the distinction between background results and quiet notices.
