// A stateful ACP peer. Its first session is also used by catalog discovery, without a prompt.
// State lives in the working directory so a killed process can be resumed like a real agent.
import { createInterface } from "node:readline"
import { rename, realpath } from "node:fs/promises"
import { dirname, join } from "node:path"

const restricted = process.argv.includes("--sandbox")
const pathRoot = dirname(process.cwd())
const controls = process.env.FIXTURE_ROOT ?? process.cwd()
const statePath = (id: string) => join(process.cwd(), `.acp-fixture-${id}.json`)
const fresh = () => ({
  sessionId: crypto.randomUUID(),
  transcript: [] as string[],
  mode: restricted ? "auto" : "default",
  promptModes: [] as string[],
  promptPids: [] as number[],
  modeRequests: [] as string[],
  invalid: false,
  sessionMeta: undefined as unknown,
  bridgeName: undefined as string | undefined,
})
let state = fresh()
const availableModes = [
  ...(process.argv.includes("--only-auto") ? [] : [{ id: "default", name: "Default" }]),
  restricted ? { id: "auto", name: "Auto" } : { id: "plan", name: "Plan" },
]
const modeTransport = async () =>
  restricted
    ? process.argv.includes("--legacy-mode")
      ? "legacy"
      : "config"
    : Bun.file(".acp-fixture-mode")
        .text()
        .catch(() => "")
// "stale" advertises both surfaces but acknowledges the mode it was not asked to keep.
const advertisesModern = (transport: string) => transport === "config" || transport === "stale"
const advertisesLegacy = (transport: string) => transport === "legacy" || transport === "stale"
const modeOption = () => ({
  id: "provider-mode",
  category: "mode",
  type: "select",
  name: "Mode",
  currentValue: state.mode,
  options: availableModes.map(({ id, name }) => ({ value: id, name })),
})
const legacyModes = () => ({ currentModeId: state.mode, availableModes })
const writeState = async () => {
  const target = statePath(state.sessionId)
  const temporary = `${target}.${crypto.randomUUID()}.tmp`
  await Bun.write(temporary, JSON.stringify(state))
  await rename(temporary, target)
}

let model = ""
let reportedLimit: number | undefined
let permission: string | number | undefined
let bridge: { name: string; url: string; headers: { name: string; value: string }[] } | undefined
const discoverBridge = async () => {
  if (!bridge || (await Bun.file(".acp-fixture-no-discover").exists())) return
  const response = await fetch(bridge.url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      ...Object.fromEntries(bridge.headers.map((item) => [item.name, item.value])),
    },
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/list" }),
  })
  if (!response.ok) throw new Error("Bridge discovery failed")
  await response.json()
}
let bridgeCall: { name: string; arguments: Record<string, unknown> } | undefined
let bridgeStartMarker: string | undefined
let bridgeHold = false
let bridgeDrainProbe = false
// Setup usage_update can be deferred so a test can prove the client does not attribute it to a turn.
let pendingUsage: { size: number; when: "on-prompt" | "after-output" } | undefined
const limitFor = (id: string) => (id.startsWith("new-model") ? 1_000_000 : 524_288)
const usageBehavior = async () =>
  (
    await Bun.file(".acp-fixture-usage")
      .text()
      .catch(() => "")
  ).trim()
const emitUsage = (size: number) => {
  reportedLimit = size
  update({ sessionUpdate: "usage_update", used: 0, size })
}
const emitLimit = (id: string) => {
  const size = limitFor(id)
  if (reportedLimit === size) return
  emitUsage(size)
}
const flushPendingUsage = (when: "on-prompt" | "after-output") => {
  if (pendingUsage?.when !== when) return
  emitUsage(pendingUsage.size)
  pendingUsage = undefined
}
let permissionTool = "read"
const send = (message: object) => console.log(JSON.stringify({ jsonrpc: "2.0", ...message }))
const reply = (id: string | number, result: object) => send({ id, result })
const update = (update: object) => send({ method: "session/update", params: { sessionId: state.sessionId, update } })
const text = (text: string) => update({ sessionUpdate: "agent_message_chunk", content: { type: "text", text } })
const callBridge = (server: NonNullable<typeof bridge>, params: NonNullable<typeof bridgeCall>) =>
  fetch(server.url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      ...Object.fromEntries(server.headers.map((item) => [item.name, item.value])),
    },
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params }),
  })

for await (const line of createInterface({ input: process.stdin })) {
  const request = JSON.parse(line)
  if (
    (request.method === "initialize" || request.method === "session/set_model") &&
    (await Bun.file(".acp-fixture-block-rpc")
      .text()
      .catch(() => "")) === request.method
  ) {
    await Bun.write(".acp-fixture-blocked-pid", String(process.pid))
    continue
  }
  if (request.id === "permission" && permission !== undefined) {
    const accepted = request.result.outcome.optionId === "yes"
    if (bridgeCall) {
      const call = bridgeCall
      bridgeCall = undefined
      if (accepted && bridge) {
        const pending = callBridge(bridge, call)
        if (bridgeStartMarker) {
          const marker = bridgeStartMarker
          bridgeStartMarker = undefined
          const deadline = Date.now() + 10_000
          while (!(await Bun.file(marker).exists()) && Date.now() < deadline) await Bun.sleep(10)
          if (!(await Bun.file(marker).exists())) throw new Error("Bridge command did not start")
          void pending.catch(() => undefined)
          if (bridgeHold) {
            bridgeHold = false
            continue
          }
        } else {
          const response = await pending
          text(`bridge:${accepted}:${JSON.stringify(await response.json())}`)
        }
      } else text(`bridge:${accepted}`)
      update({
        sessionUpdate: "tool_call_update",
        toolCallId: permissionTool,
        status: accepted ? "completed" : "failed",
      })
      if (bridgeDrainProbe) {
        bridgeDrainProbe = false
        text("drain-probe")
      }
      reply(permission, { stopReason: "end_turn" })
      permission = undefined
      continue
    }
    const result = {
      sessionUpdate: "tool_call_update",
      toolCallId: permissionTool,
      status: accepted ? "completed" : "failed",
      rawOutput: accepted ? "ACP_TOOL_RESULT" : "denied",
    }
    update(result)
    update(result)
    text(`permission:${accepted}`)
    reply(permission, { stopReason: "end_turn" })
    permission = undefined
    continue
  }
  switch (request.method) {
    case "initialize":
      reply(request.id, {
        protocolVersion: 1,
        agentCapabilities: {
          loadSession: true,
          mcpCapabilities: { http: !(await Bun.file(".acp-fixture-no-mcp").exists()) },
          promptCapabilities: { image: true },
          sessionCapabilities: { resume: {} },
          ...((await Bun.file(".acp-fixture-system-prompt").exists())
            ? { _meta: { antigravity: { systemPrompt: { append: true } } } }
            : {}),
        },
      })
      break
    case "session/new":
      if (restricted && (await Bun.file(join(controls, ".acp-fixture-new-auth")).exists())) {
        send({ id: request.id, error: { code: -32000, message: "private fixture session/new auth error" } })
        break
      }
      bridge = request.params.mcpServers?.find((server: { name: string }) => /^opencode-[0-9a-f]{8}$/.test(server.name))
      state = fresh()
      state.sessionMeta = request.params._meta
      state.bridgeName = bridge?.name
      await writeState()
      await discoverBridge()
      reply(request.id, {
        sessionId: state.sessionId,
        configOptions: [
          ...(advertisesModern(await modeTransport()) ? [modeOption()] : []),
          {
            id: "model",
            type: "select",
            category: "model",
            name: "Model",
            currentValue: "gemini-4-neon",
            options: [{ value: "gemini-4-neon", name: "Gemini 4 Neon" }],
          },
          {
            id: "thought_level",
            type: "select",
            category: "thought_level",
            name: "Thinking Level",
            currentValue: "high",
            options: [
              { value: "low", name: "Low" },
              { value: "high", name: "High" },
              { value: "xhigh", name: "Extra" },
            ],
          },
        ],
        models: {
          currentModelId: "gemini-one",
          availableModels: [
            { modelId: "gemini-one", name: "Gemini One" },
            { modelId: "gemini-two", name: "Gemini Two" },
            { modelId: "gemini-unavailable", name: "Unavailable After Discovery" },
            { modelId: "gemini-4-neon-low", name: "Gemini 4 Neon (Low)" },
            { modelId: "gemini-4-neon-high", name: "Gemini 4 Neon (High)" },
            { modelId: "gemini-4-neon-xhigh", name: "Unrelated Offering" },
            { modelId: "new-model-high", name: "New Model (High)" },
            { modelId: "new-model-low", name: "New Model (Low)" },
          ],
        },
        ...(advertisesLegacy(await modeTransport()) ? { modes: legacyModes() } : {}),
      })
      reportedLimit = undefined
      emitLimit("gemini-one")
      break
    case "session/resume":
    case "session/load": {
      bridge = request.params.mcpServers?.find((server: { name: string }) => /^opencode-[0-9a-f]{8}$/.test(server.name))
      const saved = await Bun.file(statePath(request.params.sessionId))
        .json()
        .catch(() => undefined)
      if (!saved || saved.invalid) {
        send({ id: request.id, error: { code: -32602, message: "Session not found" } })
        break
      }
      state = saved
      state.sessionMeta = request.params._meta
      state.bridgeName = bridge?.name
      await writeState()
      await discoverBridge()
      const transport = await modeTransport()
      if (transport === "config")
        update({
          sessionUpdate: "available_commands_update",
          availableCommands: [{ name: "mode-fixture", description: "Fixture command" }],
        })
      reply(request.id, {
        ...(advertisesModern(transport) ? { configOptions: [modeOption()] } : {}),
        ...(advertisesLegacy(transport) ? { modes: legacyModes() } : {}),
      })
      break
    }
    case "session/set_config_option":
    case "session/set_mode": {
      const modern = request.method === "session/set_config_option"
      state.modeRequests.push(request.method)
      const transport = await modeTransport()
      const mode = modern ? request.params.value : request.params.modeId
      if (
        request.params.sessionId !== state.sessionId ||
        (modern
          ? !advertisesModern(transport) || request.params.configId !== modeOption().id
          : !advertisesLegacy(transport)) ||
        !availableModes.some((option) => option.id === mode)
      ) {
        send({ id: request.id, error: { code: -32602, message: "Invalid mode selection" } })
        break
      }
      if (transport !== "stale") state.mode = mode
      await writeState()
      reply(request.id, modern ? { configOptions: [modeOption()] } : {})
      break
    }
    case "session/set_model":
      if (state.invalid) {
        send({ id: request.id, error: { code: -32602, message: "Session not found" } })
        break
      }
      if (request.params.modelId === "gemini-unavailable") {
        send({ id: request.id, error: { code: -32602, message: "The selected model is not available" } })
        break
      }
      model = request.params.modelId
      reply(request.id, {})
      const behavior = await usageBehavior()
      if (behavior === "on-prompt" || behavior === "after-output") {
        // The after-output sentinel proves the documented limitation: once the turn produced
        // output, ACP cannot tell this notification from the turn's own.
        pendingUsage = { size: behavior === "after-output" ? 777_777 : limitFor(model), when: behavior }
        break
      }
      emitLimit(model)
      break
    case "session/prompt": {
      const input = request.params.prompt.map((part: { text?: string }) => part.text).join("\n")
      if (input.startsWith("text generation probe\n")) {
        const app = join(process.env.HOME ?? "", ".gemini", "antigravity-cli")
        const cli = process.argv.find((arg) => arg.startsWith("--cli_dir_name="))?.split("=")[1] ?? ""
        const settings = await Bun.file(join(app, cli, "settings.json")).json()
        text(
          JSON.stringify({
            cwd: process.cwd(),
            args: process.argv.slice(2),
            mode: state.mode,
            bridge: bridge?.name,
            home: process.env.HOME,
            tmp: process.env.TMPDIR,
            leaked: !!process.env.AGY_TEST_SECRET,
            strict: settings.agentMode === "" && settings.toolPermission === "strict",
            shared: (await realpath(app)) === (await realpath(join(controls, ".gemini", "antigravity-cli"))),
          }),
        )
        reply(request.id, { stopReason: "end_turn" })
        break
      }
      if (input.startsWith("text generation auth\n")) {
        send({ id: request.id, error: { code: -32000, message: "private fixture auth error" } })
        break
      }
      if (input.startsWith("text generation permission\n")) {
        text("discard this partial text")
        send({
          id: "permission",
          method: "session/request_permission",
          params: {
            sessionId: state.sessionId,
            toolCall: { toolCallId: "read", title: "Read file" },
            options: [{ optionId: "allow", name: "Allow", kind: "allow_once" }],
          },
        })
        reply(request.id, { stopReason: "end_turn" })
        break
      }
      if (input.startsWith("text generation tool\n")) {
        text("discard this partial text")
        update({ sessionUpdate: "tool_call", toolCallId: "read", title: "Read file", status: "pending" })
        reply(request.id, { stopReason: "end_turn" })
        break
      }
      state.transcript.push(input)
      state.promptModes.push(state.mode)
      state.promptPids.push(process.pid)
      await writeState()
      // Arrives after the prompt frame was written but before any output for the turn.
      flushPendingUsage("on-prompt")
      if (input.includes("Output only the summary.")) {
        const behavior = await Bun.file(".acp-fixture-compaction")
          .text()
          .catch(() => "")
        if (behavior === `disconnect:${state.sessionId}`) process.exit(17)
        if (behavior === "hang") {
          await Bun.write(".acp-fixture-compact-pid", String(process.pid))
          break
        }
        if (behavior === "truncate") {
          text("ACP_PARTIAL_SUMMARY")
          reply(request.id, { stopReason: "max_tokens" })
          break
        }
        if (behavior === "quota") {
          text(
            "\n⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 6h.\n",
          )
          reply(request.id, { stopReason: "end_turn" })
          break
        }
        text(`ACP_COMPACTION_SUMMARY:${model}:${state.sessionId}`)
        reply(request.id, { stopReason: "end_turn" })
        break
      }
      if (input.includes("Reply with only a different title.")) {
        const titleBehavior = await Bun.file(join(controls, ".acp-fixture-title"))
          .text()
          .catch(() => "")
        if (titleBehavior === "quota") {
          text(
            "\n⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 6h.\n",
          )
          reply(request.id, { stopReason: "end_turn" })
          break
        }
        text(restricted && state.mode === "default" ? "ACP Regenerated Title\nextra" : "unsafe")
        reply(request.id, { stopReason: "end_turn" })
        break
      }
      if (input.includes("Reply with only the title.") || input.includes("Reply with only a short title.")) {
        const titleBehavior = await Bun.file(join(controls, ".acp-fixture-title"))
          .text()
          .catch(() => "")
        if (titleBehavior === "quota") {
          await Bun.write(join(controls, ".acp-fixture-title-quota"), pathRoot)
          text(
            "\n⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 6h.\n",
          )
          reply(request.id, { stopReason: "end_turn" })
          break
        }
        if (input.includes("refuse-title")) {
          text("I cannot title this session")
          reply(request.id, { stopReason: "refusal" })
          break
        }
        if (input.includes("hang-title")) {
          await Bun.write(join(controls, ".acp-fixture-title-root"), pathRoot)
          await Bun.write(join(controls, ".acp-fixture-title-pid"), String(process.pid))
          break
        }
        text(restricted && state.mode === "default" ? "ACP Generated Title\nextra" : "unsafe")
        reply(request.id, { stopReason: "end_turn" })
        break
      }
      if (input.trim().endsWith("simulate quota banner") || input.startsWith("simulate quota banner\n\n")) {
        text("⚠ Individual quo")
        text("ta reached. Please upgrade your subscription to increase your limits. Resets in 71h0m31s.")
        reply(request.id, { stopReason: "end_turn" })
        break
      }
      text(`${model}:${state.sessionId}:${input}`)
      // Arrives once the turn has produced output, where ACP cannot tell it from the turn's own.
      flushPendingUsage("after-output")
      if (
        request.params.prompt.some(
          (part: { type: string; mimeType?: string }) => part.type === "image" && part.mimeType === "image/png",
        )
      )
        text("fixture received PNG")
      const current = request.params.prompt.at(-1)?.text ?? ""
      if (current.endsWith("inspect bridged subagents") && bridge) {
        const response = await fetch(bridge.url, {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            ...Object.fromEntries(bridge.headers.map((item) => [item.name, item.value])),
          },
          body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/list" }),
        })
        text(`bridge-tools:${JSON.stringify(await response.json())}`)
        reply(request.id, { stopReason: "end_turn" })
        break
      }
      if (current.startsWith("bridge case:")) {
        const test = JSON.parse(current.slice("bridge case:".length))
        const server = test.wrong
          ? bridge?.name === "opencode-00000000"
            ? "opencode-00000001"
            : "opencode-00000000"
          : bridge?.name
        const call = { name: test.tool, arguments: test.arguments ?? {} }
        permissionTool = `bridge-${crypto.randomUUID()}`
        const toolCall = {
          sessionUpdate: "tool_call",
          toolCallId: permissionTool,
          name: test.direct ? `mcp_${server}_${test.tool}` : "call_mcp_tool",
          args: { ServerName: server, ToolName: test.tool, Arguments: call.arguments },
          rawInput: test.direct
            ? { ...call.arguments, toolSummary: "fixture" }
            : { ServerName: server, ToolName: test.tool, Arguments: call.arguments },
          status: "pending",
          kind: test.direct ? "other" : "execute",
          title: test.direct ? `Run mcp_${server}_${test.tool}` : `MCP Tool ${test.tool}`,
        }
        update(toolCall)
        if (test.unpaired === true && bridge) {
          const result = await (await callBridge(bridge, call)).json()
          update({ sessionUpdate: "tool_call_update", toolCallId: permissionTool, status: "completed" })
          text(`bridge:unpaired:${JSON.stringify(result)}`)
          reply(request.id, { stopReason: "end_turn" })
          break
        }
        bridgeCall = call
        bridgeStartMarker = test.startMarker
        bridgeHold = test.hold === true
        bridgeDrainProbe = test.drainProbe === true
        permission = request.id
        send({
          id: "permission",
          method: "session/request_permission",
          params: {
            sessionId: state.sessionId,
            toolCall,
            options: [
              { kind: "allow_once", name: "Allow", optionId: "yes" },
              { kind: "reject_once", name: "Reject", optionId: "no" },
            ],
          },
        })
        break
      }
      if (input.includes("permission case:")) {
        // The request's tool call is the JSON after the marker, so a test can probe any permission mapping.
        const toolCall = JSON.parse(input.slice(input.lastIndexOf("permission case:") + "permission case:".length))
        if (await Bun.file(".acp-fixture-hold-permission").exists()) {
          await Bun.write(".acp-fixture-permission-waiting", "1")
          while (await Bun.file(".acp-fixture-hold-permission").exists()) await Bun.sleep(10)
        }
        permission = request.id
        permissionTool = toolCall.toolCallId
        send({
          id: "permission",
          method: "session/request_permission",
          params: {
            sessionId: state.sessionId,
            toolCall,
            options: [
              { kind: "allow_always", name: "Always", optionId: "always" },
              { kind: "allow_once", name: "Allow", optionId: "yes" },
              { kind: "reject_always", name: "Never", optionId: "never" },
              { kind: "reject_once", name: "Reject", optionId: "no" },
            ],
          },
        })
        break
      }
      if (input.endsWith("ask permission") || input.endsWith("ask permission before crash")) {
        permission = request.id
        permissionTool = "read"
        send({
          id: "permission",
          method: "session/request_permission",
          params: {
            sessionId: state.sessionId,
            toolCall: {
              title: "Read fixture",
              toolCallId: "read",
              kind: "read",
              rawInput: { fixturePID: process.pid },
              // Reading .env asks under the default rules, like OpenCode's own read tool.
              locations: [{ path: join(process.cwd(), ".env") }],
            },
            options: [
              { kind: "allow_always", name: "Always", optionId: "always" },
              { kind: "allow_once", name: "Allow", optionId: "yes" },
              { kind: "reject_always", name: "Never", optionId: "never" },
              { kind: "reject_once", name: "Reject", optionId: "no" },
            ],
          },
        })
        break
      }
      if (input.endsWith("recall")) text(`remembered:${state.transcript.join(" | ")}`)
      if (input.endsWith("wait for cancel")) {
        await Bun.write(".acp-fixture-hung-pid", String(process.pid))
        // Ignore cancellation, including the prompt response. The client must reap this peer.
        break
      }
      if (input.endsWith("exit immediately")) process.exit(17)
      if (
        input.endsWith("report usage and shell") ||
        input.endsWith("report failed shell") ||
        input.endsWith("hang during write failure")
      ) {
        if (input.endsWith("hang during write failure")) await Bun.write(".acp-fixture-write-pid", String(process.pid))
        update({
          sessionUpdate: "tool_call",
          toolCallId: "cmd-1",
          name: "run_command",
          kind: "execute",
          title: "echo hi",
          rawInput: { CommandLine: "echo hi", toolSummary: "Say hi", WaitMsBeforeAsync: 5000 },
        })
        if (input.endsWith("hang during write failure")) break
        update({
          sessionUpdate: "tool_call_update",
          toolCallId: "cmd-1",
          status: input.endsWith("report failed shell") ? "failed" : "completed",
          rawOutput: { output: "hi\n", exit_code: input.endsWith("report failed shell") ? 3 : 0 },
        })
        update({ sessionUpdate: "usage_update", used: 52000, size: 1048576 })
        reply(request.id, {
          stopReason: "end_turn",
          usage: {
            inputTokens: 10000,
            outputTokens: 2000,
            cachedReadTokens: 490000,
            cachedWriteTokens: 0,
            thoughtTokens: 500,
            totalTokens: 502000,
          },
        })
        break
      }
      if (input.endsWith("report high usage")) {
        // A real agent produces output before its usage_update; the client only accepts one after that.
        text(`${model}:${state.sessionId}:${input}`)
        update({ sessionUpdate: "usage_update", used: 90000, size: 100000 })
        reply(request.id, { stopReason: "end_turn" })
        break
      }
      state.invalid = input.endsWith("expire after this")
      await writeState()
      reply(request.id, { stopReason: "end_turn" })
      if (input.endsWith("exit after reply")) process.exit(0)
      break
    }
    case "session/cancel":
      text("late fixture output after cancel")
      break
  }
}
