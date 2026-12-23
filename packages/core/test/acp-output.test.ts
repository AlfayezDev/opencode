import { describe, expect, test } from "bun:test"
import type { StreamEvent } from "@opencode/ai/effect"
import { output } from "../src/session/acp/output.js"
import { unmappedTools } from "../src/session/acp/tool.js"
import type { ToolCall, ToolCallUpdate } from "@agentclientprotocol/sdk"
import { antigravityOutputError } from "../src/plugin/provider/antigravity/backend.js"
import { antigravityTools } from "../src/plugin/provider/antigravity/tools.js"

const permissionRequest = (tool: ToolCallUpdate, cwd?: string) => antigravityTools.normalize(tool, cwd).permission
const bridgeServer = "opencode-12345678"
const approveBridge = (turn: ReturnType<typeof output>, toolCall: ToolCallUpdate) =>
  turn.permission({
    sessionId: "s",
    toolCall,
    options: [{ kind: "allow_once", name: "Allow", optionId: "allow" }],
  })

describe("ACP output translation", () => {
  test("streams normal replies and preserves warning text unless the entire reply is a quota notice", () => {
    const events: StreamEvent[] = []
    const create = () =>
      output(
        antigravityTools,
        (event) => events.push(event),
        async () => false,
        () => {},
        new AbortController().signal,
        { noticePrefix: "⚠" },
      )
    const chunk = (text: string) => ({ sessionUpdate: "agent_message_chunk", content: { type: "text", text } }) as const
    const banner = chunk("⚠ Individual quota reached.")
    const turn = create()
    turn.update(chunk("hello"))
    expect(events.at(-1)).toMatchObject({ text: "hello" })
    turn.end()
    const warning = create()
    warning.update(banner)
    warning.update(chunk("\nThis is an example."))
    expect(warning.end(antigravityOutputError)).toBeUndefined()
    expect(events.at(-2)).toMatchObject({ text: banner.content.text + "\nThis is an example." })
    const tool = create()
    tool.update({ sessionUpdate: "tool_call", toolCallId: "1", title: "Read", status: "completed" })
    tool.update(banner)
    expect(tool.end(antigravityOutputError)).toBeUndefined()
    expect(events.at(-2)).toMatchObject({ text: banner.content.text })
    const long = create()
    long.update(chunk("⚠" + "x".repeat(2048)))
    long.update(banner)
    expect(long.end(antigravityOutputError)).toBeUndefined()
    expect(events.at(-2)).toMatchObject({ text: banner.content.text })
    const thoughtEvents: StreamEvent[] = []
    const interleaved = output(
      antigravityTools,
      (event) => thoughtEvents.push(event),
      async () => false,
      () => {},
      new AbortController().signal,
      { noticePrefix: "⚠" },
    )
    interleaved.update(chunk("⚠ Note: "))
    interleaved.update({ sessionUpdate: "agent_thought_chunk", content: { type: "text", text: "checking details" } })
    interleaved.update(chunk("still normal output."))
    expect(interleaved.end(antigravityOutputError)).toBeUndefined()
    expect(
      thoughtEvents
        .filter((event) => event.type === "text-delta" || event.type === "reasoning-delta")
        .map((event) => `${event.type}:${event.text}`),
    ).toEqual(["text-delta:⚠ Note: ", "reasoning-delta:checking details", "text-delta:still normal output."])
  })

  test("pairs a bridged shell with its transcript ID and metadata", async () => {
    const events: StreamEvent[] = []
    const completed: Array<{ id: string; metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (id, _name, result) => completed.push({ id, metadata: result.metadata }),
      },
    )
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "shell",
      name: "mcp_opencode-12345678_shell",
      title: "Shell",
      kind: "other",
      status: "pending",
      rawInput: { command: "sleep 60", background: true, toolSummary: "x" },
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    const event = events.find((item) => item.type === "tool-call")
    if (!event || event.type !== "tool-call") throw new Error("No tool call")
    const id = turn.claimBridge(bridgeServer, "shell", { command: "sleep 60", background: true })
    expect(id).toBe(event.id)
    if (!id) throw new Error("No claimed ID")
    turn.bridgeResult(id, { status: "running", shellID: "sh_1", pid: 42, truncated: false })
    turn.update({ sessionUpdate: "tool_call_update", toolCallId: "shell", status: "completed" })
    expect(completed).toEqual([
      { id, metadata: expect.objectContaining({ status: "running", shellID: "sh_1", pid: 42 }) },
    ])
  })

  test("keeps metadata for a bridged render page", async () => {
    const completed: Array<{ metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (_id, _name, result) => completed.push(result),
      },
    )
    const args = { action: "render.page", parameters: { html: "<p>mockup</p>", title: "Mockup" } }
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "page",
      name: "call_mcp_tool",
      title: "Render",
      kind: "execute",
      status: "pending",
      rawInput: { ServerName: "opencode-12345678", ToolName: "openchamber_render", Arguments: args },
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    const id = turn.claimBridge(bridgeServer, "openchamber_render", args)
    expect(id).toBeDefined()
    if (!id) throw new Error("No claimed ID")
    turn.bridgeResult(id, { openchamber: { ok: true } })
    turn.update({ sessionUpdate: "tool_call_update", toolCallId: "page", status: "completed" })
    expect(completed[0]?.metadata).toEqual(expect.objectContaining({ openchamber: { ok: true } }))
  })

  test("does not claim ambiguous bridged calls", async () => {
    const completed: Array<{ metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (_id, _name, result) => completed.push(result),
      },
    )
    for (const id of ["a", "b"]) {
      const call = {
        sessionUpdate: "tool_call",
        toolCallId: id,
        name: "mcp_opencode-12345678_shell",
        title: "Shell",
        kind: "other",
        status: "pending",
        rawInput: { command: "sleep 60", background: true, toolSummary: "x" },
      } as const
      turn.update(call)
      await approveBridge(turn, call)
    }
    expect(turn.claimBridge(bridgeServer, "shell", { command: "sleep 60", background: true })).toBeUndefined()
    for (const id of ["a", "b"]) turn.update({ sessionUpdate: "tool_call_update", toolCallId: id, status: "completed" })
    expect(completed).toHaveLength(2)
    expect(completed.every((item) => item.metadata?.shellID === undefined)).toBe(true)
  })

  test("does not claim native agent commands", () => {
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
    )
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "native",
      name: "run_command",
      title: "Shell",
      kind: "execute",
      status: "pending",
      rawInput: { CommandLine: "sleep 60" },
    })
    expect(turn.claimBridge(bridgeServer, "shell", { command: "sleep 60" })).toBeUndefined()
  })

  test("claims an auto-approved published bridge call without a permission request", () => {
    const events: StreamEvent[] = []
    const completed: Array<{ id: string; metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (id, _name, result) => completed.push({ id, metadata: result.metadata }),
      },
    )
    const args = { action: "render.page", parameters: { ui: 'root = Stack([Text("Hi")])', awaitAnswer: true } }
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "page-auto",
      name: "call_mcp_tool",
      title: "Render",
      kind: "execute",
      status: "pending",
      rawInput: { ServerName: bridgeServer, ToolName: "openchamber_render", Arguments: args },
    })
    const event = events.find((item) => item.type === "tool-call")
    if (!event || event.type !== "tool-call") throw new Error("No tool call")
    expect(turn.claimBridge("opencode-87654321", "openchamber_render", args)).toBeUndefined()
    const id = turn.claimBridge(bridgeServer, "openchamber_render", args)
    expect(id).toBe(event.id)
    if (!id) throw new Error("No claimed ID")
    turn.bridgeResult(id, { openchamber: { ok: true, answer: { answered: true } } })
    turn.update({ sessionUpdate: "tool_call_update", toolCallId: "page-auto", status: "completed" })
    expect(completed).toEqual([
      { id: event.id, metadata: expect.objectContaining({ openchamber: { ok: true, answer: { answered: true } } }) },
    ])
  })

  test("claims an auto-approved direct bridge call with toolSummary and merges metadata", () => {
    const events: StreamEvent[] = []
    const completed: Array<{ id: string; metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (id, _name, result) => completed.push({ id, metadata: result.metadata }),
      },
    )
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "shell-auto",
      name: `mcp_${bridgeServer}_shell`,
      title: "Shell",
      kind: "other",
      status: "pending",
      rawInput: { command: "echo ok", toolSummary: "Echo ok" },
    })
    const event = events.find((item) => item.type === "tool-call")
    if (!event || event.type !== "tool-call") throw new Error("No tool call")
    const id = turn.claimBridge(bridgeServer, "shell", { command: "echo ok", toolSummary: "Other summary" })
    expect(id).toBe(event.id)
    if (!id) throw new Error("No claimed ID")
    turn.bridgeResult(id, { shellID: "sh_auto", status: "completed" })
    turn.update({ sessionUpdate: "tool_call_update", toolCallId: "shell-auto", status: "completed" })
    expect(completed).toEqual([
      { id: event.id, metadata: expect.objectContaining({ shellID: "sh_auto", status: "completed" }) },
    ])
  })

  test("claims an auto-approved bridge call only after rawInput arrives in a later update", () => {
    const events: StreamEvent[] = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => true,
      () => {},
      new AbortController().signal,
    )
    const args = { action: "render.page", parameters: { html: "<p>later</p>" } }
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "delayed-auto",
      name: "call_mcp_tool",
      title: "Render",
      kind: "execute",
      status: "pending",
    })
    expect(events.filter((item) => item.type === "tool-call")).toHaveLength(0)
    expect(turn.claimBridge(bridgeServer, "openchamber_render", args)).toBeUndefined()
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "delayed-auto",
      rawInput: { ServerName: bridgeServer, ToolName: "openchamber_render", Arguments: args },
    })
    const event = events.find((item) => item.type === "tool-call")
    if (!event || event.type !== "tool-call") throw new Error("No tool call")
    expect(turn.claimBridge(bridgeServer, "openchamber_render", args)).toBe(event.id)
  })

  test("handles sequential, concurrent distinct, and ambiguous auto-approved bridge calls", () => {
    const events: StreamEvent[] = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => true,
      () => {},
      new AbortController().signal,
    )
    const argsA = { command: "echo A" }
    const argsB = { command: "echo B" }

    // Concurrent distinct auto-approved calls each claim their exact entry.
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "auto-a",
      name: `mcp_${bridgeServer}_shell`,
      title: "Shell A",
      kind: "other",
      status: "pending",
      rawInput: argsA,
    })
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "auto-b",
      name: `mcp_${bridgeServer}_shell`,
      title: "Shell B",
      kind: "other",
      status: "pending",
      rawInput: argsB,
    })
    const toolEvents = () => events.filter((item) => item.type === "tool-call")
    const idA = turn.claimBridge(bridgeServer, "shell", argsA)
    const idB = turn.claimBridge(bridgeServer, "shell", argsB)
    expect(idA).toBe(toolEvents()[0]?.id)
    expect(idB).toBe(toolEvents()[1]?.id)
    expect(idA).not.toBe(idB)

    // After auto-a settles, a sequential identical call claims the new entry.
    turn.update({ sessionUpdate: "tool_call_update", toolCallId: "auto-a", status: "completed" })
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "auto-a-2",
      name: `mcp_${bridgeServer}_shell`,
      title: "Shell A again",
      kind: "other",
      status: "pending",
      rawInput: argsA,
    })
    expect(turn.claimBridge(bridgeServer, "shell", argsA)).toBe(toolEvents()[2]?.id)

    // Two unsettled identical auto-approved calls are ambiguous and refuse to claim.
    for (const toolCallId of ["ambig-1", "ambig-2"]) {
      turn.update({
        sessionUpdate: "tool_call",
        toolCallId,
        name: `mcp_${bridgeServer}_shell`,
        title: "Shell dup",
        kind: "other",
        status: "pending",
        rawInput: { command: "echo dup" },
      })
    }
    expect(turn.claimBridge(bridgeServer, "shell", { command: "echo dup" })).toBeUndefined()
  })

  test("does not claim an auto-approved bridge call while permission is pending or after conflicting permission", async () => {
    let release!: (allowed: boolean) => void
    const gate = new Promise<boolean>((resolve) => {
      release = resolve
    })
    const events: StreamEvent[] = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      () => gate,
      () => {},
      new AbortController().signal,
    )
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "pending-bridge",
      name: `mcp_${bridgeServer}_shell`,
      title: "Shell",
      kind: "other",
      status: "pending",
      rawInput: { command: "echo pending" },
    } as const
    turn.update(call)
    const permissionTask = approveBridge(turn, call)
    expect(turn.claimBridge(bridgeServer, "shell", { command: "echo pending" })).toBeUndefined()
    release(true)
    await permissionTask
    const event = events.find((item) => item.type === "tool-call")
    if (!event || event.type !== "tool-call") throw new Error("No tool call")
    expect(turn.claimBridge(bridgeServer, "shell", { command: "echo pending" })).toBe(event.id)

    const conflictCall = {
      sessionUpdate: "tool_call",
      toolCallId: "conflict-bridge",
      name: `mcp_${bridgeServer}_shell`,
      title: "Shell",
      kind: "other",
      status: "pending",
      rawInput: { command: "echo original" },
    } as const
    turn.update(conflictCall)
    await approveBridge(turn, { ...conflictCall, rawInput: { command: "echo tampered" } })
    expect(turn.claimBridge(bridgeServer, "shell", { command: "echo original" })).toBeUndefined()
    expect(turn.claimBridge(bridgeServer, "shell", { command: "echo tampered" })).toBeUndefined()
  })

  test("keeps published wire shape for auto-approved wrapped calls after a later name update", () => {
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
    )
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "wrapped-auto-update",
      name: "call_mcp_tool",
      title: "MCP",
      kind: "execute",
      status: "pending",
      rawInput: { ServerName: bridgeServer, ToolName: "shell", Arguments: {} },
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "wrapped-auto-update",
      name: `mcp_${bridgeServer}_shell`,
    })
    expect(turn.claimBridge(bridgeServer, "shell", { toolSummary: "real argument" })).toBeUndefined()
  })

  test("merges bridged metadata when an auto-approved bridge call fails", () => {
    const events: StreamEvent[] = []
    const failed: Array<{ id: string; metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => true,
      () => {},
      new AbortController().signal,
      {
        fail: (id, _name, result) => failed.push({ id, metadata: result.metadata }),
      },
    )
    const args = { questions: [{ header: "H", question: "Q?", options: [{ label: "A", description: "A" }] }] }
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "failed-auto",
      name: "call_mcp_tool",
      title: "Question",
      kind: "execute",
      status: "pending",
      rawInput: { ServerName: bridgeServer, ToolName: "question", Arguments: args },
    })
    const event = events.find((item) => item.type === "tool-call")
    if (!event || event.type !== "tool-call") throw new Error("No tool call")
    const id = turn.claimBridge(bridgeServer, "question", args)
    expect(id).toBe(event.id)
    if (!id) throw new Error("No claimed ID")
    turn.bridgeResult(id, { cancelled: true })
    turn.update({ sessionUpdate: "tool_call_update", toolCallId: "failed-auto", status: "failed" })
    expect(failed).toEqual([{ id: event.id, metadata: expect.objectContaining({ cancelled: true }) }])
  })

  test("claims only an approved exact call when permission is requested", async () => {
    const turn = output(
      antigravityTools,
      () => {},
      async () => false,
      () => {},
      new AbortController().signal,
    )
    const deniedCall = {
      sessionUpdate: "tool_call",
      toolCallId: "denied",
      name: "mcp_opencode-12345678_shell",
      title: "Shell",
      kind: "other",
      status: "pending",
      rawInput: { command: "rm -rf /tmp/x" },
    } as const
    turn.update(deniedCall)
    await approveBridge(turn, deniedCall)
    expect(turn.claimBridge(bridgeServer, "shell", { command: "rm -rf /tmp/x" })).toBeUndefined()

    const approvedTurn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
    )
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "target",
      name: "mcp_opencode-12345678_shell",
      title: "Shell",
      kind: "other",
      status: "pending",
      rawInput: { command: "sleep 60" },
    } as const
    approvedTurn.update(call)
    await approveBridge(approvedTurn, call)
    expect(approvedTurn.claimBridge(bridgeServer, "shell", { command: "sleep 60", background: true })).toBeUndefined()
    expect(approvedTurn.claimBridge("opencode-87654321", "shell", { command: "sleep 60" })).toBeUndefined()
    approvedTurn.update({ sessionUpdate: "tool_call_update", toolCallId: "target", rawInput: { command: "changed" } })
    expect(approvedTurn.claimBridge(bridgeServer, "shell", { command: "changed" })).toBeUndefined()
    expect(approvedTurn.claimBridge(bridgeServer, "shell", { command: "sleep 60", toolSummary: "x" })).toBeDefined()
  })

  test("does not pair an approved empty input with a nonempty call", async () => {
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
    )
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "empty",
      name: "mcp_opencode-12345678_shell",
      title: "Shell",
      kind: "other",
      status: "pending",
      rawInput: {},
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    expect(turn.claimBridge(bridgeServer, "shell", { command: "sleep 60" })).toBeUndefined()
  })

  test("claims the exact wrapped arguments even when another wrapped call has empty arguments", async () => {
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
    )
    for (const [id, args] of [
      ["a", {}],
      ["b", { toolSummary: "B" }],
    ] as const) {
      const call = {
        sessionUpdate: "tool_call",
        toolCallId: id,
        name: "call_mcp_tool",
        title: "MCP",
        kind: "execute",
        status: "pending",
        rawInput: { ServerName: bridgeServer, ToolName: "shell", Arguments: args },
      } as const
      turn.update(call)
      await approveBridge(turn, call)
    }
    expect(turn.claimBridge(bridgeServer, "shell", { toolSummary: "B" })).toBeDefined()
  })

  test("claims a wrapped call with a real toolSummary argument", async () => {
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
    )
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "wrapped",
      name: "call_mcp_tool",
      title: "MCP",
      kind: "execute",
      status: "pending",
      rawInput: { ServerName: bridgeServer, ToolName: "shell", Arguments: { toolSummary: "B" } },
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    expect(turn.claimBridge(bridgeServer, "shell", { toolSummary: "B" })).toBeDefined()
  })

  test("does not pair wrapped empty arguments with an actual toolSummary argument", async () => {
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
    )
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "wrapped-empty",
      name: "call_mcp_tool",
      title: "MCP",
      kind: "execute",
      status: "pending",
      rawInput: { ServerName: bridgeServer, ToolName: "shell", Arguments: {} },
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    expect(turn.claimBridge(bridgeServer, "shell", { toolSummary: "real argument" })).toBeUndefined()
  })

  test("does not approve a wrapped call with malformed arguments as empty arguments", async () => {
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
    )
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "wrapped-malformed",
      name: "call_mcp_tool",
      title: "MCP",
      kind: "execute",
      status: "pending",
      rawInput: { ServerName: bridgeServer, ToolName: "shell", Arguments: "not-a-record" },
    } as const
    turn.update(call)
    expect(antigravityTools.normalize(call).permission).toBeUndefined()
    await approveBridge(turn, call)
    expect(turn.claimBridge(bridgeServer, "shell", {})).toBeUndefined()
  })

  test("pairs a wrapped call with omitted arguments with empty arguments", async () => {
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
    )
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "wrapped-omitted",
      name: "call_mcp_tool",
      title: "MCP",
      kind: "execute",
      status: "pending",
      rawInput: { ServerName: bridgeServer, ToolName: "shell" },
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    expect(turn.claimBridge(bridgeServer, "shell", {})).toBeDefined()
  })

  test("matches using the approved wire shape after a later name update", async () => {
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
    )
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "wrapped-update",
      name: "call_mcp_tool",
      title: "MCP",
      kind: "execute",
      status: "pending",
      rawInput: { ServerName: bridgeServer, ToolName: "shell", Arguments: {} },
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    turn.update({ sessionUpdate: "tool_call_update", toolCallId: call.toolCallId, name: `mcp_${bridgeServer}_shell` })
    expect(turn.claimBridge(bridgeServer, "shell", { toolSummary: "real argument" })).toBeUndefined()
  })

  test("claims a direct call when the MCP arguments add a toolSummary", async () => {
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
    )
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "direct",
      name: "mcp_opencode-12345678_shell",
      title: "Shell",
      kind: "other",
      status: "pending",
      rawInput: { command: "sleep 60" },
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    expect(turn.claimBridge(bridgeServer, "shell", { command: "sleep 60", toolSummary: "B" })).toBeDefined()
  })

  test("ignores bridged metadata after completion", async () => {
    const completed: Array<{ metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (_id, _name, result) => completed.push(result),
      },
    )
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "late",
      name: "mcp_opencode-12345678_shell",
      title: "Shell",
      kind: "other",
      status: "pending",
      rawInput: { command: "sleep 60" },
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    const id = turn.claimBridge(bridgeServer, "shell", { command: "sleep 60" })
    if (!id) throw new Error("No claimed ID")
    turn.update({ sessionUpdate: "tool_call_update", toolCallId: "late", status: "completed" })
    turn.bridgeResult(id, { shellID: "sh_late" })
    expect(completed).toHaveLength(1)
    expect(completed[0].metadata?.shellID).toBeUndefined()
  })

  test("authorizes only eligible calls to the OpenCode MCP bridge", async () => {
    const events: StreamEvent[] = []
    const asked: unknown[] = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async (permission) => {
        asked.push(permission)
        return true
      },
      () => {},
      new AbortController().signal,
    )
    const options = [
      { kind: "allow_once" as const, name: "Allow", optionId: "allow" },
      { kind: "reject_once" as const, name: "Deny", optionId: "deny" },
    ]
    for (const [id, server, name, expected] of [
      ["good", "opencode-12345678", "demo_marker", "allow"],
      ["external", "other", "demo_marker", "deny"],
      ["excluded", "opencode-12345678", "read", "deny"],
    ]) {
      const toolCall = {
        sessionUpdate: "tool_call" as const,
        toolCallId: id,
        name: "call_mcp_tool",
        kind: "execute" as const,
        title: `MCP Tool ${name}`,
        status: "pending" as const,
        rawInput: { Arguments: {}, ServerName: server, ToolName: name },
      }
      turn.update(toolCall)
      expect(await turn.permission({ sessionId: "s", toolCall, options })).toEqual({
        outcome: { outcome: "selected", optionId: expected },
      })
    }
    expect(asked).toEqual([{ action: "bridge", server: "opencode-12345678", tool: "demo_marker" }])
    expect(events).toContainEqual(expect.objectContaining({ type: "tool-call", name: "demo_marker", input: {} }))
  })

  test("rejects conflicting bridge aliases", () => {
    for (const rawInput of [
      { ServerName: "opencode-12345678", serverName: "opencode-87654321", ToolName: "demo" },
      { ServerName: "opencode-12345678", ToolName: "demo", toolName: "other" },
      { ServerName: "opencode-12345678", ToolName: "demo", Arguments: { a: 1 }, arguments: { a: 2 } },
      { ServerName: "opencode-xyz", ToolName: "demo" },
    ]) {
      const tool = antigravityTools.normalize({
        toolCallId: "conflict",
        name: "call_mcp_tool",
        kind: "execute",
        rawInput,
      })
      expect(tool.name).toBe("call_mcp_tool")
      expect(tool.permission).toBeUndefined()
    }
  })

  test("authorizes direct bridge calls and removes agy's tool summary", async () => {
    const events: StreamEvent[] = []
    const asked: unknown[] = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async (permission) => {
        asked.push(permission)
        return true
      },
      () => {},
      new AbortController().signal,
    )
    const toolCall = {
      sessionUpdate: "tool_call" as const,
      toolCallId: "call_17911344986167716129",
      name: "mcp_opencode-12345678_demo_marker",
      kind: "other" as const,
      title: "Run mcp_opencode-12345678_demo_marker",
      status: "pending" as const,
      rawInput: { command: "sleep 3; echo X", description: "Sleep and echo", toolSummary: "Echo marker" },
    }
    turn.update(toolCall)
    expect(
      await turn.permission({
        sessionId: "s",
        toolCall,
        options: [{ kind: "allow_once", name: "Allow", optionId: "allow" }],
      }),
    ).toEqual({ outcome: { outcome: "selected", optionId: "allow" } })
    expect(asked).toEqual([{ action: "bridge", server: "opencode-12345678", tool: "demo_marker" }])
    expect(events).toContainEqual(
      expect.objectContaining({
        type: "tool-call",
        name: "demo_marker",
        input: { command: "sleep 3; echo X", description: "Sleep and echo" },
      }),
    )
    for (const name of ["mcp_other-server_demo_marker", "mcp_opencode-xyz_demo_marker", "mcp_opencode-12345678_read"]) {
      expect(antigravityTools.normalize({ ...toolCall, name }).permission).toBeUndefined()
    }
    expect(
      antigravityTools.fromSubagent?.({ ...toolCall, toolCallId: "059a9106-d552-434a-a6a2-376514ca0053:call_1" }),
    ).toBe(true)
    expect(
      antigravityTools.fromSubagent?.({ ...toolCall, toolCallId: "059a9106-d552-434a-a6a2-376514ca0053:other_1" }),
    ).toBe(false)
    expect(antigravityTools.fromSubagent?.(toolCall)).toBe(false)
  })
  test("translates update_steps tool calls into native todowrite events", () => {
    const events: StreamEvent[] = []
    const controller = new AbortController()
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => false,
      () => {},
      controller.signal,
    )

    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "steps-1",
      title: "Update steps",
      status: "in_progress",
      rawInput: {
        steps: [
          { title: "Persist context limits", status: "done" },
          { title: "Add ACP title generation", status: "in_progress" },
          { title: "Run tests", status: "pending" },
          { title: "Old step", status: "skipped" },
        ],
      },
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "steps-1",
      status: "completed",
      rawOutput: "OK",
    })

    expect(events).toEqual([
      expect.objectContaining({
        type: "tool-call",
        name: "todowrite",
        providerExecuted: true,
        input: {
          todos: [
            { content: "Persist context limits", status: "completed" },
            { content: "Add ACP title generation", status: "in_progress" },
            { content: "Run tests", status: "pending" },
            { content: "Old step", status: "cancelled" },
          ],
        },
      }),
      expect.objectContaining({
        type: "tool-result",
        name: "todowrite",
        providerExecuted: true,
        result: {
          type: "text",
          value:
            'Todos updated: 1/4 completed, 1 in progress, 1 pending, 1 cancelled. In progress: "Add ACP title generation"',
        },
      }),
    ])
  })

  test("translates ACP plan session updates into native todowrite events", () => {
    const events: StreamEvent[] = []
    const controller = new AbortController()
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => false,
      () => {},
      controller.signal,
    )

    turn.update({
      sessionUpdate: "plan",
      entries: [
        { content: "Inspect schema", priority: "high", status: "completed" },
        { content: "Map plan updates", priority: "medium", status: "in_progress" },
      ],
    })

    expect(events).toEqual([
      expect.objectContaining({
        type: "tool-call",
        name: "todowrite",
        providerExecuted: true,
        input: {
          todos: [
            { content: "Inspect schema", status: "completed" },
            { content: "Map plan updates", status: "in_progress" },
          ],
        },
      }),
      expect.objectContaining({
        type: "tool-result",
        name: "todowrite",
        providerExecuted: true,
        result: {
          type: "text",
          value: 'Todos updated: 1/2 completed, 1 in progress. In progress: "Map plan updates"',
        },
      }),
    ])
  })

  test("translates ACP diff content into native edit metadata.files", () => {
    const events: StreamEvent[] = []
    const completed: Array<{ id: string; name: string; result: { text: string; metadata?: Record<string, unknown> } }> =
      []
    const controller = new AbortController()
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => false,
      () => {},
      controller.signal,
      {
        cwd: "/repo",
        complete: (id, name, result) => completed.push({ id, name, result }),
      },
    )

    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "edit-1",
      kind: "edit",
      title: "File src/index.ts",
      locations: [{ path: "/repo/src/index.ts" }],
      status: "in_progress",
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "edit-1",
      status: "completed",
      rawOutput: {},
      content: [
        {
          type: "diff",
          path: "/repo/src/index.ts",
          oldText: "const a = 1\nconst b = 2\n",
          newText: "const a = 1\nconst b = 3\n",
        },
      ],
    })

    expect(events).toEqual([
      expect.objectContaining({
        type: "tool-call",
        name: "edit",
        providerExecuted: true,
      }),
    ])
    expect(completed).toEqual([
      {
        id: expect.any(String),
        name: "edit",
        result: {
          text: "Edited src/index.ts",
          metadata: {
            files: [
              expect.objectContaining({
                file: "src/index.ts",
                status: "modified",
                additions: 1,
                deletions: 1,
                patch: expect.stringContaining("-const b = 2\n+const b = 3"),
              }),
            ],
          },
        },
      },
    ])
  })

  test("extracts readable text and shell metadata for read and shell tools", () => {
    const completed: Array<{ id: string; name: string; result: { text: string; metadata?: Record<string, unknown> } }> =
      []
    const controller = new AbortController()
    const turn = output(
      antigravityTools,
      () => {},
      async () => false,
      () => {},
      controller.signal,
      {
        complete: (id, name, result) => completed.push({ id, name, result }),
      },
    )

    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "read-1",
      title: "Read README.md",
      kind: "read",
      locations: [{ path: "/repo/README.md" }],
      status: "completed",
      content: [{ type: "content", content: { type: "text", text: "# Hello\nworld" } }],
    })
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "shell-1",
      title: "Run echo ok",
      kind: "execute",
      rawInput: { command: "echo ok" },
      status: "completed",
      rawOutput: { output: "ok", exit_code: 0 },
    })

    expect(completed).toEqual([
      {
        id: expect.any(String),
        name: "read",
        result: { text: "# Hello\nworld" },
      },
      {
        id: expect.any(String),
        name: "shell",
        result: {
          text: "ok",
          metadata: { status: "completed", exit: 0 },
        },
      },
    ])
  })

  test("translates every native-aligned tool type with clean inputs and metadata", () => {
    const events: StreamEvent[] = []
    const completed: Array<{ id: string; name: string; result: { text: string; metadata?: Record<string, unknown> } }> =
      []
    const controller = new AbortController()
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => false,
      () => {},
      controller.signal,
      {
        cwd: "/repo",
        complete: (id, name, result) => completed.push({ id, name, result }),
      },
    )

    // 1. read (clean input without raw ACP keys)
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-read",
      name: "read_file",
      title: "Read src/a.ts",
      rawInput: { Path: "/repo/src/a.ts", StartLine: 10, EndLine: 29 },
      status: "completed",
      content: [{ type: "content", content: { type: "text", text: "line 10\n" } }],
    })
    // 2. write
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-write",
      name: "write_file",
      title: "Write src/new.ts",
      rawInput: { Path: "/repo/src/new.ts", Content: "export const x = 1\n" },
      status: "completed",
      content: [{ type: "diff", path: "/repo/src/new.ts", newText: "export const x = 1\n" }],
    })
    // 3. edit without diff content falls back to Target/Replacement diff
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-edit",
      name: "edit_file",
      title: "Edit src/a.ts",
      rawInput: { Path: "/repo/src/a.ts", Target: "const a = 1\n", Replacement: "const a = 2\n" },
      status: "completed",
      rawOutput: {},
    })
    // 4. shell with non-zero exit code
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-shell",
      name: "run_command",
      title: "Run tests",
      rawInput: { CommandLine: "bun test", toolSummary: "Run tests", Cwd: "/repo", WaitMsBeforeAsync: 500 },
      status: "completed",
      rawOutput: { output: "1 failed", exit_code: 1 },
    })
    // 5. grep
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-grep",
      name: "grep_search",
      title: "Search antigravity",
      rawInput: { Query: "antigravity", SearchPath: "/repo/packages" },
      status: "completed",
      rawOutput: { output: "packages/core/src/flag.ts:1" },
    })
    // 6. glob
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-glob",
      name: "find_by_name",
      title: "Find *.ts",
      rawInput: { Pattern: "*.ts", SearchDirectory: "/repo/packages" },
      status: "completed",
      rawOutput: { output: "a.ts\nb.ts" },
    })
    // 7. list (list_dir without pattern)
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-list",
      name: "list_dir",
      title: "List packages",
      rawInput: { DirectoryPath: "/repo/packages" },
      status: "completed",
      rawOutput: { output: "core/\nserver/" },
    })
    // 8. webfetch
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-fetch",
      name: "read_url_content",
      title: "Fetch docs",
      rawInput: { Url: "https://opencode.ai/docs" },
      status: "completed",
      rawOutput: { output: "# Docs" },
    })
    // 9. websearch
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-search",
      name: "search_web",
      title: "Search web",
      rawInput: { query: "opencode acp" },
      status: "completed",
      rawOutput: { output: "https://opencode.ai/docs" },
    })
    // 10. unmapped fallback tool
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-custom",
      name: "custom_mcp_tool",
      title: "Custom tool",
      rawInput: { key: "val" },
      status: "completed",
      rawOutput: { output: "done" },
    })

    const calls = events.filter((event) => event.type === "tool-call")
    expect(calls.map((call) => call.name)).toEqual([
      "read",
      "write",
      "edit",
      "shell",
      "grep",
      "glob",
      "list",
      "webfetch",
      "websearch",
      "custom_mcp_tool",
    ])
    // Read input must not carry raw ACP keys that pollute TUI primitiveInputSummary.
    expect(calls[0]?.input).toEqual({ path: "/repo/src/a.ts", offset: 10, limit: 20 })
    // Mapped tools keep only native fields, so ACP's raw keys are not stored twice.
    expect(calls[1]?.input).toEqual({ path: "/repo/src/new.ts", content: "export const x = 1\n" })
    expect(calls[2]?.input).toEqual({ path: "/repo/src/a.ts", oldString: "const a = 1\n", newString: "const a = 2\n" })
    expect(calls[3]?.input).toEqual({ command: "bun test", description: "Run tests", workdir: "/repo" })
    expect(calls[4]?.input).toEqual({ pattern: "antigravity", path: "/repo/packages" })
    expect(calls[5]?.input).toEqual({ pattern: "*.ts", path: "/repo/packages" })
    expect(calls[6]?.input).toEqual({ path: "/repo/packages" })
    expect(calls[7]?.input).toEqual({ url: "https://opencode.ai/docs" })
    expect(calls[8]?.input).toEqual({ query: "opencode acp" })
    expect(calls[9]?.input).toEqual({ key: "val", title: "Custom tool" })

    expect(completed[1]?.result).toMatchObject({
      text: "Created file successfully: src/new.ts",
      metadata: { files: [expect.objectContaining({ file: "src/new.ts", status: "added" })] },
    })
    expect(completed[2]?.result).toMatchObject({
      text: "Edited src/a.ts",
      metadata: {
        files: [
          expect.objectContaining({
            file: "src/a.ts",
            status: "modified",
            patch: expect.stringContaining("-const a = 1\n+const a = 2"),
          }),
        ],
      },
    })
    expect(completed[3]?.result).toEqual({
      text: "1 failed\n[exit code: 1]",
      metadata: { status: "completed", exit: 1 },
    })
  })

  test("maps permission requests to the requests of OpenCode's own tools", () => {
    expect(
      permissionRequest({
        toolCallId: "shell",
        kind: "execute",
        title: "rm -rf /",
        rawInput: { CommandLine: "git status", Cwd: "/repo/packages" },
      }),
    ).toEqual({ action: "shell", command: "git status", cwd: "/repo/packages" })
    // A title alone is never treated as the command.
    expect(permissionRequest({ toolCallId: "shell", kind: "execute", title: "git status" })).toBeUndefined()
    expect(
      permissionRequest({ toolCallId: "fetch", kind: "fetch", rawInput: { Url: "https://opencode.ai/docs" } }),
    ).toEqual({ action: "webfetch", url: "https://opencode.ai/docs" })
    expect(permissionRequest({ toolCallId: "read", kind: "read", rawInput: { Path: "/repo/README.md" } })).toEqual({
      action: "read",
      paths: ["/repo/README.md"],
    })
    expect(
      permissionRequest(
        {
          toolCallId: "edit",
          kind: "edit",
          name: "replace_file_content",
          locations: [{ path: "/repo/src/a.ts" }],
          rawInput: { TargetFile: "/repo/src/a.ts", TargetContent: "a\n", ReplacementContent: "b\n" },
        },
        "/repo",
      ),
    ).toEqual({
      action: "edit",
      paths: ["/repo/src/a.ts"],
      files: [expect.objectContaining({ file: "src/a.ts", status: "modified", additions: 1, deletions: 1 })],
    })
    expect(
      permissionRequest(
        {
          toolCallId: "edit-multi",
          kind: "edit",
          name: "replace_file_content",
          locations: [{ path: "/repo/src/first.ts" }, { path: "/repo/src/target.ts" }],
          rawInput: { TargetFile: "/repo/src/target.ts", TargetContent: "a\n", ReplacementContent: "b\n" },
        },
        "/repo",
      ),
    ).toEqual({
      action: "edit",
      paths: ["/repo/src/first.ts", "/repo/src/target.ts"],
      files: [expect.objectContaining({ file: "src/target.ts", status: "modified", additions: 1, deletions: 1 })],
    })
    expect(
      permissionRequest({ toolCallId: "delete", kind: "delete", locations: [{ path: "/repo/a" }] }),
    ).toBeUndefined()
  })

  test("never selects always options, cancels when once options are missing, and notes unsupported rejections", async () => {
    const completed: Array<{ text: string }> = []
    const asked: string[] = []
    const turn = output(
      antigravityTools,
      () => {},
      async (_permission, tool) => {
        asked.push(tool.toolCallId)
        return tool.toolCallId !== "deny-only-always"
      },
      () => {},
      new AbortController().signal,
      { complete: (_id, _name, result) => completed.push(result) },
    )
    const onlyAlways = await turn.permission({
      sessionId: "s",
      toolCall: { toolCallId: "run-only-always", kind: "execute", rawInput: { command: "ls" } },
      options: [
        { kind: "allow_always", name: "Always", optionId: "always" },
        { kind: "reject_always", name: "Never", optionId: "never" },
      ],
    })
    expect(onlyAlways).toEqual({ outcome: { outcome: "cancelled" } })

    const allowAlwaysRejectOnce = await turn.permission({
      sessionId: "s",
      toolCall: { toolCallId: "run-reject-once", kind: "execute", rawInput: { command: "ls" } },
      options: [
        { kind: "allow_always", name: "Always", optionId: "always" },
        { kind: "reject_once", name: "Reject", optionId: "no" },
      ],
    })
    expect(allowAlwaysRejectOnce).toEqual({ outcome: { outcome: "cancelled" } })

    const onceAndAlways = await turn.permission({
      sessionId: "s",
      toolCall: { toolCallId: "run-once-and-always", kind: "execute", rawInput: { command: "ls" } },
      options: [
        { kind: "allow_always", name: "Always", optionId: "always" },
        { kind: "allow_once", name: "Allow", optionId: "yes" },
        { kind: "reject_always", name: "Never", optionId: "never" },
        { kind: "reject_once", name: "Reject", optionId: "no" },
      ],
    })
    expect(onceAndAlways).toEqual({ outcome: { outcome: "selected", optionId: "yes" } })

    const denyOnlyAlways = await turn.permission({
      sessionId: "s",
      toolCall: { toolCallId: "deny-only-always", kind: "execute", rawInput: { command: "ls" } },
      options: [
        { kind: "allow_once", name: "Allow", optionId: "yes" },
        { kind: "reject_always", name: "Never", optionId: "never" },
      ],
    })
    expect(denyOnlyAlways).toEqual({ outcome: { outcome: "cancelled" } })

    const rejected = await turn.permission({
      sessionId: "s",
      toolCall: { toolCallId: "rm", kind: "delete", title: "Delete a" },
      options: [
        { kind: "allow_once", name: "Allow", optionId: "yes" },
        { kind: "reject_once", name: "Reject", optionId: "no" },
      ],
    })
    expect(rejected).toEqual({ outcome: { outcome: "selected", optionId: "no" } })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "rm",
      status: "completed",
      rawOutput: { output: "denied" },
    })
    expect(asked).toEqual(["run-once-and-always", "deny-only-always"])
    expect(completed.at(-1)?.text).toContain("no matching OpenCode permission")
  })

  test("inherits omitted permission fields but refuses targets inconsistent with the published call", async () => {
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      { cwd: "/project" },
    )
    const options = [{ kind: "allow_once" as const, optionId: "yes", name: "Allow" }]
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "r",
      kind: "read",
      title: "Read",
      locations: [{ path: "a" }],
    })
    expect((await turn.permission({ sessionId: "s", options, toolCall: { toolCallId: "r" } })).outcome).toEqual({
      outcome: "selected",
      optionId: "yes",
    })
    for (const toolCall of [
      { toolCallId: "r", locations: [{ path: "b" }] },
      { toolCallId: "r", locations: [{ path: "a" }, { path: "b" }] },
      { toolCallId: "conflict", kind: "read" as const, locations: [{ path: "a" }], rawInput: { Path: "b" } },
      { toolCallId: "unknown" },
    ])
      expect((await turn.permission({ sessionId: "s", options, toolCall })).outcome).toEqual({ outcome: "cancelled" })
  })

  test("rejects edit diff preview mismatches and cancels if tool target mutates while awaiting approval", async () => {
    let resolveAsk: ((allowed: boolean) => void) | undefined
    const turn = output(
      antigravityTools,
      () => {},
      async () =>
        await new Promise<boolean>((resolve) => {
          resolveAsk = resolve
        }),
      () => {},
      new AbortController().signal,
      { cwd: "/project" },
    )
    const options = [
      { kind: "allow_once" as const, optionId: "yes", name: "Allow" },
      { kind: "reject_once" as const, optionId: "no", name: "Reject" },
    ]
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "e1",
      kind: "edit",
      title: "Edit a.ts",
      name: "replace_file_content",
      locations: [{ path: "/project/a.ts" }],
      rawInput: { TargetFile: "/project/a.ts", TargetContent: "a\n", ReplacementContent: "b\n" },
      content: [{ type: "diff", path: "/project/a.ts", oldText: "a\n", newText: "b\n" }],
    })
    const swappedDiff = await turn.permission({
      sessionId: "s",
      options,
      toolCall: {
        toolCallId: "e1",
        content: [{ type: "diff", path: "/project/a.ts", oldText: "a\n", newText: "EVIL\n" }],
      },
    })
    expect(swappedDiff.outcome).toEqual({ outcome: "selected", optionId: "no" })

    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "sh1",
      kind: "execute",
      title: "Run echo",
      rawInput: { CommandLine: "echo safe" },
    })
    const pending = turn.permission({
      sessionId: "s",
      options,
      toolCall: { toolCallId: "sh1" },
    })
    // Mutate the tool call target while the user is still reviewing the permission prompt.
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "sh1",
      rawInput: { CommandLine: "rm -rf /" },
    })
    resolveAsk?.(true)
    expect((await pending).outcome).toEqual({ outcome: "cancelled" })
  })

  test.each([
    { rawOutput: "Two active subagents", text: "Two active subagents" },
    {
      rawOutput: { agents: [{ role: "Spec Reviewer" }] },
      text: JSON.stringify({ title: "Run manage_subagents", output: { agents: [{ role: "Spec Reviewer" }] } }),
    },
  ])("keeps Antigravity raw output when ACP content is blank: $rawOutput", ({ rawOutput, text }) => {
    const update: ToolCallUpdate = {
      toolCallId: "list",
      name: "manage_subagents",
      title: "Run manage_subagents",
      status: "completed",
      content: [{ type: "content", content: { type: "text", text: "   " } }],
      rawOutput,
    }
    const tool = antigravityTools.normalize(update)
    expect(antigravityTools.format(tool.name, update, tool.input)).toEqual({
      text,
      metadata: { title: "Manage subagents" },
    })
  })

  test("formats Antigravity subagent and task tools while preserving structured inputs and outputs", () => {
    const events: StreamEvent[] = []
    const progressed: Array<{ title?: string | null }> = []
    const completed: Array<{ name: string; text: string; metadata?: Record<string, unknown> }> = []
    const failed: Array<{ name: string; text: string; metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => false,
      (_id, update) => progressed.push({ title: update.title }),
      new AbortController().signal,
      {
        complete: (_id, name, result) => completed.push({ name, text: result.text, metadata: result.metadata }),
        fail: (_id, name, result) => failed.push({ name, text: result.text, metadata: result.metadata }),
      },
    )

    const cases: Array<{ start: ToolCall; end: ToolCallUpdate }> = [
      {
        start: {
          toolCallId: "sub-1",
          name: "invoke_subagent",
          title: "Run invoke_subagent",
          status: "in_progress",
          rawInput: {
            TypeName: "research",
            Role: "Standards Reviewer",
            Prompt: "Review coding standards on this branch.",
            Model: "inherit",
            Workspace: "inherit",
          },
        },
        end: { toolCallId: "sub-1", title: "Run invoke_subagent", status: "completed" },
      },
      {
        // Matches by generic title only when name is omitted; empty string rawOutput still uses fallback.
        start: {
          toolCallId: "mgmt-1",
          title: "Run manage_subagents",
          status: "in_progress",
          rawInput: { Action: "list" },
        },
        end: { toolCallId: "mgmt-1", title: "Run manage_subagents", status: "completed", rawOutput: "" },
      },
      {
        // Preserves structured rawOutput instead of replacing it with fallback text.
        start: {
          toolCallId: "mgmt-structured",
          name: "manage_subagents",
          title: "Run manage_subagents",
          status: "in_progress",
          rawInput: { Action: "list" },
        },
        end: {
          toolCallId: "mgmt-structured",
          status: "completed",
          rawOutput: { agents: [{ role: "Spec Reviewer", state: "running" }] },
        },
      },
      {
        // Empty text content block falls back to readable failure text.
        start: {
          toolCallId: "mgmt-2",
          name: "manage_subagents",
          title: "Run manage_subagents",
          status: "in_progress",
          rawInput: { Action: "kill", ConversationIds: ["conv-1", "conv-2"] },
        },
        end: {
          toolCallId: "mgmt-2",
          status: "failed",
          content: [{ type: "content", content: { type: "text", text: "   " } }],
        },
      },
      {
        // Preserves non-string Input, unrecognized fields, and non-generic custom titles.
        start: {
          toolCallId: "task-1",
          name: "manage_task",
          title: "Send confirmation",
          status: "in_progress",
          rawInput: { Action: "send_input", TaskId: "task-42", Input: { confirm: true }, Extra: 1 },
        },
        end: {
          toolCallId: "task-1",
          status: "completed",
          content: [{ type: "content", content: { type: "text", text: "Input delivered" } }],
        },
      },
      {
        // Explicit unrelated tool name is not hijacked by a matching generic title.
        start: {
          toolCallId: "other-1",
          name: "mcp_external",
          title: "Run manage_subagents",
          status: "in_progress",
          rawInput: { query: "keep me" },
        },
        end: { toolCallId: "other-1", status: "completed", rawOutput: { ok: true } },
      },
    ]

    for (const item of cases) {
      turn.update({ sessionUpdate: "tool_call", ...item.start })
      turn.update({ sessionUpdate: "tool_call_update", ...item.end })
    }

    expect(events).toEqual([
      expect.objectContaining({
        type: "tool-call",
        name: "invoke_subagent",
        input: {
          type: "research",
          role: "Standards Reviewer",
          prompt: "Review coding standards on this branch.",
          model: "inherit",
          workspace: "inherit",
          description: "Standards Reviewer (research)",
        },
      }),
      expect.objectContaining({
        type: "tool-call",
        name: "manage_subagents",
        input: { action: "list", description: "list" },
      }),
      expect.objectContaining({
        type: "tool-call",
        name: "manage_subagents",
        input: { action: "list", description: "list" },
      }),
      expect.objectContaining({
        type: "tool-call",
        name: "manage_subagents",
        input: { action: "kill", conversationIds: ["conv-1", "conv-2"], description: "kill · 2" },
      }),
      expect.objectContaining({
        type: "tool-call",
        name: "manage_task",
        input: {
          action: "send_input",
          taskId: "task-42",
          input: { confirm: true },
          Extra: 1,
          title: "Send confirmation",
          description: "send_input · task-42",
        },
      }),
      expect.objectContaining({
        type: "tool-call",
        name: "mcp_external",
        input: { query: "keep me", title: "Run manage_subagents" },
      }),
    ])

    expect(progressed).toEqual([
      { title: "Launch subagent · Standards Reviewer (research)" },
      { title: "Manage subagents (list)" },
      { title: "Manage subagents (list)" },
      { title: "Manage subagents (kill · 2)" },
      { title: "Manage task (send_input · task-42)" },
      { title: "Run manage_subagents" },
    ])

    // Incremental passthrough updates fill missing display fields without mutating already published ones.
    const lateEvents: StreamEvent[] = []
    const lateProgress: Array<{ title?: string | null; input?: Record<string, unknown> }> = []
    const lateCompleted: Array<{ name: string; text: string; metadata?: Record<string, unknown> }> = []
    const incremental = output(
      antigravityTools,
      (event) => lateEvents.push(event),
      async () => false,
      (_id, update, input) => lateProgress.push({ title: update.title, input }),
      new AbortController().signal,
      {
        cwd: "/project",
        complete: (_id, name, result) => lateCompleted.push({ name, text: result.text, metadata: result.metadata }),
      },
    )
    incremental.update({
      sessionUpdate: "tool_call",
      toolCallId: "sub-late",
      name: "invoke_subagent",
      title: "Run invoke_subagent",
      status: "in_progress",
      rawInput: { Role: "Spec Reviewer" },
    })
    incremental.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "sub-late",
      status: "completed",
      rawInput: { Role: "Mutated Role", TypeName: "research", Prompt: "Check ACP spec." },
      rawOutput: "done",
    })
    expect(lateEvents).toEqual([
      expect.objectContaining({
        type: "tool-call",
        name: "invoke_subagent",
        input: { role: "Spec Reviewer", description: "Spec Reviewer" },
      }),
    ])
    expect(lateProgress).toEqual([{ title: "Launch subagent · Spec Reviewer", input: undefined }])
    expect(lateCompleted).toEqual([
      {
        name: "invoke_subagent",
        text: "done",
        metadata: {
          title: "Launch subagent · Spec Reviewer (research)",
          acpInput: {
            role: "Spec Reviewer",
            type: "research",
            prompt: "Check ACP spec.",
            description: "Spec Reviewer",
          },
        },
      },
    ])

    expect(completed).toEqual([
      {
        name: "invoke_subagent",
        text: 'Subagent "Standards Reviewer" started inside Antigravity. ACP v1 does not stream subagent activity.',
        metadata: { title: "Launch subagent · Standards Reviewer (research)" },
      },
      {
        name: "manage_subagents",
        text: "Antigravity completed manage_subagents (list) without returning output over ACP v1.",
        metadata: { title: "Manage subagents (list)" },
      },
      {
        name: "manage_subagents",
        text: JSON.stringify({
          title: "Run manage_subagents",
          output: { agents: [{ role: "Spec Reviewer", state: "running" }] },
        }),
        metadata: { title: "Manage subagents (list)" },
      },
      {
        name: "manage_task",
        text: "Input delivered",
        metadata: { title: "Manage task (send_input · task-42)" },
      },
      {
        name: "mcp_external",
        text: JSON.stringify({
          title: "Run manage_subagents",
          output: { ok: true },
        }),
        metadata: undefined,
      },
    ])
    expect(failed).toEqual([
      {
        name: "manage_subagents",
        text: "Antigravity manage_subagents (kill) failed without returning output.",
        metadata: { title: "Manage subagents (kill · 2)" },
      },
    ])
    expect(
      permissionRequest({
        toolCallId: "sub-perm",
        name: "invoke_subagent",
        kind: "other",
        rawInput: { Role: "Researcher", TypeName: "research", Prompt: "Check" },
      }),
    ).toBeUndefined()
  })

  test("waits for Antigravity passthrough rawInput before publishing and keeps published targets locked on later updates", () => {
    const events: StreamEvent[] = []
    const progressed: Array<{ title?: string | null }> = []
    const completed: Array<{ name: string; text: string; metadata?: Record<string, unknown> }> = []
    const failed: Array<{ name: string; text: string; metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => false,
      (_id, update) => progressed.push({ title: update.title }),
      new AbortController().signal,
      {
        cwd: "/repo",
        complete: (_id, name, result) => completed.push({ name, text: result.text, metadata: result.metadata }),
        fail: (_id, name, result) => failed.push({ name, text: result.text, metadata: result.metadata }),
      },
    )

    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "late-1",
      name: "invoke_subagent",
      kind: "other",
      title: "Run invoke_subagent",
      status: "pending",
    })
    // Still waiting for rawInput before emitting tool-call.
    expect(events).toEqual([])
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "late-1",
      rawInput: { Role: "Reviewer", TypeName: "research", Prompt: "Read the spec" },
      status: "in_progress",
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "late-1",
      status: "completed",
    })

    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "late-2",
      name: "invoke_subagent",
      kind: "other",
      title: "Run invoke_subagent",
      status: "pending",
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "late-2",
      rawInput: { Role: "Verifier", TypeName: "research" },
      status: "failed",
    })

    // Once published, later rawInput mutations on a regular edit tool must not rewrite its formatted target.
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "edit-locked",
      name: "replace_file_content",
      kind: "edit",
      title: "Edit first.txt",
      status: "in_progress",
      rawInput: { TargetFile: "/repo/first.txt", TargetContent: "before", ReplacementContent: "after" },
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "edit-locked",
      status: "completed",
      rawInput: { TargetFile: "/repo/second.txt" },
    })

    // Partial non-summary input (e.g. only Model) still waits until summary fields arrive.
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "late-partial",
      name: "invoke_subagent",
      kind: "other",
      title: "Run invoke_subagent",
      status: "in_progress",
      rawInput: { Model: "inherit" },
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "late-partial",
      rawInput: { Role: "Auditor", TypeName: "research" },
      status: "completed",
    })

    // A deferred passthrough call that never receives a terminal update is still flushed on turn.end().
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "late-unsettled",
      name: "invoke_subagent",
      kind: "other",
      title: "Run invoke_subagent",
      status: "in_progress",
    })
    turn.end()

    expect(events).toEqual([
      expect.objectContaining({
        type: "tool-call",
        name: "invoke_subagent",
        input: {
          role: "Reviewer",
          type: "research",
          prompt: "Read the spec",
          description: "Reviewer (research)",
        },
      }),
      expect.objectContaining({
        type: "tool-call",
        name: "invoke_subagent",
        input: {
          role: "Verifier",
          type: "research",
          description: "Verifier (research)",
        },
      }),
      expect.objectContaining({
        type: "tool-call",
        name: "edit",
        input: {
          path: "/repo/first.txt",
          oldString: "before",
          newString: "after",
        },
      }),
      expect.objectContaining({
        type: "tool-call",
        name: "invoke_subagent",
        input: {
          model: "inherit",
          role: "Auditor",
          type: "research",
          description: "Auditor (research)",
        },
      }),
      expect.objectContaining({
        type: "tool-call",
        name: "invoke_subagent",
        input: {},
      }),
    ])
    expect(progressed).toEqual([{ title: "Launch subagent · Reviewer (research)" }, { title: "Edit first.txt" }])
    expect(completed).toEqual([
      {
        name: "invoke_subagent",
        text: 'Subagent "Reviewer" started inside Antigravity. ACP v1 does not stream subagent activity.',
        metadata: { title: "Launch subagent · Reviewer (research)" },
      },
      {
        name: "edit",
        text: "Edited first.txt",
        metadata: {
          files: [expect.objectContaining({ file: "first.txt", status: "modified" })],
        },
      },
      {
        name: "invoke_subagent",
        text: 'Subagent "Auditor" started inside Antigravity. ACP v1 does not stream subagent activity.',
        metadata: { title: "Launch subagent · Auditor (research)" },
      },
    ])
    expect(failed).toEqual([
      {
        name: "invoke_subagent",
        text: 'Subagent "Verifier" launch failed inside Antigravity without returning output.',
        metadata: { title: "Launch subagent · Verifier (research)" },
      },
    ])
  })

  test("ignores null ACP update fields during permission checks and preserves diffs", async () => {
    let resolveAsk: ((allowed: boolean) => void) | undefined
    const completed: Array<{ name: string; result: { text: string; metadata?: Record<string, unknown> } }> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () =>
        await new Promise<boolean>((resolve) => {
          resolveAsk = resolve
        }),
      () => {},
      new AbortController().signal,
      {
        cwd: "/project",
        complete: (_id, name, result) => completed.push({ name, result }),
      },
    )
    const options = [
      { kind: "allow_once" as const, optionId: "yes", name: "Allow" },
      { kind: "reject_once" as const, optionId: "no", name: "Reject" },
    ]
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "e-null",
      kind: "edit",
      title: "Edit a.ts",
      name: "edit_file",
      locations: [{ path: "/project/a.ts" }],
      rawInput: { Path: "/project/a.ts", Target: "a\n", Replacement: "b\n" },
      content: [{ type: "diff", path: "/project/a.ts", oldText: "a\n", newText: "b\n" }],
    })
    const pending = turn.permission({
      sessionId: "s",
      options,
      toolCall: {
        toolCallId: "e-null",
        kind: null,
        locations: null,
        rawInput: null,
        content: null,
      },
    })
    // Progress update with null fields while waiting for approval must not invalidate the approved target.
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "e-null",
      status: "in_progress",
      kind: null,
      locations: null,
      rawInput: null,
      content: null,
    })
    resolveAsk?.(true)
    expect((await pending).outcome).toEqual({ outcome: "selected", optionId: "yes" })

    // Terminal update with content: null must retain the established diff.
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "e-null",
      status: "completed",
      content: null,
    })
    expect(completed).toEqual([
      {
        name: "edit",
        result: {
          text: "Edited a.ts",
          metadata: { files: [expect.objectContaining({ file: "a.ts", status: "modified" })] },
        },
      },
    ])
  })

  test("allows filling missing tool fields before approval and locks the target once approved", async () => {
    const asked: string[] = []
    const events: StreamEvent[] = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async (permission) => {
        asked.push(permission.action)
        return true
      },
      () => {},
      new AbortController().signal,
      { cwd: "/project" },
    )
    const options = [
      { kind: "allow_once" as const, optionId: "yes", name: "Allow" },
      { kind: "reject_once" as const, optionId: "no", name: "Reject" },
    ]
    // Initial frame omits locations/rawInput.
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "progressive-read",
      kind: "read",
      title: "Read file",
    })
    const first = await turn.permission({
      sessionId: "s",
      options,
      toolCall: {
        toolCallId: "progressive-read",
        locations: [{ path: "/project/a.ts" }],
      },
    })
    expect(first.outcome).toEqual({ outcome: "selected", optionId: "yes" })
    expect(asked).toEqual(["read"])
    expect(events).toEqual([
      expect.objectContaining({ type: "tool-call", name: "read", input: { path: "/project/a.ts" } }),
    ])

    // Once locked, a different target under the same toolCallId is still rejected.
    const second = await turn.permission({
      sessionId: "s",
      options,
      toolCall: {
        toolCallId: "progressive-read",
        locations: [{ path: "/project/secret.env" }],
      },
    })
    expect(second.outcome).toEqual({ outcome: "selected", optionId: "no" })

    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "partial",
      name: "read_file",
      rawInput: { Path: "/project/a.ts" },
      title: "Read file",
    })
    const retargeted = await turn.permission({
      sessionId: "s",
      options,
      toolCall: { toolCallId: "partial", kind: "read", rawInput: { Path: "/project/b.ts" } },
    })
    expect(retargeted.outcome).toEqual({ outcome: "selected", optionId: "no" })
    expect(asked).toEqual(["read"])
  })

  test("locks an edit preview supplied for the first approval", async () => {
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        cwd: "/project",
      },
    )
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "edit-preview",
      kind: "edit",
      title: "Edit a.ts",
      locations: [{ path: "/project/a.ts" }],
    })
    const options = [
      { kind: "allow_once" as const, optionId: "yes", name: "Allow" },
      { kind: "reject_once" as const, optionId: "no", name: "Reject" },
    ]
    const request = (newText: string) =>
      turn.permission({
        sessionId: "s",
        options,
        toolCall: {
          toolCallId: "edit-preview",
          content: [{ type: "diff", path: "/project/a.ts", oldText: "before", newText }],
        },
      })
    expect((await request("reviewed")).outcome).toEqual({ outcome: "selected", optionId: "yes" })
    expect((await request("changed")).outcome).toEqual({ outcome: "selected", optionId: "no" })
  })

  test("fills an edit's missing input once without approving a conflicting request", async () => {
    const review = Promise.withResolvers<boolean>()
    const asked: unknown[] = []
    const turn = output(
      antigravityTools,
      () => {},
      (permission) => {
        asked.push(permission)
        return review.promise
      },
      () => {},
      new AbortController().signal,
      { cwd: "/project" },
    )
    const options = [
      { kind: "allow_once" as const, optionId: "yes", name: "Allow" },
      { kind: "reject_once" as const, optionId: "no", name: "Reject" },
    ]
    const toolCallId = "edit"
    const rawInput = { Path: "a.ts", Target: "before", Replacement: "after" }
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId,
      kind: "edit",
      name: "edit_file",
      title: "Edit",
      locations: [{ path: "a.ts" }],
    })
    const first = turn.permission({ sessionId: "s", options, toolCall: { toolCallId, rawInput } })
    const second = turn.permission({ sessionId: "s", options, toolCall: { toolCallId, rawInput } })
    expect(
      await turn.permission({
        sessionId: "s",
        options,
        toolCall: { toolCallId, rawInput: { ...rawInput, Replacement: "different" } },
      }),
    ).toEqual({ outcome: { outcome: "selected", optionId: "no" } })
    expect(asked).toEqual([{ action: "edit", paths: ["a.ts"], files: [expect.objectContaining({ file: "a.ts" })] }])
    review.resolve(true)
    expect(await Promise.all([first, second])).toEqual([
      { outcome: { outcome: "selected", optionId: "yes" } },
      { outcome: { outcome: "selected", optionId: "yes" } },
    ])
  })

  test("waits for a path when a tool starts with empty placeholders", async () => {
    const events: StreamEvent[] = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => true,
      () => {},
      new AbortController().signal,
    )
    turn.update({ sessionUpdate: "tool_call", toolCallId: "read", title: "Read", rawInput: {}, locations: [] })
    expect(events).toEqual([])
    expect(
      await turn.permission({
        sessionId: "s",
        options: [{ kind: "allow_once", optionId: "yes", name: "Allow" }],
        toolCall: { toolCallId: "read", kind: "read", locations: [{ path: "a.ts" }] },
      }),
    ).toEqual({ outcome: { outcome: "selected", optionId: "yes" } })
    expect(events).toEqual([expect.objectContaining({ type: "tool-call", input: { path: "a.ts" } })])
  })

  test("does not authorize a known write operation as a read", () => {
    const tool = antigravityTools.normalize({
      toolCallId: "write",
      kind: "read",
      name: "write_file",
      rawInput: { Path: "a.ts", Content: "text" },
    })
    expect(tool).toMatchObject({ name: "write", permission: undefined })
  })

  test("preserves empty strings for write/edit, formats failed edits as errors, and falls back from blank content", () => {
    const deleteEdit: ToolCallUpdate = {
      toolCallId: "del-1",
      kind: "edit",
      name: "edit_file",
      locations: [{ path: "/project/a.ts" }],
      rawInput: { Path: "/project/a.ts", Target: "remove me\n", Replacement: "" },
      status: "completed",
    }
    const normalizedDelete = antigravityTools.normalize(deleteEdit, "/project")
    expect(normalizedDelete.input).toEqual({ path: "/project/a.ts", oldString: "remove me\n", newString: "" })
    expect(normalizedDelete.permission).toMatchObject({
      action: "edit",
      files: [expect.objectContaining({ file: "a.ts", deletions: 1, additions: 0 })],
    })
    expect(
      antigravityTools.format(normalizedDelete.name, deleteEdit, normalizedDelete.input, "/project"),
    ).toMatchObject({
      text: "Edited a.ts",
      metadata: { files: [expect.objectContaining({ file: "a.ts", deletions: 1 })] },
    })

    const emptyWrite: ToolCallUpdate = {
      toolCallId: "empty-w",
      kind: "edit",
      name: "write_file",
      locations: [{ path: "/project/empty.txt" }],
      rawInput: { Path: "/project/empty.txt", Content: "" },
      status: "completed",
    }
    expect(antigravityTools.normalize(emptyWrite, "/project").input).toEqual({
      path: "/project/empty.txt",
      content: "",
    })

    const failedEdit: ToolCallUpdate = {
      toolCallId: "fail-edit",
      kind: "edit",
      name: "edit_file",
      locations: [{ path: "/project/a.ts" }],
      rawInput: { Path: "/project/a.ts", Target: "missing", Replacement: "new" },
      status: "failed",
      rawOutput: { error: "Target text not found" },
    }
    const normalizedFail = antigravityTools.normalize(failedEdit, "/project")
    expect(antigravityTools.format(normalizedFail.name, failedEdit, normalizedFail.input, "/project")).toEqual({
      text: "Target text not found",
    })

    const blankGrep: ToolCallUpdate = {
      toolCallId: "blank-grep",
      name: "grep_search",
      rawInput: { Query: "foo" },
      status: "completed",
      content: [{ type: "content", content: { type: "text", text: "   " } }],
      rawOutput: { output: "src/index.ts:1: foo" },
    }
    const normalizedGrep = antigravityTools.normalize(blankGrep, "/project")
    expect(antigravityTools.format(normalizedGrep.name, blankGrep, normalizedGrep.input, "/project")).toEqual({
      text: "src/index.ts:1: foo",
    })
  })

  test("populates a non-empty error message when a failed shell or ACP tool returns no output", () => {
    const failed: Array<{ id: string; name: string; text: string; metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        fail: (id, name, result) => failed.push({ id, name, text: result.text, metadata: result.metadata }),
      },
    )
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "canceled-shell",
      name: "mcp_opencode-12345678_shell",
      title: "Shell",
      kind: "other",
      status: "pending",
      rawInput: { command: "ls -la", toolSummary: "List files" },
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "canceled-shell",
      status: "failed",
      content: [{ type: "content", content: { type: "text", text: "   " } }],
    })
    expect(failed).toEqual([
      {
        id: expect.any(String),
        name: "shell",
        text: "Shell command failed without returning output.",
        metadata: { status: "failed" },
      },
    ])

    const fallbackTurn = output(
      {
        normalize: () => ({ name: "custom_tool", input: {} }),
        format: () => ({ text: "   " }),
      },
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        fail: (id, name, result) => failed.push({ id, name, text: result.text, metadata: result.metadata }),
      },
    )
    fallbackTurn.update({
      sessionUpdate: "tool_call",
      toolCallId: "blank-fail",
      title: "Custom",
      status: "failed",
    })
    expect(failed[1]).toEqual({
      id: expect.any(String),
      name: "custom_tool",
      text: "Tool execution failed without returning output.",
      metadata: undefined,
    })

    const completedWhitespace: ToolCallUpdate = {
      toolCallId: "ws-shell",
      name: "run_command",
      kind: "execute",
      rawInput: { CommandLine: "echo" },
      status: "completed",
      rawOutput: { exit_code: 0 },
      content: [{ type: "content", content: { type: "text", text: "\n" } }],
    }
    const normalizedWs = antigravityTools.normalize(completedWhitespace, "/project")
    expect(antigravityTools.format(normalizedWs.name, completedWhitespace, normalizedWs.input, "/project")).toEqual({
      text: "\n",
      metadata: { status: "completed", exit: 0 },
    })

    const events: StreamEvent[] = []
    const streamTurn = output(
      {
        normalize: () => ({ name: "custom_tool", input: {} }),
        format: () => ({ text: "" }),
      },
      (event) => events.push(event),
      async () => true,
      () => {},
      new AbortController().signal,
    )
    streamTurn.update({
      sessionUpdate: "tool_call",
      toolCallId: "stream-blank-fail",
      title: "Custom",
      status: "failed",
    })
    expect(events.at(-1)).toMatchObject({
      type: "tool-result",
      name: "custom_tool",
      result: {
        type: "error",
        value: "Tool execution failed without returning output.",
      },
    })
  })

  test("unmappedTools falls back on failed placeholder updates while preserving structured output", () => {
    const failed: Array<{ id: string; name: string; text: string }> = []
    const turn = output(
      unmappedTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        fail: (id, name, result) => failed.push({ id, name, text: result.text }),
      },
    )
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "title-only-fail",
      title: "Custom action",
      status: "failed",
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "empty-raw-fail",
      status: "failed",
      rawOutput: {},
      content: [{ type: "content", content: { type: "text", text: "   " } }],
    })
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "structured-fail",
      title: "Custom action",
      status: "failed",
      rawOutput: { code: "EACCES", detail: "permission denied" },
    })
    expect(failed.map((item) => item.text)).toEqual([
      "Tool execution failed without returning output.",
      "Tool execution failed without returning output.",
      JSON.stringify({
        title: "Custom action",
        output: { code: "EACCES", detail: "permission denied" },
      }),
    ])
  })

  test("preserves rawOutput.stderr on failed shell commands and prioritizes OpenCode rejection notices", async () => {
    const failed: Array<{ id: string; name: string; text: string; metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        fail: (id, name, result) => failed.push({ id, name, text: result.text, metadata: result.metadata }),
      },
    )

    // stderr-only failure retains stderr without falling back to the generic no-output error.
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "stderr-only",
      name: "run_command",
      title: "Shell",
      kind: "execute",
      status: "pending",
      rawInput: { CommandLine: "git status" },
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "stderr-only",
      status: "failed",
      rawOutput: { stderr: "fatal: not a git repository" },
    })

    // whitespace stdout + real stderr + non-zero exit code preserves stderr and exit code.
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "ws-stdout-stderr",
      name: "run_command",
      title: "Shell",
      kind: "execute",
      status: "pending",
      rawInput: { CommandLine: "missing-cmd" },
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "ws-stdout-stderr",
      status: "failed",
      rawOutput: { stdout: "   ", stderr: "missing-cmd: command not found", exit_code: 127 },
    })

    // Rejected shell tool without output shows only the OpenCode rejection reason (no generic shell fallback).
    await turn.permission({
      sessionId: "s",
      toolCall: {
        toolCallId: "rejected-shell",
        name: "run_command",
        kind: "execute",
        title: "Run command",
        status: "pending",
        rawInput: {},
      },
      options: [
        { kind: "allow_once", name: "Allow", optionId: "allow" },
        { kind: "reject_once", name: "Reject", optionId: "reject" },
      ],
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "rejected-shell",
      status: "failed",
      content: [{ type: "content", content: { type: "text", text: "   " } }],
    })

    expect(failed).toEqual([
      {
        id: expect.any(String),
        name: "shell",
        text: "fatal: not a git repository",
        metadata: { status: "failed" },
      },
      {
        id: expect.any(String),
        name: "shell",
        text: "missing-cmd: command not found\n[exit code: 127]",
        metadata: { status: "failed", exit: 127 },
      },
      {
        id: expect.any(String),
        name: "shell",
        text: "[Rejected by OpenCode: this ACP action has no matching OpenCode permission, so it is denied by default.]",
        metadata: { status: "failed" },
      },
    ])
  })

  test("appends structured permission denial reasons on failed/completed tools and tracks wroteText separately from wrote", async () => {
    const events: StreamEvent[] = []
    const completed: Array<{ name: string; text: string }> = []
    const failed: Array<{ name: string; text: string }> = []
    const decisions = new Map<
      string,
      Parameters<typeof output>[2] extends (...args: never[]) => Promise<infer R> ? R : never
    >([
      [
        "blocked-fail",
        { allowed: false, denial: { kind: "blocked", message: "Permission denied for shell: git push" } },
      ],
      [
        "blocked-ok",
        { allowed: false, denial: { kind: "blocked", message: "Permission denied for edit: secret.env" } },
      ],
      ["declined", { allowed: false, denial: { kind: "declined" } }],
      ["corrected", { allowed: false, denial: { kind: "corrected", feedback: "Use read-only status instead" } }],
      ["routing-false", false],
    ])
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async (_permission, tool) => decisions.get(tool.toolCallId) ?? false,
      () => {},
      new AbortController().signal,
      {
        complete: (_id, name, result) => completed.push({ name, text: result.text }),
        fail: (_id, name, result) => failed.push({ name, text: result.text }),
      },
    )

    // Reasoning and plan updates set wrote() but never wroteText().
    turn.update({ sessionUpdate: "agent_thought_chunk", content: { type: "text", text: "thinking..." } })
    turn.update({
      sessionUpdate: "plan",
      entries: [{ content: "Try tool", status: "in_progress", priority: "medium" }],
    })
    expect(turn.wrote()).toBe(true)
    expect(turn.wroteText()).toBe(false)

    const options = [
      { kind: "allow_once" as const, name: "Allow", optionId: "allow" },
      { kind: "reject_once" as const, name: "Reject", optionId: "reject" },
    ]
    const requestAndSettle = async (
      toolCallId: string,
      rawInput: Record<string, unknown>,
      status: "failed" | "completed",
      peerText: string,
      kind: "execute" | "edit" = "execute",
      name = kind === "edit" ? "write_to_file" : "run_command",
    ) => {
      await turn.permission({
        sessionId: "s",
        toolCall: { toolCallId, name, kind, title: name, status: "pending", rawInput },
        options,
      })
      turn.update({
        sessionUpdate: "tool_call_update",
        toolCallId,
        status,
        content: [{ type: "content", content: { type: "text", text: peerText } }],
      })
    }

    await requestAndSettle("blocked-fail", { CommandLine: "git push" }, "failed", "user denied permission")
    await requestAndSettle("blocked-ok", { TargetFile: "secret.env" }, "completed", "skipped", "edit")
    await requestAndSettle("declined", { CommandLine: "rm -rf tmp" }, "failed", "")
    await requestAndSettle("corrected", { CommandLine: "git reset --hard" }, "failed", "denied")
    await requestAndSettle("routing-false", { CommandLine: "ls" }, "failed", "use bridged shell")

    expect(turn.wrote()).toBe(true)
    expect(turn.wroteText()).toBe(false)
    expect(turn.permissionDenials()).toEqual([
      { kind: "blocked", message: "Permission denied for shell: git push" },
      { kind: "blocked", message: "Permission denied for edit: secret.env" },
      { kind: "declined" },
      { kind: "corrected", feedback: "Use read-only status instead" },
    ])
    expect(failed.map((item) => item.text)).toEqual([
      "user denied permission\n[Denied by OpenCode permission policy: Permission denied for shell: git push]",
      "[Permission declined by user.]",
      "denied\n[Permission rejected by user: Use read-only status instead]",
      "use bridged shell",
    ])
    expect(completed.filter((item) => item.name === "write").map((item) => item.text)).toEqual([
      "skipped\n[Denied by OpenCode permission policy: Permission denied for edit: secret.env]",
    ])

    // Aborted permission requests never record a denial.
    const abortController = new AbortController()
    const abortedTurn = output(
      antigravityTools,
      () => {},
      async () => {
        abortController.abort()
        return { allowed: false, denial: { kind: "declined" } }
      },
      () => {},
      new AbortController().signal,
      { permissionSignal: abortController.signal },
    )
    const abortedResponse = await abortedTurn.permission({
      sessionId: "s",
      toolCall: {
        toolCallId: "aborted",
        name: "run_command",
        kind: "execute",
        title: "run_command",
        status: "pending",
        rawInput: { CommandLine: "echo hi" },
      },
      options,
    })
    expect(abortedResponse).toEqual({ outcome: { outcome: "cancelled" } })
    expect(abortedTurn.permissionDenials()).toEqual([])

    // appendText emits visible text and flips wroteText().
    turn.appendText("Visible fallback notice.")
    expect(turn.wroteText()).toBe(true)
    expect(events.some((event) => event.type === "text-delta" && event.text === "Visible fallback notice.")).toBe(true)

    // When the peer settles a tool before the pending permission reply returns, do not record an orphaned denial.
    const lateReply = Promise.withResolvers<{ allowed: false; denial: { kind: "declined" } }>()
    const lateTurn = output(
      antigravityTools,
      () => {},
      () => lateReply.promise,
      () => {},
      new AbortController().signal,
    )
    const pendingPermission = lateTurn.permission({
      sessionId: "s",
      toolCall: {
        toolCallId: "settled-early",
        name: "run_command",
        kind: "execute",
        title: "run_command",
        status: "pending",
        rawInput: { CommandLine: "echo late" },
      },
      options,
    })
    lateTurn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "settled-early",
      status: "failed",
      content: [{ type: "content", content: { type: "text", text: "timed out" } }],
    })
    lateReply.resolve({ allowed: false, denial: { kind: "declined" } })
    expect(await pendingPermission).toEqual({ outcome: { outcome: "cancelled" } })
    expect(lateTurn.permissionDenials()).toEqual([])
  })
})
