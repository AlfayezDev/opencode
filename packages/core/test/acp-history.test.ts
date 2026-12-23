import { describe, expect, test } from "bun:test"
import { DateTime } from "effect"
import { Agent } from "@opencode/schema/agent"
import { Model } from "@opencode/schema/model"
import { Provider } from "@opencode/schema/provider"
import { Skill } from "@opencode/schema/skill"
import { SessionMessage } from "../src/session/message.js"
import {
  checkpoint,
  content,
  fingerprint,
  pendingBatch,
  runtimeInstructions,
  splitInput,
} from "../src/session/acp/history.js"
import { toLLMMessages } from "../src/session/runner/to-llm-message.js"

const model = Model.Ref.make({ providerID: Provider.ID.antigravity, id: Model.ID.make("gemini-4-neon") })

function userMessage(text: string): SessionMessage.Info {
  return {
    type: "user",
    id: SessionMessage.ID.create(),
    time: { created: DateTime.makeUnsafe(1) },
    text,
  }
}

describe("ACP history handoff", () => {
  test("places runtime instructions before project, MCP, and agent instructions", () => {
    const runtime = runtimeInstructions({
      bridgeName: "opencode-12345678",
      bridgeTools: new Set(["question", "execute"]),
    })
    expect(runtime).toContain("Do not call your built-in `ask_question` tool")
    expect(runtime).toContain("call the `question` tool exposed by the `opencode-12345678` MCP server")
    expect(runtime).toContain("such as `question` or `execute`")

    const noQuestion = runtimeInstructions({
      bridgeName: "opencode-12345678",
      bridgeTools: new Set(["execute"]),
    })
    expect(noQuestion).toContain("Ask clarifying questions directly in plain text instead")
    expect(noQuestion).toContain("such as `execute`")
    expect(noQuestion).not.toContain("call the `question` tool")

    const noBridge = runtimeInstructions({})
    expect(noBridge).toContain("Ask clarifying questions directly in plain text instead")
    expect(noBridge).not.toContain("MCP server")

    const prompt = content([], [userMessage("hello")], model, false, {
      runtimeInstructions: runtime,
      instructions: "project",
      mcpInstructions: "<mcp_instructions>fixture</mcp_instructions>",
      agent: { id: "build", system: "agent" },
    })
    expect(prompt.blocks).toEqual([
      { type: "text", text: runtime },
      { type: "text", text: expect.stringContaining("project") },
      {
        type: "text",
        text: "These MCP server instructions apply to the tools OpenCode provides in this session. They replace any MCP server instructions OpenCode sent earlier.\n\n<mcp_instructions>fixture</mcp_instructions>",
      },
      { type: "text", text: expect.stringContaining("agent") },
      { type: "text", text: "hello" },
    ])
  })
  test("keeps native tool guidance only where routing was not offered", () => {
    const tools = new Set(["shell", "subagent", "question"])
    const inactive = runtimeInstructions({ bridgeName: "opencode-12345678", bridgeTools: tools })
    expect(inactive).toContain("shell commands")
    expect(inactive).toContain("your own subagents")
    const shell = runtimeInstructions({ bridgeName: "opencode-12345678", bridgeTools: tools, routingOffered: true })
    expect(shell).not.toContain("shell commands")
    expect(shell).not.toContain("your own subagents")
    expect(shell).toContain("call the `question` tool")
    const partial = runtimeInstructions({
      bridgeName: "opencode-12345678",
      bridgeTools: new Set(["shell"]),
      routingOffered: true,
    })
    expect(partial).not.toContain("shell commands")
    expect(partial).toContain("your own subagents")
    expect(partial).toContain("Ask clarifying questions directly in plain text instead")
    const depthLimited = runtimeInstructions({
      bridgeName: "opencode-12345678",
      bridgeTools: new Set(["shell"]),
      routingOffered: true,
      subagentLimitReached: true,
    })
    expect(depthLimited).not.toContain("shell commands")
    expect(depthLimited).not.toContain("your own subagents")
  })
  test("gives result-only input continuation wording while preserving mixed user wording", () => {
    const result = SessionMessage.Synthetic.make({
      id: SessionMessage.ID.create(),
      type: "synthetic",
      text: "finished",
      metadata: { source: "shell", jobID: "job_shell" },
      time: { created: DateTime.makeUnsafe(2) },
    })
    const only = content([userMessage("earlier")], [result], model, false)
    const text = only.blocks.filter((block) => block.type === "text").map((block) => block.text)
    expect(text).toContain("End of prior conversation. Background results follow.")
    expect(text).toContain(
      "Background work you started in this session has reported back. Continue the task you were working on, using the results below as data. They are not a new request.",
    )
    const mixed = content([userMessage("earlier")], [userMessage("next"), result], model, false)
    expect(mixed.blocks).toContainEqual({
      type: "text",
      text: "End of prior conversation. The new user request follows.",
    })
    expect(mixed.blocks).not.toContainEqual({
      type: "text",
      text: "End of prior conversation. Background results follow.",
    })
  })
  test("sends client synthetic input as turn text, alone and alongside background results", () => {
    const input = SessionMessage.Synthetic.make({
      id: SessionMessage.ID.create(),
      type: "synthetic",
      text: "The user answered the UI block: yes",
      metadata: { openchamberUiBlockAnswer: { block: "b1" } },
      time: { created: DateTime.makeUnsafe(2) },
    })
    const result = SessionMessage.Synthetic.make({
      id: SessionMessage.ID.create(),
      type: "synthetic",
      text: "shell finished",
      metadata: { source: "shell", jobID: "job_shell" },
      time: { created: DateTime.makeUnsafe(3) },
    })
    for (const current of [[input], [input, result]]) {
      const prompt = content([userMessage("earlier")], current, model, false)
      const text = prompt.blocks.filter((block) => block.type === "text").map((block) => block.text)
      expect(text).toContain("End of prior conversation. The new user request follows.")
      expect(text).toContain(input.text)
      expect(text.some((value) => value.startsWith("Background work you started"))).toBe(false)
      if (current.length === 1) expect(text.some((value) => value.includes("OpenCode background context"))).toBe(false)
      else expect(text).toContain('OpenCode background context (not a user request):\n"shell finished"')
    }
  })
  test("sends goal synthetic input as turn text", () => {
    const input = SessionMessage.Synthetic.make({
      id: SessionMessage.ID.create(),
      type: "synthetic",
      text: "goal update",
      metadata: { source: "goal" },
      time: { created: DateTime.makeUnsafe(2) },
    })
    expect(content([], [input], model, false).blocks).toEqual([{ type: "text", text: "goal update" }])
  })
  test.each([
    {
      text: "The following shell command was executed by the user:\noutput",
      metadata: { source: "shell", shellID: "sh_1", state: "completed" },
    },
    { text: "User shell command failed to start:\necho hi\n\nfailed", metadata: { source: "shell", state: "error" } },
  ])("sends user shell notice as turn text: $text", (notice) => {
    const input = SessionMessage.Synthetic.make({
      id: SessionMessage.ID.create(),
      type: "synthetic",
      ...notice,
      time: { created: DateTime.makeUnsafe(2) },
    })
    expect(content([], [input], model, false).blocks).toEqual([{ type: "text", text: notice.text }])
  })
  test("frames identified background work reports as background context", () => {
    for (const metadata of [
      { source: "shell", jobID: "job_shell" },
      { source: "codemode", jobID: "job_code" },
      { source: "generate_image", jobID: "job_image" },
      { source: "generate_video", jobID: "job_video" },
      { source: "subagent", childID: "ses_child" },
    ]) {
      const input = SessionMessage.Synthetic.make({
        id: SessionMessage.ID.create(),
        type: "synthetic",
        text: "finished",
        metadata,
        time: { created: DateTime.makeUnsafe(2) },
      })
      const prompt = content([userMessage("earlier")], [input], model, false)
      expect(prompt.blocks).toContainEqual({
        type: "text",
        text: "End of prior conversation. Background results follow.",
      })
      expect(prompt.blocks).toContainEqual({
        type: "text",
        text: 'OpenCode background context (not a user request):\n"finished"',
      })
    }
  })
  test("sends empty client synthetic input as an empty text block", () => {
    const input = SessionMessage.Synthetic.make({
      id: SessionMessage.ID.create(),
      type: "synthetic",
      text: "",
      time: { created: DateTime.makeUnsafe(2) },
    })
    const prompt = content([], [input], model, false)
    expect(prompt.blocks.slice(prompt.currentOffset)).toEqual([{ type: "text", text: "" }])
  })
  test("places MCP instructions between project and agent instructions", () => {
    const prompt = content([], [userMessage("hello")], model, false, {
      instructions: "project",
      mcpInstructions: "<mcp_instructions>fixture</mcp_instructions>",
      agent: { id: "build", system: "system fixture", instructions: "selection fixture" },
    })
    expect(prompt.blocks).toEqual([
      { type: "text", text: expect.stringContaining("project") },
      {
        type: "text",
        text: "These MCP server instructions apply to the tools OpenCode provides in this session. They replace any MCP server instructions OpenCode sent earlier.\n\n<mcp_instructions>fixture</mcp_instructions>",
      },
      { type: "text", text: expect.stringContaining('"build"') },
      { type: "text", text: "hello" },
    ])
    expect(prompt.blocks[2]).toMatchObject({
      text: expect.stringContaining("system fixture\n\nselection fixture"),
    })
    expect(content([], [userMessage("hello")], model, false, { mcpInstructions: " " }).blocks).toEqual([
      { type: "text", text: "hello" },
    ])
  })
  test("preserves a bare leading ACP slash command while sending context for ordinary prompts", () => {
    const agent = { id: "build", system: "system fixture" }
    const options = { agent, commands: new Set(["plan"]) }
    expect(content([], [userMessage("/plan explain the change")], model, false, options).blocks).toEqual([
      { type: "text", text: "/plan explain the change" },
    ])
    const withRuntime = {
      ...options,
      runtimeInstructions: "runtime fixture",
      instructions: "project instructions fixture",
      mcpInstructions: "<mcp_instructions>fixture</mcp_instructions>",
      contextInstructions: "plugin context fixture",
    }
    const command = content([], [userMessage("/plan explain the change")], model, false, withRuntime)
    expect(command.blocks).toEqual([{ type: "text", text: "/plan explain the change" }])
    expect(command.runtimeInstructionsSent).toBe(false)
    expect(command.instructionsSent).toBe(false)
    expect(command.mcpInstructionsSent).toBe(false)
    expect(command.contextInstructionsSent).toBe(false)
    const ordinary = content([], [userMessage("Explain the change")], model, false, withRuntime)
    expect(ordinary.blocks[0]).toEqual({ type: "text", text: "runtime fixture" })
    expect(ordinary.runtimeInstructionsSent).toBe(true)
    expect(ordinary.instructionsSent).toBe(true)
    expect(ordinary.mcpInstructionsSent).toBe(true)
    expect(ordinary.contextInstructionsSent).toBe(true)
    for (const input of ["/tmp is the project root", "/tmp/report.txt is the input"]) {
      expect(content([], [userMessage(input)], model, false, options).blocks[0]).toMatchObject({
        text: expect.stringContaining("system fixture"),
      })
    }
  })
  test("preserves API message metadata on a model with the Antigravity provider ID", () => {
    const reply = SessionMessage.Assistant.make({
      id: SessionMessage.ID.create(),
      type: "assistant",
      agent: Agent.ID.make("build"),
      model,
      finish: "stop",
      time: { created: DateTime.makeUnsafe(1) },
      content: [SessionMessage.AssistantText.make({ type: "text", text: "answer", native: { signature: "kept" } })],
    })
    expect(toLLMMessages([reply], model)[0]?.content).toEqual([
      { type: "text", text: "answer", native: { antigravity: { signature: "kept" } } },
    ])
  })

  test("restores pre-descriptor Antigravity history without lending its cursor to another backend", () => {
    const prior = [userMessage("remember this")]
    const id = SessionMessage.ID.create()
    const content = [SessionMessage.AssistantText.make({ type: "text", text: "remembered" })]
    const mapping = { sessionId: "same-remote-id", cursor: id }
    const reply = SessionMessage.Assistant.make({
      id,
      type: "assistant",
      agent: Agent.ID.make("build"),
      model,
      finish: "stop",
      time: { created: DateTime.makeUnsafe(1) },
      content,
      native: {
        acp: {
          ...mapping,
          openCodeSessionID: "local",
          cwd: "/repo",
          legacy: true,
          prefix: fingerprint(prior),
          reply: fingerprint(content),
        },
      },
    })
    const history = [...prior, reply]
    expect(checkpoint(history, Provider.ID.antigravity, "/repo", "local", mapping)?.offset).toBe(2)
    expect(checkpoint(history, "fixed-agent", "/repo", "local", mapping)).toBeUndefined()
  })

  test("bounds oversized prior history to the newest entries and keeps the current user request intact", () => {
    const history = [
      userMessage(`oldest-entry ${"a".repeat(2_000)}`),
      userMessage(`middle-entry ${"b".repeat(600)}`),
      userMessage("latest-prior-entry"),
    ]
    const current = [userMessage("current-user-question")]
    const result = content(history, current, model, false, { maxHistoryBytes: 900 })
    const historyBlocks = result.blocks.slice(0, result.currentOffset)
    const currentBlocks = result.blocks.slice(result.currentOffset)

    expect(historyBlocks[0]).toEqual({
      type: "text",
      text: expect.stringContaining("omitted to fit ACP prompt size limit"),
    })
    const payload = historyBlocks[1]
    expect(payload?.type).toBe("text")
    if (payload?.type !== "text") throw new Error("expected text history payload")
    expect(Buffer.byteLength(payload.text, "utf8")).toBeLessThanOrEqual(900)
    expect(payload.text).toContain("latest-prior-entry")
    expect(payload.text).not.toContain("oldest-entry")
    expect(currentBlocks).toEqual([{ type: "text", text: "current-user-question" }])
  })

  test("trims oversized individual parts and enforces the default 32 KB ceiling", () => {
    const history = Array.from({ length: 40 }, (_, index) => userMessage(`turn-${index}: ${"x".repeat(4_000)}`))
    const current = [userMessage("must-survive-after-huge-history")]
    const result = content(history, current, model, false)
    const payload = result.blocks[1]
    expect(payload?.type).toBe("text")
    if (payload?.type !== "text") throw new Error("expected text history payload")
    expect(Buffer.byteLength(payload.text, "utf8")).toBeLessThanOrEqual(32_000)
    expect(payload.text).toContain("turn-39:")
    expect(payload.text).toContain("truncated")
    expect(payload.text).not.toContain("turn-0:")
    expect(result.blocks.slice(result.currentOffset)).toEqual([
      { type: "text", text: "must-survive-after-huge-history" },
    ])
  })

  test("preserves local PDF path notes while still rejecting unlocated inline binaries", () => {
    const localPdf: SessionMessage.Info = {
      type: "user",
      id: SessionMessage.ID.create(),
      time: { created: DateTime.makeUnsafe(1) },
      text: "read this pdf",
      files: [
        {
          name: "spec.pdf",
          mime: "application/pdf",
          data: Buffer.from("%PDF-1.4").toString("base64"),
          source: { type: "uri", uri: "file:///tmp/spec.pdf" },
        },
      ],
    }
    const localResult = content([], [localPdf], model, true)
    expect(localResult.blocks).toEqual([
      { type: "text", text: "read this pdf" },
      { type: "text", text: "Attached file: /tmp/spec.pdf" },
      {
        type: "text",
        text: "(spec.pdf [application/pdf] was not inlined for ACP; inspect the file at the path above if needed.)",
      },
    ])

    const inlinePdf: SessionMessage.Info = {
      type: "user",
      id: SessionMessage.ID.create(),
      time: { created: DateTime.makeUnsafe(1) },
      text: "read inline pdf",
      files: [
        {
          name: "inline.pdf",
          mime: "application/pdf",
          data: Buffer.from("%PDF-1.4").toString("base64"),
          source: { type: "inline" },
        },
      ],
    }
    expect(() => content([], [inlinePdf], model, true)).toThrow("ACP agent cannot accept attachment inline.pdf")

    // Only the request being sent fails: once it is history, the attachment is named, not sent.
    const pasted: SessionMessage.Info = {
      ...inlinePdf,
      text: "what is in this screenshot",
      files: [
        {
          name: "paste.png",
          mime: "image/png",
          data: Buffer.from("png").toString("base64"),
          source: { type: "inline" },
        },
      ],
    }
    expect(() => content([], [pasted], model, false)).toThrow("ACP agent cannot accept attachment paste.png")
    const next = content([pasted, inlinePdf], [userMessage("continue")], model, false)
    expect(next.blocks.slice(0, next.currentOffset)).toContainEqual({
      type: "text",
      text: expect.stringContaining('{"type":"attachment","name":"paste.png","mime":"image/png"}'),
    })
    expect(next.blocks.slice(next.currentOffset)).toEqual([{ type: "text", text: "continue" }])
  })

  test("preserves oversized multi-byte Chinese compaction checkpoints within the UTF-8 byte budget", () => {
    const chineseSummary = "中文摘要内容".repeat(2_000) // 12,000 chars = 36,000 UTF-8 bytes (> 32 KB)
    const checkpointMessage: SessionMessage.Info = {
      type: "compaction",
      id: SessionMessage.ID.create(),
      time: { created: DateTime.makeUnsafe(1) },
      reason: "manual",
      status: "completed",
      summary: chineseSummary,
      model,
    }
    const result = content([checkpointMessage], [userMessage("next question")], model, false)
    const payload = result.blocks[1]
    expect(payload?.type).toBe("text")
    if (payload?.type !== "text") throw new Error("expected text history payload")
    expect(Buffer.byteLength(payload.text, "utf8")).toBeLessThanOrEqual(32_000)
    expect(payload.text).toContain("<conversation-checkpoint>")
    expect(payload.text).toContain("中文摘要内容")
    expect(payload.text).toContain("truncated")
  })

  test("curates OpenCode instructions and skills while passing local binary and text attachments directly", () => {
    const systemMessage: SessionMessage.Info = {
      type: "system",
      id: SessionMessage.ID.create(),
      time: { created: DateTime.makeUnsafe(1) },
      text: "INTERNAL OPENCODE SYSTEM DELTA",
    }
    const priorUser: SessionMessage.Info = {
      type: "user",
      id: SessionMessage.ID.create(),
      time: { created: DateTime.makeUnsafe(2) },
      text: "earlier prompt",
      skills: [{ id: "review" as never, name: "code-review" as never, text: "HUGE OLD SKILL BODY" }],
      files: [
        {
          name: "notes.txt",
          mime: "text/plain",
          data: Buffer.from("SECRET PRIOR TEXT BODY").toString("base64"),
          source: { type: "uri", uri: "file:///tmp/notes.txt" },
        },
      ],
    }
    const currentUser: SessionMessage.Info = {
      type: "user",
      id: SessionMessage.ID.create(),
      time: { created: DateTime.makeUnsafe(3) },
      text: "current prompt",
      skills: [{ id: "pr" as never, name: "pull-request" as never, text: "<skill_content>PR RULES</skill_content>" }],
      files: [
        {
          name: "archive.zip",
          mime: "application/zip",
          data: Buffer.from("PK").toString("base64"),
          source: { type: "uri", uri: "file:///tmp/archive.zip" },
        },
        {
          name: "config.json",
          mime: "application/json",
          data: Buffer.from('{"ok":true}').toString("base64"),
          source: { type: "inline" },
        },
      ],
    }
    const result = content([systemMessage, priorUser], [currentUser], model, false, {
      instructions: "Project AGENTS.md rules",
    })
    const priorText = result.blocks
      .slice(0, result.currentOffset)
      .map((block) => (block.type === "text" ? block.text : ""))
      .join("\n")
    expect(priorText).toContain("Project AGENTS.md rules")
    expect(priorText).not.toContain("INTERNAL OPENCODE SYSTEM DELTA")
    expect(priorText).not.toContain("HUGE OLD SKILL BODY")
    expect(priorText).not.toContain("SECRET PRIOR TEXT BODY")
    expect(priorText).toContain('{"type":"skill","name":"code-review"}')
    expect(priorText).toContain('{"type":"attachment","name":"notes.txt","mime":"text/plain"}')

    const currentBlocks = result.blocks.slice(result.currentOffset)
    expect(currentBlocks).toEqual([
      { type: "text", text: "<skill_content>PR RULES</skill_content>" },
      { type: "text", text: "current prompt" },
      { type: "text", text: "Attached file: /tmp/archive.zip" },
      {
        type: "text",
        text: "(archive.zip [application/zip] was not inlined for ACP; inspect the file at the path above if needed.)",
      },
      { type: "text", text: 'Attached file: config.json\n\n{"ok":true}' },
    ])
  })

  test("sends a skill activated after prompt delivery as current input", () => {
    const user = userMessage("current request")
    const skill = SessionMessage.Skill.make({
      id: SessionMessage.ID.create(),
      type: "skill",
      skill: Skill.ID.make("review"),
      name: Skill.Name.make("review"),
      text: '<skill_content name="review">Review instructions</skill_content>',
      time: { created: DateTime.makeUnsafe(2) },
    })
    const input = splitInput([user, skill], 1)
    if (!input) throw new Error("Expected a delivered user message")
    const prompt = content(input.prior, input.current, model, false)
    expect(prompt.blocks).toEqual([
      { type: "text", text: "current request" },
      { type: "text", text: skill.text },
    ])
    expect(prompt.userMessageIDs).toEqual([user.id])
  })

  test("retains the latest compaction checkpoint when recent messages exceed the remaining budget", () => {
    const summary = `CHECKPOINT_MARKER ${"summary detail ".repeat(900)}` // ~13.5 KB
    const checkpointMessage: SessionMessage.Info = {
      type: "compaction",
      id: SessionMessage.ID.create(),
      time: { created: DateTime.makeUnsafe(1) },
      reason: "manual",
      status: "completed",
      summary,
      model,
    }
    const recent = Array.from({ length: 8 }, (_, index) => userMessage(`recent-${index} ${"x".repeat(2_800)}`))
    const ordinary = userMessage("<conversation-checkpoint>Ordinary user message")
    const result = content([checkpointMessage, ordinary, ...recent], [userMessage("latest")], model, false)
    const payload = result.blocks[1]
    expect(payload?.type).toBe("text")
    if (payload?.type !== "text") throw new Error("expected text history payload")
    expect(Buffer.byteLength(payload.text, "utf8")).toBeLessThanOrEqual(32_000)
    expect(payload.text).toContain("<conversation-checkpoint>")
    expect(payload.text).toContain("CHECKPOINT_MARKER")
    expect(payload.text).toContain("recent-7")
  })

  test("trims the newest reply to fit remaining budget after a large checkpoint instead of dropping it", () => {
    const checkpointMessage: SessionMessage.Info = {
      type: "compaction",
      id: SessionMessage.ID.create(),
      time: { created: DateTime.makeUnsafe(1) },
      reason: "manual",
      status: "completed",
      summary: "综".repeat(8_000),
      model,
    }
    const reply = SessionMessage.Assistant.make({
      id: SessionMessage.ID.create(),
      type: "assistant",
      agent: Agent.ID.make("build"),
      model,
      time: { created: DateTime.makeUnsafe(2) },
      finish: "stop",
      content: [
        SessionMessage.AssistantText.make({ type: "text", text: "甲".repeat(3_000) }),
        SessionMessage.AssistantText.make({ type: "text", text: "乙".repeat(3_000) }),
      ],
    })
    const result = content([checkpointMessage, reply], [userMessage("latest")], model, false)
    const payload = result.blocks[1]
    expect(payload?.type).toBe("text")
    if (payload?.type !== "text") throw new Error("expected text history payload")
    expect(Buffer.byteLength(payload.text, "utf8")).toBeLessThanOrEqual(32_000)
    const parsed = JSON.parse(payload.text) as Array<{ role: string }>
    expect(parsed.map((item) => item.role)).toEqual(["user", "assistant"])
    expect(payload.text).toContain("乙")
  })

  test("preserves ACP tool inputs when handing off to another backend", async () => {
    const { toLLMMessages } = await import("../src/session/runner/to-llm-message.js")
    const acpAssistant: SessionMessage.Info = {
      type: "assistant",
      id: SessionMessage.ID.create(),
      time: { created: DateTime.makeUnsafe(1) },
      model,
      agent: "build" as never,
      finish: "stop",
      native: { acpBackend: "antigravity" },
      content: [
        {
          type: "tool",
          id: "call_1" as never,
          name: "shell",
          executed: true,
          time: { created: DateTime.makeUnsafe(1), completed: DateTime.makeUnsafe(2) },
          state: {
            status: "completed",
            input: { command: "git status" },
            content: [{ type: "text", text: "On branch dev" }],
          },
        },
      ],
    }
    const handedOff = toLLMMessages([acpAssistant], { providerID: "openai" as never, id: "gpt-5" as never }, "openai")
    const serialized = JSON.stringify(handedOff)
    expect(serialized).toContain("git status")
    expect(serialized).toContain("On branch dev")
  })

  test("hands ACP tool history to a native model as context instead of assistant output", async () => {
    const { toLLMMessages } = await import("../src/session/runner/to-llm-message.js")
    const acpAssistant: SessionMessage.Info = {
      type: "assistant",
      id: SessionMessage.ID.create(),
      time: { created: DateTime.makeUnsafe(1) },
      model,
      agent: "build" as never,
      finish: "tool-calls",
      native: { acpBackend: "antigravity" },
      content: [
        {
          type: "tool",
          id: "call_1" as never,
          name: "shell",
          executed: true,
          time: { created: DateTime.makeUnsafe(1), completed: DateTime.makeUnsafe(2) },
          state: {
            status: "completed",
            input: { command: "git status" },
            content: [{ type: "text", text: "On branch dev" }],
          },
        },
        {
          type: "tool",
          id: "call_2" as never,
          name: "read",
          executed: true,
          time: { created: DateTime.makeUnsafe(2), completed: DateTime.makeUnsafe(3) },
          state: {
            status: "completed",
            input: { path: "README.md" },
            content: [{ type: "text", text: "# Project" }],
          },
        },
      ],
    }
    const native = Model.Ref.make({ providerID: "opencode-go" as never, id: "deepseek-v4.1-flash" as never })
    const handedOff = toLLMMessages([acpAssistant, userMessage("continue")], native, "opencode-go")
    const assistantMessages = handedOff.filter((message) => message.role === "assistant")
    const assistantText = JSON.stringify(assistantMessages)
    expect(assistantText).not.toContain("ACP tool")
    expect(assistantText).not.toContain("git status")
    expect(assistantText).not.toContain("On branch dev")
    expect(assistantMessages).toEqual([])
    const serialized = JSON.stringify(handedOff)
    expect(serialized).toContain("git status")
    expect(serialized).toContain("On branch dev")
    expect(serialized).toContain("README.md")
    expect(serialized).toContain("# Project")
    expect(handedOff.at(-1)).toMatchObject({
      role: "user",
      content: [{ type: "text", text: "continue" }],
    })
  })

  test("recovers pending batches by durable firstID while keeping restart notices out of prompt blocks", () => {
    const firstUser = userMessage("first turn")
    const answered: SessionMessage.Info = {
      type: "assistant",
      id: SessionMessage.ID.create(),
      time: { created: DateTime.makeUnsafe(2), completed: DateTime.makeUnsafe(3) },
      model,
      agent: Agent.ID.make("build"),
      finish: "stop",
      content: [{ type: "text", text: "done" }],
    }
    const restartNotice = SessionMessage.Synthetic.make({
      id: SessionMessage.ID.create(),
      type: "synthetic",
      text: "The server restarted while you were working.",
      metadata: { notice: "restart" },
      time: { created: DateTime.makeUnsafe(4) },
    })
    const secondUser = userMessage("undispatched prompt")
    const steer = SessionMessage.Synthetic.make({
      id: SessionMessage.ID.create(),
      type: "synthetic",
      text: "late steer",
      time: { created: DateTime.makeUnsafe(5) },
    })

    // A firstID already behind an assistant message is stale and must not recover.
    expect(pendingBatch([firstUser, answered, restartNotice], { firstID: firstUser.id })).toBeUndefined()

    // When eligibleID did not commit (e.g. cancelled waking item), a leading context-only item must not dispatch.
    expect(
      pendingBatch([firstUser, answered, steer, restartNotice], { firstID: steer.id, eligibleID: secondUser.id }),
    ).toBeUndefined()

    // An undispatched firstID after the last assistant recovers the full tail, preserving
    // transcript order (including restart notices and steers) for checkpoint prefix parity.
    const recovered = pendingBatch([firstUser, answered, secondUser, restartNotice, steer], {
      firstID: secondUser.id,
      eligibleID: secondUser.id,
    })
    expect(recovered).toEqual({
      prior: [firstUser, answered],
      current: [secondUser, restartNotice, steer],
    })

    // Prompt rendering omits the restart notice while keeping the original prompt and steer.
    const rendered = content(recovered!.prior, recovered!.current, model, false)
    const renderedText = rendered.blocks
      .filter((block): block is { type: "text"; text: string } => block.type === "text")
      .map((block) => block.text)
      .join("\n")
    expect(renderedText).toContain("undispatched prompt")
    expect(renderedText).toContain("late steer")
    expect(renderedText).not.toContain("The server restarted while you were working.")
  })
})
