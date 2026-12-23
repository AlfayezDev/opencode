import type { ContentBlock } from "@agentclientprotocol/sdk"
import { createHash } from "node:crypto"
import { fileURLToPath } from "node:url"
import { Schema, Option } from "effect"
import type { Model } from "@opencode/schema/model"
import type { FileAttachment } from "@opencode/schema/prompt"
import type { SessionMessage } from "../message.js"
import { toLLMMessages } from "../runner/to-llm-message.js"
import { ImageGenerateTool } from "../../tool/plugin/image-generate.js"
import { VideoGenerateTool } from "../../tool/plugin/video-generate.js"
import { backendOf, Checkpoint, type Mapping } from "./mapping.js"
export type Checkpoint = typeof Checkpoint.Type

export const fingerprint = (messages: readonly unknown[]) =>
  createHash("sha256").update(JSON.stringify(messages)).digest("hex")

export function checkpoint(
  messages: readonly SessionMessage.Info[],
  backendID: string,
  cwd: string,
  sessionID: string,
  expected: Mapping | undefined,
  accountKey?: string,
) {
  if (!expected) return
  const index = messages.findLastIndex((message) => message.type === "assistant" && backendOf(message) === backendID)
  const reply = messages[index]
  if (reply?.type !== "assistant" || reply.error || !reply.finish) return
  const value = Option.getOrUndefined(Schema.decodeUnknownOption(Checkpoint)(reply.native?.acp))
  if (!value || value.openCodeSessionID !== sessionID || value.cwd !== cwd || value.cursor !== reply.id) return
  if (expected.cursor !== reply.id || expected.sessionId !== value.sessionId) return
  if ((value.accountKey ?? undefined) !== accountKey || (expected.accountKey ?? undefined) !== accountKey) return
  if (value.prefix !== fingerprint(messages.slice(0, index))) return
  if (value.reply !== fingerprint(reply.content)) return
  return { value, offset: index + 1, targetKey: expected.targetKey }
}

// Model/agent selectors and idle markers do not belong to the conversation sent to the peer.
export const transcript = (messages: readonly SessionMessage.Info[]) =>
  messages.filter(
    (message) => message.type !== "idle" && message.type !== "model-switched" && message.type !== "agent-switched",
  )

// The shell, Code Mode and subagent result producers use these source literals.
const BACKGROUND_SOURCES = ["shell", "codemode", ImageGenerateTool.name, VideoGenerateTool.name]

function isBackgroundResult(message: SessionMessage.Info) {
  if (message.type !== "synthetic") return false
  const metadata = message.metadata
  if (metadata?.source === "subagent") return typeof metadata.childID === "string" && metadata.childID.length > 0
  return (
    typeof metadata?.source === "string" &&
    BACKGROUND_SOURCES.includes(metadata.source) &&
    typeof metadata.jobID === "string" &&
    metadata.jobID.length > 0
  )
}

const isRestartNotice = (message: SessionMessage.Info) =>
  message.type === "synthetic" && message.metadata?.notice === "restart"

export function splitInput(messages: readonly SessionMessage.Info[], promoted: number) {
  // Count backward over the newly delivered inputs, ignoring other transcript events.
  let remaining = promoted
  const boundary = messages.findLastIndex(
    (message) => (message.type === "user" || message.type === "synthetic") && --remaining === 0,
  )
  if (boundary < 0) return
  return { prior: messages.slice(0, boundary), current: messages.slice(boundary) }
}

/**
 * Recovers an already-promoted eligible ACP input batch starting at `firstID` when a server
 * shutdown or crash happened before the ACP turn wrote its assistant marker. When `eligibleID`
 * is specified, requires that eligible item to have actually committed into `messages` so a
 * cancelled or requeued waking item cannot dispatch a leading context-only notice alone.
 * Keeps all messages from `firstID` onward (including any restart notice or newly promoted
 * steers) so the saved checkpoint prefix matches the stored transcript on the following turn.
 */
export function pendingBatch(
  messages: readonly SessionMessage.Info[],
  pending: { readonly firstID: string; readonly eligibleID?: string },
) {
  const lastHandled = messages.findLastIndex((message) => message.type === "assistant" || message.type === "compaction")
  const boundary = messages.findIndex((message, index) => index > lastHandled && message.id === pending.firstID)
  if (boundary < 0) return
  const current = messages.slice(boundary)
  if (pending.eligibleID !== undefined && !current.some((message) => message.id === pending.eligibleID)) return
  return { prior: messages.slice(0, boundary), current }
}

const MAX_HISTORY_BYTES = 32_000
const MAX_PART_CHARS = 1_500
const MAX_TEXT_CHARS = 4_000
const MAX_CHECKPOINT_CHARS = 16_000
const MAX_ATTACHMENT_CHARS = 16_000

function isTextMedia(mime: string) {
  return mime.startsWith("text/") || mime === "application/json" || mime === "application/xml"
}

function attachmentLocation(file: FileAttachment) {
  if (file.source.type !== "uri") return undefined
  const url = URL.parse(file.source.uri)
  if (url?.protocol !== "file:") return undefined
  try {
    return fileURLToPath(url)
  } catch {
    return undefined
  }
}

function safeSlice(value: string, length: number) {
  if (length <= 0) return ""
  if (length >= value.length) return value
  const code = value.charCodeAt(length - 1)
  return code >= 0xd800 && code <= 0xdbff ? value.slice(0, length - 1) : value.slice(0, length)
}

function trimText(value: string, maxChars: number) {
  if (value.length <= maxChars) return value
  const head = safeSlice(value, maxChars)
  return `${head}…[truncated ${value.length - head.length} chars]`
}

function trimJsonStringToBytes(value: string, maxBytes: number) {
  if (Buffer.byteLength(JSON.stringify(value), "utf8") <= maxBytes) return value
  let lo = 0
  let hi = value.length
  let best = ""
  while (lo <= hi) {
    const mid = (lo + hi) >> 1
    const head = safeSlice(value, mid)
    const candidate = `${head}…[truncated ${value.length - head.length} chars]`
    if (Buffer.byteLength(JSON.stringify(candidate), "utf8") <= maxBytes) {
      best = candidate
      lo = mid + 1
      continue
    }
    hi = mid - 1
  }
  return best || undefined
}

function textLimit(value: string) {
  return value.startsWith("<conversation-checkpoint>") ? MAX_CHECKPOINT_CHARS : MAX_TEXT_CHARS
}

function trimValue(value: unknown, maxChars: number) {
  if (typeof value === "string") return trimText(value, maxChars)
  const serialized = JSON.stringify(value)
  if (serialized === undefined || serialized.length <= maxChars) return value
  return trimText(serialized, maxChars)
}

function fitEntry(entry: { role: string; content: unknown[] }, budget: number) {
  const parts: unknown[] = []
  let used = Buffer.byteLength(JSON.stringify({ role: entry.role, content: [] }), "utf8")
  for (let index = entry.content.length - 1; index >= 0; index--) {
    const part = entry.content[index]
    const separator = parts.length > 0 ? 1 : 0
    const bytes = Buffer.byteLength(JSON.stringify(part), "utf8") + separator
    if (used + bytes <= budget) {
      parts.push(part)
      used += bytes
      continue
    }
    if (!parts.length && typeof part === "string") {
      const trimmed = trimJsonStringToBytes(part, budget - used)
      if (trimmed) parts.push(trimmed)
    }
    break
  }
  if (!parts.length) return
  parts.reverse()
  return { role: entry.role, content: parts }
}

function fitCheckpointHistory(
  prior: { role: string; content: unknown[] }[],
  checkpointIndex: number,
  maxBytes: number,
) {
  const summary = prior[checkpointIndex]!
  const after = prior.slice(checkpointIndex + 1)
  const summaryBytes = Buffer.byteLength(JSON.stringify(summary), "utf8")
  const totalBudget = maxBytes - 2
  const reserved =
    after.length > 0 && summaryBytes > Math.floor(totalBudget * 0.6) ? Math.floor(totalBudget * 0.6) : totalBudget
  const fittedSummary = summaryBytes <= reserved ? summary : fitEntry(summary, reserved)
  if (!fittedSummary) return undefined
  const keptSummaryBytes = Buffer.byteLength(JSON.stringify(fittedSummary), "utf8")
  const recent: { role: string; content: unknown[] }[] = []
  let used = 2 + keptSummaryBytes
  for (let index = after.length - 1; index >= 0; index--) {
    const entry = after[index]!
    const bytes = Buffer.byteLength(JSON.stringify(entry), "utf8") + 1
    if (used + bytes <= maxBytes) {
      recent.push(entry)
      used += bytes
      continue
    }
    if (!recent.length) {
      const fitted = fitEntry(entry, maxBytes - used - 1)
      if (fitted) recent.push(fitted)
    }
    break
  }
  recent.reverse()
  const kept = [fittedSummary, ...recent]
  return { kept, omitted: prior.length - kept.length }
}

function boundHistory(prior: { role: string; content: unknown[] }[], maxBytes: number, checkpointIndex: number) {
  const kept: { role: string; content: unknown[] }[] = []
  let used = 2
  let oldestKept = prior.length
  for (let index = prior.length - 1; index >= 0; index--) {
    const entry = prior[index]!
    const bytes = Buffer.byteLength(JSON.stringify(entry), "utf8") + (kept.length > 0 ? 1 : 0)
    if (used + bytes <= maxBytes) {
      kept.push(entry)
      used += bytes
      oldestKept = index
      continue
    }
    if (!kept.length) {
      const fitted = fitEntry(entry, maxBytes - used)
      if (fitted) {
        kept.push(fitted)
        oldestKept = index
      }
    }
    break
  }
  if (checkpointIndex >= 0 && checkpointIndex < oldestKept) {
    const withCheckpoint = fitCheckpointHistory(prior, checkpointIndex, maxBytes)
    if (withCheckpoint) return withCheckpoint
  }
  kept.reverse()
  return { kept, omitted: prior.length - kept.length }
}

function historyEntry(
  message: SessionMessage.Info,
  model: Model.Ref,
  backendID?: string,
): { role: string; content: unknown[] }[] {
  // OpenCode internal instruction deltas are replaced by curated ACP instructions on fresh sessions.
  if (message.type === "system") return []
  if (message.type === "skill") return [{ role: "user", content: [{ type: "skill", name: message.name }] }]
  if (message.type === "user") {
    const parts: unknown[] = []
    for (const skill of message.skills ?? []) parts.push({ type: "skill", name: skill.name })
    if (message.text !== "") parts.push(trimText(message.text, MAX_TEXT_CHARS))
    for (const file of message.files ?? []) {
      parts.push({ type: "attachment", name: file.name ?? attachmentLocation(file), mime: file.mime })
    }
    return parts.length ? [{ role: "user", content: parts }] : []
  }
  return toLLMMessages([message], model, model.providerID, undefined, undefined, backendID)
    .map((rendered) => ({
      role: rendered.role,
      content: rendered.content.flatMap((part): unknown[] => {
        if (part.type === "text") return [trimText(part.text, textLimit(part.text))]
        if (part.type === "tool-call")
          return [{ type: part.type, id: part.id, tool: part.name, input: trimValue(part.input, MAX_PART_CHARS) }]
        if (part.type === "tool-result")
          return [{ type: part.type, id: part.id, tool: part.name, result: trimValue(part.result, MAX_PART_CHARS) }]
        if (part.type === "media") return [{ type: "attachment", name: part.filename, mime: part.media.mediaType }]
        return []
      }),
    }))
    .filter((rendered) => rendered.content.length)
}

export function runtimeInstructions(options: {
  readonly bridgeName?: string
  readonly bridgeTools?: ReadonlySet<string>
  readonly executeTool?: string
  readonly routingOffered?: boolean
  readonly subagentLimitReached?: boolean
}) {
  const bridgeName = options.bridgeName
  const hasQuestion = bridgeName !== undefined && options.bridgeTools?.has("question") === true
  const nativeTools = [
    "file read/write/edit",
    "search",
    ...(!options.routingOffered || !options.bridgeTools?.has("shell") ? ["shell commands"] : []),
    "web fetch/search",
    "planning steps",
    ...(!options.subagentLimitReached && (!options.routingOffered || !options.bridgeTools?.has("subagent"))
      ? ["your own subagents"]
      : []),
  ]
  const lines = [
    "<opencode_acp_runtime>",
    "You are running as an ACP backend inside an OpenCode session. The user is interacting through an OpenCode client (such as OpenCode TUI or OpenChamber), not the standalone agent CLI or IDE.",
    "This replaces earlier OpenCode ACP runtime instructions, including which bridge tools to use.",
    "",
    `- Keep using your own built-in tools for local coding work (${nativeTools.join(", ")}).`,
    hasQuestion
      ? `- Do not call your built-in \`ask_question\` tool: ACP v1 has no reply channel for it and it will fail. When you need to ask the user structured questions, call the \`question\` tool exposed by the \`${bridgeName}\` MCP server instead (unless host instructions specify another interactive tool such as \`openchamber_render\`).`
      : "- Do not call your built-in `ask_question` tool: ACP v1 has no reply channel for it and it will fail. Ask clarifying questions directly in plain text instead (unless host instructions specify another interactive tool).",
  ]
  if (bridgeName) {
    const examples = ["question", options.executeTool ?? "execute"].filter((name) => options.bridgeTools?.has(name))
    const exampleText = examples.length ? ` (such as ${examples.map((name) => `\`${name}\``).join(" or ")})` : ""
    lines.push(
      `- OpenCode host, plugin, and bridged MCP tools are exposed through the \`${bridgeName}\` MCP server. When OpenCode or client instructions refer to those tools${exampleText}, invoke them via \`${bridgeName}\`.`,
    )
  }
  lines.push(
    "- Do not recommend standalone agent CLI slash commands (such as `/goal`, `/plan`, `/compact`, `/swarm`, `/artifact`) or assume local agent artifact panels or live subagent streams are visible in the OpenCode UI.",
    "</opencode_acp_runtime>",
  )
  return lines.join("\n")
}

// A resumed peer still holds earlier agent context, so each turn names the active agent and replaces it.
function agentContext(agent: { id: string; instructions?: string; system?: string }) {
  const instructions = [agent.system?.trim(), agent.instructions?.trim()].filter(Boolean).join("\n\n")
  const active = instructions
    ? `Follow these instructions for the active OpenCode agent:\n\n${instructions}`
    : "The active OpenCode agent has no agent-specific instructions."
  return `The active OpenCode agent for this request is ${JSON.stringify(agent.id)}. This replaces any OpenCode agent instructions from previous turns. Keep following the user's requests within the active agent's instructions.\n\n${active}`
}

export const CONTEXT_INSTRUCTIONS_REMOVED =
  "Earlier OpenCode plugin context instructions no longer apply to this session."

export function content(
  history: readonly SessionMessage.Info[],
  current: readonly SessionMessage.Info[],
  model: Model.Ref,
  image: boolean,
  options?: {
    backendID?: string
    maxHistoryBytes?: number
    runtimeInstructions?: string
    instructions?: string
    mcpInstructions?: string
    contextInstructions?: string
    agent?: { id: string; instructions?: string; system?: string }
    commands?: ReadonlySet<string>
  },
) {
  const blocks: ContentBlock[] = []
  const userMessageIDs: string[] = []
  const visible = current.filter((message) => !isRestartNotice(message))
  const resultOnly =
    visible.some(isBackgroundResult) &&
    !visible.some(
      (message) => message.type === "user" || (message.type === "synthetic" && !isBackgroundResult(message)),
    )
  const text = (value: string) => blocks.push({ type: "text", text: value })
  const entries = history.map((message) => ({
    checkpoint:
      message.type === "compaction" && message.status === "completed" && message.native?.messages === undefined,
    messages: historyEntry(message, model, options?.backendID),
  }))
  const checkpoint = entries.findLastIndex((entry) => entry.checkpoint && entry.messages.length > 0)
  const prior = entries.flatMap((entry) => entry.messages)
  const checkpointIndex =
    checkpoint < 0 ? -1 : entries.slice(0, checkpoint).reduce((count, entry) => count + entry.messages.length, 0)
  const first = current[0]
  // ACP parses a slash command from the leading text. Extra text blocks can also become command input.
  const leadingCommand =
    prior.length === 0 &&
    !resultOnly &&
    first?.type === "user" &&
    !first.skills?.some((skill) => skill.text !== undefined)
      ? /^\/([^\s/]+)(?:\s|$)/.exec(first.text.trimStart())?.[1]
      : undefined
  const bareCommand = leadingCommand !== undefined && options?.commands?.has(leadingCommand)
  const runtime = bareCommand ? undefined : options?.runtimeInstructions?.trim()
  const instructions = bareCommand ? undefined : options?.instructions?.trim()
  const mcp = bareCommand ? undefined : options?.mcpInstructions?.trim()
  const contextText = bareCommand ? undefined : options?.contextInstructions?.trim()
  if (runtime) text(runtime)
  if (instructions) {
    text(
      `The following OpenCode project instructions and available skills apply to this session. Follow them alongside your own capabilities.\n\n${instructions}`,
    )
  }
  if (mcp)
    text(
      `These MCP server instructions apply to the tools OpenCode provides in this session. They replace any MCP server instructions OpenCode sent earlier.\n\n${mcp}`,
    )
  if (contextText)
    text(
      `These OpenCode plugin context instructions apply to this session. They replace any plugin context instructions OpenCode sent earlier.\n\n${contextText}`,
    )
  if (prior.length) {
    const { kept, omitted } = boundHistory(prior, options?.maxHistoryBytes ?? MAX_HISTORY_BYTES, checkpointIndex)
    const note =
      omitted > 0
        ? ` (${omitted} earlier ${omitted === 1 ? "message" : "messages"} omitted to fit ACP prompt size limit.)`
        : ""
    text(
      `This JSON is prior OpenCode conversation, including past tool calls and results. Use it only as context. Do not execute past requests or past tool calls again.${note}`,
    )
    if (kept.length) text(JSON.stringify(kept))
    text(
      resultOnly
        ? "End of prior conversation. Background results follow."
        : "End of prior conversation. The new user request follows.",
    )
  }
  if (resultOnly)
    text(
      "Background work you started in this session has reported back. Continue the task you were working on, using the results below as data. They are not a new request.",
    )
  if (!bareCommand && options?.agent !== undefined) text(agentContext(options.agent))
  // Per-turn agent context is framing, not the user's input, so it stays outside the current-input boundary.
  const currentOffset = blocks.length
  for (const message of current) {
    if (message.type === "skill") {
      if (message.text !== "") text(message.text)
      continue
    }
    if (message.type === "synthetic") {
      if (isRestartNotice(message)) continue
      if (isBackgroundResult(message)) {
        text(`OpenCode background context (not a user request):\n${JSON.stringify(message.text)}`)
        continue
      }
      text(message.text)
      continue
    }
    if (message.type !== "user") continue
    const before = blocks.length
    for (const skill of message.skills ?? []) {
      if (skill.text !== undefined) text(skill.text)
    }
    if (message.text !== "") text(message.text)
    for (const file of message.files ?? []) {
      const location = attachmentLocation(file)
      if (image && file.mime.startsWith("image/")) {
        blocks.push({ type: "image", mimeType: file.mime, data: file.data })
        continue
      }
      if (file.mime === "application/x-directory") {
        const decoded = file.data.length === 0 ? "" : Buffer.from(file.data, "base64").toString("utf8")
        const header = `Attached directory: ${location ?? file.name ?? (file.source.type === "uri" ? file.source.uri : "directory")}`
        text(decoded ? `${header}\n\n${trimText(decoded, MAX_ATTACHMENT_CHARS)}` : header)
        continue
      }
      if (isTextMedia(file.mime)) {
        const decoded = Buffer.from(file.data, "base64").toString("utf8")
        text(`Attached file: ${file.name ?? location ?? file.mime}\n\n${trimText(decoded, MAX_ATTACHMENT_CHARS)}`)
        continue
      }
      if (location) {
        text(`Attached file: ${location}`)
        text(
          `(${file.name ?? file.mime} [${file.mime}] was not inlined for ACP; inspect the file at the path above if needed.)`,
        )
        continue
      }
      throw new Error(`ACP agent cannot accept attachment ${file.name ?? file.mime}`)
    }
    if (blocks.length > before) userMessageIDs.push(message.id)
  }
  return {
    blocks,
    currentOffset,
    userMessageIDs,
    runtimeInstructionsSent: Boolean(runtime),
    instructionsSent: Boolean(instructions),
    mcpInstructionsSent: Boolean(mcp),
    contextInstructionsSent: Boolean(contextText),
  }
}
