import type {
  RequestPermissionRequest,
  RequestPermissionResponse,
  SessionUpdate,
  ToolCallUpdate,
} from "@agentclientprotocol/sdk"
import { StreamEvent, ToolResultValue } from "@opencode/ai/effect"
import { isDeepStrictEqual } from "node:util"
import {
  isRecord,
  parseTodos,
  type NormalizedTool,
  type ToolAdapter,
  type ToolPermission,
  type ToolResult,
} from "./tool.js"
import { TodoTool } from "../../tool/plugin/todo.js"

export type PermissionDenial =
  | { readonly kind: "blocked"; readonly message: string }
  | { readonly kind: "declined" }
  | { readonly kind: "corrected"; readonly feedback: string }

export type AskDecision =
  | boolean
  | { readonly allowed: true }
  | { readonly allowed: false; readonly denial?: PermissionDenial }

/** Called only for an operation that maps to a concrete OpenCode permission. */
type Ask = (
  permission: ToolPermission,
  tool: ToolCallUpdate,
  toolID: string,
  signal: AbortSignal,
) => Promise<AskDecision>
type Complete = (id: string, name: string, result: ToolResult) => void

export const cancelled = () => ({ outcome: { outcome: "cancelled" as const } })

function mergeUpdate(current: ToolCallUpdate, next: ToolCallUpdate): ToolCallUpdate {
  const merged: Record<string, unknown> = { ...current }
  for (const [key, value] of Object.entries(next)) {
    if (value !== undefined && value !== null) merged[key] = value
  }
  if (isRecord(current.rawInput) && isRecord(next.rawInput)) merged.rawInput = { ...current.rawInput, ...next.rawInput }
  return merged as ToolCallUpdate
}

function fillsMissingTarget(current: ToolCallUpdate, next: ToolCallUpdate) {
  const unchanged = (before: unknown, after: unknown) =>
    before == null || after == null || isDeepStrictEqual(before, after)
  const incoming = next.rawInput
  const previous = current.rawInput
  const inputMatches =
    isRecord(previous) && isRecord(incoming)
      ? Object.entries(incoming).every(
          ([key, value]) => !Object.hasOwn(previous, key) || isDeepStrictEqual(previous[key], value),
        )
      : unchanged(previous, incoming)
  const previousDiffs = current.content?.filter((item) => item.type === "diff")
  const diffs = next.content?.filter((item) => item.type === "diff")
  return (
    unchanged(current.kind, next.kind) &&
    unchanged(current.name, next.name) &&
    (!current.locations?.length || unchanged(current.locations, next.locations)) &&
    inputMatches &&
    (!previousDiffs?.length || unchanged(previousDiffs, diffs))
  )
}

function fillMissingDisplayInput(current: Record<string, unknown>, incoming: Record<string, unknown>) {
  let changed = false
  const next: Record<string, unknown> = { ...current }
  for (const [key, value] of Object.entries(incoming)) {
    if (value === undefined || Object.hasOwn(next, key)) continue
    next[key] = value
    changed = true
  }
  return changed ? next : current
}

const permissionKinds = new Set(["read", "edit", "execute", "fetch"])
const permissionNames = new Set(["read", "edit", "write", "shell", "webfetch"])

function samePermissionTarget(expected: ToolPermission, actual: ToolPermission | undefined) {
  if (!actual || expected.action !== actual.action) return false
  if (expected.action === "edit" && actual.action === "edit") {
    if (!isDeepStrictEqual(expected.paths, actual.paths)) return false
    return expected.files.length === 0 || isDeepStrictEqual(expected.files, actual.files)
  }
  return isDeepStrictEqual(expected, actual)
}

const UNSUPPORTED_PERMISSION =
  "[Rejected by OpenCode: this ACP action has no matching OpenCode permission, so it is denied by default.]"

function formatPermissionDenial(denial: PermissionDenial): string {
  switch (denial.kind) {
    case "blocked":
      return `[Denied by OpenCode permission policy: ${denial.message}]`
    case "declined":
      return "[Permission declined by user.]"
    case "corrected":
      return `[Permission rejected by user: ${denial.feedback}]`
  }
}

export function formatPermissionDenialSummary(denials: readonly PermissionDenial[]): string {
  const unique: string[] = []
  for (const denial of denials) {
    const line =
      denial.kind === "blocked"
        ? `OpenCode permission policy blocked a requested tool call (${denial.message}).`
        : denial.kind === "corrected"
          ? `Permission for a requested tool call was rejected by user (${denial.feedback}).`
          : "Permission for a requested tool call was declined by user."
    if (!unique.includes(line)) unique.push(line)
  }
  return unique.join("\n")
}

export function output(
  adapter: ToolAdapter,
  emit: (event: StreamEvent) => void,
  ask: Ask,
  progress: (id: string, update: ToolCallUpdate, input?: Record<string, unknown>) => void,
  signal: AbortSignal,
  options?: {
    noticePrefix?: string
    cwd?: string
    complete?: Complete
    fail?: Complete
    permissionSignal?: AbortSignal
  },
) {
  const permSignal = options?.permissionSignal ?? signal
  type Entry = NormalizedTool & {
    id: string
    settled: boolean
    published: boolean
    conflicting: boolean
    supplemented: boolean
    claimed?: boolean
    bridgeApproved?: boolean
    bridgeMetadata?: Record<string, unknown>
    publishedUpdate?: ToolCallUpdate
    update: ToolCallUpdate
    review?: { tool: Required<NormalizedTool>; rawInput: unknown; update: ToolCallUpdate }
    pending?: Promise<AskDecision>
  }
  const tools = new Map<string, Entry>()
  const unsupported = new Set<string>()
  const denials = new Map<string, PermissionDenial>()
  // Only a short, standalone text response can be a provider notice.
  const prefix = options?.noticePrefix
  let notice = prefix ? "" : undefined
  let active: { type: "text" | "reasoning"; id: string } | undefined
  let wrote = false
  let wroteText = false
  let hadTool = false
  const endActive = () => {
    if (!active) return
    emit(active.type === "text" ? StreamEvent.textEnd({ id: active.id }) : StreamEvent.reasoningEnd({ id: active.id }))
    active = undefined
  }
  const write = (type: "text" | "reasoning", text: string) => {
    wrote = true
    if (type === "text" && text.trim().length > 0) wroteText = true
    if (active?.type !== type) {
      endActive()
      active = { type, id: crypto.randomUUID() }
      emit(type === "text" ? StreamEvent.textStart({ id: active.id }) : StreamEvent.reasoningStart({ id: active.id }))
    }
    const delta = { id: active.id, text }
    emit(type === "text" ? StreamEvent.textDelta(delta) : StreamEvent.reasoningDelta(delta))
  }
  const flushNotice = () => {
    if (notice) write("text", notice)
    notice = undefined
  }
  const tool = (update: ToolCallUpdate, request = false) => {
    wrote = true
    endActive()
    let entry = tools.get(update.toolCallId)
    if (!entry) {
      entry = {
        id: crypto.randomUUID(),
        ...adapter.normalize(update, options?.cwd),
        update,
        settled: false,
        published: false,
        conflicting: false,
        supplemented: false,
      }
      tools.set(update.toolCallId, entry)
    }
    if (entry.settled) return entry
    if (!entry.published && !fillsMissingTarget(entry.update, update)) entry.conflicting = true
    entry.update = mergeUpdate(entry.update, update)
    const terminal = entry.update.status === "completed" || entry.update.status === "failed"
    if (!entry.published) {
      const translated = adapter.normalize(entry.update, options?.cwd)
      const incomplete =
        !translated.permission &&
        (permissionKinds.has(entry.update.kind ?? "") ||
          permissionNames.has(translated.name) ||
          (entry.update.kind == null &&
            entry.update.name == null &&
            (entry.update.rawInput == null ||
              (isRecord(entry.update.rawInput) && Object.keys(entry.update.rawInput).length === 0))) ||
          adapter.waitForInput?.(translated.name, translated.input) === true)
      if (!terminal && !request && incomplete) return entry
      Object.assign(entry, translated, { published: true, publishedUpdate: entry.update })
      hadTool = true
      emit(StreamEvent.toolCall({ id: entry.id, name: entry.name, providerExecuted: true, input: entry.input }))
    } else if (!entry.review && !entry.permission) {
      // Keep approval targets locked once published, while allowing non-permission display fields
      // that arrive in later updates (such as subagent type/prompt) to fill missing keys.
      const translated = adapter.normalize(entry.update, options?.cwd)
      if (translated.name === entry.name && !translated.permission) {
        const nextInput = fillMissingDisplayInput(entry.input, translated.input)
        if (nextInput !== entry.input) {
          entry.input = nextInput
          entry.supplemented = true
        }
      }
    }
    if (!terminal) {
      const title = adapter.title?.(entry.name, entry.update, entry.input)
      progress(
        entry.id,
        title ? { ...entry.update, title } : entry.update,
        entry.supplemented ? entry.input : undefined,
      )
      return entry
    }
    entry.settled = true
    const formattedResult = adapter.format(entry.name, entry.update, entry.input, options?.cwd)
    const rawResult = entry.bridgeMetadata
      ? { ...formattedResult, metadata: { ...formattedResult.metadata, ...entry.bridgeMetadata } }
      : formattedResult
    const result = entry.supplemented
      ? {
          ...rawResult,
          metadata: {
            ...rawResult.metadata,
            acpInput: entry.input,
          },
        }
      : rawResult
    const denial = denials.get(entry.id)
    const notices = [
      ...(unsupported.has(entry.id) ? [UNSUPPORTED_PERMISSION] : []),
      ...(denial ? [formatPermissionDenial(denial)] : []),
    ].filter((note) => !result.text.includes(note))
    const withNotice =
      notices.length > 0
        ? {
            ...result,
            text: [result.text.trim() ? result.text : "", ...notices].filter(Boolean).join("\n"),
          }
        : result
    const formatted =
      entry.update.status === "failed" && !withNotice.text.trim()
        ? {
            ...withNotice,
            text:
              entry.name === "shell"
                ? "Shell command failed without returning output."
                : "Tool execution failed without returning output.",
          }
        : withNotice
    const finish = entry.update.status === "failed" ? options?.fail : options?.complete
    if (finish) {
      finish(entry.id, entry.name, formatted)
      return entry
    }
    emit(
      StreamEvent.toolResult({
        id: entry.id,
        name: entry.name,
        providerExecuted: true,
        result: ToolResultValue.make(formatted.text, entry.update.status === "failed" ? "error" : "text"),
      }),
    )
    return entry
  }
  return {
    claimBridge(server: string, name: string, args: Record<string, unknown>) {
      const matches = [...tools.values()].filter((entry) => {
        if (entry.settled || entry.claimed || entry.pending) return false
        if (entry.review) {
          return (
            entry.bridgeApproved &&
            entry.review.tool.permission.action === "bridge" &&
            entry.review.tool.permission.server === server &&
            entry.review.tool.permission.tool === name &&
            (isDeepStrictEqual(entry.review.tool.input, args) ||
              adapter.bridgeArgumentsMatch?.(entry.review.update, entry.review.tool.input, args) === true)
          )
        }
        return (
          entry.published &&
          !entry.conflicting &&
          !unsupported.has(entry.id) &&
          entry.permission?.action === "bridge" &&
          entry.permission.server === server &&
          entry.permission.tool === name &&
          (isDeepStrictEqual(entry.input, args) ||
            adapter.bridgeArgumentsMatch?.(entry.publishedUpdate ?? entry.update, entry.input, args) === true)
        )
      })
      if (matches.length !== 1) return
      matches[0].claimed = true
      return matches[0].id
    },
    bridgeResult(id: string, metadata: Record<string, unknown> | undefined) {
      if (!metadata) return
      const entry = [...tools.values()].find((item) => item.id === id && item.claimed && !item.settled)
      if (entry) entry.bridgeMetadata = metadata
    },
    wrote: () => wrote,
    wroteText: () => wroteText,
    permissionDenials: () => [...denials.values()],
    settleDeniedTools() {
      for (const entry of tools.values()) {
        if (entry.settled || !entry.published) continue
        const denial = denials.get(entry.id)
        const notices = [
          ...(unsupported.has(entry.id) ? [UNSUPPORTED_PERMISSION] : []),
          ...(denial ? [formatPermissionDenial(denial)] : []),
        ]
        if (notices.length === 0) continue
        entry.settled = true
        const text = notices.join("\n")
        if (options?.fail) {
          options.fail(entry.id, entry.name, { text, metadata: { status: "failed" } })
        } else {
          emit(
            StreamEvent.toolResult({
              id: entry.id,
              name: entry.name,
              providerExecuted: true,
              result: ToolResultValue.make(text, "error"),
            }),
          )
        }
      }
    },
    appendText(text: string) {
      if (!text.trim()) return
      write("text", text)
      endActive()
    },
    update(update: SessionUpdate) {
      if (signal.aborted) return
      if (prefix && notice !== undefined && update.sessionUpdate === "agent_message_chunk") {
        if (update.content.type === "text" && notice.length + update.content.text.length <= 1024) {
          const next = notice + update.content.text
          if (!next.trimStart() || next.trimStart().startsWith(prefix)) {
            notice = next
            return
          }
        }
        flushNotice()
      }
      if (update.sessionUpdate === "agent_thought_chunk" && notice) flushNotice()
      if (update.sessionUpdate === "tool_call" || update.sessionUpdate === "tool_call_update") {
        flushNotice()
        tool(update)
        return
      }
      if (update.sessionUpdate === "plan") {
        // A plan is visible output, but a later quota banner can still be the peer's only text.
        if (notice) flushNotice()
        const todos = parseTodos(update.entries)
        if (!todos) return
        wrote = true
        endActive()
        const id = crypto.randomUUID()
        emit(StreamEvent.toolCall({ id, name: TodoTool.name, providerExecuted: true, input: { todos } }))
        const summary = TodoTool.summarize(todos)
        if (options?.complete) {
          options.complete(id, TodoTool.name, { text: summary, metadata: { todos } })
          return
        }
        emit(
          StreamEvent.toolResult({
            id,
            name: TodoTool.name,
            providerExecuted: true,
            result: ToolResultValue.make(summary, "text"),
          }),
        )
        return
      }
      if (update.sessionUpdate !== "agent_message_chunk" && update.sessionUpdate !== "agent_thought_chunk") return
      if (update.content.type !== "text" || !update.content.text) return
      const type = update.sessionUpdate === "agent_message_chunk" ? "text" : "reasoning"
      write(type, update.content.text)
    },
    async permission(request: RequestPermissionRequest): Promise<RequestPermissionResponse> {
      if (permSignal.aborted) return cancelled()
      const choices = request.options
      // OpenCode owns persistent permission rules; never hand "always" decisions back to the agent.
      const allow = choices.find((option) => option.kind === "allow_once")
      const reject = choices.find((option) => option.kind === "reject_once")
      const denied = () =>
        reject ? { outcome: { outcome: "selected" as const, optionId: reject.optionId } } : cancelled()
      const existing = tools.get(request.toolCall.toolCallId)
      if (existing?.settled) return cancelled()
      const candidate = existing ? mergeUpdate(existing.update, request.toolCall) : request.toolCall
      const translated = adapter.normalize(candidate, options?.cwd)
      const review = existing?.review
      const matches = () => {
        if (!existing) return true
        if (existing.conflicting) return false
        if (review)
          return isDeepStrictEqual(translated, review.tool) && isDeepStrictEqual(candidate.rawInput, review.rawInput)
        if (!fillsMissingTarget(existing.update, request.toolCall)) return false
        if (!existing.published) return true
        return (
          translated.name === existing.name &&
          Object.entries(existing.input).every(([key, value]) => isDeepStrictEqual(value, translated.input[key])) &&
          (!existing.permission || samePermissionTarget(existing.permission, translated.permission))
        )
      }
      if (!matches() || !translated.permission) {
        const entry = existing?.published ? existing : tool(existing ? existing.update : request.toolCall, true)
        if (!entry.review) unsupported.add(entry.id)
        return denied()
      }
      const entry = tool(request.toolCall, true)
      if (entry.settled || !allow) return cancelled()
      const approved = {
        name: translated.name,
        input: translated.input,
        permission: translated.permission,
      }
      const rawInput = entry.update.rawInput
      entry.review = { tool: approved, rawInput, update: entry.update }
      entry.input = approved.input
      entry.permission = approved.permission
      const pending = (entry.pending ??= ask(approved.permission, entry.update, entry.id, permSignal))
      const decision = await pending.finally(() => {
        if (entry.pending === pending) entry.pending = undefined
      })
      if (permSignal.aborted || entry.settled) return cancelled()
      if (typeof decision === "boolean") {
        if (!decision) return denied()
      } else if (!decision.allowed) {
        if (decision.denial) denials.set(entry.id, decision.denial)
        return denied()
      }
      const current = adapter.normalize(entry.update, options?.cwd)
      if (!isDeepStrictEqual(current, approved) || !isDeepStrictEqual(entry.update.rawInput, rawInput)) {
        unsupported.add(entry.id)
        return cancelled()
      }
      if (approved.permission.action === "bridge") entry.bridgeApproved = true
      return { outcome: { outcome: "selected" as const, optionId: allow.optionId } }
    },
    hasTools() {
      return hadTool
    },
    hasUnsettledTools() {
      for (const entry of tools.values()) {
        if (!entry.settled) return true
      }
      return false
    },
    ownsTool(toolCallId: string) {
      return tools.has(toolCallId)
    },
    end<T = string>(detect?: (text: string) => T | undefined): T | undefined {
      const quota = notice ? detect?.(notice) : undefined
      if (quota) notice = undefined
      flushNotice()
      endActive()
      for (const entry of tools.values()) {
        if (entry.published || entry.settled) continue
        const translated = adapter.normalize(entry.update, options?.cwd)
        if (adapter.waitForInput?.(translated.name, translated.input) !== true) continue
        Object.assign(entry, translated, { published: true })
        hadTool = true
        emit(StreamEvent.toolCall({ id: entry.id, name: entry.name, providerExecuted: true, input: entry.input }))
      }
      return quota
    },
  }
}
