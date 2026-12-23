export * as SubagentCompletion from "./subagent-completion.js"

import { Effect } from "effect"
import { BackgroundResult } from "./background-result.js"
import type { Job } from "../job.js"
import { backendOf } from "./acp/mapping.js"
import type { SessionBackground } from "./background.js"
import type { SessionMessage } from "./message.js"
import type { SessionSchema } from "./schema.js"
import type { SessionStore } from "./store.js"

export const NO_TEXT = "Subagent completed without a text response."

export type RunningBackgroundItem = SessionBackground.OutstandingItem

/** A Session handle narrow enough for both Session.Service and SessionExecution to deliver a report. */
export interface SyntheticSession<E = never> {
  readonly synthetic: (input: {
    readonly id?: SessionMessage.ID
    readonly sessionID: SessionSchema.ID
    readonly text: string
    readonly description?: string
    readonly metadata?: SessionSchema.Metadata
    readonly result?: boolean
  }) => Effect.Effect<unknown, E>
}

export const text = Effect.fnUntraced(function* <E>(
  sessionID: SessionSchema.ID,
  last: SessionMessage.Assistant | undefined,
  read: (input: SessionStore.MessagesInput) => Effect.Effect<readonly SessionMessage.Info[], E>,
) {
  if (!last) return NO_TEXT
  const segments = [last]
  const backend = backendOf(last)
  if (backend !== undefined) {
    // An intermediate ACP tool-calls step and its successor are committed together. Only
    // follow these adjacent segments; a user message, synthetic notice or final step ends the chain.
    while (true) {
      const [previous] = yield* read({
        sessionID,
        limit: 1,
        order: "asc",
        cursor: { id: segments[segments.length - 1]!.id, direction: "previous" },
      })
      if (
        previous?.type !== "assistant" ||
        previous.finish !== "tool-calls" ||
        previous.native?.usageReported !== false ||
        backendOf(previous) !== backend
      )
        break
      segments.push(previous)
    }
  }
  return (
    segments
      .reverse()
      .flatMap((message) => message.content.flatMap((part) => (part.type === "text" && part.text ? [part.text] : [])))
      .join("\n\n") || NO_TEXT
  )
})

/** Joins the text of one or more final assistant messages, preserving adjacent ACP tool-batch split segments. */
export const joinTexts = Effect.fnUntraced(function* <E>(
  sessionID: SessionSchema.ID,
  messages: ReadonlyArray<SessionMessage.Assistant>,
  read: (input: SessionStore.MessagesInput) => Effect.Effect<readonly SessionMessage.Info[], E>,
) {
  const parts: string[] = []
  for (const message of messages) {
    const value = yield* text(sessionID, message, read)
    if (value !== NO_TEXT) parts.push(value)
  }
  return parts.join("\n\n") || NO_TEXT
})

/** Joins the text of one or more assistant messages in order with a blank line, or NO_TEXT when none has text. */
export function texts(messages: ReadonlyArray<SessionMessage.Info>) {
  return (
    messages
      .flatMap((message) =>
        message.type === "assistant"
          ? message.content
              .filter((part) => part.type === "text")
              .map((part) => part.text)
              .filter((text) => text.length > 0)
          : [],
      )
      .join("\n\n") || NO_TEXT
  )
}

/** `value` on one line, with runs of whitespace collapsed. */
export const clean = (value: string) => value.replace(/\s+/g, " ").trim()

/** `value` cut to at most `max` characters, ending with an ellipsis when cut, never splitting a surrogate pair. */
export const truncate = (value: string, max: number) => {
  const chars = Array.from(value)
  return chars.length <= max ? value : `${chars.slice(0, max - 1).join("")}…`
}

const STILL_RUNNING = "\n\nBackground work still running:\n"

export function formatBody(
  body: string,
  childSessionID: SessionSchema.ID,
  background?: ReadonlyArray<RunningBackgroundItem>,
): string {
  if (!background || background.length === 0) return body
  return `${body}${STILL_RUNNING}${background.map((item) => line(item, childSessionID)).join("\n")}`
}

/** One running background item as a list line, naming the session it runs in when that is not `owner`. */
export function line(item: RunningBackgroundItem, owner: SessionSchema.ID) {
  const location = item.sessionID !== owner ? `, in ${item.sessionID}` : ""
  if (item.kind === "codemode") return `- Code Mode script (${item.jobID}${location})`
  if (item.kind === "shell") return `- shell (${item.shellID}${location}): ${clean(item.command)}`
  if (item.kind === "image") return `- image (${item.model}${location}): ${item.path}`
  if (item.kind === "video") return `- video (${item.path}${location})`
  return `- subagent (${item.agent}, sessionID: ${item.childSessionID}): ${clean(item.description)}`
}

export const deliver = Effect.fnUntraced(function* <E>(
  sessions: SyntheticSession<E>,
  jobs: Pick<Job.Interface, "completeBackground">,
  input: Pick<Job.Info, "status" | "output" | "error" | "notificationID"> & {
    recovery: Extract<Job.Recovery, { kind: "subagent" }>
  },
  options?: { readonly join?: boolean },
) {
  if (input.status === "running") return
  const recovery = input.recovery
  const body =
    input.status === "completed"
      ? (input.output ?? NO_TEXT)
      : input.status === "error"
        ? (input.error ?? "Subagent failed")
        : (input.output ?? input.error ?? "Subagent cancelled")
  // Under subagent_join reports list nothing, ever: no still-running list and no state="running".
  const outstanding = options?.join ? [] : recovery.outstanding
  // Older rows lack the snapshot. Replay their recorded job status and preserve the full report body.
  const state = input.status === "completed" && outstanding?.length ? "running" : input.status
  const formatted = formatBody(body, recovery.childSessionID, outstanding)
  yield* sessions.synthetic({
    result: true,
    ...(input.notificationID ? { id: input.notificationID } : {}),
    sessionID: recovery.parentSessionID,
    description: recovery.description,
    text: BackgroundResult.render(
      `kind="subagent" sessionID="${recovery.childSessionID}" state="${state}" description="${recovery.description}"`,
      formatted,
    ),
    metadata: { source: "subagent", childID: recovery.childSessionID, agent: recovery.agent, state: input.status },
  })
  if (input.notificationID) yield* jobs.completeBackground(input.notificationID)
})
