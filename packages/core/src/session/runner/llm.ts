export * as SessionRunnerLLM from "./llm.js"

import { Message } from "@opencode/ai/effect"
import { and, desc, eq, inArray, sql } from "drizzle-orm"
import { Cause, Clock, Duration, Effect, Exit, FiberMap, Layer, Option, Schema, Stream } from "effect"
import { isDeepStrictEqual } from "node:util"
import { Database } from "../../database/database.js"
import { Bus } from "../../bus.js"
import { CodeModeAgents } from "../../codemode/agents.js"
import { ServerHandoff } from "../../codemode/handoff-signal.js"
import { Environment } from "../../environment/index.js"
import { Flag } from "../../flag.js"
import { LocationLifecycle } from "../../location-lifecycle.js"
import { Location } from "../../location.js"
import { Environments } from "../../environments.js"
import { Agent } from "../../agent.js"
import { FileAccess } from "../../file-access.js"
import { ShellSelect } from "../../shell/select.js"
import { SessionCwd } from "../cwd.js"
import { InstructionState } from "../instruction-state.js"
import { SessionCompaction } from "../compaction.js"
import { CodeModeRepl } from "../../codemode/repl.js"
import { SessionContext } from "../context.js"
import { SessionEvent } from "../event.js"
import { SessionInbox } from "../inbox.js"
import { SessionBackground } from "../background.js"
import { Job } from "../../job.js"
import { KV } from "../../kv.js"
import { KVTable } from "../../kv/sql.js"
import { SessionHistory } from "../history.js"
import { SessionModelRequest } from "../model-request.js"
import { SessionModelTransport } from "../model-transport.js"
import { SessionMessage } from "../message.js"
import { SessionSchema } from "../schema.js"
import { SessionStore } from "../store.js"
import { SessionInboxTable, SessionMessageTable } from "../sql.js"
import { SessionTitle } from "../title.js"
import { MediaLimit } from "../media-limit.js"
import { ThinkingSignature } from "../thinking-signature.js"
import { toSessionError } from "../to-session-error.js"
import { DrainResult, ExecutionIdle, reach, Service, type Interface, type Position } from "./index.js"
import { Snapshot } from "../../snapshot.js"
import { makeLocationNode } from "@opencode/util/effect/app-node"
import { aiClient } from "../../effect/app-node-platform.js"
import { StepFailedError } from "../error.js"
import { SessionRunnerRetry } from "./retry.js"
import { SessionRunnerModel } from "./model.js"
import { SessionStep } from "./step.js"
import { PersistentPty } from "../../persistent-pty/index.js"
import { ToolOutput } from "../../tool-output.js"
import { McpInstructions } from "../../mcp/instructions.js"
import { Plugin } from "../../plugin.js"
import { PluginHooks } from "../../plugin/hooks.js"
import { Model } from "../../model.js"
import { Permission } from "../../permission.js"
import { Instructions } from "../../instructions/index.js"
import { Skill } from "../../skill.js"
import { SessionAcpTurn } from "../acp/turn.js"
import { pendingBatch, splitInput, transcript } from "../acp/history.js"
import { AcpBackend } from "../acp/backend.js"
import { canonicalPath } from "#acp-connection"
import {
  addPendingSteer,
  backendOf,
  clearDispatchingSteer,
  clearPendingSteer,
  ExternalBinding,
  ExternalMetadata,
  externalBindingKey,
  externalTargetKey,
  loadSteerHandoff,
  markDispatchingSteer,
  PendingInput,
  pendingKey,
  restorePendingSteer,
  RetryBoundary,
  retryBoundaryKey,
  type SteerDispatchMeta,
  unsentSteerKey,
} from "../acp/mapping.js"

const AGENT_INSTRUCTION_KEY = "core/agent"
const ACP_INSTRUCTION_KEYS = new Set(["core/instructions", "core/reference-guidance", AGENT_INSTRUCTION_KEY])
const isAcpInstructionKey = (key: string) => ACP_INSTRUCTION_KEYS.has(key) || key.startsWith("api/")

const renderAcpSkills = (skills: ReadonlyArray<Skill.Info>) => {
  const available = skills
    .filter(
      (skill) =>
        skill.description !== undefined && skill.autoinvoke !== false && skill.path && !Skill.isUri(skill.path),
    )
    .toSorted((a, b) => a.id.localeCompare(b.id))
  if (available.length === 0) return undefined
  return [
    "Skills provide specialized instructions and workflows for specific tasks.",
    "When a task matches a skill's description, read its SKILL.md file at the listed path before proceeding.",
    "A skill already included in the user's message as <skill_content> does not need to be read again.",
    "<available_skills>",
    ...available.flatMap((skill) => [
      "  <skill>",
      `    <name>${skill.name}</name>`,
      `    <description>${skill.description}</description>`,
      `    <path>${skill.path}</path>`,
      "  </skill>",
    ]),
    "</available_skills>",
  ].join("\n")
}

const MAX_MEDIA_RECOVERIES = 4

const MAX_STEPS_PROMPT =
  "This is your last step: tools won't run. Reply with what you did, what's left, and what to do next."

const CONTINUE_AFTER_OUTPUT_LIMIT =
  "Your last response hit the output token limit (stop reason: length). Do not apologize, recap, or repeat yourself. Break the remaining work into smaller pieces."

const CONTINUE_AFTER_EMPTY_RESPONSE =
  "Your previous response had no visible output. Continue and produce a visible response."

const hasVisibleAssistantOutput = (message: SessionMessage.Assistant) =>
  message.content.some((part) => part.type === "tool" || (part.type === "text" && part.text.trim() !== ""))

const AcpContextUsage = Schema.Struct({
  contextSize: Schema.Number,
  contextUsed: Schema.Number,
})

export const shouldAutoCompactAcp = (
  messages: readonly SessionMessage.Info[],
  backendID: string,
  autoCeiling: (contextSize: number) => number | undefined,
  configuredLimit = 0,
) => {
  const last = messages.at(-1)
  if (!last || (last.type === "compaction" && last.status === "completed")) return false
  // Find the last reply for this ACP backend, stopping at any completed compaction or failed
  // automatic summary so switching to another provider and back still compacts a full ACP session
  // without retrying a failed automatic summary on the next wake.
  const reply = messages.findLast(
    (message) =>
      (message.type === "assistant" && backendOf(message) === backendID) ||
      (message.type === "compaction" &&
        (message.status === "completed" || (message.reason === "auto" && message.status === "failed"))),
  )
  if (reply?.type !== "assistant") return false
  const usage = Option.getOrUndefined(Schema.decodeUnknownOption(AcpContextUsage)(reply.native?.acp))
  if (!usage) return false
  const contextSize = configuredLimit > 0 ? Math.min(configuredLimit, usage.contextSize) : usage.contextSize
  const ceiling = autoCeiling(contextSize)
  return ceiling !== undefined && usage.contextUsed >= ceiling
}

type DrainInput = Parameters<Interface["drain"]>[0]

const layer = Layer.effect(
  Service,
  Effect.gen(function* () {
    const bus = yield* Bus.Service
    const flags = yield* Flag.Service
    const lifecycle = yield* LocationLifecycle.Service
    const store = yield* SessionStore.Service
    const kv = yield* KV.Service
    const context = yield* SessionContext.Service
    const modelTransport = yield* SessionModelTransport.Service
    const db = (yield* Database.Service).db
    const inbox = yield* SessionInbox.Service
    const compaction = yield* SessionCompaction.Service
    const plugins = yield* Plugin.Service
    const hooks = yield* PluginHooks.Service
    const jobs = yield* Job.Service
    const title = yield* SessionTitle.Service
    const steps = yield* SessionStep.make
    const acp = yield* SessionAcpTurn.make
    const agents = yield* Agent.Service
    const snapshots = yield* Snapshot.Service
    const models = yield* Model.Service
    const runnerModel = yield* SessionRunnerModel.Service
    const backends = yield* AcpBackend.Service
    const skills = yield* Skill.Service
    const environment = yield* Environment.Service
    const cwd = yield* SessionCwd.make
    const pty = yield* PersistentPty.Service
    const handoff = yield* ServerHandoff.Service
    const repl = yield* CodeModeRepl.Service
    const mediaLimits = yield* MediaLimit.Service
    const signatures = yield* ThinkingSignature.Service
    // Title generation starts once input is visible and must not delay model execution.
    const titles = yield* FiberMap.make<SessionSchema.ID, void, never>()

    // Completes an assistant whose step never published a terminal, so its row cannot stay open.
    const settleAssistant = (
      sessionID: SessionSchema.ID,
      assistantMessageID: SessionMessage.ID,
      backend?: string,
      boundary?: RetryBoundary,
      error: { readonly type: "aborted"; readonly message: string } = { type: "aborted", message: "Step interrupted" },
    ) =>
      Effect.gen(function* () {
        const settledSnapshot = boundary?.snapshot !== undefined ? yield* snapshots.capture() : undefined
        const settledSnapshotUnverified = boundary?.snapshot !== undefined && settledSnapshot === undefined
        const hasSettledSnapshot = settledSnapshot !== undefined && settledSnapshot !== boundary?.snapshot
        yield* bus.publish(
          SessionEvent.Step.Failed,
          {
            ...(boundary
              ? {
                  assistantMessageID: boundary.assistantMessageID,
                  ...(boundary.snapshot === undefined ? {} : { snapshot: boundary.snapshot }),
                  ...(boundary.files === undefined ? {} : { files: boundary.files }),
                }
              : { assistantMessageID }),
            sessionID,
            error,
            ...(backend === undefined &&
            !boundary?.ranges?.length &&
            !boundary?.unverifiedStart &&
            !boundary?.dispatching &&
            !hasSettledSnapshot &&
            !settledSnapshotUnverified
              ? {}
              : {
                  native: {
                    ...(backend === undefined ? {} : { acpBackend: backend }),
                    ...(boundary?.ranges?.length ? { acpFileRanges: boundary.ranges } : {}),
                    ...(boundary?.unverifiedStart ? { acpStartSnapshotUnverified: true } : {}),
                    ...(boundary?.dispatching ? { acpRetryRecoveryUnverified: true } : {}),
                    ...(hasSettledSnapshot ? { acpSettledSnapshot: settledSnapshot } : {}),
                    ...(settledSnapshotUnverified ? { acpSettledSnapshotUnverified: true } : {}),
                  },
                }),
          },
          boundary ? { commit: () => kv.remove(retryBoundaryKey(sessionID)) } : undefined,
        )
      })

    let activeExecutions: Effect.Effect<ReadonlySet<SessionSchema.ID>> | undefined

    const retireIdleSubagentAcp = Effect.fnUntraced(function* (
      sessionID: SessionSchema.ID,
      options?: { readonly ignoreSelfActive?: boolean },
    ) {
      if (!acp.hasPeer(sessionID)) return
      const active = activeExecutions ? yield* activeExecutions : undefined
      if (!options?.ignoreSelfActive && active?.has(sessionID)) return
      const session = yield* store.get(sessionID)
      if (!session?.parentID) return
      const background = yield* SessionBackground.outstanding(jobs, store, sessionID, active)
      if (background.length > 0) return
      if (yield* SessionBackground.hasPending(jobs, store, sessionID)) return
      yield* acp.retire(sessionID)
    })

    // Recheck idle ACP subagent peers when background work or a descendant execution finishes without waking them.
    yield* bus.subscribe([Job.BackgroundSettled, ExecutionIdle]).pipe(
      Stream.runForEach(() =>
        Effect.forEach(
          acp.idlePeers(),
          (sessionID) =>
            retireIdleSubagentAcp(sessionID).pipe(
              Effect.ignoreCause({ log: "Warn", message: "Failed to retire idle ACP subagent peer" }),
            ),
          { discard: true },
        ),
      ),
      Effect.forkScoped({ startImmediately: true }),
    )

    // Each drain is one turn and starts its own trace, whatever fiber woke it.
    const drain = Effect.fn("SessionRunner.drain", { root: true })(function* (input: DrainInput) {
      const sessionID = input.sessionID
      if (input.active) activeExecutions = input.active
      const promotable = input.promotable ?? "input"
      let at: Position = input.at ?? { _tag: "Fresh", forced: false }
      // The step allowance. `at` carries it for a handoff: a mid-turn reset to step 1 always runs
      // that step, which records the next position, before the next handoff can happen.
      let step = at._tag === "Continue" ? at.step : 1
      let entering = true
      // A control can take over a boundary after its step hook ran; the rerun isn't the first step again.
      let hooked = false
      let deferredCompaction = false
      const unsentKey = unsentSteerKey(sessionID)
      const appendUnsentInTx = (id: SessionMessage.ID) => addPendingSteer(kv, unsentKey, [id])
      const initialHandoff = yield* loadSteerHandoff(kv, unsentKey)
      let carriedInputIDs: readonly SessionMessage.ID[] | undefined =
        initialHandoff.pending.length > 0 ? initialHandoff.pending : undefined
      if (!carriedInputIDs?.length && initialHandoff.dispatching.length === 0 && at._tag === "Fresh" && !at.forced) {
        const pending = yield* SessionInbox.boundary(db, sessionID, reach(at, entering, promotable))
        if (pending._tag === "Empty" || pending._tag === "Parked") return DrainResult.Complete()
      }
      yield* plugins.awaitActivation
      yield* settleStaleCompactions(sessionID)
      yield* settleStaleToolCalls(sessionID)
      const recoveredHandoff = yield* loadSteerHandoff(kv, unsentKey)
      if (recoveredHandoff.dispatching.length > 0) {
        // The previous process died across the DB-to-wire dispatch boundary for a mid-turn steer.
        // Never auto-replay an uncertain send; atomically record an explicit disposition and retire it.
        const currentSession = yield* store.get(sessionID).pipe(Effect.orElseSucceed(() => undefined))
        const dispatchAgent = recoveredHandoff.meta?.agent ?? currentSession?.agent ?? Agent.defaultID
        const dispatchModel =
          recoveredHandoff.meta?.model ??
          currentSession?.model ??
          (yield* store.lastModel(sessionID).pipe(Effect.orElseSucceed(() => undefined)))
        if (dispatchModel) {
          const assistantMessageID = SessionMessage.ID.create()
          const started = yield* Clock.currentTimeMillis
          const backendID = recoveredHandoff.meta?.backendID
          const error = {
            type: "aborted" as const,
            message: "Mid-turn steer dispatch was interrupted before confirmation; it was not automatically replayed",
          }
          yield* Effect.uninterruptible(
            bus.publishAll([
              [
                SessionEvent.Step.Started,
                {
                  sessionID,
                  agent: dispatchAgent,
                  model: dispatchModel,
                  assistantMessageID,
                  started,
                },
                backendID === undefined ? undefined : { metadata: { acpBackend: backendID } },
              ],
              [
                SessionEvent.Step.Failed,
                {
                  sessionID,
                  assistantMessageID,
                  error,
                  ...(backendID === undefined ? {} : { native: { acpBackend: backendID } }),
                },
                { commit: () => clearDispatchingSteer(kv, unsentKey, recoveredHandoff.dispatching) },
              ],
            ]),
          )
        } else {
          yield* Effect.uninterruptible(clearDispatchingSteer(kv, unsentKey, recoveredHandoff.dispatching))
        }
      }
      carriedInputIDs = recoveredHandoff.pending.length > 0 ? recoveredHandoff.pending : undefined

      const advanceToStep = Effect.fn("SessionRunner.advanceToStep")(() =>
        Effect.uninterruptibleMask((restore) =>
          Effect.gen(function* () {
            while (true) {
              if (lifecycle.isClosed()) {
                yield* restore(modelTransport.close(sessionID))
                return DrainResult.Reloaded({ at })
              }
              const pendingStorageKey = pendingKey(sessionID)
              const hasInFlightPending = (priorMessages: readonly SessionMessage.Info[], raw: PendingInput) =>
                Effect.gen(function* () {
                  if (pendingBatch(priorMessages, raw)) return true
                  // A partial mixed-batch crash can leave firstID in messages while eligibleID is still in inbox.
                  if (!raw.eligibleID || !pendingBatch(priorMessages, { firstID: raw.firstID })) return false
                  const queued = yield* db
                    .select({ id: SessionInboxTable.id })
                    .from(SessionInboxTable)
                    .where(
                      and(
                        eq(SessionInboxTable.session_id, sessionID),
                        eq(SessionInboxTable.id, SessionMessage.ID.make(raw.eligibleID)),
                      ),
                    )
                    .get()
                    .pipe(Effect.orDie)
                  return queued !== undefined
                })
              const activePendingAcp = Effect.gen(function* () {
                const raw = yield* kv.get(pendingStorageKey)
                if (!Schema.is(PendingInput)(raw)) return undefined
                const session = yield* store.get(sessionID)
                const pendingModel = session ? yield* effectiveModel(session) : undefined
                if (!pendingModel || !(yield* acpBackend(pendingModel))) return undefined
                const priorMessages = transcript(yield* store.context(sessionID, "local"))
                if (yield* hasInFlightPending(priorMessages, raw)) return raw
                yield* kv.remove(pendingStorageKey)
                return undefined
              })
              // Location entry and idle boundaries allow queued controls, not necessarily queued prompts.
              const pending = yield* inbox.serialized(
                sessionID,
                Effect.gen(function* () {
                  const deferCompaction = (yield* activePendingAcp) !== undefined
                  const boundaryReach = reach(at, entering, promotable)
                  if (deferCompaction) {
                    const rawNext = yield* SessionInbox.boundary(db, sessionID, boundaryReach)
                    if (rawNext._tag === "Control" && rawNext.item.type === "compaction") deferredCompaction = true
                  }
                  // Use the same compaction-deferral rule as inbox.promote so a steered move behind
                  // a deferred compaction is consumed here instead of looping between boundaries.
                  const next = yield* SessionInbox.boundary(db, sessionID, boundaryReach, { deferCompaction })
                  if (next._tag !== "Control") return next
                  const item = next.item
                  if (item.type === "compaction") {
                    yield* bus.publishAll([
                      [SessionEvent.InboxDelivered, { sessionID, inboxID: item.id }],
                      [SessionEvent.Compaction.Started, { sessionID, reason: "manual", inputID: item.id }],
                    ])
                  }
                  if (item.type === "move")
                    yield* restore(
                      Effect.gen(function* () {
                        yield* modelTransport.close(sessionID)
                        yield* bus.publishAll([
                          [SessionEvent.InboxDelivered, { sessionID, inboxID: item.id }],
                          [SessionEvent.Moved, { sessionID, ...item.payload }],
                        ])
                      }),
                    )
                  return next
                }),
              )
              // Anything but a steer outside a turn starts a fresh one, with a fresh step allowance.
              const steered =
                pending._tag === "Control"
                  ? pending.item.delivery === "steer"
                  : pending._tag === "Promote" && pending.items[0].delivery === "steer"
              if (at._tag !== "Continue" && !steered) {
                entering = true
                step = 1
              }
              // The destination drain picks up unforced: the move itself was this boundary's work.
              if (pending._tag === "Control" && pending.item.type === "move")
                return DrainResult.Moved({ at: at._tag === "Fresh" ? { _tag: "Fresh", forced: false } : at })
              if (pending._tag === "Control") {
                const inputID = pending.item.id
                const compacted = yield* restore(
                  Effect.gen(function* () {
                    yield* plugins.awaitActivation
                    const selected = yield* context.select(sessionID)
                    const model = selected.session.model ?? selected.model
                    const backend = yield* acpBackend(model)
                    const externalCheck = yield* checkExternalRoute(selected.session, model, backend)
                    if (externalCheck.isExternal && externalCheck.error) {
                      const error = { type: "compaction.failed" as const, message: externalCheck.error }
                      yield* bus.publish(SessionEvent.Compaction.Failed, {
                        sessionID,
                        reason: "manual",
                        inputID,
                        error,
                      })
                      return { status: "failed" as const, error, recoverable: false as const }
                    }
                    if (model && backend) {
                      const target = yield* resolveAcp(selected, sessionID, model, backend, "compaction")
                      const carriedSet = new Set(carriedInputIDs ?? [])
                      const history = transcript(yield* store.context(sessionID, "local")).filter(
                        (message) => !carriedSet.has(message.id),
                      )
                      return yield* acp.compact({
                        sessionID,
                        model: target.model,
                        backend,
                        modelID: target.modelID,
                        account: target.account,
                        accountEpoch: target.accountEpoch,
                        verifyAccount: target.verifyAccount,
                        cwd: target.cwd,
                        history,
                        reason: "manual",
                        inputID,
                        unavailable: target.unavailable,
                      })
                    }
                    const resolved = yield* context.resolveModel(selected.session, {
                      kind: "compaction",
                      agent: selected.agent.id,
                    })
                    const carriedSet = new Set(carriedInputIDs ?? [])
                    // Preview updates without admitting them after the already-delivered compaction marker.
                    const preview = yield* SessionHistory.preview(db, sessionID, selected.instructions, resolved)
                    const history = {
                      ...preview,
                      messages: preview.messages.filter((message) => !carriedSet.has(message.id)),
                    }
                    const result = yield* compaction.compact({
                      reason: "manual",
                      inputID,
                      context: {
                        session: selected.session,
                        agent: selected.agent,
                        tools: selected.tools,
                        model: resolved,
                        initial: history.initial,
                        messages: history.messages,
                      },
                    })
                    if (result.status === "completed") mediaLimits.clearSession(sessionID)
                    return result
                  }).pipe(
                    Effect.catch((error) =>
                      bus.publish(SessionEvent.Compaction.Failed, {
                        sessionID,
                        reason: "manual",
                        inputID,
                        error: toSessionError(error),
                      }),
                    ),
                  ),
                ).pipe(Effect.exit)
                if (Exit.isFailure(compacted)) {
                  yield* bus.publish(SessionEvent.Compaction.Failed, {
                    sessionID,
                    reason: "manual",
                    error: Cause.hasInterruptsOnly(compacted.cause)
                      ? { type: "aborted", message: "Compaction cancelled" }
                      : { type: "compaction.failed", message: Cause.pretty(compacted.cause) },
                    inputID,
                  })
                  return yield* Effect.failCause(compacted.cause)
                }
                if (at._tag === "Fresh") at = { _tag: "Fresh", forced: false }
                continue
              }
              if (
                !carriedInputIDs?.length &&
                (at._tag === "BetweenTurns" || (at._tag === "Fresh" && !at.forced)) &&
                pending._tag !== "Promote" &&
                !(yield* activePendingAcp)
              ) {
                // Control-only drains such as a manual compaction never ran the model, so they skip the hook.
                if (pending._tag === "Parked" || at._tag !== "BetweenTurns") return DrainResult.Complete()
                // The Session would go idle; a plugin may admit input to keep this execution working.
                yield* restore(
                  SessionBackground.outstanding(jobs, store, sessionID).pipe(
                    Effect.flatMap((background) =>
                      hooks.trigger("session", "experimental.idle", { sessionID, background }),
                    ),
                  ),
                )
                if (!(yield* SessionInbox.has(db, sessionID, "input"))) return DrainResult.Complete()
                continue
              }
              const ready = yield* restore(
                Effect.gen(function* () {
                  const selected = yield* prepareContext(sessionID)
                  const model = selected.session.model ?? selected.model
                  const backend = yield* acpBackend(model)
                  const externalCheck = yield* checkExternalRoute(selected.session, model, backend)
                  const savedPendingRaw = model && backend ? yield* kv.get(pendingStorageKey) : undefined
                  let savedPending = Schema.is(PendingInput)(savedPendingRaw) ? savedPendingRaw : undefined
                  let hasPendingRecovery = false
                  if (model && backend && savedPending) {
                    const priorMessages = transcript(yield* store.context(sessionID, "local"))
                    if (yield* hasInFlightPending(priorMessages, savedPending)) {
                      hasPendingRecovery = true
                    } else {
                      yield* kv.remove(pendingStorageKey)
                      savedPending = undefined
                    }
                  }
                  const acpConfiguredLimit = (
                    activeBackend: AcpBackend.Descriptor,
                    activeModel: Model.Ref,
                    directory: string,
                  ) =>
                    Effect.gen(function* () {
                      const catalog = (yield* models.all()).filter((info) => !info.package)
                      const matched = activeBackend.resolve(catalog, activeModel, directory)
                      const limit =
                        matched?.limit ??
                        catalog.find((info) => info.providerID === activeModel.providerID && info.id === activeModel.id)
                          ?.limit
                      return limit ? SessionCompaction.inputWindow(limit) : 0
                    })
                  const autoCompact =
                    model && backend && !externalCheck.isExternal && !hasPendingRecovery
                      ? yield* Effect.gen(function* () {
                          const priorMessages = transcript(yield* store.context(sessionID, "local"))
                          const configuredLimit = yield* acpConfiguredLimit(
                            backend,
                            model,
                            selected.session.location.directory,
                          )
                          if (!shouldAutoCompactAcp(priorMessages, backend.id, compaction.autoCeiling, configuredLimit))
                            return
                          const target = yield* resolveAcp(selected, sessionID, model, backend, "compaction")
                          if (target.unavailable) return
                          return { priorMessages, target }
                        })
                      : undefined
                  const deferred = { compact: false }
                  let acpInput = false
                  let pendingTransferred = false
                  const recordPending =
                    model && backend
                      ? (item: SessionInbox.Prompt, batch: ReadonlyArray<SessionInbox.Prompt>) => {
                          const eligible = batch.find(
                            (entry) => entry.type === "user" || (entry.type === "synthetic" && entry.result === true),
                          )
                          if (!eligible) return Effect.void
                          const firstID = batch[0]?.id ?? item.id
                          const nextValue = { firstID, eligibleID: eligible.id }
                          // Persist recovery intent inside the InboxDelivered transaction:
                          // - keep an existing marker when it belongs to this same eligible item
                          //   (completing a partial mixed batch) or its eligible item already committed;
                          // - atomically transfer the marker to this delivery if the old eligible item
                          //   was requeued or cancelled before committing.
                          return Effect.gen(function* () {
                            const existingRow = yield* db
                              .select({ value: KVTable.value })
                              .from(KVTable)
                              .where(eq(KVTable.key, pendingStorageKey))
                              .get()
                              .pipe(Effect.orDie)
                            const existing = Schema.is(PendingInput)(existingRow?.value) ? existingRow.value : undefined
                            if (existing) {
                              if (existing.eligibleID === eligible.id) return
                              if (existing.eligibleID !== undefined) {
                                const committed = yield* db
                                  .select({ id: SessionMessageTable.id })
                                  .from(SessionMessageTable)
                                  .where(
                                    and(
                                      eq(SessionMessageTable.session_id, sessionID),
                                      eq(SessionMessageTable.id, SessionMessage.ID.make(existing.eligibleID)),
                                    ),
                                  )
                                  .get()
                                  .pipe(Effect.orDie)
                                if (committed) return
                              }
                              yield* db
                                .update(KVTable)
                                .set({ value: nextValue, time_updated: Date.now() })
                                .where(eq(KVTable.key, pendingStorageKey))
                                .run()
                                .pipe(Effect.orDie)
                              pendingTransferred = true
                              return
                            }
                            yield* db
                              .insert(KVTable)
                              .values({ key: pendingStorageKey, value: nextValue })
                              .run()
                              .pipe(Effect.orDie)
                          })
                        }
                      : undefined
                  // Before the prompt this step delivers, so taking back an interrupted prompt still finds it unanswered.
                  yield* recordStep(
                    sessionID,
                    !hooked && (at._tag === "Fresh" || (at._tag === "BetweenTurns" && !steered)),
                  )
                  hooked = true
                  let promoted = 0
                  let carriedBatchIDs: readonly SessionMessage.ID[] | undefined
                  if (carriedInputIDs?.length) {
                    if (autoCompact) {
                      deferred.compact = true
                    } else {
                      // Join any additional steers admitted before this boundary and append their IDs
                      // atomically to the KV handoff record inside each InboxDelivered transaction.
                      const joined = yield* inbox.promoteIDs(
                        sessionID,
                        "steer",
                        undefined,
                        (item) => appendUnsentInTx(item.id),
                        hasPendingRecovery ? { deferCompaction: true } : undefined,
                      )
                      if (joined === undefined) return undefined
                      const persistedPending = (yield* loadSteerHandoff(kv, unsentKey)).pending
                      carriedBatchIDs = persistedPending.length > 0 ? persistedPending : [...carriedInputIDs, ...joined]
                      promoted = carriedBatchIDs.length
                      acpInput = true
                    }
                  } else {
                    // Delivery re-plans after preparation; only a fresh turn's entry may take a queued prompt.
                    // When an ACP turn (including a partially committed mixed batch) is recovering, defer
                    // compaction controls during promotion so any surviving waking item promotes alongside
                    // its leading context while a steered move still takes precedence and hands off first.
                    const count = yield* inbox.promote(
                      sessionID,
                      entering && at._tag !== "Continue" ? promotable : "steer",
                      (items) => {
                        const eligible = items.some(
                          (item) => item.type === "user" || (item.type === "synthetic" && item.result === true),
                        )
                        if (autoCompact && eligible) {
                          deferred.compact = true
                          return true
                        }
                        acpInput ||= eligible
                        return false
                      },
                      recordPending,
                      hasPendingRecovery ? { deferCompaction: true } : undefined,
                    )
                    // A control admitted during context preparation owns this boundary.
                    if (count === undefined && !deferred.compact) return undefined
                    promoted = count ?? 0
                    if (hasPendingRecovery && count !== undefined && !deferredCompaction) {
                      const waiting = yield* SessionInbox.boundary(db, sessionID, reach(at, entering, promotable))
                      if (waiting._tag === "Control" && waiting.item.type === "compaction") deferredCompaction = true
                    }
                  }
                  if (deferred.compact && autoCompact && backend) {
                    const carriedSet = new Set(carriedInputIDs ?? [])
                    const compacted = yield* acp.compact({
                      sessionID,
                      model: autoCompact.target.model,
                      backend,
                      modelID: autoCompact.target.modelID,
                      account: autoCompact.target.account,
                      accountEpoch: autoCompact.target.accountEpoch,
                      verifyAccount: autoCompact.target.verifyAccount,
                      cwd: autoCompact.target.cwd,
                      history: (promoted
                        ? transcript(yield* store.context(sessionID, "local"))
                        : autoCompact.priorMessages
                      ).filter((message) => !carriedSet.has(message.id)),
                      reason: "auto",
                      unavailable: autoCompact.target.unavailable,
                    })
                    // Recoverable compaction failures (e.g. peer disconnect, timeout, truncated/empty summary)
                    // fall back to promoting the user prompt onto a fresh peer with bounded history.
                    if (compacted.status === "failed" && !compacted.recoverable)
                      return yield* new StepFailedError({ error: compacted.error })
                    // Re-enter the outer loop so lifecycle closure, controls, and model changes are re-checked.
                    return undefined
                  }
                  if (externalCheck.isExternal && externalCheck.error) {
                    // External sessions must fail closed rather than fall back to an ordinary LLM or another ACP backend.
                    if (!promoted) {
                      if (at._tag !== "Continue") return DrainResult.Complete()
                      at = { _tag: "Fresh", forced: false }
                      return undefined
                    }
                    if (!acpInput) {
                      at = { _tag: "Fresh", forced: false }
                      return undefined
                    }
                    return yield* new StepFailedError({
                      error: { type: "unknown", message: externalCheck.error },
                    })
                  }
                  const hydrateByIDs = (ids: readonly SessionMessage.ID[]) =>
                    Effect.forEach(ids, (id) => store.message(id).pipe(Effect.map((found) => found?.message))).pipe(
                      Effect.map((items) => items.filter((item): item is SessionMessage.Info => item !== undefined)),
                    )
                  if (model && backend) {
                    const messages = transcript(yield* store.context(sessionID, "local"))
                    const recovered =
                      !pendingTransferred && savedPending ? pendingBatch(messages, savedPending) : undefined
                    if (!pendingTransferred && savedPending && !recovered) {
                      if (!(yield* hasInFlightPending(messages, savedPending))) {
                        yield* kv.remove(pendingStorageKey)
                      }
                    }
                    // Forced recovery can settle an interrupted transcript, but only newly promoted
                    // eligible input—or an eligible batch whose turn died before writing its durable
                    // assistant marker—may dispatch an external agent that can have performed side effects.
                    const batch = carriedBatchIDs
                      ? yield* Effect.gen(function* () {
                          const carriedSet = new Set(carriedBatchIDs)
                          const current = yield* hydrateByIDs(carriedBatchIDs)
                          if (current.length === 0) return undefined
                          return { prior: messages.filter((message) => !carriedSet.has(message.id)), current }
                        })
                      : (recovered ?? (promoted > 0 && acpInput ? splitInput(messages, promoted) : undefined))
                    if (!batch) {
                      if (carriedBatchIDs) {
                        carriedInputIDs = undefined
                        yield* Effect.uninterruptible(clearPendingSteer(kv, unsentKey, carriedBatchIDs))
                      }
                      if (!promoted && at._tag !== "Continue") return DrainResult.Complete()
                      // Context-only notices and settled recovery drains do not dispatch ACP,
                      // but queued user input may follow.
                      at = { _tag: "Fresh", forced: false }
                      return undefined
                    }
                    const target = yield* resolveAcp(selected, sessionID, model, backend, "primary")
                    const acpInstructions = target.unavailable
                      ? undefined
                      : yield* loadAcpInstructions(selected, sessionID)
                    if (carriedBatchIDs) carriedInputIDs = undefined
                    if (
                      (promoted > 0 || batch.current.length > 0) &&
                      !selected.session.parentID &&
                      SessionTitle.isUntitled(selected.session) &&
                      !target.unavailable
                    ) {
                      yield* FiberMap.run(titles, sessionID, title.generate(sessionID), {
                        onlyIfMissing: true,
                      })
                    }
                    const attemptAccount = {
                      account: target.account,
                      accountEpoch: target.accountEpoch,
                    }
                    const toolPolicy = Permission.Policy.fromRules(
                      selected.agent.info.permissions,
                      selected.session.permissions ?? [],
                    )
                    const selectedModelOf = (candidate: SessionContext.Selection) =>
                      candidate.session.model ?? candidate.model
                    const matchesSteerConfig = (candidate: SessionContext.Selection) => {
                      if (candidate.session.revert) return false
                      if (candidate.agent.id !== selected.agent.id) return false
                      if (candidate.session.location.directory !== selected.session.location.directory) return false
                      const candidateModel = selectedModelOf(candidate)
                      if (
                        !candidateModel ||
                        candidateModel.providerID !== model.providerID ||
                        candidateModel.id !== model.id ||
                        candidateModel.variant !== model.variant
                      )
                        return false
                      if (candidate.agent.info.system !== selected.agent.info.system) return false
                      const candidatePolicy = Permission.Policy.fromRules(
                        candidate.agent.info.permissions,
                        candidate.session.permissions ?? [],
                      )
                      return isDeepStrictEqual(candidatePolicy, toolPolicy)
                    }
                    const checkSteerEligible = (
                      getUsage: () => { readonly used: number; readonly size: number } | undefined,
                    ) =>
                      Effect.gen(function* () {
                        if (lifecycle.isClosed()) return undefined
                        const currentSelected = yield* prepareContext(sessionID)
                        if (!matchesSteerConfig(currentSelected)) return undefined
                        const currentModel = selectedModelOf(currentSelected)
                        if (!currentModel) return undefined
                        const currentTarget = yield* resolveAcp(
                          currentSelected,
                          sessionID,
                          currentModel,
                          backend,
                          "primary",
                        )
                        if (
                          currentTarget.unavailable ||
                          currentTarget.modelID !== target.modelID ||
                          currentTarget.cwd !== target.cwd ||
                          currentTarget.account?.key !== attemptAccount.account?.key ||
                          currentTarget.accountEpoch !== attemptAccount.accountEpoch
                        )
                          return undefined
                        const configuredLimit = yield* acpConfiguredLimit(
                          backend,
                          currentModel,
                          currentSelected.session.location.directory,
                        )
                        const overCeiling = () => {
                          const liveUsage = getUsage()
                          if (!liveUsage || liveUsage.size <= 0) return false
                          const contextSize =
                            configuredLimit > 0 ? Math.min(configuredLimit, liveUsage.size) : liveUsage.size
                          const ceiling = compaction.autoCeiling(contextSize)
                          return ceiling !== undefined && liveUsage.used >= ceiling
                        }
                        if (overCeiling()) return undefined
                        const priorMessages = transcript(yield* store.context(sessionID, "local"))
                        if (shouldAutoCompactAcp(priorMessages, backend.id, compaction.autoCeiling, configuredLimit))
                          return undefined
                        if (lifecycle.isClosed() || overCeiling()) return undefined
                        const latestSelected = yield* context.select(sessionID)
                        if (!matchesSteerConfig(latestSelected)) return undefined
                        return { overCeiling }
                      })
                    const initialConfiguredLimit = yield* acpConfiguredLimit(
                      backend,
                      model,
                      selected.session.location.directory,
                    )
                    const steerUsageAllowed = (
                      liveUsage: { readonly used: number; readonly size: number } | undefined,
                    ) => {
                      if (!liveUsage || liveUsage.size <= 0) return true
                      const contextSize =
                        initialConfiguredLimit > 0 ? Math.min(initialConfiguredLimit, liveUsage.size) : liveUsage.size
                      const ceiling = compaction.autoCeiling(contextSize)
                      return ceiling === undefined || liveUsage.used < ceiling
                    }
                    const matchesCommittedSession = Effect.fnUntraced(function* (
                      currentSession: SessionSchema.Info | undefined,
                    ) {
                      if (!currentSession || currentSession.revert) return false
                      if (currentSession.agent !== selected.session.agent) return false
                      if (currentSession.location.directory !== selected.session.location.directory) return false
                      const candidateModel = yield* effectiveModel(currentSession)
                      if (
                        !candidateModel ||
                        candidateModel.providerID !== model.providerID ||
                        candidateModel.id !== model.id ||
                        candidateModel.variant !== model.variant
                      )
                        return false
                      const candidatePolicy = Permission.Policy.fromRules(
                        selected.agent.info.permissions,
                        currentSession.permissions ?? [],
                      )
                      return isDeepStrictEqual(candidatePolicy, toolPolicy)
                    })
                    const midTurnSteerEnabled = !target.unavailable && (yield* flags.enabled("acp_mid_turn_steer"))
                    const steerConfigAllowed = () => !lifecycle.isClosed()
                    const commitSteerDispatch = !midTurnSteerEnabled
                      ? undefined
                      : (
                          steeredIDs: readonly SessionMessage.ID[],
                          getUsage: () => { readonly used: number; readonly size: number } | undefined,
                          dispatchSync: () =>
                            | "dispatched"
                            | "retry"
                            | "ineligible"
                            | "aborted"
                            | "settled-carry"
                            | "settled-fail",
                        ) =>
                          Effect.uninterruptible(
                            Effect.gen(function* () {
                              const dispatchMeta: SteerDispatchMeta = {
                                agent: selected.agent.id,
                                model: target.model,
                                backendID: backend.id,
                              }
                              // Validate account availability (including profile directory checks) and live
                              // effective agent permissions outside the SQLite write transaction so slow
                              // filesystems never stall BEGIN IMMEDIATE.
                              if (lifecycle.isClosed() || !steerUsageAllowed(getUsage())) return "ineligible" as const
                              const preflightAccount = yield* backends.account(backend, "dispatch")
                              if (
                                preflightAccount?.unavailable ||
                                preflightAccount?.key !== attemptAccount.account?.key ||
                                acp.accountEpoch(backend.providerID) !== attemptAccount.accountEpoch
                              )
                                return "ineligible" as const
                              const preflightSession = yield* store.get(sessionID)
                              if (!preflightSession) return "ineligible" as const
                              const liveAgent = yield* agents.resolve(preflightSession.agent)
                              if (!liveAgent || liveAgent.id !== selected.agent.id) return "ineligible" as const
                              const livePolicy = Permission.Policy.fromRules(
                                liveAgent.permissions,
                                preflightSession.permissions ?? [],
                              )
                              if (!isDeepStrictEqual(livePolicy, toolPolicy)) return "ineligible" as const
                              // Read committed SessionTable state, persisted credential identity, and effective cwd
                              // and transition pending -> dispatching in one immediate SQLite transaction so
                              // dispatch observes committed account switches, policy, and cwd regardless of bus
                              // listener ordering without performing filesystem I/O inside the write lock.
                              const committed = yield* db
                                .transaction(
                                  () =>
                                    Effect.gen(function* () {
                                      if (lifecycle.isClosed() || !steerUsageAllowed(getUsage())) return undefined
                                      const committedKey = yield* backends.persistedAccountKey(backend)
                                      if (
                                        committedKey !== attemptAccount.account?.key ||
                                        acp.accountEpoch(backend.providerID) !== attemptAccount.accountEpoch
                                      )
                                        return undefined
                                      const currentSession = yield* store.get(sessionID)
                                      if (!(yield* matchesCommittedSession(currentSession))) return undefined
                                      const activeCwd = yield* cwd.current(sessionID)
                                      if (activeCwd && !activeCwd.environment.local) return undefined
                                      const effectiveCwd = activeCwd?.absolute ?? currentSession!.location.directory
                                      if (effectiveCwd !== target.cwd) return undefined
                                      const cwdRev = SessionCwd.revision(sessionID)
                                      yield* markDispatchingSteer(kv, unsentKey, steeredIDs, dispatchMeta)
                                      return { cwdRev }
                                    }),
                                  { behavior: "immediate" },
                                )
                                .pipe(Effect.catch(() => Effect.succeed(undefined)))
                              if (!committed) return "ineligible" as const
                              // Check in-process invalidations before submitting the frame after commit.
                              const outcome = yield* Effect.sync(() => {
                                if (SessionCwd.revision(sessionID) !== committed.cwdRev) return "ineligible" as const
                                if (acp.accountEpoch(backend.providerID) !== attemptAccount.accountEpoch)
                                  return "ineligible" as const
                                return dispatchSync()
                              })
                              if (outcome === "dispatched") return "dispatched" as const
                              yield* db
                                .transaction(() => restorePendingSteer(kv, unsentKey, steeredIDs), {
                                  behavior: "immediate",
                                })
                                .pipe(Effect.ignore)
                              return outcome
                            }),
                          )
                    const steer = !midTurnSteerEnabled
                      ? undefined
                      : (
                          getUsage: () => { readonly used: number; readonly size: number } | undefined,
                          canDispatch: () => boolean,
                          onDelivered?: (id: SessionMessage.ID) => void,
                        ) =>
                          Effect.gen(function* () {
                            if (lifecycle.isClosed() || !canDispatch()) return
                            const checked = yield* checkSteerEligible(getUsage)
                            if (!checked || !canDispatch()) return
                            // Commit KV unsent-steer ownership atomically inside each InboxDelivered
                            // SQLite transaction so SIGKILL or interrupt never leaves a gap.
                            const promotedIDs = yield* Effect.uninterruptible(
                              inbox.promoteIDs(
                                sessionID,
                                "steer",
                                (items) =>
                                  lifecycle.isClosed() ||
                                  !canDispatch() ||
                                  checked.overCeiling() ||
                                  !items.some((item) => item.type === "user"),
                                (item) =>
                                  appendUnsentInTx(item.id).pipe(
                                    Effect.tap(() => Effect.sync(() => onDelivered?.(item.id))),
                                  ),
                              ),
                            )
                            if (!promotedIDs || promotedIDs.length === 0) return
                            const delivered = yield* hydrateByIDs(promotedIDs)
                            return delivered.length > 0 ? delivered : undefined
                          }).pipe(Effect.catch(() => Effect.succeed(undefined)))
                    const revalidateSteer = !midTurnSteerEnabled
                      ? undefined
                      : (getUsage: () => { readonly used: number; readonly size: number } | undefined) =>
                          checkSteerEligible(getUsage).pipe(
                            Effect.map((checked) => checked !== undefined),
                            Effect.catch(() => Effect.succeed(false)),
                          )
                    const validateRetry = () =>
                      Effect.gen(function* () {
                        const checkSession = Effect.gen(function* () {
                          const currentSession = yield* store.get(sessionID)
                          if (!currentSession || currentSession.revert) return undefined
                          if (currentSession.agent !== selected.session.agent) return undefined
                          if (currentSession.location.directory !== selected.session.location.directory)
                            return undefined
                          const candidateModel = yield* effectiveModel(currentSession)
                          if (
                            !candidateModel ||
                            candidateModel.providerID !== model.providerID ||
                            candidateModel.id !== model.id ||
                            candidateModel.variant !== model.variant
                          )
                            return undefined
                          const currentAgent = yield* agents.resolve(currentSession.agent)
                          if (!currentAgent || currentAgent.id !== selected.agent.id) return undefined
                          if (currentAgent.system !== selected.agent.info.system) return undefined
                          const candidatePolicy = Permission.Policy.fromRules(
                            currentAgent.permissions,
                            currentSession.permissions ?? [],
                          )
                          if (!isDeepStrictEqual(candidatePolicy, toolPolicy)) return undefined
                          return candidateModel
                        })
                        const candidateModel = yield* checkSession
                        if (!candidateModel) return false
                        const currentModelInfo = yield* models.get(candidateModel.providerID, candidateModel.id)
                        const currentBackend = yield* backends.get(
                          candidateModel.providerID,
                          Option.some(flags),
                          currentModelInfo?.package,
                        )
                        if (!currentBackend || currentBackend.id !== backend.id) return false
                        const rechecked = yield* resolveAcp(
                          selected,
                          sessionID,
                          candidateModel,
                          currentBackend,
                          "primary",
                        )
                        if (
                          rechecked.unavailable ||
                          rechecked.modelID !== target.modelID ||
                          rechecked.model.providerID !== target.model.providerID ||
                          rechecked.model.id !== target.model.id ||
                          rechecked.model.variant !== target.model.variant ||
                          rechecked.cwd !== target.cwd
                        )
                          return false
                        // Recheck latest launcher profile identity and persisted session after async resolveAcp completes
                        // so hot-reloaded immutable descriptors (command/env changes) are never bypassed.
                        const latestModelInfo = yield* models.get(candidateModel.providerID, candidateModel.id)
                        const latestBackend = yield* backends.get(
                          candidateModel.providerID,
                          Option.some(flags),
                          latestModelInfo?.package,
                        )
                        if (!latestBackend || latestBackend.id !== backend.id) return false
                        if (attemptAccount.account?.key.startsWith("config:")) {
                          const latestAccount = yield* backends.account(latestBackend)
                          if (latestAccount?.unavailable || latestAccount?.key !== attemptAccount.account.key)
                            return false
                        }
                        return (yield* checkSession) !== undefined
                      })
                    return {
                      _tag: "Acp" as const,
                      activeCwd: target.active,
                      attemptAccount,
                      validateRetry,
                      input: {
                        sessionID,
                        agent: selected.agent.id,
                        model: target.model,
                        modelID: target.modelID,
                        account: target.account,
                        accountEpoch: target.accountEpoch,
                        verifyAccount: target.verifyAccount,
                        verifySession: validateRetry,
                        backend,
                        cwd: target.cwd,
                        onContextLimit: target.onContextLimit,
                        instructions: acpInstructions?.instructions,
                        agentInstructions: acpInstructions?.agentInstructions,
                        agentSystem: selected.agent.info.system,
                        toolPolicy,
                        steer,
                        revalidateSteer,
                        steerUsageAllowed,
                        steerConfigAllowed,
                        commitSteerDispatch,
                        withAccountLock: <A, E>(effect: Effect.Effect<A, E>) =>
                          backends.withAccountLock(backend.providerID, effect),
                        carriedUnsent: Boolean(carriedBatchIDs),
                        ...batch,
                        unavailable: target.unavailable,
                        interruption: input.interruption,
                        retryProviderFailure: (
                          attempt: number,
                          error: {
                            readonly type: string
                            readonly message: string
                          },
                        ) =>
                          hooks
                            .trigger("session", "retry", {
                              sessionID,
                              agent: selected.agent.id,
                              model: target.model,
                              error,
                              attempt,
                              decision: { retry: false },
                            })
                            .pipe(
                              Effect.map((event) =>
                                event.decision.retry ? { retry: true, delay: event.decision.delay } : { retry: false },
                              ),
                            ),
                      },
                    }
                  }
                  // Resolves the primary model first, so an unavailable model fails before any title request.
                  const loaded = yield* loadContext(selected)
                  if (promoted > 0 && !selected.session.parentID && SessionTitle.isUntitled(selected.session))
                    yield* FiberMap.run(titles, sessionID, title.generate(sessionID), {
                      onlyIfMissing: true,
                    })
                  if (promoted > 0) step = 1
                  if (carriedBatchIDs) {
                    const carried = yield* hydrateByIDs(carriedBatchIDs)
                    const carriedSet = new Set(carriedBatchIDs)
                    const base = loaded.messages.filter((message) => !carriedSet.has(message.id))
                    carriedInputIDs = undefined
                    return {
                      _tag: "Ready" as const,
                      context: { ...loaded, messages: [...base, ...carried] },
                      carriedBatchIDs,
                    }
                  }
                  return { _tag: "Ready" as const, context: loaded, carriedBatchIDs: undefined }
                }),
              )
              if (ready) return ready
            }
          }),
        ),
      )

      return yield* Effect.gen(function* () {
        while (true) {
          deferredCompaction = false
          const next = yield* advanceToStep()
          if (next._tag === "Acp") {
            hooked = false
            let attempt = next
            let retries = 0
            let retryStartSnapshot: Snapshot.ID | undefined
            let pendingRetry: RetryBoundary | undefined
            yield* Effect.uninterruptibleMask((restore) =>
              Effect.gen(function* () {
                while (true) {
                  const outcome = yield* restore(
                    acp
                      .run({
                        ...attempt.input,
                        retryAttempt: retries < 2 ? retries + 1 : undefined,
                        ...(pendingRetry
                          ? {
                              startSnapshot: retryStartSnapshot,
                              retryBoundary: pendingRetry,
                              onRetryTakeover: () => {
                                pendingRetry = undefined
                              },
                            }
                          : {}),
                      })
                      .pipe(Effect.provideService(Environment.CurrentWorkingDirectory, attempt.activeCwd)),
                  )
                  if (outcome?.unsentSteer?.length) carriedInputIDs = outcome.unsentSteer
                  if (outcome?.retry === undefined) break
                  retries++
                  retryStartSnapshot = outcome.startSnapshot
                  pendingRetry = outcome.retryBoundary
                  // A retry usually follows a plugin switching the active account. The failed peer is
                  // retired, so resolve again to dispatch the same input on whatever is active now.
                  if (outcome.retry > 0) yield* restore(Effect.sleep(Duration.millis(Math.min(outcome.retry, 900_000))))
                  if (!(yield* restore(attempt.validateRetry()))) {
                    yield* settleAssistant(
                      sessionID,
                      pendingRetry.assistantMessageID,
                      attempt.input.backend.id,
                      pendingRetry,
                      { type: "aborted", message: "Retry cancelled because session configuration changed" },
                    )
                    pendingRetry = undefined
                    break
                  }
                  const accountEpoch = acp.accountEpoch(attempt.input.backend.providerID)
                  const account = yield* restore(backends.account(attempt.input.backend))
                  const nextAccount = account?.unavailable ? undefined : account
                  attempt.attemptAccount.account = nextAccount
                  attempt.attemptAccount.accountEpoch = accountEpoch
                  attempt = {
                    ...attempt,
                    input: {
                      ...attempt.input,
                      account: nextAccount,
                      accountEpoch,
                      verifyAccount: !account?.unavailable
                        ? makeVerifyAccount(attempt.input.backend, nextAccount)
                        : undefined,
                      unavailable: account?.unavailable
                        ? `Selected ${attempt.input.backend.name} account is unavailable`
                        : undefined,
                    },
                  }
                }
              }),
            ).pipe(
              Effect.onInterrupt(() =>
                !pendingRetry || input.interruption?.() === "shutdown"
                  ? Effect.void
                  : settleAssistant(sessionID, pendingRetry.assistantMessageID, attempt.input.backend.id, pendingRetry),
              ),
            )
            at = { _tag: "BetweenTurns" }
            entering = false
            continue
          }
          if (next._tag !== "Ready") return next
          hooked = false
          if (next.carriedBatchIDs?.length)
            yield* Effect.uninterruptible(clearPendingSteer(kv, unsentKey, next.carriedBatchIDs))
          const continuing = yield* runStep(next.context, step, input.interruption, input.stopReason)
          step++
          at = continuing ? { _tag: "Continue", step } : { _tag: "BetweenTurns" }
          entering = false
        }
      }).pipe(
        Effect.onError((cause) =>
          deferredCompaction && !Cause.hasInterruptsOnly(cause) && input.wakeControl ? input.wakeControl : Effect.void,
        ),
      )
    })

    const effectiveModel = Effect.fnUntraced(function* (session: SessionSchema.Info) {
      if (session.model) return session.model
      const picked = yield* runnerModel.select(session, models.available).pipe(Effect.orElseSucceed(() => undefined))
      if (!picked) return undefined
      return Model.Ref.make({
        providerID: picked.info.providerID,
        id: picked.info.id,
        ...(picked.variant === undefined ? {} : { variant: picked.variant }),
      })
    })

    const acpBackend = Effect.fnUntraced(function* (model: Model.Ref | undefined) {
      if (!model) return
      const info = yield* models.get(model.providerID, model.id)
      return yield* backends.get(model.providerID, Option.some(flags), info?.package)
    })

    const checkExternalRoute = Effect.fnUntraced(function* (
      session: SessionSchema.Info,
      model: Model.Ref | undefined,
      backend: AcpBackend.Descriptor | undefined,
    ) {
      const metadataRaw = session.metadata?.acpExternal
      const bindingRaw = yield* kv.get(externalBindingKey(session.id))
      if (metadataRaw === undefined && bindingRaw === undefined) {
        return { isExternal: false as const, error: undefined }
      }
      const binding = Schema.decodeUnknownOption(ExternalBinding)(bindingRaw)
      if (Option.isNone(binding)) {
        return {
          isExternal: true as const,
          error: "External ACP session binding is missing or corrupted; refusing to fall back to an ordinary session",
        }
      }
      if (metadataRaw !== undefined) {
        const metadata = Schema.decodeUnknownOption(ExternalMetadata)(metadataRaw)
        if (
          Option.isNone(metadata) ||
          metadata.value.backendID !== binding.value.backendID ||
          metadata.value.sessionId !== binding.value.sessionId ||
          (metadata.value.workspaceID ?? undefined) !== (binding.value.workspaceID ?? undefined)
        ) {
          return {
            isExternal: true as const,
            error: "External ACP session metadata disagrees with persisted binding; refusing to continue",
          }
        }
      }
      if ((binding.value.workspaceID ?? undefined) !== (session.location.workspaceID ?? undefined)) {
        return {
          isExternal: true as const,
          error: `External ACP session ${binding.value.sessionId} is bound to a different workspace`,
        }
      }
      const targetOwner = yield* kv.get(
        externalTargetKey(
          binding.value.backendID,
          canonicalPath(binding.value.cwd),
          binding.value.sessionId,
          binding.value.accountKey,
          binding.value.workspaceID,
        ),
      )
      if (targetOwner !== session.id) {
        return {
          isExternal: true as const,
          error: `External ACP session ${binding.value.sessionId} is no longer owned by this OpenCode session`,
        }
      }
      const boundBackend = yield* backends.getById(binding.value.backendID, Option.some(flags))
      if (!boundBackend) {
        return {
          isExternal: true as const,
          error: `ACP backend ${binding.value.backendID} is unavailable for external session ${binding.value.sessionId}`,
        }
      }
      if (
        !model ||
        !backend ||
        backend.id !== binding.value.backendID ||
        model.providerID !== binding.value.providerID
      ) {
        const selectedDesc = model ? `${model.providerID}/${model.id}` : "no model"
        return {
          isExternal: true as const,
          error: `External ${boundBackend.name} session ${binding.value.sessionId} cannot run on ${selectedDesc}; switch back to an ACP model for ${binding.value.providerID}`,
        }
      }
      return { isExternal: true as const, error: undefined }
    })

    const makeVerifyAccount =
      (activeBackend: AcpBackend.Descriptor, expectedAccount: AcpBackend.Account | undefined) => () =>
        Effect.gen(function* () {
          // Re-resolve the live backend descriptor so configured providers.<id>.acp command/env
          // hot-reloads produce a new config:<hash> profile key and reject stale peers.
          const latestBackend = yield* backends.get(activeBackend.providerID, Option.some(flags))
          if (!latestBackend || latestBackend.id !== activeBackend.id) {
            return yield* Effect.fail(new Error(`ACP backend ${activeBackend.name} configuration changed`))
          }
          const current = yield* backends.account(latestBackend)
          if (current?.unavailable) {
            return yield* Effect.fail(new Error(`Selected ${latestBackend.name} account is unavailable`))
          }
          if (current?.key !== expectedAccount?.key) {
            const detail = expectedAccount?.key.startsWith("config:")
              ? `Configured ${latestBackend.name} launcher changed`
              : `Active ${latestBackend.name} account changed`
            return yield* Effect.fail(new Error(detail))
          }
        })

    const resolveAcp = Effect.fnUntraced(function* (
      selected: Effect.Success<ReturnType<typeof context.select>>,
      sessionID: SessionSchema.ID,
      model: Model.Ref,
      backend: AcpBackend.Descriptor,
      kind: "primary" | "compaction",
    ) {
      const resolved = (yield* hooks.trigger("session", "experimental.model.resolve", {
        sessionID,
        agent: selected.agent.id,
        kind,
        model,
      })).model
      const active = yield* cwd.current(sessionID)
      const enabled =
        environment.local &&
        (!active || active.environment.local) &&
        (!backend.flag || (yield* flags.enabled(backend.flag)))
      const sameProvider = resolved.providerID === model.providerID
      const available = enabled && sameProvider ? (yield* models.available()).filter((info) => !info.package) : []
      const target =
        enabled && sameProvider
          ? resolved.id === model.id
            ? backend.resolve(available, resolved, selected.session.location.directory)
            : backend.resolve(available, model, selected.session.location.directory)
              ? backend.resolve(
                  (yield* models.all()).filter((info) => !info.package),
                  resolved,
                  selected.session.location.directory,
                )
              : undefined
          : undefined
      const accountEpoch = acp.accountEpoch(backend.providerID)
      const account = target ? yield* backends.account(backend) : undefined
      const accountUnavailable = account?.unavailable ? `Selected ${backend.name} account is unavailable` : undefined
      return {
        ...target,
        account: account?.unavailable ? undefined : account,
        accountEpoch,
        verifyAccount: target && !account?.unavailable ? makeVerifyAccount(backend, account) : undefined,
        model: resolved,
        active,
        cwd: active?.absolute ?? selected.session.location.directory,
        unavailable: !target
          ? enabled
            ? (backend.unavailable?.(resolved) ?? `Model ${resolved.id} is unavailable for ${backend.name}`)
            : "ACP is only available for enabled, local Sessions"
          : accountUnavailable,
      }
    })

    const loadAcpInstructions = Effect.fnUntraced(function* (
      selected: Effect.Success<ReturnType<typeof context.select>>,
      sessionID: SessionSchema.ID,
    ) {
      const portable = selected.instructions.filter((source) => isAcpInstructionKey(source.key))
      const rendered = yield* InstructionState.renderCurrent(db, sessionID, portable)
      // The active agent is sent on every turn, so it is kept apart from the project and skill preamble.
      const agent = Instructions.join(rendered.filter((part) => part.key === AGENT_INSTRUCTION_KEY))
      const project = Instructions.join(rendered.filter((part) => part.key !== AGENT_INSTRUCTION_KEY))
      const policy = Permission.Policy.fromRules(selected.agent.info.permissions, selected.session.permissions ?? [])
      const catalog = renderAcpSkills(Skill.available(yield* skills.list(), policy))
      const combined = [project, catalog].filter((part): part is string => Boolean(part && part.trim())).join("\n\n")
      return {
        instructions: combined || undefined,
        agentInstructions: agent.trim() || undefined,
      }
    })

    // Hook output is context, not input: written straight to history, so it never wakes the session or counts as a prompt.
    const recordStep = Effect.fn("SessionRunner.recordStep")(function* (sessionID: SessionSchema.ID, first: boolean) {
      const event = yield* hooks.trigger("session", "experimental.step", { sessionID, first, messages: [] })
      yield* Effect.forEach(event.messages, (item) =>
        bus.publish(SessionEvent.Synthetic, {
          sessionID,
          text: item.text,
          description: item.description,
          metadata: item.metadata,
        }),
      )
      return event.messages.length > 0
    })

    const prepareContext = Effect.fn("SessionRunner.prepareContext")(function* (sessionID: SessionSchema.ID) {
      // Plugins can reload mid-turn; each step and retry must read the settled agents, models and skills.
      yield* plugins.awaitActivation
      const selected = yield* context.select(sessionID)
      // A blocked initial instruction baseline must leave admitted input pending.
      yield* InstructionState.prepare(db, bus, selected.instructions, sessionID)
      return selected
    })

    const loadContext = Effect.fn("SessionRunner.loadContext")(function* (selected: SessionContext.Selection) {
      const loaded = yield* context.load(selected)
      if (selected.replModeKey !== undefined && CodeModeRepl.needsEmptyNotice(loaded.messages)) {
        if (yield* repl.isEmpty(db, selected.session.id, selected.replModeKey)) {
          yield* bus.publish(SessionEvent.Synthetic, {
            sessionID: selected.session.id,
            text: CodeModeRepl.EMPTY_NOTICE,
            description: "Code Mode REPL reset",
            metadata: { notice: CodeModeRepl.NOTICE_KIND },
          })
          return yield* context.load(selected)
        }
      }
      return loaded
    })

    /** Owns logical Step policy; each attempt owns its streaming, tools, and durable settlement. */
    const runStep = Effect.fn("SessionRunner.runStep")(function* (
      first: SessionContext.Loaded,
      step: number,
      interruption: DrainInput["interruption"],
      stopReason: DrainInput["stopReason"],
    ) {
      const sessionID = first.session.id
      let assistantMessageID = SessionMessage.ID.create()
      const retry = yield* SessionRunnerRetry.make(bus, sessionID)
      let initial: SessionContext.Loaded | undefined = first
      let recoverOverflow = true
      let mediaRecoveries = MAX_MEDIA_RECOVERIES
      let recoverSignature = true
      let recoverContinuation = true
      let retryAttempt: number | undefined
      let compactedSinceStep = false
      while (true) {
        // Reuse boundary preparation once; retries refresh context without delivering more input.
        const checked =
          initial ??
          (yield* prepareContext(sessionID).pipe(
            Effect.flatMap(retryAttempt === undefined ? loadContext : context.load),
          ))
        initial = undefined
        const checkedEstimate = SessionCompaction.estimatePrompt(checked)
        const compacted = yield* compaction.compact({ reason: "auto", context: checked, estimate: checkedEstimate })
        if (compacted.status === "failed") return yield* new StepFailedError({ error: compacted.error })
        if (compacted.status === "completed") {
          mediaLimits.clearSession(sessionID)
          assistantMessageID = SessionMessage.ID.create()
          compactedSinceStep = true
          continue
        }
        // Only once the check has passed, so what the hook records can't start another compaction.
        const loaded =
          compactedSinceStep && (yield* recordStep(sessionID, false))
            ? yield* prepareContext(sessionID).pipe(Effect.flatMap(context.load))
            : checked
        compactedSinceStep = false
        const estimate = loaded === checked ? checkedEstimate : SessionCompaction.estimatePrompt(loaded)
        yield* compaction.precompute(Effect.succeed(loaded), estimate)
        const stepLimitReached = loaded.agent.info.steps !== undefined && step >= loaded.agent.info.steps
        const endsTurnTool =
          (yield* flags.enabled("codemode_agents")) &&
          CodeModeAgents.sessionMarker(loaded.session.id, loaded.session.metadata)?.structured === true
            ? CodeModeAgents.OUTPUT_TOOL
            : undefined
        const transcript = SessionModelRequest.baseTranscript({
          agent: loaded.agent.info,
          model: loaded.model,
          tools: loaded.tools,
          initial: loaded.initial,
          messages: loaded.messages,
          attachmentPaths: loaded.attachmentPaths,
        })
        const prepared = yield* context.request
          .primary({
            session: loaded.session,
            agent: loaded.agent.id,
            model: loaded.model,
            tools: loaded.tools,
            system: transcript.system,
            messages: stepLimitReached
              ? [
                  ...transcript.messages,
                  Message.assistant(
                    endsTurnTool === undefined
                      ? MAX_STEPS_PROMPT
                      : `This is your last step: only ${endsTurnTool} will run. Call ${endsTurnTool} now with your result.`,
                  ),
                ]
              : transcript.messages,
            webSocket: "session",
            inputTokens: estimate,
          })
          .pipe(
            // The hook event holds every message from before images are bounded, screenshots included, and is a separate
            // copy once a plugin hook has rewritten it. The step and its tool callbacks live as long as the slowest tool,
            // so they keep only what they use.
            Effect.map((prepared) => ({
              request: prepared.request,
              options: prepared.options,
              context: prepared.context,
              retry: prepared.retry,
              executeTool: prepared.executeTool,
            })),
          )
        const activeCwd = yield* cwd.current(sessionID)
        const outcome = yield* steps
          .attempt({
            isLocationClosed: lifecycle.isClosed,
            interruption,
            stopReason,
            // Flag off sees exactly the daemon ticket, as on dev.
            handoffPrepared: () => pty.handoffPrepared() || (flags.current().full_codemode.enabled && handoff.active()),
            sessionID,
            assistantMessageID,
            agent: loaded.agent.id,
            model: loaded.model,
            prepared: {
              ...prepared,
              // A tool call can arrive during a reload; its permission check reads the session's agent.
              executeTool: (call) => plugins.awaitActivation.pipe(Effect.andThen(prepared.executeTool(call))),
            },
            ...(endsTurnTool === undefined ? {} : { endsTurnTool }),
            ...(stepLimitReached ? { lastStep: true } : {}),
            retryAttempt,
            retry: (cause, error, proposed) =>
              retry.decide({
                cause,
                error,
                agent: loaded.agent.id,
                model: loaded.model.ref,
                hook: prepared.retry,
                retry: proposed,
              }),
            recoverContinuation,
            recoverOverflow: Effect.suspend(() =>
              recoverOverflow
                ? compaction
                    .compact({ reason: "overflow", context: loaded, estimate })
                    .pipe(Effect.map((result) => result.status === "completed"))
                : Effect.succeed(false),
            ),
            recoverMedia: (failure, request) =>
              Effect.sync(() => {
                if (mediaRecoveries <= 0) return false
                const media = SessionModelRequest.measureMedia(request.messages)
                if (failure.reason._tag === "MediaLimit") {
                  const detail = [failure.message, failure.reason.body]
                    .filter((v): v is string => Boolean(v))
                    .join("\n")
                  return mediaLimits.recordCountFailure(sessionID, loaded.model, detail, media.counts)
                }
                return mediaLimits.recordPayloadFailure(sessionID, loaded.model, media.bytes)
              }),
            recoverSignature: Effect.sync(() => {
              if (!recoverSignature) return false
              signatures.reject(loaded.model)
              return true
            }),
          })
          .pipe(Effect.provideService(Environment.CurrentWorkingDirectory, activeCwd))
        retryAttempt = undefined
        const completed = yield* SessionStep.Outcome.$match(outcome, {
          Completed: Effect.fnUntraced(function* (outcome) {
            // The Session is about to go idle, which leaves the background summary time to finish.
            if (!outcome.needsContinuation)
              yield* compaction.precompute(
                store.context(sessionID).pipe(Effect.map((messages) => ({ ...loaded, messages }))),
              )
            return outcome.needsContinuation
          }),
          Retry: Effect.fnUntraced(function* (outcome) {
            retryAttempt = outcome.decision.attempt
            yield* retry
              .wait({
                decision: outcome.decision,
                error: outcome.error,
                assistantMessageID,
              })
              .pipe(
                Effect.onInterrupt(() =>
                  outcome.freshAssistant || interruption?.() === "shutdown"
                    ? Effect.void
                    : settleAssistant(sessionID, assistantMessageID),
                ),
              )
            if (outcome.freshAssistant) assistantMessageID = SessionMessage.ID.create()
          }),
          OutputLimit: Effect.fn("SessionRunner.continueOutputLimit")(function* (outcome) {
            // The current response is included. User input or any other finish breaks the streak.
            const recent = yield* db
              .select({
                type: SessionMessageTable.type,
                finish: sql<string | null>`json_extract(${SessionMessageTable.data}, '$.finish')`,
              })
              .from(SessionMessageTable)
              .where(
                and(
                  eq(SessionMessageTable.session_id, sessionID),
                  inArray(SessionMessageTable.type, ["user", "assistant"]),
                ),
              )
              .orderBy(desc(SessionMessageTable.seq))
              .limit(3)
              .all()
              .pipe(Effect.orDie)
            const exhausted =
              recent.length === 3 && recent.every((row) => row.type === "assistant" && row.finish === "length")
            if (exhausted)
              return yield* new StepFailedError({
                error: {
                  type: "output-limit",
                  message: "Response still truncated after two output token limit continuations",
                },
              })
            if (outcome.needsContinuation) return true
            yield* bus.publish(SessionEvent.Synthetic, { sessionID, text: CONTINUE_AFTER_OUTPUT_LIMIT })
            assistantMessageID = SessionMessage.ID.create()
          }),
          EmptyResponse: Effect.fn("SessionRunner.continueEmptyResponse")(function* () {
            // The current response is included. User input or any step with visible output breaks the streak.
            const recent = (yield* store.context(sessionID))
              .filter((message) => message.type === "user" || message.type === "assistant")
              .slice(-3)
            const exhausted =
              recent.length === 3 &&
              recent.every(
                (message) =>
                  message.type === "assistant" && message.finish === "stop" && !hasVisibleAssistantOutput(message),
              )
            if (exhausted)
              return yield* new StepFailedError({
                error: {
                  type: "empty-response",
                  message: "Response remained empty after two continuations",
                },
              })
            yield* bus.publish(SessionEvent.Synthetic, { sessionID, text: CONTINUE_AFTER_EMPTY_RESPONSE })
            assistantMessageID = SessionMessage.ID.create()
          }),
          Compacted: Effect.fnUntraced(function* () {
            recoverOverflow = false
            mediaLimits.clearSession(sessionID)
            assistantMessageID = SessionMessage.ID.create()
            compactedSinceStep = true
          }),
          TrimMedia: Effect.fnUntraced(function* () {
            mediaRecoveries--
          }),
          RequireSignature: Effect.fnUntraced(function* () {
            recoverSignature = false
          }),
          RecoverFull: Effect.fnUntraced(function* () {
            recoverContinuation = false
          }),
        })
        if (completed !== undefined) return completed
      }
    })

    const settleStaleCompactions = Effect.fn("SessionRunner.settleStaleCompactions")(function* (
      sessionID: SessionSchema.ID,
    ) {
      // A process death skips compaction finalizers. Include orphans behind a
      // completed checkpoint, and settle newest first to match event projection.
      const rows = yield* db
        .select()
        .from(SessionMessageTable)
        .where(
          and(
            eq(SessionMessageTable.session_id, sessionID),
            eq(SessionMessageTable.type, "compaction"),
            sql`json_extract(${SessionMessageTable.data}, '$.status') = 'running'`,
          ),
        )
        .orderBy(desc(SessionMessageTable.seq))
        .all()
        .pipe(Effect.orDie)
      for (const row of rows) {
        const message = yield* SessionHistory.decodeMessageRow(row)
        if (message.type !== "compaction") continue
        yield* bus.publish(SessionEvent.Compaction.Failed, {
          sessionID,
          reason: message.reason,
          inputID: message.id,
          error: { type: "compaction.interrupted", message: "Compaction was interrupted" },
        })
      }
    })

    const settleStaleToolCalls = Effect.fn("SessionRunner.settleStaleToolCalls")(function* (
      sessionID: SessionSchema.ID,
    ) {
      const messages = yield* SessionHistory.incompleteAssistants(db, sessionID)
      if (messages.length === 0) return
      const retryBoundary = Schema.decodeUnknownOption(RetryBoundary)(yield* kv.get(retryBoundaryKey(sessionID)))
      for (const message of messages) {
        if (message.type !== "assistant") continue
        for (const tool of message.content) {
          if (tool.type !== "tool" || (tool.state.status !== "streaming" && tool.state.status !== "running")) continue
          const metadata = tool.state.status === "running" ? tool.state.metadata : undefined
          const childID =
            tool.name === "subagent" && typeof metadata?.sessionID === "string" ? metadata.sessionID : undefined
          yield* bus.publish(SessionEvent.Tool.Failed, {
            sessionID,
            assistantMessageID: message.id,
            id: tool.id,
            error: {
              type: "aborted",
              message: `Tool execution interrupted: ${tool.name}${childID ? ` (sessionID: ${childID})` : ""}`,
            },
            ...(metadata && Object.keys(metadata).length > 0 ? { metadata } : {}),
            executed: tool.executed === true,
          })
        }
        const boundary =
          Option.isSome(retryBoundary) && retryBoundary.value.assistantMessageID === message.id
            ? retryBoundary.value
            : undefined
        yield* settleAssistant(sessionID, message.id, backendOf(message), boundary)
      }
    })

    return Service.of({
      drain: (input) =>
        drain(input).pipe(
          Effect.onExit((exit) =>
            Exit.isSuccess(exit) && exit.value._tag !== "Complete"
              ? Effect.void
              : retireIdleSubagentAcp(input.sessionID, { ignoreSelfActive: true }),
          ),
          Effect.annotateSpans("session.id", input.sessionID),
        ),
    })
  }),
)

export const node = makeLocationNode({
  service: Service,
  layer,
  deps: [
    Bus.node,
    KV.node,
    Model.node,
    AcpBackend.node,
    Skill.node,
    Permission.node,
    Environment.node,
    FileAccess.node,
    ShellSelect.node,
    Agent.node,
    Flag.node,
    LocationLifecycle.node,
    Location.node,
    Environments.node,
    aiClient,
    SessionContext.node,
    SessionRunnerModel.node,
    SessionModelTransport.node,
    SessionStore.node,
    SessionInbox.node,
    SessionCompaction.node,
    Plugin.node,
    PluginHooks.node,
    Job.node,
    SessionTitle.node,
    MediaLimit.node,
    ThinkingSignature.node,
    Snapshot.node,
    PersistentPty.node,
    ServerHandoff.node,
    CodeModeRepl.node,
    ToolOutput.node,
    McpInstructions.node,
    Database.node,
  ],
})
