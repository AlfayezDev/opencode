export * as SessionRevert from "./revert.js"

import { and, asc, eq, gt, inArray, lte } from "drizzle-orm"
import { Effect, Schema } from "effect"
import { Database } from "../database/database.js"
import { Bus } from "../bus.js"
import { Instance } from "../instance/service.js"
import { RelativePath } from "../schema.js"
import { Snapshot } from "../snapshot.js"
import { SessionEvent } from "./event.js"
import { MessageNotFoundError } from "./error.js"
import { SessionMessage } from "./message.js"
import { SessionSchema } from "./schema.js"
import { SessionHistory } from "./history.js"
import { AcpFileRanges, backendOf } from "./acp/mapping.js"
import { SessionMessageTable } from "./sql.js"

interface BoundaryInput {
  readonly sessionID: SessionSchema.ID
  readonly messageID: SessionMessage.ID
  readonly files?: boolean
}

const AcpFileBoundary = Schema.Struct({
  ambiguous: Schema.Literal(true),
  runStartMessageID: Schema.optional(Schema.String),
  unattributedSteers: Schema.optional(Schema.Array(Schema.String)),
})
const decodeFileBoundary = Schema.decodeUnknownOption(AcpFileBoundary)

export const stage = Effect.fn("SessionRevert.stage")(function* (input: {
  session: SessionSchema.Info
  messageID: SessionMessage.ID
  files?: boolean
  /** Runs after validating `messageID` and before capturing or restoring files. */
  beforeRestore?: Effect.Effect<void>
}) {
  const instances = yield* Instance.Service
  const database = yield* Database.Service
  const bus = yield* Bus.Service

  return yield* Effect.gen(function* () {
    const revertFiles = input.files !== false
    const snapshot = yield* Snapshot.Service
    const next = yield* plan(database.db, snapshot, {
      sessionID: input.session.id,
      messageID: input.messageID,
      files: revertFiles,
    })
    if (input.beforeRestore !== undefined) yield* input.beforeRestore
    const original = revertFiles
      ? (input.session.revert?.snapshot ?? (yield* snapshot.capture()))
      : input.session.revert?.snapshot
    const restore = new Map<RelativePath, Snapshot.ID>()
    if (original) {
      for (const file of input.session.revert?.files ?? []) restore.set(RelativePath.make(file.file), original)
    }
    if (revertFiles) for (const [file, tree] of next) restore.set(file, tree)
    if (restore.size) yield* snapshot.restore({ files: restore })
    const files =
      revertFiles && original
        ? yield* snapshot.diff({
            from: original,
            to: (yield* snapshot.capture()) ?? original,
            paths: Array.from(next.keys()),
          })
        : []
    const revert = {
      messageID: input.messageID,
      snapshot: revertFiles ? original : undefined,
      files,
    } satisfies SessionSchema.Info["revert"]
    yield* bus.publish(SessionEvent.RevertEvent.Staged, {
      sessionID: input.session.id,
      revert,
    })
    return revert
  }).pipe(instances.provide(input.session))
})

export const clear = Effect.fn("SessionRevert.clear")(function* (session: SessionSchema.Info) {
  const instances = yield* Instance.Service
  const bus = yield* Bus.Service
  yield* Effect.gen(function* () {
    const snapshot = yield* Snapshot.Service
    if (!session.revert) return
    const original = session.revert.snapshot
    if (original)
      yield* snapshot.restore({
        files: new Map((session.revert.files ?? []).map((file) => [RelativePath.make(file.file), original])),
      })
    yield* bus.publish(SessionEvent.RevertEvent.Cleared, {
      sessionID: session.id,
    })
  }).pipe(instances.provide(session))
})

export const commit = Effect.fn("SessionRevert.commit")(function* (bus: Bus.Interface, session: SessionSchema.Info) {
  if (!session.revert) return
  yield* bus.publish(SessionEvent.RevertEvent.Committed, {
    sessionID: session.id,
    to: session.revert.messageID,
  })
})

const plan = Effect.fn("SessionRevert.plan")(function* (
  db: Database.Interface["db"],
  snapshot: Snapshot.Interface,
  input: BoundaryInput,
) {
  const boundary = yield* db
    .select({ seq: SessionMessageTable.seq })
    .from(SessionMessageTable)
    .where(and(eq(SessionMessageTable.session_id, input.sessionID), eq(SessionMessageTable.id, input.messageID)))
    .get()
    .pipe(Effect.orDie)
  if (!boundary) return yield* new MessageNotFoundError(input)
  if (input.files === false) return new Map<RelativePath, Snapshot.ID>()
  const rows = yield* db
    .select()
    .from(SessionMessageTable)
    .where(
      and(
        eq(SessionMessageTable.session_id, input.sessionID),
        eq(SessionMessageTable.type, "assistant"),
        gt(SessionMessageTable.seq, boundary.seq),
      ),
    )
    .orderBy(asc(SessionMessageTable.seq))
    .all()
    .pipe(Effect.orDie)
  const assistants = rows
    .map((row) => SessionHistory.decodeMessageRowSync(row))
    .filter((message): message is SessionMessage.Assistant => message.type === "assistant")
  const files = new Map<RelativePath, Snapshot.ID>()
  const overlappingRunStarts = new Set<string>()
  for (const message of assistants) {
    {
      for (const raw of [message.native?.acpFileBoundary, message.metadata?.acpFileBoundary]) {
        const marker = decodeFileBoundary(raw)
        if (marker._tag === "Some" && marker.value.runStartMessageID) {
          overlappingRunStarts.add(marker.value.runStartMessageID)
        }
      }
    }
    const decodedRanges = [message.native?.acpFileRanges, message.metadata?.acpFileRanges]
      .map((raw) => Schema.decodeUnknownOption(AcpFileRanges)(raw))
      .find((value) => value._tag === "Some")
    const nativeStart =
      typeof message.native?.acpStartSnapshot === "string"
        ? Snapshot.ID.make(message.native.acpStartSnapshot)
        : undefined
    const retryRecoveryUnverified =
      message.native?.acpRetryRecoveryUnverified === true || message.metadata?.acpRetryRecoveryUnverified === true
    if (retryRecoveryUnverified) {
      return yield* new Snapshot.Error({
        operation: "restore",
        message:
          "Cannot restore files because a written ACP retry was interrupted before its file boundary was recorded; pass files: false",
      })
    }
    const messageStart = nativeStart ?? message.snapshot?.start
    const priorRangesComplete =
      decodedRanges?._tag === "Some" &&
      decodedRanges.value.length > 0 &&
      decodedRanges.value.every((range) => range.start !== undefined && range.snapshot !== undefined)
    const staleMetadataStartCovered =
      message.native?.acpStartSnapshotUnverified !== true &&
      priorRangesComplete &&
      messageStart !== undefined &&
      message.snapshot?.end !== undefined
    const startUnverified =
      nativeStart === undefined &&
      (message.native?.acpStartSnapshotUnverified === true ||
        (message.metadata?.acpStartSnapshotUnverified === true && !staleMetadataStartCovered))
    if (startUnverified) {
      return yield* new Snapshot.Error({
        operation: "restore",
        message:
          "Cannot restore files because a retried ACP attempt could not capture its starting snapshot; pass files: false",
      })
    }
    if (!messageStart) {
      if (decodedRanges?._tag === "Some" && decodedRanges.value.length > 0)
        return yield* new Snapshot.Error({
          operation: "restore",
          message: "Cannot restore files across an incomplete retried ACP turn; pass files: false",
        })
      continue
    }
    // Only ACP turns require strict [start, end] file boundary enforcement; preserve non-ACP revert behavior.
    const isAcpAssistant =
      backendOf(message) !== undefined ||
      message.native?.acpFileBoundary !== undefined ||
      message.metadata?.acpFileBoundary !== undefined
    if (!isAcpAssistant) {
      if (message.snapshot?.files !== undefined)
        for (const file of message.snapshot.files) if (!files.has(file)) files.set(file, messageStart)
      continue
    }
    const ranges = [
      ...(decodedRanges?._tag === "Some" ? decodedRanges.value : []),
      { start: messageStart, snapshot: message.snapshot?.end, files: message.snapshot?.files },
    ]
    for (const range of ranges) {
      if (range.files !== undefined && range.snapshot === undefined) {
        if (range.start === undefined) {
          return yield* new Snapshot.Error({
            operation: "restore",
            message:
              "Cannot restore files across an interrupted or incomplete turn whose file boundary was not recorded; pass files: false",
          })
        }
        for (const file of range.files) if (!files.has(file)) files.set(file, range.start)
        continue
      }
      // Every attempt owns only its own [dispatch start, terminal end] tree. A retry's fresh dispatch
      // start keeps manual edits made during backoff outside both attempts' owned paths.
      if (range.start === undefined || range.snapshot === undefined) {
        return yield* new Snapshot.Error({
          operation: "restore",
          message:
            "Cannot restore files across an interrupted or incomplete turn whose file boundary was not recorded; pass files: false",
        })
      }
      if (range.snapshot === range.start) continue
      const bounded = yield* snapshot.files({ from: range.start, to: range.snapshot })
      for (const file of bounded) if (!files.has(file)) files.set(file, range.start)
    }
    const ownedRanges = ranges.filter(
      (range): range is { readonly start: Snapshot.ID; readonly snapshot: Snapshot.ID } =>
        range.start !== undefined && range.snapshot !== undefined,
    )
    for (let index = 1; index < ownedRanges.length; index++) {
      const previous = ownedRanges[index - 1]!
      const next = ownedRanges[index]!
      if (previous.snapshot === next.start) continue
      // Changes between attempts belong to the user during backoff/setup. If one touches a path
      // either attempt owns, restoring that path would overwrite the user's edit: decline first.
      const intervening = yield* snapshot.files({ from: previous.snapshot, to: next.start })
      if (intervening.some((file) => files.has(file))) {
        return yield* new Snapshot.Error({
          operation: "restore",
          message:
            "Cannot restore files because a retried ACP attempt overlaps manual edits made between attempts; pass files: false",
        })
      }
    }
    const settledUnverified =
      message.native?.acpSettledSnapshotUnverified === true || message.metadata?.acpSettledSnapshotUnverified === true
    if (settledUnverified && files.size > 0) {
      return yield* new Snapshot.Error({
        operation: "restore",
        message:
          "Cannot restore files because the working tree could not be verified after a cancelled ACP retry; pass files: false",
      })
    }
    const settledSnapshot = Schema.decodeUnknownOption(Snapshot.ID)(
      message.native?.acpSettledSnapshot ?? message.metadata?.acpSettledSnapshot,
    )
    const lastOwned = ownedRanges[ownedRanges.length - 1]
    if (settledSnapshot._tag === "Some" && lastOwned && lastOwned.snapshot !== settledSnapshot.value) {
      const intervening = yield* snapshot.files({ from: lastOwned.snapshot, to: settledSnapshot.value })
      if (intervening.some((file) => files.has(file))) {
        return yield* new Snapshot.Error({
          operation: "restore",
          message:
            "Cannot restore files because manual edits after a retried ACP attempt overlap paths owned by that attempt; pass files: false",
        })
      }
    }
  }
  {
    if (overlappingRunStarts.size > 0) {
      const starts = yield* db
        .select({ seq: SessionMessageTable.seq })
        .from(SessionMessageTable)
        .where(
          and(
            eq(SessionMessageTable.session_id, input.sessionID),
            inArray(SessionMessageTable.id, Array.from(overlappingRunStarts) as SessionMessage.ID[]),
          ),
        )
        .all()
        .pipe(Effect.orDie)
      if (starts.some((row) => row.seq <= boundary.seq)) {
        return yield* new Snapshot.Error({
          operation: "restore",
          message:
            "Cannot restore files at this mid-turn steer boundary because filesystem writes overlapped with the active ACP turn; revert to an earlier turn or pass files: false",
        })
      }
    }
    const priorAssistants = yield* db
      .select()
      .from(SessionMessageTable)
      .where(
        and(
          eq(SessionMessageTable.session_id, input.sessionID),
          eq(SessionMessageTable.type, "assistant"),
          lte(SessionMessageTable.seq, boundary.seq),
        ),
      )
      .all()
      .pipe(Effect.orDie)
    const unattributed = new Set<string>()
    for (const row of priorAssistants) {
      const message = SessionHistory.decodeMessageRowSync(row)
      if (message.type !== "assistant") continue
      for (const raw of [message.native?.acpFileBoundary, message.metadata?.acpFileBoundary]) {
        const marker = decodeFileBoundary(raw)
        if (marker._tag === "Some" && marker.value.unattributedSteers) {
          for (const id of marker.value.unattributedSteers) unattributed.add(id)
        }
      }
    }
    if (unattributed.size > 0) {
      const matched = yield* db
        .select({ seq: SessionMessageTable.seq })
        .from(SessionMessageTable)
        .where(
          and(
            eq(SessionMessageTable.session_id, input.sessionID),
            inArray(SessionMessageTable.id, Array.from(unattributed) as SessionMessage.ID[]),
          ),
        )
        .all()
        .pipe(Effect.orDie)
      if (matched.some((row) => row.seq >= boundary.seq)) {
        return yield* new Snapshot.Error({
          operation: "restore",
          message:
            "Cannot restore files at this mid-turn steer boundary because the steered ACP turn did not establish a separable file boundary; revert to an earlier turn or pass files: false",
        })
      }
    }
  }
  return files
})
