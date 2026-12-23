export * as SessionAcpExternal from "./external.js"

import { Model as ModelSchema } from "@opencode/schema/model"
import { statSync } from "node:fs"
import { Provider } from "@opencode/schema/provider"
import { and, eq } from "drizzle-orm"
import { Effect, Option, Schema, Semaphore } from "effect"
import { canonicalPath, listSessions, type ExternalSessionSummary } from "#acp-connection"
import { Database } from "../../database/database.js"
import { Flag } from "../../flag.js"
import { KV } from "../../kv.js"
import { KVTable } from "../../kv/sql.js"
import { Location } from "../../location.js"
import { LocationServiceMap } from "../../location-service-map.js"
import { Model } from "../../model.js"
import { Session } from "../../session.js"
import { SessionSchema } from "../schema.js"
import { AcpBackend } from "./backend.js"
import { accountContextToken, ExternalBinding, externalBindingKey, externalTargetKey } from "./mapping.js"

const LIST_TIMEOUT_MS = 15_000

const targetLocks = new Map<string, { readonly semaphore: Semaphore.Semaphore; waiters: number }>()

/**
 * Serializes in-process reads/writes for a single external ACP target key.
 * Uses Effect-managed acquisition/release and Semaphore so typed failures, defects,
 * and interruptions always release the lock and clean up idle entries.
 */
export function withTargetLock<A, E, R>(targetKey: string, effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> {
  return Effect.acquireUseRelease(
    Effect.sync(() => {
      let entry = targetLocks.get(targetKey)
      if (!entry) {
        entry = { semaphore: Semaphore.makeUnsafe(1), waiters: 0 }
        targetLocks.set(targetKey, entry)
      }
      entry.waiters++
      return entry
    }),
    (entry) => entry.semaphore.withPermits(1)(effect),
    (entry) =>
      Effect.sync(() => {
        entry.waiters--
        if (entry.waiters === 0 && targetLocks.get(targetKey) === entry) {
          targetLocks.delete(targetKey)
        }
      }),
  )
}

const claimTargetWith = (
  database: Option.Option<Database.Interface>,
  kv: KV.Interface,
  targetKey: string,
  sessionID: string,
) =>
  Effect.gen(function* () {
    if (Option.isSome(database)) {
      const inserted = yield* database.value.db
        .insert(KVTable)
        .values({ key: targetKey, value: sessionID })
        .onConflictDoNothing()
        .returning({ key: KVTable.key })
        .all()
        .pipe(Effect.orDie)
      return inserted.length > 0
    }
    const existing = yield* kv.get(targetKey)
    if (existing !== undefined) return false
    yield* kv.set(targetKey, sessionID)
    return true
  })

/** Atomically claims `targetKey -> sessionID` if absent; returns false if another owner already holds it. */
export const claimTargetIfAbsent = Effect.fnUntraced(function* (targetKey: string, sessionID: string) {
  const database = yield* Effect.serviceOption(Database.Service)
  const kv = yield* KV.Service
  return yield* claimTargetWith(database, kv, targetKey, sessionID)
})

/** Atomically removes `targetKey` only when it still points to `expectedSessionID`. */
export const removeTargetIfOwned = Effect.fnUntraced(function* (targetKey: string, expectedSessionID: string) {
  return yield* withTargetLock(
    targetKey,
    Effect.gen(function* () {
      const database = yield* Effect.serviceOption(Database.Service)
      if (Option.isSome(database)) {
        yield* database.value.db
          .delete(KVTable)
          .where(and(eq(KVTable.key, targetKey), eq(KVTable.value, expectedSessionID)))
          .run()
          .pipe(Effect.orDie)
        return
      }
      const kv = yield* KV.Service
      if ((yield* kv.get(targetKey)) === expectedSessionID) {
        yield* kv.remove(targetKey)
      }
    }),
  )
})

export interface BackendInfo {
  readonly id: string
  readonly name: string
  readonly providerID: Provider.ID
}

export class BackendNotFoundError extends Schema.TaggedError<BackendNotFoundError>()(
  "SessionAcpExternal.BackendNotFoundError",
  { backendID: Schema.String },
) {
  override get message() {
    return `ACP backend not found or unavailable: ${this.backendID}`
  }
}

export class BackendUnavailableError extends Schema.TaggedError<BackendUnavailableError>()(
  "SessionAcpExternal.BackendUnavailableError",
  { backendID: Schema.String, message: Schema.String },
) {}

export class InvalidSessionIdError extends Schema.TaggedError<InvalidSessionIdError>()(
  "SessionAcpExternal.InvalidSessionIdError",
  { message: Schema.String },
) {}

export class AccountContextMismatchError extends Schema.TaggedError<AccountContextMismatchError>()(
  "SessionAcpExternal.AccountContextMismatchError",
  { backendID: Schema.String, message: Schema.String },
) {}

export class ListFailedError extends Schema.TaggedError<ListFailedError>()("SessionAcpExternal.ListFailedError", {
  backendID: Schema.String,
  message: Schema.String,
}) {}

export class FeatureDisabledError extends Schema.TaggedError<FeatureDisabledError>()(
  "SessionAcpExternal.FeatureDisabledError",
  { message: Schema.String },
) {}

const requireEnabled = (flags: Option.Option<Flag.Interface>) =>
  Effect.gen(function* () {
    if (Option.isNone(flags)) return
    if (yield* flags.value.enabled("acp_external_sessions")) return
    return yield* new FeatureDisabledError({
      message: "External ACP session discovery is disabled; enable experimental.acp_external_sessions.",
    })
  })

function shortSessionId(sessionId: string) {
  return sessionId.length <= 12 ? sessionId : sessionId.slice(0, 8)
}

function findEligibleModel(backend: AcpBackend.Descriptor, availableModels: readonly Model.Info[], directory: string) {
  const eligible = availableModels.filter((item) => item.providerID === backend.providerID && !item.package)
  const found = eligible.find(
    (item) =>
      backend.resolve(eligible, ModelSchema.Ref.make({ providerID: item.providerID, id: item.id }), directory) !==
      undefined,
  )
  return found ? ModelSchema.Ref.make({ providerID: found.providerID, id: found.id }) : undefined
}

export const listBackends = Effect.fn("SessionAcpExternal.listBackends")(function* () {
  const backends = yield* AcpBackend.Service
  const flags = yield* Effect.serviceOption(Flag.Service)
  yield* requireEnabled(flags)
  const models = yield* Effect.serviceOption(Model.Service)
  const location = yield* Effect.serviceOption(Location.Service)
  const enabled = yield* backends.list(flags)
  const availableModels = Option.isSome(models) ? yield* models.value.available() : undefined
  const directory = Option.isSome(location) ? location.value.directory : ""
  const visible =
    availableModels === undefined
      ? enabled
      : enabled.filter((backend) => findEligibleModel(backend, availableModels, directory) !== undefined)
  return visible.map(
    (backend): BackendInfo => ({
      id: backend.id,
      name: backend.name,
      providerID: backend.providerID,
    }),
  )
})

export const listExternalSessions = Effect.fn("SessionAcpExternal.listExternalSessions")(function* (input: {
  readonly backendID: string
  readonly cursor?: string
}) {
  const backends = yield* AcpBackend.Service
  const flags = yield* Effect.serviceOption(Flag.Service)
  yield* requireEnabled(flags)
  const location = yield* Location.Service
  const models = yield* Effect.serviceOption(Model.Service)
  const backend = yield* backends.getById(input.backendID, flags)
  if (!backend) return yield* new BackendNotFoundError({ backendID: input.backendID })
  if (Option.isSome(models)) {
    const availableModels = yield* models.value.available()
    if (!findEligibleModel(backend, availableModels, location.directory)) {
      return yield* new BackendUnavailableError({
        backendID: backend.id,
        message: `ACP backend ${backend.name} has no available ACP-routable model`,
      })
    }
  }
  const account = yield* backends.account(backend)
  if (account?.unavailable) {
    return yield* new ListFailedError({
      backendID: backend.id,
      message: `Selected ${backend.name} account is unavailable`,
    })
  }
  const list = backend.listSessions ?? listSessions
  const result = yield* Effect.tryPromise({
    try: (signal) =>
      list(backend.command, location.directory, AbortSignal.any([signal, AbortSignal.timeout(LIST_TIMEOUT_MS)]), {
        ...(input.cursor ? { cursor: input.cursor } : {}),
        ...(account?.env ? { env: account.env } : {}),
      }),
    catch: (cause) =>
      new ListFailedError({
        backendID: backend.id,
        message: cause instanceof Error ? cause.message : String(cause),
      }),
  })
  return {
    ...result,
    accountContext: accountContextToken(backend.id, account?.key),
  }
})

class ExternalTargetClaimConflict extends Error {
  constructor() {
    super("External ACP target already claimed")
  }
}

export const openExternalSession = Effect.fn("SessionAcpExternal.openExternalSession")(function* (input: {
  readonly backendID: string
  readonly sessionId: string
  readonly title?: string
  readonly accountContext?: string
}) {
  const sessionId = input.sessionId
  if (!sessionId.trim()) {
    return yield* new InvalidSessionIdError({ message: "External session ID cannot be empty" })
  }
  const backends = yield* AcpBackend.Service
  const flags = yield* Effect.serviceOption(Flag.Service)
  yield* requireEnabled(flags)
  const database = yield* Effect.serviceOption(Database.Service)
  const kv = yield* KV.Service
  const location = yield* Location.Service
  const models = yield* Effect.serviceOption(Model.Service)
  const sessions = yield* Session.Service
  const backend = yield* backends.getById(input.backendID, flags)
  if (!backend) return yield* new BackendNotFoundError({ backendID: input.backendID })
  const account = yield* backends.account(backend)
  if (account?.unavailable) {
    return yield* new BackendUnavailableError({
      backendID: backend.id,
      message: `Selected ${backend.name} account is unavailable`,
    })
  }
  const profileHome =
    process.platform === "win32" ? (account?.env?.USERPROFILE ?? account?.env?.HOME) : account?.env?.HOME
  if (profileHome) {
    const directory = (() => {
      try {
        return statSync(profileHome).isDirectory()
      } catch {
        return false
      }
    })()
    if (!directory) {
      return yield* new BackendUnavailableError({
        backendID: backend.id,
        message: `Selected ${backend.name} profile directory is unavailable`,
      })
    }
  }
  const currentAccountContext = accountContextToken(backend.id, account?.key)
  if (input.accountContext !== undefined && input.accountContext !== currentAccountContext) {
    return yield* new AccountContextMismatchError({
      backendID: backend.id,
      message: `Active ${backend.name} account changed since sessions were listed; refresh and try again`,
    })
  }
  const cwd = canonicalPath(location.directory)
  const workspaceID = location.workspaceID
  const targetKey = externalTargetKey(backend.id, cwd, sessionId, account?.key, workspaceID)

  const resolveEligibleModel = Effect.fnUntraced(function* () {
    if (Option.isNone(models)) return undefined
    const availableModels = yield* models.value.available()
    const found = findEligibleModel(backend, availableModels, location.directory)
    if (!found) {
      return yield* new BackendUnavailableError({
        backendID: backend.id,
        message: `ACP backend ${backend.name} has no available ACP-routable model`,
      })
    }
    return found
  })

  const lookupExisting = Effect.fnUntraced(function* () {
    const existingRaw = yield* kv.get(targetKey)
    if (typeof existingRaw !== "string") return { stale: undefined as string | undefined, found: undefined }
    const existingID = SessionSchema.ID.make(existingRaw)
    const existing = yield* sessions.get(existingID).pipe(Effect.orElseSucceed(() => undefined))
    const binding = Schema.decodeUnknownOption(ExternalBinding)(yield* kv.get(externalBindingKey(existingID)))
    if (
      existing &&
      canonicalPath(existing.location.directory) === cwd &&
      (existing.location.workspaceID ?? undefined) === (workspaceID ?? undefined) &&
      Option.isSome(binding) &&
      binding.value.backendID === backend.id &&
      canonicalPath(binding.value.cwd) === cwd &&
      (binding.value.workspaceID ?? undefined) === (workspaceID ?? undefined) &&
      binding.value.sessionId === sessionId &&
      (binding.value.accountKey ?? undefined) === account?.key
    ) {
      return {
        stale: undefined as string | undefined,
        found: {
          session: existing,
          created: false,
          backendID: backend.id,
          externalSessionId: sessionId,
        },
      }
    }
    return { stale: existingRaw, found: undefined }
  })

  return yield* withTargetLock(
    targetKey,
    Effect.gen(function* () {
      const model = yield* resolveEligibleModel()
      const initial = yield* lookupExisting()
      if (initial.found) return initial.found
      if (initial.stale !== undefined) {
        const database = yield* Effect.serviceOption(Database.Service)
        if (Option.isSome(database)) {
          yield* database.value.db
            .delete(KVTable)
            .where(and(eq(KVTable.key, targetKey), eq(KVTable.value, initial.stale)))
            .run()
            .pipe(Effect.orDie)
        } else if ((yield* kv.get(targetKey)) === initial.stale) {
          yield* kv.remove(targetKey)
        }
      }
      const title = input.title?.trim() || `${backend.name} (${shortSessionId(sessionId)})`
      const ref = LocationServiceMap.canonical(Location.Ref.make({ directory: location.directory, workspaceID }))
      // Create the session, persist its binding, and claim the reverse-index target in one
      // SQLite transaction so a crash or failure at any step rolls back atomically.
      const binding: ExternalBinding = {
        backendID: backend.id,
        providerID: backend.providerID,
        sessionId,
        cwd,
        ...(workspaceID ? { workspaceID } : {}),
        ...(account?.key ? { accountKey: account.key } : {}),
        ...(input.title?.trim() ? { title: input.title.trim() } : {}),
      }
      const created = yield* sessions
        .create(
          {
            location: ref,
            title,
            ...(model ? { model } : {}),
            metadata: {
              acpExternal: {
                backendID: backend.id,
                backendName: backend.name,
                providerID: backend.providerID,
                sessionId,
                cwd,
                ...(workspaceID ? { workspaceID } : {}),
                ...(account?.key ? { accountKey: account.key } : {}),
              },
            },
          },
          {
            commit: (createdID) =>
              Effect.gen(function* () {
                yield* kv.set(externalBindingKey(createdID), binding)
                const claimed = yield* claimTargetWith(database, kv, targetKey, createdID)
                if (!claimed) return yield* Effect.die(new ExternalTargetClaimConflict())
              }),
          },
        )
        .pipe(
          Effect.map((session) => ({ _tag: "created" as const, session })),
          Effect.catchDefect((defect) =>
            defect instanceof ExternalTargetClaimConflict
              ? Effect.succeed({ _tag: "conflict" as const })
              : Effect.die(defect),
          ),
        )
      if (created._tag === "conflict") {
        const winner = yield* lookupExisting()
        if (winner.found) return winner.found
        return yield* new BackendUnavailableError({
          backendID: backend.id,
          message: `Concurrent external session open conflicted for ${sessionId}; retry`,
        })
      }
      return {
        session: created.session,
        created: true,
        backendID: backend.id,
        externalSessionId: sessionId,
      }
    }),
  )
})

export type { ExternalSessionSummary }
