import { describe, expect, test } from "bun:test"
import { sql } from "drizzle-orm"
import { AbsolutePath } from "@opencode/core/schema"
import { Model as ModelSchema } from "@opencode/schema/model"
import { Provider as ProviderSchema } from "@opencode/schema/provider"
import { Workspace } from "@opencode/schema/workspace"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { DateTime, Deferred, Effect, Exit, Fiber, Layer } from "effect"
import fs from "node:fs/promises"
import path from "node:path"
import { Agent } from "../src/agent.js"
import { Bus } from "../src/bus.js"
import { Config } from "../src/config.js"
import { Database } from "../src/database/database.js"
import { Document, Info as ConfigInfo } from "@opencode/schema/config"
import { ConfigProvider } from "@opencode/schema/config/provider"
import { AppNodeBuilder } from "../src/effect/app-node-builder.js"
import { Environment } from "../src/environment/index.js"
import { FileAccess } from "../src/file-access.js"
import { Flag } from "../src/flag.js"
import { KV } from "../src/kv.js"
import { Location } from "../src/location.js"
import { LocationServiceMap } from "../src/location-service-map.js"
import { Model } from "../src/model.js"
import { Permission } from "../src/permission.js"
import { Plugin } from "../src/plugin/service.js"
import { antigravityBackend } from "../src/plugin/provider/antigravity/backend.js"
import { antigravityTools } from "../src/plugin/provider/antigravity/tools.js"
import { Provider } from "../src/provider.js"
import { Session } from "../src/session.js"
import { AcpBackend, type Peer } from "../src/session/acp/backend.js"
import { canonicalPath, listSessions } from "../src/session/acp/connection.js"
import { SessionAcpExternal } from "../src/session/acp/external.js"
import { externalBindingKey, externalTargetKey, mappingKey } from "../src/session/acp/mapping.js"
import { SessionAcpTurn } from "../src/session/acp/turn.js"
import { SessionEvent } from "../src/session/event.js"
import { SessionMessage } from "../src/session/message.js"
import { SessionStore } from "../src/session/store.js"
import { SessionTransfer } from "../src/session/transfer.js"
import { SessionExecution } from "../src/session/execution.js"
import { SessionRunnerLLM } from "../src/session/runner/llm.js"
import { SessionTable } from "../src/session/sql.js"
import { KVTable } from "../src/kv/sql.js"
import { TestLLM } from "@opencode/ai/testing"
import { languageModel } from "../../ai/test/lib/model"
import { ChatCompletions } from "@opencode/ai/apis"
import { SessionRunnerModel } from "../src/session/runner/model.js"
import { LayerNodePlatform } from "../src/effect/app-node-platform.js"
import { Watcher } from "../src/filesystem/watcher.js"
import { offlineModels } from "./fixture/models.js"
import { ShellSelect } from "../src/shell/select.js"
import { Snapshot } from "../src/snapshot.js"
import { tmpdirScoped } from "./fixture/tmpdir.js"
import { testEffect } from "./lib/effect.js"

const model = ModelSchema.Ref.make({
  providerID: ProviderSchema.ID.antigravity,
  id: ModelSchema.ID.make("gemini-4-neon"),
})

function userMessage(text: string): SessionMessage.Info {
  return {
    type: "user",
    id: SessionMessage.ID.create(),
    time: { created: DateTime.makeUnsafe(1) },
    text,
  }
}

async function writeFakeAcpListAgent(dir: string, options: { supportsList: boolean; pages?: unknown[] }) {
  const script = path.join(dir, "fake-acp-list.mjs")
  await fs.writeFile(
    script,
    `
import readline from "node:readline";
const supportsList = ${JSON.stringify(options.supportsList)};
const pages = ${JSON.stringify(options.pages ?? [])};
const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on("line", (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.method === "initialize") {
    process.stdout.write(JSON.stringify({
      jsonrpc: "2.0",
      id: msg.id,
      result: {
        protocolVersion: 1,
        agentCapabilities: supportsList ? { sessionCapabilities: { list: {} } } : {},
      },
    }) + "\\n");
    return;
  }
  if (msg.method === "session/list") {
    const cursor = msg.params?.cursor;
    const index = cursor ? Number(cursor) : 0;
    const page = pages[index] ?? { sessions: [] };
    process.stdout.write(JSON.stringify({
      jsonrpc: "2.0",
      id: msg.id,
      result: page,
    }) + "\\n");
  }
});
`,
    { mode: 0o755 },
  )
  return script
}

describe("ACP native listSessions stdio transport", () => {
  test("returns supportsList=false when agent does not advertise sessionCapabilities.list", async () => {
    const dir = await fs.mkdtemp(path.join("/tmp", "acp-list-nolist-"))
    try {
      const script = await writeFakeAcpListAgent(dir, { supportsList: false })
      const result = await listSessions([process.execPath, script], dir, AbortSignal.timeout(10_000))
      expect(result).toEqual({ supportsList: false, sessions: [] })
    } finally {
      await fs.rm(dir, { recursive: true, force: true })
    }
  })

  test("filters sessions client-side by canonical cwd and skips empty filtered pages", async () => {
    const dir = await fs.mkdtemp(path.join("/tmp", "acp-list-cwd-"))
    const other = await fs.mkdtemp(path.join("/tmp", "acp-list-other-"))
    try {
      const script = await writeFakeAcpListAgent(dir, {
        supportsList: true,
        pages: [
          {
            sessions: [{ sessionId: "other-1", cwd: other, title: "Other project" }],
            nextCursor: "1",
          },
          {
            sessions: [
              { sessionId: "other-2", cwd: other, title: "Still other" },
              { sessionId: "match-1", cwd: dir, title: "Target session", updatedAt: "2026-12-12T00:00:00Z" },
            ],
            nextCursor: "2",
          },
        ],
      })
      const result = await listSessions([process.execPath, script], dir, AbortSignal.timeout(10_000))
      expect(result).toEqual({
        supportsList: true,
        sessions: [
          {
            sessionId: "match-1",
            cwd: dir,
            title: "Target session",
            updatedAt: "2026-12-12T00:00:00Z",
          },
        ],
        nextCursor: "2",
      })
    } finally {
      await fs.rm(dir, { recursive: true, force: true })
      await fs.rm(other, { recursive: true, force: true })
    }
  })

  test("clears nextCursor when an agent repeats the supplied cursor on a populated page", async () => {
    const dir = await fs.mkdtemp(path.join("/tmp", "acp-list-cycle-"))
    try {
      const script = await writeFakeAcpListAgent(dir, {
        supportsList: true,
        pages: [
          {
            sessions: [{ sessionId: "match-0", cwd: dir, title: "Page 0" }],
            nextCursor: "1",
          },
          {
            sessions: [{ sessionId: "match-1", cwd: dir, title: "Page 1" }],
            // Buggy agent repeats the cursor that was just requested ("1").
            nextCursor: "1",
          },
        ],
      })
      const result = await listSessions([process.execPath, script], dir, AbortSignal.timeout(10_000), { cursor: "1" })
      expect(result).toEqual({
        supportsList: true,
        sessions: [{ sessionId: "match-1", cwd: dir, title: "Page 1" }],
      })
    } finally {
      await fs.rm(dir, { recursive: true, force: true })
    }
  })
})

describe("AcpBackend generic listing", () => {
  test("lists enabled backends generically and respects flags", async () => {
    const customBackend: AcpBackend.Descriptor = {
      ...antigravityBackend,
      id: "codex-acp",
      name: "Codex ACP",
      providerID: ProviderSchema.ID.make("codex-acp"),
      flag: undefined,
    }
    const disabledFlags = Layer.succeed(
      Flag.Service,
      Flag.Service.of({
        enabled: (key: string) => Effect.succeed(key !== "antigravity"),
      } as never),
    )
    const providerLayer = Layer.succeed(
      Provider.Service,
      Provider.Service.of({
        get: (id: ProviderSchema.ID) =>
          Effect.succeed({
            id,
            name: String(id),
            activation: "enabled",
            package: "",
          }),
        available: () =>
          Effect.succeed([
            {
              id: ProviderSchema.ID.make("codex-acp"),
              name: "Codex ACP",
              activation: "enabled",
              package: "",
            },
            {
              id: ProviderSchema.ID.make("config-acp"),
              name: "Config ACP",
              activation: "enabled",
              package: "",
            },
          ]),
      } as never),
    )
    const configLayer = Layer.succeed(
      Config.Service,
      Config.Service.of({
        entries: () =>
          Effect.succeed([
            new Document({
              type: "document",
              info: new ConfigInfo({
                providers: {
                  "config-acp": new ConfigProvider.Info({
                    name: "Config ACP",
                    acp: { command: ["codex-acp"] },
                  }),
                },
              }),
            }),
          ]),
      } as never),
    )
    const enabled = await Effect.runPromise(
      Effect.gen(function* () {
        const backends = yield* AcpBackend.Service
        const flags = yield* Effect.serviceOption(Flag.Service)
        return {
          all: (yield* backends.list(flags)).map((b) => b.id),
          antigravity: yield* backends.getById(antigravityBackend.id, flags),
          codex: yield* backends.getById("codex-acp", flags),
        }
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            AcpBackend.layer([antigravityBackend, customBackend]).pipe(
              Layer.provide(Layer.mergeAll(providerLayer, configLayer)),
            ),
            disabledFlags,
          ),
        ),
      ),
    )
    expect(enabled.all).toEqual(["codex-acp", "config-acp"])
    expect(enabled.antigravity).toBeUndefined()
    expect(enabled.codex?.id).toBe("codex-acp")
  })
})

describe("SessionAcpExternal + strict SessionAcpTurn resume", () => {
  const it = testEffect(
    AppNodeBuilder.build(
      LayerNode.group([
        AcpBackend.node,
        Agent.node,
        Bus.node,
        KV.node,
        Database.node,
        Session.node,
        SessionStore.node,
        Snapshot.node,
        Permission.node,
        Environment.node,
        FileAccess.node,
        ShellSelect.node,
        Location.node,
      ]),
      [Location.node.replace(Location.boundNode({ directory: AbsolutePath.make("/project") }))],
    ),
  )

  it.live(
    "lazily binds without spawning ACP, reopens idempotently, and strictly resumes without session/new fallback",
    () =>
      Effect.gen(function* () {
        const dir = (yield* tmpdirScoped()).path
        const kv = yield* KV.Service
        const bus = yield* Bus.Service
        const sessions = yield* Session.Service
        const store = yield* SessionStore.Service

        const connects: Array<{
          sessionId: string
          resume?: string
          prompts: string[]
          closed: boolean
        }> = []
        let failResumeWith: string | undefined = "thread_active_writer"

        const backend: AcpBackend.Descriptor = {
          ...antigravityBackend,
          flag: undefined,
          loadTools: async () => antigravityTools,
          listSessions: async (_command, cwd) => ({
            supportsList: true,
            sessions: [{ sessionId: "ext-thread-42", cwd, title: "Existing external chat" }],
          }),
          connect: async (_command, _cwd, client, _signal, resume) => {
            if (resume && failResumeWith) {
              throw new Error(failResumeWith)
            }
            const record = {
              sessionId: resume?.sessionId ?? "unexpected-new-session",
              resume: resume?.sessionId,
              prompts: [] as string[],
              closed: false,
            }
            connects.push(record)
            const closed = Promise.withResolvers<void>()
            const peer: Peer = {
              sessionId: record.sessionId,
              mcpServers: [],
              image: false,
              legacy: false,
              closed: closed.promise,
              close: async () => {
                record.closed = true
                closed.resolve()
              },
              cancel: async () => {},
              select: async () => {},
              prompt: async (blocks, written) => {
                written?.()
                const text = blocks.map((block) => (block.type === "text" ? block.text : "")).join("\n")
                record.prompts.push(text)
                await client.sessionUpdate({
                  sessionId: record.sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: `continued ${record.sessionId}` },
                  },
                })
                return { stopReason: "end_turn" }
              },
            }
            return peer
          },
        }

        const locationLayer = Layer.mergeAll(
          Layer.succeed(Location.Service, {
            directory: AbsolutePath.make(dir),
            project: { id: "global", directory: AbsolutePath.make(dir) },
          } as unknown as Location.Interface),
          AcpBackend.layer([backend]),
          Layer.succeed(
            Model.Service,
            Model.Service.of({
              available: () => Effect.succeed([ModelSchema.Info.default(ProviderSchema.ID.antigravity, model.id)]),
            } as never),
          ),
        )

        const turn = yield* SessionAcpTurn.make.pipe(Effect.provide(locationLayer))

        // 1. Listing uses the generic backend registry.
        const listedBackends = yield* SessionAcpExternal.listBackends().pipe(Effect.provide(locationLayer))
        expect(listedBackends).toEqual([{ id: backend.id, name: backend.name, providerID: backend.providerID }])
        const listedSessions = yield* SessionAcpExternal.listExternalSessions({ backendID: backend.id }).pipe(
          Effect.provide(locationLayer),
        )
        expect(listedSessions.supportsList).toBe(true)
        expect(listedSessions.sessions.map((s) => s.sessionId)).toEqual(["ext-thread-42"])

        // 2. Open binds lazily: zero connect() calls, default model set, metadata annotated.
        const opened = yield* SessionAcpExternal.openExternalSession({
          backendID: backend.id,
          sessionId: "ext-thread-42",
          title: "Existing external chat",
        }).pipe(Effect.provide(locationLayer))
        expect(opened.created).toBe(true)
        expect(opened.session.title).toBe("Existing external chat")
        expect(opened.session.model).toMatchObject({ providerID: model.providerID, id: model.id })
        expect(opened.session.metadata).toEqual({
          acpExternal: {
            backendID: backend.id,
            backendName: backend.name,
            providerID: backend.providerID,
            sessionId: "ext-thread-42",
            cwd: canonicalPath(dir),
          },
        })
        expect(connects).toHaveLength(0)

        // 3. Reopening the same target concurrently and sequentially reuses the exact OpenCode session.
        const concurrent = yield* Effect.all(
          [
            SessionAcpExternal.openExternalSession({ backendID: backend.id, sessionId: "ext-thread-concurrent" }),
            SessionAcpExternal.openExternalSession({ backendID: backend.id, sessionId: "ext-thread-concurrent" }),
            SessionAcpExternal.openExternalSession({ backendID: backend.id, sessionId: "ext-thread-concurrent" }),
          ],
          { concurrency: "unbounded" },
        ).pipe(Effect.provide(locationLayer))
        expect(concurrent.filter((r) => r.created)).toHaveLength(1)
        expect(new Set(concurrent.map((r) => r.session.id)).size).toBe(1)

        const reopened = yield* SessionAcpExternal.openExternalSession({
          backendID: backend.id,
          sessionId: "ext-thread-42",
        }).pipe(Effect.provide(locationLayer))
        expect(reopened.created).toBe(false)
        expect(reopened.session.id).toBe(opened.session.id)

        // 4. First turn while original writer holds the session: fails loudly and NEVER calls session/new.
        const u1 = userMessage("hello while busy")
        const busyResult = yield* turn
          .run({
            backend,
            cwd: dir,
            sessionID: opened.session.id,
            agent: Agent.ID.make("build"),
            model,
            modelID: "gemini-4-neon",
            prior: [],
            current: [u1],
          })
          .pipe(Effect.exit)
        expect(Exit.isFailure(busyResult)).toBe(true)
        expect(connects).toHaveLength(0)

        // 5. After writer releases, retrying resumes ext-thread-42 cleanly.
        failResumeWith = undefined
        const u2 = userMessage("hello after release")
        yield* turn.run({
          backend,
          cwd: dir,
          sessionID: opened.session.id,
          agent: Agent.ID.make("build"),
          model,
          modelID: "gemini-4-neon",
          prior: [],
          current: [u2],
        })
        expect(connects).toHaveLength(1)
        expect(connects[0]!.resume).toBe("ext-thread-42")
        expect(connects[0]!.sessionId).toBe("ext-thread-42")
        expect(yield* kv.get(mappingKey(opened.session.id, backend.id))).toMatchObject({
          sessionId: "ext-thread-42",
        })
        const a2 = (yield* store.context(opened.session.id, "local")).at(-1)!

        // 6. Fresh turn runner (simulated peer drop / restart) + busy writer: STILL never falls back to session/new.
        const freshTurn = yield* SessionAcpTurn.make.pipe(Effect.provide(locationLayer))
        failResumeWith = "thread_active_writer_again"
        const u3 = userMessage("turn 2 while busy again")
        const turn2Busy = yield* freshTurn
          .run({
            backend,
            cwd: dir,
            sessionID: opened.session.id,
            agent: Agent.ID.make("build"),
            model,
            modelID: "gemini-4-neon",
            prior: [u2, a2],
            current: [u3],
          })
          .pipe(Effect.exit)
        expect(Exit.isFailure(turn2Busy)).toBe(true)
        expect(connects).toHaveLength(1)

        // 6b. After that failed turn (checkpoint retired), the next turn resumes ext-thread-42 WITHOUT replaying prior local history.
        failResumeWith = undefined
        const u4 = userMessage("turn 3 after failure")
        yield* freshTurn.run({
          backend,
          cwd: dir,
          sessionID: opened.session.id,
          agent: Agent.ID.make("build"),
          model,
          modelID: "gemini-4-neon",
          prior: [u2, a2],
          current: [u4],
        })
        expect(connects).toHaveLength(2)
        expect(connects[1]!.resume).toBe("ext-thread-42")
        expect(connects[1]!.prompts[0]).toContain("turn 3 after failure")
        expect(connects[1]!.prompts[0]).not.toContain("hello after release")

        // 7. Fails closed if cwd, account, or backend changes since attaching (never falls back to session/new).
        const wrongCwd = yield* freshTurn
          .run({
            backend,
            cwd: path.join(dir, "other"),
            sessionID: opened.session.id,
            agent: Agent.ID.make("build"),
            model,
            modelID: "gemini-4-neon",
            prior: [u2, a2],
            current: [userMessage("wrong cwd")],
          })
          .pipe(Effect.exit)
        expect(Exit.isFailure(wrongCwd)).toBe(true)
        expect(connects).toHaveLength(2)

        const wrongAccount = yield* freshTurn
          .run({
            backend,
            cwd: dir,
            sessionID: opened.session.id,
            agent: Agent.ID.make("build"),
            model,
            modelID: "gemini-4-neon",
            account: { key: "other-account" },
            prior: [u2, a2],
            current: [userMessage("wrong account")],
          })
          .pipe(Effect.exit)
        expect(Exit.isFailure(wrongAccount)).toBe(true)
        expect(connects).toHaveLength(2)

        const wrongBackend = yield* freshTurn
          .run({
            backend: { ...backend, id: "other-backend" },
            cwd: dir,
            sessionID: opened.session.id,
            agent: Agent.ID.make("build"),
            model,
            modelID: "gemini-4-neon",
            prior: [u2, a2],
            current: [userMessage("wrong backend")],
          })
          .pipe(Effect.exit)
        expect(Exit.isFailure(wrongBackend)).toBe(true)
        expect(connects).toHaveLength(2)

        // 7b. Missing/corrupted KV binding on an externally marked session fails closed (never falls back to session/new).
        const savedBinding = yield* kv.get(externalBindingKey(opened.session.id))
        yield* kv.remove(externalBindingKey(opened.session.id))
        const missingBinding = yield* freshTurn
          .run({
            backend,
            cwd: dir,
            sessionID: opened.session.id,
            agent: Agent.ID.make("build"),
            model,
            modelID: "gemini-4-neon",
            prior: [],
            current: [userMessage("missing binding")],
          })
          .pipe(Effect.exit)
        expect(Exit.isFailure(missingBinding)).toBe(true)
        expect(connects).toHaveLength(2)
        yield* kv.set(externalBindingKey(opened.session.id), savedBinding!)

        // 7c. Moving the session clears the reverse target index while keeping the forward binding fail-closed.
        const targetKey = externalTargetKey(backend.id, canonicalPath(dir), "ext-thread-42")
        yield* bus.publish(SessionEvent.Moved, {
          sessionID: opened.session.id,
          projectID: opened.session.projectID,
          location: { directory: AbsolutePath.make(path.join(dir, "moved-elsewhere")) },
        })
        for (let attempt = 0; attempt < 50; attempt++) {
          if ((yield* kv.get(targetKey)) === undefined) break
          yield* Effect.sleep("5 millis")
        }
        expect(yield* kv.get(targetKey)).toBeUndefined()
        expect(yield* kv.get(externalBindingKey(opened.session.id))).toBeDefined()
        yield* kv.set(targetKey, opened.session.id)

        // 8a. A failed SQLite DELETE on session_v2 must roll back atomically without prematurely deleting KV entries.
        const database = yield* Database.Service
        yield* database.db
          .run(
            sql`CREATE TRIGGER fail_external_session_delete BEFORE DELETE ON session_v2 BEGIN SELECT RAISE(ABORT, 'simulated delete failure'); END`,
          )
          .pipe(Effect.orDie)
        const failedRemove = yield* sessions.remove(opened.session.id).pipe(Effect.exit)
        expect(Exit.isFailure(failedRemove)).toBe(true)
        expect(yield* kv.get(externalBindingKey(opened.session.id))).toBeDefined()
        expect(yield* kv.get(targetKey)).toBe(opened.session.id)
        yield* database.db.run(sql`DROP TRIGGER fail_external_session_delete`).pipe(Effect.orDie)

        // 8b. Deleting the session removes BOTH kv entries atomically via the projector before reopening creates a new OpenCode session.
        expect(yield* kv.get(externalBindingKey(opened.session.id))).toBeDefined()
        expect(yield* kv.get(targetKey)).toBe(opened.session.id)
        yield* sessions.remove(opened.session.id)
        for (let attempt = 0; attempt < 50; attempt++) {
          const b = yield* kv.get(externalBindingKey(opened.session.id))
          const t = yield* kv.get(targetKey)
          if (b === undefined && t === undefined) break
          yield* Effect.sleep("5 millis")
        }
        expect(yield* kv.get(externalBindingKey(opened.session.id))).toBeUndefined()
        expect(yield* kv.get(targetKey)).toBeUndefined()
        const afterDelete = yield* SessionAcpExternal.openExternalSession({
          backendID: backend.id,
          sessionId: "ext-thread-42",
        }).pipe(Effect.provide(locationLayer))
        expect(afterDelete.created).toBe(true)
        expect(afterDelete.session.id).not.toBe(opened.session.id)

        // 9. Opening when backend has no ACP-routable model fails with BackendUnavailableError,
        // AND releases the target lock so retrying the SAME target once models recover succeeds immediately.
        const noModelsLayer = Layer.mergeAll(
          Layer.succeed(Location.Service, {
            directory: AbsolutePath.make(dir),
            project: { id: "global", directory: AbsolutePath.make(dir) },
          } as unknown as Location.Interface),
          AcpBackend.layer([backend]),
          Layer.succeed(
            Model.Service,
            Model.Service.of({
              available: () => Effect.succeed([]),
            } as never),
          ),
        )
        const noModelResult = yield* SessionAcpExternal.openExternalSession({
          backendID: backend.id,
          sessionId: "ext-no-model",
        }).pipe(Effect.provide(noModelsLayer), Effect.exit)
        expect(Exit.isFailure(noModelResult)).toBe(true)

        const recoveredSameTarget = yield* SessionAcpExternal.openExternalSession({
          backendID: backend.id,
          sessionId: "ext-no-model",
        }).pipe(Effect.provide(locationLayer), Effect.timeout("2 seconds"))
        expect(recoveredSameTarget.created).toBe(true)
        expect(recoveredSameTarget.externalSessionId).toBe("ext-no-model")

        // 10. Direct withTargetLock releases cleanly on typed failure, defect, and interrupted queued waiter.
        const failExit = yield* SessionAcpExternal.withTargetLock("lock-test-key", Effect.fail("boom")).pipe(
          Effect.exit,
        )
        expect(Exit.isFailure(failExit)).toBe(true)
        const defectExit = yield* SessionAcpExternal.withTargetLock("lock-test-key", Effect.die("crash")).pipe(
          Effect.exit,
        )
        expect(Exit.isFailure(defectExit)).toBe(true)
        const afterFailures = yield* SessionAcpExternal.withTargetLock("lock-test-key", Effect.succeed("ok")).pipe(
          Effect.timeout("1 second"),
        )
        expect(afterFailures).toBe("ok")

        const gate = Promise.withResolvers<void>()
        const holder = yield* SessionAcpExternal.withTargetLock(
          "lock-queue-key",
          Effect.promise(() => gate.promise),
        ).pipe(Effect.forkChild)
        yield* Effect.sleep("10 millis")
        const cancelledWaiter = yield* SessionAcpExternal.withTargetLock(
          "lock-queue-key",
          Effect.succeed("cancelled"),
        ).pipe(Effect.forkChild)
        yield* Effect.sleep("10 millis")
        yield* Fiber.interrupt(cancelledWaiter)
        gate.resolve()
        yield* Fiber.join(holder)
        const afterQueue = yield* SessionAcpExternal.withTargetLock("lock-queue-key", Effect.succeed("next")).pipe(
          Effect.timeout("1 second"),
        )
        expect(afterQueue).toBe("next")

        // 11. Independent children (subagents) and forks strip session-owned acpExternal metadata while keeping other metadata.
        yield* sessions.setMetadata({
          sessionID: afterDelete.session.id,
          metadata: { ...(afterDelete.session.metadata ?? {}), policyTag: "keep-me" },
        })
        const child = yield* sessions.create({
          parentID: afterDelete.session.id,
          title: "Independent subagent child",
        })
        expect(child.metadata).toEqual({ policyTag: "keep-me" })

        const codeModeChild = yield* sessions.create({
          parentID: afterDelete.session.id,
          title: "Code mode worker",
          metadata: { ...(afterDelete.session.metadata ?? {}), policyTag: "keep-me", workerKind: "codemode" },
        })
        expect(codeModeChild.metadata).toEqual({ policyTag: "keep-me", workerKind: "codemode" })

        // 12. Same-directory different-workspace binding is enforced at execution time (fails closed).
        const wsLayer = Layer.mergeAll(
          Layer.succeed(Location.Service, {
            directory: AbsolutePath.make(dir),
            workspaceID: "wrk_alpha" as never,
            project: { id: "global", directory: AbsolutePath.make(dir) },
          } as unknown as Location.Interface),
          AcpBackend.layer([backend]),
          Layer.succeed(
            Model.Service,
            Model.Service.of({
              available: () => Effect.succeed([ModelSchema.Info.default(ProviderSchema.ID.antigravity, model.id)]),
            } as never),
          ),
        )
        const wsOpened = yield* SessionAcpExternal.openExternalSession({
          backendID: backend.id,
          sessionId: "ext-ws-thread",
        }).pipe(Effect.provide(wsLayer))
        expect(wsOpened.created).toBe(true)
        // Simulate moving to another workspace sharing the exact same canonical directory.
        const wsTurnOther = yield* SessionAcpTurn.make.pipe(
          Effect.provide(
            Layer.mergeAll(
              Layer.succeed(Location.Service, {
                directory: AbsolutePath.make(dir),
                workspaceID: "wrk_beta" as never,
                project: { id: "global", directory: AbsolutePath.make(dir) },
              } as unknown as Location.Interface),
              AcpBackend.layer([backend]),
            ),
          ),
        )
        yield* bus.publish(SessionEvent.Moved, {
          sessionID: wsOpened.session.id,
          projectID: wsOpened.session.projectID,
          location: { directory: AbsolutePath.make(dir), workspaceID: "wrk_beta" as never },
        })
        for (let attempt = 0; attempt < 50; attempt++) {
          const s = yield* sessions.get(wsOpened.session.id)
          if (s.location.workspaceID === ("wrk_beta" as never)) break
          yield* Effect.sleep("5 millis")
        }
        const wsMismatch = yield* wsTurnOther
          .run({
            backend,
            cwd: dir,
            sessionID: wsOpened.session.id,
            agent: Agent.ID.make("build"),
            model,
            modelID: "gemini-4-neon",
            prior: [],
            current: [userMessage("wrong workspace same dir")],
          })
          .pipe(Effect.exit)
        expect(Exit.isFailure(wsMismatch)).toBe(true)

        // 13. Move round-trip (A -> B -> A -> reopen) preserves idempotency, AND cannot steal from a newer wrapper.
        const dirB = path.join(dir, "dir-b")
        yield* Effect.promise(() => fs.mkdir(dirB, { recursive: true }))
        const rtOpened = yield* SessionAcpExternal.openExternalSession({
          backendID: backend.id,
          sessionId: "ext-roundtrip-1",
        }).pipe(Effect.provide(locationLayer))
        expect(rtOpened.created).toBe(true)
        yield* bus.publish(SessionEvent.Moved, {
          sessionID: rtOpened.session.id,
          projectID: rtOpened.session.projectID,
          location: { directory: AbsolutePath.make(dirB) },
        })
        for (let attempt = 0; attempt < 50; attempt++) {
          const s = yield* sessions.get(rtOpened.session.id)
          if (s.location.directory === AbsolutePath.make(dirB)) break
          yield* Effect.sleep("5 millis")
        }
        // Move back to A with no competing wrapper -> reclaims target, reopen returns original session!
        yield* bus.publish(SessionEvent.Moved, {
          sessionID: rtOpened.session.id,
          projectID: rtOpened.session.projectID,
          location: { directory: AbsolutePath.make(dir) },
        })
        for (let attempt = 0; attempt < 50; attempt++) {
          const s = yield* sessions.get(rtOpened.session.id)
          if (s.location.directory === AbsolutePath.make(dir)) break
          yield* Effect.sleep("5 millis")
        }
        const rtReopened = yield* SessionAcpExternal.openExternalSession({
          backendID: backend.id,
          sessionId: "ext-roundtrip-1",
        }).pipe(Effect.provide(locationLayer))
        expect(rtReopened.created).toBe(false)
        expect(rtReopened.session.id).toBe(rtOpened.session.id)

        // Now move away again, let a SECOND wrapper claim ext-roundtrip-1 at A, then move original back to A.
        yield* bus.publish(SessionEvent.Moved, {
          sessionID: rtOpened.session.id,
          projectID: rtOpened.session.projectID,
          location: { directory: AbsolutePath.make(dirB) },
        })
        for (let attempt = 0; attempt < 50; attempt++) {
          const s = yield* sessions.get(rtOpened.session.id)
          if (s.location.directory === AbsolutePath.make(dirB)) break
          yield* Effect.sleep("5 millis")
        }
        const rtReplacement = yield* SessionAcpExternal.openExternalSession({
          backendID: backend.id,
          sessionId: "ext-roundtrip-1",
        }).pipe(Effect.provide(locationLayer))
        expect(rtReplacement.created).toBe(true)
        expect(rtReplacement.session.id).not.toBe(rtOpened.session.id)
        yield* bus.publish(SessionEvent.Moved, {
          sessionID: rtOpened.session.id,
          projectID: rtOpened.session.projectID,
          location: { directory: AbsolutePath.make(dir) },
        })
        for (let attempt = 0; attempt < 50; attempt++) {
          const s = yield* sessions.get(rtOpened.session.id)
          if (s.location.directory === AbsolutePath.make(dir)) break
          yield* Effect.sleep("5 millis")
        }
        // Reopen still returns the replacement owner, and prompting the displaced wrapper fails closed.
        const rtOwner = yield* SessionAcpExternal.openExternalSession({
          backendID: backend.id,
          sessionId: "ext-roundtrip-1",
        }).pipe(Effect.provide(locationLayer))
        expect(rtOwner.created).toBe(false)
        expect(rtOwner.session.id).toBe(rtReplacement.session.id)
        const displacedRun = yield* turn
          .run({
            backend,
            cwd: dir,
            sessionID: rtOpened.session.id,
            agent: Agent.ID.make("build"),
            model,
            modelID: "gemini-4-neon",
            prior: [],
            current: [userMessage("displaced writer")],
          })
          .pipe(Effect.exit)
        expect(Exit.isFailure(displacedRun)).toBe(true)

        // Deleting the replacement leaves reverse ownership absent; the displaced original MUST still fail closed!
        yield* sessions.remove(rtReplacement.session.id)
        const displacedAfterDeleteRun = yield* turn
          .run({
            backend,
            cwd: dir,
            sessionID: rtOpened.session.id,
            agent: Agent.ID.make("build"),
            model,
            modelID: "gemini-4-neon",
            prior: [],
            current: [userMessage("displaced writer after replacement deleted")],
          })
          .pipe(Effect.exit)
        expect(Exit.isFailure(displacedAfterDeleteRun)).toBe(true)

        // 14. Account context from listExternalSessions rejects stale opens after account switch,
        // AND preserves leading/trailing whitespace in opaque listed session IDs.
        let activeAccountKey = "acct-alpha"
        let unavailable = false
        const multiAcctBackend: AcpBackend.Descriptor = {
          ...backend,
          id: "multi-acct",
          name: "Multi Account ACP",
          resolveAccount: () => ({ key: activeAccountKey, unavailable }),
          listSessions: async () => ({
            supportsList: true,
            sessions: [{ sessionId: " thread-verbatim ", cwd: dir, title: "Alpha thread" }],
          }),
        }
        const multiAcctLayer = Layer.mergeAll(
          Layer.succeed(Location.Service, {
            directory: AbsolutePath.make(dir),
            project: { id: "global", directory: AbsolutePath.make(dir) },
          } as unknown as Location.Interface),
          AcpBackend.layer([multiAcctBackend]),
          Layer.succeed(
            Model.Service,
            Model.Service.of({
              available: () => Effect.succeed([ModelSchema.Info.default(ProviderSchema.ID.antigravity, model.id)]),
            } as never),
          ),
        )
        const listedAlpha = yield* SessionAcpExternal.listExternalSessions({ backendID: "multi-acct" }).pipe(
          Effect.provide(multiAcctLayer),
        )
        expect(listedAlpha.accountContext).toBeDefined()
        expect(listedAlpha.sessions[0]?.sessionId).toBe(" thread-verbatim ")
        // Opening under the same account preserves the exact verbatim sessionId.
        const openedVerbatim = yield* SessionAcpExternal.openExternalSession({
          backendID: "multi-acct",
          sessionId: listedAlpha.sessions[0]!.sessionId,
          accountContext: listedAlpha.accountContext,
        }).pipe(Effect.provide(multiAcctLayer))
        expect(openedVerbatim.externalSessionId).toBe(" thread-verbatim ")
        unavailable = true
        for (const request of [
          { sessionId: openedVerbatim.externalSessionId, accountContext: listedAlpha.accountContext },
          { sessionId: "unbound-session" },
        ]) {
          const failure = yield* SessionAcpExternal.openExternalSession({ backendID: "multi-acct", ...request }).pipe(
            Effect.provide(multiAcctLayer),
            Effect.flip,
          )
          expect(failure).toBeInstanceOf(SessionAcpExternal.BackendUnavailableError)
        }
        unavailable = false
        const newlyOpened = yield* SessionAcpExternal.openExternalSession({
          backendID: "multi-acct",
          sessionId: "unbound-session",
        }).pipe(Effect.provide(multiAcctLayer))
        expect(newlyOpened.created).toBe(true)
        // Switch active account to beta -> opening with alpha's accountContext fails closed!
        activeAccountKey = "acct-beta"
        const staleAccountOpen = yield* SessionAcpExternal.openExternalSession({
          backendID: "multi-acct",
          sessionId: listedAlpha.sessions[0]!.sessionId,
          accountContext: listedAlpha.accountContext,
        }).pipe(Effect.provide(multiAcctLayer), Effect.exit)
        expect(Exit.isFailure(staleAccountOpen)).toBe(true)

        // 15. Discovery never blocks behind an unrelated pending plugin activation.
        const pendingPluginLayer = Layer.mergeAll(
          locationLayer,
          Layer.succeed(
            Plugin.Service,
            Plugin.Service.of({
              awaitActivation: Effect.never,
            } as never),
          ),
        )
        const discovered = yield* SessionAcpExternal.listBackends().pipe(
          Effect.provide(pendingPluginLayer),
          Effect.timeout("1 second"),
        )
        expect(discovered.map((b) => b.id)).toEqual([backend.id])

        // 16. Configured providers.<id>.acp profile changes (e.g., acp.env.CODEX_HOME A -> B) change accountContext and binding identity.
        const fakeProfileAgent = yield* Effect.promise(() =>
          writeFakeAcpListAgent(dir, {
            supportsList: true,
            pages: [{ sessions: [{ sessionId: "shared-profile-id", cwd: dir, title: "Shared ID" }] }],
          }),
        )
        const makeProfileLayer = (codexHome: string) => {
          const providerID = ProviderSchema.ID.make("codex-profile")
          const providerInfo = {
            id: providerID,
            name: "Codex Profile",
            package: "",
            activation: "enabled",
            source: "config",
            env: [],
            options: {},
          }
          const configLayer = Layer.succeed(
            Config.Service,
            Config.Service.of({
              entries: () =>
                Effect.succeed([
                  Document.make({
                    type: "document",
                    path: AbsolutePath.make(path.join(dir, "opencode.json")),
                    info: ConfigInfo.make({
                      providers: {
                        [providerID]: ConfigProvider.Info.make({
                          name: "Codex Profile",
                          acp: {
                            command: ["node", fakeProfileAgent],
                            env: { CODEX_HOME: codexHome },
                          },
                        }),
                      },
                    }),
                  }),
                ]),
            } as never),
          )
          const providerLayer = Layer.succeed(
            Provider.Service,
            Provider.Service.of({
              available: () => Effect.succeed([providerInfo]),
              get: (id: string) => Effect.succeed(id === providerID ? providerInfo : undefined),
            } as never),
          )
          const modelLayer = Layer.succeed(
            Model.Service,
            Model.Service.of({
              available: () => Effect.succeed([ModelSchema.Info.default(providerID, ModelSchema.ID.make("default"))]),
            } as never),
          )
          const envLayer = Layer.succeed(Environment.Service, Environment.Service.of({ local: true } as never))
          return AcpBackend.layer([]).pipe(
            Layer.provideMerge(Layer.mergeAll(configLayer, providerLayer, envLayer)),
            Layer.merge(modelLayer),
            Layer.merge(
              Layer.succeed(Location.Service, {
                directory: AbsolutePath.make(dir),
                project: { id: "global", directory: AbsolutePath.make(dir) },
              } as unknown as Location.Interface),
            ),
          )
        }

        const profileALayer = makeProfileLayer(path.join(dir, "profile-a"))
        const profileBLayer = makeProfileLayer(path.join(dir, "profile-b"))
        const listA = yield* SessionAcpExternal.listExternalSessions({ backendID: "codex-profile" }).pipe(
          Effect.provide(profileALayer),
        )
        const listB = yield* SessionAcpExternal.listExternalSessions({ backendID: "codex-profile" }).pipe(
          Effect.provide(profileBLayer),
        )
        expect(listA.accountContext).toBeDefined()
        expect(listB.accountContext).toBeDefined()
        expect(listA.accountContext).not.toBe(listB.accountContext)

        const openedProfileA = yield* SessionAcpExternal.openExternalSession({
          backendID: "codex-profile",
          sessionId: "shared-profile-id",
          accountContext: listA.accountContext,
        }).pipe(Effect.provide(profileALayer))
        // Stale listA.accountContext must be rejected after switching CODEX_HOME to profile B!
        const staleProfileOpen = yield* SessionAcpExternal.openExternalSession({
          backendID: "codex-profile",
          sessionId: "shared-profile-id",
          accountContext: listA.accountContext,
        }).pipe(Effect.provide(profileBLayer), Effect.exit)
        expect(Exit.isFailure(staleProfileOpen)).toBe(true)
        // Opening with profile B's fresh accountContext binds a distinct wrapper rather than colliding with profile A.
        const openedProfileB = yield* SessionAcpExternal.openExternalSession({
          backendID: "codex-profile",
          sessionId: "shared-profile-id",
          accountContext: listB.accountContext,
        }).pipe(Effect.provide(profileBLayer))
        expect(openedProfileB.created).toBe(true)
        expect(openedProfileB.session.id).not.toBe(openedProfileA.session.id)

        // Disabling the acp_external_sessions feature flag blocks discovery and attachment.
        const disabledFlagLayer = Flag.testLayer([], { overrides: "-acp_external_sessions" })
        const disabledBackends = yield* SessionAcpExternal.listBackends().pipe(
          Effect.provide(Layer.merge(profileALayer, disabledFlagLayer)),
          Effect.exit,
        )
        expect(Exit.isFailure(disabledBackends)).toBe(true)
        const disabledList = yield* SessionAcpExternal.listExternalSessions({ backendID: "codex-profile" }).pipe(
          Effect.provide(Layer.merge(profileALayer, disabledFlagLayer)),
          Effect.exit,
        )
        expect(Exit.isFailure(disabledList)).toBe(true)
        const disabledOpen = yield* SessionAcpExternal.openExternalSession({
          backendID: "codex-profile",
          sessionId: "shared-profile-id",
        }).pipe(Effect.provide(Layer.merge(profileALayer, disabledFlagLayer)), Effect.exit)
        expect(Exit.isFailure(disabledOpen)).toBe(true)
      }),
  )

  it.live("rolls back session, binding, and target atomically when any external-open write fails", () =>
    Effect.gen(function* () {
      const dir = (yield* tmpdirScoped()).path
      const db = (yield* Database.Service).db
      const backend: AcpBackend.Descriptor = {
        ...antigravityBackend,
        flag: undefined,
        loadTools: async () => antigravityTools,
      }
      const locationLayer = Layer.mergeAll(
        Layer.succeed(Location.Service, {
          directory: AbsolutePath.make(dir),
          project: { id: "global", directory: AbsolutePath.make(dir) },
        } as unknown as Location.Interface),
        AcpBackend.layer([backend]),
        Layer.succeed(
          Model.Service,
          Model.Service.of({
            available: () => Effect.succeed([ModelSchema.Info.default(ProviderSchema.ID.antigravity, model.id)]),
          } as never),
        ),
      )

      const countRows = Effect.gen(function* () {
        const allSessions = yield* db.select({ id: SessionTable.id }).from(SessionTable).all().pipe(Effect.orDie)
        const allKv = yield* db.select({ key: KVTable.key }).from(KVTable).all().pipe(Effect.orDie)
        return {
          sessions: allSessions.length,
          bindings: allKv.filter((row) => row.key.startsWith("acp-external:")).length,
          targets: allKv.filter((row) => row.key.startsWith("acp-external-target:")).length,
        }
      })

      const before = yield* countRows

      // 1. Fail when writing the external binding row: session creation must roll back completely.
      yield* db
        .run(
          sql`CREATE TEMP TRIGGER fail_ext_binding BEFORE INSERT ON kv WHEN NEW.key LIKE 'acp-external:%' BEGIN SELECT RAISE(ABORT, 'injected binding failure'); END`,
        )
        .pipe(Effect.orDie)
      const failBinding = yield* SessionAcpExternal.openExternalSession({
        backendID: backend.id,
        sessionId: "ext-atomic-1",
      }).pipe(Effect.provide(locationLayer), Effect.exit)
      yield* db.run(sql`DROP TRIGGER IF EXISTS temp.fail_ext_binding`).pipe(Effect.orDie)
      expect(Exit.isFailure(failBinding)).toBe(true)
      expect(yield* countRows).toEqual(before)

      // 2. Fail when writing the reverse-index target row: both session and binding must roll back.
      yield* db
        .run(
          sql`CREATE TEMP TRIGGER fail_ext_target BEFORE INSERT ON kv WHEN NEW.key LIKE 'acp-external-target:%' BEGIN SELECT RAISE(ABORT, 'injected target failure'); END`,
        )
        .pipe(Effect.orDie)
      const failTarget = yield* SessionAcpExternal.openExternalSession({
        backendID: backend.id,
        sessionId: "ext-atomic-1",
      }).pipe(Effect.provide(locationLayer), Effect.exit)
      yield* db.run(sql`DROP TRIGGER IF EXISTS temp.fail_ext_target`).pipe(Effect.orDie)
      expect(Exit.isFailure(failTarget)).toBe(true)
      expect(yield* countRows).toEqual(before)

      // 3. Retry succeeds cleanly with exactly one session, one binding, and one target.
      const opened = yield* SessionAcpExternal.openExternalSession({
        backendID: backend.id,
        sessionId: "ext-atomic-1",
      }).pipe(Effect.provide(locationLayer))
      expect(opened.created).toBe(true)
      expect(yield* countRows).toEqual({
        sessions: before.sessions + 1,
        bindings: before.bindings + 1,
        targets: before.targets + 1,
      })

      // 4. Subsequent open is idempotent and returns the same session.
      const reopened = yield* SessionAcpExternal.openExternalSession({
        backendID: backend.id,
        sessionId: "ext-atomic-1",
      }).pipe(Effect.provide(locationLayer))
      expect(reopened.created).toBe(false)
      expect(reopened.session.id).toBe(opened.session.id)
    }),
  )

  it.live(
    "allows a bound external session to reconnect after refusal without cross-backend peer.sessionId pollution",
    () =>
      Effect.gen(function* () {
        const dir = (yield* tmpdirScoped()).path
        const sessions = yield* Session.Service
        const store = yield* SessionStore.Service

        let refuseNextExternal = true
        const extConnects: Array<{ resume?: string }> = []
        const backendA: AcpBackend.Descriptor = {
          ...antigravityBackend,
          id: "backend-a",
          name: "Backend A",
          providerID: ProviderSchema.ID.make("backend-a"),
          flag: undefined,
          loadTools: async () => antigravityTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, _signal, resume) => {
            extConnects.push({ resume: resume?.sessionId })
            const sessionId = resume?.sessionId ?? "shared-peer-id"
            const closed = Promise.withResolvers<void>()
            return {
              sessionId,
              mcpServers: [],
              image: false,
              legacy: false,
              closed: closed.promise,
              close: async () => closed.resolve(),
              cancel: async () => {},
              select: async () => {},
              prompt: async (_blocks, written) => {
                written?.()
                if (refuseNextExternal) {
                  refuseNextExternal = false
                  return { stopReason: "refusal" as const }
                }
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: `ok from ${sessionId}` },
                  },
                })
                return { stopReason: "end_turn" as const }
              },
            }
          },
        }

        let backendBConnects = 0
        const backendB: AcpBackend.Descriptor = {
          ...antigravityBackend,
          id: "backend-b",
          name: "Backend B",
          providerID: ProviderSchema.ID.make("backend-b"),
          flag: undefined,
          loadTools: async () => antigravityTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, _signal, resume) => {
            backendBConnects += 1
            const sessionId = resume?.sessionId ?? "shared-peer-id"
            const closed = Promise.withResolvers<void>()
            return {
              sessionId,
              mcpServers: [],
              image: false,
              legacy: false,
              closed: closed.promise,
              close: async () => closed.resolve(),
              cancel: async () => {},
              select: async () => {},
              prompt: async (_blocks, written) => {
                written?.()
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "ok from backend-b" },
                  },
                })
                return { stopReason: "end_turn" as const }
              },
            }
          },
        }

        const modelA = ModelSchema.Ref.make({ providerID: backendA.providerID, id: ModelSchema.ID.make("model-a") })
        const modelB = ModelSchema.Ref.make({ providerID: backendB.providerID, id: ModelSchema.ID.make("model-b") })
        const locationLayer = Layer.mergeAll(
          Layer.succeed(Location.Service, {
            directory: AbsolutePath.make(dir),
            project: { id: "global", directory: AbsolutePath.make(dir) },
          } as unknown as Location.Interface),
          AcpBackend.layer([backendA, backendB]),
          Layer.succeed(
            Model.Service,
            Model.Service.of({
              available: () =>
                Effect.succeed([
                  ModelSchema.Info.default(backendA.providerID, modelA.id),
                  ModelSchema.Info.default(backendB.providerID, modelB.id),
                ]),
            } as never),
          ),
        )

        const turn = yield* SessionAcpTurn.make.pipe(Effect.provide(locationLayer))

        // Part 1: Bound external session gets a refusal, then accepts a follow-up prompt on the same bound ID.
        const opened = yield* SessionAcpExternal.openExternalSession({
          backendID: backendA.id,
          sessionId: "shared-peer-id",
        }).pipe(Effect.provide(locationLayer))

        const u1 = userMessage("refused prompt")
        const refused = yield* turn
          .run({
            backend: backendA,
            cwd: dir,
            sessionID: opened.session.id,
            agent: Agent.ID.make("build"),
            model: modelA,
            modelID: modelA.id,
            prior: [],
            current: [u1],
          })
          .pipe(Effect.exit)
        expect(Exit.isFailure(refused)).toBe(true)
        expect(extConnects).toEqual([{ resume: "shared-peer-id" }])

        // Follow-up prompt must reconnect strictly to "shared-peer-id" and succeed.
        const u2 = userMessage("follow-up after refusal")
        yield* turn.run({
          backend: backendA,
          cwd: dir,
          sessionID: opened.session.id,
          agent: Agent.ID.make("build"),
          model: modelA,
          modelID: modelA.id,
          prior: [],
          current: [u2],
        })
        expect(extConnects).toEqual([{ resume: "shared-peer-id" }, { resume: "shared-peer-id" }])
        const afterFollowUp = (yield* store.context(opened.session.id, "local")).at(-1)
        expect(afterFollowUp?.type).toBe("assistant")
        if (afterFollowUp?.type === "assistant") {
          expect(afterFollowUp.error).toBeUndefined()
          expect(JSON.stringify(afterFollowUp.content)).toContain("ok from shared-peer-id")
        }

        // Part 2: Another backend in the same Location sharing peer.sessionId "shared-peer-id"
        // is NOT invalidated by backendA's refusal.
        const sessionB = yield* sessions.create({
          location: { directory: AbsolutePath.make(dir) },
          title: "Backend B session",
          model: modelB,
        })
        const bu1 = userMessage("backend B turn 1")
        yield* turn.run({
          backend: backendB,
          cwd: dir,
          sessionID: sessionB.id,
          agent: Agent.ID.make("build"),
          model: modelB,
          modelID: modelB.id,
          prior: [],
          current: [bu1],
        })
        expect(backendBConnects).toBe(1)

        // Trigger another refusal on backendA with the exact same peer.sessionId ("shared-peer-id").
        refuseNextExternal = true
        const refusedAgain = yield* turn
          .run({
            backend: backendA,
            cwd: dir,
            sessionID: opened.session.id,
            agent: Agent.ID.make("build"),
            model: modelA,
            modelID: modelA.id,
            prior: [],
            current: [userMessage("refuse backend A again")],
          })
          .pipe(Effect.exit)
        expect(Exit.isFailure(refusedAgain)).toBe(true)

        // Backend B must reuse its existing live peer + checkpoint (still 1 connect total!).
        const bPrior = [bu1, ...(yield* store.context(sessionB.id, "local"))]
        yield* turn.run({
          backend: backendB,
          cwd: dir,
          sessionID: sessionB.id,
          agent: Agent.ID.make("build"),
          model: modelB,
          modelID: modelB.id,
          prior: bPrior,
          current: [userMessage("backend B turn 2")],
        })
        expect(backendBConnects).toBe(1)
      }),
  )

  it.live(
    "scopes refusal invalidation by cwd and workspaceID for same backend and account, and keeps legacy Mapping fallback",
    () =>
      Effect.gen(function* () {
        const dirA = (yield* tmpdirScoped()).path
        const dirB = (yield* tmpdirScoped()).path
        const sessions = yield* Session.Service
        const store = yield* SessionStore.Service
        const kv = yield* KV.Service

        const prompts: Array<{ cwd: string; resume?: string; text: string }> = []
        let refuseExternalOnce = false
        const backend: AcpBackend.Descriptor = {
          ...antigravityBackend,
          id: "scoped-backend",
          name: "Scoped Backend",
          providerID: ProviderSchema.ID.make("scoped-backend"),
          flag: undefined,
          loadTools: async () => antigravityTools,
          resolve: () => ({}),
          resolveAccount: () => ({ key: "alpha" }),
          listSessions: async () => ({
            supportsList: true,
            sessions: [{ sessionId: "shared", cwd: dirA }],
          }),
          connect: async (_command, cwd, client, _signal, resume) => {
            const closed = Promise.withResolvers<void>()
            return {
              sessionId: "shared",
              image: false,
              mcpServers: [],
              closed: closed.promise,
              close: async () => closed.resolve(),
              cancel: async () => {},
              select: async () => {},
              prompt: async (blocks, written) => {
                written?.()
                const text = blocks.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n")
                prompts.push({ cwd, resume: resume?.sessionId, text })
                if (text.includes("trigger refusal") || refuseExternalOnce) {
                  refuseExternalOnce = false
                  return { stopReason: "refusal" as const }
                }
                await client.sessionUpdate({
                  sessionId: "shared",
                  update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "continued" } },
                })
                return { stopReason: "end_turn" as const }
              },
            }
          },
        }
        const scopedModel = ModelSchema.Ref.make({ providerID: backend.providerID, id: ModelSchema.ID.make("m1") })
        const wrkA = Workspace.ID.make("wrk_a")
        const wrkB = Workspace.ID.make("wrk_b")
        const layer = Layer.mergeAll(
          Layer.succeed(Location.Service, {
            directory: AbsolutePath.make(dirA),
            workspaceID: wrkA,
            project: { id: "global", directory: AbsolutePath.make(dirA) },
          } as unknown as Location.Interface),
          AcpBackend.layer([backend]),
          Layer.succeed(
            Model.Service,
            Model.Service.of({
              available: () => Effect.succeed([ModelSchema.Info.default(backend.providerID, scopedModel.id)]),
            } as never),
          ),
        )

        const turn = yield* SessionAcpTurn.make.pipe(Effect.provide(layer))

        // 1. Trigger refusal in (dirA, wrk_a) for (backend, account="alpha", peerSessionId="shared").
        const refusedSession = yield* sessions.create({
          location: { directory: AbsolutePath.make(dirA), workspaceID: wrkA },
          model: scopedModel,
        })
        const refusedExit = yield* turn
          .run({
            backend,
            account: { key: "alpha" },
            cwd: dirA,
            sessionID: refusedSession.id,
            agent: Agent.ID.make("build"),
            model: scopedModel,
            prior: [],
            current: [userMessage("trigger refusal")],
          })
          .pipe(Effect.exit)
        expect(Exit.isFailure(refusedExit)).toBe(true)

        // 2. Check legacy Mapping (no targetKey) across:
        //    - different cwd (dirB, wrk_a) -> NOT invalidated, resumes "shared" and upgrades Mapping with targetKey
        //    - different workspaceID in same dir (dirA, wrk_b) -> NOT invalidated, resumes "shared" and upgrades Mapping with targetKey
        //    - same (dirA, wrk_a) -> invalidated, rebuilds fresh without resume
        for (const [targetDir, workspaceID, shouldResume] of [
          [dirB, wrkA, true],
          [dirA, wrkB, true],
          [dirA, wrkA, false],
        ] as const) {
          const s = yield* sessions.create({
            location: { directory: AbsolutePath.make(targetDir), workspaceID },
            model: scopedModel,
          })
          const seedUser = userMessage("checkpoint seed")
          yield* SessionAcpTurn.make.pipe(
            Effect.flatMap((seed) =>
              seed.run({
                backend,
                account: { key: "alpha" },
                cwd: targetDir,
                sessionID: s.id,
                agent: Agent.ID.make("build"),
                model: scopedModel,
                prior: [],
                current: [seedUser],
              }),
            ),
            Effect.scoped,
          )
          const reply = (yield* store.context(s.id, "local")).at(-1)!
          const key = mappingKey(s.id, backend.id)
          // Restore legacy Mapping shape without targetKey to verify backward-compatible fallback.
          yield* kv.set(key, { sessionId: "shared", cursor: reply.id, accountKey: "alpha" })

          yield* turn.run({
            backend,
            account: { key: "alpha" },
            cwd: targetDir,
            sessionID: s.id,
            agent: Agent.ID.make("build"),
            model: scopedModel,
            prior: [seedUser, reply],
            current: [userMessage("follow up")],
          })
          const lastPrompt = prompts.at(-1)!
          expect(lastPrompt.resume).toBe(shouldResume ? "shared" : undefined)
          expect(lastPrompt.text).toContain("follow up")
          expect(lastPrompt.text.includes("checkpoint seed")).toBe(!shouldResume)
          expect(yield* kv.get(key)).toMatchObject({
            sessionId: "shared",
            targetKey: externalTargetKey(backend.id, canonicalPath(targetDir), "shared", "alpha", workspaceID),
          })
        }

        // 3. A bound external session in (dirA, wrk_a) can still reconnect after refusal and succeeds.
        const opened = yield* SessionAcpExternal.openExternalSession({
          backendID: backend.id,
          sessionId: "shared",
        }).pipe(Effect.provide(layer))
        refuseExternalOnce = true
        const extRefused = yield* turn
          .run({
            backend,
            account: { key: "alpha" },
            cwd: dirA,
            sessionID: opened.session.id,
            agent: Agent.ID.make("build"),
            model: scopedModel,
            prior: [],
            current: [userMessage("external refused")],
          })
          .pipe(Effect.exit)
        expect(Exit.isFailure(extRefused)).toBe(true)

        yield* turn.run({
          backend,
          account: { key: "alpha" },
          cwd: dirA,
          sessionID: opened.session.id,
          agent: Agent.ID.make("build"),
          model: scopedModel,
          prior: [],
          current: [userMessage("external reconnect")],
        })
        expect(prompts.at(-1)?.resume).toBe("shared")
        expect(yield* kv.get(mappingKey(opened.session.id, backend.id))).toMatchObject({
          sessionId: "shared",
          targetKey: externalTargetKey(backend.id, canonicalPath(dirA), "shared", "alpha", wrkA),
        })
      }),
  )

  it.live("does not let a late refusal from an old workspace clear the new workspace Mapping after session move", () =>
    Effect.gen(function* () {
      const dir = (yield* tmpdirScoped()).path
      const sessions = yield* Session.Service
      const store = yield* SessionStore.Service
      const kv = yield* KV.Service
      const bus = yield* Bus.Service

      const wrkA = Workspace.ID.make("wrk_old")
      const wrkB = Workspace.ID.make("wrk_new")
      const p1Dispatched = Promise.withResolvers<void>()
      const p1Gate = Promise.withResolvers<{ stopReason: "refusal" }>()
      let steerQueued = true

      const backend: AcpBackend.Descriptor = {
        ...antigravityBackend,
        id: "late-refusal-move",
        name: "Late Refusal Move",
        providerID: ProviderSchema.ID.make("late-refusal-move"),
        flag: undefined,
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const closed = Promise.withResolvers<void>()
          return {
            sessionId: "shared-late",
            image: false,
            mcpServers: [],
            closed: closed.promise,
            close: async () => closed.resolve(),
            cancel: async () => {},
            select: async () => {},
            prompt: async (blocks, written) => {
              written?.()
              const text = blocks.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n")
              if (text.includes("first prompt in wrk_old")) {
                await client.sessionUpdate({
                  sessionId: "shared-late",
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    messageId: "m-1",
                    content: { type: "text", text: "A1 partial" },
                  } as never,
                })
                p1Dispatched.resolve()
                return await p1Gate.promise
              }
              await client.sessionUpdate({
                sessionId: "shared-late",
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "m-new",
                  content: { type: "text", text: `reply to ${text}` },
                } as never,
              })
              return { stopReason: "end_turn" as const }
            },
            steer: async (blocks, written) => {
              written?.()
              const text = blocks.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n")
              await client.sessionUpdate({
                sessionId: "shared-late",
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "m-2",
                  content: { type: "text", text: `reply to ${text}` },
                } as never,
              })
              return { stopReason: "end_turn" as const }
            },
          }
        },
      }
      const lateModel = ModelSchema.Ref.make({ providerID: backend.providerID, id: ModelSchema.ID.make("m1") })
      const turn = yield* SessionAcpTurn.make

      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(dir), workspaceID: wrkA },
        model: lateModel,
      })
      const steerMsg = userMessage("steer in wrk_old")

      // Turn 1 in wrk_old: RPC #1 stays pending while steered RPC #2 rolls over and completes the turn,
      // leaving segment 1 with provisionalTerminal = true and Mapping pointing to wrk_old.
      const turn1Fiber = yield* turn
        .run({
          backend,
          account: { key: "alpha" },
          cwd: dir,
          sessionID: session.id,
          agent: Agent.ID.make("build"),
          model: lateModel,
          prior: [],
          current: [userMessage("first prompt in wrk_old")],
          steer: () => {
            if (!steerQueued) return Effect.succeed(undefined)
            steerQueued = false
            return Effect.succeed([steerMsg])
          },
        })
        .pipe(Effect.forkChild)

      yield* Effect.promise(() => p1Dispatched.promise)
      // Wake the steer listener on the active turn.
      yield* bus.publish(SessionEvent.InboxEnqueued, {
        inboxID: steerMsg.id,
        sessionID: session.id,
        item: { type: "user", delivery: "steer", payload: { text: "steer in wrk_old" } },
      })
      yield* Fiber.join(turn1Fiber)

      const key = mappingKey(session.id, backend.id)
      const newTargetKey = externalTargetKey(backend.id, canonicalPath(dir), "shared-late", "alpha", wrkB)

      // Move session to wrk_new and complete a turn there using the same peer.sessionId & accountKey.
      yield* bus.publish(SessionEvent.Moved, {
        sessionID: session.id,
        projectID: session.projectID,
        location: { directory: AbsolutePath.make(dir), workspaceID: wrkB },
      })
      yield* turn.run({
        backend,
        account: { key: "alpha" },
        cwd: dir,
        sessionID: session.id,
        agent: Agent.ID.make("build"),
        model: lateModel,
        prior: [],
        current: [userMessage("prompt in wrk_new")],
      })
      const newMapping = yield* kv.get(key)
      expect(newMapping).toMatchObject({ sessionId: "shared-late", targetKey: newTargetKey })

      // Now let the late RPC #1 from wrk_old settle with a refusal.
      const lateFailed = yield* Deferred.make<void>()
      const unlisten = yield* bus.listen((event) => {
        if (event.type !== SessionEvent.Step.Failed.type) return Effect.void
        const data = event.data as {
          readonly sessionID?: string
          readonly native?: { readonly acpLateRefusal?: boolean }
        }
        if (data.sessionID === session.id && data.native?.acpLateRefusal === true) {
          return Deferred.succeed(lateFailed, undefined).pipe(Effect.asVoid)
        }
        return Effect.void
      })
      yield* Effect.addFinalizer(() => unlisten)

      p1Gate.resolve({ stopReason: "refusal" })
      yield* Deferred.await(lateFailed)

      // The new workspace's Mapping must remain intact (not wiped by the old workspace's late refusal).
      expect(yield* kv.get(key)).toEqual(newMapping)
      const assistants = (yield* store.context(session.id, "local")).filter((m) => m.type === "assistant")
      expect(assistants.some((a) => a.finish === "content-filter")).toBe(true)
    }),
  )

  it.live(
    "cleans up external binding, reverse target, and mapping via projector on delete while turn closes the live peer",
    () =>
      Effect.gen(function* () {
        const location = yield* Location.Service
        const dir = location.directory
        const sessions = yield* Session.Service
        const kv = yield* KV.Service

        let closedCount = 0
        const backend: AcpBackend.Descriptor = {
          ...antigravityBackend,
          id: "delete-cleanup",
          name: "Delete Cleanup",
          providerID: ProviderSchema.ID.make("delete-cleanup"),
          flag: undefined,
          loadTools: async () => antigravityTools,
          resolve: () => ({}),
          listSessions: async () => ({
            supportsList: true,
            sessions: [
              { sessionId: "ext-with-turn", cwd: dir },
              { sessionId: "ext-no-turn", cwd: dir },
            ],
          }),
          connect: async (_command, _cwd, client, _signal, resume) => {
            const closed = Promise.withResolvers<void>()
            const sessionId = resume?.sessionId ?? "ext-with-turn"
            return {
              sessionId,
              image: false,
              mcpServers: [],
              closed: closed.promise,
              close: async () => {
                closedCount += 1
                closed.resolve()
              },
              cancel: async () => {},
              select: async () => {},
              prompt: async (_blocks, written) => {
                written?.()
                await client.sessionUpdate({
                  sessionId,
                  update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "ok" } },
                })
                return { stopReason: "end_turn" as const }
              },
            }
          },
        }
        const delModel = ModelSchema.Ref.make({ providerID: backend.providerID, id: ModelSchema.ID.make("m1") })
        const runtimeLayer = Layer.mergeAll(
          AcpBackend.layer([backend]),
          Layer.succeed(
            Model.Service,
            Model.Service.of({
              available: () => Effect.succeed([ModelSchema.Info.default(backend.providerID, delModel.id)]),
            } as never),
          ),
        )

        // Case 1: Delete WITHOUT any SessionAcpTurn instance running -> projector alone removes binding & reverse index.
        const withoutTurn = yield* SessionAcpExternal.openExternalSession({
          backendID: backend.id,
          sessionId: "ext-no-turn",
        }).pipe(Effect.provide(runtimeLayer))
        const noTurnTarget = externalTargetKey(backend.id, canonicalPath(dir), "ext-no-turn")
        expect(yield* kv.get(externalBindingKey(withoutTurn.session.id))).toBeDefined()
        expect(yield* kv.get(noTurnTarget)).toBe(withoutTurn.session.id)
        yield* sessions.remove(withoutTurn.session.id)
        expect(yield* kv.get(externalBindingKey(withoutTurn.session.id))).toBeUndefined()
        expect(yield* kv.get(noTurnTarget)).toBeUndefined()

        // Case 2: Delete WITH an active SessionAcpTurn peer -> projector removes binding/reverse/mapping and turn closes peer.
        const turn = yield* SessionAcpTurn.make.pipe(Effect.provide(runtimeLayer))
        const withTurn = yield* SessionAcpExternal.openExternalSession({
          backendID: backend.id,
          sessionId: "ext-with-turn",
        }).pipe(Effect.provide(runtimeLayer))
        yield* turn.run({
          backend,
          cwd: dir,
          sessionID: withTurn.session.id,
          agent: Agent.ID.make("build"),
          model: delModel,
          prior: [],
          current: [userMessage("open peer")],
        })
        const withTurnTarget = externalTargetKey(backend.id, canonicalPath(dir), "ext-with-turn")
        expect(yield* kv.get(mappingKey(withTurn.session.id, backend.id))).toMatchObject({
          sessionId: "ext-with-turn",
          targetKey: withTurnTarget,
        })
        expect(closedCount).toBe(0)

        yield* sessions.remove(withTurn.session.id)
        for (let attempt = 0; attempt < 50 && closedCount === 0; attempt++) {
          yield* Effect.sleep("5 millis")
        }
        expect(closedCount).toBe(1)
        expect(yield* kv.get(externalBindingKey(withTurn.session.id))).toBeUndefined()
        expect(yield* kv.get(withTurnTarget)).toBeUndefined()
        expect(yield* kv.get(mappingKey(withTurn.session.id, backend.id))).toBeUndefined()
      }),
  )
})

describe("SessionTransfer external ACP cross-DB import", () => {
  const transferIt = testEffect(Layer.empty)

  transferIt.live("strips acpExternal metadata on cross-DB export/import so imported sessions continue normally", () =>
    Effect.gen(function* () {
      const dir = (yield* tmpdirScoped()).path
      const llm = TestLLM.layer({ fallback: TestLLM.text("continued after import", "done") })
      const backend: AcpBackend.Descriptor = {
        ...antigravityBackend,
        flag: undefined,
        loadTools: async () => antigravityTools,
      }
      const makeWorld = () =>
        AppNodeBuilder.build(
          LayerNode.group([
            AcpBackend.node,
            Agent.node,
            Bus.node,
            Database.node,
            Environment.node,
            FileAccess.node,
            Flag.node,
            KV.node,
            Location.node,
            LocationServiceMap.node,
            Model.node,
            Permission.node,
            Provider.node,
            Session.node,
            SessionExecution.node,
            SessionRunnerLLM.node,
            SessionStore.node,
            SessionTransfer.node,
            ShellSelect.node,
            Snapshot.node,
          ]),
          [
            Location.node.replace(Location.boundNode({ directory: AbsolutePath.make(dir) })),
            Flag.node.replace(Flag.testLayer([], { overrides: "acp_external_sessions" })),
            Watcher.node.replace(Watcher.configured({ enabled: false })),
            LayerNodePlatform.aiClient.replace(llm),
            AcpBackend.node.replace(AcpBackend.layer([backend])),
            SessionRunnerModel.node.replace(
              Layer.succeed(SessionRunnerModel.Service, {
                select: () =>
                  Effect.succeed({
                    info: ModelSchema.Info.default(ProviderSchema.ID.make("test"), ModelSchema.ID.make("test-model")),
                    variant: undefined,
                  }),
                resolve: () =>
                  Effect.succeed(
                    SessionRunnerModel.resolved(
                      languageModel({
                        id: "test-model",
                        provider: "test",
                        api: ChatCompletions.with({ baseURL: "https://api.openai.com/v1", metadataKey: "openai" }),
                      }),
                      {
                        capabilities: { tools: false, input: ["text"], output: ["text"] },
                        cost: [],
                        limit: { context: 200_000, output: 32_000 },
                      },
                    ),
                  ),
              }),
            ),
            offlineModels,
          ],
        )

      const modelLayer = Layer.succeed(
        Model.Service,
        Model.Service.of({
          available: () => Effect.succeed([ModelSchema.Info.default(ProviderSchema.ID.antigravity, model.id)]),
        } as never),
      )

      // World A: open an external ACP session, add unrelated metadata, and export it.
      const exported = yield* Effect.gen(function* () {
        const opened = yield* SessionAcpExternal.openExternalSession({
          backendID: backend.id,
          sessionId: "ext-export-1",
          title: "Exported external chat",
        }).pipe(Effect.provide(modelLayer))
        const sessions = yield* Session.Service
        yield* sessions.setMetadata({
          sessionID: opened.session.id,
          metadata: { ...opened.session.metadata, keepMe: "yes" },
        })
        const transfer = yield* SessionTransfer.Service
        return yield* transfer.export({ sessionID: opened.session.id })
      }).pipe(Effect.provide(makeWorld()))

      expect(exported.info.metadata?.acpExternal).toBeDefined()
      expect(exported.info.metadata?.keepMe).toBe("yes")

      // World B (fresh DB with no KV bindings): import and continue with an ordinary model.
      const continued = yield* Effect.gen(function* () {
        const transfer = yield* SessionTransfer.Service
        const sessions = yield* Session.Service
        const imported = yield* transfer.import({
          data: exported,
          location: { directory: AbsolutePath.make(dir) },
        })
        expect(imported.metadata?.acpExternal).toBeUndefined()
        expect(imported.metadata?.keepMe).toBe("yes")
        yield* sessions.switchModel({
          sessionID: imported.id,
          model: ModelSchema.Ref.make({
            providerID: ProviderSchema.ID.make("test"),
            id: ModelSchema.ID.make("test-model"),
          }),
        })
        yield* sessions.prompt({ sessionID: imported.id, text: "keep going" })
        yield* sessions.wait(imported.id)
        return yield* sessions.context(imported.id)
      }).pipe(Effect.provide(makeWorld()))

      const idle = continued.findLast((message) => message.type === "idle")
      expect(idle).toMatchObject({ type: "idle", outcome: "succeeded" })
      const assistant = continued.findLast((message) => message.type === "assistant")
      expect(assistant?.type).toBe("assistant")
      if (assistant?.type === "assistant") {
        expect(assistant.error).toBeUndefined()
        expect(JSON.stringify(assistant.content)).toContain("continued after import")
      }
    }),
  )
})
