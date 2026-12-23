import { describe, expect } from "bun:test"
import { eq } from "drizzle-orm"
import fs from "node:fs/promises"
import path from "path"
import { Context, Effect, Exit, Layer, Scope, Stream } from "effect"
import type { ChildProcess } from "effect/process"
import { AI } from "@opencode/ai/effect"
import { TestLLM } from "@opencode/ai/testing"
import { Agent } from "@opencode/core/agent"
import { Database } from "@opencode/core/database/database"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNodePlatform } from "@opencode/core/effect/app-node-platform"
import { Environment } from "@opencode/core/environment/index"
import { Flag } from "@opencode/core/flag"
import { Watcher } from "@opencode/core/filesystem/watcher"
import { KV } from "@opencode/core/kv"
import { KVTable } from "@opencode/core/kv/sql"
import { Bus } from "@opencode/core/bus"
import { SessionEvent } from "@opencode/core/session/event"
import { LocationServiceMap } from "@opencode/core/location-service-map"
import { Model } from "@opencode/core/model"
import { Permission } from "@opencode/core/permission"
import { PersistentPty } from "@opencode/core/persistent-pty"
import { Plugin } from "@opencode/core/plugin"
import { PluginHooks } from "@opencode/core/plugin/hooks"
import { Provider } from "@opencode/core/provider"
import { AbsolutePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import { AcpBackend } from "@opencode/core/session/acp/backend"
import { mappingKey, pendingKey, retryBoundaryKey, unsentSteerKey } from "@opencode/core/session/acp/mapping"
import { unmappedTools } from "@opencode/core/session/acp/tool"
import { SessionExecution } from "@opencode/core/session/execution"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionMessage } from "@opencode/core/session/message"
import { SessionRestart } from "@opencode/core/session/execution/restart"
import { SessionInboxTable, SessionTable } from "@opencode/core/session/sql"
import { Shell } from "@opencode/core/shell"
import { Snapshot } from "@opencode/core/snapshot"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { makeGlobalNode } from "@opencode/util/effect/app-node"
import { Global } from "@opencode/util/global"
import { recordingEnvironmentLayer } from "./fixture/environment"
import { initRepo } from "./fixture/git"
import { tempGlobalLayer } from "./fixture/global"
import { offlineModels } from "./fixture/models"
import { fakeDaemon } from "./fixture/persistent-pty-daemon"
import { tmpdirScoped } from "./fixture/tmpdir"
import { testEffect } from "./lib/effect"
import { permissionLayer } from "./lib/permission"

const it = testEffect(tempGlobalLayer)

const PROVIDER_ID = Provider.ID.make("test-acp")
const MODEL_ID = Model.ID.make("fake-acp-model")

const registerAcpModel = (services: ReturnType<LocationServiceMap.Interface["get"]>, scope: Scope.Scope) =>
  Provider.Service.use((providers) =>
    providers.transform((editor) =>
      editor.add({
        info: {
          id: PROVIDER_ID,
          name: "Test ACP",
          activation: "enabled",
          package: "",
        },
        models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
      }),
    ),
  ).pipe(Effect.provide(services), Scope.provide(scope))

const makeWorld = Effect.gen(function* () {
  const daemon = yield* fakeDaemon()
  const root = (yield* tmpdirScoped()).path
  const data = path.join(root, "data")
  const global = Global.layerWith({
    data,
    cache: path.join(root, "cache"),
    config: path.join(root, "config"),
    state: path.join(root, "state"),
    tmp: path.join(root, "tmp"),
    bin: path.join(root, "cache", "bin"),
    log: path.join(data, "log"),
    repos: path.join(data, "repos"),
  })
  const database = yield* Layer.build(Database.layer())
  const llm = yield* Layer.build(TestLLM.layer({ fallback: TestLLM.text("Done", "done") }))
  const project = (yield* tmpdirScoped()).path
  const spawns: ChildProcess.Command[] = []
  const server = (scope: Scope.Scope, backend: AcpBackend.Descriptor, extraOverrides: LayerNode.Replacements = []) =>
    Layer.buildWithScope(
      AppNodeBuilder.build(
        LayerNode.group([
          Bus.node,
          KV.node,
          PersistentPty.node,
          Shell.daemonNode,
          Session.node,
          SessionExecution.node,
          SessionInbox.node,
          LocationServiceMap.node,
          SessionRestart.node,
        ]),
        [
          Global.node.replace(global),
          Database.node.replace(Layer.succeedContext(database)),
          LayerNodePlatform.aiClient.replace(Layer.succeedContext(Context.pick(AI.Service)(llm))),
          PersistentPty.node.replace(PersistentPty.configured(daemon.options)),
          Environment.node.replace(recordingEnvironmentLayer(spawns)),
          Permission.node.replace(permissionLayer()),
          Watcher.node.replace(Watcher.configured({ enabled: false })),
          AcpBackend.node.replace(AcpBackend.layer([backend])),
          offlineModels,
          ...extraOverrides,
        ],
      ),
      scope,
    )
  return { database: Context.get(database, Database.Service), project, server }
})

const promptText = (blocks: ReadonlyArray<{ readonly type: string; readonly text?: string }>) =>
  blocks
    .filter((block): block is { type: "text"; text: string } => block.type === "text" && typeof block.text === "string")
    .map((block) => block.text)
    .join("\n")

describe("ACP shutdown and restart recovery", () => {
  const shutdownAtFence = (cancel: boolean) =>
    Effect.gen(function* () {
      const { project, server } = yield* makeWorld
      const started = Promise.withResolvers<void>()
      const recovered = Promise.withResolvers<void>()
      const fenced = Promise.withResolvers<void>()
      const stopped = Promise.withResolvers<never>()
      const calls: string[] = []
      let blocked = false
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Test ACP",
        providerID: PROVIDER_ID,
        command: ["test-acp"],
        loadTools: async () => unmappedTools,
        resolve: () => ({}),
        connect: async () => ({
          sessionId: "steer-recovery",
          image: false,
          mcpServers: [],
          closed: new Promise<void>(() => {}),
          permissionPending: () => {
            if (blocked) fenced.resolve()
            return blocked
          },
          prompt: async (blocks, written) => {
            calls.push(promptText(blocks))
            written?.()
            if (calls.length > 1) {
              recovered.resolve()
              return { stopReason: "end_turn" }
            }
            started.resolve()
            return stopped.promise
          },
          steer: async () => {
            calls.push("unexpected dispatch")
            return { stopReason: "end_turn" }
          },
          cancel: async () => {},
          close: async () => stopped.reject(new Error("peer stopped")),
        }),
      }
      const first = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
      const one = yield* server(first, backend, [
        Flag.node.replace(Flag.testLayer([], { overrides: "acp_mid_turn_steer" })),
      ])
      const sessions = Context.get(one, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Steer recovery",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* registerAcpModel(services, first)
      yield* sessions.prompt({ sessionID: session.id, text: "first request" })
      yield* Effect.promise(() => started.promise)
      const unlisten = yield* Context.get(one, Bus.Service).listen((event) => {
        if (event.type === SessionEvent.InboxDelivered.type) blocked = true
        return Effect.void
      })
      yield* sessions.prompt({ sessionID: session.id, text: "new direction", delivery: "steer" })
      yield* Effect.promise(() => fenced.promise)
      yield* unlisten
      if (cancel) {
        const execution = Context.get(one, SessionExecution.Service)
        if (!execution.beginShutdown) throw new Error("Missing shutdown hook")
        yield* execution.beginShutdown
        expect(yield* execution.interrupt(session.id)).toBe(true)
        yield* sessions.wait(session.id)
      }
      yield* Scope.close(first, Exit.void)
      expect(calls).toHaveLength(1)

      blocked = false
      const second = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
      const two = yield* server(second, backend)
      const resumed = Context.get(two, Session.Service)
      const next = Context.get(two, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(next))
      yield* registerAcpModel(next, second)
      const kv = Context.get(two, KV.Service)
      const key = unsentSteerKey(session.id)
      expect((yield* kv.get(key)) !== undefined).toBe(!cancel)
      yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
      if (cancel) yield* resumed.prompt({ sessionID: session.id, text: "fresh request" })
      yield* Effect.promise(() => recovered.promise)
      yield* resumed.wait(session.id)
      expect(calls).toHaveLength(2)
      expect(calls[1]).toContain(cancel ? "fresh request" : "new direction")
      expect(yield* kv.get(key)).toBeUndefined()
    })

  it.live("recovers only the unsent steer after shutdown at the permission fence", () => shutdownAtFence(false))
  it.live("honors user cancellation during shutdown at the permission fence", () => shutdownAtFence(true))

  it.live(
    "classifies peer SIGKILL during server shutdown as interrupted and preserves claim without re-running mid-turn prompt",
    () =>
      Effect.gen(function* () {
        const { database, project, server } = yield* makeWorld
        let promptCalls = 0
        const promptStarted = Promise.withResolvers<void>()
        const killPeer = Promise.withResolvers<never>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, _client, signal) => {
            signal.addEventListener(
              "abort",
              () => {
                killPeer.reject(new Error("ACP agent exited (SIGKILL)"))
              },
              { once: true },
            )
            return {
              sessionId: "acp-midturn-1",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, onWritten) => {
                promptCalls++
                onWritten?.()
                promptStarted.resolve()
                return await killPeer.promise
              },
              cancel: async () => {},
              close: async () => {
                killPeer.reject(new Error("ACP agent exited (SIGKILL)"))
              },
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessions = Context.get(one, Session.Service)
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Mid-turn shutdown test",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const firstServices = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(firstServices))
        yield* registerAcpModel(firstServices, first)

        yield* sessions.prompt({ sessionID: session.id, text: "mid-turn work" })
        yield* Effect.promise(() => promptStarted.promise)

        yield* Scope.close(first, Exit.void)

        const row = yield* database.db
          .select({ suspended: SessionTable.time_suspended })
          .from(SessionTable)
          .where(eq(SessionTable.id, session.id))
          .get()
        expect(row?.suspended).not.toBeNull()

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const resumed = Context.get(two, Session.Service)
        const secondServices = Context.get(two, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(secondServices))
        yield* registerAcpModel(secondServices, second)

        const beforeBoot = yield* resumed.context(session.id)
        const midTurnAssistant = beforeBoot.findLast((message) => message.type === "assistant")
        expect(midTurnAssistant?.error).toEqual({ type: "aborted", message: "Step interrupted" })

        yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* resumed.wait(session.id)

        expect(promptCalls).toBe(1)
        const afterRow = yield* database.db
          .select({ suspended: SessionTable.time_suspended })
          .from(SessionTable)
          .where(eq(SessionTable.id, session.id))
          .get()
        expect(afterRow?.suspended).toBeNull()
      }),
    30_000,
  )

  it.live(
    "preserves checkpoint, recovers an undispatched prompt on boot, and keeps native peer continuity on the next turn",
    () =>
      Effect.gen(function* () {
        const { database, project, server } = yield* makeWorld
        let connectCalls = 0
        let promptCalls = 0
        let failNextConnect = false
        const resumedFrom: Array<string | undefined> = []
        const receivedPrompts: string[] = []
        const secondConnectStarted = Promise.withResolvers<void>()
        const blockSecondConnect = Promise.withResolvers<never>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, signal, resume) => {
            connectCalls++
            resumedFrom.push(resume?.sessionId)
            if (failNextConnect) {
              failNextConnect = false
              secondConnectStarted.resolve()
              signal.addEventListener(
                "abort",
                () => {
                  blockSecondConnect.reject(new Error("ACP agent exited (SIGKILL)"))
                },
                { once: true },
              )
              return await blockSecondConnect.promise
            }
            const id = resume?.sessionId ?? `acp-peer-${connectCalls}`
            return {
              sessionId: id,
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                promptCalls++
                onWritten?.()
                const text = promptText(blocks)
                receivedPrompts.push(text)
                await client.sessionUpdate({
                  sessionId: id,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: `REPLY_${promptCalls}:${id}` },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessions = Context.get(one, Session.Service)
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Pre-dispatch recovery test",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const firstServices = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(firstServices))
        yield* registerAcpModel(firstServices, first)

        yield* sessions.prompt({ sessionID: session.id, text: "turn one" })
        yield* sessions.wait(session.id)
        expect(promptCalls).toBe(1)
        const savedAfterTurnOne = yield* Context.get(one, KV.Service).get(mappingKey(session.id, backend.id))
        expect(savedAfterTurnOne).toBeDefined()

        // Close server 1 so server 2 must reconnect on turn 2, then shut down server 2 during connect.
        yield* Scope.close(first, Exit.void)

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const sessionsTwo = Context.get(two, Session.Service)
        const secondServices = Context.get(two, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(secondServices))
        yield* registerAcpModel(secondServices, second)

        failNextConnect = true
        yield* sessionsTwo.prompt({ sessionID: session.id, text: "turn two" })
        yield* Effect.promise(() => secondConnectStarted.promise)

        yield* Scope.close(second, Exit.void)

        const savedAfterShutdown = yield* Context.get(two, KV.Service).get(mappingKey(session.id, backend.id))
        expect(savedAfterShutdown).toEqual(savedAfterTurnOne)
        const row = yield* database.db
          .select({ suspended: SessionTable.time_suspended })
          .from(SessionTable)
          .where(eq(SessionTable.id, session.id))
          .get()
        expect(row?.suspended).not.toBeNull()

        // Server 3 boots, recovers turn 2 by resuming the saved peer, then turn 3 reuses it without rebuilding.
        const third = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(third, Exit.void))
        const three = yield* server(third, backend)
        const sessionsThree = Context.get(three, Session.Service)
        const thirdServices = Context.get(three, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(thirdServices))
        yield* registerAcpModel(thirdServices, third)

        const beforeBootMessages = yield* sessionsThree.context(session.id)
        expect(beforeBootMessages.filter((message) => message.type === "assistant")).toHaveLength(1)

        yield* Context.get(three, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsThree.wait(session.id)

        expect(promptCalls).toBe(2)
        expect(receivedPrompts[1]).toContain("turn two")
        expect(receivedPrompts[1]).not.toContain("The server restarted while you were working.")

        // Close server 3 and boot server 4 to prove the recovered checkpoint resumes cleanly on turn 3.
        yield* Scope.close(third, Exit.void)

        const fourth = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(fourth, Exit.void))
        const four = yield* server(fourth, backend)
        const sessionsFour = Context.get(four, Session.Service)
        const fourthServices = Context.get(four, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(fourthServices))
        yield* registerAcpModel(fourthServices, fourth)

        yield* sessionsFour.prompt({ sessionID: session.id, text: "turn three" })
        yield* sessionsFour.wait(session.id)

        expect(promptCalls).toBe(3)
        expect(resumedFrom.at(-1)).toBe("acp-peer-1")
        expect(receivedPrompts[2]).toContain("turn three")
        expect(receivedPrompts[2]).not.toContain("turn two")
      }),
    30_000,
  )

  it.live(
    "recovers an undispatched prompt alongside both context-only and eligible steers without losing or demoting it",
    () =>
      Effect.gen(function* () {
        for (const kind of ["context-steer", "eligible-steer"] as const) {
          const { project, server } = yield* makeWorld
          let promptCalls = 0
          let failNextConnect = false
          const receivedPrompts: string[] = []
          const connectStarted = Promise.withResolvers<void>()
          const blockConnect = Promise.withResolvers<never>()

          const backend: AcpBackend.Descriptor = {
            id: "test-acp",
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            connect: async (_command, _cwd, client, signal) => {
              if (failNextConnect) {
                failNextConnect = false
                connectStarted.resolve()
                signal.addEventListener("abort", () => blockConnect.reject(new Error("ACP agent exited (SIGKILL)")), {
                  once: true,
                })
                return await blockConnect.promise
              }
              return {
                sessionId: `acp-${kind}`,
                image: false,
                mcpServers: [],
                closed: new Promise<void>(() => {}),
                prompt: async (blocks, onWritten) => {
                  promptCalls++
                  onWritten?.()
                  receivedPrompts.push(promptText(blocks))
                  await client.sessionUpdate({
                    sessionId: `acp-${kind}`,
                    update: {
                      sessionUpdate: "agent_message_chunk",
                      content: { type: "text", text: `OK_${promptCalls}` },
                    },
                  })
                  return { stopReason: "end_turn" }
                },
                cancel: async () => {},
                close: async () => {},
              }
            },
          }

          const first = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
          const one = yield* server(first, backend)
          const sessionsOne = Context.get(one, Session.Service)
          const session = yield* sessionsOne.create({
            location: { directory: AbsolutePath.make(project) },
            title: `Steer recovery ${kind}`,
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
          yield* registerAcpModel(servicesOne, first)

          yield* sessionsOne.prompt({ sessionID: session.id, text: "turn one" })
          yield* sessionsOne.wait(session.id)
          yield* Scope.close(first, Exit.void)

          const second = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
          const two = yield* server(second, backend)
          const sessionsTwo = Context.get(two, Session.Service)
          const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
          yield* registerAcpModel(servicesTwo, second)

          failNextConnect = true
          yield* sessionsTwo.prompt({ sessionID: session.id, text: "ORIGINAL_TURN_TWO" })
          yield* Effect.promise(() => connectStarted.promise)

          // Enqueue a steer while turn two is blocked in connect.
          if (kind === "context-steer") {
            yield* sessionsTwo.synthetic({ sessionID: session.id, text: "CONTEXT_STEER_NOTE", resume: false })
          } else {
            yield* sessionsTwo.prompt({
              sessionID: session.id,
              text: "ELIGIBLE_STEER_NOTE",
              delivery: "steer",
              resume: false,
            })
          }
          yield* Scope.close(second, Exit.void)

          const third = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(third, Exit.void))
          const three = yield* server(third, backend)
          const sessionsThree = Context.get(three, Session.Service)
          const servicesThree = Context.get(three, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesThree))
          yield* registerAcpModel(servicesThree, third)

          yield* Context.get(three, SessionRestart.Service).resumeSuspendedSessions
          yield* Effect.yieldNow
          yield* sessionsThree.wait(session.id)

          expect(promptCalls).toBe(2)
          expect(receivedPrompts[1]).toContain("ORIGINAL_TURN_TWO")
          expect(receivedPrompts[1]).toContain(kind === "context-steer" ? "CONTEXT_STEER_NOTE" : "ELIGIBLE_STEER_NOTE")
          expect(receivedPrompts[1]).not.toContain("Do not execute past requests")
        }
      }),
    30_000,
  )

  it.live(
    "recovers an undispatched waking synthetic input without requiring background-job metadata",
    () =>
      Effect.gen(function* () {
        const { project, server } = yield* makeWorld
        let promptCalls = 0
        let failNextConnect = true
        const receivedPrompts: string[] = []
        const connectStarted = Promise.withResolvers<void>()
        const blockConnect = Promise.withResolvers<never>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, signal) => {
            if (failNextConnect) {
              failNextConnect = false
              connectStarted.resolve()
              signal.addEventListener("abort", () => blockConnect.reject(new Error("ACP agent exited (SIGKILL)")), {
                once: true,
              })
              return await blockConnect.promise
            }
            return {
              sessionId: "acp-synthetic-wake",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                promptCalls++
                onWritten?.()
                receivedPrompts.push(promptText(blocks))
                await client.sessionUpdate({
                  sessionId: "acp-synthetic-wake",
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "SYNTHETIC_OK" },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessionsOne = Context.get(one, Session.Service)
        const session = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Waking synthetic recovery",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
        yield* registerAcpModel(servicesOne, first)

        yield* sessionsOne.synthetic({ sessionID: session.id, text: "HTTP_SYNTHETIC_ANSWER", result: true })
        yield* Effect.promise(() => connectStarted.promise)
        yield* Scope.close(first, Exit.void)

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const sessionsTwo = Context.get(two, Session.Service)
        const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
        yield* registerAcpModel(servicesTwo, second)

        yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsTwo.wait(session.id)

        expect(promptCalls).toBe(1)
        expect(receivedPrompts[0]).toContain("HTTP_SYNTHETIC_ANSWER")
      }),
    30_000,
  )

  it.live(
    "preserves the claim on outer server beginShutdown while keeping healthy-server peer SIGKILL fatal",
    () =>
      Effect.gen(function* () {
        // Case 1: Outer server calls beginShutdown before peer dies (Location scope still open).
        {
          const { database, project, server } = yield* makeWorld
          const promptStarted = Promise.withResolvers<void>()
          const killPeer = Promise.withResolvers<never>()
          const backend: AcpBackend.Descriptor = {
            id: "test-acp",
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            connect: async () => ({
              sessionId: "acp-outer-teardown",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, onWritten) => {
                onWritten?.()
                promptStarted.resolve()
                return await killPeer.promise
              },
              cancel: async () => {},
              close: async () => {},
            }),
          }

          const scope = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
          const srv = yield* server(scope, backend)
          const sessions = Context.get(srv, Session.Service)
          const execution = Context.get(srv, SessionExecution.Service)
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(project) },
            title: "Outer teardown test",
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const services = Context.get(srv, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
          yield* registerAcpModel(services, scope)

          yield* sessions.prompt({ sessionID: session.id, text: "outer shutdown work" })
          yield* Effect.promise(() => promptStarted.promise)

          // ServerProcess.beginStopping marks execution shutting down before child resources close.
          yield* execution.beginShutdown ?? Effect.void
          killPeer.reject(new Error("ACP agent exited (SIGKILL)"))
          yield* sessions.wait(session.id)

          const row = yield* database.db
            .select({ suspended: SessionTable.time_suspended })
            .from(SessionTable)
            .where(eq(SessionTable.id, session.id))
            .get()
          expect(row?.suspended).not.toBeNull()
          const assistant = (yield* sessions.context(session.id)).findLast((message) => message.type === "assistant")
          expect(assistant?.error).toEqual({ type: "aborted", message: "Step interrupted" })
        }

        // Case 2 (negative): Independent peer SIGKILL while server is healthy stays fatal and releases the claim.
        {
          const { database, project, server } = yield* makeWorld
          const promptStarted = Promise.withResolvers<void>()
          const killPeer = Promise.withResolvers<never>()
          const backend: AcpBackend.Descriptor = {
            id: "test-acp",
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            connect: async () => ({
              sessionId: "acp-healthy-crash",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, onWritten) => {
                onWritten?.()
                promptStarted.resolve()
                return await killPeer.promise
              },
              cancel: async () => {},
              close: async () => {},
            }),
          }

          const scope = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
          const srv = yield* server(scope, backend)
          const sessions = Context.get(srv, Session.Service)
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(project) },
            title: "Healthy crash test",
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const services = Context.get(srv, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
          yield* registerAcpModel(services, scope)

          yield* sessions.prompt({ sessionID: session.id, text: "healthy crash work" })
          yield* Effect.promise(() => promptStarted.promise)

          killPeer.reject(new Error("ACP agent exited (SIGKILL)"))
          yield* sessions.wait(session.id)

          const row = yield* database.db
            .select({ suspended: SessionTable.time_suspended })
            .from(SessionTable)
            .where(eq(SessionTable.id, session.id))
            .get()
          expect(row?.suspended).toBeNull()
          const assistant = (yield* sessions.context(session.id)).findLast((message) => message.type === "assistant")
          expect(assistant?.error).toEqual({ type: "unknown", message: "Test ACP: ACP agent exited (SIGKILL)" })
        }
      }),
    30_000,
  )

  it.live(
    "commits pending marker atomically with inbox delivery and clears it on user stop before acp.run",
    () =>
      Effect.gen(function* () {
        // Case 1: Shutdown immediately after inbox promotion (during model resolution, before acp.run)
        // recovers a 2-item batch [context steer, waking synthetic] atomically.
        {
          const { project, server } = yield* makeWorld
          let promptCalls = 0
          const receivedPrompts: string[] = []
          const resolveStarted = Promise.withResolvers<void>()
          const releaseResolve = Promise.withResolvers<void>()

          const backend: AcpBackend.Descriptor = {
            id: "test-acp",
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            connect: async (_command, _cwd, client) => ({
              sessionId: "acp-atomic-commit",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                promptCalls++
                onWritten?.()
                receivedPrompts.push(promptText(blocks))
                await client.sessionUpdate({
                  sessionId: "acp-atomic-commit",
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "ATOMIC_OK" },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }),
          }

          const first = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
          const one = yield* server(first, backend)
          const sessionsOne = Context.get(one, Session.Service)
          const session = yield* sessionsOne.create({
            location: { directory: AbsolutePath.make(project) },
            title: "Atomic inbox commit test",
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
          yield* registerAcpModel(servicesOne, first)
          yield* PluginHooks.Service.use((hooks) =>
            hooks.register("session", "experimental.model.resolve", (input) =>
              Effect.gen(function* () {
                resolveStarted.resolve()
                yield* Effect.promise(() => releaseResolve.promise)
                return input
              }),
            ),
          ).pipe(Effect.provide(servicesOne), Scope.provide(first))

          // Enqueue a context-only steer + waking synthetic together as one steered batch.
          yield* sessionsOne.synthetic({ sessionID: session.id, text: "BATCH_CONTEXT", resume: false })
          yield* sessionsOne.synthetic({ sessionID: session.id, text: "BATCH_WAKING", result: true })
          yield* Effect.promise(() => resolveStarted.promise)

          // Even before acp.run starts, $pending is already durably written by the InboxDelivered commit.
          expect(yield* Context.get(one, KV.Service).get(pendingKey(session.id))).toBeDefined()

          yield* Scope.close(first, Exit.void)

          const second = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
          const two = yield* server(second, backend)
          const sessionsTwo = Context.get(two, Session.Service)
          const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
          yield* registerAcpModel(servicesTwo, second)

          yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
          yield* Effect.yieldNow
          yield* sessionsTwo.wait(session.id)

          expect(promptCalls).toBe(1)
          // Assert both items appear as current input, not under prior history.
          expect(receivedPrompts[0]).not.toContain("Do not execute past requests")
          expect(receivedPrompts[0]).toContain("BATCH_CONTEXT")
          expect(receivedPrompts[0]).toContain("BATCH_WAKING")
        }

        // Case 1b: Real llm.ts partial mixed-batch crash (item 0 PARTIAL_CONTEXT commits via real
        // recordPending; item 1 PARTIAL_WAKING fails to commit and stays in inbox). Verify both:
        // - surviving waking item recovers BOTH in current input;
        // - cancelled waking item dispatches ZERO prompts and clears $pending.
        for (const outcome of ["survives", "cancelled"] as const) {
          const { database, project, server } = yield* makeWorld
          let promptCalls = 0
          const receivedPrompts: string[] = []

          const backend: AcpBackend.Descriptor = {
            id: "test-acp",
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            connect: async (_command, _cwd, client) => ({
              sessionId: `acp-partial-${outcome}`,
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                onWritten?.()
                const text = promptText(blocks)
                const isCompaction = text.includes("summarize the conversation above")
                if (!isCompaction) {
                  promptCalls++
                  receivedPrompts.push(text)
                }
                await client.sessionUpdate({
                  sessionId: `acp-partial-${outcome}`,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: isCompaction ? "PARTIAL_COMPACT_OK" : "PARTIAL_OK" },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }),
          }

          const first = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
          const wakingID = SessionMessage.ID.create()
          // Let real llm.ts pass its real recordPending into SessionInbox.promote, commit item 0
          // (PARTIAL_CONTEXT + { firstID, eligibleID }), then interrupt as shutdown before item 1.
          let triggerShutdown: Effect.Effect<void> = Effect.void
          const crashMidBatch = SessionInbox.node.replace(
            makeGlobalNode({
              service: SessionInbox.Service,
              deps: [Database.node, Bus.node],
              layer: Layer.effect(
                SessionInbox.Service,
                Effect.gen(function* () {
                  const real = yield* SessionInbox.Service
                  return {
                    ...real,
                    promote: (id, scope, defer, onCommit, options) =>
                      real.promote(
                        id,
                        scope,
                        defer,
                        onCommit
                          ? (item, batch) =>
                              item.id === wakingID
                                ? triggerShutdown.pipe(Effect.andThen(Effect.interrupt))
                                : onCommit(item, batch)
                          : undefined,
                        options,
                      ),
                  }
                }),
              ).pipe(Layer.provide(SessionInbox.layer)),
            }),
          )
          const one = yield* server(first, backend, [crashMidBatch])
          triggerShutdown = Context.get(one, SessionExecution.Service).beginShutdown ?? Effect.void
          const sessionsOne = Context.get(one, Session.Service)
          const session = yield* sessionsOne.create({
            location: { directory: AbsolutePath.make(project) },
            title: `Partial mixed batch (${outcome})`,
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
          yield* registerAcpModel(servicesOne, first)

          yield* sessionsOne.synthetic({ sessionID: session.id, text: "PARTIAL_CONTEXT", resume: false })
          yield* sessionsOne.synthetic({
            id: wakingID,
            sessionID: session.id,
            text: "PARTIAL_WAKING",
            result: true,
          })
          yield* sessionsOne.wait(session.id)

          // Real llm.ts committed item 0 + { firstID, eligibleID } and preserved the claim on shutdown.
          expect(yield* Context.get(one, KV.Service).get(pendingKey(session.id))).toMatchObject({
            eligibleID: wakingID,
          })
          const rowMidBatch = yield* database.db
            .select({ suspended: SessionTable.time_suspended })
            .from(SessionTable)
            .where(eq(SessionTable.id, session.id))
            .get()
          expect(rowMidBatch?.suspended).not.toBeNull()
          // Admit a steered manual compaction before server 2 boots so compaction is waiting at restart.
          yield* Context.get(one, SessionInbox.Service).admitCompaction({
            id: SessionMessage.ID.create(),
            sessionID: session.id,
            delivery: "steer",
          })
          if (outcome === "cancelled") {
            yield* Context.get(one, SessionInbox.Service).cancel({ id: wakingID, sessionID: session.id })
          }
          yield* Scope.close(first, Exit.void)

          const second = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
          const two = yield* server(second, backend)
          const sessionsTwo = Context.get(two, Session.Service)
          const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
          yield* registerAcpModel(servicesTwo, second)

          yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
          yield* Effect.yieldNow
          yield* sessionsTwo.wait(session.id)

          const allAfter = yield* sessionsTwo.messages({ sessionID: session.id, order: "asc", limit: 20 })
          expect(allAfter.some((message) => message.type === "compaction")).toBe(true)
          if (outcome === "survives") {
            expect(promptCalls).toBe(1)
            const currentTail = receivedPrompts[0]?.split("The new user request follows.").at(-1) ?? receivedPrompts[0]
            expect(currentTail).not.toContain("Do not execute past requests")
            expect(currentTail).toContain("PARTIAL_CONTEXT")
            expect(currentTail).toContain("PARTIAL_WAKING")
          } else {
            expect(promptCalls).toBe(0)
            expect(yield* Context.get(two, KV.Service).get(pendingKey(session.id))).toBeUndefined()
          }
        }

        // Case 2: User stop during model resolution (after $pending was written, before acp.run)
        // clears $pending so a subsequent turn does not replay the stopped prompt.
        {
          const { project, server } = yield* makeWorld
          let blockResolve = true
          const receivedPrompts: string[] = []
          const resolveStarted = Promise.withResolvers<void>()

          const backend: AcpBackend.Descriptor = {
            id: "test-acp",
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            connect: async (_command, _cwd, client) => ({
              sessionId: "acp-user-stop",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                onWritten?.()
                receivedPrompts.push(promptText(blocks))
                await client.sessionUpdate({
                  sessionId: "acp-user-stop",
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "NEXT_OK" },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }),
          }

          const scope = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
          const srv = yield* server(scope, backend)
          const sessions = Context.get(srv, Session.Service)
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(project) },
            title: "User stop pre-acp test",
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const services = Context.get(srv, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
          yield* registerAcpModel(services, scope)
          yield* PluginHooks.Service.use((hooks) =>
            hooks.register("session", "experimental.model.resolve", (input) =>
              Effect.gen(function* () {
                if (blockResolve) {
                  blockResolve = false
                  resolveStarted.resolve()
                  yield* Effect.never
                }
                return input
              }),
            ),
          ).pipe(Effect.provide(services), Scope.provide(scope))

          yield* sessions.prompt({ sessionID: session.id, text: "STOPPED_PROMPT" })
          yield* Effect.promise(() => resolveStarted.promise)
          expect(yield* Context.get(srv, KV.Service).get(pendingKey(session.id))).toBeDefined()

          yield* sessions.interrupt(session.id)
          yield* sessions.wait(session.id)

          // User stop retired the claim and cleared $pending atomically.
          expect(yield* Context.get(srv, KV.Service).get(pendingKey(session.id))).toBeUndefined()

          yield* sessions.prompt({ sessionID: session.id, text: "NEXT_TURN" })
          yield* sessions.wait(session.id)

          expect(receivedPrompts).toHaveLength(1)
          // NEXT_TURN is the only current prompt; STOPPED_PROMPT is only in prior history if rebuilt.
          const currentTail = receivedPrompts[0]?.split("The new user request follows.").at(-1) ?? receivedPrompts[0]
          expect(currentTail).toContain("NEXT_TURN")
          expect(currentTail).not.toContain("STOPPED_PROMPT")
        }
      }),
    30_000,
  )

  it.live("fails file revert closed when restart settles a written retry before its boundary cleanup", () =>
    Effect.gen(function* () {
      const { project, server } = yield* makeWorld
      yield* Effect.promise(() => initRepo(project))
      const priorPath = path.join(project, "prior.txt")
      const currentPath = path.join(project, "current-only.txt")
      yield* Effect.promise(() => fs.writeFile(priorPath, "before\n"))
      yield* Effect.promise(async () => {
        const add = Bun.spawn(["git", "add", "prior.txt"], { cwd: project })
        await add.exited
        const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
        await commit.exited
      })

      let connects = 0
      let blockedKey = ""
      let crashed = false
      const retryRemoveBlocked = Promise.withResolvers<void>()
      const releaseRetryRemove = Promise.withResolvers<void>()
      const currentEdited = Promise.withResolvers<void>()
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Test ACP",
        providerID: PROVIDER_ID,
        command: ["test-acp"],
        loadTools: async () => unmappedTools,
        resolve: () => ({}),
        noticePrefix: "⚠",
        detectQuotaBanner: (text) => (text === "⚠ quota reached" ? text : undefined),
        connect: async (_command, _cwd, client) => {
          const which = ++connects
          const sessionId = `retry-written-crash-${which}`
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              if (which === 1) {
                await fs.writeFile(priorPath, "attempt-one\n")
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "⚠ quota reached" },
                  },
                })
                return { stopReason: "end_turn" as const }
              }
              await fs.writeFile(currentPath, "attempt-two-only\n")
              currentEdited.resolve()
              return new Promise<never>(() => {})
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const blockRetryRemove = KV.node.replace(
        KV.node.mapLayer((base) =>
          Layer.effect(
            KV.Service,
            Effect.map(KV.Service, (kv) => ({
              ...kv,
              remove: (key: string) =>
                key === blockedKey
                  ? Effect.sync(() => retryRemoveBlocked.resolve()).pipe(
                      Effect.andThen(Effect.promise(() => releaseRetryRemove.promise)),
                    )
                  : kv.remove(key),
            })),
          ).pipe(Layer.provide(base)),
        ),
      )
      const dropCrashTerminal = Bus.node.replace(
        Bus.node.mapLayer((base) =>
          Layer.effect(
            Bus.Service,
            Effect.map(Bus.Service, (bus) => ({
              ...bus,
              publish: (definition, data, options) =>
                crashed && definition.type === SessionEvent.Step.Failed.type
                  ? Effect.interrupt
                  : bus.publish(definition, data, options),
              publishAll: (events) =>
                crashed && events.some(([definition]) => definition.type === SessionEvent.Step.Failed.type)
                  ? Effect.interrupt
                  : bus.publishAll(events),
            })),
          ).pipe(Layer.provide(base)),
        ),
      )

      const first = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
      const one = yield* server(first, backend, [blockRetryRemove, dropCrashTerminal])
      const sessionsOne = Context.get(one, Session.Service)
      const session = yield* sessionsOne.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Written retry crash before boundary cleanup",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      blockedKey = retryBoundaryKey(session.id)
      const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
      yield* registerAcpModel(servicesOne, first)
      yield* PluginHooks.Service.use((hooks) =>
        hooks.register("session", "retry", (event) =>
          Effect.sync(() => {
            if (event.decision.retry) return
            event.decision = { retry: true, delay: 0 }
          }),
        ),
      ).pipe(Effect.provide(servicesOne), Scope.provide(first))

      const prompt = yield* sessionsOne.prompt({ sessionID: session.id, text: "edit across crash" })
      yield* Effect.promise(() => Promise.all([retryRemoveBlocked.promise, currentEdited.promise]))
      expect(yield* Context.get(one, KV.Service).get(blockedKey)).toBeDefined()
      crashed = true
      yield* Context.get(one, SessionExecution.Service).beginShutdown ?? Effect.void
      releaseRetryRemove.resolve()
      yield* Scope.close(first, Exit.void)

      const second = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
      const two = yield* server(second, backend)
      const sessionsTwo = Context.get(two, Session.Service)
      const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
      yield* registerAcpModel(servicesTwo, second)
      yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
      yield* Effect.yieldNow
      yield* Context.get(two, SessionExecution.Service).awaitIdle(session.id).pipe(Effect.timeout("5 seconds"))
      const recovered = (yield* sessionsTwo.context(session.id)).findLast((message) => message.type === "assistant")
      expect(recovered?.type === "assistant" ? recovered.native?.acpRetryRecoveryUnverified : undefined).toBe(true)

      const failure = yield* Effect.flip(
        sessionsTwo.revert.stage({ sessionID: session.id, messageID: prompt.id, files: true }),
      )
      expect(failure).toBeInstanceOf(Snapshot.Error)
      expect(yield* Effect.promise(() => fs.readFile(priorPath, "utf8"))).toBe("attempt-one\n")
      expect(yield* Effect.promise(() => fs.readFile(currentPath, "utf8"))).toBe("attempt-two-only\n")
      const transcriptOnly = yield* sessionsTwo.revert.stage({
        sessionID: session.id,
        messageID: prompt.id,
        files: false,
      })
      expect(transcriptOnly.messageID).toBe(prompt.id)
    }),
  )

  it.live(
    "runs an undispatched ACP turn before a steered manual compaction queued during shutdown",
    () =>
      Effect.gen(function* () {
        const { project, server } = yield* makeWorld
        let failNextConnect = false
        const receivedPrompts: string[] = []
        const connectStarted = Promise.withResolvers<void>()
        const blockConnect = Promise.withResolvers<never>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, signal) => {
            if (failNextConnect) {
              failNextConnect = false
              connectStarted.resolve()
              signal.addEventListener("abort", () => blockConnect.reject(new Error("ACP agent exited (SIGKILL)")), {
                once: true,
              })
              return await blockConnect.promise
            }
            return {
              sessionId: "acp-compact-order",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                onWritten?.()
                const text = promptText(blocks)
                receivedPrompts.push(text)
                await client.sessionUpdate({
                  sessionId: "acp-compact-order",
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: {
                      type: "text",
                      text: text.includes("summarize the conversation above")
                        ? "COMPACTION_SUMMARY"
                        : `ANSWER_${receivedPrompts.length}`,
                    },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessionsOne = Context.get(one, Session.Service)
        const session = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Compaction precedence test",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
        yield* registerAcpModel(servicesOne, first)

        yield* sessionsOne.prompt({ sessionID: session.id, text: "turn one" })
        yield* sessionsOne.wait(session.id)
        yield* Scope.close(first, Exit.void)

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const sessionsTwo = Context.get(two, Session.Service)
        const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
        yield* registerAcpModel(servicesTwo, second)

        failNextConnect = true
        yield* sessionsTwo.prompt({ sessionID: session.id, text: "ORIGINAL_TURN_TWO" })
        yield* Effect.promise(() => connectStarted.promise)

        // Queue a steered manual compaction while turn two is blocked in connect.
        yield* sessionsTwo.compact({ sessionID: session.id })
        yield* Scope.close(second, Exit.void)

        const third = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(third, Exit.void))
        const three = yield* server(third, backend)
        const sessionsThree = Context.get(three, Session.Service)
        const servicesThree = Context.get(three, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesThree))
        yield* registerAcpModel(servicesThree, third)

        yield* Context.get(three, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsThree.wait(session.id)

        // Turn 2 runs first as a real prompt, and manual compaction runs after it on the same peer.
        expect(receivedPrompts).toHaveLength(3)
        expect(receivedPrompts[1]).toContain("ORIGINAL_TURN_TWO")
        expect(receivedPrompts[2]).toContain("summarize the conversation above")
        const all = yield* sessionsThree.messages({ sessionID: session.id, order: "asc", limit: 20 })
        const turnTwoIndex = all.findIndex(
          (message) => message.type === "assistant" && JSON.stringify(message.content).includes("ANSWER_2"),
        )
        const compactionIndex = all.findIndex((message) => message.type === "compaction")
        expect(turnTwoIndex).toBeGreaterThan(-1)
        expect(compactionIndex).toBeGreaterThan(turnTwoIndex)
      }),
    30_000,
  )

  it.live(
    "hands off a steered move admitted during recovery so the recovered ACP turn runs in the destination directory",
    () =>
      Effect.gen(function* () {
        const { project, server } = yield* makeWorld
        const destination = (yield* tmpdirScoped()).path
        let failNextConnect = true
        const connectCwds: string[] = []
        const receivedPrompts: string[] = []
        const connectStarted = Promise.withResolvers<void>()
        const blockConnect = Promise.withResolvers<never>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, cwd, client, signal) => {
            if (failNextConnect) {
              failNextConnect = false
              connectStarted.resolve()
              signal.addEventListener("abort", () => blockConnect.reject(new Error("ACP agent exited (SIGKILL)")), {
                once: true,
              })
              return await blockConnect.promise
            }
            connectCwds.push(cwd)
            return {
              sessionId: "acp-moved-peer",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                onWritten?.()
                receivedPrompts.push(promptText(blocks))
                await client.sessionUpdate({
                  sessionId: "acp-moved-peer",
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "MOVED_OK" },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessionsOne = Context.get(one, Session.Service)
        const session = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Move during recovery test",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
        yield* registerAcpModel(servicesOne, first)

        yield* sessionsOne.prompt({ sessionID: session.id, text: "MOVE_TURN_PROMPT" })
        yield* Effect.promise(() => connectStarted.promise)
        yield* Scope.close(first, Exit.void)

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        // Admit the steered move right when inbox.promote runs during recovery preparation
        // (after the outer boundary check saw no control), exercising the exact race window.
        let injectMoveOnPromote = true
        const inboxRace = SessionInbox.node.replace(
          makeGlobalNode({
            service: SessionInbox.Service,
            deps: [Database.node, Bus.node],
            layer: Layer.effect(
              SessionInbox.Service,
              Effect.gen(function* () {
                const real = yield* SessionInbox.Service
                return {
                  ...real,
                  promote: (id, scope, defer, onCommit, options) =>
                    Effect.gen(function* () {
                      if (injectMoveOnPromote && id === session.id) {
                        injectMoveOnPromote = false
                        yield* real
                          .admit({
                            id: SessionMessage.ID.create(),
                            sessionID: session.id,
                            item: SessionInbox.Item.make({
                              type: "move",
                              payload: {
                                location: { directory: AbsolutePath.make(destination) },
                                projectID: session.projectID,
                              },
                              delivery: "steer",
                            }),
                          })
                          .pipe(Effect.orDie)
                      }
                      return yield* real.promote(id, scope, defer, onCommit, options)
                    }),
                }
              }),
            ).pipe(Layer.provide(SessionInbox.layer)),
          }),
        )
        const two = yield* server(second, backend, [inboxRace])
        const sessionsTwo = Context.get(two, Session.Service)
        const sourceServices = Context.get(two, LocationServiceMap.Service).get(session.location)
        const destServices = Context.get(two, LocationServiceMap.Service).get({
          directory: AbsolutePath.make(destination),
        })
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(sourceServices))
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(destServices))
        yield* registerAcpModel(sourceServices, second)
        yield* registerAcpModel(destServices, second)

        yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsTwo.wait(session.id)

        expect(injectMoveOnPromote).toBe(false)
        expect(connectCwds).toEqual([destination])
        expect(receivedPrompts).toHaveLength(1)
        expect(receivedPrompts[0]).toContain("MOVE_TURN_PROMPT")
      }),
    30_000,
  )

  it.live(
    "retires $pending when releaseOrphanedChildClaims clears a suspended orphan child",
    () =>
      Effect.gen(function* () {
        const { database, project, server } = yield* makeWorld
        let failNextConnect = true
        const receivedPrompts: string[] = []
        const connectStarted = Promise.withResolvers<void>()
        const blockConnect = Promise.withResolvers<never>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, signal) => {
            if (failNextConnect) {
              failNextConnect = false
              connectStarted.resolve()
              signal.addEventListener("abort", () => blockConnect.reject(new Error("ACP agent exited (SIGKILL)")), {
                once: true,
              })
              return await blockConnect.promise
            }
            return {
              sessionId: "acp-orphan-child",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                onWritten?.()
                receivedPrompts.push(promptText(blocks))
                await client.sessionUpdate({
                  sessionId: "acp-orphan-child",
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "FRESH_OK" },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessionsOne = Context.get(one, Session.Service)
        const parent = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Orphan parent",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const child = yield* sessionsOne.create({
          parentID: parent.id,
          title: "Orphan child",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesOne = Context.get(one, LocationServiceMap.Service).get(child.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
        yield* registerAcpModel(servicesOne, first)

        yield* sessionsOne.prompt({ sessionID: child.id, text: "ABANDONED_CHILD_PROMPT" })
        yield* Effect.promise(() => connectStarted.promise)
        yield* Scope.close(first, Exit.void)

        // Delete parent row directly and add 105 bulk suspended orphans + 1 unrelated suspended session
        // to prove subquery cleanup never hits SQLite's bound-variable limit and spares non-orphans.
        const unrelated = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Unrelated suspended session",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        yield* database.db
          .update(SessionTable)
          .set({ time_suspended: Date.now() })
          .where(eq(SessionTable.id, unrelated.id))
          .run()
        const now = Date.now()
        for (let index = 0; index < 105; index++) {
          const orphanID = Session.ID.create()
          yield* database.db
            .insert(SessionTable)
            .values({
              id: orphanID,
              parent_id: parent.id,
              project_id: parent.projectID,
              slug: `bulk-orphan-${index}`,
              directory: project,
              title: `Bulk orphan ${index}`,
              version: "1",
              agent: Agent.ID.make("build"),
              time_created: now,
              time_updated: now,
              time_suspended: now,
              resume_attempts: 0,
            })
            .run()
          yield* database.db
            .insert(KVTable)
            .values({ key: pendingKey(orphanID), value: { firstID: `msg_orphan_${index}` } })
            .run()
        }
        yield* database.db.delete(SessionTable).where(eq(SessionTable.id, parent.id)).run()
        expect(yield* Context.get(one, KV.Service).get(pendingKey(child.id))).toBeDefined()

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const sessionsTwo = Context.get(two, Session.Service)
        const servicesTwo = Context.get(two, LocationServiceMap.Service).get(child.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
        yield* registerAcpModel(servicesTwo, second)

        yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsTwo.wait(child.id)
        yield* sessionsTwo.wait(unrelated.id)

        // Boot parked all 106 orphaned children and retired every orphan $pending marker.
        expect(yield* Context.get(two, KV.Service).get(pendingKey(child.id))).toBeUndefined()
        const remainingOrphanMarkers = yield* database.db.select({ key: KVTable.key }).from(KVTable).all()
        expect(remainingOrphanMarkers.filter((entry) => entry.key.endsWith(":$pending"))).toHaveLength(0)
        expect(receivedPrompts).toHaveLength(0)

        // A later explicit prompt must send only FRESH_PROMPT as current input.
        yield* sessionsTwo.prompt({ sessionID: child.id, text: "FRESH_PROMPT" })
        yield* sessionsTwo.wait(child.id)
        expect(receivedPrompts).toHaveLength(1)
        const currentTail = receivedPrompts[0]?.split("The new user request follows.").at(-1) ?? receivedPrompts[0]
        expect(currentTail).toContain("FRESH_PROMPT")
        expect(currentTail).not.toContain("ABANDONED_CHILD_PROMPT")
      }),
    30_000,
  )

  it.live(
    "settles a deferred manual compaction even when the recovered ACP turn fails",
    () =>
      Effect.gen(function* () {
        const { database, project, server } = yield* makeWorld
        let connectStep = 0
        const connectStarted = Promise.withResolvers<void>()
        const blockConnect = Promise.withResolvers<never>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, signal) => {
            connectStep++
            if (connectStep === 2) {
              connectStarted.resolve()
              signal.addEventListener("abort", () => blockConnect.reject(new Error("ACP agent exited (SIGKILL)")), {
                once: true,
              })
              return await blockConnect.promise
            }
            if (connectStep === 3 || connectStep === 4) {
              // Fail BOTH the checkpoint restore attempt and the fresh-peer fallback on server 3
              // so recovered turn 2 genuinely fails with StepFailedError before compaction runs.
              throw new Error("reconnect failed for turn two")
            }
            return {
              sessionId: `acp-compact-fail-${connectStep}`,
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, onWritten) => {
                onWritten?.()
                await client.sessionUpdate({
                  sessionId: `acp-compact-fail-${connectStep}`,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: connectStep === 1 ? "TURN_1_OK" : "COMPACTED_AFTER_FAIL" },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessionsOne = Context.get(one, Session.Service)
        const session = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Compaction after failed recovery",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
        yield* registerAcpModel(servicesOne, first)

        yield* sessionsOne.prompt({ sessionID: session.id, text: "turn one" })
        yield* sessionsOne.wait(session.id)
        yield* Scope.close(first, Exit.void)

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const sessionsTwo = Context.get(two, Session.Service)
        const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
        yield* registerAcpModel(servicesTwo, second)

        yield* sessionsTwo.prompt({ sessionID: session.id, text: "FAILING_TURN_TWO" })
        yield* Effect.promise(() => connectStarted.promise)
        yield* sessionsTwo.compact({ sessionID: session.id })
        yield* Scope.close(second, Exit.void)

        const third = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(third, Exit.void))
        const three = yield* server(third, backend)
        const sessionsThree = Context.get(three, Session.Service)
        const servicesThree = Context.get(three, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesThree))
        yield* registerAcpModel(servicesThree, third)

        yield* Context.get(three, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsThree.wait(session.id)
        // Wait for any successor compaction execution kicked off at failure settlement.
        yield* Effect.yieldNow
        yield* sessionsThree.wait(session.id)

        const inboxLeft = yield* database.db
          .select({ id: SessionInboxTable.id })
          .from(SessionInboxTable)
          .where(eq(SessionInboxTable.session_id, session.id))
          .all()
        expect(inboxLeft).toHaveLength(0)
        const all = yield* sessionsThree.messages({ sessionID: session.id, order: "asc", limit: 20 })
        const failedTurnTwoIndex = all.findIndex(
          (message) =>
            message.type === "assistant" &&
            message.error?.type === "unknown" &&
            message.error.message.includes("reconnect failed for turn two"),
        )
        const compactionIndex = all.findIndex((message) => message.type === "compaction")
        expect(failedTurnTwoIndex).toBeGreaterThan(-1)
        expect(compactionIndex).toBeGreaterThan(failedTurnTwoIndex)
      }),
    30_000,
  )

  it.live(
    "does not retry-loop a failing compaction control when the session directory is missing",
    () =>
      Effect.gen(function* () {
        const { database, project, server } = yield* makeWorld
        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async () => {
            throw new Error("should not connect")
          },
        }

        const scope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const srv = yield* server(scope, backend)
        const sessions = Context.get(srv, Session.Service)
        const bus = Context.get(srv, Bus.Service)
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Missing directory compaction",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })

        // Point the session at a non-existent directory so execution fails before consuming the control.
        yield* database.db
          .update(SessionTable)
          .set({ directory: path.join(project, "does-not-exist") })
          .where(eq(SessionTable.id, session.id))
          .run()

        let failures = 0
        yield* bus.subscribe(SessionEvent.Execution.Failed).pipe(
          Stream.filter((event) => event.data.sessionID === session.id),
          Stream.runForEach(() =>
            Effect.sync(() => {
              failures++
            }),
          ),
          Effect.forkIn(scope, { startImmediately: true }),
        )

        yield* sessions.compact({ sessionID: session.id })
        yield* sessions.wait(session.id)
        // Brief pause to confirm no background retry loop fires after the single failure.
        yield* Effect.sleep("200 millis")
        yield* sessions.wait(session.id)
        expect(failures).toBe(1)
        const pendingControls = yield* database.db
          .select({ id: SessionInboxTable.id })
          .from(SessionInboxTable)
          .where(eq(SessionInboxTable.session_id, session.id))
          .all()
        expect(pendingControls).toHaveLength(1)
      }),
    30_000,
  )

  it.live(
    "transfers $pending atomically to a new user steer when an older partial eligible item was requeued",
    () =>
      Effect.gen(function* () {
        const { project, server } = yield* makeWorld
        const receivedPrompts: string[] = []
        const resolveStarted = Promise.withResolvers<void>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client) => ({
            sessionId: "acp-requeue-transfer",
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (blocks, onWritten) => {
              onWritten?.()
              receivedPrompts.push(promptText(blocks))
              await client.sessionUpdate({
                sessionId: "acp-requeue-transfer",
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: `REPLY_${receivedPrompts.length}` },
                },
              })
              return { stopReason: "end_turn" }
            },
            cancel: async () => {},
            close: async () => {},
          }),
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const wakingA = SessionMessage.ID.create()
        let triggerShutdown: Effect.Effect<void> = Effect.void
        const crashMidBatch = SessionInbox.node.replace(
          makeGlobalNode({
            service: SessionInbox.Service,
            deps: [Database.node, Bus.node],
            layer: Layer.effect(
              SessionInbox.Service,
              Effect.gen(function* () {
                const real = yield* SessionInbox.Service
                return {
                  ...real,
                  promote: (id, scope, defer, onCommit, options) =>
                    real.promote(
                      id,
                      scope,
                      defer,
                      onCommit
                        ? (item, batch) =>
                            item.id === wakingA
                              ? triggerShutdown.pipe(Effect.andThen(Effect.interrupt))
                              : onCommit(item, batch)
                        : undefined,
                      options,
                    ),
                }
              }),
            ).pipe(Layer.provide(SessionInbox.layer)),
          }),
        )
        const one = yield* server(first, backend, [crashMidBatch])
        triggerShutdown = Context.get(one, SessionExecution.Service).beginShutdown ?? Effect.void
        const sessionsOne = Context.get(one, Session.Service)
        const session = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Requeue transfer test",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
        yield* registerAcpModel(servicesOne, first)

        yield* sessionsOne.synthetic({ sessionID: session.id, text: "LEAD_CONTEXT", resume: false })
        yield* sessionsOne.synthetic({ id: wakingA, sessionID: session.id, text: "REQUEUED_A", result: true })
        yield* sessionsOne.wait(session.id)

        // Requeue A and admit user steer B before server 2 boots.
        const inboxOne = Context.get(one, SessionInbox.Service)
        yield* inboxOne.queue({ id: wakingA, sessionID: session.id })
        const steerB = SessionMessage.ID.create()
        yield* inboxOne.admit({
          id: steerB,
          sessionID: session.id,
          item: SessionInbox.Item.make({ type: "user", payload: { text: "STEER_B" }, delivery: "steer" }),
        })
        yield* Scope.close(first, Exit.void)

        // Server 2 promotes B, transfers $pending atomically to B, and shuts down during B's model resolution.
        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
        yield* registerAcpModel(servicesTwo, second)
        yield* PluginHooks.Service.use((hooks) =>
          hooks.register("session", "experimental.model.resolve", (input) =>
            Effect.gen(function* () {
              resolveStarted.resolve()
              yield* Effect.never
              return input
            }),
          ),
        ).pipe(Effect.provide(servicesTwo), Scope.provide(second))

        yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.promise(() => resolveStarted.promise)

        // $pending must now point to STEER_B, not the requeued REQUEUED_A.
        expect(yield* Context.get(two, KV.Service).get(pendingKey(session.id))).toEqual({
          firstID: steerB,
          eligibleID: steerB,
        })
        yield* Scope.close(second, Exit.void)

        // Server 3 recovers STEER_B as current input (exactly once) and then processes REQUEUED_A.
        const third = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(third, Exit.void))
        const three = yield* server(third, backend)
        const sessionsThree = Context.get(three, Session.Service)
        const servicesThree = Context.get(three, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesThree))
        yield* registerAcpModel(servicesThree, third)

        yield* Context.get(three, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsThree.wait(session.id)

        const currentOf = (prompt: string) => prompt.split("The new user request follows.").at(-1) ?? prompt
        const steerBRuns = receivedPrompts.filter((prompt) => currentOf(prompt).includes("STEER_B"))
        expect(steerBRuns).toHaveLength(1)
        expect(currentOf(receivedPrompts[0] ?? "")).toContain("STEER_B")
      }),
    30_000,
  )

  it.live(
    "settles a deferred manual compaction when preparation fails before acp.run",
    () =>
      Effect.gen(function* () {
        const { database, project, server } = yield* makeWorld
        let failConnect = false
        const connectStarted = Promise.withResolvers<void>()
        const blockConnect = Promise.withResolvers<never>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, signal) => {
            if (failConnect) {
              failConnect = false
              connectStarted.resolve()
              signal.addEventListener("abort", () => blockConnect.reject(new Error("ACP agent exited (SIGKILL)")), {
                once: true,
              })
              return await blockConnect.promise
            }
            return {
              sessionId: "acp-prep-fail",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                onWritten?.()
                const text = promptText(blocks)
                await client.sessionUpdate({
                  sessionId: "acp-prep-fail",
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: {
                      type: "text",
                      text: text.includes("summarize the conversation above") ? "COMPACT_OK" : "TURN_1_OK",
                    },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessionsOne = Context.get(one, Session.Service)
        const session = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Prep fail deferred compaction",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
        yield* registerAcpModel(servicesOne, first)

        yield* sessionsOne.prompt({ sessionID: session.id, text: "turn one" })
        yield* sessionsOne.wait(session.id)
        yield* Scope.close(first, Exit.void)

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const sessionsTwo = Context.get(two, Session.Service)
        const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
        yield* registerAcpModel(servicesTwo, second)

        failConnect = true
        yield* sessionsTwo.prompt({ sessionID: session.id, text: "PREP_FAIL_TURN_TWO" })
        yield* Effect.promise(() => connectStarted.promise)
        yield* sessionsTwo.compact({ sessionID: session.id })
        yield* Scope.close(second, Exit.void)

        const third = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(third, Exit.void))
        const three = yield* server(third, backend)
        const sessionsThree = Context.get(three, Session.Service)
        const servicesThree = Context.get(three, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesThree))
        yield* registerAcpModel(servicesThree, third)
        // Fail model resolution ONLY for the recovered primary turn; allow compaction to proceed.
        yield* PluginHooks.Service.use((hooks) =>
          hooks.register("session", "experimental.model.resolve", (input) =>
            input.kind === "primary" ? Effect.die(new Error("primary model resolve failed")) : Effect.succeed(input),
          ),
        ).pipe(Effect.provide(servicesThree), Scope.provide(third))

        yield* Context.get(three, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsThree.wait(session.id)
        yield* Effect.yieldNow
        yield* sessionsThree.wait(session.id)

        const inboxLeft = yield* database.db
          .select({ id: SessionInboxTable.id })
          .from(SessionInboxTable)
          .where(eq(SessionInboxTable.session_id, session.id))
          .all()
        expect(inboxLeft).toHaveLength(0)
        const all = yield* sessionsThree.messages({ sessionID: session.id, order: "asc", limit: 20 })
        expect(all.some((message) => message.type === "compaction")).toBe(true)
      }),
    30_000,
  )

  it.live(
    "consumes a steered move behind a deferred steered compaction, runs the recovered turn in destination, then settles compaction",
    () =>
      Effect.gen(function* () {
        const { database, project, server } = yield* makeWorld
        const destination = (yield* tmpdirScoped()).path
        let failConnect = false
        const connectCwds: string[] = []
        const primaryPrompts: string[] = []
        const connectStarted = Promise.withResolvers<void>()
        const blockConnect = Promise.withResolvers<never>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, cwd, client, signal) => {
            if (failConnect) {
              failConnect = false
              connectStarted.resolve()
              signal.addEventListener("abort", () => blockConnect.reject(new Error("ACP agent exited (SIGKILL)")), {
                once: true,
              })
              return await blockConnect.promise
            }
            connectCwds.push(cwd)
            return {
              sessionId: `acp-compact-move-${connectCwds.length}`,
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                onWritten?.()
                const text = promptText(blocks)
                const isCompaction = text.includes("summarize the conversation above")
                if (!isCompaction) primaryPrompts.push(text)
                await client.sessionUpdate({
                  sessionId: `acp-compact-move-${connectCwds.length}`,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: {
                      type: "text",
                      text: isCompaction ? "COMPACT_AFTER_MOVE" : `PRIMARY_${primaryPrompts.length}`,
                    },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessionsOne = Context.get(one, Session.Service)
        const session = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Compaction then move recovery",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
        yield* registerAcpModel(servicesOne, first)

        yield* sessionsOne.prompt({ sessionID: session.id, text: "turn one" })
        yield* sessionsOne.wait(session.id)
        yield* Scope.close(first, Exit.void)

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const sessionsTwo = Context.get(two, Session.Service)
        const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
        yield* registerAcpModel(servicesTwo, second)

        failConnect = true
        yield* sessionsTwo.prompt({ sessionID: session.id, text: "RECOVER_AFTER_COMPACT_MOVE" })
        yield* Effect.promise(() => connectStarted.promise)

        // Queue [steered compaction, steered move] in that order before shutdown.
        const inboxTwo = Context.get(two, SessionInbox.Service)
        yield* inboxTwo.admitCompaction({
          id: SessionMessage.ID.create(),
          sessionID: session.id,
          delivery: "steer",
        })
        yield* inboxTwo.admit({
          id: SessionMessage.ID.create(),
          sessionID: session.id,
          item: SessionInbox.Item.make({
            type: "move",
            payload: {
              location: { directory: AbsolutePath.make(destination) },
              projectID: session.projectID,
            },
            delivery: "steer",
          }),
        })
        yield* Scope.close(second, Exit.void)

        const third = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(third, Exit.void))
        const three = yield* server(third, backend)
        const sessionsThree = Context.get(three, Session.Service)
        const sourceServices = Context.get(three, LocationServiceMap.Service).get(session.location)
        const destServices = Context.get(three, LocationServiceMap.Service).get({
          directory: AbsolutePath.make(destination),
        })
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(sourceServices))
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(destServices))
        yield* registerAcpModel(sourceServices, third)
        yield* registerAcpModel(destServices, third)

        yield* Context.get(three, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsThree.wait(session.id)

        // Move was consumed first, recovered turn ran once in destination, and compaction settled.
        expect(connectCwds).toEqual([project, destination])
        expect(primaryPrompts).toHaveLength(2)
        expect(primaryPrompts[1]).toContain("RECOVER_AFTER_COMPACT_MOVE")
        const inboxLeft = yield* database.db
          .select({ id: SessionInboxTable.id })
          .from(SessionInboxTable)
          .where(eq(SessionInboxTable.session_id, session.id))
          .all()
        expect(inboxLeft).toHaveLength(0)
        const all = yield* sessionsThree.messages({ sessionID: session.id, order: "asc", limit: 20 })
        expect(all.some((message) => message.type === "compaction")).toBe(true)
      }),
    30_000,
  )

  it.live(
    "aborts before durable cutoff when shutdown starts during preparePeer, preserving checkpoint and pending marker",
    () =>
      Effect.gen(function* () {
        const { database, project, server } = yield* makeWorld
        let connectCalls = 0
        let promptCalls = 0
        const resumedFrom: Array<string | undefined> = []
        const turn2ConnectEntered = Promise.withResolvers<void>()
        const allowTurn2Connect = Promise.withResolvers<void>()
        let closeTurn1Peer = () => {}

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, _signal, resume) => {
            connectCalls++
            resumedFrom.push(resume?.sessionId)
            const id = resume?.sessionId ?? `acp-peer-${connectCalls}`
            if (connectCalls === 2) {
              turn2ConnectEntered.resolve()
              await allowTurn2Connect.promise
            }
            const peerClosed = Promise.withResolvers<void>()
            if (connectCalls === 1) closeTurn1Peer = () => peerClosed.resolve()
            return {
              sessionId: id,
              image: false,
              mcpServers: [],
              closed: peerClosed.promise,
              prompt: async () => {
                promptCalls++
                client.sessionUpdate({
                  sessionId: id,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: `reply-${promptCalls}` },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {
                peerClosed.resolve()
              },
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessionsOne = Context.get(one, Session.Service)
        const executionOne = Context.get(one, SessionExecution.Service)
        const kvOne = Context.get(one, KV.Service)
        const session = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Shutdown before cutoff",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
        yield* registerAcpModel(servicesOne, first)

        yield* sessionsOne.prompt({ sessionID: session.id, text: "turn 1 ok" })
        yield* sessionsOne.wait(session.id)
        expect(promptCalls).toBe(1)
        const checkpointAfterTurn1 = yield* kvOne.get(mappingKey(session.id, "test-acp"))

        closeTurn1Peer()
        yield* Effect.sleep("20 millis")

        yield* sessionsOne.prompt({ sessionID: session.id, text: "turn 2 must not be lost" })
        yield* Effect.promise(() => turn2ConnectEntered.promise)

        yield* executionOne.beginShutdown ?? Effect.void
        allowTurn2Connect.resolve()
        yield* sessionsOne.wait(session.id)
        yield* Scope.close(first, Exit.void)

        expect(promptCalls).toBe(1)

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const sessionsTwo = Context.get(two, Session.Service)
        const kvTwo = Context.get(two, KV.Service)
        const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
        yield* registerAcpModel(servicesTwo, second)

        expect(yield* kvTwo.get(pendingKey(session.id))).toBeDefined()
        expect(yield* kvTwo.get(mappingKey(session.id, "test-acp"))).toEqual(checkpointAfterTurn1)
        const msgsBeforeRestart = yield* sessionsTwo.context(session.id)
        expect(msgsBeforeRestart.at(-1)?.type).toBe("user")

        yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsTwo.wait(session.id)

        expect(promptCalls).toBe(2)
        expect(resumedFrom.at(-1)).toBe("acp-peer-1")
        const suspended = (yield* database.db
          .select({ suspended: SessionTable.time_suspended })
          .from(SessionTable)
          .where(eq(SessionTable.id, session.id))
          .get())?.suspended
        expect(suspended).toBeNull()
      }),
    30_000,
  )
})
