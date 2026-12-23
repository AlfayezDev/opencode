import { describe, expect } from "bun:test"
import fs from "node:fs/promises"
import path from "path"
import { eq } from "drizzle-orm"
import { Context, Deferred, Effect, Exit, Fiber, Layer, Scope, Stream } from "effect"
import type { ChildProcess } from "effect/process"
import { AI } from "@opencode/ai/effect"
import { TestLLM } from "@opencode/ai/testing"
import { Agent } from "@opencode/core/agent"
import { Bus } from "@opencode/core/bus"
import { Config } from "@opencode/core/config"
import { Credential } from "@opencode/core/credential"
import { CredentialTable } from "@opencode/core/credential/sql"
import { Database } from "@opencode/core/database/database"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNodePlatform } from "@opencode/core/effect/app-node-platform"
import { EffectFlock } from "@opencode/util/effect-flock"
import { Environment } from "@opencode/core/environment/index"
import { Flag } from "@opencode/core/flag"
import { Watcher } from "@opencode/core/filesystem/watcher"
import { Integration } from "@opencode/core/integration"
import { KV } from "@opencode/core/kv"
import { LocationServiceMap } from "@opencode/core/location-service-map"
import { Model } from "@opencode/core/model"
import { Permission } from "@opencode/core/permission"
import { PersistentPty } from "@opencode/core/persistent-pty"
import { Plugin } from "@opencode/core/plugin"
import { PluginHooks } from "@opencode/core/plugin/hooks"
import { Provider } from "@opencode/core/provider"
import { AbsolutePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import { SessionEvent } from "@opencode/core/session/event"
import { AcpBackend } from "@opencode/core/session/acp/backend"
import { loadSteerHandoff, retryBoundaryKey, unsentSteerKey } from "@opencode/core/session/acp/mapping"
import { unmappedTools } from "@opencode/core/session/acp/tool"
import { SessionExecution } from "@opencode/core/session/execution"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionRestart } from "@opencode/core/session/execution/restart"
import { Snapshot } from "@opencode/core/snapshot"
import { Shell } from "@opencode/core/shell"
import { LayerNode } from "@opencode/util/effect/layer-node"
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
        info: { id: PROVIDER_ID, name: "Test ACP", activation: "enabled", package: "" },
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
  const server = (
    scope: Scope.Scope,
    backend: AcpBackend.Descriptor,
    options?: {
      readonly onToolBatchSplitFlag?: () => Effect.Effect<boolean>
      readonly steerFlag?: boolean
      readonly database?: Database.Interface
      readonly snapshotCapture?: (capture: Snapshot.Interface["capture"]) => Snapshot.Interface["capture"]
    },
  ) => {
    const snapshotCapture = options?.snapshotCapture
    return Layer.buildWithScope(
      AppNodeBuilder.build(
        LayerNode.group([
          Bus.node,
          Credential.node,
          KV.node,
          PersistentPty.node,
          Shell.daemonNode,
          Session.node,
          SessionExecution.node,
          SessionInbox.node,
          LocationServiceMap.node,
          PluginHooks.node,
          SessionRestart.node,
        ]),
        [
          Global.node.replace(global),
          Database.node.replace(
            options?.database ? Layer.succeed(Database.Service, options.database) : Layer.succeedContext(database),
          ),
          LayerNodePlatform.aiClient.replace(Layer.succeedContext(Context.pick(AI.Service)(llm))),
          PersistentPty.node.replace(PersistentPty.configured(daemon.options)),
          Environment.node.replace(recordingEnvironmentLayer(spawns)),
          Permission.node.replace(permissionLayer()),
          Watcher.node.replace(Watcher.configured({ enabled: false })),
          AcpBackend.node.replace(AcpBackend.layer([backend])),
          ...(snapshotCapture
            ? [
                Snapshot.node.replace(
                  Snapshot.node.mapLayer((base) =>
                    Layer.effect(
                      Snapshot.Service,
                      Effect.map(Snapshot.Service, (snapshot) => ({
                        ...snapshot,
                        capture: snapshotCapture(snapshot.capture),
                      })),
                    ).pipe(Layer.provide(base)),
                  ),
                ),
              ]
            : []),
          ...(options?.onToolBatchSplitFlag
            ? [
                Flag.node.replace(
                  Layer.effect(
                    Flag.Service,
                    Effect.map(Flag.Service, (base) =>
                      Flag.Service.of({
                        ...base,
                        enabled: (key: Flag.Key) =>
                          key === "acp_tool_batch_split" ? options.onToolBatchSplitFlag!() : Effect.succeed(true),
                      }),
                    ),
                  ).pipe(Layer.provide(Flag.testLayer())),
                ),
              ]
            : options?.steerFlag
              ? [Flag.node.replace(Flag.testLayer([], { overrides: "acp_mid_turn_steer" }))]
              : []),
          offlineModels,
        ],
      ),
      scope,
    )
  }
  return { project, server, db: Context.get(database, Database.Service).db }
})

describe("ACP provider retry", () => {
  for (const exhausted of [false, true])
    it.live(
      exhausted
        ? "settles the last quota failure after two retries"
        : "retries the same input on the account a plugin switches to",
      () =>
        Effect.gen(function* () {
          const { project, server } = yield* makeWorld
          let active = "a"
          const calls: Array<{ account: string; text: string }> = []
          const backend: AcpBackend.Descriptor = {
            id: PROVIDER_ID,
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            resolveAccount: () => ({ key: active, env: { TEST_ACP_ACCOUNT: active } }),
            noticePrefix: "⚠",
            detectQuotaBanner: (text) => (/^⚠ quota/m.test(text.trim()) ? text.trim() : undefined),
            connect: async (_command, _cwd, client, _signal, _resume, _mcp, env) => {
              const account = env?.TEST_ACP_ACCOUNT ?? "a"
              const sessionId = `peer-${account}`
              return {
                sessionId,
                image: false,
                mcpServers: [],
                closed: new Promise<void>(() => {}),
                prompt: async (blocks, written) => {
                  written?.()
                  const text = blocks.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n")
                  calls.push({ account, text })
                  client.sessionUpdate({
                    sessionId,
                    update: {
                      sessionUpdate: "agent_message_chunk",
                      content: {
                        type: "text",
                        text: exhausted || account === "a" ? "⚠ quota reached" : "answer from b",
                      },
                    },
                  } as never)
                  return { stopReason: "end_turn" as const }
                },
                cancel: async () => {},
                close: async () => {},
              }
            },
          }
          const scope = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
          const one = yield* server(scope, backend)
          const sessions = Context.get(one, Session.Service)
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(project) },
            title: "Provider retry",
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const services = Context.get(one, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
          yield* registerAcpModel(services, scope)
          const seen: string[] = []
          yield* Effect.gen(function* () {
            const hooks = yield* PluginHooks.Service
            yield* hooks.register("session", "retry", (event) =>
              Effect.sync(() => {
                seen.push(`${event.error.type}:${event.attempt}`)
                if (event.decision.retry) return
                active = event.attempt === 1 ? "b" : "c"
                event.decision = { retry: true, delay: 0 }
              }),
            )
          }).pipe(Effect.provide(services))
          yield* sessions.prompt({ sessionID: session.id, text: "hello" })
          yield* sessions.wait(session.id)
          const messages = yield* sessions.context(session.id)
          const assistant = messages.findLast((message) => message.type === "assistant")
          if (exhausted) {
            expect(seen).toEqual(["provider.quota:1", "provider.quota:2"])
            expect(calls.map((call) => call.account)).toEqual(["a", "b", "c"])
            expect(assistant).toMatchObject({ error: { type: "provider.quota" } })
            return
          }
          expect(seen).toEqual(["provider.quota:1"])
          expect(assistant?.type === "assistant" ? assistant.error : undefined).toBeUndefined()
          expect(calls.map((call) => call.account)).toEqual(["a", "b"])
          expect(calls[1]?.text).toContain("hello")
          expect(JSON.stringify(assistant)).toContain("answer from b")
          expect(JSON.stringify(assistant)).not.toContain("quota reached")
        }),
    )

  it.live("allows file revert across a turn that succeeded after a quota retry", () =>
    Effect.gen(function* () {
      const { project, server } = yield* makeWorld
      yield* Effect.promise(() => initRepo(project))
      const notePath = path.join(project, "note.txt")
      const firstPath = path.join(project, "first.txt")
      const manualPath = path.join(project, "manual.txt")
      yield* Effect.promise(() => fs.writeFile(notePath, "before\n"))
      yield* Effect.promise(() => fs.writeFile(firstPath, "first-before\n"))
      yield* Effect.promise(async () => {
        const proc = Bun.spawn(["git", "add", "note.txt", "first.txt"], { cwd: project })
        await proc.exited
        const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
        await commit.exited
      })

      let active = "a"
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Test ACP",
        providerID: PROVIDER_ID,
        command: ["test-acp"],
        loadTools: async () => unmappedTools,
        resolve: () => ({}),
        resolveAccount: () => ({ key: active, env: { TEST_ACP_ACCOUNT: active } }),
        noticePrefix: "⚠",
        detectQuotaBanner: (text) => (/^⚠ quota/m.test(text.trim()) ? text.trim() : undefined),
        connect: async (_command, _cwd, client, _signal, _resume, _mcp, env) => {
          const account = env?.TEST_ACP_ACCOUNT ?? "a"
          const sessionId = `peer-${account}`
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              if (account === "a") {
                await fs.writeFile(firstPath, "first-after\n")
                client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "⚠ quota reached" },
                  },
                } as never)
                return { stopReason: "end_turn" as const }
              }
              await fs.writeFile(notePath, "after\n")
              client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: "edited note.txt" },
                },
              } as never)
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const one = yield* server(scope, backend)
      const sessions = Context.get(one, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Provider retry revert",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* registerAcpModel(services, scope)
      const retryScheduled = yield* Deferred.make<void>()
      yield* Context.get(one, Bus.Service)
        .subscribe(SessionEvent.RetryScheduled)
        .pipe(
          Stream.filter((event) => event.data.sessionID === session.id),
          Stream.take(1),
          Stream.runForEach(() => Deferred.succeed(retryScheduled, undefined)),
          Effect.forkScoped({ startImmediately: true }),
        )
      yield* Effect.gen(function* () {
        const hooks = yield* PluginHooks.Service
        yield* hooks.register("session", "retry", (event) =>
          Effect.sync(() => {
            if (event.decision.retry) return
            active = "b"
            event.decision = { retry: true, delay: 100 }
          }),
        )
      }).pipe(Effect.provide(services))

      const prompt = yield* sessions.prompt({ sessionID: session.id, text: "update note" })
      yield* Deferred.await(retryScheduled)
      yield* Effect.promise(() => fs.writeFile(manualPath, "manual edit during backoff\n"))
      yield* sessions.wait(session.id)

      const messages = yield* sessions.context(session.id)
      const assistants = messages.filter((message) => message.type === "assistant")
      expect(assistants).toHaveLength(1)
      expect(yield* Effect.promise(() => fs.readFile(notePath, "utf8"))).toBe("after\n")
      expect(yield* Effect.promise(() => fs.readFile(firstPath, "utf8"))).toBe("first-after\n")

      const reverted = yield* sessions.revert.stage({
        sessionID: session.id,
        messageID: prompt.id,
        files: true,
      })
      expect(reverted.messageID).toBe(prompt.id)
      expect(yield* Effect.promise(() => fs.readFile(notePath, "utf8"))).toBe("before\n")
      expect(yield* Effect.promise(() => fs.readFile(firstPath, "utf8"))).toBe("first-before\n")
      expect(yield* Effect.promise(() => fs.readFile(manualPath, "utf8"))).toBe("manual edit during backoff\n")
    }),
  )

  for (const conflict of [false, true])
    it.live(
      conflict
        ? "refuses same-path retry revert when the path was manually edited between attempts"
        : "reverts the same path across non-overlapping retry attempts",
      () =>
        Effect.gen(function* () {
          const { project, server } = yield* makeWorld
          yield* Effect.promise(() => initRepo(project))
          const sharedPath = path.join(project, "shared.txt")
          const retryPath = path.join(project, "retry.txt")
          yield* Effect.promise(() => fs.writeFile(sharedPath, "before\n"))
          yield* Effect.promise(async () => {
            const proc = Bun.spawn(["git", "add", "shared.txt"], { cwd: project })
            await proc.exited
            const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
            await commit.exited
          })
          let active = "a"
          const backend: AcpBackend.Descriptor = {
            id: PROVIDER_ID,
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            resolveAccount: () => ({ key: active, env: { TEST_ACP_ACCOUNT: active } }),
            noticePrefix: "⚠",
            detectQuotaBanner: (text) => (text === "⚠ quota reached" ? text : undefined),
            connect: async (_command, _cwd, client) => {
              const sessionId = `retry-range-${active}`
              return {
                sessionId,
                image: false,
                mcpServers: [],
                closed: new Promise<void>(() => {}),
                prompt: async (_blocks, written) => {
                  written?.()
                  if (active === "a") {
                    await fs.writeFile(sharedPath, "attempt-one\n")
                    await client.sessionUpdate({
                      sessionId,
                      update: {
                        sessionUpdate: "agent_message_chunk",
                        content: { type: "text", text: "⚠ quota reached" },
                      },
                    })
                    return { stopReason: "end_turn" as const }
                  }
                  if (conflict) await fs.writeFile(retryPath, "attempt-two\n")
                  else await fs.writeFile(sharedPath, "attempt-two\n")
                  await client.sessionUpdate({
                    sessionId,
                    update: {
                      sessionUpdate: "agent_message_chunk",
                      content: { type: "text", text: "finished retry" },
                    },
                  })
                  return { stopReason: "end_turn" as const }
                },
                cancel: async () => {},
                close: async () => {},
              }
            },
          }
          const scope = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
          const one = yield* server(scope, backend)
          const sessions = Context.get(one, Session.Service)
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(project) },
            title: "Retry file range ownership",
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const services = Context.get(one, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
          yield* registerAcpModel(services, scope)
          const retryScheduled = yield* Deferred.make<void>()
          yield* Context.get(one, Bus.Service)
            .subscribe(SessionEvent.RetryScheduled)
            .pipe(
              Stream.filter((event) => event.data.sessionID === session.id),
              Stream.take(1),
              Stream.runForEach(() => Deferred.succeed(retryScheduled, undefined)),
              Effect.forkScoped({ startImmediately: true }),
            )
          yield* PluginHooks.Service.use((hooks) =>
            hooks.register("session", "retry", (event) =>
              Effect.sync(() => {
                if (event.decision.retry) return
                active = "b"
                event.decision = { retry: true, delay: 100 }
              }),
            ),
          ).pipe(Effect.provide(services))
          const prompt = yield* sessions.prompt({ sessionID: session.id, text: "edit across retry" })
          yield* Deferred.await(retryScheduled)
          if (conflict) yield* Effect.promise(() => fs.writeFile(sharedPath, "manual-backoff\n"))
          yield* sessions.wait(session.id)

          if (conflict) {
            const failure = yield* Effect.flip(
              sessions.revert.stage({ sessionID: session.id, messageID: prompt.id, files: true }),
            )
            expect(failure).toBeInstanceOf(Snapshot.Error)
            expect(yield* Effect.promise(() => fs.readFile(sharedPath, "utf8"))).toBe("manual-backoff\n")
            expect(yield* Effect.promise(() => fs.readFile(retryPath, "utf8"))).toBe("attempt-two\n")
            return
          }
          const reverted = yield* sessions.revert.stage({ sessionID: session.id, messageID: prompt.id, files: true })
          expect(reverted.messageID).toBe(prompt.id)
          expect(yield* Effect.promise(() => fs.readFile(sharedPath, "utf8"))).toBe("before\n")
        }),
    )

  for (const restart of [false, true])
    it.live(
      `preserves file revert boundaries when ${restart ? "restart" : "Stop"} interrupts a quota retry backoff`,
      () =>
        Effect.gen(function* () {
          const { project, server } = yield* makeWorld
          yield* Effect.promise(() => initRepo(project))
          const notePath = path.join(project, "note.txt")
          yield* Effect.promise(() => fs.writeFile(notePath, "before\n"))
          yield* Effect.promise(async () => {
            const proc = Bun.spawn(["git", "add", "note.txt"], { cwd: project })
            await proc.exited
            const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
            await commit.exited
          })

          let promptCalls = 0
          const backend: AcpBackend.Descriptor = {
            id: PROVIDER_ID,
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            resolveAccount: () => ({ key: "a", env: { TEST_ACP_ACCOUNT: "a" } }),
            noticePrefix: "⚠",
            detectQuotaBanner: (text) => (/^⚠ quota/m.test(text.trim()) ? text.trim() : undefined),
            connect: async (_command, _cwd, client) => {
              const sessionId = "peer-a"
              return {
                sessionId,
                image: false,
                mcpServers: [],
                closed: new Promise<void>(() => {}),
                prompt: async (_blocks, written) => {
                  written?.()
                  promptCalls += 1
                  // Modify a workspace file before failing with a quota banner.
                  await fs.writeFile(notePath, "after\n")
                  client.sessionUpdate({
                    sessionId,
                    update: {
                      sessionUpdate: "agent_message_chunk",
                      content: { type: "text", text: "⚠ quota reached" },
                    },
                  } as never)
                  return { stopReason: "end_turn" as const }
                },
                cancel: async () => {},
                close: async () => {},
              }
            },
          }

          const scope = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
          const one = yield* server(scope, backend)
          const sessions = Context.get(one, Session.Service)
          const execution = Context.get(one, SessionExecution.Service)
          const bus = Context.get(one, Bus.Service)
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(project) },
            title: "Provider retry backoff stop revert",
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const services = Context.get(one, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
          yield* registerAcpModel(services, scope)

          const retryScheduled = yield* Deferred.make<void>()
          yield* bus.subscribe(SessionEvent.RetryScheduled).pipe(
            Stream.filter((event) => event.data.sessionID === session.id),
            Stream.take(1),
            Stream.runForEach(() => Deferred.succeed(retryScheduled, undefined)),
            Effect.forkScoped({ startImmediately: true }),
          )

          yield* Effect.gen(function* () {
            const hooks = yield* PluginHooks.Service
            yield* hooks.register("session", "retry", (event) =>
              Effect.sync(() => {
                if (event.decision.retry) return
                event.decision = { retry: true, delay: 60_000 }
              }),
            )
          }).pipe(Effect.provide(services))

          const prompt = yield* sessions.prompt({ sessionID: session.id, text: "modify note then hit quota" })
          yield* Deferred.await(retryScheduled)
          const manualPath = path.join(project, "manual.txt")
          yield* Effect.promise(() => fs.writeFile(manualPath, "manual edit during backoff\n"))
          const settled = yield* Effect.gen(function* () {
            if (!restart) {
              yield* execution.interrupt(session.id)
              yield* sessions.wait(session.id).pipe(Effect.ignore)
              return sessions
            }
            yield* execution.beginShutdown ?? Effect.void
            yield* Scope.close(scope, Exit.void)
            const second = yield* Scope.make()
            yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
            const two = yield* server(second, backend)
            const recovered = Context.get(two, Session.Service)
            const secondServices = Context.get(two, LocationServiceMap.Service).get(session.location)
            yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(secondServices))
            yield* registerAcpModel(secondServices, second)
            const kv = Context.get(two, KV.Service)
            expect(yield* kv.get(retryBoundaryKey(session.id))).toMatchObject({ files: ["note.txt"] })
            const settledStep = yield* Deferred.make<void>()
            yield* Context.get(two, Bus.Service)
              .subscribe(SessionEvent.Step.Failed)
              .pipe(
                Stream.filter((event) => event.data.sessionID === session.id),
                Stream.take(1),
                Stream.runForEach(() => Deferred.succeed(settledStep, undefined)),
                Effect.forkScoped({ startImmediately: true }),
              )
            yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
            // Recovery starts in a background fiber; wait for it to settle the old step before awaiting idle.
            yield* Deferred.await(settledStep).pipe(Effect.timeout("5 seconds"))
            yield* recovered.wait(session.id)
            expect(yield* kv.get(retryBoundaryKey(session.id))).toBeUndefined()
            return recovered
          })
          const assistant = (yield* settled.context(session.id)).findLast((message) => message.type === "assistant")
          expect(assistant?.snapshot).toMatchObject({
            start: expect.any(String),
            end: expect.any(String),
            files: ["note.txt"],
          })
          expect(promptCalls).toBe(1)
          expect(yield* Effect.promise(() => fs.readFile(notePath, "utf8"))).toBe("after\n")

          const reverted = yield* settled.revert.stage({
            sessionID: session.id,
            messageID: prompt.id,
            files: true,
          })
          expect(reverted.messageID).toBe(prompt.id)
          expect(yield* Effect.promise(() => fs.readFile(notePath, "utf8"))).toBe("before\n")
          expect(yield* Effect.promise(() => fs.readFile(manualPath, "utf8"))).toBe("manual edit during backoff\n")
        }),
    )

  for (const duringConnect of [false, true])
    it.live(
      `preserves file revert boundaries when Stop interrupts retry ${duringConnect ? "connect" : "preparation"}`,
      () =>
        Effect.gen(function* () {
          const { project, server } = yield* makeWorld
          yield* Effect.promise(() => initRepo(project))
          const notePath = path.join(project, "note.txt")
          yield* Effect.promise(() => fs.writeFile(notePath, "before\n"))
          yield* Effect.promise(async () => {
            const proc = Bun.spawn(["git", "add", "note.txt"], { cwd: project })
            await proc.exited
            const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
            await commit.exited
          })

          let promptCalls = 0
          let splitChecks = 0
          const secondAttemptPreparing = yield* Deferred.make<void>()
          const backend: AcpBackend.Descriptor = {
            id: PROVIDER_ID,
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            resolveAccount: () => ({ key: "a", env: { TEST_ACP_ACCOUNT: "a" } }),
            noticePrefix: "⚠",
            detectQuotaBanner: (text) => (/^⚠ quota/m.test(text.trim()) ? text.trim() : undefined),
            connect: async (_command, _cwd, client, signal) => {
              if (duringConnect && promptCalls === 1) {
                Effect.runSync(Deferred.succeed(secondAttemptPreparing, undefined))
                await Effect.runPromise(Effect.never, { signal })
              }
              const sessionId = "peer-a"
              return {
                sessionId,
                image: false,
                mcpServers: [],
                closed: new Promise<void>(() => {}),
                prompt: async (_blocks, written) => {
                  written?.()
                  promptCalls += 1
                  await fs.writeFile(notePath, "after\n")
                  client.sessionUpdate({
                    sessionId,
                    update: {
                      sessionUpdate: "agent_message_chunk",
                      content: { type: "text", text: "⚠ quota reached" },
                    },
                  } as never)
                  return { stopReason: "end_turn" as const }
                },
                cancel: async () => {},
                close: async () => {},
              }
            },
          }

          const scope = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
          const one = yield* server(scope, backend, {
            onToolBatchSplitFlag: () =>
              Effect.gen(function* () {
                splitChecks += 1
                if (!duringConnect && splitChecks === 2) {
                  // Hold inside SessionAcpTurn.run preparation before Effect.uninterruptibleMask takes over.
                  yield* Deferred.succeed(secondAttemptPreparing, undefined)
                  return yield* Effect.never
                }
                return true
              }),
          })
          const sessions = Context.get(one, Session.Service)
          const execution = Context.get(one, SessionExecution.Service)
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(project) },
            title: "Provider retry prep handoff stop revert",
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const services = Context.get(one, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
          yield* registerAcpModel(services, scope)

          yield* Effect.gen(function* () {
            const hooks = yield* PluginHooks.Service
            yield* hooks.register("session", "retry", (event) =>
              Effect.sync(() => {
                if (event.decision.retry) return
                event.decision = { retry: true, delay: 0 }
              }),
            )
          }).pipe(Effect.provide(services))

          const prompt = yield* sessions.prompt({ sessionID: session.id, text: "modify note then hit quota" })
          yield* Deferred.await(secondAttemptPreparing)
          const manualPath = path.join(project, "manual.txt")
          yield* Effect.promise(() => fs.writeFile(manualPath, "manual edit before retry prompt\n"))
          yield* execution.interrupt(session.id)
          yield* sessions.wait(session.id).pipe(Effect.ignore)

          expect(promptCalls).toBe(1)
          expect(yield* Effect.promise(() => fs.readFile(notePath, "utf8"))).toBe("after\n")

          const reverted = yield* sessions.revert.stage({
            sessionID: session.id,
            messageID: prompt.id,
            files: true,
          })
          expect(reverted.messageID).toBe(prompt.id)
          expect(yield* Effect.promise(() => fs.readFile(notePath, "utf8"))).toBe("before\n")
          expect(yield* Effect.promise(() => fs.readFile(manualPath, "utf8"))).toBe("manual edit before retry prompt\n")
        }),
    )

  it.live("allows mid-turn steer after quota retry switches to a new account", () =>
    Effect.gen(function* () {
      const { project, server } = yield* makeWorld
      let active = "a"
      const promptCalls: Array<{ account: string; text: string }> = []
      const steerCalls: Array<{ account: string; text: string }> = []
      const peerBRunning = yield* Deferred.make<void>()
      const releasePeerB = yield* Deferred.make<void>()
      const steerReceived = yield* Deferred.make<string>()

      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Test ACP",
        providerID: PROVIDER_ID,
        command: ["test-acp"],
        loadTools: async () => unmappedTools,
        resolve: () => ({}),
        resolveAccount: () => ({ key: active, env: { TEST_ACP_ACCOUNT: active } }),
        noticePrefix: "⚠",
        detectQuotaBanner: (text) => (/^⚠ quota/m.test(text.trim()) ? text.trim() : undefined),
        connect: async (_command, _cwd, client, _signal, _resume, _mcp, env) => {
          const account = env?.TEST_ACP_ACCOUNT ?? "a"
          const sessionId = `peer-${account}`
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (blocks, written) => {
              written?.()
              const text = blocks.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n")
              promptCalls.push({ account, text })
              if (account === "a") {
                client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "⚠ quota reached" },
                  },
                } as never)
                return { stopReason: "end_turn" as const }
              }
              client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "msg-b-1",
                  content: { type: "text", text: "working on b" },
                },
              } as never)
              Effect.runSync(Deferred.succeed(peerBRunning, undefined))
              await Effect.runPromise(Deferred.await(releasePeerB))
              return { stopReason: "end_turn" as const }
            },
            steer: async (blocks, written) => {
              written?.()
              const text = blocks.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n")
              steerCalls.push({ account, text })
              client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "msg-b-2",
                  content: { type: "text", text: "steered on b" },
                },
              } as never)
              Effect.runSync(Deferred.succeed(steerReceived, text))
              Effect.runSync(Deferred.succeed(releasePeerB, undefined))
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const one = yield* server(scope, backend, { steerFlag: true })
      const sessions = Context.get(one, Session.Service)
      const bus = Context.get(one, Bus.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Quota retry account switch mid-turn steer",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* registerAcpModel(services, scope)

      yield* Effect.gen(function* () {
        const hooks = yield* PluginHooks.Service
        yield* hooks.register("session", "retry", (event) =>
          Effect.gen(function* () {
            if (event.decision.retry) return
            active = "b"
            yield* bus.publish(Credential.Event.Switched, {
              integrationID: Integration.ID.make(PROVIDER_ID),
              credentialID: Credential.ID.make("cred_b"),
            })
            event.decision = { retry: true, delay: 0 }
          }),
        )
      }).pipe(Effect.provide(services))

      yield* sessions.prompt({ sessionID: session.id, text: "start task" })
      yield* Deferred.await(peerBRunning)

      yield* sessions.prompt({
        sessionID: session.id,
        text: "redirect on account b",
        delivery: "steer",
      })
      const received = yield* Deferred.await(steerReceived).pipe(Effect.timeout("5 seconds"))
      expect(received).toContain("redirect on account b")

      yield* sessions.wait(session.id)
      expect(promptCalls.filter((call) => call.account === "b")).toHaveLength(1)
      expect(steerCalls).toHaveLength(1)
      expect(steerCalls[0]!.account).toBe("b")
      expect(steerCalls[0]!.text).toContain("redirect on account b")
    }),
  )

  for (const duringRetry of [false, true])
    it.live(
      duringRetry
        ? "revalidates the unselected account before sending a quota retry"
        : "rejects steer when the account switch commits before the final transaction without an event",
      () =>
        Effect.gen(function* () {
          const { project, server, db } = yield* makeWorld
          const integrationID = Integration.ID.make(PROVIDER_ID)
          const oldID = Credential.ID.make("cred_steer_old")
          const newID = Credential.ID.make("cred_steer_new")
          const key = Credential.Key.make({ type: "key", key: "test" })
          const started = yield* Deferred.make<void>()
          const continueOld = yield* Deferred.make<void>()
          const dispatchChecked = yield* Deferred.make<void>()
          const promptAccounts: string[] = []
          const steerAccounts: string[] = []
          let switchBeforeDispatch = false
          let afterDispatch: Effect.Effect<void> = Effect.void

          // Simulate a committed selection from another process with no local switched event.
          const switchAccount = db
            .transaction((tx) =>
              Effect.gen(function* () {
                yield* tx.update(CredentialTable).set({ active: false }).where(eq(CredentialTable.id, oldID)).run()
                yield* tx.update(CredentialTable).set({ active: true }).where(eq(CredentialTable.id, newID)).run()
              }),
            )
            .pipe(Effect.orDie)
          const transaction: typeof db.transaction = (run, config) => {
            const operation = db.transaction(run, config)
            if (!switchBeforeDispatch || config?.behavior !== "immediate") return operation
            switchBeforeDispatch = false
            return switchAccount.pipe(
              Effect.andThen(operation),
              Effect.tap(() => afterDispatch),
            )
          }
          const hookedDatabase = new Proxy(db, {
            get(target, property: keyof typeof db) {
              if (property === "transaction") return transaction
              return target[property]
            },
          })
          const backend: AcpBackend.Descriptor = {
            id: PROVIDER_ID,
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            resolveAccount: (credential) =>
              credential ? { key: credential.id, env: { TEST_ACP_ACCOUNT: credential.id } } : undefined,
            noticePrefix: "⚠",
            detectQuotaBanner: (text) => (text === "⚠ quota reached" ? text : undefined),
            connect: async (_command, _cwd, client, signal, _resume, _mcp, env) => {
              const account = env?.TEST_ACP_ACCOUNT ?? "default"
              const sessionId = `peer-${account}`
              if (duringRetry && account === "default") {
                await Effect.runPromise(
                  db
                    .insert(CredentialTable)
                    .values({ id: newID, integration_id: integrationID, label: "new", value: key, active: true })
                    .run(),
                  { signal },
                )
              }
              return {
                sessionId,
                image: false,
                mcpServers: [],
                closed: new Promise<void>(() => {}),
                prompt: async (_blocks, written) => {
                  written?.()
                  promptAccounts.push(account)
                  if (!duringRetry && account === oldID) {
                    Effect.runSync(Deferred.succeed(started, undefined))
                    await Effect.runPromise(Deferred.await(continueOld), { signal })
                  }
                  await client.sessionUpdate({
                    sessionId,
                    update: {
                      sessionUpdate: "agent_message_chunk",
                      content: {
                        type: "text",
                        text: duringRetry && account === oldID ? "⚠ quota reached" : "Finished",
                      },
                    },
                  })
                  return { stopReason: "end_turn" as const }
                },
                steer: async (_blocks, written) => {
                  steerAccounts.push(account)
                  written?.()
                  return { stopReason: "end_turn" as const }
                },
                cancel: async () => {},
                close: async () => {},
              }
            },
          }

          const scope = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
          const one = yield* server(scope, backend, { steerFlag: !duringRetry, database: { db: hookedDatabase } })
          const credentials = Context.get(one, Credential.Service)
          yield* credentials.create({ id: oldID, integrationID, value: key })
          if (!duringRetry) yield* credentials.create({ id: newID, integrationID, value: key, activate: false })
          const sessions = Context.get(one, Session.Service)
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(project) },
            title: "Persisted ACP account selection",
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const services = Context.get(one, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
          yield* registerAcpModel(services, scope)

          if (duringRetry) {
            yield* PluginHooks.Service.use((hooks) =>
              hooks.register("session", "retry", (event) =>
                credentials.remove(oldID).pipe(
                  Effect.tap(() =>
                    Effect.sync(() => {
                      event.decision = { retry: true, delay: 0 }
                    }),
                  ),
                ),
              ),
            ).pipe(Effect.provide(services))
            yield* sessions.prompt({ sessionID: session.id, text: "Start under the selected account" })
            yield* sessions.wait(session.id)
            expect(promptAccounts).toEqual([oldID])
            const assistant = (yield* sessions.context(session.id)).findLast((message) => message.type === "assistant")
            expect(assistant?.error?.message).toContain("Active Test ACP account changed")
            return
          }

          yield* sessions.prompt({ sessionID: session.id, text: "Start under the selected account" })
          yield* Deferred.await(started)
          const kv = Context.get(one, KV.Service)
          afterDispatch = Effect.gen(function* () {
            const handoff = yield* loadSteerHandoff(kv, unsentSteerKey(session.id))
            expect(handoff.dispatching).toEqual([])
            expect(handoff.pending).toHaveLength(1)
            yield* Deferred.succeed(dispatchChecked, undefined)
          })
          const unlisten = Context.get(one, Bus.Service).onCommitted((event) => {
            if (event.type === SessionEvent.InboxDelivered.type) switchBeforeDispatch = true
          })
          yield* Effect.addFinalizer(() => Effect.sync(unlisten))
          yield* sessions.prompt({
            sessionID: session.id,
            text: "Continue under the active account",
            delivery: "steer",
          })
          yield* Deferred.await(dispatchChecked).pipe(Effect.timeout("5 seconds"))
          unlisten()
          yield* Deferred.succeed(continueOld, undefined)
          yield* sessions.wait(session.id)
          expect(steerAccounts).toEqual([])
          expect(promptAccounts).toEqual([oldID, newID])
        }),
    )

  it.live("serializes a queued steer write with a persisted account switch from another Credential instance", () =>
    Effect.gen(function* () {
      const { project, server, db } = yield* makeWorld
      const global = yield* Global.Service
      const integrationID = Integration.ID.make(PROVIDER_ID)
      const oldID = Credential.ID.make("cred_write_old")
      const newID = Credential.ID.make("cred_write_new")
      const key = Credential.Key.make({ type: "key", key: "shared-test" })
      const promptStarted = yield* Deferred.make<void>()
      const steerQueued = yield* Deferred.make<void>()
      const allowSteerWrite = yield* Deferred.make<void>()
      const releaseTurn = yield* Deferred.make<void>()
      const activationStarted = yield* Deferred.make<void>()
      const promptAccounts: string[] = []
      const steerAccounts: string[] = []
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Test ACP",
        providerID: PROVIDER_ID,
        command: ["test-acp"],
        loadTools: async () => unmappedTools,
        resolve: () => ({}),
        resolveAccount: (credential) =>
          credential ? { key: credential.id, env: { TEST_ACP_ACCOUNT: credential.id } } : undefined,
        connect: async (_command, _cwd, client, signal, _resume, _mcp, env) => {
          const account = env?.TEST_ACP_ACCOUNT ?? "default"
          const sessionId = `write-${account}`
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              promptAccounts.push(account)
              if (account === oldID) {
                Effect.runSync(Deferred.succeed(promptStarted, undefined))
                await Effect.runPromise(Deferred.await(releaseTurn), { signal })
              }
              await client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: "Finished" },
                },
              })
              return { stopReason: "end_turn" as const }
            },
            steer: async (_blocks, written) => {
              steerAccounts.push(account)
              Effect.runSync(Deferred.succeed(steerQueued, undefined))
              await Effect.runPromise(Deferred.await(allowSteerWrite), { signal })
              written?.()
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const shared = { db, path: path.join(project, "shared-lock-boundary.db") }
      const one = yield* server(scope, backend, { steerFlag: true, database: shared })
      const bus = Context.get(one, Bus.Service)
      // A second process with its own event bus and lock service, sharing persisted rows and the lock directory.
      const flockLayer = LayerNode.compile(EffectFlock.node, {
        replacements: [Global.node.replace(Layer.succeed(Global.Service, global))],
      })
      const otherProcess = yield* Layer.buildWithScope(
        Credential.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.succeed(Database.Service, shared),
              Layer.succeed(Bus.Service, Bus.Service.of({ publish: () => Effect.void } as never)),
              flockLayer,
            ),
          ),
        ),
        scope,
      )
      const credentials = Context.get(one, Credential.Service)
      const credentialsOther = Context.get(otherProcess, Credential.Service)
      yield* credentials.create({ id: oldID, integrationID, value: key })
      yield* credentials.create({ id: newID, integrationID, value: key, activate: false })
      const readActive = db
        .select({ active: CredentialTable.active, id: CredentialTable.id })
        .from(CredentialTable)
        .where(eq(CredentialTable.integration_id, integrationID))
        .all()
        .pipe(
          Effect.orDie,
          Effect.map((rows) => rows.filter((row) => row.active).map((row) => row.id)),
        )
      const sessions = Context.get(one, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Write queue account serialization",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* registerAcpModel(services, scope)
      expect(bus).toBeDefined()

      yield* sessions.prompt({ sessionID: session.id, text: "Start on old account" })
      yield* Deferred.await(promptStarted)
      yield* sessions.prompt({ sessionID: session.id, text: "Steer frame waits in the write queue", delivery: "steer" })
      yield* Deferred.await(steerQueued).pipe(Effect.timeout("5 seconds"))

      const switching = yield* Effect.forkChild(
        Deferred.succeed(activationStarted, undefined).pipe(Effect.andThen(credentialsOther.activate(newID))),
      )
      yield* Deferred.await(activationStarted)
      // The second Credential's persisted switch waits for the queued write to complete.
      yield* Effect.sleep("50 millis")
      expect(yield* readActive).toEqual([oldID])

      yield* Deferred.succeed(allowSteerWrite, undefined)
      yield* Fiber.join(switching)
      expect(yield* readActive).toEqual([newID])
      expect(steerAccounts).toEqual([oldID])
      yield* Deferred.succeed(releaseTurn, undefined)
      yield* sessions.wait(session.id)
      expect(promptAccounts).toEqual([oldID])
    }),
  )

  it.live(
    "scopes prior retry file ranges to the initial segment so reverting a steered segment keeps earlier edits",
    () =>
      Effect.gen(function* () {
        const { project, server } = yield* makeWorld
        yield* Effect.promise(() => initRepo(project))
        const xPath = path.join(project, "x.txt")
        const yPath = path.join(project, "y.txt")
        yield* Effect.promise(() => fs.writeFile(xPath, "x-before\n"))
        yield* Effect.promise(() => fs.writeFile(yPath, "y-before\n"))
        yield* Effect.promise(async () => {
          const proc = Bun.spawn(["git", "add", "x.txt", "y.txt"], { cwd: project })
          await proc.exited
          const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
          await commit.exited
        })

        let active = "a"
        const retryStarted = yield* Deferred.make<void>()
        const releaseInitial = yield* Deferred.make<void>()
        const steerReceived = yield* Deferred.make<void>()
        const releaseSteer = yield* Deferred.make<void>()
        const backend: AcpBackend.Descriptor = {
          id: PROVIDER_ID,
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          resolveAccount: () => ({ key: active, env: { TEST_ACP_ACCOUNT: active } }),
          noticePrefix: "⚠",
          detectQuotaBanner: (text) => (text === "⚠ quota reached" ? text : undefined),
          connect: async (_command, _cwd, client, signal) => {
            const account = active
            const sessionId = `retry-steer-${account}`
            return {
              sessionId,
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, written) => {
                written?.()
                if (account === "a") {
                  await fs.writeFile(xPath, "x-after\n")
                  await client.sessionUpdate({
                    sessionId,
                    update: {
                      sessionUpdate: "agent_message_chunk",
                      content: { type: "text", text: "⚠ quota reached" },
                    },
                  })
                  return { stopReason: "end_turn" as const }
                }
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    messageId: "step-1",
                    content: { type: "text", text: "segment one" },
                  } as never,
                })
                Effect.runSync(Deferred.succeed(retryStarted, undefined))
                await Effect.runPromise(Deferred.await(releaseInitial), { signal })
                return { stopReason: "end_turn" as const }
              },
              steer: async (_blocks, written) => {
                written?.()
                Effect.runSync(Deferred.succeed(steerReceived, undefined))
                await Effect.runPromise(Deferred.await(releaseSteer), { signal })
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    messageId: "step-2",
                    content: { type: "text", text: "segment two" },
                  } as never,
                })
                await fs.writeFile(yPath, "y-after\n")
                return { stopReason: "end_turn" as const }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const scope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const one = yield* server(scope, backend, { steerFlag: true })
        const sessions = Context.get(one, Session.Service)
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Retry then steer revert boundary",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const services = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
        yield* registerAcpModel(services, scope)
        yield* PluginHooks.Service.use((hooks) =>
          hooks.register("session", "retry", (event) =>
            Effect.sync(() => {
              if (event.decision.retry) return
              active = "b"
              event.decision = { retry: true, delay: 0 }
            }),
          ),
        ).pipe(Effect.provide(services))

        yield* sessions.prompt({ sessionID: session.id, text: "first turn" })
        yield* Deferred.await(retryStarted)
        const steerPrompt = yield* sessions.prompt({
          sessionID: session.id,
          text: "second segment",
          delivery: "steer",
        })
        yield* Deferred.await(steerReceived)
        yield* Deferred.succeed(releaseInitial, undefined)
        yield* Effect.sleep("20 millis")
        yield* Deferred.succeed(releaseSteer, undefined)
        yield* sessions.wait(session.id)

        expect(yield* Effect.promise(() => fs.readFile(xPath, "utf8"))).toBe("x-after\n")
        expect(yield* Effect.promise(() => fs.readFile(yPath, "utf8"))).toBe("y-after\n")

        const reverted = yield* sessions.revert.stage({
          sessionID: session.id,
          messageID: steerPrompt.id,
          files: true,
        })
        expect(reverted.messageID).toBe(steerPrompt.id)
        expect(yield* Effect.promise(() => fs.readFile(xPath, "utf8"))).toBe("x-after\n")
        expect(yield* Effect.promise(() => fs.readFile(yPath, "utf8"))).toBe("y-before\n")
      }),
  )

  it.live("protects backoff manual edits when an overlapping steer rolls over during a quota retry", () =>
    Effect.gen(function* () {
      const { project, server } = yield* makeWorld
      yield* Effect.promise(() => initRepo(project))
      const manualPath = path.join(project, "manual.txt")
      const retryPath = path.join(project, "retry.txt")
      yield* Effect.promise(() => fs.writeFile(retryPath, "before\n"))
      yield* Effect.promise(async () => {
        const proc = Bun.spawn(["git", "add", "retry.txt"], { cwd: project })
        await proc.exited
        const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
        await commit.exited
      })

      let active = "a"
      const retryScheduled = yield* Deferred.make<void>()
      const toolOpen = yield* Deferred.make<void>()
      const steerReceived = yield* Deferred.make<void>()
      const releaseInitial = yield* Deferred.make<void>()
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Test ACP",
        providerID: PROVIDER_ID,
        command: ["test-acp"],
        loadTools: async () => unmappedTools,
        resolve: () => ({}),
        resolveAccount: () => ({ key: active, env: { TEST_ACP_ACCOUNT: active } }),
        noticePrefix: "⚠",
        detectQuotaBanner: (text) => (text === "⚠ quota reached" ? text : undefined),
        connect: async (_command, _cwd, client, signal) => {
          const account = active
          const sessionId = `retry-overlap-${account}`
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              if (account === "a") {
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "⚠ quota reached" },
                  },
                })
                return { stopReason: "end_turn" as const }
              }
              await client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "tool_call",
                  toolCallId: "open-tool",
                  title: "Working",
                  kind: "other",
                  status: "in_progress",
                },
              })
              Effect.runSync(Deferred.succeed(toolOpen, undefined))
              await Effect.runPromise(Deferred.await(releaseInitial), { signal })
              await client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "tool_call_update",
                  toolCallId: "open-tool",
                  status: "completed",
                },
              })
              return { stopReason: "end_turn" as const }
            },
            steer: async (_blocks, written) => {
              written?.()
              Effect.runSync(Deferred.succeed(steerReceived, undefined))
              await client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-2",
                  content: { type: "text", text: "overlapped segment" },
                } as never,
              })
              await fs.writeFile(retryPath, "after\n")
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const one = yield* server(scope, backend, { steerFlag: true })
      const sessions = Context.get(one, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Overlapping steer after zero-edit retry",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* registerAcpModel(services, scope)
      yield* Context.get(one, Bus.Service)
        .subscribe(SessionEvent.RetryScheduled)
        .pipe(
          Stream.filter((event) => event.data.sessionID === session.id),
          Stream.take(1),
          Stream.runForEach(() => Deferred.succeed(retryScheduled, undefined)),
          Effect.forkScoped({ startImmediately: true }),
        )
      yield* PluginHooks.Service.use((hooks) =>
        hooks.register("session", "retry", (event) =>
          Effect.sync(() => {
            if (event.decision.retry) return
            active = "b"
            event.decision = { retry: true, delay: 100 }
          }),
        ),
      ).pipe(Effect.provide(services))

      const originalPrompt = yield* sessions.prompt({ sessionID: session.id, text: "first turn" })
      yield* Deferred.await(retryScheduled)
      yield* Effect.promise(() => fs.writeFile(manualPath, "manual backoff edit\n"))
      yield* Deferred.await(toolOpen)
      yield* sessions.prompt({ sessionID: session.id, text: "overlapping steer", delivery: "steer" })
      yield* Deferred.await(steerReceived)
      yield* Deferred.succeed(releaseInitial, undefined)
      yield* sessions.wait(session.id)

      const reverted = yield* sessions.revert.stage({
        sessionID: session.id,
        messageID: originalPrompt.id,
        files: true,
      })
      expect(reverted.messageID).toBe(originalPrompt.id)
      expect(yield* Effect.promise(() => fs.readFile(retryPath, "utf8"))).toBe("before\n")
      expect(yield* Effect.promise(() => fs.readFile(manualPath, "utf8"))).toBe("manual backoff edit\n")
    }),
  )

  it.live("closes the peer and releases the account lock when the prior RPC fails while a steer write is blocked", () =>
    Effect.gen(function* () {
      const { project, server, db } = yield* makeWorld
      const global = yield* Global.Service
      const integrationID = Integration.ID.make(PROVIDER_ID)
      const oldID = Credential.ID.make("cred_deadlock_old")
      const newID = Credential.ID.make("cred_deadlock_new")
      const key = Credential.Key.make({ type: "key", key: "shared-test" })
      const promptStarted = yield* Deferred.make<void>()
      const steerQueued = yield* Deferred.make<void>()
      const failPrior = yield* Deferred.make<void>()
      const closed = Promise.withResolvers<void>()
      let peerClosed = false
      let steerWrittenAfterClose = false
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Test ACP",
        providerID: PROVIDER_ID,
        command: ["test-acp"],
        loadTools: async () => unmappedTools,
        resolve: () => ({}),
        resolveAccount: (credential) =>
          credential ? { key: credential.id, env: { TEST_ACP_ACCOUNT: credential.id } } : undefined,
        connect: async (_command, _cwd, _client, signal, _resume, _mcp, env) => {
          const account = env?.TEST_ACP_ACCOUNT ?? "default"
          return {
            sessionId: `deadlock-${account}`,
            image: false,
            mcpServers: [],
            closed: closed.promise,
            prompt: async (_blocks, written) => {
              written?.()
              Effect.runSync(Deferred.succeed(promptStarted, undefined))
              await Effect.runPromise(Deferred.await(failPrior), { signal })
              throw new Error("prior RPC failed while steer write was blocked")
            },
            steer: async (_blocks, written) => {
              Effect.runSync(Deferred.succeed(steerQueued, undefined))
              // Simulate a blocked stdin write queue that never completes until the peer is closed.
              await closed.promise
              if (!peerClosed) {
                steerWrittenAfterClose = true
                written?.()
              }
              throw new Error("peer closed before steer frame was written")
            },
            cancel: async () => {},
            close: async () => {
              peerClosed = true
              closed.resolve()
            },
          }
        },
      }

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const shared = { db, path: path.join(project, "shared-deadlock-boundary.db") }
      const one = yield* server(scope, backend, { steerFlag: true, database: shared })
      const flockLayer = LayerNode.compile(EffectFlock.node, {
        replacements: [Global.node.replace(Layer.succeed(Global.Service, global))],
      })
      const otherProcess = yield* Layer.buildWithScope(
        Credential.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.succeed(Database.Service, shared),
              Layer.succeed(Bus.Service, Bus.Service.of({ publish: () => Effect.void } as never)),
              flockLayer,
            ),
          ),
        ),
        scope,
      )
      const credentials = Context.get(one, Credential.Service)
      const credentialsOther = Context.get(otherProcess, Credential.Service)
      yield* credentials.create({ id: oldID, integrationID, value: key })
      yield* credentials.create({ id: newID, integrationID, value: key, activate: false })

      const sessions = Context.get(one, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Prior RPC failure with blocked steer write",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* registerAcpModel(services, scope)

      yield* sessions.prompt({ sessionID: session.id, text: "Start turn" })
      yield* Deferred.await(promptStarted)
      yield* sessions.prompt({ sessionID: session.id, text: "Blocked steer", delivery: "steer" })
      yield* Deferred.await(steerQueued).pipe(Effect.timeout("5 seconds"))

      const switching = yield* Effect.forkChild(credentialsOther.activate(newID))
      yield* Deferred.succeed(failPrior, undefined)

      yield* sessions.wait(session.id).pipe(Effect.timeout("5 seconds"))
      yield* Fiber.join(switching).pipe(Effect.timeout("5 seconds"))
      expect(peerClosed).toBe(true)
      expect(steerWrittenAfterClose).toBe(false)

      const messages = yield* sessions.context(session.id)
      const unconfirmedFailure = messages.find(
        (message) =>
          message.type === "assistant" && message.error?.message.includes("Mid-turn steer delivery was not confirmed"),
      )
      expect(unconfirmedFailure).toBeDefined()
    }),
  )

  for (const change of ["agent", "model"] as const)
    it.live(
      `cancels quota retry and preserves file revert boundary when the user switches ${change} during backoff`,
      () =>
        Effect.gen(function* () {
          const { project, server } = yield* makeWorld
          yield* Effect.promise(() => initRepo(project))
          const firstPath = path.join(project, "first.txt")
          yield* Effect.promise(() => fs.writeFile(firstPath, "before\n"))
          yield* Effect.promise(async () => {
            const proc = Bun.spawn(["git", "add", "first.txt"], { cwd: project })
            await proc.exited
            const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
            await commit.exited
          })

          let promptCalls = 0
          const retryScheduled = yield* Deferred.make<void>()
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
              const sessionId = `retry-config-${promptCalls}`
              return {
                sessionId,
                image: false,
                mcpServers: [],
                closed: new Promise<void>(() => {}),
                prompt: async (_blocks, written) => {
                  written?.()
                  promptCalls += 1
                  await fs.writeFile(firstPath, "first-attempt\n")
                  await client.sessionUpdate({
                    sessionId,
                    update: {
                      sessionUpdate: "agent_message_chunk",
                      content: { type: "text", text: "⚠ quota reached" },
                    },
                  })
                  return { stopReason: "end_turn" as const }
                },
                cancel: async () => {},
                close: async () => {},
              }
            },
          }

          const scope = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
          const one = yield* server(scope, backend)
          const sessions = Context.get(one, Session.Service)
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(project) },
            title: `Retry config change (${change})`,
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const services = Context.get(one, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
          yield* registerAcpModel(services, scope)
          yield* Context.get(one, Bus.Service)
            .subscribe(SessionEvent.RetryScheduled)
            .pipe(
              Stream.filter((event) => event.data.sessionID === session.id),
              Stream.take(1),
              Stream.runForEach(() => Deferred.succeed(retryScheduled, undefined)),
              Effect.forkScoped({ startImmediately: true }),
            )
          yield* PluginHooks.Service.use((hooks) =>
            hooks.register("session", "retry", (event) =>
              Effect.sync(() => {
                if (event.decision.retry) return
                event.decision = { retry: true, delay: 120 }
              }),
            ),
          ).pipe(Effect.provide(services))

          const prompt = yield* sessions.prompt({ sessionID: session.id, text: "edit file" })
          yield* Deferred.await(retryScheduled)
          if (change === "agent") {
            yield* sessions.switchAgent({ sessionID: session.id, agent: Agent.ID.make("plan") })
          } else {
            yield* sessions.switchModel({
              sessionID: session.id,
              model: Model.Ref.make({ id: Model.ID.make("other-model"), providerID: PROVIDER_ID }),
            })
          }
          yield* sessions.wait(session.id)

          expect(promptCalls).toBe(1)
          const messages = yield* sessions.context(session.id)
          const assistant = messages.find((message) => message.type === "assistant")
          expect(assistant?.error?.type).toBe("aborted")

          const reverted = yield* sessions.revert.stage({
            sessionID: session.id,
            messageID: prompt.id,
            files: true,
          })
          expect(reverted.messageID).toBe(prompt.id)
          expect(yield* Effect.promise(() => fs.readFile(firstPath, "utf8"))).toBe("before\n")
        }),
    )

  it.live("interrupts a steer waiting on a contested account lock without breaking the holder's lock", () =>
    Effect.gen(function* () {
      const { project, server, db } = yield* makeWorld
      const integrationID = Integration.ID.make(PROVIDER_ID)
      const credID = Credential.ID.make("cred_contested_lock")
      const key = Credential.Key.make({ type: "key", key: "shared-test" })
      const aPromptStarted = yield* Deferred.make<void>()
      const bPromptStarted = yield* Deferred.make<void>()
      const aSteerBlocked = yield* Deferred.make<void>()
      const releaseASteer = yield* Deferred.make<void>()
      const releaseATurn = yield* Deferred.make<void>()
      const releaseBTurn = yield* Deferred.make<void>()
      let peerCount = 0
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Test ACP",
        providerID: PROVIDER_ID,
        command: ["test-acp"],
        loadTools: async () => unmappedTools,
        resolve: () => ({}),
        resolveAccount: (credential) =>
          credential ? { key: credential.id, env: { TEST_ACP_ACCOUNT: credential.id } } : undefined,
        connect: async (_command, _cwd, client, signal) => {
          const which = ++peerCount
          const sessionId = `contested-${which}`
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              if (which === 1) {
                Effect.runSync(Deferred.succeed(aPromptStarted, undefined))
                await Effect.runPromise(Deferred.await(releaseATurn), { signal })
              } else {
                Effect.runSync(Deferred.succeed(bPromptStarted, undefined))
                await Effect.runPromise(Deferred.await(releaseBTurn), { signal })
              }
              await client.sessionUpdate({
                sessionId,
                update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "done" } },
              })
              return { stopReason: "end_turn" as const }
            },
            steer: async (_blocks, written) => {
              if (which === 1) {
                Effect.runSync(Deferred.succeed(aSteerBlocked, undefined))
                await Effect.runPromise(Deferred.await(releaseASteer), { signal })
              }
              written?.()
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const shared = { db, path: path.join(project, "shared-contested-lock.db") }
      const one = yield* server(scope, backend, { steerFlag: true, database: shared })
      const credentials = Context.get(one, Credential.Service)
      yield* credentials.create({ id: credID, integrationID, value: key })
      const sessions = Context.get(one, Session.Service)
      const sessionA = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Holder session A",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const sessionB = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Waiter session B",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(sessionA.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* registerAcpModel(services, scope)

      yield* sessions.prompt({ sessionID: sessionA.id, text: "Run A" })
      yield* Deferred.await(aPromptStarted)
      yield* sessions.prompt({ sessionID: sessionB.id, text: "Run B" })
      yield* Deferred.await(bPromptStarted)

      // Session A acquires credential-switch lock and blocks waiting for its steer frame to write.
      yield* sessions.prompt({ sessionID: sessionA.id, text: "Hold lock A", delivery: "steer" })
      yield* Deferred.await(aSteerBlocked).pipe(Effect.timeout("5 seconds"))

      // Session B submits a steer that blocks trying to acquire the same credential-switch lock.
      yield* sessions.prompt({ sessionID: sessionB.id, text: "Contend lock B", delivery: "steer" })
      yield* Effect.sleep("50 millis")

      // Stopping Session B must abort quickly (well under the 5-minute lock timeout) without breaking A.
      yield* sessions.interrupt(sessionB.id)
      yield* sessions.wait(sessionB.id).pipe(Effect.timeout("5 seconds"))

      yield* Deferred.succeed(releaseASteer, undefined)
      yield* Deferred.succeed(releaseATurn, undefined)
      yield* sessions.wait(sessionA.id).pipe(Effect.timeout("5 seconds"))
    }),
  )

  it.live("aborts retry before prompt dispatch when model or same-agent permissions change during peer connect", () =>
    Effect.gen(function* () {
      for (const mode of ["model", "agent-permission"] as const) {
        const { project, server } = yield* makeWorld
        yield* Effect.promise(() => initRepo(project))
        const firstPath = path.join(project, "first.txt")
        yield* Effect.promise(() => fs.writeFile(firstPath, "before\n"))
        yield* Effect.promise(async () => {
          const proc = Bun.spawn(["git", "add", "first.txt"], { cwd: project })
          await proc.exited
          const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
          await commit.exited
        })

        let connects = 0
        let promptCalls = 0
        const secondConnectEntered = yield* Deferred.make<void>()
        const releaseSecondConnect = yield* Deferred.make<void>()
        const backend: AcpBackend.Descriptor = {
          id: PROVIDER_ID,
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          noticePrefix: "⚠",
          detectQuotaBanner: (text) => (text === "⚠ quota reached" ? text : undefined),
          connect: async (_command, _cwd, client, signal) => {
            const which = ++connects
            if (which === 2) {
              Effect.runSync(Deferred.succeed(secondConnectEntered, undefined))
              await Effect.runPromise(Deferred.await(releaseSecondConnect), { signal })
            }
            const sessionId = `retry-connect-${which}`
            return {
              sessionId,
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, written) => {
                written?.()
                promptCalls += 1
                await fs.writeFile(firstPath, "first-attempt\n")
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "⚠ quota reached" },
                  },
                })
                return { stopReason: "end_turn" as const }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const scope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const one = yield* server(scope, backend)
        const sessions = Context.get(one, Session.Service)
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: `Retry connect race (${mode})`,
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const services = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
        yield* registerAcpModel(services, scope)
        yield* PluginHooks.Service.use((hooks) =>
          hooks.register("session", "retry", (event) =>
            Effect.sync(() => {
              if (event.decision.retry) return
              event.decision = { retry: true, delay: 0 }
            }),
          ),
        ).pipe(Effect.provide(services))

        const prompt = yield* sessions.prompt({ sessionID: session.id, text: "edit file" })
        yield* Deferred.await(secondConnectEntered).pipe(Effect.timeout("5 seconds"))
        if (mode === "model") {
          yield* sessions.switchModel({
            sessionID: session.id,
            model: Model.Ref.make({ id: Model.ID.make("other-model"), providerID: PROVIDER_ID }),
          })
        } else {
          yield* Agent.Service.use((agents) =>
            agents.transform((editor) => {
              editor.update(Agent.ID.make("build"), (agent) => {
                agent.permissions = [...agent.permissions, { action: "shell", resource: "*", effect: "deny" }]
              })
            }),
          ).pipe(Effect.provide(services), Scope.provide(scope))
        }
        yield* Deferred.succeed(releaseSecondConnect, undefined)
        yield* sessions.wait(session.id).pipe(Effect.timeout("5 seconds"))

        expect(promptCalls).toBe(1)
        const reverted = yield* sessions.revert.stage({
          sessionID: session.id,
          messageID: prompt.id,
          files: true,
        })
        expect(reverted.messageID).toBe(prompt.id)
        expect(yield* Effect.promise(() => fs.readFile(firstPath, "utf8"))).toBe("before\n")
      }
    }),
  )

  it.live(
    "refuses file revert when the user manually edited the same file during backoff before cancelling retry",
    () =>
      Effect.gen(function* () {
        const { project, server } = yield* makeWorld
        yield* Effect.promise(() => initRepo(project))
        const aPath = path.join(project, "a.txt")
        yield* Effect.promise(() => fs.writeFile(aPath, "before\n"))
        yield* Effect.promise(async () => {
          const proc = Bun.spawn(["git", "add", "a.txt"], { cwd: project })
          await proc.exited
          const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
          await commit.exited
        })

        const retryScheduled = yield* Deferred.make<void>()
        const backend: AcpBackend.Descriptor = {
          id: PROVIDER_ID,
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          noticePrefix: "⚠",
          detectQuotaBanner: (text) => (text === "⚠ quota reached" ? text : undefined),
          connect: async (_command, _cwd, client) => ({
            sessionId: "cancel-overlap",
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              await fs.writeFile(aPath, "attempt-one\n")
              await client.sessionUpdate({
                sessionId: "cancel-overlap",
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: "⚠ quota reached" },
                },
              })
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }),
        }

        const scope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const one = yield* server(scope, backend)
        const sessions = Context.get(one, Session.Service)
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Cancelled retry same-file backoff edit",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const services = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
        yield* registerAcpModel(services, scope)
        yield* Context.get(one, Bus.Service)
          .subscribe(SessionEvent.RetryScheduled)
          .pipe(
            Stream.filter((event) => event.data.sessionID === session.id),
            Stream.take(1),
            Stream.runForEach(() => Deferred.succeed(retryScheduled, undefined)),
            Effect.forkScoped({ startImmediately: true }),
          )
        yield* PluginHooks.Service.use((hooks) =>
          hooks.register("session", "retry", (event) =>
            Effect.sync(() => {
              if (event.decision.retry) return
              event.decision = { retry: true, delay: 120 }
            }),
          ),
        ).pipe(Effect.provide(services))

        const prompt = yield* sessions.prompt({ sessionID: session.id, text: "edit a" })
        yield* Deferred.await(retryScheduled)
        yield* Effect.promise(() => fs.writeFile(aPath, "user-manual-backoff\n"))
        yield* sessions.switchModel({
          sessionID: session.id,
          model: Model.Ref.make({ id: Model.ID.make("other-model"), providerID: PROVIDER_ID }),
        })
        yield* sessions.wait(session.id)

        const failure = yield* Effect.flip(
          sessions.revert.stage({ sessionID: session.id, messageID: prompt.id, files: true }),
        )
        expect(failure).toBeInstanceOf(Snapshot.Error)
        expect(yield* Effect.promise(() => fs.readFile(aPath, "utf8"))).toBe("user-manual-backoff\n")
      }),
  )

  it.live(
    "finishes session B immediately on end_turn even while its steer is waiting on a contested account lock",
    () =>
      Effect.gen(function* () {
        const { project, server, db } = yield* makeWorld
        const integrationID = Integration.ID.make(PROVIDER_ID)
        const credID = Credential.ID.make("cred_end_turn_lock")
        const key = Credential.Key.make({ type: "key", key: "shared-test" })
        const aPromptStarted = yield* Deferred.make<void>()
        const bPromptStarted = yield* Deferred.make<void>()
        const aSteerBlocked = yield* Deferred.make<void>()
        const bSteerPromoted = yield* Deferred.make<void>()
        const releaseASteer = yield* Deferred.make<void>()
        const releaseATurn = yield* Deferred.make<void>()
        const releaseBTurn = yield* Deferred.make<void>()
        let peerCount = 0
        const backend: AcpBackend.Descriptor = {
          id: PROVIDER_ID,
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          resolveAccount: (credential) =>
            credential ? { key: credential.id, env: { TEST_ACP_ACCOUNT: credential.id } } : undefined,
          connect: async (_command, _cwd, client, signal) => {
            const which = ++peerCount
            const sessionId = `end-turn-lock-${which}`
            return {
              sessionId,
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, written) => {
                written?.()
                if (which === 1) {
                  Effect.runSync(Deferred.succeed(aPromptStarted, undefined))
                  await Effect.runPromise(Deferred.await(releaseATurn), { signal })
                } else {
                  Effect.runSync(Deferred.succeed(bPromptStarted, undefined))
                  await Effect.runPromise(Deferred.await(releaseBTurn), { signal })
                }
                await client.sessionUpdate({
                  sessionId,
                  update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "done" } },
                })
                return { stopReason: "end_turn" as const }
              },
              steer: async (_blocks, written) => {
                if (which === 1) {
                  Effect.runSync(Deferred.succeed(aSteerBlocked, undefined))
                  await Effect.runPromise(Deferred.await(releaseASteer), { signal })
                }
                written?.()
                return { stopReason: "end_turn" as const }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const scope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const shared = { db, path: path.join(project, "shared-end-turn-lock.db") }
        const one = yield* server(scope, backend, { steerFlag: true, database: shared })
        const credentials = Context.get(one, Credential.Service)
        yield* credentials.create({ id: credID, integrationID, value: key })
        const sessions = Context.get(one, Session.Service)
        const sessionA = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Lock holder A",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const sessionB = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Lock waiter B",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const services = Context.get(one, LocationServiceMap.Service).get(sessionA.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
        yield* registerAcpModel(services, scope)
        yield* Context.get(one, Bus.Service)
          .subscribe(SessionEvent.InboxDelivered)
          .pipe(
            Stream.filter((event) => event.data.sessionID === sessionB.id),
            Stream.drop(1),
            Stream.take(1),
            Stream.runForEach(() => Deferred.succeed(bSteerPromoted, undefined)),
            Effect.forkScoped({ startImmediately: true }),
          )

        yield* sessions.prompt({ sessionID: sessionA.id, text: "Run A" })
        yield* Deferred.await(aPromptStarted)
        yield* sessions.prompt({ sessionID: sessionB.id, text: "Run B" })
        yield* Deferred.await(bPromptStarted)

        yield* sessions.prompt({ sessionID: sessionA.id, text: "Hold lock A", delivery: "steer" })
        yield* Deferred.await(aSteerBlocked).pipe(Effect.timeout("5 seconds"))

        yield* sessions.prompt({ sessionID: sessionB.id, text: "Wait lock B", delivery: "steer" })
        yield* Deferred.await(bSteerPromoted).pipe(Effect.timeout("5 seconds"))

        // B's original RPC completes with end_turn while A still holds the lock: B must finish immediately.
        yield* Deferred.succeed(releaseBTurn, undefined)
        yield* sessions.wait(sessionB.id).pipe(Effect.timeout("5 seconds"))

        yield* Deferred.succeed(releaseASteer, undefined)
        yield* Deferred.succeed(releaseATurn, undefined)
        yield* sessions.wait(sessionA.id).pipe(Effect.timeout("5 seconds"))
      }),
  )

  it.live(
    "treats a steer as confirmed when its valid response arrives before the write callback and guards file revert",
    () =>
      Effect.gen(function* () {
        const { project, server } = yield* makeWorld
        yield* Effect.promise(() => initRepo(project))
        const filePath = path.join(project, "steered.txt")
        yield* Effect.promise(() => fs.writeFile(filePath, "before\n"))
        yield* Effect.promise(async () => {
          const proc = Bun.spawn(["git", "add", "steered.txt"], { cwd: project })
          await proc.exited
          const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
          await commit.exited
        })
        const promptStarted = yield* Deferred.make<void>()
        const steerResolved = yield* Deferred.make<void>()
        const releasePrompt = yield* Deferred.make<void>()
        let lateWritten: (() => void) | undefined
        const backend: AcpBackend.Descriptor = {
          id: PROVIDER_ID,
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, signal) => {
            const sessionId = "early-response-steer"
            return {
              sessionId,
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, written) => {
                written?.()
                if (lateWritten) {
                  await client.sessionUpdate({
                    sessionId,
                    update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "turn two" } },
                  })
                  return { stopReason: "end_turn" as const }
                }
                Effect.runSync(Deferred.succeed(promptStarted, undefined))
                await Effect.runPromise(Deferred.await(releasePrompt), { signal })
                await client.sessionUpdate({
                  sessionId,
                  update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "turn one" } },
                })
                return { stopReason: "end_turn" as const }
              },
              steer: async (_blocks, written) => {
                // Resolve with a valid end_turn response BEFORE the stream write callback fires.
                lateWritten = written
                await fs.writeFile(filePath, "after-steer\n")
                await client.sessionUpdate({
                  sessionId,
                  update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "steered reply" } },
                })
                Effect.runSync(Deferred.succeed(steerResolved, undefined))
                return { stopReason: "end_turn" as const }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const scope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const one = yield* server(scope, backend, { steerFlag: true })
        const sessions = Context.get(one, Session.Service)
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Early response before written callback",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const services = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
        yield* registerAcpModel(services, scope)

        yield* sessions.prompt({ sessionID: session.id, text: "First turn" })
        yield* Deferred.await(promptStarted)
        const steerPrompt = yield* sessions.prompt({ sessionID: session.id, text: "Fast steer", delivery: "steer" })
        yield* Deferred.await(steerResolved).pipe(Effect.timeout("5 seconds"))
        yield* Deferred.succeed(releasePrompt, undefined)
        yield* sessions.wait(session.id)

        // File revert at the unrolled-over steer boundary must be refused conservatively.
        const revertErr = yield* Effect.flip(
          sessions.revert.stage({ sessionID: session.id, messageID: steerPrompt.id, files: true }),
        )
        expect(revertErr).toBeInstanceOf(Snapshot.Error)
        expect(yield* Effect.promise(() => fs.readFile(filePath, "utf8"))).toBe("after-steer\n")

        // Next drain must not emit a spurious unconfirmed-delivery failure for the already-confirmed steer.
        yield* sessions.prompt({ sessionID: session.id, text: "Follow-up turn" })
        yield* sessions.wait(session.id)
        const messages = yield* sessions.context(session.id)
        const failed = messages.filter((message) => message.type === "assistant" && message.error)
        expect(failed).toHaveLength(0)
      }),
  )

  it.live("aborts retry when default agent changes or ACP route switches to native during peer connect", () =>
    Effect.gen(function* () {
      for (const mode of ["default-agent", "native-route"] as const) {
        const { project, server } = yield* makeWorld
        let connects = 0
        let promptCalls = 0
        const secondConnectEntered = yield* Deferred.make<void>()
        const releaseSecondConnect = yield* Deferred.make<void>()
        const backend: AcpBackend.Descriptor = {
          id: PROVIDER_ID,
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          noticePrefix: "⚠",
          detectQuotaBanner: (text) => (text === "⚠ quota reached" ? text : undefined),
          connect: async (_command, _cwd, client, signal) => {
            const which = ++connects
            if (which === 2) {
              Effect.runSync(Deferred.succeed(secondConnectEntered, undefined))
              await Effect.runPromise(Deferred.await(releaseSecondConnect), { signal })
            }
            const sessionId = `retry-route-${which}`
            return {
              sessionId,
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, written) => {
                written?.()
                promptCalls += 1
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "⚠ quota reached" },
                  },
                })
                return { stopReason: "end_turn" as const }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const scope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const one = yield* server(scope, backend)
        const sessions = Context.get(one, Session.Service)
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: `Retry route change (${mode})`,
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const services = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
        yield* registerAcpModel(services, scope)
        yield* PluginHooks.Service.use((hooks) =>
          hooks.register("session", "retry", (event) =>
            Effect.sync(() => {
              if (event.decision.retry) return
              event.decision = { retry: true, delay: 0 }
            }),
          ),
        ).pipe(Effect.provide(services))

        yield* sessions.prompt({ sessionID: session.id, text: "run turn" })
        yield* Deferred.await(secondConnectEntered).pipe(Effect.timeout("5 seconds"))
        if (mode === "default-agent") {
          yield* Agent.Service.use((agents) =>
            agents.transform((editor) => {
              editor.default(Agent.ID.make("plan"))
            }),
          ).pipe(Effect.provide(services), Scope.provide(scope))
        } else {
          yield* Provider.Service.use((providers) =>
            providers.transform((editor) => {
              editor.add({
                info: { id: PROVIDER_ID, name: "Native API", activation: "enabled", package: "@ai-sdk/test" },
                models: [{ ...Model.Info.default(PROVIDER_ID, MODEL_ID), package: "@ai-sdk/test" }],
              })
            }),
          ).pipe(Effect.provide(services), Scope.provide(scope))
        }
        yield* Deferred.succeed(releaseSecondConnect, undefined)
        yield* sessions.wait(session.id).pipe(Effect.timeout("5 seconds"))
        expect(promptCalls).toBe(1)
      }
    }),
  )

  it.live(
    "refuses file revert when settled snapshot capture fails on a cancelled retry, while allowing files: false",
    () =>
      Effect.gen(function* () {
        const { project, server } = yield* makeWorld
        yield* Effect.promise(() => initRepo(project))
        const aPath = path.join(project, "a.txt")
        yield* Effect.promise(() => fs.writeFile(aPath, "before\n"))
        yield* Effect.promise(async () => {
          const proc = Bun.spawn(["git", "add", "a.txt"], { cwd: project })
          await proc.exited
          const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
          await commit.exited
        })

        const retryScheduled = yield* Deferred.make<void>()
        const backend: AcpBackend.Descriptor = {
          id: PROVIDER_ID,
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          noticePrefix: "⚠",
          detectQuotaBanner: (text) => (text === "⚠ quota reached" ? text : undefined),
          connect: async (_command, _cwd, client) => ({
            sessionId: "unverified-settled",
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              await fs.writeFile(aPath, "attempt-one\n")
              await client.sessionUpdate({
                sessionId: "unverified-settled",
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: "⚠ quota reached" },
                },
              })
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }),
        }

        const scope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const one = yield* server(scope, backend)
        const sessions = Context.get(one, Session.Service)
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Unverified settled snapshot on cancelled retry",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const services = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
        yield* registerAcpModel(services, scope)
        yield* Context.get(one, Bus.Service)
          .subscribe(SessionEvent.RetryScheduled)
          .pipe(
            Stream.filter((event) => event.data.sessionID === session.id),
            Stream.take(1),
            Stream.runForEach(() => Deferred.succeed(retryScheduled, undefined)),
            Effect.forkScoped({ startImmediately: true }),
          )
        yield* PluginHooks.Service.use((hooks) =>
          hooks.register("session", "retry", (event) =>
            Effect.sync(() => {
              if (event.decision.retry) return
              event.decision = { retry: true, delay: 120 }
            }),
          ),
        ).pipe(Effect.provide(services))

        const prompt = yield* sessions.prompt({ sessionID: session.id, text: "edit a" })
        yield* Deferred.await(retryScheduled)
        // Simulate a transient git failure during cancelled-retry settlement by temporarily moving .git away.
        const gitDir = path.join(project, ".git")
        const hiddenGit = path.join(project, ".git-hidden")
        yield* Effect.promise(() => fs.writeFile(aPath, "manual-edit\n"))
        yield* Effect.promise(() => fs.rename(gitDir, hiddenGit))
        yield* sessions.switchModel({
          sessionID: session.id,
          model: Model.Ref.make({ id: Model.ID.make("other-model"), providerID: PROVIDER_ID }),
        })
        yield* sessions.wait(session.id)
        // Restore .git before revert so revert itself can inspect git snapshots and must fail on unverified marker.
        yield* Effect.promise(() => fs.rename(hiddenGit, gitDir))

        const failure = yield* Effect.flip(
          sessions.revert.stage({ sessionID: session.id, messageID: prompt.id, files: true }),
        )
        expect(failure).toBeInstanceOf(Snapshot.Error)
        expect(yield* Effect.promise(() => fs.readFile(aPath, "utf8"))).toBe("manual-edit\n")

        const transcriptOnly = yield* sessions.revert.stage({
          sessionID: session.id,
          messageID: prompt.id,
          files: false,
        })
        expect(transcriptOnly.messageID).toBe(prompt.id)
        expect(yield* Effect.promise(() => fs.readFile(aPath, "utf8"))).toBe("manual-edit\n")
      }),
  )

  it.live("rejects a steer after acquiring the account lock when same-agent permissions changed while waiting", () =>
    Effect.gen(function* () {
      const { project, server, db } = yield* makeWorld
      const integrationID = Integration.ID.make(PROVIDER_ID)
      const credID = Credential.ID.make("cred_perm_lock")
      const key = Credential.Key.make({ type: "key", key: "shared-test" })
      const aPromptStarted = yield* Deferred.make<void>()
      const bPromptStarted = yield* Deferred.make<void>()
      const aSteerBlocked = yield* Deferred.make<void>()
      const bSteerPromoted = yield* Deferred.make<void>()
      const releaseASteer = yield* Deferred.make<void>()
      const releaseATurn = yield* Deferred.make<void>()
      const releaseBTurn = yield* Deferred.make<void>()
      let peerCount = 0
      let bSteerDispatched = 0
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Test ACP",
        providerID: PROVIDER_ID,
        command: ["test-acp"],
        loadTools: async () => unmappedTools,
        resolve: () => ({}),
        resolveAccount: (credential) =>
          credential ? { key: credential.id, env: { TEST_ACP_ACCOUNT: credential.id } } : undefined,
        connect: async (_command, _cwd, client, signal) => {
          const which = ++peerCount
          const sessionId = `perm-lock-${which}`
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              if (which === 1) {
                Effect.runSync(Deferred.succeed(aPromptStarted, undefined))
                await Effect.runPromise(Deferred.await(releaseATurn), { signal })
              } else {
                Effect.runSync(Deferred.succeed(bPromptStarted, undefined))
                await Effect.runPromise(Deferred.await(releaseBTurn), { signal })
              }
              await client.sessionUpdate({
                sessionId,
                update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "done" } },
              })
              return { stopReason: "end_turn" as const }
            },
            steer: async (_blocks, written) => {
              if (which === 1) {
                Effect.runSync(Deferred.succeed(aSteerBlocked, undefined))
                await Effect.runPromise(Deferred.await(releaseASteer), { signal })
              } else {
                bSteerDispatched += 1
              }
              written?.()
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const shared = { db, path: path.join(project, "shared-perm-lock.db") }
      const one = yield* server(scope, backend, { steerFlag: true, database: shared })
      const credentials = Context.get(one, Credential.Service)
      yield* credentials.create({ id: credID, integrationID, value: key })
      const sessions = Context.get(one, Session.Service)
      const sessionA = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Lock holder A",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const sessionB = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Permission waiter B",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(sessionA.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* registerAcpModel(services, scope)
      yield* Context.get(one, Bus.Service)
        .subscribe(SessionEvent.InboxDelivered)
        .pipe(
          Stream.filter((event) => event.data.sessionID === sessionB.id),
          Stream.drop(1),
          Stream.take(1),
          Stream.runForEach(() => Deferred.succeed(bSteerPromoted, undefined)),
          Effect.forkScoped({ startImmediately: true }),
        )

      yield* sessions.prompt({ sessionID: sessionA.id, text: "Run A" })
      yield* Deferred.await(aPromptStarted)
      yield* sessions.prompt({ sessionID: sessionB.id, text: "Run B" })
      yield* Deferred.await(bPromptStarted)

      yield* sessions.prompt({ sessionID: sessionA.id, text: "Hold lock A", delivery: "steer" })
      yield* Deferred.await(aSteerBlocked).pipe(Effect.timeout("5 seconds"))

      yield* sessions.prompt({ sessionID: sessionB.id, text: "Steer B while waiting", delivery: "steer" })
      yield* Deferred.await(bSteerPromoted).pipe(Effect.timeout("5 seconds"))

      // Tighten build agent permissions while B is waiting to acquire the account lock.
      yield* Agent.Service.use((agents) =>
        agents.transform((editor) => {
          editor.update(Agent.ID.make("build"), (agent) => {
            agent.permissions = [...agent.permissions, { action: "shell", resource: "*", effect: "deny" }]
          })
        }),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* Deferred.succeed(releaseASteer, undefined)
      yield* Deferred.succeed(releaseATurn, undefined)
      yield* sessions.wait(sessionA.id).pipe(Effect.timeout("5 seconds"))
      // Keep B's original RPC active while B acquires the lock and rejects the stale-permission steer.
      yield* Effect.sleep("50 millis")
      expect(bSteerDispatched).toBe(0)

      yield* Deferred.succeed(releaseBTurn, undefined)
      yield* sessions.wait(sessionB.id).pipe(Effect.timeout("5 seconds"))
      expect(bSteerDispatched).toBe(0)
    }),
  )

  it.live("aborts retry when the model is removed from available models during backoff", () =>
    Effect.gen(function* () {
      const { project, server } = yield* makeWorld
      let promptCalls = 0
      const retryScheduled = yield* Deferred.make<void>()
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Test ACP",
        providerID: PROVIDER_ID,
        command: ["test-acp"],
        loadTools: async () => unmappedTools,
        resolve: (available, model) =>
          available.some((item) => item.providerID === model.providerID && item.id === model.id) ? {} : undefined,
        noticePrefix: "⚠",
        detectQuotaBanner: (text) => (text === "⚠ quota reached" ? text : undefined),
        connect: async (_command, _cwd, client) => ({
          sessionId: `retry-removed-${promptCalls}`,
          image: false,
          mcpServers: [],
          closed: new Promise<void>(() => {}),
          prompt: async (_blocks, written) => {
            written?.()
            promptCalls += 1
            await client.sessionUpdate({
              sessionId: `retry-removed-${promptCalls - 1}`,
              update: {
                sessionUpdate: "agent_message_chunk",
                content: { type: "text", text: "⚠ quota reached" },
              },
            })
            return { stopReason: "end_turn" as const }
          },
          cancel: async () => {},
          close: async () => {},
        }),
      }

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const one = yield* server(scope, backend)
      const sessions = Context.get(one, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Retry model disabled during backoff",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* registerAcpModel(services, scope)
      yield* Context.get(one, Bus.Service)
        .subscribe(SessionEvent.RetryScheduled)
        .pipe(
          Stream.filter((event) => event.data.sessionID === session.id),
          Stream.take(1),
          Stream.runForEach(() => Deferred.succeed(retryScheduled, undefined)),
          Effect.forkScoped({ startImmediately: true }),
        )
      yield* PluginHooks.Service.use((hooks) =>
        hooks.register("session", "retry", (event) =>
          Effect.sync(() => {
            if (event.decision.retry) return
            event.decision = { retry: true, delay: 120 }
          }),
        ),
      ).pipe(Effect.provide(services))

      yield* sessions.prompt({ sessionID: session.id, text: "run turn" })
      yield* Deferred.await(retryScheduled)
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) => {
          editor.add({
            info: { id: PROVIDER_ID, name: "Test ACP", activation: "enabled", package: "" },
            models: [{ ...Model.Info.default(PROVIDER_ID, MODEL_ID), enabled: false }],
          })
        }),
      ).pipe(Effect.provide(services), Scope.provide(scope))
      yield* sessions.wait(session.id)
      expect(promptCalls).toBe(1)
    }),
  )

  it.live("protects manual edits to a touched file when Stop interrupts a scheduled retry inside turn finalizer", () =>
    Effect.gen(function* () {
      const { project, server } = yield* makeWorld
      yield* Effect.promise(() => initRepo(project))
      const aPath = path.join(project, "a.txt")
      yield* Effect.promise(() => fs.writeFile(aPath, "before\n"))
      yield* Effect.promise(async () => {
        const proc = Bun.spawn(["git", "add", "a.txt"], { cwd: project })
        await proc.exited
        const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
        await commit.exited
      })

      const retryScheduled = yield* Deferred.make<void>()
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Test ACP",
        providerID: PROVIDER_ID,
        command: ["test-acp"],
        loadTools: async () => unmappedTools,
        resolve: () => ({}),
        noticePrefix: "⚠",
        detectQuotaBanner: (text) => (text === "⚠ quota reached" ? text : undefined),
        connect: async (_command, _cwd, client) => ({
          sessionId: "finalizer-stop",
          image: false,
          mcpServers: [],
          closed: new Promise<void>(() => {}),
          prompt: async (_blocks, written) => {
            written?.()
            await fs.writeFile(aPath, "attempt-one\n")
            await client.sessionUpdate({
              sessionId: "finalizer-stop",
              update: {
                sessionUpdate: "agent_message_chunk",
                content: { type: "text", text: "⚠ quota reached" },
              },
            })
            return { stopReason: "end_turn" as const }
          },
          cancel: async () => {},
          close: async () => {},
        }),
      }

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const one = yield* server(scope, backend)
      const sessions = Context.get(one, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Stop during retry backoff after manual edit",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* registerAcpModel(services, scope)
      yield* Context.get(one, Bus.Service)
        .subscribe(SessionEvent.RetryScheduled)
        .pipe(
          Stream.filter((event) => event.data.sessionID === session.id),
          Stream.take(1),
          Stream.runForEach(() => Deferred.succeed(retryScheduled, undefined)),
          Effect.forkScoped({ startImmediately: true }),
        )
      yield* PluginHooks.Service.use((hooks) =>
        hooks.register("session", "retry", (event) =>
          Effect.sync(() => {
            if (event.decision.retry) return
            event.decision = { retry: true, delay: 5000 }
          }),
        ),
      ).pipe(Effect.provide(services))

      const prompt = yield* sessions.prompt({ sessionID: session.id, text: "edit a" })
      yield* Deferred.await(retryScheduled)
      yield* Effect.promise(() => fs.writeFile(aPath, "user-manual-edit\n"))
      yield* sessions.interrupt(session.id)
      yield* sessions.wait(session.id)

      const failure = yield* Effect.flip(
        sessions.revert.stage({ sessionID: session.id, messageID: prompt.id, files: true }),
      )
      expect(failure).toBeInstanceOf(Snapshot.Error)
      expect(yield* Effect.promise(() => fs.readFile(aPath, "utf8"))).toBe("user-manual-edit\n")

      const ok = yield* sessions.revert.stage({ sessionID: session.id, messageID: prompt.id, files: false })
      expect(ok.messageID).toBe(prompt.id)
      expect(yield* Effect.promise(() => fs.readFile(aPath, "utf8"))).toBe("user-manual-edit\n")
    }),
  )

  it.live(
    "keeps an early-response steer boundary ambiguous even if a later chunk with messageId triggers rollover",
    () =>
      Effect.gen(function* () {
        const { project, server } = yield* makeWorld
        yield* Effect.promise(() => initRepo(project))
        const filePath = path.join(project, "overlap.txt")
        yield* Effect.promise(() => fs.writeFile(filePath, "before\n"))
        yield* Effect.promise(async () => {
          const proc = Bun.spawn(["git", "add", "overlap.txt"], { cwd: project })
          await proc.exited
          const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
          await commit.exited
        })
        const promptStarted = yield* Deferred.make<void>()
        const steerResolved = yield* Deferred.make<void>()
        const releasePrompt = yield* Deferred.make<void>()
        const backend: AcpBackend.Descriptor = {
          id: PROVIDER_ID,
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, signal) => {
            const sessionId = "early-response-rollover"
            return {
              sessionId,
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, written) => {
                written?.()
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    messageId: "step-1",
                    content: { type: "text", text: "first segment" },
                  } as never,
                })
                Effect.runSync(Deferred.succeed(promptStarted, undefined))
                await Effect.runPromise(Deferred.await(releasePrompt), { signal })
                // Emit a new messageId chunk before original RPC finishes to trigger rollover.
                await fs.writeFile(filePath, "overlapped-write\n")
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    messageId: "step-2",
                    content: { type: "text", text: "second segment" },
                  } as never,
                })
                return { stopReason: "end_turn" as const }
              },
              steer: async (_blocks, _written) => {
                // Resolve without invoking written callback.
                Effect.runSync(Deferred.succeed(steerResolved, undefined))
                return { stopReason: "end_turn" as const }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const scope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const one = yield* server(scope, backend, { steerFlag: true })
        const sessions = Context.get(one, Session.Service)
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Early response then rollover",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const services = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
        yield* registerAcpModel(services, scope)

        yield* sessions.prompt({ sessionID: session.id, text: "First turn" })
        yield* Deferred.await(promptStarted)
        const steerPrompt = yield* sessions.prompt({ sessionID: session.id, text: "Early steer", delivery: "steer" })
        yield* Deferred.await(steerResolved).pipe(Effect.timeout("5 seconds"))
        yield* Deferred.succeed(releasePrompt, undefined)
        yield* sessions.wait(session.id)

        const err = yield* Effect.flip(
          sessions.revert.stage({ sessionID: session.id, messageID: steerPrompt.id, files: true }),
        )
        expect(err).toBeInstanceOf(Snapshot.Error)
        expect(yield* Effect.promise(() => fs.readFile(filePath, "utf8"))).toBe("overlapped-write\n")
      }),
  )

  it.live("interrupts a hanging experimental.model.resolve hook inside assertSessionCurrent on Stop", () =>
    Effect.gen(function* () {
      const { project, server } = yield* makeWorld
      let promptCalls = 0
      let resolveCalls = 0
      const hookEntered = yield* Deferred.make<void>()
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Test ACP",
        providerID: PROVIDER_ID,
        command: ["test-acp"],
        loadTools: async () => unmappedTools,
        resolve: () => ({}),
        connect: async () => ({
          sessionId: "hanging-hook",
          image: false,
          mcpServers: [],
          closed: new Promise<void>(() => {}),
          prompt: async (_blocks, written) => {
            written?.()
            promptCalls += 1
            return { stopReason: "end_turn" as const }
          },
          cancel: async () => {},
          close: async () => {},
        }),
      }

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const one = yield* server(scope, backend)
      const sessions = Context.get(one, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Hanging model.resolve hook on Stop",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* registerAcpModel(services, scope)
      yield* PluginHooks.Service.use((hooks) =>
        hooks.register("session", "experimental.model.resolve", () =>
          Effect.gen(function* () {
            resolveCalls += 1
            if (resolveCalls >= 2) {
              yield* Deferred.succeed(hookEntered, undefined)
              yield* Effect.never
            }
          }),
        ),
      ).pipe(Effect.provide(services))

      yield* sessions.prompt({ sessionID: session.id, text: "hello" })
      yield* Deferred.await(hookEntered).pipe(Effect.timeout("5 seconds"))
      yield* sessions.interrupt(session.id)
      yield* sessions.wait(session.id).pipe(Effect.timeout("5 seconds"))
      expect(promptCalls).toBe(0)
    }),
  )

  for (const phase of ["initial", "retry"] as const)
    it.live(`uses a successful late snapshot after an unverified ${phase} start for safe file revert`, () =>
      Effect.gen(function* () {
        const { project, server } = yield* makeWorld
        yield* Effect.promise(() => initRepo(project))
        const peerPath = path.join(project, `late-${phase}-peer.txt`)
        const manualPath = path.join(project, `late-${phase}-manual.txt`)
        yield* Effect.promise(() => fs.writeFile(peerPath, "before\n"))
        yield* Effect.promise(async () => {
          const add = Bun.spawn(["git", "add", path.basename(peerPath)], { cwd: project })
          await add.exited
          const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
          await commit.exited
        })

        let connects = 0
        let targetCaptures = 0
        let publishRefresh = () => Effect.void
        const targetPeer = phase === "initial" ? 1 : 2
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
            const sessionId = `late-unverified-${phase}-${which}`
            return {
              sessionId,
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, written) => {
                written?.()
                if (phase === "retry" && which === 1) {
                  await client.sessionUpdate({
                    sessionId,
                    update: {
                      sessionUpdate: "agent_message_chunk",
                      content: { type: "text", text: "⚠ quota reached" },
                    },
                  })
                  return { stopReason: "end_turn" as const }
                }
                await fs.writeFile(peerPath, "peer-edited\n")
                await client.sessionUpdate({
                  sessionId,
                  update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "done" } },
                })
                return { stopReason: "end_turn" as const }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const scope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const one = yield* server(scope, backend, {
          snapshotCapture: (capture) => () =>
            Effect.gen(function* () {
              if (connects !== targetPeer) return yield* capture()
              targetCaptures += 1
              if (targetCaptures === 1) {
                yield* publishRefresh()
                return undefined
              }
              if (targetCaptures === 2) {
                yield* Effect.promise(() => fs.writeFile(manualPath, "manual-before-stable-late-capture\n"))
              }
              return yield* capture()
            }),
        })
        const sessions = Context.get(one, Session.Service)
        const bus = Context.get(one, Bus.Service)
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: `Late verified ${phase} snapshot`,
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const services = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
        yield* registerAcpModel(services, scope)
        publishRefresh = () =>
          bus.publish(Provider.Event.Updated, {}).pipe(Effect.provide(services), Effect.asVoid, Effect.orDie)
        if (phase === "retry") {
          yield* PluginHooks.Service.use((hooks) =>
            hooks.register("session", "retry", (event) =>
              Effect.sync(() => {
                if (event.decision.retry) return
                event.decision = { retry: true, delay: 0 }
              }),
            ),
          ).pipe(Effect.provide(services))
        }

        const prompt = yield* sessions.prompt({ sessionID: session.id, text: "edit peer file" })
        yield* sessions.wait(session.id).pipe(Effect.timeout("5 seconds"))
        expect(targetCaptures).toBeGreaterThanOrEqual(3)
        const messages = yield* sessions.context(session.id)
        const assistant = messages.findLast((message) => message.type === "assistant")
        expect(assistant?.type === "assistant" ? assistant.metadata?.acpStartSnapshotUnverified : undefined).toBe(true)
        expect(assistant?.type === "assistant" ? assistant.native?.acpStartSnapshot : undefined).toBeString()
        expect(
          assistant?.type === "assistant" ? assistant.native?.acpStartSnapshotUnverified : undefined,
        ).toBeUndefined()
        expect(assistant?.type === "assistant" ? assistant.snapshot?.start : undefined).toBeUndefined()

        yield* sessions.revert.stage({ sessionID: session.id, messageID: prompt.id, files: true })
        expect(yield* Effect.promise(() => fs.readFile(peerPath, "utf8"))).toBe("before\n")
        expect(yield* Effect.promise(() => fs.readFile(manualPath, "utf8"))).toBe("manual-before-stable-late-capture\n")
        yield* sessions.revert.clear(session.id)
        expect(yield* Effect.promise(() => fs.readFile(peerPath, "utf8"))).toBe("peer-edited\n")
        const transcriptOnly = yield* sessions.revert.stage({
          sessionID: session.id,
          messageID: prompt.id,
          files: false,
        })
        expect(transcriptOnly.messageID).toBe(prompt.id)
        expect(yield* Effect.promise(() => fs.readFile(peerPath, "utf8"))).toBe("peer-edited\n")
      }),
    )

  it.live("uses complete attempt ranges when a stale unverified marker survives a successful quota retry", () =>
    Effect.gen(function* () {
      const { project, server } = yield* makeWorld
      yield* Effect.promise(() => initRepo(project))
      const peerPath = path.join(project, "stale-marker-peer.txt")
      const manualPath = path.join(project, "stale-marker-manual.txt")
      yield* Effect.promise(() => fs.writeFile(peerPath, "before\n"))
      yield* Effect.promise(async () => {
        const add = Bun.spawn(["git", "add", path.basename(peerPath)], { cwd: project })
        await add.exited
        const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
        await commit.exited
      })

      let connects = 0
      let firstAttemptCaptures = 0
      let secondAttemptStarted = false
      let publishRefresh = () => Effect.void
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
          const sessionId = `stale-marker-${which}`
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              await fs.writeFile(peerPath, which === 1 ? "attempt-one\n" : "attempt-two\n")
              await client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: which === 1 ? "⚠ quota reached" : "done" },
                },
              })
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const one = yield* server(scope, backend, {
        snapshotCapture: (capture) => () =>
          Effect.gen(function* () {
            if (connects === 1) {
              firstAttemptCaptures += 1
              if (firstAttemptCaptures === 1) {
                yield* publishRefresh()
                return undefined
              }
              return yield* capture()
            }
            if (connects === 2 && !secondAttemptStarted) {
              secondAttemptStarted = true
              yield* Effect.promise(() => fs.writeFile(manualPath, "manual-between-attempts\n"))
            }
            return yield* capture()
          }),
      })
      const sessions = Context.get(one, Session.Service)
      const bus = Context.get(one, Bus.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Complete retry ranges override stale marker",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* registerAcpModel(services, scope)
      publishRefresh = () =>
        bus.publish(Provider.Event.Updated, {}).pipe(Effect.provide(services), Effect.asVoid, Effect.orDie)
      yield* PluginHooks.Service.use((hooks) =>
        hooks.register("session", "retry", (event) =>
          Effect.sync(() => {
            if (event.decision.retry) return
            event.decision = { retry: true, delay: 0 }
          }),
        ),
      ).pipe(Effect.provide(services))

      const prompt = yield* sessions.prompt({ sessionID: session.id, text: "edit across retry" })
      yield* sessions.wait(session.id).pipe(Effect.timeout("5 seconds"))
      const messages = yield* sessions.context(session.id)
      const assistant = messages.findLast((message) => message.type === "assistant")
      expect(assistant?.type === "assistant" ? assistant.metadata?.acpStartSnapshotUnverified : undefined).toBe(true)
      expect(assistant?.type === "assistant" ? assistant.native?.acpStartSnapshot : undefined).toBeUndefined()
      expect(assistant?.type === "assistant" ? assistant.native?.acpStartSnapshotUnverified : undefined).toBeUndefined()
      expect(assistant?.type === "assistant" ? assistant.native?.acpFileRanges : undefined).toMatchObject([
        { start: expect.any(String), snapshot: expect.any(String) },
      ])
      expect(assistant?.type === "assistant" ? assistant.snapshot : undefined).toMatchObject({
        start: expect.any(String),
        end: expect.any(String),
      })

      yield* sessions.revert.stage({ sessionID: session.id, messageID: prompt.id, files: true })
      expect(yield* Effect.promise(() => fs.readFile(peerPath, "utf8"))).toBe("before\n")
      expect(yield* Effect.promise(() => fs.readFile(manualPath, "utf8"))).toBe("manual-between-attempts\n")
    }),
  )

  it.live("refuses files: true revert when retry start snapshot capture fails even if end snapshot succeeds", () =>
    Effect.gen(function* () {
      const { project, server } = yield* makeWorld
      yield* Effect.promise(() => initRepo(project))
      const manualPath = path.join(project, "manual.txt")
      const retryPath = path.join(project, "retry.txt")
      yield* Effect.promise(() => fs.writeFile(retryPath, "before\n"))
      yield* Effect.promise(async () => {
        const proc = Bun.spawn(["git", "add", "retry.txt"], { cwd: project })
        await proc.exited
        const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
        await commit.exited
      })

      const gitDir = path.join(project, ".git")
      const hiddenGit = path.join(project, ".git-hidden")
      let connects = 0
      const retryScheduled = yield* Deferred.make<void>()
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
          const sessionId = `unverified-start-${which}`
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              if (which === 1) {
                // Zero edits on attempt 1.
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "⚠ quota reached" },
                  },
                })
                return { stopReason: "end_turn" as const }
              }
              // Restore .git before attempt 2 finishes so end snapshot capture succeeds.
              await fs.rename(hiddenGit, gitDir)
              await fs.writeFile(retryPath, "after-retry\n")
              await client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: "retry succeeded" },
                },
              })
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const one = yield* server(scope, backend)
      const sessions = Context.get(one, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Retry start snapshot failure",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* registerAcpModel(services, scope)
      yield* Context.get(one, Bus.Service)
        .subscribe(SessionEvent.RetryScheduled)
        .pipe(
          Stream.filter((event) => event.data.sessionID === session.id),
          Stream.take(1),
          Stream.runForEach(() => Deferred.succeed(retryScheduled, undefined)),
          Effect.forkScoped({ startImmediately: true }),
        )
      yield* PluginHooks.Service.use((hooks) =>
        hooks.register("session", "retry", (event) =>
          Effect.sync(() => {
            if (event.decision.retry) return
            event.decision = { retry: true, delay: 120 }
          }),
        ),
      ).pipe(Effect.provide(services))

      const prompt = yield* sessions.prompt({ sessionID: session.id, text: "run retry" })
      yield* Deferred.await(retryScheduled)
      // Manual edit during backoff, then temporarily hide .git so retry start snapshot capture returns undefined.
      yield* Effect.promise(() => fs.writeFile(manualPath, "manual-backoff-keep\n"))
      yield* Effect.promise(() => fs.rename(gitDir, hiddenGit))
      yield* sessions.wait(session.id)

      const failure = yield* Effect.flip(
        sessions.revert.stage({ sessionID: session.id, messageID: prompt.id, files: true }),
      )
      expect(failure).toBeInstanceOf(Snapshot.Error)
      expect(yield* Effect.promise(() => fs.readFile(manualPath, "utf8"))).toBe("manual-backoff-keep\n")

      const ok = yield* sessions.revert.stage({ sessionID: session.id, messageID: prompt.id, files: false })
      expect(ok.messageID).toBe(prompt.id)
      expect(yield* Effect.promise(() => fs.readFile(manualPath, "utf8"))).toBe("manual-backoff-keep\n")
    }),
  )

  for (const phase of ["initial", "retry"] as const)
    it.live(
      `closes stale peer and aborts dispatch when configured ACP launcher profile changes during ${phase} connect`,
      () =>
        Effect.gen(function* () {
          const { project, server } = yield* makeWorld
          let currentKey = "config:launcher-v1"
          let connects = 0
          let stalePromptCalls = 0
          let closedPeers = 0
          const gatedConnect = yield* Deferred.make<void>()
          const releaseConnect = yield* Deferred.make<void>()
          const backend: AcpBackend.Descriptor = {
            id: PROVIDER_ID,
            name: "Configured ACP",
            providerID: PROVIDER_ID,
            command: ["configured-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            resolveAccount: () => ({ key: currentKey }),
            noticePrefix: "⚠",
            detectQuotaBanner: (text) => (text === "⚠ quota reached" ? text : undefined),
            connect: async (_command, _cwd, client, signal) => {
              const which = ++connects
              const targetConnect = phase === "initial" ? 1 : 2
              if (which === targetConnect) {
                Effect.runSync(Deferred.succeed(gatedConnect, undefined))
                await Effect.runPromise(Deferred.await(releaseConnect), { signal })
              }
              const sessionId = `cfg-reload-${which}`
              return {
                sessionId,
                image: false,
                mcpServers: [],
                closed: new Promise<void>(() => {}),
                prompt: async (_blocks, written) => {
                  written?.()
                  if (which === targetConnect) {
                    stalePromptCalls += 1
                    return { stopReason: "end_turn" as const }
                  }
                  await client.sessionUpdate({
                    sessionId,
                    update: {
                      sessionUpdate: "agent_message_chunk",
                      content: { type: "text", text: "⚠ quota reached" },
                    },
                  })
                  return { stopReason: "end_turn" as const }
                },
                cancel: async () => {},
                close: async () => {
                  closedPeers += 1
                },
              }
            },
          }

          const scope = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
          const one = yield* server(scope, backend)
          const sessions = Context.get(one, Session.Service)
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(project) },
            title: `Configured ACP hot reload (${phase})`,
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const services = Context.get(one, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
          yield* registerAcpModel(services, scope)
          if (phase === "retry") {
            yield* PluginHooks.Service.use((hooks) =>
              hooks.register("session", "retry", (event) =>
                Effect.sync(() => {
                  if (event.decision.retry) return
                  event.decision = { retry: true, delay: 0 }
                }),
              ),
            ).pipe(Effect.provide(services))
          }

          yield* sessions.prompt({ sessionID: session.id, text: "hello" })
          yield* Deferred.await(gatedConnect).pipe(Effect.timeout("5 seconds"))
          // Simulate hot-reloading providers.<id>.acp command/env (changing its config:<hash> key).
          currentKey = "config:launcher-v2"
          yield* Deferred.succeed(releaseConnect, undefined)
          yield* sessions.wait(session.id).pipe(Effect.timeout("5 seconds"))

          expect(stalePromptCalls).toBe(0)
          expect(closedPeers).toBeGreaterThanOrEqual(1)
        }),
    )

  it.live("aborts dispatch when session model changes while final experimental.model.resolve hook is waiting", () =>
    Effect.gen(function* () {
      const { project, server } = yield* makeWorld
      let promptCalls = 0
      let resolveCalls = 0
      const hookEntered = yield* Deferred.make<void>()
      const releaseHook = yield* Deferred.make<void>()
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Test ACP",
        providerID: PROVIDER_ID,
        command: ["test-acp"],
        loadTools: async () => unmappedTools,
        resolve: () => ({}),
        connect: async () => ({
          sessionId: "hook-switch",
          image: false,
          mcpServers: [],
          closed: new Promise<void>(() => {}),
          prompt: async (_blocks, written) => {
            written?.()
            promptCalls += 1
            return { stopReason: "end_turn" as const }
          },
          cancel: async () => {},
          close: async () => {},
        }),
      }

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const one = yield* server(scope, backend)
      const sessions = Context.get(one, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Config switch while resolve hook waits",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* registerAcpModel(services, scope)
      yield* PluginHooks.Service.use((hooks) =>
        hooks.register("session", "experimental.model.resolve", () =>
          Effect.gen(function* () {
            resolveCalls += 1
            if (resolveCalls >= 2) {
              yield* Deferred.succeed(hookEntered, undefined)
              yield* Deferred.await(releaseHook)
            }
          }),
        ),
      ).pipe(Effect.provide(services))

      yield* sessions.prompt({ sessionID: session.id, text: "hello" })
      yield* Deferred.await(hookEntered).pipe(Effect.timeout("5 seconds"))
      yield* sessions.switchModel({
        sessionID: session.id,
        model: Model.Ref.make({ id: Model.ID.make("other-model"), providerID: PROVIDER_ID }),
      })
      yield* Deferred.succeed(releaseHook, undefined)
      yield* sessions.wait(session.id).pipe(Effect.timeout("5 seconds"))
      expect(promptCalls).toBe(0)
    }),
  )

  it.live("preserves manual edits made while the final experimental.model.resolve hook hangs on a quota retry", () =>
    Effect.gen(function* () {
      const { project, server } = yield* makeWorld
      yield* Effect.promise(() => initRepo(project))
      const manualPath = path.join(project, "manual-hook.txt")
      const retryPath = path.join(project, "retry-hook.txt")
      yield* Effect.promise(() => fs.writeFile(retryPath, "before\n"))
      yield* Effect.promise(async () => {
        const proc = Bun.spawn(["git", "add", "retry-hook.txt"], { cwd: project })
        await proc.exited
        const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
        await commit.exited
      })

      let connects = 0
      let resolveCalls = 0
      const hookEntered = yield* Deferred.make<void>()
      const releaseHook = yield* Deferred.make<void>()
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
          const sessionId = `hook-snap-${which}`
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              if (which === 1) {
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "⚠ quota reached" },
                  },
                })
                return { stopReason: "end_turn" as const }
              }
              await fs.writeFile(retryPath, "after\n")
              await client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: "retry done" },
                },
              })
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const one = yield* server(scope, backend)
      const sessions = Context.get(one, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Manual edit during final retry resolve hook",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* registerAcpModel(services, scope)
      yield* PluginHooks.Service.use((hooks) =>
        hooks.register("session", "retry", (event) =>
          Effect.sync(() => {
            if (event.decision.retry) return
            event.decision = { retry: true, delay: 0 }
          }),
        ),
      ).pipe(Effect.provide(services))
      yield* PluginHooks.Service.use((hooks) =>
        hooks.register("session", "experimental.model.resolve", () =>
          Effect.gen(function* () {
            resolveCalls += 1
            // Hang the final resolve call of attempt 2 (right after attempt 2's connect).
            if (connects === 2) {
              yield* Deferred.succeed(hookEntered, undefined)
              yield* Deferred.await(releaseHook)
            }
          }),
        ),
      ).pipe(Effect.provide(services))

      const prompt = yield* sessions.prompt({ sessionID: session.id, text: "run retry" })
      yield* Deferred.await(hookEntered).pipe(Effect.timeout("5 seconds"))
      yield* Effect.promise(() => fs.writeFile(manualPath, "user-manual-during-hook\n"))
      yield* Deferred.succeed(releaseHook, undefined)
      yield* sessions.wait(session.id).pipe(Effect.timeout("5 seconds"))

      expect(resolveCalls).toBeGreaterThanOrEqual(2)
      const reverted = yield* sessions.revert.stage({
        sessionID: session.id,
        messageID: prompt.id,
        files: true,
      })
      expect(reverted.messageID).toBe(prompt.id)
      expect(yield* Effect.promise(() => fs.readFile(retryPath, "utf8"))).toBe("before\n")
      expect(yield* Effect.promise(() => fs.readFile(manualPath, "utf8"))).toBe("user-manual-during-hook\n")
    }),
  )

  for (const phase of ["initial", "retry"] as const)
    it.live(
      `closes stale peer and sends 0 prompts when configured ACP profile changes while final model.resolve hook waits (${phase})`,
      () =>
        Effect.gen(function* () {
          const { project, server } = yield* makeWorld
          let currentKey = "config:immutable-v1"
          const peers: Array<{ readonly id: number; prompts: number; closed: boolean }> = []
          const hookEntered = yield* Deferred.make<void>()
          const releaseHook = yield* Deferred.make<void>()
          const backend: AcpBackend.Descriptor = {
            id: PROVIDER_ID,
            name: "Configured ACP",
            providerID: PROVIDER_ID,
            command: ["configured-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            resolveAccount: () => ({ key: currentKey }),
            noticePrefix: "⚠",
            detectQuotaBanner: (text) => (text === "⚠ quota reached" ? text : undefined),
            connect: async (_command, _cwd, client) => {
              const peerInfo = { id: peers.length + 1, prompts: 0, closed: false }
              peers.push(peerInfo)
              const sessionId = `hook-reload-${peerInfo.id}`
              return {
                sessionId,
                image: false,
                mcpServers: [],
                closed: new Promise<void>(() => {}),
                prompt: async (_blocks, written) => {
                  written?.()
                  peerInfo.prompts += 1
                  if (phase === "retry" && peerInfo.id === 1) {
                    await client.sessionUpdate({
                      sessionId,
                      update: {
                        sessionUpdate: "agent_message_chunk",
                        content: { type: "text", text: "⚠ quota reached" },
                      },
                    })
                  }
                  return { stopReason: "end_turn" as const }
                },
                cancel: async () => {},
                close: async () => {
                  peerInfo.closed = true
                },
              }
            },
          }

          const scope = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
          const one = yield* server(scope, backend)
          const sessions = Context.get(one, Session.Service)
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(project) },
            title: `Launcher hot-reload during final hook (${phase})`,
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const services = Context.get(one, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
          yield* registerAcpModel(services, scope)
          if (phase === "retry") {
            yield* PluginHooks.Service.use((hooks) =>
              hooks.register("session", "retry", (event) =>
                Effect.sync(() => {
                  if (event.decision.retry) return
                  event.decision = { retry: true, delay: 0 }
                }),
              ),
            ).pipe(Effect.provide(services))
          }
          const targetPeerID = phase === "initial" ? 1 : 2
          let targetResolveCalls = 0
          yield* PluginHooks.Service.use((hooks) =>
            hooks.register("session", "experimental.model.resolve", () =>
              Effect.gen(function* () {
                if (peers.length === targetPeerID) {
                  targetResolveCalls += 1
                  if (targetResolveCalls === 1) {
                    yield* Deferred.succeed(hookEntered, undefined)
                    yield* Deferred.await(releaseHook)
                  }
                }
              }),
            ),
          ).pipe(Effect.provide(services))

          yield* sessions.prompt({ sessionID: session.id, text: "hello" })
          yield* Deferred.await(hookEntered).pipe(Effect.timeout("5 seconds"))
          currentKey = "config:immutable-v2"
          yield* Deferred.succeed(releaseHook, undefined)
          yield* sessions.wait(session.id).pipe(Effect.timeout("5 seconds"))

          const targetPeer = peers.find((peer) => peer.id === targetPeerID)
          expect(targetPeer?.closed).toBe(true)
          expect(targetPeer?.prompts).toBe(0)
        }),
    )

  it.live(
    "preserves manual edits made while the initial experimental.model.resolve hook hangs and reverts only peer edits",
    () =>
      Effect.gen(function* () {
        const { project, server } = yield* makeWorld
        yield* Effect.promise(() => initRepo(project))
        const peerPath = path.join(project, "peer-initial-hook.txt")
        const manualPath = path.join(project, "manual-initial-hook.txt")
        yield* Effect.promise(() => fs.writeFile(peerPath, "before\n"))
        yield* Effect.promise(async () => {
          const proc = Bun.spawn(["git", "add", "peer-initial-hook.txt"], { cwd: project })
          await proc.exited
          const commit = Bun.spawn(["git", "commit", "-m", "initial"], { cwd: project })
          await commit.exited
        })

        const hookEntered = yield* Deferred.make<void>()
        const releaseHook = yield* Deferred.make<void>()
        let connects = 0
        const backend: AcpBackend.Descriptor = {
          id: PROVIDER_ID,
          providerID: PROVIDER_ID,
          name: "Initial Hook Snapshot ACP",
          command: ["initial-hook-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client) => {
            connects += 1
            const sessionId = `acp_initial_hook_${connects}`
            return {
              sessionId,
              mcpServers: [],
              image: false,
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, written) => {
                written?.()
                await fs.writeFile(peerPath, "peer-edited\n")
                await client.sessionUpdate({
                  sessionId,
                  update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "done" } },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const scope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const one = yield* server(scope, backend)
        const sessions = Context.get(one, Session.Service)
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Initial hook snapshot protection",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const services = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
        yield* Provider.Service.use((providers) =>
          providers.transform((editor) =>
            editor.add({
              info: { id: PROVIDER_ID, name: "Initial Hook Snapshot ACP", activation: "enabled", package: "" },
              models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
            }),
          ),
        ).pipe(Effect.provide(services), Scope.provide(scope))
        yield* PluginHooks.Service.use((hooks) =>
          hooks.register("session", "experimental.model.resolve", () =>
            Effect.gen(function* () {
              if (connects === 1) {
                yield* Deferred.succeed(hookEntered, undefined)
                yield* Deferred.await(releaseHook)
              }
            }),
          ),
        ).pipe(Effect.provide(services))

        const prompt = yield* sessions.prompt({ sessionID: session.id, text: "edit peer file" })
        yield* Deferred.await(hookEntered).pipe(Effect.timeout("5 seconds"))
        yield* Effect.promise(() => fs.writeFile(manualPath, "user-manual-initial\n"))
        yield* Deferred.succeed(releaseHook, undefined)
        yield* sessions.wait(session.id).pipe(Effect.timeout("5 seconds"))

        expect(yield* Effect.promise(() => fs.readFile(peerPath, "utf8"))).toBe("peer-edited\n")
        expect(yield* Effect.promise(() => fs.readFile(manualPath, "utf8"))).toBe("user-manual-initial\n")

        yield* sessions.revert.stage({ sessionID: session.id, messageID: prompt.id, files: true })
        expect(yield* Effect.promise(() => fs.readFile(peerPath, "utf8"))).toBe("before\n")
        expect(yield* Effect.promise(() => fs.readFile(manualPath, "utf8"))).toBe("user-manual-initial\n")
      }),
  )

  it.live(
    "does not cancel initial dispatch when an unrelated provider refreshes on the same location during final hook",
    () =>
      Effect.gen(function* () {
        const { project, server } = yield* makeWorld
        const hookEntered = yield* Deferred.make<void>()
        const releaseHook = yield* Deferred.make<void>()
        let connects = 0
        let prompts = 0
        const backend: AcpBackend.Descriptor = {
          id: PROVIDER_ID,
          providerID: PROVIDER_ID,
          name: "Unrelated Refresh ACP",
          command: ["unrelated-refresh-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client) => {
            connects += 1
            const sessionId = `acp_unrelated_${connects}`
            return {
              sessionId,
              mcpServers: [],
              image: false,
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, written) => {
                written?.()
                prompts += 1
                await client.sessionUpdate({
                  sessionId,
                  update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "ok" } },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const scope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const one = yield* server(scope, backend)
        const sessions = Context.get(one, Session.Service)
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Unrelated provider refresh during initial hook",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const services = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
        yield* Provider.Service.use((providers) =>
          providers.transform((editor) =>
            editor.add({
              info: { id: PROVIDER_ID, name: "Unrelated Refresh ACP", activation: "enabled", package: "" },
              models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
            }),
          ),
        ).pipe(Effect.provide(services), Scope.provide(scope))
        yield* PluginHooks.Service.use((hooks) =>
          hooks.register("session", "experimental.model.resolve", () =>
            Effect.gen(function* () {
              if (connects === 1) {
                yield* Deferred.succeed(hookEntered, undefined)
                yield* Deferred.await(releaseHook)
              }
            }),
          ),
        ).pipe(Effect.provide(services))

        yield* sessions.prompt({ sessionID: session.id, text: "hello" })
        yield* Deferred.await(hookEntered).pipe(Effect.timeout("5 seconds"))
        // Register an unrelated native provider on the exact same Location while the hook waits.
        const unrelatedID = Provider.ID.make("unrelated-native-provider")
        yield* Provider.Service.use((providers) =>
          providers.transform((editor) =>
            editor.add({
              info: { id: unrelatedID, name: "Unrelated Native", activation: "enabled", package: "@ai-sdk/test" },
              models: [Model.Info.default(unrelatedID, Model.ID.make("unrelated-1"))],
            }),
          ),
        ).pipe(Effect.provide(services), Scope.provide(scope))
        yield* Deferred.succeed(releaseHook, undefined)
        yield* sessions.wait(session.id).pipe(Effect.timeout("5 seconds"))

        expect(prompts).toBe(1)
        const messages = yield* sessions.context(session.id)
        const assistant = messages.find((message) => message.type === "assistant")!
        expect(assistant.error).toBeUndefined()
        expect(
          assistant.content
            .filter((part) => part.type === "text")
            .map((part) => part.text)
            .join(""),
        ).toBe("ok")
      }),
  )

  it.live(
    "closes stale peer with 0 prompts when launcher profile changes during Step.Started, while allowing unrelated refresh",
    () =>
      Effect.gen(function* () {
        // Subcase A: launcher profile changes during Step.Started -> old peer closed with 0 prompts
        const worldA = yield* makeWorld
        let currentKey = "config:step-v1"
        const peersA: Array<{ readonly id: number; prompts: number; closed: boolean }> = []
        const stepPausedA = yield* Deferred.make<void>()
        const releaseStepA = yield* Deferred.make<void>()
        const backendA: AcpBackend.Descriptor = {
          id: PROVIDER_ID,
          name: "Step Reload ACP",
          providerID: PROVIDER_ID,
          command: ["step-reload-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          resolveAccount: () => ({ key: currentKey }),
          connect: async () => {
            const peerInfo = { id: peersA.length + 1, prompts: 0, closed: false }
            peersA.push(peerInfo)
            return {
              sessionId: `step-reload-${peerInfo.id}`,
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, written) => {
                written?.()
                peerInfo.prompts += 1
                return { stopReason: "end_turn" as const }
              },
              cancel: async () => {},
              close: async () => {
                peerInfo.closed = true
              },
            }
          },
        }
        const scopeA = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scopeA, Exit.void))
        const oneA = yield* worldA.server(scopeA, backendA)
        const sessionsA = Context.get(oneA, Session.Service)
        const busA = Context.get(oneA, Bus.Service)
        const sessionA = yield* sessionsA.create({
          location: { directory: AbsolutePath.make(worldA.project) },
          title: "Step.Started launcher reload",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesA = Context.get(oneA, LocationServiceMap.Service).get(sessionA.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesA))
        yield* Provider.Service.use((providers) =>
          providers.transform((editor) =>
            editor.add({
              info: { id: PROVIDER_ID, name: "Step Reload ACP", activation: "enabled", package: "" },
              models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
            }),
          ),
        ).pipe(Effect.provide(servicesA), Scope.provide(scopeA))

        let pausedA = false
        const unlistenA = yield* busA.listen((event) => {
          if (
            !pausedA &&
            event.type === SessionEvent.Step.Started.type &&
            (event.data as { readonly sessionID?: string }).sessionID === sessionA.id
          ) {
            pausedA = true
            return Deferred.succeed(stepPausedA, undefined).pipe(Effect.andThen(Deferred.await(releaseStepA)))
          }
          return Effect.void
        })
        yield* Effect.addFinalizer(() => Deferred.succeed(releaseStepA, undefined).pipe(Effect.andThen(unlistenA)))

        yield* sessionsA.prompt({ sessionID: sessionA.id, text: "hello" })
        yield* Deferred.await(stepPausedA).pipe(Effect.timeout("5 seconds"))
        currentKey = "config:step-v2"
        yield* busA.publish(Config.Event.Updated, {}).pipe(Effect.provide(servicesA))
        yield* Deferred.succeed(releaseStepA, undefined)
        yield* sessionsA.wait(sessionA.id).pipe(Effect.timeout("5 seconds"))
        expect(peersA[0]?.closed).toBe(true)
        expect(peersA[0]?.prompts).toBe(0)

        // Subcase B: unrelated native provider refreshes during Step.Started -> allowed & manual edit preserved on revert
        const worldB = yield* makeWorld
        yield* Effect.promise(() => initRepo(worldB.project))
        const peerFile = path.join(worldB.project, "peer-step.txt")
        const manualFile = path.join(worldB.project, "manual-step.txt")
        yield* Effect.promise(() => fs.writeFile(peerFile, "before\n"))
        yield* Effect.promise(async () => {
          const proc = Bun.spawn(["git", "add", "peer-step.txt"], { cwd: worldB.project })
          await proc.exited
          const commit = Bun.spawn(["git", "commit", "-m", "init"], { cwd: worldB.project })
          await commit.exited
        })
        let promptsB = 0
        const stepPausedB = yield* Deferred.make<void>()
        const releaseStepB = yield* Deferred.make<void>()
        const lateCapturePausedB = yield* Deferred.make<void>()
        const releaseLateCaptureB = yield* Deferred.make<void>()
        let captureCountB = 0
        const backendB: AcpBackend.Descriptor = {
          id: PROVIDER_ID,
          name: "Step Unrelated ACP",
          providerID: PROVIDER_ID,
          command: ["step-unrelated-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client) => {
            const sessionId = "step-unrelated-1"
            return {
              sessionId,
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, written) => {
                written?.()
                promptsB += 1
                await fs.writeFile(peerFile, "peer-changed\n")
                await client.sessionUpdate({
                  sessionId,
                  update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "ok" } },
                })
                return { stopReason: "end_turn" as const }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }
        const scopeB = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scopeB, Exit.void))
        yield* Effect.addFinalizer(() => Deferred.succeed(releaseLateCaptureB, undefined))
        const oneB = yield* worldB.server(scopeB, backendB, {
          snapshotCapture: (capture) => () =>
            Effect.gen(function* () {
              captureCountB += 1
              if (captureCountB === 2) {
                yield* Deferred.succeed(lateCapturePausedB, undefined)
                yield* Deferred.await(releaseLateCaptureB)
              }
              return yield* capture()
            }),
        })
        const sessionsB = Context.get(oneB, Session.Service)
        const busB = Context.get(oneB, Bus.Service)
        const sessionB = yield* sessionsB.create({
          location: { directory: AbsolutePath.make(worldB.project) },
          title: "Step.Started unrelated refresh",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesB = Context.get(oneB, LocationServiceMap.Service).get(sessionB.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesB))
        yield* Provider.Service.use((providers) =>
          providers.transform((editor) =>
            editor.add({
              info: { id: PROVIDER_ID, name: "Step Unrelated ACP", activation: "enabled", package: "" },
              models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
            }),
          ),
        ).pipe(Effect.provide(servicesB), Scope.provide(scopeB))

        let pausedB = false
        const unlistenB = yield* busB.listen((event) => {
          if (
            !pausedB &&
            event.type === SessionEvent.Step.Started.type &&
            (event.data as { readonly sessionID?: string }).sessionID === sessionB.id
          ) {
            pausedB = true
            return Deferred.succeed(stepPausedB, undefined).pipe(Effect.andThen(Deferred.await(releaseStepB)))
          }
          return Effect.void
        })
        yield* Effect.addFinalizer(() => Deferred.succeed(releaseStepB, undefined).pipe(Effect.andThen(unlistenB)))

        const promptB = yield* sessionsB.prompt({ sessionID: sessionB.id, text: "hello" })
        yield* Deferred.await(stepPausedB).pipe(Effect.timeout("5 seconds"))
        const unrelatedID = Provider.ID.make("unrelated-during-step")
        yield* Provider.Service.use((providers) =>
          providers.transform((editor) =>
            editor.add({
              info: { id: unrelatedID, name: "Unrelated", activation: "enabled", package: "@ai-sdk/test" },
              models: [Model.Info.default(unrelatedID, Model.ID.make("u-1"))],
            }),
          ),
        ).pipe(Effect.provide(servicesB), Scope.provide(scopeB))
        yield* Deferred.succeed(releaseStepB, undefined)
        yield* Deferred.await(lateCapturePausedB).pipe(Effect.timeout("5 seconds"))
        yield* Effect.promise(() => fs.writeFile(manualFile, "manual-during-late-capture\n"))
        const secondUnrelatedID = Provider.ID.make("second-unrelated-during-step")
        yield* Provider.Service.use((providers) =>
          providers.transform((editor) =>
            editor.add({
              info: {
                id: secondUnrelatedID,
                name: "Second unrelated",
                activation: "enabled",
                package: "@ai-sdk/test",
              },
              models: [Model.Info.default(secondUnrelatedID, Model.ID.make("u-2"))],
            }),
          ),
        ).pipe(Effect.provide(servicesB), Scope.provide(scopeB))
        yield* Deferred.succeed(releaseLateCaptureB, undefined)
        yield* sessionsB.wait(sessionB.id).pipe(Effect.timeout("5 seconds"))

        expect(promptsB).toBe(1)
        yield* sessionsB.revert.stage({ sessionID: sessionB.id, messageID: promptB.id, files: true })
        expect(yield* Effect.promise(() => fs.readFile(peerFile, "utf8"))).toBe("before\n")
        expect(yield* Effect.promise(() => fs.readFile(manualFile, "utf8"))).toBe("manual-during-late-capture\n")
      }),
  )

  it.live("aborts dispatch when same-ID agent.system instructions change while final hook waits", () =>
    Effect.gen(function* () {
      const { project, server } = yield* makeWorld
      const hookEntered = yield* Deferred.make<void>()
      const releaseHook = yield* Deferred.make<void>()
      let connects = 0
      let prompts = 0
      let closed = false
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Agent System Reload ACP",
        providerID: PROVIDER_ID,
        command: ["agent-system-acp"],
        loadTools: async () => unmappedTools,
        resolve: () => ({}),
        connect: async () => {
          connects += 1
          return {
            sessionId: `agent-sys-${connects}`,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              prompts += 1
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {
              closed = true
            },
          }
        },
      }

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const one = yield* server(scope, backend)
      const sessions = Context.get(one, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Same-ID agent.system hot-reload",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Agent System Reload ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* PluginHooks.Service.use((hooks) =>
        hooks.register("session", "experimental.model.resolve", () =>
          Effect.gen(function* () {
            if (connects === 1) {
              yield* Deferred.succeed(hookEntered, undefined)
              yield* Deferred.await(releaseHook)
            }
          }),
        ),
      ).pipe(Effect.provide(services))

      yield* sessions.prompt({ sessionID: session.id, text: "check instructions" })
      yield* Deferred.await(hookEntered).pipe(Effect.timeout("5 seconds"))
      yield* Agent.Service.use((agents) =>
        agents.transform((editor) => {
          editor.update(Agent.ID.make("build"), (agent) => {
            agent.system = "NEW_CRITICAL_SYSTEM_INSTRUCTION"
          })
        }),
      ).pipe(Effect.provide(services), Scope.provide(scope))
      yield* Deferred.succeed(releaseHook, undefined)
      yield* sessions.wait(session.id).pipe(Effect.timeout("5 seconds"))

      expect(closed).toBe(true)
      expect(prompts).toBe(0)
    }),
  )
})
