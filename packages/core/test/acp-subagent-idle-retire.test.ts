import { describe, expect } from "bun:test"
import { DateTime, Deferred, Effect, Fiber, Layer, Schema, Stream } from "effect"
import { TestLLM } from "@opencode/ai/testing"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNodePlatform } from "@opencode/core/effect/app-node-platform"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Agent } from "@opencode/core/agent"
import { Bus } from "@opencode/core/bus"
import { CodeModeAgents } from "@opencode/core/codemode/agents"
import { Database } from "@opencode/core/database/database"
import { Environment } from "@opencode/core/environment/index"
import { FileAccess } from "@opencode/core/file-access"
import { Instance } from "@opencode/core/instance/service"
import { Job } from "@opencode/core/job"
import { KV } from "@opencode/core/kv"
import { Location } from "@opencode/core/location"
import { Model } from "@opencode/core/model"
import { Permission } from "@opencode/core/permission"
import { PluginHooks } from "@opencode/core/plugin/hooks"
import { Provider } from "@opencode/core/provider"
import { AbsolutePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import { AcpBackend, type Peer } from "@opencode/core/session/acp/backend"
import { Mapping, mappingKey } from "@opencode/core/session/acp/mapping"
import { SessionAcpTurn } from "@opencode/core/session/acp/turn"
import { SessionExecution } from "@opencode/core/session/execution"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionMessage } from "@opencode/core/session/message"
import { SessionRunnerLLM } from "@opencode/core/session/runner/llm"
import { SessionStore } from "@opencode/core/session/store"
import { ShellSelect } from "@opencode/core/shell/select"
import { Snapshot } from "@opencode/core/snapshot"
import { Watcher } from "@opencode/core/filesystem/watcher"
import { antigravityTools } from "@opencode/core/plugin/provider/antigravity/tools"
import { offlineModels } from "./fixture/models"
import { tmpdirScoped } from "./fixture/tmpdir"
import { testEffect } from "./lib/effect"

const providerID = Provider.ID.make("fake-acp")
const modelID = Model.ID.make("fake-model")
const acpModel = Model.Ref.make({ providerID, id: modelID })

type AcpClient = Parameters<AcpBackend.Descriptor["connect"]>[2]

type FakePeerRecord = {
  readonly sessionId: string
  readonly resume?: { readonly sessionId: string; readonly legacy?: boolean }
  readonly prompts: string[]
  readonly closed: Promise<void>
  closeCalls: number
  isClosed: boolean
}

function makeFakeBackend(options?: {
  onPrompt?: (
    peer: FakePeerRecord,
    text: string,
    client: AcpClient,
  ) => Promise<{ stopReason: "end_turn" } | undefined> | undefined
  onClose?: (peer: FakePeerRecord) => Promise<void> | void
}) {
  const peers: FakePeerRecord[] = []
  let seq = 0
  const descriptor: AcpBackend.Descriptor = {
    id: providerID,
    providerID,
    name: "Fake ACP",
    command: ["fake-acp"],
    resolve: (available, ref) => {
      const found = available.find((item) => item.providerID === ref.providerID && item.id === ref.id)
      if (!found) return undefined
      return { model: ref, modelID: ref.id }
    },
    connect: async (_command, _cwd, client, _signal, resume) => {
      const sessionId = resume?.sessionId ?? `acp_peer_${++seq}`
      let markClosed!: () => void
      const closed = new Promise<void>((resolve) => {
        markClosed = resolve
      })
      const record: FakePeerRecord = {
        sessionId,
        resume,
        prompts: [],
        closed,
        closeCalls: 0,
        isClosed: false,
      }
      peers.push(record)
      const peer: Peer = {
        sessionId,
        image: false,
        mcpServers: [],
        closed,
        select: async () => {},
        prompt: async (blocks, onWrite) => {
          onWrite?.()
          const text = blocks.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n")
          record.prompts.push(text)
          const custom = await options?.onPrompt?.(record, text, client)
          if (custom) return custom
          client.sessionUpdate({
            sessionId,
            update: {
              sessionUpdate: "agent_message_chunk",
              content: { type: "text", text: `ok:${record.prompts.length}` },
            },
          })
          return { stopReason: "end_turn" }
        },
        cancel: async () => {},
        close: async () => {
          record.closeCalls += 1
          await options?.onClose?.(record)
          record.isClosed = true
          markClosed()
        },
      }
      return peer
    },
    loadTools: async () => antigravityTools,
  }
  return { descriptor, peers }
}

const waitTick = (ms = 50) => Effect.promise(() => new Promise<void>((resolve) => setTimeout(resolve, ms)))

const makeRuntime = (directory: string, backend: AcpBackend.Descriptor) => {
  const llm = TestLLM.layer({ fallback: TestLLM.text("Parent ack", "parent-ack") })
  return Layer.merge(
    llm,
    AppNodeBuilder.build(
      LayerNode.group([
        AcpBackend.node,
        Agent.node,
        Bus.node,
        Database.node,
        Environment.node,
        FileAccess.node,
        Instance.node,
        Job.node,
        KV.node,
        Location.node,
        Model.node,
        Permission.node,
        PluginHooks.node,
        Provider.node,
        Session.node,
        SessionExecution.node,
        SessionInbox.node,
        SessionRunnerLLM.node,
        SessionStore.node,
        ShellSelect.node,
        Snapshot.node,
      ]),
      [
        Location.node.replace(Location.boundNode({ directory: AbsolutePath.make(directory) })),
        Watcher.node.replace(Watcher.configured({ enabled: false })),
        LayerNodePlatform.aiClient.replace(llm),
        AcpBackend.node.replace(
          Layer.succeed(AcpBackend.Service, {
            get: (id) => Effect.succeed(id === backend.providerID ? backend : undefined),
            has: (id) => Effect.succeed(id === backend.providerID),
            owns: (id) => Effect.succeed(id === backend.providerID),
            list: () => Effect.succeed([backend]),
            getById: (id) => Effect.succeed(id === backend.id ? backend : undefined),
            account: () => Effect.succeed(undefined),
            persistedAccountKey: () => Effect.succeed(undefined),
            withAccountLock: (_providerID, effect) => effect,
          }),
        ),
        offlineModels,
      ],
    ),
  )
}

const withFakeAcp = <A, E, R>(
  effect: (ctx: {
    readonly dir: string
    readonly fake: ReturnType<typeof makeFakeBackend>
    readonly inLocation: <B, E2, R2>(
      session: Session.Info,
      eff: Effect.Effect<B, E2, R2>,
    ) => Effect.Effect<B, E2 | Instance.Error, Exclude<R2, Instance.Services>>
  }) => Effect.Effect<A, E, R>,
  options?: Parameters<typeof makeFakeBackend>[0],
) =>
  Effect.scoped(
    Effect.gen(function* () {
      const dir = (yield* tmpdirScoped()).path
      const fake = makeFakeBackend(options)
      const runtime = makeRuntime(dir, fake.descriptor)
      return yield* Effect.gen(function* () {
        const instances = yield* Instance.Service
        const inLocation = <B, E2, R2>(session: Session.Info, eff: Effect.Effect<B, E2, R2>) =>
          instances.provide(session)(eff)
        const sessions = yield* Session.Service
        const seed = yield* sessions.create({
          location: { directory: AbsolutePath.make(dir) },
          title: "Seed",
        })
        yield* inLocation(
          seed,
          Effect.gen(function* () {
            const providers = yield* Provider.Service
            yield* providers.transform((editor) => {
              editor.add({
                info: {
                  id: providerID,
                  name: "Fake ACP",
                  activation: "enabled",
                  package: "",
                },
                models: [Model.Info.default(providerID, modelID)],
              })
            })
          }),
        )
        return yield* effect({ dir, fake, inLocation })
      }).pipe(Effect.provide(runtime))
    }),
  )

const it = testEffect(Layer.empty)

describe("ACP subagent idle retirement", () => {
  it.live("retires finished subagent peers on idle while preserving the checkpoint for restoration", () =>
    withFakeAcp(({ dir, fake }) =>
      Effect.gen(function* () {
        const sessions = yield* Session.Service
        const kv = yield* KV.Service
        const parent = yield* sessions.create({
          location: { directory: AbsolutePath.make(dir) },
          title: "Parent",
        })
        const child = yield* sessions.create({
          parentID: parent.id,
          title: "Child",
          model: acpModel,
        })

        yield* sessions.prompt({ sessionID: child.id, text: "First subagent task" })
        yield* sessions.wait(child.id)

        expect(fake.peers).toHaveLength(1)
        const firstPeer = fake.peers[0]!
        yield* Effect.promise(() => firstPeer.closed)
        expect(firstPeer.closeCalls).toBe(1)

        // Saved ACP checkpoint stays intact so follow-ups resume via session/resume.
        const saved = Schema.decodeUnknownOption(Mapping)(yield* kv.get(mappingKey(child.id, providerID)))
        expect(saved._tag).toBe("Some")
        if (saved._tag === "Some") expect(saved.value.sessionId).toBe(firstPeer.sessionId)

        yield* sessions.prompt({ sessionID: child.id, text: "Follow-up task" })
        yield* sessions.wait(child.id)

        expect(fake.peers).toHaveLength(2)
        const secondPeer = fake.peers[1]!
        expect(secondPeer.resume).toMatchObject({ sessionId: firstPeer.sessionId, legacy: false })
        expect(secondPeer.prompts).toHaveLength(1)
        expect(secondPeer.prompts[0]).toContain("Follow-up task")
        expect(secondPeer.prompts[0]).not.toContain("First subagent task")

        yield* Effect.promise(() => secondPeer.closed)
        expect(secondPeer.closeCalls).toBe(1)
        yield* sessions.wait(parent.id)
      }),
    ),
  )

  it.live("waits for an in-progress retirement close before opening a resumed replacement peer", () =>
    Effect.gen(function* () {
      const closeStarted = yield* Deferred.make<void>()
      const releaseClose = yield* Deferred.make<void>()
      let gated = true
      yield* withFakeAcp(
        ({ dir, fake }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const parent = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Parent",
            })
            const child = yield* sessions.create({
              parentID: parent.id,
              title: "Child",
              model: acpModel,
            })

            yield* sessions.prompt({ sessionID: child.id, text: "First task" })
            yield* sessions.wait(child.id)

            // Wait until the retirement timer starts closing peer 1, while keeping close() blocked.
            yield* Deferred.await(closeStarted)
            expect(fake.peers).toHaveLength(1)
            expect(fake.peers[0]!.closeCalls).toBe(1)
            expect(fake.peers[0]!.isClosed).toBe(false)

            // Follow-up arrives mid-close: must wait for peer 1's close without closing it twice.
            yield* sessions.prompt({ sessionID: child.id, text: "Follow-up during close" })
            yield* waitTick()

            expect(fake.peers).toHaveLength(1)
            expect(fake.peers[0]!.closeCalls).toBe(1)

            gated = false
            yield* Deferred.succeed(releaseClose, undefined)
            yield* sessions.wait(child.id)

            expect(fake.peers).toHaveLength(2)
            expect(fake.peers[0]!.closeCalls).toBe(1)
            const secondPeer = fake.peers[1]!
            expect(secondPeer.resume).toMatchObject({ sessionId: fake.peers[0]!.sessionId, legacy: false })
            expect(secondPeer.prompts).toHaveLength(1)
            expect(secondPeer.prompts[0]).toContain("Follow-up during close")
            expect(secondPeer.prompts[0]).not.toContain("First task")

            yield* Effect.promise(() => secondPeer.closed)
            expect(secondPeer.closeCalls).toBe(1)
            yield* sessions.wait(parent.id)
          }),
        {
          onClose: async () => {
            if (!gated) return
            Effect.runSync(Deferred.succeed(closeStarted, undefined))
            await Effect.runPromise(Deferred.await(releaseClose))
          },
        },
      )
    }),
  )

  it.live("keeps top-level ACP sessions warm after going idle", () =>
    withFakeAcp(({ dir, fake }) =>
      Effect.gen(function* () {
        const sessions = yield* Session.Service
        const root = yield* sessions.create({
          location: { directory: AbsolutePath.make(dir) },
          title: "Root",
          model: acpModel,
        })

        yield* sessions.prompt({ sessionID: root.id, text: "Turn one" })
        yield* sessions.wait(root.id)
        yield* waitTick()

        expect(fake.peers).toHaveLength(1)
        expect(fake.peers[0]!.isClosed).toBe(false)
        expect(fake.peers[0]!.closeCalls).toBe(0)

        yield* sessions.prompt({ sessionID: root.id, text: "Turn two" })
        yield* sessions.wait(root.id)

        expect(fake.peers).toHaveLength(1)
        expect(fake.peers[0]!.prompts).toHaveLength(2)
        expect(fake.peers[0]!.isClosed).toBe(false)
      }),
    ),
  )

  it.live("keeps a subagent ACP peer warm for a waking background shell, reuses it, then retires", () =>
    withFakeAcp(({ dir, fake }) =>
      Effect.gen(function* () {
        const sessions = yield* Session.Service
        const jobs = yield* Job.Service
        const parent = yield* sessions.create({
          location: { directory: AbsolutePath.make(dir) },
          title: "Parent",
        })
        const child = yield* sessions.create({
          parentID: parent.id,
          title: "Child",
          model: acpModel,
        })

        const done = yield* Deferred.make<string>()
        yield* jobs.start({
          id: "shell-waking",
          type: "shell",
          recovery: { kind: "shell", sessionID: child.id, shellID: "shell-waking", command: "sleep 60" },
          run: Deferred.await(done),
        })
        const bg = yield* jobs.background("shell-waking")

        yield* sessions.prompt({ sessionID: child.id, text: "Started background work" })
        yield* sessions.wait(child.id)
        yield* waitTick()

        expect(fake.peers).toHaveLength(1)
        expect(fake.peers[0]!.isClosed).toBe(false)

        // Normal background shell completes, delivers a waking notice, then clears its job row.
        yield* Deferred.succeed(done, "shell finished")
        yield* jobs.wait({ id: "shell-waking" })
        yield* sessions.synthetic({
          sessionID: child.id,
          id: bg?.notificationID,
          result: true,
          text: "Background shell completed",
        })
        if (bg?.notificationID) yield* jobs.completeBackground(bg.notificationID)
        yield* sessions.wait(child.id)

        expect(fake.peers).toHaveLength(1)
        expect(fake.peers[0]!.prompts).toHaveLength(2)
        expect(fake.peers[0]!.prompts[1]).toContain("Background shell completed")
        yield* Effect.promise(() => fake.peers[0]!.closed)
        expect(fake.peers[0]!.closeCalls).toBe(1)
        yield* sessions.wait(parent.id)
      }),
    ),
  )

  it.live("retires an idle subagent ACP peer when a worker shell finishes quietly without waking it", () =>
    withFakeAcp(({ dir, fake }) =>
      Effect.gen(function* () {
        const sessions = yield* Session.Service
        const jobs = yield* Job.Service
        const parent = yield* sessions.create({
          location: { directory: AbsolutePath.make(dir) },
          title: "Parent",
        })
        const child = yield* sessions.create({
          parentID: parent.id,
          title: "Child",
          model: acpModel,
        })

        const done = yield* Deferred.make<string>()
        yield* jobs.start({
          id: "shell-quiet",
          type: "shell",
          recovery: { kind: "shell", sessionID: child.id, shellID: "shell-quiet", command: "sleep 60" },
          run: Deferred.await(done),
        })
        const bg = yield* jobs.background("shell-quiet")

        yield* sessions.prompt({ sessionID: child.id, text: "Started worker shell" })
        yield* sessions.wait(child.id)
        yield* waitTick()

        expect(fake.peers).toHaveLength(1)
        expect(fake.peers[0]!.isClosed).toBe(false)

        // Worker shell completion uses resume: false (no wake) and then calls completeBackground.
        yield* Deferred.succeed(done, "quiet output")
        yield* jobs.wait({ id: "shell-quiet" })
        yield* sessions.synthetic({
          sessionID: child.id,
          id: bg?.notificationID,
          result: true,
          resume: false,
          text: "Quiet worker shell result",
        })
        if (bg?.notificationID) yield* jobs.completeBackground(bg.notificationID)

        // Peer must close without any follow-up user prompt or extra ACP turn.
        yield* Effect.promise(() => fake.peers[0]!.closed)
        expect(fake.peers).toHaveLength(1)
        expect(fake.peers[0]!.prompts).toHaveLength(1)
        expect(fake.peers[0]!.closeCalls).toBe(1)
        yield* sessions.wait(parent.id)
      }),
    ),
  )

  it.live("retires an idle subagent ACP peer when its last background job is cancelled quietly", () =>
    withFakeAcp(({ dir, fake }) =>
      Effect.gen(function* () {
        const sessions = yield* Session.Service
        const jobs = yield* Job.Service
        const parent = yield* sessions.create({
          location: { directory: AbsolutePath.make(dir) },
          title: "Parent",
        })
        const child = yield* sessions.create({
          parentID: parent.id,
          title: "Child",
          model: acpModel,
        })

        yield* jobs.start({
          id: "shell-cancel",
          type: "shell",
          recovery: { kind: "shell", sessionID: child.id, shellID: "shell-cancel", command: "sleep 60" },
          run: Effect.never,
        })
        yield* jobs.background("shell-cancel")

        yield* sessions.prompt({ sessionID: child.id, text: "Waiting on shell" })
        yield* sessions.wait(child.id)
        yield* waitTick()

        expect(fake.peers).toHaveLength(1)
        expect(fake.peers[0]!.isClosed).toBe(false)

        yield* jobs.cancel("shell-cancel", { quiet: true })

        yield* Effect.promise(() => fake.peers[0]!.closed)
        expect(fake.peers).toHaveLength(1)
        expect(fake.peers[0]!.prompts).toHaveLength(1)
        expect(fake.peers[0]!.closeCalls).toBe(1)
        yield* sessions.wait(parent.id)
      }),
    ),
  )

  it.live(
    "retires an idle subagent ACP peer when cancelSession clears its background work and is a no-op when empty",
    () =>
      withFakeAcp(({ dir, fake }) =>
        Effect.gen(function* () {
          const sessions = yield* Session.Service
          const jobs = yield* Job.Service
          const bus = yield* Bus.Service
          const parent = yield* sessions.create({
            location: { directory: AbsolutePath.make(dir) },
            title: "Parent",
          })
          const child = yield* sessions.create({
            parentID: parent.id,
            title: "Child",
            model: acpModel,
          })

          yield* jobs.start({
            id: "shell-bulk-cancel",
            type: "shell",
            recovery: { kind: "shell", sessionID: child.id, shellID: "shell-bulk-cancel", command: "sleep 60" },
            run: Effect.never,
          })
          yield* jobs.background("shell-bulk-cancel")

          yield* sessions.prompt({ sessionID: child.id, text: "Waiting on bulk-cancelled shell" })
          yield* sessions.wait(child.id)
          yield* sessions.wait(parent.id)
          yield* waitTick()

          expect(fake.peers).toHaveLength(1)
          expect(fake.peers[0]!.isClosed).toBe(false)

          let settledEvents = 0
          yield* bus.subscribe(Job.BackgroundSettled).pipe(
            Stream.runForEach(() =>
              Effect.sync(() => {
                settledEvents += 1
              }),
            ),
            Effect.forkScoped({ startImmediately: true }),
          )

          yield* jobs.cancelSession(child.id)
          yield* Effect.promise(() => fake.peers[0]!.closed)
          expect(fake.peers).toHaveLength(1)
          expect(fake.peers[0]!.prompts).toHaveLength(1)
          expect(fake.peers[0]!.closeCalls).toBe(1)
          expect(settledEvents).toBe(1)

          // Repeating bulk cancellation on an empty session emits no extra settlement event.
          yield* jobs.cancelSession(child.id)
          yield* waitTick()
          expect(settledEvents).toBe(1)
        }),
      ),
  )

  it.live("keeps a subagent ACP peer warm while a draining grandchild runs without a background job row", () =>
    withFakeAcp(({ dir, fake }) =>
      Effect.gen(function* () {
        const sessions = yield* Session.Service
        const llm = yield* TestLLM.Test
        const parent = yield* sessions.create({
          location: { directory: AbsolutePath.make(dir) },
          title: "Parent",
        })
        const child = yield* sessions.create({
          parentID: parent.id,
          title: "Child",
          model: acpModel,
        })
        const grandchild = yield* sessions.create({
          parentID: child.id,
          title: "Grandchild",
        })

        // Hold the grandchild actively draining with no Job row.
        yield* llm.push(TestLLM.text("Grandchild finished", "grandchild-done"))
        const gate = yield* llm.gate()
        yield* sessions.prompt({ sessionID: grandchild.id, text: "Grandchild work" })
        yield* gate.started

        yield* sessions.prompt({ sessionID: child.id, text: "Delegated to grandchild" })
        yield* sessions.wait(child.id)
        yield* waitTick()

        // Child peer must stay open while grandchild is still draining.
        expect(fake.peers).toHaveLength(1)
        expect(fake.peers[0]!.isClosed).toBe(false)

        // Release grandchild: its report wakes child on the same warm peer, then child retires.
        yield* gate.release
        yield* sessions.wait(grandchild.id)
        yield* sessions.wait(child.id)

        expect(fake.peers).toHaveLength(1)
        expect(fake.peers[0]!.prompts).toHaveLength(2)
        expect(fake.peers[0]!.prompts[1]).toContain("Grandchild finished")
        yield* Effect.promise(() => fake.peers[0]!.closed)
        expect(fake.peers[0]!.closeCalls).toBe(1)
        yield* sessions.wait(parent.id)
      }),
    ),
  )

  it.live("retires an idle subagent ACP peer when a quiet grandchild settles without stalling experimental.idle", () =>
    withFakeAcp(({ dir, fake, inLocation }) =>
      Effect.gen(function* () {
        const sessions = yield* Session.Service
        const llm = yield* TestLLM.Test
        const parent = yield* sessions.create({
          location: { directory: AbsolutePath.make(dir) },
          title: "Parent",
        })
        const child = yield* sessions.create({
          parentID: parent.id,
          title: "Child",
          model: acpModel,
        })
        const grandchildID = Session.ID.create()
        const grandchild = yield* sessions.create({
          id: grandchildID,
          parentID: child.id,
          title: "Quiet grandchild",
          metadata: { [CodeModeAgents.METADATA_KEY]: { childID: grandchildID, structured: false } },
        })

        const childIdleBackgrounds: number[] = []
        yield* inLocation(
          child,
          Effect.gen(function* () {
            const hooks = yield* PluginHooks.Service
            yield* hooks.register("session", "experimental.idle", (event) =>
              Effect.sync(() => {
                if (event.sessionID === child.id) childIdleBackgrounds.push(event.background.length)
              }),
            )
          }),
        )

        yield* llm.push(TestLLM.text("Quiet grandchild done", "quiet-grandchild-done"))
        const gate = yield* llm.gate()
        yield* sessions.prompt({ sessionID: grandchild.id, text: "Quiet grandchild work" })
        yield* gate.started

        yield* sessions.prompt({ sessionID: child.id, text: "Waiting on quiet grandchild" })
        yield* sessions.wait(child.id)
        yield* waitTick()

        // Public experimental.idle does not report the quiet child (which will never send a wake),
        // while ACP retirement still keeps child's peer warm until the quiet child finishes.
        expect(childIdleBackgrounds).toEqual([0])
        expect(fake.peers).toHaveLength(1)
        expect(fake.peers[0]!.isClosed).toBe(false)

        // Quiet grandchild finishes with no report back to child; ExecutionIdle retires child's peer.
        yield* gate.release
        yield* sessions.wait(grandchild.id)

        yield* Effect.promise(() => fake.peers[0]!.closed)
        expect(fake.peers).toHaveLength(1)
        expect(fake.peers[0]!.prompts).toHaveLength(1)
        expect(fake.peers[0]!.closeCalls).toBe(1)
        yield* sessions.wait(parent.id)
      }),
    ),
  )

  it.live("retires a subagent ACP peer when interrupted in experimental.idle after a successful turn", () =>
    Effect.gen(function* () {
      const idleEntered = yield* Deferred.make<void>()
      yield* withFakeAcp(({ dir, fake, inLocation }) =>
        Effect.gen(function* () {
          const sessions = yield* Session.Service
          const parent = yield* sessions.create({
            location: { directory: AbsolutePath.make(dir) },
            title: "Parent",
          })
          const child = yield* sessions.create({
            parentID: parent.id,
            title: "Child",
            model: acpModel,
          })

          let blockIdle = true
          yield* inLocation(
            child,
            Effect.gen(function* () {
              const hooks = yield* PluginHooks.Service
              yield* hooks.register("session", "experimental.idle", (event) =>
                Effect.gen(function* () {
                  if (event.sessionID !== child.id || !blockIdle) return
                  yield* Deferred.succeed(idleEntered, undefined)
                  yield* Effect.never
                }),
              )
            }),
          )

          yield* sessions.prompt({ sessionID: child.id, text: "First completed turn" })
          yield* Deferred.await(idleEntered)
          yield* sessions.interrupt(child.id)
          yield* sessions.wait(child.id)

          expect(fake.peers).toHaveLength(1)
          const firstPeer = fake.peers[0]!
          yield* Effect.promise(() => firstPeer.closed)
          expect(firstPeer.closeCalls).toBe(1)

          // Follow-up still restores the successful turn's checkpoint.
          blockIdle = false
          yield* sessions.prompt({ sessionID: child.id, text: "After interrupt" })
          yield* sessions.wait(child.id)

          expect(fake.peers).toHaveLength(2)
          const secondPeer = fake.peers[1]!
          expect(secondPeer.resume).toMatchObject({ sessionId: firstPeer.sessionId, legacy: false })
          expect(secondPeer.prompts).toHaveLength(1)
          expect(secondPeer.prompts[0]).toContain("After interrupt")
          expect(secondPeer.prompts[0]).not.toContain("First completed turn")

          yield* Effect.promise(() => secondPeer.closed)
          expect(secondPeer.closeCalls).toBe(1)
          yield* sessions.wait(parent.id)
        }),
      )
    }),
  )

  it.live("keeps a subagent ACP peer warm when an experimental.idle hook admits continuation input", () =>
    withFakeAcp(({ dir, fake, inLocation }) =>
      Effect.gen(function* () {
        const sessions = yield* Session.Service
        const parent = yield* sessions.create({
          location: { directory: AbsolutePath.make(dir) },
          title: "Parent",
        })
        const child = yield* sessions.create({
          parentID: parent.id,
          title: "Child",
          model: acpModel,
        })

        let idles = 0
        yield* inLocation(
          child,
          Effect.gen(function* () {
            const hooks = yield* PluginHooks.Service
            yield* hooks.register("session", "experimental.idle", (event) =>
              Effect.gen(function* () {
                if (event.sessionID !== child.id) return
                idles += 1
                if (idles > 1) return
                yield* sessions
                  .synthetic({
                    sessionID: child.id,
                    text: "Continue subagent work",
                    result: true,
                  })
                  .pipe(Effect.orDie)
              }),
            )
          }),
        )

        yield* sessions.prompt({ sessionID: child.id, text: "Initial step" })
        yield* sessions.wait(child.id)

        expect(idles).toBe(2)
        expect(fake.peers).toHaveLength(1)
        expect(fake.peers[0]!.prompts).toHaveLength(2)
        expect(fake.peers[0]!.prompts[1]).toContain("Continue subagent work")

        yield* Effect.promise(() => fake.peers[0]!.closed)
        expect(fake.peers[0]!.closeCalls).toBe(1)
        yield* sessions.wait(parent.id)
      }),
    ),
  )

  it.live("retires a subagent ACP peer even when a context-only notice arrives right after its turn", () =>
    Effect.gen(function* () {
      const promptStarted = yield* Deferred.make<void>()
      const releasePrompt = yield* Deferred.make<void>()
      yield* withFakeAcp(
        ({ dir, fake }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const parent = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Parent",
            })
            const child = yield* sessions.create({
              parentID: parent.id,
              title: "Child",
              model: acpModel,
            })

            yield* sessions.prompt({ sessionID: child.id, text: "Main task" })
            yield* Deferred.await(promptStarted)
            // Steer a context-only synthetic notice while the ACP prompt is in flight.
            yield* sessions.synthetic({
              sessionID: child.id,
              text: "Quiet note",
              resume: false,
            })
            yield* Deferred.succeed(releasePrompt, undefined)
            yield* sessions.wait(child.id)

            expect(fake.peers).toHaveLength(1)
            expect(fake.peers[0]!.prompts).toHaveLength(1)
            yield* Effect.promise(() => fake.peers[0]!.closed)
            expect(fake.peers[0]!.closeCalls).toBe(1)
            yield* sessions.wait(parent.id)
          }),
        {
          onPrompt: async () => {
            Effect.runSync(Deferred.succeed(promptStarted, undefined))
            await Effect.runPromise(Deferred.await(releasePrompt))
            return undefined
          },
        },
      )
    }),
  )

  it.live("does not close an active peer if SessionAcpTurn.retire is called mid-turn", () =>
    Effect.gen(function* () {
      const promptStarted = yield* Deferred.make<void>()
      const releasePrompt = yield* Deferred.make<void>()
      yield* withFakeAcp(
        ({ dir, fake }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const acp = yield* SessionAcpTurn.make
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Active Turn",
              model: acpModel,
            })
            const userMsg: SessionMessage.Info = {
              type: "user",
              id: SessionMessage.ID.create(),
              time: { created: DateTime.makeUnsafe(1) },
              text: "Work in progress",
            }
            const fiber = yield* acp
              .run({
                sessionID: session.id,
                agent: Agent.ID.make("build"),
                model: acpModel,
                modelID,
                backend: fake.descriptor,
                cwd: AbsolutePath.make(dir),
                prior: [],
                current: [userMsg],
              })
              .pipe(Effect.forkChild)

            yield* Deferred.await(promptStarted)
            yield* acp.retire(session.id)
            yield* waitTick()

            expect(fake.peers).toHaveLength(1)
            expect(fake.peers[0]!.isClosed).toBe(false)
            expect(fake.peers[0]!.closeCalls).toBe(0)

            yield* Deferred.succeed(releasePrompt, undefined)
            yield* Fiber.join(fiber)

            expect(fake.peers[0]!.isClosed).toBe(false)
            yield* acp.retire(session.id)
            yield* Effect.promise(() => fake.peers[0]!.closed)
            expect(fake.peers[0]!.closeCalls).toBe(1)
          }),
        {
          onPrompt: async () => {
            Effect.runSync(Deferred.succeed(promptStarted, undefined))
            await Effect.runPromise(Deferred.await(releasePrompt))
            return undefined
          },
        },
      )
    }),
  )
})
