import { describe, expect } from "bun:test"
import { Deferred, Effect, Fiber, Layer, Schema, Stream } from "effect"
import fs from "node:fs/promises"
import path from "node:path"
import { TestLLM } from "@opencode/ai/testing"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNodePlatform } from "@opencode/core/effect/app-node-platform"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Agent } from "@opencode/core/agent"
import { Bus } from "@opencode/core/bus"
import { Credential } from "@opencode/core/credential"
import { Database } from "@opencode/core/database/database"
import { Environment } from "@opencode/core/environment/index"
import { FileAccess } from "@opencode/core/file-access"
import { Flag } from "@opencode/core/flag"
import { Watcher } from "@opencode/core/filesystem/watcher"
import { Instance } from "@opencode/core/instance/service"
import { Integration } from "@opencode/core/integration"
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
import { connect } from "@opencode/core/session/acp/connection"
import { Mapping, mappingKey, pendingKey, unsentSteerKey } from "@opencode/core/session/acp/mapping"
import { SessionExecution } from "@opencode/core/session/execution"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionMessage } from "@opencode/core/session/message"
import * as SessionRunner from "@opencode/core/session/runner/index"
import { SessionRunnerLLM } from "@opencode/core/session/runner/llm"
import { SessionStore } from "@opencode/core/session/store"
import { ShellSelect } from "@opencode/core/shell/select"
import { Snapshot } from "@opencode/core/snapshot"
import { connectAntigravity } from "@opencode/core/plugin/provider/antigravity/connection"
import { antigravityTools } from "@opencode/core/plugin/provider/antigravity/tools"
import { SessionEvent } from "@opencode/core/session/event"
import { shouldAutoCompactAcp } from "@opencode/core/session/runner/llm"
import { offlineModels } from "./fixture/models"
import { tmpdirScoped } from "./fixture/tmpdir"
import { testEffect } from "./lib/effect"

const providerID = Provider.ID.make("fake-acp-steer")
const modelID = Model.ID.make("fake-model")
const altModelID = Model.ID.make("fake-model-2")
const acpModel = Model.Ref.make({ providerID, id: modelID })
const altAcpModel = Model.Ref.make({ providerID, id: altModelID })

type AcpClient = Parameters<AcpBackend.Descriptor["connect"]>[2]
type PromptResult = Awaited<ReturnType<Peer["prompt"]>>

type FakePromptCall = {
  readonly kind: "prompt" | "steer"
  readonly text: string
  readonly blocks: Parameters<Peer["prompt"]>[0]
  readonly resolve: (value: PromptResult) => void
  readonly reject: (reason?: unknown) => void
  readonly notifyWritten: () => void
}

type FakePeerRecord = {
  readonly sessionId: string
  readonly resume?: { readonly sessionId: string; readonly legacy?: boolean }
  readonly client: AcpClient
  readonly calls: FakePromptCall[]
  readonly cancelCalls: number[]
  readonly closed: Promise<void>
  close: () => Promise<void>
  setPermissionPending: (pending: boolean) => void
  isClosed: boolean
}

function makeFakeBackend(options?: {
  readonly supportsSteer?: boolean
  readonly onConnect?: (peer: FakePeerRecord) => void
  readonly onCall?: (peer: FakePeerRecord, call: FakePromptCall) => void
  readonly onSelect?: (peer: FakePeerRecord, modelID: string) => Promise<void> | void
  readonly onCancel?: (peer: FakePeerRecord) => void
}) {
  const peers: FakePeerRecord[] = []
  let seq = 0
  const descriptor: AcpBackend.Descriptor = {
    id: providerID,
    providerID,
    name: "Fake Steer ACP",
    command: ["fake-acp"],
    resolve: (available, ref) => {
      const found = available.find((item) => item.providerID === ref.providerID && item.id === ref.id)
      if (!found) return undefined
      return { model: ref, modelID: ref.id }
    },
    connect: async (_command, _cwd, client, _signal, resume) => {
      const sessionId = resume?.sessionId ?? `steer_peer_${++seq}`
      let markClosed!: () => void
      const closed = new Promise<void>((resolve) => {
        markClosed = resolve
      })
      let permPending = false
      const permListeners = new Set<() => void>()
      const record: FakePeerRecord = {
        sessionId,
        resume,
        client,
        calls: [],
        cancelCalls: [],
        closed,
        close: async () => {
          record.isClosed = true
          markClosed()
        },
        setPermissionPending: (pending) => {
          permPending = pending
          if (!pending) {
            for (const listener of [...permListeners]) listener()
          }
        },
        isClosed: false,
      }
      peers.push(record)
      const makeCall =
        (kind: "prompt" | "steer") =>
        (blocks: Parameters<Peer["prompt"]>[0], written?: () => void): Promise<PromptResult> => {
          const text = blocks.flatMap((b) => (b.type === "text" ? [b.text] : [])).join("\n")
          const deferred = Promise.withResolvers<PromptResult>()
          let wrote = false
          const call: FakePromptCall = {
            kind,
            text,
            blocks,
            resolve: deferred.resolve,
            reject: deferred.reject,
            notifyWritten: () => {
              if (wrote) return
              wrote = true
              written?.()
            },
          }
          record.calls.push(call)
          if (options?.onCall) {
            options.onCall(record, call)
          } else {
            call.notifyWritten()
            client.sessionUpdate({
              sessionId,
              update: {
                sessionUpdate: "agent_message_chunk",
                messageId: `step-${record.calls.length}`,
                content: { type: "text", text: `reply:${record.calls.length}` },
              } as never,
            })
            call.resolve({ stopReason: "end_turn" })
          }
          return deferred.promise
        }
      const peer: Peer = {
        sessionId,
        image: false,
        mcpServers: [],
        closed,
        select: async (modelID) => {
          if (options?.onSelect) await options.onSelect(record, modelID)
        },
        prompt: makeCall("prompt"),
        ...(options?.supportsSteer !== false ? { steer: makeCall("steer") } : {}),
        permissionPending: () => permPending,
        onPermissionDrained: (listener) => {
          permListeners.add(listener)
          return () => permListeners.delete(listener)
        },
        cancel: async () => {
          record.cancelCalls.push(Date.now())
          options?.onCancel?.(record)
        },
        close: record.close,
      }
      options?.onConnect?.(record)
      return peer
    },
    loadTools: async () => antigravityTools,
  }
  return { descriptor, peers }
}

const waitTick = (ms = 40) => Effect.promise(() => new Promise<void>((resolve) => setTimeout(resolve, ms)))

const makeRuntime = (
  directory: string,
  backend: AcpBackend.Descriptor,
  machines = false,
  steerFlag: boolean | "default" = true,
  channel?: string,
) => {
  const llm = TestLLM.layer({ fallback: TestLLM.text("ok", "ok") })
  const flagOverrides = [
    machines ? "machines" : undefined,
    steerFlag === "default" ? undefined : steerFlag ? "acp_mid_turn_steer" : "-acp_mid_turn_steer",
  ]
    .filter(Boolean)
    .join(",")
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
        Flag.node,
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
        Flag.node.replace(
          Flag.testLayer([], {
            ...(channel ? { app: { channel } } : {}),
            ...(flagOverrides ? { overrides: flagOverrides } : {}),
          }),
        ),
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
  options?: Parameters<typeof makeFakeBackend>[0] & {
    readonly git?: boolean
    readonly machines?: boolean
    readonly steerFlag?: boolean | "default"
    readonly channel?: string
  },
) =>
  Effect.scoped(
    Effect.gen(function* () {
      const dir = (yield* tmpdirScoped()).path
      if (options?.git) {
        yield* Effect.promise(async () => {
          Bun.spawnSync(["git", "init", "-q"], { cwd: dir })
          Bun.spawnSync(["git", "config", "user.email", "test@example.com"], { cwd: dir })
          Bun.spawnSync(["git", "config", "user.name", "Test"], { cwd: dir })
          await fs.writeFile(path.join(dir, ".gitkeep"), "")
          Bun.spawnSync(["git", "add", "."], { cwd: dir })
          Bun.spawnSync(["git", "commit", "-q", "-m", "init"], { cwd: dir })
        })
      }
      const fake = makeFakeBackend(options)
      const runtime = makeRuntime(
        dir,
        fake.descriptor,
        options?.machines === true,
        options?.steerFlag ?? true,
        options?.channel,
      )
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
                  name: "Fake Steer ACP",
                  activation: "enabled",
                  package: "",
                },
                models: [
                  { ...Model.Info.default(providerID, modelID), limit: { context: 100_000, output: 8_000 } },
                  { ...Model.Info.default(providerID, altModelID), limit: { context: 100_000, output: 8_000 } },
                ],
              })
            })
          }),
        )
        return yield* effect({ dir, fake, inLocation })
      }).pipe(Effect.provide(runtime))
    }),
  )

const textOf = (message: SessionMessage.Info) => {
  if (message.type === "assistant") {
    return message.content.flatMap((part) => (part.type === "text" ? [part.text] : [])).join("")
  }
  if (message.type === "user" || message.type === "synthetic") return message.text
  return ""
}

const it = testEffect(Layer.empty)

describe("ACP mid-turn steering", () => {
  it.live(
    "steers mid-stream, rolls over A1 -> U2 -> A2 on new messageId, preserves additive usage, and cold-resumes without replaying U2",
    () =>
      Effect.gen(function* () {
        const p1Started = yield* Deferred.make<FakePromptCall>()
        const p2Received = yield* Deferred.make<FakePromptCall>()
        const p3Received = yield* Deferred.make<FakePromptCall>()
        let activePeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir, fake }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const kv = yield* KV.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Mid-stream steer",
                model: acpModel,
              })

              yield* sessions.prompt({ sessionID: session.id, text: "Write a long essay" })
              const p1 = yield* Deferred.await(p1Started)
              const peer1 = activePeer!

              // P1 starts streaming step-1.
              peer1.client.sessionUpdate({
                sessionId: peer1.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "Paragraph 1. " },
                } as never,
              })

              // User steers mid-turn.
              yield* sessions.prompt({
                sessionID: session.id,
                text: "STOP and reply BANANA-STEERED",
                delivery: "steer",
              })
              const p2 = yield* Deferred.await(p2Received)
              expect(p2.kind).toBe("steer")
              expect(p2.text).toContain("BANANA-STEERED")

              // Simulate agy: P1 resolves immediately with partial usage, step-1 tail still streams to A1,
              // then step-3 arrives and rolls over cleanly to A2.
              p1.resolve({
                stopReason: "end_turn",
                usage: { totalTokens: 120, inputTokens: 100, outputTokens: 20 },
              })
              peer1.client.sessionUpdate({
                sessionId: peer1.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "Paragraph 1 tail." },
                } as never,
              })
              peer1.client.sessionUpdate({
                sessionId: peer1.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-3",
                  content: { type: "text", text: "BANANA-STEERED" },
                } as never,
              })
              p2.resolve({
                stopReason: "end_turn",
                usage: { totalTokens: 65, inputTokens: 50, outputTokens: 15 },
              })

              yield* sessions.wait(session.id)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              expect(msgs.map((m) => m.type)).toEqual(["user", "assistant", "user", "assistant"])
              expect(textOf(msgs[0]!)).toBe("Write a long essay")
              expect(textOf(msgs[1]!)).toBe("Paragraph 1. Paragraph 1 tail.")
              expect(textOf(msgs[2]!)).toBe("STOP and reply BANANA-STEERED")
              expect(textOf(msgs[3]!)).toBe("BANANA-STEERED")

              // Additive usage: A1 got P1's usage, A2 got P2's delta (no double-counting).
              const a1 = msgs[1]!
              const a2 = msgs[3]!
              expect(a1.type === "assistant" ? a1.tokens?.output : -1).toBe(20)
              expect(a2.type === "assistant" ? a2.tokens?.output : -1).toBe(15)
              expect(a1.type === "assistant" ? a1.native?.acp : undefined).toBeUndefined()
              expect(a2.type === "assistant" ? a2.native?.acp : undefined).toBeDefined()

              const saved = Schema.decodeUnknownOption(Mapping)(yield* kv.get(mappingKey(session.id, providerID)))
              expect(saved._tag).toBe("Some")
              if (saved._tag === "Some") {
                expect(saved.value.sessionId).toBe(peer1.sessionId)
                expect(saved.value.cursor).toBe(a2.id)
              }

              // Cold-resume on a fresh peer: verify U2 is NOT replayed.
              yield* Effect.promise(() => peer1.close())
              yield* waitTick()

              yield* sessions.prompt({ sessionID: session.id, text: "Turn three after resume" })
              const p3 = yield* Deferred.await(p3Received)
              const peer2 = fake.peers[1]!
              expect(peer2.resume).toMatchObject({ sessionId: peer1.sessionId })
              expect(p3.text).toContain("Turn three after resume")
              expect(p3.text).not.toContain("BANANA-STEERED")
              expect(p3.text).not.toContain("Write a long essay")

              peer2.client.sessionUpdate({
                sessionId: peer2.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-5",
                  content: { type: "text", text: "resumed ok" },
                } as never,
              })
              p3.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)
            }),
          {
            onConnect: (peer) => {
              activePeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("Write a long essay")) Effect.runSync(Deferred.succeed(p1Started, call))
              else if (call.text.includes("BANANA-STEERED")) Effect.runSync(Deferred.succeed(p2Received, call))
              else if (call.text.includes("Turn three")) Effect.runSync(Deferred.succeed(p3Received, call))
            },
          },
        )
      }),
  )

  it.live("keeps an in-flight tool pinned to A1 across double-steer P1 -> P2 -> P3, then rolls over to A2", () =>
    Effect.gen(function* () {
      const p1Started = yield* Deferred.make<FakePromptCall>()
      const p2Received = yield* Deferred.make<FakePromptCall>()
      const p3Received = yield* Deferred.make<FakePromptCall>()
      let peerRef: FakePeerRecord | undefined
      yield* withFakeAcp(
        ({ dir }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const store = yield* SessionStore.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Double steer mid-tool",
              model: acpModel,
            })

            yield* sessions.prompt({ sessionID: session.id, text: "Run two commands" })
            const p1 = yield* Deferred.await(p1Started)
            const peer = peerRef!

            // A1 starts a tool call.
            peer.client.sessionUpdate({
              sessionId: peer.sessionId,
              update: {
                sessionUpdate: "tool_call",
                toolCallId: "call_1",
                title: "sleep 2 && echo S1",
                kind: "execute",
                status: "in_progress",
                rawInput: { command: "sleep 2 && echo S1" },
              },
            })

            // First steer P2 while tool is in progress.
            yield* sessions.prompt({ sessionID: session.id, text: "Steer one: ALPHA", delivery: "steer" })
            const p2 = yield* Deferred.await(p2Received)
            p1.resolve({ stopReason: "end_turn" })

            // Second steer P3 before tool finishes.
            yield* sessions.prompt({ sessionID: session.id, text: "Steer two: OMEGA", delivery: "steer" })
            const p3 = yield* Deferred.await(p3Received)
            p2.resolve({ stopReason: "end_turn" })

            // Now call_1 completes: MUST land on A1, not A2.
            peer.client.sessionUpdate({
              sessionId: peer.sessionId,
              update: {
                sessionUpdate: "tool_call_update",
                toolCallId: "call_1",
                status: "completed",
                rawOutput: { stdout: "S1" },
              },
            })
            // Post-steer response lands on A2 after [U2, U3].
            peer.client.sessionUpdate({
              sessionId: peer.sessionId,
              update: {
                sessionUpdate: "agent_message_chunk",
                messageId: "step-6",
                content: { type: "text", text: "ALPHA and OMEGA" },
              } as never,
            })
            p3.resolve({ stopReason: "end_turn" })

            yield* sessions.wait(session.id)

            const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
            expect(msgs.map((m) => m.type)).toEqual(["user", "assistant", "user", "user", "assistant"])
            const a1 = msgs[1]!
            const a2 = msgs[4]!
            expect(
              a1.type === "assistant" && a1.content.some((p) => p.type === "tool" && p.state.status === "completed"),
            ).toBe(true)
            expect(a2.type === "assistant" && a2.content.some((p) => p.type === "tool")).toBe(false)
            expect(textOf(msgs[2]!)).toBe("Steer one: ALPHA")
            expect(textOf(msgs[3]!)).toBe("Steer two: OMEGA")
            expect(textOf(a2)).toBe("ALPHA and OMEGA")
            expect(a2.type === "assistant" ? a2.native?.acp : undefined).toBeDefined()
          }),
        {
          onConnect: (peer) => {
            peerRef = peer
          },
          onCall: (_peer, call) => {
            call.notifyWritten()
            if (call.text.includes("Run two commands")) Effect.runSync(Deferred.succeed(p1Started, call))
            else if (call.text.includes("ALPHA")) Effect.runSync(Deferred.succeed(p2Received, call))
            else if (call.text.includes("OMEGA")) Effect.runSync(Deferred.succeed(p3Received, call))
          },
        },
      )
    }),
  )

  it.live("holds steers until pending permission responses finish writing on the wire", () =>
    Effect.gen(function* () {
      const p1Started = yield* Deferred.make<FakePromptCall>()
      const p2Received = yield* Deferred.make<FakePromptCall>()
      let peerRef: FakePeerRecord | undefined
      yield* withFakeAcp(
        ({ dir }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Permission fence",
              model: acpModel,
            })

            yield* sessions.prompt({ sessionID: session.id, text: "Need permission" })
            const p1 = yield* Deferred.await(p1Started)
            const peer = peerRef!

            // Simulate a permission response still pending write on the transport.
            peer.setPermissionPending(true)
            yield* sessions.prompt({ sessionID: session.id, text: "Steer after perm", delivery: "steer" })
            yield* waitTick(60)
            expect(peer.calls).toHaveLength(1)

            // Release the transport permission write fence -> steer fires immediately.
            peer.setPermissionPending(false)
            const p2 = yield* Deferred.await(p2Received)
            expect(p2.kind).toBe("steer")
            p1.resolve({ stopReason: "end_turn" })
            peer.client.sessionUpdate({
              sessionId: peer.sessionId,
              update: {
                sessionUpdate: "agent_message_chunk",
                messageId: "step-2",
                content: { type: "text", text: "steered after perm" },
              } as never,
            })
            p2.resolve({ stopReason: "end_turn" })
            yield* sessions.wait(session.id)
          }),
        {
          onConnect: (peer) => {
            peerRef = peer
          },
          onCall: (_peer, call) => {
            call.notifyWritten()
            if (call.text.includes("Need permission")) Effect.runSync(Deferred.succeed(p1Started, call))
            else if (call.text.includes("Steer after perm")) Effect.runSync(Deferred.succeed(p2Received, call))
          },
        },
      )
    }),
  )

  it.live(
    "keeps all output and invalidates the resume cursor when post-steer attribution is ambiguous (no messageId)",
    () =>
      Effect.gen(function* () {
        const p1Started = yield* Deferred.make<FakePromptCall>()
        const p2Received = yield* Deferred.make<FakePromptCall>()
        const p3Received = yield* Deferred.make<FakePromptCall>()
        let peerRef: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir, fake }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const kv = yield* KV.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Ambiguous steer",
                model: acpModel,
              })

              yield* sessions.prompt({ sessionID: session.id, text: "Start work" })
              const p1 = yield* Deferred.await(p1Started)
              const peer = peerRef!

              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Part A. " } },
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Steer without ids", delivery: "steer" })
              const p2 = yield* Deferred.await(p2Received)
              p1.resolve({ stopReason: "end_turn" })
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Part B." } },
              })
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              // Output preserved on A1, no fabricated empty A2, and KV cursor stays invalid.
              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              expect(msgs.map((m) => m.type)).toEqual(["user", "assistant", "user"])
              expect(textOf(msgs[1]!)).toBe("Part A. Part B.")
              expect(msgs[1]!.type === "assistant" ? msgs[1]!.native?.acp : undefined).toBeUndefined()
              const saved = Schema.decodeUnknownOption(Mapping)(yield* kv.get(mappingKey(session.id, providerID)))
              expect(saved._tag === "Some" ? saved.value.cursor : "").toBe("")

              // Next turn rebuilds on a fresh peer (no resume) with prior history as context.
              yield* sessions.prompt({ sessionID: session.id, text: "Next turn rebuild" })
              const p3 = yield* Deferred.await(p3Received)
              expect(fake.peers).toHaveLength(2)
              expect(fake.peers[1]!.resume).toBeUndefined()
              expect(p3.text).toContain("Next turn rebuild")
              p3.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)
            }),
          {
            onConnect: (peer) => {
              peerRef = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("Next turn rebuild")) Effect.runSync(Deferred.succeed(p3Received, call))
              else if (call.text.includes("Steer without ids")) Effect.runSync(Deferred.succeed(p2Received, call))
              else if (call.text.includes("Start work")) Effect.runSync(Deferred.succeed(p1Started, call))
            },
          },
        )
      }),
  )

  it.live("surfaces a failed steer rejection visibly without silently requeuing U2", () =>
    Effect.gen(function* () {
      const p1Started = yield* Deferred.make<FakePromptCall>()
      const p2Received = yield* Deferred.make<FakePromptCall>()
      yield* withFakeAcp(
        ({ dir }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const store = yield* SessionStore.Service
            const inbox = yield* SessionInbox.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Steer reject",
              model: acpModel,
            })

            yield* sessions.prompt({ sessionID: session.id, text: "First prompt" })
            yield* Deferred.await(p1Started)

            yield* sessions.prompt({ sessionID: session.id, text: "Failing steer", delivery: "steer" })
            const p2 = yield* Deferred.await(p2Received)
            p2.reject(new Error("Internal error (-32603)"))

            yield* sessions.wait(session.id).pipe(Effect.ignore)
            // U2 was already consumed before send and must NOT remain queued for double-execution.
            expect(yield* inbox.list(session.id)).toEqual([])
            const msgs = yield* store.context(session.id, "local")
            const failed = msgs.find((m) => m.type === "assistant" && m.error !== undefined)
            expect(failed).toBeDefined()
          }),
        {
          onCall: (_peer, call) => {
            call.notifyWritten()
            if (call.text.includes("First prompt")) Effect.runSync(Deferred.succeed(p1Started, call))
            else if (call.text.includes("Failing steer")) Effect.runSync(Deferred.succeed(p2Received, call))
          },
        },
      )
    }),
  )

  it.live("handles refusal and user interrupt after a mid-turn steer", () =>
    Effect.gen(function* () {
      const p1Started = yield* Deferred.make<FakePromptCall>()
      const p2Received = yield* Deferred.make<FakePromptCall>()
      const p3Started = yield* Deferred.make<FakePromptCall>()
      const p4Received = yield* Deferred.make<FakePromptCall>()
      let peerRef: FakePeerRecord | undefined
      yield* withFakeAcp(
        ({ dir }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const store = yield* SessionStore.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Refusal and cancel",
              model: acpModel,
            })

            // 1) Refusal on steered P2 -> content-filter failure.
            yield* sessions.prompt({ sessionID: session.id, text: "Start refusal" })
            const p1 = yield* Deferred.await(p1Started)
            yield* sessions.prompt({ sessionID: session.id, text: "Steer refusal", delivery: "steer" })
            const p2 = yield* Deferred.await(p2Received)
            p1.resolve({ stopReason: "end_turn" })
            p2.resolve({ stopReason: "refusal" })
            yield* sessions.wait(session.id).pipe(Effect.ignore)
            const afterRefusal = yield* store.context(session.id, "local")
            const refused = afterRefusal.findLast((m) => m.type === "assistant")
            expect(refused?.type === "assistant" && refused.finish).toBe("content-filter")

            // 2) Interrupt after steer -> peer.cancel called and aborted error recorded.
            yield* sessions.prompt({ sessionID: session.id, text: "Start cancel" })
            const p3 = yield* Deferred.await(p3Started)
            yield* sessions.prompt({ sessionID: session.id, text: "Steer cancel", delivery: "steer" })
            const p4 = yield* Deferred.await(p4Received)
            p3.resolve({ stopReason: "end_turn" })
            yield* sessions.interrupt(session.id)
            p4.resolve({ stopReason: "cancelled" })
            yield* sessions.wait(session.id).pipe(Effect.ignore)
            expect(peerRef!.cancelCalls.length).toBeGreaterThanOrEqual(1)
            const afterCancel = yield* store.context(session.id, "local")
            const cancelledMsg = afterCancel.findLast((m) => m.type === "assistant")
            expect(cancelledMsg?.type === "assistant" ? cancelledMsg.error : undefined).toEqual({
              type: "aborted",
              message: "Step interrupted",
            })
          }),
        {
          onConnect: (peer) => {
            peerRef = peer
          },
          onCall: (_peer, call) => {
            call.notifyWritten()
            if (call.text.includes("Steer cancel")) Effect.runSync(Deferred.succeed(p4Received, call))
            else if (call.text.includes("Start cancel")) Effect.runSync(Deferred.succeed(p3Started, call))
            else if (call.text.includes("Steer refusal")) Effect.runSync(Deferred.succeed(p2Received, call))
            else if (call.text.includes("Start refusal")) Effect.runSync(Deferred.succeed(p1Started, call))
          },
        },
      )
    }),
  )

  it.live(
    "falls back to turn-boundary delivery for non-steering peers, waking synthetics alone, model changes, and steered controls (until cancelled)",
    () =>
      Effect.gen(function* () {
        // Subcase A: non-steering peer (supportsSteer: false)
        const nonSteerP1 = yield* Deferred.make<FakePromptCall>()
        const nonSteerP2 = yield* Deferred.make<FakePromptCall>()
        yield* withFakeAcp(
          ({ dir, fake }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Non-steering peer",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "NS turn 1" })
              const p1 = yield* Deferred.await(nonSteerP1)
              yield* sessions.prompt({ sessionID: session.id, text: "NS steer", delivery: "steer" })
              yield* waitTick(60)
              expect(fake.peers[0]!.calls).toHaveLength(1)
              p1.resolve({ stopReason: "end_turn" })
              const p2 = yield* Deferred.await(nonSteerP2)
              expect(p2.kind).toBe("prompt")
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)
            }),
          {
            supportsSteer: false,
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("NS turn 1")) Effect.runSync(Deferred.succeed(nonSteerP1, call))
              else if (call.text.includes("NS steer")) Effect.runSync(Deferred.succeed(nonSteerP2, call))
            },
          },
        )

        // Subcase B: waking synthetic alone does not steer; steered compaction blocks until cancelled,
        // then cancelling the compaction wakes the uncovered user steer mid-turn; model change blocks steer.
        const guardP1 = yield* Deferred.make<FakePromptCall>()
        const guardSteer = yield* Deferred.make<FakePromptCall>()
        const guardTurn2 = yield* Deferred.make<FakePromptCall>()
        let guardPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Eligibility guards",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Guard turn 1" })
              const p1 = yield* Deferred.await(guardP1)

              // 1) Waking synthetic alone stays at turn boundary.
              yield* sessions.synthetic({ sessionID: session.id, text: "Bg shell done", result: true })
              yield* waitTick(60)
              expect(guardPeer!.calls).toHaveLength(1)

              // 2) Steered compaction ahead of user steer blocks mid-turn steer until cancelled.
              const comp = yield* sessions.compact({ sessionID: session.id, delivery: "steer" })
              yield* sessions.prompt({ sessionID: session.id, text: "Uncovered steer", delivery: "steer" })
              yield* waitTick(60)
              expect(guardPeer!.calls).toHaveLength(1)

              // Cancelling the blocking compaction uncovers the user steer via InboxCancelled!
              yield* sessions.cancelInbox({ sessionID: session.id, inboxID: comp.id })
              const p2 = yield* Deferred.await(guardSteer)
              expect(p2.kind).toBe("steer")
              expect(p2.text).toContain("Bg shell done")
              expect(p2.text).toContain("Uncovered steer")
              p1.resolve({ stopReason: "end_turn" })

              // 3) Changing the session model mid-turn prevents further mid-turn steering.
              yield* sessions.switchModel({ sessionID: session.id, model: altAcpModel })
              yield* sessions.prompt({ sessionID: session.id, text: "After model switch", delivery: "steer" })
              yield* waitTick(60)
              expect(guardPeer!.calls).toHaveLength(2)

              p2.resolve({ stopReason: "end_turn" })
              const p3 = yield* Deferred.await(guardTurn2)
              expect(p3.kind).toBe("prompt")
              expect(p3.text).toContain("After model switch")
              p3.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)
            }),
          {
            onConnect: (peer) => {
              guardPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("After model switch")) Effect.runSync(Deferred.succeed(guardTurn2, call))
              else if (call.text.includes("Uncovered steer")) Effect.runSync(Deferred.succeed(guardSteer, call))
              else if (call.text.includes("Guard turn 1")) Effect.runSync(Deferred.succeed(guardP1, call))
            },
          },
        )
      }),
  )

  it.live("captures distinct per-segment snapshots so reverting at U2 restores A2 edits while keeping A1 edits", () =>
    Effect.gen(function* () {
      const p1Started = yield* Deferred.make<FakePromptCall>()
      const p2Received = yield* Deferred.make<FakePromptCall>()
      let peerRef: FakePeerRecord | undefined
      yield* withFakeAcp(
        ({ dir }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const store = yield* SessionStore.Service
            const fileA = path.join(dir, "file-a.txt")
            const fileB = path.join(dir, "file-b.txt")
            yield* Effect.promise(() => fs.writeFile(fileA, "initial-a"))
            yield* Effect.promise(() => fs.writeFile(fileB, "initial-b"))

            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Revert segments",
              model: acpModel,
            })

            yield* sessions.prompt({ sessionID: session.id, text: "Edit file A" })
            const p1 = yield* Deferred.await(p1Started)
            const peer = peerRef!

            // Segment A1 edits file-a.txt.
            yield* Effect.promise(() => fs.writeFile(fileA, "edited-in-a1"))
            peer.client.sessionUpdate({
              sessionId: peer.sessionId,
              update: {
                sessionUpdate: "agent_message_chunk",
                messageId: "step-1",
                content: { type: "text", text: "Edited A." },
              } as never,
            })

            yield* sessions.prompt({ sessionID: session.id, text: "Now edit file B", delivery: "steer" })
            const p2 = yield* Deferred.await(p2Received)
            p1.resolve({ stopReason: "end_turn" })

            // Roll over to A2, then edit file-b.txt immediately with NO pause (tests pre-write snapshot boundary).
            peer.client.sessionUpdate({
              sessionId: peer.sessionId,
              update: {
                sessionUpdate: "agent_message_chunk",
                messageId: "step-3",
                content: { type: "text", text: "Editing B..." },
              } as never,
            })
            yield* Effect.promise(() => fs.writeFile(fileB, "edited-in-a2"))
            p2.resolve({ stopReason: "end_turn" })
            yield* sessions.wait(session.id)

            const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
            expect(msgs.map((m) => m.type)).toEqual(["user", "assistant", "user", "assistant"])
            const u2 = msgs[2]!

            // Stage revert at U2: restores A2's file-b.txt edit while preserving A1's file-a.txt edit.
            yield* sessions.revert.stage({ sessionID: session.id, messageID: u2.id, files: true })
            expect(yield* Effect.promise(() => fs.readFile(fileA, "utf8"))).toBe("edited-in-a1")
            expect(yield* Effect.promise(() => fs.readFile(fileB, "utf8"))).toBe("initial-b")
          }),
        {
          git: true,
          onConnect: (peer) => {
            peerRef = peer
          },
          onCall: (_peer, call) => {
            call.notifyWritten()
            if (call.text.includes("Edit file A")) Effect.runSync(Deferred.succeed(p1Started, call))
            else if (call.text.includes("Now edit file B")) Effect.runSync(Deferred.succeed(p2Received, call))
          },
        },
      )
    }),
  )

  it.live("enforces FIFO promptWritten callbacks and permission-response write fencing over real stdio transport", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const dir = (yield* tmpdirScoped()).path
        const script = path.join(dir, "fake-acp-stdio.ts")
        const logFile = path.join(dir, "wire.log")
        yield* Effect.promise(() =>
          fs.writeFile(
            script,
            `
import fs from "node:fs"
import readline from "node:readline"

const log = (line: string) => fs.appendFileSync(${JSON.stringify(logFile)}, line + "\\n")
const send = (msg: unknown) => process.stdout.write(JSON.stringify(msg) + "\\n")
const rl = readline.createInterface({ input: process.stdin })

let activePromptId: number | string | undefined
let permResolveId = 500

rl.on("line", (line) => {
  if (!line.trim()) return
  const msg = JSON.parse(line)
  if (msg.method === "initialize") {
    send({ jsonrpc: "2.0", id: msg.id, result: { protocolVersion: 1, agentCapabilities: {} } })
    return
  }
  if (msg.method === "session/new") {
    send({ jsonrpc: "2.0", id: msg.id, result: { sessionId: "stdio_1" } })
    return
  }
  if (msg.method === "session/prompt") {
    const text = msg.params.prompt.map((b: any) => b.text).join("")
    log("prompt:" + text)
    if (text === "P1") {
      activePromptId = msg.id
      send({
        jsonrpc: "2.0",
        id: permResolveId,
        method: "session/request_permission",
        params: {
          sessionId: "stdio_1",
          toolCall: { toolCallId: "t1", title: "run" },
          options: [{ optionId: "allow", name: "Allow", kind: "allow_once" }],
        },
      })
      return
    }
    if (text === "P2") {
      if (activePromptId !== undefined) {
        send({ jsonrpc: "2.0", id: activePromptId, result: { stopReason: "end_turn" } })
        activePromptId = undefined
      }
      send({ jsonrpc: "2.0", id: msg.id, result: { stopReason: "end_turn" } })
      return
    }
  }
  if (!msg.method && msg.id === permResolveId) {
    log("perm_response:" + msg.id)
  }
})
`,
          ),
        )

        const writtenOrder: string[] = []
        const permGate = yield* Deferred.make<void>()
        const permEntered = yield* Deferred.make<void>()
        const drained = yield* Deferred.make<void>()

        const peer = yield* Effect.promise(() =>
          connect(
            [process.execPath, script],
            dir,
            {
              requestPermission: async (req) => {
                Effect.runSync(Deferred.succeed(permEntered, undefined))
                await Effect.runPromise(Deferred.await(permGate))
                return { outcome: { outcome: "selected", optionId: req.options[0]!.optionId } }
              },
              sessionUpdate: async () => {},
            },
            AbortSignal.timeout(15_000),
          ),
        )
        yield* Effect.addFinalizer(() => Effect.promise(() => peer.close()))

        const stop = peer.onPermissionDrained(() => {
          Effect.runSync(Deferred.succeed(drained, undefined))
        })

        const p1 = peer.prompt([{ type: "text", text: "P1" }], () => writtenOrder.push("P1"))
        yield* Deferred.await(permEntered)
        expect(peer.permissionPending()).toBe(true)

        // Release permission response and wait for the transport write fence before sending P2.
        yield* Deferred.succeed(permGate, undefined)
        yield* Deferred.await(drained)
        stop()
        expect(peer.permissionPending()).toBe(false)

        const p2 = peer.prompt([{ type: "text", text: "P2" }], () => writtenOrder.push("P2"))
        const [r1, r2] = yield* Effect.promise(() => Promise.all([p1, p2]))
        expect(r1.stopReason).toBe("end_turn")
        expect(r2.stopReason).toBe("end_turn")
        expect(writtenOrder).toEqual(["P1", "P2"])

        const wire = (yield* Effect.promise(() => fs.readFile(logFile, "utf8"))).trim().split("\n")
        expect(wire).toEqual(["prompt:P1", "perm_response:500", "prompt:P2"])
      }),
    ),
  )

  it.live(
    "does not fabricate an empty A2 when post-steer output is empty, closes the peer, and rebuilds cleanly next turn",
    () =>
      Effect.gen(function* () {
        const p1Started = yield* Deferred.make<FakePromptCall>()
        const p2Received = yield* Deferred.make<FakePromptCall>()
        const p3Received = yield* Deferred.make<FakePromptCall>()
        let peer1Ref: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir, fake }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const kv = yield* KV.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Empty post-steer",
                model: acpModel,
              })

              yield* sessions.prompt({ sessionID: session.id, text: "Begin task" })
              const p1 = yield* Deferred.await(p1Started)
              const peer1 = peer1Ref!
              peer1.client.sessionUpdate({
                sessionId: peer1.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "Partial work." },
                } as never,
              })

              yield* sessions.prompt({ sessionID: session.id, text: "Quiet steer", delivery: "steer" })
              const p2 = yield* Deferred.await(p2Received)
              p1.resolve({ stopReason: "end_turn" })
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              expect(msgs.map((m) => m.type)).toEqual(["user", "assistant", "user"])
              expect(textOf(msgs[1]!)).toBe("Partial work.")
              expect(peer1.isClosed).toBe(true)
              const saved = Schema.decodeUnknownOption(Mapping)(yield* kv.get(mappingKey(session.id, providerID)))
              expect(saved._tag === "Some" ? saved.value.cursor : "").toBe("")

              // Next turn rebuilds on a fresh peer without resume.
              yield* sessions.prompt({ sessionID: session.id, text: "Follow up after empty steer" })
              const p3 = yield* Deferred.await(p3Received)
              expect(fake.peers).toHaveLength(2)
              expect(fake.peers[1]!.resume).toBeUndefined()
              p3.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)
            }),
          {
            onConnect: (peer) => {
              if (!peer1Ref) peer1Ref = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("Follow up after empty steer")) Effect.runSync(Deferred.succeed(p3Received, call))
              else if (call.text.includes("Quiet steer")) Effect.runSync(Deferred.succeed(p2Received, call))
              else if (call.text.includes("Begin task")) Effect.runSync(Deferred.succeed(p1Started, call))
            },
          },
        )
      }),
  )

  it.live(
    "blocks mid-turn steering when auto-compaction ceiling is crossed, agent switches, or session permissions change",
    () =>
      Effect.gen(function* () {
        // Subcase A: mid-turn usage_update crosses auto-compaction ceiling -> steer waits for boundary.
        const capP1 = yield* Deferred.make<FakePromptCall>()
        const capNext = yield* Deferred.make<FakePromptCall>()
        let capPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Compaction ceiling",
                model: acpModel,
              })

              yield* sessions.prompt({ sessionID: session.id, text: "Fill context" })
              const p1 = yield* Deferred.await(capP1)
              capPeer!.client.sessionUpdate({
                sessionId: capPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "Lots of output" },
                } as never,
              })
              capPeer!.client.sessionUpdate({
                sessionId: capPeer!.sessionId,
                update: {
                  sessionUpdate: "usage_update",
                  used: 95_000,
                  size: 100_000,
                } as never,
              })
              yield* waitTick(40)
              yield* sessions.prompt({ sessionID: session.id, text: "Steer over ceiling", delivery: "steer" })
              yield* waitTick(60)
              expect(capPeer!.calls).toHaveLength(1)

              p1.resolve({ stopReason: "end_turn" })
              const next = yield* Deferred.await(capNext)
              expect(next.kind).toBe("prompt")
              next.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)
            }),
          {
            onConnect: (peer) => {
              if (!capPeer) capPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("Steer over ceiling")) Effect.runSync(Deferred.succeed(capNext, call))
              else if (call.text.includes("Fill context")) Effect.runSync(Deferred.succeed(capP1, call))
              else {
                // Auto-compaction summary prompt on the peer: resolve cleanly so turn 2 proceeds.
                call.resolve({ stopReason: "end_turn" })
              }
            },
          },
        )

        // Subcase B: agent switch or permission policy change mid-turn blocks mid-turn steering.
        const permP1 = yield* Deferred.make<FakePromptCall>()
        const permTurn2 = yield* Deferred.make<FakePromptCall>()
        let permPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Policy change",
                model: acpModel,
              })

              yield* sessions.prompt({ sessionID: session.id, text: "Policy turn 1" })
              const p1 = yield* Deferred.await(permP1)
              yield* sessions.setPermissions({
                sessionID: session.id,
                permissions: [{ action: "edit", resource: "*", effect: "deny" }],
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Steer after policy", delivery: "steer" })
              yield* waitTick(60)
              expect(permPeer!.calls).toHaveLength(1)

              p1.resolve({ stopReason: "end_turn" })
              const p2 = yield* Deferred.await(permTurn2)
              expect(p2.kind).toBe("prompt")
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)
            }),
          {
            onConnect: (peer) => {
              if (!permPeer) permPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("Steer after policy")) Effect.runSync(Deferred.succeed(permTurn2, call))
              else if (call.text.includes("Policy turn 1")) Effect.runSync(Deferred.succeed(permP1, call))
            },
          },
        )
      }),
  )

  it.live(
    "rolls over cleanly when a steer arrives during step-1 text followed by a step-1 tool call and a post-steer tool call",
    () =>
      Effect.gen(function* () {
        const p1Started = yield* Deferred.make<FakePromptCall>()
        const p2Received = yield* Deferred.make<FakePromptCall>()
        let peerRef: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Text then tool then steered tool",
                model: acpModel,
              })

              yield* sessions.prompt({ sessionID: session.id, text: "Check repo" })
              const p1 = yield* Deferred.await(p1Started)
              const peer = peerRef!
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "Let me check." },
                } as never,
              })

              // Steer arrives while step-1 has only emitted text.
              yield* sessions.prompt({ sessionID: session.id, text: "Check status instead", delivery: "steer" })
              const p2 = yield* Deferred.await(p2Received)
              p1.resolve({ stopReason: "end_turn" })

              // Step-1 still emits and completes its own tool call before P2 is absorbed.
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "tool_call",
                  toolCallId: "pre_tool",
                  title: "ls",
                  kind: "execute",
                  status: "in_progress",
                  rawInput: { command: "ls" },
                },
              })
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "tool_call_update",
                  toolCallId: "pre_tool",
                  status: "completed",
                  rawOutput: { stdout: "ok" },
                },
              })

              // Post-steer step immediately invokes a new tool call without emitting text first -> must roll over to A2.
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "tool_call",
                  toolCallId: "post_tool",
                  title: "git status",
                  kind: "execute",
                  status: "in_progress",
                  rawInput: { command: "git status" },
                },
              })
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "tool_call_update",
                  toolCallId: "post_tool",
                  status: "completed",
                  rawOutput: { stdout: "clean" },
                },
              })
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              expect(msgs.map((m) => m.type)).toEqual(["user", "assistant", "user", "assistant"])
              const a1 = msgs[1]!
              const a2 = msgs[3]!
              expect(a1.type === "assistant" && a1.content.filter((p) => p.type === "tool")).toHaveLength(1)
              expect(a2.type === "assistant" && a2.content.filter((p) => p.type === "tool")).toHaveLength(1)
              expect(a2.type === "assistant" ? a2.native?.acp : undefined).toBeDefined()
            }),
          {
            onConnect: (peer) => {
              peerRef = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("Check status instead")) Effect.runSync(Deferred.succeed(p2Received, call))
              else if (call.text.includes("Check repo")) Effect.runSync(Deferred.succeed(p1Started, call))
            },
          },
        )
      }),
  )

  it.live("tears down pending permissions immediately on peer exit and end_turn without blocking session updates", () =>
    Effect.gen(function* () {
      // Subcase A: dead peer while permission is awaiting human approval -> settles without user answer.
      const deadP1 = yield* Deferred.make<FakePromptCall>()
      let deadPeer: FakePeerRecord | undefined
      yield* withFakeAcp(
        ({ dir, inLocation }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const store = yield* SessionStore.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Dead peer permission",
              model: acpModel,
              permissions: [{ action: "shell", resource: "*", effect: "ask" }],
            })
            yield* sessions.prompt({ sessionID: session.id, text: "Need perm then crash" })
            const p1 = yield* Deferred.await(deadP1)
            const peer = deadPeer!
            const permReq = peer.client.requestPermission({
              sessionId: peer.sessionId,
              toolCall: {
                toolCallId: "perm_dead_1",
                title: "rm -rf /tmp/demo",
                kind: "execute",
                rawInput: { command: "rm -rf /tmp/demo" },
              },
              options: [
                { optionId: "allow", name: "Allow", kind: "allow_once" },
                { optionId: "reject", name: "Reject", kind: "reject_once" },
              ],
            })
            yield* waitTick(60)
            const whileWaiting = yield* inLocation(
              session,
              Effect.flatMap(Permission.Service, (permissions) => permissions.forSession(session.id)),
            )
            expect(whileWaiting).toHaveLength(1)
            // Concurrent sessionUpdate must NOT be blocked by the awaiting human permission!
            peer.client.sessionUpdate({
              sessionId: peer.sessionId,
              update: {
                sessionUpdate: "agent_message_chunk",
                messageId: "step-1",
                content: { type: "text", text: "still streaming while waiting" },
              } as never,
            })
            yield* waitTick(40)
            // Peer crashes while permission is still unanswered -> must reach idle cleanly.
            p1.reject(new Error("ACP agent exited (SIGKILL)"))
            yield* sessions.wait(session.id).pipe(Effect.ignore)
            const outcome = yield* Effect.promise(async () => await permReq)
            expect(outcome.outcome.outcome).toBe("cancelled")
            const remaining = yield* inLocation(
              session,
              Effect.flatMap(Permission.Service, (permissions) => permissions.forSession(session.id)),
            )
            expect(remaining).toEqual([])
            const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
            expect(msgs.some((m) => textOf(m).includes("still streaming while waiting"))).toBe(true)
          }),
        {
          supportsSteer: false,
          onConnect: (peer) => {
            deadPeer = peer
          },
          onCall: (_peer, call) => {
            call.notifyWritten()
            if (call.text.includes("Need perm then crash")) Effect.runSync(Deferred.succeed(deadP1, call))
          },
        },
      )

      // Subcase B: peer returns end_turn while a permission is still pending -> cancels permission and settles.
      const endP1 = yield* Deferred.make<FakePromptCall>()
      let endPeer: FakePeerRecord | undefined
      yield* withFakeAcp(
        ({ dir, inLocation }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "End turn with pending permission",
              model: acpModel,
              permissions: [{ action: "shell", resource: "*", effect: "ask" }],
            })
            yield* sessions.prompt({ sessionID: session.id, text: "Need perm then end_turn" })
            const p1 = yield* Deferred.await(endP1)
            const peer = endPeer!
            const permReq = peer.client.requestPermission({
              sessionId: peer.sessionId,
              toolCall: {
                toolCallId: "perm_end_1",
                title: "echo hi",
                kind: "execute",
                rawInput: { command: "echo hi" },
              },
              options: [
                { optionId: "allow", name: "Allow", kind: "allow_once" },
                { optionId: "reject", name: "Reject", kind: "reject_once" },
              ],
            })
            yield* waitTick(60)
            const whileWaiting = yield* inLocation(
              session,
              Effect.flatMap(Permission.Service, (permissions) => permissions.forSession(session.id)),
            )
            expect(whileWaiting).toHaveLength(1)
            p1.resolve({ stopReason: "end_turn" })
            yield* sessions.wait(session.id)
            const outcome = yield* Effect.promise(async () => await permReq)
            expect(outcome.outcome.outcome).toBe("cancelled")
            const remaining = yield* inLocation(
              session,
              Effect.flatMap(Permission.Service, (permissions) => permissions.forSession(session.id)),
            )
            expect(remaining).toEqual([])
          }),
        {
          supportsSteer: false,
          onConnect: (peer) => {
            endPeer = peer
          },
          onCall: (_peer, call) => {
            call.notifyWritten()
            if (call.text.includes("Need perm then end_turn")) Effect.runSync(Deferred.succeed(endP1, call))
          },
        },
      )
    }),
  )

  it.live("dispatches exact consumed U2 IDs even when a concurrent synthetic notice appends after InboxDelivered", () =>
    Effect.gen(function* () {
      const p1Started = yield* Deferred.make<FakePromptCall>()
      const p2Received = yield* Deferred.make<FakePromptCall>()
      const synthCommitted = yield* Deferred.make<void>()
      let peerRef: FakePeerRecord | undefined
      yield* withFakeAcp(
        ({ dir, inLocation }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const store = yield* SessionStore.Service
            const inbox = yield* SessionInbox.Service
            const kv = yield* KV.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Exact IDs under concurrent synthetic",
              model: acpModel,
            })

            // Inject a direct durable synthetic immediately after InboxDelivered commits for U2 (second delivery).
            const unlisten = yield* inLocation(
              session,
              Effect.gen(function* () {
                const bus = yield* Bus.Service
                let delivered = 0
                return yield* bus.listen((event) => {
                  if (event.type !== SessionEvent.InboxDelivered.type) return Effect.void
                  const data = event.data as { readonly sessionID?: string }
                  if (data.sessionID !== session.id) return Effect.void
                  delivered += 1
                  if (delivered !== 2) return Effect.void
                  return bus
                    .publish(SessionEvent.Synthetic, {
                      sessionID: session.id,
                      text: "CONCURRENT_SYNTHETIC_NOTICE",
                    })
                    .pipe(
                      Effect.andThen(Deferred.succeed(synthCommitted, undefined)),
                      Effect.asVoid,
                      Effect.forkDetach,
                      Effect.asVoid,
                    )
                })
              }),
            )
            yield* Effect.addFinalizer(() => unlisten)

            yield* sessions.prompt({ sessionID: session.id, text: "Exact turn 1" })
            const p1 = yield* Deferred.await(p1Started)
            const peer = peerRef!
            peer.client.sessionUpdate({
              sessionId: peer.sessionId,
              update: {
                sessionUpdate: "agent_message_chunk",
                messageId: "step-1",
                content: { type: "text", text: "Working." },
              } as never,
            })

            yield* sessions.prompt({ sessionID: session.id, text: "EXACT_USER_STEER_U2", delivery: "steer" })
            const p2 = yield* Deferred.await(p2Received)
            yield* Deferred.await(synthCommitted)
            expect(p2.text).toContain("EXACT_USER_STEER_U2")
            expect(p2.text).not.toContain("CONCURRENT_SYNTHETIC_NOTICE")

            p1.resolve({ stopReason: "end_turn" })
            peer.client.sessionUpdate({
              sessionId: peer.sessionId,
              update: {
                sessionUpdate: "agent_message_chunk",
                messageId: "step-3",
                content: { type: "text", text: "Handled U2" },
              } as never,
            })
            p2.resolve({ stopReason: "end_turn" })
            yield* sessions.wait(session.id)

            const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
            expect(msgs.some((m) => m.type === "synthetic" && m.text === "CONCURRENT_SYNTHETIC_NOTICE")).toBe(true)
            expect(yield* inbox.list(session.id)).toEqual([])
            // Because CONCURRENT_SYNTHETIC_NOTICE was never sent to the peer, the checkpoint cursor must be declined.
            const saved = Schema.decodeUnknownOption(Mapping)(yield* kv.get(mappingKey(session.id, providerID)))
            expect(saved._tag === "Some" ? saved.value.cursor : "").toBe("")
          }),
        {
          onConnect: (peer) => {
            peerRef = peer
          },
          onCall: (_peer, call) => {
            call.notifyWritten()
            if (call.text.includes("EXACT_USER_STEER_U2")) Effect.runSync(Deferred.succeed(p2Received, call))
            else if (call.text.includes("Exact turn 1")) Effect.runSync(Deferred.succeed(p1Started, call))
          },
        },
      )
    }),
  )

  it.live(
    "ignores pre-write and empty-text updates for rollover, handles permission-first rollover, and surfaces superseded P1 rejections",
    () =>
      Effect.gen(function* () {
        // Subcase A: pre-write new messageId and post-write empty text chunk do NOT roll over; non-empty chunk does.
        const p1Started = yield* Deferred.make<FakePromptCall>()
        const p2Received = yield* Deferred.make<FakePromptCall>()
        let peerRef: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const kv = yield* KV.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Attribution gates",
                model: acpModel,
              })

              yield* sessions.prompt({ sessionID: session.id, text: "Gate turn 1" })
              const p1 = yield* Deferred.await(p1Started)
              const peer = peerRef!
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "A1-part1 " },
                } as never,
              })

              yield* sessions.prompt({ sessionID: session.id, text: "Gate steer", delivery: "steer" })
              const p2 = yield* Deferred.await(p2Received)
              // Before p2.notifyWritten(), a new messageId from P1 MUST stay on A1.
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-2",
                  content: { type: "text", text: "A1-prewrite" },
                } as never,
              })
              yield* waitTick(30)
              p2.notifyWritten()
              yield* waitTick(30)
              p1.resolve({ stopReason: "end_turn" })
              // Empty text chunk with a new messageId MUST NOT trigger rollover.
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-3",
                  content: { type: "text", text: "" },
                } as never,
              })
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              // Since only an empty chunk arrived after write, no empty A2 is fabricated and cursor stays invalid.
              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              expect(msgs.map((m) => m.type)).toEqual(["user", "assistant", "user"])
              expect(textOf(msgs[1]!)).toBe("A1-part1 A1-prewrite")
              const saved = Schema.decodeUnknownOption(Mapping)(yield* kv.get(mappingKey(session.id, providerID)))
              expect(saved._tag === "Some" ? saved.value.cursor : "").toBe("")
            }),
          {
            onConnect: (peer) => {
              peerRef = peer
            },
            onCall: (_peer, call) => {
              if (call.text.includes("Gate steer")) {
                // Hold notifyWritten intentionally until the test triggers it.
                Effect.runSync(Deferred.succeed(p2Received, call))
                return
              }
              call.notifyWritten()
              if (call.text.includes("Gate turn 1")) Effect.runSync(Deferred.succeed(p1Started, call))
            },
          },
        )

        // Subcase B: permission-first post-steer output rolls over cleanly to A2.
        const permP1 = yield* Deferred.make<FakePromptCall>()
        const permP2 = yield* Deferred.make<FakePromptCall>()
        let permPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Permission-first rollover",
                model: acpModel,
                permissions: [{ action: "shell", resource: "*", effect: "allow" }],
              })

              yield* sessions.prompt({ sessionID: session.id, text: "PermFirst turn 1" })
              const p1 = yield* Deferred.await(permP1)
              const peer = permPeer!
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "tool_call",
                  toolCallId: "pre_perm_tool",
                  title: "ls",
                  kind: "execute",
                  status: "in_progress",
                  rawInput: { command: "ls" },
                },
              })

              yield* sessions.prompt({ sessionID: session.id, text: "PermFirst steer", delivery: "steer" })
              const p2 = yield* Deferred.await(permP2)
              p1.resolve({ stopReason: "end_turn" })
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "tool_call_update",
                  toolCallId: "pre_perm_tool",
                  status: "completed",
                  rawOutput: { stdout: "done" },
                },
              })
              // Post-steer step arrives permission-first (before any tool_call/text chunk).
              const permOutcome = yield* Effect.promise(
                async () =>
                  await peer.client.requestPermission({
                    sessionId: peer.sessionId,
                    toolCall: {
                      toolCallId: "post_perm_tool",
                      title: "echo ok",
                      kind: "execute",
                      rawInput: { command: "echo ok" },
                    },
                    options: [{ optionId: "allow", name: "Allow", kind: "allow_once" }],
                  }),
              )
              expect(permOutcome.outcome.outcome).toBe("selected")
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "tool_call_update",
                  toolCallId: "post_perm_tool",
                  status: "completed",
                  rawOutput: { stdout: "ok" },
                },
              })
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              expect(msgs.map((m) => m.type)).toEqual(["user", "assistant", "user", "assistant"])
              expect(msgs[1]!.type === "assistant" && msgs[1]!.content.filter((p) => p.type === "tool")).toHaveLength(1)
              expect(msgs[3]!.type === "assistant" && msgs[3]!.content.filter((p) => p.type === "tool")).toHaveLength(1)
            }),
          {
            onConnect: (peer) => {
              permPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("PermFirst steer")) Effect.runSync(Deferred.succeed(permP2, call))
              else if (call.text.includes("PermFirst turn 1")) Effect.runSync(Deferred.succeed(permP1, call))
            },
          },
        )

        // Subcase C: superseded P1 rejecting with an error surfaces visibly instead of being silently discarded.
        const rejP1 = yield* Deferred.make<FakePromptCall>()
        const rejP2 = yield* Deferred.make<FakePromptCall>()
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Superseded P1 reject",
                model: acpModel,
              })

              yield* sessions.prompt({ sessionID: session.id, text: "Superseded turn 1" })
              const p1 = yield* Deferred.await(rejP1)
              yield* sessions.prompt({ sessionID: session.id, text: "Superseded steer", delivery: "steer" })
              yield* Deferred.await(rejP2)
              p1.reject(new Error("Peer aborted superseded prompt"))
              yield* sessions.wait(session.id).pipe(Effect.ignore)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              expect(msgs.some((m) => m.type === "assistant" && m.error !== undefined)).toBe(true)
            }),
          {
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("Superseded steer")) Effect.runSync(Deferred.succeed(rejP2, call))
              else if (call.text.includes("Superseded turn 1")) Effect.runSync(Deferred.succeed(rejP1, call))
            },
          },
        )
      }),
  )

  it.live(
    "separates per-segment usage from occupancy so A2 does not double-count P1 and invalid cursors preserve contextUsed",
    () =>
      Effect.gen(function* () {
        // Subcase A: P1 reports 100/20 + usage_update(120), P2 reports no usage -> total is 100/20 (not 220/20).
        const uP1 = yield* Deferred.make<FakePromptCall>()
        const uP2 = yield* Deferred.make<FakePromptCall>()
        let uPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "No double-count occupancy",
                model: acpModel,
              })

              yield* sessions.prompt({ sessionID: session.id, text: "Usage turn 1" })
              const p1 = yield* Deferred.await(uP1)
              const peer = uPeer!
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "A1 text" },
                } as never,
              })
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: { sessionUpdate: "usage_update", used: 120, size: 100_000 } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Usage steer", delivery: "steer" })
              const p2 = yield* Deferred.await(uP2)
              p1.resolve({
                stopReason: "end_turn",
                usage: { totalTokens: 120, inputTokens: 100, outputTokens: 20 },
              })
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-3",
                  content: { type: "text", text: "A2 text" },
                } as never,
              })
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              const a1 = msgs[1]!
              const a2 = msgs[3]!
              expect(a1.type === "assistant" ? a1.tokens?.input : -1).toBe(100)
              expect(a1.type === "assistant" ? a1.tokens?.output : -1).toBe(20)
              expect(a2.type === "assistant" ? a2.tokens?.input : -1).toBe(0)
              expect(a2.type === "assistant" ? a2.tokens?.output : -1).toBe(0)
            }),
          {
            onConnect: (peer) => {
              uPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("Usage steer")) Effect.runSync(Deferred.succeed(uP2, call))
              else if (call.text.includes("Usage turn 1")) Effect.runSync(Deferred.succeed(uP1, call))
            },
          },
        )

        // Subcase B: invalid cursor still preserves contextUsed/contextSize for shouldAutoCompactAcp.
        const cP1 = yield* Deferred.make<FakePromptCall>()
        const cP2 = yield* Deferred.make<FakePromptCall>()
        let cPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const kv = yield* KV.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Preserve occupancy on invalid cursor",
                model: acpModel,
              })

              yield* sessions.prompt({ sessionID: session.id, text: "Compact occ turn 1" })
              const p1 = yield* Deferred.await(cP1)
              const peer = cPeer!
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "untagged" } },
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Compact occ steer", delivery: "steer" })
              const p2 = yield* Deferred.await(cP2)
              p1.resolve({ stopReason: "end_turn" })
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: { sessionUpdate: "usage_update", used: 95_000, size: 100_000 } as never,
              })
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const saved = Schema.decodeUnknownOption(Mapping)(yield* kv.get(mappingKey(session.id, providerID)))
              expect(saved._tag === "Some" ? saved.value.cursor : "").toBe("")
              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              expect(shouldAutoCompactAcp(msgs, providerID, (size) => Math.floor(size * 0.8), 100_000)).toBe(true)
            }),
          {
            onConnect: (peer) => {
              cPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("Compact occ steer")) Effect.runSync(Deferred.succeed(cP2, call))
              else if (call.text.includes("Compact occ turn 1")) Effect.runSync(Deferred.succeed(cP1, call))
            },
          },
        )
      }),
  )

  it.live(
    "gates Antigravity steer capability on verified Antigravity ACP Server >= 1.5.29 or explicit capability",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const dir = (yield* tmpdirScoped()).path
          const makeScript = (name: string, agentInfo?: { name: string; version: string }, midTurnSteer?: boolean) => {
            const scriptPath = path.join(dir, `${name}.ts`)
            const initResult = {
              protocolVersion: 1,
              agentCapabilities: {
                ...(midTurnSteer !== undefined ? { _meta: { antigravity: { midTurnSteer } } } : {}),
              },
              ...(agentInfo ? { agentInfo } : {}),
            }
            return fs
              .writeFile(
                scriptPath,
                `
import readline from "node:readline"
const send = (msg: unknown) => process.stdout.write(JSON.stringify(msg) + "\\n")
const rl = readline.createInterface({ input: process.stdin })
rl.on("line", (line) => {
  if (!line.trim()) return
  const msg = JSON.parse(line)
  if (msg.method === "initialize") send({ jsonrpc: "2.0", id: msg.id, result: ${JSON.stringify(initResult)} })
  if (msg.method === "session/new") send({
    jsonrpc: "2.0",
    id: msg.id,
    result: {
      sessionId: "agy_1",
      models: { currentModelId: "m1", availableModels: [{ modelId: "m1", name: "M1" }] },
    },
  })
})
`,
              )
              .then(() => scriptPath)
          }

          const unverified = yield* Effect.promise(() => makeScript("unverified"))
          const older = yield* Effect.promise(() =>
            makeScript("older", { name: "Antigravity ACP Server", version: "1.5.24" }),
          )
          const verified = yield* Effect.promise(() =>
            makeScript("verified", { name: "Antigravity ACP Server", version: "1.5.29" }),
          )
          const malformed = yield* Effect.promise(() =>
            makeScript("malformed", { name: "Antigravity ACP Server", version: "1.5.29+" }),
          )
          const optIn = yield* Effect.promise(() => makeScript("optin", undefined, true))

          const client = {
            requestPermission: async () => ({ outcome: { outcome: "cancelled" as const } }),
            sessionUpdate: async () => {},
          }
          const pUnverified = yield* Effect.promise(() =>
            connectAntigravity([process.execPath, unverified], dir, client, AbortSignal.timeout(15_000)),
          )
          yield* Effect.addFinalizer(() => Effect.promise(() => pUnverified.close()))
          expect("steer" in pUnverified).toBe(false)

          const pOlder = yield* Effect.promise(() =>
            connectAntigravity([process.execPath, older], dir, client, AbortSignal.timeout(15_000)),
          )
          yield* Effect.addFinalizer(() => Effect.promise(() => pOlder.close()))
          expect("steer" in pOlder).toBe(false)

          const pMalformed = yield* Effect.promise(() =>
            connectAntigravity([process.execPath, malformed], dir, client, AbortSignal.timeout(15_000)),
          )
          yield* Effect.addFinalizer(() => Effect.promise(() => pMalformed.close()))
          expect("steer" in pMalformed).toBe(false)

          const pVerified = yield* Effect.promise(() =>
            connectAntigravity([process.execPath, verified], dir, client, AbortSignal.timeout(15_000)),
          )
          yield* Effect.addFinalizer(() => Effect.promise(() => pVerified.close()))
          expect(typeof pVerified.steer).toBe("function")

          const pOptIn = yield* Effect.promise(() =>
            connectAntigravity([process.execPath, optIn], dir, client, AbortSignal.timeout(15_000)),
          )
          yield* Effect.addFinalizer(() => Effect.promise(() => pOptIn.close()))
          expect(typeof pOptIn.steer).toBe("function")
        }),
      ),
  )

  it.live(
    "wakes steer controller on P1 end_turn/refusal/rejection without manual permission denial and gives unsent U2 an explicit disposition",
    () =>
      Effect.gen(function* () {
        // Subcase A: P1 resolves end_turn while post-promotion permission fence is up -> no hang, U2 runs on next turn.
        const aP1 = yield* Deferred.make<FakePromptCall>()
        const aNext = yield* Deferred.make<FakePromptCall>()
        const aFenceRaised = yield* Deferred.make<void>()
        let aPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const inbox = yield* SessionInbox.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Post-promote end_turn wake",
                model: acpModel,
              })
              const unlisten = yield* inLocation(
                session,
                Effect.gen(function* () {
                  const bus = yield* Bus.Service
                  let delivered = 0
                  return yield* bus.listen((event) => {
                    if (event.type !== SessionEvent.InboxDelivered.type) return Effect.void
                    const data = event.data as { readonly sessionID?: string }
                    if (data.sessionID !== session.id) return Effect.void
                    delivered += 1
                    if (delivered === 2) {
                      aPeer!.setPermissionPending(true)
                      return Deferred.succeed(aFenceRaised, undefined).pipe(Effect.asVoid)
                    }
                    return Effect.void
                  })
                }),
              )
              yield* Effect.addFinalizer(() => unlisten)

              yield* sessions.prompt({ sessionID: session.id, text: "WakeA P1" })
              const p1 = yield* Deferred.await(aP1)
              yield* sessions.prompt({ sessionID: session.id, text: "WakeA U2", delivery: "steer" })
              yield* Deferred.await(aFenceRaised)
              // Do NOT clear permission fence — P1 settles end_turn, waking runSteer immediately!
              p1.resolve({ stopReason: "end_turn" })
              const pNext = yield* Deferred.await(aNext)
              expect(pNext.kind).toBe("prompt")
              expect(pNext.text).toContain("WakeA U2")
              pNext.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)
              expect(yield* inbox.list(session.id)).toEqual([])
            }),
          {
            onConnect: (peer) => {
              if (!aPeer) aPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("WakeA U2")) Effect.runSync(Deferred.succeed(aNext, call))
              else if (call.text.includes("WakeA P1")) Effect.runSync(Deferred.succeed(aP1, call))
            },
          },
        )

        // Subcase B: P1 refuses with an unsettled tool AND post-promotion permission fence up -> content-filter + explicit unsent U2 error.
        const bP1 = yield* Deferred.make<FakePromptCall>()
        const bFenceRaised = yield* Deferred.make<void>()
        let bPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Post-promote refusal with tool",
                model: acpModel,
              })
              const unlisten = yield* inLocation(
                session,
                Effect.gen(function* () {
                  const bus = yield* Bus.Service
                  let delivered = 0
                  return yield* bus.listen((event) => {
                    if (event.type !== SessionEvent.InboxDelivered.type) return Effect.void
                    const data = event.data as { readonly sessionID?: string }
                    if (data.sessionID !== session.id) return Effect.void
                    delivered += 1
                    if (delivered === 2) {
                      bPeer!.setPermissionPending(true)
                      return Deferred.succeed(bFenceRaised, undefined).pipe(Effect.asVoid)
                    }
                    return Effect.void
                  })
                }),
              )
              yield* Effect.addFinalizer(() => unlisten)

              yield* sessions.prompt({ sessionID: session.id, text: "WakeB P1" })
              const p1 = yield* Deferred.await(bP1)
              bPeer!.client.sessionUpdate({
                sessionId: bPeer!.sessionId,
                update: {
                  sessionUpdate: "tool_call",
                  toolCallId: "unsettled_refusal_tool",
                  title: "sleep 10",
                  kind: "execute",
                  status: "in_progress",
                  rawInput: { command: "sleep 10" },
                },
              })
              yield* sessions.prompt({ sessionID: session.id, text: "WakeB U2", delivery: "steer" })
              yield* Deferred.await(bFenceRaised)
              p1.resolve({ stopReason: "refusal" })
              yield* sessions.wait(session.id).pipe(Effect.ignore)

              expect(bPeer!.calls).toHaveLength(1)
              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              expect(msgs.map((m) => m.type)).toEqual(["user", "assistant", "user", "assistant"])
              const a1 = msgs[1]!
              const a2 = msgs[3]!
              expect(a1.type === "assistant" && a1.finish).toBe("content-filter")
              expect(a2.type === "assistant" && a2.error?.message).toContain("Mid-turn steer was not sent")
            }),
          {
            onConnect: (peer) => {
              if (!bPeer) bPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("WakeB P1")) Effect.runSync(Deferred.succeed(bP1, call))
            },
          },
        )

        // Subcase C: P1 rejects while post-promotion permission fence is up -> settles without hang, explicit unsent U2 error.
        const cP1 = yield* Deferred.make<FakePromptCall>()
        const cFenceRaised = yield* Deferred.make<void>()
        let cPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Post-promote reject wake",
                model: acpModel,
              })
              const unlisten = yield* inLocation(
                session,
                Effect.gen(function* () {
                  const bus = yield* Bus.Service
                  let delivered = 0
                  return yield* bus.listen((event) => {
                    if (event.type !== SessionEvent.InboxDelivered.type) return Effect.void
                    const data = event.data as { readonly sessionID?: string }
                    if (data.sessionID !== session.id) return Effect.void
                    delivered += 1
                    if (delivered === 2) {
                      cPeer!.setPermissionPending(true)
                      return Deferred.succeed(cFenceRaised, undefined).pipe(Effect.asVoid)
                    }
                    return Effect.void
                  })
                }),
              )
              yield* Effect.addFinalizer(() => unlisten)

              yield* sessions.prompt({ sessionID: session.id, text: "WakeC P1" })
              const p1 = yield* Deferred.await(cP1)
              yield* sessions.prompt({ sessionID: session.id, text: "WakeC U2", delivery: "steer" })
              yield* Deferred.await(cFenceRaised)
              p1.reject(new Error("RPC boom"))
              yield* sessions.wait(session.id).pipe(Effect.ignore)

              expect(cPeer!.calls).toHaveLength(1)
              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              expect(msgs.map((m) => m.type)).toEqual(["user", "assistant", "user", "assistant"])
              expect(msgs[1]!.type === "assistant" && msgs[1]!.error?.message).toContain("RPC boom")
              expect(msgs[3]!.type === "assistant" && msgs[3]!.error?.message).toContain("Mid-turn steer was not sent")
            }),
          {
            onConnect: (peer) => {
              if (!cPeer) cPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("WakeC P1")) Effect.runSync(Deferred.succeed(cP1, call))
            },
          },
        )
      }),
  )

  it.live(
    "declines ambiguous mid-turn file reverts for overlapping A1 tools and unattributed steers while allowing U1 and files:false reverts",
    () =>
      Effect.gen(function* () {
        // Subcase A: A1 tool starts before U2 and writes fileA after U2, then A2 writes fileB.
        const oP1 = yield* Deferred.make<FakePromptCall>()
        const oP2 = yield* Deferred.make<FakePromptCall>()
        let oPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const fileA = path.join(dir, "overlap-a.txt")
              const fileB = path.join(dir, "overlap-b.txt")
              yield* Effect.promise(() => fs.writeFile(fileA, "orig-a"))
              yield* Effect.promise(() => fs.writeFile(fileB, "orig-b"))

              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Overlap revert",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Overlap P1" })
              const p1 = yield* Deferred.await(oP1)
              const peer = oPeer!
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "tool_call",
                  toolCallId: "overlap_tool_1",
                  title: "edit a",
                  kind: "execute",
                  status: "in_progress",
                  rawInput: { command: "edit a" },
                },
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Overlap U2", delivery: "steer" })
              const p2 = yield* Deferred.await(oP2)
              p1.resolve({ stopReason: "end_turn" })
              // A1's overlapping tool writes fileA AFTER U2 was written!
              yield* Effect.promise(() => fs.writeFile(fileA, "a1-after-u2"))
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "tool_call_update",
                  toolCallId: "overlap_tool_1",
                  status: "completed",
                  rawOutput: { stdout: "done" },
                },
              })
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-3",
                  content: { type: "text", text: "A2 edit" },
                } as never,
              })
              yield* Effect.promise(() => fs.writeFile(fileB, "a2-edit"))
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              const u1 = msgs[0]!
              const u2 = msgs[2]!

              // Reverting files at U2 MUST be explicitly declined instead of erasing A1's edit!
              const failed = yield* sessions.revert
                .stage({ sessionID: session.id, messageID: u2.id, files: true })
                .pipe(Effect.flip)
              expect(failed._tag).toBe("Snapshot.Error")
              expect(yield* Effect.promise(() => fs.readFile(fileA, "utf8"))).toBe("a1-after-u2")
              expect(yield* Effect.promise(() => fs.readFile(fileB, "utf8"))).toBe("a2-edit")

              // Transcript-only revert (files: false) at U2 is allowed, and U1 file revert restores both!
              yield* sessions.revert.stage({ sessionID: session.id, messageID: u2.id, files: false })
              yield* sessions.revert.clear(session.id)
              yield* sessions.wait(session.id)
              yield* sessions.revert.stage({ sessionID: session.id, messageID: u1.id, files: true })
              expect(yield* Effect.promise(() => fs.readFile(fileA, "utf8"))).toBe("orig-a")
              expect(yield* Effect.promise(() => fs.readFile(fileB, "utf8"))).toBe("orig-b")
            }),
          {
            git: true,
            onConnect: (peer) => {
              oPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("Overlap U2")) Effect.runSync(Deferred.succeed(oP2, call))
              else if (call.text.includes("Overlap P1")) Effect.runSync(Deferred.succeed(oP1, call))
            },
          },
        )

        // Subcase B: Untagged P2 edits a file with no A2 -> U2 file revert is declined, U1 file revert restores it.
        const uP1 = yield* Deferred.make<FakePromptCall>()
        const uP2 = yield* Deferred.make<FakePromptCall>()
        let uPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const fileB = path.join(dir, "untagged-b.txt")
              yield* Effect.promise(() => fs.writeFile(fileB, "orig-b"))

              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Untagged revert",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Untagged P1" })
              const p1 = yield* Deferred.await(uP1)
              const peer = uPeer!
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "A1" } },
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Untagged U2", delivery: "steer" })
              const p2 = yield* Deferred.await(uP2)
              p1.resolve({ stopReason: "end_turn" })
              yield* Effect.promise(() => fs.writeFile(fileB, "p2-untagged-edit"))
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              const u1 = msgs[0]!
              const u2 = msgs[2]!

              const failed = yield* sessions.revert
                .stage({ sessionID: session.id, messageID: u2.id, files: true })
                .pipe(Effect.flip)
              expect(failed._tag).toBe("Snapshot.Error")
              yield* sessions.revert.stage({ sessionID: session.id, messageID: u1.id, files: true })
              expect(yield* Effect.promise(() => fs.readFile(fileB, "utf8"))).toBe("orig-b")
            }),
          {
            git: true,
            onConnect: (peer) => {
              uPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("Untagged U2")) Effect.runSync(Deferred.succeed(uP2, call))
              else if (call.text.includes("Untagged P1")) Effect.runSync(Deferred.succeed(uP1, call))
            },
          },
        )
      }),
  )

  it.live(
    "revalidates policy after a post-promotion permission fence and hands unsent U2 to the next turn instead of sending to the stale peer",
    () =>
      Effect.gen(function* () {
        const p1Started = yield* Deferred.make<FakePromptCall>()
        const turn2Received = yield* Deferred.make<FakePromptCall>()
        const fenceRaised = yield* Deferred.make<void>()
        let peerRef: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Post-promote policy revalidation",
                model: acpModel,
              })
              const unlisten = yield* inLocation(
                session,
                Effect.gen(function* () {
                  const bus = yield* Bus.Service
                  let delivered = 0
                  return yield* bus.listen((event) => {
                    if (event.type !== SessionEvent.InboxDelivered.type) return Effect.void
                    const data = event.data as { readonly sessionID?: string }
                    if (data.sessionID !== session.id) return Effect.void
                    delivered += 1
                    if (delivered === 2) {
                      peerRef!.setPermissionPending(true)
                      return Deferred.succeed(fenceRaised, undefined).pipe(Effect.asVoid)
                    }
                    return Effect.void
                  })
                }),
              )
              yield* Effect.addFinalizer(() => unlisten)

              yield* sessions.prompt({ sessionID: session.id, text: "Reval P1" })
              const p1 = yield* Deferred.await(p1Started)
              yield* sessions.prompt({ sessionID: session.id, text: "Reval U2", delivery: "steer" })
              yield* Deferred.await(fenceRaised)

              // Change permission policy while promoted U2 waits on the fence, then release the fence.
              yield* sessions.setPermissions({
                sessionID: session.id,
                permissions: [{ action: "edit", resource: "*", effect: "deny" }],
              })
              peerRef!.setPermissionPending(false)
              yield* waitTick(60)
              // Must NOT steer to the old peer!
              expect(peerRef!.calls).toHaveLength(1)

              // When P1 finishes, U2 runs cleanly at the turn boundary as a normal prompt.
              p1.resolve({ stopReason: "end_turn" })
              const p2 = yield* Deferred.await(turn2Received)
              expect(p2.kind).toBe("prompt")
              expect(p2.text).toContain("Reval U2")
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)
            }),
          {
            onConnect: (peer) => {
              if (!peerRef) peerRef = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("Reval U2")) Effect.runSync(Deferred.succeed(turn2Received, call))
              else if (call.text.includes("Reval P1")) Effect.runSync(Deferred.succeed(p1Started, call))
            },
          },
        )
      }),
  )

  it.live(
    "pins observed messageIds across completed tools and withholds cursor when P3 write is held across A2 rollover",
    () =>
      Effect.gen(function* () {
        // Subcase A: same messageId before and after a completed tool stays on A1; new messageId rolls over to A2.
        const sP1 = yield* Deferred.make<FakePromptCall>()
        const sP2 = yield* Deferred.make<FakePromptCall>()
        let sPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Pin messageId across tool",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Pin P1" })
              const p1 = yield* Deferred.await(sP1)
              const peer = sPeer!
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "Before tool. " },
                } as never,
              })
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "tool_call",
                  toolCallId: "pin_tool",
                  title: "ls",
                  kind: "execute",
                  status: "in_progress",
                  rawInput: { command: "ls" },
                },
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Pin U2", delivery: "steer" })
              const p2 = yield* Deferred.await(sP2)
              p1.resolve({ stopReason: "end_turn" })
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "tool_call_update",
                  toolCallId: "pin_tool",
                  status: "completed",
                  rawOutput: { stdout: "ok" },
                },
              })
              // Same messageId "step-1" after tool completes MUST stay on A1!
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "After tool same id." },
                } as never,
              })
              // New messageId "step-3" rolls over to A2.
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-3",
                  content: { type: "text", text: "Steered reply" },
                } as never,
              })
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              expect(msgs.map((m) => m.type)).toEqual(["user", "assistant", "user", "assistant"])
              expect(textOf(msgs[1]!)).toBe("Before tool. After tool same id.")
              expect(textOf(msgs[3]!)).toBe("Steered reply")
            }),
          {
            onConnect: (peer) => {
              sPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("Pin U2")) Effect.runSync(Deferred.succeed(sP2, call))
              else if (call.text.includes("Pin P1")) Effect.runSync(Deferred.succeed(sP1, call))
            },
          },
        )

        // Subcase B: P3 write held while P2 rolls over A1 -> A2 -> out-of-order DB [U2, U3, A2, A3] withholds cursor.
        const oP1 = yield* Deferred.make<FakePromptCall>()
        const oP2 = yield* Deferred.make<FakePromptCall>()
        const oP3 = yield* Deferred.make<FakePromptCall>()
        let oPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const kv = yield* KV.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Held P3 order cursor",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Order P1" })
              const p1 = yield* Deferred.await(oP1)
              const peer = oPeer!
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "A1" },
                } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Order U2", delivery: "steer" })
              const p2 = yield* Deferred.await(oP2)
              p1.resolve({ stopReason: "end_turn" })

              // Promote U3 but hold P3's write while P2 rolls over A1 -> A2 — NO pause before p3.notifyWritten()!
              yield* sessions.prompt({ sessionID: session.id, text: "Order U3", delivery: "steer" })
              const p3 = yield* Deferred.await(oP3)
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-3",
                  content: { type: "text", text: "A2 before P3 wrote" },
                } as never,
              })
              p3.notifyWritten()
              p2.resolve({ stopReason: "end_turn" })
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-5",
                  content: { type: "text", text: "A3" },
                } as never,
              })
              p3.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const saved = Schema.decodeUnknownOption(Mapping)(yield* kv.get(mappingKey(session.id, providerID)))
              expect(saved._tag === "Some" ? saved.value.cursor : "").toBe("")
            }),
          {
            onConnect: (peer) => {
              oPeer = peer
            },
            onCall: (_peer, call) => {
              if (call.text.includes("Order U3")) {
                Effect.runSync(Deferred.succeed(oP3, call))
                return
              }
              call.notifyWritten()
              if (call.text.includes("Order U2")) Effect.runSync(Deferred.succeed(oP2, call))
              else if (call.text.includes("Order P1")) Effect.runSync(Deferred.succeed(oP1, call))
            },
          },
        )
      }),
  )

  it.live(
    "does not book A2 occupancy 140 as extra input and records late P1 RPC usage separately instead of piling onto A2",
    () =>
      Effect.gen(function* () {
        // Subcase A: P1 reports 100/20, P2 reports only occupancy 140 -> A2 books 0/0, occupancy 140 kept for compaction.
        const aP1 = yield* Deferred.make<FakePromptCall>()
        const aP2 = yield* Deferred.make<FakePromptCall>()
        let aPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Occupancy 140 not double-booked",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Occ140 P1" })
              const p1 = yield* Deferred.await(aP1)
              const peer = aPeer!
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "A1" },
                } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Occ140 U2", delivery: "steer" })
              const p2 = yield* Deferred.await(aP2)
              p1.resolve({
                stopReason: "end_turn",
                usage: { totalTokens: 120, inputTokens: 100, outputTokens: 20 },
              })
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-3",
                  content: { type: "text", text: "A2" },
                } as never,
              })
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: { sessionUpdate: "usage_update", used: 140, size: 100_000 } as never,
              })
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              const a1 = msgs[1]!
              const a2 = msgs[3]!
              expect(a1.type === "assistant" ? a1.tokens?.input : -1).toBe(100)
              expect(a1.type === "assistant" ? a1.tokens?.output : -1).toBe(20)
              expect(a2.type === "assistant" ? a2.tokens?.input : -1).toBe(0)
              expect(a2.type === "assistant" ? a2.tokens?.output : -1).toBe(0)
              expect(shouldAutoCompactAcp(msgs, providerID, () => 130, 100_000)).toBe(true)
            }),
          {
            onConnect: (peer) => {
              aPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("Occ140 U2")) Effect.runSync(Deferred.succeed(aP2, call))
              else if (call.text.includes("Occ140 P1")) Effect.runSync(Deferred.succeed(aP1, call))
            },
          },
        )

        // Subcase B: Late P1 RPC usage arriving AFTER A1 rolled over is NOT piled onto A2.
        const bP1 = yield* Deferred.make<FakePromptCall>()
        const bP2 = yield* Deferred.make<FakePromptCall>()
        let bPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Late P1 usage not on A2",
                model: acpModel,
              })
              const recordedEvents: Array<{ input: number; output: number }> = []
              const unlisten = yield* inLocation(
                session,
                Effect.gen(function* () {
                  const bus = yield* Bus.Service
                  return yield* bus.listen((event) => {
                    if (event.type !== SessionEvent.UsageRecorded.type) return Effect.void
                    const data = event.data as {
                      readonly sessionID?: string
                      readonly tokens?: { readonly input: number; readonly output: number }
                    }
                    if (data.sessionID === session.id && data.tokens) {
                      recordedEvents.push({ input: data.tokens.input, output: data.tokens.output })
                    }
                    return Effect.void
                  })
                }),
              )
              yield* Effect.addFinalizer(() => unlisten)

              yield* sessions.prompt({ sessionID: session.id, text: "LateUsage P1" })
              const p1 = yield* Deferred.await(bP1)
              const peer = bPeer!
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "A1" },
                } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "LateUsage U2", delivery: "steer" })
              const p2 = yield* Deferred.await(bP2)
              // Roll over to A2 BEFORE P1 resolves!
              peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-3",
                  content: { type: "text", text: "A2" },
                } as never,
              })
              yield* waitTick(50)
              // Now P1 resolves LATE with 100/20, and P2 resolves with 50/15.
              p1.resolve({
                stopReason: "end_turn",
                usage: { totalTokens: 120, inputTokens: 100, outputTokens: 20 },
              })
              yield* waitTick(30)
              p2.resolve({
                stopReason: "end_turn",
                usage: { totalTokens: 65, inputTokens: 50, outputTokens: 15 },
              })
              yield* sessions.wait(session.id)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              const a1 = msgs[1]!
              const a2 = msgs[3]!
              expect(a1.type === "assistant" ? a1.tokens?.input : -1).toBe(100)
              expect(a1.type === "assistant" ? a1.tokens?.output : -1).toBe(20)
              expect(a2.type === "assistant" ? a2.tokens?.input : -1).toBe(50)
              expect(a2.type === "assistant" ? a2.tokens?.output : -1).toBe(15)
              const settled = yield* sessions.get(session.id)
              expect(settled.tokens.input).toBe(150)
              expect(settled.tokens.output).toBe(35)
              expect(recordedEvents).toEqual([])
            }),
          {
            onConnect: (peer) => {
              bPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("LateUsage U2")) Effect.runSync(Deferred.succeed(bP2, call))
              else if (call.text.includes("LateUsage P1")) Effect.runSync(Deferred.succeed(bP1, call))
            },
          },
        )
      }),
  )

  it.live(
    "carries definitely-unsent U2 across Move, manual compaction, and auto-compaction triggered by occupancy advancing at InboxDelivered",
    () =>
      Effect.gen(function* () {
        // Subcase A: occupancy advances to 95k/100k right at InboxDelivered (NO permission pending!) ->
        // old peer receives NOTHING, auto-compaction runs at boundary, then U2 runs ONCE as current request.
        const oP1 = yield* Deferred.make<FakePromptCall>()
        const oCompact = yield* Deferred.make<FakePromptCall>()
        const oU2Turn = yield* Deferred.make<FakePromptCall>()
        let oPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Occupancy spike at InboxDelivered",
                model: acpModel,
              })
              const unlisten = yield* inLocation(
                session,
                Effect.gen(function* () {
                  const bus = yield* Bus.Service
                  let delivered = 0
                  return yield* bus.listen((event) => {
                    if (event.type !== SessionEvent.InboxDelivered.type) return Effect.void
                    const data = event.data as { readonly sessionID?: string }
                    if (data.sessionID !== session.id) return Effect.void
                    delivered += 1
                    if (delivered === 2) {
                      oPeer!.client.sessionUpdate({
                        sessionId: oPeer!.sessionId,
                        update: { sessionUpdate: "usage_update", used: 95_000, size: 100_000 } as never,
                      })
                    }
                    return Effect.void
                  })
                }),
              )
              yield* Effect.addFinalizer(() => unlisten)

              yield* sessions.prompt({ sessionID: session.id, text: "OccSpike P1" })
              const p1 = yield* Deferred.await(oP1)
              oPeer!.client.sessionUpdate({
                sessionId: oPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "A1 output" },
                } as never,
              })
              yield* waitTick(30)
              yield* sessions.prompt({ sessionID: session.id, text: "OccSpike U2", delivery: "steer" })
              yield* waitTick(80)
              // Old peer must NOT receive U2 as a mid-turn steer!
              expect(oPeer!.calls).toHaveLength(1)

              p1.resolve({ stopReason: "end_turn" })
              const compactCall = yield* Deferred.await(oCompact)
              expect(compactCall.text).not.toContain("OccSpike U2")
              compactCall.resolve({ stopReason: "end_turn" })
              const u2Call = yield* Deferred.await(oU2Turn)
              expect(u2Call.kind).toBe("prompt")
              expect(u2Call.text).toContain("OccSpike U2")
              u2Call.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)
            }),
          {
            onConnect: (peer) => {
              if (!oPeer) oPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("OccSpike U2")) Effect.runSync(Deferred.succeed(oU2Turn, call))
              else if (call.text.includes("OccSpike P1")) Effect.runSync(Deferred.succeed(oP1, call))
              else {
                _peer.client.sessionUpdate({
                  sessionId: _peer.sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    messageId: "compact-1",
                    content: { type: "text", text: "Summary of P1" },
                  } as never,
                })
                Effect.runSync(Deferred.succeed(oCompact, call))
              }
            },
          },
        )

        // Subcase B: definitely-unsent U2 survives manual compaction and runs ONCE as current request afterward.
        const mP1 = yield* Deferred.make<FakePromptCall>()
        const mCompact = yield* Deferred.make<FakePromptCall>()
        const mU2 = yield* Deferred.make<FakePromptCall>()
        const mFence = yield* Deferred.make<void>()
        let mPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Unsent U2 across manual compaction",
                model: acpModel,
              })
              const unlisten = yield* inLocation(
                session,
                Effect.gen(function* () {
                  const bus = yield* Bus.Service
                  let delivered = 0
                  return yield* bus.listen((event) => {
                    if (event.type !== SessionEvent.InboxDelivered.type) return Effect.void
                    const data = event.data as { readonly sessionID?: string }
                    if (data.sessionID !== session.id) return Effect.void
                    delivered += 1
                    if (delivered === 2) {
                      mPeer!.setPermissionPending(true)
                      return Deferred.succeed(mFence, undefined).pipe(Effect.asVoid)
                    }
                    return Effect.void
                  })
                }),
              )
              yield* Effect.addFinalizer(() => unlisten)

              yield* sessions.prompt({ sessionID: session.id, text: "ManComp P1" })
              const p1 = yield* Deferred.await(mP1)
              mPeer!.client.sessionUpdate({
                sessionId: mPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "A1 text" },
                } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "ManComp U2", delivery: "steer" })
              yield* Deferred.await(mFence)
              yield* sessions.compact({ sessionID: session.id, delivery: "steer" })
              p1.resolve({ stopReason: "end_turn" })

              const compCall = yield* Deferred.await(mCompact)
              expect(compCall.text).not.toContain("ManComp U2")
              compCall.resolve({ stopReason: "end_turn" })
              const u2Call = yield* Deferred.await(mU2)
              expect(u2Call.kind).toBe("prompt")
              expect(u2Call.text).toContain("ManComp U2")
              u2Call.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)
            }),
          {
            onConnect: (peer) => {
              if (!mPeer) mPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("ManComp U2")) Effect.runSync(Deferred.succeed(mU2, call))
              else if (call.text.includes("ManComp P1")) Effect.runSync(Deferred.succeed(mP1, call))
              else {
                _peer.client.sessionUpdate({
                  sessionId: _peer.sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    messageId: "mc-1",
                    content: { type: "text", text: "Manual summary" },
                  } as never,
                })
                Effect.runSync(Deferred.succeed(mCompact, call))
              }
            },
          },
        )

        // Subcase C: definitely-unsent U2 survives Move to another directory and runs ONCE in the destination.
        const mvP1 = yield* Deferred.make<FakePromptCall>()
        const mvU2 = yield* Deferred.make<FakePromptCall>()
        const mvFence = yield* Deferred.make<void>()
        let mvPeer: FakePeerRecord | undefined
        const destDir = (yield* tmpdirScoped()).path
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              // Seed the fake ACP provider in the destination location too so Move can dispatch ACP there.
              const destSeed = yield* sessions.create({
                location: { directory: AbsolutePath.make(destDir) },
                title: "Dest seed",
              })
              yield* inLocation(
                destSeed,
                Effect.gen(function* () {
                  const providers = yield* Provider.Service
                  yield* providers.transform((editor) => {
                    editor.add({
                      info: {
                        id: providerID,
                        name: "Fake Steer ACP",
                        activation: "enabled",
                        package: "",
                      },
                      models: [
                        { ...Model.Info.default(providerID, modelID), limit: { context: 100_000, output: 8_000 } },
                        { ...Model.Info.default(providerID, altModelID), limit: { context: 100_000, output: 8_000 } },
                      ],
                    })
                  })
                }),
              )
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Unsent U2 across Move",
                model: acpModel,
              })
              const unlisten = yield* inLocation(
                session,
                Effect.gen(function* () {
                  const bus = yield* Bus.Service
                  let delivered = 0
                  return yield* bus.listen((event) => {
                    if (event.type !== SessionEvent.InboxDelivered.type) return Effect.void
                    const data = event.data as { readonly sessionID?: string }
                    if (data.sessionID !== session.id) return Effect.void
                    delivered += 1
                    if (delivered === 2) {
                      mvPeer!.setPermissionPending(true)
                      return Deferred.succeed(mvFence, undefined).pipe(Effect.asVoid)
                    }
                    return Effect.void
                  })
                }),
              )
              yield* Effect.addFinalizer(() => unlisten)

              yield* sessions.prompt({ sessionID: session.id, text: "MoveTest P1" })
              const p1 = yield* Deferred.await(mvP1)
              yield* sessions.prompt({ sessionID: session.id, text: "MoveTest U2", delivery: "steer" })
              yield* Deferred.await(mvFence)
              yield* sessions.move({
                sessionID: session.id,
                directory: AbsolutePath.make(destDir),
                delivery: "steer",
              })
              p1.resolve({ stopReason: "end_turn" })

              const u2Call = yield* Deferred.await(mvU2)
              expect(u2Call.kind).toBe("prompt")
              expect(u2Call.text).toContain("MoveTest U2")
              u2Call.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)
            }),
          {
            onConnect: (peer) => {
              if (!mvPeer) mvPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("MoveTest U2")) Effect.runSync(Deferred.succeed(mvU2, call))
              else if (call.text.includes("MoveTest P1")) Effect.runSync(Deferred.succeed(mvP1, call))
            },
          },
        )
      }),
  )

  it.live(
    "ignores stale empty/queue-only preflight snapshots and preserves file-revert ambiguity on RPC rejection and session forks",
    () =>
      Effect.gen(function* () {
        // Subcase A: queue-only preflight before A1 edits a.txt must NOT poison U2's snapshot boundary.
        const qP1 = yield* Deferred.make<FakePromptCall>()
        const qP2 = yield* Deferred.make<FakePromptCall>()
        const qP3 = yield* Deferred.make<FakePromptCall>()
        let qPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const fileA = path.join(dir, "preflight-a.txt")
              const fileB = path.join(dir, "preflight-b.txt")
              yield* Effect.promise(() => fs.writeFile(fileA, "base-a"))
              yield* Effect.promise(() => fs.writeFile(fileB, "base-b"))

              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "No stale preflight snapshot",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Preflight P1" })
              const p1 = yield* Deferred.await(qP1)
              // Trigger a queue-only preflight BEFORE A1 edits fileA!
              yield* sessions.prompt({ sessionID: session.id, text: "Queued later", delivery: "queue" })
              yield* waitTick(60)
              // Now A1 edits fileA (no unsettled tools).
              yield* Effect.promise(() => fs.writeFile(fileA, "a1-after-preflight"))
              qPeer!.client.sessionUpdate({
                sessionId: qPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "A1 done" },
                } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Preflight U2", delivery: "steer" })
              const p2 = yield* Deferred.await(qP2)
              p1.resolve({ stopReason: "end_turn" })
              qPeer!.client.sessionUpdate({
                sessionId: qPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-3",
                  content: { type: "text", text: "A2 edit" },
                } as never,
              })
              yield* Effect.promise(() => fs.writeFile(fileB, "a2-edit"))
              p2.resolve({ stopReason: "end_turn" })
              const p3 = yield* Deferred.await(qP3)
              p3.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              const u2 = msgs[2]!
              yield* sessions.revert.stage({ sessionID: session.id, messageID: u2.id, files: true })
              expect(yield* Effect.promise(() => fs.readFile(fileA, "utf8"))).toBe("a1-after-preflight")
              expect(yield* Effect.promise(() => fs.readFile(fileB, "utf8"))).toBe("base-b")
              yield* sessions.revert.clear(session.id)
              yield* sessions.wait(session.id)
              expect(yield* Effect.promise(() => fs.readFile(fileA, "utf8"))).toBe("a1-after-preflight")
              expect(yield* Effect.promise(() => fs.readFile(fileB, "utf8"))).toBe("a2-edit")
            }),
          {
            git: true,
            onConnect: (peer) => {
              qPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("Queued later")) Effect.runSync(Deferred.succeed(qP3, call))
              else if (call.text.includes("Preflight U2")) Effect.runSync(Deferred.succeed(qP2, call))
              else if (call.text.includes("Preflight P1")) Effect.runSync(Deferred.succeed(qP1, call))
            },
          },
        )

        // Subcase B: RPC rejection and session fork preserve file-revert ambiguity guard!
        const fP1 = yield* Deferred.make<FakePromptCall>()
        const fP2 = yield* Deferred.make<FakePromptCall>()
        let fPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const fileB = path.join(dir, "fork-b.txt")
              yield* Effect.promise(() => fs.writeFile(fileB, "base-b"))

              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Reject and fork revert",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "ForkRej P1" })
              const p1 = yield* Deferred.await(fP1)
              fPeer!.client.sessionUpdate({
                sessionId: fPeer!.sessionId,
                update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "A1" } },
              })
              yield* sessions.prompt({ sessionID: session.id, text: "ForkRej U2", delivery: "steer" })
              const p2 = yield* Deferred.await(fP2)
              p1.resolve({ stopReason: "end_turn" })
              yield* Effect.promise(() => fs.writeFile(fileB, "p2-edited-then-failed"))
              p2.reject(new Error("Peer crashed after editing"))
              yield* sessions.wait(session.id).pipe(Effect.ignore)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              const u2 = msgs[2]!
              // Parent revert at U2 must be declined even after RPC rejection!
              const parentErr = yield* sessions.revert
                .stage({ sessionID: session.id, messageID: u2.id, files: true })
                .pipe(Effect.flip)
              expect(parentErr._tag).toBe("Snapshot.Error")
              expect(yield* Effect.promise(() => fs.readFile(fileB, "utf8"))).toBe("p2-edited-then-failed")

              // Fork the session: the fork gets new message IDs, and reverting U2 in the fork MUST ALSO decline!
              const forked = yield* sessions.fork({ sessionID: session.id })
              const forkedMsgs = (yield* store.context(forked.id, "local")).filter((m) => m.type !== "idle")
              const forkedU1 = forkedMsgs[0]!
              const forkedU2 = forkedMsgs[2]!
              const forkErr = yield* sessions.revert
                .stage({ sessionID: forked.id, messageID: forkedU2.id, files: true })
                .pipe(Effect.flip)
              expect(forkErr._tag).toBe("Snapshot.Error")
              expect(yield* Effect.promise(() => fs.readFile(fileB, "utf8"))).toBe("p2-edited-then-failed")

              // Full U1 revert in the fork restores fileB cleanly!
              yield* sessions.revert.stage({ sessionID: forked.id, messageID: forkedU1.id, files: true })
              expect(yield* Effect.promise(() => fs.readFile(fileB, "utf8"))).toBe("base-b")
            }),
          {
            git: true,
            onConnect: (peer) => {
              fPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("ForkRej U2")) Effect.runSync(Deferred.succeed(fP2, call))
              else if (call.text.includes("ForkRej P1")) Effect.runSync(Deferred.succeed(fP1, call))
            },
          },
        )
      }),
  )

  it.live(
    "rejects late A1 messageId chunks after rollover, preserves superseded P1 refusal on quiet P2, and accounts late P1 usage exactly once across occupancy and Step.Ended",
    () =>
      Effect.gen(function* () {
        // Subcase A: late chunk with A1's messageId after A1 closed is NOT appended to A2 and withholds cursor.
        const lP1 = yield* Deferred.make<FakePromptCall>()
        const lP2 = yield* Deferred.make<FakePromptCall>()
        let lPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const kv = yield* KV.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Late A1 messageId after rollover",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "LateId P1" })
              const p1 = yield* Deferred.await(lP1)
              lPeer!.client.sessionUpdate({
                sessionId: lPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "A1" },
                } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "LateId U2", delivery: "steer" })
              const p2 = yield* Deferred.await(lP2)
              p1.resolve({ stopReason: "end_turn" })
              lPeer!.client.sessionUpdate({
                sessionId: lPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-3",
                  content: { type: "text", text: "A2-only" },
                } as never,
              })
              yield* waitTick(40)
              // Late chunk bearing A1's closed messageId "step-1" arrives AFTER rollover!
              lPeer!.client.sessionUpdate({
                sessionId: lPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "STALE-A1-LEAK" },
                } as never,
              })
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              expect(textOf(msgs[1]!)).toBe("A1STALE-A1-LEAK")
              expect(textOf(msgs[3]!)).toBe("A2-only")
              const saved = Schema.decodeUnknownOption(Mapping)(yield* kv.get(mappingKey(session.id, providerID)))
              expect(saved._tag === "Some" ? saved.value.cursor : "").toBe("")
            }),
          {
            onConnect: (peer) => {
              lPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("LateId U2")) Effect.runSync(Deferred.succeed(lP2, call))
              else if (call.text.includes("LateId P1")) Effect.runSync(Deferred.succeed(lP1, call))
            },
          },
        )

        // Subcase B: quiet P2 must NOT mask a superseded P1 refusal.
        const qP1 = yield* Deferred.make<FakePromptCall>()
        const qP2 = yield* Deferred.make<FakePromptCall>()
        let qPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Quiet P2 preserves P1 refusal",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "QuietRef P1" })
              const p1 = yield* Deferred.await(qP1)
              qPeer!.client.sessionUpdate({
                sessionId: qPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "Partial" },
                } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "QuietRef U2", delivery: "steer" })
              const p2 = yield* Deferred.await(qP2)
              p1.resolve({ stopReason: "refusal" })
              yield* waitTick(30)
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id).pipe(Effect.ignore)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              const a1 = msgs[1]!
              expect(a1.type === "assistant" && a1.finish).toBe("content-filter")
            }),
          {
            onConnect: (peer) => {
              qPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("QuietRef U2")) Effect.runSync(Deferred.succeed(qP2, call))
              else if (call.text.includes("QuietRef P1")) Effect.runSync(Deferred.succeed(qP1, call))
            },
          },
        )

        // Subcase C: A1 emits occupancy 120, P1 settles inside A1's Step.Ended listener with 100/20,
        // and P2 resolves with 50/15 -> total session tokens MUST be exactly 150/35 (not 270/35 and not 50/15)!
        const uP1 = yield* Deferred.make<FakePromptCall>()
        const uP2 = yield* Deferred.make<FakePromptCall>()
        let uPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Exact usage when P1 settles during Step.Ended with occupancy 120",
                model: acpModel,
              })
              let p1Handle: FakePromptCall | undefined
              let resolvedDuringStepEnd = false
              const unlisten = yield* inLocation(
                session,
                Effect.gen(function* () {
                  const bus = yield* Bus.Service
                  return yield* bus.listen((event) => {
                    if (event.type !== SessionEvent.Step.Ended.type) return Effect.void
                    const data = event.data as { readonly sessionID?: string }
                    if (data.sessionID !== session.id || resolvedDuringStepEnd || !p1Handle) return Effect.void
                    resolvedDuringStepEnd = true
                    p1Handle.resolve({
                      stopReason: "end_turn",
                      usage: { totalTokens: 120, inputTokens: 100, outputTokens: 20 },
                    })
                    return Effect.void
                  })
                }),
              )
              yield* Effect.addFinalizer(() => unlisten)

              yield* sessions.prompt({ sessionID: session.id, text: "ExactOcc P1" })
              p1Handle = yield* Deferred.await(uP1)
              uPeer!.client.sessionUpdate({
                sessionId: uPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "A1" },
                } as never,
              })
              uPeer!.client.sessionUpdate({
                sessionId: uPeer!.sessionId,
                update: { sessionUpdate: "usage_update", used: 120, size: 100_000 } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "ExactOcc U2", delivery: "steer" })
              const p2 = yield* Deferred.await(uP2)
              // Roll over A1 -> A2 while P1 is STILL pending (P1 resolves inside A1's Step.Ended listener!).
              uPeer!.client.sessionUpdate({
                sessionId: uPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-3",
                  content: { type: "text", text: "A2" },
                } as never,
              })
              yield* waitTick(60)
              p2.resolve({
                stopReason: "end_turn",
                usage: { totalTokens: 65, inputTokens: 50, outputTokens: 15 },
              })
              yield* sessions.wait(session.id)

              const settled = yield* sessions.get(session.id)
              expect(settled.tokens.input).toBe(150)
              expect(settled.tokens.output).toBe(35)
            }),
          {
            onConnect: (peer) => {
              uPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("ExactOcc U2")) Effect.runSync(Deferred.succeed(uP2, call))
              else if (call.text.includes("ExactOcc P1")) Effect.runSync(Deferred.succeed(uP1, call))
            },
          },
        )
      }),
  )

  it.live(
    "preserves compound file-revert ambiguity, attributes late P1 refusal to A1 without poisoning A2, avoids quiet-P2 occupancy double-counting, and recaptures snapshot after permission wait",
    () =>
      Effect.gen(function* () {
        // Subcase A: compound overlapping A1 tool + untagged U3 -> BOTH U2 and U3 file reverts decline!
        const cP1 = yield* Deferred.make<FakePromptCall>()
        const cP2 = yield* Deferred.make<FakePromptCall>()
        const cP3 = yield* Deferred.make<FakePromptCall>()
        let cPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const fileA = path.join(dir, "comp-a.txt")
              const fileB = path.join(dir, "comp-b.txt")
              const fileC = path.join(dir, "comp-c.txt")
              yield* Effect.promise(() => fs.writeFile(fileA, "base-a"))
              yield* Effect.promise(() => fs.writeFile(fileB, "base-b"))
              yield* Effect.promise(() => fs.writeFile(fileC, "base-c"))

              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Compound revert ambiguity",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Comp P1" })
              const p1 = yield* Deferred.await(cP1)
              cPeer!.client.sessionUpdate({
                sessionId: cPeer!.sessionId,
                update: {
                  sessionUpdate: "tool_call",
                  toolCallId: "comp_tool",
                  title: "edit a",
                  kind: "execute",
                  status: "in_progress",
                  rawInput: { command: "edit a" },
                },
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Comp U2", delivery: "steer" })
              const p2 = yield* Deferred.await(cP2)
              p1.resolve({ stopReason: "end_turn" })
              yield* Effect.promise(() => fs.writeFile(fileA, "a1-edit"))
              cPeer!.client.sessionUpdate({
                sessionId: cPeer!.sessionId,
                update: {
                  sessionUpdate: "tool_call_update",
                  toolCallId: "comp_tool",
                  status: "completed",
                  rawOutput: { stdout: "ok" },
                },
              })
              cPeer!.client.sessionUpdate({
                sessionId: cPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-3",
                  content: { type: "text", text: "A2" },
                } as never,
              })
              // Wait deterministically for A2's rollover Step.Started before sending Comp U3.
              for (let attempt = 0; attempt < 50; attempt += 1) {
                const currentMsgs = yield* store.context(session.id, "local")
                if (currentMsgs.filter((m) => m.type === "assistant").length >= 2) break
                yield* waitTick(20)
              }
              yield* Effect.promise(() => fs.writeFile(fileB, "a2-edit"))
              yield* sessions.prompt({ sessionID: session.id, text: "Comp U3", delivery: "steer" })
              const p3 = yield* Deferred.await(cP3)
              p2.resolve({ stopReason: "end_turn" })
              yield* Effect.promise(() => fs.writeFile(fileC, "u3-untagged-edit"))
              p3.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              expect(msgs.map((m) => m.type)).toEqual(["user", "assistant", "user", "assistant", "user"])
              const u1 = msgs[0]!
              const u2 = msgs[2]!
              const u3 = msgs[4]!

              // BOTH U3 and U2 file reverts MUST decline without modifying disk!
              const errU3 = yield* sessions.revert
                .stage({ sessionID: session.id, messageID: u3.id, files: true })
                .pipe(Effect.flip)
              expect(errU3._tag).toBe("Snapshot.Error")
              const errU2 = yield* sessions.revert
                .stage({ sessionID: session.id, messageID: u2.id, files: true })
                .pipe(Effect.flip)
              expect(errU2._tag).toBe("Snapshot.Error")
              expect(yield* Effect.promise(() => fs.readFile(fileA, "utf8"))).toBe("a1-edit")
              expect(yield* Effect.promise(() => fs.readFile(fileB, "utf8"))).toBe("a2-edit")
              expect(yield* Effect.promise(() => fs.readFile(fileC, "utf8"))).toBe("u3-untagged-edit")

              // Full U1 revert restores all 3 files cleanly!
              yield* sessions.revert.stage({ sessionID: session.id, messageID: u1.id, files: true })
              expect(yield* Effect.promise(() => fs.readFile(fileA, "utf8"))).toBe("base-a")
              expect(yield* Effect.promise(() => fs.readFile(fileB, "utf8"))).toBe("base-b")
              expect(yield* Effect.promise(() => fs.readFile(fileC, "utf8"))).toBe("base-c")
            }),
          {
            git: true,
            onConnect: (peer) => {
              cPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("Comp U3")) Effect.runSync(Deferred.succeed(cP3, call))
              else if (call.text.includes("Comp U2")) Effect.runSync(Deferred.succeed(cP2, call))
              else if (call.text.includes("Comp P1")) Effect.runSync(Deferred.succeed(cP1, call))
            },
          },
        )

        // Subcase B: Late P1 refusal after A2 opened marks A1 content-filter, leaves A2 stop, withholds cursor.
        const rP1 = yield* Deferred.make<FakePromptCall>()
        const rP2 = yield* Deferred.make<FakePromptCall>()
        let rPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const kv = yield* KV.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Late P1 refusal stays on A1",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "LateRef P1" })
              const p1 = yield* Deferred.await(rP1)
              rPeer!.client.sessionUpdate({
                sessionId: rPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "A1" },
                } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "LateRef U2", delivery: "steer" })
              const p2 = yield* Deferred.await(rP2)
              rPeer!.client.sessionUpdate({
                sessionId: rPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-3",
                  content: { type: "text", text: "A2 ok" },
                } as never,
              })
              yield* waitTick(50)
              p1.resolve({ stopReason: "refusal" })
              yield* waitTick(30)
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              expect(msgs[1]!.type === "assistant" && msgs[1]!.finish).toBe("content-filter")
              expect(msgs[3]!.type === "assistant" && msgs[3]!.finish).toBe("stop")
              const saved = Schema.decodeUnknownOption(Mapping)(yield* kv.get(mappingKey(session.id, providerID)))
              expect(saved._tag === "Some" ? saved.value.cursor : "").toBe("")
            }),
          {
            onConnect: (peer) => {
              rPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("LateRef U2")) Effect.runSync(Deferred.succeed(rP2, call))
              else if (call.text.includes("LateRef P1")) Effect.runSync(Deferred.succeed(rP1, call))
            },
          },
        )

        // Subcase C: Quiet P2 resolving BEFORE P1 with occupancy 120 must book 100/20 (not 220/20).
        const qP1 = yield* Deferred.make<FakePromptCall>()
        const qP2 = yield* Deferred.make<FakePromptCall>()
        let qPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Quiet P2 no occupancy double-count",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "QuietOcc P1" })
              const p1 = yield* Deferred.await(qP1)
              qPeer!.client.sessionUpdate({
                sessionId: qPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "A1" },
                } as never,
              })
              qPeer!.client.sessionUpdate({
                sessionId: qPeer!.sessionId,
                update: { sessionUpdate: "usage_update", used: 120, size: 100_000 } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "QuietOcc U2", delivery: "steer" })
              const p2 = yield* Deferred.await(qP2)
              // Quiet P2 resolves FIRST without usage, BEFORE P1 resolves!
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)
              // Now P1 resolves late with 100/20.
              p1.resolve({
                stopReason: "end_turn",
                usage: { totalTokens: 120, inputTokens: 100, outputTokens: 20 },
              })
              yield* waitTick(60)
              const settled = yield* sessions.get(session.id)
              expect(settled.tokens.input).toBe(100)
              expect(settled.tokens.output).toBe(20)
            }),
          {
            onConnect: (peer) => {
              qPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("QuietOcc U2")) Effect.runSync(Deferred.succeed(qP2, call))
              else if (call.text.includes("QuietOcc P1")) Effect.runSync(Deferred.succeed(qP1, call))
            },
          },
        )

        // Subcase D: A1 edits fileA and completes during post-promotion permission wait -> snapshot recaptured!
        const sP1 = yield* Deferred.make<FakePromptCall>()
        const sP2 = yield* Deferred.make<FakePromptCall>()
        const sFence = yield* Deferred.make<void>()
        let sPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const fileA = path.join(dir, "permwait-a.txt")
              const fileB = path.join(dir, "permwait-b.txt")
              yield* Effect.promise(() => fs.writeFile(fileA, "base-a"))
              yield* Effect.promise(() => fs.writeFile(fileB, "base-b"))

              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Recapture snapshot after permission wait",
                model: acpModel,
              })
              const unlisten = yield* inLocation(
                session,
                Effect.gen(function* () {
                  const bus = yield* Bus.Service
                  let delivered = 0
                  return yield* bus.listen((event) => {
                    if (event.type !== SessionEvent.InboxDelivered.type) return Effect.void
                    const data = event.data as { readonly sessionID?: string }
                    if (data.sessionID !== session.id) return Effect.void
                    delivered += 1
                    if (delivered === 2) {
                      sPeer!.setPermissionPending(true)
                      return Deferred.succeed(sFence, undefined).pipe(Effect.asVoid)
                    }
                    return Effect.void
                  })
                }),
              )
              yield* Effect.addFinalizer(() => unlisten)

              yield* sessions.prompt({ sessionID: session.id, text: "PermSnap P1" })
              const p1 = yield* Deferred.await(sP1)
              sPeer!.client.sessionUpdate({
                sessionId: sPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-1",
                  content: { type: "text", text: "A1" },
                } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "PermSnap U2", delivery: "steer" })
              yield* Deferred.await(sFence)
              // During permission wait, A1 writes fileA and completes BEFORE releasing fence!
              yield* Effect.promise(() => fs.writeFile(fileA, "a1-during-perm-wait"))
              sPeer!.setPermissionPending(false)
              const p2 = yield* Deferred.await(sP2)
              p1.resolve({ stopReason: "end_turn" })
              sPeer!.client.sessionUpdate({
                sessionId: sPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-3",
                  content: { type: "text", text: "A2" },
                } as never,
              })
              yield* Effect.promise(() => fs.writeFile(fileB, "a2-after-perm"))
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              const u2 = msgs[2]!
              yield* sessions.revert.stage({ sessionID: session.id, messageID: u2.id, files: true })
              expect(yield* Effect.promise(() => fs.readFile(fileA, "utf8"))).toBe("a1-during-perm-wait")
              expect(yield* Effect.promise(() => fs.readFile(fileB, "utf8"))).toBe("base-b")
            }),
          {
            git: true,
            onConnect: (peer) => {
              sPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("PermSnap U2")) Effect.runSync(Deferred.succeed(sP2, call))
              else if (call.text.includes("PermSnap P1")) Effect.runSync(Deferred.succeed(sP1, call))
            },
          },
        )
      }),
  )

  it.live("retires failed U2 handoff atomically and settles interrupted dispatching steers without replay", () =>
    Effect.gen(function* () {
      // Subcase A: KV handoff is already cleared in the exact transaction that commits U2's Step.Failed.
      const rP1 = yield* Deferred.make<FakePromptCall>()
      const rFence = yield* Deferred.make<void>()
      let rPeer: FakePeerRecord | undefined
      let kvDuringFailureListener: unknown = "UNCHECKED"
      let u2Calls = 0
      yield* withFakeAcp(
        ({ dir, inLocation }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const kv = yield* KV.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Atomic fail retirement",
              model: acpModel,
            })
            const unlisten = yield* inLocation(
              session,
              Effect.gen(function* () {
                const bus = yield* Bus.Service
                let delivered = 0
                return yield* bus.listen((event) => {
                  if (event.type === SessionEvent.InboxDelivered.type) {
                    const data = event.data as { readonly sessionID?: string }
                    if (data.sessionID === session.id) {
                      delivered += 1
                      if (delivered === 2) {
                        rPeer!.setPermissionPending(true)
                        return Deferred.succeed(rFence, undefined).pipe(Effect.asVoid)
                      }
                    }
                  }
                  if (event.type === SessionEvent.Step.Failed.type) {
                    const data = event.data as {
                      readonly sessionID?: string
                      readonly finish?: string
                      readonly error?: { readonly message?: string }
                    }
                    if (
                      data.sessionID === session.id &&
                      (data.finish === "content-filter" || data.error?.message?.includes("not sent"))
                    ) {
                      return kv.get(unsentSteerKey(session.id)).pipe(
                        Effect.tap((raw) =>
                          Effect.sync(() => {
                            kvDuringFailureListener = raw
                          }),
                        ),
                        Effect.asVoid,
                      )
                    }
                  }
                  return Effect.void
                })
              }),
            )
            yield* Effect.addFinalizer(() => unlisten)

            yield* sessions.prompt({ sessionID: session.id, text: "AtomicFail P1" })
            const p1 = yield* Deferred.await(rP1)
            yield* sessions.prompt({ sessionID: session.id, text: "AtomicFail U2", delivery: "steer" })
            yield* Deferred.await(rFence)
            p1.resolve({ stopReason: "refusal" })
            yield* sessions.wait(session.id).pipe(Effect.ignore)

            expect(kvDuringFailureListener).toBeUndefined()
            expect(yield* kv.get(unsentSteerKey(session.id))).toBeUndefined()
            // A fresh forced drain after restart must send zero U2 frames.
            const drain = yield* inLocation(
              session,
              Effect.gen(function* () {
                const runner = yield* SessionRunner.Service
                return yield* runner.drain({ sessionID: session.id, at: { _tag: "Fresh", forced: true } })
              }),
            )
            expect(drain._tag).toBe("Complete")
            expect(u2Calls).toBe(0)
          }),
        {
          onConnect: (peer) => {
            rPeer = peer
          },
          onCall: (_peer, call) => {
            call.notifyWritten()
            if (call.text.includes("AtomicFail U2")) u2Calls += 1
            else if (call.text.includes("AtomicFail P1")) Effect.runSync(Deferred.succeed(rP1, call))
          },
        },
      )

      // Subcase B: crash across DB-to-wire boundary (dispatching persisted in KV) settles with explicit
      // uncertain-send failure and sends zero prompts on recovery.
      let dispatchReplayCalls = 0
      yield* withFakeAcp(
        ({ dir, inLocation }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const store = yield* SessionStore.Service
            const kv = yield* KV.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Interrupted dispatching steer",
              model: acpModel,
            })
            const u2 = yield* sessions.prompt({ sessionID: session.id, text: "Uncertain U2", resume: false })
            yield* inLocation(
              session,
              Effect.gen(function* () {
                const inbox = yield* SessionInbox.Service
                yield* inbox.promoteIDs(session.id, "input")
              }),
            )
            yield* kv.set(unsentSteerKey(session.id), {
              pending: [],
              dispatching: [u2.id],
              meta: { agent: Agent.defaultID, model: acpModel, backendID: "fake-acp-steer" },
            })
            const drain = yield* inLocation(
              session,
              Effect.gen(function* () {
                const runner = yield* SessionRunner.Service
                return yield* runner.drain({ sessionID: session.id })
              }),
            )
            expect(drain._tag).toBe("Complete")
            expect(dispatchReplayCalls).toBe(0)
            expect(yield* kv.get(unsentSteerKey(session.id))).toBeUndefined()
            const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
            const failed = msgs.findLast((m) => m.type === "assistant")
            expect(failed?.type).toBe("assistant")
            if (failed?.type === "assistant") {
              expect(failed.error?.type).toBe("aborted")
              expect(failed.error?.message).toContain("not automatically replayed")
            }
          }),
        {
          onCall: () => {
            dispatchReplayCalls += 1
          },
        },
      )
    }),
  )

  it.live(
    "observes committed policy changes even when an earlier bus listener is held, and never hangs or revives KV on Stop",
    () =>
      Effect.gen(function* () {
        // Subcase A: an earlier bus listener blocks after SessionEvent.Permissions commits edit: deny.
        // Steer dispatch must still observe the committed policy and refuse to send P2.
        for (const holdListener of [true, false]) {
          const p1Ready = yield* Deferred.make<FakePromptCall>()
          const u2Carried = yield* Deferred.make<FakePromptCall>()
          const fenceHit = yield* Deferred.make<void>()
          const releaseListener = yield* Deferred.make<void>()
          const listenerEntered = yield* Deferred.make<void>()
          let peerRef: FakePeerRecord | undefined
          let steerFrames = 0
          yield* withFakeAcp(
            ({ dir, inLocation }) =>
              Effect.gen(function* () {
                const sessions = yield* Session.Service
                const session = yield* sessions.create({
                  location: { directory: AbsolutePath.make(dir) },
                  title: `Committed policy check (hold=${holdListener})`,
                  model: acpModel,
                })
                const unlisten = yield* inLocation(
                  session,
                  Effect.gen(function* () {
                    const bus = yield* Bus.Service
                    let delivered = 0
                    return yield* bus.listen((event) => {
                      if (event.type === SessionEvent.InboxDelivered.type) {
                        const data = event.data as { readonly sessionID?: string }
                        if (data.sessionID === session.id) {
                          delivered += 1
                          if (delivered === 2) {
                            peerRef!.setPermissionPending(true)
                            return Deferred.succeed(fenceHit, undefined).pipe(Effect.asVoid)
                          }
                        }
                      }
                      if (holdListener && event.type === SessionEvent.Permissions.type) {
                        const data = event.data as { readonly sessionID?: string }
                        if (data.sessionID === session.id) {
                          return Deferred.succeed(listenerEntered, undefined).pipe(
                            Effect.andThen(Deferred.await(releaseListener)),
                          )
                        }
                      }
                      return Effect.void
                    })
                  }),
                )
                yield* Effect.addFinalizer(() => unlisten)

                yield* sessions.prompt({ sessionID: session.id, text: "PolicyBlock P1" })
                const p1 = yield* Deferred.await(p1Ready)
                yield* sessions.prompt({ sessionID: session.id, text: "PolicyBlock U2", delivery: "steer" })
                yield* Deferred.await(fenceHit)

                // Commit edit: deny to SQLite while (in the holdListener arm) an earlier bus listener blocks notify().
                const policyFiber = yield* sessions
                  .setPermissions({
                    sessionID: session.id,
                    permissions: [{ action: "edit", resource: "*", effect: "deny" }],
                  })
                  .pipe(Effect.forkScoped({ startImmediately: true }))
                if (holdListener) {
                  yield* Deferred.await(listenerEntered)
                } else {
                  yield* Fiber.join(policyFiber)
                }

                // Release permission fence so runSteer proceeds to final dispatch check while listener is still held!
                peerRef!.setPermissionPending(false)
                yield* waitTick(100)
                expect(steerFrames).toBe(0)

                // Settle P1 while listener is still held -> session must NOT hang; after releasing listener, U2 runs as carried prompt.
                p1.resolve({ stopReason: "end_turn" })
                if (holdListener) {
                  yield* Deferred.succeed(releaseListener, undefined)
                  yield* Fiber.join(policyFiber)
                }
                const carried = yield* Deferred.await(u2Carried)
                expect(carried.kind).toBe("prompt")
                expect(carried.text).toContain("PolicyBlock U2")
                expect(steerFrames).toBe(0)
                carried.resolve({ stopReason: "end_turn" })
                yield* sessions.wait(session.id)
              }),
            {
              onConnect: (peer) => {
                peerRef = peer
              },
              onCall: (_peer, call) => {
                call.notifyWritten()
                if (call.kind === "steer") steerFrames += 1
                if (call.text.includes("PolicyBlock U2") && call.kind === "prompt")
                  Effect.runSync(Deferred.succeed(u2Carried, call))
                else if (call.text.includes("PolicyBlock P1")) Effect.runSync(Deferred.succeed(p1Ready, call))
              },
            },
          )
        }

        // Subcase B: Stop during active steer preparation settles cleanly without leaving KV handoff behind.
        const stP1 = yield* Deferred.make<FakePromptCall>()
        const stFence = yield* Deferred.make<void>()
        let stPeer: FakePeerRecord | undefined
        let stExtraCalls = 0
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const kv = yield* KV.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Stop clears steer handoff cleanly",
                model: acpModel,
              })
              const unlisten = yield* inLocation(
                session,
                Effect.gen(function* () {
                  const bus = yield* Bus.Service
                  let delivered = 0
                  return yield* bus.listen((event) => {
                    if (event.type !== SessionEvent.InboxDelivered.type) return Effect.void
                    const data = event.data as { readonly sessionID?: string }
                    if (data.sessionID !== session.id) return Effect.void
                    delivered += 1
                    if (delivered === 2) {
                      stPeer!.setPermissionPending(true)
                      return Deferred.succeed(stFence, undefined).pipe(Effect.asVoid)
                    }
                    return Effect.void
                  })
                }),
              )
              yield* Effect.addFinalizer(() => unlisten)

              yield* sessions.prompt({ sessionID: session.id, text: "StopClean P1" })
              yield* Deferred.await(stP1)
              yield* sessions.prompt({ sessionID: session.id, text: "StopClean U2", delivery: "steer" })
              yield* Deferred.await(stFence)
              yield* sessions.interrupt(session.id)
              yield* sessions.wait(session.id).pipe(Effect.ignore)
              yield* waitTick(60)
              expect(yield* kv.get(unsentSteerKey(session.id))).toBeUndefined()
              const drain = yield* inLocation(
                session,
                Effect.gen(function* () {
                  const runner = yield* SessionRunner.Service
                  return yield* runner.drain({ sessionID: session.id, at: { _tag: "Fresh", forced: true } })
                }),
              )
              expect(drain._tag).toBe("Complete")
              expect(stExtraCalls).toBe(0)
            }),
          {
            onConnect: (peer) => {
              stPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("StopClean P1")) Effect.runSync(Deferred.succeed(stP1, call))
              else stExtraCalls += 1
            },
          },
        )

        // Subcase C: With `machines` enabled, changing effective cwd via Session.setCwd after steer
        // promotion/revalidation must block mid-turn steer on the old cwd and carry U2 onto the new cwd.
        const cwdP1 = yield* Deferred.make<FakePromptCall>()
        const cwdU2 = yield* Deferred.make<FakePromptCall>()
        const cwdFence = yield* Deferred.make<void>()
        let cwdPeer: FakePeerRecord | undefined
        let cwdSteerFrames = 0
        const altCwdDir = (yield* tmpdirScoped()).path
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Effective cwd change blocks stale steer",
                model: acpModel,
              })
              const unlisten = yield* inLocation(
                session,
                Effect.gen(function* () {
                  const bus = yield* Bus.Service
                  let delivered = 0
                  return yield* bus.listen((event) => {
                    if (event.type !== SessionEvent.InboxDelivered.type) return Effect.void
                    const data = event.data as { readonly sessionID?: string }
                    if (data.sessionID !== session.id) return Effect.void
                    delivered += 1
                    if (delivered === 2) {
                      cwdPeer!.setPermissionPending(true)
                      return Deferred.succeed(cwdFence, undefined).pipe(Effect.asVoid)
                    }
                    return Effect.void
                  })
                }),
              )
              yield* Effect.addFinalizer(() => unlisten)

              yield* sessions.prompt({ sessionID: session.id, text: "CwdChange P1" })
              const p1 = yield* Deferred.await(cwdP1)
              yield* sessions.prompt({ sessionID: session.id, text: "CwdChange U2", delivery: "steer" })
              yield* Deferred.await(cwdFence)

              // Change effective cwd via Session.setCwd (no bus event) while P1 is open.
              yield* sessions.setCwd({
                sessionID: session.id,
                cwd: { absolute: AbsolutePath.make(altCwdDir), environment: { id: Environment.localID } },
              })
              cwdPeer!.setPermissionPending(false)
              yield* waitTick(100)
              expect(cwdSteerFrames).toBe(0)

              p1.resolve({ stopReason: "end_turn" })
              const carried = yield* Deferred.await(cwdU2)
              expect(carried.kind).toBe("prompt")
              expect(carried.text).toContain("CwdChange U2")
              expect(cwdSteerFrames).toBe(0)
              carried.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)
            }),
          {
            machines: true,
            onConnect: (peer) => {
              if (!cwdPeer) cwdPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.kind === "steer") cwdSteerFrames += 1
              if (call.text.includes("CwdChange U2") && call.kind === "prompt")
                Effect.runSync(Deferred.succeed(cwdU2, call))
              else if (call.text.includes("CwdChange P1")) Effect.runSync(Deferred.succeed(cwdP1, call))
            },
          },
        )
      }),
  )

  it.live(
    "invalidates candidate snapshots across concurrent rollover and recovers deferred A1 files on fork and restart",
    () =>
      Effect.gen(function* () {
        // Subcase A: P3 promoted BEFORE A2 rolls over (held in revalidateSteer via model.resolve hook),
        // A2 rolls over and writes b.txt, then P3 sends and A3 writes c.txt ([U1, A1, U2, U3, A2, A3]).
        // Reverting U3 with files: true must decline with Snapshot.Error (never erasing A2's b.txt),
        // while U2 cleanly keeps a.txt and restores b.txt + c.txt, and clear restores b.txt + c.txt!
        const hP1 = yield* Deferred.make<FakePromptCall>()
        const hP2 = yield* Deferred.make<FakePromptCall>()
        const hP3 = yield* Deferred.make<FakePromptCall>()
        const u3RevalEntered = yield* Deferred.make<void>()
        const u3RevalRelease = yield* Deferred.make<void>()
        let hPeer: FakePeerRecord | undefined
        let pauseNextResolve = false
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const fileA = path.join(dir, "roll-a.txt")
              const fileB = path.join(dir, "roll-b.txt")
              const fileC = path.join(dir, "roll-c.txt")
              yield* Effect.promise(() => fs.writeFile(fileA, "base-a"))
              yield* Effect.promise(() => fs.writeFile(fileB, "base-b"))
              yield* Effect.promise(() => fs.writeFile(fileC, "base-c"))

              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Concurrent rollover snapshot invalidation",
                model: acpModel,
              })
              const unlisten = yield* inLocation(
                session,
                Effect.gen(function* () {
                  const bus = yield* Bus.Service
                  let delivered = 0
                  return yield* bus.listen((event) => {
                    if (event.type !== SessionEvent.InboxDelivered.type) return Effect.void
                    const data = event.data as { readonly sessionID?: string }
                    if (data.sessionID !== session.id) return Effect.void
                    delivered += 1
                    // Delivered 1 = P1, 2 = U2, 3 = U3 -> arm post-promotion revalidation pause!
                    if (delivered === 3) pauseNextResolve = true
                    return Effect.void
                  })
                }),
              )
              yield* Effect.addFinalizer(() => unlisten)
              yield* inLocation(
                session,
                Effect.gen(function* () {
                  const hooks = yield* PluginHooks.Service
                  yield* hooks.register("session", "experimental.model.resolve", (payload) =>
                    Effect.gen(function* () {
                      if (payload.sessionID !== session.id || payload.kind !== "primary") return
                      if (pauseNextResolve) {
                        pauseNextResolve = false
                        yield* Deferred.succeed(u3RevalEntered, undefined)
                        yield* Deferred.await(u3RevalRelease)
                      }
                    }),
                  )
                }),
              )

              yield* sessions.prompt({ sessionID: session.id, text: "RollSnap P1" })
              const p1 = yield* Deferred.await(hP1)
              yield* Effect.promise(() => fs.writeFile(fileA, "a1-edit"))
              hPeer!.client.sessionUpdate({
                sessionId: hPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "m-1",
                  content: { type: "text", text: "A1" },
                } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "RollSnap U2", delivery: "steer" })
              const p2 = yield* Deferred.await(hP2)
              p1.resolve({ stopReason: "end_turn" })

              // Queue U3 while currentSegment is STILL A1 (before A2 rolls over), paused post-promotion.
              yield* sessions.prompt({ sessionID: session.id, text: "RollSnap U3", delivery: "steer" })
              yield* Deferred.await(u3RevalEntered)

              // Now A2 genuinely rolls over and writes fileB BEFORE U3 is released!
              hPeer!.client.sessionUpdate({
                sessionId: hPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "m-2",
                  content: { type: "text", text: "A2" },
                } as never,
              })
              yield* waitTick(80)
              yield* Effect.promise(() => fs.writeFile(fileB, "a2-edit"))

              // Release U3 -> recaptures snapshot on A2 (after fileB), then A3 writes fileC.
              yield* Deferred.succeed(u3RevalRelease, undefined)
              const p3 = yield* Deferred.await(hP3)
              p2.resolve({ stopReason: "end_turn" })
              hPeer!.client.sessionUpdate({
                sessionId: hPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "m-3",
                  content: { type: "text", text: "A3" },
                } as never,
              })
              yield* waitTick(60)
              yield* Effect.promise(() => fs.writeFile(fileC, "a3-edit"))
              p3.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              const u2 = msgs.find((m) => m.type === "user" && m.text.includes("RollSnap U2"))!
              const u3 = msgs.find((m) => m.type === "user" && m.text.includes("RollSnap U3"))!
              // Because U3 was interleaved before A2, file revert at U3 MUST decline rather than erasing b.txt.
              const u3Err = yield* sessions.revert
                .stage({ sessionID: session.id, messageID: u3.id, files: true })
                .pipe(Effect.flip)
              expect(u3Err._tag).toBe("Snapshot.Error")
              expect(yield* Effect.promise(() => fs.readFile(fileA, "utf8"))).toBe("a1-edit")
              expect(yield* Effect.promise(() => fs.readFile(fileB, "utf8"))).toBe("a2-edit")
              expect(yield* Effect.promise(() => fs.readFile(fileC, "utf8"))).toBe("a3-edit")
              // Reverting U2 cleanly preserves A1's fileA while restoring fileB + fileC, and clear restores both!
              yield* sessions.revert.stage({ sessionID: session.id, messageID: u2.id, files: true })
              expect(yield* Effect.promise(() => fs.readFile(fileA, "utf8"))).toBe("a1-edit")
              expect(yield* Effect.promise(() => fs.readFile(fileB, "utf8"))).toBe("base-b")
              expect(yield* Effect.promise(() => fs.readFile(fileC, "utf8"))).toBe("base-c")
              yield* sessions.revert.clear(session.id)
              expect(yield* Effect.promise(() => fs.readFile(fileB, "utf8"))).toBe("a2-edit")
              expect(yield* Effect.promise(() => fs.readFile(fileC, "utf8"))).toBe("a3-edit")
            }),
          {
            git: true,
            onConnect: (peer) => {
              hPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("RollSnap U3")) Effect.runSync(Deferred.succeed(hP3, call))
              else if (call.text.includes("RollSnap U2")) Effect.runSync(Deferred.succeed(hP2, call))
              else if (call.text.includes("RollSnap P1")) Effect.runSync(Deferred.succeed(hP1, call))
            },
          },
        )

        // Subcase B: While A1's terminal is deferred (P1 still pending), an active fork's full U1 revert
        // restores BOTH A1's fileA AND A2's fileB (and clear restores both).
        const dP1 = yield* Deferred.make<FakePromptCall>()
        const dP2 = yield* Deferred.make<FakePromptCall>()
        let dPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const fileA = path.join(dir, "def-a.txt")
              const fileB = path.join(dir, "def-b.txt")
              const fileC = path.join(dir, "def-c.txt")
              yield* Effect.promise(() => fs.writeFile(fileA, "base-a"))
              yield* Effect.promise(() => fs.writeFile(fileB, "base-b"))
              yield* Effect.promise(() => fs.writeFile(fileC, "base-c"))

              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Deferred A1 fork revert",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "DefFork P1" })
              const p1 = yield* Deferred.await(dP1)
              yield* Effect.promise(() => fs.writeFile(fileA, "a1-deferred"))
              dPeer!.client.sessionUpdate({
                sessionId: dPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "d-1",
                  content: { type: "text", text: "A1" },
                } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "DefFork U2", delivery: "steer" })
              const p2 = yield* Deferred.await(dP2)
              // Keep P1 UNRESOLVED while A2 rolls over and writes fileB!
              dPeer!.client.sessionUpdate({
                sessionId: dPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "d-2",
                  content: { type: "text", text: "A2" },
                } as never,
              })
              for (let attempt = 0; attempt < 50; attempt += 1) {
                const currentMsgs = yield* store.context(session.id, "local")
                if (currentMsgs.filter((m) => m.type === "assistant").length >= 2) break
                yield* waitTick(20)
              }
              yield* Effect.promise(() => fs.writeFile(fileB, "a2-edit"))

              // Fork while A1 is deferred (A2 is still unfinished so fork copies U1, A1, U2) and manually edit fileC.
              const forked = yield* sessions.fork({ sessionID: session.id })
              yield* Effect.promise(() => fs.writeFile(fileC, "manual-c-after-fork"))
              const forkedMsgs = (yield* store.context(forked.id, "local")).filter((m) => m.type !== "idle")
              const forkedU1 = forkedMsgs[0]!
              yield* sessions.revert.stage({ sessionID: forked.id, messageID: forkedU1.id, files: true })
              // Deferred A1's own persisted fileA is restored; unfinished A2's fileB and manual fileC are preserved!
              expect(yield* Effect.promise(() => fs.readFile(fileA, "utf8"))).toBe("base-a")
              expect(yield* Effect.promise(() => fs.readFile(fileB, "utf8"))).toBe("a2-edit")
              expect(yield* Effect.promise(() => fs.readFile(fileC, "utf8"))).toBe("manual-c-after-fork")
              yield* sessions.revert.clear(forked.id)
              expect(yield* Effect.promise(() => fs.readFile(fileA, "utf8"))).toBe("a1-deferred")
              expect(yield* Effect.promise(() => fs.readFile(fileC, "utf8"))).toBe("manual-c-after-fork")

              // Complete A2 while P1 is STILL unresolved -> full U1 revert on parent restores BOTH A1 and A2,
              // while preserving unrelated manual fileD edited after A2 settled!
              p2.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)
              const fileD = path.join(dir, "def-d.txt")
              yield* Effect.promise(() => fs.writeFile(fileD, "manual-d-after-settle"))
              const parentMsgs = (yield* store.context(session.id, "local")).filter((m) => m.type !== "idle")
              const parentU1 = parentMsgs[0]!
              const parentA1 = parentMsgs[1]!
              expect(parentA1.type === "assistant" ? parentA1.native?.acpPendingRpc : undefined).toBeUndefined()
              yield* sessions.revert.stage({ sessionID: session.id, messageID: parentU1.id, files: true })
              expect(yield* Effect.promise(() => fs.readFile(fileA, "utf8"))).toBe("base-a")
              expect(yield* Effect.promise(() => fs.readFile(fileB, "utf8"))).toBe("base-b")
              expect(yield* Effect.promise(() => fs.readFile(fileD, "utf8"))).toBe("manual-d-after-settle")
              yield* sessions.revert.clear(session.id)
              expect(yield* Effect.promise(() => fs.readFile(fileA, "utf8"))).toBe("a1-deferred")
              expect(yield* Effect.promise(() => fs.readFile(fileB, "utf8"))).toBe("a2-edit")
              expect(yield* Effect.promise(() => fs.readFile(fileD, "utf8"))).toBe("manual-d-after-settle")
              p1.resolve({ stopReason: "end_turn" })
              yield* waitTick(40)
              const finalA1 = (yield* store.message(parentA1.id))?.message
              expect(finalA1?.type === "assistant" ? finalA1.native?.acpPendingRpc : undefined).toBeUndefined()
            }),
          {
            git: true,
            onConnect: (peer) => {
              dPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("DefFork U2")) Effect.runSync(Deferred.succeed(dP2, call))
              else if (call.text.includes("DefFork P1")) Effect.runSync(Deferred.succeed(dP1, call))
            },
          },
        )
      }),
  )

  it.live(
    "preserves per-assistant RPC usage with held P3 and upgrades provisional A1 on late refusal during terminal listener",
    () =>
      Effect.gen(function* () {
        // Subcase A: Held P3 while P2 produces A2 -> A1 100/20, A2 50/10, A3 30/5, total 180/35.
        const uP1 = yield* Deferred.make<FakePromptCall>()
        const uP2 = yield* Deferred.make<FakePromptCall>()
        const uP3 = yield* Deferred.make<FakePromptCall>()
        let uPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Held P3 per-assistant usage",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "HeldUsage P1" })
              const p1 = yield* Deferred.await(uP1)
              uPeer!.client.sessionUpdate({
                sessionId: uPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "u-1",
                  content: { type: "text", text: "A1" },
                } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "HeldUsage U2", delivery: "steer" })
              const p2 = yield* Deferred.await(uP2)
              p1.resolve({ stopReason: "end_turn", usage: { totalTokens: 120, inputTokens: 100, outputTokens: 20 } })
              // Dispatch U3 while holding P3's written callback until AFTER A2 produces output & P2 resolves!
              yield* sessions.prompt({ sessionID: session.id, text: "HeldUsage U3", delivery: "steer" })
              const p3 = yield* Deferred.await(uP3)
              uPeer!.client.sessionUpdate({
                sessionId: uPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "u-2",
                  content: { type: "text", text: "A2" },
                } as never,
              })
              yield* waitTick(60)
              p2.resolve({ stopReason: "end_turn", usage: { totalTokens: 60, inputTokens: 50, outputTokens: 10 } })
              yield* waitTick(40)
              // Release P3's write callback and emit A3.
              p3.notifyWritten()
              yield* waitTick(40)
              uPeer!.client.sessionUpdate({
                sessionId: uPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "u-3",
                  content: { type: "text", text: "A3" },
                } as never,
              })
              p3.resolve({ stopReason: "end_turn", usage: { totalTokens: 35, inputTokens: 30, outputTokens: 5 } })
              yield* sessions.wait(session.id)

              const msgs = (yield* store.context(session.id, "local")).filter((m) => m.type === "assistant")
              expect(msgs).toHaveLength(3)
              expect([msgs[0]!.tokens?.input, msgs[0]!.tokens?.output]).toEqual([100, 20])
              expect([msgs[1]!.tokens?.input, msgs[1]!.tokens?.output]).toEqual([50, 10])
              expect([msgs[2]!.tokens?.input, msgs[2]!.tokens?.output]).toEqual([30, 5])
              const info = yield* sessions.get(session.id)
              expect([info.tokens.input, info.tokens.output]).toEqual([180, 35])
            }),
          {
            onConnect: (peer) => {
              uPeer = peer
            },
            onCall: (_peer, call) => {
              if (call.text.includes("HeldUsage U3")) {
                // Hold notifyWritten on P3 until A2 has persisted!
                Effect.runSync(Deferred.succeed(uP3, call))
                return
              }
              call.notifyWritten()
              if (call.text.includes("HeldUsage U2")) Effect.runSync(Deferred.succeed(uP2, call))
              else if (call.text.includes("HeldUsage P1")) Effect.runSync(Deferred.succeed(uP1, call))
            },
          },
        )

        // Subcase B: P1 refuses DURING A1's provisional Step.Ended listener after P2 finished.
        // Core must upgrade A1 to finish: "content-filter", keep A2 finish: "stop" (50/15), and withhold cursor.
        const tP1 = yield* Deferred.make<FakePromptCall>()
        const tP2 = yield* Deferred.make<FakePromptCall>()
        let tPeer: FakePeerRecord | undefined
        let p1Handle: FakePromptCall | undefined
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Late refusal at provisional terminal",
                model: acpModel,
              })
              const unlisten = yield* inLocation(
                session,
                Effect.gen(function* () {
                  const bus = yield* Bus.Service
                  let resolvedRefusal = false
                  return yield* bus.listen((event) => {
                    if (event.type !== SessionEvent.Step.Ended.type || resolvedRefusal) return Effect.void
                    const data = event.data as {
                      readonly sessionID?: string
                    }
                    if (data.sessionID === session.id) {
                      resolvedRefusal = true
                      p1Handle?.resolve({ stopReason: "refusal" })
                    }
                    return Effect.void
                  })
                }),
              )
              yield* Effect.addFinalizer(() => unlisten)

              yield* sessions.prompt({ sessionID: session.id, text: "TermRef P1" })
              p1Handle = yield* Deferred.await(tP1)
              tPeer!.client.sessionUpdate({
                sessionId: tPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "tr-1",
                  content: { type: "text", text: "A1 partial" },
                } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "TermRef U2", delivery: "steer" })
              const p2 = yield* Deferred.await(tP2)
              tPeer!.client.sessionUpdate({
                sessionId: tPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "tr-2",
                  content: { type: "text", text: "A2 ok" },
                } as never,
              })
              // Finish P2 while P1 is still pending -> A1 emits provisional Step.Ended -> listener resolves P1 refusal!
              p2.resolve({ stopReason: "end_turn", usage: { totalTokens: 65, inputTokens: 50, outputTokens: 15 } })
              yield* sessions.wait(session.id)

              const assistants = (yield* store.context(session.id, "local")).filter((m) => m.type === "assistant")
              expect(assistants).toHaveLength(2)
              expect(assistants[0]!.finish).toBe("content-filter")
              expect(assistants[0]!.error?.type).toBe("provider.content-filter")
              expect(assistants[1]!.finish).toBe("stop")
              expect(assistants[1]!.error).toBeUndefined()
              expect([assistants[1]!.tokens?.input, assistants[1]!.tokens?.output]).toEqual([50, 15])
              expect(assistants[1]!.native?.acp).toBeUndefined()
            }),
          {
            onConnect: (peer) => {
              tPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("TermRef U2")) Effect.runSync(Deferred.succeed(tP2, call))
              else if (call.text.includes("TermRef P1")) Effect.runSync(Deferred.succeed(tP1, call))
            },
          },
        )
      }),
  )

  it.live(
    "determines RPC ownership at frame arrival across rollover races, upgrades shared final assistants on late refusal, and declines unknown-boundary file reverts",
    () =>
      Effect.gen(function* () {
        // Subcase A: Ingress vs claim race — A2 arrives while P3 is held; inside A1's Step.Ended listener
        // P3 becomes written and A3 arrives; P4 supersedes P3. Per-assistant usage must stay A1 100/20, A2 50/10, A3 30/5, A4 7/2.
        const rP1 = yield* Deferred.make<FakePromptCall>()
        const rP2 = yield* Deferred.make<FakePromptCall>()
        const rP3 = yield* Deferred.make<FakePromptCall>()
        const rP4 = yield* Deferred.make<FakePromptCall>()
        let rPeer: FakePeerRecord | undefined
        let p3Handle: FakePromptCall | undefined
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Ingress vs claim race",
                model: acpModel,
              })
              const unlisten = yield* inLocation(
                session,
                Effect.gen(function* () {
                  const bus = yield* Bus.Service
                  let triggered = false
                  return yield* bus.listen((event) => {
                    if (event.type !== SessionEvent.Step.Ended.type || triggered) return Effect.void
                    const data = event.data as { readonly sessionID?: string }
                    if (data.sessionID !== session.id) return Effect.void
                    triggered = true
                    // Synchronously release P3's write callback AND emit A3 inside A1's Step.Ended listener!
                    p3Handle?.notifyWritten()
                    rPeer?.client.sessionUpdate({
                      sessionId: rPeer.sessionId,
                      update: {
                        sessionUpdate: "agent_message_chunk",
                        messageId: "race-3",
                        content: { type: "text", text: "A3" },
                      } as never,
                    })
                    return Effect.void
                  })
                }),
              )
              yield* Effect.addFinalizer(() => unlisten)

              yield* sessions.prompt({ sessionID: session.id, text: "Race P1" })
              const p1 = yield* Deferred.await(rP1)
              rPeer!.client.sessionUpdate({
                sessionId: rPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "race-1",
                  content: { type: "text", text: "A1" },
                } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "Race U2", delivery: "steer" })
              const p2 = yield* Deferred.await(rP2)
              p1.resolve({ stopReason: "end_turn", usage: { totalTokens: 120, inputTokens: 100, outputTokens: 20 } })
              yield* sessions.prompt({ sessionID: session.id, text: "Race U3", delivery: "steer" })
              p3Handle = yield* Deferred.await(rP3)
              // Deliver A2 while P3 is STILL unwritten!
              rPeer!.client.sessionUpdate({
                sessionId: rPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "race-2",
                  content: { type: "text", text: "A2" },
                } as never,
              })
              for (let attempt = 0; attempt < 50; attempt += 1) {
                const cur = yield* store.context(session.id, "local")
                if (cur.filter((m) => m.type === "assistant").length >= 3) break
                yield* waitTick(20)
              }
              p2.resolve({ stopReason: "end_turn", usage: { totalTokens: 60, inputTokens: 50, outputTokens: 10 } })
              yield* sessions.prompt({ sessionID: session.id, text: "Race U4", delivery: "steer" })
              const p4 = yield* Deferred.await(rP4)
              p3Handle.resolve({ stopReason: "end_turn", usage: { totalTokens: 35, inputTokens: 30, outputTokens: 5 } })
              rPeer!.client.sessionUpdate({
                sessionId: rPeer!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "race-4",
                  content: { type: "text", text: "A4" },
                } as never,
              })
              p4.resolve({ stopReason: "end_turn", usage: { totalTokens: 9, inputTokens: 7, outputTokens: 2 } })
              yield* sessions.wait(session.id)

              const assistants = (yield* store.context(session.id, "local")).filter((m) => m.type === "assistant")
              expect(assistants).toHaveLength(4)
              expect([assistants[0]!.tokens?.input, assistants[0]!.tokens?.output]).toEqual([100, 20])
              expect([assistants[1]!.tokens?.input, assistants[1]!.tokens?.output]).toEqual([50, 10])
              expect([assistants[2]!.tokens?.input, assistants[2]!.tokens?.output]).toEqual([30, 5])
              expect([assistants[3]!.tokens?.input, assistants[3]!.tokens?.output]).toEqual([7, 2])
            }),
          {
            onConnect: (peer) => {
              rPeer = peer
            },
            onCall: (_peer, call) => {
              if (call.text.includes("Race U3")) {
                Effect.runSync(Deferred.succeed(rP3, call))
                return
              }
              call.notifyWritten()
              if (call.text.includes("Race U4")) Effect.runSync(Deferred.succeed(rP4, call))
              else if (call.text.includes("Race U2")) Effect.runSync(Deferred.succeed(rP2, call))
              else if (call.text.includes("Race P1")) Effect.runSync(Deferred.succeed(rP1, call))
            },
          },
        )

        // Subcase B: Late refusal on sole shared final assistant (untagged P2 completes 50/15, then P1 refuses +100/20).
        const sfP1 = yield* Deferred.make<FakePromptCall>()
        const sfP2 = yield* Deferred.make<FakePromptCall>()
        let sfPeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Late refusal on sole final assistant",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "SoleRef P1" })
              const p1 = yield* Deferred.await(sfP1)
              sfPeer!.client.sessionUpdate({
                sessionId: sfPeer!.sessionId,
                update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "A1" } },
              })
              yield* sessions.prompt({ sessionID: session.id, text: "SoleRef U2", delivery: "steer" })
              const p2 = yield* Deferred.await(sfP2)
              p2.resolve({ stopReason: "end_turn", usage: { totalTokens: 65, inputTokens: 50, outputTokens: 15 } })
              yield* sessions.wait(session.id)
              // After idle, P1 settles late with refusal + 100/20!
              p1.resolve({ stopReason: "refusal", usage: { totalTokens: 120, inputTokens: 100, outputTokens: 20 } })
              yield* waitTick(80)

              const assistants = (yield* store.context(session.id, "local")).filter((m) => m.type === "assistant")
              expect(assistants).toHaveLength(1)
              expect(assistants[0]!.finish).toBe("content-filter")
              expect(assistants[0]!.error?.type).toBe("provider.content-filter")
              expect(assistants[0]!.native?.acpLateRefusal).toBeUndefined()
              const info = yield* sessions.get(session.id)
              expect([info.tokens.input, info.tokens.output]).toEqual([150, 35])
            }),
          {
            onConnect: (peer) => {
              sfPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("SoleRef U2")) Effect.runSync(Deferred.succeed(sfP2, call))
              else if (call.text.includes("SoleRef P1")) Effect.runSync(Deferred.succeed(sfP1, call))
            },
          },
        )

        // Subcase C: Interrupted assistant with start-only snapshot (no end/files) declines file revert
        // before touching disk, preserving unrelated manual edits while files: false still succeeds.
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const fileManual = path.join(dir, "manual-c.txt")
              yield* Effect.promise(() => fs.writeFile(fileManual, "base-c"))
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Unknown file boundary declines before touching disk",
                model: acpModel,
              })
              const u1 = yield* sessions.prompt({ sessionID: session.id, text: "Interrupted turn", resume: false })
              yield* inLocation(
                session,
                Effect.gen(function* () {
                  const bus = yield* Bus.Service
                  const inbox = yield* SessionInbox.Service
                  const snapshot = yield* Snapshot.Service
                  yield* inbox.promoteIDs(session.id, "input")
                  const startSnap = yield* snapshot.capture()
                  const assistantID = SessionMessage.ID.create()
                  yield* bus.publish(
                    SessionEvent.Step.Started,
                    {
                      sessionID: session.id,
                      assistantMessageID: assistantID,
                      agent: Agent.defaultID,
                      model: acpModel,
                      snapshot: startSnap,
                      started: Date.now(),
                    },
                    { metadata: { acpBackend: "antigravity" } },
                  )
                  // Simulate crash recovery settling the assistant without snapshot.end or snapshot.files.
                  yield* bus.publish(SessionEvent.Step.Failed, {
                    sessionID: session.id,
                    assistantMessageID: assistantID,
                    error: { type: "aborted", message: "Step interrupted" },
                  })
                }),
              )
              yield* Effect.promise(() => fs.writeFile(fileManual, "manual-after-crash"))
              const err = yield* sessions.revert
                .stage({ sessionID: session.id, messageID: u1.id, files: true })
                .pipe(Effect.flip)
              expect(err._tag).toBe("Snapshot.Error")
              expect(yield* Effect.promise(() => fs.readFile(fileManual, "utf8"))).toBe("manual-after-crash")
              yield* sessions.revert.stage({ sessionID: session.id, messageID: u1.id, files: false })
              expect(yield* Effect.promise(() => fs.readFile(fileManual, "utf8"))).toBe("manual-after-crash")
            }),
          { git: true },
        )

        // Subcase D: Late P1 refusal arriving while a newer turn (P3) is actively reusing the peer
        // invalidates the checkpoint and defers closing the peer until P3 finishes (never kills P3);
        // P4 then rebuilds cleanly on a fresh peer.
        const ctP1 = yield* Deferred.make<FakePromptCall>()
        const ctP2 = yield* Deferred.make<FakePromptCall>()
        const ctP3 = yield* Deferred.make<FakePromptCall>()
        const ctP4 = yield* Deferred.make<FakePromptCall>()
        const ctPeers: FakePeerRecord[] = []
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Deferred peer close across active P3",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "CrossTurn P1" })
              const p1 = yield* Deferred.await(ctP1)
              ctPeers[0]!.client.sessionUpdate({
                sessionId: ctPeers[0]!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "ct-1",
                  content: { type: "text", text: "A1" },
                } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "CrossTurn U2", delivery: "steer" })
              const p2 = yield* Deferred.await(ctP2)
              ctPeers[0]!.client.sessionUpdate({
                sessionId: ctPeers[0]!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "ct-2",
                  content: { type: "text", text: "A2" },
                } as never,
              })
              // Finish P2 while P1 is still pending so A2 writes a reusable checkpoint!
              p2.resolve({ stopReason: "end_turn", usage: { totalTokens: 65, inputTokens: 50, outputTokens: 15 } })
              yield* sessions.wait(session.id)

              // Start P3 reusing peer[0]!
              yield* sessions.prompt({ sessionID: session.id, text: "CrossTurn P3" })
              const p3 = yield* Deferred.await(ctP3)
              expect(ctPeers).toHaveLength(1)
              ctPeers[0]!.client.sessionUpdate({
                sessionId: ctPeers[0]!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "ct-3",
                  content: { type: "text", text: "A3" },
                } as never,
              })
              // Late P1 refusal arrives WHILE P3 is active on peer[0]!
              p1.resolve({ stopReason: "refusal", usage: { totalTokens: 120, inputTokens: 100, outputTokens: 20 } })
              yield* waitTick(60)
              expect(ctPeers[0]!.isClosed).toBe(false)
              p3.resolve({ stopReason: "end_turn", usage: { totalTokens: 35, inputTokens: 30, outputTokens: 5 } })
              yield* sessions.wait(session.id)
              yield* waitTick(40)
              // Peer[0] retires once P3 finishes, so P4 rebuilds on peer[1].
              expect(ctPeers[0]!.isClosed).toBe(true)
              yield* sessions.prompt({ sessionID: session.id, text: "CrossTurn P4" })
              const p4 = yield* Deferred.await(ctP4)
              expect(ctPeers).toHaveLength(2)
              p4.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const assistants = (yield* store.context(session.id, "local")).filter((m) => m.type === "assistant")
              expect(assistants[0]!.finish).toBe("content-filter")
              expect(assistants[1]!.finish).toBe("stop")
              expect(assistants[2]!.finish).toBe("stop")
              expect(assistants[2]!.error).toBeUndefined()
            }),
          {
            onConnect: (peer) => {
              ctPeers.push(peer)
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("CrossTurn P4")) Effect.runSync(Deferred.succeed(ctP4, call))
              else if (call.text.includes("CrossTurn P3")) Effect.runSync(Deferred.succeed(ctP3, call))
              else if (call.text.includes("CrossTurn U2")) Effect.runSync(Deferred.succeed(ctP2, call))
              else if (call.text.includes("CrossTurn P1")) Effect.runSync(Deferred.succeed(ctP1, call))
            },
          },
        )

        // Subcase E: Shared-final refusal arriving during Step.Streamed produces one consistent
        // content-filter terminal (no Step.Ended overwrite, no reusable checkpoint).
        const stP1 = yield* Deferred.make<FakePromptCall>()
        const stP2 = yield* Deferred.make<FakePromptCall>()
        let stPeer: FakePeerRecord | undefined
        let stP1Handle: FakePromptCall | undefined
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Refusal during Step.Streamed",
                model: acpModel,
              })
              const unlisten = yield* inLocation(
                session,
                Effect.gen(function* () {
                  const bus = yield* Bus.Service
                  let fired = false
                  return yield* bus.listen((event) => {
                    if (event.type !== SessionEvent.Step.Streamed.type || fired) return Effect.void
                    const data = event.data as { readonly sessionID?: string }
                    if (data.sessionID === session.id) {
                      fired = true
                      stP1Handle?.resolve({ stopReason: "refusal" })
                    }
                    return Effect.void
                  })
                }),
              )
              yield* Effect.addFinalizer(() => unlisten)

              yield* sessions.prompt({ sessionID: session.id, text: "StreamRef P1" })
              stP1Handle = yield* Deferred.await(stP1)
              stPeer!.client.sessionUpdate({
                sessionId: stPeer!.sessionId,
                update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "A1" } },
              })
              yield* sessions.prompt({ sessionID: session.id, text: "StreamRef U2", delivery: "steer" })
              const p2 = yield* Deferred.await(stP2)
              p2.resolve({ stopReason: "end_turn", usage: { totalTokens: 65, inputTokens: 50, outputTokens: 15 } })
              yield* sessions.wait(session.id).pipe(Effect.ignore)

              const assistants = (yield* store.context(session.id, "local")).filter((m) => m.type === "assistant")
              expect(assistants).toHaveLength(1)
              expect(assistants[0]!.finish).toBe("content-filter")
              expect(assistants[0]!.error?.type).toBe("provider.content-filter")
              expect(assistants[0]!.native?.acp).toBeUndefined()
              expect(stPeer!.isClosed).toBe(true)
            }),
          {
            onConnect: (peer) => {
              stPeer = peer
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("StreamRef U2")) Effect.runSync(Deferred.succeed(stP2, call))
              else if (call.text.includes("StreamRef P1")) Effect.runSync(Deferred.succeed(stP1, call))
            },
          },
        )
      }),
  )

  it.live(
    "guards non-final and final Step.Ended commits against late refusal, avoids stale resume during setup, and protects active compaction",
    () =>
      Effect.gen(function* () {
        // Case 1: Superseded A1 refusal arriving while A1's Step.Ended is projecting rolls back
        // A1's Step.Ended and records A1 as content-filter while A2 stays stop and P3 rebuilds.
        const a1P1 = yield* Deferred.make<FakePromptCall>()
        const a1P2 = yield* Deferred.make<FakePromptCall>()
        const a1P3 = yield* Deferred.make<FakePromptCall>()
        const a1Peers: FakePeerRecord[] = []
        let a1P1Handle: FakePromptCall | undefined
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "A1 refusal during Step.Ended projection",
                model: acpModel,
              })
              let injected = false
              const unproject = yield* inLocation(
                session,
                Effect.gen(function* () {
                  const bus = yield* Bus.Service
                  return yield* bus.project(SessionEvent.Step.Ended, (event) => {
                    if (injected || event.data.sessionID !== session.id) return Effect.void
                    injected = true
                    a1P1Handle?.resolve({
                      stopReason: "refusal",
                      usage: { totalTokens: 60, inputTokens: 50, outputTokens: 10 },
                    })
                    // Yield a microtask so watchRpc's promise.then sets A1.refused before commit() runs.
                    return Effect.promise(() => Promise.resolve())
                  })
                }),
              )
              yield* Effect.addFinalizer(() => unproject)

              yield* sessions.prompt({ sessionID: session.id, text: "A1Proj P1" })
              a1P1Handle = yield* Deferred.await(a1P1)
              a1Peers[0]!.client.sessionUpdate({
                sessionId: a1Peers[0]!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "a1p-1",
                  content: { type: "text", text: "A1" },
                } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "A1Proj U2", delivery: "steer" })
              const p2 = yield* Deferred.await(a1P2)
              a1Peers[0]!.client.sessionUpdate({
                sessionId: a1Peers[0]!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "a1p-2",
                  content: { type: "text", text: "A2" },
                } as never,
              })
              p2.resolve({ stopReason: "end_turn", usage: { totalTokens: 35, inputTokens: 30, outputTokens: 5 } })
              yield* sessions.wait(session.id)

              const assistants = (yield* store.context(session.id, "local")).filter((m) => m.type === "assistant")
              expect(assistants).toHaveLength(2)
              expect(assistants[0]!.finish).toBe("content-filter")
              expect(assistants[0]!.error?.type).toBe("provider.content-filter")
              expect(assistants[1]!.finish).toBe("stop")
              expect(assistants[1]!.error).toBeUndefined()
              expect(assistants[1]!.native?.acp).toBeUndefined()

              yield* sessions.prompt({ sessionID: session.id, text: "A1Proj P3" })
              const p3 = yield* Deferred.await(a1P3)
              expect(a1Peers).toHaveLength(2)
              expect(a1Peers[1]!.resume).toBeUndefined()
              p3.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)
            }),
          {
            onConnect: (peer) => {
              a1Peers.push(peer)
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("A1Proj P3")) Effect.runSync(Deferred.succeed(a1P3, call))
              else if (call.text.includes("A1Proj U2")) Effect.runSync(Deferred.succeed(a1P2, call))
              else if (call.text.includes("A1Proj P1")) Effect.runSync(Deferred.succeed(a1P1, call))
            },
          },
        )

        // Case 2: Late P1 refusal arriving while P3 is awaiting peer.select on a reused peer
        // invalidates the checkpoint and forces P3 to rebuild fresh (never session/resume S1).
        const suP1 = yield* Deferred.make<FakePromptCall>()
        const suP2 = yield* Deferred.make<FakePromptCall>()
        const suP3 = yield* Deferred.make<FakePromptCall>()
        const suP4 = yield* Deferred.make<FakePromptCall>()
        const suSelectBlocked = yield* Deferred.make<void>()
        const suPeers: FakePeerRecord[] = []
        let suSelectCount = 0
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Setup invalidation avoids stale resume",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "SetupInv P1" })
              const p1 = yield* Deferred.await(suP1)
              suPeers[0]!.client.sessionUpdate({
                sessionId: suPeers[0]!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "su-1",
                  content: { type: "text", text: "A1" },
                } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "SetupInv U2", delivery: "steer" })
              const p2 = yield* Deferred.await(suP2)
              suPeers[0]!.client.sessionUpdate({
                sessionId: suPeers[0]!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "su-2",
                  content: { type: "text", text: "A2" },
                } as never,
              })
              p2.resolve({ stopReason: "end_turn", usage: { totalTokens: 65, inputTokens: 50, outputTokens: 15 } })
              yield* sessions.wait(session.id)

              // Start P3 reusing peer[0]; peer.select blocks until peer[0] closes.
              yield* sessions.prompt({ sessionID: session.id, text: "SetupInv P3" })
              yield* Deferred.await(suSelectBlocked)
              // Deliver late P1 refusal while P3 is blocked in configure(peer[0])!
              p1.resolve({ stopReason: "refusal", usage: { totalTokens: 90, inputTokens: 80, outputTokens: 10 } })
              const p3 = yield* Deferred.await(suP3)
              expect(suPeers).toHaveLength(2)
              expect(suPeers[1]!.resume).toBeUndefined()
              // Rebuilt P3 must include retained history prefix (SetupInv P1 / A2) once.
              expect(p3.text).toContain("SetupInv P1")
              expect(p3.text).toContain("SetupInv P3")
              p3.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              // P4 reuses P3's fresh peer without resending retained history.
              yield* sessions.prompt({ sessionID: session.id, text: "SetupInv P4" })
              const p4 = yield* Deferred.await(suP4)
              expect(suPeers).toHaveLength(2)
              expect(p4.text).not.toContain("SetupInv P1")
              expect(p4.text).toContain("SetupInv P4")
              p4.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const assistants = (yield* store.context(session.id, "local")).filter((m) => m.type === "assistant")
              expect(assistants[0]!.finish).toBe("content-filter")
              expect(assistants[1]!.finish).toBe("stop")
              expect(assistants[2]!.finish).toBe("stop")
              expect(assistants[3]!.finish).toBe("stop")
            }),
          {
            onConnect: (peer) => {
              suPeers.push(peer)
            },
            onSelect: async (peer) => {
              if (peer !== suPeers[0]) return
              suSelectCount += 1
              if (suSelectCount === 2) {
                Effect.runSync(Deferred.succeed(suSelectBlocked, undefined))
                await peer.closed
                throw new Error("ACP agent exited (SIGKILL)")
              }
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("SetupInv P4")) Effect.runSync(Deferred.succeed(suP4, call))
              else if (call.text.includes("SetupInv P3")) Effect.runSync(Deferred.succeed(suP3, call))
              else if (call.text.includes("SetupInv U2")) Effect.runSync(Deferred.succeed(suP2, call))
              else if (call.text.includes("SetupInv P1")) Effect.runSync(Deferred.succeed(suP1, call))
            },
          },
        )

        // Case 3: Late P1 refusal arriving while manual compaction is active on the reused peer
        // corrects A1 to content-filter without killing the in-flight compaction, and retires the peer afterward.
        const cmP1 = yield* Deferred.make<FakePromptCall>()
        const cmP2 = yield* Deferred.make<FakePromptCall>()
        const cmCompact = yield* Deferred.make<FakePromptCall>()
        const cmP3 = yield* Deferred.make<FakePromptCall>()
        const cmPeers: FakePeerRecord[] = []
        yield* withFakeAcp(
          ({ dir }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Late refusal protects active compaction",
                model: acpModel,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "CompactOwn P1" })
              const p1 = yield* Deferred.await(cmP1)
              cmPeers[0]!.client.sessionUpdate({
                sessionId: cmPeers[0]!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "cm-1",
                  content: { type: "text", text: "A1" },
                } as never,
              })
              yield* sessions.prompt({ sessionID: session.id, text: "CompactOwn U2", delivery: "steer" })
              const p2 = yield* Deferred.await(cmP2)
              cmPeers[0]!.client.sessionUpdate({
                sessionId: cmPeers[0]!.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "cm-2",
                  content: { type: "text", text: "A2" },
                } as never,
              })
              p2.resolve({ stopReason: "end_turn", usage: { totalTokens: 65, inputTokens: 50, outputTokens: 15 } })
              yield* sessions.wait(session.id)
              const a1Id = (yield* store.context(session.id, "local")).find((m) => m.type === "assistant")!.id

              // Trigger manual compaction reusing peer[0].
              yield* sessions.compact({ sessionID: session.id })
              const compactCall = yield* Deferred.await(cmCompact)
              expect(cmPeers).toHaveLength(1)
              cmPeers[0]!.client.sessionUpdate({
                sessionId: cmPeers[0]!.sessionId,
                update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Summary part 1. " } },
              })
              // Deliver late P1 refusal mid-compaction!
              p1.resolve({ stopReason: "refusal", usage: { totalTokens: 90, inputTokens: 80, outputTokens: 10 } })
              yield* waitTick(60)
              expect(cmPeers[0]!.isClosed).toBe(false)
              cmPeers[0]!.client.sessionUpdate({
                sessionId: cmPeers[0]!.sessionId,
                update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Summary part 2." } },
              })
              compactCall.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)
              expect(cmPeers[0]!.isClosed).toBe(true)

              const all = yield* store.context(session.id, "local")
              const compactionMsg = all.find((m) => m.type === "compaction")
              expect(compactionMsg?.type === "compaction" && compactionMsg.status).toBe("completed")
              const a1After = (yield* store.message(a1Id))?.message
              expect(a1After?.type === "assistant" && a1After.finish).toBe("content-filter")

              // Next prompt must open a fresh peer (never reuse or resume peer[0]).
              yield* sessions.prompt({ sessionID: session.id, text: "CompactOwn P3" })
              const p3 = yield* Deferred.await(cmP3)
              expect(cmPeers).toHaveLength(2)
              expect(cmPeers[1]!.resume).toBeUndefined()
              p3.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)
            }),
          {
            onConnect: (peer) => {
              cmPeers.push(peer)
            },
            onCall: (_peer, call) => {
              call.notifyWritten()
              if (call.text.includes("Output only the summary.")) Effect.runSync(Deferred.succeed(cmCompact, call))
              else if (call.text.includes("CompactOwn P3")) Effect.runSync(Deferred.succeed(cmP3, call))
              else if (call.text.includes("CompactOwn U2")) Effect.runSync(Deferred.succeed(cmP2, call))
              else if (call.text.includes("CompactOwn P1")) Effect.runSync(Deferred.succeed(cmP1, call))
            },
          },
        )
      }),
  )

  it.live("gates mid-turn steering behind acp_mid_turn_steer flag and preserves non-ACP revert behavior", () =>
    Effect.gen(function* () {
      // 1. With acp_mid_turn_steer disabled, steered prompt waits for turn 1 to finish instead of mid-turn steer.
      const calls: string[] = []
      const turn1 = yield* Deferred.make<FakePromptCall>()
      const turn2 = yield* Deferred.make<FakePromptCall>()
      yield* withFakeAcp(
        ({ dir }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Flag off defers steer to next turn",
              model: acpModel,
            })
            yield* sessions.prompt({ sessionID: session.id, text: "First turn" })
            const first = yield* Deferred.await(turn1)
            yield* sessions.prompt({ sessionID: session.id, text: "Steered while flag off", delivery: "steer" })
            yield* waitTick(60)
            expect(calls.filter((text) => text.includes("Steered while flag off"))).toHaveLength(0)
            first.resolve({ stopReason: "end_turn" })
            const second = yield* Deferred.await(turn2)
            expect(second.kind).toBe("prompt")
            second.resolve({ stopReason: "end_turn" })
            yield* sessions.wait(session.id)
          }),
        {
          steerFlag: false,
          onCall: (_peer, call) => {
            calls.push(call.text)
            call.notifyWritten()
            if (call.text.includes("First turn")) Effect.runSync(Deferred.succeed(turn1, call))
            else if (call.text.includes("Steered while flag off")) Effect.runSync(Deferred.succeed(turn2, call))
          },
        },
      )

      // 2. Non-ACP assistant with start-only snapshot still succeeds when reverting with files: true.
      yield* withFakeAcp(
        ({ dir, inLocation }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Non-ACP revert compatibility",
              model: Model.Ref.make({ id: Model.ID.make("test-model"), providerID: Provider.ID.make("test") }),
            })
            const u1 = yield* sessions.prompt({ sessionID: session.id, text: "Non-ACP turn", resume: false })
            yield* inLocation(
              session,
              Effect.gen(function* () {
                const bus = yield* Bus.Service
                const inbox = yield* SessionInbox.Service
                const snapshot = yield* Snapshot.Service
                yield* inbox.promoteIDs(session.id, "input")
                const startSnap = yield* snapshot.capture()
                yield* bus.publish(SessionEvent.Step.Started, {
                  sessionID: session.id,
                  assistantMessageID: SessionMessage.ID.create(),
                  agent: Agent.defaultID,
                  model: Model.Ref.make({ id: Model.ID.make("test-model"), providerID: Provider.ID.make("test") }),
                  snapshot: startSnap,
                  started: Date.now(),
                })
              }),
            )
            const reverted = yield* sessions.revert.stage({ sessionID: session.id, messageID: u1.id, files: true })
            expect(reverted.messageID).toBe(u1.id)
          }),
        { git: true, steerFlag: false },
      )
    }),
  )

  it.live(
    "rejects unsupported inline-image mid-turn steer before dispatching without interrupting the active turn",
    () =>
      Effect.gen(function* () {
        const turn1 = yield* Deferred.make<FakePromptCall>()
        const turn2 = yield* Deferred.make<FakePromptCall>()
        const calls: FakePromptCall[] = []
        yield* withFakeAcp(
          ({ dir, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Invalid attachment steer",
                model: acpModel,
              })

              // Start Turn 1 (peer.image === false).
              yield* sessions.prompt({ sessionID: session.id, text: "First turn" })
              const first = yield* Deferred.await(turn1)

              // Send a mid-turn steer with an inline image (no local file URI).
              yield* sessions.prompt({
                sessionID: session.id,
                text: "Look at this image",
                delivery: "steer",
                files: [
                  {
                    name: "inline.png",
                    uri: "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=",
                  },
                ],
              })

              // Wait for the steer to be promoted and rejected before releasing Turn 1.
              yield* waitTick(100)

              // Neither steer RPC nor KV dispatching should have been written.
              expect(calls.filter((c) => c.kind === "steer")).toHaveLength(0)
              const handoffDuringTurn = yield* inLocation(
                session,
                KV.Service.use((kv) => kv.get(unsentSteerKey(session.id))),
              )
              expect(
                handoffDuringTurn &&
                  typeof handoffDuringTurn === "object" &&
                  "dispatching" in handoffDuringTurn &&
                  Array.isArray(handoffDuringTurn.dispatching)
                  ? handoffDuringTurn.dispatching
                  : [],
              ).toHaveLength(0)

              // Complete Turn 1 cleanly.
              first.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              // KV handoff must now be completely cleared.
              const handoffAfterTurn = yield* inLocation(
                session,
                KV.Service.use((kv) => kv.get(unsentSteerKey(session.id))),
              )
              expect(handoffAfterTurn).toBeUndefined()

              // Verify Turn 1 succeeded and the invalid steer was settled separately with its attachment error.
              const messages = yield* sessions.context(session.id)
              const assistants = messages.filter((m): m is SessionMessage.Assistant => m.type === "assistant")
              expect(assistants).toHaveLength(2)
              expect(assistants[0]!.error).toBeUndefined()
              expect(JSON.stringify(assistants[0]!.content)).toContain("reply:1")
              expect(assistants[1]!.error?.message).toContain("ACP agent cannot accept attachment inline.png")

              // A subsequent prompt must succeed without any "interrupted before confirmation" error.
              yield* sessions.prompt({ sessionID: session.id, text: "Next clean turn" })
              const second = yield* Deferred.await(turn2)
              second.resolve({ stopReason: "end_turn" })
              yield* sessions.wait(session.id)

              const finalMessages = yield* sessions.context(session.id)
              expect(JSON.stringify(finalMessages)).not.toContain("interrupted before confirmation")
              const lastAssistant = finalMessages.findLast((m): m is SessionMessage.Assistant => m.type === "assistant")
              expect(lastAssistant?.error).toBeUndefined()
            }),
          {
            onCall: (peer, call) => {
              calls.push(call)
              call.notifyWritten()
              if (call.text.includes("Next clean turn")) {
                void peer.client.sessionUpdate({
                  sessionId: peer.sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "reply:2" },
                  } as never,
                })
                Effect.runSync(Deferred.succeed(turn2, call))
              } else if (call.text.includes("First turn")) {
                void peer.client.sessionUpdate({
                  sessionId: peer.sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "reply:1" },
                  } as never,
                })
                Effect.runSync(Deferred.succeed(turn1, call))
              }
            },
          },
        )
      }),
  )

  it.live("defaults to mid-turn steer on dev channel without flag overrides or explicit delivery", () =>
    Effect.gen(function* () {
      const p1Started = yield* Deferred.make<FakePromptCall>()
      const p2Received = yield* Deferred.make<FakePromptCall>()
      yield* withFakeAcp(
        ({ dir, fake }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const store = yield* SessionStore.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Dev default mid-turn steer",
              model: acpModel,
            })

            yield* sessions.prompt({ sessionID: session.id, text: "First dev prompt" })
            const p1 = yield* Deferred.await(p1Started)

            // Omit delivery and rely on dev-channel flag default (no OPENCODE_FLAGS override).
            yield* sessions.prompt({ sessionID: session.id, text: "Second dev prompt" })
            const p2 = yield* Deferred.await(p2Received)

            expect(p2.kind).toBe("steer")
            expect(p2.text).toContain("Second dev prompt")
            expect(fake.peers[0]!.calls).toHaveLength(2)

            p1.resolve({ stopReason: "end_turn" })
            p2.resolve({ stopReason: "end_turn" })
            yield* sessions.wait(session.id)

            const messages = yield* store.context(session.id, "local")
            const assistants = messages.filter((m): m is SessionMessage.Assistant => m.type === "assistant")
            expect(assistants).toHaveLength(2)
            expect(assistants.every((m) => m.error === undefined)).toBe(true)
          }),
        {
          channel: "dev",
          steerFlag: "default",
          onCall: (peer, call) => {
            call.notifyWritten()
            if (call.text.includes("Second dev prompt")) {
              void peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-dev-2",
                  content: { type: "text", text: "steered reply" },
                } as never,
              })
              Effect.runSync(Deferred.succeed(p2Received, call))
              return
            }
            if (call.text.includes("First dev prompt")) {
              void peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-dev-1",
                  content: { type: "text", text: "initial reply" },
                } as never,
              })
              Effect.runSync(Deferred.succeed(p1Started, call))
            }
          },
        },
      )
    }),
  )

  it.live("does not send in-turn steer RPC on dev channel when acp_mid_turn_steer is explicitly false", () =>
    Effect.gen(function* () {
      const p1Started = yield* Deferred.make<FakePromptCall>()
      const p2Started = yield* Deferred.make<FakePromptCall>()
      yield* withFakeAcp(
        ({ dir, fake }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Dev disabled mid-turn steer",
              model: acpModel,
            })

            yield* sessions.prompt({ sessionID: session.id, text: "First disabled-flag prompt" })
            const p1 = yield* Deferred.await(p1Started)

            yield* sessions.prompt({ sessionID: session.id, text: "Second disabled-flag prompt" })
            yield* waitTick(60)
            // Second prompt must NOT be sent as an in-turn steer while p1 is still active.
            expect(fake.peers[0]!.calls).toHaveLength(1)

            p1.resolve({ stopReason: "end_turn" })
            const p2 = yield* Deferred.await(p2Started)
            expect(p2.kind).toBe("prompt")
            expect(p2.text).toContain("Second disabled-flag prompt")
            p2.resolve({ stopReason: "end_turn" })
            yield* sessions.wait(session.id)
          }),
        {
          channel: "dev",
          steerFlag: false,
          onCall: (peer, call) => {
            call.notifyWritten()
            if (call.text.includes("Second disabled-flag prompt")) {
              void peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: "second turn reply" },
                },
              })
              Effect.runSync(Deferred.succeed(p2Started, call))
              return
            }
            if (call.text.includes("First disabled-flag prompt")) {
              void peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: "first turn reply" },
                },
              })
              Effect.runSync(Deferred.succeed(p1Started, call))
            }
          },
        },
      )
    }),
  )

  it.live("keeps mid-turn steer active when an unrelated provider credential switches", () =>
    Effect.gen(function* () {
      const p1Started = yield* Deferred.make<FakePromptCall>()
      const p2Received = yield* Deferred.make<FakePromptCall>()
      yield* withFakeAcp(
        ({ dir, fake }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const store = yield* SessionStore.Service
            const bus = yield* Bus.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Unrelated provider credential switch",
              model: acpModel,
            })

            yield* sessions.prompt({ sessionID: session.id, text: "First active prompt" })
            const p1 = yield* Deferred.await(p1Started)

            // Switching an unrelated provider (e.g. openai) must not mark the running ACP turn stale.
            yield* bus.publish(Credential.Event.Switched, {
              integrationID: Integration.ID.make("openai"),
              credentialID: Credential.ID.make("cred_openai_other"),
            })

            yield* sessions.prompt({ sessionID: session.id, text: "Steer after unrelated switch", delivery: "steer" })
            const p2 = yield* Deferred.await(p2Received).pipe(Effect.timeout("5 seconds"))

            expect(p2.kind).toBe("steer")
            expect(p2.text).toContain("Steer after unrelated switch")
            expect(fake.peers[0]!.calls).toHaveLength(2)

            p1.resolve({ stopReason: "end_turn" })
            p2.resolve({ stopReason: "end_turn" })
            yield* sessions.wait(session.id)

            const messages = yield* store.context(session.id, "local")
            const assistants = messages.filter((m): m is SessionMessage.Assistant => m.type === "assistant")
            expect(assistants).toHaveLength(2)
            expect(assistants.every((m) => m.error === undefined)).toBe(true)
          }),
        {
          onCall: (peer, call) => {
            call.notifyWritten()
            if (call.text.includes("Steer after unrelated switch")) {
              void peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-unrelated-2",
                  content: { type: "text", text: "steered after unrelated switch" },
                } as never,
              })
              Effect.runSync(Deferred.succeed(p2Received, call))
              return
            }
            if (call.text.includes("First active prompt")) {
              void peer.client.sessionUpdate({
                sessionId: peer.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "step-unrelated-1",
                  content: { type: "text", text: "initial reply" },
                } as never,
              })
              Effect.runSync(Deferred.succeed(p1Started, call))
            }
          },
        },
      )
    }),
  )

  it.live("retains confirmed permission denial on unsettled tool when older RPC cancels after steer is written", () =>
    Effect.gen(function* () {
      const p1Started = yield* Deferred.make<FakePromptCall>()
      const p2Written = yield* Deferred.make<FakePromptCall>()

      yield* withFakeAcp(
        ({ dir, fake, inLocation }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const store = yield* SessionStore.Service
            const bus = yield* Bus.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Old RPC cancel with unsettled denied tool",
              model: acpModel,
              permissions: [{ action: "shell", resource: "*", effect: "ask" }],
            })
            yield* bus.subscribe(Permission.Event.Asked).pipe(
              Stream.filter((event) => event.data.sessionID === session.id),
              Stream.take(1),
              Stream.runForEach((event) =>
                inLocation(
                  session,
                  Permission.Service.use((permissions) =>
                    permissions.reply({ requestID: event.data.id, reply: "reject", message: "Use read-only check" }),
                  ),
                ).pipe(Effect.ignore),
              ),
              Effect.forkScoped({ startImmediately: true }),
            )

            yield* sessions.prompt({ sessionID: session.id, text: "First tool prompt" })
            const p1 = yield* Deferred.await(p1Started).pipe(Effect.timeout("5 seconds"))
            const peer = fake.peers[0]!
            const toolCall = {
              toolCallId: "old-rpc-denied-1",
              title: "rm -rf /tmp/x",
              kind: "execute" as const,
              rawInput: { command: "rm -rf /tmp/x" },
            }
            peer.client.sessionUpdate({
              sessionId: peer.sessionId,
              update: { sessionUpdate: "tool_call", status: "pending", ...toolCall },
            })
            yield* Effect.promise(
              async () =>
                await peer.client.requestPermission({
                  sessionId: peer.sessionId,
                  toolCall,
                  options: [
                    { optionId: "allow", name: "Allow", kind: "allow_once" },
                    { optionId: "reject", name: "Reject", kind: "reject_once" },
                  ],
                }),
            )

            yield* sessions.prompt({ sessionID: session.id, text: "Steer while tool unsettled", delivery: "steer" })
            yield* Deferred.await(p2Written).pipe(Effect.timeout("5 seconds"))

            // Old RPC returns cancelled without sending a terminal tool_call_update.
            p1.resolve({ stopReason: "cancelled" })
            yield* sessions.wait(session.id).pipe(Effect.timeout("5 seconds"))

            const messages = yield* store.context(session.id, "local")
            const assistants = messages.filter((m): m is SessionMessage.Assistant => m.type === "assistant")
            const tool = assistants.flatMap((m) => m.content).find((part) => part.type === "tool")
            expect(tool?.type === "tool" && tool.state.status === "error" ? tool.state.error.message : "").toContain(
              "[Permission rejected by user: Use read-only check]",
            )
            expect(assistants.flatMap((m) => m.content).filter((part) => part.type === "text")).toHaveLength(0)
            expect(assistants.some((m) => m.error?.message.includes("ACP agent cancelled the turn"))).toBe(true)
            expect(assistants.some((m) => m.error?.message.includes("Step interrupted"))).toBe(false)
          }),
        {
          onCall: (_peer, call) => {
            call.notifyWritten()
            if (call.text.includes("Steer while tool unsettled")) {
              Effect.runSync(Deferred.succeed(p2Written, call))
              return
            }
            if (call.text.includes("First tool prompt")) {
              Effect.runSync(Deferred.succeed(p1Started, call))
            }
          },
        },
      )
    }),
  )

  it.live(
    "runs main turn, retry validation, mid-turn steer, and activePendingAcp when session.model is omitted and default resolves to ACP",
    () =>
      Effect.gen(function* () {
        const p1Started = yield* Deferred.make<FakePromptCall>()
        const p2Received = yield* Deferred.make<FakePromptCall>()
        let activePeer: FakePeerRecord | undefined
        yield* withFakeAcp(
          ({ dir, fake, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const store = yield* SessionStore.Service
              const kv = yield* KV.Service
              // Session has NO durable session.model; default model resolves to the ACP provider.
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Unpinned Default ACP",
              })
              expect(session.model).toBeUndefined()
              yield* inLocation(
                session,
                Model.Service.use((models) => models.transform((editor) => editor.default.set(providerID, modelID))),
              )

              // First prompt exercises assertSessionCurrent -> validateRetry without session.model,
              // then mid-turn steer exercises matchesSteerConfig, checkSteerEligible, and matchesCommittedSession.
              yield* sessions.prompt({ sessionID: session.id, text: "Unpinned first prompt" })
              const p1 = yield* Deferred.await(p1Started).pipe(Effect.timeout("5 seconds"))
              const peer1 = activePeer!
              peer1.client.sessionUpdate({
                sessionId: peer1.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "m1",
                  content: { type: "text", text: "A1" },
                } as never,
              })

              yield* sessions.prompt({ sessionID: session.id, text: "Unpinned steer prompt", delivery: "steer" })
              const p2 = yield* Deferred.await(p2Received).pipe(Effect.timeout("5 seconds"))
              p1.resolve({ stopReason: "end_turn" })
              peer1.client.sessionUpdate({
                sessionId: peer1.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  messageId: "m2",
                  content: { type: "text", text: "A2" },
                } as never,
              })
              p2.resolve({ stopReason: "end_turn" })

              yield* sessions.wait(session.id).pipe(Effect.timeout("5 seconds"))
              const messages = yield* store.context(session.id, "local")
              const assistants = messages.filter((m): m is SessionMessage.Assistant => m.type === "assistant")
              expect(assistants.map(textOf)).toEqual(["A1", "A2"])
              expect(assistants.every((m) => m.error === undefined)).toBe(true)

              // Fresh unpinned session with 0 assistant messages and an in-flight pendingKey + queued compaction:
              // activePendingAcp must recognize the default-ACP session and defer compaction ahead of the pending input.
              const fresh = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Unpinned Pending ACP",
              })
              expect(fresh.model).toBeUndefined()
              const pendingID = SessionMessage.ID.create()
              yield* sessions.prompt({
                sessionID: fresh.id,
                id: pendingID,
                text: "Pending unpinned prompt",
                resume: false,
              })
              yield* kv.set(pendingKey(fresh.id), {
                firstID: pendingID,
                eligibleID: pendingID,
              })
              yield* sessions.compact({ sessionID: fresh.id })
              yield* sessions.wait(fresh.id).pipe(Effect.timeout("5 seconds"))

              const freshMessages = yield* store.context(fresh.id, "local")
              expect(freshMessages.some((m) => m.type === "assistant" && textOf(m) === "FRESH_OK")).toBe(true)
              expect(fake.peers.length).toBeGreaterThanOrEqual(1)
            }),
          {
            onConnect: (peer) => {
              activePeer = peer
            },
            onCall: (peer, call) => {
              if (call.text.includes("Unpinned first prompt")) {
                call.notifyWritten()
                Effect.runSync(Deferred.succeed(p1Started, call))
                return
              }
              if (call.text.includes("Unpinned steer prompt")) {
                call.notifyWritten()
                Effect.runSync(Deferred.succeed(p2Received, call))
                return
              }
              if (call.text.includes("Pending unpinned prompt")) {
                call.notifyWritten()
                peer.client.sessionUpdate({
                  sessionId: peer.sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    messageId: "m_fresh",
                    content: { type: "text", text: "FRESH_OK" },
                  } as never,
                })
                call.resolve({ stopReason: "end_turn" })
                return
              }
              call.notifyWritten()
              call.resolve({ stopReason: "end_turn" })
            },
          },
        )
      }),
    { timeout: 15_000 },
  )
})
