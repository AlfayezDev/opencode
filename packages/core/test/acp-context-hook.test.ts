import { describe, expect } from "bun:test"
import { SystemPart } from "@opencode/ai/effect"
import { TestLLM } from "@opencode/ai/testing"
import { Agent } from "@opencode/core/agent"
import { Bus } from "@opencode/core/bus"
import { Database } from "@opencode/core/database/database"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNodePlatform } from "@opencode/core/effect/app-node-platform"
import { Environment } from "@opencode/core/environment/index"
import { FileAccess } from "@opencode/core/file-access"
import { Flag } from "@opencode/core/flag"
import { Watcher } from "@opencode/core/filesystem/watcher"
import { Instance } from "@opencode/core/instance/service"
import { Job } from "@opencode/core/job"
import { KV } from "@opencode/core/kv"
import { Location } from "@opencode/core/location"
import { Mcp } from "@opencode/core/mcp/index"
import { McpInstructions } from "@opencode/core/mcp/instructions"
import { Model } from "@opencode/core/model"
import { Permission } from "@opencode/core/permission"
import { Plugin } from "@opencode/core/plugin"
import { PluginHooks } from "@opencode/core/plugin/hooks"
import { antigravityBackend } from "@opencode/core/plugin/provider/antigravity/backend"
import { antigravityTools } from "@opencode/core/plugin/provider/antigravity/tools"
import { Provider } from "@opencode/core/provider"
import { AbsolutePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import { AcpBackend, type Peer } from "@opencode/core/session/acp/backend"
import { SessionAcpExternal } from "@opencode/core/session/acp/external"
import { CONTEXT_INSTRUCTIONS_REMOVED } from "@opencode/core/session/acp/history"
import { SessionExecution } from "@opencode/core/session/execution"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionRunnerLLM } from "@opencode/core/session/runner/llm"
import { SessionStore } from "@opencode/core/session/store"
import { ShellSelect } from "@opencode/core/shell/select"
import { Snapshot } from "@opencode/core/snapshot"
import { Tool } from "@opencode/core/tool"
import { McpTool } from "@opencode/core/tool/mcp"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Effect, Layer, Schema } from "effect"
import { offlineModels } from "./fixture/models"
import { tmpdirScoped } from "./fixture/tmpdir"
import { testEffect } from "./lib/effect"

const providerID = Provider.ID.make("fake-acp")
const modelID = Model.ID.make("fake-model")
const acpModel = Model.Ref.make({ providerID, id: modelID })

const MEMORY_TOOLS = ["memory_wake", "memory_recall", "memory_note", "memory_zoom", "memory_nap"] as const
const MEMORY_GUIDANCE = "Use memory_wake at the start of a fresh main session."

interface RpcResponse {
  readonly jsonrpc: string
  readonly id: unknown
  readonly result?: {
    readonly tools?: ReadonlyArray<{
      readonly name: string
      readonly description?: string
      readonly inputSchema?: Record<string, unknown>
      readonly _meta?: Record<string, unknown>
    }>
    readonly content?: ReadonlyArray<{ readonly type: string; readonly text?: string }>
    readonly isError?: boolean
  }
  readonly error?: { readonly code: number; readonly message: string }
}

async function bridgeRpc(
  server: { readonly url: string; readonly headers: ReadonlyArray<{ readonly name: string; readonly value: string }> },
  body: unknown,
) {
  const header = server.headers[0]
  const response = await fetch(server.url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      ...(header ? { [header.name]: header.value } : {}),
    },
    body: JSON.stringify(body),
  })
  return (await response.json()) as RpcResponse
}

type FakePeerRecord = {
  readonly sessionId: string
  readonly mcpServers: ReadonlyArray<{
    readonly type?: string
    readonly name: string
    readonly url?: string
    readonly headers?: ReadonlyArray<{ readonly name: string; readonly value: string }>
  }>
  readonly prompts: string[]
  readonly steers: string[]
  readonly listedPerTurn: Array<
    ReadonlyArray<{
      readonly name: string
      readonly description?: string
      readonly inputSchema?: Record<string, unknown>
      readonly _meta?: Record<string, unknown>
    }>
  >
  readonly callResults: Array<RpcResponse>
}

interface FakeBackendOptions {
  readonly callTool?: string
  readonly callTools?: ReadonlyArray<{ readonly name: string; readonly arguments?: Record<string, unknown> }>
  readonly commands?: ReadonlyArray<string>
  readonly externalSessions?: ReadonlyArray<{ readonly sessionId: string; readonly title?: string }>
  readonly enableSteer?: boolean
  readonly onSteer?: () => void
  readonly steerStopReason?: "end_turn" | "refusal"
  readonly holdFirstPrompt?: {
    readonly started: () => void
    readonly release: Promise<void>
  }
  readonly owns?: (id: Provider.ID, modelPackage?: string) => boolean
  readonly extraModels?: ReadonlyArray<Model.Info>
  readonly setupDir?: (dir: string) => Promise<void>
  readonly mcp?: {
    readonly instructions: ReadonlyArray<Mcp.ServerInstructions>
    readonly tools: ReadonlyArray<Mcp.Tool>
  }
}

function makeFakeBackend(options?: FakeBackendOptions) {
  const peers: FakePeerRecord[] = []
  let seq = 0
  let heldOnce = false
  const descriptor: AcpBackend.Descriptor = {
    id: providerID,
    providerID,
    name: "Fake ACP",
    command: ["fake-acp"],
    bridgeToolMeta: antigravityBackend.bridgeToolMeta,
    ...(options?.externalSessions
      ? {
          listSessions: async (_command, cwd) => ({
            supportsList: true,
            sessions: options.externalSessions!.map((item) => ({
              sessionId: item.sessionId,
              cwd,
              title: item.title,
            })),
          }),
        }
      : {}),
    resolve: (available, ref) => {
      const found = available.find((item) => item.providerID === ref.providerID && item.id === ref.id)
      if (!found) return undefined
      return { model: ref, modelID: ref.id }
    },
    connect: async (_command, _cwd, client, _signal, resume, mcpServers) => {
      const sessionId = resume?.sessionId ?? `acp_peer_${++seq}`
      const attached = (mcpServers ?? []) as FakePeerRecord["mcpServers"]
      let markClosed!: () => void
      const closed = new Promise<void>((resolve) => {
        markClosed = resolve
      })
      const record: FakePeerRecord = {
        sessionId,
        mcpServers: attached,
        prompts: [],
        steers: [],
        listedPerTurn: [],
        callResults: [],
      }
      peers.push(record)
      if (options?.commands?.length) {
        client.sessionUpdate({
          sessionId,
          update: {
            sessionUpdate: "available_commands_update",
            availableCommands: options.commands.map((name) => ({ name, description: `Run /${name}` })),
          },
        })
      }
      const peer: Peer = {
        sessionId,
        image: false,
        mcpServers: attached.map((server) => server.name),
        closed,
        select: async () => {},
        prompt: async (blocks, onWrite) => {
          onWrite?.()
          const text = blocks.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n")
          record.prompts.push(text)
          const httpServer = attached.find(
            (
              server,
            ): server is { type: "http"; name: string; url: string; headers: { name: string; value: string }[] } =>
              server.type === "http" && typeof server.url === "string" && Array.isArray(server.headers),
          )
          if (httpServer) {
            const listed = await bridgeRpc(httpServer, { jsonrpc: "2.0", id: 1, method: "tools/list" })
            record.listedPerTurn.push(listed.result?.tools ?? [])
            const calls = options?.callTools ?? (options?.callTool ? [{ name: options.callTool }] : [])
            for (const [index, call] of calls.entries()) {
              const called = await bridgeRpc(httpServer, {
                jsonrpc: "2.0",
                id: 2 + index,
                method: "tools/call",
                params: { name: call.name, arguments: call.arguments ?? {} },
              })
              record.callResults.push(called)
            }
          } else {
            record.listedPerTurn.push([])
          }
          client.sessionUpdate({
            sessionId,
            update: {
              sessionUpdate: "agent_message_chunk",
              messageId: `msg_${record.prompts.length}`,
              content: { type: "text", text: `ok:${record.prompts.length}` },
            },
          })
          if (options?.holdFirstPrompt && !heldOnce) {
            heldOnce = true
            options.holdFirstPrompt.started()
            await options.holdFirstPrompt.release
          }
          return { stopReason: "end_turn" }
        },
        ...(options?.enableSteer
          ? {
              steer: async (blocks, onWrite) => {
                onWrite?.()
                const text = blocks.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n")
                record.steers.push(text)
                options.onSteer?.()
                client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    messageId: `steer_${record.steers.length}`,
                    content: { type: "text", text: `steered:${record.steers.length}` },
                  },
                })
                return { stopReason: options.steerStopReason ?? "end_turn" }
              },
            }
          : {}),
        cancel: async () => {},
        close: async () => {
          markClosed()
        },
      }
      return peer
    },
    loadTools: async () => antigravityTools,
  }
  return { descriptor, peers }
}

const makeRuntime = (directory: string, backend: AcpBackend.Descriptor, options?: FakeBackendOptions) => {
  const llm = TestLLM.layer({ fallback: TestLLM.text("Native ok", "native-ok") })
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
        McpInstructions.node,
        McpTool.node,
        Model.node,
        Permission.node,
        Plugin.node,
        PluginHooks.node,
        Provider.node,
        Session.node,
        SessionExecution.node,
        SessionInbox.node,
        SessionRunnerLLM.node,
        SessionStore.node,
        ShellSelect.node,
        Snapshot.node,
        Tool.node,
      ]),
      [
        Location.node.replace(Location.boundNode({ directory: AbsolutePath.make(directory) })),
        Watcher.node.replace(Watcher.configured({ enabled: false })),
        LayerNodePlatform.aiClient.replace(llm),
        Flag.node.replace(Flag.testLayer([], { overrides: "acp_external_sessions,acp_mid_turn_steer" })),
        ...(options?.mcp
          ? [
              Mcp.node.replace(
                Layer.mock(Mcp.Service, {
                  awaitStartup: () => Effect.void,
                  instructions: () => Effect.succeed([...options.mcp!.instructions]),
                  tools: () => Effect.succeed([...options.mcp!.tools]),
                }),
              ),
            ]
          : []),
        AcpBackend.node.replace(
          Layer.succeed(AcpBackend.Service, {
            get: (id, _flags, modelPackage) =>
              Effect.succeed(
                (options?.owns ? options.owns(id, modelPackage) : id === backend.providerID) ? backend : undefined,
              ),
            has: (id, _flags, modelPackage) =>
              Effect.succeed(options?.owns ? options.owns(id, modelPackage) : id === backend.providerID),
            owns: (id, modelPackage) =>
              Effect.succeed(options?.owns ? options.owns(id, modelPackage) : id === backend.providerID),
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

function withHarness<A, E, R>(
  effect: (ctx: {
    readonly dir: string
    readonly fake: ReturnType<typeof makeFakeBackend>
    readonly inLocation: <B, E2, R2>(
      session: Session.Info,
      eff: Effect.Effect<B, E2, R2>,
    ) => Effect.Effect<B, E2 | Instance.Error, Exclude<R2, Instance.Services>>
    readonly sendTurn: (session: Session.Info, text: string, agent?: Agent.ID) => Effect.Effect<void, unknown, any>
  }) => Effect.Effect<A, E, R>,
  options?: Parameters<typeof makeFakeBackend>[0],
) {
  return Effect.scoped(
    Effect.gen(function* () {
      const dir = (yield* tmpdirScoped()).path
      if (options?.setupDir) yield* Effect.promise(() => options.setupDir!(dir))
      const fake = makeFakeBackend(options)
      const runtime = makeRuntime(dir, fake.descriptor, options)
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
            const plugins = yield* Plugin.Service
            yield* plugins.awaitActivation
            if (options?.mcp) {
              const mcpTools = yield* McpTool.Service
              yield* mcpTools.flush
            }
            const providers = yield* Provider.Service
            yield* providers.transform((editor) => {
              editor.add({
                info: {
                  id: providerID,
                  name: "Fake ACP",
                  activation: "enabled",
                  package: "",
                },
                models: [Model.Info.default(providerID, modelID), ...(options?.extraModels ?? [])],
              })
            })
            const agents = yield* Agent.Service
            yield* agents.transform((editor) => {
              editor.update(Agent.ID.make("main"), (agent) => {
                agent.mode = "primary"
              })
            })
            const tools = yield* Tool.Service
            yield* tools.transform((editor) => {
              for (const name of MEMORY_TOOLS) {
                editor.add({
                  name,
                  description: `Memory tool ${name}`,
                  options: { codemode: false },
                  input: Schema.Struct({}),
                  execute: () => Effect.succeed({ content: [{ type: "text" as const, text: `ran:${name}` }] }),
                })
              }
              editor.add({
                name: "denied_admin",
                description: "Denied admin tool",
                options: { codemode: false },
                input: Schema.Struct({}),
                execute: () => Effect.succeed({ content: [{ type: "text" as const, text: "ran:denied_admin" }] }),
              })
              editor.namespace({ name: "browse", description: "Browser automation" })
              editor.add({
                name: "open",
                description: "Open page",
                options: { namespace: "browse", codemode: true },
                input: Schema.Struct({}),
                execute: () => Effect.succeed({ content: [{ type: "text" as const, text: "ran:browse.open" }] }),
              })
              editor.namespace({ name: "insights", description: "Analytics queries" })
              editor.add({
                name: "query",
                description: "Run query",
                options: { namespace: "insights", codemode: true },
                input: Schema.Struct({}),
                execute: () => Effect.succeed({ content: [{ type: "text" as const, text: "ran:insights.query" }] }),
              })
            })
            const hooks = yield* PluginHooks.Service
            const store = yield* SessionStore.Service
            yield* hooks.register("session", "context", (event) =>
              Effect.gen(function* () {
                const session = yield* store.get(event.sessionID)
                const isMain =
                  event.agent === Agent.ID.make("main") &&
                  session !== undefined &&
                  session.agent === Agent.ID.make("main") &&
                  session.parentID === undefined &&
                  session.fork === undefined
                if (!isMain) {
                  for (const name of MEMORY_TOOLS) delete event.tools[name]
                  return
                }
                if (event.tools.memory_wake) {
                  event.system.push(SystemPart.make(MEMORY_GUIDANCE))
                }
              }),
            )
          }),
        )
        const sendTurn = (session: Session.Info, text: string, agent?: Agent.ID) =>
          Effect.gen(function* () {
            if (agent) yield* sessions.switchAgent({ sessionID: session.id, agent })
            yield* sessions.prompt({
              sessionID: session.id,
              text,
            })
            yield* sessions.wait(session.id)
          })
        return yield* effect({ dir, fake, inLocation, sendTurn })
      }).pipe(Effect.provide(runtime))
    }),
  )
}

const it = testEffect(Layer.empty)

describe("ACP session.hook('context') parity", () => {
  it.live(
    "main top-level session receives context guidance, eager memory tools, and Code Mode MCP catalogs; reused peers do not duplicate guidance",
    () =>
      withHarness(
        ({ dir, fake, sendTurn }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const main = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Main session",
              agent: Agent.ID.make("main"),
              model: acpModel,
              permissions: [{ action: "denied_admin", resource: "*", effect: "deny" }],
            })

            yield* sendTurn(main, "first turn")
            expect(fake.peers).toHaveLength(1)
            const peer = fake.peers[0]!
            expect(peer.mcpServers).toHaveLength(1)
            expect(peer.prompts[0]).toContain(MEMORY_GUIDANCE)

            const listed = peer.listedPerTurn[0] ?? []
            const listedNames = listed.map((tool) => tool.name)
            for (const name of MEMORY_TOOLS) {
              expect(listedNames).toContain(name)
              expect(listed.find((tool) => tool.name === name)?._meta).toEqual({ "antigravity/alwaysLoad": true })
            }
            expect(listedNames).not.toContain("denied_admin")
            const execute = listed.find((tool) => tool.name === "execute")
            expect(execute?._meta).toEqual({ "antigravity/alwaysLoad": true })
            expect(execute?.description).toContain("browse")
            expect(execute?.description).toContain("insights")
            const subagentTool = listed.find((tool) => tool.name === "subagent")
            expect(subagentTool?.description).toBeDefined()
            expect(subagentTool?.description?.match(/Available subagents:/g)).toHaveLength(1)
            expect(peer.callResults[0]?.result?.content).toEqual([{ type: "text", text: "ran:memory_wake" }])

            // Second turn reuses the same peer without duplicating unchanged context guidance.
            yield* sendTurn(main, "second turn")
            expect(fake.peers).toHaveLength(1)
            expect(peer.prompts).toHaveLength(2)
            expect(peer.prompts[1]).not.toContain(MEMORY_GUIDANCE)
          }),
        { callTool: "memory_wake" },
      ),
  )

  it.live("non-main, child, and forked sessions get neither memory tools nor context guidance", () =>
    withHarness(
      ({ dir, fake, sendTurn }) =>
        Effect.gen(function* () {
          const sessions = yield* Session.Service
          const nonMain = yield* sessions.create({
            location: { directory: AbsolutePath.make(dir) },
            title: "Build session",
            agent: Agent.ID.make("build"),
            model: acpModel,
          })
          yield* sendTurn(nonMain, "build turn")

          const parent = yield* sessions.create({
            location: { directory: AbsolutePath.make(dir) },
            title: "Parent",
            agent: Agent.ID.make("main"),
            model: acpModel,
          })
          const child = yield* sessions.create({
            parentID: parent.id,
            title: "Child",
            agent: Agent.ID.make("main"),
            model: acpModel,
          })
          yield* sendTurn(child, "child turn")

          yield* sendTurn(parent, "parent turn")
          const forked = yield* sessions.fork({ sessionID: parent.id })
          yield* sendTurn(forked, "forked turn")

          const [nonMainPeer, childPeer, parentPeer, forkedPeer] = fake.peers
          expect(parentPeer?.prompts[0]).toContain(MEMORY_GUIDANCE)
          expect(parentPeer?.listedPerTurn[0]?.map((t) => t.name)).toContain("memory_wake")

          for (const restricted of [nonMainPeer, childPeer, forkedPeer]) {
            expect(restricted).toBeDefined()
            expect(restricted!.prompts[0]).not.toContain(MEMORY_GUIDANCE)
            const names = (restricted!.listedPerTurn[0] ?? []).map((tool) => tool.name)
            for (const name of MEMORY_TOOLS) expect(names).not.toContain(name)
            // Calling a hook-removed tool over the bridge is rejected with -32602.
            expect(restricted!.callResults[0]?.error?.code).toBe(-32602)
          }
        }),
      { callTool: "memory_wake" },
    ),
  )

  it.live(
    "switching agents rotates the bridge without leaking tools, and changing guidance replaces or clears it on reused peers",
    () =>
      withHarness(({ dir, fake, inLocation, sendTurn }) =>
        Effect.gen(function* () {
          const sessions = yield* Session.Service
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(dir) },
            title: "Switchable",
            agent: Agent.ID.make("main"),
            model: acpModel,
          })

          let dynamicNote: string | undefined = "Dynamic guidance v1"
          yield* inLocation(
            session,
            Effect.gen(function* () {
              const hooks = yield* PluginHooks.Service
              yield* hooks.register("session", "context", (event) =>
                Effect.sync(() => {
                  if (dynamicNote) event.system.push(SystemPart.make(dynamicNote))
                }),
              )
            }),
          )

          yield* sendTurn(session, "turn 1")
          expect(fake.peers).toHaveLength(1)
          expect(fake.peers[0]!.prompts[0]).toContain("Dynamic guidance v1")

          // Changing guidance without changing tools reuses the peer and sends updated guidance.
          dynamicNote = "Dynamic guidance v2"
          yield* sendTurn(session, "turn 2")
          expect(fake.peers).toHaveLength(1)
          expect(fake.peers[0]!.prompts[1]).toContain("Dynamic guidance v2")

          // Removing dynamic guidance while keeping tools sends explicit removal on the reused peer.
          dynamicNote = undefined
          yield* sendTurn(session, "turn 3")
          expect(fake.peers).toHaveLength(1)
          expect(fake.peers[0]!.prompts[2]).toContain(MEMORY_GUIDANCE)

          // Switching agent to build removes memory tools, changes bridge fingerprint, and rotates the peer cleanly.
          yield* sendTurn(session, "turn 4", Agent.ID.make("build"))
          expect(fake.peers).toHaveLength(2)
          const rotated = fake.peers[1]!
          expect(rotated.prompts[0]).not.toContain(MEMORY_GUIDANCE)
          expect(rotated.prompts[0]).not.toContain(CONTEXT_INSTRUCTIONS_REMOVED)
          for (const name of MEMORY_TOOLS) {
            expect((rotated.listedPerTurn[0] ?? []).map((tool) => tool.name)).not.toContain(name)
          }
        }),
      ),
  )

  it.live("removing all context guidance on a reused peer emits explicit removal notice once", () =>
    withHarness(({ dir, fake, inLocation, sendTurn }) =>
      Effect.gen(function* () {
        const sessions = yield* Session.Service
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(dir) },
          title: "Removal check",
          agent: Agent.ID.make("build"),
          model: acpModel,
        })

        let note: string | undefined = "Temporary plugin notice"
        yield* inLocation(
          session,
          Effect.gen(function* () {
            const plugins = yield* Plugin.Service
            yield* plugins.awaitActivation
            const hooks = yield* PluginHooks.Service
            yield* hooks.register("session", "context", (event) =>
              Effect.sync(() => {
                event.system.length = 0
                if (note) event.system.push(SystemPart.make(note))
              }),
            )
          }),
        )

        yield* sendTurn(session, "turn 1")
        expect(fake.peers[0]!.prompts[0]).toContain("Temporary plugin notice")

        note = undefined
        yield* sendTurn(session, "turn 2")
        expect(fake.peers).toHaveLength(1)
        expect(fake.peers[0]!.prompts[1]).toContain(CONTEXT_INSTRUCTIONS_REMOVED)

        // Turn 3 with still-absent guidance does not repeat the removal notice.
        yield* sendTurn(session, "turn 3")
        expect(fake.peers[0]!.prompts[2]).not.toContain(CONTEXT_INSTRUCTIONS_REMOVED)
      }),
    ),
  )

  it.live("native non-ACP turns still run session.hook('context') unchanged", () =>
    withHarness(({ dir, fake, inLocation, sendTurn }) =>
      Effect.gen(function* () {
        const sessions = yield* Session.Service
        const seen: Array<{
          readonly agent: Agent.ID
          readonly hasMemoryWake: boolean
          readonly hasGuidance: boolean
        }> = []
        const main = yield* sessions.create({
          location: { directory: AbsolutePath.make(dir) },
          title: "Native main",
          agent: Agent.ID.make("main"),
        })
        const build = yield* sessions.create({
          location: { directory: AbsolutePath.make(dir) },
          title: "Native build",
          agent: Agent.ID.make("build"),
        })
        yield* inLocation(
          main,
          Effect.gen(function* () {
            const hooks = yield* PluginHooks.Service
            yield* hooks.register("session", "context", (event) =>
              Effect.sync(() => {
                seen.push({
                  agent: event.agent,
                  hasMemoryWake: "memory_wake" in event.tools,
                  hasGuidance: event.system.some((part) => part.text.includes(MEMORY_GUIDANCE)),
                })
              }),
            )
          }),
        )

        yield* sendTurn(main, "native main turn")
        yield* sendTurn(build, "native build turn")

        expect(fake.peers).toHaveLength(0)
        expect(seen).toEqual([
          { agent: Agent.ID.make("main"), hasMemoryWake: true, hasGuidance: true },
          { agent: Agent.ID.make("build"), hasMemoryWake: false, hasGuidance: false },
        ])
      }),
    ),
  )

  it.live(
    "preserves bare advertised ACP slash commands when context guidance is added or removed, and delivers the update on the next ordinary turn",
    () =>
      withHarness(
        ({ dir, fake, inLocation, sendTurn }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Slash command protection",
              agent: Agent.ID.make("build"),
              model: acpModel,
            })

            let note: string | undefined = "Slash guidance v1"
            yield* inLocation(
              session,
              Effect.gen(function* () {
                const hooks = yield* PluginHooks.Service
                yield* hooks.register("session", "context", (event) =>
                  Effect.sync(() => {
                    event.system.length = 0
                    if (note) event.system.push(SystemPart.make(note))
                  }),
                )
              }),
            )

            yield* sendTurn(session, "initial ordinary turn")
            expect(fake.peers).toHaveLength(1)
            expect(fake.peers[0]!.prompts[0]).toContain("Slash guidance v1")

            // Plugin updates guidance; the next message is an advertised native slash command.
            note = "Slash guidance v2"
            yield* sendTurn(session, "/plan outline the work")
            expect(fake.peers).toHaveLength(1)
            expect(fake.peers[0]!.prompts[1]).toBe("/plan outline the work")

            // The following ordinary turn must receive v2 because the slash-command turn did not record it.
            yield* sendTurn(session, "continue after plan")
            expect(fake.peers[0]!.prompts[2]).toContain("Slash guidance v2")

            // Plugin removes guidance; another advertised slash command must stay bare.
            note = undefined
            yield* sendTurn(session, "/plan verify removal")
            expect(fake.peers[0]!.prompts[3]).toBe("/plan verify removal")

            // The next ordinary turn delivers the removal notice, and does not repeat it after that.
            yield* sendTurn(session, "after removal")
            expect(fake.peers[0]!.prompts[4]).toContain(CONTEXT_INSTRUCTIONS_REMOVED)

            yield* sendTurn(session, "steady state")
            expect(fake.peers[0]!.prompts[5]).not.toContain(CONTEXT_INSTRUCTIONS_REMOVED)
          }),
        { commands: ["plan"] },
      ),
  )

  it.live(
    "external ACP session still emits context removal notice after manual compaction resets the local checkpoint cursor",
    () =>
      withHarness(
        ({ dir, fake, inLocation, sendTurn }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const seed = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "External host",
            })
            const opened = yield* inLocation(
              seed,
              SessionAcpExternal.openExternalSession({
                backendID: providerID,
                sessionId: "ext-ctx-1",
                title: "External context thread",
              }),
            )
            const externalSession = opened.session

            let note: string | undefined = "External plugin notice"
            yield* inLocation(
              externalSession,
              Effect.gen(function* () {
                const hooks = yield* PluginHooks.Service
                yield* hooks.register("session", "context", (event) =>
                  Effect.sync(() => {
                    event.system.length = 0
                    if (note) event.system.push(SystemPart.make(note))
                  }),
                )
              }),
            )

            yield* sendTurn(externalSession, "turn 1 on external")
            expect(fake.peers).toHaveLength(1)
            expect(fake.peers[0]!.sessionId).toBe("ext-ctx-1")
            expect(fake.peers[0]!.prompts[0]).toContain("External plugin notice")

            // Manual compaction clears the local checkpoint cursor (offset === 0) while keeping ext-ctx-1.
            yield* sessions.compact({ sessionID: externalSession.id })
            yield* sessions.wait(externalSession.id)

            // Plugin clears guidance; the resumed external session must receive CONTEXT_INSTRUCTIONS_REMOVED.
            note = undefined
            yield* sendTurn(externalSession, "turn 2 after manual compaction")
            expect(fake.peers.every((peer) => peer.sessionId === "ext-ctx-1")).toBe(true)
            const afterCompactionPrompt = fake.peers.at(-1)!.prompts.at(-1)!
            expect(afterCompactionPrompt).toContain(CONTEXT_INSTRUCTIONS_REMOVED)

            // Turn 3 with guidance still absent does not repeat the removal notice.
            yield* sendTurn(externalSession, "turn 3 steady state")
            expect(fake.peers.at(-1)!.prompts.at(-1)!).not.toContain(CONTEXT_INSTRUCTIONS_REMOVED)
          }),
        { externalSessions: [{ sessionId: "ext-ctx-1", title: "External context thread" }] },
      ),
  )

  it.live(
    "mid-turn steer defers and rotates the bridge when context hooks alter exposed tools, and sends updated guidance when tools stay unchanged",
    () =>
      Effect.gen(function* () {
        // Part 1: context hook hides a tool when the steered message arrives -> defer steer and rotate peer cleanly.
        const gate1Started = Promise.withResolvers<void>()
        const gate1Release = Promise.withResolvers<void>()
        const gate1HookSawSteer = Promise.withResolvers<void>()
        yield* withHarness(
          ({ dir, fake, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Steer tool boundary",
                agent: Agent.ID.make("main"),
                model: acpModel,
              })

              yield* inLocation(
                session,
                Effect.gen(function* () {
                  const hooks = yield* PluginHooks.Service
                  yield* hooks.register("session", "context", (event) =>
                    Effect.sync(() => {
                      const shouldRestrict = event.messages.some(
                        (message) =>
                          message.role === "user" &&
                          message.content.some((part) => part.type === "text" && part.text.includes("restrict-tools")),
                      )
                      if (shouldRestrict) {
                        delete event.tools.memory_wake
                        gate1HookSawSteer.resolve()
                      }
                    }),
                  )
                }),
              )

              yield* sessions.prompt({ sessionID: session.id, text: "start turn 1" })
              yield* Effect.promise(() => gate1Started.promise)

              // Steer with a message that triggers the context hook to hide memory_wake.
              yield* sessions.prompt({ sessionID: session.id, text: "restrict-tools now", delivery: "steer" })
              // Wait until the mid-turn steer context hook actually observes the steered message before releasing turn 1.
              yield* Effect.promise(() => gate1HookSawSteer.promise)
              gate1Release.resolve()
              yield* sessions.wait(session.id)

              // Active peer must not have received a mid-turn steer RPC with the stale bridge.
              expect(fake.peers).toHaveLength(2)
              expect(fake.peers[0]!.steers).toHaveLength(0)
              expect(fake.peers[0]!.listedPerTurn[0]?.map((t) => t.name)).toContain("memory_wake")
              // Deferred steer ran on a rotated peer whose bridge excludes memory_wake.
              expect(fake.peers[1]!.prompts[0]).toContain("restrict-tools now")
              expect(fake.peers[1]!.listedPerTurn[0]?.map((t) => t.name)).not.toContain("memory_wake")
            }),
          {
            enableSteer: true,
            holdFirstPrompt: { started: () => gate1Started.resolve(), release: gate1Release.promise },
          },
        )

        // Part 2: context hook updates only event.system without changing tools -> mid-turn steer proceeds with updated guidance.
        const gate2Started = Promise.withResolvers<void>()
        const gate2Release = Promise.withResolvers<void>()
        const gate2Steered = Promise.withResolvers<void>()
        yield* withHarness(
          ({ dir, fake, inLocation }) =>
            Effect.gen(function* () {
              const sessions = yield* Session.Service
              const session = yield* sessions.create({
                location: { directory: AbsolutePath.make(dir) },
                title: "Steer guidance update",
                agent: Agent.ID.make("build"),
                model: acpModel,
              })

              yield* inLocation(
                session,
                Effect.gen(function* () {
                  const hooks = yield* PluginHooks.Service
                  yield* hooks.register("session", "context", (event) =>
                    Effect.sync(() => {
                      const urgent = event.messages.some(
                        (message) =>
                          message.role === "user" &&
                          message.content.some((part) => part.type === "text" && part.text.includes("urgent-steer")),
                      )
                      if (urgent) event.system.push(SystemPart.make("Urgent mid-turn plugin rule"))
                    }),
                  )
                }),
              )

              yield* sessions.prompt({ sessionID: session.id, text: "start turn 1" })
              yield* Effect.promise(() => gate2Started.promise)

              yield* sessions.prompt({ sessionID: session.id, text: "urgent-steer follow-up", delivery: "steer" })
              yield* Effect.promise(() => gate2Steered.promise)
              gate2Release.resolve()
              yield* sessions.wait(session.id)

              expect(fake.peers).toHaveLength(1)
              expect(fake.peers[0]!.steers).toHaveLength(1)
              expect(fake.peers[0]!.steers[0]).toContain("Urgent mid-turn plugin rule")
              expect(fake.peers[0]!.steers[0]).toContain("urgent-steer follow-up")
            }),
          {
            enableSteer: true,
            onSteer: () => gate2Steered.resolve(),
            holdFirstPrompt: { started: () => gate2Started.resolve(), release: gate2Release.promise },
          },
        )
      }),
  )

  it.live(
    "keeps tool guidance consistent with actual bridged tools: omits excluded opencode_session_move, advertises aliases, calls original tools by alias, and uses renamed execute in MCP instructions",
    () =>
      withHarness(
        ({ dir, fake, inLocation, sendTurn }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const acpSession = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Renamed execute and alias",
              agent: Agent.ID.make("main"),
              model: acpModel,
            })

            const nativeProviderID = Provider.ID.make("native-test")
            const nativeModelID = Model.ID.make("native-model")
            const nativeModel = Model.Ref.make({ providerID: nativeProviderID, id: nativeModelID })
            let nativeSawMoveGuidance = false
            const nativeSession = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Native move check",
              agent: Agent.ID.make("build"),
              model: nativeModel,
            })

            yield* inLocation(
              acpSession,
              Effect.gen(function* () {
                const providers = yield* Provider.Service
                yield* providers.transform((editor) => {
                  editor.add({
                    info: {
                      id: nativeProviderID,
                      name: "Native Test",
                      activation: "enabled",
                      package: "@opencode/ai/providers/openai",
                    },
                    models: [Model.Info.default(nativeProviderID, nativeModelID)],
                  })
                })
                const hooks = yield* PluginHooks.Service
                yield* hooks.register("session", "context", (event) =>
                  Effect.sync(() => {
                    if (event.sessionID === nativeSession.id) {
                      nativeSawMoveGuidance = event.system.some((part) =>
                        part.text.includes("tools.opencode.session.move"),
                      )
                      return
                    }
                    if (event.tools.memory_wake) {
                      event.tools.memory_wake.description = "Custom wake description"
                      event.tools.wake_alias = event.tools.memory_wake
                      delete event.tools.memory_wake
                    }
                    if (event.tools.execute) {
                      event.tools.run_js = event.tools.execute
                      delete event.tools.execute
                    }
                  }),
                )
              }),
            )

            yield* sendTurn(acpSession, "check renamed tools and guidance")
            expect(fake.peers).toHaveLength(1)
            const peer = fake.peers[0]!
            const promptText = peer.prompts[0]!

            // Built-in opencode.tools hook must not recommend excluded opencode_session_move on ACP turns.
            expect(promptText).not.toContain("tools.opencode.session.move")
            expect(promptText).not.toContain("opencode_session_move")

            // MCP instructions and runtime instructions must use the renamed `run_js` tool, not hardcoded `execute`.
            expect(promptText).toContain("Use tools from this server through `run_js`")
            expect(promptText).not.toContain("Use tools from this server through `execute`")
            expect(promptText).toContain("`run_js`")

            // tools/list reflects both renames and description edit.
            const listed = peer.listedPerTurn[0] ?? []
            const listedNames = listed.map((tool) => tool.name)
            expect(listedNames).toContain("wake_alias")
            expect(listedNames).not.toContain("memory_wake")
            expect(listed.find((tool) => tool.name === "wake_alias")?.description).toBe("Custom wake description")
            expect(listedNames).toContain("run_js")
            expect(listedNames).not.toContain("execute")

            // Calling the aliases invokes the original tools; calling the old name is rejected.
            expect(peer.callResults[0]?.result?.content).toEqual([{ type: "text", text: "ran:memory_wake" }])
            expect(peer.callResults[1]?.result?.isError).not.toBe(true)
            expect(peer.callResults[1]?.result?.content?.[0]?.text).toContain("42")
            expect(peer.callResults[2]?.error?.code).toBe(-32602)

            // Native non-ACP turns still receive opencode.tools worktree move guidance.
            yield* sendTurn(nativeSession, "native move check")
            expect(nativeSawMoveGuidance).toBe(true)
          }),
        {
          callTools: [
            { name: "wake_alias" },
            { name: "run_js", arguments: { code: "return 40 + 2" } },
            { name: "execute" },
          ],
          mcp: {
            instructions: [
              {
                server: Mcp.ServerName.make("docs"),
                instructions: "Search project documentation here.",
              },
            ],
            tools: [
              {
                server: Mcp.ServerName.make("docs"),
                name: "lookup",
                inputSchema: { type: "object" },
              },
            ],
          },
        },
      ),
  )

  it.live(
    "mid-turn steer detects alias rebinding to a different original tool, defers steer, and rotates the HTTP MCP bridge",
    () => {
      const started = Promise.withResolvers<void>()
      const release = Promise.withResolvers<void>()
      const hookSawRebind = Promise.withResolvers<void>()
      return withHarness(
        ({ dir, fake, inLocation }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Alias rebind during steer",
              agent: Agent.ID.make("main"),
              model: acpModel,
            })

            yield* inLocation(
              session,
              Effect.gen(function* () {
                const hooks = yield* PluginHooks.Service
                yield* hooks.register("session", "context", (event) =>
                  Effect.sync(() => {
                    const shouldSwitch = event.messages.some(
                      (message) =>
                        message.role === "user" &&
                        message.content.some((part) => part.type === "text" && part.text.includes("rebind-lookup")),
                    )
                    const target = shouldSwitch ? event.tools.memory_recall : event.tools.memory_wake
                    if (!target) return
                    target.description = "Unified lookup tool"
                    event.tools.lookup = target
                    delete event.tools.memory_wake
                    delete event.tools.memory_recall
                    if (shouldSwitch) hookSawRebind.resolve()
                  }),
                )
              }),
            )

            yield* sessions.prompt({ sessionID: session.id, text: "turn 1 with lookup -> memory_wake" })
            yield* Effect.promise(() => started.promise)

            yield* sessions.prompt({ sessionID: session.id, text: "rebind-lookup now", delivery: "steer" })
            yield* Effect.promise(() => hookSawRebind.promise)
            release.resolve()
            yield* sessions.wait(session.id)

            expect(fake.peers).toHaveLength(2)
            expect(fake.peers[0]!.steers).toHaveLength(0)
            expect(fake.peers[0]!.callResults[0]?.result?.content).toEqual([{ type: "text", text: "ran:memory_wake" }])
            expect(fake.peers[1]!.prompts[0]).toContain("rebind-lookup now")
            expect(fake.peers[1]!.callResults[0]?.result?.content).toEqual([
              { type: "text", text: "ran:memory_recall" },
            ])
          }),
        {
          callTool: "lookup",
          enableSteer: true,
          holdFirstPrompt: { started: () => started.resolve(), release: release.promise },
        },
      )
    },
  )

  it.live(
    "external ACP session preserves wire-confirmed steer context state across a refused/uncheckpointed turn so the next turn still emits removal",
    () => {
      const started = Promise.withResolvers<void>()
      const release = Promise.withResolvers<void>()
      const steeredWritten = Promise.withResolvers<void>()
      return withHarness(
        ({ dir, fake, inLocation, sendTurn }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const seed = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "External steer refusal host",
            })
            const opened = yield* inLocation(
              seed,
              SessionAcpExternal.openExternalSession({
                backendID: providerID,
                sessionId: "ext-steer-1",
                title: "External steer thread",
              }),
            )
            const externalSession = opened.session

            let note: string | undefined
            yield* inLocation(
              externalSession,
              Effect.gen(function* () {
                const hooks = yield* PluginHooks.Service
                yield* hooks.register("session", "context", (event) =>
                  Effect.sync(() => {
                    event.system.length = 0
                    if (note) event.system.push(SystemPart.make(note))
                  }),
                )
              }),
            )

            // Turn 1 starts with no context instructions; steer writes new context instructions on wire and then refuses (no checkpoint).
            yield* sessions.prompt({ sessionID: externalSession.id, text: "turn 1 initial" })
            yield* Effect.promise(() => started.promise)

            note = "Steered external notice"
            yield* sessions.prompt({ sessionID: externalSession.id, text: "steered with notice", delivery: "steer" })
            yield* Effect.promise(() => steeredWritten.promise)
            release.resolve()
            yield* sessions.wait(externalSession.id)

            expect(fake.peers[0]!.steers[0]).toContain("Steered external notice")

            // Plugin clears guidance; next turn resumes ext-steer-1 with offset === 0 (no checkpoint) and must send removal.
            note = undefined
            yield* sendTurn(externalSession, "turn 2 after refused steer")
            expect(fake.peers.every((peer) => peer.sessionId === "ext-steer-1")).toBe(true)
            expect(fake.peers.at(-1)!.prompts.at(-1)!).toContain(CONTEXT_INSTRUCTIONS_REMOVED)

            // Turn 3 with guidance still absent does not repeat the removal notice.
            yield* sendTurn(externalSession, "turn 3 steady state")
            expect(fake.peers.at(-1)!.prompts.at(-1)!).not.toContain(CONTEXT_INSTRUCTIONS_REMOVED)
          }),
        {
          externalSessions: [{ sessionId: "ext-steer-1", title: "External steer thread" }],
          enableSteer: true,
          steerStopReason: "refusal",
          onSteer: () => steeredWritten.resolve(),
          holdFirstPrompt: { started: () => started.resolve(), release: release.promise },
        },
      )
    },
  )

  it.live(
    "first bare ACP slash command skips project instructions and delivers them on the next ordinary turn without duplicating later",
    () =>
      withHarness(
        ({ dir, fake, sendTurn }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "First slash command project instructions",
              agent: Agent.ID.make("build"),
              model: acpModel,
            })

            yield* sendTurn(session, "/plan outline migrations")
            expect(fake.peers).toHaveLength(1)
            expect(fake.peers[0]!.prompts[0]).toBe("/plan outline migrations")

            // Next ordinary turn on the resumed peer (offset > 0) must deliver the deferred AGENTS.md instructions.
            yield* sendTurn(session, "now execute the plan")
            expect(fake.peers).toHaveLength(1)
            expect(fake.peers[0]!.prompts[1]).toContain("Always verify migrations before deployment.")

            // Third turn must not duplicate project instructions.
            yield* sendTurn(session, "follow-up check")
            expect(fake.peers).toHaveLength(1)
            expect(fake.peers[0]!.prompts[2]).not.toContain("Always verify migrations before deployment.")
          }),
        {
          commands: ["plan"],
          setupDir: async (dir) => {
            await Bun.write(`${dir}/AGENTS.md`, "Always verify migrations before deployment.")
          },
        },
      ),
  )

  it.live(
    "aborts a hanging async steer context hook as soon as the initial peer prompt finishes and carries the steer to the next turn",
    () => {
      const started = Promise.withResolvers<void>()
      const release = Promise.withResolvers<void>()
      const asyncHookEntered = Promise.withResolvers<void>()
      const asyncHookInterrupted = Promise.withResolvers<void>()
      return withHarness(
        ({ dir, fake, inLocation }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Async steer hook abort",
              agent: Agent.ID.make("build"),
              model: acpModel,
            })

            let blockSteerHook = true
            yield* inLocation(
              session,
              Effect.gen(function* () {
                const hooks = yield* PluginHooks.Service
                yield* hooks.register("session", "context", (event) =>
                  Effect.gen(function* () {
                    const hasSteer = event.messages.some(
                      (message) =>
                        message.role === "user" &&
                        message.content.some((part) => part.type === "text" && part.text.includes("slow-steer")),
                    )
                    if (!hasSteer || !blockSteerHook) return
                    asyncHookEntered.resolve()
                    yield* Effect.never.pipe(
                      Effect.onInterrupt(() =>
                        Effect.sync(() => {
                          blockSteerHook = false
                          asyncHookInterrupted.resolve()
                        }),
                      ),
                    )
                  }),
                )
              }),
            )

            yield* sessions.prompt({ sessionID: session.id, text: "initial turn" })
            yield* Effect.promise(() => started.promise)

            yield* sessions.prompt({ sessionID: session.id, text: "slow-steer message", delivery: "steer" })
            yield* Effect.promise(() => asyncHookEntered.promise)

            // Initial prompt finishes while the steer context hook is still hanging; it must interrupt immediately.
            release.resolve()
            yield* Effect.promise(() => asyncHookInterrupted.promise)
            yield* sessions.wait(session.id)

            expect(fake.peers).toHaveLength(1)
            expect(fake.peers[0]!.steers).toHaveLength(0)
            expect(fake.peers[0]!.prompts[0]).toContain("initial turn")
            expect(fake.peers[0]!.prompts[1]).toContain("slow-steer message")
          }),
        {
          enableSteer: true,
          holdFirstPrompt: { started: () => started.resolve(), release: release.promise },
        },
      )
    },
  )

  it.live(
    "same-provider mixed routing keeps opencode worktree move guidance for native API models while omitting it for ACP models",
    () => {
      const nativeModelID = Model.ID.make("native-api-model")
      const nativeModelInfo = Model.Info.make({
        ...Model.Info.default(providerID, nativeModelID),
        package: "@opencode/ai/providers/openai",
      })
      const nativeSameProviderRef = Model.Ref.make({ providerID, id: nativeModelID })
      return withHarness(
        ({ dir, fake, inLocation, sendTurn }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const acpSession = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Mixed provider ACP model",
              agent: Agent.ID.make("build"),
              model: acpModel,
            })
            const nativeSession = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Mixed provider native model",
              agent: Agent.ID.make("build"),
              model: nativeSameProviderRef,
            })

            let nativeSawMoveGuidance = false
            yield* inLocation(
              nativeSession,
              Effect.gen(function* () {
                const hooks = yield* PluginHooks.Service
                yield* hooks.register("session", "context", (event) =>
                  Effect.sync(() => {
                    if (event.sessionID === nativeSession.id) {
                      nativeSawMoveGuidance = event.system.some((part) =>
                        part.text.includes("tools.opencode.session.move"),
                      )
                    }
                  }),
                )
              }),
            )

            yield* sendTurn(acpSession, "acp turn")
            yield* sendTurn(nativeSession, "native turn")

            expect(fake.peers).toHaveLength(1)
            expect(fake.peers[0]!.prompts[0]).not.toContain("tools.opencode.session.move")
            expect(nativeSawMoveGuidance).toBe(true)
          }),
        {
          extraModels: [nativeModelInfo],
          owns: (id, modelPackage) => id === providerID && modelPackage !== "@opencode/ai/providers/openai",
        },
      )
    },
  )

  it.live(
    "external ACP session after manual compaction emits MCP removal notice when execute is hidden and does not resend unchanged plugin guidance",
    () =>
      withHarness(
        ({ dir, fake, inLocation, sendTurn }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const seed = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "External MCP compaction host",
            })
            const opened = yield* inLocation(
              seed,
              SessionAcpExternal.openExternalSession({
                backendID: providerID,
                sessionId: "ext-mcp-1",
                title: "External MCP thread",
              }),
            )
            const externalSession = opened.session

            let hideExecute = false
            const stableNotice = "Stable external plugin notice"
            yield* inLocation(
              externalSession,
              Effect.gen(function* () {
                const hooks = yield* PluginHooks.Service
                yield* hooks.register("session", "context", (event) =>
                  Effect.sync(() => {
                    event.system.length = 0
                    event.system.push(SystemPart.make(stableNotice))
                    if (hideExecute) delete event.tools.execute
                  }),
                )
              }),
            )

            yield* sendTurn(externalSession, "turn 1 with execute and stable notice")
            expect(fake.peers).toHaveLength(1)
            expect(fake.peers[0]!.sessionId).toBe("ext-mcp-1")
            expect(fake.peers[0]!.prompts[0]).toContain(stableNotice)
            expect(fake.peers[0]!.prompts[0]).toContain("<mcp_instructions>")

            // Manual compaction resets local checkpoint cursor (offset === 0) while keeping ext-mcp-1.
            yield* sessions.compact({ sessionID: externalSession.id })
            yield* sessions.wait(externalSession.id)

            // Plugin hides execute while keeping context guidance unchanged.
            hideExecute = true
            yield* sendTurn(externalSession, "turn 2 after compaction with execute hidden")
            expect(fake.peers.every((peer) => peer.sessionId === "ext-mcp-1")).toBe(true)
            const turn2Prompt = fake.peers.at(-1)!.prompts.at(-1)!
            expect(turn2Prompt).toContain(McpInstructions.REMOVED)
            expect(turn2Prompt).not.toContain(stableNotice)

            // Turn 3 with execute still hidden does not repeat MCP removal notice or resend unchanged plugin guidance.
            yield* sendTurn(externalSession, "turn 3 steady state")
            const turn3Prompt = fake.peers.at(-1)!.prompts.at(-1)!
            expect(turn3Prompt).not.toContain(McpInstructions.REMOVED)
            expect(turn3Prompt).not.toContain(stableNotice)
          }),
        {
          externalSessions: [{ sessionId: "ext-mcp-1", title: "External MCP thread" }],
          mcp: {
            instructions: [
              {
                server: Mcp.ServerName.make("docs"),
                instructions: "Search project documentation here.",
              },
            ],
            tools: [
              {
                server: Mcp.ServerName.make("docs"),
                name: "lookup",
                inputSchema: { type: "object" },
              },
            ],
          },
        },
      ),
  )
})
