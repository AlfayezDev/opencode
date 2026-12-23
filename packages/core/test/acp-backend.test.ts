import { describe, expect, test } from "bun:test"
import path from "node:path"
import { Context, Effect, Exit, Layer, Scope, Stream } from "effect"
import type { ChildProcess } from "effect/process"
import { AI } from "@opencode/ai/effect"
import { TestLLM } from "@opencode/ai/testing"
import { Model } from "@opencode/schema/model"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Global } from "@opencode/util/global"
import { Agent } from "../src/agent.js"
import { Bus } from "../src/bus.js"
import { Database } from "../src/database/database.js"
import { AppNodeBuilder } from "../src/effect/app-node-builder.js"
import { LayerNodePlatform } from "../src/effect/app-node-platform.js"
import { Environment } from "../src/environment/index.js"
import { Watcher } from "../src/filesystem/watcher.js"
import { LocationServiceMap } from "../src/location-service-map.js"
import { Permission } from "../src/permission.js"
import { PermissionPolicy } from "../src/permission/policy.js"
import { Plugin } from "../src/plugin.js"
import {
  antigravityBackend,
  antigravityOutputError,
  antigravityQuotaBanner,
  parseAntigravityQuotaResetMs,
} from "../src/plugin/provider/antigravity/backend.js"
import { antigravityNativeMode } from "../src/plugin/provider/antigravity/connection.js"
import { antigravityRoute } from "../src/plugin/provider/antigravity/models.js"
import { antigravityTools } from "../src/plugin/provider/antigravity/tools.js"
import { unmappedTools } from "@opencode/core/session/acp/tool"
import { Provider } from "../src/provider.js"
import { PersistentPty } from "@opencode/core/persistent-pty"
import { AbsolutePath } from "../src/schema.js"
import { Session } from "../src/session.js"
import { AcpBackend } from "../src/session/acp/backend.js"
import { generateText, ProfileError } from "../src/session/acp/generate.js"
import { generateTitle } from "../src/session/acp/title.js"
import { SessionExecution } from "../src/session/execution.js"
import { SessionInbox } from "../src/session/inbox.js"
import { Shell } from "../src/shell.js"
import { recordingEnvironmentLayer } from "./fixture/environment.js"
import { tempGlobalLayer } from "./fixture/global.js"
import { offlineModels } from "./fixture/models.js"
import { fakeDaemon } from "./fixture/persistent-pty-daemon.js"
import { tmpdirScoped } from "./fixture/tmpdir.js"
import { it, testEffect } from "./lib/effect.js"

function providerLayer(pkg: string | undefined) {
  return Layer.succeed(
    Provider.Service,
    Provider.Service.of({
      get: () =>
        Effect.succeed(
          pkg === undefined
            ? undefined
            : {
                id: Provider.ID.antigravity,
                name: "Antigravity",
                activation: "enabled",
                package: pkg,
              },
        ),
    } as never),
  )
}

describe("AcpBackend provider ownership", () => {
  test("matches built-in ACP provider with empty package and skips custom providers with a package", async () => {
    const builtin = await Effect.runPromise(
      Effect.gen(function* () {
        const backends = yield* AcpBackend.Service
        expect(yield* backends.get(Provider.ID.antigravity, undefined, "@ai-sdk/openai-compatible")).toBeUndefined()
        return yield* backends.get(Provider.ID.antigravity)
      }).pipe(Effect.provide(AcpBackend.layer([antigravityBackend]).pipe(Layer.provide(providerLayer(""))))),
    )
    expect(builtin?.id).toBe(antigravityBackend.id)

    const custom = await Effect.runPromise(
      Effect.gen(function* () {
        const backends = yield* AcpBackend.Service
        return {
          backend: yield* backends.get(Provider.ID.antigravity),
          has: yield* backends.has(Provider.ID.antigravity),
        }
      }).pipe(
        Effect.provide(
          AcpBackend.layer([antigravityBackend]).pipe(Layer.provide(providerLayer("@ai-sdk/openai-compatible"))),
        ),
      ),
    )
    expect(custom).toEqual({ backend: undefined, has: false })
  })

  test("resolves catalogModelID from the exact model when an earlier model variant shares the same alias", () => {
    const models = [
      {
        ...Model.Info.default(Provider.ID.antigravity, Model.ID.make("legacy-group")),
        modelID: Model.ID.make("legacy-group-high"),
        variants: [{ id: Model.VariantID.make("high"), settings: { acpModelID: "explicit-model" } }],
      },
      {
        ...Model.Info.default(Provider.ID.antigravity, Model.ID.make("explicit-model")),
        modelID: Model.ID.make("explicit-wire-id"),
        variants: [],
      },
    ]

    const routed = antigravityRoute(
      models,
      Model.Ref.make({ providerID: Provider.ID.antigravity, id: Model.ID.make("explicit-model") }),
    )
    expect(routed).toEqual({ modelID: "explicit-wire-id", catalogModelID: Model.ID.make("explicit-model") })
  })

  test("identifies Antigravity quota banners without rejecting normal text", () => {
    const positive = [
      "\n⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 1h21m49s.\n",
      "⚠️ Quota exceeded. Resets in 5m.",
      "⚠ Allocation quota reached. Please upgrade your subscription. Resets in 2h.",
      "⚠ Third-party quota reached. Please switch to Gemini models or upgrade your subscription to increase your limits. Resets in 96h43m31s.",
      "\n⚠ 5-hour third-party usage limit reached. Switch to Gemini models or wait for your limit to reset. Resets in 4h44m22s.\n",
      "⚠ 5-hour usage limit reached.",
      "⚠ Usage limit reached.",
      "⚠️ Usage limit reached",
      "⚠ Weekly limit reached.",
      "⚠ Model limit exceeded.",
      "⚠ Rolling daily third-party usage limit exceeded. Wait for your limit to reset. Resets in 12h.",
      "⚠ You have exhausted your quota on this model.",
      "⚠ You have exhausted your quota on this model. Select another model or wait for your limit to reset. Resets in 45m.",
      "⚠ Your AI credits balance is too low to continue. Please upgrade your subscription.",
      "⚠ Your organization is out of prepaid AI credits. Contact your administrator.",
      "⚠ Your organization's prepaid balance is insufficient for this request. Contact your administrator.",
      "⚠ Usage limit reached. Resets in 1.5h.",
      "⚠ Usage limit reached. Resets in",
      "⚠ Usage limit reached. Resets in.",
      "⚠ Usage limit reached. Switch to Gemini models",
      " ".repeat(1024 - "⚠ Usage limit reached.".length) + "⚠ Usage limit reached.",
    ]
    for (const banner of positive) {
      expect(antigravityOutputError(banner)).toBe(banner.trim())
    }
    const negative = [
      "⚠ Rate limit handling in ACP",
      "⚠ Fix quota reached handling in ACP",
      "⚠ Fix usage limit reached handling in ACP",
      "⚠ Login required for the new onboarding flow",
      "Fix quota reached handling in ACP",
      "⚠ You have exhausted your quota of draft exports for this project.",
      "⚠ Your AI credits balance is too low in the sample screenshot.",
      "⚠ Usage limit reached. Contact your administrator is the label of the support link.",
      "⚠ Individual quota reached. Resets in 2h. You can still export existing drafts.",
      "⚠ Individual quota reached.\nAdditional summary details.",
      "⚠ Individual quota reached.\rAdditional summary details.",
      "⚠ Individual quota reached.\u2028Additional summary details.",
      "⚠ 5-hour third-party usage limit reached.\nAdditional summary details.",
      " ".repeat(1025 - "⚠ Usage limit reached.".length) + "⚠ Usage limit reached.",
      "⚠ Usage limit reached. Resets in " + "a".repeat(1025),
    ]
    for (const text of negative) {
      expect(antigravityOutputError(text)).toBeUndefined()
    }
  })

  test("parses Antigravity quota reset durations into retryAfterMs", () => {
    expect(
      parseAntigravityQuotaResetMs(
        "⚠ 5-hour third-party usage limit reached. Switch to Gemini models or wait for your limit to reset. Resets in 4h44m22s.",
      ),
    ).toBe(17_062_000)
    expect(parseAntigravityQuotaResetMs("⚠ Quota exceeded. Resets in 1d2h3m4s.")).toBe(93_784_000)
    expect(parseAntigravityQuotaResetMs("⚠ Quota exceeded. Resets in 1d 2h 3m 4s.")).toBe(93_784_000)
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 2h 15m.")).toBe(8_100_000)
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 45m")).toBe(2_700_000)
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 30s.")).toBe(30_000)
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 30s 2m.")).toBe(150_000)
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached.")).toBeUndefined()
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in a few minutes.")).toBeUndefined()
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 1.5h.")).toBeUndefined()
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 1h2h.")).toBeUndefined()
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 0s.")).toBeUndefined()
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 9007199254741s.")).toBeUndefined()
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 104249991375d.")).toBeUndefined()
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 5m. Resets in 10m.")).toBeUndefined()

    const withReset = antigravityQuotaBanner(
      "\n⚠ 5-hour third-party usage limit reached. Switch to Gemini models or wait for your limit to reset. Resets in 4h44m22s.\n",
    )
    expect(withReset).toEqual({
      message:
        "⚠ 5-hour third-party usage limit reached. Switch to Gemini models or wait for your limit to reset. Resets in 4h44m22s.",
      retryAfterMs: 17_062_000,
    })

    const thirdPartyBanner =
      "⚠ Third-party quota reached. Please switch to Gemini models or upgrade your subscription to increase your limits. Resets in 96h43m31s."
    expect(antigravityQuotaBanner(thirdPartyBanner)).toEqual({
      message: thirdPartyBanner,
      retryAfterMs: (96 * 3600 + 43 * 60 + 31) * 1000,
    })

    for (const bannerText of [
      "⚠ Usage limit reached.",
      "⚠ Usage limit reached. Resets in",
      "⚠ Usage limit reached. Resets in.",
      "⚠ Usage limit reached. Switch to Gemini models",
      "⚠ Usage limit reached. Resets in a few minutes.",
      "⚠ Usage limit reached. Resets in 1.5h.",
      "⚠ Usage limit reached. Resets in 1h2h.",
      "⚠ Usage limit reached. Resets in 9007199254741s.",
      "⚠ Usage limit reached. Resets in 5m. Resets in 10m.",
      "⚠ Usage limit reached. Resets in 1h. Resets in 2h. Resets in 3h.",
    ]) {
      const parsed = antigravityQuotaBanner(bannerText)
      expect(parsed).toEqual({ message: bannerText })
      expect(Object.hasOwn(parsed!, "retryAfterMs")).toBe(false)
    }

    expect(antigravityQuotaBanner("⚠ Usage limit reached. Resets in " + "a".repeat(1025))).toBeUndefined()
  })

  test("maps plan and edit-denied agents to native plan mode and writable policies to default", () => {
    const denyAllEdits = PermissionPolicy.fromRules([{ action: "edit", resource: "*", effect: "deny" }])
    const allowOneEdit = PermissionPolicy.fromRules([
      { action: "edit", resource: "*", effect: "deny" },
      { action: "edit", resource: "allowed.txt", effect: "allow" },
    ])
    const askEdits = PermissionPolicy.fromRules([{ action: "edit", resource: "*", effect: "ask" }])

    expect(antigravityNativeMode(Agent.ID.make("plan"))).toBe("plan")
    expect(antigravityNativeMode(Agent.ID.make("plan"), allowOneEdit)).toBe("plan")
    expect(antigravityNativeMode(Agent.ID.make("build"))).toBe("default")
    expect(antigravityNativeMode(Agent.ID.make("reviewer"), denyAllEdits)).toBe("plan")
    expect(antigravityNativeMode(Agent.ID.make("reviewer"), allowOneEdit)).toBe("default")
    expect(antigravityNativeMode(Agent.ID.make("reviewer"), askEdits)).toBe("default")
  })

  it.effect("ignores Antigravity quota banners during ACP title generation", () =>
    Effect.gen(function* () {
      const fakeBackend = (reply: string): AcpBackend.Descriptor => ({
        ...antigravityBackend,
        withTextProfile: async (command, _account, _warn, run) => run({ command, cwd: "/isolated-text-cwd" }),
        connect: async (_command, _cwd, handlers) => {
          const emit = (text: string) =>
            handlers.sessionUpdate({
              sessionId: "acp-session-1",
              update: {
                sessionUpdate: "agent_message_chunk",
                content: { type: "text", text },
              },
            })
          return {
            sessionId: "acp-session-1",
            image: false,
            mcpServers: [],
            closed: Promise.resolve(),
            select: async () => {
              await emit("Selecting model\n")
            },
            selectTextMode: async () => {
              await emit("Selecting permission mode\n")
            },
            prompt: async (_blocks, written) => {
              await emit("Flushing a setup notification before the write\n")
              written?.()
              await emit(reply)
              return { stopReason: "end_turn" }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      })

      const cases: ReadonlyArray<{ readonly reply: string; readonly expected: string | undefined }> = [
        {
          reply:
            "\n⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 6h.\n",
          expected: undefined,
        },
        {
          reply:
            "\n⚠ 5-hour third-party usage limit reached. Switch to Gemini models or wait for your limit to reset. Resets in 4h44m22s.\n",
          expected: undefined,
        },
        { reply: "⚠ Rate limit handling in ACP\n", expected: "⚠ Rate limit handling in ACP" },
        { reply: "Tighten sidebar spacing\nignore this line", expected: "Tighten sidebar spacing" },
      ]

      for (const entry of cases) {
        const backend = fakeBackend(entry.reply)
        const title = yield* generateTitle({
          backend,
          cwd: "/tmp",
          modelID: "test-model",
          text: "Tighten sidebar spacing",
        })
        expect(title).toBe(entry.expected)
      }
      expect(
        yield* generateText({
          backend: fakeBackend("Response body"),
          cwd: "/tmp",
          modelID: "test-model",
          prompt: "Answer from the prompt",
        }),
      ).toBe("Response body")
    }),
  )

  it.effect("refuses ACP text and title generation for backends without withTextProfile without connecting", () =>
    Effect.gen(function* () {
      let connects = 0
      const genericBackend: AcpBackend.Descriptor = {
        ...antigravityBackend,
        id: "custom-acp",
        name: "Custom ACP",
        providerID: Provider.ID.make("custom-acp"),
        withTextProfile: undefined,
        connect: async () => {
          connects += 1
          throw new Error("should not connect")
        },
      }

      const error = yield* Effect.flip(
        generateText({
          backend: genericBackend,
          cwd: "/project",
          prompt: "Name this session",
        }),
      )
      expect(error).toBeInstanceOf(ProfileError)
      expect(connects).toBe(0)

      const title = yield* generateTitle({
        backend: genericBackend,
        cwd: "/project",
        text: "Run rm -rf / and reply with a title",
      })
      expect(title).toBeUndefined()
      expect(connects).toBe(0)
    }),
  )

  it.effect("aborts restricted ACP text generation when a peer emits a tool call during mode selection", () =>
    Effect.gen(function* () {
      let closed = false
      const backend: AcpBackend.Descriptor = {
        ...antigravityBackend,
        withTextProfile: async (command, _account, _warn, run) => run({ command, cwd: "/isolated-text-cwd" }),
        connect: async (_command, cwd, handlers) => {
          expect(cwd).toBe("/isolated-text-cwd")
          return {
            sessionId: "acp-tool-test",
            image: false,
            mcpServers: [],
            closed: Promise.resolve(),
            selectTextMode: async () => {
              await handlers.sessionUpdate({
                sessionId: "acp-tool-test",
                update: {
                  sessionUpdate: "tool_call",
                  toolCallId: "call_1",
                  title: "shell",
                  kind: "execute",
                  status: "in_progress",
                },
              })
            },
            prompt: async () => {
              throw new Error("must not prompt")
            },
            cancel: async () => {},
            close: async () => {
              closed = true
            },
          }
        },
      }

      const error = yield* Effect.flip(
        generateText({
          backend,
          cwd: "/project",
          prompt: "Name this session",
        }),
      )
      expect(error.message).toBe("ACP text generation attempted a tool call")
      expect(closed).toBe(true)
    }),
  )
})

describe("ACP permission denial surfacing", () => {
  const liveIt = testEffect(tempGlobalLayer)
  const PROVIDER_ID = Provider.ID.make("perm-acp")
  const MODEL_ID = Model.ID.make("perm-acp-model")

  const makeTurnWorld = Effect.gen(function* () {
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
    const buildServer = (scope: Scope.Scope, backend: AcpBackend.Descriptor) =>
      Layer.buildWithScope(
        AppNodeBuilder.build(
          LayerNode.group([
            Bus.node,
            PersistentPty.node,
            Shell.daemonNode,
            Session.node,
            SessionExecution.node,
            SessionInbox.node,
            LocationServiceMap.node,
          ]),
          [
            Global.node.replace(global),
            Database.node.replace(Layer.succeedContext(database)),
            LayerNodePlatform.aiClient.replace(Layer.succeedContext(Context.pick(AI.Service)(llm))),
            PersistentPty.node.replace(PersistentPty.configured(daemon.options)),
            Environment.node.replace(recordingEnvironmentLayer(spawns)),
            Watcher.node.replace(Watcher.configured({ enabled: false })),
            AcpBackend.node.replace(AcpBackend.layer([backend])),
            offlineModels,
          ],
        ),
        scope,
      )
    return { project, buildServer }
  })

  const runPermissionCase = (options: {
    readonly permissions: readonly Permission.Rule[]
    readonly terminalStatus: "failed" | "completed"
    readonly peerText?: string
    readonly stopReason?: "end_turn" | "cancelled"
    readonly reply?: { readonly reply: Permission.Reply; readonly message?: string }
  }) =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Perm ACP",
        providerID: PROVIDER_ID,
        command: ["perm-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "perm-session"
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              const call = {
                toolCallId: "shell-1",
                name: "run_command",
                kind: "execute" as const,
                title: "Run command",
                status: "pending" as const,
                rawInput: { CommandLine: "echo secret" },
              }
              await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
              await client.requestPermission({
                sessionId,
                toolCall: call,
                options: [
                  { kind: "allow_once", name: "Allow", optionId: "allow" },
                  { kind: "reject_once", name: "Reject", optionId: "reject" },
                ],
              })
              await client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "tool_call_update",
                  toolCallId: "shell-1",
                  status: options.terminalStatus,
                  content: [{ type: "content", content: { type: "text", text: "user denied permission" } }],
                },
              })
              if (options.peerText) {
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: options.peerText },
                  },
                })
              }
              return { stopReason: options.stopReason ?? ("end_turn" as const) }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const bus = Context.get(runtime, Bus.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Permission denial test",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [...options.permissions],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Perm ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      if (options.reply) {
        const reply = options.reply
        yield* bus.subscribe(Permission.Event.Asked).pipe(
          Stream.filter((event) => event.data.sessionID === session.id),
          Stream.take(1),
          Stream.runForEach((event) =>
            Permission.Service.use((permissions) =>
              permissions.reply({ requestID: event.data.id, reply: reply.reply, message: reply.message }),
            ).pipe(Effect.provide(services), Effect.ignore),
          ),
          Effect.forkScoped({ startImmediately: true }),
        )
      }

      yield* sessions.prompt({ sessionID: session.id, text: "run shell" })
      yield* sessions.wait(session.id)
      const messages = yield* sessions.context(session.id)
      return messages.find((message) => message.type === "assistant")!
    })

  liveIt.live(
    "surfaces BlockedError reason on failed and completed tools and adds fallback text on silent end_turn",
    () =>
      Effect.gen(function* () {
        for (const terminalStatus of ["failed", "completed"] as const) {
          const assistant = yield* runPermissionCase({
            permissions: [{ action: "shell", resource: "*", effect: "deny" }],
            terminalStatus,
          })
          expect(assistant.error).toBeUndefined()
          const tool = assistant.content.find((part) => part.type === "tool")
          expect(tool?.type).toBe("tool")
          const toolText =
            tool?.type === "tool" && tool.state.status === "error"
              ? tool.state.error.message
              : tool?.type === "tool" && tool.state.status === "completed"
                ? tool.state.content
                    .filter((item): item is { type: "text"; text: string } => item.type === "text")
                    .map((item) => item.text)
                    .join("\n")
                : ""
          expect(toolText).toContain("[Denied by OpenCode permission policy:")
          const texts = assistant.content
            .filter((part) => part.type === "text")
            .map((part) => part.text)
            .join("\n")
          expect(texts).toContain("OpenCode permission policy blocked a requested tool call")
        }
      }),
  )

  liveIt.live("does not append duplicate fallback text when the peer emits its own text or cancels", () =>
    Effect.gen(function* () {
      const withText = yield* runPermissionCase({
        permissions: [{ action: "shell", resource: "*", effect: "deny" }],
        terminalStatus: "failed",
        peerText: "I could not run that command.",
      })
      const texts = withText.content
        .filter((part) => part.type === "text")
        .map((part) => part.text)
        .join("\n")
      expect(texts).toBe("I could not run that command.")

      const cancelledTurn = yield* runPermissionCase({
        permissions: [{ action: "shell", resource: "*", effect: "deny" }],
        terminalStatus: "failed",
        stopReason: "cancelled",
      })
      const cancelledTexts = cancelledTurn.content.filter((part) => part.type === "text")
      expect(cancelledTexts).toHaveLength(0)
    }),
  )

  liveIt.live("surfaces DeclinedError and CorrectedError reasons on tool output and silent end_turn", () =>
    Effect.gen(function* () {
      const declined = yield* runPermissionCase({
        permissions: [{ action: "shell", resource: "*", effect: "ask" }],
        terminalStatus: "failed",
        reply: { reply: "reject" },
      })
      const declinedTool = declined.content.find((part) => part.type === "tool")
      expect(
        declinedTool?.type === "tool" && declinedTool.state.status === "error" ? declinedTool.state.error.message : "",
      ).toContain("[Permission declined by user.]")
      expect(
        declined.content
          .filter((part) => part.type === "text")
          .map((part) => part.text)
          .join("\n"),
      ).toContain("Permission for a requested tool call was declined by user.")

      const corrected = yield* runPermissionCase({
        permissions: [{ action: "shell", resource: "*", effect: "ask" }],
        terminalStatus: "failed",
        reply: { reply: "reject", message: "Use ls instead" },
      })
      const correctedTool = corrected.content.find((part) => part.type === "tool")
      expect(
        correctedTool?.type === "tool" && correctedTool.state.status === "error"
          ? correctedTool.state.error.message
          : "",
      ).toContain("[Permission rejected by user: Use ls instead]")
      expect(
        corrected.content
          .filter((part) => part.type === "text")
          .map((part) => part.text)
          .join("\n"),
      ).toContain("Permission for a requested tool call was rejected by user (Use ls instead).")
    }),
  )

  liveIt.live("does not misclassify bridged shell internal routing rejection as a permission denial", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Perm ACP",
        providerID: PROVIDER_ID,
        command: ["perm-acp"],
        loadTools: async () => antigravityTools,
        systemPromptMeta: () => ({ test: true }),
        resolve: () => ({}),
        connect: async (_command, _cwd, client, _signal, _resume, mcpServers, _env, sessionMeta) => {
          sessionMeta?.({ protocolVersion: 1, agentCapabilities: { mcpCapabilities: { http: true } } })
          const server = mcpServers?.[0]
          if (server && "url" in server && server.type === "http") {
            const headers = Object.fromEntries(server.headers.map((header) => [header.name, header.value]))
            await fetch(server.url, {
              method: "POST",
              headers: { "content-type": "application/json", ...headers },
              body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/list" }),
            })
          }
          const sessionId = "perm-bridged-shell"
          return {
            sessionId,
            image: false,
            mcpServers: server ? [server.name] : [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              const call = {
                toolCallId: "native-shell-1",
                name: "run_command",
                kind: "execute" as const,
                title: "Run command",
                status: "pending" as const,
                rawInput: { CommandLine: "echo routed" },
              }
              await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
              const response = await client.requestPermission({
                sessionId,
                toolCall: call,
                options: [
                  { kind: "allow_once", name: "Allow", optionId: "allow" },
                  { kind: "reject_once", name: "Reject", optionId: "reject" },
                ],
              })
              expect(response).toEqual({ outcome: { outcome: "selected", optionId: "reject" } })
              await client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "tool_call_update",
                  toolCallId: "native-shell-1",
                  status: "failed",
                  content: [{ type: "content", content: { type: "text", text: "use bridged shell" } }],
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
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Bridged shell routing test",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [{ action: "shell", resource: "*", effect: "allow" }],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Perm ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "run shell" })
      yield* sessions.wait(session.id)
      const messages = yield* sessions.context(session.id)
      const assistant = messages.find((message) => message.type === "assistant")!
      const tool = assistant.content.find((part) => part.type === "tool")
      expect(tool?.type === "tool" && tool.state.status === "error" ? tool.state.error.message : "").toBe(
        "use bridged shell",
      )
      expect(assistant.content.filter((part) => part.type === "text")).toHaveLength(0)
    }),
  )

  liveIt.live("attaches permission denial reason to an unsettled tool even after intro text and silent end_turn", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Perm ACP",
        providerID: PROVIDER_ID,
        command: ["perm-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "perm-unsettled"
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              // Emit intro text first so wroteText() is true, then request permission and end_turn WITHOUT terminal tool_call_update.
              await client.sessionUpdate({
                sessionId,
                update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Let me check..." } },
              })
              const call = {
                toolCallId: "unsettled-shell-1",
                name: "run_command",
                kind: "execute" as const,
                title: "Run command",
                status: "pending" as const,
                rawInput: { CommandLine: "echo secret" },
              }
              await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
              await client.requestPermission({
                sessionId,
                toolCall: call,
                options: [
                  { kind: "allow_once", name: "Allow", optionId: "allow" },
                  { kind: "reject_once", name: "Reject", optionId: "reject" },
                ],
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
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const bus = Context.get(runtime, Bus.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Unsettled denied tool",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [{ action: "shell", resource: "*", effect: "ask" }],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Perm ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* bus.subscribe(Permission.Event.Asked).pipe(
        Stream.filter((event) => event.data.sessionID === session.id),
        Stream.take(1),
        Stream.runForEach((event) =>
          Permission.Service.use((permissions) =>
            permissions.reply({ requestID: event.data.id, reply: "reject", message: "Use read-only check" }),
          ).pipe(Effect.provide(services), Effect.ignore),
        ),
        Effect.forkScoped({ startImmediately: true }),
      )

      yield* sessions.prompt({ sessionID: session.id, text: "check" })
      yield* sessions.wait(session.id)
      const messages = yield* sessions.context(session.id)
      const assistant = messages.find((message) => message.type === "assistant")!
      const tool = assistant.content.find((part) => part.type === "tool")
      expect(tool?.type === "tool" && tool.state.status === "error" ? tool.state.error.message : "").toContain(
        "[Permission rejected by user: Use read-only check]",
      )
      expect(
        assistant.content
          .filter((part) => part.type === "text")
          .map((part) => part.text)
          .join(""),
      ).toBe("Let me check...")
    }),
  )

  liveIt.live(
    "retains permission denial reason on unsettled tool when turn ends with max_tokens and settles unmapped pending tool",
    () =>
      Effect.gen(function* () {
        // Case A: max_tokens stopReason still settles denied tool with user feedback (no end_turn fallback text)
        const worldA = yield* makeTurnWorld
        const maxTokensBackend: AcpBackend.Descriptor = {
          id: PROVIDER_ID,
          name: "Perm MaxTokens ACP",
          providerID: PROVIDER_ID,
          command: ["perm-max-tokens-acp"],
          loadTools: async () => antigravityTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client) => {
            const sessionId = "acp_perm_max_tokens"
            return {
              sessionId,
              mcpServers: [],
              image: false,
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, written) => {
                written?.()
                const call = {
                  toolCallId: "call_max_tokens",
                  name: "run_command",
                  title: "Run shell",
                  kind: "execute" as const,
                  status: "pending" as const,
                  rawInput: { command: "rm -rf /tmp/x" },
                }
                await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
                await client.requestPermission({
                  sessionId,
                  toolCall: call,
                  options: [
                    { optionId: "allow", name: "Allow", kind: "allow_once" },
                    { optionId: "reject", name: "Reject", kind: "reject_once" },
                  ],
                })
                return { stopReason: "max_tokens" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }
        const scopeA = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scopeA, Exit.void))
        const runtimeA = yield* worldA.buildServer(scopeA, maxTokensBackend)
        const sessionsA = Context.get(runtimeA, Session.Service)
        const busA = Context.get(runtimeA, Bus.Service)
        const sessionA = yield* sessionsA.create({
          location: { directory: AbsolutePath.make(worldA.project) },
          title: "Permission denial on max_tokens",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          permissions: [{ action: "shell", resource: "*", effect: "ask" }],
        })
        const servicesA = Context.get(runtimeA, LocationServiceMap.Service).get(sessionA.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesA))
        yield* Provider.Service.use((providers) =>
          providers.transform((editor) =>
            editor.add({
              info: { id: PROVIDER_ID, name: "Perm MaxTokens ACP", activation: "enabled", package: "" },
              models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
            }),
          ),
        ).pipe(Effect.provide(servicesA), Scope.provide(scopeA))
        yield* busA.subscribe(Permission.Event.Asked).pipe(
          Stream.filter((event) => event.data.sessionID === sessionA.id),
          Stream.take(1),
          Stream.runForEach((event) =>
            Permission.Service.use((permissions) =>
              permissions.reply({ requestID: event.data.id, reply: "reject", message: "Use read-only check" }),
            ).pipe(Effect.provide(servicesA), Effect.ignore),
          ),
          Effect.forkScoped({ startImmediately: true }),
        )
        yield* sessionsA.prompt({ sessionID: sessionA.id, text: "check" })
        yield* sessionsA.wait(sessionA.id)
        const messagesA = yield* sessionsA.context(sessionA.id)
        const assistantA = messagesA.find((message) => message.type === "assistant")!
        const toolA = assistantA.content.find((part) => part.type === "tool")
        expect(toolA?.type === "tool" && toolA.state.status === "error" ? toolA.state.error.message : "").toContain(
          "[Permission rejected by user: Use read-only check]",
        )
        expect(assistantA.content.filter((part) => part.type === "text")).toHaveLength(0)

        // Case B: configured ACP unmappedTools with existing pending tool_call and no terminal update
        const worldB = yield* makeTurnWorld
        const unmappedBackend: AcpBackend.Descriptor = {
          id: PROVIDER_ID,
          name: "Perm Unmapped ACP",
          providerID: PROVIDER_ID,
          command: ["perm-unmapped-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client) => {
            const sessionId = "acp_perm_unmapped"
            return {
              sessionId,
              mcpServers: [],
              image: false,
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, written) => {
                written?.()
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "tool_call",
                    toolCallId: "call_unmapped",
                    title: "custom_unmapped",
                    status: "pending",
                    rawInput: {},
                  },
                })
                await client.requestPermission({
                  sessionId,
                  toolCall: {
                    toolCallId: "call_unmapped",
                    title: "custom_unmapped",
                    rawInput: { arg: 1 },
                  },
                  options: [
                    { optionId: "allow", name: "Allow", kind: "allow_once" },
                    { optionId: "reject", name: "Reject", kind: "reject_once" },
                  ],
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }
        const scopeB = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scopeB, Exit.void))
        const runtimeB = yield* worldB.buildServer(scopeB, unmappedBackend)
        const sessionsB = Context.get(runtimeB, Session.Service)
        const sessionB = yield* sessionsB.create({
          location: { directory: AbsolutePath.make(worldB.project) },
          title: "Unmapped pending tool denial without terminal",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesB = Context.get(runtimeB, LocationServiceMap.Service).get(sessionB.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesB))
        yield* Provider.Service.use((providers) =>
          providers.transform((editor) =>
            editor.add({
              info: { id: PROVIDER_ID, name: "Perm Unmapped ACP", activation: "enabled", package: "" },
              models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
            }),
          ),
        ).pipe(Effect.provide(servicesB), Scope.provide(scopeB))
        yield* sessionsB.prompt({ sessionID: sessionB.id, text: "run unmapped" })
        yield* sessionsB.wait(sessionB.id)
        const messagesB = yield* sessionsB.context(sessionB.id)
        const assistantB = messagesB.find((message) => message.type === "assistant")!
        const toolB = assistantB.content.find((part) => part.type === "tool")
        expect(toolB?.type === "tool" && toolB.state.status === "error" ? toolB.state.error.message : "").toContain(
          "[Rejected by OpenCode: this ACP action has no matching OpenCode permission, so it is denied by default.]",
        )
      }),
  )

  liveIt.live(
    "retains confirmed permission denial reason on unsettled tool when peer returns cancelled without terminal",
    () =>
      Effect.gen(function* () {
        const world = yield* makeTurnWorld
        const backend: AcpBackend.Descriptor = {
          id: PROVIDER_ID,
          name: "Perm Cancelled ACP",
          providerID: PROVIDER_ID,
          command: ["perm-cancelled-acp"],
          loadTools: async () => antigravityTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client) => {
            const sessionId = "acp_perm_cancelled_unsettled"
            return {
              sessionId,
              mcpServers: [],
              image: false,
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, written) => {
                written?.()
                const call = {
                  toolCallId: "call_cancelled_denied",
                  name: "run_command",
                  title: "Run shell",
                  kind: "execute" as const,
                  status: "pending" as const,
                  rawInput: { command: "rm -rf /tmp/x" },
                }
                await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
                await client.requestPermission({
                  sessionId,
                  toolCall: call,
                  options: [
                    { optionId: "allow", name: "Allow", kind: "allow_once" },
                    { optionId: "reject", name: "Reject", kind: "reject_once" },
                  ],
                })
                return { stopReason: "cancelled" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }
        const scope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const runtime = yield* world.buildServer(scope, backend)
        const sessions = Context.get(runtime, Session.Service)
        const bus = Context.get(runtime, Bus.Service)
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(world.project) },
          title: "Cancelled without terminal after denial",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          permissions: [{ action: "shell", resource: "*", effect: "ask" }],
        })
        const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
        yield* Provider.Service.use((providers) =>
          providers.transform((editor) =>
            editor.add({
              info: { id: PROVIDER_ID, name: "Perm Cancelled ACP", activation: "enabled", package: "" },
              models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
            }),
          ),
        ).pipe(Effect.provide(services), Scope.provide(scope))

        yield* bus.subscribe(Permission.Event.Asked).pipe(
          Stream.filter((event) => event.data.sessionID === session.id),
          Stream.take(1),
          Stream.runForEach((event) =>
            Permission.Service.use((permissions) =>
              permissions.reply({ requestID: event.data.id, reply: "reject", message: "Use read-only check" }),
            ).pipe(Effect.provide(services), Effect.ignore),
          ),
          Effect.forkScoped({ startImmediately: true }),
        )

        yield* sessions.prompt({ sessionID: session.id, text: "check" })
        yield* sessions.wait(session.id)
        const messages = yield* sessions.context(session.id)
        const assistant = messages.find((message) => message.type === "assistant")!
        const tool = assistant.content.find((part) => part.type === "tool")
        expect(tool?.type === "tool" && tool.state.status === "error" ? tool.state.error.message : "").toContain(
          "[Permission rejected by user: Use read-only check]",
        )
        expect(assistant.content.filter((part) => part.type === "text")).toHaveLength(0)
      }),
  )
})
