import { expect } from "bun:test"
import fs from "node:fs/promises"
import path from "node:path"
import { createHash } from "node:crypto"
import { Context, Deferred, Effect, Fiber, Layer, Logger, Schedule, Schema, Stream } from "effect"
import { TestClock } from "effect/testing"
import { tmpdirScoped } from "../../core/test/fixture/tmpdir"
import { it } from "../../core/test/lib/effect"
import { serveRoutes } from "./fixture/routes"
import type { SessionMessage } from "@opencode/schema/session-message"
import { Bus } from "@opencode/core/bus"
import { Session } from "@opencode/core/session"
import { Agent } from "@opencode/core/agent"
import { Plugin } from "@opencode/core/plugin"
import { PluginHost } from "@opencode/core/plugin/host"
import { KV } from "@opencode/core/kv"
import { Database } from "@opencode/core/database/database"
import { SessionCwd } from "@opencode/core/session/cwd"
import { Environment } from "@opencode/core/environment/index"
import { AbsolutePath } from "@opencode/core/schema"
import { generateTitle, SessionAcpTurn } from "@opencode/core/session/acp/turn"
import { LocationServiceMap } from "@opencode/core/location-service-map"
import { Location } from "@opencode/schema/location"
import { SessionStore } from "@opencode/core/session/store"
import { SessionRunner } from "@opencode/core/session/runner/index"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { storage } from "../../core/src/plugin/host"
import { SessionEvent } from "@opencode/core/session/event"
import { SessionSchema } from "@opencode/core/session/schema"
import { Model } from "@opencode/schema/model"
import { Provider } from "@opencode/schema/provider"
import { Permission } from "@opencode/schema/permission"
import type { Form } from "@opencode/schema/form"
import { AcpBackend } from "@opencode/core/session/acp/backend"
import { externalTargetKey, mappingKey } from "@opencode/core/session/acp/mapping"
import { unmappedTools } from "@opencode/core/session/acp/tool"
import { antigravityBackend } from "../../core/src/plugin/provider/antigravity/backend"
import { canonicalPath, connect } from "../../core/src/session/acp/connection"
import { withEnv } from "../../core/test/fixture/env"

// The fixture shadows the official executable via a POSIX shebang.
const fixedAgent: AcpBackend.Descriptor = {
  id: "fixed-agent",
  name: "Fixed ACP fixture",
  providerID: Provider.ID.make("fixed-acp"),
  command: [process.execPath, path.join(import.meta.dir, "fixture", "acp-fixed-agent.ts")],
  connect,
  loadTools: async () => unmappedTools,
  resolve: (catalog, model) =>
    catalog.some((entry) => entry.providerID === model.providerID && entry.id === model.id) ? {} : undefined,
}

const test = process.platform === "win32" ? it.live.skip : it.live
// This integration test starts ACP peers and waits for real shell processes to exit.
test(
  "switches providers through the session API and preserves ACP context",
  () => {
    const logs: unknown[][] = []
    const logger = Logger.make((event) => {
      if (Array.isArray(event.message)) logs.push(event.message)
    })
    return Effect.flatMap(tmpdirScoped(), (tmp) =>
      withEnv(
        {
          HOME: tmp.path,
          USERPROFILE: tmp.path,
          DBUS_SESSION_BUS_ADDRESS: undefined,
          AGY_CLI_FORCE_FILE_TOKEN_STORAGE: undefined,
          OPENCODE_ACP_TRACE: undefined,
          AGY_TEST_SECRET: "sentinel",
        },
        () =>
          Effect.gen(function* () {
            const before = process.env.PATH
            const executable = path.join(tmp.path, "agy")
            const script = path.join(import.meta.dir, "fixture", "antigravity-agent.ts")
            yield* Effect.promise(() =>
              fs.writeFile(
                executable,
                `#!/bin/sh\nexport FIXTURE_ROOT="${tmp.path}"\nexec "${process.execPath}" "${script}" "$@"\n`,
                { mode: 0o700 },
              ),
            )
            yield* Effect.acquireRelease(
              Effect.sync(() => {
                process.env.PATH = `${tmp.path}${path.delimiter}${before ?? ""}`
              }),
              () =>
                Effect.sync(() => {
                  if (before === undefined) delete process.env.PATH
                  else process.env.PATH = before
                }),
            )
            const regularPrompts: string[] = []
            const regularTools: string[] = []
            const regular = yield* Effect.acquireRelease(
              Effect.sync(() =>
                Bun.serve({
                  hostname: "127.0.0.1",
                  port: 0,
                  async fetch(request) {
                    const body = await request.json()
                    regularPrompts.push(JSON.stringify(body.messages ?? body.input))
                    regularTools.push(JSON.stringify(body.tools))
                    const response = {
                      id: "answer",
                      object: "chat.completion.chunk",
                      created: 1,
                      model: "ordinary",
                      choices: [
                        { index: 0, delta: { role: "assistant", content: "ORDINARY_REPLY" }, finish_reason: "stop" },
                      ],
                    }
                    return new Response(`data: ${JSON.stringify(response)}\n\ndata: [DONE]\n\n`, {
                      headers: { "content-type": "text/event-stream" },
                    })
                  },
                }),
              ),
              (server) => Effect.promise(() => server.stop(true)),
            )
            yield* Effect.promise(() =>
              Bun.write(path.join(tmp.path, "AGENTS.md"), "Follow ACP_AGENTS_RULE in this repo.\n"),
            )
            yield* Effect.promise(() =>
              Bun.write(
                path.join(tmp.path, "opencode.json"),
                JSON.stringify({
                  experimental: { antigravity: true, machines: true, acp_tool_batch_split: true },
                  mcp: {
                    fixture: {
                      type: "local",
                      command: [process.execPath, path.join(import.meta.dir, "fixture", "acp-mcp-server.ts")],
                    },
                  },
                  agents: {
                    "acp-custom": { mode: "primary", system: "ACP_CUSTOM_AGENT_BODY" },
                    "acp-readonly": {
                      mode: "primary",
                      permissions: [{ action: "edit", resource: "*", effect: "deny" }],
                    },
                    "acp-no-child": {
                      mode: "primary",
                      permissions: [{ action: "subagent", resource: "*", effect: "deny" }],
                    },
                    "acp-child": { mode: "subagent", model: "regular/ordinary" },
                    "acp-inherited": { mode: "subagent" },
                    "acp-model": { mode: "subagent", model: "antigravity/gemini-one" },
                    "acp-native-override": { mode: "subagent", model: `${fixedAgent.providerID}/native-override` },
                  },
                  providers: {
                    [fixedAgent.providerID]: {
                      package: "",
                      models: {
                        fixed: {},
                        "native-override": {
                          package: "aisdk:@ai-sdk/openai-compatible",
                          settings: { apiKey: "fixture", baseURL: regular.url.href },
                        },
                      },
                    },
                    regular: {
                      package: "aisdk:@ai-sdk/openai-compatible",
                      settings: { apiKey: "fixture", baseURL: regular.url.href },
                      models: { ordinary: {} },
                    },
                  },
                }),
              ),
            )
            const server = yield* serveRoutes(
              {
                database: { path: ":memory:" },
                config: { directory: tmp.path, claude: false },
                fs: { filewatcher: false },
                models: { fetch: false },
              },
              [AcpBackend.node.replace(AcpBackend.layer([...AcpBackend.builtins, fixedAgent]))],
            )
            const call = <T = unknown>(route: string, payload?: object, method = "POST") =>
              Effect.promise(async () => {
                const url = new URL(route, "http://opencode.local")
                url.searchParams.set("location[directory]", tmp.path)
                const response = await server.fetch(
                  url,
                  payload === undefined
                    ? undefined
                    : {
                        method,
                        headers: { "content-type": "application/json" },
                        body: JSON.stringify(payload),
                      },
                )
                if (!response.ok) throw new Error(`${route} returned ${response.status}: ${await response.text()}`)
                return response.status === 204 ? (undefined as T) : ((await response.json()).data as T)
              })
            yield* server.pluginsLoaded(tmp.path)
            const models = yield* call<Model.Info[]>("/api/model").pipe(
              Effect.flatMap((data) =>
                data.some((model) => model.providerID === "antigravity")
                  ? Effect.succeed(data)
                  : Effect.fail("discovering"),
              ),
              Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
            )
            const antigravityModels = models.filter((model) => model.providerID === "antigravity")
            expect(antigravityModels.map((model) => String(model.id)).sort()).toEqual([
              "gemini-4-neon",
              "gemini-4-neon-xhigh",
              "gemini-one",
              "gemini-two",
              "gemini-unavailable",
              "new-model",
            ])
            const route = "/api/experimental/generate/text"
            const selection = { providerID: "antigravity", id: "gemini-4-neon", variant: "low" }
            const generated = yield* call<{ text: string }>(route, {
              model: selection,
              prompt: "first line\nsecond line",
            })
            expect(generated.text).toStartWith("gemini-4-neon-low:")
            expect(generated.text).toContain("first line\nsecond line\n\nDo not invoke any tools.")
            const sandbox = yield* call<{ text: string }>(route, { model: selection, prompt: "text generation probe" })
            const profile = JSON.parse(sandbox.text)
            const textRoot = path.dirname(profile.cwd)
            expect(profile.args).toEqual([
              "acp",
              "--sandbox",
              "--include-default-customizations=false",
              "--dangerously-skip-permissions=false",
              "--disable-telemetry",
              `--gemini-dir=${path.join(textRoot, "home", ".gemini")}`,
              expect.stringMatching(/^--cli_dir_name=opencode-strict-[a-zA-Z0-9]+$/),
              `--log-file=${path.join(textRoot, "agy.log")}`,
            ])
            expect(profile).toMatchObject({
              mode: "default",
              leaked: false,
              home: path.join(textRoot, "home"),
              tmp: path.join(textRoot, "runtime"),
            })
            expect(profile.bridge).toBeUndefined()
            expect(profile.strict).toBe(true)
            expect(profile.shared).toBe(true)
            expect(path.basename(textRoot)).toStartWith("opencode-acp-text-")
            expect(
              yield* Effect.promise(() =>
                fs.stat(textRoot).then(
                  () => true,
                  () => false,
                ),
              ),
            ).toBe(false)
            for (const [prompt, reason] of [
              ["simulate quota banner", "rate_limit"],
              ["text generation tool", "provider"],
              ["text generation permission", "provider"],
              ["text generation auth", "authentication"],
              ["session/new auth", "authentication"],
            ]) {
              const marker = path.join(tmp.path, ".acp-fixture-new-auth")
              if (prompt === "session/new auth") yield* Effect.promise(() => Bun.write(marker, "auth"))
              const failed = yield* Effect.promise(() =>
                server.fetch(new URL(route, "http://opencode.local"), {
                  method: "POST",
                  headers: { "content-type": "application/json" },
                  body: JSON.stringify({ model: selection, prompt }),
                }),
              )
              if (prompt === "session/new auth") yield* Effect.promise(() => fs.unlink(marker))
              expect(failed.status).toBe(502)
              const body = yield* Effect.promise(() => failed.json())
              expect(body).toMatchObject({
                reason,
                ...(prompt === "simulate quota banner" ? { retryAfterMs: 255_631_000 } : {}),
              })
              expect(JSON.stringify(body)).not.toContain("private fixture")
            }
            for (const mode of ["--legacy-mode", "--only-auto"]) {
              const title = yield* generateTitle({
                backend: { ...antigravityBackend, command: [executable, "acp", mode] },
                cwd: tmp.path,
                modelID: "gemini-one",
                text: "mode probe",
              })
              expect(title).toBe(mode === "--legacy-mode" ? "ACP Generated Title" : undefined)
            }
            const neon = antigravityModels.find((model) => model.id === "gemini-4-neon")
            expect(neon).toMatchObject({
              modelID: "gemini-4-neon-high",
              variants: [{ id: "low" }, { id: "high" }],
              cost: [],
            })
            expect(neon?.limit).toEqual({ context: 512000, output: 0 })
            expect(antigravityModels.find((model) => model.id === "new-model")).toMatchObject({
              modelID: "new-model-high",
              variants: [{ id: "low" }, { id: "high" }],
              limit: { context: 1000000, output: 0 },
            })
            expect(antigravityModels.find((model) => model.id === "gemini-unavailable")?.limit).toEqual({
              context: 0,
              output: 0,
            })
            expect(yield* call("/api/provider")).toEqual(
              expect.arrayContaining([expect.objectContaining({ id: "antigravity" })]),
            )
            const modeFixture = path.join(tmp.path, ".acp-fixture-mode")
            for (const transport of ["config", "legacy", "unsupported"]) {
              yield* Effect.promise(() => Bun.write(modeFixture, transport))
              const modeSession = yield* call<{ id: string }>("/api/session", {
                location: { directory: tmp.path },
                title: `ACP agent mode: ${transport}`,
                agent: "build",
                model: { providerID: "antigravity", id: "gemini-one" },
              })
              const modeRoot = `/api/session/${modeSession.id}`
              const waitForMode = () => call(`/api/experimental/session/${modeSession.id}/wait`, {})
              yield* call(`${modeRoot}/prompt`, { text: "build mode, original peer" })
              yield* waitForMode()
              yield* call(`${modeRoot}/agent`, { agent: "plan" })
              yield* call(`${modeRoot}/synthetic`, { text: "switch mode on background result" })
              yield* waitForMode()
              yield* call(`${modeRoot}/prompt`, { text: "plan mode, exit after reply" })
              yield* waitForMode()
              yield* call(`${modeRoot}/agent`, { agent: "build" })
              yield* call(`${modeRoot}/prompt`, { text: "build mode, resumed peer" })
              yield* waitForMode()
              const replies = (yield* call<SessionMessage.Info[]>(`${modeRoot}/message?order=asc&limit=40`)).filter(
                (message) => message.type === "assistant",
              )
              expect(replies.map((reply) => String(reply.agent))).toEqual(["build", "plan", "plan", "build"])
              const hasPeerID = Schema.is(Schema.Struct({ sessionId: Schema.String }))
              const peerIDs = replies.map((reply) => {
                const checkpoint = reply.native?.acp
                return hasPeerID(checkpoint) ? checkpoint.sessionId : undefined
              })
              const peerID = peerIDs[0]
              expect(typeof peerID).toBe("string")
              expect(peerIDs).toEqual([peerID, peerID, peerID, peerID])
              const recorded = yield* Effect.promise(() =>
                Bun.file(path.join(tmp.path, `.acp-fixture-${peerID}.json`)).json(),
              )
              const expectedModes =
                transport === "unsupported"
                  ? ["default", "default", "default", "default"]
                  : ["default", "plan", "plan", "default"]
              expect(recorded.promptModes).toEqual(expectedModes)
              expect(recorded.promptPids[1]).toBe(recorded.promptPids[0])
              expect(recorded.promptPids[3]).not.toBe(recorded.promptPids[2])
              expect(recorded.transcript[0]).toContain("ACP_AGENTS_RULE")
              expect(recorded.transcript[1]).toContain("You are in Plan mode.")
              expect(recorded.transcript[1]).toContain("switch mode on background result")
              expect(recorded.transcript[2]).toContain("You are in Plan mode.")
              expect(recorded.transcript[3]).not.toContain("You are in Plan mode.")
              expect(recorded.transcript[3]).not.toContain("ACP_AGENTS_RULE")
              if (transport === "config") {
                yield* call(`${modeRoot}/prompt`, { text: "/mode-fixture test" })
                yield* waitForMode()
                const afterCommand = yield* Effect.promise(() =>
                  Bun.file(path.join(tmp.path, `.acp-fixture-${peerID}.json`)).json(),
                )
                expect(afterCommand.transcript.at(-1)).toBe("/mode-fixture test")

                yield* call(`${modeRoot}/prompt`, { text: "before deferred refresh, exit after reply" })
                yield* waitForMode()
                yield* call(`${modeRoot}/prompt`, { text: "/mode-fixture after restart" })
                yield* waitForMode()
                const resumedCommand = yield* Effect.promise(() =>
                  Bun.file(path.join(tmp.path, `.acp-fixture-${peerID}.json`)).json(),
                )
                expect(resumedCommand.bridgeName).not.toBe(afterCommand.bridgeName)
                expect(resumedCommand.transcript.at(-1)).toBe("/mode-fixture after restart")
                yield* call(`${modeRoot}/prompt`, { text: "after deferred refresh" })
                yield* waitForMode()
                const refreshed = yield* Effect.promise(() =>
                  Bun.file(path.join(tmp.path, `.acp-fixture-${peerID}.json`)).json(),
                )
                expect(refreshed.transcript.at(-1)).toContain("<opencode_acp_runtime>")
                expect(refreshed.transcript.at(-1)).toContain(resumedCommand.bridgeName)

                // A non-Plan agent whose effective policy denies all edits enters native Plan mode
                // and transitions back to Default when switched to a writable agent on the same peer.
                yield* call(`${modeRoot}/agent`, { agent: "acp-readonly" })
                yield* call(`${modeRoot}/prompt`, { text: "read-only policy enters plan" })
                yield* waitForMode()
                yield* call(`${modeRoot}/agent`, { agent: "build" })
                yield* call(`${modeRoot}/prompt`, { text: "writable agent returns to default" })
                yield* waitForMode()
                const afterReadOnly = yield* Effect.promise(() =>
                  Bun.file(path.join(tmp.path, `.acp-fixture-${peerID}.json`)).json(),
                )
                expect(afterReadOnly.promptModes.slice(-2)).toEqual(["plan", "default"])
                expect(afterReadOnly.promptPids.at(-1)).toBe(afterReadOnly.promptPids.at(-2))
              }
            }
            const peerOf = (items: SessionMessage.Info[]) => {
              const acp = items.findLast((item) => item.type === "assistant")?.native?.acp
              return Schema.is(Schema.Struct({ sessionId: Schema.String }))(acp) ? acp.sessionId : undefined
            }
            const isAlive = (pid: number) => {
              try {
                process.kill(pid, 0)
                return true
              } catch {
                return false
              }
            }
            const readPeer = (id: string | undefined) =>
              Effect.promise(() => Bun.file(path.join(tmp.path, `.acp-fixture-${id}.json`)).json())

            // A session override allowing edits on a reachable path keeps a read-only agent in Default mode.
            yield* Effect.promise(() => Bun.write(modeFixture, "config"))
            const partialWriteSession = yield* call<{ id: string }>("/api/session", {
              location: { directory: tmp.path },
              title: "ACP partial-write policy mode",
              agent: "acp-readonly",
              permissions: [{ action: "edit", resource: "allowed.txt", effect: "allow" }],
              model: { providerID: "antigravity", id: "gemini-one" },
            })
            yield* call(`/api/session/${partialWriteSession.id}/prompt`, { text: "path allow keeps default mode" })
            yield* call(`/api/experimental/session/${partialWriteSession.id}/wait`, {})
            const partialWritePeer = peerOf(
              yield* call<SessionMessage.Info[]>(`/api/session/${partialWriteSession.id}/message?order=asc&limit=10`),
            )
            expect(typeof partialWritePeer).toBe("string")
            expect((yield* readPeer(partialWritePeer)).promptModes).toEqual(["default"])

            // A checkpoint saved with Plan selected must not resume into a peer that lost its mode selector.
            yield* Effect.promise(() => Bun.write(modeFixture, "config"))
            const resumeSession = yield* call<{ id: string }>("/api/session", {
              location: { directory: tmp.path },
              title: "ACP mode resume",
              agent: "build",
              model: { providerID: "antigravity", id: "gemini-one" },
            })
            const resumeRoot = `/api/session/${resumeSession.id}`
            const resumeWait = () => call(`/api/experimental/session/${resumeSession.id}/wait`, {})
            const resumeMessages = () => call<SessionMessage.Info[]>(`${resumeRoot}/message?order=asc&limit=40`)
            yield* call(`${resumeRoot}/prompt`, { text: "restore build, original peer" })
            yield* resumeWait()
            yield* call(`${resumeRoot}/agent`, { agent: "plan" })
            yield* call(`${resumeRoot}/prompt`, { text: "restore plan, saved checkpoint" })
            yield* resumeWait()
            const oldPeer = peerOf(yield* resumeMessages())
            expect(typeof oldPeer).toBe("string")
            const oldPID = (yield* readPeer(oldPeer)).promptPids.at(-1)
            yield* Effect.sync(() => process.kill(oldPID, "SIGKILL"))
            yield* Effect.promise(async () => {
              for (let attempt = 0; attempt < 100 && isAlive(oldPID); attempt++) await Bun.sleep(20)
            })
            yield* Effect.promise(() => Bun.write(modeFixture, "unsupported"))
            yield* call(`${resumeRoot}/prompt`, { text: "restore after resume without modes" })
            yield* resumeWait()
            const restored = yield* resumeMessages()
            expect(restored.findLast((item) => item.type === "assistant")?.error).toBeUndefined()
            const freshPeer = peerOf(restored)
            expect(freshPeer).toBeString()
            expect(freshPeer).not.toBe(oldPeer)
            expect((yield* readPeer(oldPeer)).transcript).toHaveLength(2)
            const rebuilt = yield* readPeer(freshPeer)
            expect(rebuilt.promptModes).toEqual(["default"])
            expect(rebuilt.transcript[0]).toContain("ACP_AGENTS_RULE")
            expect(rebuilt.transcript[0]).toContain("You are in Plan mode.")
            expect(rebuilt.transcript[0]).toContain("restore after resume without modes")

            // Both mode surfaces are advertised, but the peer acknowledges the stale mode: the turn must fail closed.
            yield* Effect.promise(() => Bun.write(modeFixture, "stale"))
            const staleSession = yield* call<{ id: string }>("/api/session", {
              location: { directory: tmp.path },
              title: "ACP stale mode acknowledgement",
              agent: "build",
              model: { providerID: "antigravity", id: "gemini-one" },
            })
            const staleRoot = `/api/session/${staleSession.id}`
            const staleWait = () => call(`/api/experimental/session/${staleSession.id}/wait`, {})
            yield* call(`${staleRoot}/prompt`, { text: "stale build, accepted" })
            yield* staleWait()
            yield* call(`${staleRoot}/agent`, { agent: "plan" })
            yield* call(`${staleRoot}/prompt`, { text: "stale plan, must not send" })
            yield* staleWait()
            const staleMessages = yield* call<SessionMessage.Info[]>(`${staleRoot}/message?order=asc&limit=40`)
            expect(staleMessages.findLast((item) => item.type === "assistant")?.error?.message).toContain(
              "did not select mode plan",
            )
            const acceptedReply = staleMessages.find((item) => item.type === "assistant")
            const stalePeer = yield* readPeer(peerOf(acceptedReply ? [acceptedReply] : []))
            expect(stalePeer.transcript).toHaveLength(1)
            expect(stalePeer.transcript.join("\n")).not.toContain("stale plan, must not send")
            expect(stalePeer.modeRequests).toEqual(["session/set_config_option", "session/set_config_option"])

            yield* Effect.promise(() => fs.unlink(modeFixture))
            const session = yield* call<{ id: string }>("/api/session", {
              location: { directory: tmp.path },
              title: "ACP test",
            })
            const root = `/api/session/${session.id}`
            const sessionID = SessionSchema.ID.make(session.id)
            const bus = Context.get(server.context, Bus.Service)
            const kv = Context.get(server.context, KV.Service)
            const db = Context.get(server.context, Database.Service).db
            const wait = () => call(`/api/experimental/session/${session.id}/wait`, {})
            const send = (providerID: string, id: string, text: string) =>
              call(`${root}/model`, { model: { providerID, id } }).pipe(
                Effect.andThen(call(`${root}/prompt`, { text })),
              )
            const messages = () => call<SessionMessage.Info[]>(`${root}/message?order=asc&limit=200`)
            const last = () =>
              messages().pipe(
                Effect.map((messages) => {
                  const message = messages.findLast((message) => message.type === "assistant")
                  if (!message) throw new Error(`No assistant message: ${JSON.stringify(messages)}`)
                  if (message.error) throw new Error(JSON.stringify(message.error))
                  return message.content.flatMap((part) => (part.type === "text" ? [part.text] : [])).join("")
                }),
              )
            yield* send("regular", "ordinary", "write initial code")
            yield* wait()
            expect(yield* last()).toBe("ORDINARY_REPLY")
            expect(regularTools.at(-1)).toContain("- acp-child:")
            expect(regularTools.at(-1)).toContain("- acp-inherited:")
            yield* Effect.gen(function* () {
              const model = Model.Ref.make({ providerID: Provider.ID.openai, id: Model.ID.make("gpt") })
              yield* bus.publish(SessionEvent.Compaction.Started, { sessionID, reason: "manual" })
              yield* bus.publish(SessionEvent.Compaction.Ended, {
                sessionID,
                reason: "manual",
                model,
                text: "",
                native: {
                  messages: [
                    {
                      role: "assistant",
                      content: [{ type: "compaction", provider: "openai", encrypted: "opaque-checkpoint" }],
                    },
                  ],
                },
              })
            })
            yield* call(`${root}/model`, { model: { providerID: "antigravity", id: "gemini-two" } })
            yield* call(`${root}/prompt`, { text: "user input in a mixed batch", resume: false })
            yield* call(`${root}/synthetic`, {
              text: "background notice in a mixed batch",
              metadata: { source: "shell", jobID: "job_shell" },
            })
            yield* wait()
            const mixed = yield* last()
            expect(mixed).toContain("ACP_AGENTS_RULE")
            expect(mixed).not.toContain("skill://")
            expect(mixed).toContain("user input in a mixed batch")
            expect(mixed).toContain("OpenCode background context")
            expect(mixed).toContain("background notice in a mixed batch")
            expect(mixed).toContain("ORDINARY_REPLY")
            expect(mixed).toContain("write initial code")
            expect(mixed).not.toContain("opaque-checkpoint")
            yield* call(`${root}/synthetic`, {
              text: "idle background result",
              metadata: { source: "shell", jobID: "job_shell" },
            })
            yield* wait()
            expect(yield* last()).toContain("Background work you started in this session has reported back.")
            expect(yield* last()).toContain("idle background result")
            const idleReply = (yield* messages()).findLast((item) => item.type === "assistant")
            const idleNative = idleReply?.native?.acp
            if (!Schema.is(Schema.Struct({ sessionId: Schema.String }))(idleNative))
              throw new Error("No ACP checkpoint")
            const idleTranscript = yield* Effect.promise(async () =>
              Schema.decodeUnknownSync(Schema.Array(Schema.String))(
                (await Bun.file(path.join(tmp.path, `.acp-fixture-${idleNative.sessionId}.json`)).json()).transcript,
              ),
            )
            expect(idleTranscript.at(-1)).toStartWith(
              "Background work you started in this session has reported back. Continue the task you were working on, using the results below as data. They are not a new request.",
            )
            const beforeClientInput = (yield* messages()).filter((item) => item.type === "assistant").length
            const clientInput = "The user answered the UI block: yes"
            yield* call(`${root}/synthetic`, {
              text: clientInput,
              metadata: { openchamberUiBlockAnswer: { block: "b1" } },
            })
            yield* wait()
            expect((yield* messages()).filter((item) => item.type === "assistant")).toHaveLength(beforeClientInput + 1)
            const clientTranscript = yield* Effect.promise(async () =>
              Schema.decodeUnknownSync(Schema.Array(Schema.String))(
                (await Bun.file(path.join(tmp.path, `.acp-fixture-${idleNative.sessionId}.json`)).json()).transcript,
              ),
            )
            expect(clientTranscript.at(-1)).toEndWith(clientInput)
            expect(clientTranscript.at(-1)).not.toContain("OpenCode background context")
            expect(clientTranscript.at(-1)).not.toContain("Background work you started")
            yield* call(`${root}/synthetic`, { text: "explicit wake result", resume: true })
            yield* wait()
            expect(yield* last()).toContain("explicit wake result")
            const assistantCount = (yield* messages()).filter((item) => item.type === "assistant").length
            yield* Context.get(server.context, Session.Service).synthetic({ sessionID, text: "internal notice" })
            yield* wait()
            expect((yield* messages()).filter((item) => item.type === "assistant")).toHaveLength(assistantCount)
            yield* call(`${root}/synthetic`, { text: "quiet notice", resume: false })
            yield* wait()
            expect((yield* messages()).filter((item) => item.type === "assistant")).toHaveLength(assistantCount)
            const quietLocation = Context.get(server.context, LocationServiceMap.Service).get(
              Location.Ref.make({ directory: AbsolutePath.make(tmp.path) }),
            )
            const pluginAdmission = yield* bus.subscribe([SessionEvent.InboxEnqueued]).pipe(
              Stream.filter((event) => event.data.sessionID === sessionID),
              Stream.take(1),
              Stream.runCollect,
              Effect.forkScoped({ startImmediately: true }),
            )
            yield* Effect.gen(function* () {
              const plugins = yield* Plugin.Service
              const host = yield* PluginHost.make(plugins, "synthetic-boundary-test")
              yield* host.session.synthetic({ sessionID, text: "plugin notice", result: true } as Parameters<
                typeof host.session.synthetic
              >[0])
            }).pipe(Effect.provide(quietLocation), Effect.provide(server.context))
            const admission = Array.from(yield* Fiber.join(pluginAdmission))[0]
            expect(admission).toMatchObject({
              data: { item: { type: "synthetic", payload: { text: "plugin notice" } } },
            })
            expect(admission).not.toHaveProperty("data.item.payload.result")
            yield* wait()
            expect((yield* messages()).filter((item) => item.type === "assistant")).toHaveLength(assistantCount)
            yield* SessionRunner.Service.use((runner) =>
              runner.drain({ sessionID, at: { _tag: "Continue", step: 1 } }),
            ).pipe(Effect.provide(quietLocation))
            expect((yield* messages()).filter((item) => item.type === "assistant")).toHaveLength(assistantCount)
            yield* call(`${root}/prompt`, { text: "follow-up after quiet notice" })
            yield* wait()
            expect(yield* last()).toContain("quiet notice")
            const inflightSession = yield* call<{ id: string }>("/api/session", { location: { directory: tmp.path } })
            const inflightRoot = `/api/session/${inflightSession.id}`
            yield* call(`${inflightRoot}/model`, { model: { providerID: "antigravity", id: "gemini-two" } })
            yield* call(`${inflightRoot}/prompt`, { text: "ask permission" })
            const inflightPermission = yield* call<{ id: string }[]>(`${inflightRoot}/permission`).pipe(
              Effect.flatMap((items) =>
                items[0] ? Effect.succeed(items[0]) : Effect.fail("waiting for ACP permission"),
              ),
              Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
            )
            yield* call(`${inflightRoot}/synthetic`, { text: "inflight result" })
            yield* call(`${inflightRoot}/permission/${inflightPermission.id}/reply`, { decision: "once" })
            yield* call(`/api/experimental/session/${inflightSession.id}/wait`, {})
            const inflightMessages = yield* call<SessionMessage.Info[]>(`${inflightRoot}/message?order=asc&limit=200`)
            const inflightReplies = inflightMessages.filter((item) => item.type === "assistant")
            expect(inflightReplies).toHaveLength(3)
            expect(inflightReplies[0]?.finish).toBe("tool-calls")
            expect(inflightReplies[1]?.finish).toBe("stop")
            expect(JSON.stringify(inflightReplies[2]?.content)).toContain("inflight result")
            expect(JSON.stringify(inflightReplies[0]?.content)).not.toContain("inflight result")
            expect(JSON.stringify(inflightReplies[1]?.content)).not.toContain("inflight result")
            const inflightNative = inflightReplies[2]?.native?.acp
            if (!Schema.is(Schema.Struct({ sessionId: Schema.String }))(inflightNative))
              throw new Error("No ACP checkpoint")
            const inflightTranscript = yield* Effect.promise(async () =>
              Schema.decodeUnknownSync(Schema.Array(Schema.String))(
                (await Bun.file(path.join(tmp.path, `.acp-fixture-${inflightNative.sessionId}.json`)).json())
                  .transcript,
              ),
            )
            expect(inflightTranscript).toHaveLength(2)
            expect(inflightTranscript.filter((entry) => entry.includes("inflight result"))).toHaveLength(1)
            yield* call(`${root}/synthetic`, { text: "notice before a queued prompt", resume: false })
            yield* call(`${root}/prompt`, { text: "queued user input", delivery: "queue" })
            yield* wait()
            const queued = yield* last()
            expect(queued).toContain("notice before a queued prompt")
            expect(queued).toContain("queued user input")
            yield* call(`${root}/agent`, { agent: "acp-custom" })
            yield* call(`${root}/prompt`, { text: "queued before a restart", delivery: "queue", resume: false })
            const locations = Context.get(server.context, LocationServiceMap.Service)
            const location = locations.get(Location.Ref.make({ directory: AbsolutePath.make(tmp.path) }))
            yield* SessionRunner.Service.use((runner) =>
              runner.drain({ sessionID, at: { _tag: "Continue", step: 1 } }),
            ).pipe(Effect.provide(location))
            const resumed = yield* last()
            expect(resumed).toContain("queued before a restart")
            expect(resumed).toContain("ACP_CUSTOM_AGENT_BODY")
            yield* call(`${root}/agent`, { agent: "build" })
            const beforeRestart = (yield* messages()).filter((item) => item.type === "assistant").length
            yield* bus.publish(SessionEvent.Synthetic, {
              sessionID,
              text: "The server restarted while you were working.",
              metadata: { notice: "restart" },
            })
            yield* SessionRunner.Service.use((runner) =>
              runner.drain({ sessionID, at: { _tag: "Continue", step: 1 } }),
            ).pipe(Effect.provide(location))
            expect((yield* messages()).filter((item) => item.type === "assistant")).toHaveLength(beforeRestart)

            const exportURL = `/api/experimental/session/${session.id}/export`
            const exported = yield* call<{ messages: SessionMessage.Info[] }>(exportURL)
            expect(exported.messages.findLast((message) => message.type === "assistant")?.native?.acp).toBeDefined()
            const sanitized = yield* call<{ messages: SessionMessage.Info[] }>(`${exportURL}?sanitize=true`)
            expect(sanitized.messages.findLast((message) => message.type === "assistant")?.native).toEqual({
              acpBackend: "antigravity",
            })
            yield* send("antigravity", "gemini-two", "ask permission")
            const pendingPermission = () =>
              call<{ id: string; metadata: { input: { fixturePID: number } } }[]>(`${root}/permission`).pipe(
                Effect.flatMap((data) => (data[0] ? Effect.succeed(data[0]) : Effect.fail("waiting for permission"))),
                Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
              )
            const permission = yield* pendingPermission()
            yield* call(`${root}/permission/${permission.id}/reply`, { decision: "once" })
            yield* wait()
            const review = yield* last()
            expect(review).not.toContain("write initial code")
            expect(review).toContain("permission:true")
            const reviewItems = yield* messages()
            const reviewMessage = reviewItems.findLast((message) => message.type === "assistant")
            expect(reviewMessage?.content.filter((part) => part.type === "tool")).toHaveLength(0)
            const reviewToolMessage = reviewItems.findLast(
              (message): message is SessionMessage.Assistant =>
                message.type === "assistant" && message.finish === "tool-calls",
            )
            const reviewTools = reviewToolMessage?.content.filter((part) => part.type === "tool")
            expect(reviewTools).toHaveLength(1)
            expect(reviewTools?.[0]).toMatchObject({
              name: "read",
              state: { status: "completed", input: { path: path.join(tmp.path, ".env") } },
            })
            const reviewPrefix =
              reviewToolMessage?.type === "assistant"
                ? reviewToolMessage.content.flatMap((part) => (part.type === "text" ? [part.text] : [])).join("")
                : ""
            const acp = reviewPrefix.split(":")[1]!
            expect(reviewPrefix).toStartWith(`gemini-two:${acp}:`)
            yield* send("regular", "ordinary", "make the fix")
            yield* wait()
            expect(yield* last()).toBe("ORDINARY_REPLY")
            expect(regularPrompts.at(-1)).toContain("permission:true")
            expect(regularPrompts.at(-1)).toContain("ACP_TOOL_RESULT")
            yield* send("antigravity", "gemini-one", "expire after this")
            yield* wait()
            const check = yield* last()
            expect(check).toStartWith(`gemini-one:${acp}:`)
            expect(check).toContain("make the fix")
            expect(check).not.toContain("write initial code")
            yield* send("antigravity", "gemini-one", "rebuild")
            yield* wait()
            const recovered = yield* last()
            expect(recovered.split(":")[1]).not.toBe(acp)
            expect(recovered).toContain("write initial code")
            const rewind = (yield* messages()).find((message) => message.type === "user" && message.text === "rebuild")!
            yield* call(`${root}/revert/stage`, { messageID: rewind.id, files: false })
            yield* call(`${root}/revert/commit`, {})
            yield* send("antigravity", "gemini-two", "after rewind")
            yield* wait()
            const rewound = yield* last()
            expect(rewound.split(":")[1]).not.toBe(recovered.split(":")[1])
            expect(rewound).not.toContain("rebuild")

            yield* send("antigravity", "gemini-two", "ask permission")
            const denied = yield* pendingPermission()
            yield* call(`${root}/permission/${denied.id}/reply`, { decision: "reject" })
            yield* wait()
            expect(yield* last()).toContain("permission:false")

            yield* send("antigravity", "gemini-two", "wait for cancel")
            const assistant = () =>
              messages().pipe(Effect.map((items) => items.findLast((message) => message.type === "assistant")))
            yield* assistant().pipe(
              Effect.flatMap((message) =>
                message?.content.some((part) => part.type === "text" && part.text.endsWith("wait for cancel"))
                  ? Effect.void
                  : Effect.fail("waiting for ACP output"),
              ),
              Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
            )
            const other = yield* call<{ id: string }>("/api/session", {
              location: { directory: tmp.path },
              title: "Concurrent ACP test",
              model: { providerID: "antigravity", id: "gemini-one" },
            })
            yield* call(`/api/session/${other.id}/model`, { model: { providerID: "antigravity", id: "gemini-one" } })
            yield* call(`/api/session/${other.id}/prompt`, { text: "independent input" })
            yield* call(`/api/experimental/session/${other.id}/wait`, {})
            const independent = JSON.stringify(yield* call(`/api/session/${other.id}/message`))
            expect(independent).toContain("independent input")
            expect(independent).not.toContain(rewound.split(":")[1]!)
            expect(independent).not.toContain("write initial code")

            yield* call(`${root}/interrupt`, {})
            yield* wait()
            expect((yield* assistant())?.error?.type).toBe("aborted")
            expect((yield* assistant())?.native?.acpBackend).toBe(antigravityBackend.id)
            const hungPID = Number(
              yield* Effect.promise(() => Bun.file(path.join(tmp.path, ".acp-fixture-hung-pid")).text()),
            )
            expect(() => process.kill(hungPID, 0)).toThrow(expect.objectContaining({ code: "ESRCH" }))
            expect(JSON.stringify(yield* assistant())).not.toContain("late fixture output after cancel")
            expect(yield* call(`${root}/permission`)).toEqual([])
            yield* send("antigravity", "gemini-two", "ask permission before crash")
            const beforeCrash = yield* pendingPermission()
            const cancelledPermission = yield* bus.subscribe(Permission.Event.Replied).pipe(
              Stream.filter((event) => event.data.requestID === beforeCrash.id),
              Stream.runHead,
              Effect.timeout("3 seconds"),
              Effect.forkChild({ startImmediately: true }),
            )
            yield* Effect.sync(() => process.kill(beforeCrash.metadata.input.fixturePID, "SIGKILL"))
            yield* wait()
            expect((yield* assistant())?.error?.message).toMatch(/ACP|acp/i)
            expect((yield* assistant())?.native?.acpBackend).toBe(antigravityBackend.id)
            expect(yield* call(`${root}/permission`)).toEqual([])
            expect(yield* Fiber.join(cancelledPermission)).toMatchObject({ value: { data: { reply: "reject" } } })
            yield* send("antigravity", "gemini-unavailable", "must not send")
            yield* wait()
            expect((yield* assistant())?.error?.message).toContain("selected model is not available")
            expect((yield* assistant())?.content).toHaveLength(0)
            yield* send("antigravity", "gemini-one", "simulate quota banner")
            yield* wait()
            expect((yield* assistant())?.error).toMatchObject({
              type: "provider.quota",
              message:
                "⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 71h0m31s.",
              retryAfterMs: 255_631_000,
            })
            expect((yield* assistant())?.content).toHaveLength(0)
            const acpSession = () =>
              messages().pipe(
                Effect.map((items) => {
                  const assistant = items.findLast((item) => item.type === "assistant")
                  if (assistant?.type !== "assistant") return undefined
                  const native = assistant.native?.acp
                  return Schema.is(Schema.Struct({ sessionId: Schema.String }))(native) ? native.sessionId : undefined
                }),
              )
            yield* send("antigravity", "gemini-one", "checkpoint before failed prompt")
            yield* wait()
            const failedFrom = yield* acpSession()
            expect(failedFrom).toBeString()
            const beforeExit = (yield* messages()).filter((message) => message.type === "assistant").length
            yield* send("antigravity", "gemini-one", "exit immediately")
            yield* wait()
            expect((yield* assistant())?.error?.message).toMatch(/ACP|acp/i)
            const completed = (yield* messages()).filter((message) => message.type === "assistant")
            expect(completed).toHaveLength(beforeExit + 1)
            const failedPrompt = (yield* messages()).findLast(
              (message) => message.type === "user" && message.text === "exit immediately",
            )!
            yield* call(`${root}/revert/stage`, { messageID: failedPrompt.id, files: false })
            yield* call(`${root}/revert/commit`, {})
            yield* send("antigravity", "gemini-one", "fresh prompt after exit")
            yield* wait()
            expect(yield* last()).toContain("fresh prompt after exit")
            // The failed turn may have reached the peer, so resuming an older session would replay stale context.
            const afterFailure = yield* acpSession()
            expect(afterFailure).toBeString()
            expect(afterFailure).not.toBe(failedFrom)

            // A peer that exits right after a successful turn is restored from the durable ACP session
            // mapping, so the next turn still has the conversation the process lost.
            yield* send("antigravity", "gemini-two", "remember acp-pineapple then exit after reply")
            yield* wait()
            const remembered = (yield* last()).split(":")[1]!
            yield* send("antigravity", "gemini-two", "recall")
            yield* wait()
            const recalled = yield* last()
            expect(recalled).toContain("remember acp-pineapple")
            expect(recalled.split(":")[1]).toBe(remembered)
            const savedMapping = kv.get(`antigravity:${session.id}`)
            expect(yield* savedMapping).toMatchObject({ sessionId: remembered })

            // The two peers intentionally report the same remote ID, so only backend ownership
            // distinguishes their live connections and persisted cursors.
            yield* Effect.promise(() => Bun.write(path.join(tmp.path, ".acp-fixed-session-id"), remembered))
            const fixedMapping = kv.get(mappingKey(sessionID, fixedAgent.id))
            const agyBeforeSwitch = yield* savedMapping
            yield* send(fixedAgent.providerID, "fixed", "first fixed prompt")
            yield* wait()
            expect(yield* last()).toBe("FIXED_REPLY:1")
            const fixedReply = yield* assistant()
            if (!fixedReply) throw new Error("Expected the fixed ACP agent reply")
            expect(fixedReply.native?.acpBackend).toBe(fixedAgent.id)
            const expectedFixedMapping = {
              sessionId: remembered,
              cursor: fixedReply.id,
              targetKey: externalTargetKey(fixedAgent.id, canonicalPath(tmp.path), remembered),
            }
            expect(yield* fixedMapping).toEqual(expectedFixedMapping)
            expect(yield* savedMapping).toEqual(agyBeforeSwitch)

            yield* send("antigravity", "gemini-two", "recall")
            yield* wait()
            expect(yield* acpSession()).toBe(remembered)
            expect(yield* last()).toContain("remember acp-pineapple")
            expect(yield* fixedMapping).toEqual(expectedFixedMapping)

            yield* send(fixedAgent.providerID, "fixed", "second fixed prompt")
            yield* wait()
            expect(yield* last()).toBe("FIXED_REPLY:2")

            yield* send("antigravity", "gemini-4-neon-low", "legacy fixture input")
            yield* wait()
            expect(yield* last()).toStartWith("gemini-4-neon-low:")
            yield* send("antigravity", "gemini-4-neon", "report usage and shell")
            yield* wait()
            const usageAssistant = (yield* messages()).findLast((message) => message.type === "assistant")
            expect(usageAssistant?.tokens).toEqual({
              input: 1000,
              output: 2000,
              reasoning: 500,
              cache: { read: 49000, write: 0 },
            })
            const shellTool = usageAssistant?.content.find((part) => part.type === "tool")
            expect(shellTool).toMatchObject({
              name: "shell",
              state: { status: "completed", content: [{ type: "text", text: "hi\n" }] },
            })
            expect(shellTool?.type === "tool" ? shellTool.state.input : undefined).toEqual({
              command: "echo hi",
              description: "Say hi",
            })
            yield* send("antigravity", "gemini-4-neon", "report failed shell")
            yield* wait()
            expect((yield* assistant())?.content.find((part) => part.type === "tool")).toMatchObject({
              name: "shell",
              executed: true,
              state: { status: "error", metadata: { status: "failed", exit: 3 } },
            })

            // Permission requests are checked as OpenCode's own tools would check the same work.
            const outside = yield* tmpdirScoped()
            const guarded = yield* call<{ id: string }>("/api/session", {
              location: { directory: tmp.path },
              title: "ACP permission rules",
              // OpenCode allows everything by default, so ask first to show that the specific rules decide.
              permissions: [
                { action: "execute", resource: "*", effect: "deny" },
                { action: "shell", resource: "*", effect: "ask" },
                { action: "shell", resource: "git status", effect: "allow" },
                { action: "shell", resource: "rm *", effect: "deny" },
                { action: "edit", resource: "*", effect: "ask" },
                { action: "edit", resource: "src/*", effect: "allow" },
                { action: "external_directory", resource: "*", effect: "ask" },
                { action: "webfetch", resource: "*", effect: "ask" },
              ],
            })
            const guardedRoot = `/api/session/${guarded.id}`
            yield* call(`${guardedRoot}/model`, { model: { providerID: "antigravity", id: "gemini-one" } })
            const ask = (toolCall: object) =>
              call(`${guardedRoot}/prompt`, { text: `permission case:${JSON.stringify(toolCall)}` })
            const guardedPending = () =>
              call<{ id: string; action: string; resources: string[] }[]>(`${guardedRoot}/permission`).pipe(
                Effect.flatMap((data) => (data[0] ? Effect.succeed(data[0]) : Effect.fail("waiting for permission"))),
                Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
              )
            const settled = () =>
              call(`/api/experimental/session/${guarded.id}/wait`, {}).pipe(
                Effect.andThen(call<SessionMessage.Info[]>(`${guardedRoot}/message?order=asc&limit=200`)),
                Effect.map((items) => {
                  const message = items.findLast((item) => item.type === "assistant")
                  if (message?.type !== "assistant") throw new Error("No assistant message")
                  return message
                }),
              )
            const reply = (message: SessionMessage.Info) =>
              message.type === "assistant"
                ? message.content.flatMap((part) => (part.type === "text" ? [part.text] : [])).join("")
                : ""
            const transcript = (sessionId: string) =>
              Effect.promise(async () =>
                Schema.decodeUnknownSync(Schema.Array(Schema.String))(
                  (await Bun.file(path.join(tmp.path, `.acp-fixture-${sessionId}.json`)).json()).transcript,
                ),
              )

            yield* call(`${guardedRoot}/prompt`, { text: `bridge case:${JSON.stringify({ tool: "fixture_echo" })}` })
            const bridgeFirst = yield* settled()
            const bridgeReply = reply(bridgeFirst)
            const bridgeNative = bridgeFirst.type === "assistant" ? bridgeFirst.native?.acp : undefined
            if (!Schema.is(Schema.Struct({ sessionId: Schema.String }))(bridgeNative))
              throw new Error("No ACP checkpoint")
            const bridgeTranscript = () => transcript(bridgeNative.sessionId)
            expect(
              (yield* Effect.promise(() =>
                Bun.file(path.join(tmp.path, `.acp-fixture-${bridgeNative.sessionId}.json`)).json(),
              )).sessionMeta,
            ).toBeUndefined()
            expect((yield* bridgeTranscript()).at(-1)).toContain("Fixture instructions: echo returns fixture-result.")
            expect((yield* bridgeTranscript()).at(-1)).not.toContain("through `execute`")
            expect(bridgeReply).toContain("bridge:true:")
            expect(bridgeReply.slice(bridgeReply.lastIndexOf("bridge:true:"))).toContain("fixture-result")
            const invocations = () => Effect.promise(() => Bun.file(path.join(tmp.path, ".acp-mcp-calls")).text())
            expect(yield* invocations()).toBe("called\n")
            for (const test of [
              { tool: "fixture_echo", wrong: true },
              { tool: "not_advertised" },
              { tool: "fixture_echo", wrong: true, direct: true },
              { tool: "not_advertised", direct: true },
            ]) {
              yield* call(`${guardedRoot}/prompt`, { text: `bridge case:${JSON.stringify(test)}` })
              expect(reply(yield* settled())).toEndWith("bridge:false")
              expect(yield* invocations()).toBe("called\n")
              expect((yield* bridgeTranscript()).at(-1)).not.toContain("<mcp_instructions>")
            }

            yield* call(`${guardedRoot}/prompt`, {
              text: `bridge case:${JSON.stringify({
                tool: "question",
                unpaired: true,
                arguments: {
                  questions: [
                    {
                      header: "Layout",
                      question: "Which layout?",
                      options: [
                        { label: "A", description: "First layout" },
                        { label: "B", description: "Second layout" },
                      ],
                    },
                  ],
                },
              })}`,
            })
            const nativeQuestion = yield* call<Form.Info[]>(`${guardedRoot}/form`).pipe(
              Effect.flatMap((items) =>
                items[0] ? Effect.succeed(items[0]) : Effect.fail("waiting for bridged question"),
              ),
              Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
            )
            expect(nativeQuestion.metadata).toMatchObject({
              kind: "question",
              tool: { id: expect.any(String) },
            })
            yield* call(`${guardedRoot}/form/${nativeQuestion.id}/reply`, { answer: { q0: "B" } })
            const questionReply = yield* settled()
            const questionText = reply(questionReply)
            expect(questionText.slice(questionText.lastIndexOf("bridge:unpaired:"))).toContain(
              'User has answered your questions: \\"Which layout?\\"=\\"B\\".',
            )
            const guardedAfterQuestion = yield* call<SessionMessage.Info[]>(
              `${guardedRoot}/message?order=asc&limit=200`,
            )
            const questionEntry = guardedAfterQuestion
              .findLast(
                (item): item is SessionMessage.Assistant => item.type === "assistant" && item.finish === "tool-calls",
              )
              ?.content.find((part) => part.type === "tool" && part.name === "question")
            expect(questionEntry).toMatchObject({
              id: (nativeQuestion.metadata as { tool?: { id?: string } }).tool?.id,
              state: { status: "completed", metadata: { answers: [["B"]] } },
            })

            // Auto-approved bridged question cancelled by the user returns MCP isError without killing the session.
            yield* call(`${guardedRoot}/prompt`, {
              text: `bridge case:${JSON.stringify({
                tool: "question",
                unpaired: true,
                arguments: {
                  questions: [
                    {
                      header: "Cancel",
                      question: "Cancel this?",
                      options: [{ label: "Yes", description: "Confirm" }],
                    },
                  ],
                },
              })}`,
            })
            const cancelledQuestion = yield* call<Form.Info[]>(`${guardedRoot}/form`).pipe(
              Effect.flatMap((items) =>
                items[0] ? Effect.succeed(items[0]) : Effect.fail("waiting for cancel question"),
              ),
              Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
            )
            const cancelResponse = yield* Effect.promise(() =>
              server.fetch(new URL(`${guardedRoot}/form/${cancelledQuestion.id}`, "http://opencode.local"), {
                method: "DELETE",
              }),
            )
            expect(cancelResponse.status).toBe(204)
            const cancelledQuestionReply = yield* settled()
            const cancelledQuestionText = reply(cancelledQuestionReply)
            expect(cancelledQuestionText.slice(cancelledQuestionText.lastIndexOf("bridge:unpaired:"))).toContain(
              '"isError":true',
            )
            const guardedAfterCancel = yield* call<SessionMessage.Info[]>(`${guardedRoot}/message?order=asc&limit=200`)
            const cancelledQuestionEntry = guardedAfterCancel
              .findLast(
                (item): item is SessionMessage.Assistant => item.type === "assistant" && item.finish === "tool-calls",
              )
              ?.content.find((part) => part.type === "tool" && part.name === "question")
            expect(cancelledQuestionEntry).toMatchObject({
              id: (cancelledQuestion.metadata as { tool?: { id?: string } }).tool?.id,
            })

            const bridgeGuarded = yield* call<{ id: string }>("/api/session", {
              location: { directory: tmp.path },
              title: "ACP bridge permission rules",
              permissions: [
                { action: "execute", resource: "*", effect: "deny" },
                { action: "fixture_echo", resource: "*", effect: "ask" },
              ],
            })
            const bridgeRoot = `/api/session/${bridgeGuarded.id}`
            yield* call(`${bridgeRoot}/model`, { model: { providerID: "antigravity", id: "gemini-one" } })
            for (const decision of ["reject", "once"] as const) {
              yield* call(`${bridgeRoot}/prompt`, { text: `bridge case:${JSON.stringify({ tool: "fixture_echo" })}` })
              const pending = yield* call<{ id: string; action: string }[]>(`${bridgeRoot}/permission`).pipe(
                Effect.flatMap((data) =>
                  data[0] ? Effect.succeed(data[0]) : Effect.fail("waiting for bridge permission"),
                ),
                Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
              )
              expect(pending.action).toBe("fixture_echo")
              yield* call(`${bridgeRoot}/permission/${pending.id}/reply`, { decision })
              yield* call(`/api/experimental/session/${bridgeGuarded.id}/wait`, {})
              const messages = yield* call<SessionMessage.Info[]>(`${bridgeRoot}/message?order=asc&limit=200`)
              const message = messages.findLast((item) => item.type === "assistant")
              if (!message) throw new Error("No assistant message")
              const outcome = reply(message).slice(reply(message).lastIndexOf("bridge:true:"))
              expect(outcome).toContain("bridge:true:")
              if (decision === "once") expect(outcome).toContain("fixture-result")
              else {
                expect(outcome).toContain('"isError":true')
                expect(outcome).not.toContain("fixture-result")
              }
              expect(yield* invocations()).toBe(decision === "once" ? "called\ncalled\n" : "called\n")
            }

            const bridgeCode = yield* call<{ id: string }>("/api/session", {
              location: { directory: tmp.path },
              title: "ACP bridge Code Mode",
            })
            const codeRoot = `/api/session/${bridgeCode.id}`
            yield* call(`${codeRoot}/model`, { model: { providerID: "antigravity", id: "gemini-one" } })
            const executeCode = Effect.fnUntraced(function* (code: string) {
              yield* call(`${codeRoot}/prompt`, {
                text: `bridge case:${JSON.stringify({ tool: "execute", arguments: { code } })}`,
              })
              yield* call(`/api/experimental/session/${bridgeCode.id}/wait`, {})
              const messages = yield* call<SessionMessage.Info[]>(`${codeRoot}/message?order=asc&limit=200`)
              const message = messages.findLast((item) => item.type === "assistant")
              if (!message) throw new Error("No assistant message")
              const text = reply(message)
              expect(text).toContain("bridge:true:")
              return { message, result: text.slice(text.lastIndexOf("bridge:true:")) }
            })
            const codeReply = yield* executeCode("return await tools.fixture.echo({})")
            expect(codeReply.result).toContain("fixture-result")
            expect(codeReply.result).not.toContain('"isError":true')
            expect(yield* invocations()).toBe("called\ncalled\ncalled\n")
            const codeNative = codeReply.message.native?.acp
            if (!Schema.is(Schema.Struct({ sessionId: Schema.String }))(codeNative))
              throw new Error("No ACP checkpoint")
            const codeTranscript = yield* transcript(codeNative.sessionId)
            expect(codeTranscript.at(-1)).toContain("through `execute`")

            const invalidCode = yield* executeCode("const = ;")
            expect(invalidCode.result).toContain("SyntaxError")
            expect(invalidCode.result).toContain('"isError":true')
            expect(yield* invocations()).toBe("called\ncalled\ncalled\n")

            yield* call(`${guardedRoot}/prompt`, {
              text: `bridge case:${JSON.stringify({ tool: "fixture_echo", direct: true })}`,
            })
            expect(reply(yield* settled())).toContain("fixture-result")

            // Auto-approved ACP mode still enforces OpenCode's own ask permission policy for bridged tools.
            const beforeAutoAsk = (yield* invocations()).split("\n").filter(Boolean).length
            for (const decision of ["reject", "once"] as const) {
              yield* call(`${bridgeRoot}/prompt`, {
                text: `bridge case:${JSON.stringify({ tool: "fixture_echo", unpaired: true })}`,
              })
              const pending = yield* call<{ id: string; action: string }[]>(`${bridgeRoot}/permission`).pipe(
                Effect.flatMap((data) =>
                  data[0] ? Effect.succeed(data[0]) : Effect.fail("waiting for auto-approved bridge permission"),
                ),
                Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
              )
              expect(pending.action).toBe("fixture_echo")
              yield* call(`${bridgeRoot}/permission/${pending.id}/reply`, { decision })
              yield* call(`/api/experimental/session/${bridgeGuarded.id}/wait`, {})
              const messages = yield* call<SessionMessage.Info[]>(`${bridgeRoot}/message?order=asc&limit=200`)
              const message = messages.findLast((item) => item.type === "assistant")
              if (!message) throw new Error("No assistant message")
              const outcome = reply(message).slice(reply(message).lastIndexOf("bridge:unpaired:"))
              expect(outcome).toContain("bridge:unpaired:")
              if (decision === "once") expect(outcome).toContain("fixture-result")
              else {
                expect(outcome).toContain('"isError":true')
                expect(outcome).not.toContain("fixture-result")
              }
              const afterCount = (yield* invocations()).split("\n").filter(Boolean).length
              expect(afterCount).toBe(decision === "once" ? beforeAutoAsk + 1 : beforeAutoAsk)
            }

            // Auto-approved Code Mode execute pairs cleanly without session/request_permission.
            yield* call(`${codeRoot}/prompt`, {
              text: `bridge case:${JSON.stringify({
                tool: "execute",
                unpaired: true,
                arguments: { code: "return await tools.fixture.echo({})" },
              })}`,
            })
            yield* call(`/api/experimental/session/${bridgeCode.id}/wait`, {})
            const autoCodeMessages = yield* call<SessionMessage.Info[]>(`${codeRoot}/message?order=asc&limit=200`)
            const autoCodeReply = autoCodeMessages.findLast((item) => item.type === "assistant")
            if (!autoCodeReply || autoCodeReply.type !== "assistant") throw new Error("No auto-approved code reply")
            expect(reply(autoCodeReply).slice(reply(autoCodeReply).lastIndexOf("bridge:unpaired:"))).toContain(
              "fixture-result",
            )
            const autoCodePart = autoCodeMessages
              .findLast(
                (item): item is SessionMessage.Assistant => item.type === "assistant" && item.finish === "tool-calls",
              )
              ?.content.find((part) => part.type === "tool" && part.name === "execute")
            expect(autoCodePart).toMatchObject({ state: { status: "completed" } })

            const work = yield* call<{ id: string }>("/api/session", {
              location: { directory: tmp.path },
              title: "ACP background work",
            })
            const workRoot = `/api/session/${work.id}`
            const workMessages = () => call<SessionMessage.Info[]>(`${workRoot}/message?order=asc&limit=200`)
            const workWait = () => call(`/api/experimental/session/${work.id}/wait`, {})
            yield* call(`${workRoot}/model`, { model: { providerID: "antigravity", id: "gemini-one" } })
            yield* call(`${workRoot}/prompt`, { text: "inspect bridged subagents" })
            yield* workWait()
            const listedSubagents = (yield* workMessages()).findLast((item) => item.type === "assistant")
            if (!listedSubagents) throw new Error("No bridged tool listing")
            expect(reply(listedSubagents)).toContain("- acp-child:")
            expect(reply(listedSubagents)).toContain("- acp-native-override:")
            expect(reply(listedSubagents)).toContain("- acp-inherited:")
            expect(reply(listedSubagents)).toContain("- acp-model:")
            const listedText = reply(listedSubagents)
            const listedTools = JSON.parse(
              listedText.slice(listedText.lastIndexOf("bridge-tools:") + "bridge-tools:".length),
            ).result.tools as { name: string; _meta?: Record<string, unknown> }[]
            expect(listedTools.find((tool) => tool.name === "shell")?._meta).toEqual({ "antigravity/alwaysLoad": true })
            expect(listedTools.find((tool) => tool.name === "subagent")?._meta).toEqual({
              "antigravity/alwaysLoad": true,
            })
            expect(listedTools.find((tool) => tool.name === "question")?._meta).toEqual({
              "antigravity/alwaysLoad": true,
            })
            expect(listedTools.find((tool) => tool.name === "execute")?._meta).toEqual({
              "antigravity/alwaysLoad": true,
            })
            expect(
              listedTools
                .filter(
                  (item) =>
                    item.name !== "shell" &&
                    item.name !== "subagent" &&
                    item.name !== "question" &&
                    item.name !== "execute" &&
                    item._meta !== undefined,
                )
                .map((item) => item.name),
            ).toEqual([])
            const noChild = yield* call<{ id: string }>("/api/session", { location: { directory: tmp.path } })
            const noChildRoot = `/api/session/${noChild.id}`
            yield* call(`${noChildRoot}/model`, { model: { providerID: "antigravity", id: "gemini-one" } })
            yield* call(`${noChildRoot}/agent`, { agent: "acp-no-child" })
            yield* call(`${noChildRoot}/prompt`, { text: "inspect bridged subagents" })
            yield* call(`/api/experimental/session/${noChild.id}/wait`, {})
            const noChildMessages = yield* call<SessionMessage.Info[]>(`${noChildRoot}/message?order=asc&limit=200`)
            const noChildReply = noChildMessages.findLast((item) => item.type === "assistant")
            if (!noChildReply) throw new Error("No bridged tool listing")
            const noChildTools = reply(noChildReply).slice(reply(noChildReply).lastIndexOf("bridge-tools:"))
            expect(noChildTools).not.toContain('"name":"subagent"')
            const noChildListing = JSON.parse(noChildTools.slice("bridge-tools:".length)).result.tools as {
              name: string
              _meta?: Record<string, unknown>
            }[]
            expect(noChildListing.find((tool) => tool.name === "shell")?._meta).toEqual({
              "antigravity/alwaysLoad": true,
            })
            expect(noChildListing.find((tool) => tool.name === "question")?._meta).toEqual({
              "antigravity/alwaysLoad": true,
            })
            expect(noChildListing.find((tool) => tool.name === "execute")?._meta).toEqual({
              "antigravity/alwaysLoad": true,
            })
            expect(
              noChildListing
                .filter(
                  (item) =>
                    item.name !== "shell" &&
                    item.name !== "question" &&
                    item.name !== "execute" &&
                    item._meta !== undefined,
                )
                .map((item) => item.name),
            ).toEqual([])
            yield* call(`${workRoot}/prompt`, {
              text: `bridge case:${JSON.stringify({ tool: "shell", arguments: { command: "echo fg-ok" } })}`,
            })
            yield* workWait()
            const foreground = (yield* workMessages()).findLast((item) => item.type === "assistant")
            if (!foreground) throw new Error("No foreground reply")
            expect(reply(foreground).slice(reply(foreground).lastIndexOf("bridge:true:"))).toContain("fg-ok")
            yield* call(`${workRoot}/prompt`, {
              text: `bridge case:${JSON.stringify({ tool: "shell", direct: true, arguments: { command: "echo direct-ok" } })}`,
            })
            yield* workWait()
            const turnTool = (items: readonly SessionMessage.Info[], endIndex: number, name: string) => {
              for (let index = endIndex; index >= 0; index--) {
                const item = items[index]
                if (!item || item.type !== "assistant") break
                const part = item.content.find((entry) => entry.type === "tool" && entry.name === name)
                if (part) return part
              }
            }
            const directShellItems = yield* workMessages()
            const directShellIndex = directShellItems.findLastIndex((item) => item.type === "assistant")
            const directShell = directShellIndex >= 0 ? directShellItems[directShellIndex] : undefined
            if (!directShell) throw new Error("No direct shell reply")
            expect(reply(directShell).slice(reply(directShell).lastIndexOf("bridge:true:"))).toContain("direct-ok")
            if (directShell.type !== "assistant") throw new Error("Not an assistant message")
            const directPart = turnTool(directShellItems, directShellIndex, "shell")
            if (!directPart || directPart.type !== "tool" || directPart.state.status !== "completed")
              throw new Error("No completed direct shell")
            expect(directPart.state.metadata?.exit).toBe(0)
            const workNative = foreground.type === "assistant" ? foreground.native?.acp : undefined
            if (!Schema.is(Schema.Struct({ sessionId: Schema.String }))(workNative))
              throw new Error("No ACP checkpoint")
            const releaseShell = path.join(tmp.path, "release-background-shell")
            yield* call(`${workRoot}/prompt`, {
              text: `bridge case:${JSON.stringify({ tool: "shell", direct: true, arguments: { command: `while [ ! -f "${releaseShell}" ]; do sleep 0.05; done; sleep 1; echo bg-ok`, background: true } })}`,
            })
            yield* workWait()
            const backgroundItems = yield* workMessages()
            const backgroundIndex = backgroundItems.findLastIndex(
              (item) =>
                item.type === "assistant" &&
                reply(item).includes("bridge case:") &&
                reply(item).includes("sleep 1; echo bg-ok"),
            )
            const background = backgroundIndex >= 0 ? backgroundItems[backgroundIndex] : undefined
            if (!background) throw new Error("No background reply")
            expect(reply(background)).toContain("shell ID: sh_")
            const shellID = reply(background).match(/shell ID: (sh_[\w-]+)/)?.[1]
            if (!shellID || background.type !== "assistant") throw new Error("No background shell ID")
            const backgroundPart = turnTool(backgroundItems, backgroundIndex, "shell")
            if (!backgroundPart || backgroundPart.type !== "tool" || backgroundPart.state.status !== "completed")
              throw new Error("No completed background shell")
            expect(backgroundPart.state.metadata?.status).toBe("running")
            expect(backgroundPart.state.metadata?.shellID).toBe(shellID)
            expect(typeof backgroundPart.state.metadata?.pid).toBe("number")
            const shells = yield* call<Array<{ id: string; metadata: { callID?: string } }>>("/api/shell")
            expect(shells.find((item) => item.id === shellID)?.metadata.callID).toBe(backgroundPart.id)
            yield* Effect.promise(() => fs.writeFile(releaseShell, "release"))
            const reported = yield* transcript(workNative.sessionId).pipe(
              Effect.flatMap((items) =>
                items.some((item) => item.includes("bg-ok") && item.startsWith("Background work you started"))
                  ? Effect.succeed(items)
                  : Effect.fail("waiting for background report"),
              ),
              Effect.retry({ schedule: Schedule.spaced("100 millis"), times: 100 }),
            )
            expect(reported.findLast((item) => item.startsWith("Background work you started"))).toContain("bg-ok")

            // Auto-approved direct shell (foreground + background) keeps callID parity and metadata without permission requests.
            yield* call(`${workRoot}/prompt`, {
              text: `bridge case:${JSON.stringify({
                tool: "shell",
                direct: true,
                unpaired: true,
                arguments: { command: "echo direct-auto-ok" },
              })}`,
            })
            yield* workWait()
            const directAutoItems = yield* workMessages()
            const directAutoIndex = directAutoItems.findLastIndex((item) => item.type === "assistant")
            const directAutoShell = directAutoIndex >= 0 ? directAutoItems[directAutoIndex] : undefined
            if (!directAutoShell || directAutoShell.type !== "assistant")
              throw new Error("No auto-approved direct shell")
            expect(reply(directAutoShell).slice(reply(directAutoShell).lastIndexOf("bridge:unpaired:"))).toContain(
              "direct-auto-ok",
            )
            const directAutoPart = turnTool(directAutoItems, directAutoIndex, "shell")
            if (!directAutoPart || directAutoPart.type !== "tool" || directAutoPart.state.status !== "completed")
              throw new Error("No completed auto-approved direct shell")
            expect(directAutoPart.state.metadata?.exit).toBe(0)

            const releaseAutoShell = path.join(tmp.path, "release-auto-background-shell")
            yield* call(`${workRoot}/prompt`, {
              text: `bridge case:${JSON.stringify({
                tool: "shell",
                direct: true,
                unpaired: true,
                arguments: {
                  command: `while [ ! -f "${releaseAutoShell}" ]; do sleep 0.05; done; echo bg-auto-ok`,
                  background: true,
                },
              })}`,
            })
            yield* workWait()
            const autoBgItems = yield* workMessages()
            const autoBgPromptIndex = autoBgItems.findLastIndex(
              (item) => item.type === "user" && item.text.includes("bg-auto-ok"),
            )
            expect(autoBgPromptIndex).toBeGreaterThanOrEqual(0)
            const autoBgTurn = autoBgItems.slice(autoBgPromptIndex + 1)
            const autoBgIndex = autoBgTurn.findLastIndex(
              (item) => item.type === "assistant" && reply(item).includes("shell ID: sh_"),
            )
            const autoBg = autoBgIndex >= 0 ? autoBgTurn[autoBgIndex] : undefined
            if (!autoBg || autoBg.type !== "assistant") throw new Error("No auto-approved background shell reply")
            const autoShellID = reply(autoBg).match(/shell ID: (sh_[\w-]+)/)?.[1]
            if (!autoShellID) throw new Error("No auto-approved background shell ID")
            expect(autoShellID).not.toBe(shellID)
            const autoBgPart = turnTool(autoBgTurn, autoBgIndex, "shell")
            if (!autoBgPart || autoBgPart.type !== "tool" || autoBgPart.state.status !== "completed")
              throw new Error("No completed auto-approved background shell")
            expect(autoBgPart.state.metadata?.status).toBe("running")
            expect(autoBgPart.state.metadata?.shellID).toBe(autoShellID)
            const autoShells = yield* call<Array<{ id: string; metadata: { callID?: string } }>>("/api/shell")
            expect(autoShells.find((item) => item.id === autoShellID)?.metadata.callID).toBe(autoBgPart.id)
            yield* Effect.promise(() => fs.writeFile(releaseAutoShell, "release"))
            const autoReported = yield* transcript(workNative.sessionId).pipe(
              Effect.flatMap((items) =>
                items.some((item) => item.includes("bg-auto-ok") && item.startsWith("Background work you started"))
                  ? Effect.succeed(items)
                  : Effect.fail("waiting for auto-approved background report"),
              ),
              Effect.retry({ schedule: Schedule.spaced("100 millis"), times: 100 }),
            )
            expect(autoReported.findLast((item) => item.startsWith("Background work you started"))).toContain(
              "bg-auto-ok",
            )

            // Auto-approved direct subagent call pairs cleanly and spawns the child session.
            const childrenBeforeAutoSubagent = yield* call<{ id: string }[]>(`/api/session?parentID=${work.id}`)
            yield* call(`${workRoot}/prompt`, {
              text: `bridge case:${JSON.stringify({
                tool: "subagent",
                direct: true,
                unpaired: true,
                arguments: { agent: "acp-child", description: "Auto child task", prompt: "auto-child-marker" },
              })}`,
            })
            yield* workWait()
            const autoChildItems = yield* workMessages()
            const autoChildPromptIndex = autoChildItems.findLastIndex(
              (item) => item.type === "user" && item.text.includes("auto-child-marker"),
            )
            expect(autoChildPromptIndex).toBeGreaterThanOrEqual(0)
            const autoChildTurn = autoChildItems.slice(autoChildPromptIndex + 1)
            const autoChildIndex = autoChildTurn.findLastIndex((item) => item.type === "assistant")
            const autoChildStart = autoChildIndex >= 0 ? autoChildTurn[autoChildIndex] : undefined
            if (!autoChildStart || autoChildStart.type !== "assistant")
              throw new Error("No auto-approved child start reply")
            expect(reply(autoChildStart)).toContain("sessionID")
            const autoChildPart = turnTool(autoChildTurn, autoChildIndex, "subagent")
            expect(autoChildPart).toMatchObject({ state: { status: "completed" } })
            expect((yield* call<{ id: string }[]>(`/api/session?parentID=${work.id}`)).length).toBeGreaterThan(
              childrenBeforeAutoSubagent.length,
            )
            yield* call(`${workRoot}/prompt`, {
              text: `bridge case:${JSON.stringify({
                tool: "subagent",
                arguments: { agent: "acp-child", description: "Child task", prompt: "child-answer-marker" },
              })}`,
            })
            yield* workWait()
            const childStart = (yield* workMessages()).findLast((item) => item.type === "assistant")
            if (!childStart) throw new Error("No child start reply")
            expect(reply(childStart)).toContain("sessionID")
            const childReport = yield* transcript(workNative.sessionId).pipe(
              Effect.flatMap((items) =>
                items.some((item) => item.startsWith("Background work you started") && item.includes("ORDINARY_REPLY"))
                  ? Effect.succeed(items)
                  : Effect.fail("waiting for child report"),
              ),
              Effect.retry({ schedule: Schedule.spaced("100 millis"), times: 100 }),
            )
            expect(childReport.findLast((item) => item.startsWith("Background work you started"))).toContain(
              "ORDINARY_REPLY",
            )
            const childrenBeforeAcpSubagents = yield* call<{ id: string }[]>(`/api/session?parentID=${work.id}`)
            yield* call(`${workRoot}/prompt`, {
              text: `bridge case:${JSON.stringify({
                tool: "subagent",
                arguments: {
                  agent: "acp-inherited",
                  description: "Inherited ACP child",
                  prompt: "inspect bridged subagents",
                },
              })}`,
            })
            yield* workWait()
            const inheritedStart = (yield* workMessages()).findLast((item) => item.type === "assistant")
            if (!inheritedStart) throw new Error("No inherited ACP child start reply")
            expect(reply(inheritedStart)).toContain("sessionID")
            const inheritedReport = yield* transcript(workNative.sessionId).pipe(
              Effect.flatMap((items) =>
                items.some((item) => item.startsWith("Background work you started") && item.includes("bridge-tools:"))
                  ? Effect.succeed(items)
                  : Effect.fail("waiting for inherited ACP child report"),
              ),
              Effect.retry({ schedule: Schedule.spaced("100 millis"), times: 100 }),
            )
            const inheritedChildren = yield* call<{ id: string; model?: { providerID: string; id: string } }[]>(
              `/api/session?parentID=${work.id}`,
            )
            const inheritedChild = inheritedChildren.find(
              (child) => !childrenBeforeAcpSubagents.some((before) => before.id === child.id),
            )
            if (!inheritedChild) throw new Error("No inherited ACP child session found")
            expect(inheritedChild.model).toMatchObject({ providerID: "antigravity", id: "gemini-one" })
            const inheritedChildReply = (yield* call<SessionMessage.Info[]>(
              `/api/session/${inheritedChild.id}/message?order=asc&limit=200`,
            )).findLast((item) => item.type === "assistant")
            if (!inheritedChildReply) throw new Error("No inherited ACP child assistant reply")
            // At default subagent_depth=2 (v2.6.4+), a depth-1 ACP child session is still offered the subagent tool.
            const childBridgeTools = JSON.parse(
              reply(inheritedChildReply).slice(
                reply(inheritedChildReply).lastIndexOf("bridge-tools:") + "bridge-tools:".length,
              ),
            ).result.tools as { name: string }[]
            expect(childBridgeTools.some((tool) => tool.name === "shell")).toBe(true)
            expect(childBridgeTools.some((tool) => tool.name === "subagent")).toBe(true)
            expect(
              inheritedReport.findLast(
                (item) => item.startsWith("Background work you started") && item.includes("bridge-tools:"),
              ),
            ).toContain("gemini-one:")

            yield* call(`${workRoot}/prompt`, {
              text: `bridge case:${JSON.stringify({
                tool: "subagent",
                arguments: {
                  agent: "acp-model",
                  description: "Configured ACP child",
                  prompt: "configured-acp-child-ok",
                },
              })}`,
            })
            yield* workWait()
            const configuredStart = (yield* workMessages()).findLast((item) => item.type === "assistant")
            if (!configuredStart) throw new Error("No configured ACP child start reply")
            expect(reply(configuredStart)).toContain("sessionID")
            yield* transcript(workNative.sessionId).pipe(
              Effect.flatMap((items) =>
                items.some(
                  (item) => item.startsWith("Background work you started") && item.includes("configured-acp-child-ok"),
                )
                  ? Effect.succeed(items)
                  : Effect.fail("waiting for configured ACP child report"),
              ),
              Effect.retry({ schedule: Schedule.spaced("100 millis"), times: 100 }),
            )
            expect(yield* call<{ id: string }[]>(`/api/session?parentID=${work.id}`)).toHaveLength(
              childrenBeforeAcpSubagents.length + 2,
            )

            for (const mode of ["allow", "once", "reject", "deny"] as const) {
              const guardedShell = yield* call<{ id: string }>("/api/session", {
                location: { directory: tmp.path },
                permissions: [
                  { action: "shell", resource: "*", effect: mode === "once" || mode === "reject" ? "ask" : mode },
                ],
              })
              const shellRoot = `/api/session/${guardedShell.id}`
              const marker = path.join(tmp.path, `shell-permission-${mode}`)
              yield* call(`${shellRoot}/model`, { model: { providerID: "antigravity", id: "gemini-one" } })
              yield* call(`${shellRoot}/prompt`, {
                text: `bridge case:${JSON.stringify({ tool: "shell", arguments: { command: `touch "${marker}"` } })}`,
              })
              if (mode === "once" || mode === "reject") {
                const pending = yield* call<{ id: string; action: string }[]>(`${shellRoot}/permission`).pipe(
                  Effect.flatMap((items) =>
                    items[0] ? Effect.succeed(items[0]) : Effect.fail("waiting for shell permission"),
                  ),
                  Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
                )
                expect(pending.action).toBe("shell")
                yield* call(`${shellRoot}/permission/${pending.id}/reply`, { decision: mode })
              }
              yield* call(`/api/experimental/session/${guardedShell.id}/wait`, {})
              expect(yield* Effect.promise(() => Bun.file(marker).exists())).toBe(mode === "allow" || mode === "once")
            }
            for (const hold of [false, true]) {
              const lifetime = yield* call<{ id: string }>("/api/session", { location: { directory: tmp.path } })
              const lifetimeRoot = `/api/session/${lifetime.id}`
              const started = path.join(tmp.path, `lifetime-started-${hold}`)
              const late = path.join(tmp.path, `lifetime-late-${hold}`)
              yield* call(`${lifetimeRoot}/model`, { model: { providerID: "antigravity", id: "gemini-one" } })
              yield* call(`${lifetimeRoot}/prompt`, {
                text: `bridge case:${JSON.stringify({
                  tool: "shell",
                  arguments: { command: `touch "${started}"; sleep 3; touch "${late}"` },
                  startMarker: started,
                  hold,
                })}`,
              })
              yield* Effect.promise(() => Bun.file(started).exists()).pipe(
                Effect.flatMap((exists) => (exists ? Effect.void : Effect.fail("waiting for foreground command"))),
                Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 200 }),
              )
              if (hold) {
                const deleted = yield* Effect.promise(() =>
                  server.fetch(new URL(lifetimeRoot, "http://opencode.local"), { method: "DELETE" }),
                )
                expect(deleted.status).toBe(204)
              } else yield* call(`/api/experimental/session/${lifetime.id}/wait`, {})
              yield* Effect.sleep("5 seconds")
              expect(yield* Effect.promise(() => Bun.file(late).exists())).toBe(false)
            }
            yield* call(`${workRoot}/prompt`, {
              text: `bridge case:${JSON.stringify({
                tool: "shell",
                arguments: { command: "sleep 2; echo detached-ok", timeout: 1000 },
              })}`,
            })
            yield* workWait()
            const timed = (yield* workMessages()).findLast(
              (item) =>
                item.type === "assistant" &&
                reply(item).includes("bridge case:") &&
                reply(item).includes("sleep 2; echo detached-ok"),
            )
            if (!timed) throw new Error("No timed shell reply")
            expect(reply(timed)).toContain("shell ID: sh_")
            const detached = yield* transcript(workNative.sessionId).pipe(
              Effect.flatMap((items) =>
                items.some((item) => item.startsWith("Background work you started") && item.includes("detached-ok"))
                  ? Effect.succeed(items)
                  : Effect.fail("waiting for detached shell"),
              ),
              Effect.retry({ schedule: Schedule.spaced("100 millis"), times: 100 }),
            )
            expect(detached.findLast((item) => item.startsWith("Background work you started"))).toContain("detached-ok")

            // An automation's prompt starts its own turn as a new request, in an existing session and in a new child.
            const automate = (name: string, to: object) =>
              call<{ id: string }>("/api/experimental/automation", {
                name,
                sessionID: work.id,
                trigger: { type: "every", every: "1 hour" },
                action: { type: "prompt", prompt: `${name}-prompt`, to },
              }).pipe(Effect.flatMap((item) => call(`/api/experimental/automation/${item.id}/run`, {})))
            yield* workWait()
            yield* automate("automated-session", { session: work.id })
            yield* workWait()
            const automated = (yield* transcript(workNative.sessionId)).at(-1)
            expect(automated).toContain("automated-session-prompt")
            expect(automated).not.toContain("Background work you started")
            expect(automated).not.toContain("not a user request")
            expect(reply((yield* workMessages()).findLast((item) => item.type === "assistant")!)).toContain(
              "automated-session-prompt",
            )
            yield* automate("automated-child", { subagent: "acp-model" })
            const automatedChild = (yield* call<{ id: string; title?: string }[]>(
              `/api/session?parentID=${work.id}`,
            )).find((item) => item.title === "automated-child")
            if (!automatedChild) throw new Error("No automated child session")
            yield* call(`/api/experimental/session/${automatedChild.id}/wait`, {})
            const automatedReply = (yield* call<SessionMessage.Info[]>(
              `/api/session/${automatedChild.id}/message?order=asc&limit=200`,
            )).findLast((item) => item.type === "assistant")
            if (!automatedReply) throw new Error("No automated child reply")
            expect(reply(automatedReply)).toContain("automated-child-prompt")

            const drainSession = yield* call<{ id: string }>("/api/session", { location: { directory: tmp.path } })
            const drainUser = (yield* workMessages()).find((item) => item.type === "user")
            if (!drainUser || drainUser.type !== "user") throw new Error("No user message")
            const drainStarted = path.join(tmp.path, "drain-started")
            const drainLate = path.join(tmp.path, "drain-late")
            const blocked = yield* Deferred.make<void>()
            const release = yield* Deferred.make<void>()
            const gatedBus: Bus.Interface = {
              ...bus,
              publish: (definition, data, options) =>
                definition.type === SessionEvent.Text.Ended.type &&
                Schema.is(Schema.Struct({ text: Schema.String }))(data) &&
                data.text.includes("drain-probe")
                  ? Deferred.succeed(blocked, undefined).pipe(
                      Effect.andThen(Deferred.await(release)),
                      Effect.andThen(bus.publish(definition, data, options)),
                    )
                  : bus.publish(definition, data, options),
            }
            const drainText = `bridge case:${JSON.stringify({
              tool: "shell",
              arguments: { command: `touch "${drainStarted}"; sleep 3; touch "${drainLate}"` },
              startMarker: drainStarted,
              drainProbe: true,
            })}`
            yield* Effect.gen(function* () {
              const acp = yield* SessionAcpTurn.make
              const running = yield* acp
                .run({
                  backend: { ...antigravityBackend, command: [executable, "acp"] },
                  cwd: tmp.path,
                  sessionID: SessionSchema.ID.make(drainSession.id),
                  agent: Agent.ID.make("build"),
                  model: Model.Ref.make({ providerID: Provider.ID.antigravity, id: Model.ID.make("gemini-one") }),
                  modelID: "gemini-one",
                  prior: [],
                  current: [{ ...drainUser, text: drainText }],
                })
                .pipe(Effect.forkScoped)
              yield* Deferred.await(blocked).pipe(Effect.timeout("10 seconds"))
              yield* Effect.sleep("4 seconds")
              const late = yield* Effect.promise(() => Bun.file(drainLate).exists())
              yield* Deferred.succeed(release, undefined)
              yield* Fiber.join(running)
              expect(late).toBe(false)
            }).pipe(
              Effect.provideService(Bus.Service, gatedBus),
              Effect.provide(locations.get(Location.Ref.make({ directory: AbsolutePath.make(tmp.path) }))),
              Effect.provide(
                LayerNode.compile(SessionStore.node, {
                  replacements: [
                    Database.node.replace(
                      Layer.succeed(Database.Service, Context.get(server.context, Database.Service)),
                    ),
                  ],
                }),
              ),
              Effect.provide(server.context),
            )

            const migrationPromptCapability = path.join(tmp.path, ".acp-fixture-system-prompt")
            yield* Effect.promise(() => Bun.write(migrationPromptCapability, "1"))
            const migration = yield* call<{ id: string }>("/api/session", {
              location: { directory: tmp.path },
              permissions: [
                { action: "execute", resource: "*", effect: "deny" },
                { action: "fixture_echo", resource: "*", effect: "deny" },
              ],
            })
            const migrationRoot = `/api/session/${migration.id}`
            yield* call(`${migrationRoot}/model`, { model: { providerID: "antigravity", id: "gemini-one" } })
            const migrationPrompt = (text: string) =>
              call(`${migrationRoot}/prompt`, { text }).pipe(
                Effect.andThen(call(`/api/experimental/session/${migration.id}/wait`, {})),
              )
            yield* migrationPrompt("before bridge")
            const migrationMessages = () => call<SessionMessage.Info[]>(`${migrationRoot}/message?order=asc&limit=200`)
            const first = (yield* migrationMessages()).findLast((item) => item.type === "assistant")
            const migrationNative = first?.type === "assistant" ? first.native?.acp : undefined
            if (!Schema.is(Schema.Struct({ sessionId: Schema.String }))(migrationNative))
              throw new Error("No ACP checkpoint")
            expect(migrationNative).not.toHaveProperty("mcpInstructions")
            const migrationTranscript = () => transcript(migrationNative.sessionId)
            expect((yield* migrationTranscript()).at(-1)).not.toContain("<mcp_instructions>")
            yield* call(
              migrationRoot,
              {
                permissions: [{ action: "execute", resource: "*", effect: "deny" }],
              },
              "PATCH",
            )
            yield* migrationPrompt("after bridge")
            expect((yield* migrationTranscript()).at(-1)).toContain(
              "Fixture instructions: echo returns fixture-result.",
            )
            const migrationResumed = (yield* migrationMessages()).findLast((item) => item.type === "assistant")
            expect(migrationResumed?.native?.acp).toMatchObject({
              sessionId: migrationNative.sessionId,
              mcpInstructions: expect.any(String),
            })
            const migrationState = () =>
              Effect.promise(() =>
                Bun.file(path.join(tmp.path, `.acp-fixture-${migrationNative.sessionId}.json`)).json(),
              )
            const oldBridge = (yield* migrationState()).bridgeName as string
            expect(oldBridge).toMatch(/^opencode-[0-9a-f]{8}$/)
            expect((yield* migrationTranscript()).at(-1)).toContain("<opencode_acp_runtime>")
            expect((yield* migrationTranscript()).at(-1)).toContain(oldBridge)
            yield* migrationPrompt("after bridge again")
            expect((yield* migrationTranscript()).at(-1)).not.toContain("<mcp_instructions>")
            expect((yield* migrationTranscript()).at(-1)).not.toContain("<opencode_acp_runtime>")
            const migrationNoDiscover = path.join(tmp.path, ".acp-fixture-no-discover")
            yield* Effect.promise(() => Bun.write(migrationNoDiscover, "1"))
            yield* call(migrationRoot, { permissions: [{ action: "shell", resource: "*", effect: "ask" }] }, "PATCH")
            yield* migrationPrompt("after Code Mode")
            expect((yield* migrationTranscript()).at(-1)).toContain("through `execute`")
            const replacementState = yield* migrationState()
            expect(replacementState.bridgeName).not.toBe(oldBridge)
            const replacementPrompt = (yield* migrationTranscript()).at(-1)
            expect(replacementPrompt).toContain("<opencode_acp_runtime>")
            expect(replacementPrompt).toContain(replacementState.bridgeName)
            expect(replacementPrompt).not.toContain(oldBridge)
            expect(replacementPrompt).not.toContain("shell commands")
            expect(replacementState.sessionMeta.antigravity.systemPrompt.append).toContain("OpenCode's `shell` tool")
            const migrationShellCall = {
              toolCallId: "replacement-shell",
              kind: "execute",
              title: "echo hi",
              rawInput: { CommandLine: "echo hi" },
            }
            const migrationPending = () =>
              call<{ id: string; action: string }[]>(`${migrationRoot}/permission`).pipe(
                Effect.flatMap((data) =>
                  data[0] ? Effect.succeed(data[0]) : Effect.fail("waiting for shell permission"),
                ),
                Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
              )
            yield* call(`${migrationRoot}/prompt`, { text: `permission case:${JSON.stringify(migrationShellCall)}` })
            const beforeDiscovery = yield* migrationPending()
            expect(beforeDiscovery.action).toBe("shell")
            yield* call(`${migrationRoot}/permission/${beforeDiscovery.id}/reply`, { decision: "reject" })
            yield* call(`/api/experimental/session/${migration.id}/wait`, {})
            yield* Effect.promise(() => fs.unlink(migrationNoDiscover))
            yield* migrationPrompt("inspect bridged subagents")
            yield* migrationPrompt("after Code Mode again")
            expect((yield* migrationTranscript()).at(-1)).not.toContain("<mcp_instructions>")
            expect((yield* migrationTranscript()).at(-1)).not.toContain("<opencode_acp_runtime>")
            expect((yield* migrationState()).bridgeName).not.toBe(oldBridge)
            yield* migrationPrompt(`permission case:${JSON.stringify(migrationShellCall)}`)
            const migrationShell = (yield* migrationMessages()).findLast((item) => item.type === "assistant")
            if (!migrationShell) throw new Error("No replacement bridge shell reply")
            expect(reply(migrationShell)).toEndWith("permission:false")
            expect(yield* call(`${migrationRoot}/permission`)).toEqual([])
            yield* migrationPrompt(
              `permission case:${JSON.stringify({
                toolCallId: "old-bridge",
                name: `mcp_${oldBridge}_shell`,
                kind: "other",
                rawInput: { command: "echo hi" },
              })}`,
            )
            const oldBridgeReply = (yield* migrationMessages()).findLast((item) => item.type === "assistant")
            if (!oldBridgeReply) throw new Error("No old bridge reply")
            expect(reply(oldBridgeReply)).toEndWith("permission:false")
            yield* call(
              migrationRoot,
              {
                permissions: [
                  { action: "execute", resource: "*", effect: "deny" },
                  { action: "fixture_echo", resource: "*", effect: "deny" },
                ],
              },
              "PATCH",
            )
            yield* migrationPrompt("instructions removed")
            expect((yield* migrationTranscript()).at(-1)).toContain("MCP server instructions are no longer available.")
            expect((yield* migrationTranscript()).at(-1)).toContain(
              "These MCP server instructions apply to the tools OpenCode provides in this session.",
            )
            const removed = (yield* migrationMessages()).findLast((item) => item.type === "assistant")
            expect(removed?.native?.acp).not.toHaveProperty("mcpInstructions")
            yield* migrationPrompt("instructions still removed")
            const afterRemoval = (yield* migrationTranscript()).at(-1)
            expect(afterRemoval).not.toContain("MCP server instructions are no longer available.")
            expect(afterRemoval).not.toContain("<mcp_instructions>")
            expect(afterRemoval).not.toContain("These MCP server instructions apply to the tools OpenCode provides")
            const holdPermission = path.join(tmp.path, ".acp-fixture-hold-permission")
            const permissionWaiting = path.join(tmp.path, ".acp-fixture-permission-waiting")
            yield* Effect.promise(() => Bun.write(holdPermission, "1"))
            yield* call(migrationRoot, { permissions: [{ action: "shell", resource: "*", effect: "deny" }] }, "PATCH")
            yield* migrationPrompt("inspect bridged subagents")
            const shellRemovedList = (yield* migrationMessages()).findLast((item) => item.type === "assistant")
            if (!shellRemovedList) throw new Error("No replacement bridge tool list")
            expect(reply(shellRemovedList)).toContain("bridge-tools:")
            expect(reply(shellRemovedList)).toContain('"name":"subagent"')
            expect(reply(shellRemovedList)).not.toContain('"name":"shell"')
            yield* call(`${migrationRoot}/prompt`, { text: `permission case:${JSON.stringify(migrationShellCall)}` })
            yield* Effect.promise(() => Bun.file(permissionWaiting).exists()).pipe(
              Effect.filterOrFail(
                (exists) => exists,
                () => "waiting for fixture permission",
              ),
              Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
            )
            const withoutShell = yield* migrationState()
            expect(withoutShell.sessionMeta.antigravity.systemPrompt.append).not.toContain("OpenCode's `shell` tool")
            yield* call(migrationRoot, { permissions: [{ action: "shell", resource: "*", effect: "ask" }] }, "PATCH")
            yield* Effect.promise(() => fs.unlink(holdPermission))
            const removedShellPermission = yield* migrationPending()
            expect(removedShellPermission.action).toBe("shell")
            yield* call(`${migrationRoot}/permission/${removedShellPermission.id}/reply`, { decision: "reject" })
            yield* call(`/api/experimental/session/${migration.id}/wait`, {})
            yield* Effect.promise(() => fs.unlink(permissionWaiting))
            yield* Effect.promise(() => fs.unlink(migrationPromptCapability))

            const noMcp = path.join(tmp.path, ".acp-fixture-no-mcp")
            yield* Effect.promise(() => Bun.write(noMcp, "1"))
            const noHttpSession = yield* call<{ id: string }>("/api/session", { location: { directory: tmp.path } })
            const unsupportedRoot = `/api/session/${noHttpSession.id}`
            yield* call(`${unsupportedRoot}/model`, { model: { providerID: "antigravity", id: "gemini-one" } })
            yield* call(`${unsupportedRoot}/prompt`, { text: "without HTTP MCP" })
            yield* call(`/api/experimental/session/${noHttpSession.id}/wait`, {})
            const unsupportedMessages = yield* call<SessionMessage.Info[]>(
              `${unsupportedRoot}/message?order=asc&limit=200`,
            )
            const unsupportedReply = unsupportedMessages.findLast((item) => item.type === "assistant")
            const unsupportedNative = unsupportedReply?.type === "assistant" ? unsupportedReply.native?.acp : undefined
            if (!Schema.is(Schema.Struct({ sessionId: Schema.String }))(unsupportedNative))
              throw new Error("No ACP checkpoint")
            const unsupportedTranscript = yield* transcript(unsupportedNative.sessionId)
            expect(unsupportedTranscript.at(-1)).not.toContain("<mcp_instructions>")
            yield* Effect.promise(() => fs.unlink(noMcp))

            const nativeShell = {
              toolCallId: "call_1",
              kind: "execute",
              title: "echo hi",
              rawInput: { CommandLine: "echo hi" },
            }
            yield* ask(nativeShell)
            const ordinaryShell = yield* guardedPending()
            expect(ordinaryShell.action).toBe("shell")
            yield* call(`${guardedRoot}/permission/${ordinaryShell.id}/reply`, { decision: "reject" })
            expect(reply(yield* settled())).toEndWith("permission:false")

            const systemPrompt = path.join(tmp.path, ".acp-fixture-system-prompt")
            yield* Effect.promise(() => Bun.write(systemPrompt, "1"))
            const routingSession = Effect.fnUntraced(function* () {
              const session = yield* call<{ id: string }>("/api/session", {
                location: { directory: tmp.path },
                permissions: [{ action: "shell", resource: "*", effect: "ask" }],
              })
              const root = `/api/session/${session.id}`
              yield* call(`${root}/model`, { model: { providerID: "antigravity", id: "gemini-one" } })
              yield* call(`${root}/prompt`, { text: "routing setup" })
              yield* call(`/api/experimental/session/${session.id}/wait`, {})
              const messages = yield* call<SessionMessage.Info[]>(`${root}/message?order=asc&limit=200`)
              const message = messages.findLast((item) => item.type === "assistant")
              const native = message?.type === "assistant" ? message.native?.acp : undefined
              if (!Schema.is(Schema.Struct({ sessionId: Schema.String }))(native)) throw new Error("No ACP checkpoint")
              const state = yield* Effect.promise(() =>
                Bun.file(path.join(tmp.path, `.acp-fixture-${native.sessionId}.json`)).json(),
              )
              return { id: session.id, root, state }
            })
            const pendingShell = (root: string) =>
              call<{ id: string; action: string }[]>(`${root}/permission`).pipe(
                Effect.flatMap((data) =>
                  data[0] ? Effect.succeed(data[0]) : Effect.fail("waiting for shell permission"),
                ),
                Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
              )
            const steered = yield* routingSession()
            expect(steered.state.sessionMeta.antigravity.systemPrompt.append).toContain("OpenCode's `shell` tool")
            yield* call(`${steered.root}/prompt`, { text: `permission case:${JSON.stringify(nativeShell)}` })
            yield* call(`/api/experimental/session/${steered.id}/wait`, {})
            const steeredMessages = yield* call<SessionMessage.Info[]>(`${steered.root}/message?order=asc&limit=200`)
            const rejectedShell = steeredMessages.findLast((item) => item.type === "assistant")
            if (!rejectedShell) throw new Error("No assistant message")
            expect(reply(rejectedShell)).toEndWith("permission:false")
            expect(yield* call(`${steered.root}/permission`)).toEqual([])
            yield* call(`${steered.root}/prompt`, {
              text: `permission case:${JSON.stringify({ ...nativeShell, toolCallId: "059a9106-d552-434a-a6a2-376514ca0053:call_1" })}`,
            })
            const childShell = yield* pendingShell(steered.root)
            expect(childShell.action).toBe("shell")
            yield* call(`${steered.root}/permission/${childShell.id}/reply`, { decision: "reject" })
            yield* call(`/api/experimental/session/${steered.id}/wait`, {})

            const noDiscover = path.join(tmp.path, ".acp-fixture-no-discover")
            yield* Effect.promise(() => Bun.write(noDiscover, "1"))
            const undiscovered = yield* routingSession()
            yield* call(`${undiscovered.root}/prompt`, { text: `permission case:${JSON.stringify(nativeShell)}` })
            const undiscoveredShell = yield* pendingShell(undiscovered.root)
            expect(undiscoveredShell.action).toBe("shell")
            yield* call(`${undiscovered.root}/permission/${undiscoveredShell.id}/reply`, { decision: "reject" })
            yield* call(`/api/experimental/session/${undiscovered.id}/wait`, {})
            yield* Effect.promise(() => fs.unlink(noDiscover))

            yield* Effect.promise(() => Bun.write(noMcp, "1"))
            const unavailable = yield* routingSession()
            expect(unavailable.state.sessionMeta).toBeUndefined()
            yield* call(`${unavailable.root}/prompt`, { text: `permission case:${JSON.stringify(nativeShell)}` })
            const unavailableShell = yield* pendingShell(unavailable.root)
            expect(unavailableShell.action).toBe("shell")
            yield* call(`${unavailable.root}/permission/${unavailableShell.id}/reply`, { decision: "reject" })
            yield* call(`/api/experimental/session/${unavailable.id}/wait`, {})
            yield* Effect.promise(() => Promise.all([fs.unlink(noMcp), fs.unlink(systemPrompt)]))

            yield* ask({ toolCallId: "allowed", kind: "execute", rawInput: { CommandLine: "git status" } })
            expect(reply(yield* settled())).toEndWith("permission:true")
            for (const [server, tool, allowed] of [
              ["opencode-12345678", "execute", false],
              ["opencode", "demo_marker", false],
              ["other", "demo_marker", false],
              ["opencode", "read", false],
            ] as const) {
              yield* ask({
                toolCallId: `mcp-${server}-${tool}`,
                name: "call_mcp_tool",
                kind: "execute",
                rawInput: { Arguments: {}, ServerName: server, ToolName: tool },
              })
              expect(reply(yield* settled())).toEndWith(`permission:${allowed}`)
            }
            yield* ask({
              toolCallId: "denied",
              kind: "execute",
              title: "git status",
              rawInput: { CommandLine: "git status && rm -rf build" },
            })
            expect(reply(yield* settled())).toEndWith("permission:false")
            // A relative edit rule matches an absolute ACP location inside the project.
            yield* ask({
              toolCallId: "inside",
              kind: "edit",
              locations: [{ path: path.join(tmp.path, "src", "a.ts") }],
              content: [{ type: "diff", path: path.join(tmp.path, "src", "a.ts"), oldText: "a\n", newText: "b\n" }],
            })
            expect(reply(yield* settled())).toEndWith("permission:true")
            yield* ask({
              toolCallId: "outside",
              kind: "edit",
              locations: [{ path: path.join(outside.path, "a.ts") }],
              content: [{ type: "diff", path: path.join(outside.path, "a.ts"), oldText: "a\n", newText: "b\n" }],
            })
            const external = yield* guardedPending()
            expect(external.action).toBe("external_directory")
            yield* call(`${guardedRoot}/permission/${external.id}/reply`, { decision: "once" })
            const edit = yield* guardedPending().pipe(
              Effect.filterOrFail(
                (request) => request.id !== external.id,
                () => "waiting for edit permission",
              ),
              Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
            )
            expect(edit).toMatchObject({ action: "edit", metadata: { files: [{ status: "modified" }] } })
            yield* call(`${guardedRoot}/permission/${edit.id}/reply`, { decision: "reject" })
            expect(reply(yield* settled())).toEndWith("permission:false")
            yield* ask({ toolCallId: "fetch", kind: "fetch", rawInput: { Url: " https://opencode.ai/docs#section " } })
            const fetch = yield* guardedPending()
            expect(fetch).toMatchObject({ action: "webfetch", resources: ["https://opencode.ai/docs"] })
            yield* call(`${guardedRoot}/permission/${fetch.id}/reply`, { decision: "always" })
            expect(reply(yield* settled())).toEndWith("permission:true")
            // Saved OpenCode "always" rules auto-approve subsequent ACP requests without prompting again.
            yield* ask({ toolCallId: "fetch-again", kind: "fetch", rawInput: { Url: "https://opencode.ai/docs" } })
            expect(reply(yield* settled())).toEndWith("permission:true")
            yield* ask({ toolCallId: "fetch-invalid", kind: "fetch", rawInput: { Url: "mailto:example@example.test" } })
            expect(reply(yield* settled())).toEndWith("permission:false")
            expect(yield* call(`${guardedRoot}/permission`)).toEqual([])
            yield* ask({ toolCallId: "delete", kind: "delete", title: "Delete a.ts", locations: [{ path: "a.ts" }] })
            const unsupported = yield* settled()
            expect(reply(unsupported)).toEndWith("permission:false")
            const guardedAfterUnsupported = yield* call<SessionMessage.Info[]>(
              `${guardedRoot}/message?order=asc&limit=200`,
            )
            const unsupportedToolMessage = guardedAfterUnsupported.findLast(
              (item): item is SessionMessage.Assistant => item.type === "assistant" && item.finish === "tool-calls",
            )
            expect(JSON.stringify(unsupportedToolMessage?.content)).toContain("no matching OpenCode permission")
            expect(yield* call(`${guardedRoot}/permission`)).toEqual([])
            yield* ask({
              toolCallId: "external-interrupt",
              kind: "read",
              locations: [{ path: outside.path }],
            })
            const interrupted = yield* guardedPending()
            expect(interrupted).toMatchObject({
              action: "external_directory",
              resources: [path.join(outside.path, "*")],
            })
            const replied = yield* bus.subscribe(Permission.Event.Replied).pipe(
              Stream.filter((event) => event.data.requestID === interrupted.id),
              Stream.runHead,
              Effect.timeout("3 seconds"),
              Effect.forkChild({ startImmediately: true }),
            )
            yield* call(`${guardedRoot}/interrupt`, {})
            yield* settled()
            expect(yield* Fiber.join(replied)).toMatchObject({ value: { data: { reply: "reject" } } })
            expect(yield* call(`${guardedRoot}/permission`)).toEqual([])

            // The session cwd, even outside its original Location, is internal and scopes relative edit rules.
            yield* SessionCwd.write(db, SessionSchema.ID.make(guarded.id), {
              absolute: AbsolutePath.make(outside.path),
              environment: { id: Environment.localID },
            })
            yield* ask({
              toolCallId: "after-cd",
              kind: "edit",
              locations: [{ path: path.join(outside.path, "src", "a") }],
            })
            expect(reply(yield* settled())).toEndWith("permission:true")
            const refreshedModels = yield* call<Model.Info[]>("/api/model")
            expect(
              refreshedModels.find((model) => model.providerID === "antigravity" && model.id === "gemini-4-neon")
                ?.limit,
            ).toEqual({
              context: 512000,
              output: 0,
            })
            const pluginStorage = storage(kv, "opencode.provider.antigravity")
            expect(yield* pluginStorage.get("antigravity:context-limit:gemini-4-neon")).toBe(1048576)
            expect(yield* pluginStorage.get("antigravity:probed-limits")).toMatchObject({
              "gemini-4-neon": 524288,
              "new-model": 1000000,
            })
            // A setup usage_update carries no model. Deferred until the prompt arrives, it trails the
            // prompt write but precedes any output, so it must not be attributed to the selected model.
            yield* Effect.promise(() => Bun.write(path.join(tmp.path, ".acp-fixture-usage"), "on-prompt"))
            yield* send("antigravity", "gemini-two", "late setup usage before output")
            yield* wait()
            expect(yield* last()).toContain("late setup usage before output")
            expect(yield* pluginStorage.get("antigravity:context-limit:gemini-4-neon")).toBe(1048576)
            expect(yield* pluginStorage.get("antigravity:context-limit:gemini-two")).toBeUndefined()
            // Once the turn produced output, the same notification cannot be told apart from the turn's
            // own usage, so it is recorded. This is the documented ACP limitation, not a regression.
            yield* Effect.promise(() => Bun.write(path.join(tmp.path, ".acp-fixture-usage"), "after-output"))
            yield* send("antigravity", "gemini-two", "late setup usage after output")
            yield* wait()
            expect(yield* last()).toContain("late setup usage after output")
            expect(yield* pluginStorage.get("antigravity:context-limit:gemini-4-neon")).toBe(1048576)
            expect(yield* pluginStorage.get("antigravity:context-limit:gemini-two")).toBe(777777)
            yield* Effect.promise(() => Bun.write(path.join(tmp.path, ".acp-fixture-usage"), ""))
            expect(logs.some((entry) => entry[0] === "ACP prompt trace")).toBe(false)
            const image = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
            const userID = "msg_private-custom-input-id"
            const probeSession = yield* call<{ id: string }>("/api/session", { location: { directory: tmp.path } })
            const probeRoot = `/api/session/${probeSession.id}`
            const traceMessages = yield* withEnv({ OPENCODE_ACP_TRACE: "1" }, () =>
              Effect.gen(function* () {
                yield* call(`${probeRoot}/model`, { model: { providerID: "regular", id: "ordinary" } })
                yield* call(`${probeRoot}/prompt`, { text: "legacy fixture input" })
                yield* call(`/api/experimental/session/${probeSession.id}/wait`, {})
                yield* call(`${probeRoot}/model`, {
                  model: { providerID: "antigravity", id: "gemini-4-neon", variant: "high" },
                })
                yield* call(`${probeRoot}/prompt`, {
                  id: userID,
                  text: "private prompt sentinel",
                  files: [{ uri: `data:image/png;base64,${image}`, name: "private-filename.png" }],
                })
                yield* call(`/api/experimental/session/${probeSession.id}/wait`, {})
                return yield* call<SessionMessage.Info[]>(`${probeRoot}/message?order=asc`)
              }),
            )
            const traced = logs.filter((entry) => entry[0] === "ACP prompt trace").map((entry) => entry[1])
            const probe = traceMessages.findLast((message) => message.type === "assistant")
            const user = traceMessages.findLast((message) => message.type === "user")
            expect(String(user?.id)).toBe(userID)
            const text = probe?.content.flatMap((part) => (part.type === "text" ? [part.text] : [])).join("")
            expect(text).toStartWith("gemini-4-neon-high:")
            expect(text).toContain("private prompt sentinel")
            expect(text).toContain("fixture received PNG")
            const traceID = { sessionID: probeSession.id, assistantMessageID: probe?.id }
            expect(traced).toEqual([
              expect.objectContaining({
                ...traceID,
                stage: "prompt.assembled",
                currentTextBlocks: 1,
                imageBlocks: 1,
                messageIDs: [`sha256:${createHash("sha256").update(userID).digest("hex")}`],
              }),
              { ...traceID, stage: "prompt.written" },
              { ...traceID, stage: "peer.update", kind: "agent_message_chunk" },
              { ...traceID, stage: "peer.response", stopReason: "end_turn", usageReported: false },
            ])
            const logged = JSON.stringify(logs.filter((entry) => entry[0] === "ACP prompt trace"))
            for (const forbidden of [
              "private prompt sentinel",
              "private-filename.png",
              image,
              "fixture received PNG",
              "legacy fixture input",
              remembered,
              userID,
            ])
              expect(logged).not.toContain(forbidden)
            yield* send("antigravity", "gemini-two", "ask permission")
            const idlePeer = yield* pendingPermission()
            yield* call(`${root}/permission/${idlePeer.id}/reply`, { decision: "reject" })
            yield* wait()
            expect(process.kill(idlePeer.metadata.input.fixturePID, 0)).toBe(true)
            yield* call(`${root}/model`, {
              model: { providerID: "antigravity", id: "gemini-4-neon", variant: "xhigh" },
            })
            yield* call(`${root}/prompt`, { text: "unpublished effort" })
            yield* wait()
            const unavailableAssistant = (yield* messages()).findLast((message) => message.type === "assistant")
            expect(unavailableAssistant?.type === "assistant" ? unavailableAssistant.error?.message : "").not.toContain(
              "Cause(",
            )
            expect(unavailableAssistant).toMatchObject({
              error: { type: "unknown", message: expect.stringContaining("gemini-4-neon#xhigh") },
              content: [],
            })
            expect(
              unavailableAssistant?.type === "assistant" ? unavailableAssistant.time.streamed : undefined,
            ).toBeUndefined()
            expect(() => process.kill(idlePeer.metadata.input.fixturePID, 0)).toThrow(
              expect.objectContaining({ code: "ESRCH" }),
            )
            const compactSession = yield* call<{ id: string }>("/api/session", { location: { directory: tmp.path } })
            const compactRoot = `/api/session/${compactSession.id}`
            const compactWait = () => call(`/api/experimental/session/${compactSession.id}/wait`, {})
            const compactMessages = () => call<SessionMessage.Info[]>(`${compactRoot}/message?order=asc`)
            yield* call(`${compactRoot}/model`, { model: { providerID: "antigravity", id: "gemini-one" } })
            yield* call(`${compactRoot}/compact`, {})
            yield* compactWait()
            expect((yield* compactMessages()).findLast((message) => message.type === "compaction")).toMatchObject({
              status: "failed",
              error: { type: "compaction.unavailable", message: "Nothing to compact yet" },
            })
            yield* call(`${compactRoot}/prompt`, { text: "remember alpha" })
            yield* compactWait()
            const beforeManual = (yield* compactMessages())
              .findLast((message) => message.type === "assistant")
              ?.content.flatMap((part) => (part.type === "text" ? [part.text] : []))
              .join("")
              .split(":")[1]!
            yield* call(`${compactRoot}/compact`, {})
            yield* compactWait()
            const manualCompact = (yield* compactMessages()).findLast((message) => message.type === "compaction")
            expect(manualCompact).toMatchObject({
              type: "compaction",
              status: "completed",
              reason: "manual",
              model: { providerID: "antigravity", id: "gemini-one" },
              summary: expect.stringContaining(`ACP_COMPACTION_SUMMARY:gemini-one:${beforeManual}`),
            })
            yield* call(`${compactRoot}/prompt`, { text: "after manual compact" })
            yield* compactWait()
            const afterManualReply = (yield* compactMessages())
              .findLast((message) => message.type === "assistant")
              ?.content.flatMap((part) => (part.type === "text" ? [part.text] : []))
              .join("")!
            expect(afterManualReply.split(":")[1]).not.toBe(beforeManual)
            expect(afterManualReply).toContain(`ACP_COMPACTION_SUMMARY:gemini-one:${beforeManual}`)
            expect(afterManualReply).toContain("after manual compact")
            expect(afterManualReply).not.toContain("remember alpha")

            yield* call(`${compactRoot}/prompt`, { text: "report high usage" })
            yield* compactWait()
            const beforeQuiet = yield* compactMessages()
            yield* call(`${compactRoot}/synthetic`, { text: "quiet high-usage notice", resume: false })
            yield* SessionRunner.Service.use((runner) =>
              runner.drain({ sessionID: SessionSchema.ID.make(compactSession.id), at: { _tag: "Continue", step: 1 } }),
            ).pipe(Effect.provide(quietLocation))
            expect((yield* compactMessages()).filter((message) => message.type === "compaction")).toHaveLength(
              beforeQuiet.filter((message) => message.type === "compaction").length,
            )
            yield* call(`${compactRoot}/synthetic`, { text: "background after high usage" })
            yield* compactWait()
            const afterBackground = yield* compactMessages()
            const resultCompaction = afterBackground.findLastIndex(
              (message) => message.type === "compaction" && message.reason === "auto",
            )
            const resultIndex = afterBackground.findLastIndex(
              (message) => message.type === "synthetic" && message.text === "background after high usage",
            )
            expect(resultCompaction).toBeGreaterThan(-1)
            expect(resultCompaction).toBeLessThan(resultIndex)
            expect(
              JSON.stringify(afterBackground.findLast((message) => message.type === "assistant")?.content),
            ).toContain("background after high usage")

            yield* call(`${compactRoot}/prompt`, { text: "report high usage" })
            yield* compactWait()
            const beforeAuto = (yield* compactMessages())
              .findLast((message) => message.type === "assistant")
              ?.content.flatMap((part) => (part.type === "text" ? [part.text] : []))
              .join("")
              .split(":")[1]!
            yield* call(`${compactRoot}/prompt`, { text: "after high usage" })
            yield* compactWait()
            const afterAutoList = yield* compactMessages()
            const autoCompactIndex = afterAutoList.findLastIndex(
              (message) => message.type === "compaction" && message.reason === "auto",
            )
            const afterAutoUserIndex = afterAutoList.findLastIndex(
              (message) => message.type === "user" && message.text === "after high usage",
            )
            expect(autoCompactIndex).toBeGreaterThan(-1)
            expect(autoCompactIndex).toBeLessThan(afterAutoUserIndex)
            expect(afterAutoList[autoCompactIndex]).toMatchObject({
              type: "compaction",
              status: "completed",
              reason: "auto",
              model: { providerID: "antigravity", id: "gemini-one" },
              summary: expect.stringContaining(`ACP_COMPACTION_SUMMARY:gemini-one:${beforeAuto}`),
            })
            const afterAutoReply = afterAutoList
              .findLast((message) => message.type === "assistant")
              ?.content.flatMap((part) => (part.type === "text" ? [part.text] : []))
              .join("")!
            expect(afterAutoReply.split(":")[1]).not.toBe(beforeAuto)
            expect(afterAutoReply).toContain(`ACP_COMPACTION_SUMMARY:gemini-one:${beforeAuto}`)
            expect(afterAutoReply).toContain("after high usage")

            const compactionBehavior = path.join(tmp.path, ".acp-fixture-compaction")
            yield* Effect.promise(() => Bun.write(compactionBehavior, "truncate"))
            yield* call(`${compactRoot}/compact`, {})
            yield* compactWait()
            expect((yield* compactMessages()).findLast((message) => message.type === "compaction")).toMatchObject({
              status: "failed",
              error: { type: "compaction.failed", message: expect.stringContaining("max_tokens") },
            })

            yield* call(`${compactRoot}/prompt`, { text: "after truncated compact: report high usage" })
            yield* compactWait()
            const afterTruncatedReply = (yield* compactMessages())
              .findLast((message) => message.type === "assistant")
              ?.content.flatMap((part) => (part.type === "text" ? [part.text] : []))
              .join("")!
            expect(afterTruncatedReply).toContain(`ACP_COMPACTION_SUMMARY:gemini-one:${beforeAuto}`)
            expect(afterTruncatedReply).not.toContain("ACP_PARTIAL_SUMMARY")

            yield* Effect.promise(() =>
              Bun.write(compactionBehavior, `disconnect:${afterTruncatedReply.split(":")[1]}`),
            )
            yield* call(`${compactRoot}/prompt`, { text: "prompt after disconnected compaction" })
            yield* compactWait()
            // Recoverable auto-compaction failure records Compaction.Failed and still promotes the waiting prompt
            // onto a fresh peer with bounded history — no second wake message needed.
            const afterDisconnected = yield* compactMessages()
            expect(afterDisconnected.findLast((message) => message.type === "compaction")).toMatchObject({
              reason: "auto",
              status: "failed",
              error: { type: "compaction.failed" },
            })
            expect(
              afterDisconnected.filter((message) => message.type === "compaction" && message.reason === "auto"),
            ).toHaveLength(3)
            expect(afterDisconnected.findLast((message) => message.type === "assistant")).toMatchObject({
              content: [
                expect.objectContaining({ text: expect.stringContaining("prompt after disconnected compaction") }),
              ],
            })

            yield* Effect.promise(() => Bun.write(compactionBehavior, "quota"))
            yield* call(`${compactRoot}/compact`, {})
            yield* compactWait()
            expect((yield* compactMessages()).findLast((message) => message.type === "compaction")).toMatchObject({
              status: "failed",
              error: { type: "compaction.failed", message: expect.stringContaining("Individual quota reached") },
            })
            yield* Effect.promise(() => Bun.write(compactionBehavior, ""))
            yield* call(`${compactRoot}/prompt`, { text: "after quota compact" })
            yield* compactWait()
            const afterQuotaCompactReply = (yield* compactMessages())
              .findLast((message) => message.type === "assistant")
              ?.content.flatMap((part) => (part.type === "text" ? [part.text] : []))
              .join("")!
            expect(afterQuotaCompactReply).toContain(`ACP_COMPACTION_SUMMARY:gemini-one:${beforeAuto}`)
            expect(afterQuotaCompactReply).not.toContain("Individual quota reached")

            const titled = yield* call<{ title: string }>(`/api/session/${compactSession.id}`).pipe(
              Effect.flatMap((data) =>
                data.title === "ACP Generated Title" ? Effect.succeed(data) : Effect.fail("waiting for ACP title"),
              ),
              Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
            )
            expect(titled.title).toBe("ACP Generated Title")
            yield* call(`/api/session/${compactSession.id}`, { title: "" }, "PATCH")
            expect(yield* call(`/api/session/${compactSession.id}`)).toMatchObject({ title: "ACP Regenerated Title" })

            const titleBehavior = path.join(tmp.path, ".acp-fixture-title")
            yield* Effect.promise(() => Bun.write(titleBehavior, "quota"))
            yield* call(`/api/session/${compactSession.id}`, { title: "" }, "PATCH")
            expect(yield* call(`/api/session/${compactSession.id}`)).toMatchObject({ title: "ACP Regenerated Title" })

            const quotaTitleSession = yield* call<{ id: string; title?: string }>("/api/session", {
              location: { directory: tmp.path },
            })
            yield* call(`/api/session/${quotaTitleSession.id}/model`, {
              model: { providerID: "antigravity", id: "gemini-one" },
            })
            yield* call(`/api/session/${quotaTitleSession.id}/prompt`, { text: "first prompt under quota" })
            yield* call(`/api/experimental/session/${quotaTitleSession.id}/wait`, {})
            // A second prompt only starts a title if the previous title fiber is gone.
            // Wait for cleanup, not merely for the peer to begin writing its response.
            yield* Effect.tryPromise(async () => {
              const dir = await Bun.file(path.join(tmp.path, ".acp-fixture-title-quota")).text()
              if (!path.basename(dir).startsWith("opencode-acp-text-")) return false
              return fs.stat(dir).then(
                () => false,
                (error: NodeJS.ErrnoException) => error.code === "ENOENT",
              )
            }).pipe(
              Effect.filterOrFail(
                (removed) => removed,
                () => "waiting for quota title cleanup",
              ),
              Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
            )
            expect((yield* call<{ title?: string }>(`/api/session/${quotaTitleSession.id}`)).title).toBeUndefined()

            yield* Effect.promise(() => Bun.write(titleBehavior, ""))
            yield* call(`/api/session/${quotaTitleSession.id}/prompt`, { text: "second prompt after quota reset" })
            yield* call(`/api/experimental/session/${quotaTitleSession.id}/wait`, {})
            const recoveredTitle = yield* call<{ title: string }>(`/api/session/${quotaTitleSession.id}`).pipe(
              Effect.flatMap((data) =>
                data.title === "ACP Generated Title"
                  ? Effect.succeed(data)
                  : Effect.fail("waiting for recovered ACP title"),
              ),
              Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
            )
            expect(recoveredTitle.title).toBe("ACP Generated Title")
            expect(
              yield* generateTitle({
                backend: { ...antigravityBackend, command: [executable, "acp"] },
                cwd: tmp.path,
                modelID: "gemini-one",
                text: "refuse-title",
              }),
            ).toBeUndefined()

            const compactHistory = yield* messages()
            yield* Effect.promise(() => Bun.write(compactionBehavior, "hang"))
            yield* Effect.gen(function* () {
              const acp = yield* SessionAcpTurn.make
              const compact = yield* acp
                .compact({
                  sessionID,
                  model: Model.Ref.make({ providerID: Provider.ID.antigravity, id: Model.ID.make("gemini-one") }),
                  backend: { ...antigravityBackend, command: [executable, "acp"] },
                  cwd: tmp.path,
                  history: compactHistory,
                  modelID: "gemini-one",
                  reason: "auto",
                })
                .pipe(Effect.forkScoped)
              const pid = yield* Effect.tryPromise(() =>
                Bun.file(path.join(tmp.path, ".acp-fixture-compact-pid")).text(),
              ).pipe(
                Effect.map(Number),
                Effect.filterOrFail(
                  (pid) => pid > 0,
                  () => "waiting for compact peer",
                ),
                Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
                TestClock.withLive,
              )
              yield* TestClock.adjust("15 minutes")
              expect(yield* Fiber.join(compact).pipe(Effect.timeout("5 seconds"), TestClock.withLive)).toMatchObject({
                status: "failed",
                error: { message: "Antigravity: ACP compaction timed out" },
              })
              expect(() => process.kill(pid, 0)).toThrow(expect.objectContaining({ code: "ESRCH" }))
            }).pipe(
              Effect.scoped,
              Effect.provide(TestClock.layer()),
              Effect.provide(locations.get(Location.Ref.make({ directory: AbsolutePath.make(tmp.path) }))),
              Effect.provide(
                LayerNode.compile(SessionStore.node, {
                  replacements: [
                    Database.node.replace(
                      Layer.succeed(Database.Service, Context.get(server.context, Database.Service)),
                    ),
                  ],
                }),
              ),
              Effect.provide(server.context),
            )

            yield* Effect.gen(function* () {
              const title = yield* generateTitle({
                backend: { ...antigravityBackend, command: [executable, "acp"] },
                cwd: tmp.path,
                modelID: "gemini-one",
                text: "hang-title",
              }).pipe(Effect.forkScoped)
              const pid = yield* Effect.tryPromise(() =>
                Bun.file(path.join(tmp.path, ".acp-fixture-title-pid")).text(),
              ).pipe(
                Effect.map(Number),
                Effect.filterOrFail(
                  (pid) => pid > 0,
                  () => new Error("Waiting for title peer PID"),
                ),
                Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
                TestClock.withLive,
              )
              expect(process.kill(pid, 0)).toBe(true)
              yield* TestClock.adjust("30 seconds")
              expect(yield* Fiber.join(title).pipe(Effect.timeout("5 seconds"), TestClock.withLive)).toBeUndefined()
              const dir = yield* Effect.promise(() => Bun.file(path.join(tmp.path, ".acp-fixture-title-root")).text())
              expect(
                yield* Effect.promise(() => fs.stat(dir).catch((error: NodeJS.ErrnoException) => error.code)),
              ).toBe("ENOENT")
              expect(() => process.kill(pid, 0)).toThrow(expect.objectContaining({ code: "ESRCH" }))
            }).pipe(Effect.scoped, Effect.provide(TestClock.layer()))

            const persistedLimit = yield* storage(kv, "opencode.provider.antigravity").get(
              "antigravity:context-limit:gemini-4-neon",
            )
            expect(persistedLimit).toBe(1048576)

            // Reject one projection while the agent is still waiting. No prompt response will wake the writer.
            yield* db
              .run(
                `CREATE TRIGGER fail_acp_call BEFORE UPDATE ON session_part
        WHEN NEW.type = 'tool' AND json_extract(NEW.data, '$.state.status') = 'running'
        BEGIN SELECT RAISE(ABORT, 'fixture write failure'); END`,
              )
              .pipe(Effect.orDie)
            yield* send("antigravity", "gemini-one", "hang during write failure")
            yield* wait().pipe(Effect.timeout("10 seconds"))
            expect((yield* assistant())?.error?.message).toMatch(/query|SQL|fixture write failure/i)
            expect(yield* savedMapping).toEqual({ sessionId: "", cursor: "" })
            const failedPID = Number(
              yield* Effect.promise(() => Bun.file(path.join(tmp.path, ".acp-fixture-write-pid")).text()),
            )
            expect(() => process.kill(failedPID, 0)).toThrow(expect.objectContaining({ code: "ESRCH" }))
            yield* db.run("DROP TRIGGER fail_acp_call").pipe(Effect.orDie)

            const blockedRPC = path.join(tmp.path, ".acp-fixture-block-rpc")
            const blockedPID = path.join(tmp.path, ".acp-fixture-blocked-pid")
            for (const method of ["initialize", "session/set_model"]) {
              yield* Effect.promise(() => Bun.write(blockedRPC, method))
              yield* send("antigravity", "gemini-one", `interrupt during ${method}`)
              const pid = yield* Effect.tryPromise(() => Bun.file(blockedPID).text()).pipe(
                Effect.map(Number),
                Effect.filterOrFail(
                  (pid) => pid > 0,
                  () => "waiting for blocked RPC",
                ),
                Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 100 }),
              )
              yield* call(`${root}/interrupt`, {})
              yield* wait()
              expect((yield* assistant())?.error?.type).toBe("aborted")
              expect(() => process.kill(pid, 0)).toThrow(expect.objectContaining({ code: "ESRCH" }))
              yield* Effect.promise(() => fs.unlink(blockedPID))
            }
            yield* Effect.promise(() => fs.unlink(blockedRPC))

            const deleted = yield* Effect.promise(() =>
              server.fetch(new URL(root, "http://opencode.local"), { method: "DELETE" }),
            )
            expect(deleted.status).toBe(204)
            expect(yield* savedMapping).toBeUndefined()
            expect(yield* fixedMapping).toBeUndefined()

            const override = yield* call<{ id: string }>("/api/session", {
              location: { directory: tmp.path },
              title: "Native model override on an ACP provider",
              model: { providerID: fixedAgent.providerID, id: "native-override" },
            })
            yield* call(`/api/session/${override.id}/prompt`, { text: "route through the model's own package" })
            yield* call(`/api/experimental/session/${override.id}/wait`, {})
            const overrideMessages = yield* call<SessionMessage.Info[]>(`/api/session/${override.id}/message`)
            expect(JSON.stringify(overrideMessages)).toContain("ORDINARY_REPLY")
            expect(regularPrompts.at(-1)).toContain("route through the model's own package")
          }),
      ),
    ).pipe(Effect.provide(Logger.layer([logger], { mergeWithExisting: false })), Effect.scoped)
  },
  { timeout: 90_000 },
)
