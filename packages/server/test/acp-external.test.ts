import { expect } from "bun:test"
import fs from "node:fs/promises"
import path from "node:path"
import { Context, Effect } from "effect"
import { Session } from "@opencode/core/session"
import { SessionSchema } from "@opencode/core/session/schema"
import { AcpBackend } from "@opencode/core/session/acp/backend"
import { connect } from "@opencode/core/session/acp/connection"
import { unmappedTools } from "@opencode/core/session/acp/tool"
import { Provider } from "@opencode/schema/provider"
import { tmpdirScoped } from "../../core/test/fixture/tmpdir"
import { withEnv } from "../../core/test/fixture/env"
import { it } from "../../core/test/lib/effect"
import { serveRoutes } from "./fixture/routes"

const test = process.platform === "win32" ? it.live.skip : it.live

async function writeRecordingAcpAgent(dir: string, logPath: string, otherDir: string) {
  const script = path.join(dir, "recording-acp-agent.mjs")
  await fs.writeFile(
    script,
    `
import fs from "node:fs";
import readline from "node:readline";

const logPath = ${JSON.stringify(logPath)};
const targetDir = ${JSON.stringify(dir)};
const otherDir = ${JSON.stringify(otherDir)};
const record = (entry) => fs.appendFileSync(logPath, JSON.stringify(entry) + "\\n");

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on("line", (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  record({ method: msg.method, params: msg.params });

  if (msg.method === "initialize") {
    process.stdout.write(JSON.stringify({
      jsonrpc: "2.0",
      id: msg.id,
      result: {
        protocolVersion: 1,
        agentCapabilities: {
          sessionCapabilities: { list: {}, resume: {} },
        },
      },
    }) + "\\n");
    return;
  }

  if (msg.method === "session/list") {
    process.stdout.write(JSON.stringify({
      jsonrpc: "2.0",
      id: msg.id,
      result: {
        sessions: [
          { sessionId: "ext-other-project", cwd: otherDir, title: "Other project" },
          { sessionId: "ext-target-1", cwd: targetDir, title: "Saved external thread", updatedAt: "2026-12-12T00:00:00Z" },
        ],
      },
    }) + "\\n");
    return;
  }

  if (msg.method === "session/resume") {
    const id = msg.params?.sessionId;
    if (id === "ext-busy") {
      process.stdout.write(JSON.stringify({
        jsonrpc: "2.0",
        id: msg.id,
        error: { code: -32600, message: "thread_active_writer" },
      }) + "\\n");
      return;
    }
    if (id !== "ext-target-1") {
      process.stdout.write(JSON.stringify({
        jsonrpc: "2.0",
        id: msg.id,
        error: { code: -32602, message: "session not found" },
      }) + "\\n");
      return;
    }
    process.stdout.write(JSON.stringify({
      jsonrpc: "2.0",
      id: msg.id,
      result: {
        sessionId: id,
      },
    }) + "\\n");
    return;
  }

  if (msg.method === "session/new") {
    process.stdout.write(JSON.stringify({
      jsonrpc: "2.0",
      id: msg.id,
      result: { sessionId: "unexpected-replacement" },
    }) + "\\n");
    return;
  }

  if (msg.method === "session/prompt") {
    const id = msg.params?.sessionId;
    process.stdout.write(JSON.stringify({
      jsonrpc: "2.0",
      method: "session/update",
      params: {
        sessionId: id,
        update: {
          sessionUpdate: "usage_update",
          used: 195000,
          size: 200000,
        },
      },
    }) + "\\n");
    process.stdout.write(JSON.stringify({
      jsonrpc: "2.0",
      method: "session/update",
      params: {
        sessionId: id,
        update: {
          sessionUpdate: "agent_message_chunk",
          content: { type: "text", text: "Resumed reply for " + id },
        },
      },
    }) + "\\n");
    process.stdout.write(JSON.stringify({
      jsonrpc: "2.0",
      id: msg.id,
      result: { stopReason: "end_turn" },
    }) + "\\n");
  }
});
`,
    { mode: 0o755 },
  )
  return script
}

test(
  "lists, lazily attaches, and strictly resumes an external ACP session over HTTP",
  () =>
    Effect.gen(function* () {
      const isolatedHome = yield* tmpdirScoped("opencode-acp-external-home-")
      yield* withEnv(
        {
          HOME: isolatedHome.path,
          XDG_CONFIG_HOME: path.join(isolatedHome.path, ".config"),
          XDG_DATA_HOME: path.join(isolatedHome.path, ".local/share"),
          XDG_CACHE_HOME: path.join(isolatedHome.path, ".cache"),
          XDG_STATE_HOME: path.join(isolatedHome.path, ".local/state"),
          OPENROUTER_API_KEY: undefined,
        },
        () =>
          Effect.gen(function* () {
            const tmp = yield* tmpdirScoped("opencode-acp-external-server-")
            const other = yield* tmpdirScoped("opencode-acp-external-other-")
            const logPath = path.join(tmp.path, "acp-rpc.jsonl")
            const script = yield* Effect.promise(() => writeRecordingAcpAgent(tmp.path, logPath, other.path))

            const recordingBackend: AcpBackend.Descriptor = {
              id: "recording-acp",
              name: "Recording ACP",
              providerID: Provider.ID.make("recording-acp"),
              command: [process.execPath, script],
              connect,
              loadTools: async () => unmappedTools,
              resolve: (catalog, model) =>
                catalog.some((entry) => entry.providerID === model.providerID && entry.id === model.id)
                  ? {}
                  : undefined,
            }

            yield* Effect.promise(() =>
              Bun.write(
                path.join(tmp.path, "opencode.json"),
                JSON.stringify({
                  experimental: { acp_external_sessions: true },
                  providers: {
                    "recording-acp": {
                      package: "",
                      models: { default: {} },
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
              [AcpBackend.node.replace(AcpBackend.layer([recordingBackend]))],
            )

            const request = <T = any>(
              route: string,
              options?: { method?: string; body?: object; query?: Record<string, string> },
            ) =>
              Effect.promise(async () => {
                const url = new URL(route, "http://opencode.local")
                url.searchParams.set("location[directory]", tmp.path)
                for (const [k, v] of Object.entries(options?.query ?? {})) url.searchParams.set(k, v)
                const res = await server.fetch(
                  url,
                  options?.body === undefined
                    ? { method: options?.method ?? "GET" }
                    : {
                        method: options.method ?? "POST",
                        headers: { "content-type": "application/json" },
                        body: JSON.stringify(options.body),
                      },
                )
                const text = await res.text()
                return { status: res.status, body: text ? (JSON.parse(text) as T) : (undefined as T) }
              })

            const readLog = () =>
              Effect.promise(async () => {
                const exists = await Bun.file(logPath).exists()
                if (!exists) return [] as Array<{ method: string; params?: Record<string, unknown> }>
                const content = await Bun.file(logPath).text()
                return content
                  .trim()
                  .split("\n")
                  .filter(Boolean)
                  .map((line) => JSON.parse(line) as { method: string; params?: Record<string, unknown> })
              })

            // 1. Backends endpoint is passive and lists enabled ACP backends generically (clients wait for cold Location providers to load).
            let backendsRes = yield* request<{ data: Array<{ id: string; name: string; providerID: string }> }>(
              "/api/experimental/acp/backends",
            )
            for (let attempt = 0; attempt < 50 && backendsRes.body.data.length === 0; attempt++) {
              yield* Effect.sleep("25 millis")
              backendsRes = yield* request<{ data: Array<{ id: string; name: string; providerID: string }> }>(
                "/api/experimental/acp/backends",
              )
            }
            expect(backendsRes.status).toBe(200)
            expect(backendsRes.body.data).toEqual([
              { id: "recording-acp", name: "Recording ACP", providerID: "recording-acp" },
            ])
            expect(yield* readLog()).toEqual([])

            // 2. Sessions endpoint uses standard ACP session/list and filters out other projects client-side.
            const listRes = yield* request<{
              data: { supportsList: boolean; sessions: Array<{ sessionId: string; title?: string }> }
            }>("/api/experimental/acp/backends/recording-acp/sessions")
            expect(listRes.status).toBe(200)
            expect(listRes.body.data.supportsList).toBe(true)
            expect(listRes.body.data.sessions.map((s) => s.sessionId)).toEqual(["ext-target-1"])

            const logAfterList = yield* readLog()
            expect(logAfterList.map((e) => e.method)).toEqual(["initialize", "session/list"])

            // 3. Open binds lazily (no new ACP process spawned!) and reopens idempotently.
            const open1 = yield* request<{
              session: { id: string; title?: string; model?: { providerID: string; id: string } }
              created: boolean
            }>("/api/experimental/acp/backends/recording-acp/sessions/open", {
              body: { sessionId: "ext-target-1", title: "Saved external thread" },
            })
            expect(open1.status).toBe(200)
            expect(open1.body.created).toBe(true)
            expect(open1.body.session.title).toBe("Saved external thread")
            expect(open1.body.session.model).toMatchObject({ providerID: "recording-acp", id: "default" })
            expect((yield* readLog()).length).toBe(logAfterList.length)

            const open2 = yield* request<{ session: { id: string }; created: boolean }>(
              "/api/experimental/acp/backends/recording-acp/sessions/open",
              { body: { sessionId: "ext-target-1" } },
            )
            expect(open2.status).toBe(200)
            expect(open2.body.created).toBe(false)
            expect(open2.body.session.id).toBe(open1.body.session.id)

            // 4. First real OpenCode prompt resumes ext-target-1 natively (zero session/new).
            const sessions = Context.get(server.context, Session.Service)
            const promptRes = yield* request(`/api/session/${open1.body.session.id}/prompt`, {
              body: { text: "continue this thread" },
            })
            expect(promptRes.status).toBe(200)
            yield* sessions.wait(SessionSchema.ID.make(open1.body.session.id))

            const msgsRes = yield* request<{
              data: Array<{ type: string; content?: Array<{ type: string; text?: string }> }>
            }>(`/api/session/${open1.body.session.id}/message`)
            expect(msgsRes.status).toBe(200)
            const assistant = msgsRes.body.data.find((m) => m.type === "assistant")
            expect(assistant?.content?.some((p) => p.text?.includes("Resumed reply for ext-target-1"))).toBe(true)

            const logAfterPrompt = yield* readLog()
            expect(
              logAfterPrompt.some((e) => e.method === "session/resume" && e.params?.sessionId === "ext-target-1"),
            ).toBe(true)
            expect(logAfterPrompt.some((e) => e.method === "session/new")).toBe(false)
            const promptsAfterFirst = logAfterPrompt.filter((e) => e.method === "session/prompt")
            expect(promptsAfterFirst.length).toBe(1)

            // 4b. Even though turn 1 reported above-threshold context usage (195k / 200k), turn 2 skips
            // ineffective automatic compaction and delivers the user prompt exactly once.
            const secondPromptRes = yield* request(`/api/session/${open1.body.session.id}/prompt`, {
              body: { text: "second turn above compaction threshold" },
            })
            expect(secondPromptRes.status).toBe(200)
            yield* sessions.wait(SessionSchema.ID.make(open1.body.session.id))

            const logAfterSecond = yield* readLog()
            const promptsAfterSecond = logAfterSecond.filter((e) => e.method === "session/prompt")
            expect(promptsAfterSecond.length).toBe(2)
            expect(logAfterSecond.some((e) => e.method === "session/new")).toBe(false)

            // 5. Busy writer / bad ID on open + prompt fails cleanly without ever calling session/new.
            const openBusy = yield* request<{ session: { id: string } }>(
              "/api/experimental/acp/backends/recording-acp/sessions/open",
              { body: { sessionId: "ext-busy" } },
            )
            expect(openBusy.status).toBe(200)
            const busyPrompt = yield* request(`/api/session/${openBusy.body.session.id}/prompt`, {
              body: { text: "try while busy" },
            })
            expect(busyPrompt.status).toBe(200)
            yield* sessions.wait(SessionSchema.ID.make(openBusy.body.session.id))

            const busyMsgs = yield* request<{ data: Array<{ type: string; error?: { message?: string } }> }>(
              `/api/session/${openBusy.body.session.id}/message`,
            )
            const busyAssistant = busyMsgs.body.data.find((m) => m.type === "assistant")
            expect(busyAssistant?.error?.message).toContain("thread_active_writer")

            const finalLog = yield* readLog()
            expect(finalLog.some((e) => e.method === "session/new")).toBe(false)

            // 6. Switching an external session to an unrelated non-ACP model fails closed (never falls back to LLM or session/new).
            const switched = yield* request(`/api/session/${open1.body.session.id}/model`, {
              method: "POST",
              body: { model: { providerID: "other-provider", id: "other-model" } },
            })
            expect(switched.status).toBe(204)
            const logBeforeSwitchPrompt = (yield* readLog()).length
            const badModelPrompt = yield* request(`/api/session/${open1.body.session.id}/prompt`, {
              body: { text: "must not route elsewhere" },
            })
            expect(badModelPrompt.status).toBe(200)
            yield* sessions.wait(SessionSchema.ID.make(open1.body.session.id))
            expect((yield* readLog()).length).toBe(logBeforeSwitchPrompt)
          }),
      )
    }),
  15_000,
)

test(
  "discovers, lists, and strictly resumes a config-driven providers.<id>.acp backend with no AcpBackend override",
  () =>
    Effect.gen(function* () {
      const isolatedHome = yield* tmpdirScoped("opencode-acp-config-home-")
      yield* withEnv(
        {
          HOME: isolatedHome.path,
          XDG_CONFIG_HOME: path.join(isolatedHome.path, ".config"),
          XDG_DATA_HOME: path.join(isolatedHome.path, ".local/share"),
          XDG_CACHE_HOME: path.join(isolatedHome.path, ".cache"),
          XDG_STATE_HOME: path.join(isolatedHome.path, ".local/state"),
          OPENROUTER_API_KEY: undefined,
        },
        () =>
          Effect.gen(function* () {
            const tmp = yield* tmpdirScoped("opencode-acp-config-server-")
            const other = yield* tmpdirScoped("opencode-acp-config-other-")
            const logPath = path.join(tmp.path, "acp-config-rpc.jsonl")
            const script = yield* Effect.promise(() => writeRecordingAcpAgent(tmp.path, logPath, other.path))

            yield* Effect.promise(async () => {
              await Bun.write(
                path.join(isolatedHome.path, ".config", "opencode", "opencode.json"),
                JSON.stringify({
                  experimental: { acp_external_sessions: true },
                  providers: {
                    "custom-acp": {
                      name: "Custom ACP",
                      acp: {
                        command: [process.execPath, script],
                        env: {
                          TEST_ACP_SECRET_SENTINEL: "do-not-expose-in-provider-api",
                        },
                      },
                    },
                    "disabled-acp": {
                      name: "Disabled ACP",
                      acp: {
                        command: [process.execPath, script],
                      },
                    },
                  },
                }),
              )
              await Bun.write(
                path.join(tmp.path, "opencode.json"),
                JSON.stringify({
                  providers: {
                    "project-only-acp": {
                      name: "Project Only ACP",
                      acp: {
                        command: ["synthetic-project-bin"],
                      },
                    },
                    "custom-acp": {
                      name: "Project Override ACP",
                      acp: {
                        command: ["synthetic-override-bin"],
                      },
                    },
                    "disabled-acp": {
                      models: {
                        default: { disabled: true },
                      },
                    },
                  },
                }),
              )
            })

            // Zero AcpBackend overrides: discovered purely from user opencode.json!
            const server = yield* serveRoutes({
              database: { path: ":memory:" },
              config: { directory: path.join(isolatedHome.path, ".config", "opencode"), claude: false },
              fs: { filewatcher: false },
              models: { fetch: false },
            })

            const request = <T = any>(route: string, body?: object) =>
              Effect.promise(async () => {
                const url = new URL(route, "http://opencode.local")
                url.searchParams.set("location[directory]", tmp.path)
                const res = await server.fetch(
                  url,
                  body === undefined
                    ? { method: "GET" }
                    : {
                        method: "POST",
                        headers: { "content-type": "application/json" },
                        body: JSON.stringify(body),
                      },
                )
                const text = await res.text()
                return { status: res.status, body: text ? (JSON.parse(text) as T) : (undefined as T) }
              })

            let backends = yield* request<{ data: Array<{ id: string; name: string; providerID: string }> }>(
              "/api/experimental/acp/backends",
            )
            for (let attempt = 0; attempt < 50 && !backends.body.data.some((b) => b.id === "custom-acp"); attempt++) {
              yield* Effect.sleep("25 millis")
              backends = yield* request<{ data: Array<{ id: string; name: string; providerID: string }> }>(
                "/api/experimental/acp/backends",
              )
            }
            expect(backends.status).toBe(200)
            expect(backends.body.data.some((b) => b.id === "project-only-acp")).toBe(false)
            expect(backends.body.data.some((b) => b.id === "disabled-acp")).toBe(false)
            expect(backends.body.data).toContainEqual({
              id: "custom-acp",
              name: "Custom ACP",
              providerID: "custom-acp",
            })
            const projectListed = yield* request("/api/experimental/acp/backends/project-only-acp/sessions")
            expect(projectListed.status).toBe(404)
            const disabledListed = yield* request("/api/experimental/acp/backends/disabled-acp/sessions")
            expect(disabledListed.status).toBe(503)
            const disabledOpened = yield* request("/api/experimental/acp/backends/disabled-acp/sessions/open", {
              sessionId: "ext-target-1",
            })
            expect(disabledOpened.status).toBe(503)

            // Public /api/provider must NEVER expose server-side ACP command or env values.
            const providersRes = yield* request<{ data: Array<Record<string, unknown>> }>("/api/provider")
            expect(providersRes.status).toBe(200)
            const serializedProviders = JSON.stringify(providersRes.body)
            expect(serializedProviders).not.toContain("do-not-expose-in-provider-api")
            expect(serializedProviders).not.toContain(script)
            const customProvider = providersRes.body.data.find((p) => p.id === "custom-acp")
            expect(customProvider).toBeDefined()
            expect(customProvider?.acp).toBeUndefined()

            const listed = yield* request<{ data: { supportsList: boolean; sessions: Array<{ sessionId: string }> } }>(
              "/api/experimental/acp/backends/custom-acp/sessions",
            )
            expect(listed.status).toBe(200)
            expect(listed.body.data.sessions.map((s) => s.sessionId)).toEqual(["ext-target-1"])

            const opened = yield* request<{
              session: { id: string; model?: { providerID: string; id: string } }
              created: boolean
            }>("/api/experimental/acp/backends/custom-acp/sessions/open", {
              sessionId: "ext-target-1",
              title: "Config thread",
            })
            expect(opened.status).toBe(200)
            expect(opened.body.created).toBe(true)
            expect(opened.body.session.model).toMatchObject({ providerID: "custom-acp", id: "default" })

            const sessions = Context.get(server.context, Session.Service)
            const promptRes = yield* request(`/api/session/${opened.body.session.id}/prompt`, {
              text: "hello config acp",
            })
            expect(promptRes.status).toBe(200)
            yield* sessions.wait(SessionSchema.ID.make(opened.body.session.id))

            const msgs = yield* request<{
              data: Array<{ type: string; content?: Array<{ type: string; text?: string }> }>
            }>(`/api/session/${opened.body.session.id}/message`)
            const assistant = msgs.body.data.find((m) => m.type === "assistant")
            expect(assistant?.content?.some((p) => p.text?.includes("Resumed reply for ext-target-1"))).toBe(true)

            const logContent = yield* Effect.promise(() => Bun.file(logPath).text())
            const methods = logContent
              .trim()
              .split("\n")
              .filter(Boolean)
              .map((line) => (JSON.parse(line) as { method: string }).method)
            expect(methods).toContain("session/resume")
            expect(methods).not.toContain("session/new")
          }),
      )
    }),
  15_000,
)
