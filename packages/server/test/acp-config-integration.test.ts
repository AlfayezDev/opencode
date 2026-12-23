import { expect } from "bun:test"
import path from "node:path"
import { Context, Deferred, Effect, Layer, Schedule } from "effect"
import { Bus } from "@opencode/core/bus"
import { Config } from "@opencode/core/config"
import { LocationServiceMap } from "@opencode/core/location-service-map"
import { Provider } from "@opencode/core/provider"
import { Snapshot } from "@opencode/core/snapshot"
import { Model as ModelSchema } from "@opencode/schema/model"
import { Provider as ProviderSchema } from "@opencode/schema/provider"
import { Location } from "@opencode/schema/location"
import { AbsolutePath } from "@opencode/schema/schema"
import { SessionEvent } from "@opencode/schema/session-event"
import { tmpdirScoped } from "../../core/test/fixture/tmpdir"
import { it } from "../../core/test/lib/effect"
import { withEnv } from "../../core/test/fixture/env"
import { serveRoutes } from "./fixture/routes"
import type { Model } from "@opencode/schema/model"
import type { SessionMessage } from "@opencode/schema/session-message"

const test = process.platform === "win32" ? it.live.skip : it.live

test("routes and prompts a config-driven local ACP provider through real Instance and Server", () =>
  Effect.gen(function* () {
    const tmp = yield* tmpdirScoped()
    const isoHome = path.join(tmp.path, "home")
    const dbPath = path.join(tmp.path, "isolated.db")
    const fixtureScript = path.join(import.meta.dir, "fixture", "acp-config-agent.ts")

    yield* withEnv(
      {
        HOME: isoHome,
        XDG_CONFIG_HOME: path.join(isoHome, ".config"),
        XDG_DATA_HOME: path.join(isoHome, ".local", "share"),
        XDG_CACHE_HOME: path.join(isoHome, ".cache"),
        XDG_STATE_HOME: path.join(isoHome, ".local", "state"),
        OPENCODE_CONFIG: undefined,
        OPENCODE_CONFIG_CONTENT: undefined,
        OPENCODE_CONFIG_DIR: undefined,
        OPENCODE_ACP_TRACE: undefined,
      },
      () =>
        Effect.gen(function* () {
          yield* Effect.promise(async () => {
            await Bun.write(
              path.join(tmp.path, "opencode.json"),
              JSON.stringify(
                {
                  providers: {
                    "project-only-acp": {
                      name: "Project Only ACP",
                      acp: {
                        command: ["synthetic-project-bin"],
                        env: { CUSTOM_ACP_SENTINEL: "from-project-config" },
                      },
                    },
                    "my-local-acp": {
                      name: "Project Override ACP",
                      package: "@opencode/ai/providers/openai/chat",
                      acp: {
                        command: ["synthetic-override-bin"],
                        env: { CUSTOM_ACP_SENTINEL: "from-project-override" },
                      },
                    },
                  },
                },
                null,
                2,
              ),
            )
            await Bun.write(
              path.join(isoHome, ".config", "opencode", "opencode.json"),
              JSON.stringify(
                {
                  providers: {
                    "my-local-acp": {
                      name: "My Local ACP",
                      acp: {
                        command: [process.execPath, fixtureScript],
                        env: { CUSTOM_ACP_SENTINEL: "from-local-config" },
                      },
                    },
                    "my-multi-acp": {
                      name: "My Multi ACP",
                      acp: {
                        command: [process.execPath, fixtureScript],
                        env: { CUSTOM_ACP_SENTINEL: "multi-env" },
                      },
                      models: {
                        beta: { name: "Beta Model" },
                      },
                    },
                  },
                },
                null,
                2,
              ),
            )
          })

          const server = yield* serveRoutes({
            database: { path: dbPath },
            config: { directory: path.join(isoHome, ".config", "opencode"), claude: false },
            fs: { filewatcher: false },
            models: { fetch: false },
          })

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

          const providers = yield* call<Record<string, unknown>[]>("/api/provider")
          const localProvider = providers.find((p) => p.id === "my-local-acp")
          const multiProvider = providers.find((p) => p.id === "my-multi-acp")
          expect(providers.find((p) => p.id === "project-only-acp")).toBeUndefined()
          expect(localProvider).toBeDefined()
          expect(multiProvider).toBeDefined()
          expect(localProvider?.package).toBe("")
          expect(JSON.stringify(providers)).not.toContain("CUSTOM_ACP_SENTINEL")
          expect(JSON.stringify(providers)).not.toContain("acp-config-agent.ts")

          const models = yield* call<Model.Info[]>("/api/model").pipe(
            Effect.flatMap((data) =>
              data.some((m) => m.providerID === "my-local-acp" && m.id === "default")
                ? Effect.succeed(data)
                : Effect.fail("waiting for models"),
            ),
            Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 40 }),
          )
          expect(models.some((m) => m.providerID === "my-local-acp" && m.id === "default")).toBe(true)
          expect(models.some((m) => m.providerID === "my-multi-acp" && m.id === "beta")).toBe(true)

          const session = yield* call<{ id: string }>("/api/session", {
            location: { directory: tmp.path },
            title: "Config ACP integration",
            agent: "build",
            model: { providerID: "my-local-acp", id: "default" },
          })
          yield* call(`/api/session/${session.id}/prompt`, { text: "hello first" })
          yield* call(`/api/experimental/session/${session.id}/wait`, {})

          const msgs1 = yield* call<SessionMessage.Info[]>(`/api/session/${session.id}/message?order=asc&limit=20`)
          const text1 = msgs1
            .filter((m) => m.type === "assistant")
            .flatMap((m) => m.content)
            .filter((p) => p.type === "text")
            .map((p) => p.text)
            .join("")
          expect(text1).toContain("CONFIG_ACP_REPLY:1:model=alpha:env=from-local-config")

          yield* call(`/api/session/${session.id}/prompt`, { text: "hello second" })
          yield* call(`/api/experimental/session/${session.id}/wait`, {})
          const msgs2 = yield* call<SessionMessage.Info[]>(`/api/session/${session.id}/message?order=asc&limit=20`)
          const text2 = msgs2
            .filter((m) => m.type === "assistant")
            .at(-1)
            ?.content.filter((p) => p.type === "text")
            .map((p) => p.text)
            .join("")
          expect(text2).toContain("CONFIG_ACP_REPLY:2:model=alpha:env=from-local-config")

          const multiSession = yield* call<{ id: string }>("/api/session", {
            location: { directory: tmp.path },
            title: "Config ACP multi model",
            agent: "build",
            model: { providerID: "my-multi-acp", id: "beta" },
          })
          yield* call(`/api/session/${multiSession.id}/prompt`, { text: "hello beta" })
          yield* call(`/api/experimental/session/${multiSession.id}/wait`, {})
          const multiMsgs = yield* call<SessionMessage.Info[]>(
            `/api/session/${multiSession.id}/message?order=asc&limit=20`,
          )
          const multiText = multiMsgs
            .filter((m) => m.type === "assistant")
            .flatMap((m) => m.content)
            .filter((p) => p.type === "text")
            .map((p) => p.text)
            .join("")
          expect(multiText).toContain("CONFIG_ACP_REPLY:1:model=beta:env=multi-env")
        }),
    )
  }))

test(
  "blocks stale stdio ACP peer from receiving prompt when opencode.json command/env hot-reloads during Step.Started",
  () =>
    Effect.gen(function* () {
      const tmp = yield* tmpdirScoped()
      const isoHome = path.join(tmp.path, "home")
      const dbPath = path.join(tmp.path, "isolated-hotreload.db")
      const fixtureScript = path.join(import.meta.dir, "fixture", "acp-config-agent.ts")
      const configPath = path.join(isoHome, ".config", "opencode", "opencode.json")
      const writeConfig = (sentinel: string, commandMarker?: string) =>
        Bun.write(
          configPath,
          JSON.stringify(
            {
              providers: {
                "my-local-acp": {
                  name: "My Local ACP",
                  acp: {
                    command: [process.execPath, fixtureScript, ...(commandMarker ? [commandMarker] : [])],
                    env: { CUSTOM_ACP_SENTINEL: sentinel },
                  },
                },
              },
            },
            null,
            2,
          ),
        )

      yield* withEnv(
        {
          HOME: isoHome,
          XDG_CONFIG_HOME: path.join(isoHome, ".config"),
          XDG_DATA_HOME: path.join(isoHome, ".local", "share"),
          XDG_CACHE_HOME: path.join(isoHome, ".cache"),
          XDG_STATE_HOME: path.join(isoHome, ".local", "state"),
          OPENCODE_CONFIG: undefined,
          OPENCODE_CONFIG_CONTENT: undefined,
          OPENCODE_CONFIG_DIR: undefined,
          OPENCODE_ACP_TRACE: undefined,
        },
        () =>
          Effect.gen(function* () {
            yield* Effect.promise(() => writeConfig("from-local-config"))

            const server = yield* serveRoutes({
              database: { path: dbPath },
              config: { directory: path.join(isoHome, ".config", "opencode"), claude: false },
              fs: { filewatcher: true },
              models: { fetch: false },
            })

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
                data.some((m) => m.providerID === "my-local-acp" && m.id === "default")
                  ? Effect.succeed(data)
                  : Effect.fail("waiting for models"),
              ),
              Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 80 }),
            )
            expect(models.some((m) => m.providerID === "my-local-acp" && m.id === "default")).toBe(true)

            const session = yield* call<{ id: string }>("/api/session", {
              location: { directory: tmp.path },
              title: "Step.Started hot-reload guard",
              agent: "build",
              model: { providerID: "my-local-acp", id: "default" },
            })

            const bus = Context.get(server.context, Bus.Service)
            const services = Context.get(server.context, LocationServiceMap.Service).get(
              Location.Ref.make({ directory: AbsolutePath.make(tmp.path) }),
            )
            const stepStarted = yield* Deferred.make<void>()
            const releaseStep = yield* Deferred.make<void>()
            const configReloaded = yield* Deferred.make<void>()
            let paused = false

            const unlistenStep = yield* bus.listen((event) => {
              if (
                !paused &&
                event.type === SessionEvent.Step.Started.type &&
                (event.data as { readonly sessionID?: string }).sessionID === session.id
              ) {
                paused = true
                return Deferred.succeed(stepStarted, undefined).pipe(Effect.andThen(Deferred.await(releaseStep)))
              }
              return Effect.void
            })
            const unlistenConfig = yield* bus.listen((event) => {
              if (event.type === Config.Event.Updated.type) {
                return Deferred.succeed(configReloaded, undefined).pipe(Effect.asVoid)
              }
              return Effect.void
            })
            yield* Effect.addFinalizer(() =>
              Deferred.succeed(releaseStep, undefined).pipe(
                Effect.andThen(unlistenStep),
                Effect.andThen(unlistenConfig),
              ),
            )

            yield* call(`/api/session/${session.id}/prompt`, { text: "must not reach stale peer" })
            yield* Deferred.await(stepStarted).pipe(Effect.timeout("10 seconds"))

            yield* Effect.promise(() => writeConfig("changed-env", "changed-command"))
            yield* Deferred.await(configReloaded).pipe(Effect.timeout("10 seconds"))
            yield* Config.Service.use((config) => config.entries()).pipe(
              Effect.provide(services),
              Effect.repeat({
                schedule: Schedule.spaced("50 millis"),
                until: (entries) =>
                  entries.some((entry) => {
                    if (entry.type !== "document") return false
                    const acp = entry.info.providers?.["my-local-acp"]?.acp
                    return acp?.env?.CUSTOM_ACP_SENTINEL === "changed-env" && acp.command.at(-1) === "changed-command"
                  }),
              }),
              Effect.timeout("10 seconds"),
            )

            yield* Deferred.succeed(releaseStep, undefined)
            yield* call(`/api/experimental/session/${session.id}/wait`, {})

            // Old stdio peer must have received 0 session/prompt calls (state file never written)
            expect(yield* Effect.promise(() => Bun.file(path.join(tmp.path, ".acp-config-state.json")).exists())).toBe(
              false,
            )
            const msgs = yield* call<SessionMessage.Info[]>(`/api/session/${session.id}/message?order=asc&limit=20`)
            const text = msgs
              .filter((m) => m.type === "assistant")
              .flatMap((m) => m.content)
              .filter((p) => p.type === "text")
              .map((p) => p.text)
              .join("")
            expect(text).not.toContain("env=from-local-config")
          }),
      )
    }),
  20_000,
)

test(
  "blocks stale stdio ACP peer when opencode.json command/env hot-reloads during late snapshot capture",
  () =>
    Effect.gen(function* () {
      const tmp = yield* tmpdirScoped()
      const isoHome = path.join(tmp.path, "home")
      const dbPath = path.join(tmp.path, "isolated-late-capture.db")
      const fixtureScript = path.join(import.meta.dir, "fixture", "acp-config-agent.ts")
      const configPath = path.join(isoHome, ".config", "opencode", "opencode.json")
      const writeConfig = (sentinel: string, commandMarker?: string) =>
        Bun.write(
          configPath,
          JSON.stringify(
            {
              providers: {
                "my-local-acp": {
                  name: "My Local ACP",
                  acp: {
                    command: [process.execPath, fixtureScript, ...(commandMarker ? [commandMarker] : [])],
                    env: { CUSTOM_ACP_SENTINEL: sentinel },
                  },
                },
              },
            },
            null,
            2,
          ),
        )

      yield* withEnv(
        {
          HOME: isoHome,
          XDG_CONFIG_HOME: path.join(isoHome, ".config"),
          XDG_DATA_HOME: path.join(isoHome, ".local", "share"),
          XDG_CACHE_HOME: path.join(isoHome, ".cache"),
          XDG_STATE_HOME: path.join(isoHome, ".local", "state"),
          OPENCODE_CONFIG: undefined,
          OPENCODE_CONFIG_CONTENT: undefined,
          OPENCODE_CONFIG_DIR: undefined,
          OPENCODE_ACP_TRACE: undefined,
        },
        () =>
          Effect.gen(function* () {
            yield* Effect.promise(() => writeConfig("from-local-config"))

            const secondCapturePaused = yield* Deferred.make<void>()
            const releaseSecondCapture = yield* Deferred.make<void>()
            let captureCount = 0

            const server = yield* serveRoutes(
              {
                database: { path: dbPath },
                config: { directory: path.join(isoHome, ".config", "opencode"), claude: false },
                fs: { filewatcher: true },
                models: { fetch: false },
              },
              [
                Snapshot.node.replace(
                  Snapshot.node.mapLayer((base) =>
                    Layer.effect(
                      Snapshot.Service,
                      Effect.map(Snapshot.Service, (snapshot) => ({
                        ...snapshot,
                        capture: () =>
                          Effect.gen(function* () {
                            captureCount += 1
                            if (captureCount === 2) {
                              yield* Deferred.succeed(secondCapturePaused, undefined)
                              yield* Deferred.await(releaseSecondCapture)
                            }
                            return yield* snapshot.capture()
                          }),
                      })),
                    ).pipe(Layer.provide(base)),
                  ),
                ),
              ],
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
            yield* call<Model.Info[]>("/api/model").pipe(
              Effect.flatMap((data) =>
                data.some((m) => m.providerID === "my-local-acp" && m.id === "default")
                  ? Effect.succeed(data)
                  : Effect.fail("waiting for models"),
              ),
              Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 80 }),
            )

            const session = yield* call<{ id: string }>("/api/session", {
              location: { directory: tmp.path },
              title: "Late snapshot capture hot-reload guard",
              agent: "build",
              model: { providerID: "my-local-acp", id: "default" },
            })

            const bus = Context.get(server.context, Bus.Service)
            const services = Context.get(server.context, LocationServiceMap.Service).get(
              Location.Ref.make({ directory: AbsolutePath.make(tmp.path) }),
            )
            const stepStarted = yield* Deferred.make<void>()
            const releaseStep = yield* Deferred.make<void>()
            const configReloaded = yield* Deferred.make<void>()
            let pausedStep = false

            const unlistenStep = yield* bus.listen((event) => {
              if (
                !pausedStep &&
                event.type === SessionEvent.Step.Started.type &&
                (event.data as { readonly sessionID?: string }).sessionID === session.id
              ) {
                pausedStep = true
                return Deferred.succeed(stepStarted, undefined).pipe(Effect.andThen(Deferred.await(releaseStep)))
              }
              return Effect.void
            })
            const unlistenConfig = yield* bus.listen((event) => {
              if (event.type === Config.Event.Updated.type) {
                return Deferred.succeed(configReloaded, undefined).pipe(Effect.asVoid)
              }
              return Effect.void
            })
            yield* Effect.addFinalizer(() =>
              Deferred.succeed(releaseStep, undefined).pipe(
                Effect.andThen(Deferred.succeed(releaseSecondCapture, undefined)),
                Effect.andThen(unlistenStep),
                Effect.andThen(unlistenConfig),
              ),
            )

            yield* call(`/api/session/${session.id}/prompt`, { text: "must not reach stale peer" })
            yield* Deferred.await(stepStarted).pipe(Effect.timeout("10 seconds"))

            // 1. Fire an unrelated native provider refresh during Step.Started so dispatch enters late re-verify.
            const unrelatedID = ProviderSchema.ID.make("unrelated-late-refresh")
            yield* Provider.Service.use((providers) =>
              providers.transform((editor) =>
                editor.add({
                  info: { id: unrelatedID, name: "Unrelated", activation: "enabled", package: "@ai-sdk/test" },
                  models: [ModelSchema.Info.default(unrelatedID, ModelSchema.ID.make("u-1"))],
                }),
              ),
            ).pipe(Effect.provide(services))
            yield* Deferred.succeed(releaseStep, undefined)

            // 2. Late re-verify passes and enters the second snapshots.capture(); now hot-reload command and env.
            yield* Deferred.await(secondCapturePaused).pipe(Effect.timeout("10 seconds"))
            yield* Effect.promise(() => writeConfig("changed-env", "changed-command"))
            yield* Deferred.await(configReloaded).pipe(Effect.timeout("10 seconds"))
            yield* Config.Service.use((config) => config.entries()).pipe(
              Effect.provide(services),
              Effect.repeat({
                schedule: Schedule.spaced("50 millis"),
                until: (entries) =>
                  entries.some((entry) => {
                    if (entry.type !== "document") return false
                    const acp = entry.info.providers?.["my-local-acp"]?.acp
                    return acp?.env?.CUSTOM_ACP_SENTINEL === "changed-env" && acp.command.at(-1) === "changed-command"
                  }),
              }),
              Effect.timeout("10 seconds"),
            )
            yield* Deferred.succeed(releaseSecondCapture, undefined)
            yield* call(`/api/experimental/session/${session.id}/wait`, {})

            expect(yield* Effect.promise(() => Bun.file(path.join(tmp.path, ".acp-config-state.json")).exists())).toBe(
              false,
            )
            const msgs = yield* call<SessionMessage.Info[]>(`/api/session/${session.id}/message?order=asc&limit=20`)
            const text = msgs
              .filter((m) => m.type === "assistant")
              .flatMap((m) => m.content)
              .filter((p) => p.type === "text")
              .map((p) => p.text)
              .join("")
            expect(text).not.toContain("env=from-local-config")
          }),
      )
    }),
  20_000,
)

test(
  "allows stdio ACP prompt after two unrelated watcher refreshes around late snapshot capture",
  () =>
    Effect.gen(function* () {
      const tmp = yield* tmpdirScoped()
      const isoHome = path.join(tmp.path, "home")
      const dbPath = path.join(tmp.path, "isolated-late-unrelated.db")
      const fixtureScript = path.join(import.meta.dir, "fixture", "acp-config-agent.ts")
      const configPath = path.join(isoHome, ".config", "opencode", "opencode.json")
      const writeConfig = (unrelated: string) =>
        Bun.write(
          configPath,
          JSON.stringify(
            {
              providers: {
                "my-local-acp": {
                  name: "My Local ACP",
                  acp: {
                    command: [process.execPath, fixtureScript],
                    env: { CUSTOM_ACP_SENTINEL: "from-local-config" },
                  },
                },
                [`unrelated-${unrelated}`]: {
                  name: `Unrelated ${unrelated}`,
                  acp: {
                    command: [process.execPath, fixtureScript],
                    env: { CUSTOM_ACP_SENTINEL: `unrelated-${unrelated}` },
                  },
                },
              },
            },
            null,
            2,
          ),
        )

      yield* withEnv(
        {
          HOME: isoHome,
          XDG_CONFIG_HOME: path.join(isoHome, ".config"),
          XDG_DATA_HOME: path.join(isoHome, ".local", "share"),
          XDG_CACHE_HOME: path.join(isoHome, ".cache"),
          XDG_STATE_HOME: path.join(isoHome, ".local", "state"),
          OPENCODE_CONFIG: undefined,
          OPENCODE_CONFIG_CONTENT: undefined,
          OPENCODE_CONFIG_DIR: undefined,
          OPENCODE_ACP_TRACE: undefined,
        },
        () =>
          Effect.gen(function* () {
            yield* Effect.promise(() => writeConfig("initial"))

            const secondCapturePaused = yield* Deferred.make<void>()
            const releaseSecondCapture = yield* Deferred.make<void>()
            let captureCount = 0

            const server = yield* serveRoutes(
              {
                database: { path: dbPath },
                config: { directory: path.join(isoHome, ".config", "opencode"), claude: false },
                fs: { filewatcher: true },
                models: { fetch: false },
              },
              [
                Snapshot.node.replace(
                  Snapshot.node.mapLayer((base) =>
                    Layer.effect(
                      Snapshot.Service,
                      Effect.map(Snapshot.Service, (snapshot) => ({
                        ...snapshot,
                        capture: () =>
                          Effect.gen(function* () {
                            captureCount += 1
                            if (captureCount === 2) {
                              yield* Deferred.succeed(secondCapturePaused, undefined)
                              yield* Deferred.await(releaseSecondCapture)
                            }
                            return yield* snapshot.capture()
                          }),
                      })),
                    ).pipe(Layer.provide(base)),
                  ),
                ),
              ],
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
            yield* call<Model.Info[]>("/api/model").pipe(
              Effect.flatMap((data) =>
                data.some((m) => m.providerID === "my-local-acp" && m.id === "default")
                  ? Effect.succeed(data)
                  : Effect.fail("waiting for models"),
              ),
              Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 80 }),
            )

            const session = yield* call<{ id: string }>("/api/session", {
              location: { directory: tmp.path },
              title: "Late unrelated watcher refreshes",
              agent: "build",
              model: { providerID: "my-local-acp", id: "default" },
            })
            const bus = Context.get(server.context, Bus.Service)
            const services = Context.get(server.context, LocationServiceMap.Service).get(
              Location.Ref.make({ directory: AbsolutePath.make(tmp.path) }),
            )
            const stepStarted = yield* Deferred.make<void>()
            const releaseStep = yield* Deferred.make<void>()
            const firstReloaded = yield* Deferred.make<void>()
            let pausedStep = false

            const unlistenStep = yield* bus.listen((event) => {
              if (
                !pausedStep &&
                event.type === SessionEvent.Step.Started.type &&
                (event.data as { readonly sessionID?: string }).sessionID === session.id
              ) {
                pausedStep = true
                return Deferred.succeed(stepStarted, undefined).pipe(Effect.andThen(Deferred.await(releaseStep)))
              }
              return Effect.void
            })
            const unlistenConfig = yield* bus.listen((event) =>
              event.type === Config.Event.Updated.type
                ? Deferred.succeed(firstReloaded, undefined).pipe(Effect.asVoid)
                : Effect.void,
            )
            yield* Effect.addFinalizer(() =>
              Deferred.succeed(releaseStep, undefined).pipe(
                Effect.andThen(Deferred.succeed(releaseSecondCapture, undefined)),
                Effect.andThen(unlistenStep),
                Effect.andThen(unlistenConfig),
              ),
            )
            const waitForProvider = (id: string) =>
              Config.Service.use((config) => config.entries()).pipe(
                Effect.provide(services),
                Effect.repeat({
                  schedule: Schedule.spaced("50 millis"),
                  until: (entries) =>
                    entries.some((entry) => entry.type === "document" && entry.info.providers?.[id] !== undefined),
                }),
                Effect.timeout("10 seconds"),
              )

            yield* call(`/api/session/${session.id}/prompt`, { text: "must reach current peer" })
            yield* Deferred.await(stepStarted).pipe(Effect.timeout("10 seconds"))
            yield* Effect.promise(() => writeConfig("one"))
            yield* Deferred.await(firstReloaded).pipe(Effect.timeout("10 seconds"))
            yield* waitForProvider("unrelated-one")
            yield* Deferred.succeed(releaseStep, undefined)

            yield* Deferred.await(secondCapturePaused).pipe(Effect.timeout("10 seconds"))
            yield* Effect.promise(() => writeConfig("two"))
            yield* waitForProvider("unrelated-two")
            yield* Deferred.succeed(releaseSecondCapture, undefined)
            yield* call(`/api/experimental/session/${session.id}/wait`, {})

            expect(yield* Effect.promise(() => Bun.file(path.join(tmp.path, ".acp-config-state.json")).exists())).toBe(
              true,
            )
            const msgs = yield* call<SessionMessage.Info[]>(`/api/session/${session.id}/message?order=asc&limit=20`)
            const text = msgs
              .filter((m) => m.type === "assistant")
              .flatMap((m) => m.content)
              .filter((p) => p.type === "text")
              .map((p) => p.text)
              .join("")
            expect(text).toContain("CONFIG_ACP_REPLY:1:model=alpha:env=from-local-config")
          }),
      )
    }),
  20_000,
)
