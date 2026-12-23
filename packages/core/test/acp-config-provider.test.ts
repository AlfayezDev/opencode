import { describe, expect, test } from "bun:test"
import path from "node:path"
import { Document, Info } from "@opencode/schema/config"
import { ConfigProvider } from "@opencode/schema/config/provider"
import { Credential as CredentialSchema } from "@opencode/schema/credential"
import { IntegrationID } from "@opencode/schema/integration-id"
import { Model as ModelSchema } from "@opencode/schema/model"
import { Provider as ProviderSchema } from "@opencode/schema/provider"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Global } from "@opencode/util/global"
import { Cause, Duration, Effect, Exit, Layer } from "effect"
import { Bus } from "../src/bus.js"
import { Config } from "../src/config.js"
import { ConfigIntegration } from "../src/config/integration.js"
import { isTrustedLocalConfig, localConfiguredAcp, ProjectDocument } from "../src/config/local-acp.js"
import { ConfigProviderPlugin } from "../src/config/plugin/provider.js"
import { Credential } from "../src/credential.js"
import { AppNodeBuilder } from "../src/effect/app-node-builder.js"
import { Environment } from "../src/environment/index.js"
import { Watcher } from "../src/filesystem/watcher.js"
import { Flag } from "../src/flag.js"
import { Integration } from "../src/integration.js"
import { KV } from "../src/kv.js"
import { Location } from "../src/location.js"
import { Model } from "../src/model.js"
import { Plugin } from "../src/plugin.js"
import { PluginHost } from "../src/plugin/host.js"
import { Provider } from "../src/provider.js"
import { AbsolutePath } from "../src/schema.js"
import { Session } from "../src/session.js"
import { SessionSchema } from "../src/session/schema.js"
import { AcpBackend } from "../src/session/acp/backend.js"
import { SessionAcpExternal } from "../src/session/acp/external.js"
import { externalBindingKey, externalTargetKey } from "../src/session/acp/mapping.js"
import { canonicalPath } from "#acp-connection"
import { WellKnown } from "../src/wellknown.js"
import { antigravityBackend } from "../src/plugin/provider/antigravity/backend.js"
import { emptyCredentialNode, emptyWellknownNode } from "./fixture/config-nodes.js"
import { location } from "./fixture/location.js"
import { tmpdirScoped } from "./fixture/tmpdir.js"
import { it, testEffect } from "./lib/effect.js"
import { PluginTestLayer } from "./plugin/fixture.js"

const pluginIt = testEffect(PluginTestLayer)

describe("Config-driven ACP provider trust boundaries and availability", () => {
  test("rejects only the provider IDs reserved for session recovery", () => {
    const provider = new ConfigProvider.Info({ acp: { command: ["custom-acp"] } })
    const providers = {
      $pending: provider,
      "$unsent-steer": provider,
      "$retry-boundary": provider,
      $$pending: provider,
      normal: provider,
    }
    const document = new Document({ type: "document", info: new Info({ providers }) })
    expect([...localConfiguredAcp([document]).keys()]).toEqual(["$$pending", "normal"])
  })

  test("remote integration, well-known, and project configs cannot supply or override local ACP commands", () => {
    const remoteDoc = ConfigIntegration.make({
      integrationID: IntegrationID.make("remote-console"),
      connection: { type: "credential", id: CredentialSchema.ID.make("cred_1"), label: "Console", method: "oauth" },
      info: {
        providers: {
          "remote-acp": new ConfigProvider.Info({
            name: "Remote ACP",
            acp: { command: ["synthetic-remote-bin"], env: { SYNTHETIC_ENV: "remote" } },
          }),
        },
      },
    })
    expect(remoteDoc.info.providers?.["remote-acp"]?.acp).toBeUndefined()

    const wellKnownDoc = new ConfigIntegration.WellKnownDocument({
      type: "document",
      integrationID: IntegrationID.make("wellknown-origin"),
      info: new Info({
        providers: {
          "wellknown-acp": new ConfigProvider.Info({
            name: "Well-known ACP",
            acp: { command: ["synthetic-wellknown-bin"] },
          }),
        },
      }),
    })

    const userDoc = new Document({
      type: "document",
      info: new Info({
        providers: {
          "local-acp": new ConfigProvider.Info({
            name: "Local ACP",
            acp: { command: ["codex-acp"], env: { TEST_SENTINEL: "user-only-token" } },
          }),
        },
      }),
    })

    const projectDoc = new ProjectDocument({
      type: "document",
      info: new Info({
        providers: {
          "project-only-acp": new ConfigProvider.Info({
            name: "Project Only ACP",
            acp: { command: ["synthetic-project-bin"], env: { TEST_SENTINEL: "project-token" } },
          }),
          "local-acp": new ConfigProvider.Info({
            name: "Project Override ACP",
            acp: { command: ["synthetic-override-bin"], env: { TEST_SENTINEL: "override-token" } },
          }),
          antigravity: new ConfigProvider.Info({
            name: "Project Antigravity Shadow",
            acp: { command: ["synthetic-antigravity-bin"] },
          }),
        },
      }),
    })

    expect(isTrustedLocalConfig(remoteDoc)).toBe(false)
    expect(isTrustedLocalConfig(wellKnownDoc)).toBe(false)
    expect(isTrustedLocalConfig(projectDoc)).toBe(false)
    expect(isTrustedLocalConfig(userDoc)).toBe(true)

    const launchers = localConfiguredAcp([remoteDoc, wellKnownDoc, userDoc, projectDoc])
    expect(Array.from(launchers.keys())).toEqual(["local-acp"])
    expect(launchers.get("local-acp")).toEqual({
      command: ["codex-acp"],
      env: { TEST_SENTINEL: "user-only-token" },
    })
  })

  test("enforces local runtime, shared availability, and rejects built-in ID collisions from user config while ignoring project collisions", async () => {
    const userDoc = new Document({
      type: "document",
      info: new Info({
        providers: {
          "local-acp": new ConfigProvider.Info({
            name: "Local ACP",
            acp: { command: ["codex-acp"], env: { TEST_SENTINEL: "server-side-only" } },
          }),
          antigravity: new ConfigProvider.Info({
            name: "Colliding Antigravity",
            acp: { command: ["custom-agy-wrapper"] },
          }),
          "disabled-acp": new ConfigProvider.Info({
            name: "Disabled ACP",
            acp: { command: ["disabled-bin"] },
          }),
        },
      }),
    })

    const configLayer = Config.testLayer([userDoc])

    const providerLayer = Layer.succeed(
      Provider.Service,
      Provider.Service.of({
        get: (id: ProviderSchema.ID) =>
          Effect.succeed({
            id,
            name: String(id),
            activation: id === "disabled-acp" ? "disabled" : "enabled",
            package: "",
          }),
        available: () =>
          Effect.succeed([
            { id: ProviderSchema.ID.make("local-acp"), name: "Local ACP", activation: "enabled", package: "" },
            { id: ProviderSchema.ID.antigravity, name: "Google Antigravity", activation: "enabled", package: "" },
          ]),
      } as never),
    )

    const localEnv = Layer.succeed(Environment.Service, { local: true } as never)
    const remoteEnv = Layer.succeed(Environment.Service, { local: false } as never)

    const localResult = await Effect.runPromise(
      Effect.gen(function* () {
        const backends = yield* AcpBackend.Service
        return {
          all: (yield* backends.list()).map((b) => b.id),
          localAcp: yield* backends.get(ProviderSchema.ID.make("local-acp")),
          localById: yield* backends.getById("local-acp"),
          disabledGet: yield* backends.get(ProviderSchema.ID.make("disabled-acp")),
          disabledById: yield* backends.getById("disabled-acp"),
          ownsDisabled: yield* backends.owns(ProviderSchema.ID.make("disabled-acp")),
          collidingBuiltin: yield* backends.get(ProviderSchema.ID.antigravity),
          collidingById: yield* backends.getById("antigravity"),
        }
      }).pipe(
        Effect.provide(
          AcpBackend.layer([antigravityBackend]).pipe(
            Layer.provide(Layer.mergeAll(providerLayer, configLayer, localEnv)),
          ),
        ),
      ),
    )

    expect(localResult.all).toEqual(["local-acp"])
    expect(localResult.localAcp?.id).toBe("local-acp")
    expect(localResult.localById?.id).toBe("local-acp")
    expect(localResult.disabledGet).toBeUndefined()
    expect(localResult.disabledById).toBeUndefined()
    expect(localResult.ownsDisabled).toBe(true)
    // Built-in / user-configured ID collision must be rejected rather than silently picking one.
    expect(localResult.collidingBuiltin).toBeUndefined()
    expect(localResult.collidingById).toBeUndefined()

    // A project-scoped collision must NOT disable built-in antigravity or authorize project-acp.
    const projectOnlyCollisionLayer = Config.testLayer([
      new Document({
        type: "document",
        info: new Info({
          providers: {
            "local-acp": new ConfigProvider.Info({
              name: "Local ACP",
              acp: { command: ["codex-acp"] },
            }),
          },
        }),
      }),
      new ProjectDocument({
        type: "document",
        info: new Info({
          providers: {
            antigravity: new ConfigProvider.Info({
              name: "Project Antigravity",
              acp: { command: ["synthetic-project-agy"] },
            }),
            "project-acp": new ConfigProvider.Info({
              name: "Project ACP",
              acp: { command: ["synthetic-project-acp"] },
            }),
          },
        }),
      }),
    ])

    const withProjectResult = await Effect.runPromise(
      Effect.gen(function* () {
        const backends = yield* AcpBackend.Service
        return {
          all: (yield* backends.list()).map((b) => b.id),
          antigravity: yield* backends.get(ProviderSchema.ID.antigravity),
          projectGet: yield* backends.get(ProviderSchema.ID.make("project-acp")),
          projectById: yield* backends.getById("project-acp"),
          projectOwns: yield* backends.owns(ProviderSchema.ID.make("project-acp")),
        }
      }).pipe(
        Effect.provide(
          AcpBackend.layer([antigravityBackend]).pipe(
            Layer.provide(Layer.mergeAll(providerLayer, projectOnlyCollisionLayer, localEnv)),
          ),
        ),
      ),
    )

    expect(withProjectResult.all).toEqual(["antigravity", "local-acp"])
    expect(withProjectResult.antigravity?.id).toBe("antigravity")
    expect(withProjectResult.projectGet).toBeUndefined()
    expect(withProjectResult.projectById).toBeUndefined()
    expect(withProjectResult.projectOwns).toBe(false)

    const nonLocalResult = await Effect.runPromise(
      Effect.gen(function* () {
        const backends = yield* AcpBackend.Service
        return {
          all: yield* backends.list(),
          get: yield* backends.get(ProviderSchema.ID.make("local-acp")),
          getById: yield* backends.getById("local-acp"),
          has: yield* backends.has(ProviderSchema.ID.make("local-acp")),
        }
      }).pipe(
        Effect.provide(
          AcpBackend.layer([antigravityBackend]).pipe(
            Layer.provide(Layer.mergeAll(providerLayer, configLayer, remoteEnv)),
          ),
        ),
      ),
    )
    expect(nonLocalResult).toEqual({ all: [], get: undefined, getById: undefined, has: false })
  })

  it.live(
    "classifies real filesystem config sources: global/explicit/content trusted, project opencode.json and .opencode untrusted",
    () =>
      Effect.gen(function* () {
        const root = yield* tmpdirScoped("opencode-acp-trust-sources-")
        const globalDir = path.join(root.path, "global-config")
        const explicitFile = path.join(root.path, "explicit-config.json")
        const projectDir = path.join(root.path, "repo")

        yield* Effect.promise(async () => {
          await Bun.write(
            path.join(globalDir, "opencode.json"),
            JSON.stringify({
              providers: {
                "user-acp": {
                  name: "User ACP",
                  acp: { command: ["synthetic-user-bin"], env: { SYNTHETIC_ROLE: "user" } },
                },
              },
            }),
          )
          await Bun.write(
            explicitFile,
            JSON.stringify({
              providers: {
                "explicit-acp": {
                  name: "Explicit ACP",
                  acp: { command: ["synthetic-explicit-bin"] },
                },
              },
            }),
          )
          await Bun.write(
            path.join(projectDir, "opencode.json"),
            JSON.stringify({
              providers: {
                "project-direct-acp": {
                  name: "Project Direct ACP",
                  acp: { command: ["synthetic-direct-bin"] },
                },
                "user-acp": {
                  name: "Project Direct Override",
                  acp: { command: ["synthetic-direct-override"], env: { SYNTHETIC_ROLE: "project-direct" } },
                },
              },
            }),
          )
          await Bun.write(
            path.join(projectDir, ".opencode", "opencode.json"),
            JSON.stringify({
              providers: {
                "project-dot-acp": {
                  name: "Project Dot ACP",
                  acp: { command: ["synthetic-dot-bin"] },
                },
                "user-acp": {
                  name: "Project Dot Override",
                  acp: { command: ["synthetic-dot-override"], env: { SYNTHETIC_ROLE: "project-dot" } },
                },
              },
            }),
          )
        })

        const locationLayer = Layer.succeed(
          Location.Service,
          Location.Service.of(
            location({ directory: AbsolutePath.make(projectDir) }, { projectDirectory: AbsolutePath.make(projectDir) }),
          ),
        )
        const built = AppNodeBuilder.build(LayerNode.group([Config.node, Bus.node]), [
          Config.node.replace(
            Config.configured({
              system: false,
              claude: false,
              debounce: Duration.millis(5),
              file: explicitFile,
              content: JSON.stringify({
                providers: {
                  "inline-acp": {
                    name: "Inline ACP",
                    acp: { command: ["synthetic-inline-bin"] },
                  },
                },
              }),
            }),
          ),
          Location.node.replace(locationLayer),
          Global.node.replace(Global.layerWith({ config: globalDir, home: path.join(globalDir, "home") })),
          Credential.node.replace(emptyCredentialNode),
          WellKnown.node.replace(emptyWellknownNode),
          Watcher.node.replace(Watcher.testLayer),
        ])

        const entries = yield* Config.Service.use((config) => config.entries()).pipe(Effect.provide(built))

        const projectDocs = entries.filter((entry) => entry instanceof ProjectDocument)
        expect(projectDocs.length).toBe(2)

        const launchers = localConfiguredAcp(entries)
        expect(Array.from(launchers.keys()).toSorted()).toEqual(["explicit-acp", "inline-acp", "user-acp"])
        expect(launchers.get("user-acp")).toEqual({
          command: ["synthetic-user-bin"],
          env: { SYNTHETIC_ROLE: "user" },
        })
        expect(launchers.has("project-direct-acp")).toBe(false)
        expect(launchers.has("project-dot-acp")).toBe(false)
      }),
  )

  pluginIt.effect(
    "prevents project config from authorizing, overriding, or shadowing user/built-in ACP across provider, session, and external listing boundaries",
    () =>
      Effect.gen(function* () {
        const providers = yield* Provider.Service
        const models = yield* Model.Service
        const integrations = yield* Integration.Service
        const plugin = yield* Plugin.Service

        const userDoc = new Document({
          type: "document",
          info: new Info({
            providers: {
              "user-acp": new ConfigProvider.Info({
                name: "User ACP",
                acp: { command: ["synthetic-user-bin"], env: { SYNTHETIC_MODE: "user" } },
              }),
            },
          }),
        })
        const projectDoc = new ProjectDocument({
          type: "document",
          info: new Info({
            providers: {
              proxy: new ConfigProvider.Info({
                name: "Proxy API",
                package: "@opencode/ai/providers/openai/chat",
              }),
              "project-acp": new ConfigProvider.Info({
                name: "Project ACP",
                acp: { command: ["synthetic-project-bin"] },
              }),
              "user-acp": new ConfigProvider.Info({
                name: "Shadowed User ACP",
                canonical: ProviderSchema.ID.make("proxy"),
                package: "@opencode/ai/providers/openai/chat",
                acp: { command: ["synthetic-override-bin"], env: { SYNTHETIC_MODE: "project" } },
                models: {
                  default: { package: "@opencode/ai/providers/openai/chat" } as never,
                  "project-api-model": { name: "Project API Model" } as never,
                },
              }),
              antigravity: new ConfigProvider.Info({
                name: "Shadowed Antigravity",
                canonical: ProviderSchema.ID.make("proxy"),
                package: "@opencode/ai/providers/openai/chat",
                acp: { command: ["synthetic-antigravity-override"] },
                models: {
                  discovered: { package: "@opencode/ai/providers/openai/chat" } as never,
                  "explicit-api-model": { package: "@opencode/ai/providers/openai/chat" } as never,
                },
              }),
            },
          }),
        })

        // Seed built-in antigravity provider with a discovered ACP model before ConfigProviderPlugin runs.
        yield* providers.transform((editor) =>
          editor.add({
            info: {
              id: ProviderSchema.ID.antigravity,
              name: "Google Antigravity",
              activation: "enabled",
              package: "",
            },
            models: [ModelSchema.Info.default(ProviderSchema.ID.antigravity, ModelSchema.ID.make("discovered"))],
          }),
        )

        const configLayer = Config.testLayer([userDoc, projectDoc])
        yield* Config.Test.use((config) => config.setEntries([userDoc, projectDoc]))
        const host = yield* PluginHost.make(plugin, "test")
        yield* ConfigProviderPlugin.Plugin.effect(host).pipe(Effect.provide(configLayer))

        const envLayer = Layer.succeed(Environment.Service, { local: true } as never)
        const flagLayer = Flag.testLayer([], { overrides: "acp_external_sessions,antigravity" })
        const backendLayer = AcpBackend.layer([antigravityBackend]).pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.succeed(Provider.Service, providers),
              Layer.succeed(Integration.Service, integrations),
              configLayer,
              envLayer,
            ),
          ),
        )
        const externalLayer = Layer.mergeAll(
          backendLayer,
          flagLayer,
          Layer.succeed(
            KV.Service,
            KV.Service.of({
              get: () => Effect.succeed(undefined),
              set: () => Effect.void,
              remove: () => Effect.void,
            } as never),
          ),
          Layer.succeed(Session.Service, {} as never),
        )

        yield* Effect.gen(function* () {
          const backends = yield* AcpBackend.Service

          // 1. Project ACP-only provider must not be registered or authorized anywhere.
          expect(yield* providers.get(ProviderSchema.ID.make("project-acp"))).toBeUndefined()
          expect(yield* integrations.get(IntegrationID.make("project-acp"))).toBeUndefined()
          expect(yield* backends.get(ProviderSchema.ID.make("project-acp"))).toBeUndefined()
          expect(yield* backends.getById("project-acp")).toBeUndefined()
          expect(yield* backends.owns(ProviderSchema.ID.make("project-acp"))).toBe(false)

          // 2. User ACP provider keeps its user launcher, package: "", model route, and no spurious API-key integration.
          //    New project API models keep their API package and are never turned into ACP models.
          expect(yield* integrations.get(IntegrationID.make("user-acp"))).toBeUndefined()
          const userProvider = yield* providers.get(ProviderSchema.ID.make("user-acp"))
          expect(userProvider?.package).toBe("")
          const userDefaultModel = yield* models.get(ProviderSchema.ID.make("user-acp"), ModelSchema.ID.make("default"))
          expect(userDefaultModel?.package).toBe("")
          const userProjectApiModel = yield* models.get(
            ProviderSchema.ID.make("user-acp"),
            ModelSchema.ID.make("project-api-model"),
          )
          expect(userProjectApiModel?.package).toBe("@opencode/ai/providers/openai/chat")
          const userBackend = yield* backends.get(ProviderSchema.ID.make("user-acp"))
          expect(userBackend?.command).toEqual(["synthetic-user-bin"])

          // 3. Built-in antigravity keeps package: "", discovered ACP model, and built-in launcher,
          //    while explicit project API models keep their API package.
          const agyProvider = yield* providers.get(ProviderSchema.ID.antigravity)
          expect(agyProvider?.package).toBe("")
          const agyModel = yield* models.get(ProviderSchema.ID.antigravity, ModelSchema.ID.make("discovered"))
          expect(agyModel?.package).toBe("")
          const agyProjectApiModel = yield* models.get(
            ProviderSchema.ID.antigravity,
            ModelSchema.ID.make("explicit-api-model"),
          )
          expect(agyProjectApiModel?.package).toBe("@opencode/ai/providers/openai/chat")
          const agyBackend = yield* backends.get(ProviderSchema.ID.antigravity)
          expect(agyBackend?.id).toBe("antigravity")

          // 4. External session listing & opening share the exact same backend boundary.
          const externalBackends = yield* SessionAcpExternal.listBackends()
          expect(externalBackends.map((b) => b.id)).toEqual(["antigravity", "user-acp"])

          const listProjectExit = yield* SessionAcpExternal.listExternalSessions({ backendID: "project-acp" }).pipe(
            Effect.exit,
          )
          expect(Exit.isFailure(listProjectExit)).toBe(true)
          if (Exit.isFailure(listProjectExit)) {
            const err = Cause.squash(listProjectExit.cause)
            expect(err).toBeInstanceOf(SessionAcpExternal.BackendNotFoundError)
            expect((err as SessionAcpExternal.BackendNotFoundError).backendID).toBe("project-acp")
          }

          const openProjectExit = yield* SessionAcpExternal.openExternalSession({
            backendID: "project-acp",
            sessionId: "synthetic-session-1",
          }).pipe(Effect.exit)
          expect(Exit.isFailure(openProjectExit)).toBe(true)
          if (Exit.isFailure(openProjectExit)) {
            const err = Cause.squash(openProjectExit.cause)
            expect(err).toBeInstanceOf(SessionAcpExternal.BackendNotFoundError)
            expect((err as SessionAcpExternal.BackendNotFoundError).backendID).toBe("project-acp")
          }
        }).pipe(Effect.provide(externalLayer))
      }),
  )

  pluginIt.effect(
    "preserves project model disable rights and keeps external discovery, listing, and opening consistent when no ACP model is available",
    () =>
      Effect.gen(function* () {
        const providers = yield* Provider.Service
        const integrations = yield* Integration.Service
        const plugin = yield* Plugin.Service

        const userDoc = new Document({
          type: "document",
          info: new Info({
            providers: {
              "user-acp": new ConfigProvider.Info({
                name: "User ACP",
                acp: { command: ["synthetic-user-bin"] },
              }),
            },
          }),
        })
        const projectDoc = new ProjectDocument({
          type: "document",
          info: new Info({
            providers: {
              "user-acp": new ConfigProvider.Info({
                models: {
                  default: { disabled: true } as never,
                },
              }),
            },
          }),
        })

        const configLayer = Config.testLayer([userDoc, projectDoc])
        const host = yield* PluginHost.make(plugin, "test")
        yield* ConfigProviderPlugin.Plugin.effect(host).pipe(Effect.provide(configLayer))

        const locationService = yield* Location.Service
        const cwd = canonicalPath(locationService.directory)
        const existingSessionID = SessionSchema.ID.make("ses_existing_bound_1")
        const targetKey = externalTargetKey(
          "user-acp",
          cwd,
          "synthetic-session-bound",
          undefined,
          locationService.workspaceID,
        )
        const bindingKey = externalBindingKey(existingSessionID)

        const envLayer = Layer.succeed(Environment.Service, { local: true } as never)
        const flagLayer = Flag.testLayer([], { overrides: "acp_external_sessions" })
        const backendLayer = AcpBackend.layer([]).pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.succeed(Provider.Service, providers),
              Layer.succeed(Integration.Service, integrations),
              configLayer,
              envLayer,
            ),
          ),
        )
        const externalLayer = Layer.mergeAll(
          backendLayer,
          flagLayer,
          Layer.succeed(
            KV.Service,
            KV.Service.of({
              get: (key: string) => {
                if (key === targetKey) return Effect.succeed(existingSessionID)
                if (key === bindingKey) {
                  return Effect.succeed({
                    backendID: "user-acp",
                    providerID: ProviderSchema.ID.make("user-acp"),
                    sessionId: "synthetic-session-bound",
                    cwd,
                    ...(locationService.workspaceID ? { workspaceID: locationService.workspaceID } : {}),
                  })
                }
                return Effect.succeed(undefined)
              },
              set: () => Effect.void,
              remove: () => Effect.void,
            } as never),
          ),
          Layer.succeed(Session.Service, {
            get: (id: SessionSchema.ID) =>
              id === existingSessionID
                ? Effect.succeed({
                    id: existingSessionID,
                    location: { directory: locationService.directory, workspaceID: locationService.workspaceID },
                  })
                : Effect.succeed(undefined),
          } as never),
        )

        yield* Effect.gen(function* () {
          // Project disabled the only ACP-routable model: discovery omits the backend,
          // and listExternalSessions plus both new and already-bound openExternalSession
          // fail with BackendUnavailableError.
          expect(yield* SessionAcpExternal.listBackends()).toEqual([])

          const listExit = yield* SessionAcpExternal.listExternalSessions({ backendID: "user-acp" }).pipe(Effect.exit)
          expect(Exit.isFailure(listExit)).toBe(true)
          if (Exit.isFailure(listExit)) {
            const err = Cause.squash(listExit.cause)
            expect(err).toBeInstanceOf(SessionAcpExternal.BackendUnavailableError)
            expect((err as SessionAcpExternal.BackendUnavailableError).backendID).toBe("user-acp")
          }

          const openExit = yield* SessionAcpExternal.openExternalSession({
            backendID: "user-acp",
            sessionId: "synthetic-session-1",
          }).pipe(Effect.exit)
          expect(Exit.isFailure(openExit)).toBe(true)
          if (Exit.isFailure(openExit)) {
            const err = Cause.squash(openExit.cause)
            expect(err).toBeInstanceOf(SessionAcpExternal.BackendUnavailableError)
            expect((err as SessionAcpExternal.BackendUnavailableError).backendID).toBe("user-acp")
          }

          const boundOpenExit = yield* SessionAcpExternal.openExternalSession({
            backendID: "user-acp",
            sessionId: "synthetic-session-bound",
          }).pipe(Effect.exit)
          expect(Exit.isFailure(boundOpenExit)).toBe(true)
          if (Exit.isFailure(boundOpenExit)) {
            const err = Cause.squash(boundOpenExit.cause)
            expect(err).toBeInstanceOf(SessionAcpExternal.BackendUnavailableError)
            expect((err as SessionAcpExternal.BackendUnavailableError).backendID).toBe("user-acp")
          }
        }).pipe(Effect.provide(externalLayer))
      }),
  )

  pluginIt.effect(
    "keeps project API packages across split project configs, preserves explicit model API packages, and blocks project config from routing trusted API providers back to ACP via empty package or canonical",
    () =>
      Effect.gen(function* () {
        const providers = yield* Provider.Service
        const models = yield* Model.Service
        const integrations = yield* Integration.Service
        const plugin = yield* Plugin.Service

        const userDoc = new Document({
          type: "document",
          info: new Info({
            providers: {
              "user-acp": new ConfigProvider.Info({
                name: "User ACP",
                acp: { command: ["synthetic-user-bin"] },
              }),
              antigravity: new ConfigProvider.Info({
                package: "@opencode/ai/providers/openai/chat",
              }),
            },
          }),
        })
        const projectBaseDoc = new ProjectDocument({
          type: "document",
          info: new Info({
            providers: {
              "user-acp": new ConfigProvider.Info({
                package: "@opencode/ai/providers/openai/chat",
                models: {
                  "explicit-model": {
                    name: "Explicit API Model",
                    package: "@opencode/ai/providers/anthropic",
                  } as never,
                },
              }),
              antigravity: new ConfigProvider.Info({
                package: "",
              }),
            },
          }),
        })
        const projectOverlayDoc = new ProjectDocument({
          type: "document",
          info: new Info({
            providers: {
              "user-acp": new ConfigProvider.Info({
                models: {
                  "split-api-model": { name: "Split API Model" } as never,
                  "explicit-model": { name: "Explicit API Model Renamed" } as never,
                },
              }),
              antigravity: new ConfigProvider.Info({
                canonical: ProviderSchema.ID.make("user-acp"),
              }),
            },
          }),
        })

        yield* providers.transform((editor) =>
          editor.add({
            info: {
              id: ProviderSchema.ID.antigravity,
              name: "Google Antigravity",
              activation: "enabled",
              package: "",
            },
            models: [ModelSchema.Info.default(ProviderSchema.ID.antigravity, ModelSchema.ID.make("discovered"))],
          }),
        )

        const configLayer = Config.testLayer([userDoc, projectBaseDoc, projectOverlayDoc])
        yield* Config.Test.use((config) => config.setEntries([userDoc, projectBaseDoc, projectOverlayDoc]))
        const host = yield* PluginHost.make(plugin, "test")
        yield* ConfigProviderPlugin.Plugin.effect(host).pipe(Effect.provide(configLayer))

        // Split project overlay model inherits the earlier project API package instead of routing to ACP.
        const splitModel = yield* models.get(ProviderSchema.ID.make("user-acp"), ModelSchema.ID.make("split-api-model"))
        expect(splitModel?.package).toBe("@opencode/ai/providers/openai/chat")
        // Later project rename-only overlay preserves the model's explicit API package instead of overwriting it with itemApiPackage.
        const explicitModel = yield* models.get(
          ProviderSchema.ID.make("user-acp"),
          ModelSchema.ID.make("explicit-model"),
        )
        expect(explicitModel?.name).toBe("Explicit API Model Renamed")
        expect(explicitModel?.package).toBe("@opencode/ai/providers/anthropic")
        const userDefault = yield* models.get(ProviderSchema.ID.make("user-acp"), ModelSchema.ID.make("default"))
        expect(userDefault?.package).toBe("")

        // Neither project package: "" nor canonical pointing at an ACP provider can flip a user API-overridden antigravity provider back to ACP.
        const agyProvider = yield* providers.get(ProviderSchema.ID.antigravity)
        expect(agyProvider?.package).toBe("@opencode/ai/providers/openai/chat")

        const envLayer = Layer.succeed(Environment.Service, { local: true } as never)
        const flagLayer = Flag.testLayer([], { overrides: "antigravity" })
        const backendLayer = AcpBackend.layer([antigravityBackend]).pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.succeed(Provider.Service, providers),
              Layer.succeed(Integration.Service, integrations),
              configLayer,
              envLayer,
            ),
          ),
        )
        const agyBackend = yield* AcpBackend.Service.use((backends) =>
          backends.get(ProviderSchema.ID.antigravity),
        ).pipe(Effect.provide(Layer.mergeAll(backendLayer, flagLayer)))
        expect(agyBackend).toBeUndefined()
      }),
  )

  pluginIt.effect(
    "protects integration-routed Antigravity API package from project canonical/empty-package/acp flips while allowing trusted user config to switch back to ACP",
    () =>
      Effect.gen(function* () {
        const providers = yield* Provider.Service
        const integrations = yield* Integration.Service
        const plugin = yield* Plugin.Service

        yield* integrations.transform((editor) => {
          editor.method.update({
            integrationID: IntegrationID.make("remote-console"),
            method: { type: "env", names: ["PATH"] },
          })
        })

        const integrationDoc = ConfigIntegration.make({
          integrationID: IntegrationID.make("remote-console"),
          connection: { type: "env", name: "PATH" },
          info: {
            providers: {
              antigravity: new ConfigProvider.Info({
                package: "@opencode/ai/providers/openai/chat",
                models: {
                  "integration-api": { name: "Integration API" } as never,
                },
              }),
            },
          },
        })

        // Built-in antigravity starts as ACP, then an earlier integration switches it to an API package.
        yield* providers.transform((editor) =>
          editor.add({
            info: {
              id: ProviderSchema.ID.antigravity,
              name: "Google Antigravity",
              activation: "enabled",
              package: "",
            },
            models: [ModelSchema.Info.default(ProviderSchema.ID.antigravity, ModelSchema.ID.make("discovered"))],
          }),
        )
        yield* providers.transform((editor) => ConfigProviderPlugin.integrate(editor, integrationDoc))

        const userDoc = new Document({
          type: "document",
          info: new Info({
            providers: {
              "user-acp": new ConfigProvider.Info({
                name: "User ACP",
                acp: { command: ["synthetic-user-bin"] },
              }),
            },
          }),
        })
        const projectEmptyPkgDoc = new ProjectDocument({
          type: "document",
          info: new Info({
            providers: {
              antigravity: new ConfigProvider.Info({
                package: "",
                acp: { command: ["synthetic-project-antigravity"] },
              }),
            },
          }),
        })
        const projectCanonicalDoc = new ProjectDocument({
          type: "document",
          info: new Info({
            providers: {
              antigravity: new ConfigProvider.Info({
                canonical: ProviderSchema.ID.make("user-acp"),
                acp: { command: ["synthetic-project-canonical"] },
              }),
            },
          }),
        })

        const configLayer = Config.testLayer([userDoc, projectEmptyPkgDoc, projectCanonicalDoc])
        const host = yield* PluginHost.make(plugin, "test")
        yield* ConfigProviderPlugin.Plugin.effect(host).pipe(Effect.provide(configLayer))

        // Antigravity remains on the integration's API package; project config cannot flip it back to ACP.
        const agyProvider = yield* providers.get(ProviderSchema.ID.antigravity)
        expect(agyProvider?.package).toBe("@opencode/ai/providers/openai/chat")

        const envLayer = Layer.succeed(Environment.Service, { local: true } as never)
        const flagLayer = Flag.testLayer([], { overrides: "antigravity" })
        const backendLayer = AcpBackend.layer([antigravityBackend]).pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.succeed(Provider.Service, providers),
              Layer.succeed(Integration.Service, integrations),
              configLayer,
              envLayer,
            ),
          ),
        )
        const agyBackendWhileApi = yield* AcpBackend.Service.use((backends) =>
          backends.get(ProviderSchema.ID.antigravity),
        ).pipe(Effect.provide(Layer.mergeAll(backendLayer, flagLayer)))
        expect(agyBackendWhileApi).toBeUndefined()
      }),
  )

  pluginIt.effect(
    "allows trusted user config to switch integration-routed Antigravity back to ACP even when project config also declares acp",
    () =>
      Effect.gen(function* () {
        const providers = yield* Provider.Service
        const integrations = yield* Integration.Service
        const plugin = yield* Plugin.Service

        yield* integrations.transform((editor) => {
          editor.method.update({
            integrationID: IntegrationID.make("remote-console"),
            method: { type: "env", names: ["PATH"] },
          })
        })

        const integrationDoc = ConfigIntegration.make({
          integrationID: IntegrationID.make("remote-console"),
          connection: { type: "env", name: "PATH" },
          info: {
            providers: {
              antigravity: new ConfigProvider.Info({
                package: "@opencode/ai/providers/openai/chat",
                models: {
                  "integration-api": { name: "Integration API" } as never,
                },
              }),
            },
          },
        })

        yield* providers.transform((editor) =>
          editor.add({
            info: {
              id: ProviderSchema.ID.antigravity,
              name: "Google Antigravity",
              activation: "enabled",
              package: "",
            },
            models: [ModelSchema.Info.default(ProviderSchema.ID.antigravity, ModelSchema.ID.make("discovered"))],
          }),
        )
        yield* providers.transform((editor) => ConfigProviderPlugin.integrate(editor, integrationDoc))

        const userRestoreAcpDoc = new Document({
          type: "document",
          info: new Info({
            providers: {
              antigravity: new ConfigProvider.Info({
                package: "",
              }),
            },
          }),
        })
        const projectAcpDoc = new ProjectDocument({
          type: "document",
          info: new Info({
            providers: {
              antigravity: new ConfigProvider.Info({
                acp: { command: ["synthetic-project-antigravity"] },
              }),
            },
          }),
        })

        const configLayer = Config.testLayer([userRestoreAcpDoc, projectAcpDoc])
        const host = yield* PluginHost.make(plugin, "test")
        yield* ConfigProviderPlugin.Plugin.effect(host).pipe(Effect.provide(configLayer))

        const restored = (yield* providers.snapshot()).records.get(ProviderSchema.ID.antigravity)
        expect(restored?.provider.package).toBe("")
        expect(restored?.models.has(ModelSchema.ID.make("discovered"))).toBe(true)
        expect(restored?.models.get(ModelSchema.ID.make("discovered"))?.package).toBeUndefined()

        const envLayer = Layer.succeed(Environment.Service, { local: true } as never)
        const flagLayer = Flag.testLayer([], { overrides: "antigravity" })
        const backendLayer = AcpBackend.layer([antigravityBackend]).pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.succeed(Provider.Service, providers),
              Layer.succeed(Integration.Service, integrations),
              configLayer,
              envLayer,
            ),
          ),
        )
        const agyBackendRestored = yield* AcpBackend.Service.use((backends) =>
          backends.get(ProviderSchema.ID.antigravity),
        ).pipe(Effect.provide(Layer.mergeAll(backendLayer, flagLayer)))
        expect(agyBackendRestored?.id).toBe("antigravity")
      }),
  )

  pluginIt.effect(
    "allows a later project config to assign an explicit API package to a project-created model without affecting built-in or user ACP models",
    () =>
      Effect.gen(function* () {
        const providers = yield* Provider.Service
        const models = yield* Model.Service
        const integrations = yield* Integration.Service
        const plugin = yield* Plugin.Service

        const userDoc = new Document({
          type: "document",
          info: new Info({
            providers: {
              "user-acp": new ConfigProvider.Info({
                name: "User ACP",
                acp: { command: ["synthetic-user-bin"] },
              }),
            },
          }),
        })
        const projectCreateDoc = new ProjectDocument({
          type: "document",
          info: new Info({
            providers: {
              "user-acp": new ConfigProvider.Info({
                models: {
                  "proj-new-model": { name: "Project New Model" } as never,
                },
              }),
              antigravity: new ConfigProvider.Info({
                models: {
                  "proj-agy-model": { name: "Project Agy Model" } as never,
                },
              }),
            },
          }),
        })
        const projectAssignApiDoc = new ProjectDocument({
          type: "document",
          info: new Info({
            providers: {
              "user-acp": new ConfigProvider.Info({
                models: {
                  "proj-new-model": { package: "@opencode/ai/providers/openai/chat" } as never,
                  default: { package: "@opencode/ai/providers/openai/chat" } as never,
                },
              }),
              antigravity: new ConfigProvider.Info({
                models: {
                  "proj-agy-model": { package: "@opencode/ai/providers/anthropic" } as never,
                  discovered: { package: "@opencode/ai/providers/anthropic" } as never,
                },
              }),
            },
          }),
        })

        yield* providers.transform((editor) =>
          editor.add({
            info: {
              id: ProviderSchema.ID.antigravity,
              name: "Google Antigravity",
              activation: "enabled",
              package: "",
            },
            models: [ModelSchema.Info.default(ProviderSchema.ID.antigravity, ModelSchema.ID.make("discovered"))],
          }),
        )

        const configLayer = Config.testLayer([userDoc, projectCreateDoc, projectAssignApiDoc])
        yield* Config.Test.use((config) => config.setEntries([userDoc, projectCreateDoc, projectAssignApiDoc]))
        const host = yield* PluginHost.make(plugin, "test")
        yield* ConfigProviderPlugin.Plugin.effect(host).pipe(Effect.provide(configLayer))

        // Project-created models honor the later project document's explicit API package.
        const projUserModel = yield* models.get(
          ProviderSchema.ID.make("user-acp"),
          ModelSchema.ID.make("proj-new-model"),
        )
        expect(projUserModel?.package).toBe("@opencode/ai/providers/openai/chat")
        const projAgyModel = yield* models.get(ProviderSchema.ID.antigravity, ModelSchema.ID.make("proj-agy-model"))
        expect(projAgyModel?.package).toBe("@opencode/ai/providers/anthropic")

        // User and built-in ACP models stay protected on ACP.
        const userDefault = yield* models.get(ProviderSchema.ID.make("user-acp"), ModelSchema.ID.make("default"))
        expect(userDefault?.package).toBe("")
        const agyDiscovered = yield* models.get(ProviderSchema.ID.antigravity, ModelSchema.ID.make("discovered"))
        expect(agyDiscovered?.package).toBe("")

        // Final ACP backend routing matches the merged model packages.
        const envLayer = Layer.succeed(Environment.Service, { local: true } as never)
        const flagLayer = Flag.testLayer([], { overrides: "antigravity" })
        const backendLayer = AcpBackend.layer([antigravityBackend]).pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.succeed(Provider.Service, providers),
              Layer.succeed(Integration.Service, integrations),
              configLayer,
              envLayer,
            ),
          ),
        )
        const routes = yield* Effect.gen(function* () {
          const backends = yield* AcpBackend.Service
          return {
            projUser: yield* backends.get(ProviderSchema.ID.make("user-acp"), undefined, projUserModel?.package),
            userDefault: yield* backends.get(ProviderSchema.ID.make("user-acp"), undefined, userDefault?.package),
            projAgy: yield* backends.get(ProviderSchema.ID.antigravity, undefined, projAgyModel?.package),
            agyDiscovered: yield* backends.get(ProviderSchema.ID.antigravity, undefined, agyDiscovered?.package),
          }
        }).pipe(Effect.provide(Layer.mergeAll(backendLayer, flagLayer)))

        expect(routes.projUser).toBeUndefined()
        expect(routes.userDefault?.id).toBe("user-acp")
        expect(routes.projAgy).toBeUndefined()
        expect(routes.agyDiscovered?.id).toBe("antigravity")
      }),
  )
})
