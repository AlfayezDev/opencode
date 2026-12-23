export * as AcpBackend from "./backend.js"

import { createHash } from "node:crypto"
import type { ConfigProvider } from "@opencode/schema/config/provider"
import type { Model } from "@opencode/schema/model"
import type { InitializeResponse } from "@agentclientprotocol/sdk"
import { makeLocationNode } from "@opencode/util/effect/app-node"
import { Context, Effect, Layer, Option } from "effect"
import { connect, listSessions, supported } from "#acp-connection"
import type { Agent } from "../../agent.js"
import { Config } from "../../config.js"
import { localConfiguredAcp } from "../../config/local-acp.js"
import { Credential } from "../../credential.js"
import { Environment } from "../../environment/index.js"
import type { Flag } from "../../flag.js"
import { Integration } from "../../integration.js"
import type { PermissionPolicy } from "../../permission/policy.js"
import { antigravityBackend } from "../../plugin/provider/antigravity/backend.js"
import { Provider } from "../../provider.js"
import { unmappedTools, type ToolAdapter } from "./tool.js"

export type Peer = Omit<
  Awaited<ReturnType<typeof connect>>,
  | "session"
  | "agentInfo"
  | "agentCapabilities"
  | "setConfig"
  | "extension"
  | "permissionPending"
  | "onPermissionDrained"
> & {
  readonly selectTextMode?: () => Promise<void>
  readonly legacy?: boolean
  readonly select?: (id: string) => Promise<void>
  // Only peers that can mirror the OpenCode agent's mode implement this.
  readonly selectAgent?: (agent: Agent.ID, policy?: PermissionPolicy.Policy) => Promise<void>
  // Only peers that accept a concurrent `session/prompt` to redirect an active turn implement this.
  readonly steer?: Awaited<ReturnType<typeof connect>>["prompt"]
  readonly permissionPending?: () => boolean
  readonly onPermissionDrained?: (listener: () => void) => () => void
}

export type Account = {
  readonly unavailable?: boolean
  readonly key: string
  readonly env?: NodeJS.ProcessEnv
}

type Target = {
  readonly modelID?: string
  readonly limit?: Model.Info["limit"]
  readonly onContextLimit?: (size: number) => Effect.Effect<void>
}

export interface Descriptor {
  readonly id: string
  readonly name: string
  readonly providerID: Provider.ID
  readonly command: readonly [string, ...string[]]
  /** Only backends with a restricted launch profile may serve stateless text requests. */
  readonly withTextProfile?: (
    command: Descriptor["command"],
    account: Account | undefined,
    onCleanupFailure: (directory: string) => void,
    run: (profile: { command: Descriptor["command"]; cwd: string; env?: NodeJS.ProcessEnv }) => Promise<string>,
  ) => Promise<string>
  readonly flag?: Flag.Key
  readonly connect: (...args: Parameters<typeof connect>) => Promise<Peer>
  readonly listSessions?: typeof listSessions
  readonly loadTools: () => Promise<ToolAdapter>
  readonly systemPromptMeta?: (initialized: InitializeResponse, text: string) => Record<string, unknown> | undefined
  readonly bridgeToolMeta?: (name: string, info?: { readonly direct: boolean }) => Record<string, unknown> | undefined
  readonly resolve: (available: readonly Model.Info[], model: Model.Ref, directory: string) => Target | undefined
  readonly resolveAccount?: (
    credential: { readonly id: string; readonly value: Credential.Value } | undefined,
  ) => Account | undefined
  readonly unavailable?: (model: Model.Ref) => string
  /** Recognizes a backend failure banner emitted as plain output with stopReason "end_turn". */
  readonly noticePrefix?: string
  readonly detectQuotaBanner?: (text: string) => QuotaBanner | undefined
}

export type QuotaBanner = string | { readonly message: string; readonly retryAfterMs?: number }

export interface Interface {
  readonly get: (
    providerID: Provider.ID,
    flags?: Option.Option<Flag.Interface>,
    modelPackage?: string,
  ) => Effect.Effect<Descriptor | undefined>
  readonly getById: (id: string, flags?: Option.Option<Flag.Interface>) => Effect.Effect<Descriptor | undefined>
  readonly list: (flags?: Option.Option<Flag.Interface>) => Effect.Effect<readonly Descriptor[]>
  readonly has: (
    providerID: Provider.ID,
    flags?: Option.Option<Flag.Interface>,
    modelPackage?: string,
  ) => Effect.Effect<boolean>
  /** Recognizes an ACP route without requiring a registered, enabled, or runnable backend. */
  readonly owns: (providerID: Provider.ID, modelPackage?: string) => Effect.Effect<boolean>
  readonly account: (backend: Descriptor, purpose?: "text" | "dispatch") => Effect.Effect<Account | undefined>
  /** Reads only persisted SQLite/in-memory active account key without filesystem I/O. */
  readonly persistedAccountKey: (backend: Descriptor) => Effect.Effect<string | undefined>
  /** Serializes a dispatch that depends on the selected account with persisted credential switches. */
  readonly withAccountLock: <A, E, R>(providerID: Provider.ID, effect: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R>
}

function configuredProfileKey(providerID: Provider.ID, acp: ConfigProvider.Acp): string {
  const sortedEnv = acp.env ? Object.entries(acp.env).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)) : []
  return `config:${createHash("sha256")
    .update(JSON.stringify([providerID, acp.command, sortedEnv]))
    .digest("hex")
    .slice(0, 32)}`
}

function configuredDescriptor(
  provider: Provider.Info | undefined,
  acp: ConfigProvider.Acp | undefined,
): Descriptor | undefined {
  if (!provider || !acp || provider.package !== "" || provider.activation === "disabled") return undefined
  const profileKey = configuredProfileKey(provider.id, acp)
  const mergeEnv = (env?: NodeJS.ProcessEnv): NodeJS.ProcessEnv | undefined => {
    if (!acp.env) return env
    return { ...(env ?? process.env), ...acp.env }
  }
  return {
    id: provider.id,
    name: provider.name,
    providerID: provider.id,
    command: acp.command,
    resolveAccount: () => ({ key: profileKey }),
    connect: async (command, cwd, client, signal, resume, mcpServers, env, sessionMeta) => {
      const peer = await connect(command, cwd, client, signal, resume, mcpServers, mergeEnv(env), sessionMeta)
      const modelOption = peer.session.configOptions?.find((entry) => entry.category === "model")
      return {
        ...peer,
        ...(modelOption?.type === "select"
          ? {
              select: async (id: string) => {
                const selected = await peer.setConfig(modelOption.id, id)
                const current = selected.configOptions.find((entry) => entry.id === modelOption.id)
                if (current?.type !== "select" || current.currentValue !== id)
                  throw new Error(`${provider.name} did not select model ${id}`)
              },
            }
          : {}),
      }
    },
    listSessions: (command, cwd, signal, options) =>
      listSessions(command, cwd, signal, {
        ...(options?.cursor ? { cursor: options.cursor } : {}),
        ...(acp.env || options?.env ? { env: mergeEnv(options?.env) } : {}),
      }),
    // Configured providers use fail-closed unmappedTools: harness-native actions are not mapped to OpenCode permission targets.
    loadTools: async () => unmappedTools,
    resolve: (available, model) => {
      const entry = available.find((item) => item.providerID === model.providerID && item.id === model.id)
      if (!entry) return undefined
      if (entry.id === "default" && entry.modelID === "default") return {}
      return { modelID: String(entry.modelID ?? entry.id) }
    },
  }
}

export const builtins: readonly Descriptor[] = [antigravityBackend]

export class Service extends Context.Service<Service, Interface>()("@opencode/AcpBackend") {}

export const layer = (backends: readonly Descriptor[] = builtins) => {
  const byProvider = new Map(backends.map((backend) => [backend.providerID, backend]))
  const byId = new Map(backends.map((backend) => [backend.id, backend]))
  if (byProvider.size !== backends.length || byId.size !== backends.length)
    throw new Error("ACP backend and provider IDs must be unique")
  return Layer.effect(
    Service,
    Effect.gen(function* () {
      const providers = yield* Effect.serviceOption(Provider.Service)
      const integrations = yield* Effect.serviceOption(Integration.Service)
      const credentials = yield* Effect.serviceOption(Credential.Service)
      const config = yield* Effect.serviceOption(Config.Service)
      const environment = yield* Effect.serviceOption(Environment.Service)
      const isLocalRuntime = () => supported && (Option.isNone(environment) || environment.value.local)
      const configuredLaunchers = Effect.fnUntraced(function* () {
        if (Option.isNone(config)) return new Map<string, ConfigProvider.Acp>()
        return localConfiguredAcp(yield* config.value.entries())
      })
      const availableProvider = Effect.fnUntraced(function* (providerID: Provider.ID) {
        if (Option.isNone(providers)) return { checked: false, provider: undefined as Provider.Info | undefined }
        if (typeof providers.value.available === "function") {
          const all = yield* providers.value.available()
          return { checked: true, provider: all.find((item) => item.id === providerID) }
        }
        const provider = yield* providers.value.get(providerID)
        return {
          checked: true,
          provider: provider?.activation === "disabled" ? undefined : provider,
        }
      })
      const resolveBuiltin = Effect.fnUntraced(function* (
        backend: Descriptor | undefined,
        flags?: Option.Option<Flag.Interface>,
        modelPackage?: string,
      ) {
        if (!isLocalRuntime() || !backend || modelPackage) return undefined
        if (backend.flag && flags && Option.isSome(flags) && !(yield* flags.value.enabled(backend.flag)))
          return undefined
        const launchers = yield* configuredLaunchers()
        if (launchers.has(backend.id) || launchers.has(backend.providerID)) {
          yield* Effect.logWarning(
            "Configured providers.<id>.acp collides with built-in ACP backend; refusing ambiguous launch configuration",
            { backendID: backend.id, providerID: backend.providerID },
          )
          return undefined
        }
        const { checked, provider } = yield* availableProvider(backend.providerID)
        if (checked) {
          // Built-in ACP providers must be available and register with an empty package;
          // custom API providers with the same ID keep their package.
          if (!provider || provider.package !== "") return undefined
        }
        return backend
      })
      const resolveConfigured = Effect.fnUntraced(function* (providerID: Provider.ID, modelPackage?: string) {
        if (!isLocalRuntime() || modelPackage || Option.isNone(providers)) return undefined
        if (byId.has(providerID) || byProvider.has(providerID)) return undefined
        const launchers = yield* configuredLaunchers()
        const acp = launchers.get(providerID)
        if (!acp) return undefined
        const { provider } = yield* availableProvider(providerID)
        return configuredDescriptor(provider, acp)
      })
      const get = Effect.fnUntraced(function* (
        providerID: Provider.ID,
        flags?: Option.Option<Flag.Interface>,
        modelPackage?: string,
      ) {
        const builtin = yield* resolveBuiltin(byProvider.get(providerID), flags, modelPackage)
        if (builtin) return builtin
        return yield* resolveConfigured(providerID, modelPackage)
      })
      const getById = Effect.fnUntraced(function* (id: string, flags?: Option.Option<Flag.Interface>) {
        const builtin = yield* resolveBuiltin(byId.get(id), flags)
        if (builtin) return builtin
        return yield* resolveConfigured(Provider.ID.make(id))
      })
      const list = Effect.fnUntraced(function* (flags?: Option.Option<Flag.Interface>) {
        if (!isLocalRuntime()) return []
        const enabled: Descriptor[] = []
        const seen = new Set<string>()
        for (const backend of backends) {
          const resolved = yield* resolveBuiltin(backend, flags)
          if (resolved) {
            enabled.push(resolved)
            seen.add(resolved.id)
          }
        }
        if (Option.isSome(providers) && typeof providers.value.available === "function") {
          const launchers = yield* configuredLaunchers()
          const all = yield* providers.value.available()
          for (const provider of all) {
            if (seen.has(provider.id) || byId.has(provider.id) || byProvider.has(provider.id)) continue
            const descriptor = configuredDescriptor(provider, launchers.get(provider.id))
            if (descriptor) {
              enabled.push(descriptor)
              seen.add(descriptor.id)
            }
          }
        }
        return enabled
      })
      const owns = Effect.fnUntraced(function* (providerID: Provider.ID, modelPackage?: string) {
        if (modelPackage) return false
        if (byProvider.has(providerID) || builtins.some((backend) => backend.providerID === providerID)) {
          const provider = Option.isSome(providers) ? yield* providers.value.get(providerID) : undefined
          return !provider || provider.package === ""
        }
        const launchers = yield* configuredLaunchers()
        return launchers.has(providerID)
      })
      const account = Effect.fnUntraced(function* (backend: Descriptor, purpose?: "text" | "dispatch") {
        if (!backend.resolveAccount) return undefined
        if (Option.isNone(integrations)) return backend.resolveAccount(undefined)
        const active = yield* integrations.value.connection.active(Integration.ID.make(backend.providerID))
        if (!active || active.type !== "credential") return backend.resolveAccount(undefined)
        // The dispatch transaction must only read persisted state. Resolving an OAuth connection
        // may refresh it in another fiber that needs the same database.
        const value =
          purpose === "dispatch"
            ? Option.isSome(credentials)
              ? (yield* credentials.value.get(active.id))?.value
              : undefined
            : yield* integrations.value.connection.resolve(active).pipe(Effect.orElseSucceed(() => undefined))
        const resolved = value ? backend.resolveAccount({ id: active.id, value }) : backend.resolveAccount(undefined)
        if (!resolved) return { key: active.id, unavailable: true }
        return resolved
      })
      const persistedAccountKey = Effect.fnUntraced(function* (backend: Descriptor) {
        if (!backend.resolveAccount) return undefined
        if (Option.isNone(integrations)) return backend.resolveAccount(undefined)?.key
        const active = yield* integrations.value.connection.active(Integration.ID.make(backend.providerID))
        if (!active || active.type !== "credential") return backend.resolveAccount(undefined)?.key
        const row = Option.isSome(credentials) ? yield* credentials.value.get(active.id) : undefined
        return row ? active.id : undefined
      })
      return Service.of({
        get,
        getById,
        list,
        has: (providerID, flags, modelPackage) =>
          get(providerID, flags, modelPackage).pipe(Effect.map((backend) => backend !== undefined)),
        owns,
        account,
        persistedAccountKey,
        withAccountLock: <A, E, R>(providerID: Provider.ID, effect: Effect.Effect<A, E, R>) =>
          Option.isSome(credentials) && credentials.value.lockSwitch
            ? credentials.value.lockSwitch(Integration.ID.make(providerID), effect)
            : effect,
      })
    }),
  )
}

export const node = makeLocationNode({
  service: Service,
  layer: layer(),
  deps: [Provider.node, Integration.node, Credential.node, Config.node, Environment.node],
})
