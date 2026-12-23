export * as ConfigProviderPlugin from "./provider.js"

import type { ModelEditor } from "@opencode/plugin/effect/model"
import type { ProviderEditor } from "@opencode/plugin/effect/provider"
import { define } from "@opencode/plugin/effect/plugin"
import { Document, type Entry } from "@opencode/schema/config"
import { ConfigProvider } from "@opencode/schema/config/provider"
import { Money } from "@opencode/schema/money"
import { Effect } from "effect"
import { Config } from "../../config.js"
import { Model } from "../../model.js"
import { Provider } from "../../provider.js"
import { AcpBackend } from "../../session/acp/backend.js"
import { Variant } from "../../variant.js"
import { ConfigIntegration } from "../integration.js"
import { isTrustedLocalConfig, localConfiguredAcp } from "../local-acp.js"
import { ConfigEntryObserver } from "./entry-observer.js"

// Integration transforms run before local config. Keep their original ACP discovery for
// a later document that switches the same provider back to ACP in this fold.
const integrationDiscovery = new WeakMap<Provider.Info, readonly Model.Info[]>()

export const Plugin = define({
  id: "opencode.config.provider",
  effect: Effect.fn(function* (ctx) {
    const config = yield* Config.Service
    const loaded = yield* ConfigEntryObserver.observe(
      config,
      ctx.event,
      ctx.integration.reload().pipe(Effect.andThen(ctx.provider.reload())),
    )
    // A provider that names an identity sends that identity's token. Its sign-in is the identity's (see
    // ConfigIdentityPlugin), so it gets no key method of its own, and no entry when it has no integration of its own.
    yield* ctx.integration.transform((integrations) => {
      const trustedAcp = localConfiguredAcp(loaded.entries)
      for (const [id, provider, local] of configuredProviders(loaded.entries)) {
        const integrationID = id
        if (provider.identity && !integrations.get(integrationID)) continue
        if (local && provider.acp && provider.env === undefined) continue
        if (!local && trustedAcp.has(id) && provider.env === undefined) continue
        if (!local && provider.acp !== undefined && !hasNonAcpConfig(provider)) continue
        if (!integrations.get(integrationID)) {
          integrations.method.update({
            integrationID,
            method: { type: "key", label: "Manually enter API Key" },
          })
        }
        integrations.update(integrationID, (integration) => {
          integration.name = provider.name || integration.name
        })
        if (provider.env !== undefined) {
          integrations.method.update({
            integrationID,
            method: { type: "env", names: [...provider.env] },
          })
        }
      }
    })

    const sources = {
      defaultModel: undefined as Document["info"]["model"],
      acp: new Set<string>() as ReadonlySet<string>,
      models: new Map<
        ConfigProvider.Info,
        {
          readonly providerID: string
          readonly protectedAcp: boolean
          readonly itemApiPackage: string | undefined
          readonly models: ReadonlyMap<
            string,
            {
              readonly inherit: boolean
              readonly base?: Model.Info
              readonly acp: boolean
              readonly existingAcpModel: boolean
            }
          >
        }
      >(),
    }
    yield* ctx.provider.transform((providers) => {
      const next: typeof sources.models = new Map()
      const configured = configuredProviders(loaded.entries)
      const trustedAcp = localConfiguredAcp(loaded.entries)
      const builtinAcp = new Set<string>(AcpBackend.builtins.flatMap((backend) => [backend.id, backend.providerID]))
      const antigravity = providers.get(Provider.ID.antigravity)?.provider
      const integrationCatalog = antigravity && integrationDiscovery.get(antigravity)
      const discovered = new Set<string>(discoveredAcpModels(providers).map((model) => model.id))
      const protectedApiPackages = new Map<string, string>()
      const projectCreatedModels = new Set<string>()
      const canonicals = new Map<string, string>()
      for (const [id, item, local] of configured) {
        const providerID = id
        const isAcpProvider = trustedAcp.has(providerID) || builtinAcp.has(providerID)
        if (!local && item.acp !== undefined && !hasNonAcpConfig(item)) continue
        if (local) protectedApiPackages.delete(providerID)
        const protectedAcp = !local && isAcpProvider && providers.get(providerID)?.provider.package === ""
        const explicitApiPackage = protectedAcp
          ? item.package || (item.canonical ? providers.get(item.canonical)?.provider.package : undefined) || undefined
          : undefined
        if (explicitApiPackage) protectedApiPackages.set(providerID, explicitApiPackage)
        const itemApiPackage = protectedAcp ? (explicitApiPackage ?? protectedApiPackages.get(providerID)) : undefined
        const { current, source, changed } = overlayProvider(
          providers,
          providerID,
          item,
          undefined,
          canonicals,
          local,
          protectedAcp,
          !local && isAcpProvider,
        )
        if (providerID === Provider.ID.antigravity && current?.provider.package === "" && integrationCatalog) {
          for (const model of integrationCatalog) {
            if (current.models.has(model.id)) continue
            providers.models.update(providerID, model.id, (draft) => Object.assign(draft, structuredClone(model)))
            discovered.add(model.id)
          }
        }
        const named = item.identity
        if (named)
          providers.update(providerID, (provider) => {
            provider.experimental = { ...provider.experimental, identity: named }
          })
        const definitions = new Map<
          string,
          {
            readonly inherit: boolean
            readonly base?: Model.Info
            readonly acp: boolean
            readonly existingAcpModel: boolean
          }
        >()
        for (const [id, config] of Object.entries(item.models ?? {})) {
          const modelKey = JSON.stringify([providerID, id])
          const base = source?.models.get(config.modelID ?? id) ?? source?.models.get(id)
          const inherit = changed || !current?.models.has(id)
          const acp = source?.provider.id === Provider.ID.antigravity && base !== undefined && discovered.has(base.id)
          const existingModel = current?.models.get(id)
          if (local) projectCreatedModels.delete(modelKey)
          if (!local && existingModel === undefined) projectCreatedModels.add(modelKey)
          const existingAcpModel =
            protectedAcp && existingModel !== undefined && !projectCreatedModels.has(modelKey) && !existingModel.package
          // Bind the source at this point in the provider fold. Later source edits/removal
          // and its credential availability must not change an already-defined alias.
          definitions.set(id, { inherit, base: base && structuredClone(base), acp, existingAcpModel })
          if (!inherit) continue
          if (providerID === Provider.ID.antigravity && base) {
            if (acp) discovered.add(id)
            else discovered.delete(id)
          }
          providers.models.update(providerID, id, (model) => {
            if (base) Object.assign(model, structuredClone(base))
            applyModelPackage(model, item.package, config.package, {
              protectedAcp,
              existingAcpModel,
              itemApiPackage,
              inherit: true,
            })
          })
        }
        // A configured provider baseURL replaces every catalog per-model endpoint, not only those of configured
        // models. Configured per-model settings are applied later and still win.
        if (item.settings?.baseURL !== undefined)
          for (const [id, model] of providers.get(providerID)?.models ?? [])
            if (model.settings?.baseURL !== undefined)
              providers.models.update(providerID, id, (model) => {
                delete model.settings?.baseURL
              })
        if (
          local &&
          item.acp !== undefined &&
          Object.keys(item.models ?? {}).length === 0 &&
          !providers.get(providerID)?.models.size
        ) {
          providers.models.update(providerID, "default", (model) => {
            model.name = item.name || providerID
            model.capabilities = { tools: false, input: ["text"], output: ["text"] }
          })
        }
        next.set(item, { providerID, protectedAcp, itemApiPackage, models: definitions })
      }
      // Use the final provider route. An intermediate API override may be undone
      // by a later document; explicit model fields still apply on either route.
      dropAcpModelsOnApiRoute(providers, discovered)
      for (const [item, definition] of next) {
        for (const [id, config] of Object.entries(item.models ?? {})) {
          if (config.limit === undefined) continue
          providers.models.update(definition.providerID, id, (model) => {
            model.limit = { ...model.limit, ...config.limit }
          })
        }
      }
      sources.defaultModel = Config.latest(loaded.entries, "model")
      sources.acp = new Set([...trustedAcp.keys(), ...builtinAcp])
      sources.models = next
    })

    // Keep explicit model overrides in their late registration position, after external
    // model transforms. They can recreate or re-enable a model within an available provider.
    yield* ctx.model.transform((models) => {
      const configuredDefault = sources.defaultModel
      if (configuredDefault !== undefined) models.default.set(configuredDefault.providerID, configuredDefault.model)
      // The provider transform already seeded each alias from its base, so only start again from the base when an
      // earlier transform removed the model, or when a later document resets a model an earlier one configured.
      // Otherwise edits from external model transforms would be lost.
      const configured = new Set<string>()
      const pending = new Map<
        string,
        {
          readonly providerID: string
          readonly id: string
          steps: Array<{
            readonly config: NonNullable<ConfigProvider.Info["models"]>[string]
            readonly base: Model.Info | undefined
            readonly repackaged: boolean
          }>
          hadVariants: boolean
        }
      >()
      for (const [item, definition] of sources.models) {
        const providerID = definition.providerID
        for (const [id, config] of Object.entries(item.models ?? {})) {
          const definitionSource = definition.models.get(id)
          const providerPackage = models.provider.get(providerID)?.provider.package
          const source =
            providerID === Provider.ID.antigravity && providerPackage && definitionSource?.acp
              ? undefined
              : definitionSource
          const existing = models.get(providerID, id)
          const hadVariants = (existing?.variants.length ?? 0) > 0
          const key = JSON.stringify([providerID, id])
          const resetting = source?.inherit === true && configured.has(key)
          const inherit = !existing || resetting
          configured.add(key)
          overlayFields(
            models,
            item,
            providerID,
            id,
            config,
            inherit ? { base: source?.base, reset: resetting } : undefined,
            definition.protectedAcp
              ? {
                  protectedAcp: true,
                  existingAcpModel: definitionSource?.existingAcpModel ?? false,
                  itemApiPackage: definition.itemApiPackage,
                }
              : undefined,
          )
          const repackaged =
            source?.base !== undefined &&
            source.base.variants.length > 0 &&
            models.get(providerID, id)?.package !== source.base.package
          const step = { config, base: source?.base, repackaged }
          const prior = pending.get(key)
          if (!prior || resetting) {
            pending.set(key, {
              providerID,
              id,
              steps: [step],
              hadVariants: resetting ? false : hadVariants,
            })
          } else {
            prior.steps.push(step)
          }
        }
      }
      for (const entry of pending.values()) {
        const providerInfo = models.provider.get(entry.providerID)?.provider
        const resolvePackage = (model: Model.Info) => {
          const type = model.type ?? "chat"
          return (
            model.package ??
            Model.resolveTypeDefault(
              Provider.ID.make(entry.providerID),
              providerInfo,
              type === "chat" ? [] : models.list(entry.providerID),
              type,
              sources.acp.has(entry.providerID),
            ).package
          )
        }
        let hasVariants = entry.hadVariants
        for (const step of entry.steps) {
          overlayVariants(models, resolvePackage, entry.providerID, entry.id, step.config)
          // Inherited variants are spelled for the base model's package, so a package override needs fresh ones.
          // A base without variants has no reasoning support to respell.
          if (
            step.config.variants === undefined &&
            step.config.capabilities?.reasoning === undefined &&
            // Custom models start without variants, so non-empty variants here came from an earlier transform.
            ((!step.base && !hasVariants) || step.repackaged)
          )
            models.update(entry.providerID, entry.id, (model) => {
              model.variants = [
                ...Variant.resolve({
                  ...model,
                  package: resolvePackage(model),
                }),
              ]
            })
          hasVariants = (models.get(entry.providerID, entry.id)?.variants.length ?? 0) > 0
        }
      }
    })
  }),
})

// Integration documents are left out: their providers authenticate with the integration's connection, so they add no
// integration or method, and the integration's own plugin applies them earlier in the provider chain (`integrate`).
function configuredProviders(entries: readonly Entry[]) {
  return entries
    .filter((entry): entry is Document => entry.type === "document" && !(entry instanceof ConfigIntegration.Document))
    .flatMap((file) => {
      const local = isTrustedLocalConfig(file)
      return Object.entries(file.info.providers ?? {}).map(([id, provider]) => [id, provider, local] as const)
    })
}

/**
 * Applies an integration document's providers. The integration's plugin calls this at its own position in the
 * provider chain, so provider plugins registered after it treat these providers as configured ones rather than
 * as their canonical provider, while user and project config still overlay them in this plugin's late transform.
 */
export function integrate(providers: ProviderEditor, document: ConfigIntegration.Document) {
  for (const [providerID, item] of Object.entries(document.info.providers ?? {})) {
    const discovered = providerID === Provider.ID.antigravity ? discoveredAcpModels(providers) : []
    const { source } = overlayProvider(providers, providerID, item, document.integrationID)
    const dropped =
      discovered.length > 0 &&
      dropAcpModelsOnApiRoute(
        providers,
        discovered.map((model) => model.id),
      )
    // An integration lists the models it routes: each starts again from the catalog and takes the provider's
    // package and URL. Its models are complete here, so later model transforms and config apply on top.
    for (const [id, config] of Object.entries(item.models ?? {})) {
      overlayFields(providers.models, item, providerID, id, config, {
        base: source?.models.get(config.modelID ?? id) ?? source?.models.get(id),
      })
    }
    const resolvePackage = (model: Model.Info) => {
      const current = providers.get(providerID)
      return (
        model.package ??
        Model.resolveTypeDefault(
          Provider.ID.make(providerID),
          current?.provider,
          (model.type ?? "chat") === "chat" ? [] : (current?.models.values() ?? []),
          model.type ?? "chat",
          providerID === Provider.ID.antigravity,
        ).package
      )
    }
    for (const [id, config] of Object.entries(item.models ?? {})) {
      overlayVariants(providers.models, resolvePackage, providerID, id, config)
    }
    const configured = providers.get(providerID)
    // Bound to the connection so its providers disappear as soon as the account changes or signs out.
    if (!configured) continue
    providers.add({
      info: configured.provider,
      models: Array.from(configured.models.values()),
      sourceConnection: document.connection,
    })
    const bound = dropped && providers.get(providerID)?.provider
    if (bound) integrationDiscovery.set(bound, discovered)
  }
}

function discoveredAcpModels(providers: ProviderEditor) {
  const antigravity = providers.get(Provider.ID.antigravity)
  return antigravity?.provider.package === ""
    ? Array.from(antigravity.models.values()).filter((model) => !model.package)
    : []
}

function dropAcpModelsOnApiRoute(providers: ProviderEditor, discovered: Iterable<string>) {
  if (!providers.get(Provider.ID.antigravity)?.provider.package) return false
  for (const id of discovered) providers.models.remove(Provider.ID.antigravity, id)
  return true
}

function hasNonAcpConfig(item: ConfigProvider.Info) {
  return (
    item.canonical !== undefined ||
    item.env !== undefined ||
    item.package !== undefined ||
    item.compatibility !== undefined ||
    item.settings !== undefined ||
    item.headers !== undefined ||
    item.body !== undefined ||
    item.identity !== undefined ||
    item.discovery !== undefined ||
    (item.models !== undefined && Object.keys(item.models).length > 0)
  )
}

/** Applies one configured provider, first copying its source when `canonical` points it at another provider. */
function overlayProvider(
  providers: ProviderEditor,
  providerID: string,
  item: ConfigProvider.Info,
  integrationID?: ConfigIntegration.Document["integrationID"],
  canonicals?: Map<string, string>,
  allowLocalAcp = false,
  protectAcpRoute = false,
  blockEmptyPackage = false,
) {
  const current = providers.get(providerID)
  const blocksCanonicalToAcp =
    blockEmptyPackage &&
    Boolean(current?.provider.package) &&
    item.canonical !== undefined &&
    !item.package &&
    providers.get(item.canonical)?.provider.package === ""
  const canonical = protectAcpRoute || blocksCanonicalToAcp ? undefined : item.canonical
  const source = providers.get(canonical ?? current?.provider.canonical ?? providerID)
  const nextCanonical = canonical !== undefined ? (source?.provider.canonical ?? canonical) : undefined
  const previousCanonical = canonicals?.get(providerID)
  const changed =
    nextCanonical !== undefined &&
    (previousCanonical === undefined ? nextCanonical !== current?.provider.canonical : canonical !== previousCanonical)
  providers.update(providerID, (provider) => {
    const retainedPackage = blockEmptyPackage && provider.package ? provider.package : undefined
    if (changed && source && source.provider !== provider)
      Object.assign(provider, structuredClone(source.provider), {
        id: provider.id,
        integrationID: provider.integrationID,
      })
    if (integrationID) provider.integrationID = integrationID
    provider.activation = "enabled"
    if (nextCanonical !== undefined) provider.canonical = nextCanonical
    if (!protectAcpRoute && item.name) provider.name = item.name
    if (!protectAcpRoute && item.package !== undefined && !(blockEmptyPackage && item.package === "")) {
      provider.package = item.package
    }
    if (retainedPackage && !provider.package) {
      provider.package = retainedPackage
    }
    if (allowLocalAcp && !integrationID && item.acp !== undefined && item.package === undefined) {
      provider.package = ""
    }
    if (item.compatibility !== undefined) provider.compatibility = { ...provider.compatibility, ...item.compatibility }
    if (item.settings !== undefined) provider.settings = Provider.mergeOverlay(provider.settings, item.settings)
    if (item.headers !== undefined) provider.headers = Provider.mergeHeaders(provider.headers, item.headers)
    if (item.body !== undefined) provider.body = Provider.mergeOverlay(provider.body, item.body)
  })
  if (canonical !== undefined) canonicals?.set(providerID, canonical)
  return { current, source, changed }
}

type AcpModelProtection = {
  readonly protectedAcp: true
  readonly existingAcpModel: boolean
  readonly itemApiPackage: string | undefined
}

/**
 * Unifies model package resolution across both provider and model transforms:
 * - On protected ACP providers, existing ACP models keep `package: ""` so untrusted/project config cannot shadow them.
 * - New or non-ACP project API models keep their explicit `config.package` (or provider-level `itemApiPackage`) so they are never turned into ACP models.
 */
function applyModelPackage(
  model: { package?: string | undefined },
  itemPackage: string | undefined,
  configPackage: string | undefined,
  options: {
    readonly protectedAcp: boolean
    readonly existingAcpModel: boolean
    readonly itemApiPackage: string | undefined
    readonly inherit: boolean
  },
) {
  if (options.protectedAcp) {
    if (!options.existingAcpModel) {
      if (configPackage) {
        model.package = configPackage
        return
      }
      if (!model.package && options.itemApiPackage) {
        model.package = options.itemApiPackage
      }
    }
    return
  }
  if (options.inherit && itemPackage !== undefined) model.package = undefined
  if (configPackage !== undefined) model.package = configPackage
}

/** Applies one configured model's fields (before variant spelling, so sibling packages/enabled flags are settled). */
function overlayFields(
  models: Pick<ModelEditor, "update">,
  item: ConfigProvider.Info,
  providerID: string,
  id: string,
  config: NonNullable<ConfigProvider.Info["models"]>[string],
  inherit: { readonly base: Model.Info | undefined; readonly reset?: boolean } | undefined,
  acpProtection?: AcpModelProtection,
) {
  models.update(providerID, id, (model) => {
    if (inherit) {
      if (inherit.base) Object.assign(model, structuredClone(inherit.base))
      else if (inherit.reset) Object.assign(model, Model.Info.default(Provider.ID.make(providerID), Model.ID.make(id)))
      if (item.settings?.baseURL !== undefined && model.settings) delete model.settings.baseURL
    }
    if (config.type !== undefined) model.type = config.type
    if (config.family !== undefined) model.family = config.family
    if (config.name) model.name = config.name
    if (config.modelID !== undefined) model.modelID = config.modelID
    if (config.releaseDate !== undefined) model.time = { released: Date.parse(config.releaseDate) }
    if (config.compatibility !== undefined) model.compatibility = { ...model.compatibility, ...config.compatibility }
    applyModelPackage(model, item.package, config.package, {
      protectedAcp: acpProtection?.protectedAcp ?? false,
      existingAcpModel: acpProtection?.existingAcpModel ?? false,
      itemApiPackage: acpProtection?.itemApiPackage,
      inherit: inherit !== undefined,
    })
    if (config.realtime !== undefined)
      model.realtime = {
        protocol: config.realtime.protocol,
        ...(config.realtime.transports === undefined ? {} : { transports: [...config.realtime.transports] }),
        ...(config.realtime.auth === undefined ? {} : { auth: config.realtime.auth }),
      }
    if (config.settings !== undefined) model.settings = Provider.mergeOverlay(model.settings, config.settings)
    if (config.headers !== undefined) model.headers = Provider.mergeHeaders(model.headers, config.headers)
    if (config.body !== undefined) model.body = Provider.mergeOverlay(model.body, config.body)
    if (config.capabilities !== undefined)
      model.capabilities = Model.mergeCapabilities(config.capabilities, model.capabilities)
    if (config.limit !== undefined) model.limit = { ...model.limit, ...config.limit }
    if (config.cost !== undefined) {
      model.cost = (Array.isArray(config.cost) ? config.cost : [config.cost]).map((cost) => ({
        tier: cost.tier && { ...cost.tier },
        input: cost.input,
        output: cost.output,
        cache: {
          read: cost.cache?.read ?? Money.USDPerMillionTokens.zero,
          write: cost.cache?.write ?? Money.USDPerMillionTokens.zero,
        },
      }))
    }
    if (config.disabled !== undefined) model.enabled = !config.disabled
  })
}

/** Spells configured reasoning and variant overlays after every model's fields and normalized package are settled. */
function overlayVariants(
  models: Pick<ModelEditor, "update">,
  resolvePackage: (model: Model.Info) => string | undefined,
  providerID: string,
  id: string,
  config: NonNullable<ConfigProvider.Info["models"]>[string],
) {
  if (config.capabilities?.reasoning === undefined && config.variants === undefined) return
  models.update(providerID, id, (model) => {
    // Configured reasoning replaces the base variants; configured variants still overlay them below.
    if (config.capabilities?.reasoning !== undefined)
      model.variants = [
        ...Variant.resolve(
          { ...model, package: resolvePackage(model) },
          Variant.supports(config.capabilities.reasoning),
        ),
      ]
    if (config.variants !== undefined) {
      model.variants ??= []
      for (const variant of config.variants) {
        let existing = model.variants.find((item) => item.id === variant.id)
        if (!existing) {
          existing = { id: variant.id }
          model.variants.push(existing)
        }
        if (variant.settings !== undefined)
          existing.settings = Provider.mergeOverlay(existing.settings, variant.settings)
        if (variant.headers !== undefined) existing.headers = Provider.mergeHeaders(existing.headers, variant.headers)
        if (variant.body !== undefined) existing.body = Provider.mergeOverlay(existing.body, variant.body)
      }
    }
  })
}
