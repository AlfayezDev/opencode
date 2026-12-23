import type { SessionConfigOption } from "@agentclientprotocol/sdk"
import { Option, Schema } from "effect"
import type { Agent } from "../../../agent.js"
import { PermissionPolicy } from "../../../permission/policy.js"
import { connect, listSessions } from "#acp-connection"
import { ensureForcedFileStorageMarkerForEnv } from "./profile.js"

const LegacyModels = Schema.Struct({
  currentModelId: Schema.String,
  availableModels: Schema.Array(Schema.Struct({ modelId: Schema.String, name: Schema.String })),
})
const decodeModels = Schema.decodeUnknownSync(LegacyModels)
const LegacyModes = Schema.Struct({
  currentModeId: Schema.String,
  availableModes: Schema.Array(Schema.Struct({ id: Schema.String, name: Schema.String })),
})
const decodeModes = Schema.decodeUnknownOption(LegacyModes)

// agy's Plan mode is native `plan` for `plan` and read-only agents; writable agents run in `default` so leaving Plan clears its rules.
const PLAN_MODE = "plan"
const DEFAULT_MODE = "default"
export const antigravityNativeMode = (agent: Agent.ID, policy?: PermissionPolicy.Policy) =>
  agent === "plan" || (policy !== undefined && PermissionPolicy.isActionDenied(policy, "edit"))
    ? PLAN_MODE
    : DEFAULT_MODE
const offersBothModes = (modes: readonly string[]) => modes.includes(PLAN_MODE) && modes.includes(DEFAULT_MODE)
const MIN_STEER_VERSION = [1, 5, 29] as const

function versionAtLeast(version: string | undefined, min: readonly [number, number, number]) {
  if (!version) return false
  const match = /^v?(\d+)\.(\d+)\.(\d+)(?:\+[0-9A-Za-z.-]+)?$/.exec(version.trim())
  if (!match) return false
  const parsed = [Number(match[1]), Number(match[2]), Number(match[3])] as const
  for (let i = 0; i < 3; i++) {
    if (parsed[i] !== min[i]) return parsed[i] > min[i]
  }
  return true
}

function supportsMidTurnSteer(
  agentInfo: { readonly name?: string | null; readonly version?: string | null } | null | undefined,
  agentCapabilities: { readonly _meta?: Record<string, unknown> | null } | null | undefined,
) {
  const antigravityMeta = agentCapabilities?._meta?.antigravity
  if (
    antigravityMeta &&
    typeof antigravityMeta === "object" &&
    "midTurnSteer" in antigravityMeta &&
    typeof antigravityMeta.midTurnSteer === "boolean"
  ) {
    return antigravityMeta.midTurnSteer
  }
  return (
    agentInfo?.name === "Antigravity ACP Server" && versionAtLeast(agentInfo.version ?? undefined, MIN_STEER_VERSION)
  )
}

function choices(option: SessionConfigOption | undefined) {
  if (option?.type !== "select") return []
  return option.options.flatMap((item) => ("options" in item ? item.options : [item]))
}

export async function listAntigravitySessions(...args: Parameters<typeof listSessions>) {
  await ensureForcedFileStorageMarkerForEnv(args[3]?.env)
  return listSessions(...args)
}

export async function connectAntigravity(...args: Parameters<typeof connect>) {
  await ensureForcedFileStorageMarkerForEnv(args[6])
  const peer = await connect(...args)
  try {
    const resume = args[4]
    const option = peer.session.configOptions?.find((entry) => entry.category === "model")
    // agy publishes exact model/thinking-level combinations via the legacy model list.
    const published =
      "models" in peer.session && peer.session.models != null ? decodeModels(peer.session.models) : undefined
    const hasNative = option?.type === "select"
    // Prefer the current negotiated capability over a stale checkpoint flag; rebuild when capabilities change.
    const legacy = published !== undefined ? true : hasNative ? false : resume?.legacy === true
    if (resume && resume.legacy !== undefined && resume.legacy !== legacy)
      throw new Error("ACP agent model selection capabilities changed since checkpoint")
    const nativeModels = choices(option).map((model) => ({ id: model.value, name: model.name }))
    const models = published?.availableModels.map((model) => ({ id: model.modelId, name: model.name })) ?? nativeModels
    if (!resume && !models.length) throw new Error("ACP agent returned no selectable models")
    if (resume && !legacy && !hasNative) throw new Error("ACP restored session did not advertise a model selector")
    // Synchronize the mode only when both values are advertised; the option ID comes from the agent, not a constant.
    const modeOption = peer.session.configOptions?.find((entry) => entry.category === "mode")
    const configMode =
      modeOption?.type === "select" && offersBothModes(choices(modeOption).map((mode) => mode.value))
        ? modeOption
        : undefined
    const declaredModes = Option.getOrUndefined(
      decodeModes("modes" in peer.session ? (peer.session.modes ?? undefined) : undefined),
    )
    const legacyMode =
      configMode === undefined && declaredModes !== undefined
        ? offersBothModes(declaredModes.availableModes.map((mode) => mode.id))
        : false
    return {
      ...peer,
      models,
      legacy,
      selectTextMode: async () => {
        // Some builds offer default/auto but no plan. Never inherit auto.
        if (modeOption?.type === "select") {
          if (!choices(modeOption).some((mode) => mode.value === DEFAULT_MODE))
            throw new Error("agy acp does not offer default mode")
          const selected = await peer.setConfig(modeOption.id, DEFAULT_MODE)
          const current = selected.configOptions.find((entry) => entry.id === modeOption.id)
          if (current?.type !== "select" || current.currentValue !== DEFAULT_MODE)
            throw new Error("agy acp did not select default mode")
          return
        }
        if (!declaredModes) return
        if (!declaredModes.availableModes.some((mode) => mode.id === DEFAULT_MODE))
          throw new Error("agy acp does not offer default mode")
        await peer.extension("session/set_mode", { modeId: DEFAULT_MODE })
      },
      // Verified agy acp builds (>= 1.5.29, or explicit capability) accept a concurrent session/prompt to steer.
      ...(supportsMidTurnSteer(peer.agentInfo, peer.agentCapabilities) ? { steer: peer.prompt } : {}),
      ...(configMode || legacyMode
        ? {
            selectAgent: async (agent: Agent.ID, policy?: PermissionPolicy.Policy) => {
              const mode = antigravityNativeMode(agent, policy)
              if (configMode) {
                const selected = await peer.setConfig(configMode.id, mode)
                const current = selected.configOptions.find((entry) => entry.id === configMode.id)
                if (current?.type !== "select" || current.currentValue !== mode)
                  throw new Error(`agy acp did not select mode ${mode}`)
                return
              }
              await peer.extension("session/set_mode", { modeId: mode })
            },
          }
        : {}),
      select: async (id: string) => {
        if ((!resume || published) && !models.some((model) => model.id === id))
          throw new Error(`ACP agent does not offer model ${id}`)
        if (legacy) {
          await peer.extension("session/set_model", { modelId: id })
          return
        }
        if (option?.type !== "select") throw new Error("agy acp did not advertise a model selector")
        const selected = await peer.setConfig(option.id, id)
        const model = selected.configOptions.find((entry) => entry.id === option.id)
        if (model?.type !== "select" || model.currentValue !== id) throw new Error(`agy acp did not select model ${id}`)
      },
    }
  } catch (cause) {
    await peer.close()
    const detail = cause instanceof Error ? cause.message : String(cause)
    throw new Error(`ACP setup failed: ${detail}`, { cause })
  }
}
