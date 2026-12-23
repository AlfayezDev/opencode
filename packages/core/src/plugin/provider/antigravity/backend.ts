import { Provider } from "@opencode/schema/provider"
import type { AcpBackend } from "../../../session/acp/backend.js"
import { antigravityCommand } from "./command.js"
import { connectAntigravity, listAntigravitySessions } from "./connection.js"
import { antigravityRoute, recordContextLimit } from "./models.js"
import { resolveAntigravityAccount } from "./profile.js"
import { withTextProfile } from "./text.js"

const MAX_QUOTA_BANNER_LENGTH = 1024
const lineBreak = /[\r\n\u2028\u2029]/
const bannerPrefix = /^⚠\uFE0F?\s+/
const quotaLead = [
  /^(?:(?:Third-party|Allocation|Individual|Team|Enterprise|Workspace|Daily|Weekly|Monthly|Model)\s+)?quota\s+(?:reached|exceeded)$/i,
  /^(?:(?:\d+-hour|Rolling|Daily|Weekly|Monthly|Third-party|Individual|Team|Enterprise|Workspace|Model)\s+){0,3}usage\s+limit\s+(?:reached|exceeded)$/i,
  /^(?:(?:\d+-hour|Rolling|Daily|Weekly|Monthly|Third-party|Individual|Team|Enterprise|Workspace|Model)\s+){1,3}limit\s+(?:reached|exceeded)$/i,
  /^You\s+have\s+exhausted\s+your\s+quota(?:\s+(?:on|for)\s+this\s+(?:model|account|workspace))?$/i,
  /^Your\s+AI\s+credits\s+balance\s+is\s+too\s+low(?:\s+to\s+continue)?$/i,
  /^Your\s+organization\s+is\s+out\s+of\s+prepaid\s+AI\s+credits$/i,
  /^Your\s+organization['’]s\s+prepaid\s+balance\s+is\s+insufficient(?:\s+for\s+this\s+request)?$/i,
]
const quotaGuidance = [
  /^Please\s+upgrade\s+your\s+subscription(?:\s+to\s+continue|\s+to\s+increase\s+your\s+(?:quota|limits?)|\s+for\s+higher\s+limits)?$/i,
  /^Switch\s+to\s+Gemini\s+models(?:\s+or\s+wait\s+for\s+your\s+limit\s+to\s+reset)?$/i,
  /^(?:Please\s+)?Switch\s+to\s+Gemini\s+models\s+or\s+upgrade\s+your\s+subscription(?:\s+to\s+(?:increase\s+your\s+(?:quota|limits?)|continue)|\s+for\s+higher\s+limits)?$/i,
  /^Select\s+another\s+model(?:\s+or\s+wait\s+for\s+your\s+limit\s+to\s+reset)?$/i,
  /^Wait\s+for\s+your\s+limit\s+to\s+reset$/i,
  /^Contact\s+your\s+administrator(?:\s+to\s+add\s+(?:more\s+credits|funds))?$/i,
]
const resetSentence = /^Resets\s+in(?:\s+(.*))?$/i
const resetMarker = /\bResets\s+in\b/gi
const trailingReset = /(?:^|\.\s+)Resets\s+in\s+([^\r\n\u2028\u2029]+)$/i
const durationOnly = /^(?:\d+\s*[dhms]\s*)+$/i
const durationToken = /(\d+)\s*([dhms])/gi
const MAX_SAFE_MS = BigInt(Number.MAX_SAFE_INTEGER)
const durationUnits = {
  d: 86_400_000n,
  h: 3_600_000n,
  m: 60_000n,
  s: 1_000n,
} as const

function parseDurationMs(raw: string): number | undefined {
  const cleaned = raw.trim()
  if (!cleaned || !durationOnly.test(cleaned)) return
  let total = 0n
  const seen = new Set<string>()
  for (const part of cleaned.matchAll(durationToken)) {
    const unit = part[2].toLowerCase()
    if (seen.has(unit) || !(unit in durationUnits)) return
    seen.add(unit)
    total += BigInt(part[1]) * durationUnits[unit as keyof typeof durationUnits]
    if (total > MAX_SAFE_MS) return
  }
  if (total <= 0n) return
  return Number(total)
}

function parseQuotaBanner(text: string) {
  if (text.length > MAX_QUOTA_BANNER_LENGTH) return
  const trimmed = text.trim()
  if (!trimmed || lineBreak.test(trimmed)) return
  const prefix = bannerPrefix.exec(trimmed)
  if (!prefix) return
  const sentences = trimmed.slice(prefix[0].length).replace(/\.$/, "").split(/\.\s+/)
  if (!quotaLead.some((pattern) => pattern.test(sentences[0]))) return
  const resets: string[] = []
  let inReset = false
  for (const sentence of sentences.slice(1)) {
    if (!inReset && quotaGuidance.some((pattern) => pattern.test(sentence))) continue
    if (resetSentence.test(sentence)) {
      inReset = true
      resets.push(sentence)
      continue
    }
    return
  }
  const rawDuration =
    resets.length === 1 && [...trimmed.matchAll(resetMarker)].length === 1
      ? resetSentence.exec(resets[0])?.[1]
      : undefined
  const retryAfterMs = rawDuration ? parseDurationMs(rawDuration) : undefined
  return retryAfterMs === undefined ? { message: trimmed } : { message: trimmed, retryAfterMs }
}

export function parseAntigravityQuotaResetMs(text: string): number | undefined {
  if (text.length > MAX_QUOTA_BANNER_LENGTH) return
  const trimmed = text.trim()
  if (!trimmed || lineBreak.test(trimmed)) return
  if ([...trimmed.matchAll(resetMarker)].length !== 1) return
  const match = trailingReset.exec(trimmed)
  if (!match) return
  return parseDurationMs(match[1].trim().replace(/\.$/, ""))
}

export function antigravityOutputError(text: string) {
  return parseQuotaBanner(text)?.message
}

export function antigravityQuotaBanner(text: string) {
  return parseQuotaBanner(text)
}

export const antigravityBackend: AcpBackend.Descriptor = {
  id: Provider.ID.antigravity,
  name: "Antigravity",
  providerID: Provider.ID.antigravity,
  flag: "antigravity",
  command: antigravityCommand,
  withTextProfile,
  connect: connectAntigravity,
  listSessions: listAntigravitySessions,
  resolveAccount: resolveAntigravityAccount,
  systemPromptMeta(initialized, text) {
    const antigravity = initialized.agentCapabilities?._meta?.antigravity
    if (typeof antigravity !== "object" || antigravity === null || !("systemPrompt" in antigravity)) return
    const systemPrompt = antigravity.systemPrompt
    if (
      typeof systemPrompt !== "object" ||
      systemPrompt === null ||
      !("append" in systemPrompt) ||
      systemPrompt.append !== true
    )
      return
    return { antigravity: { systemPrompt: { append: text } } }
  },
  bridgeToolMeta(name, info) {
    if (info?.direct || name === "shell" || name === "subagent") return { "antigravity/alwaysLoad": true }
  },
  async loadTools() {
    const { antigravityTools } = await import("./tools.js")
    return antigravityTools
  },
  resolve(available, model, directory) {
    const routed = antigravityRoute(available, model)
    if (!routed) return
    const info = available.find((item) => item.providerID === model.providerID && item.id === routed.catalogModelID)
    return {
      modelID: routed.modelID,
      limit: info?.limit,
      onContextLimit: (size) => recordContextLimit(directory, routed.catalogModelID, size),
    }
  },
  unavailable: (model) =>
    `Model ${model.id}${model.variant ? `#${model.variant}` : ""} is unavailable; check agy and its available models`,
  noticePrefix: "⚠",
  detectQuotaBanner: antigravityQuotaBanner,
}
