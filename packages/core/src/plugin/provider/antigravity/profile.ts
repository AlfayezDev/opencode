import { Credential } from "@opencode/schema/credential"
import { IntegrationMethodID } from "@opencode/schema/integration-id"
import { Global } from "@opencode/util/global"
import { Effect } from "effect"
import { execFile, spawn } from "node:child_process"
import crypto from "node:crypto"
import { constants, realpathSync, statSync } from "node:fs"
import fs from "node:fs/promises"
import os from "node:os"
import path from "node:path"
import { antigravityCommand } from "./command.js"

export const LOGIN_METHOD_ID = IntegrationMethodID.make("antigravity-login")
export const METHOD_ID = IntegrationMethodID.make("antigravity-profile")

const NORMAL_UNIFIED_MARKER = "antigravity-unified-session"
const FORCED_UNIFIED_MARKER = "antigravity-oauth-token-unified-session"
const UNIFIED_TOKEN_FILE = "antigravity-oauth-token-unified"
const PLAIN_TOKEN_FILE = "antigravity-oauth-token"

const AUTH_STATUS_TIMEOUT_MS = 10_000
const LOGIN_START_TIMEOUT_MS = 15_000
const LOGIN_COMPLETE_TIMEOUT_MS = 30_000
const MAX_OUTPUT_BYTES = 64 * 1024

export function profilesRoot(dataDir = Global.Path.data) {
  return path.join(dataDir, "antigravity-profiles")
}

export function resolveHome(raw: unknown, base: NodeJS.ProcessEnv = process.env): string | undefined {
  if (typeof raw !== "string") return undefined
  const trimmed = raw.trim()
  if (!trimmed) return undefined
  if (trimmed === "~") return defaultHome(base)
  if (trimmed.startsWith("~/") || trimmed.startsWith("~\\")) return path.join(defaultHome(base), trimmed.slice(2))
  return path.resolve(trimmed)
}

function defaultHome(base: NodeJS.ProcessEnv = process.env): string {
  const raw =
    process.platform === "win32"
      ? (getEnvValue(base, "USERPROFILE") ?? getEnvValue(base, "HOME"))
      : getEnvValue(base, "HOME")
  const trimmed = raw?.trim()
  return trimmed ? path.resolve(trimmed) : path.resolve(os.homedir())
}

function canonicalDir(dir: string): string {
  const resolved = path.resolve(dir)
  try {
    return realpathSync.native(resolved)
  } catch {
    return resolved
  }
}

export function isDefaultHome(home: string | undefined, base: NodeJS.ProcessEnv = process.env): boolean {
  if (!home || home.trim() === "~") return true
  const resolved = resolveHome(home, base)
  if (!resolved) return true
  const target = canonicalDir(resolved)
  const current = canonicalDir(defaultHome(base))
  if (process.platform === "win32") return target.toLowerCase() === current.toLowerCase()
  return target === current
}

export function profileEnv(
  home: string | undefined,
  base: NodeJS.ProcessEnv = process.env,
): NodeJS.ProcessEnv | undefined {
  const resolved = resolveHome(home, base)
  if (!resolved || isDefaultHome(resolved, base)) return undefined
  return {
    ...base,
    HOME: resolved,
    AGY_CLI_FORCE_FILE_TOKEN_STORAGE: "true",
    ...(process.platform === "win32" ? { USERPROFILE: resolved } : {}),
  }
}

function getEnvValue(env: NodeJS.ProcessEnv, key: string): string | undefined {
  if (process.platform !== "win32" || env[key] !== undefined) return env[key]
  const match = Object.keys(env).find((name) => name.toUpperCase() === key.toUpperCase())
  return match ? env[match] : undefined
}

function isForcedFileStorage(env: NodeJS.ProcessEnv | undefined): boolean {
  if (!env) return false
  const flag = getEnvValue(env, "AGY_CLI_FORCE_FILE_TOKEN_STORAGE")?.trim().toLowerCase()
  return flag === "true" || flag === "1"
}

function resolveEnvHome(env: NodeJS.ProcessEnv | undefined): string | undefined {
  if (!env) return undefined
  const raw =
    process.platform === "win32"
      ? (getEnvValue(env, "USERPROFILE") ?? getEnvValue(env, "HOME"))
      : getEnvValue(env, "HOME")
  const trimmed = raw?.trim()
  return trimmed && path.isAbsolute(trimmed) ? trimmed : undefined
}

export class ProfileMigrationError extends Error {}

async function inspectDirectory(dir: string): Promise<"dir" | "missing"> {
  return fs.lstat(dir).then(
    (stat) => {
      if (!stat.isDirectory())
        throw new ProfileMigrationError("Antigravity profile directory is not a regular directory")
      return "dir" as const
    },
    (error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT") return "missing" as const
      throw new ProfileMigrationError("Cannot inspect Antigravity profile directory", { cause: error })
    },
  )
}

async function inspectFile(file: string): Promise<"file" | "missing"> {
  return fs.lstat(file).then(
    (stat) => {
      if (!stat.isFile()) throw new ProfileMigrationError("Antigravity profile storage file is not a regular file")
      return "file" as const
    },
    (error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT") return "missing" as const
      throw new ProfileMigrationError("Cannot inspect Antigravity profile storage file", { cause: error })
    },
  )
}

/**
 * Idempotently migrates legacy isolated profiles created before forced file storage was enabled.
 * Only writes an empty forced unified marker when `.gemini` and `.gemini/antigravity-cli` are real
 * directories and both the legacy unified session marker and readable unified token file exist as
 * regular files. Fails closed on permission/read-only errors, unreadable tokens, invalid/symlinked
 * markers, or unreadable directories.
 */
export async function ensureForcedFileStorageMarker(home: string | undefined): Promise<void> {
  if (!home || isDefaultHome(home)) return
  const gemini = path.join(home, ".gemini")
  if ((await inspectDirectory(gemini)) === "missing") return
  const app = path.join(gemini, "antigravity-cli")
  if ((await inspectDirectory(app)) === "missing") return
  const forcedMarker = path.join(app, FORCED_UNIFIED_MARKER)
  if ((await inspectFile(forcedMarker)) === "file") {
    await inspectFile(path.join(app, UNIFIED_TOKEN_FILE))
    return
  }
  if ((await inspectFile(path.join(gemini, NORMAL_UNIFIED_MARKER))) === "missing") {
    await inspectFile(path.join(app, PLAIN_TOKEN_FILE))
    return
  }
  const unifiedToken = path.join(app, UNIFIED_TOKEN_FILE)
  if ((await inspectFile(unifiedToken)) === "missing") {
    if ((await inspectFile(path.join(app, PLAIN_TOKEN_FILE))) === "file") {
      throw new ProfileMigrationError("Cannot safely select Antigravity login with conflicting storage markers")
    }
    return
  }
  await fs.access(unifiedToken, constants.R_OK).catch((error: NodeJS.ErrnoException) => {
    throw new ProfileMigrationError("Antigravity unified token file is not readable", { cause: error })
  })
  await fs.writeFile(forcedMarker, "", { flag: "wx", mode: 0o600 }).catch(async (error: NodeJS.ErrnoException) => {
    if (error.code !== "EEXIST") {
      throw new ProfileMigrationError("Cannot create Antigravity forced file storage marker", { cause: error })
    }
    if ((await inspectFile(forcedMarker)) !== "file") {
      throw new ProfileMigrationError("Antigravity forced file storage marker is not a regular file")
    }
  })
}

const preparedTextProfileEnvs = new WeakSet<NodeJS.ProcessEnv>()

export function markPreparedTextProfileEnv(env: NodeJS.ProcessEnv): NodeJS.ProcessEnv {
  preparedTextProfileEnvs.add(env)
  return env
}

export async function ensureForcedFileStorageMarkerForEnv(env: NodeJS.ProcessEnv | undefined): Promise<void> {
  if (!env || preparedTextProfileEnvs.has(env) || !isForcedFileStorage(env)) return
  await ensureForcedFileStorageMarker(resolveEnvHome(env))
}

export function isAntigravityCredential(value: Credential.Value | undefined): boolean {
  if (!value) return false
  if (value.type === "oauth" && value.methodID === LOGIN_METHOD_ID) return true
  return value.type === "external" && value.methodID === METHOD_ID
}

function managedProfileHome(raw: unknown, root: string): string | undefined {
  if (typeof raw !== "string" || !path.isAbsolute(raw)) return undefined
  const home = path.resolve(raw)
  const profile = path.relative(root, home)
  if (!/^profile_[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(profile)) return undefined
  try {
    // A managed profile may live under a symlinked data root, but cannot be redirected itself.
    if (path.relative(path.join(realpathSync.native(root), profile), realpathSync.native(home))) return undefined
    if (!statSync(home).isDirectory() || isDefaultHome(home)) return undefined
    return home
  } catch {
    return undefined
  }
}

export function resolveCredentialHome(value: Credential.Value | undefined): string | undefined {
  if (!isAntigravityCredential(value) || !value) return undefined
  const raw = value.metadata?.home
  return value.type === "oauth" ? managedProfileHome(raw, profilesRoot()) : resolveHome(raw)
}

export function resolveAntigravityAccount(
  credential: { readonly id: string; readonly value: Credential.Value } | undefined,
) {
  if (!credential || !isAntigravityCredential(credential.value)) return undefined
  const env = profileEnv(resolveCredentialHome(credential.value))
  // Managed OAuth logins must resolve to an isolated profile HOME and never fall back to the default HOME.
  if (credential.value.type === "oauth" && !env) return undefined
  return {
    key: credential.id,
    ...(env ? { env } : {}),
  }
}

export function antigravityCredentialLabel(value: Credential.OAuth): string | undefined {
  const email = value.metadata?.email
  if (typeof email !== "string") return undefined
  const trimmed = email.trim()
  return trimmed || undefined
}

function shellQuote(value: string) {
  return `'${value.replaceAll("'", "'\\''")}'`
}

export function loginCommand(home: string | undefined, base: NodeJS.ProcessEnv = process.env) {
  const resolved = resolveHome(home, base)
  if (!resolved || isDefaultHome(resolved, base)) return "agy login"
  if (process.platform === "win32")
    return `set "USERPROFILE=${resolved}" && set "AGY_CLI_FORCE_FILE_TOKEN_STORAGE=true" && agy login`
  return `HOME=${shellQuote(resolved)} AGY_CLI_FORCE_FILE_TOKEN_STORAGE=true agy login`
}

export function extractLoginUrl(output: string): string | undefined {
  const match = output.match(/https:\/\/[^\s"'<>\x1b]+(?=[\s"'<>\x1b])/)
  return match?.[0]
}

export function extractEmail(output: string): string | undefined {
  const match = output.match(/[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}/i)
  return match?.[0]
}

function appendBounded(current: string, chunk: string) {
  if (current.length >= MAX_OUTPUT_BYTES) return current
  return (current + chunk).slice(0, MAX_OUTPUT_BYTES)
}

export async function checkAuthStatus(
  command: readonly [string, ...string[]],
  env: NodeJS.ProcessEnv | undefined,
  signal: AbortSignal,
): Promise<{
  readonly signedIn: boolean
  readonly message?: string
  readonly output?: string
  readonly migrationError?: string
}> {
  const migrationError = await ensureForcedFileStorageMarkerForEnv(env).then(
    () => undefined,
    (error) => (error instanceof ProfileMigrationError ? error.message : "Cannot prepare Antigravity profile storage"),
  )
  if (migrationError) return { signedIn: false, message: migrationError, migrationError }
  return new Promise((resolve) => {
    const child = execFile(
      command[0],
      ["login", "--status"],
      {
        env: env ?? process.env,
        timeout: AUTH_STATUS_TIMEOUT_MS,
        signal,
        windowsHide: true,
      },
      (error, stdout, stderr) => {
        const text = (stdout || stderr || "").trim()
        if (!error) {
          resolve({ signedIn: true, ...(text ? { output: text } : {}) })
          return
        }
        const message = (stderr || stdout || error.message).trim()
        resolve({ signedIn: false, ...(message ? { message } : {}) })
      },
    )
    child.stdin?.end()
  })
}

export function authorizeAntigravityLogin(options?: {
  readonly command?: readonly [string, ...string[]]
  readonly rootDir?: string
  readonly startTimeoutMs?: number
  readonly completeTimeoutMs?: number
}) {
  return Effect.gen(function* () {
    const command = options?.command ?? antigravityCommand
    const rootDir = options?.rootDir ?? profilesRoot()
    const startTimeoutMs = options?.startTimeoutMs ?? LOGIN_START_TIMEOUT_MS
    const completeTimeoutMs = options?.completeTimeoutMs ?? LOGIN_COMPLETE_TIMEOUT_MS
    const profileDir = path.join(rootDir, `profile_${crypto.randomUUID()}`)
    yield* Effect.tryPromise({
      try: () => fs.mkdir(profileDir, { recursive: true, mode: 0o700 }),
      catch: (error) => new Error(`Failed to create Antigravity profile directory: ${String(error)}`),
    })

    const env = profileEnv(profileDir)
    const child = spawn(command[0], ["login", "--no-browser"], {
      env: env ?? process.env,
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
    })

    let exited = false
    let exitCode: number | null = null
    let exitError: Error | undefined
    let committed = false
    const startup = { stdout: "", stderr: "" }
    const detailOutput = () => (startup.stdout + "\n" + startup.stderr).trim()
    let completionOutput = ""
    let capturingCompletion = false
    let notifyUpdate: (() => void) | undefined

    const wake = () => {
      const fn = notifyUpdate
      notifyUpdate = undefined
      fn?.()
    }

    const onChunk = (stream: keyof typeof startup) => (chunk: Buffer | string) => {
      const text = typeof chunk === "string" ? chunk : chunk.toString("utf8")
      if (capturingCompletion) completionOutput = appendBounded(completionOutput, text)
      if (!capturingCompletion) startup[stream] = appendBounded(startup[stream], text)
      wake()
    }

    child.stdout?.on("data", onChunk("stdout"))
    child.stderr?.on("data", onChunk("stderr"))
    child.on("error", (error) => {
      exitError = error
      exited = true
      wake()
    })
    child.on("close", (code) => {
      exitCode = code
      exited = true
      wake()
    })

    yield* Effect.addFinalizer(() =>
      Effect.promise(async () => {
        if (!exited) child.kill()
        if (!committed) await fs.rm(profileDir, { recursive: true, force: true }).catch(() => {})
      }),
    )

    const url = yield* Effect.tryPromise({
      try: (signal) =>
        new Promise<string>((resolve, reject) => {
          const check = () => {
            const found = extractLoginUrl(startup.stdout) ?? extractLoginUrl(startup.stderr)
            if (found) {
              cleanup()
              resolve(found)
              return true
            }
            if (!exited) return false
            cleanup()
            const detail = detailOutput() || exitError?.message || `exit code ${exitCode ?? "unknown"}`
            reject(new Error(`Antigravity login failed to start: ${detail}`))
            return true
          }
          const onAbort = () => {
            cleanup()
            reject(new Error("Antigravity login cancelled."))
          }
          const timer = setTimeout(() => {
            cleanup()
            const detail = detailOutput()
            reject(
              new Error(
                detail
                  ? `Timed out waiting for Antigravity sign-in URL: ${detail}`
                  : "Timed out waiting for Antigravity sign-in URL.",
              ),
            )
          }, startTimeoutMs)
          const cleanup = () => {
            clearTimeout(timer)
            signal.removeEventListener("abort", onAbort)
            notifyUpdate = undefined
          }
          const loop = () => {
            if (check()) return
            notifyUpdate = loop
          }
          signal.addEventListener("abort", onAbort, { once: true })
          loop()
        }),
      catch: (error) => (error instanceof Error ? error : new Error(String(error))),
    })

    return {
      mode: "code" as const,
      url,
      instructions:
        "Sign in to Google Antigravity in your browser, then paste the authorization code (or full callback URL) below.",
      callback: (code: string) =>
        Effect.tryPromise({
          try: async (signal) => {
            const trimmed = code.trim()
            if (!trimmed) throw new Error("Authorization code is required.")
            if (exited) {
              const detail = detailOutput() || exitError?.message
              throw new Error(detail ? `Antigravity login ended early: ${detail}` : "Antigravity login ended early.")
            }
            capturingCompletion = true
            await new Promise<void>((resolve, reject) => {
              const finish = () => {
                if (!exited) return false
                cleanup()
                if (exitError) {
                  reject(exitError)
                  return true
                }
                if (exitCode !== 0) {
                  const detail = completionOutput.trim() || detailOutput()
                  reject(new Error(detail || `Antigravity login exited with code ${exitCode ?? "unknown"}.`))
                  return true
                }
                resolve()
                return true
              }
              const onAbort = () => {
                cleanup()
                if (!exited) child.kill()
                reject(new Error("Antigravity login cancelled."))
              }
              const timer = setTimeout(() => {
                cleanup()
                if (!exited) child.kill()
                reject(new Error("Timed out waiting for Antigravity login to complete."))
              }, completeTimeoutMs)
              const cleanup = () => {
                clearTimeout(timer)
                signal.removeEventListener("abort", onAbort)
                notifyUpdate = undefined
              }
              const loop = () => {
                if (finish()) return
                notifyUpdate = loop
              }
              signal.addEventListener("abort", onAbort, { once: true })
              child.stdin?.write(`${trimmed}\n`)
              child.stdin?.end()
              loop()
            })

            const status = await checkAuthStatus(command, env, signal)
            if (!status.signedIn) {
              throw new Error(status.message || "Antigravity login did not produce a signed-in profile.")
            }
            const email = extractEmail(completionOutput) ?? (status.output ? extractEmail(status.output) : undefined)
            committed = true
            return Credential.OAuth.make({
              type: "oauth",
              methodID: LOGIN_METHOD_ID,
              access: "",
              refresh: "",
              expires: 0,
              metadata: {
                home: profileDir,
                managed: true,
                ...(email ? { email } : {}),
              },
            })
          },
          catch: (error) => (error instanceof Error ? error : new Error(String(error))),
        }),
    }
  })
}

export function revokeAntigravityLogin(value: Credential.OAuth, rootDir = profilesRoot()) {
  if (value.metadata?.managed !== true) return Effect.void
  const home = managedProfileHome(value.metadata.home, rootDir)
  if (!home) return Effect.void
  return Effect.promise(() => fs.rm(home, { recursive: true, force: true }).catch(() => {}))
}
