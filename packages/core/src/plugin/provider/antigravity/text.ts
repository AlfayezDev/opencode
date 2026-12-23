import fs from "node:fs/promises"
import os from "node:os"
import path from "node:path"
import type { AcpBackend } from "../../../session/acp/backend.js"
import { ProfileError } from "../../../session/acp/generate.js"
import { ensureForcedFileStorageMarker, markPreparedTextProfileEnv, ProfileMigrationError } from "./profile.js"

export const withTextProfile: NonNullable<AcpBackend.Descriptor["withTextProfile"]> = async (
  command,
  account,
  onCleanupFailure,
  run,
) => {
  if (account?.unavailable) throw new ProfileError("Selected Antigravity account is unavailable")
  const root = await fs
    .realpath(os.tmpdir())
    .then((base) => fs.mkdtemp(path.join(base, "opencode-acp-text-")))
    .catch(() => {
      throw new ProfileError("Cannot create ACP text directory")
    })
  let settings: string | undefined
  let link: string | undefined
  try {
    const profile = await prepare(root, account?.env).catch((error) => {
      if (error instanceof ProfileError) throw error
      if (error instanceof ProfileMigrationError) throw new ProfileError(error.message)
      throw new ProfileError("Cannot prepare ACP text profile")
    })
    const launch = async () => {
      // Link only the application directory. File links break sibling locks and
      // rename-based credential updates. Never create anything through this link.
      settings = await fs.mkdtemp(path.join(profile.directory, "opencode-strict-"))
      await fs.writeFile(
        path.join(settings, "settings.json"),
        JSON.stringify({ agentMode: "", toolPermission: "strict", enableTerminalSandbox: true }),
        { mode: 0o600, flag: "wx" },
      )
      await fs.symlink(profile.directory, profile.app, process.platform === "win32" ? "junction" : "dir")
      link = profile.app
      return [
        command[0],
        ...command.slice(1),
        "--sandbox",
        "--include-default-customizations=false",
        "--dangerously-skip-permissions=false",
        "--disable-telemetry",
        `--gemini-dir=${profile.gemini}`,
        `--cli_dir_name=${path.basename(settings)}`,
        `--log-file=${path.join(root, "agy.log")}`,
      ] as const
    }
    const args = await launch().catch(() => {
      throw new ProfileError("Cannot isolate Antigravity account settings")
    })
    return await run({ command: args, cwd: profile.cwd, env: profile.env })
  } finally {
    if (settings) {
      const name = path.basename(settings)
      await removeSettings(settings).catch(() => onCleanupFailure(name))
    }
    // Never recursively remove a directory containing the live account link.
    // Leave the private tree and warn if unlinking fails.
    const detached =
      !link ||
      (await fs.unlink(link).then(
        () => true,
        (error: NodeJS.ErrnoException) => error.code === "ENOENT",
      ))
    if (!detached) onCleanupFailure(path.basename(root))
    if (detached)
      await fs
        .rm(root, { recursive: true, force: true, maxRetries: 3 })
        .catch(() => onCleanupFailure(path.basename(root)))
  }
}

async function removeSettings(directory: string) {
  // Only the files we expect agy to create and their empty parents. Never recurse into the account.
  if (!(await fs.lstat(directory)).isDirectory()) throw new Error("Unexpected CLI settings directory")
  await fs.rm(path.join(directory, "settings.json"), { force: true })
  const cache = path.join(directory, "cache")
  const cacheStat = await fs.lstat(cache).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return undefined
    throw error
  })
  if (cacheStat) {
    if (!cacheStat.isDirectory()) throw new Error("Unexpected CLI cache entry")
    const onboarding = path.join(cache, "onboarding.json")
    const onboardingStat = await fs.lstat(onboarding).catch((error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT") return undefined
      throw error
    })
    if (onboardingStat) {
      if (!onboardingStat.isFile()) throw new Error("Unexpected CLI cache file")
      await fs.unlink(onboarding)
    }
    await fs.rmdir(cache)
  }
  await fs.rmdir(directory)
}

async function prepare(root: string, selected?: NodeJS.ProcessEnv) {
  const source = selected ?? process.env
  const windows = process.platform === "win32"
  const get = (key: string) => {
    if (!windows || source[key] !== undefined) return source[key]
    const match = Object.keys(source).find((name) => name.toUpperCase() === key.toUpperCase())
    return match ? source[match] : undefined
  }
  const cwd = path.join(root, "work")
  const home = path.join(root, "home")
  const runtime = path.join(root, "runtime")
  const gemini = path.join(home, ".gemini")
  const config = path.join(gemini, "config")
  const app = path.join(gemini, "antigravity-cli")
  await fs.mkdir(cwd)
  await fs.mkdir(runtime, { mode: 0o700 })
  await fs.mkdir(config, { recursive: true })
  await fs.writeFile(path.join(config, ".migrated"), "")
  await fs.writeFile(path.join(config, "config.json"), "{}")

  const profileHome = windows ? get("USERPROFILE") || get("HOME") : get("HOME")
  if (selected && (!profileHome || !path.isAbsolute(profileHome)))
    throw new ProfileError("Invalid Antigravity account home")
  const original = path.resolve(profileHome || os.homedir(), ".gemini")
  const directory = path.join(original, "antigravity-cli")
  const flag = get("AGY_CLI_FORCE_FILE_TOKEN_STORAGE")?.trim().toLowerCase()
  const forced = flag === "true" || flag === "1"
  // A redirected application root could expose a different account or HOME.
  // Only the default keyring path may start without an existing file profile.
  for (const dir of [original, directory]) {
    if (!selected && !forced)
      await fs.mkdir(dir, { mode: 0o700 }).catch((error: NodeJS.ErrnoException) => {
        if (error.code !== "EEXIST") throw error
      })
    const stat = await fs.lstat(dir).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== "ENOENT") throw error
    })
    if (!stat?.isDirectory()) throw new ProfileError("Selected Antigravity application directory is unavailable")
  }

  // agy 1.5.30 uses distinct markers for normal and forced file storage.
  // Mirror only the normal marker into the disposable Gemini root.
  if (selected && forced) await ensureForcedFileStorageMarker(profileHome)
  const normal = "antigravity-unified-session"
  const fileMarker = await exists(path.join(directory, "antigravity-oauth-token-unified-session"))
  const unified = forced ? fileMarker : await exists(path.join(original, normal))
  const fileOnly = forced || (!!selected && fileMarker === unified)
  if (!fileOnly && unified) await fs.writeFile(path.join(gemini, normal), "")
  const name = unified ? "antigravity-oauth-token-unified" : "antigravity-oauth-token"
  if (!(await exists(path.join(directory, name))) && (selected || forced))
    throw new ProfileError("Selected Antigravity file login is unavailable")
  if (selected && !fileOnly && process.platform !== "linux")
    throw new ProfileError("Cannot safely select Antigravity login with conflicting storage markers")

  const env: NodeJS.ProcessEnv = {
    AGY_CLI_DISABLE_AUTO_UPDATE: "true",
    HOME: home,
    USERPROFILE: home,
    TMPDIR: runtime,
    TMP: runtime,
    TEMP: runtime,
    XDG_RUNTIME_DIR: runtime,
    XDG_CONFIG_HOME: path.join(home, ".config"),
    XDG_CACHE_HOME: path.join(home, ".cache"),
    XDG_DATA_HOME: path.join(home, ".local", "share"),
    APPDATA: path.join(home, "AppData", "Roaming"),
    LOCALAPPDATA: path.join(home, "AppData", "Local"),
  }
  if (fileOnly) env.AGY_CLI_FORCE_FILE_TOKEN_STORAGE = "true"
  // On Linux only, conflicting selectors require normal storage with no
  // access to the default Secret Service. An explicit non-socket prevents
  // D-Bus discovery; agy falls back to the selected account's normal file.
  if (!fileOnly && process.platform === "linux") {
    if (selected) env.DBUS_SESSION_BUS_ADDRESS = "unix:path=/dev/null"
    else if (source.DBUS_SESSION_BUS_ADDRESS) env.DBUS_SESSION_BUS_ADDRESS = source.DBUS_SESSION_BUS_ADDRESS
  }
  for (const key of [
    "PATH",
    "SystemRoot",
    "WINDIR",
    "PATHEXT",
    "LANG",
    "LC_ALL",
    "HTTPS_PROXY",
    "HTTP_PROXY",
    "NO_PROXY",
    "https_proxy",
    "http_proxy",
    "no_proxy",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
  ]) {
    const value = get(key)
    if (value !== undefined) env[windows ? key.toUpperCase() : key] = value
  }
  return { cwd, env: markPreparedTextProfileEnv(env), gemini, app, directory }
}

async function exists(file: string) {
  return fs.lstat(file).then(
    (stat) => {
      if (!stat.isFile()) throw new Error("Expected a regular file")
      return true
    },
    (error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT") return false
      throw error
    },
  )
}
