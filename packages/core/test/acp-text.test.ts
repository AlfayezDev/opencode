import { expect, test } from "bun:test"
import { Context, Effect, Exit, Layer, Logger, Scope } from "effect"
import type { ChildProcess } from "effect/process"
import { AI } from "@opencode/ai/effect"
import { TestLLM } from "@opencode/ai/testing"
import { Agent } from "@opencode/core/agent"
import { Bus } from "@opencode/core/bus"
import { Credential } from "@opencode/core/credential"
import { Database } from "@opencode/core/database/database"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNodePlatform } from "@opencode/core/effect/app-node-platform"
import { Environment } from "@opencode/core/environment/index"
import { Watcher } from "@opencode/core/filesystem/watcher"
import { Flag } from "@opencode/core/flag"
import { KV } from "@opencode/core/kv"
import { LocationServiceMap } from "@opencode/core/location-service-map"
import { Model } from "@opencode/core/model"
import { Permission } from "@opencode/core/permission"
import { PersistentPty } from "@opencode/core/persistent-pty"
import { Plugin } from "@opencode/core/plugin"
import { PluginHooks } from "@opencode/core/plugin/hooks"
import { Provider } from "@opencode/core/provider"
import { AbsolutePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import { AcpBackend } from "@opencode/core/session/acp/backend"
import { unmappedTools } from "@opencode/core/session/acp/tool"
import { SessionExecution } from "@opencode/core/session/execution"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionRestart } from "@opencode/core/session/execution/restart"
import { Shell } from "@opencode/core/shell"
import { Global } from "@opencode/util/global"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { withEnv } from "./fixture/env.js"
import { recordingEnvironmentLayer } from "./fixture/environment.js"
import { tempGlobalLayer } from "./fixture/global.js"
import { offlineModels } from "./fixture/models.js"
import { fakeDaemon } from "./fixture/persistent-pty-daemon.js"
import { it, testEffect } from "./lib/effect.js"
import { permissionLayer } from "./lib/permission.js"
import { execFile } from "node:child_process"
import { promisify } from "node:util"
import fs from "node:fs/promises"
import path from "node:path"
import { antigravityBackend } from "../src/plugin/provider/antigravity/backend.js"
import { ensureForcedFileStorageMarkerForEnv, profileEnv } from "../src/plugin/provider/antigravity/profile.js"
import { generateText, ProfileError, QuotaError } from "../src/session/acp/generate.js"
import { withTextProfile } from "../src/plugin/provider/antigravity/text.js"
import { tmpdir, tmpdirScoped } from "./fixture/tmpdir.js"

function unexpectedCleanupFailure() {
  throw new Error("Unexpected cleanup failure")
}

test("only the chosen application directory is linked and failure cleanup preserves the account", async () => {
  await using account = await tmpdir()
  const source = path.join(account.path, ".gemini")
  const app = path.join(source, "antigravity-cli")
  await fs.mkdir(app, { recursive: true })
  await fs.mkdir(path.join(source, "config"))
  await fs.writeFile(path.join(source, "config", "config.json"), "user settings")
  await fs.writeFile(path.join(app, "settings.json"), "user permissions")
  for (const unified of [false, true]) {
    if (unified) {
      await fs.writeFile(path.join(source, "antigravity-unified-session"), "marker")
      await fs.writeFile(path.join(app, "antigravity-oauth-token-unified-session"), "forced marker")
    }
    const name = unified ? "antigravity-oauth-token-unified" : "antigravity-oauth-token"
    const marker = path.join(app, name)
    await fs.writeFile(marker, "synthetic")
    const env = {
      ...(process.platform === "win32"
        ? { HOME: path.join(account.path, "other"), UserProfile: account.path, Path: "/test" }
        : { HOME: account.path, PATH: "/test" }),
      DBUS_SESSION_BUS_ADDRESS: "unix:path=/fake",
      NODE_OPTIONS: "unsafe",
      AGY_SECRET: "secret",
    }
    const before = await fs.readdir(app)
    let root = ""
    await expect(
      withTextProfile(["mock-agy", "acp"], { key: "second", env }, unexpectedCleanupFailure, async (profile) => {
        root = path.dirname(profile.cwd)
        const gemini = path.join(root, "home", ".gemini")
        const target = path.join(gemini, "antigravity-cli")
        expect(profile.command[0]).toBe("mock-agy")
        expect(profile.env?.HOME).toBe(path.dirname(gemini))
        expect(profile.env?.NODE_OPTIONS).toBeUndefined()
        expect(profile.env?.AGY_SECRET).toBeUndefined()
        expect(profile.env?.PATH).toBe("/test")
        expect(profile.env?.AGY_CLI_FORCE_FILE_TOKEN_STORAGE).toBe("true")
        expect(profile.env?.DBUS_SESSION_BUS_ADDRESS).toBeUndefined()
        const cli = profile.command.find((arg) => arg.startsWith("--cli_dir_name="))?.split("=")[1] ?? ""
        expect(cli).toMatch(/^opencode-strict-[a-zA-Z0-9]+$/)
        expect(await Bun.file(path.join(target, cli, "settings.json")).json()).toMatchObject({
          agentMode: "",
          toolPermission: "strict",
        })
        expect(await fs.realpath(target)).toBe(await fs.realpath(app))
        expect(await fs.realpath(gemini)).not.toBe(await fs.realpath(source))
        expect((await fs.stat(path.join(target, name))).ino).toBe((await fs.stat(marker)).ino)
        expect((await fs.lstat(path.join(target, name))).isFile()).toBe(true)
        expect(await fs.readFile(path.join(gemini, "config", "config.json"), "utf8")).toBe("{}")
        expect(await fs.stat(path.join(gemini, "config", ".migrated"))).toBeDefined()
        expect(await Bun.file(path.join(target, "antigravity-oauth-token-unified-session")).exists()).toBe(unified)
        throw new Error("peer failed")
      }),
    ).rejects.toThrow("peer failed")
    expect(root).not.toBe("")
    await expect(fs.stat(root)).rejects.toMatchObject({ code: "ENOENT" })
    expect(await fs.readdir(app)).toEqual(before)
    expect(await fs.readFile(marker, "utf8")).toBe("synthetic")
    expect(await fs.readFile(path.join(app, "settings.json"), "utf8")).toBe("user permissions")
  }
})

test("an unavailable account or missing explicit file login cannot fall back to the OS keyring", async () => {
  await using home = await tmpdir()
  const env = { HOME: home.path, USERPROFILE: home.path, DBUS_SESSION_BUS_ADDRESS: "unix:path=/fake" }
  for (const account of [
    { key: "missing", env },
    { key: "unresolved", unavailable: true },
  ]) {
    await expect(
      withTextProfile(["mock-agy"], account, unexpectedCleanupFailure, async () => "wrong account"),
    ).rejects.toThrow("unavailable")
  }
})

it.live("only the default Linux account can use the session bus", () =>
  Effect.gen(function* () {
    const home = (yield* tmpdirScoped()).path
    const bus = "unix:path=" + path.join(home, "fake-bus")
    yield* withEnv(
      { HOME: home, USERPROFILE: home, DBUS_SESSION_BUS_ADDRESS: bus, AGY_CLI_FORCE_FILE_TOKEN_STORAGE: undefined },
      () =>
        Effect.promise(() =>
          withTextProfile(["mock-agy"], { key: "default" }, unexpectedCleanupFailure, async (profile) => {
            expect(profile.env?.DBUS_SESSION_BUS_ADDRESS).toBe(process.platform === "linux" ? bus : undefined)
            expect(profile.env?.AGY_CLI_FORCE_FILE_TOKEN_STORAGE).toBeUndefined()
            return "ok"
          }),
        ),
    )
  }),
)

test("explicit profiles select the same source marker as agy login, even when both logins exist", async () => {
  await using account = await tmpdir()
  const app = path.join(account.path, ".gemini", "antigravity-cli")
  await fs.mkdir(app, { recursive: true })
  const plain = "antigravity-oauth-token"
  const unified = plain + "-unified"
  await fs.writeFile(path.join(app, plain), "plain")
  await fs.writeFile(path.join(app, unified), "unified")
  await fs.writeFile(path.join(app, unified + "-session"), "")
  for (const [value, name] of [
    ["1", unified],
    [" TrUe ", unified],
    ["yes", plain],
    ["false", plain],
  ]) {
    const env = { HOME: account.path, USERPROFILE: account.path, AGY_CLI_FORCE_FILE_TOKEN_STORAGE: value }
    const launch = withTextProfile(
      ["mock-agy"],
      { key: "selected", env },
      unexpectedCleanupFailure,
      async (profile) => {
        const gemini = path.join(path.dirname(profile.cwd), "home", ".gemini")
        const target = path.join(gemini, "antigravity-cli")
        const forced = profile.env?.AGY_CLI_FORCE_FILE_TOKEN_STORAGE === "true"
        const marker = forced
          ? path.join(target, unified + "-session")
          : path.join(gemini, "antigravity-unified-session")
        expect(await Bun.file(marker).exists()).toBe(name === unified)
        expect(await fs.realpath(path.join(target, name))).toBe(await fs.realpath(path.join(app, name)))
        if (!forced) expect(profile.env?.DBUS_SESSION_BUS_ADDRESS).toBe("unix:path=/dev/null")
        return "ok"
      },
    )
    if (name === plain && process.platform !== "linux")
      await expect(launch).rejects.toThrow("conflicting storage markers")
    else expect(await launch).toBe("ok")
    expect(await Bun.file(path.join(app, unified + "-session")).exists()).toBe(true)
  }
  await fs.unlink(path.join(app, unified))
  const env = { HOME: account.path, USERPROFILE: account.path, AGY_CLI_FORCE_FILE_TOKEN_STORAGE: "1" }
  await expect(
    withTextProfile(["mock-agy"], { key: "selected", env }, unexpectedCleanupFailure, async () => "unexpected"),
  ).rejects.toThrow("unavailable")
})

it.effect(
  "cleanup warnings preserve generated text and the original quota error without leaking peer diagnostics",
  () =>
    Effect.gen(function* () {
      const messages: unknown[] = []
      const logger = Logger.make((event) => {
        messages.push(event.message)
      })
      const run = (text: string) =>
        generateText({
          backend: {
            ...antigravityBackend,
            withTextProfile: async (command, _, warn, request) => {
              try {
                return await request({ command, cwd: "/mock" })
              } finally {
                warn("opencode-acp-text-test")
              }
            },
            connect: async (_command, _cwd, handlers) => ({
              sessionId: "text",
              image: false,
              mcpServers: [],
              closed: Promise.resolve(),
              cancel: async () => {},
              close: async () => {
                throw new Error("private path and peer message")
              },
              prompt: async (_blocks, written) => {
                written?.()
                await handlers.sessionUpdate({
                  sessionId: "text",
                  update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text } },
                })
                return { stopReason: "end_turn" }
              },
            }),
          },
          cwd: "/mock",
          prompt: "private prompt",
        }).pipe(Effect.provide(Logger.layer([logger], { mergeWithExisting: false })))
      expect(yield* run("already generated")).toBe("already generated")
      const quotaError = yield* Effect.flip(
        run(
          "\n⚠ 5-hour third-party usage limit reached. Switch to Gemini models or wait for your limit to reset. Resets in 4h44m22s.\n",
        ),
      )
      expect(quotaError).toBeInstanceOf(QuotaError)
      expect(quotaError).toMatchObject({
        message:
          "⚠ 5-hour third-party usage limit reached. Switch to Gemini models or wait for your limit to reset. Resets in 4h44m22s.",
        retryAfterMs: 17_062_000,
      })
      const logs = JSON.stringify(messages)
      expect(logs.match(/could not close peer/g)).toHaveLength(2)
      expect(logs.match(/opencode-acp-text-test/g)).toHaveLength(2)
      expect(logs).not.toContain("private")
    }),
)

test("a second process contends on the same sibling lock and its atomic replacement survives both cleanups", async () => {
  await using home = await tmpdir()
  const app = path.join(home.path, ".gemini", "antigravity-cli")
  await fs.mkdir(app, { recursive: true })
  const name = "antigravity-oauth-token"
  const file = path.join(app, name)
  await fs.writeFile(file, "synthetic-old")
  const account = { key: "selected", env: { HOME: home.path, USERPROFILE: home.path } }
  // The fixture models sibling locking and atomic rename; it doesn't implement OAuth.
  const refresh = `
    const fs = require("node:fs")
    const file = require("node:path").join(process.env.HOME, ".gemini", "antigravity-cli", "antigravity-oauth-token")
    try {
      fs.closeSync(fs.openSync(file + ".lock", "wx"))
    } catch (error) {
      if (error.code !== "EEXIST") throw error
      console.log("busy")
      process.exit(0)
    }
    try {
      fs.writeFileSync(file + ".new","synthetic-refreshed")
      fs.renameSync(file + ".new",file)
      console.log("refreshed")
    } finally {
      fs.unlinkSync(file + ".lock")
    }
  `
  const result = await withTextProfile(["mock"], account, unexpectedCleanupFailure, async (first) => {
    const linked = path.join(path.dirname(first.cwd), "home", ".gemini", "antigravity-cli", name)
    return withTextProfile(["mock"], account, unexpectedCleanupFailure, async (second) => {
      expect(first.cwd).not.toBe(second.cwd)
      expect((await fs.readdir(app)).filter((entry) => entry.startsWith("opencode-strict-"))).toHaveLength(2)
      const child = () =>
        promisify(execFile)(process.execPath, ["-e", refresh], {
          env: second.env,
          cwd: second.cwd,
          timeout: 5000,
          killSignal: "SIGKILL",
          maxBuffer: 4096,
        })
      await fs.writeFile(file + ".lock", "held", { flag: "wx" })
      expect((await child()).stdout.trim()).toBe("busy")
      expect(await fs.readFile(file, "utf8")).toBe("synthetic-old")
      await fs.unlink(file + ".lock")
      expect((await child()).stdout.trim()).toBe("refreshed")
      expect(await fs.readFile(linked, "utf8")).toBe("synthetic-refreshed")
      return "ok"
    })
  })
  expect(result).toBe("ok")
  expect(await fs.readFile(file, "utf8")).toBe("synthetic-refreshed")
  expect(await fs.readdir(app)).toEqual([name])
})

test("redirected account roots are rejected without touching the destination", async () => {
  await using home = await tmpdir()
  await using other = await tmpdir()
  await fs.mkdir(path.join(home.path, ".gemini"))
  await fs.symlink(
    other.path,
    path.join(home.path, ".gemini", "antigravity-cli"),
    process.platform === "win32" ? "junction" : "dir",
  )
  await fs.writeFile(path.join(other.path, "antigravity-oauth-token"), "other account")
  const account = { key: "selected", env: { HOME: home.path, USERPROFILE: home.path } }
  await expect(withTextProfile(["mock"], account, unexpectedCleanupFailure, async () => "unsafe")).rejects.toThrow(
    "unavailable",
  )
  expect(await fs.readdir(other.path)).toEqual(["antigravity-oauth-token"])
})

test("cleanup never descends into unexpected files inside a private settings directory", async () => {
  await using home = await tmpdir()
  const app = path.join(home.path, ".gemini", "antigravity-cli")
  await fs.mkdir(app, { recursive: true })
  await fs.writeFile(path.join(app, "antigravity-oauth-token"), "synthetic")
  const warnings: string[] = []
  const account = { key: "selected", env: { HOME: home.path, USERPROFILE: home.path } }
  const result = await withTextProfile(
    ["mock"],
    account,
    (name) => warnings.push(name),
    async (profile) => {
      const cli = profile.command.find((arg) => arg.startsWith("--cli_dir_name="))?.split("=")[1] ?? ""
      expect(cli).toStartWith("opencode-strict-")
      await fs.writeFile(path.join(app, cli, "unexpected"), "preserve")
      return "already generated"
    },
  )
  expect(result).toBe("already generated")
  expect(warnings).toHaveLength(1)
  expect(warnings[0]).toStartWith("opencode-strict-")
  expect(await fs.readdir(path.join(app, warnings[0]))).toEqual(["unexpected"])
  expect(await fs.readFile(path.join(app, "antigravity-oauth-token"), "utf8")).toBe("synthetic")
})

test("cleanup removes expected agy cache/onboarding.json without descending into unexpected cache files", async () => {
  await using home = await tmpdir()
  const app = path.join(home.path, ".gemini", "antigravity-cli")
  await fs.mkdir(app, { recursive: true })
  await fs.writeFile(path.join(app, "antigravity-oauth-token"), "synthetic")
  const account = { key: "selected", env: { HOME: home.path, USERPROFILE: home.path } }

  await withTextProfile(["mock"], account, unexpectedCleanupFailure, async (profile) => {
    const cli = profile.command.find((arg) => arg.startsWith("--cli_dir_name="))?.split("=")[1] ?? ""
    const cache = path.join(app, cli, "cache")
    await fs.mkdir(cache)
    await fs.writeFile(path.join(cache, "onboarding.json"), "{}")
    return "ok"
  })
  expect(await fs.readdir(app)).toEqual(["antigravity-oauth-token"])

  const warnings: string[] = []
  await withTextProfile(
    ["mock"],
    account,
    (name) => warnings.push(name),
    async (profile) => {
      const cli = profile.command.find((arg) => arg.startsWith("--cli_dir_name="))?.split("=")[1] ?? ""
      const cache = path.join(app, cli, "cache")
      await fs.mkdir(cache)
      await fs.writeFile(path.join(cache, "onboarding.json"), "{}")
      await fs.writeFile(path.join(cache, "unexpected"), "preserve")
      return "ok"
    },
  )
  expect(warnings).toHaveLength(1)
  expect(await fs.readdir(path.join(app, warnings[0], "cache"))).toEqual(["unexpected"])

  await using outside = await tmpdir()
  await fs.writeFile(path.join(outside.path, "onboarding.json"), "keep-me")
  const linkWarnings: string[] = []
  await withTextProfile(
    ["mock"],
    account,
    (name) => linkWarnings.push(name),
    async (profile) => {
      const cli = profile.command.find((arg) => arg.startsWith("--cli_dir_name="))?.split("=")[1] ?? ""
      await fs.symlink(outside.path, path.join(app, cli, "cache"), process.platform === "win32" ? "junction" : "dir")
      return "ok"
    },
  )
  expect(linkWarnings).toHaveLength(1)
  expect(await fs.readFile(path.join(outside.path, "onboarding.json"), "utf8")).toBe("keep-me")
})

test.skipIf(process.platform === "win32")(
  "legacy unified profiles migrate and pass macOS text-profile marker checks when launched via profileEnv",
  async () => {
    await using account = await tmpdir()
    const source = path.join(account.path, ".gemini")
    const app = path.join(source, "antigravity-cli")
    await fs.mkdir(app, { recursive: true })
    await fs.writeFile(path.join(source, "antigravity-unified-session"), "")
    await fs.writeFile(path.join(app, "antigravity-oauth-token-unified"), "synthetic")

    const original = Object.getOwnPropertyDescriptor(process, "platform")
    Object.defineProperty(process, "platform", { value: "darwin", configurable: true })
    try {
      // Unforced isolated env still fails closed on macOS when markers conflict.
      await expect(
        withTextProfile(
          ["mock-agy"],
          { key: "legacy-unforced", env: { HOME: account.path } },
          unexpectedCleanupFailure,
          async () => "unexpected",
        ),
      ).rejects.toThrow("conflicting storage markers")

      // profileEnv forces file storage and migrates the legacy unified marker before checking.
      const env = profileEnv(account.path, { PATH: "/test" })
      const result = await withTextProfile(
        ["mock-agy", "acp"],
        { key: "legacy-migrated", env },
        unexpectedCleanupFailure,
        async (profile) => {
          expect(profile.env?.AGY_CLI_FORCE_FILE_TOKEN_STORAGE).toBe("true")
          expect(profile.env?.DBUS_SESSION_BUS_ADDRESS).toBeUndefined()
          return "ok"
        },
      )
      expect(result).toBe("ok")
      expect(await Bun.file(path.join(app, "antigravity-oauth-token-unified-session")).exists()).toBe(true)
      expect(await fs.readFile(path.join(app, "antigravity-oauth-token-unified"), "utf8")).toBe("synthetic")
    } finally {
      if (original) Object.defineProperty(process, "platform", original)
    }
  },
)

test("dual-token migration failure in text profile throws ProfileError (503) and never launches agy", async () => {
  await using account = await tmpdir()
  const source = path.join(account.path, ".gemini")
  const app = path.join(source, "antigravity-cli")
  await fs.mkdir(path.join(app, "antigravity-oauth-token-unified-session"), { recursive: true })
  await fs.writeFile(path.join(source, "antigravity-unified-session"), "")
  await fs.writeFile(path.join(app, "antigravity-oauth-token-unified"), "unified")
  await fs.writeFile(path.join(app, "antigravity-oauth-token"), "plain")

  let launched = false
  const env = profileEnv(account.path, { PATH: "/test" })
  const error = await withTextProfile(
    ["mock-agy", "acp"],
    { key: "dual-invalid", env },
    unexpectedCleanupFailure,
    async () => {
      launched = true
      return "wrong-account"
    },
  ).catch((cause: unknown) => cause)
  expect(launched).toBe(false)
  expect(error).toBeInstanceOf(ProfileError)
  expect(error).toMatchObject({ message: "Antigravity profile storage file is not a regular file" })

  // Legacy unified marker + missing unified token + leftover plain token must fail closed with ProfileError
  // instead of selecting the plain token, while a normal plain-token profile without the legacy marker still works.
  await using ambiguous = await tmpdir()
  const ambSource = path.join(ambiguous.path, ".gemini")
  const ambApp = path.join(ambSource, "antigravity-cli")
  await fs.mkdir(ambApp, { recursive: true })
  await fs.writeFile(path.join(ambSource, "antigravity-unified-session"), "")
  await fs.writeFile(path.join(ambApp, "antigravity-oauth-token"), "stale-plain")
  let ambLaunched = false
  const ambError = await withTextProfile(
    ["mock-agy", "acp"],
    { key: "ambiguous-plain", env: profileEnv(ambiguous.path, { PATH: "/test" }) },
    unexpectedCleanupFailure,
    async () => {
      ambLaunched = true
      return "wrong-account"
    },
  ).catch((cause: unknown) => cause)
  expect(ambLaunched).toBe(false)
  expect(ambError).toBeInstanceOf(ProfileError)
  expect(ambError).toMatchObject({
    message: "Cannot safely select Antigravity login with conflicting storage markers",
  })

  await fs.unlink(path.join(ambSource, "antigravity-unified-session"))
  const plainResult = await withTextProfile(
    ["mock-agy", "acp"],
    { key: "normal-plain", env: profileEnv(ambiguous.path, { PATH: "/test" }) },
    unexpectedCleanupFailure,
    async (profile) => {
      expect(profile.env?.AGY_CLI_FORCE_FILE_TOKEN_STORAGE).toBe("true")
      return "plain-ok"
    },
  )
  expect(plainResult).toBe("plain-ok")

  // Also verify read-only directory failure with dual tokens maps to ProfileError without launching.
  if (process.platform !== "win32" && process.getuid?.() !== 0) {
    await using readonly = await tmpdir()
    const roSource = path.join(readonly.path, ".gemini")
    const roApp = path.join(roSource, "antigravity-cli")
    await fs.mkdir(roApp, { recursive: true })
    await fs.writeFile(path.join(roSource, "antigravity-unified-session"), "")
    await fs.writeFile(path.join(roApp, "antigravity-oauth-token-unified"), "unified")
    await fs.writeFile(path.join(roApp, "antigravity-oauth-token"), "plain")
    await fs.chmod(roApp, 0o500)
    try {
      let roLaunched = false
      const roError = await withTextProfile(
        ["mock-agy", "acp"],
        { key: "dual-readonly", env: profileEnv(readonly.path, { PATH: "/test" }) },
        unexpectedCleanupFailure,
        async () => {
          roLaunched = true
          return "wrong-account"
        },
      ).catch((cause: unknown) => cause)
      expect(roLaunched).toBe(false)
      expect(roError).toBeInstanceOf(ProfileError)
      expect(roError).toMatchObject({ message: "Cannot create Antigravity forced file storage marker" })
    } finally {
      await fs.chmod(roApp, 0o700)
    }

    // Unreadable unified token file fails closed with a safe ProfileError and never writes the forced marker.
    await using unreadable = await tmpdir()
    const urSource = path.join(unreadable.path, ".gemini")
    const urApp = path.join(urSource, "antigravity-cli")
    const urToken = path.join(urApp, "antigravity-oauth-token-unified")
    await fs.mkdir(urApp, { recursive: true })
    await fs.writeFile(path.join(urSource, "antigravity-unified-session"), "")
    await fs.writeFile(urToken, "secret-token")
    await fs.chmod(urToken, 0o000)
    try {
      let urLaunched = false
      const urError = await withTextProfile(
        ["mock-agy", "acp"],
        { key: "unreadable-token", env: profileEnv(unreadable.path, { PATH: "/test" }) },
        unexpectedCleanupFailure,
        async () => {
          urLaunched = true
          return "wrong-account"
        },
      ).catch((cause: unknown) => cause)
      expect(urLaunched).toBe(false)
      expect(urError).toBeInstanceOf(ProfileError)
      expect(urError).toMatchObject({ message: "Antigravity unified token file is not readable" })
      expect(await Bun.file(path.join(urApp, "antigravity-oauth-token-unified-session")).exists()).toBe(false)
    } finally {
      await fs.chmod(urToken, 0o600)
    }
  }
})

test("profile home accessed through a real symlink alias migrates and cleans up cleanly", async () => {
  await using realHome = await tmpdir()
  await using aliasParent = await tmpdir()
  const source = path.join(realHome.path, ".gemini")
  const app = path.join(source, "antigravity-cli")
  await fs.mkdir(app, { recursive: true })
  await fs.writeFile(path.join(source, "antigravity-unified-session"), "")
  await fs.writeFile(path.join(app, "antigravity-oauth-token-unified"), "synthetic-unified")
  await fs.writeFile(path.join(app, "settings.json"), "user-settings")
  const alias = path.join(aliasParent.path, "profile-alias")
  await fs.symlink(realHome.path, alias, process.platform === "win32" ? "junction" : "dir")

  let root = ""
  const result = await withTextProfile(
    ["mock-agy", "acp"],
    { key: "symlink-alias", env: profileEnv(alias, { PATH: "/test" }) },
    unexpectedCleanupFailure,
    async (profile) => {
      root = path.dirname(profile.cwd)
      const linkedApp = path.join(root, "home", ".gemini", "antigravity-cli")
      expect(await fs.realpath(linkedApp)).toBe(await fs.realpath(app))
      expect(profile.env?.AGY_CLI_FORCE_FILE_TOKEN_STORAGE).toBe("true")
      const cli = profile.command.find((arg) => arg.startsWith("--cli_dir_name="))?.split("=")[1] ?? ""
      const cache = path.join(linkedApp, cli, "cache")
      await fs.mkdir(cache)
      await fs.writeFile(path.join(cache, "onboarding.json"), "{}")
      return "alias-ok"
    },
  )
  expect(result).toBe("alias-ok")
  expect(root).not.toBe("")
  await expect(fs.stat(root)).rejects.toMatchObject({ code: "ENOENT" })
  expect((await fs.readdir(app)).sort()).toEqual([
    "antigravity-oauth-token-unified",
    "antigravity-oauth-token-unified-session",
    "settings.json",
  ])
  expect(await fs.readFile(path.join(app, "antigravity-oauth-token-unified"), "utf8")).toBe("synthetic-unified")
  expect(await fs.readFile(path.join(app, "settings.json"), "utf8")).toBe("user-settings")
})

it.live(
  "withTextProfile hands off its symlinked text home to connectAntigravity without tripping symlink migration checks",
  () =>
    Effect.gen(function* () {
      const account = yield* tmpdirScoped()
      const source = path.join(account.path, ".gemini")
      const app = path.join(source, "antigravity-cli")
      yield* Effect.promise(() => fs.mkdir(app, { recursive: true }))
      yield* Effect.promise(() =>
        Promise.all([
          fs.writeFile(path.join(source, "antigravity-unified-session"), ""),
          fs.writeFile(path.join(app, "antigravity-oauth-token-unified"), "synthetic"),
        ]),
      )

      const env = profileEnv(account.path, { PATH: process.env.PATH })
      yield* Effect.promise(() =>
        withTextProfile(["mock-agy", "acp"], { key: "prepared", env }, unexpectedCleanupFailure, async (profile) => {
          expect(profile.env?.AGY_CLI_FORCE_FILE_TOKEN_STORAGE).toBe("true")
          await ensureForcedFileStorageMarkerForEnv(profile.env)
          await expect(ensureForcedFileStorageMarkerForEnv({ ...profile.env })).rejects.toThrow(
            "Antigravity profile directory is not a regular directory",
          )
          return "ok"
        }),
      )

      const script = path.join(account.path, "fake-agy-text.mjs")
      yield* Effect.promise(() =>
        fs.writeFile(
          script,
          `
import readline from "node:readline"
const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity })
const send = (msg) => process.stdout.write(JSON.stringify(msg) + "\\n")
rl.on("line", (line) => {
  if (!line.trim()) return
  const msg = JSON.parse(line)
  if (msg.method === "initialize") {
    send({ jsonrpc: "2.0", id: msg.id, result: { protocolVersion: 1, agentCapabilities: {}, agentInfo: { name: "Antigravity ACP Server", version: "1.5.30" } } })
    return
  }
  if (msg.method === "session/new") {
    send({
      jsonrpc: "2.0",
      id: msg.id,
      result: {
        sessionId: "ses_text",
        configOptions: [
          { id: "model", category: "model", type: "select", currentValue: "gemini-4-neon", options: [{ value: "gemini-4-neon", name: "Gemini 4 Neon" }] },
          { id: "mode", category: "mode", type: "select", currentValue: "default", options: [{ value: "default", name: "Default" }] },
        ],
      },
    })
    return
  }
  if (msg.method === "session/set_config_option") {
    send({
      jsonrpc: "2.0",
      id: msg.id,
      result: {
        configOptions: [
          { id: "model", category: "model", type: "select", currentValue: "gemini-4-neon", options: [{ value: "gemini-4-neon", name: "Gemini 4 Neon" }] },
          { id: "mode", category: "mode", type: "select", currentValue: "default", options: [{ value: "default", name: "Default" }] },
        ],
      },
    })
    return
  }
  if (msg.method === "session/prompt") {
    send({
      jsonrpc: "2.0",
      method: "session/update",
      params: { sessionId: "ses_text", update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Generated Title" } } },
    })
    send({ jsonrpc: "2.0", id: msg.id, result: { stopReason: "end_turn" } })
  }
})
`,
        ),
      )

      const text = yield* generateText({
        backend: {
          ...antigravityBackend,
          command: [process.execPath, script],
        },
        cwd: account.path,
        modelID: "gemini-4-neon",
        account: { key: "prepared", env },
        prompt: "rename this session",
      })
      expect(text).toBe("Generated Title")
    }),
)

const withGlobal = testEffect(tempGlobalLayer)

withGlobal.live(
  "handles chunked Antigravity third-party usage limit banners across turn errors, retry hooks, and compaction",
  () =>
    Effect.gen(function* () {
      const daemon = yield* fakeDaemon()
      const root = (yield* tmpdirScoped()).path
      const data = path.join(root, "data")
      const global = Global.layerWith({
        data,
        cache: path.join(root, "cache"),
        config: path.join(root, "config"),
        state: path.join(root, "state"),
        tmp: path.join(root, "tmp"),
        bin: path.join(root, "cache", "bin"),
        log: path.join(data, "log"),
        repos: path.join(data, "repos"),
      })
      const database = yield* Layer.build(Database.layer())
      const llm = yield* Layer.build(TestLLM.layer({ fallback: TestLLM.text("Done", "done") }))
      const project = (yield* tmpdirScoped()).path
      const spawns: ChildProcess.Command[] = []
      const chunks = [
        "\n⚠ Third-party quota ",
        "reached. Please switch to Gemini models ",
        "or upgrade your subscription to increase your limits. ",
        "Resets in 96h43m31s.\n",
      ]
      const expectedMessage =
        "⚠ Third-party quota reached. Please switch to Gemini models or upgrade your subscription to increase your limits. Resets in 96h43m31s."
      const expectedError = {
        type: "provider.quota",
        message: expectedMessage,
        retryAfterMs: (96 * 3600 + 43 * 60 + 31) * 1000,
      }
      const modelID = Model.ID.make("third-party-model")
      const existingSummary = "Existing valid compaction summary"
      const promptTexts: string[] = []
      let turnCount = 0

      const backend: AcpBackend.Descriptor = {
        ...antigravityBackend,
        command: ["mock-agy", "acp"],
        loadTools: async () => unmappedTools,
        resolve: () => ({ modelID: "third-party-model" }),
        resolveAccount: () => ({ key: "default" }),
        connect: async (_command, _cwd, client) => {
          const sessionId = "peer-third-party"
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            select: async () => {},
            prompt: async (blocks, written) => {
              written?.()
              promptTexts.push(blocks.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n"))
              turnCount += 1
              if (turnCount === 1) {
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "Initial reply" },
                  },
                })
                return { stopReason: "end_turn" as const }
              }
              if (turnCount === 2) {
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: existingSummary },
                  },
                })
                return { stopReason: "end_turn" as const }
              }
              if (turnCount === 5) {
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "Recovered reply" },
                  },
                })
                return { stopReason: "end_turn" as const }
              }
              for (const chunk of chunks) {
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: chunk },
                  },
                })
              }
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const app = yield* Layer.buildWithScope(
        AppNodeBuilder.build(
          LayerNode.group([
            Bus.node,
            Credential.node,
            KV.node,
            PersistentPty.node,
            Shell.daemonNode,
            Session.node,
            SessionExecution.node,
            SessionInbox.node,
            LocationServiceMap.node,
            PluginHooks.node,
            SessionRestart.node,
          ]),
          [
            Global.node.replace(global),
            Database.node.replace(Layer.succeedContext(database)),
            LayerNodePlatform.aiClient.replace(Layer.succeedContext(Context.pick(AI.Service)(llm))),
            PersistentPty.node.replace(PersistentPty.configured(daemon.options)),
            Environment.node.replace(recordingEnvironmentLayer(spawns)),
            Permission.node.replace(permissionLayer()),
            Watcher.node.replace(Watcher.configured({ enabled: false })),
            AcpBackend.node.replace(AcpBackend.layer([backend])),
            Flag.node.replace(Flag.testLayer([], { overrides: "antigravity" })),
            offlineModels,
          ],
        ),
        scope,
      )

      const sessions = Context.get(app, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Third-party usage limit",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: modelID, providerID: Provider.ID.antigravity }),
      })
      const services = Context.get(app, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: Provider.ID.antigravity, name: "Antigravity", activation: "enabled", package: "" },
            models: [Model.Info.default(Provider.ID.antigravity, modelID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      const retryErrors: unknown[] = []
      yield* Effect.gen(function* () {
        const hooks = yield* PluginHooks.Service
        yield* hooks.register("session", "retry", (event) =>
          Effect.sync(() => {
            retryErrors.push(event.error)
          }),
        )
      }).pipe(Effect.provide(services))

      yield* sessions.prompt({ sessionID: session.id, text: "seed context" })
      yield* sessions.wait(session.id)

      yield* sessions.compact({ sessionID: session.id })
      yield* sessions.wait(session.id)
      const seededCompaction = (yield* sessions.context(session.id)).findLast(
        (message) => message.type === "compaction",
      )
      expect(seededCompaction).toMatchObject({
        type: "compaction",
        summary: existingSummary,
      })

      yield* sessions.prompt({ sessionID: session.id, text: "trigger third-party limit" })
      yield* sessions.wait(session.id)

      const afterTurn = yield* sessions.context(session.id)
      const failedAssistant = afterTurn.findLast((message) => message.type === "assistant")
      expect(failedAssistant?.type).toBe("assistant")
      if (failedAssistant?.type === "assistant") {
        expect(failedAssistant.content).toEqual([])
        expect(failedAssistant.error).toEqual(expectedError)
      }
      expect(JSON.stringify(failedAssistant?.type === "assistant" ? failedAssistant.content : [])).not.toContain(
        "Third-party quota reached",
      )
      expect(retryErrors).toEqual([expectedError])

      yield* sessions.compact({ sessionID: session.id })
      yield* sessions.wait(session.id)

      const afterCompact = yield* sessions.context(session.id)
      const compaction = afterCompact.findLast((message) => message.type === "compaction")
      expect(compaction).toMatchObject({
        type: "compaction",
        error: {
          type: "compaction.failed",
          message: `Antigravity: ${expectedMessage}`,
        },
      })
      if (compaction?.type === "compaction") {
        expect("summary" in compaction).toBe(false)
      }
      expect(
        afterCompact.some(
          (message) => message.type === "compaction" && "summary" in message && message.summary === existingSummary,
        ),
      ).toBe(true)

      yield* sessions.prompt({ sessionID: session.id, text: "follow-up after failed compaction" })
      yield* sessions.wait(session.id)
      const recovered = (yield* sessions.context(session.id)).findLast((message) => message.type === "assistant")
      expect(recovered?.type).toBe("assistant")
      if (recovered?.type === "assistant") {
        expect(recovered.error).toBeUndefined()
        expect(JSON.stringify(recovered.content)).toContain("Recovered reply")
      }
      expect(promptTexts.at(-1)).toContain(existingSummary)
      expect(promptTexts.at(-1)).not.toContain("Third-party quota reached")
    }),
)
