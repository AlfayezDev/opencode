import { describe, expect, test } from "bun:test"
import { AbsolutePath } from "@opencode/core/schema"
import { Model } from "@opencode/schema/model"
import { Provider } from "../src/provider.js"
import { SqliteClient } from "@effect/sql-sqlite-bun"
import { EffectFlock } from "@opencode/util/effect-flock"
import { Global } from "@opencode/util/global"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Context, DateTime, Deferred, Effect, Exit, Fiber, Layer, Scope } from "effect"
import fs from "node:fs/promises"
import os from "node:os"
import path from "node:path"
import { Agent } from "../src/agent.js"
import { Bus } from "../src/bus.js"
import { Credential } from "../src/credential.js"
import { AppNodeBuilder } from "../src/effect/app-node-builder.js"
import { Integration } from "../src/integration.js"
import { KV } from "../src/kv.js"
import { Location } from "../src/location.js"
import { antigravityBackend } from "../src/plugin/provider/antigravity/backend.js"
import { connectAntigravity, listAntigravitySessions } from "../src/plugin/provider/antigravity/connection.js"
import { discoveryAuthStatus } from "../src/plugin/provider/antigravity/index.js"
import {
  antigravityCredentialLabel,
  authorizeAntigravityLogin,
  checkAuthStatus,
  ensureForcedFileStorageMarker,
  ensureForcedFileStorageMarkerForEnv,
  extractLoginUrl,
  isDefaultHome,
  LOGIN_METHOD_ID,
  loginCommand,
  METHOD_ID,
  profileEnv,
  profilesRoot,
  resolveAntigravityAccount,
  resolveHome,
  revokeAntigravityLogin,
} from "../src/plugin/provider/antigravity/profile.js"
import { antigravityTools } from "../src/plugin/provider/antigravity/tools.js"
import { AcpBackend, type Peer } from "../src/session/acp/backend.js"
import { checkpoint, fingerprint } from "../src/session/acp/history.js"
import { Mapping, mappingKey } from "../src/session/acp/mapping.js"
import { Session } from "../src/session.js"
import { SessionAcpTurn } from "../src/session/acp/turn.js"
import { SessionAcpExternal } from "../src/session/acp/external.js"
import { SessionMessage } from "../src/session/message.js"
import { SessionStore } from "../src/session/store.js"
import { Snapshot } from "../src/snapshot.js"
import { Database } from "../src/database/database.js"
import { Environment } from "../src/environment/index.js"
import { FileAccess } from "../src/file-access.js"
import { Permission } from "../src/permission.js"
import { ShellSelect } from "../src/shell/select.js"
import { testEffect } from "./lib/effect.js"
import { withEnv } from "./fixture/env.js"
import { tmpdir, tmpdirScoped } from "./fixture/tmpdir.js"

const model = Model.Ref.make({ providerID: Provider.ID.antigravity, id: Model.ID.make("gemini-4-neon") })

function userMessage(text: string): SessionMessage.Info {
  return {
    type: "user",
    id: SessionMessage.ID.create(),
    time: { created: DateTime.makeUnsafe(1) },
    text,
  }
}

describe("Antigravity profile helpers", () => {
  test("resolves profile home paths with ~ expansion and trims blanks", () => {
    expect(resolveHome(undefined)).toBeUndefined()
    expect(resolveHome("")).toBeUndefined()
    expect(resolveHome("   ")).toBeUndefined()
    expect(resolveHome("~")).toBe(os.homedir())
    expect(resolveHome("~/agy-work")).toBe(path.join(os.homedir(), "agy-work"))
    expect(resolveHome("/tmp/agy-personal")).toBe(path.resolve("/tmp/agy-personal"))
  })

  test("builds isolated profile env only when a home directory is configured", () => {
    expect(profileEnv(undefined, { PATH: "/usr/bin" })).toBeUndefined()
    const env = profileEnv("/tmp/agy-work", {
      PATH: "/usr/bin",
      FOO: "bar",
      AGY_CLI_FORCE_FILE_TOKEN_STORAGE: "false",
    })
    expect(env?.HOME).toBe(path.resolve("/tmp/agy-work"))
    expect(env?.AGY_CLI_FORCE_FILE_TOKEN_STORAGE).toBe("true")
    expect(env?.PATH).toBe("/usr/bin")
    expect(env?.FOO).toBe("bar")
  })

  test("resolves external profiles and existing managed OAuth profiles", async () => {
    expect(resolveAntigravityAccount(undefined)).toBeUndefined()
    expect(
      resolveAntigravityAccount({
        id: "cred_wrong",
        value: Credential.Key.make({ type: "key", key: "secret" }),
      }),
    ).toBeUndefined()
    expect(
      resolveAntigravityAccount({
        id: "cred_default",
        value: Credential.External.make({ type: "external", methodID: METHOD_ID }),
      }),
    ).toEqual({ key: "cred_default" })
    const isolated = resolveAntigravityAccount({
      id: "cred_work",
      value: Credential.External.make({
        type: "external",
        methodID: METHOD_ID,
        metadata: { home: "/tmp/agy-work" },
      }),
    })
    expect(isolated?.key).toBe("cred_work")
    expect(isolated?.env?.HOME).toBe(path.resolve("/tmp/agy-work"))
    expect(isolated?.env?.AGY_CLI_FORCE_FILE_TOKEN_STORAGE).toBe("true")

    const home = path.join(profilesRoot(), `profile_${crypto.randomUUID()}`)
    await fs.mkdir(home, { recursive: true })
    try {
      const value = Credential.OAuth.make({
        type: "oauth",
        methodID: LOGIN_METHOD_ID,
        access: "",
        refresh: "",
        expires: 0,
        metadata: { home, email: "work@example.com" },
      })
      // A saved OAuth profile can predate the managed metadata flag.
      expect(resolveAntigravityAccount({ id: "cred_oauth", value })).toMatchObject({
        key: "cred_oauth",
        env: { HOME: home, AGY_CLI_FORCE_FILE_TOKEN_STORAGE: "true" },
      })
      expect(
        resolveAntigravityAccount({
          id: "cred_oauth",
          value: { ...value, metadata: { home: path.relative(process.cwd(), home), managed: true } },
        }),
      ).toBeUndefined()
      await using outside = await tmpdir()
      const outsideProfile = path.join(outside.path, path.basename(home))
      await fs.mkdir(outsideProfile)
      expect(
        resolveAntigravityAccount({
          id: "cred_oauth",
          value: { ...value, metadata: { home: outsideProfile, managed: true } },
        }),
      ).toBeUndefined()
    } finally {
      await fs.rmdir(home)
    }
    expect(
      resolveAntigravityAccount({
        id: "cred_oauth_missing_home",
        value: Credential.OAuth.make({
          type: "oauth",
          methodID: LOGIN_METHOD_ID,
          access: "",
          refresh: "",
          expires: 0,
          metadata: { managed: true },
        }),
      }),
    ).toBeUndefined()
    expect(
      resolveAntigravityAccount({
        id: "cred_oauth_blank_home",
        value: Credential.OAuth.make({
          type: "oauth",
          methodID: LOGIN_METHOD_ID,
          access: "",
          refresh: "",
          expires: 0,
          metadata: { home: "   ", managed: true },
        }),
      }),
    ).toBeUndefined()
    expect(
      resolveAntigravityAccount({
        id: "cred_oauth_default_home",
        value: Credential.OAuth.make({
          type: "oauth",
          methodID: LOGIN_METHOD_ID,
          access: "",
          refresh: "",
          expires: 0,
          metadata: { home: "~", managed: true },
        }),
      }),
    ).toBeUndefined()
    expect(
      antigravityCredentialLabel(
        Credential.OAuth.make({
          type: "oauth",
          methodID: LOGIN_METHOD_ID,
          access: "",
          refresh: "",
          expires: 0,
          metadata: { email: "work@example.com" },
        }),
      ),
    ).toBe("work@example.com")
  })

  test("formats login command for default and isolated profile homes", () => {
    expect(loginCommand(undefined)).toBe("agy login")
    const isolatedHome = path.resolve("/tmp/agy work")
    expect(loginCommand(isolatedHome)).toContain(isolatedHome)
    expect(loginCommand(isolatedHome)).toContain("AGY_CLI_FORCE_FILE_TOKEN_STORAGE=true")
    expect(loginCommand(isolatedHome)).toContain("agy login")
  })

  test("idempotently migrates only legacy unified file profiles without touching tokens or symlinks", async () => {
    await using legacy = await tmpdir()
    const gemini = path.join(legacy.path, ".gemini")
    const app = path.join(gemini, "antigravity-cli")
    await fs.mkdir(app, { recursive: true })
    await fs.writeFile(path.join(gemini, "antigravity-unified-session"), "")
    await fs.writeFile(path.join(app, "antigravity-oauth-token-unified"), "synthetic-token")

    // Default / unforced envs never migrate.
    await ensureForcedFileStorageMarkerForEnv(undefined)
    await ensureForcedFileStorageMarkerForEnv({ HOME: legacy.path, USERPROFILE: legacy.path })
    const forcedMarker = path.join(app, "antigravity-oauth-token-unified-session")
    expect(await Bun.file(forcedMarker).exists()).toBe(false)

    // Concurrent calls with forced profile env create the empty marker once and preserve token bytes.
    await Promise.all([
      ensureForcedFileStorageMarkerForEnv(profileEnv(legacy.path)),
      ensureForcedFileStorageMarkerForEnv(profileEnv(legacy.path)),
    ])
    expect(await fs.readFile(forcedMarker, "utf8")).toBe("")
    expect(await fs.readFile(path.join(app, "antigravity-oauth-token-unified"), "utf8")).toBe("synthetic-token")
    if (process.platform !== "win32") expect((await fs.lstat(forcedMarker)).mode & 0o777).toBe(0o600)

    // Pre-existing forced marker content is never overwritten.
    await fs.writeFile(forcedMarker, "existing")
    await ensureForcedFileStorageMarker(legacy.path)
    expect(await fs.readFile(forcedMarker, "utf8")).toBe("existing")

    // Plain-token profile (no legacy unified marker) is untouched.
    await using plain = await tmpdir()
    const plainApp = path.join(plain.path, ".gemini", "antigravity-cli")
    await fs.mkdir(plainApp, { recursive: true })
    await fs.writeFile(path.join(plainApp, "antigravity-oauth-token"), "plain-token")
    await ensureForcedFileStorageMarker(plain.path)
    expect(await Bun.file(path.join(plainApp, "antigravity-oauth-token-unified-session")).exists()).toBe(false)

    // Legacy unified marker without a unified token file is untouched.
    await using noToken = await tmpdir()
    const noTokenGemini = path.join(noToken.path, ".gemini")
    const noTokenApp = path.join(noTokenGemini, "antigravity-cli")
    await fs.mkdir(noTokenApp, { recursive: true })
    await fs.writeFile(path.join(noTokenGemini, "antigravity-unified-session"), "")
    await ensureForcedFileStorageMarker(noToken.path)
    expect(await Bun.file(path.join(noTokenApp, "antigravity-oauth-token-unified-session")).exists()).toBe(false)

    // Symlinked directories fail closed and are never followed.
    await using linked = await tmpdir()
    await using target = await tmpdir()
    await fs.mkdir(path.join(linked.path, ".gemini"), { recursive: true })
    await fs.writeFile(path.join(linked.path, ".gemini", "antigravity-unified-session"), "")
    await fs.writeFile(path.join(target.path, "antigravity-oauth-token-unified"), "target-token")
    await fs.symlink(
      target.path,
      path.join(linked.path, ".gemini", "antigravity-cli"),
      process.platform === "win32" ? "junction" : "dir",
    )
    await expect(ensureForcedFileStorageMarker(linked.path)).rejects.toThrow("not a regular directory")
    expect(await Bun.file(path.join(target.path, "antigravity-oauth-token-unified-session")).exists()).toBe(false)

    // Symlinked unified token in an already-migrated profile and symlinked plain token both fail closed.
    await using migratedLinked = await tmpdir()
    const migratedApp = path.join(migratedLinked.path, ".gemini", "antigravity-cli")
    await fs.mkdir(migratedApp, { recursive: true })
    await fs.writeFile(path.join(migratedApp, "antigravity-oauth-token-unified-session"), "")
    await fs.symlink(
      path.join(target.path, "antigravity-oauth-token-unified"),
      path.join(migratedApp, "antigravity-oauth-token-unified"),
    )
    await expect(ensureForcedFileStorageMarker(migratedLinked.path)).rejects.toThrow("not a regular file")
    await fs.unlink(path.join(migratedApp, "antigravity-oauth-token-unified"))
    await ensureForcedFileStorageMarker(migratedLinked.path)

    await using plainLinked = await tmpdir()
    const plainLinkedApp = path.join(plainLinked.path, ".gemini", "antigravity-cli")
    await fs.mkdir(plainLinkedApp, { recursive: true })
    await fs.symlink(
      path.join(target.path, "antigravity-oauth-token-unified"),
      path.join(plainLinkedApp, "antigravity-oauth-token"),
    )
    await expect(ensureForcedFileStorageMarker(plainLinked.path)).rejects.toThrow("not a regular file")
    await fs.unlink(path.join(plainLinkedApp, "antigravity-oauth-token"))
    await ensureForcedFileStorageMarker(plainLinked.path)
  })

  test("dual-token migration failures fail closed before launching agy", async () => {
    // Non-regular forced marker (directory) must fail closed on all launch paths without spawning agy.
    await using invalid = await tmpdir()
    const invalidGemini = path.join(invalid.path, ".gemini")
    const invalidApp = path.join(invalidGemini, "antigravity-cli")
    await fs.mkdir(path.join(invalidApp, "antigravity-oauth-token-unified-session"), { recursive: true })
    await fs.writeFile(path.join(invalidGemini, "antigravity-unified-session"), "")
    await fs.writeFile(path.join(invalidApp, "antigravity-oauth-token-unified"), "unified-token")
    await fs.writeFile(path.join(invalidApp, "antigravity-oauth-token"), "plain-token")
    const invalidEnv = profileEnv(invalid.path)
    const neverRun = [path.join(invalid.path, "nonexistent-agy")] as const
    const controller = new AbortController()

    await expect(
      connectAntigravity(
        neverRun,
        invalid.path,
        {
          requestPermission: async () => ({ outcome: { outcome: "cancelled" as const } }),
          sessionUpdate: async () => {},
        },
        controller.signal,
        undefined,
        undefined,
        invalidEnv,
      ),
    ).rejects.toThrow("not a regular file")
    await expect(
      listAntigravitySessions(neverRun, invalid.path, controller.signal, { env: invalidEnv }),
    ).rejects.toThrow("not a regular file")
    const status = await checkAuthStatus(neverRun, invalidEnv, controller.signal)
    expect(status.signedIn).toBe(false)
    expect(status.message).toContain("not a regular file")

    // Legacy unified marker + missing unified token + leftover plain token must fail closed (never select plain account),
    // while re-login with forced marker + unified token recovers cleanly.
    await using ambiguous = await tmpdir()
    const ambGemini = path.join(ambiguous.path, ".gemini")
    const ambApp = path.join(ambGemini, "antigravity-cli")
    await fs.mkdir(ambApp, { recursive: true })
    await fs.writeFile(path.join(ambGemini, "antigravity-unified-session"), "")
    await fs.writeFile(path.join(ambApp, "antigravity-oauth-token"), "stale-plain-token")
    const ambEnv = profileEnv(ambiguous.path)
    const ambNeverRun = [path.join(ambiguous.path, "nonexistent-agy")] as const

    await expect(ensureForcedFileStorageMarkerForEnv(ambEnv)).rejects.toThrow("conflicting storage markers")
    await expect(
      connectAntigravity(
        ambNeverRun,
        ambiguous.path,
        {
          requestPermission: async () => ({ outcome: { outcome: "cancelled" as const } }),
          sessionUpdate: async () => {},
        },
        controller.signal,
        undefined,
        undefined,
        ambEnv,
      ),
    ).rejects.toThrow("conflicting storage markers")
    await expect(
      listAntigravitySessions(ambNeverRun, ambiguous.path, controller.signal, { env: ambEnv }),
    ).rejects.toThrow("conflicting storage markers")
    const ambStatus = await checkAuthStatus(ambNeverRun, ambEnv, controller.signal)
    expect(ambStatus.signedIn).toBe(false)
    expect(ambStatus.message).toContain("conflicting storage markers")
    expect(await Bun.file(path.join(ambApp, "antigravity-oauth-token-unified-session")).exists()).toBe(false)

    // Re-login under forced file storage writes the forced marker + unified token and unblocks the profile.
    await fs.writeFile(path.join(ambApp, "antigravity-oauth-token-unified-session"), "")
    await fs.writeFile(path.join(ambApp, "antigravity-oauth-token-unified"), "fresh-unified-token")
    await ensureForcedFileStorageMarkerForEnv(ambEnv)

    // Read-only application directory with dual tokens must fail closed instead of falling back to plain token.
    if (process.platform !== "win32" && process.getuid?.() !== 0) {
      await using readonly = await tmpdir()
      const roGemini = path.join(readonly.path, ".gemini")
      const roApp = path.join(roGemini, "antigravity-cli")
      await fs.mkdir(roApp, { recursive: true })
      await fs.writeFile(path.join(roGemini, "antigravity-unified-session"), "")
      await fs.writeFile(path.join(roApp, "antigravity-oauth-token-unified"), "unified-token")
      await fs.writeFile(path.join(roApp, "antigravity-oauth-token"), "plain-token")
      await fs.chmod(roApp, 0o500)
      try {
        const roEnv = profileEnv(readonly.path)
        await expect(ensureForcedFileStorageMarkerForEnv(roEnv)).rejects.toThrow(
          "Cannot create Antigravity forced file storage marker",
        )
        await expect(
          listAntigravitySessions(neverRun, readonly.path, controller.signal, { env: roEnv }),
        ).rejects.toThrow("Cannot create Antigravity forced file storage marker")
        const roStatus = await checkAuthStatus(neverRun, roEnv, controller.signal)
        expect(roStatus.signedIn).toBe(false)
        expect(roStatus.message).toContain("Cannot create Antigravity forced file storage marker")
        expect(roStatus.migrationError).toBe("Cannot create Antigravity forced file storage marker")
      } finally {
        await fs.chmod(roApp, 0o700)
      }

      // Unreadable unified token file must fail closed without creating the forced marker.
      await using unreadable = await tmpdir()
      const urGemini = path.join(unreadable.path, ".gemini")
      const urApp = path.join(urGemini, "antigravity-cli")
      const urToken = path.join(urApp, "antigravity-oauth-token-unified")
      await fs.mkdir(urApp, { recursive: true })
      await fs.writeFile(path.join(urGemini, "antigravity-unified-session"), "")
      await fs.writeFile(urToken, "secret-unified-token")
      await fs.chmod(urToken, 0o000)
      try {
        const urEnv = profileEnv(unreadable.path)
        await expect(ensureForcedFileStorageMarkerForEnv(urEnv)).rejects.toThrow(
          "Antigravity unified token file is not readable",
        )
        const urStatus = await checkAuthStatus(neverRun, urEnv, controller.signal)
        expect(urStatus.signedIn).toBe(false)
        expect(urStatus.migrationError).toBe("Antigravity unified token file is not readable")
        expect(urStatus.message).not.toContain(unreadable.path)
        expect(urStatus.message).not.toContain("secret-unified-token")
        expect(await Bun.file(path.join(urApp, "antigravity-oauth-token-unified-session")).exists()).toBe(false)
        expect(discoveryAuthStatus(urStatus, "discover failed", unreadable.path)).toEqual({
          status: "needs_auth",
          message: "Antigravity unified token file is not readable",
        })
      } finally {
        await fs.chmod(urToken, 0o600)
      }
    }

    // Discovery auth status preserves safe migration errors and falls back to login prompt otherwise.
    expect(
      discoveryAuthStatus(
        {
          signedIn: false,
          message: "Cannot safely select Antigravity login with conflicting storage markers",
          migrationError: "Cannot safely select Antigravity login with conflicting storage markers",
        },
        "discover failed",
        "/tmp/agy-work",
      ),
    ).toEqual({
      status: "needs_auth",
      message: "Cannot safely select Antigravity login with conflicting storage markers",
    })
    expect(
      discoveryAuthStatus({ signedIn: false, message: "not logged in" }, "discover failed", "/tmp/agy-work"),
    ).toEqual({
      status: "needs_auth",
      message: `Not signed in to Antigravity. Run \`${loginCommand("/tmp/agy-work")}\` to sign in.`,
    })
    expect(discoveryAuthStatus({ signedIn: true }, "discover failed", "/tmp/agy-work")).toEqual({
      status: "needs_auth",
      message: "discover failed",
    })
  })

  test("explicit ~, default HOME path, and realpath aliases preserve account identity without forcing or mutating default HOME", async () => {
    await using fakeHome = await tmpdir()
    await using aliasParent = await tmpdir()
    const gemini = path.join(fakeHome.path, ".gemini")
    const app = path.join(gemini, "antigravity-cli")
    await fs.mkdir(app, { recursive: true })
    await fs.writeFile(path.join(gemini, "antigravity-unified-session"), "")
    await fs.writeFile(path.join(app, "antigravity-oauth-token-unified"), "default-unified-token")
    const alias = path.join(aliasParent.path, "home-alias")
    await fs.symlink(fakeHome.path, alias, process.platform === "win32" ? "junction" : "dir")

    await Effect.runPromise(
      withEnv({ HOME: fakeHome.path, USERPROFILE: fakeHome.path }, () =>
        Effect.promise(async () => {
          for (const raw of ["~", fakeHome.path, alias]) {
            expect(isDefaultHome(raw)).toBe(true)
            expect(profileEnv(raw)).toBeUndefined()
            expect(loginCommand(raw)).toBe("agy login")
            expect(
              resolveAntigravityAccount({
                id: `cred_${raw === "~" ? "tilde" : "home"}`,
                value: Credential.External.make({
                  type: "external",
                  methodID: METHOD_ID,
                  metadata: { home: raw },
                }),
              }),
            ).toEqual({ key: `cred_${raw === "~" ? "tilde" : "home"}` })
          }

          // Default HOME with legacy unified files is never mutated even if ensureForcedFileStorageMarker is called directly.
          const forcedMarker = path.join(app, "antigravity-oauth-token-unified-session")
          await ensureForcedFileStorageMarker("~")
          await ensureForcedFileStorageMarker(fakeHome.path)
          await ensureForcedFileStorageMarker(alias)
          expect(await Bun.file(forcedMarker).exists()).toBe(false)
        }),
      ),
    )
  })

  test("antigravityBackend exposes a migration-aware listSessions wrapper", () => {
    expect(typeof antigravityBackend.listSessions).toBe("function")
  })
})

describe("ACP checkpoint account isolation", () => {
  test("invalidates checkpoints when the active account changes", () => {
    const prior = [userMessage("remember this")]
    const id = SessionMessage.ID.create()
    const replyContent = [SessionMessage.AssistantText.make({ type: "text", text: "remembered" })]
    const makeHistory = (accountKey?: string) => {
      const mapping: Mapping = {
        sessionId: "remote-1",
        cursor: id,
        ...(accountKey ? { accountKey } : {}),
      }
      const reply = SessionMessage.Assistant.make({
        id,
        type: "assistant",
        agent: Agent.ID.make("build"),
        model,
        finish: "stop",
        time: { created: DateTime.makeUnsafe(1) },
        content: replyContent,
        native: {
          acp: {
            ...mapping,
            openCodeSessionID: "local",
            cwd: "/repo",
            legacy: true,
            prefix: fingerprint(prior),
            reply: fingerprint(replyContent),
          },
        },
      })
      return { history: [...prior, reply], mapping }
    }

    const legacy = makeHistory(undefined)
    expect(
      checkpoint(legacy.history, Provider.ID.antigravity, "/repo", "local", legacy.mapping, undefined)?.offset,
    ).toBe(2)
    expect(
      checkpoint(legacy.history, Provider.ID.antigravity, "/repo", "local", legacy.mapping, "cred_a"),
    ).toBeUndefined()

    const accountA = makeHistory("cred_a")
    expect(
      checkpoint(accountA.history, Provider.ID.antigravity, "/repo", "local", accountA.mapping, "cred_a")?.offset,
    ).toBe(2)
    expect(
      checkpoint(accountA.history, Provider.ID.antigravity, "/repo", "local", accountA.mapping, "cred_b"),
    ).toBeUndefined()
    expect(
      checkpoint(accountA.history, Provider.ID.antigravity, "/repo", "local", accountA.mapping, undefined),
    ).toBeUndefined()
  })
})

const it = testEffect(
  AppNodeBuilder.build(
    LayerNode.group([
      AcpBackend.node,
      Agent.node,
      Integration.node,
      Credential.node,
      Bus.node,
      KV.node,
      Database.node,
      Session.node,
      SessionStore.node,
      Snapshot.node,
      Permission.node,
      Environment.node,
      FileAccess.node,
      ShellSelect.node,
      Location.node,
    ]),
    [Location.node.replace(Location.boundNode({ directory: AbsolutePath.make("/project") }))],
  ),
)

describe("AcpBackend account resolution and manual switching", () => {
  it.effect("resolves the active Antigravity profile and updates when switched manually", () =>
    Effect.gen(function* () {
      const integrations = yield* Integration.Service
      const credentials = yield* Credential.Service
      const backends = yield* AcpBackend.Service
      const scope = yield* Scope.fork(yield* Scope.Scope)
      const antigravity = Integration.ID.make(Provider.ID.antigravity)

      yield* integrations
        .transform((editor) => {
          editor.update(antigravity, (integration) => {
            integration.name = "Google Antigravity"
          })
          editor.method.update({
            integrationID: antigravity,
            method: {
              id: METHOD_ID,
              type: "external",
              label: "Antigravity profile (agy login)",
              form: [{ key: "home", type: "string", title: "Profile home directory", required: false }],
            },
          })
        })
        .pipe(Scope.provide(scope))

      // No credentials stored yet -> default host HOME (account is undefined).
      expect(yield* backends.account(antigravityBackend)).toBeUndefined()

      yield* integrations.connection.external({
        integrationID: antigravity,
        methodID: METHOD_ID,
        label: "Default",
        answer: {},
      })
      const firstList = yield* credentials.list(antigravity)
      const firstCred = firstList[0]!
      expect(yield* backends.account(antigravityBackend)).toEqual({ key: firstCred.id })

      yield* integrations.connection.external({
        integrationID: antigravity,
        methodID: METHOD_ID,
        label: "Work",
        answer: { home: "/tmp/agy-work" },
      })
      const secondList = yield* credentials.list(antigravity)
      const workCred = secondList.find((cred) => cred.label === "Work")!
      const workAccount = yield* backends.account(antigravityBackend)
      expect(workAccount?.key).toBe(workCred.id)
      expect(workAccount?.env?.HOME).toBe(path.resolve("/tmp/agy-work"))

      // Manual switch back to Default
      yield* integrations.connection.activate(firstCred.id)
      expect(yield* backends.account(antigravityBackend)).toEqual({ key: firstCred.id })

      yield* Scope.close(scope, Exit.void)
    }),
  )

  it.live("rejects an external profile removed or replaced by a file before binding an external session", () =>
    Effect.gen(function* () {
      const dir = (yield* tmpdirScoped()).path
      const profile = path.join(dir, "existing-external-profile")
      yield* Effect.promise(() => fs.mkdir(profile))
      const integrations = yield* Integration.Service
      const backends = yield* AcpBackend.Service
      const sessions = yield* SessionStore.Service
      const scope = yield* Scope.fork(yield* Scope.Scope)
      const antigravity = Integration.ID.make(Provider.ID.antigravity)
      yield* integrations
        .transform((editor) => {
          editor.update(antigravity, (integration) => {
            integration.name = "Google Antigravity"
          })
          editor.method.update({
            integrationID: antigravity,
            method: {
              id: METHOD_ID,
              type: "external",
              label: "Existing profile",
              form: [{ key: "home", type: "string", title: "Profile home directory", required: false }],
            },
          })
        })
        .pipe(Scope.provide(scope))
      yield* integrations.connection.external({
        integrationID: antigravity,
        methodID: METHOD_ID,
        label: "Live external profile",
        answer: { home: profile },
      })
      const credential = (yield* (yield* Credential.Service).list(antigravity))[0]!
      expect(yield* backends.account(antigravityBackend)).toMatchObject({
        key: credential.id,
        env: { HOME: profile },
      })
      const before = yield* sessions.list()
      expect(before).toHaveLength(0)

      const openBackend: AcpBackend.Descriptor = {
        ...antigravityBackend,
        id: "antigravity-external-profile",
        flag: undefined,
      }
      const openLayer = AcpBackend.layer([openBackend])
      const opened = yield* SessionAcpExternal.openExternalSession({
        backendID: openBackend.id,
        sessionId: "valid-profile-session",
      }).pipe(Effect.provide(openLayer))
      expect(opened.created).toBe(true)
      expect(yield* sessions.list()).toHaveLength(1)

      yield* Effect.promise(() => fs.rmdir(profile))
      const missingExisting = yield* Effect.flip(
        SessionAcpExternal.openExternalSession({
          backendID: openBackend.id,
          sessionId: "valid-profile-session",
        }).pipe(Effect.provide(openLayer)),
      )
      expect(missingExisting).toBeInstanceOf(SessionAcpExternal.BackendUnavailableError)
      const missing = yield* Effect.flip(
        SessionAcpExternal.openExternalSession({
          backendID: openBackend.id,
          sessionId: "removed-profile-session",
        }).pipe(Effect.provide(openLayer)),
      )
      expect(missing).toBeInstanceOf(SessionAcpExternal.BackendUnavailableError)
      expect(yield* sessions.list()).toHaveLength(1)

      yield* Effect.promise(() => fs.writeFile(profile, "not a directory"))
      const fileExisting = yield* Effect.flip(
        SessionAcpExternal.openExternalSession({
          backendID: openBackend.id,
          sessionId: "valid-profile-session",
        }).pipe(Effect.provide(openLayer)),
      )
      expect(fileExisting).toBeInstanceOf(SessionAcpExternal.BackendUnavailableError)
      const file = yield* Effect.flip(
        SessionAcpExternal.openExternalSession({
          backendID: openBackend.id,
          sessionId: "file-profile-session",
        }).pipe(Effect.provide(openLayer)),
      )
      expect(file).toBeInstanceOf(SessionAcpExternal.BackendUnavailableError)
      expect(yield* sessions.list()).toHaveLength(1)

      let resolveCalls = 0
      const trackingBackend: AcpBackend.Descriptor = {
        ...antigravityBackend,
        resolveAccount: (cred) => {
          resolveCalls += 1
          return antigravityBackend.resolveAccount?.(cred)
        },
      }
      expect(yield* backends.persistedAccountKey!(trackingBackend)).toBe(credential.id)
      expect(resolveCalls).toBe(0)
      yield* Scope.close(scope, Exit.void)
    }),
  )

  it.live("evicts cached ACP peers on credential switch and hands off canonical history to the new account", () =>
    Effect.gen(function* () {
      const dir = (yield* tmpdirScoped()).path
      const bus = yield* Bus.Service
      const kv = yield* KV.Service
      const sessions = yield* Session.Service
      const store = yield* SessionStore.Service
      const turn = yield* SessionAcpTurn.make
      const created = yield* sessions.create({
        title: "Multi-account test",
        location: { directory: AbsolutePath.make(dir) },
      })
      const sessionID = created.id

      const connects: Array<{
        sessionId: string
        home?: string
        resume?: string
        closed: boolean
        prompts: string[]
      }> = []
      let seq = 0

      const backend: AcpBackend.Descriptor = {
        ...antigravityBackend,
        loadTools: async () => antigravityTools,
        connect: async (_command, _cwd, client, _signal, resume, _mcpServers, env) => {
          const id = `acp-${++seq}`
          const record = {
            sessionId: resume?.sessionId ?? id,
            home: env?.HOME,
            resume: resume?.sessionId,
            closed: false,
            prompts: [] as string[],
          }
          connects.push(record)
          const closed = Promise.withResolvers<void>()
          const peer: Peer = {
            sessionId: record.sessionId,
            mcpServers: [],
            image: false,
            legacy: false,
            closed: closed.promise,
            close: async () => {
              record.closed = true
              closed.resolve()
            },
            cancel: async () => {},
            select: async () => {},
            prompt: async (blocks, written) => {
              written?.()
              const text = blocks.map((block) => (block.type === "text" ? block.text : "")).join("\n")
              record.prompts.push(text)
              await client.sessionUpdate({
                sessionId: record.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: `reply from ${record.home}` },
                },
              })
              return { stopReason: "end_turn" }
            },
          }
          return peer
        },
      }

      const accountA: AcpBackend.Account = { key: "cred_a", env: { ...process.env, HOME: "/profiles/a" } }
      const accountB: AcpBackend.Account = { key: "cred_b", env: { ...process.env, HOME: "/profiles/b" } }

      const u1 = userMessage("hello from turn 1")
      yield* turn.run({
        backend,
        cwd: dir,
        sessionID,
        agent: Agent.ID.make("build"),
        model,
        modelID: "gemini-4-neon",
        account: accountA,
        prior: [],
        current: [u1],
      })

      expect(connects).toHaveLength(1)
      expect(connects[0]!.home).toBe("/profiles/a")
      expect(connects[0]!.closed).toBe(false)
      expect(yield* kv.get(mappingKey(sessionID, backend.id))).toMatchObject({
        sessionId: "acp-1",
        accountKey: "cred_a",
      })
      const a1 = (yield* store.context(sessionID, "local")).at(-1)!

      // Turn 2 on the same account reuses peer 1 without reconnecting.
      const u2 = userMessage("follow up on account A")
      yield* turn.run({
        backend,
        cwd: dir,
        sessionID,
        agent: Agent.ID.make("build"),
        model,
        modelID: "gemini-4-neon",
        account: accountA,
        prior: [u1, a1],
        current: [u2],
      })

      expect(connects).toHaveLength(1)
      expect(connects[0]!.prompts).toHaveLength(2)
      expect(connects[0]!.prompts[1]).not.toContain("hello from turn 1")
      const a2 = (yield* store.context(sessionID, "local")).at(-1)!

      // Manual credential switch evicts peer 1 and hands off canonical history to account B.
      yield* bus.publish(Credential.Event.Switched, {
        integrationID: Integration.ID.make(Provider.ID.antigravity),
        credentialID: Credential.ID.make("cred_b"),
      })
      const u3 = userMessage("continue on account B")
      yield* turn.run({
        backend,
        cwd: dir,
        sessionID,
        agent: Agent.ID.make("build"),
        model,
        modelID: "gemini-4-neon",
        account: accountB,
        prior: [u1, a1, u2, a2],
        current: [u3],
      })

      expect(connects).toHaveLength(2)
      expect(connects[0]!.closed).toBe(true)
      expect(connects[1]!.home).toBe("/profiles/b")
      expect(connects[1]!.resume).toBeUndefined()
      // Account B received canonical prior history plus the new user prompt.
      expect(connects[1]!.prompts[0]).toContain("hello from turn 1")
      expect(connects[1]!.prompts[0]).toContain("follow up on account A")
      expect(connects[1]!.prompts[0]).toContain("continue on account B")
      expect(yield* kv.get(mappingKey(sessionID, backend.id))).toMatchObject({
        sessionId: "acp-2",
        accountKey: "cred_b",
      })
    }),
  )

  it.live("aborts in-flight connect() on credential switch and never sends session/prompt to the stale peer", () =>
    Effect.gen(function* () {
      const dir = (yield* tmpdirScoped()).path
      const bus = yield* Bus.Service
      const sessions = yield* Session.Service
      const turn = yield* SessionAcpTurn.make
      const created = yield* sessions.create({
        title: "Connect race test",
        location: { directory: AbsolutePath.make(dir) },
      })
      const sessionID = created.id

      const connectEntered = yield* Deferred.make<void>()
      const releaseFirstConnect = Promise.withResolvers<void>()
      let firstConnectSignal: AbortSignal | undefined
      const connects: Array<{
        sessionId: string
        home?: string
        closed: boolean
        prompts: string[]
      }> = []
      let seq = 0

      const backend: AcpBackend.Descriptor = {
        ...antigravityBackend,
        loadTools: async () => antigravityTools,
        connect: async (_command, _cwd, client, signal, _resume, _mcpServers, env) => {
          const index = ++seq
          const record = {
            sessionId: `acp-race-${index}`,
            home: env?.HOME,
            closed: false,
            prompts: [] as string[],
          }
          connects.push(record)
          if (index === 1) {
            firstConnectSignal = signal
            await Effect.runPromise(Deferred.succeed(connectEntered, undefined))
            // Simulate a slow connect() that finishes right after the switch even though signal aborted.
            await releaseFirstConnect.promise
          }
          const closed = Promise.withResolvers<void>()
          const peer: Peer = {
            sessionId: record.sessionId,
            mcpServers: [],
            image: false,
            legacy: false,
            closed: closed.promise,
            close: async () => {
              record.closed = true
              closed.resolve()
            },
            cancel: async () => {},
            select: async () => {},
            prompt: async (blocks, written) => {
              written?.()
              const text = blocks.map((block) => (block.type === "text" ? block.text : "")).join("\n")
              record.prompts.push(text)
              await client.sessionUpdate({
                sessionId: record.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: `reply from ${record.home}` },
                },
              })
              return { stopReason: "end_turn" }
            },
          }
          return peer
        },
      }

      const accountA: AcpBackend.Account = { key: "cred_a", env: { ...process.env, HOME: "/profiles/a" } }
      const accountB: AcpBackend.Account = { key: "cred_b", env: { ...process.env, HOME: "/profiles/b" } }

      const fiber = yield* Effect.forkChild(
        turn.run({
          backend,
          cwd: dir,
          sessionID,
          agent: Agent.ID.make("build"),
          model,
          modelID: "gemini-4-neon",
          account: accountA,
          prior: [],
          current: [userMessage("sensitive prompt for B, must not go to A")],
        }),
        { startImmediately: true },
      )

      yield* Deferred.await(connectEntered)
      expect(firstConnectSignal?.aborted).toBe(false)

      // Switch from account A to account B while backend.connect() is still in flight.
      yield* bus.publish(Credential.Event.Switched, {
        integrationID: Integration.ID.make(Provider.ID.antigravity),
        credentialID: Credential.ID.make("cred_b"),
      })
      expect(firstConnectSignal?.aborted).toBe(true)

      releaseFirstConnect.resolve()
      const exit = yield* Fiber.await(fiber)
      expect(Exit.isFailure(exit)).toBe(true)
      expect(connects).toHaveLength(1)
      expect(connects[0]!.home).toBe("/profiles/a")
      expect(connects[0]!.prompts).toEqual([])
      expect(connects[0]!.closed).toBe(true)
      expect(turn.hasPeer(sessionID)).toBe(false)

      // Follow-up turn on account B connects cleanly and receives the prompt.
      yield* turn.run({
        backend,
        cwd: dir,
        sessionID,
        agent: Agent.ID.make("build"),
        model,
        modelID: "gemini-4-neon",
        account: accountB,
        prior: [],
        current: [userMessage("run on account B")],
      })
      expect(connects).toHaveLength(2)
      expect(connects[1]!.home).toBe("/profiles/b")
      expect(connects[1]!.prompts).toHaveLength(1)
      expect(connects[1]!.prompts[0]).toContain("run on account B")
    }),
  )

  it.live("fails explicitly when an active credential cannot be resolved instead of falling back to default HOME", () =>
    Effect.gen(function* () {
      const brokenIntegration = Layer.succeed(
        Integration.Service,
        Integration.Service.of({
          connection: {
            active: () =>
              Effect.succeed({
                type: "credential",
                id: Credential.ID.make("cred_unavailable"),
              }),
            resolve: () => Effect.fail(new Error("keychain locked")),
          },
        } as never),
      )

      const resolved = yield* AcpBackend.Service.use((backends) => backends.account(antigravityBackend)).pipe(
        Effect.provide(AcpBackend.layer([antigravityBackend]).pipe(Layer.provide(brokenIntegration))),
      )
      expect(resolved).toEqual({ key: "cred_unavailable", unavailable: true })

      const dir = (yield* tmpdirScoped()).path
      const sessions = yield* Session.Service
      const turn = yield* SessionAcpTurn.make
      const created = yield* sessions.create({
        title: "Unavailable account test",
        location: { directory: AbsolutePath.make(dir) },
      })

      let connects = 0
      const backend: AcpBackend.Descriptor = {
        ...antigravityBackend,
        loadTools: async () => antigravityTools,
        connect: async () => {
          connects += 1
          throw new Error("must not connect with default HOME")
        },
      }

      const error = yield* Effect.flip(
        turn.run({
          backend,
          cwd: dir,
          sessionID: created.id,
          agent: Agent.ID.make("build"),
          model,
          modelID: "gemini-4-neon",
          account: resolved,
          prior: [],
          current: [userMessage("hello")],
        }),
      )
      expect(error.message).toContain("Selected Antigravity account is unavailable")
      expect(connects).toBe(0)
    }),
  )

  it.live("does not send session/prompt if Stop arrives during the final async account verification (main turn)", () =>
    Effect.gen(function* () {
      const dir = (yield* tmpdirScoped()).path
      const sessions = yield* Session.Service
      const turn = yield* SessionAcpTurn.make
      const created = yield* sessions.create({
        title: "Stop during final verifyAccount (main turn)",
        location: { directory: AbsolutePath.make(dir) },
      })

      let prompts = 0
      let cancels = 0
      let verifyCalls = 0
      const finalVerifyEntered = yield* Deferred.make<void>()
      const cancelCalled = yield* Deferred.make<void>()
      const releaseFinalVerify = Promise.withResolvers<void>()

      const backend: AcpBackend.Descriptor = {
        ...antigravityBackend,
        loadTools: async () => antigravityTools,
        connect: async () => {
          const closed = Promise.withResolvers<void>()
          return {
            sessionId: "acp_stop_verify_turn",
            mcpServers: [],
            image: false,
            legacy: false,
            closed: closed.promise,
            close: async () => {
              closed.resolve()
            },
            cancel: async () => {
              cancels += 1
              await Effect.runPromise(Deferred.succeed(cancelCalled, undefined))
            },
            select: async () => {},
            prompt: async () => {
              prompts += 1
              return { stopReason: "end_turn" }
            },
          }
        },
      }

      const account: AcpBackend.Account = { key: "cred_a", env: { ...process.env, HOME: "/profiles/a" } }
      let interrupted = false
      const fiber = yield* Effect.forkChild(
        turn.run({
          backend,
          cwd: dir,
          sessionID: created.id,
          agent: Agent.ID.make("build"),
          model,
          modelID: "gemini-4-neon",
          account,
          interruption: () => (interrupted ? "user" : undefined),
          verifyAccount: () =>
            Effect.gen(function* () {
              verifyCalls += 1
              // 1-3: preparePeer, 4: final async check before startAssistant & synchronous prompt dispatch
              if (verifyCalls === 4) {
                yield* Deferred.succeed(finalVerifyEntered, undefined)
                yield* Effect.promise(() => releaseFinalVerify.promise)
              }
            }),
          prior: [],
          current: [userMessage("must not be sent after Stop")],
        }),
        { startImmediately: true },
      )

      yield* Deferred.await(finalVerifyEntered)
      interrupted = true
      const interruptFiber = yield* Effect.forkChild(Fiber.interrupt(fiber), { startImmediately: true })
      releaseFinalVerify.resolve()
      yield* Fiber.await(interruptFiber)
      const exit = yield* Fiber.await(fiber)
      expect(Exit.isFailure(exit)).toBe(true)
      expect(verifyCalls).toBe(4)
      expect(prompts).toBe(0)
    }),
  )

  it.live("does not send session/prompt if Stop arrives during the final async account verification (compaction)", () =>
    Effect.gen(function* () {
      const dir = (yield* tmpdirScoped()).path
      const sessions = yield* Session.Service
      const turn = yield* SessionAcpTurn.make
      const created = yield* sessions.create({
        title: "Stop during final verifyAccount (compaction)",
        location: { directory: AbsolutePath.make(dir) },
      })

      let prompts = 0
      let cancels = 0
      let verifyCalls = 0
      const finalVerifyEntered = yield* Deferred.make<void>()
      const cancelCalled = yield* Deferred.make<void>()
      const releaseFinalVerify = Promise.withResolvers<void>()

      const backend: AcpBackend.Descriptor = {
        ...antigravityBackend,
        loadTools: async () => antigravityTools,
        connect: async () => {
          const closed = Promise.withResolvers<void>()
          return {
            sessionId: "acp_stop_verify_compact",
            mcpServers: [],
            image: false,
            legacy: false,
            closed: closed.promise,
            close: async () => {
              closed.resolve()
            },
            cancel: async () => {
              cancels += 1
              await Effect.runPromise(Deferred.succeed(cancelCalled, undefined))
            },
            select: async () => {},
            prompt: async () => {
              prompts += 1
              return { stopReason: "end_turn" }
            },
          }
        },
      }

      const account: AcpBackend.Account = { key: "cred_a", env: { ...process.env, HOME: "/profiles/a" } }
      const fiber = yield* Effect.forkChild(
        turn.compact({
          backend,
          cwd: dir,
          sessionID: created.id,
          model,
          modelID: "gemini-4-neon",
          account,
          reason: "auto",
          history: [userMessage("prior conversation")],
          verifyAccount: () =>
            Effect.gen(function* () {
              verifyCalls += 1
              // 1-3: preparePeer, 4: final check right before peer.prompt in compact()
              if (verifyCalls === 4) {
                yield* Deferred.succeed(finalVerifyEntered, undefined)
                yield* Effect.promise(() => releaseFinalVerify.promise)
              }
            }),
        }),
        { startImmediately: true },
      )

      yield* Deferred.await(finalVerifyEntered)
      const interruptFiber = yield* Effect.forkChild(Fiber.interrupt(fiber), { startImmediately: true })
      yield* Deferred.await(cancelCalled)
      releaseFinalVerify.resolve()
      yield* Fiber.await(interruptFiber)
      const exit = yield* Fiber.await(fiber)
      expect(Exit.isFailure(exit)).toBe(true)
      expect(verifyCalls).toBe(4)
      expect(cancels).toBeGreaterThanOrEqual(1)
      expect(prompts).toBe(0)
    }),
  )

  it.live("serializes credential switches across two Credential.Service instances sharing an in-memory Database", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const database = yield* Database.Service
        expect(database.path).toBeUndefined()
        const firstCredentials = yield* Credential.Service
        const unusedFlock = Layer.succeed(
          EffectFlock.Service,
          EffectFlock.Service.of({
            acquire: () => Effect.die("unexpected flock.acquire for in-memory database"),
            withLock: (() => Effect.die("unexpected flock.withLock for in-memory database")) as never,
          }),
        )
        const secondContext = yield* Layer.build(Layer.fresh(Credential.layer).pipe(Layer.provide(unusedFlock)))
        const secondCredentials = Context.get(secondContext, Credential.Service)
        expect(secondCredentials).not.toBe(firstCredentials)

        const integrationID = Integration.ID.make(Provider.ID.antigravity)
        const credA = yield* firstCredentials.create({
          integrationID,
          label: "Account A",
          value: Credential.External.make({
            type: "external",
            methodID: METHOD_ID,
            metadata: { profile: "account-a" },
          }),
        })
        const credB = yield* firstCredentials.create({
          integrationID,
          label: "Account B",
          value: Credential.External.make({
            type: "external",
            methodID: METHOD_ID,
            metadata: { profile: "account-b" },
          }),
        })
        // list() orders by asc(active), so the active credential is last.
        expect((yield* firstCredentials.list(integrationID)).at(-1)?.id).toBe(credB.id)

        const lockEntered = yield* Deferred.make<void>()
        const releaseLock = yield* Deferred.make<void>()
        const holder = yield* Effect.forkChild(
          firstCredentials.lockSwitch!(
            integrationID,
            Effect.gen(function* () {
              yield* Deferred.succeed(lockEntered, undefined)
              yield* Deferred.await(releaseLock)
            }),
          ),
          { startImmediately: true },
        )
        yield* Deferred.await(lockEntered)

        let activated = false
        const switcher = yield* Effect.forkChild(
          secondCredentials.activate(credA.id).pipe(
            Effect.tap(() =>
              Effect.sync(() => {
                activated = true
              }),
            ),
          ),
          { startImmediately: true },
        )

        yield* Effect.sleep("30 millis")
        expect(activated).toBe(false)
        expect((yield* firstCredentials.list(integrationID)).at(-1)?.id).toBe(credB.id)

        yield* Deferred.succeed(releaseLock, undefined)
        yield* Fiber.await(holder)
        yield* Fiber.await(switcher)
        expect(activated).toBe(true)
        expect((yield* firstCredentials.list(integrationID)).at(-1)?.id).toBe(credA.id)
      }),
    ),
  )

  it.live("does not leak an in-memory lock permit when a waiter is interrupted during permit handover", () =>
    Effect.gen(function* () {
      const credentials = yield* Credential.Service
      const integrationID = Integration.ID.make(Provider.ID.antigravity)
      const credA = yield* credentials.create({
        integrationID,
        label: "Account A",
        value: Credential.External.make({ type: "external", methodID: METHOD_ID, metadata: { profile: "handover-a" } }),
      })
      const credB = yield* credentials.create({
        integrationID,
        label: "Account B",
        value: Credential.External.make({ type: "external", methodID: METHOD_ID, metadata: { profile: "handover-b" } }),
      })

      for (let round = 0; round < 10; round++) {
        const lockEntered = yield* Deferred.make<void>()
        const releaseLock = yield* Deferred.make<void>()
        const holder = yield* Effect.forkChild(
          credentials.lockSwitch!(
            integrationID,
            Effect.gen(function* () {
              yield* Deferred.succeed(lockEntered, undefined)
              yield* Deferred.await(releaseLock)
            }),
          ),
          { startImmediately: true },
        )
        yield* Deferred.await(lockEntered)

        const waiter = yield* Effect.forkChild(credentials.lockSwitch!(integrationID, Effect.sleep("5 millis")), {
          startImmediately: true,
        })
        yield* Effect.yieldNow

        // Race holder release against waiter interruption across immediate and yielded handover timings.
        yield* Deferred.succeed(releaseLock, undefined)
        if (round % 2 === 1) yield* Effect.yieldNow
        yield* Fiber.interrupt(waiter)
        yield* Fiber.await(holder)

        const target = round % 2 === 0 ? credA : credB
        yield* credentials.activate(target.id).pipe(Effect.timeout("1 second"))
        expect((yield* credentials.list(integrationID)).at(-1)?.id).toBe(target.id)
      }
    }),
  )

  it.live("shares the in-memory lock when Database.layerFromClient wraps the same SqlClient twice", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const sharedClient = yield* Layer.build(SqliteClient.layer({ filename: ":memory:", disableWAL: true }))
        const sharedClientLayer = Layer.succeedContext(sharedClient)
        const globalLayer = Layer.succeed(Global.Service, Global.make())
        const dbLayer1 = Layer.fresh(Database.layerFromClient).pipe(Layer.provide([sharedClientLayer, globalLayer]))
        const dbLayer2 = Layer.fresh(Database.layerFromClient).pipe(Layer.provide([sharedClientLayer, globalLayer]))

        const dbContext1 = yield* Layer.build(dbLayer1)
        const dbContext2 = yield* Layer.build(dbLayer2)
        const db1 = Context.get(dbContext1, Database.Service)
        const db2 = Context.get(dbContext2, Database.Service)
        expect(db1).not.toBe(db2)
        expect(db1.db).not.toBe(db2.db)
        expect(db1.db.$client).toBe(db2.db.$client)

        const unusedFlock = Layer.succeed(
          EffectFlock.Service,
          EffectFlock.Service.of({
            acquire: () => Effect.die("unexpected flock.acquire for in-memory database"),
            withLock: (() => Effect.die("unexpected flock.withLock for in-memory database")) as never,
          }),
        )
        const credContext1 = yield* Layer.build(
          Layer.fresh(Credential.layer).pipe(Layer.provide([Layer.succeed(Database.Service, db1), unusedFlock])),
        )
        const credContext2 = yield* Layer.build(
          Layer.fresh(Credential.layer).pipe(Layer.provide([Layer.succeed(Database.Service, db2), unusedFlock])),
        )
        const credService1 = Context.get(credContext1, Credential.Service)
        const credService2 = Context.get(credContext2, Credential.Service)
        expect(credService1).not.toBe(credService2)

        const integrationID = Integration.ID.make(Provider.ID.antigravity)
        const credA = yield* credService1.create({
          integrationID,
          label: "Wrapped Account A",
          value: Credential.External.make({
            type: "external",
            methodID: METHOD_ID,
            metadata: { profile: "wrapped-a" },
          }),
        })
        const credB = yield* credService1.create({
          integrationID,
          label: "Wrapped Account B",
          value: Credential.External.make({
            type: "external",
            methodID: METHOD_ID,
            metadata: { profile: "wrapped-b" },
          }),
        })
        expect((yield* credService1.list(integrationID)).at(-1)?.id).toBe(credB.id)

        const lockEntered = yield* Deferred.make<void>()
        const releaseLock = yield* Deferred.make<void>()
        const holder = yield* Effect.forkChild(
          credService1.lockSwitch!(
            integrationID,
            Effect.gen(function* () {
              yield* Deferred.succeed(lockEntered, undefined)
              yield* Deferred.await(releaseLock)
            }),
          ),
          { startImmediately: true },
        )
        yield* Deferred.await(lockEntered)

        let activated = false
        const switcher = yield* Effect.forkChild(
          credService2.activate(credA.id).pipe(
            Effect.tap(() =>
              Effect.sync(() => {
                activated = true
              }),
            ),
          ),
          { startImmediately: true },
        )

        yield* Effect.sleep("30 millis")
        expect(activated).toBe(false)
        expect((yield* credService1.list(integrationID)).at(-1)?.id).toBe(credB.id)

        yield* Deferred.succeed(releaseLock, undefined)
        yield* Fiber.await(holder)
        yield* Fiber.await(switcher)
        expect(activated).toBe(true)
        expect((yield* credService1.list(integrationID)).at(-1)?.id).toBe(credA.id)
      }),
    ),
  )
})

describe("Antigravity interactive OAuth login", () => {
  async function writeFakeAgy(dir: string) {
    const script = path.join(dir, "fake-agy.sh")
    await fs.writeFile(
      script,
      [
        "#!/bin/sh",
        'if [ "$1" = "login" ] && [ "$2" = "--no-browser" ]; then',
        '  echo "Open this URL in a browser to sign in with Google:"',
        '  echo "  https://accounts.google.com/o/oauth2/auth?state=test-state"',
        '  echo "Paste the authorization code (or full callback URL) and press Enter:"',
        "  IFS= read -r code",
        '  if [ "$code" != "valid-code" ]; then',
        '    echo "Error: invalid authorization code" >&2',
        "    exit 1",
        "  fi",
        '  printf "signed-in" > "$HOME/.agy-signed-in"',
        '  echo "Signed in as work@example.com"',
        "  exit 0",
        "fi",
        'if [ "$1" = "login" ] && [ "$2" = "--status" ]; then',
        '  if [ -f "$HOME/.agy-signed-in" ]; then',
        '    echo "Signed in as work@example.com"',
        "    exit 0",
        "  fi",
        '  echo "Error: not signed in" >&2',
        "  exit 1",
        "fi",
        "exit 1",
      ].join("\n"),
      { mode: 0o755 },
    )
    return script
  }

  test("waits for the URL boundary across arbitrary login output chunks", () => {
    const url = "https://accounts.google.com/o/oauth2/auth?state=abc&redirect_uri=xyz"
    for (let i = 1; i <= url.length; i++) expect(extractLoginUrl(url.slice(0, i))).toBeUndefined()
    expect(extractLoginUrl(url + "\r\nPaste code:")).toBe(url)
  })

  it.live(
    "spawns agy login --no-browser in an isolated HOME, exchanges the pasted code, and revokes managed dirs",
    Effect.fnUntraced(function* () {
      const dir = (yield* tmpdirScoped()).path
      const script = yield* Effect.promise(() => writeFakeAgy(dir))
      const rootDir = path.join(dir, "profiles")

      const attemptScope = yield* Scope.make()
      const auth = yield* authorizeAntigravityLogin({
        command: [script],
        rootDir,
        startTimeoutMs: 5_000,
        completeTimeoutMs: 5_000,
      }).pipe(Scope.provide(attemptScope))

      expect(auth.mode).toBe("code")
      expect(auth.url).toBe("https://accounts.google.com/o/oauth2/auth?state=test-state")

      const credential = yield* auth.callback("valid-code")
      yield* Scope.close(attemptScope, Exit.void)

      expect(credential.type).toBe("oauth")
      expect(credential.methodID).toBe(LOGIN_METHOD_ID)
      expect(credential.metadata?.managed).toBe(true)
      expect(credential.metadata?.email).toBe("work@example.com")
      const profileHome = String(credential.metadata?.home)
      expect(profileHome.startsWith(rootDir)).toBe(true)
      expect(yield* Effect.promise(() => fs.readFile(path.join(profileHome, ".agy-signed-in"), "utf8"))).toBe(
        "signed-in",
      )

      // Revoking a managed credential deletes its isolated profile directory.
      yield* revokeAntigravityLogin(credential, rootDir)
      expect(
        yield* Effect.promise(() =>
          fs.stat(profileHome).then(
            () => true,
            () => false,
          ),
        ),
      ).toBe(false)
    }),
  )

  it.live(
    "cleans up the isolated profile directory when login is cancelled or fails",
    Effect.fnUntraced(function* () {
      const dir = (yield* tmpdirScoped()).path
      const script = yield* Effect.promise(() => writeFakeAgy(dir))
      const rootDir = path.join(dir, "profiles")

      const cancelScope = yield* Scope.make()
      yield* authorizeAntigravityLogin({
        command: [script],
        rootDir,
        startTimeoutMs: 5_000,
      }).pipe(Scope.provide(cancelScope))
      expect((yield* Effect.promise(() => fs.readdir(rootDir))).length).toBe(1)
      yield* Scope.close(cancelScope, Exit.void)
      expect((yield* Effect.promise(() => fs.readdir(rootDir))).length).toBe(0)

      const failScope = yield* Scope.make()
      const auth = yield* authorizeAntigravityLogin({
        command: [script],
        rootDir,
        startTimeoutMs: 5_000,
        completeTimeoutMs: 5_000,
      }).pipe(Scope.provide(failScope))
      const exit = yield* auth.callback("bad-code").pipe(Effect.exit)
      yield* Scope.close(failScope, Exit.void)
      expect(Exit.isFailure(exit)).toBe(true)
      expect((yield* Effect.promise(() => fs.readdir(rootDir))).length).toBe(0)
    }),
  )
})
