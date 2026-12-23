import { describe, expect, test } from "bun:test"
import { DateTime, Deferred, Effect, Fiber, Layer, Stream } from "effect"
import fs from "node:fs/promises"
import path from "node:path"
import { Bus } from "../src/bus.js"
import { Flag } from "../src/flag.js"
import {
  AntigravityPlugin,
  probeContextLimits,
  resolveDiscoveryTarget,
  type UsageProbe,
} from "../src/plugin/provider/antigravity/index.js"
import {
  effectiveContextLimit,
  hydrateContextLimit,
  recordContextLimit,
  registerContextLimitReloader,
} from "../src/plugin/provider/antigravity/models.js"
import { LOGIN_METHOD_ID, METHOD_ID } from "../src/plugin/provider/antigravity/profile.js"
import { SessionRunnerLLM } from "../src/session/runner/llm.js"
import { SessionMessage } from "../src/session/message.js"
import { Credential } from "@opencode/schema/credential"
import { IntegrationMethodID } from "@opencode/schema/integration-id"
import { Model } from "@opencode/schema/model"
import { Provider } from "@opencode/schema/provider"
import { Agent } from "@opencode/schema/agent"
import { withEnv } from "./fixture/env.js"
import { tmpdirScoped } from "./fixture/tmpdir.js"
import { it } from "./lib/effect"

function makeUsageProbe() {
  let current: number | undefined
  let seq = 0
  let notify: (() => void) | undefined
  const probe: UsageProbe = {
    current: () => current,
    seq: () => seq,
    wait: (afterSeq, ms, signal) => {
      if (seq > afterSeq || signal.aborted) return Promise.resolve()
      return new Promise<void>((resolve) => {
        const done = () => {
          clearTimeout(timer)
          signal.removeEventListener("abort", done)
          if (notify === done) notify = undefined
          resolve()
        }
        notify = done
        signal.addEventListener("abort", done, { once: true })
        const timer = setTimeout(done, ms)
      })
    },
  }
  return {
    probe,
    emit(size: number) {
      current = size
      seq++
      notify?.()
    },
  }
}

describe("ACP discovery context-limit probing", () => {
  it.effect("keeps a live limit observed while storage hydration is outstanding", () =>
    Effect.gen(function* () {
      const model = "model-a"
      const directory = "/context-limit-hydration"
      const limits = new Map([[model, { size: 111 }]])
      const reloaded: number[] = []
      const read = yield* Deferred.make<void>()
      const stored = yield* Deferred.make<number>()
      yield* Effect.acquireRelease(
        Effect.sync(() =>
          registerContextLimitReloader(directory, limits, (_, size) => Effect.sync(() => void reloaded.push(size))),
        ),
        (unregister) => Effect.sync(unregister),
      )
      const hydration = yield* hydrateContextLimit(
        limits,
        model,
        Deferred.succeed(read, undefined).pipe(Effect.andThen(Deferred.await(stored))),
      ).pipe(Effect.forkScoped)
      yield* Deferred.await(read)
      yield* recordContextLimit(directory, model, 222)
      yield* Deferred.succeed(stored, 111)
      expect(yield* Fiber.join(hydration)).toBe(false)
      expect(yield* hydrateContextLimit(limits, model, Effect.succeed(111))).toBe(false)
      expect(limits.get(model)?.size).toBe(222)
      expect(reloaded).toEqual([222])
      expect(yield* hydrateContextLimit(limits, "model-b", Effect.succeed(333))).toBe(true)
      expect(limits.get("model-b")?.size).toBe(333)
    }),
  )

  test("times out a hanging select, closes the peer, stops further RPCs, and returns partial limits", async () => {
    const usage = makeUsageProbe()
    usage.emit(1_048_576)
    const selected: string[] = []
    let closed = 0
    const agent = {
      select: (id: string) => {
        selected.push(id)
        if (id === "model-hang") return new Promise<void>(() => {})
        return Promise.resolve()
      },
      close: async () => {
        closed++
      },
    }
    const limits = await probeContextLimits(
      agent,
      [
        { id: "a", modelID: "model-a" },
        { id: "hang", modelID: "model-hang" },
        { id: "after", modelID: "model-after" },
      ],
      usage.probe,
      new AbortController().signal,
      { initialMs: 10, modelMs: 10, timeoutMs: 40 },
    )
    expect(limits).toEqual({ a: 1_048_576 })
    expect(selected).toEqual(["model-a", "model-hang"])
    expect(closed).toBe(1)
  })

  test("propagates external cancellation, closes the peer, and stops further select RPCs", async () => {
    const usage = makeUsageProbe()
    usage.emit(1_048_576)
    const selected: string[] = []
    let closed = 0
    const controller = new AbortController()
    const agent = {
      select: (id: string) => {
        selected.push(id)
        if (id === "model-hang") {
          setTimeout(() => controller.abort(new Error("plugin stopped")), 15)
          return new Promise<void>(() => {})
        }
        return Promise.resolve()
      },
      close: async () => {
        closed++
      },
    }
    await expect(
      probeContextLimits(
        agent,
        [
          { id: "a", modelID: "model-a" },
          { id: "hang", modelID: "model-hang" },
          { id: "after", modelID: "model-after" },
        ],
        usage.probe,
        controller.signal,
        { initialMs: 10, modelMs: 10, timeoutMs: 500 },
      ),
    ).rejects.toThrow("plugin stopped")
    expect(selected).toEqual(["model-a", "model-hang"])
    expect(closed).toBe(1)
  })

  test("demonstrates best-effort attribution when a late usage_update arrives during the next model", async () => {
    // ACP usage_update carries no modelId, so a notification delayed past modelMs can be
    // attributed to the following model. Real turn usage_update values stay authoritative
    // and are stored separately so discovery probing never overwrites verified limits.
    const usage = makeUsageProbe()
    usage.emit(1_048_576)
    const agent = {
      select: async (id: string) => {
        if (id === "model-b") {
          setTimeout(() => usage.emit(1_000_000), 30)
        }
      },
      close: async () => {},
    }
    const limits = await probeContextLimits(
      agent,
      [
        { id: "a", modelID: "model-a" },
        { id: "b", modelID: "model-b" },
        { id: "c", modelID: "model-c" },
      ],
      usage.probe,
      new AbortController().signal,
      { initialMs: 10, modelMs: 15, timeoutMs: 500 },
    )
    expect(limits).toEqual({ a: 1_048_576, b: 1_048_576, c: 1_000_000 })
  })

  test("caps published Antigravity context limits to effective compaction ceilings", () => {
    expect(effectiveContextLimit("gemini-4-neon", 1_048_576)).toBe(512_000)
    expect(effectiveContextLimit("gemini-4-carbon", 1_048_576)).toBe(512_000)
    expect(effectiveContextLimit("gemini-4-hydrogen-high", 1_048_576)).toBe(512_000)
    expect(effectiveContextLimit("gemini-pro-orchestrator", 1_048_576)).toBe(512_000)
    expect(effectiveContextLimit("gemini-pro-orchestrator-neon", 1_048_576)).toBe(512_000)
    expect(effectiveContextLimit("claude-opus-5-5", 1_000_000)).toBe(840_000)
    expect(effectiveContextLimit("claude-sonnet-5-5-high", 1_000_000)).toBe(840_000)
    expect(effectiveContextLimit("gemini-4-neon", 256_000)).toBe(256_000)
    expect(effectiveContextLimit("future-model", 1_048_576)).toBe(1_048_576)
    expect(effectiveContextLimit("gemini-4-neon", 0)).toBe(0)
  })

  test("triggers ACP auto-compaction against configured model limits when smaller than usage_update.size", () => {
    const messages = [
      {
        id: SessionMessage.ID.make("msg_1"),
        type: "assistant",
        agent: Agent.ID.make("build"),
        model: { providerID: Provider.ID.make("antigravity"), id: Model.ID.make("gemini-4-neon") },
        content: [],
        time: { created: DateTime.makeUnsafe(1), completed: DateTime.makeUnsafe(2) },
        native: {
          acpBackend: "antigravity",
          acp: { contextSize: 1_048_576, contextUsed: 490_000 },
        },
      } satisfies SessionMessage.Info,
    ]
    const ceiling = (size: number) => Math.floor(size * 0.9)
    expect(SessionRunnerLLM.shouldAutoCompactAcp(messages, "antigravity", ceiling, 512_000)).toBe(true)
    expect(SessionRunnerLLM.shouldAutoCompactAcp(messages, "antigravity", ceiling, 1_048_576)).toBe(false)
    expect(SessionRunnerLLM.shouldAutoCompactAcp(messages, "antigravity", ceiling, 0)).toBe(false)
    const smallWindow = [
      {
        ...messages[0],
        native: {
          acpBackend: "antigravity",
          acp: { contextSize: 200_000, contextUsed: 190_000 },
        },
      } satisfies SessionMessage.Info,
    ]
    expect(SessionRunnerLLM.shouldAutoCompactAcp(smallWindow, "antigravity", ceiling, 1_048_576)).toBe(true)
  })

  test("marks selected Antigravity credential unavailable when unresolvable or incompatible", () => {
    const conn = { type: "credential" as const, id: "cred_selected" }
    expect(resolveDiscoveryTarget(conn, undefined)).toEqual({ unavailable: true })
    expect(
      resolveDiscoveryTarget(conn, {
        type: "key",
        key: "sk-test",
      }),
    ).toEqual({ unavailable: true })
    expect(
      resolveDiscoveryTarget(conn, {
        type: "oauth",
        methodID: IntegrationMethodID.make("other-oauth"),
        access: "tok",
        refresh: "ref",
        expires: 0,
      }),
    ).toEqual({ unavailable: true })
    expect(
      resolveDiscoveryTarget(conn, {
        type: "oauth",
        methodID: LOGIN_METHOD_ID,
        access: "tok",
        refresh: "ref",
        expires: 0,
      }),
    ).toEqual({ unavailable: true })
    expect(
      resolveDiscoveryTarget(conn, {
        type: "oauth",
        methodID: LOGIN_METHOD_ID,
        access: "tok",
        refresh: "ref",
        expires: 0,
        metadata: { home: "   " },
      }),
    ).toEqual({ unavailable: true })
    const valid = resolveDiscoveryTarget(conn, {
      type: "external",
      methodID: METHOD_ID,
      metadata: { home: "/tmp/agy-profile-a" },
    })
    expect(valid.unavailable).toBe(false)
    if (!valid.unavailable) {
      expect(valid.home).toBe(path.resolve("/tmp/agy-profile-a"))
      expect(valid.env?.HOME).toBe(path.resolve("/tmp/agy-profile-a"))
    }
    for (const home of ["relative-home", path.resolve("/tmp/agy-profile-b")]) {
      expect(
        resolveDiscoveryTarget(conn, {
          type: "oauth",
          methodID: LOGIN_METHOD_ID,
          access: "tok",
          refresh: "ref",
          expires: 0,
          metadata: { home, managed: true },
        }),
      ).toEqual({ unavailable: true })
    }
    expect(resolveDiscoveryTarget(undefined, undefined)).toEqual({
      unavailable: false,
      home: undefined,
      env: undefined,
    })
  })

  it.live(
    "does not spawn agy with default HOME when selected credential fails to resolve or has incompatible type",
    () =>
      Effect.gen(function* () {
        const dir = (yield* tmpdirScoped()).path
        const binDir = path.join(dir, "bin")
        const marker = path.join(dir, "agy-spawned")
        yield* Effect.promise(async () => {
          await fs.mkdir(binDir, { recursive: true })
          await fs.writeFile(path.join(binDir, "agy"), `#!/bin/sh\necho spawned > "${marker}"\nexit 1\n`, {
            mode: 0o755,
          })
        })

        const runCase = (resolve: () => Effect.Effect<Credential.Value | undefined, Error>) =>
          Effect.gen(function* () {
            const statusReported = yield* Deferred.make<{ status: string; message: string } | undefined>()
            let reloads = 0
            const activeConn = { type: "credential" as const, id: Credential.ID.make("cred_broken") }
            const ctx = {
              location: { directory: dir },
              storage: {
                get: () => Effect.succeed(undefined),
                set: () => Effect.void,
              },
              integration: {
                transform: () => Effect.void,
                connection: {
                  active: () => Effect.succeed(activeConn),
                  resolve: () => resolve(),
                  status: (input: { status?: { status: string; message: string } }) =>
                    Deferred.succeed(statusReported, input.status).pipe(Effect.asVoid),
                },
              },
              provider: {
                transform: () => Effect.void,
                reload: () =>
                  Effect.sync(() => {
                    reloads += 1
                  }),
              },
            }
            const layers = Layer.mergeAll(
              Layer.succeed(Flag.Service, Flag.Service.of({ enabled: () => Effect.succeed(true) } as never)),
              Layer.succeed(Bus.Service, Bus.Service.of({ subscribe: () => Stream.empty } as never)),
            )
            const status = yield* Effect.gen(function* () {
              yield* AntigravityPlugin.effect(ctx as never)
              return yield* Deferred.await(statusReported)
            }).pipe(Effect.scoped, Effect.provide(layers))
            expect(status).toEqual({
              status: "needs_auth",
              message: "Selected Antigravity account is unavailable.",
            })
            expect(reloads).toBe(0)
            const spawned = yield* Effect.promise(() =>
              fs.stat(marker).then(
                () => true,
                () => false,
              ),
            )
            expect(spawned).toBe(false)
          })

        yield* withEnv({ PATH: `${binDir}${path.delimiter}${process.env.PATH ?? ""}` }, () =>
          Effect.gen(function* () {
            // Case 1: credential resolution fails (e.g. keychain locked)
            yield* runCase(() => Effect.fail(new Error("keychain locked")))
            // Case 2: credential resolves to an incompatible type
            yield* runCase(() =>
              Effect.succeed({
                type: "key",
                key: "sk-wrong",
              }),
            )
            // Case 3: managed Antigravity OAuth credential missing metadata.home
            yield* runCase(() =>
              Effect.succeed({
                type: "oauth",
                methodID: LOGIN_METHOD_ID,
                access: "",
                refresh: "",
                expires: 0,
                metadata: { managed: true },
              }),
            )
          }),
        )
      }),
  )
})
