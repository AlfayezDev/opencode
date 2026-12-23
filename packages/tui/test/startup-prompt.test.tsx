import { expect, test } from "bun:test"
import fs from "node:fs/promises"
import os from "node:os"
import path from "node:path"
import { createAppFixture } from "./fixture/app"
import { json } from "./fixture/tui-client"
import type { TuiInput } from "../src/app"
import { takeDraft } from "../src/component/prompt/draft-stash"

type SessionInput = { id?: string; location?: { directory: string } }

const location = {
  directory: "/tmp/opencode/packages/tui",
  project: { id: "project", directory: "/tmp/opencode", canonical: "/tmp/opencode" },
}

function sessionInfo(record: SessionInput) {
  return {
    ...record,
    location: record.location ?? { directory: location.directory },
    projectID: "project",
    cost: 0,
    tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
    time: { created: 0, updated: 0 },
  }
}

async function launch(args: TuiInput["args"]) {
  // Other app tests can leave a home draft in the process-wide stash, which a later home view would restore.
  takeDraft(undefined)
  const sessions: SessionInput[] = [{ id: "ses_resume" }]
  const prompts: { sessionID: string; text: string }[] = []
  const setup = await createAppFixture({
    args,
    config: { animations: false, keybinds: { "session.new": "f6" } },
    fetch: async (url, request) => {
      if (url.pathname === "/api/agent")
        return json({ location, data: [{ id: "build", mode: "primary", hidden: false, permissions: [] }] })
      if (url.pathname === "/api/provider") return json({ location, data: [{ id: "demo", name: "Demo" }] })
      if (url.pathname === "/api/model")
        return json({ location, data: [{ id: "model", providerID: "demo", name: "Demo Model", variants: [] }] })
      if (url.pathname === "/api/session" && request.method === "GET")
        return json({ data: sessions.map(sessionInfo), cursor: {} })
      if (url.pathname === "/api/session" && request.method === "POST") {
        const record: SessionInput = await request.json()
        sessions.push(record)
        return json({ data: sessionInfo(record) })
      }
      if (/^\/api\/session\/[^/]+\/prompt$/.test(url.pathname)) {
        const body: { text: string } = await request.json()
        prompts.push({ sessionID: url.pathname.split("/")[3] ?? "", text: body.text })
        return json({ data: {} })
      }
      if (/^\/api\/session\/[^/]+\/(message|inbox|permission)$/.test(url.pathname))
        return json({ data: [], cursor: {} })
      if (/^\/api\/session\/[^/]+\/(agent|model)$/.test(url.pathname)) return new Response(null, { status: 204 })
      if (/^\/api\/session\/[^/]+$/.test(url.pathname)) {
        const record = sessions.find((item) => item.id === url.pathname.split("/")[3])
        if (!record) return json({ message: "not found" }, { status: 404 })
        return json({ data: sessionInfo(record) })
      }
      return undefined
    },
  })
  return { setup, prompts }
}

test("a startup prompt sent to --session is not resubmitted by a later home view", async () => {
  const run = await launch({ sessionID: "ses_resume", prompt: "STARTUP_ONCE" })
  await using setup = run.setup

  await setup.ready
  await setup.waitForFrame(() => run.prompts.length === 1, { maxPasses: 120 })
  expect(run.prompts[0]).toEqual({ sessionID: "ses_resume", text: "STARTUP_ONCE" })

  setup.mockInput.pressKey("F6")
  await setup.waitForFrame((frame) => frame.includes("Demo Model") && !frame.includes("STARTUP_ONCE"))
  await setup.mockInput.typeText("NEXT_PROMPT")
  await setup.waitForFrame((frame) => frame.includes("NEXT_PROMPT"))
  setup.mockInput.pressEnter()
  await setup.waitForFrame(() => run.prompts.length === 2)
  expect(run.prompts[1]?.text).toBe("NEXT_PROMPT")
  expect(run.prompts[1]?.sessionID).not.toBe("ses_resume")
})

test("a home startup prompt is submitted once and not refilled by a later home view", async () => {
  const run = await launch({ prompt: "HOME_ONCE" })
  await using setup = run.setup

  await setup.ready
  await setup.waitForFrame(() => run.prompts.length === 1, { maxPasses: 120 })
  expect(run.prompts[0]?.text).toBe("HOME_ONCE")

  setup.mockInput.pressKey("F6")
  await setup.waitForFrame((frame) => frame.includes("Demo Model") && !frame.includes("HOME_ONCE"))
  await setup.mockInput.typeText("NEXT_PROMPT")
  await setup.waitForFrame((frame) => frame.includes("NEXT_PROMPT"))
  setup.mockInput.pressEnter()
  await setup.waitForFrame(() => run.prompts.length === 2)
  expect(run.prompts.map((item) => item.text)).toEqual(["HOME_ONCE", "NEXT_PROMPT"])
})

test("cold-start --prompt selects configured ACP in catalog order without waiting for config", async () => {
  const launchWithSlowConfig = async (args: TuiInput["args"]) => {
    takeDraft(undefined)
    const configGate = Promise.withResolvers<void>()
    const sessions: SessionInput[] = []
    const prompts: { sessionID: string; text: string; model?: { providerID: string; id: string } }[] = []
    const modelsBySession = new Map<string, { providerID: string; id: string }>()
    const setup = await createAppFixture({
      args,
      config: { animations: false },
      fetch: async (url, request) => {
        if (url.pathname === "/api/config") {
          await configGate.promise
          return json([
            {
              type: "document",
              info: {
                animations: false,
                providers: { "custom-acp": { acp: { command: ["custom-acp"] } } },
              },
            },
          ])
        }
        if (url.pathname === "/api/agent")
          return json({ location, data: [{ id: "build", mode: "primary", hidden: false, permissions: [] }] })
        if (url.pathname === "/api/provider")
          return json({
            location,
            data: [
              { id: "custom-acp", name: "Custom ACP", package: "" },
              { id: "demo", name: "Demo", package: "@ai-sdk/test" },
            ],
          })
        if (url.pathname === "/api/model")
          return json({
            location,
            data: [
              { id: "acp-model", providerID: "custom-acp", name: "ACP Model", variants: [] },
              { id: "model", providerID: "demo", name: "Demo Model", variants: [] },
            ],
          })
        if (url.pathname === "/api/session" && request.method === "POST") {
          const record: SessionInput & { model?: { providerID: string; id: string } } = await request.json()
          sessions.push(record)
          if (record.id && record.model) modelsBySession.set(record.id, record.model)
          return json({ data: sessionInfo(record) })
        }
        if (/^\/api\/session\/[^/]+\/model$/.test(url.pathname)) {
          const body: { model?: { providerID: string; id: string } } = await request.json()
          const id = url.pathname.split("/")[3] ?? ""
          if (body.model) modelsBySession.set(id, body.model)
          return new Response(null, { status: 204 })
        }
        if (/^\/api\/session\/[^/]+\/prompt$/.test(url.pathname)) {
          const body: { text: string } = await request.json()
          const sessionID = url.pathname.split("/")[3] ?? ""
          prompts.push({ sessionID, text: body.text, model: modelsBySession.get(sessionID) })
          return json({ data: {} })
        }
        if (/^\/api\/session\/[^/]+\/(message|inbox|permission)$/.test(url.pathname))
          return json({ data: [], cursor: {} })
        if (/^\/api\/session\/[^/]+\/agent$/.test(url.pathname)) return new Response(null, { status: 204 })
        if (/^\/api\/session\/[^/]+$/.test(url.pathname)) {
          const record = sessions.find((item) => item.id === url.pathname.split("/")[3])
          if (!record) return json({ message: "not found" }, { status: 404 })
          return json({ data: sessionInfo(record) })
        }
        return undefined
      },
    })
    return { setup, prompts, configGate }
  }

  // Cold-start fallback selects the first catalog model (custom-acp/acp-model) without waiting for config.
  const cold = await launchWithSlowConfig({ prompt: "COLD_START" })
  await using coldSetup = cold.setup
  await coldSetup.waitForFrame(() => cold.prompts.length === 1, { maxPasses: 120 })
  expect(cold.prompts[0]?.text).toBe("COLD_START")
  expect(cold.prompts[0]?.model).toEqual({ providerID: "custom-acp", id: "acp-model" })
  cold.configGate.resolve()

  // Explicit --model does not wait for config to arrive.
  const explicit = await launchWithSlowConfig({ prompt: "EXPLICIT_ACP", model: "custom-acp/acp-model" })
  await using explicitSetup = explicit.setup
  await explicitSetup.waitForFrame(() => explicit.prompts.length === 1, { maxPasses: 120 })
  expect(explicit.prompts[0]?.text).toBe("EXPLICIT_ACP")
  expect(explicit.prompts[0]?.model).toEqual({ providerID: "custom-acp", id: "acp-model" })
  explicit.configGate.resolve()
})

test("cold-start --prompt surfaces a config error instead of hanging, while recent preferences bypass config wait", async () => {
  const recentState = await fs.mkdtemp(path.join(os.tmpdir(), "tui-recent-state-"))
  try {
    await fs.writeFile(
      path.join(recentState, "model.json"),
      JSON.stringify({ recent: [{ providerID: "custom-acp", modelID: "acp-model" }], favorite: [], variant: {} }),
    )
    const configGate = Promise.withResolvers<void>()
    const recentPrompts: { sessionID: string; text: string; model?: { providerID: string; id: string } }[] = []
    const recentModels = new Map<string, { providerID: string; id: string }>()
    const recentSessions: SessionInput[] = []
    takeDraft(undefined)
    await using recentSetup = await createAppFixture({
      args: { prompt: "RECENT_ACP" },
      state: recentState,
      config: { animations: false },
      fetch: async (url, request) => {
        if (url.pathname === "/api/config") {
          await configGate.promise
          return json([])
        }
        if (url.pathname === "/api/agent")
          return json({ location, data: [{ id: "build", mode: "primary", hidden: false, permissions: [] }] })
        if (url.pathname === "/api/provider")
          return json({
            location,
            data: [
              { id: "custom-acp", name: "Custom ACP", package: "" },
              { id: "demo", name: "Demo", package: "@ai-sdk/test" },
            ],
          })
        if (url.pathname === "/api/model")
          return json({
            location,
            data: [
              { id: "acp-model", providerID: "custom-acp", name: "ACP Model", variants: [] },
              { id: "model", providerID: "demo", name: "Demo Model", variants: [] },
            ],
          })
        if (url.pathname === "/api/session" && request.method === "POST") {
          const record: SessionInput & { model?: { providerID: string; id: string } } = await request.json()
          recentSessions.push(record)
          if (record.id && record.model) recentModels.set(record.id, record.model)
          return json({ data: sessionInfo(record) })
        }
        if (/^\/api\/session\/[^/]+\/model$/.test(url.pathname)) {
          const body: { model?: { providerID: string; id: string } } = await request.json()
          const id = url.pathname.split("/")[3] ?? ""
          if (body.model) recentModels.set(id, body.model)
          return new Response(null, { status: 204 })
        }
        if (/^\/api\/session\/[^/]+\/prompt$/.test(url.pathname)) {
          const body: { text: string } = await request.json()
          const sessionID = url.pathname.split("/")[3] ?? ""
          recentPrompts.push({ sessionID, text: body.text, model: recentModels.get(sessionID) })
          return json({ data: {} })
        }
        if (/^\/api\/session\/[^/]+\/(message|inbox|permission)$/.test(url.pathname))
          return json({ data: [], cursor: {} })
        if (/^\/api\/session\/[^/]+\/agent$/.test(url.pathname)) return new Response(null, { status: 204 })
        if (/^\/api\/session\/[^/]+$/.test(url.pathname)) {
          const record = recentSessions.find((item) => item.id === url.pathname.split("/")[3])
          if (!record) return json({ message: "not found" }, { status: 404 })
          return json({ data: sessionInfo(record) })
        }
        return undefined
      },
    })
    await recentSetup.waitForFrame(() => recentPrompts.length === 1, { maxPasses: 120 })
    expect(recentPrompts[0]?.text).toBe("RECENT_ACP")
    expect(recentPrompts[0]?.model).toEqual({ providerID: "custom-acp", id: "acp-model" })
    configGate.resolve()
  } finally {
    await fs.rm(recentState, { recursive: true, force: true })
  }

  const failedPrompts: string[] = []
  takeDraft(undefined)
  await using failedSetup = await createAppFixture({
    args: { prompt: "FAIL_CONFIG" },
    config: { animations: false },
    fetch: async (url) => {
      if (url.pathname === "/api/config") return new Response("boom", { status: 500 })
      if (url.pathname === "/api/agent")
        return json({ location, data: [{ id: "build", mode: "primary", hidden: false, permissions: [] }] })
      if (url.pathname === "/api/provider")
        return json({ location, data: [{ id: "custom-acp", name: "Custom ACP", package: "" }] })
      if (url.pathname === "/api/model")
        return json({
          location,
          data: [],
        })
      if (/^\/api\/session\/[^/]+\/prompt$/.test(url.pathname)) {
        failedPrompts.push(url.pathname)
        return json({ data: {} })
      }
      return undefined
    },
  })
  await failedSetup.waitForFrame((frame) => frame.includes("Failed to load project configuration"), { maxPasses: 200 })
  expect(failedPrompts).toHaveLength(0)

  // A failure in a sibling endpoint (/api/skill) must not falsely mark /api/config failed or lock out --prompt.
  const slowConfigGate = Promise.withResolvers<void>()
  const siblingPrompts: { sessionID: string; text: string; model?: { providerID: string; id: string } }[] = []
  const siblingModels = new Map<string, { providerID: string; id: string }>()
  const siblingSessions: SessionInput[] = []
  takeDraft(undefined)
  await using siblingSetup = await createAppFixture({
    args: { prompt: "SIBLING_FAIL_OK" },
    config: { animations: false },
    fetch: async (url, request) => {
      if (url.pathname === "/api/skill") return new Response("skill boom", { status: 500 })
      if (url.pathname === "/api/config") {
        await slowConfigGate.promise
        return json([
          {
            type: "document",
            info: { animations: false, providers: { "custom-acp": { acp: { command: ["custom-acp"] } } } },
          },
        ])
      }
      if (url.pathname === "/api/agent")
        return json({ location, data: [{ id: "build", mode: "primary", hidden: false, permissions: [] }] })
      if (url.pathname === "/api/provider")
        return json({
          location,
          data: [
            { id: "custom-acp", name: "Custom ACP", package: "" },
            { id: "demo", name: "Demo", package: "@ai-sdk/test" },
          ],
        })
      if (url.pathname === "/api/model")
        return json({
          location,
          data: [
            { id: "acp-model", providerID: "custom-acp", name: "ACP Model", variants: [] },
            { id: "model", providerID: "demo", name: "Demo Model", variants: [] },
          ],
        })
      if (url.pathname === "/api/session" && request.method === "POST") {
        const record: SessionInput & { model?: { providerID: string; id: string } } = await request.json()
        siblingSessions.push(record)
        if (record.id && record.model) siblingModels.set(record.id, record.model)
        return json({ data: sessionInfo(record) })
      }
      if (/^\/api\/session\/[^/]+\/model$/.test(url.pathname)) {
        const body: { model?: { providerID: string; id: string } } = await request.json()
        const id = url.pathname.split("/")[3] ?? ""
        if (body.model) siblingModels.set(id, body.model)
        return new Response(null, { status: 204 })
      }
      if (/^\/api\/session\/[^/]+\/prompt$/.test(url.pathname)) {
        const body: { text: string } = await request.json()
        const sessionID = url.pathname.split("/")[3] ?? ""
        siblingPrompts.push({ sessionID, text: body.text, model: siblingModels.get(sessionID) })
        return json({ data: {} })
      }
      if (/^\/api\/session\/[^/]+\/(message|inbox|permission)$/.test(url.pathname))
        return json({ data: [], cursor: {} })
      if (/^\/api\/session\/[^/]+\/agent$/.test(url.pathname)) return new Response(null, { status: 204 })
      if (/^\/api\/session\/[^/]+$/.test(url.pathname)) {
        const record = siblingSessions.find((item) => item.id === url.pathname.split("/")[3])
        if (!record) return json({ message: "not found" }, { status: 404 })
        return json({ data: sessionInfo(record) })
      }
      return undefined
    },
  })
  await siblingSetup.waitForFrame(() => siblingPrompts.length === 1, { maxPasses: 120 })
  expect(siblingPrompts[0]?.text).toBe("SIBLING_FAIL_OK")
  expect(siblingPrompts[0]?.model).toEqual({ providerID: "custom-acp", id: "acp-model" })
  slowConfigGate.resolve()
})

test("restoring a historical session with a legacy Antigravity effort ID preserves effort on submit and rejects invalid IDs", async () => {
  takeDraft(undefined)
  const committedModels: Array<{ providerID: string; id: string; variant?: string }> = []
  const submittedPrompts: Array<{ sessionID: string; text: string }> = []
  const sessions: Array<SessionInput & { model?: { providerID: string; id: string; variant?: string } }> = [
    { id: "ses_legacy_agy", model: { providerID: "antigravity", id: "gemini-3.5-pro-high" } },
    { id: "ses_wrong_provider", model: { providerID: "demo", id: "gemini-3.5-pro-high" } },
  ]
  await using setup = await createAppFixture({
    args: { sessionID: "ses_legacy_agy", prompt: "LEGACY_EFFORT_SUBMIT" },
    config: { animations: false },
    fetch: async (url, request) => {
      if (url.pathname === "/api/config") return json([])
      if (url.pathname === "/api/agent")
        return json({ location, data: [{ id: "build", mode: "primary", hidden: false, permissions: [] }] })
      if (url.pathname === "/api/provider")
        return json({
          location,
          data: [
            { id: "antigravity", name: "Antigravity", package: "" },
            { id: "demo", name: "Demo", package: "@ai-sdk/test" },
          ],
        })
      if (url.pathname === "/api/model")
        return json({
          location,
          data: [
            {
              id: "gemini-3.5-pro",
              modelID: "gemini-3.5-pro-high",
              providerID: "antigravity",
              name: "Gemini 3.5 Pro",
              variants: [
                { id: "high", settings: { acpModelID: "gemini-3.5-pro-high" } },
                { id: "low", settings: { acpModelID: "gemini-3.5-pro-low" } },
              ],
            },
            { id: "demo-1", providerID: "demo", name: "Demo 1", variants: [] },
          ],
        })
      if (/^\/api\/session\/[^/]+\/model$/.test(url.pathname)) {
        const body: { model?: { providerID: string; id: string; variant?: string } } = await request.json()
        if (body.model) committedModels.push(body.model)
        return new Response(null, { status: 204 })
      }
      if (/^\/api\/session\/[^/]+\/prompt$/.test(url.pathname)) {
        const body: { text: string } = await request.json()
        submittedPrompts.push({ sessionID: url.pathname.split("/")[3] ?? "", text: body.text })
        return json({ data: {} })
      }
      if (/^\/api\/session\/[^/]+\/(message|inbox|permission)$/.test(url.pathname))
        return json({ data: [], cursor: {} })
      if (/^\/api\/session\/[^/]+\/agent$/.test(url.pathname)) return new Response(null, { status: 204 })
      if (/^\/api\/session\/[^/]+$/.test(url.pathname)) {
        const record = sessions.find((item) => item.id === url.pathname.split("/")[3])
        if (!record) return json({ message: "not found" }, { status: 404 })
        return json({ data: sessionInfo(record) })
      }
      return undefined
    },
  })
  await setup.ready
  await setup.waitForFrame(() => submittedPrompts.length === 1, { maxPasses: 120 })
  expect(submittedPrompts[0]).toEqual({ sessionID: "ses_legacy_agy", text: "LEGACY_EFFORT_SUBMIT" })
  expect(committedModels.at(-1)).toEqual({
    providerID: "antigravity",
    id: "gemini-3.5-pro",
    variant: "high",
  })

  // Unrelated provider with the same legacy ID must NOT be accepted.
  const wrongPrompts: string[] = []
  takeDraft(undefined)
  await using wrongSetup = await createAppFixture({
    args: { sessionID: "ses_wrong_provider", prompt: "SHOULD_BLOCK" },
    config: { animations: false },
    fetch: async (url) => {
      if (url.pathname === "/api/config") return json([])
      if (url.pathname === "/api/agent")
        return json({ location, data: [{ id: "build", mode: "primary", hidden: false, permissions: [] }] })
      if (url.pathname === "/api/provider")
        return json({
          location,
          data: [
            { id: "antigravity", name: "Antigravity", package: "" },
            { id: "demo", name: "Demo", package: "@ai-sdk/test" },
          ],
        })
      if (url.pathname === "/api/model")
        return json({
          location,
          data: [
            {
              id: "gemini-3.5-pro",
              modelID: "gemini-3.5-pro-high",
              providerID: "antigravity",
              name: "Gemini 3.5 Pro",
              variants: [{ id: "high", settings: { acpModelID: "gemini-3.5-pro-high" } }],
            },
            { id: "demo-1", providerID: "demo", name: "Demo 1", variants: [] },
          ],
        })
      if (/^\/api\/session\/[^/]+\/prompt$/.test(url.pathname)) {
        wrongPrompts.push(url.pathname)
        return json({ data: {} })
      }
      if (/^\/api\/session\/[^/]+\/(message|inbox|permission)$/.test(url.pathname))
        return json({ data: [], cursor: {} })
      if (/^\/api\/session\/[^/]+$/.test(url.pathname)) {
        const record = sessions.find((item) => item.id === url.pathname.split("/")[3])
        if (!record) return json({ message: "not found" }, { status: 404 })
        return json({ data: sessionInfo(record) })
      }
      return undefined
    },
  })
  await wrongSetup.ready
  await wrongSetup.waitForFrame((frame) => frame.includes("Model unavailable"), { maxPasses: 120 })
  expect(wrongPrompts).toHaveLength(0)
})

test("new-session --model, configured default, agent model, and recent resolve legacy Antigravity effort IDs", async () => {
  const runNewSession = async (options: {
    readonly args: TuiInput["args"]
    readonly configModel?: string
    readonly agentModel?: { providerID: string; id: string; variant?: string }
    readonly recent?: Array<{ providerID: string; modelID: string }>
    readonly variant?: Record<string, string>
  }) => {
    takeDraft(undefined)
    const stateDir = await fs.mkdtemp(path.join(os.tmpdir(), "tui-legacy-new-"))
    try {
      if (options.recent || options.variant) {
        await fs.writeFile(
          path.join(stateDir, "model.json"),
          JSON.stringify({ recent: options.recent ?? [], favorite: [], variant: options.variant ?? {} }),
        )
      }
      const sessions: SessionInput[] = []
      const modelsBySession = new Map<string, { providerID: string; id: string; variant?: string }>()
      const prompts: Array<{
        sessionID: string
        text: string
        model?: { providerID: string; id: string; variant?: string }
      }> = []
      await using setup = await createAppFixture({
        args: options.args,
        state: stateDir,
        config: { animations: false },
        fetch: async (url, request) => {
          if (url.pathname === "/api/config")
            return json([
              {
                type: "document",
                info: { animations: false, ...(options.configModel ? { model: options.configModel } : {}) },
              },
            ])
          if (url.pathname === "/api/agent")
            return json({
              location,
              data: [
                {
                  id: "build",
                  mode: "primary",
                  hidden: false,
                  permissions: [],
                  ...(options.agentModel ? { model: options.agentModel } : {}),
                },
              ],
            })
          if (url.pathname === "/api/provider")
            return json({
              location,
              data: [
                { id: "antigravity", name: "Antigravity", package: "" },
                { id: "demo", name: "Demo", package: "@ai-sdk/test" },
              ],
            })
          if (url.pathname === "/api/model")
            return json({
              location,
              data: [
                {
                  id: "gemini-3.5-pro",
                  modelID: "gemini-3.5-pro-high",
                  providerID: "antigravity",
                  name: "Gemini 3.5 Pro",
                  variants: [
                    { id: "high", settings: { acpModelID: "gemini-3.5-pro-high" } },
                    { id: "low", settings: { acpModelID: "gemini-3.5-pro-low" } },
                  ],
                },
                { id: "demo-1", providerID: "demo", name: "Demo 1", variants: [] },
              ],
            })
          if (url.pathname === "/api/session" && request.method === "POST") {
            const record: SessionInput & { model?: { providerID: string; id: string; variant?: string } } =
              await request.json()
            sessions.push(record)
            if (record.id && record.model) modelsBySession.set(record.id, record.model)
            return json({ data: sessionInfo(record) })
          }
          if (/^\/api\/session\/[^/]+\/model$/.test(url.pathname)) {
            const body: { model?: { providerID: string; id: string; variant?: string } } = await request.json()
            const id = url.pathname.split("/")[3] ?? ""
            if (body.model) modelsBySession.set(id, body.model)
            return new Response(null, { status: 204 })
          }
          if (/^\/api\/session\/[^/]+\/prompt$/.test(url.pathname)) {
            const body: { text: string } = await request.json()
            const sessionID = url.pathname.split("/")[3] ?? ""
            prompts.push({ sessionID, text: body.text, model: modelsBySession.get(sessionID) })
            return json({ data: {} })
          }
          if (/^\/api\/session\/[^/]+\/(message|inbox|permission)$/.test(url.pathname))
            return json({ data: [], cursor: {} })
          if (/^\/api\/session\/[^/]+\/agent$/.test(url.pathname)) return new Response(null, { status: 204 })
          if (/^\/api\/session\/[^/]+$/.test(url.pathname)) {
            const record = sessions.find((item) => item.id === url.pathname.split("/")[3])
            if (!record) return json({ message: "not found" }, { status: 404 })
            return json({ data: sessionInfo(record) })
          }
          return undefined
        },
      })
      await setup.waitForFrame(() => prompts.length === 1, { maxPasses: 120 })
      return prompts[0]?.model
    } finally {
      await fs.rm(stateDir, { recursive: true, force: true })
    }
  }

  const expected = { providerID: "antigravity", id: "gemini-3.5-pro", variant: "low" }
  expect(await runNewSession({ args: { prompt: "BY_FLAG", model: "antigravity/gemini-3.5-pro-low" } })).toEqual(
    expected,
  )
  expect(await runNewSession({ args: { prompt: "BY_CFG" }, configModel: "antigravity/gemini-3.5-pro-low" })).toEqual(
    expected,
  )
  expect(
    await runNewSession({
      args: { prompt: "BY_AGENT" },
      agentModel: { providerID: "antigravity", id: "gemini-3.5-pro-low" },
    }),
  ).toEqual(expected)
  expect(
    await runNewSession({
      args: { prompt: "BY_RECENT" },
      recent: [{ providerID: "antigravity", modelID: "gemini-3.5-pro-low" }],
    }),
  ).toEqual(expected)
  // Explicit --model beats a conflicting agent.model on Home startup.
  expect(
    await runNewSession({
      args: { prompt: "FLAG_WINS", model: "antigravity/gemini-3.5-pro-low" },
      agentModel: { providerID: "demo", id: "demo-1" },
    }),
  ).toEqual(expected)
  // Obsolete/delisted agent.model.variant is stripped against current catalog instead of submitted.
  const obsoleteSubmitted = await runNewSession({
    args: { prompt: "OBSOLETE_VARIANT" },
    agentModel: { providerID: "antigravity", id: "gemini-3.5-pro", variant: "obsolete" },
  })
  expect(obsoleteSubmitted?.providerID).toBe("antigravity")
  expect(obsoleteSubmitted?.id).toBe("gemini-3.5-pro")
  expect(obsoleteSubmitted?.variant).toBeUndefined()
  // Canonical agent.model.variant ("low") is a default: saved preference ("high" or explicit "default") wins.
  const prefHigh = await runNewSession({
    args: { prompt: "PREF_HIGH_WINS" },
    agentModel: { providerID: "antigravity", id: "gemini-3.5-pro", variant: "low" },
    variant: { "antigravity/gemini-3.5-pro": "high" },
  })
  expect(prefHigh).toEqual({ providerID: "antigravity", id: "gemini-3.5-pro", variant: "high" })
  const prefDefault = await runNewSession({
    args: { prompt: "PREF_DEFAULT_WINS" },
    agentModel: { providerID: "antigravity", id: "gemini-3.5-pro", variant: "low" },
    variant: { "antigravity/gemini-3.5-pro": "default" },
  })
  expect(prefDefault?.providerID).toBe("antigravity")
  expect(prefDefault?.id).toBe("gemini-3.5-pro")
  expect(prefDefault?.variant).toBeUndefined()
})

test("Home manual effort override beats startup low alias and session without durable model preserves startup effort", async () => {
  const { renderLocal, model, session } = await import("./fixture/local")
  const agyModel = {
    ...model("gemini-3.5-pro", ["high", "low"]),
    providerID: "antigravity",
    modelID: "gemini-3.5-pro-high",
    variants: [
      { id: "high", settings: { acpModelID: "gemini-3.5-pro-high" } },
      { id: "low", settings: { acpModelID: "gemini-3.5-pro-low" } },
    ],
  }
  const agyProvider = [{ id: "antigravity", name: "Antigravity", activation: "enabled", package: "" }]

  // 1. Startup with --model ...-low and stale saved preference "high":
  //    Home starts at "low", entering a session without durable model preserves "low",
  //    and manually switching effort to "high" on Home actually sets "high".
  await using setup = await renderLocal({
    args: { model: "antigravity/gemini-3.5-pro-low" },
    models: [agyModel, { ...model("demo-1"), providerID: "demo" }],
    sessions: [session("ses_nodurable")],
    preferences: { variant: { "antigravity/gemini-3.5-pro": "high" } },
    fetch: (url) =>
      url.pathname === "/api/provider"
        ? json({ location: { directory: url.searchParams.get("location[directory]") }, data: agyProvider })
        : undefined,
  })
  expect(setup.local.model.current()).toEqual({ providerID: "antigravity", modelID: "gemini-3.5-pro" })
  expect(setup.local.model.variant.selected()).toBe("low")

  setup.route.navigate({ type: "session", sessionID: "ses_nodurable" })
  expect(setup.local.model.variant.selected()).toBe("low")

  setup.route.navigate({ type: "home" })
  setup.local.model.variant.set("high")
  expect(setup.local.model.variant.selected()).toBe("high")
})

test("explicit newSessionID takes precedence over --continue for a startup prompt", async () => {
  const run = await launch({ continue: true, newSessionID: "ses_requested", prompt: "EXPLICIT_NEW" })
  await using setup = run.setup

  await setup.ready
  await setup.waitForFrame(() => run.prompts.length === 1, { maxPasses: 120 })
  expect(run.prompts).toEqual([{ sessionID: "ses_requested", text: "EXPLICIT_NEW" }])
})
