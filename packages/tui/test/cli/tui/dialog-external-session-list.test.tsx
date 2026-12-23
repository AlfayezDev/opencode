/** @jsxImportSource @opentui/solid */
import { expect, test } from "bun:test"
import { testRender } from "@opentui/solid"
import { onMount } from "solid-js"
import { DialogExternalSessionList } from "../../../src/component/dialog-external-session-list"
import { DialogSessionList } from "../../../src/component/dialog-session-list"
import { ConfigProvider } from "../../../src/config"
import { ArgsProvider } from "../../../src/context/args"
import { ClientProvider } from "../../../src/context/client"
import { DataProvider } from "../../../src/context/data"
import { Keymap } from "../../../src/context/keymap"
import { LocalProvider } from "../../../src/context/local"
import { LocationProvider } from "../../../src/context/location"
import { PermissionProvider } from "../../../src/context/permission"
import { RouteProvider, useRoute } from "../../../src/context/route"
import { TuiAppProvider } from "../../../src/context/runtime"
import { SessionTabsProvider } from "../../../src/context/session-tabs"
import { StorageProvider, useStorage } from "../../../src/context/storage"
import { ThemeProvider } from "../../../src/context/theme"
import { DialogProvider, useDialog } from "../../../src/ui/dialog"
import { ToastProvider } from "../../../src/ui/toast"
import { createApi, createEventStream, createFetch, json } from "../../fixture/tui-client"
import { emptyThemeSource, tmpdir } from "../../fixture/fixture"
import { TestTuiContexts } from "../../fixture/tui-environment"
import { createTuiResolvedConfig } from "../../fixture/tui-runtime"

async function waitFor(fn: () => boolean, timeoutMs = 3000) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (fn()) return
    await Bun.sleep(15)
  }
  throw new Error("Timed out waiting for condition")
}

async function mountDialog(
  handler: Parameters<typeof createFetch>[0],
  initial: () => any,
  size: { width: number; height: number } = { width: 100, height: 30 },
  experimental: Record<string, boolean> = { acp_external_sessions: true },
) {
  const events = createEventStream()
  const calls = createFetch(handler, events)
  const dir = process.cwd()
  const temporary = await tmpdir()
  let currentRoute!: ReturnType<typeof useRoute>
  let currentDialog!: ReturnType<typeof useDialog>
  let storage!: ReturnType<typeof useStorage>

  function Probe() {
    const dialog = useDialog()
    currentDialog = dialog
    currentRoute = useRoute()
    storage = useStorage()
    onMount(() => {
      dialog.replace(initial)
    })
    return null
  }

  const app = await testRender(
    () => (
      <TestTuiContexts paths={{ state: temporary.path }}>
        <TuiAppProvider value={{ name: "test", version: "test", channel: "test" }}>
          <StorageProvider>
            <ArgsProvider>
              <ConfigProvider config={createTuiResolvedConfig({ experimental })}>
                <Keymap.Provider>
                  <ToastProvider>
                    <RouteProvider>
                      <ClientProvider api={createApi(calls.fetch)}>
                        <PermissionProvider>
                          <DataProvider directory={dir}>
                            <LocationProvider>
                              <SessionTabsProvider>
                                <ThemeProvider mode="dark" source={emptyThemeSource}>
                                  <LocalProvider>
                                    <DialogProvider>
                                      <Probe />
                                    </DialogProvider>
                                  </LocalProvider>
                                </ThemeProvider>
                              </SessionTabsProvider>
                            </LocationProvider>
                          </DataProvider>
                        </PermissionProvider>
                      </ClientProvider>
                    </RouteProvider>
                  </ToastProvider>
                </Keymap.Provider>
              </ConfigProvider>
            </ArgsProvider>
          </StorageProvider>
        </TuiAppProvider>
      </TestTuiContexts>
    ),
    { width: size.width, height: size.height, kittyKeyboard: true },
  )
  app.renderer.start()
  return {
    app,
    dir,
    get route() {
      return currentRoute
    },
    get dialog() {
      return currentDialog
    },
    async cleanup() {
      app.renderer.destroy()
      await storage.flush()
      await temporary[Symbol.asyncDispose]()
    },
  }
}

test("switches from DialogSessionList to external ACP sessions, disambiguates duplicate titles, and opens selected ID", async () => {
  const openedRequests: Array<{ backend: string; sessionId: string; title?: string }> = []
  const dir = process.cwd()

  const ctx = await mountDialog(
    async (url, request) => {
      if (url.pathname === "/api/location") {
        return json({ directory: dir, project: { id: "proj_ext", directory: dir, canonical: dir } })
      }
      if (url.pathname === "/api/session") return json({ data: [], cursor: {} })
      if (url.pathname === "/api/experimental/acp/backends") {
        return json({
          location: { directory: dir, project: { id: "proj_ext", directory: dir } },
          data: [{ id: "antigravity", name: "Antigravity", providerID: "antigravity" }],
        })
      }
      if (url.pathname === "/api/experimental/acp/backends/antigravity/sessions") {
        return json({
          location: { directory: dir, project: { id: "proj_ext", directory: dir } },
          data: {
            supportsList: true,
            sessions: [
              { sessionId: "ext_aaaa1111_first", cwd: dir, title: "Refactor auth" },
              { sessionId: "ext_aaaa2222_second", cwd: dir, title: "Refactor auth" },
            ],
          },
        })
      }
      if (url.pathname === "/api/experimental/acp/backends/antigravity/sessions/open" && request.method === "POST") {
        const payload = (await request.json()) as { sessionId: string; title?: string }
        openedRequests.push({ backend: "antigravity", sessionId: payload.sessionId, title: payload.title })
        return json({
          created: true,
          backendID: "antigravity",
          externalSessionId: payload.sessionId,
          session: {
            id: "ses_attached_ext_1",
            projectID: "proj_ext",
            cost: 0,
            tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
            time: { created: 1, updated: 2 },
            title: payload.title ?? "Antigravity",
            location: { directory: dir },
          },
        })
      }
      return undefined
    },
    () => <DialogSessionList />,
  )

  try {
    await ctx.app.waitForFrame((frame) => frame.includes("external"))

    ctx.app.mockInput.pressKey("e", { ctrl: true })
    await ctx.app.waitForFrame(
      (frame) =>
        frame.includes("External sessions") &&
        frame.includes("[ext_aaaa1111] Refactor auth") &&
        frame.includes("[ext_aaaa2222] Refactor auth"),
    )

    // Move down to the second same-title row and press Enter.
    ctx.app.mockInput.pressArrow("down")
    await ctx.app.renderOnce()
    ctx.app.mockInput.pressEnter()

    await waitFor(() => openedRequests.length === 1 && ctx.route.data.type === "session")
    expect(openedRequests).toEqual([
      { backend: "antigravity", sessionId: "ext_aaaa2222_second", title: "Refactor auth" },
    ])
    expect(ctx.route.data).toEqual({ type: "session", sessionID: "ses_attached_ext_1" })
  } finally {
    await ctx.cleanup()
  }
})

test("surfaces unsupported listing status and allows manual exact-ID entry", async () => {
  const openedRequests: Array<{ backend: string; sessionId: string }> = []
  const dir = process.cwd()

  const ctx = await mountDialog(
    async (url, request) => {
      if (url.pathname === "/api/location") {
        return json({ directory: dir, project: { id: "proj_ext", directory: dir, canonical: dir } })
      }
      if (url.pathname === "/api/session") return json({ data: [], cursor: {} })
      if (url.pathname === "/api/experimental/acp/backends") {
        return json({
          location: { directory: dir, project: { id: "proj_ext", directory: dir } },
          data: [{ id: "antigravity", name: "Antigravity", providerID: "antigravity" }],
        })
      }
      if (url.pathname === "/api/experimental/acp/backends/antigravity/sessions") {
        return json({
          location: { directory: dir, project: { id: "proj_ext", directory: dir } },
          data: { supportsList: false, sessions: [] },
        })
      }
      if (url.pathname === "/api/experimental/acp/backends/antigravity/sessions/open" && request.method === "POST") {
        const payload = (await request.json()) as { sessionId: string }
        openedRequests.push({ backend: "antigravity", sessionId: payload.sessionId })
        return json({
          created: true,
          backendID: "antigravity",
          externalSessionId: payload.sessionId,
          session: {
            id: "ses_manual_ext_1",
            projectID: "proj_ext",
            cost: 0,
            tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
            time: { created: 1, updated: 2 },
            title: "Antigravity (manual-id)",
            location: { directory: dir },
          },
        })
      }
      return undefined
    },
    () => <DialogSessionList />,
  )

  try {
    await ctx.app.waitForFrame((frame) => frame.includes("external"))
    ctx.app.mockInput.pressKey("e", { ctrl: true })
    await ctx.app.waitForFrame(
      (frame) => frame.includes("Enter session ID") && frame.includes("does not advertise session listing"),
    )
    ctx.app.mockInput.pressEnter()
    await ctx.app.waitForFrame((frame) => frame.includes("Open Antigravity session by ID"))
    await ctx.app.mockInput.typeText("conv-manual-999")
    await ctx.app.renderOnce()
    ctx.app.mockInput.pressEnter()

    await waitFor(() => openedRequests.length === 1 && ctx.route.data.type === "session")
    expect(openedRequests).toEqual([{ backend: "antigravity", sessionId: "conv-manual-999" }])
    expect(ctx.route.data).toEqual({ type: "session", sessionID: "ses_manual_ext_1" })
  } finally {
    await ctx.cleanup()
  }
})

test("ignores late open response if user dismisses picker while POST is in flight", async () => {
  const dir = process.cwd()
  const pendingOpen = Promise.withResolvers<Response>()
  let openCalls = 0

  const ctx = await mountDialog(
    async (url, request) => {
      if (url.pathname === "/api/location") {
        return json({ directory: dir, project: { id: "proj_ext", directory: dir, canonical: dir } })
      }
      if (url.pathname === "/api/experimental/acp/backends") {
        return json({
          location: { directory: dir, project: { id: "proj_ext", directory: dir } },
          data: [{ id: "codex", name: "Codex", providerID: "codex" }],
        })
      }
      if (url.pathname === "/api/experimental/acp/backends/codex/sessions") {
        return json({
          location: { directory: dir, project: { id: "proj_ext", directory: dir } },
          data: {
            supportsList: true,
            sessions: [{ sessionId: "thread-slow-1", cwd: dir, title: "Slow session" }],
          },
        })
      }
      if (url.pathname === "/api/experimental/acp/backends/codex/sessions/open" && request.method === "POST") {
        openCalls++
        return pendingOpen.promise
      }
      return undefined
    },
    () => <DialogExternalSessionList />,
  )

  try {
    await ctx.app.waitForFrame((frame) => frame.includes("Slow session"))
    ctx.app.mockInput.pressEnter()
    await waitFor(() => openCalls === 1)
    // Pressing Enter again while pending must not issue a second POST.
    ctx.app.mockInput.pressEnter()
    await Bun.sleep(30)
    expect(openCalls).toBe(1)

    // User dismisses the dialog before the slow open returns.
    ctx.dialog.clear()
    await ctx.app.renderOnce()

    pendingOpen.resolve(
      json({
        created: true,
        backendID: "codex",
        externalSessionId: "thread-slow-1",
        session: {
          id: "ses_late_hijack",
          projectID: "proj_ext",
          cost: 0,
          tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
          time: { created: 1, updated: 2 },
          title: "Slow session",
          location: { directory: dir },
        },
      }),
    )
    await Bun.sleep(50)
    expect(ctx.route.data.type).not.toBe("session")
  } finally {
    await ctx.cleanup()
  }
})

test("surfaces discovery failure and recovers on ctrl+r, and displays listing HTTP 503 errors", async () => {
  const dir = process.cwd()
  let backendAttempt = 0

  const ctx = await mountDialog(
    async (url) => {
      if (url.pathname === "/api/location") {
        return json({ directory: dir, project: { id: "proj_ext", directory: dir, canonical: dir } })
      }
      if (url.pathname === "/api/experimental/acp/backends") {
        backendAttempt++
        if (backendAttempt === 1) {
          return new Response(JSON.stringify({ message: "Temporary gateway error" }), {
            status: 503,
            headers: { "content-type": "application/json" },
          })
        }
        return json({
          location: { directory: dir, project: { id: "proj_ext", directory: dir } },
          data: [{ id: "codex", name: "Codex", providerID: "codex" }],
        })
      }
      if (url.pathname === "/api/experimental/acp/backends/codex/sessions") {
        return new Response(JSON.stringify({ message: "Codex daemon offline" }), {
          status: 503,
          headers: { "content-type": "application/json" },
        })
      }
      return undefined
    },
    () => <DialogExternalSessionList />,
  )

  try {
    await ctx.app.waitForFrame((frame) => frame.includes("Could not load ACP harnesses"))
    ctx.app.mockInput.pressKey("r", { ctrl: true })
    await ctx.app.waitForFrame(
      (frame) =>
        frame.includes("Codex") && frame.includes("Could not list sessions") && frame.includes("Enter session ID"),
    )
  } finally {
    await ctx.cleanup()
  }
})

test("preserves selected second harness after canceling manual ID entry and handles __manual__ session IDs", async () => {
  const dir = process.cwd()
  const openedRequests: Array<{ backend: string; sessionId: string }> = []

  const ctx = await mountDialog(
    async (url, request) => {
      if (url.pathname === "/api/location") {
        return json({ directory: dir, project: { id: "proj_ext", directory: dir, canonical: dir } })
      }
      if (url.pathname === "/api/experimental/acp/backends") {
        return json({
          location: { directory: dir, project: { id: "proj_ext", directory: dir } },
          data: [
            { id: "antigravity", name: "Antigravity", providerID: "antigravity" },
            { id: "codex", name: "Codex", providerID: "codex" },
          ],
        })
      }
      if (url.pathname === "/api/experimental/acp/backends/antigravity/sessions") {
        return json({
          location: { directory: dir, project: { id: "proj_ext", directory: dir } },
          data: { supportsList: false, sessions: [] },
        })
      }
      if (url.pathname === "/api/experimental/acp/backends/codex/sessions") {
        return json({
          location: { directory: dir, project: { id: "proj_ext", directory: dir } },
          data: {
            supportsList: true,
            sessions: [{ sessionId: "__manual__", cwd: dir, title: "Literal manual ID session" }],
          },
        })
      }
      if (url.pathname === "/api/experimental/acp/backends/codex/sessions/open" && request.method === "POST") {
        const payload = (await request.json()) as { sessionId: string }
        openedRequests.push({ backend: "codex", sessionId: payload.sessionId })
        return json({
          created: true,
          backendID: "codex",
          externalSessionId: payload.sessionId,
          session: {
            id: "ses_codex_literal",
            projectID: "proj_ext",
            cost: 0,
            tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
            time: { created: 1, updated: 2 },
            title: "Literal manual ID session",
            location: { directory: dir },
          },
        })
      }
      return undefined
    },
    () => <DialogExternalSessionList />,
  )

  try {
    await ctx.app.waitForFrame((frame) => frame.includes("Antigravity"))
    // Switch to second harness (Codex).
    ctx.app.mockInput.pressKey("b", { ctrl: true })
    await ctx.app.waitForFrame((frame) => frame.includes("Codex") && frame.includes("Literal manual ID session"))

    // Move down to "Enter session ID…", open manual prompt, then cancel with Escape.
    ctx.app.mockInput.pressArrow("down")
    await ctx.app.renderOnce()
    ctx.app.mockInput.pressEnter()
    await ctx.app.waitForFrame((frame) => frame.includes("Open Codex session by ID"))
    ctx.app.mockInput.pressEscape()

    // Codex must still be selected after canceling manual entry!
    await ctx.app.waitForFrame((frame) => frame.includes("Codex") && frame.includes("Literal manual ID session"))

    // Selecting the session whose literal ID is "__manual__" opens that session rather than the manual prompt.
    ctx.app.mockInput.pressEnter()
    await waitFor(() => openedRequests.length === 1)
    expect(openedRequests).toEqual([{ backend: "codex", sessionId: "__manual__" }])
  } finally {
    await ctx.cleanup()
  }
})

test("keeps 3 duplicate long titles visually distinct at 44 columns when 2 share a long prefix", async () => {
  const dir = process.cwd()
  const longTitle = "Investigate intermittent flaky migration timeout in production database cluster"

  const ctx = await mountDialog(
    async (url) => {
      if (url.pathname === "/api/location") {
        return json({ directory: dir, project: { id: "proj_ext", directory: dir, canonical: dir } })
      }
      if (url.pathname === "/api/experimental/acp/backends") {
        return json({
          location: { directory: dir, project: { id: "proj_ext", directory: dir } },
          data: [{ id: "codex", name: "Codex", providerID: "codex" }],
        })
      }
      if (url.pathname === "/api/experimental/acp/backends/codex/sessions") {
        return json({
          location: { directory: dir, project: { id: "proj_ext", directory: dir } },
          data: {
            supportsList: true,
            sessions: [
              { sessionId: "zzzz0000-early-diff-111111111111", cwd: dir, title: longTitle },
              { sessionId: "01a26963-b3ed-79e1-aaaa-111111111111", cwd: dir, title: longTitle },
              { sessionId: "01a26963-b3ed-79e1-bbbb-222222222222", cwd: dir, title: longTitle },
            ],
          },
        })
      }
      return undefined
    },
    () => <DialogExternalSessionList />,
    { width: 44, height: 24 },
  )

  try {
    await ctx.app.waitForFrame(
      (frame) => frame.includes("zzzz0000") && frame.includes("aaaa") && frame.includes("bbbb"),
    )
  } finally {
    await ctx.cleanup()
  }
})

test("DialogSessionList keeps ctrl+e reachable on transient discovery error so ctrl+r can recover", async () => {
  const dir = process.cwd()
  let attempt = 0

  const ctx = await mountDialog(
    async (url) => {
      if (url.pathname === "/api/location") {
        return json({ directory: dir, project: { id: "proj_ext", directory: dir, canonical: dir } })
      }
      if (url.pathname === "/api/session") return json({ data: [], cursor: {} })
      if (url.pathname === "/api/experimental/acp/backends") {
        attempt++
        if (attempt <= 2) {
          return new Response(JSON.stringify({ message: "Transient backend timeout" }), {
            status: 503,
            headers: { "content-type": "application/json" },
          })
        }
        return json({
          location: { directory: dir, project: { id: "proj_ext", directory: dir } },
          data: [{ id: "codex", name: "Codex", providerID: "codex" }],
        })
      }
      if (url.pathname === "/api/experimental/acp/backends/codex/sessions") {
        return json({
          location: { directory: dir, project: { id: "proj_ext", directory: dir } },
          data: { supportsList: true, sessions: [{ sessionId: "recovered-1", cwd: dir, title: "Recovered thread" }] },
        })
      }
      return undefined
    },
    () => <DialogSessionList />,
  )

  try {
    await ctx.app.waitForFrame((frame) => frame.includes("external"))
    ctx.app.mockInput.pressKey("e", { ctrl: true })
    await ctx.app.waitForFrame((frame) => frame.includes("Could not load ACP harnesses"))
    ctx.app.mockInput.pressKey("r", { ctrl: true })
    await ctx.app.waitForFrame((frame) => frame.includes("Recovered thread"))
  } finally {
    await ctx.cleanup()
  }
})

test("preserves listed sessionId verbatim and forwards accountContext from listing to open", async () => {
  const dir = process.cwd()
  const openedPayloads: Array<{ sessionId: string; accountContext?: string; title?: string }> = []

  const ctx = await mountDialog(
    async (url, init) => {
      if (url.pathname === "/api/location") {
        return json({ directory: dir, project: { id: "proj_ext", directory: dir, canonical: dir } })
      }
      if (url.pathname === "/api/experimental/acp/backends") {
        return json({
          location: { directory: dir, project: { id: "proj_ext", directory: dir } },
          data: [{ id: "codex", name: "Codex", providerID: "codex" }],
        })
      }
      if (url.pathname === "/api/experimental/acp/backends/codex/sessions") {
        return json({
          location: { directory: dir, project: { id: "proj_ext", directory: dir } },
          data: {
            supportsList: true,
            accountContext: "opaque-acct-token-a",
            sessions: [{ sessionId: " thread-padded ", cwd: dir, title: "Padded ID thread" }],
          },
        })
      }
      if (url.pathname === "/api/experimental/acp/backends/codex/sessions/open" && init.method === "POST") {
        const body = (await init.json()) as {
          sessionId: string
          accountContext?: string
          title?: string
        }
        openedPayloads.push(body)
        return json({
          created: true,
          backendID: "codex",
          externalSessionId: body.sessionId,
          session: {
            id: "ses_padded",
            projectID: "proj_ext",
            cost: 0,
            tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
            location: { directory: dir },
            title: body.title ?? body.sessionId,
            time: { created: 1, updated: 2 },
          },
        })
      }
      return undefined
    },
    () => <DialogExternalSessionList />,
  )

  try {
    await ctx.app.waitForFrame((frame) => frame.includes("Padded ID thread"))
    ctx.app.mockInput.pressEnter()
    await waitFor(() => openedPayloads.length === 1)
    expect(openedPayloads).toEqual([
      {
        sessionId: " thread-padded ",
        title: "Padded ID thread",
        accountContext: "opaque-acct-token-a",
      },
    ])
  } finally {
    await ctx.cleanup()
  }
})

test.each(["same", "changed", "rejected"])("paginates external sessions: %s account cursor", async (scenario) => {
  const switched = scenario !== "same"
  const directory = process.cwd()
  const location = { directory, project: { id: "proj_ext", directory, canonical: directory } }
  const cursors: Array<string | null> = []
  const ctx = await mountDialog(
    async (url) => {
      if (url.pathname === "/api/location") return json(location)
      if (url.pathname !== "/api/experimental/acp/backends/codex/sessions") return undefined
      const cursor = url.searchParams.get("cursor")
      cursors.push(cursor)
      if (cursor && scenario === "rejected") return Response.json({ message: "Invalid cursor" }, { status: 503 })
      const accountContext = switched && cursors.length > 1 ? "B" : "A"
      const title = accountContext + (cursor ? " second page" : " first page")
      return json({
        location,
        data: {
          supportsList: true,
          accountContext,
          sessions: [{ sessionId: title, title, cwd: directory }],
          ...(!cursor ? { nextCursor: "next" } : {}),
        },
      })
    },
    () => <DialogExternalSessionList backends={[{ id: "codex", name: "Codex", providerID: "codex" }]} />,
  )
  try {
    await ctx.app.waitForFrame((frame) => frame.includes("A first page"))
    ctx.app.mockInput.pressArrow("down")
    ctx.app.mockInput.pressEnter()
    if (scenario === "rejected") {
      await ctx.app.waitForFrame((frame) => frame.includes("ctrl+r to reload"))
      expect(ctx.app.captureCharFrame()).not.toContain("A first page")
      ctx.app.mockInput.pressKey("r", { ctrl: true })
    }
    await ctx.app.waitForFrame((frame) => frame.includes(switched ? "B first page" : "A second page"))
    const frame = ctx.app.captureCharFrame()
    expect(frame.includes("A first page")).toBe(!switched)
    expect(frame).not.toContain("B second page")
    expect(cursors).toEqual(switched ? [null, "next", null] : [null, "next"])
  } finally {
    await ctx.cleanup()
  }
})
