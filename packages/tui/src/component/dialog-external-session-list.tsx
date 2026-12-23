import { createEffect, createMemo, createResource, createSignal, onCleanup, onMount, Show } from "solid-js"
import { TextAttributes } from "@opentui/core"
import type { ExperimentalAcpBackendsOutput, ExperimentalAcpSessionsOutput, LocationPublicRef } from "@opencode/client"
import { useClient } from "../context/client"
import { useData } from "../context/data"
import { useLocation } from "../context/location"
import { useRoute } from "../context/route"
import { useTheme } from "../context/theme"
import { DIALOG_LIST_INSET, useDialog } from "../ui/dialog"
import { DialogPrompt } from "../ui/dialog-prompt"
import { DialogSelect, type DialogSelectOption } from "../ui/dialog-select"
import { useToast } from "../ui/toast"
import { errorMessage } from "../util/error"
import { projectName } from "../util/project"

type BackendInfo = ExperimentalAcpBackendsOutput["data"][number]
type ExternalSession = ExperimentalAcpSessionsOutput["data"]["sessions"][number]
type ListedSession = ExternalSession & { readonly accountContext?: string }

type RowValue =
  | { readonly kind: "session"; readonly session: ListedSession }
  | { readonly kind: "manual" }
  | { readonly kind: "more"; readonly cursor: string }

const MANUAL_KEY = "action:manual"
const MORE_KEY = "action:more"
const sessionKey = (sessionId: string) => `session:${sessionId}`

function shortID(sessionId: string, length = 8) {
  return sessionId.length <= length ? sessionId : sessionId.slice(0, length)
}

/**
 * Computes a short, visibly distinct ID tag for `sessionId` among `siblings`.
 * Measures against the closest matching sibling (longest shared prefix) so even when 3+
 * duplicate titles mix short-prefix and long-prefix IDs, the distinguishing slice stays visible.
 */
function distinguishingTag(sessionId: string, siblings: readonly ExternalSession[]) {
  if (siblings.length === 0) return shortID(sessionId, 12)
  let longestPrefix = 0
  for (const other of siblings) {
    let i = 0
    const max = Math.min(sessionId.length, other.sessionId.length)
    while (i < max && sessionId[i] === other.sessionId[i]) i++
    if (i > longestPrefix) longestPrefix = i
  }
  if (longestPrefix <= 8) {
    let len = Math.max(8, longestPrefix + 4)
    while (
      len < sessionId.length &&
      siblings.some((other) => shortID(other.sessionId, len) === shortID(sessionId, len))
    ) {
      len += 4
    }
    return shortID(sessionId, len)
  }
  const start = Math.max(0, longestPrefix - 2)
  let width = 8
  const sliceOf = (id: string, w: number) => (start > 0 ? `…${id.slice(start, start + w)}` : id.slice(0, w))
  while (
    start + width < sessionId.length &&
    siblings.some((other) => sliceOf(other.sessionId, width) === sliceOf(sessionId, width))
  ) {
    width += 4
  }
  return sliceOf(sessionId, width)
}

function disambiguateSessions(sessions: readonly ExternalSession[]) {
  const baseTitle = (s: ExternalSession) => s.title?.trim() || `Session ${shortID(s.sessionId)}`
  const counts = new Map<string, number>()
  for (const s of sessions) {
    const t = baseTitle(s)
    counts.set(t, (counts.get(t) ?? 0) + 1)
  }
  const result = new Map<string, { readonly title: string; readonly description: string }>()
  for (const s of sessions) {
    const t = baseTitle(s)
    if ((counts.get(t) ?? 0) <= 1) {
      result.set(s.sessionId, { title: t, description: shortID(s.sessionId, 12) })
      continue
    }
    const siblings = sessions.filter((other) => other.sessionId !== s.sessionId && baseTitle(other) === t)
    const tag = distinguishingTag(s.sessionId, siblings)
    // Place the distinguishing ID tag first so right-side truncation on narrow terminals never hides it.
    result.set(s.sessionId, { title: `[${tag}] ${t}`, description: tag })
  }
  return result
}

function formatUpdated(updatedAt?: string) {
  if (!updatedAt) return undefined
  const date = new Date(updatedAt)
  if (Number.isNaN(date.getTime())) return undefined
  const today = new Date().toDateString()
  if (date.toDateString() === today) {
    return date.toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit" })
  }
  return date.toLocaleDateString(undefined, { month: "short", day: "numeric" })
}

export function DialogExternalSessionList(props: {
  readonly backends?: readonly BackendInfo[]
  readonly location?: LocationPublicRef
  readonly onBack?: () => void
}) {
  const dialog = useDialog()
  const route = useRoute()
  const data = useData()
  const theme = useTheme().surface("dialog")
  const client = useClient()
  const toast = useToast()
  const activeLocation = useLocation()

  const pickerLocation = createMemo<LocationPublicRef>(
    () =>
      props.location ??
      (route.data.type === "session" ? data.session.get(route.data.sessionID)?.location : undefined) ??
      activeLocation.ref ??
      data.location.default(),
  )

  const [fetchedBackends, { refetch: refetchBackends }] = createResource(
    () => (props.backends ? undefined : pickerLocation()),
    async (location) => {
      try {
        const res = await client.api.experimental.acp.backends({ location })
        return { backends: res.data, error: undefined as string | undefined }
      } catch (error) {
        return { backends: [] as BackendInfo[], error: errorMessage(error) }
      }
    },
  )

  const backends = createMemo<readonly BackendInfo[]>(() => props.backends ?? fetchedBackends()?.backends ?? [])
  const discoveryError = createMemo<string | undefined>(() => (props.backends ? undefined : fetchedBackends()?.error))
  const [selectedBackendID, setSelectedBackendID] = createSignal<string | undefined>(props.backends?.[0]?.id)
  const activeBackend = createMemo(() => {
    const list = backends()
    const id = selectedBackendID()
    return list.find((b) => b.id === id) ?? list[0]
  })

  const [manualBackend, setManualBackend] = createSignal<BackendInfo | undefined>(undefined)
  const [sessions, setSessions] = createSignal<ListedSession[]>([])
  const [supportsList, setSupportsList] = createSignal<boolean>(true)
  const [nextCursor, setNextCursor] = createSignal<string | undefined>(undefined)
  const [loading, setLoading] = createSignal<boolean>(false)
  const [opening, setOpening] = createSignal<boolean>(false)
  const [loadError, setLoadError] = createSignal<string | undefined>(undefined)
  const [filter, setFilter] = createSignal("")

  let requestSeq = 0
  let openToken = 0
  let disposed = false
  let accountContext: string | undefined
  let seenCursors = new Set<string>()

  onCleanup(() => {
    disposed = true
    requestSeq++
    openToken++
  })

  async function fetchPage(backend: BackendInfo, cursor?: string) {
    const seq = ++requestSeq
    if (!cursor) {
      seenCursors = new Set<string>()
    } else {
      seenCursors.add(cursor)
    }
    setLoading(true)
    setLoadError(undefined)
    try {
      const res = await client.api.experimental.acp.sessions({
        backend: backend.id,
        location: pickerLocation(),
        ...(cursor ? { cursor } : {}),
      })
      if (disposed || seq !== requestSeq) return
      const pageAccountContext = res.data.accountContext
      if (cursor && pageAccountContext !== accountContext) {
        // A cursor from the previous account may skip the new account's first page.
        setSessions([])
        setNextCursor(undefined)
        await fetchPage(backend)
        return
      }
      accountContext = pageAccountContext
      setSupportsList(res.data.supportsList)
      const returnedCursor =
        res.data.nextCursor && !seenCursors.has(res.data.nextCursor) ? res.data.nextCursor : undefined
      setNextCursor(returnedCursor)
      const incoming: ListedSession[] = res.data.sessions.map((item) => ({
        ...item,
        accountContext: pageAccountContext,
      }))
      if (!cursor) {
        const seen = new Set<string>()
        const unique = incoming.filter((item) => {
          if (seen.has(item.sessionId)) return false
          seen.add(item.sessionId)
          return true
        })
        setSessions(unique)
      } else {
        setSessions((prev) => {
          const seen = new Set(prev.map((item) => item.sessionId))
          const appended: ListedSession[] = []
          for (const item of incoming) {
            if (seen.has(item.sessionId)) continue
            seen.add(item.sessionId)
            appended.push(item)
          }
          return [...prev, ...appended]
        })
      }
    } catch (error) {
      if (disposed || seq !== requestSeq) return
      // A rejected cursor can also mean the active account changed.
      setSessions([])
      setNextCursor(undefined)
      setLoadError(cursor ? `ctrl+r to reload from the first page: ${errorMessage(error)}` : errorMessage(error))
    } finally {
      if (!disposed && seq === requestSeq) setLoading(false)
    }
  }

  createEffect(() => {
    const backend = activeBackend()
    if (!backend) return
    setSessions([])
    setNextCursor(undefined)
    setSupportsList(true)
    setLoadError(undefined)
    void fetchPage(backend)
  })

  async function openSession(
    backend: BackendInfo,
    rawSessionId: string,
    options?: { readonly title?: string; readonly accountContext?: string; readonly trim?: boolean },
  ) {
    if (opening()) return
    const sessionId = options?.trim ? rawSessionId.trim() : rawSessionId
    if (!sessionId.trim()) return
    const token = ++openToken
    setOpening(true)
    try {
      const opened = await client.api.experimental.acp.open({
        backend: backend.id,
        location: pickerLocation(),
        sessionId,
        ...(options?.title ? { title: options.title } : {}),
        ...(options?.accountContext !== undefined ? { accountContext: options.accountContext } : {}),
      })
      if (disposed || token !== openToken) return
      activeLocation.set(opened.session.location)
      route.navigate({ type: "session", sessionID: opened.session.id })
      dialog.clear()
    } catch (error) {
      if (disposed || token !== openToken) return
      toast.show({
        message: `Failed to open external session: ${errorMessage(error)}`,
        variant: "error",
        duration: 5000,
      })
    } finally {
      if (!disposed && token === openToken) setOpening(false)
    }
  }

  const currentProjectName = createMemo(() => {
    const current = data.location.info(pickerLocation())
    if (!current) return ""
    const project = data.project.get(current.project.id)
    return projectName(project) ?? ""
  })

  const visibleSessions = createMemo(() => {
    const query = filter().trim().toLowerCase()
    if (!query) return sessions()
    return sessions().filter(
      (s) => (s.title ?? "").toLowerCase().includes(query) || s.sessionId.toLowerCase().includes(query),
    )
  })

  const rowMap = createMemo(() => {
    const map = new Map<string, RowValue>()
    const backend = activeBackend()
    if (!backend) return map
    for (const s of sessions()) map.set(sessionKey(s.sessionId), { kind: "session", session: s })
    const cursor = nextCursor()
    if (cursor) map.set(MORE_KEY, { kind: "more", cursor })
    map.set(MANUAL_KEY, { kind: "manual" })
    return map
  })

  const options = createMemo<DialogSelectOption<string>[]>(() => {
    const backend = activeBackend()
    if (!backend) return []
    const query = filter().trim()
    const visible = visibleSessions()
    const labels = disambiguateSessions(visible)
    const items: DialogSelectOption<string>[] = visible.map((s) => {
      const display = labels.get(s.sessionId)
      return {
        title: display?.title ?? s.sessionId,
        value: sessionKey(s.sessionId),
        category: backend.name,
        description: display?.description ?? shortID(s.sessionId, 12),
        footer: formatUpdated(s.updatedAt),
        disabled: opening(),
      }
    })
    if (nextCursor() && !query) {
      items.push({
        title: loading() ? "Loading more sessions…" : "Load more sessions…",
        value: MORE_KEY,
        category: "Actions",
        disabled: opening(),
      })
    }
    items.push({
      title: "Enter session ID…",
      value: MANUAL_KEY,
      category: "Actions",
      description: `Attach an exact ${backend.name} session ID`,
      disabled: opening(),
    })
    return items
  })

  const statusInfo = createMemo<{ readonly message: string; readonly isError: boolean } | undefined>(() => {
    if (opening()) return { message: "Opening external session…", isError: false }
    if (!props.backends && fetchedBackends.loading) {
      return { message: "Checking enabled ACP harnesses…", isError: false }
    }
    if (discoveryError()) {
      return { message: `Could not load ACP harnesses: ${discoveryError()} (press ctrl+r to retry)`, isError: true }
    }
    const backend = activeBackend()
    if (!backend) return { message: "No ACP harnesses are enabled on this server.", isError: false }
    if (loading()) return { message: `Loading ${backend.name} sessions…`, isError: false }
    if (loadError()) return { message: `Could not list sessions: ${loadError()}`, isError: true }
    if (!supportsList()) {
      return {
        message: `${backend.name} does not advertise session listing. Select Enter session ID… to attach by ID.`,
        isError: false,
      }
    }
    const query = filter().trim()
    if (query && visibleSessions().length === 0) {
      return {
        message: nextCursor()
          ? `No loaded sessions match "${query}". Clear filter to load more, or enter an exact ID.`
          : `No saved sessions match "${query}".`,
        isError: false,
      }
    }
    if (sessions().length === 0) {
      return { message: "No saved sessions in this directory.", isError: false }
    }
    if (query && nextCursor()) {
      return { message: "Filtering loaded sessions only.", isError: false }
    }
    return undefined
  })

  onMount(() => dialog.setSize("large"))

  return (
    <Show
      when={manualBackend()}
      fallback={
        <DialogSelect
          title="External sessions"
          titleView={
            <box flexDirection="row">
              <text fg={theme.text.base} attributes={TextAttributes.BOLD}>
                External sessions
              </text>
              <Show when={activeBackend()}>{(backend) => <text fg={theme.text.muted}> · {backend().name}</text>}</Show>
              <Show when={currentProjectName()}>
                <text fg={theme.text.muted}> for {currentProjectName()}</text>
              </Show>
            </box>
          }
          searchInTitle
          titlePlaceholder={activeBackend() ? `Filter ${activeBackend()!.name} sessions` : "Filter external sessions"}
          options={options()}
          skipFilter={true}
          focusCurrent={false}
          locked={opening()}
          onFilter={(query) => setFilter(query)}
          bindings={[
            ...(props.onBack
              ? [
                  {
                    bind: "ctrl+e",
                    title: "Show OpenCode sessions",
                    group: "Dialog",
                    run: () => {
                      if (opening()) return
                      openToken++
                      props.onBack?.()
                    },
                  },
                ]
              : []),
            ...(backends().length > 1
              ? [
                  {
                    bind: "ctrl+b",
                    title: "Switch ACP harness",
                    group: "Dialog",
                    run: () => {
                      if (opening()) return
                      const list = backends()
                      const idx = list.findIndex((b) => b.id === activeBackend()?.id)
                      const next = list[(idx + 1) % list.length]
                      if (next) setSelectedBackendID(next.id)
                    },
                  },
                ]
              : []),
            {
              bind: "ctrl+r",
              title: "Refresh external sessions",
              group: "Dialog",
              run: () => {
                if (opening()) return
                if (!props.backends && (!activeBackend() || discoveryError())) {
                  void refetchBackends()
                  return
                }
                const backend = activeBackend()
                if (backend && !loading()) void fetchPage(backend)
              },
            },
          ]}
          footer={
            <Show when={statusInfo()}>
              {(info) => (
                <text fg={info().isError ? theme.text.feedback.error.base : theme.text.muted}>{info().message}</text>
              )}
            </Show>
          }
          emptyView={
            <box paddingLeft={DIALOG_LIST_INSET} paddingRight={DIALOG_LIST_INSET}>
              <text fg={statusInfo()?.isError ? theme.text.feedback.error.base : theme.text.muted}>
                {statusInfo()?.message ?? "No ACP harnesses are enabled on this server."}
              </text>
            </box>
          }
          noMatchView={
            <box paddingLeft={DIALOG_LIST_INSET} paddingRight={DIALOG_LIST_INSET}>
              <text fg={statusInfo()?.isError ? theme.text.feedback.error.base : theme.text.muted}>
                {statusInfo()?.message ?? "No matching sessions."}
              </text>
            </box>
          }
          onSelect={(option) => {
            if (opening()) return
            const backend = activeBackend()
            if (!backend) return
            const row = rowMap().get(option.value)
            if (!row) return
            if (row.kind === "manual") {
              setManualBackend(backend)
              return
            }
            if (row.kind === "more") {
              if (!loading()) void fetchPage(backend, row.cursor)
              return
            }
            void openSession(backend, row.session.sessionId, {
              title: row.session.title,
              accountContext: row.session.accountContext,
              trim: false,
            })
          }}
          footerHints={[
            ...(backends().length > 1 ? [{ title: "harness", label: "ctrl+b", side: "right" as const }] : []),
            { title: "refresh", label: "ctrl+r", side: "right" as const },
            ...(props.onBack ? [{ title: "opencode", label: "ctrl+e", side: "right" as const }] : []),
          ]}
        />
      }
    >
      {(backend) => (
        <DialogPrompt
          title={`Open ${backend().name} session by ID`}
          subtitle="Attaches without sending a prompt. The harness checks the session when you first continue it; project matching depends on the harness."
          placeholder="Paste exact external session ID"
          busy={opening()}
          busyText={`Opening ${backend().name} session…`}
          onConfirm={(value) => {
            void openSession(backend(), value, { trim: true })
          }}
          onCancel={() => {
            if (opening()) return
            setManualBackend(undefined)
            setFilter("")
            dialog.setSize("large")
          }}
        />
      )}
    </Show>
  )
}
