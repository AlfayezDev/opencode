import type { Client, InitializeResponse, McpServer } from "@agentclientprotocol/sdk"
import { execFile, spawn } from "node:child_process"
import { realpathSync } from "node:fs"
import path from "node:path"
import { Writable } from "node:stream"

export type Connect = typeof connect
export type ListSessions = typeof listSessions

export interface ExternalSessionSummary {
  readonly sessionId: string
  readonly cwd: string
  readonly title?: string
  readonly updatedAt?: string
}

export interface ListSessionsResult {
  readonly supportsList: boolean
  readonly sessions: readonly ExternalSessionSummary[]
  readonly nextCursor?: string
}

const CLOSE_TIMEOUT_MS = 2_000
const MAX_FILTERED_LIST_PAGES = 5

export const supported = true

export function canonicalPath(directory: string) {
  const resolved = path.resolve(directory)
  try {
    return realpathSync(resolved)
  } catch {
    return resolved
  }
}

async function openProcess(
  command: readonly [string, ...string[]],
  cwd: string,
  client: Client,
  signal: AbortSignal,
  env?: NodeJS.ProcessEnv,
) {
  const { ClientSideConnection, ndJsonStream } = await import("@agentclientprotocol/sdk")
  signal.throwIfAborted()
  const child = spawn(command[0], command.slice(1), {
    cwd,
    ...(env ? { env } : {}),
    stdio: ["pipe", "pipe", "ignore"],
    detached: process.platform !== "win32",
    windowsHide: true,
  })
  const exited = Promise.withResolvers<never>()
  const reaped = new Promise<void>((resolve) => child.once("close", () => resolve()))
  child.once("error", (cause) => exited.reject(new Error(`Cannot start ACP agent: ${cause.message}`)))
  child.once("exit", (code, signal) => exited.reject(new Error(`ACP agent exited (${code ?? signal})`)))
  // The child can exit while no request is outstanding.
  void exited.promise.catch(() => {})
  const stop = () => {
    child.stdin.destroy()
    child.stdout.destroy()
    if (!child.pid) return
    if (process.platform === "win32") {
      if (child.exitCode !== null || child.signalCode !== null) return
      execFile("taskkill", ["/pid", String(child.pid), "/T", "/F"], { windowsHide: true }, (error) => {
        if (error && child.exitCode === null && child.signalCode === null) child.kill("SIGKILL")
      })
      return
    }
    // The detached group can still contain descendants after its leader exits.
    try {
      process.kill(-child.pid, "SIGKILL")
    } catch (error) {
      // macOS can report EPERM for a group whose leader exited but has not yet been reaped.
      if (!(error instanceof Error && "code" in error && (error.code === "ESRCH" || error.code === "EPERM")))
        throw error
    }
  }
  const promptWritten: Array<(() => void) | undefined> = []
  const pendingPermissions = new Set<string | number>()
  const permissionDrained = new Set<() => void>()
  const clearTrackers = () => {
    promptWritten.length = 0
    pendingPermissions.clear()
    permissionDrained.clear()
  }
  let closing: Promise<void> | undefined
  const close = () =>
    (closing ??= (async () => {
      clearTrackers()
      stop()
      let timer: ReturnType<typeof setTimeout> | undefined
      try {
        await Promise.race([
          reaped,
          new Promise<void>((resolve) => {
            timer = setTimeout(() => {
              if (process.platform === "win32" && child.exitCode === null && child.signalCode === null) {
                child.kill("SIGKILL")
              }
              resolve()
            }, CLOSE_TIMEOUT_MS)
            timer.unref()
          }),
        ])
      } finally {
        clearTimeout(timer)
      }
    })())
  const stdout = new ReadableStream<Uint8Array>({
    start(controller) {
      child.stdout.on("data", (chunk: Buffer) => controller.enqueue(chunk))
      child.stdout.once("end", () => controller.close())
      child.stdout.once("error", (error) => controller.error(error))
    },
    cancel() {
      child.stdout.removeAllListeners("data")
      child.stdout.removeAllListeners("end")
      child.stdout.removeAllListeners("error")
      child.stdout.destroy()
    },
  })
  const stream = ndJsonStream(Writable.toWeb(child.stdin), stdout, {
    maxMessageBytes: 16 * 1024 * 1024,
  })
  const readable = stream.readable.pipeThrough(
    new TransformStream({
      transform(message, controller) {
        if (
          message &&
          "method" in message &&
          message.method === "session/request_permission" &&
          "id" in message &&
          (typeof message.id === "string" || typeof message.id === "number")
        ) {
          pendingPermissions.add(message.id)
        }
        controller.enqueue(message)
      },
    }),
  )
  // The prompt frame's write is what tells a turn that setup notifications can no longer be told
  // apart from its own, so this marker must not depend on the opt-in trace.
  const connection = new ClientSideConnection(() => client, {
    ...stream,
    readable,
    writable: new WritableStream({
      async write(message) {
        const isPrompt = Boolean(message && "method" in message && message.method === "session/prompt")
        const written = isPrompt ? promptWritten.shift() : undefined
        const responseId =
          message &&
          !("method" in message) &&
          "id" in message &&
          (typeof message.id === "string" || typeof message.id === "number")
            ? message.id
            : undefined
        const writer = stream.writable.getWriter()
        try {
          await writer.write(message)
        } finally {
          writer.releaseLock()
        }
        if (responseId !== undefined && pendingPermissions.delete(responseId) && pendingPermissions.size === 0) {
          for (const listener of [...permissionDrained]) listener()
        }
        written?.()
      },
    }),
  })
  void exited.promise.catch(() => clearTrackers())
  const rpc = <T>(request: Promise<T>) => Promise.race([exited.promise, request])
  return { connection, rpc, stop, close, reaped, promptWritten, pendingPermissions, permissionDrained }
}

export async function listSessions(
  command: readonly [string, ...string[]],
  cwd: string,
  signal: AbortSignal,
  options?: {
    readonly cursor?: string
    readonly env?: NodeJS.ProcessEnv
  },
): Promise<ListSessionsResult> {
  const client: Client = {
    requestPermission: async () => ({ outcome: { outcome: "cancelled" } }),
    sessionUpdate: async () => {},
  }
  const { connection, rpc, stop, close } = await openProcess(command, cwd, client, signal, options?.env)
  const interrupt = () => stop()
  signal.addEventListener("abort", interrupt, { once: true })
  try {
    const initialized = await rpc(connection.initialize({ protocolVersion: 1, clientCapabilities: {} }))
    if (initialized.protocolVersion !== 1) throw new Error("ACP agent does not support ACP protocol version 1")
    if (!initialized.agentCapabilities?.sessionCapabilities?.list) {
      return { supportsList: false, sessions: [] }
    }
    const targetCwd = canonicalPath(cwd)
    const sessions: ExternalSessionSummary[] = []
    const seenCursors = new Set<string>()
    let cursor = options?.cursor
    let nextCursor: string | undefined
    for (let page = 0; page < MAX_FILTERED_LIST_PAGES; page++) {
      signal.throwIfAborted()
      if (cursor !== undefined) {
        if (seenCursors.has(cursor)) {
          nextCursor = undefined
          break
        }
        seenCursors.add(cursor)
      }
      const response = await rpc(connection.listSessions({ cwd, ...(cursor !== undefined ? { cursor } : {}) }))
      for (const item of response.sessions) {
        if (!item.sessionId || !item.cwd) continue
        if (canonicalPath(item.cwd) !== targetCwd) continue
        sessions.push({
          sessionId: item.sessionId,
          cwd: item.cwd,
          ...(item.title ? { title: item.title } : {}),
          ...(item.updatedAt ? { updatedAt: item.updatedAt } : {}),
        })
      }
      nextCursor = response.nextCursor ?? undefined
      if (nextCursor !== undefined && seenCursors.has(nextCursor)) {
        nextCursor = undefined
      }
      if (sessions.length > 0 || !nextCursor) break
      cursor = nextCursor
    }
    signal.throwIfAborted()
    return {
      supportsList: true,
      sessions,
      ...(nextCursor ? { nextCursor } : {}),
    }
  } catch (cause) {
    if (signal.aborted) {
      if (signal.reason instanceof Error && signal.reason.name === "TimeoutError")
        throw new Error("ACP session listing timed out", { cause: signal.reason })
      throw signal.reason
    }
    const detail = cause instanceof Error ? cause.message : String(cause)
    throw new Error(`ACP session listing failed: ${detail}`, { cause })
  } finally {
    signal.removeEventListener("abort", interrupt)
    await close()
  }
}

export async function connect(
  command: readonly [string, ...string[]],
  cwd: string,
  client: Client,
  signal: AbortSignal,
  resume?: { sessionId: string; legacy?: boolean },
  mcpServers?: readonly McpServer[],
  env?: NodeJS.ProcessEnv,
  sessionMeta?: (initialized: InitializeResponse) => Record<string, unknown> | undefined,
) {
  const { connection, rpc, stop, close, reaped, promptWritten, pendingPermissions, permissionDrained } =
    await openProcess(command, cwd, client, signal, env)
  const interrupt = () => stop()
  signal.addEventListener("abort", interrupt, { once: true })
  try {
    const initialized = await rpc(connection.initialize({ protocolVersion: 1, clientCapabilities: {} }))
    if (initialized.protocolVersion !== 1) throw new Error("ACP agent does not support ACP protocol version 1")
    const meta = sessionMeta?.(initialized)
    const mcpCaps = initialized.agentCapabilities?.mcpCapabilities
    const servers = (mcpServers ?? []).filter((server) => {
      if ("type" in server && server.type === "http") return mcpCaps?.http === true
      if ("type" in server && server.type === "sse") return mcpCaps?.sse === true
      return true
    })
    const session = resume
      ? {
          ...(await rpc(
            initialized.agentCapabilities?.sessionCapabilities?.resume
              ? connection.resumeSession({
                  cwd,
                  sessionId: resume.sessionId,
                  mcpServers: servers,
                  ...(meta ? { _meta: meta } : {}),
                })
              : initialized.agentCapabilities?.loadSession
                ? connection.loadSession({
                    cwd,
                    sessionId: resume.sessionId,
                    mcpServers: servers,
                    ...(meta ? { _meta: meta } : {}),
                  })
                : Promise.reject(new Error("ACP session cannot be restored: agent does not support resume or load")),
          )),
          sessionId: resume.sessionId,
        }
      : await rpc(connection.newSession({ cwd, mcpServers: servers, ...(meta ? { _meta: meta } : {}) }))
    signal.throwIfAborted()
    const sessionId = session.sessionId
    return {
      close,
      closed: Promise.race([connection.closed, reaped]),
      session,
      agentInfo: initialized.agentInfo,
      agentCapabilities: initialized.agentCapabilities,
      mcpServers: servers.map((server) => server.name),
      image: initialized.agentCapabilities?.promptCapabilities?.image === true,
      prompt: (prompt: Parameters<typeof connection.prompt>[0]["prompt"], written?: () => void) => {
        promptWritten.push(written)
        try {
          return rpc(connection.prompt({ sessionId, prompt }))
        } catch (error) {
          promptWritten.pop()
          throw error
        }
      },
      permissionPending: () => pendingPermissions.size > 0,
      onPermissionDrained: (listener: () => void) => {
        permissionDrained.add(listener)
        return () => {
          permissionDrained.delete(listener)
        }
      },
      cancel: () => rpc(connection.cancel({ sessionId })),
      setConfig: (configId: string, value: string) =>
        rpc(connection.setSessionConfigOption({ sessionId, configId, value })),
      extension: (method: string, params: Record<string, unknown>) =>
        rpc(connection.extMethod(method, { ...params, sessionId })),
      sessionId,
    }
  } catch (cause) {
    await close()
    if (signal.aborted) {
      if (signal.reason instanceof Error && signal.reason.name === "TimeoutError")
        throw new Error("ACP setup timed out", { cause: signal.reason })
      throw signal.reason
    }
    const detail = cause instanceof Error ? cause.message : String(cause)
    throw new Error(`ACP setup failed: ${detail}`, { cause })
  } finally {
    signal.removeEventListener("abort", interrupt)
  }
}
