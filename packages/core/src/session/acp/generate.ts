import type { Client } from "@agentclientprotocol/sdk"
import { Effect } from "effect"
import type { AcpBackend } from "./backend.js"

export interface Target {
  backend: AcpBackend.Descriptor
  cwd: string
  modelID?: string
  account?: AcpBackend.Account
}

export class ProfileError extends Error {}
export class AuthenticationError extends Error {}
export class QuotaError extends Error {
  readonly retryAfterMs?: number
  constructor(message: string, retryAfterMs?: number) {
    super(message)
    this.retryAfterMs = retryAfterMs
  }
}

export const generateText = Effect.fn("SessionAcpTurn.generateText")(function* (input: Target & { prompt: string }) {
  const warnings: string[] = []
  let task: Promise<string> | undefined
  return yield* Effect.tryPromise({
    try: (signal) => (task = generate(signal)),
    catch: (cause) => (cause instanceof Error ? cause : new Error(String(cause))),
  }).pipe(
    Effect.onInterrupt(() =>
      Effect.promise(async () => {
        await task?.catch(() => undefined)
      }),
    ),
    // A failed cleanup must neither hide the primary failure nor invite a
    // retry of an already billed response. Never log peer errors or HOME.
    Effect.ensuring(
      Effect.suspend(() => Effect.forEach(warnings, (message) => Effect.logWarning(message), { discard: true })),
    ),
  )

  function generate(signal: AbortSignal) {
    const backend = input.backend
    if (!backend.withTextProfile) {
      return Promise.reject(new ProfileError(`${backend.name} does not support restricted ACP text generation`))
    }
    return backend.withTextProfile(
      backend.command,
      input.account,
      (directory) =>
        warnings.push(
          `ACP text cleanup failed: check temporary directory ${directory} for residual settings or an account link`,
        ),
      (profile) => request(signal, profile),
    )
  }

  async function request(
    signal: AbortSignal,
    profile: {
      command: AcpBackend.Descriptor["command"]
      cwd: string
      env?: NodeJS.ProcessEnv
    },
  ) {
    signal.throwIfAborted()
    const denied = new Error("ACP text generation attempted a tool call")
    const controller = new AbortController()
    const active = AbortSignal.any([signal, controller.signal])
    let outputText = ""
    let promptStarted = false
    let stage = "connection"
    let peer: AcpBackend.Peer | undefined
    let closing: Promise<void> | undefined
    const close = () => peer && (closing ??= peer.close())
    const abort = () => void close()?.catch(() => {})
    const block = () => {
      controller.abort(denied)
      return { outcome: { outcome: "cancelled" as const } }
    }
    const client: Client = {
      requestPermission: block,
      sessionUpdate: ({ sessionId, update }) => {
        if (active.aborted) return
        if (update.sessionUpdate === "tool_call" || update.sessionUpdate === "tool_call_update") {
          block()
          return
        }
        if (!promptStarted || sessionId !== peer?.sessionId || update.sessionUpdate !== "agent_message_chunk") return
        if (update.content.type === "text") outputText += update.content.text
      },
    }
    try {
      peer = await input.backend.connect(
        profile.command,
        profile.cwd,
        client,
        active,
        undefined,
        undefined,
        profile.env,
      )
      active.addEventListener("abort", abort, { once: true })
      active.throwIfAborted()
      if (input.modelID !== undefined) {
        stage = "model selection"
        if (!peer.select) throw new Error("ACP agent does not provide model selection")
        await peer.select(input.modelID)
      }
      active.throwIfAborted()
      stage = "permission mode selection"
      await peer.selectTextMode?.()
      active.throwIfAborted()
      stage = "prompt"
      const response = await peer.prompt(
        [{ type: "text", text: `${input.prompt}\n\nDo not invoke any tools.` }],
        () => {
          promptStarted = true
        },
      )
      active.throwIfAborted()
      stage = "response"
      if (response.stopReason !== "end_turn") throw new Error(`ACP generation stopped: ${response.stopReason}`)
      const quota = input.backend.detectQuotaBanner?.(outputText)
      if (quota) {
        throw new QuotaError(
          typeof quota === "string" ? quota : quota.message,
          typeof quota === "string" ? undefined : quota.retryAfterMs,
        )
      }
      if (!outputText.trim()) throw new Error("ACP returned no text")
      return outputText
    } catch (cause) {
      if (controller.signal.aborted) throw denied
      if (cause instanceof QuotaError) throw cause
      const rpc = cause instanceof Error && cause.cause instanceof Error ? cause.cause : cause
      if (rpc instanceof Error && "code" in rpc && rpc.code === -32000)
        throw new AuthenticationError("ACP authentication required")
      throw new Error(`ACP text generation failed during ${stage}`)
    } finally {
      active.removeEventListener("abort", abort)
      client.sessionUpdate = () => {}
      await close()?.catch(() => {
        warnings.push("ACP text cleanup failed: could not close peer")
      })
    }
  }
})
