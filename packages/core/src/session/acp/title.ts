import { Effect } from "effect"
import { TextBoundary } from "@opencode/util/text-boundary"
import { generateText, type Target } from "./generate.js"

const TITLE_MS = 30_000
const TITLE_MAX_INPUT = 2_000

export const generateTitle = Effect.fn("SessionAcpTurn.generateTitle")(function* (
  input: Target & ({ text: string } | { prompt: string }),
) {
  if (!input.backend.withTextProfile) return
  const prompt =
    "prompt" in input
      ? input.prompt
      : `Here is the first message of the conversation:\n\n<message>\n${TextBoundary.head(input.text.trim(), TITLE_MAX_INPUT)}\n</message>\n\nReply with only a short title.`
  if ("text" in input && !input.text.trim()) return
  return yield* generateText({ ...input, prompt }).pipe(
    Effect.timeout(TITLE_MS),
    Effect.map((text) =>
      text
        .split("\n")
        .map((line) => line.trim())
        .find(Boolean),
    ),
    Effect.orElseSucceed(() => undefined),
  )
})
