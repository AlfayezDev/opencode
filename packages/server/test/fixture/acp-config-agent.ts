import { createInterface } from "node:readline"

const stateFile = Bun.file(".acp-config-state.json")
const sessionId = "cfg-acp-session-1"
let selectedModel = "alpha"
let promptCount: number | undefined

const send = (body: object) => console.log(JSON.stringify({ jsonrpc: "2.0", ...body }))

const configOptions = () => [
  {
    id: "model",
    name: "Model",
    category: "model",
    type: "select",
    currentValue: selectedModel,
    options: [
      { value: "alpha", name: "Alpha" },
      { value: "beta", name: "Beta" },
    ],
  },
]

for await (const line of createInterface({ input: process.stdin })) {
  if (!line.trim()) continue
  const request = JSON.parse(line)
  const reply = (result: object) => send({ id: request.id, result })
  switch (request.method) {
    case "initialize":
      reply({ protocolVersion: 1, agentCapabilities: { sessionCapabilities: { resume: {} } } })
      break
    case "session/new":
      promptCount = 0
      reply({ sessionId, configOptions: configOptions() })
      break
    case "session/resume":
      if (request.params?.sessionId === sessionId && (await stateFile.exists())) {
        const saved = await stateFile.json()
        promptCount = Number(saved.promptCount ?? 0)
        selectedModel = String(saved.selectedModel ?? "alpha")
        reply({ configOptions: configOptions() })
        break
      }
      send({ id: request.id, error: { code: -32602, message: "Session not found" } })
      break
    case "session/set_config_option":
      if (request.params?.configId === "model" && typeof request.params?.value === "string") {
        selectedModel = request.params.value
      }
      reply({ configOptions: configOptions() })
      break
    case "session/prompt": {
      if (promptCount === undefined) throw new Error("No ACP session was opened")
      promptCount += 1
      await Bun.write(stateFile, JSON.stringify({ promptCount, selectedModel }))
      const sentinel = process.env.CUSTOM_ACP_SENTINEL ?? "unset"
      send({
        method: "session/update",
        params: {
          sessionId,
          update: {
            sessionUpdate: "agent_message_chunk",
            content: {
              type: "text",
              text: `CONFIG_ACP_REPLY:${promptCount}:model=${selectedModel}:env=${sentinel}`,
            },
          },
        },
      })
      reply({ stopReason: "end_turn" })
      break
    }
    default:
      send({ id: request.id, error: { code: -32601, message: "Method not found" } })
  }
}
