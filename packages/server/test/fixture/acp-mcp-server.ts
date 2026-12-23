import { appendFileSync } from "node:fs"
import { createInterface } from "node:readline"

for await (const line of createInterface({ input: process.stdin })) {
  const request = JSON.parse(line)
  if (request.id === undefined) continue
  const result =
    request.method === "initialize"
      ? {
          protocolVersion: "2025-03-26",
          capabilities: { tools: {} },
          serverInfo: { name: "fixture", version: "1" },
          instructions: "Fixture instructions: echo returns fixture-result.",
        }
      : request.method === "tools/list"
        ? { tools: [{ name: "echo", description: "Fixture echo", inputSchema: { type: "object", properties: {} } }] }
        : request.method === "tools/call"
          ? (() => {
              appendFileSync(".acp-mcp-calls", "called\n")
              return { content: [{ type: "text", text: "fixture-result" }] }
            })()
          : {}
  console.log(JSON.stringify({ jsonrpc: "2.0", id: request.id, result }))
}
