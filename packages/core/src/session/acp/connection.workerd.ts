import path from "node:path"
import type { Connect, ListSessions } from "./connection.js"

// workerd cannot spawn local ACP processes, and the Antigravity plugin skips itself there.
export const supported = false

export const connect: Connect = async () => {
  throw new Error("ACP connections are unavailable on the workerd runtime")
}

export const listSessions: ListSessions = async () => {
  throw new Error("ACP connections are unavailable on the workerd runtime")
}

export function canonicalPath(directory: string) {
  return path.resolve(directory)
}
