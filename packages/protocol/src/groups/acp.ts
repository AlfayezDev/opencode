import { Location } from "@opencode/schema/location"
import { Provider } from "@opencode/schema/provider"
import { Session } from "@opencode/schema/session"
import { optional } from "@opencode/schema/schema"
import { Schema, Struct } from "effect"
import { HttpApiEndpoint, HttpApiGroup, OpenApi } from "effect/http-api"
import { ForbiddenError, InvalidRequestError, ProviderNotFoundError, ServiceUnavailableError } from "../errors.js"
import { LocationQuery, locationQueryOpenApi } from "./location.js"

const PublicSessionInfo = Schema.Struct({
  ...Struct.omit(Session.Info.fields, ["location"]),
  location: Location.PublicRef,
}).annotate({ identifier: "Session.Info" })

export const AcpBackendInfo = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  providerID: Provider.ID,
}).annotate({ identifier: "AcpBackendInfo" })

export const AcpExternalSession = Schema.Struct({
  sessionId: Schema.String,
  cwd: Schema.String,
  title: Schema.String.pipe(optional),
  updatedAt: Schema.String.pipe(optional),
}).annotate({ identifier: "AcpExternalSession" })

export const AcpExternalSessionList = Schema.Struct({
  supportsList: Schema.Boolean,
  sessions: Schema.Array(AcpExternalSession),
  nextCursor: Schema.String.pipe(optional),
  accountContext: Schema.String.pipe(optional),
}).annotate({ identifier: "AcpExternalSessionList" })

export const AcpOpenExternalPayload = Schema.Struct({
  sessionId: Schema.String,
  title: Schema.String.pipe(optional),
  accountContext: Schema.String.pipe(optional),
}).annotate({ identifier: "AcpOpenExternalPayload" })

export const AcpOpenExternalResponse = Schema.Struct({
  session: PublicSessionInfo,
  created: Schema.Boolean,
  backendID: Schema.String,
  externalSessionId: Schema.String,
}).annotate({ identifier: "AcpOpenExternalResponse" })

const AcpSessionsQuery = Schema.Struct({
  ...LocationQuery.fields,
  cursor: Schema.String.pipe(Schema.optional).annotateKey({
    description: "Opaque pagination cursor returned by a previous session/list response.",
  }),
})

export const AcpGroup = HttpApiGroup.make("server.acp")
  .add(
    HttpApiEndpoint.get("acp.backends", "/api/experimental/acp/backends", {
      query: LocationQuery,
      success: Location.response(Schema.Array(AcpBackendInfo)),
      error: [ForbiddenError],
    })
      .annotateMerge(locationQueryOpenApi)
      .annotateMerge(
        OpenApi.annotations({
          identifier: "experimental.acp.backends",
          summary: "List enabled ACP backends",
          description:
            "Return every ACP backend enabled for the selected location. Experimental: may change without compatibility guarantees.",
        }),
      ),
  )
  .add(
    HttpApiEndpoint.get("acp.sessions", "/api/experimental/acp/backends/:backend/sessions", {
      params: { backend: Schema.String },
      query: AcpSessionsQuery,
      success: Location.response(AcpExternalSessionList),
      error: [ForbiddenError, ProviderNotFoundError, ServiceUnavailableError],
    })
      .annotateMerge(locationQueryOpenApi)
      .annotateMerge(
        OpenApi.annotations({
          identifier: "experimental.acp.sessions",
          summary: "List external ACP sessions",
          description:
            "Query an enabled ACP backend for saved sessions belonging to the selected location using standard ACP session/list. Experimental: may change without compatibility guarantees.",
        }),
      ),
  )
  .add(
    HttpApiEndpoint.post("acp.open", "/api/experimental/acp/backends/:backend/sessions/open", {
      params: { backend: Schema.String },
      query: LocationQuery,
      payload: AcpOpenExternalPayload,
      success: AcpOpenExternalResponse,
      error: [ForbiddenError, ProviderNotFoundError, InvalidRequestError, ServiceUnavailableError],
    })
      .annotateMerge(locationQueryOpenApi)
      .annotateMerge(
        OpenApi.annotations({
          identifier: "experimental.acp.open",
          summary: "Attach an external ACP session",
          description:
            "Lazily bind an existing external ACP session ID to an OpenCode session in the selected location without spawning the ACP agent or falling back to session/new. Attaches without sending a prompt; the harness checks the session when you first continue it, and project matching depends on the harness. Reopening the same target reuses its OpenCode session. Experimental: may change without compatibility guarantees.",
        }),
      ),
  )
  .annotateMerge(OpenApi.annotations({ title: "experimental" }))
