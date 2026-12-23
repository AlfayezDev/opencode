import { KV } from "@opencode/core/kv"
import { Session } from "@opencode/core/session"
import { SessionAcpExternal } from "@opencode/core/session/acp/external"
import {
  ForbiddenError,
  InvalidRequestError,
  ProviderNotFoundError,
  ServiceUnavailableError,
} from "@opencode/protocol/errors"
import { Effect } from "effect"
import { HttpApiBuilder } from "effect/http-api"
import { Api } from "../api"
import { response } from "../location"

export const AcpHandler = HttpApiBuilder.group(Api, "server.acp", (handlers) =>
  Effect.gen(function* () {
    const kv = yield* KV.Service
    const sessions = yield* Session.Service
    return handlers
      .handle(
        "acp.backends",
        Effect.fnUntraced(function* () {
          return yield* response(
            SessionAcpExternal.listBackends().pipe(
              Effect.catchTag(
                "SessionAcpExternal.FeatureDisabledError",
                (error) => new ForbiddenError({ message: error.message }),
              ),
            ),
          )
        }),
      )
      .handle(
        "acp.sessions",
        Effect.fnUntraced(function* (ctx) {
          return yield* response(
            SessionAcpExternal.listExternalSessions({
              backendID: ctx.params.backend,
              cursor: ctx.query.cursor,
            }).pipe(
              Effect.catchTag(
                "SessionAcpExternal.FeatureDisabledError",
                (error) => new ForbiddenError({ message: error.message }),
              ),
              Effect.catchTag(
                "SessionAcpExternal.BackendNotFoundError",
                (error) =>
                  new ProviderNotFoundError({
                    providerID: error.backendID,
                    message: error.message,
                  }),
              ),
              Effect.catchTag(
                "SessionAcpExternal.BackendUnavailableError",
                (error) =>
                  new ServiceUnavailableError({
                    service: error.backendID,
                    message: error.message,
                  }),
              ),
              Effect.catchTag(
                "SessionAcpExternal.ListFailedError",
                (error) =>
                  new ServiceUnavailableError({
                    service: error.backendID,
                    message: error.message,
                  }),
              ),
            ),
          )
        }),
      )
      .handle(
        "acp.open",
        Effect.fnUntraced(function* (ctx) {
          return yield* SessionAcpExternal.openExternalSession({
            backendID: ctx.params.backend,
            sessionId: ctx.payload.sessionId,
            title: ctx.payload.title,
            accountContext: ctx.payload.accountContext,
          }).pipe(
            Effect.provideService(KV.Service, kv),
            Effect.provideService(Session.Service, sessions),
            Effect.catchTag(
              "SessionAcpExternal.FeatureDisabledError",
              (error) => new ForbiddenError({ message: error.message }),
            ),
            Effect.catchTag(
              "SessionAcpExternal.BackendNotFoundError",
              (error) =>
                new ProviderNotFoundError({
                  providerID: error.backendID,
                  message: error.message,
                }),
            ),
            Effect.catchTag(
              "SessionAcpExternal.BackendUnavailableError",
              (error) =>
                new ServiceUnavailableError({
                  service: error.backendID,
                  message: error.message,
                }),
            ),
            Effect.catchTag(
              "Session.FolderNotFoundError",
              (error) => new InvalidRequestError({ message: error.message }),
            ),
            Effect.catchTag(
              "SessionAcpExternal.InvalidSessionIdError",
              (error) =>
                new InvalidRequestError({
                  field: "sessionId",
                  message: error.message,
                }),
            ),
            Effect.catchTag(
              "SessionAcpExternal.AccountContextMismatchError",
              (error) =>
                new InvalidRequestError({
                  field: "accountContext",
                  message: error.message,
                }),
            ),
            Effect.catchTag(
              "Session.NotFoundError",
              (error) =>
                new InvalidRequestError({
                  message: error.message,
                }),
            ),
          )
        }),
      )
  }),
)
