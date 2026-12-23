# DLG: no dialog for external ACP sessions

## TypeScript

With `experimental.acp_external_sessions` on, the palette has `session.external` ("Open external ACP session",
`packages/tui/src/app.tsx`), and the session list opens the same dialog on ctrl+e while the server lists an ACP
backend. The dialog (`packages/tui/src/component/dialog-external-session-list.tsx`) lists the sessions an ACP harness
keeps outside OpenCode and attaches one.

## Rust

Neither exists, with the flag on or off. A session attached elsewhere is listed and opens like any other.

## Reason

The flag is off by default, and the dialog has not been ported. `the_first_layer_follows_app_tsx` skips the command.
