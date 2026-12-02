# Restricted Google Chat receiver

This fork augments the stock Google Chat webhook; it does not replace its authentication.

- Requires explicit stable `allowedSenderIds`. Optional `senderEmails` maps verified IDs to aliases already present in the stock channel configuration. Never resolve identities by display name.
- Both the stock channel's `groupAllowFrom` and exact space's `users` must permit that identity. Disabled/unconfigured spaces and absent policy fail closed.
- Bot-mention annotations are owned exclusively by the authenticated stock webhook. Pub/Sub handles ordinary messages only. Do not disable that webhook.
- `reuseGoogleChatSession` resolves inbound routing through the existing `googlechat` channel, retaining its space-level conversation when thread isolation is false. It does not merge private/group contexts.
- `CommandAuthorized` is false: chat participation is not privileged command authorization.
- Pub/Sub pull and acknowledge use the existing service account with `pubsub` scope. Workspace Events and message reads use the separate user's read-only OAuth token. No additional user scopes are needed for text reception/replies.
- `oauth.clientFile` reads a Desktop OAuth client's private JSON without putting secrets into OpenClaw config. Tokens remain in the original private file; refreshed access tokens stay in memory.
- Workspace subscriptions are renewed with PATCH, with long-running-operation completion verified. No estimated expiry is treated as successful renewal.
- Accepted events are atomically journaled before ACK. Pending events survive restart; completed names deduplicate redelivery. Polling is serial. This provides at-least-once recovery, not exactly-once delivery across a crash during an external send; review pending work before manual recovery if a partial reply was already sent.
- Cross-agent automatic dispatch is disabled. Outbound Chat API requests are limited to configured spaces. Automatic reactions are not used.

## Configuration

Store configuration under `plugins.entries.googlechatpubsub.config`; enable the plugin entry. Required fields are the original project/topic/subscription/bindings/OAuth settings plus `allowedSenderIds`, `botUser`, and, for email-based native allowlists, `senderEmails`. Keep these local; do not commit deployment identities or credentials.

## Verification

Run `npm ci --ignore-scripts --legacy-peer-deps`, `npm run build`, `npm run typecheck`, and `npm test`. The OpenClaw peer must be available for typecheck. Live acceptance requires an allowlisted human's ordinary message and an @mention, checking one reply each, correct threads, restart recovery, and renewal. Do not claim live validation from unit tests alone.

Rollback: disable `googlechatpubsub` in OpenClaw. The standard webhook remains configured and usable; no Chat app visibility or membership changes are required.
