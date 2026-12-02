/// <reference path="./sdk-compat.d.ts" />
/**
 * googlechatpubsub — OpenClaw channel plugin
 *
 * Listens to Google Chat spaces via Workspace Events API + Cloud Pub/Sub.
 * Routes messages to agents by keyword or alwaysListen rules.
 * Processes messages IN-PROCESS via the OpenClaw pipeline (proper sessions).
 * Replies via Google Chat API using service account credentials.
 *
 * No @mention required. Messages arrive via Pub/Sub, not the Chat webhook.
 */

import { readFileSync, writeFileSync, existsSync, mkdirSync } from "node:fs";
import { resolve, join, extname } from "node:path";
import { runInDetachedAsyncContext } from "openclaw/plugin-sdk/concurrency-runtime";
import { Inbox, senderAllowed, isWebhookOwned, validMessage, replyThreadFor } from "./security.js";
import { createSign, randomUUID } from "node:crypto";
import {
  resolveInboundRouteEnvelopeBuilderWithRuntime,
} from "openclaw/plugin-sdk/inbound-envelope";
import {
  createReplyPrefixOptions,
} from "openclaw/plugin-sdk/channel-outbound";

// ── Types ────────────────────────────────────────────────────────────────────

interface AgentBinding {
  agentId: string;
  mentionKeyword?: string;
  alwaysListen?: boolean;
}

interface SpaceBinding {
  space: string;
  replyInThread?: boolean;
  threadSessionIsolation?: boolean;
  agents: AgentBinding[];
}

interface PubSubConfig {
  enabled?: boolean;
  projectId: string;
  topicId: string;
  subscriptionId: string;
  pollIntervalSeconds?: number;
  renewalBufferMinutes?: number;
  serviceAccountFile?: string;
  oauth: {
    clientId?: string;
    clientSecret?: string;
    clientFile?: string;
    redirectUri?: string;
    tokensFile: string;
  };
  bindings: SpaceBinding[];
  crossAgentDispatch?: boolean;
  silentReply?: boolean;
  allowedSenderIds?: string[];
  senderEmails?: Record<string, string>;
  botUser?: string;
  reactionsEnabled?: boolean;
  reuseGoogleChatSession?: boolean;
  ownSpaceIngress?: boolean;
}

interface RoutingEntry {
  keywordAgents: Map<string, AgentBinding>;
  alwaysListen: AgentBinding[];
  pattern: RegExp | null;
  replyInThread: boolean;
  threadSessionIsolation: boolean;
}

interface TokenCache {
  token: string | null;
  expiresAt: number;
}

// ── State (module-scoped) ────────────────────────────────────────────────────

let config: PubSubConfig;
let serviceAccountFile: string;
let routingTable: Map<string, RoutingEntry>;
let targetSpaces: Set<string>;
let oauthCache: TokenCache = { token: null, expiresAt: 0 };
let botCache: TokenCache = { token: null, expiresAt: 0 };
let processedMsgIds = new Set<string>();
/**
 * Chat member name (`users/<id>`) of the OAuth identity this plugin sends as.
 *
 * `attachments:upload` only accepts USER auth, so attachment messages the bot
 * posts are recorded by Google with `sender.type === "HUMAN"` and this id — they
 * are indistinguishable from a real person by type alone, and would otherwise be
 * re-ingested as fresh inbound messages (self-echo feedback loop).
 *
 * Latched opportunistically from the `sender.name` of messages this plugin
 * creates; stays null until the first successful send resolves it.
 */
let selfUserId: string | null = null;
let lastRenewalCheck = 0;
let subscriptionState: Record<string, any> = {};
let logger: any;
let pluginApi: any; // Store the full api object for runtime access
let inbox: Inbox;
let polling = false;
let subscriberCache: TokenCache = { token: null, expiresAt: 0 };
let pollTimer: ReturnType<typeof setInterval> | null = null;

const MAX_DEDUP = 500;

/**
 * Record a message id as already handled.
 *
 * Used for inbound dedup and, critically, for every message this plugin sends:
 * outbound ids are registered immediately so an echoed copy arriving over
 * Pub/Sub is dropped even before `selfUserId` has been resolved.
 */
function markProcessed(msgName?: string | null): void {
  if (!msgName) return;
  if (processedMsgIds.size > MAX_DEDUP) processedMsgIds.clear();
  processedMsgIds.add(msgName);
}

/**
 * True when an inbound message was posted by this plugin itself.
 *
 * Only meaningful once `selfUserId` is known; until then this is a no-op and
 * the outbound dedup in `markProcessed()` is what prevents the echo.
 */
function isSelfMessage(sender: any): boolean {
  return Boolean(selfUserId) && sender?.name === selfUserId;
}

/**
 * Latch this plugin's own Chat identity from a message it just created.
 * Idempotent and best-effort: the first send that reports a sender wins.
 */
function rememberSelfIdentity(created: any): void {
  if (selfUserId) return;
  const name = created?.sender?.name;
  if (typeof name === "string" && name.startsWith("users/")) {
    selfUserId = name;
    logger?.info(`[self] Resolved own Chat identity: ${selfUserId}`);
  }
}
const RENEWAL_INTERVAL = 300_000; // 5 min
const SUBSCRIPTION_TTL = 14_400; // 4h in seconds
const STATE_FILE_NAME = "gchat-pubsub-subscription-state.json";

// ── Per-session message queue (prevents drops when session is busy) ──────────

interface QueuedMessage {
  agent: AgentBinding;
  space: string;
  spaceDisplayName: string;
  senderId: string;
  senderName: string;
  text: string;
  messageName: string;
  threadName: string;
  eventTime: string;
  replyInThread: boolean;
  threadSessionIsolation: boolean;
  attachmentPaths: string[];
  crossDispatchChainKey?: string;
}

/** Sessions currently running a pipeline dispatch */
const sessionBusy = new Set<string>();

/** Queued messages waiting for a busy session to finish */
const sessionQueue = new Map<string, QueuedMessage[]>();

/** Cross-agent dispatch chain tracker — prevents infinite loops */
const crossDispatchChains = new Map<string, Set<string>>();
const CROSS_DISPATCH_TTL_MS = 5 * 60 * 1000; // clean up chains after 5 min

/**
 * Derive the session key that processMessageInPipeline would use.
 * Must mirror the logic in processMessageInPipeline's resolveInboundRoute call.
 */
function deriveSessionKey(agentId: string, space: string, threadName: string, threadSessionIsolation: boolean): string {
  const threadId = threadName ? threadName.split("/").pop() : "";
  const peerId = threadSessionIsolation && threadId
    ? `${space}:thread:${threadId}`
    : space;
  return `agent:${agentId}:googlechatpubsub:group:${peerId}`.toLowerCase();
}

/**
 * Process a message through the pipeline, with queue support.
 * If the session is busy, the message is queued and will be processed
 * when the current pipeline completes.
 */
async function dispatchOrQueue(msg: QueuedMessage): Promise<void> {
  const sessionKey = deriveSessionKey(
    msg.agent.agentId,
    msg.space,
    msg.threadName,
    msg.threadSessionIsolation
  );

  if (sessionBusy.has(sessionKey)) {
    const queue = sessionQueue.get(sessionKey) || [];
    queue.push(msg);
    sessionQueue.set(sessionKey, queue);
    logger.info(`📥 [${msg.agent.agentId}] Queued message for busy session ${sessionKey} (queue depth: ${queue.length})`);
    return;
  }

  sessionBusy.add(sessionKey);
  try {
    await processMessageInPipeline({
      agentId: msg.agent.agentId,
      space: msg.space,
      spaceDisplayName: msg.spaceDisplayName,
      senderId: msg.senderId,
      senderName: msg.senderName,
      text: msg.text,
      messageName: msg.messageName,
      threadName: msg.threadName,
      eventTime: msg.eventTime,
      replyInThread: msg.replyInThread,
      threadSessionIsolation: msg.threadSessionIsolation,
      attachmentPaths: msg.attachmentPaths,
      crossDispatchChainKey: msg.crossDispatchChainKey,
    });
    logger.info(`✅ [${msg.agent.agentId}] Pipeline complete for ${msg.space}`);
  } catch (err: any) {
    logger.error(`[${msg.agent.agentId}] Pipeline error: ${err.message}`);
    throw err;
  } finally {
    sessionBusy.delete(sessionKey);
  }

  await drainQueue(sessionKey);
}

/**
 * Process any queued messages for a session that just finished.
 */
async function drainQueue(sessionKey: string): Promise<void> {
  const queue = sessionQueue.get(sessionKey);
  if (!queue || queue.length === 0) {
    sessionQueue.delete(sessionKey);
    return;
  }

  const next = queue.shift()!;
  if (queue.length === 0) {
    sessionQueue.delete(sessionKey);
  }

  logger.info(`📤 [${next.agent.agentId}] Draining queued message for ${sessionKey} (remaining: ${queue?.length ?? 0})`);

  sessionBusy.add(sessionKey);
  try {
    await processMessageInPipeline({
      agentId: next.agent.agentId,
      space: next.space,
      spaceDisplayName: next.spaceDisplayName,
      senderId: next.senderId,
      senderName: next.senderName,
      text: next.text,
      messageName: next.messageName,
      threadName: next.threadName,
      eventTime: next.eventTime,
      replyInThread: next.replyInThread,
      threadSessionIsolation: next.threadSessionIsolation,
      attachmentPaths: next.attachmentPaths,
      crossDispatchChainKey: next.crossDispatchChainKey,
    });
    logger.info(`✅ [${next.agent.agentId}] Queued pipeline complete for ${next.space}`);
  } catch (err: any) {
    logger.error(`[${next.agent.agentId}] Queued pipeline error: ${err.message}`);
  } finally {
    sessionBusy.delete(sessionKey);
  }

  await drainQueue(sessionKey);
}

/**
 * Cross-agent dispatch: when an agent's reply mentions other agents' keywords,
 * internally route to those agents so they see the message.
 * Only runs when config.crossAgentDispatch === true.
 * Prevents infinite loops via a per-chain dispatch tracker.
 */
async function crossAgentDispatch(params: {
  replyText: string;
  sourceAgentId: string;
  space: string;
  spaceDisplayName: string;
  senderName: string;
  messageName: string;
  threadName: string;
  replyInThread: boolean;
  threadSessionIsolation: boolean;
  chainKey: string;
}): Promise<void> {
  const {
    replyText, sourceAgentId, space, spaceDisplayName,
    senderName, messageName, threadName,
    replyInThread, threadSessionIsolation, chainKey,
  } = params;

  const entry = routingTable.get(space);
  if (!entry || !entry.pattern) return;

  let chain = crossDispatchChains.get(chainKey);
  if (!chain) {
    chain = new Set<string>();
    crossDispatchChains.set(chainKey, chain);
    setTimeout(() => crossDispatchChains.delete(chainKey), CROSS_DISPATCH_TTL_MS);
  }

  const matches = replyText.matchAll(new RegExp(entry.pattern.source, "gi"));
  const toDispatch: AgentBinding[] = [];

  for (const m of matches) {
    const kw = m[1].toLowerCase();
    const agent = entry.keywordAgents.get(kw);
    if (!agent) continue;
    if (agent.agentId === sourceAgentId) continue;
    if (chain.has(agent.agentId)) continue;
    if (agent.alwaysListen) continue;
    toDispatch.push(agent);
    chain.add(agent.agentId);
    logger.info(`🔀 Cross-dispatch: ${sourceAgentId} mentioned '${kw}' → dispatching to ${agent.agentId}`);
  }

  if (!toDispatch.length) return;

  chain.add(sourceAgentId);

  const contextText = `[via ${senderName}] ${replyText}`;

  const dispatchPromises: Promise<void>[] = [];
  for (const agent of toDispatch) {
    logger.info(`🔀 [${agent.agentId}] Cross-dispatch from ${sourceAgentId} in ${space}`);
    dispatchPromises.push(
      dispatchOrQueue({
        agent,
        space,
        spaceDisplayName,
        senderId: `bot:${sourceAgentId}`,
        senderName,
        text: contextText,
        messageName: messageName + ":xdispatch:" + agent.agentId,
        threadName,
        eventTime: new Date().toISOString(),
        replyInThread,
        threadSessionIsolation,
        attachmentPaths: [],
        crossDispatchChainKey: chainKey,
      })
    );
  }
  await Promise.all(dispatchPromises);
}

// ── HTTP helper (stdlib only) ────────────────────────────────────────────────

async function httpJson(
  url: string,
  opts: { method?: string; headers?: Record<string, string>; body?: any; timeoutMs?: number } = {}
): Promise<{ status: number; data: any }> {
  const { method = "GET", headers = {}, body, timeoutMs = 15000 } = opts;
  if (config && url.startsWith('https://chat.googleapis.com/')) {
    const match = new URL(url).pathname.match(/spaces\/[^/]+/);
    if (match && targetSpaces && !targetSpaces.has(match[0])) throw new Error('Chat target outside configured spaces');
  }
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetch(url, {
      method,
      headers: { "Content-Type": "application/json", ...headers },
      body: body ? JSON.stringify(body) : undefined,
      signal: controller.signal,
    });
    clearTimeout(timer);
    const text = await res.text();
    let data: any;
    try {
      data = JSON.parse(text);
    } catch {
      data = text;
    }
    return { status: res.status, data };
  } catch (e: any) {
    clearTimeout(timer);
    if (e.name === "AbortError") {
      throw new Error(`HTTP request timed out after ${timeoutMs}ms: ${method} ${url}`);
    }
    throw e;
  }
}

async function httpForm(
  url: string,
  params: Record<string, string>
): Promise<any> {
  const body = new URLSearchParams(params).toString();
  const res = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body,
  });
  return res.json();
}

// ── Auth ─────────────────────────────────────────────────────────────────────

async function getOAuthToken(): Promise<string> {
  const now = Date.now() / 1000;
  if (oauthCache.token && now < oauthCache.expiresAt - 60) {
    return oauthCache.token;
  }

  const tokensFile = config.oauth.tokensFile;
  let tokens: any;
  try {
    tokens = JSON.parse(readFileSync(tokensFile, "utf-8"));
  } catch {
    throw new Error(`Cannot read OAuth tokens from ${tokensFile}`);
  }

  if (config.oauth.clientFile) {
    const client = JSON.parse(readFileSync(config.oauth.clientFile, "utf8")).installed;
    tokens.client_id = client.client_id;
    tokens.client_secret = client.client_secret;
  }
  const result = await httpForm("https://oauth2.googleapis.com/token", {
    client_id: config.oauth.clientId || tokens.client_id,
    client_secret: config.oauth.clientSecret || tokens.client_secret,
    refresh_token: tokens.refresh_token,
    grant_type: "refresh_token",
  });

  if (!result.access_token) {
    throw new Error(`OAuth refresh failed: ${JSON.stringify(result)}`);
  }

  oauthCache.token = result.access_token;
  oauthCache.expiresAt = now + (result.expires_in || 3600);

  tokens.access_token = result.access_token;
  if (result.refresh_token) tokens.refresh_token = result.refresh_token;
  // Refresh tokens remain in their private original file; access tokens stay in memory.

  logger.info(`OAuth token refreshed (expires in ${result.expires_in}s)`);
  return result.access_token;
}

async function getBotToken(scope = "https://www.googleapis.com/auth/chat.bot", cache = botCache): Promise<string> {
  const now = Date.now() / 1000;
  if (cache.token && now < cache.expiresAt - 60) {
    return cache.token;
  }

  const sa = JSON.parse(readFileSync(serviceAccountFile, "utf-8"));
  const iat = Math.floor(now);
  const exp = iat + 3600;

  const header = Buffer.from(JSON.stringify({ alg: "RS256", typ: "JWT" })).toString("base64url");
  const payload = Buffer.from(
    JSON.stringify({
      iss: sa.client_email,
      scope:
        scope,
      aud: "https://oauth2.googleapis.com/token",
      iat,
      exp,
    })
  ).toString("base64url");

  const signer = createSign("RSA-SHA256");
  signer.update(`${header}.${payload}`);
  const signature = signer.sign(sa.private_key, "base64url");
  const jwt = `${header}.${payload}.${signature}`;

  const result = await httpForm("https://oauth2.googleapis.com/token", {
    grant_type: "urn:ietf:params:oauth:grant-type:jwt-bearer",
    assertion: jwt,
  });

  if (!result.access_token) throw new Error("Service-account token exchange failed");
  cache.token = result.access_token;
  cache.expiresAt = now + 3000;
  logger.info("Bot SA token minted (valid ~50 min)");
  return result.access_token;
}

// ── Routing ──────────────────────────────────────────────────────────────────

function buildRoutingTable(
  bindings: SpaceBinding[]
): Map<string, RoutingEntry> {
  const table = new Map<string, RoutingEntry>();

  for (const binding of bindings) {
    const keywordAgents = new Map<string, AgentBinding>();
    const alwaysListen: AgentBinding[] = [];
    const keywords: string[] = [];

    for (const agent of binding.agents) {
      const kw = (agent.mentionKeyword || "").toLowerCase();
      if (kw) {
        keywordAgents.set(kw, agent);
        keywords.push(kw.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"));
      }
      if (agent.alwaysListen) {
        alwaysListen.push(agent);
      }
    }

    let pattern: RegExp | null = null;
    if (keywords.length) {
      pattern = new RegExp(
        `(?:^|[\\s@<])(${keywords.join("|")})(?:[\\s>,.:!?'")}]|$)`,
        "i"
      );
    }

    const replyInThread = binding.replyInThread ?? false;
    // threadSessionIsolation defaults to true when replyInThread is enabled
    const threadSessionIsolation = binding.threadSessionIsolation ?? replyInThread;

    table.set(binding.space, { keywordAgents, alwaysListen, pattern, replyInThread, threadSessionIsolation });
  }

  return table;
}

function routeMessage(text: string, space: string): AgentBinding[] {
  const entry = routingTable.get(space);
  if (!entry) return [];

  const matched: AgentBinding[] = [];
  const seen = new Set<string>();

  // 1) Always include alwaysListen agents
  for (const agent of entry.alwaysListen) {
    if (!seen.has(agent.agentId)) {
      matched.push(agent);
      seen.add(agent.agentId);
    }
  }

  // 2) Add keyword-matched agents on top (deduped)
  if (entry.pattern) {
    const matches = text.matchAll(new RegExp(entry.pattern.source, "gi"));
    for (const m of matches) {
      const kw = m[1].toLowerCase();
      const agent = entry.keywordAgents.get(kw);
      if (agent && !seen.has(agent.agentId)) {
        matched.push(agent);
        seen.add(agent.agentId);
        logger.info(`🎯 Keyword '${kw}' → agent '${agent.agentId}'`);
      }
    }
  }

  if (matched.length) {
    logger.info(`📨 Routed to ${matched.length} agent(s): ${matched.map(a => a.agentId).join(', ')}`);
  }

  return matched;
}

// ── Pub/Sub ──────────────────────────────────────────────────────────────────

async function pullMessages(token: string): Promise<any[]> {
  const sub = `projects/${config.projectId}/subscriptions/${config.subscriptionId}`;
  const { status, data } = await httpJson(
    `https://pubsub.googleapis.com/v1/${sub}:pull`,
    {
      method: "POST",
      headers: { Authorization: `Bearer ${token}` },
      body: { maxMessages: 10, returnImmediately: true },
    }
  );
  if (status >= 400) throw new Error(`Pub/Sub pull failed (${status})`);
  return data.receivedMessages || [];
}

async function ackMessages(token: string, ackIds: string[]): Promise<void> {
  if (!ackIds.length) return;
  const sub = `projects/${config.projectId}/subscriptions/${config.subscriptionId}`;
  const { status } = await httpJson(`https://pubsub.googleapis.com/v1/${sub}:acknowledge`, {
    method: "POST",
    headers: { Authorization: `Bearer ${token}` },
    body: { ackIds },
  });
  if (status >= 400) throw new Error(`Pub/Sub acknowledge failed (${status})`);
}

// ── Workspace Events subscriptions ──────────────────────────────────────────

function resolveStateDir(): string {
  return pluginApi?.runtime?.state?.resolveStateDir?.() || resolve(process.cwd(), '..');
}

function loadSubState(): Record<string, any> {
  const stateDir = resolveStateDir();
  const fp = resolve(stateDir, STATE_FILE_NAME);
  if (existsSync(fp)) {
    try {
      return JSON.parse(readFileSync(fp, "utf-8"));
    } catch {}
  }
  return { subscriptions: {} };
}

function saveSubState(state: Record<string, any>): void {
  const stateDir = resolveStateDir();
  const fp = resolve(stateDir, STATE_FILE_NAME);
  writeFileSync(fp, JSON.stringify(state, null, 2));
}

async function finishOperation(data: any, token: string): Promise<any> {
  for (let i = 0; !data.done && i < 30; i++) {
    await new Promise(r => setTimeout(r, 1000));
    const result = await httpJson(`https://workspaceevents.googleapis.com/v1/${data.name}`, {
      headers: { Authorization: `Bearer ${token}` },
    });
    if (result.status >= 400) throw new Error(`Workspace operation failed (${result.status})`);
    data = result.data;
  }
  if (!data.done || data.error || !data.response?.name) throw new Error('Workspace subscription operation incomplete or failed');
  return data.response;
}
async function ensureSubscription(space: string, token: string): Promise<void> {
  const topic = `projects/${config.projectId}/topics/${config.topicId}`;
  const target = `//chat.googleapis.com/${space}`;
  const headers = { Authorization: `Bearer ${token}` };
  const filter = encodeURIComponent(`event_types:"google.workspace.chat.message.v1.created" AND target_resource="${target}"`);
  let pageToken = '';
  let existing: any;
  do {
    const result = await httpJson(`https://workspaceevents.googleapis.com/v1/subscriptions?filter=${filter}&pageSize=100&pageToken=${encodeURIComponent(pageToken)}`, { headers });
    if (result.status >= 400) throw new Error(`Workspace subscription list failed (${result.status})`);
    existing = result.data.subscriptions?.find((x: any) => x.targetResource === target && x.notificationEndpoint?.pubsubTopic === topic && x.eventTypes?.includes('google.workspace.chat.message.v1.created'));
    pageToken = result.data.nextPageToken || '';
  } while (!existing && pageToken);
  const bufferMs = (config.renewalBufferMinutes ?? 30) * 60000;
  if (existing?.state === 'ACTIVE' && Date.parse(existing.expireTime) > Date.now() + bufferMs) {
    subscriptionState.subscriptions ??= {};
    subscriptionState.subscriptions[space] = existing;
    saveSubState(subscriptionState);
    return;
  }
  if (existing && existing.state !== 'ACTIVE') throw new Error('Existing Workspace subscription suspended; reactivation required');
  const url = existing
    ? `https://workspaceevents.googleapis.com/v1/${existing.name}?updateMask=ttl`
    : 'https://workspaceevents.googleapis.com/v1/subscriptions';
  const body = existing ? { name: existing.name, ttl: '14400s' } : {
    targetResource: target,
    eventTypes: ['google.workspace.chat.message.v1.created'],
    notificationEndpoint: { pubsubTopic: topic },
    payloadOptions: { includeResource: true }, ttl: '14400s',
  };
  const result = await httpJson(url, { method: existing ? 'PATCH' : 'POST', headers, body });
  if (result.status >= 400) throw new Error(`Workspace subscription setup failed (${result.status}): ${result.data?.error?.message || ''}`);
  const sub = await finishOperation(result.data, token);
  subscriptionState.subscriptions ??= {};
  subscriptionState.subscriptions[space] = sub;
  saveSubState(subscriptionState);
  logger.info(`Workspace subscription ACTIVE: ${sub.name}, expires ${sub.expireTime}`);
}

async function checkAndRenewAll(): Promise<void> {
  const token = await getOAuthToken();
  for (const space of targetSpaces) {
    try {
      await ensureSubscription(space, token);
    } catch (e: any) {
      logger.error(`Subscription check failed for ${space}: ${e.message}`);
      throw e;
    }
  }
}

// ── Attachment downloader ────────────────────────────────────────────────────

interface DownloadedAttachment {
  localPath: string;
  mimeType: string;
  filename: string;
}

/**
 * Download Google Chat attachments via the Chat API media.download endpoint.
 * Files are saved to ~/.openclaw/media/inbound/ so OpenClaw picks them up as MediaUrls.
 */
async function downloadAttachments(
  attachments: any[],
  oauthToken: string
): Promise<DownloadedAttachment[]> {
  if (!attachments || attachments.length === 0) return [];

  const stateDir = resolveStateDir();
  const mediaDir = join(stateDir, "media", "inbound");
  try {
    mkdirSync(mediaDir, { recursive: true });
  } catch {}

  const results: DownloadedAttachment[] = [];

  for (const att of attachments) {
    // media.download uses attachmentDataRef.resourceName (base64 resource token)
    // att.name is for metadata GET only — returns 404 on media endpoint
    const resourceName = att.attachmentDataRef?.resourceName as string | undefined;
    const attachmentPath = resourceName || (att.name as string | undefined);
    if (!attachmentPath) {
      logger.warn(`[attachment] No resourceName or att.name — skipping: ${JSON.stringify(att).slice(0, 200)}`);
      continue;
    }

    const mimeType: string = att.contentType || "application/octet-stream";
    // att.contentName is the original filename (e.g. "photo.jpg")
    const originalName: string = att.contentName || attachmentPath.split("/").pop() || "attachment";

    // Derive extension from original filename or mimeType
    let ext = extname(originalName);
    if (!ext) {
      const mimeToExt: Record<string, string> = {
        "image/jpeg": ".jpg",
        "image/png": ".png",
        "image/gif": ".gif",
        "image/webp": ".webp",
        "application/pdf": ".pdf",
        "text/plain": ".txt",
        "text/csv": ".csv",
        "application/zip": ".zip",
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": ".xlsx",
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document": ".docx",
      };
      ext = mimeToExt[mimeType] || ".bin";
    }

    const filename = `${randomUUID()}${ext}`;
    const localPath = join(mediaDir, filename);

    try {
      // Chat API media download: GET /v1/media/{resourceName}?alt=media
      // resourceName from attachmentDataRef is the correct token for media download
      const downloadUrl = `https://chat.googleapis.com/v1/media/${attachmentPath}?alt=media`;
      logger.info(`[attachment] Downloading ${attachmentPath} → ${filename}`);

      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 30_000);
      let resp: Response;
      try {
        resp = await fetch(downloadUrl, {
          method: "GET",
          headers: { Authorization: `Bearer ${oauthToken}` },
          signal: controller.signal,
        });
      } finally {
        clearTimeout(timer);
      }

      if (!resp.ok) {
        const errText = await resp.text().catch(() => "");
        logger.warn(`[attachment] Download failed (${resp.status}): ${errText.slice(0, 200)}`);
        continue;
      }

      const buffer = Buffer.from(await resp.arrayBuffer());
      const { writeFileSync: wfs } = await import("node:fs");
      wfs(localPath, buffer);
      logger.info(`[attachment] Saved ${buffer.length} bytes → ${localPath}`);
      results.push({ localPath, mimeType, filename });
    } catch (err: any) {
      logger.error(`[attachment] Download error for ${attachmentPath}: ${err.message}`);
    }
  }

  return results;
}

// ── Attachment uploader (outbound) ───────────────────────────────────────────

const MAX_UPLOAD_BYTES = 200 * 1024 * 1024; // Google Chat hard limit: 200 MB

const EXT_TO_MIME: Record<string, string> = {
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".gif": "image/gif",
  ".webp": "image/webp",
  ".svg": "image/svg+xml",
  ".bmp": "image/bmp",
  ".pdf": "application/pdf",
  ".txt": "text/plain",
  ".md": "text/markdown",
  ".csv": "text/csv",
  ".json": "application/json",
  ".zip": "application/zip",
  ".mp3": "audio/mpeg",
  ".ogg": "audio/ogg",
  ".wav": "audio/wav",
  ".mp4": "video/mp4",
  ".mov": "video/quicktime",
  ".webm": "video/webm",
  ".doc": "application/msword",
  ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
  ".xls": "application/vnd.ms-excel",
  ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
  ".ppt": "application/vnd.ms-powerpoint",
  ".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
};

function guessMimeType(filename: string): string {
  return EXT_TO_MIME[extname(filename).toLowerCase()] || "application/octet-stream";
}

interface ResolvedMedia {
  buffer: Buffer;
  filename: string;
  mimeType: string;
}

/**
 * Resolve one outbound media reference (local path, file:// URL, or http(s) URL)
 * into an in-memory buffer plus filename/MIME metadata.
 */
async function resolveOutboundMedia(
  ref: string,
  opts: { readFile?: (p: string) => Promise<Buffer> } = {}
): Promise<ResolvedMedia> {
  const trimmed = String(ref || "").trim();
  if (!trimmed) throw new Error("Empty media reference");

  if (/^https?:\/\//i.test(trimmed)) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 60_000);
    let resp: Response;
    try {
      resp = await fetch(trimmed, { signal: controller.signal });
    } finally {
      clearTimeout(timer);
    }
    if (!resp.ok) {
      throw new Error(`Fetch media failed (${resp.status}) for ${trimmed}`);
    }
    const buffer = Buffer.from(await resp.arrayBuffer());
    let filename = "";
    const disposition = resp.headers.get("content-disposition") || "";
    const match = /filename\*?=(?:UTF-8'')?"?([^";]+)"?/i.exec(disposition);
    if (match) filename = decodeURIComponent(match[1]);
    if (!filename) {
      try {
        filename = decodeURIComponent(new URL(trimmed).pathname.split("/").pop() || "");
      } catch {}
    }
    if (!filename) filename = "attachment";
    const headerMime = (resp.headers.get("content-type") || "").split(";")[0].trim();
    const mimeType = headerMime || guessMimeType(filename);
    if (!extname(filename)) {
      const ext = Object.entries(EXT_TO_MIME).find(([, m]) => m === mimeType)?.[0];
      if (ext) filename += ext;
    }
    return { buffer, filename, mimeType };
  }

  const localPath = trimmed.startsWith("file://")
    ? decodeURIComponent(new URL(trimmed).pathname)
    : resolve(trimmed);

  const buffer = opts.readFile
    ? await opts.readFile(localPath)
    : readFileSync(localPath);
  const filename = localPath.split("/").pop() || "attachment";
  return { buffer, filename, mimeType: guessMimeType(filename) };
}

/**
 * Upload one file to a Google Chat space via the media.upload endpoint and
 * return the short-lived attachmentUploadToken used when creating a message.
 *
 * Uses multipart/related (Google's standard uploadType=multipart protocol):
 * a JSON metadata part followed by the raw file bytes.
 */
async function uploadAttachment(params: {
  space: string;
  media: ResolvedMedia;
  token: string;
  timeoutMs?: number;
}): Promise<string> {
  const { space, media, token, timeoutMs = 120_000 } = params;

  if (media.buffer.length === 0) {
    throw new Error(`Refusing to upload empty file: ${media.filename}`);
  }
  if (media.buffer.length > MAX_UPLOAD_BYTES) {
    throw new Error(
      `File ${media.filename} is ${(media.buffer.length / 1024 / 1024).toFixed(1)} MB, over the Google Chat 200 MB limit`
    );
  }

  const boundary = `openclaw-${randomUUID()}`;
  const head = Buffer.from(
    `--${boundary}\r\n` +
      `Content-Type: application/json; charset=UTF-8\r\n\r\n` +
      `${JSON.stringify({ filename: media.filename })}\r\n` +
      `--${boundary}\r\n` +
      `Content-Type: ${media.mimeType}\r\n\r\n`,
    "utf8"
  );
  const tail = Buffer.from(`\r\n--${boundary}--\r\n`, "utf8");
  const body = Buffer.concat([head, media.buffer, tail]);

  const url = `https://chat.googleapis.com/upload/v1/${space}/attachments:upload?uploadType=multipart`;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  let resp: Response;
  try {
    resp = await fetch(url, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${token}`,
        "Content-Type": `multipart/related; boundary=${boundary}`,
      },
      body,
      signal: controller.signal,
    });
  } finally {
    clearTimeout(timer);
  }

  const text = await resp.text();
  if (!resp.ok) {
    throw new Error(`Attachment upload failed (${resp.status}): ${text.slice(0, 300)}`);
  }
  let data: any;
  try {
    data = JSON.parse(text);
  } catch {
    throw new Error(`Attachment upload returned non-JSON: ${text.slice(0, 200)}`);
  }
  const uploadToken = data?.attachmentDataRef?.attachmentUploadToken;
  if (!uploadToken) {
    throw new Error(`Attachment upload missing attachmentUploadToken: ${text.slice(0, 200)}`);
  }
  logger.info(
    `[upload] ${media.filename} (${media.mimeType}, ${media.buffer.length} bytes) → token acquired`
  );
  return uploadToken;
}

/**
 * Upload media refs and post one Chat message carrying them as attachments.
 * Google Chat accepts at most one attachment per message, so multiple refs are
 * sent as a sequence; the caption rides on the first message only.
 *
 * NOTE: `attachments:upload` requires USER authentication. Google rejects
 * service-account/app auth there with ACCESS_TOKEN_SCOPE_INSUFFICIENT, and the
 * returned upload token is bound to the uploading user — so the message that
 * carries it is created with that same OAuth credential.
 */
async function sendMediaMessages(params: {
  space: string;
  mediaRefs: string[];
  token: string;
  text?: string;
  threadName?: string;
  replyMessageOption?: string;
  readFile?: (p: string) => Promise<Buffer>;
}): Promise<{ sent: number; failed: string[]; messageIds: string[] }> {
  const {
    space,
    mediaRefs,
    token,
    text,
    threadName,
    replyMessageOption = "REPLY_MESSAGE_FALLBACK_TO_NEW_THREAD",
    readFile,
  } = params;

  const failed: string[] = [];
  const messageIds: string[] = [];
  let sent = 0;
  let captionPending = text?.trim() || "";

  for (const ref of mediaRefs) {
    try {
      const media = await resolveOutboundMedia(ref, { readFile });
      const uploadToken = await uploadAttachment({ space, media, token });

      const msgBody: any = {
        attachment: [{ attachmentDataRef: { attachmentUploadToken: uploadToken } }],
      };
      if (captionPending) {
        msgBody.text = captionPending;
      }
      let url = `https://chat.googleapis.com/v1/${space}/messages`;
      if (threadName) {
        msgBody.thread = { name: threadName };
        url += `?messageReplyOption=${replyMessageOption}`;
      }

      const { status, data } = await httpJson(url, {
        method: "POST",
        headers: { Authorization: `Bearer ${token}` },
        body: msgBody,
        timeoutMs: 60_000,
      });
      if (status >= 400) {
        throw new Error(`Message create failed (${status}): ${JSON.stringify(data).slice(0, 300)}`);
      }
      captionPending = "";
      sent++;
      if (data?.name) messageIds.push(data.name);
      // This message was posted with the USER OAuth credential, so Google will
      // republish it over Pub/Sub typed HUMAN. Register it before that can
      // happen so the echo is dropped even if selfUserId is not resolved yet.
      markProcessed(data?.name);
      rememberSelfIdentity(data);
      logger.info(`[upload] Sent attachment ${media.filename} → ${space}`);
    } catch (err: any) {
      logger.error(`[upload] Failed for ${ref}: ${err.message}`);
      failed.push(`${ref}: ${err.message}`);
    }
  }

  // Caption survives when every upload failed — deliver it as plain text so the
  // agent's words are never silently dropped.
  if (captionPending && sent === 0) {
    const msgBody: any = { text: captionPending };
    let url = `https://chat.googleapis.com/v1/${space}/messages`;
    if (threadName) {
      msgBody.thread = { name: threadName };
      url += `?messageReplyOption=${replyMessageOption}`;
    }
    await httpJson(url, {
      method: "POST",
      headers: { Authorization: `Bearer ${token}` },
      body: msgBody,
    })
      .then(({ data }) => {
        // Also user-auth'd, so it echoes back typed HUMAN like the uploads.
        markProcessed(data?.name);
        rememberSelfIdentity(data);
      })
      .catch(() => {});
  }

  return { sent, failed, messageIds };
}

// ── In-process message pipeline ─────────────────────────────────────────────

async function processMessageInPipeline(params: {
  agentId: string;
  space: string;
  spaceDisplayName: string;
  senderId: string;
  senderName: string;
  text: string;
  messageName: string;
  threadName: string;
  eventTime?: string;
  replyInThread: boolean;
  threadSessionIsolation: boolean;
  attachmentPaths?: string[];
  crossDispatchChainKey?: string;
}): Promise<void> {
  const {
    agentId,
    space,
    spaceDisplayName,
    senderId,
    senderName,
    text,
    messageName,
    threadName,
    eventTime,
    replyInThread,
    threadSessionIsolation,
    attachmentPaths = [],
    crossDispatchChainKey,
  } = params;

  // Cross-dispatch chain key: groups all dispatches from the same originating message
  const chainKey = crossDispatchChainKey || `${threadName || space}:${messageName}:${Date.now()}`;
  // Collect all delivered text for cross-dispatch scanning
  const deliveredChunks: string[] = [];
  let deliveryError: Error | undefined;

  const api = pluginApi;
  const cfg = api.config;
  const runtime = api.runtime;

  // 1) Resolve route + build envelope — creates proper session key
  //    Uses agentId as accountId so bindings resolve to the correct agent
  //    Thread-isolated: agent:{agentId}:googlechatpubsub:{agentId}:group:spaces/...:thread:...
  //    Space-scoped:    agent:{agentId}:googlechatpubsub:{agentId}:group:spaces/...

  // Determine the effective thread ID for this message
  const effectiveThreadId = threadName || "";

  // Determine peer ID — if thread isolation is on and we have a thread, include it in peer ID
  const peerId = threadSessionIsolation && effectiveThreadId
    ? `${space}:thread:${effectiveThreadId.split("/").pop()}`
    : space;

  // Use agentId as accountId — bindings in openclaw.json map
  // { channel: "googlechatpubsub", accountId: "main" } → agentId: "main"
  // { channel: "googlechatpubsub", accountId: "rd" } → agentId: "rd"
  // { channel: "googlechatpubsub", accountId: "ca_hc" } → agentId: "ca_hc"
  const { route, buildEnvelope } = resolveInboundRouteEnvelopeBuilderWithRuntime({
    cfg,
    channel: config.reuseGoogleChatSession ? "googlechat" : "googlechatpubsub",
    accountId: config.reuseGoogleChatSession ? "default" : agentId,
    peer: {
      kind: "group" as const,
      id: peerId,
    },
    runtime: runtime.channel,
    sessionStore: cfg.session?.store,
  });

  logger.info(`🔑 Session key: ${route.sessionKey} (agent=${agentId}, threadIsolation=${threadSessionIsolation}, thread=${effectiveThreadId || 'none'})`);

  const fromLabel = spaceDisplayName || `space:${space}`;
  const { storePath, body } = buildEnvelope({
    channel: "Google Chat",
    from: fromLabel,
    timestamp: eventTime ? Date.parse(eventTime) : undefined,
    body: text,
  });

  // 2) Build inbound context payload (same structure as stock googlechat)
  // Use MediaPaths (not MediaUrls) for local files — normalizeAttachments sets path: void 0
  // when only MediaUrls is provided, treating them as remote URLs to fetch instead of local paths.
  const ctxPayload = runtime.channel.reply.finalizeInboundContext({
    Body: body,
    BodyForAgent: text,
    RawBody: text,
    CommandBody: text,
    From: `googlechatpubsub:${senderId}`,
    To: `googlechatpubsub:${space}`,
    SessionKey: route.sessionKey,
    AccountId: config.reuseGoogleChatSession ? "default" : agentId,
    ChatType: "channel",
    ConversationLabel: fromLabel,
    SenderName: senderName || undefined,
    SenderId: senderId,
    WasMentioned: false,
    CommandAuthorized: false,
    Provider: config.reuseGoogleChatSession ? "googlechat" : "googlechatpubsub",
    Surface: "googlechat",
    MessageSid: messageName,
    MessageSidFull: messageName,
    ReplyToId: threadName || undefined,
    ReplyToIdFull: threadName || undefined,
    GroupSpace: spaceDisplayName || undefined,
    OriginatingChannel: config.reuseGoogleChatSession ? "googlechat" : "googlechatpubsub",
    OriginatingTo: config.reuseGoogleChatSession ? `googlechat:${space}` : `googlechatpubsub:${space}`,
    ...(attachmentPaths.length > 0 && {
      MediaPaths: attachmentPaths,          // local file paths → sets path: value in normalizeAttachments
      MediaUrls: attachmentPaths,           // also set for compat/dedup logic
    }),
  });

  // 3) Record session meta — makes session visible in /session
  void runtime.channel.session
    .recordSessionMetaFromInbound({
      storePath,
      sessionKey: ctxPayload.SessionKey ?? route.sessionKey,
      ctx: ctxPayload,
    })
    .catch((err: any) => {
      logger.error(
        `googlechatpubsub: failed updating session meta: ${String(err)}`
      );
    });

  // 4) Determine reply thread target
  //    replyInThread=true + no existing thread → create new thread on the original message
  //    replyInThread=true + existing thread → reply in that thread
  //    replyInThread=false → reply in main window (use thread only if message was already in one)
  let replyThreadName = threadName; // default: follow the incoming message's thread
  let replyMessageOption = "REPLY_MESSAGE_FALLBACK_TO_NEW_THREAD";

  if (replyInThread) {
    if (!threadName) {
      // Message in main window, replyInThread=true → start new thread on original message
      // Google Chat: set thread.name = spaces/xxx/threads/xxx where thread ID = message ID portion
      // Actually: to start a thread on a message, use the message's thread name from the API
      // The Chat API will auto-create a thread when we reply with messageReplyOption=REPLY_MESSAGE_FALLBACK_TO_NEW_THREAD
      // and thread = { name: <original message's thread.name> }
      // In Google Chat, every message has a thread — even in "flat" conversations
      // We use the original message name to target the thread
      replyThreadName = messageName ? `${space}/threads/${messageName.split("/").pop()}` : "";
      replyMessageOption = "REPLY_MESSAGE_FALLBACK_TO_NEW_THREAD";
      logger.info(`🧵 replyInThread: creating new thread on message ${messageName}`);
    } else {
      // Already in a thread, stay there
      replyMessageOption = "REPLY_MESSAGE_OR_FAIL";
      logger.info(`🧵 replyInThread: continuing in existing thread ${threadName}`);
    }
  }

  // 5) Typing indicator (skipped when silentReply is true)
  //    silentReply=true (default): no typing message posted — reply sent directly as a new POST
  //    silentReply=false: legacy behaviour — post "_typing..._" then PATCH with the reply
  const silentReply = config.silentReply !== false; // default true
  let typingMessageName: string | undefined;
  if (!silentReply) {
    try {
      const botToken = await getBotToken();
      const typingBody: any = { text: "_typing..._" };
      if (replyInThread && replyThreadName) {
        typingBody.thread = { name: replyThreadName };
      } else if (threadName) {
        typingBody.thread = { name: threadName };
      }
      const typingUrl = replyInThread && replyThreadName
        ? `https://chat.googleapis.com/v1/${space}/messages?messageReplyOption=${replyMessageOption}`
        : `https://chat.googleapis.com/v1/${space}/messages`;

      logger.info(`⏳ Sending typing indicator to ${space} (thread: ${replyThreadName || threadName || 'none'}, replyInThread: ${replyInThread})`);
      const result = await httpJson(typingUrl, {
        method: "POST",
        headers: { Authorization: `Bearer ${botToken}` },
        body: typingBody,
      });
      logger.info(`⏳ Typing indicator result: status=${result.status} name=${result.data?.name || 'none'}`);
      if (result.status < 400 && result.data?.name) {
        typingMessageName = result.data.name;
        // Capture the actual thread name from the response (important for new threads)
        if (result.data?.thread?.name && !replyThreadName) {
          replyThreadName = result.data.thread.name;
        }
      } else {
        logger.warn(`Typing indicator failed: ${result.status} ${JSON.stringify(result.data).slice(0, 200)}`);
      }
    } catch (err: any) {
      logger.warn(`Typing indicator exception: ${err.message}`);
    }
  } else {
    logger.info(`🔇 silentReply=true — skipping typing indicator`);
  }

  // 6) Dispatch reply through the OpenClaw agent pipeline
  const { onModelSelected, ...prefixOptions } = createReplyPrefixOptions({
    cfg,
    agentId: route.agentId,
    channel: "googlechatpubsub",
    accountId: agentId,
  });

  await runtime.channel.reply.dispatchReplyWithBufferedBlockDispatcher({
    ctx: ctxPayload,
    cfg,
    dispatcherOptions: {
      ...prefixOptions,
      deliver: async (payload: {
        text?: string;
        mediaUrls?: string[];
        mediaUrl?: string;
        replyToId?: string;
      }, info?: any) => {
        logger.info(`Reply delivery kind=${info?.kind || '?'} attachments=${payload.mediaUrls?.length || 0}`);
        const botToken = await getBotToken();
        const replyText = payload.text?.trim();

        // Collect media refs from either payload shape.
        const mediaRefs = [
          ...(payload.mediaUrls || []),
          ...(payload.mediaUrl ? [payload.mediaUrl] : []),
        ].filter((m): m is string => Boolean(m && String(m).trim()));
        const uniqueMediaRefs = [...new Set(mediaRefs)];

        if (uniqueMediaRefs.length > 0) {
          // Media path: attachments carry the text as the first message's caption.
          const effectiveThread = replyInThread ? replyThreadName : threadName;

          // Retire the typing placeholder first so the attachment is not orphaned behind it.
          if (typingMessageName) {
            await httpJson(`https://chat.googleapis.com/v1/${typingMessageName}`, {
              method: "DELETE",
              headers: { Authorization: `Bearer ${botToken}` },
            }).catch(() => {});
            typingMessageName = undefined;
          }

          if (replyText) deliveredChunks.push(replyText);

          const result = await sendMediaMessages({
            space,
            mediaRefs: uniqueMediaRefs,
            token: await getOAuthToken(),
            text: replyText,
            threadName: effectiveThread,
            replyMessageOption,
          });
          logger.info(
            `📎 Media delivery: ${result.sent}/${uniqueMediaRefs.length} sent` +
              (result.failed.length ? ` | failures: ${result.failed.join("; ").slice(0, 300)}` : "")
          );
          return;
        }

        if (!replyText) return;

        // Track delivered text for cross-agent dispatch
        deliveredChunks.push(replyText);

        const chunkLimit = 4000;
        const chunks: string[] = [];
        if (replyText.length <= chunkLimit) {
          chunks.push(replyText);
        } else {
          // Simple chunking by newlines
          let remaining = replyText;
          while (remaining.length > 0) {
            if (remaining.length <= chunkLimit) {
              chunks.push(remaining);
              break;
            }
            let cut = remaining.lastIndexOf("\n", chunkLimit);
            if (cut <= 0) cut = chunkLimit;
            chunks.push(remaining.slice(0, cut));
            remaining = remaining.slice(cut).trimStart();
          }
        }

        for (let i = 0; i < chunks.length; i++) {
          const chunk = chunks[i];
          try {
            if (i === 0 && typingMessageName) {
              // Edit typing indicator with first chunk
              logger.info(`📝 PATCHing typing message: ${typingMessageName}`);
              const patchResult = await httpJson(
                `https://chat.googleapis.com/v1/${typingMessageName}?updateMask=text`,
                {
                  method: "PATCH",
                  headers: { Authorization: `Bearer ${botToken}` },
                  body: { text: chunk },
                }
              );
              if (patchResult.status >= 400) {
                logger.warn(`PATCH failed (${patchResult.status}), falling back to POST: ${JSON.stringify(patchResult.data).slice(0, 200)}`);
                // Fallback: send as new message
                const msgBody: any = { text: chunk };
                let url = `https://chat.googleapis.com/v1/${space}/messages`;
                const effectiveThread = replyInThread ? replyThreadName : threadName;
                if (effectiveThread) {
                  msgBody.thread = { name: effectiveThread };
                  url += `?messageReplyOption=${replyMessageOption}`;
                }
                const postResult = await httpJson(url, {
                  method: "POST",
                  headers: { Authorization: `Bearer ${botToken}` },
                  body: msgBody,
                });
                if (postResult.status >= 400) throw new Error(`Chat reply HTTP ${postResult.status}`);
                logger.info(`POST fallback result: ${postResult.status}`);
              } else {
                logger.info(`✅ PATCH succeeded`);
              }
              typingMessageName = undefined;
            } else {
              const msgBody: any = { text: chunk };
              let url = `https://chat.googleapis.com/v1/${space}/messages`;
              const effectiveThread = replyInThread ? replyThreadName : threadName;
              if (effectiveThread) {
                msgBody.thread = { name: effectiveThread };
                url += `?messageReplyOption=${replyMessageOption}`;
              }
              const postResult = await httpJson(url, {
                method: "POST",
                headers: { Authorization: `Bearer ${botToken}` },
                body: msgBody,
              });
              if (postResult.status >= 400) throw new Error(`Chat reply HTTP ${postResult.status}`);
              logger.info(`📨 POST result: ${postResult.status}`);
            }
          } catch (err: any) {
            deliveryError = err;
            logger.error(`Chat API reply failed: ${err.message}`);
            throw err;
          }
        }
      },
      onSkip: (payload: any, info: any) => {
        logger.warn(`⏭️ Reply skipped: kind=${info?.kind} reason=${info?.reason} `);
      },
      onHeartbeatStrip: () => {
        logger.info(`💓 Heartbeat strip triggered`);
      },
      onError: (err: any, info: any) => {
        deliveryError = err;
        logger.error(
          `googlechatpubsub reply ${info?.kind || "?"} failed: ${String(err)}`
        );
        // Clean up typing indicator on error
        if (typingMessageName) {
          getBotToken()
            .then((t) =>
              httpJson(
                `https://chat.googleapis.com/v1/${typingMessageName}`,
                {
                  method: "DELETE",
                  headers: { Authorization: `Bearer ${t}` },
                }
              )
            )
            .catch(() => {});
        }
      },
    },
    replyOptions: {
      onModelSelected,
    },
  });

  // Clean up orphaned typing indicator (e.g. agent replied NO_REPLY / silent skip)
  // If deliver was called, typingMessageName was set to undefined inside deliver.
  // If we get here and it's still set, no delivery happened — delete the stale message.
  if (typingMessageName) {
    logger.info(`🧹 Cleaning up orphaned typing message: ${typingMessageName}`);
    try {
      const cleanupToken = await getBotToken();
      await httpJson(`https://chat.googleapis.com/v1/${typingMessageName}`, {
        method: "DELETE",
        headers: { Authorization: `Bearer ${cleanupToken}` },
      });
      logger.info(`✅ Orphaned typing message deleted`);
    } catch (err: any) {
      logger.error(`Failed to delete orphaned typing message: ${err.message}`);
    }
  }

  if (deliveryError) throw deliveryError;

  // 7) Cross-agent dispatch: scan delivered text for mentions of other agents
  //    Only runs when config.crossAgentDispatch === true
  if (config.crossAgentDispatch && deliveredChunks.length > 0) {
    const fullReply = deliveredChunks.join("\n");
    try {
      await crossAgentDispatch({
        replyText: fullReply,
        sourceAgentId: agentId,
        space,
        spaceDisplayName,
        senderName: `${agentId} agent`,
        messageName,
        threadName: threadName || "",
        replyInThread,
        threadSessionIsolation,
        chainKey,
      });
    } catch (err: any) {
      logger.error(`Cross-agent dispatch error: ${err.message}`);
    }
  }
}

// ── Chat API reaction ───────────────────────────────────────────────────────

async function sendReaction(
  oauthToken: string,
  messageName: string,
  emoji: string = "⏳"
): Promise<string | undefined> {
  const url = `https://chat.googleapis.com/v1/${messageName}/reactions`;
  const { status, data } = await httpJson(url, {
    method: "POST",
    headers: { Authorization: `Bearer ${oauthToken}` },
    body: { emoji: { unicode: emoji } },
  });

  if (status >= 400) {
    logger.warn(
      `Reaction failed (${status}): ${JSON.stringify(data).slice(0, 300)}`
    );
    return undefined;
  } else {
    logger.info(`⏳ Reacted to ${messageName} (reaction: ${data?.name})`);
    return data?.name as string | undefined;
  }
}

// ── Poll loop ───────────────────────────────────────────────────────────────

function currentSenderAllowed(sender: any, space: string): boolean {
  if (!senderAllowed(sender, config.allowedSenderIds || [])) return false;
  const source = pluginApi.config.channels?.googlechat;
  const group = source?.groups?.[space];
  if (!source?.enabled || !group || source.groupPolicy !== 'allowlist') return false;
  // Exclusive ownership requires the stock space webhook to be disabled.
  if (config.ownSpaceIngress ? group.enabled !== false : group.enabled === false) return false;
  const aliases = [sender.name, config.senderEmails?.[sender.name]].filter(Boolean).map((v: string) => v.toLowerCase());
  const matches = (entries: any) => Array.isArray(entries) && entries.some((v: any) => typeof v === 'string' && aliases.includes(v.toLowerCase()));
  return matches(source.groupAllowFrom) && matches(group.users);
}

async function processInbox(): Promise<void> {
  for (const [id, data] of inbox.entries()) {
    const chatMsg = data.message;
    if (!validMessage(chatMsg, targetSpaces) || !currentSenderAllowed(chatMsg.sender, chatMsg.space.name) || (!config.ownSpaceIngress && isWebhookOwned(chatMsg, config.botUser || ''))) {
      inbox.complete(id);
      continue;
    }
    const sender = chatMsg.sender;
    if (isSelfMessage(sender)) { inbox.complete(id); continue; }
    const space = chatMsg.space.name;
    const text = (chatMsg.text || '').trim();
    const attachments = chatMsg.attachment || chatMsg.attachments || [];
    if (!text && !attachments.length) { inbox.complete(id); continue; }
    const matched = text ? routeMessage(text, space) : routingTable.get(space)?.alwaysListen || [];
    const entry = routingTable.get(space)!;
    let paths: string[] = [];
    if (attachments.length) {
      paths = (await downloadAttachments(attachments, await getOAuthToken())).map(a => a.localPath);
    }
    for (const agent of matched) {
      await dispatchOrQueue({ agent, space, spaceDisplayName: chatMsg.space.displayName || space,
        senderId: sender.name, senderName: sender.displayName || sender.name,
        text, messageName: chatMsg.name, threadName: replyThreadFor(chatMsg, entry.replyInThread),
        eventTime: data.eventTime || chatMsg.createTime,
        replyInThread: entry.replyInThread, threadSessionIsolation: entry.threadSessionIsolation,
        attachmentPaths: paths });
    }
    inbox.complete(id);
  }
}
async function pollOnce(): Promise<void> {
  if (polling) return;
  polling = true;
  try {
    if (Date.now() - lastRenewalCheck > RENEWAL_INTERVAL) {
      await checkAndRenewAll();
      lastRenewalCheck = Date.now();
    }
    const token = await getBotToken('https://www.googleapis.com/auth/pubsub', subscriberCache);
    const messages = await pullMessages(token);
    const ackIds: string[] = [];
    for (const msg of messages) {
      const attrs = msg.message?.attributes || {};
      // Lifecycle notifications are not Chat message creation events.
      if (attrs['ce-type'] && attrs['ce-type'] !== 'google.workspace.chat.message.v1.created') {
        ackIds.push(msg.ackId); continue;
      }
      try {
        const data = JSON.parse(Buffer.from(msg.message?.data || '', 'base64').toString());
        if (validMessage(data.message, targetSpaces) && currentSenderAllowed(data.message.sender, data.message.space.name) && !(!config.ownSpaceIngress && isWebhookOwned(data.message, config.botUser || ''))) {
          inbox.enqueue(data.message.name, data);
        }
      } catch (error) {
        // Parse errors can be discarded; storage failures must prevent ACK.
        if (!(error instanceof SyntaxError)) throw error;
      }
      ackIds.push(msg.ackId);
    }
    if (ackIds.length) await ackMessages(token, ackIds);
    await processInbox();
  } catch (e: any) {
    logger.error(`Poll error: ${e.message}`);
  } finally { polling = false; }
}

// ── Plugin registration ─────────────────────────────────────────────────────

export default function register(api: any) {
  logger = api.logger ?? console;
  pluginApi = api;

  api.registerChannel({
    id: "googlechatpubsub",
    meta: {
      id: "googlechatpubsub",
      label: "Google Chat (Pub/Sub)",
      selectionLabel: "Google Chat Pub/Sub (no-mention listening)",
      docsPath: "/channels/googlechatpubsub",
      blurb:
        "Listen to Google Chat spaces via Workspace Events + Pub/Sub. No @mention required.",
      aliases: ["gchatpubsub", "gchat-pubsub"],
    },
    capabilities: { chatTypes: ["group"], reactions: true, media: true },
    describeMessageTool: () => ({
      actions: ["send", "react", "reactions", "upload-file"] as const,
      capabilities: null,
      schema: null,
    }),
    messaging: {
      targetResolver: {
        hint: "spaces/<SPACE_ID>",
        looksLikeId: (raw: string) => /^spaces\/[a-zA-Z0-9_-]+$/.test(raw.trim()),
        resolveTarget: async ({ normalized }: any) => {
          const to = normalized?.trim();
          if (!to || !/^spaces\/[a-zA-Z0-9_-]+$/.test(to)) return null;
          return { to, kind: "group", source: "normalized" };
        },
      },
    },
    config: {
      listAccountIds: () => ["default"],
      resolveAccount: (cfg: any) => {
        // Primary: channels.googlechatpubsub (standard channel convention)
        // Fallback: plugins.entries.googlechatpubsub.config (legacy ≤0.1.x)
        const pluginCfg =
          cfg.channels?.googlechatpubsub ||
          cfg.plugins?.entries?.googlechatpubsub?.config ||
          {};
        return { accountId: "default", ...pluginCfg };
      },
    },
    handleAction: async (ctx: any) => {
      const { action, params } = ctx;

      if (action === "react") {
        const messageName = params.messageId || params.message_id || params.target;
        const emoji = params.emoji || "👀";
        if (!messageName) {
          return { ok: false, error: "messageId (Chat message name) is required for react" };
        }
        try {
          const token = await getOAuthToken();
          const url = `https://chat.googleapis.com/v1/${messageName}/reactions`;
          const { status, data } = await httpJson(url, {
            method: "POST",
            headers: { Authorization: `Bearer ${token}` },
            body: {
              emoji: { unicode: emoji },
            },
          });
          if (status >= 400) {
            return { ok: false, error: `Chat API react failed (${status}): ${JSON.stringify(data)}` };
          }
          return { ok: true, added: emoji };
        } catch (e: any) {
          return { ok: false, error: `React failed: ${e.message}` };
        }
      }

      if (action === "reactions") {
        const messageName = params.messageId || params.message_id || params.target;
        if (!messageName) {
          return { ok: false, error: "messageId (Chat message name) is required for reactions" };
        }
        try {
          const token = await getOAuthToken();
          const url = `https://chat.googleapis.com/v1/${messageName}/reactions`;
          const { status, data } = await httpJson(url, {
            method: "GET",
            headers: { Authorization: `Bearer ${token}` },
          });
          return { ok: true, reactions: data.reactions || [] };
        } catch (e: any) {
          return { ok: false, error: `List reactions failed: ${e.message}` };
        }
      }

      if (action === "send") {
        const text = params.message || params.text;
        const target = params.target;
        if (!text || !target) {
          return { ok: false, error: "message and target are required for send" };
        }
        try {
          const token = await getBotToken();
          const space = target;
          // Respect replyInThread: if threadId/replyTo is provided, reply in that thread.
          const replyToThread = params.threadId || params.replyTo;
          const binding = config?.bindings?.find((b: any) => b.space === space);
          const bindingReplyInThread = binding?.replyInThread ?? false;
          const msgBody: any = { text };
          let url = `https://chat.googleapis.com/v1/${space}/messages`;
          if (replyToThread) {
            msgBody.thread = { name: replyToThread };
            url += `?messageReplyOption=REPLY_MESSAGE_FALLBACK_TO_NEW_THREAD`;
          } else if (bindingReplyInThread) {
            logger.warn(`[handleAction.send] replyInThread=true for ${space} but no threadId provided — landing in main chat`);
          }
          const { status, data } = await httpJson(url, {
            method: "POST",
            headers: { Authorization: `Bearer ${token}` },
            body: msgBody,
          });
          return { ok: status < 400, messageId: data?.name };
        } catch (e: any) {
          return { ok: false, error: `Send failed: ${e.message}` };
        }
      }

      if (action === "upload-file") {
        const target = params.target;
        if (!target) {
          return { ok: false, error: "target (spaces/<SPACE_ID>) is required for upload-file" };
        }
        const mediaRefs = [
          ...(Array.isArray(params.media) ? params.media : params.media ? [params.media] : []),
          ...(params.path ? [params.path] : []),
          ...(Array.isArray(params.paths) ? params.paths : []),
          ...(Array.isArray(params.attachments)
            ? params.attachments.map((a: any) => a?.media).filter(Boolean)
            : []),
        ].filter((m: any): m is string => Boolean(m && String(m).trim()));

        if (mediaRefs.length === 0) {
          return { ok: false, error: "media (path or URL) is required for upload-file" };
        }

        try {
          // attachments:upload requires user auth, not the bot service account.
          const token = await getOAuthToken();
          const binding = config?.bindings?.find((b: any) => b.space === target);
          const replyToThread = params.threadId || params.replyTo;
          const threadName = replyToThread ? String(replyToThread) : undefined;
          if (binding?.replyInThread && !replyToThread) {
            logger.warn(
              `[handleAction.upload-file] replyInThread=true for ${target} but no threadId provided — landing in main chat`
            );
          }

          const result = await sendMediaMessages({
            space: target,
            mediaRefs: [...new Set(mediaRefs)],
            token,
            text: params.message || params.text || params.caption,
            threadName,
          });

          if (result.sent === 0) {
            return {
              ok: false,
              error: `All uploads failed: ${result.failed.join("; ").slice(0, 500)}`,
            };
          }
          return {
            ok: true,
            sent: result.sent,
            messageIds: result.messageIds,
            ...(result.failed.length ? { partialFailures: result.failed } : {}),
          };
        } catch (e: any) {
          return { ok: false, error: `Upload failed: ${e.message}` };
        }
      }

      return { ok: false, error: `Unsupported action: ${action}` };
    },
    outbound: {
      deliveryMode: "direct",
      sendText: async ({ text, target, threadId, replyTo }: any) => {
        try {
          const token = await getBotToken();
          const space = target || config?.bindings?.[0]?.space;
          if (!space) return { ok: false };

          const replyToThread = threadId || replyTo;
          const binding = config?.bindings?.find((b: any) => b.space === space);
          const bindingReplyInThread = binding?.replyInThread ?? false;
          const msgBody: any = { text };
          let url = `https://chat.googleapis.com/v1/${space}/messages`;
          if (replyToThread) {
            msgBody.thread = { name: replyToThread };
            url += `?messageReplyOption=REPLY_MESSAGE_FALLBACK_TO_NEW_THREAD`;
          } else if (bindingReplyInThread) {
            logger.warn(`[outbound.sendText] replyInThread=true for ${space} but no threadId — landing in main chat`);
          }
          const { status, data } = await httpJson(url, {
            method: "POST",
            headers: { Authorization: `Bearer ${token}` },
            body: msgBody,
          });
          // Surface the platform message id so core does not suppress delivery
          // with `adapter_returned_no_identity`.
          if (status < 400) markProcessed(data?.name);
          return { ok: status < 400, messageId: data?.name, target: space };
        } catch (e: any) {
          logger.error(`outbound sendText error: ${e.message}`);
          return { ok: false };
        }
      },
      sendMedia: async ({ text, target, threadId, replyTo, mediaUrl, mediaReadFile }: any) => {
        try {
          // attachments:upload requires user auth, not the bot service account.
          const token = await getOAuthToken();
          const space = target || config?.bindings?.[0]?.space;
          if (!space) return { ok: false };
          if (!mediaUrl) return { ok: false };

          const replyToThread = threadId || replyTo;
          const binding = config?.bindings?.find((b: any) => b.space === space);
          if (binding?.replyInThread && !replyToThread) {
            logger.warn(
              `[outbound.sendMedia] replyInThread=true for ${space} but no threadId — landing in main chat`
            );
          }

          const result = await sendMediaMessages({
            space,
            mediaRefs: [String(mediaUrl)],
            token,
            text,
            threadName: replyToThread ? String(replyToThread) : undefined,
            readFile: mediaReadFile,
          });
          // Core suppresses delivery as `adapter_returned_no_identity` unless a
          // concrete platform message id comes back, so always surface one.
          return {
            ok: result.sent > 0,
            messageId: result.messageIds[0],
            target: space,
          };
        } catch (e: any) {
          logger.error(`outbound sendMedia error: ${e.message}`);
          return { ok: false };
        }
      },
    },
  });

  // Register background service
  api.registerService({
      id: "googlechatpubsub-listener",

      start: async () => {
        try {
        logger.info("[googlechatpubsub] start() called");
        const cfg = api.config;
        // Primary: channels.googlechatpubsub (standard channel convention)
        // Fallback: plugins.entries.googlechatpubsub.config (legacy ≤0.1.x)
        const pluginConfig: PubSubConfig =
          cfg.channels?.googlechatpubsub ||
          cfg.plugins?.entries?.googlechatpubsub?.config;

        logger.info(`[googlechatpubsub] pluginConfig exists: ${!!pluginConfig}, enabled: ${pluginConfig?.enabled}`);

        if (!pluginConfig?.enabled) {
          logger.info("[googlechatpubsub] Disabled — skipping start");
          return;
        }

        config = pluginConfig;

        serviceAccountFile =
          config.serviceAccountFile ||
          cfg.channels?.googlechat?.serviceAccountFile ||
          "";

        if (!serviceAccountFile) {
          logger.error("[googlechatpubsub] No serviceAccountFile configured");
          return;
        }

        if (!config.allowedSenderIds?.length || config.allowedSenderIds.some(id => !/^users\/\d+$/.test(id))) throw new Error("Explicit stable allowedSenderIds are required");
        if (config.crossAgentDispatch) throw new Error("Cross-agent dispatch disabled in restricted fork");
        inbox = new Inbox(join(resolveStateDir(), "googlechatpubsub-inbox.json"));
        routingTable = buildRoutingTable(config.bindings);
        targetSpaces = new Set(config.bindings.map((b) => b.space));
        subscriptionState = loadSubState();
        lastRenewalCheck = 0;

        const pollMs = (config.pollIntervalSeconds ?? 3) * 1000;

        logger.info("═".repeat(60));
        logger.info("[googlechatpubsub] Starting listener (v3 — in-process pipeline)");
        logger.info(`  Project     : ${config.projectId}`);
        logger.info(`  Topic       : ${config.topicId}`);
        logger.info(`  Subscription: ${config.subscriptionId}`);
        logger.info(`  Poll        : ${pollMs}ms`);
        for (const space of targetSpaces) {
          const entry = routingTable.get(space)!;
          const kws = [...entry.keywordAgents.keys()];
          const als = entry.alwaysListen.map((a) => a.agentId);
          logger.info(`  ├─ ${space}`);
          logger.info(`  │  keywords: ${JSON.stringify(kws)}`);
          logger.info(`  │  alwaysListen: ${JSON.stringify(als)}`);
          logger.info(`  │  replyInThread: ${entry.replyInThread}`);
          logger.info(`  │  threadSessionIsolation: ${entry.threadSessionIsolation}`);
        }
        logger.info("═".repeat(60));

        // Initial token + subscription check
        try {
          await getOAuthToken();
          await getBotToken();
          await checkAndRenewAll();
          lastRenewalCheck = Date.now();
        } catch (e: any) {
          logger.error(`[googlechatpubsub] Init failed: ${e.message}`);
          throw e;
        }

        pollTimer = runInDetachedAsyncContext(() => setInterval(() => pollOnce(), pollMs));
        logger.info("[googlechatpubsub] Poll loop started");
        } catch (startErr: any) {
          logger.error(`[googlechatpubsub] start() failed: ${startErr.message}`);
          throw startErr;
        }
      },

      stop: () => {
        if (pollTimer) {
          clearInterval(pollTimer);
          pollTimer = null;
        }
        logger.info("[googlechatpubsub] Stopped");
      },
    });
}
