// Server-side Anthropic / DeepSeek Messages prefix cache for Phase 2
// `bili.messages.beforeStringify` incremental delta transport.
// Bounded LRU + TTL mirroring responses-prefix-cache.ts; zero unbounded growth.

import { createHash, randomBytes } from "node:crypto";
import { anthropicToCore, type AnthropicRequestBody, type AnthropicToolUse, type AnthropicWireMessage, type BiliMessage } from "acp-kernel/wire";
import { messagesCacheMaxEntries, messagesCacheTtlMs } from "../agent/messages-incremental.js";

export type AnthropicCacheControlMap = ReturnType<typeof anthropicToCore>["cacheControls"];

export interface AnthropicReprepareSnapshot {
    coreMsgs: BiliMessage[];
    cacheControls: AnthropicCacheControlMap;
    prefixPinned: boolean;
    envelopeIds?: readonly string[];
    ackHeaders?: Record<string, string>;
}

function baseIdOfAnthropic(id: string): string {
    // Kernel canonical IDs are `h_<16hex>` (no second `_`), and ClusterCounter
    // appends `_${n}` for duplicate occurrences (kernel/src/wire/message-id.ts).
    const secondUnderscore = id.indexOf("_", 2);
    return secondUnderscore === -1 ? id : id.slice(0, secondUnderscore);
}

export function buildAnthropicPrefixIndexes(
    coreMsgs: readonly BiliMessage[],
    pinned: boolean,
): { toolNames: Map<string, string>; baseIdCounts: Map<string, number> } {
    const toolNames = new Map<string, string>();
    const baseIdCounts = new Map<string, number>();
    for (let i = 0; i < coreMsgs.length; i++) {
        const m = coreMsgs[i]!;
        if (m.contentType === "tool-call" && m.toolCallId && m.toolName) {
            toolNames.set(m.toolCallId, m.toolName);
        }
        if (!pinned) {
            const base = baseIdOfAnthropic(m.id);
            baseIdCounts.set(base, (baseIdCounts.get(base) ?? 0) + 1);
        }
    }
    return { toolNames, baseIdCounts };
}

/** Incrementally convert `tailMessages` with `anthropicToCore` while preserving
 *  100% parity with full-history conversion:
 *  - Cross-boundary `tool_result` blocks whose paired `tool_use` lives in the
 *    cached prefix get exact `toolName` backfill AND canonical ID derivation via
 *    minimal synthetic `tool_use` stubs (matching `responses-prefix-cache.ts`).
 *  - On unpinned sessions, `ClusterCounter` `_N` suffixes are remapped against
 *    `entry.prefixBaseIdCounts` (with `cacheControls` keys kept in sync). */
export function convertAnthropicTailIncremental(
    parsedEnvelope: AnthropicRequestBody,
    tailMessages: AnthropicWireMessage[],
    entry: AnthropicPrefixEntry,
): {
    tailCores: BiliMessage[];
    tailCacheControls: AnthropicCacheControlMap;
    tailToolNames: Array<[string, string]>;
} {
    if (tailMessages.length === 0) {
        return { tailCores: [], tailCacheControls: new Map(), tailToolNames: [] };
    }
    const tailDefinedCallIds = new Set<string>();
    const neededStubIds = new Set<string>();
    const stubBlocks: AnthropicToolUse[] = [];
    for (let i = 0; i < tailMessages.length; i++) {
        const m = tailMessages[i];
        if (!m || !Array.isArray(m.content)) continue;
        for (let j = 0; j < m.content.length; j++) {
            const b = m.content[j];
            if (!b || typeof b !== "object") continue;
            if (b.type === "tool_use" && typeof b.id === "string") {
                tailDefinedCallIds.add(b.id);
            } else if (b.type === "tool_result" && typeof b.tool_use_id === "string") {
                if (!tailDefinedCallIds.has(b.tool_use_id) && !neededStubIds.has(b.tool_use_id)) {
                    const name = entry.prefixToolNames.get(b.tool_use_id);
                    if (name !== undefined) {
                        neededStubIds.add(b.tool_use_id);
                        stubBlocks.push({
                            type: "tool_use",
                            id: b.tool_use_id,
                            name,
                            input: { __bili_prefix_stub__: `${stubBlocks.length}:${b.tool_use_id}` },
                        });
                    }
                }
            }
        }
    }

    const hasStubMsg = stubBlocks.length > 0;
    const miniMessages: AnthropicWireMessage[] = hasStubMsg
        ? [{ role: "assistant", content: stubBlocks }, ...tailMessages]
        : tailMessages;
    const conv = anthropicToCore({ ...parsedEnvelope, messages: miniMessages });
    const tailCores = hasStubMsg ? conv.msgs.slice(stubBlocks.length) : conv.msgs;
    const wireOffset = entry.prefixNextWireIdx - (hasStubMsg ? 1 : 0);
    const tailToolNames: Array<[string, string]> = [];
    const tailCacheControls: AnthropicCacheControlMap = new Map();
    const tailBaseSeen = !entry.prefixPinned ? new Map<string, number>() : undefined;

    for (let i = 0; i < tailCores.length; i++) {
        const m = tailCores[i]!;
        if (typeof m.wireIndex === "number") {
            m.wireIndex += wireOffset;
        }
        if (m.contentType === "tool-call" && m.toolCallId && m.toolName) {
            tailToolNames.push([m.toolCallId, m.toolName]);
        }
        const origId = m.id;
        let finalId = origId;
        if (tailBaseSeen !== undefined) {
            const base = baseIdOfAnthropic(origId);
            const prefixCount = entry.prefixBaseIdCounts.get(base) ?? 0;
            if (prefixCount > 0) {
                const k = tailBaseSeen.get(base) ?? 0;
                tailBaseSeen.set(base, k + 1);
                finalId = `${base}_${prefixCount + k}`;
                m.id = finalId;
            }
        }
        if (conv.cacheControls.has(origId)) {
            tailCacheControls.set(finalId, conv.cacheControls.get(origId));
        }
    }

    return { tailCores, tailCacheControls, tailToolNames };
}

export function extendAnthropicPrefixIndexes(
    prev: AnthropicPrefixEntry,
    tailCores: readonly BiliMessage[],
    tailToolNames: ReadonlyArray<[string, string]>,
): { toolNames: Map<string, string>; baseIdCounts: Map<string, number> } {
    const toolNames = prev.prefixToolNames;
    for (let i = 0; i < tailToolNames.length; i++) {
        const [callId, name] = tailToolNames[i]!;
        toolNames.set(callId, name);
    }
    const baseIdCounts = prev.prefixBaseIdCounts;
    if (!prev.prefixPinned) {
        for (let i = 0; i < tailCores.length; i++) {
            const base = baseIdOfAnthropic(tailCores[i]!.id);
            baseIdCounts.set(base, (baseIdCounts.get(base) ?? 0) + 1);
        }
    }
    return { toolNames, baseIdCounts };
}

export class MessagesIncResyncError extends Error {
    readonly reason: string;
    constructor(reason: string) {
        super(`messages-inc-resync: ${reason}`);
        this.name = "MessagesIncResyncError";
        this.reason = reason;
    }
}

export interface AnthropicPrefixEntry {
    sessionId: string;
    prefixRawWireCount: number;
    prefixByteLen: number;
    /** Cryptographic delta chain token: initialized to a fresh 128-bit random
     *  nonce on cold seed (never collides across proxy restarts), and advanced
     *  via `SHA-256(prevDeltaChainHash + ":" + tailMessagesJson)` on every hit. */
    deltaChainHash: string;
    /** Post-strip wire messages for [0 .. prefixRawWireCount - 1]. */
    prefixPostStripMessages: AnthropicWireMessage[];
    /** Already-converted AND already-pinned core messages for the prefix. */
    prefixCoreMsgs: BiliMessage[];
    /** Cached Anthropic `cache_control` marks keyed by core message id. */
    prefixCacheControls: AnthropicCacheControlMap;
    /** Whether `prefixCoreMsgs` was pinned via client `biliMsgIds`. */
    prefixPinned: boolean;
    /** Full client `biliMsgIds` array for pinned prefixes (for `probeRequestMembership`). */
    prefixEnvelopeIds?: readonly string[];
    /** Map of `toolCallId -> toolName` for all `tool_use` blocks in the prefix. */
    prefixToolNames: Map<string, string>;
    /** ClusterCounter base-id occurrence counts across unpinned `prefixCoreMsgs`. */
    prefixBaseIdCounts: Map<string, number>;
    /** Next contiguous wireIndex for incremental tail conversion. */
    prefixNextWireIdx: number;
    prefixRawTextComparable: boolean;
    prefixMayCarryImages: boolean;
    prefixMayCarryImageTokens: boolean;
    /** Estimated raw tokens for `messages[]` ONLY (excluding `system` & `tools`). */
    prefixMessagesTokens: number;
    prefixImageTotals?: { key: string; prior: number };
    createdAt: number;
    lastUsedAt: number;
}

export interface AnthropicPrefixFastpathHit {
    entry: AnthropicPrefixEntry;
    envelope: Record<string, unknown>;
    tailMessages: AnthropicWireMessage[];
    tailMessagesJson: string;
    nextChainHash: string;
    tailByteLen: number;
    parseMs: number;
}

const cacheEntries: AnthropicPrefixEntry[] = [];
let expireTimer: ReturnType<typeof setTimeout> | undefined;

export function isAnthropicPrefixCacheEnabled(): boolean {
    const raw = (process.env.BILI_ANTHROPIC_PREFIX_CACHE ?? "").trim().toLowerCase();
    if (raw === "0" || raw === "false" || raw === "off" || raw === "no") return false;
    return true;
}

function sha256Hex(s: string): string {
    return createHash("sha256").update(s, "utf8").digest("hex");
}

function pruneExpired(now = Date.now()): void {
    const ttlMs = messagesCacheTtlMs();
    for (let i = cacheEntries.length - 1; i >= 0; i--) {
        if (now - cacheEntries[i]!.lastUsedAt >= ttlMs) {
            cacheEntries.splice(i, 1);
        }
    }
}

function armExpireTimer(): void {
    if (expireTimer !== undefined) {
        clearTimeout(expireTimer);
        expireTimer = undefined;
    }
    if (cacheEntries.length === 0) return;
    const ttlMs = messagesCacheTtlMs();
    let oldest = Infinity;
    for (const e of cacheEntries) {
        if (e.lastUsedAt < oldest) oldest = e.lastUsedAt;
    }
    const delay = Math.max(100, Math.min(60_000, oldest + ttlMs - Date.now()));
    expireTimer = setTimeout(() => {
        pruneExpired();
        armExpireTimer();
    }, delay);
    expireTimer.unref?.();
}

export function newAnthropicDeltaSeedHash(): string {
    return randomBytes(16).toString("hex");
}

export function recordAnthropicPrefixEntry(entry: AnthropicPrefixEntry): void {
    const now = Date.now();
    pruneExpired(now);
    const existingIdx = cacheEntries.findIndex((e) => e.sessionId === entry.sessionId);
    if (existingIdx !== -1) cacheEntries.splice(existingIdx, 1);
    entry.lastUsedAt = now;
    cacheEntries.push(entry);
    const maxEntries = Math.max(1, messagesCacheMaxEntries());
    while (cacheEntries.length > maxEntries) {
        cacheEntries.shift();
    }
    armExpireTimer();
}

export function isLiveAnthropicPrefixEntry(entry: AnthropicPrefixEntry): boolean {
    pruneExpired();
    return cacheEntries.includes(entry);
}

export function invalidateAnthropicPrefixCache(sessionId?: string): void {
    if (sessionId === undefined) {
        cacheEntries.length = 0;
    } else {
        for (let i = cacheEntries.length - 1; i >= 0; i--) {
            if (cacheEntries[i]!.sessionId === sessionId) cacheEntries.splice(i, 1);
        }
    }
    armExpireTimer();
}

/** Match an inbound Messages incremental delta body (`~5-30 KiB`) against the
 *  cached server prefix entry for `sessionIdHint`, verifying exact `baseCount`
 *  and cryptographic `baseHash`. Returns `null` on any miss/mismatch so
 *  `handle.ts` responds with HTTP 409 `x-bili-msg-inc-resync: 1`. */
export function tryMatchAnthropicIncrementalDelta(
    bodyBuffer: Buffer,
    sessionIdHint: string | undefined,
    baseCount: number,
    baseHash: string,
): AnthropicPrefixFastpathHit | null {
    if (!sessionIdHint || !Number.isSafeInteger(baseCount) || baseCount < 1 || !baseHash) return null;
    const now = Date.now();
    pruneExpired(now);
    const entry = cacheEntries.find((e) => e.sessionId === sessionIdHint);
    if (entry === undefined) return null;
    if (entry.prefixRawWireCount !== baseCount || entry.deltaChainHash !== baseHash) return null;

    const t0 = performance.now();
    let parsed: unknown;
    try {
        parsed = JSON.parse(bodyBuffer.toString("utf8"));
    } catch {
        return null;
    }
    if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) return null;
    const rec = parsed as Record<string, unknown>;
    if (!Array.isArray(rec.messages)) return null;
    const tailMessages = rec.messages as AnthropicWireMessage[];

    let tailMessagesJson: string;
    try {
        tailMessagesJson = JSON.stringify(tailMessages);
    } catch {
        return null;
    }
    const nextChainHash = sha256Hex(`${entry.deltaChainHash}:${tailMessagesJson}`);
    const envelope: Record<string, unknown> = {};
    for (const k of Object.keys(rec)) {
        if (k !== "messages") envelope[k] = rec[k];
    }
    entry.lastUsedAt = now;
    // Move to MRU end.
    const idx = cacheEntries.indexOf(entry);
    if (idx !== -1 && idx !== cacheEntries.length - 1) {
        cacheEntries.splice(idx, 1);
        cacheEntries.push(entry);
    }
    armExpireTimer();

    return {
        entry,
        envelope,
        tailMessages,
        tailMessagesJson,
        nextChainHash,
        tailByteLen: Buffer.byteLength(tailMessagesJson, "utf8"),
        parseMs: Math.round((performance.now() - t0) * 10) / 10,
    };
}
