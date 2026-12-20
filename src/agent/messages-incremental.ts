// Native Anthropic / DeepSeek Messages incremental transport (Phase B
// beforeStringify object handoff). Host-bundle safe: zero server module imports.

import { createHash, randomUUID } from "node:crypto";
import {
    normalizeUpstreamUrlKey,
    responsesCacheMaxEntries,
    responsesCacheTtlMs,
} from "./responses-incremental.js";

export const MESSAGES_BEFORE_STRINGIFY_SYMBOL = Symbol.for("bili.messages.beforeStringify");

export const MESSAGES_INC_CAP_HEADER = "x-bili-msg-inc-cap";
export const MESSAGES_INC_MODE_HEADER = "x-bili-msg-inc-mode";
export const MESSAGES_INC_BASE_COUNT_HEADER = "x-bili-msg-inc-base-count";
export const MESSAGES_INC_BASE_HASH_HEADER = "x-bili-msg-inc-base-hash";
export const MESSAGES_INC_TURN_HEADER = "x-bili-msg-inc-turn";

export const MESSAGES_INC_ACK_COUNT_HEADER = "x-bili-msg-inc-ack-count";
export const MESSAGES_INC_ACK_HASH_HEADER = "x-bili-msg-inc-ack-hash";
export const MESSAGES_INC_ACK_BYTES_HEADER = "x-bili-msg-inc-ack-bytes";
export const MESSAGES_INC_RESYNC_HEADER = "x-bili-msg-inc-resync";

/** All client→proxy headers stamped by Messages incremental transport.
 *  Must be stripped before forwarding to any upstream LLM provider AND before
 *  any degraded direct-send fallback. */
export const MESSAGES_INC_CLIENT_HEADERS: readonly string[] = [
    MESSAGES_INC_CAP_HEADER,
    MESSAGES_INC_MODE_HEADER,
    MESSAGES_INC_BASE_COUNT_HEADER,
    MESSAGES_INC_BASE_HASH_HEADER,
    MESSAGES_INC_TURN_HEADER,
];

/** Delta-only headers stripped on 409 resync retry (keep CAP so retry re-seeds). */
export const MESSAGES_INC_DELTA_HEADERS: readonly string[] = [
    MESSAGES_INC_MODE_HEADER,
    MESSAGES_INC_BASE_COUNT_HEADER,
    MESSAGES_INC_BASE_HASH_HEADER,
    MESSAGES_INC_TURN_HEADER,
];

/** Every header belonging to Messages incremental transport (client + server). */
export const MESSAGES_INC_ALL_HOP_HEADERS: readonly string[] = [
    ...MESSAGES_INC_CLIENT_HEADERS,
    MESSAGES_INC_ACK_COUNT_HEADER,
    MESSAGES_INC_ACK_HASH_HEADER,
    MESSAGES_INC_ACK_BYTES_HEADER,
    MESSAGES_INC_RESYNC_HEADER,
];

const DEFAULT_MIN_SEED_MESSAGES = 16;
const MAX_NON_FROZEN_PREFIX_MSGS = 8_192;
const PENDING_DELTA_TTL_MS = 15_000;
const COLD_SEED_TTL_MS = 15_000;
const INFLIGHT_TTL_MS = 60_000;
const PENDING_TURN_TTL_MS = 120_000;
const MAX_PENDING_DELTAS = 8;
const MAX_COLD_SEEDS = 8;
const MAX_PENDING_TURNS = 32;

export function isMessagesIncrementalEnabled(): boolean {
    const raw = (process.env.BILI_MESSAGES_INCREMENTAL ?? "").trim().toLowerCase();
    if (raw === "0" || raw === "false" || raw === "off" || raw === "no") return false;
    const cacheRaw = (process.env.BILI_ANTHROPIC_PREFIX_CACHE ?? "").trim().toLowerCase();
    if (cacheRaw === "0" || cacheRaw === "false" || cacheRaw === "off" || cacheRaw === "no") return false;
    return true;
}

export function messagesMinSeedCount(): number {
    const raw = (process.env.BILI_MESSAGES_INC_MIN_MSGS ?? "").trim();
    if (!/^\d+$/.test(raw)) return DEFAULT_MIN_SEED_MESSAGES;
    const n = Number(raw);
    return Number.isSafeInteger(n) && n >= 1 ? n : DEFAULT_MIN_SEED_MESSAGES;
}

export function messagesCacheTtlMs(): number {
    const raw = (process.env.BILI_PREFIX_CACHE_TTL_MS ?? process.env.BILI_MESSAGES_CACHE_TTL_MS ?? "").trim();
    if (/^\d+$/.test(raw)) {
        const n = Number(raw);
        if (Number.isSafeInteger(n) && n >= 60_000 && n <= 86_400_000) return n;
    }
    return responsesCacheTtlMs();
}

export function messagesCacheMaxEntries(): number {
    const raw = (process.env.BILI_MESSAGES_CACHE_MAX_ENTRIES ?? "").trim();
    if (/^\d+$/.test(raw)) {
        const n = Number(raw);
        if (Number.isSafeInteger(n) && n >= 1 && n <= 16) return n;
    }
    return responsesCacheMaxEntries();
}

export function isEligibleMessagesIncUrl(rawUrl: string): boolean {
    let pathname = rawUrl;
    try {
        pathname = new URL(rawUrl).pathname;
    } catch {
        pathname = rawUrl.split("?")[0] ?? rawUrl;
    }
    const lower = pathname.toLowerCase();
    if (!lower.endsWith("/messages")) return false;
    if (lower.includes("/count_tokens") || lower.includes("/batches")) return false;
    return true;
}

export interface MessagesBeforeStringifyContext {
    params: Record<string, unknown>;
    sessionId?: string;
    baseUrl?: string;
    url?: string;
    model?: string;
    api?: string;
}

interface FrozenMessageRef {
    role: string;
    /** Present when `m.content` itself is a string or deeply frozen array/object. */
    content?: unknown;
    /** Present for merged wire messages (e.g. parallel tool_results in dsh-llm-deepseek)
     *  whose outer `content` array is newly allocated each turn (`[...a, ...b]`),
     *  while EVERY element block inside is a deeply frozen cached object ref. */
    blocks?: readonly unknown[];
}

interface AckedMessagesState {
    sid: string;
    urlKey: string;
    baseCount: number;
    baseHash: string;
    prefixByteLen: number;
    /** Frozen-ref pointers (whole-content or element-wise blocks) for O(1) verification (null at indices tracked in nonFrozenHashes). */
    frozenRefs: Array<FrozenMessageRef | null>;
    /** SHA-256(JSON.stringify(msg)) hashes for genuinely non-deep-frozen prefix messages (images / system-updates / degraded replay). */
    nonFrozenHashes: Map<number, string>;
    /** Non-system host message count consumed by wire messages [0..baseCount-1], or -1 if unalignable. */
    baseHostCount: number;
    /** Whether the cached server prefix was pinned with client biliMsgIds. */
    prefixPinned: boolean;
    at: number;
}

interface ColdSeedSnapshot {
    sid: string;
    urlKey: string;
    count: number;
    frozenRefs: Array<FrozenMessageRef | null>;
    nonFrozenHashes: Map<number, string>;
    baseHostCount: number;
    at: number;
}

interface PendingMessagesDelta {
    slotId: string;
    sid: string;
    urlKey: string;
    origParams: Record<string, unknown>;
    baseCount: number;
    baseHash: string;
    nextChainHash: string;
    tailMessages: unknown[];
    /** SHA-256 of the exact serialized sliced request body returned by beforeStringify. */
    slicedBodyHash: string;
    tailFrozenRefs: Array<FrozenMessageRef | null>;
    tailNonFrozenHashes: Map<number, string>;
    baseHostCount: number;
    tailHostCount: number;
    prefixPinned: boolean;
    at: number;
}

interface PendingMessagesTurn {
    turnId: string;
    sid: string;
    urlKey: string;
    mode: "seed" | "delta";
    /** Kept ONLY until response/resync/direct-fallback completes, then cleared immediately. */
    origParams?: Record<string, unknown>;
    expectedCount: number;
    expectedChainHash?: string;
    seedSnapshot?: ColdSeedSnapshot;
    deltaAppend?: {
        baseCount: number;
        baseHash: string;
        tailFrozenRefs: Array<FrozenMessageRef | null>;
        tailNonFrozenHashes: Map<number, string>;
        tailHostCount: number;
    };
    prefixPinned: boolean;
    at: number;
}

function sha256Hex(s: string): string {
    return createHash("sha256").update(s, "utf8").digest("hex");
}

// Memoized WeakSet of objects/arrays mathematically proven to be deeply frozen,
// plain JSON-safe structures (Object.prototype or Array, no getters/setters, no
// custom toJSON, acyclic). Because Object.freeze is irreversible in JS, once an
// object is verified deep-frozen it can never mutate on any future turn, making
// prefix verification O(1) per message (`deepFrozenVerified.has(cur.content)`).
const deepFrozenVerified = new WeakSet<object>();

function isDeepFrozenPlain(root: unknown): boolean {
    if (root === null || typeof root !== "object") {
        return typeof root !== "function" && typeof root !== "symbol";
    }
    if (deepFrozenVerified.has(root)) return true;
    const stack: object[] = [root];
    const visited = new Set<object>();
    while (stack.length > 0) {
        const cur = stack.pop()!;
        if (deepFrozenVerified.has(cur) || visited.has(cur)) continue;
        if (!Object.isFrozen(cur)) return false;
        const isArr = Array.isArray(cur);
        if (!isArr && Object.getPrototypeOf(cur) !== Object.prototype) return false;
        visited.add(cur);
        const descs = Object.getOwnPropertyDescriptors(cur);
        const keys = Object.keys(descs);
        for (let i = 0; i < keys.length; i++) {
            const k = keys[i]!;
            if (k === "toJSON") return false;
            const d = descs[k]!;
            if (d.get !== undefined || d.set !== undefined || !("value" in d)) return false;
            const v = d.value;
            if (typeof v === "function" || typeof v === "symbol") return false;
            if (v !== null && typeof v === "object") {
                if (visited.has(v)) return false; // cyclic structure
                if (!deepFrozenVerified.has(v)) stack.push(v);
            }
        }
    }
    for (const obj of visited) deepFrozenVerified.add(obj);
    return true;
}

function isPlainTwoKeyMessage(m: unknown): m is { role: string; content: unknown } {
    if (m === null || typeof m !== "object" || Array.isArray(m)) return false;
    if (Object.getPrototypeOf(m) !== Object.prototype) return false;
    const keys = Object.keys(m);
    if (keys.length !== 2) return false;
    const dRole = Object.getOwnPropertyDescriptor(m, "role");
    const dContent = Object.getOwnPropertyDescriptor(m, "content");
    if (dRole === undefined || dContent === undefined) return false;
    if (dRole.get !== undefined || dContent.get !== undefined) return false;
    if (typeof dRole.value !== "string") return false;
    return true;
}

function isAllToolResultArray(content: unknown): content is Array<{ type: "tool_result" }> {
    if (!Array.isArray(content) || content.length === 0) return false;
    for (let i = 0; i < content.length; i++) {
        const p = content[i];
        if (p === null || typeof p !== "object" || (p as { type?: unknown }).type !== "tool_result") return false;
    }
    return true;
}

function hostCandidatesForWireMessage(m: unknown): number {
    if (m === null || typeof m !== "object") return -1;
    const rec = m as { role?: unknown; content?: unknown };
    if (rec.role === "assistant") return 1;
    if (rec.role === "user") {
        return isAllToolResultArray(rec.content) ? rec.content.length : 1;
    }
    return -1;
}

function isPlainArrayOfDeepFrozenBlocks(val: unknown): val is unknown[] {
    if (!Array.isArray(val) || val.length === 0) return false;
    // Reject arrays with custom non-index properties or getters/toJSON.
    if (Object.getOwnPropertyNames(val).length !== val.length + 1) return false;
    for (let i = 0; i < val.length; i++) {
        const d = Object.getOwnPropertyDescriptor(val, i);
        if (d === undefined || d.get !== undefined || d.set !== undefined || !("value" in d)) return false;
        if (!isDeepFrozenPlain(d.value)) return false;
    }
    return true;
}

/** Snapshot a slice of wire messages `[start .. end)` into frozen-ref pointers
 *  (whole-content or element-wise frozen block arrays for merged messages)
 *  plus SHA-256 hashes for any genuinely non-frozen entries. Returns `undefined`
 *  if non-frozen count exceeds `maxNonFrozen` (caller degrades to full resend). */
function snapshotMessagesSlice(
    messages: readonly unknown[],
    start: number,
    end: number,
    maxNonFrozen: number,
): { frozenRefs: Array<FrozenMessageRef | null>; nonFrozenHashes: Map<number, string>; hostCount: number; mergedCount: number } | undefined {
    const count = end - start;
    const frozenRefs = new Array<FrozenMessageRef | null>(count);
    const nonFrozenHashes = new Map<number, string>();
    let hostCount = 0;
    let alignable = true;
    let mergedCount = 0;
    for (let idx = 0; idx < count; idx++) {
        const i = start + idx;
        const m = messages[i];
        if (alignable) {
            const c = hostCandidatesForWireMessage(m);
            if (c < 0) alignable = false;
            else hostCount += c;
        }
        if (isPlainTwoKeyMessage(m) && (typeof m.content === "string" || (typeof m.content === "object" && m.content !== null && isDeepFrozenPlain(m.content)))) {
            // Deeply frozen plain content array/object OR immutable primitive string.
            frozenRefs[idx] = { role: m.role, content: m.content };
        } else if (isPlainTwoKeyMessage(m) && isPlainArrayOfDeepFrozenBlocks(m.content)) {
            // Merged wire message (e.g. consecutive parallel tool_results): outer
            // array is newly allocated each turn, but every element block is a
            // deeply frozen cached reference.
            frozenRefs[idx] = { role: m.role, blocks: m.content.slice() };
            mergedCount++;
        } else {
            if (nonFrozenHashes.size >= maxNonFrozen) return undefined;
            try {
                nonFrozenHashes.set(i, sha256Hex(JSON.stringify(m)));
            } catch {
                return undefined;
            }
            frozenRefs[idx] = null;
        }
    }
    return { frozenRefs, nonFrozenHashes, hostCount: alignable ? hostCount : -1, mergedCount };
}

/** Verify exact prefix equality of `messages[0 .. acked.baseCount - 1]` against
 *  the acked snapshot. Zero head/tail guessing: checks EVERY element in O(N)
 *  (~0.5 ms for 55k frozen-ref / merged-block messages) plus exact SHA-256
 *  equality for any genuinely non-frozen prefix elements (images / system updates). */
function verifyPrefixExact(messages: readonly unknown[], acked: AckedMessagesState): { index: number; kind: string } | null {
    const n = acked.baseCount;
    if (messages.length < n) return { index: messages.length, kind: "len" };
    const refs = acked.frozenRefs;
    const nonFrozen = acked.nonFrozenHashes;
    for (let i = 0; i < n; i++) {
        const cur = messages[i];
        const ref = refs[i];
        if (ref !== null && ref !== undefined) {
            if (!isPlainTwoKeyMessage(cur)) return { index: i, kind: "nonplain" };
            if (cur.role !== ref.role) return { index: i, kind: `role(${ref.role}->${cur.role})` };
            if (ref.blocks !== undefined) {
                if (!Array.isArray(cur.content) || cur.content.length !== ref.blocks.length) {
                    return { index: i, kind: `blen(${ref.blocks.length}->${Array.isArray(cur.content) ? cur.content.length : typeof cur.content})` };
                }
                if (Object.getOwnPropertyNames(cur.content).length !== cur.content.length + 1) return { index: i, kind: "bprops" };
                for (let j = 0; j < ref.blocks.length; j++) {
                    const b = cur.content[j];
                    if (b !== ref.blocks[j]) return { index: i, kind: `bref(${j}/${ref.blocks.length})` };
                    if (typeof b === "object" && b !== null && !deepFrozenVerified.has(b)) return { index: i, kind: `bfrz(${j})` };
                }
            } else {
                if (cur.content !== ref.content) return { index: i, kind: "ref" };
                if (typeof cur.content === "object" && cur.content !== null && !deepFrozenVerified.has(cur.content)) return { index: i, kind: "frz" };
            }
        } else {
            const expectedHash = nonFrozen.get(i);
            if (expectedHash === undefined) return { index: i, kind: "nf-miss" };
            try {
                if (sha256Hex(JSON.stringify(cur)) !== expectedHash) return { index: i, kind: "nf-hash" };
            } catch {
                return { index: i, kind: "nf-err" };
            }
        }
    }
    return null;
}

// Process-wide registry of MessagesIncrementalClient instances that currently
// hold at least one unconsumed Phase B pre-sliced delta body. Empty outside
// the microsecond window between `beforeStringify` and `fetch`.
const clientsWithPendingMessagesDelta = new Set<MessagesIncrementalClient>();

export function hasAnyPendingMessagesSlice(): boolean {
    return clientsWithPendingMessagesDelta.size > 0;
}

export function restorePendingMessagesSliceByBody(url: string, body: string): string | undefined {
    if (clientsWithPendingMessagesDelta.size === 0) return undefined;
    for (const client of clientsWithPendingMessagesDelta) {
        const restored = client.consumePendingDeltaByBody(url, body);
        if (restored !== undefined) return restored;
    }
    return undefined;
}

export function discardPendingMessagesSliceByBody(url: string, body: string): void {
    if (clientsWithPendingMessagesDelta.size === 0) return;
    for (const client of clientsWithPendingMessagesDelta) {
        client.discardPendingDeltaByBody(url, body);
    }
}

export interface MessagesHandoffResult {
    outcome: "none" | "stamped" | "restored";
    tailMessages?: unknown[];
    turnId?: string;
}

export class MessagesIncrementalClient {
    private readonly ackedBySid = new Map<string, AckedMessagesState>();
    private readonly pendingColdSeeds = new Map<string, ColdSeedSnapshot>();
    private readonly pendingDeltas = new Map<string, PendingMessagesDelta>();
    private readonly pendingTurns = new Map<string, PendingMessagesTurn>();
    private readonly inFlightBySid = new Map<string, { turnId: string; at: number }>();
    private sweepTimer: ReturnType<typeof setTimeout> | undefined;
    /** Last plan outcome diagnostic token for host-front-ms logging (never contains user text). */
    lastPlanDiag = "";

    private syncPendingDeltaRegistry(): void {
        if (this.pendingDeltas.size > 0) clientsWithPendingMessagesDelta.add(this);
        else clientsWithPendingMessagesDelta.delete(this);
    }

    private ensureSweepTimer(): void {
        const ackTtlMs = messagesCacheTtlMs();
        let nextDueAt = Infinity;
        for (const v of this.ackedBySid.values()) {
            const due = v.at + ackTtlMs;
            if (due < nextDueAt) nextDueAt = due;
        }
        for (const v of this.pendingColdSeeds.values()) {
            const due = v.at + COLD_SEED_TTL_MS;
            if (due < nextDueAt) nextDueAt = due;
        }
        for (const v of this.pendingDeltas.values()) {
            const due = v.at + PENDING_DELTA_TTL_MS;
            if (due < nextDueAt) nextDueAt = due;
        }
        for (const v of this.pendingTurns.values()) {
            const due = v.at + PENDING_TURN_TTL_MS;
            if (due < nextDueAt) nextDueAt = due;
        }
        for (const v of this.inFlightBySid.values()) {
            const due = v.at + INFLIGHT_TTL_MS;
            if (due < nextDueAt) nextDueAt = due;
        }
        if (this.sweepTimer !== undefined) {
            clearTimeout(this.sweepTimer);
            this.sweepTimer = undefined;
        }
        if (!Number.isFinite(nextDueAt)) return;
        const delay = Math.max(50, Math.min(60_000, nextDueAt - Date.now()));
        this.sweepTimer = setTimeout(() => this.sweep(), delay);
        this.sweepTimer.unref?.();
    }

    private sweep(): void {
        const now = Date.now();
        const ackTtlMs = messagesCacheTtlMs();
        for (const [k, v] of this.ackedBySid) {
            if (now - v.at >= ackTtlMs) this.ackedBySid.delete(k);
        }
        for (const [k, v] of this.pendingColdSeeds) {
            if (now - v.at >= COLD_SEED_TTL_MS) this.pendingColdSeeds.delete(k);
        }
        for (const [k, v] of this.pendingDeltas) {
            if (now - v.at >= PENDING_DELTA_TTL_MS) this.pendingDeltas.delete(k);
        }
        for (const [k, v] of this.pendingTurns) {
            if (now - v.at >= PENDING_TURN_TTL_MS) this.pendingTurns.delete(k);
        }
        for (const [k, v] of this.inFlightBySid) {
            if (now - v.at >= INFLIGHT_TTL_MS) this.inFlightBySid.delete(k);
        }
        this.syncPendingDeltaRegistry();
        this.ensureSweepTimer();
    }

    private setPendingTurn(turn: PendingMessagesTurn): void {
        this.pendingTurns.delete(turn.turnId);
        this.pendingTurns.set(turn.turnId, turn);
        while (this.pendingTurns.size > MAX_PENDING_TURNS) {
            const oldestKey = this.pendingTurns.keys().next().value;
            if (oldestKey === undefined) break;
            const evicted = this.pendingTurns.get(oldestKey);
            if (evicted !== undefined) {
                evicted.origParams = undefined;
                const inFlight = this.inFlightBySid.get(evicted.sid);
                if (inFlight?.turnId === oldestKey) this.inFlightBySid.delete(evicted.sid);
            }
            this.pendingTurns.delete(oldestKey);
        }
    }

    private setAcked(state: AckedMessagesState): void {
        const maxEntries = messagesCacheMaxEntries();
        this.ackedBySid.delete(state.sid);
        this.ackedBySid.set(state.sid, state);
        while (this.ackedBySid.size > maxEntries) {
            const oldest = this.ackedBySid.keys().next().value;
            if (oldest !== undefined) this.ackedBySid.delete(oldest);
            else break;
        }
    }

    private saveColdSeed(sid: string, urlKey: string, messages: readonly unknown[], reason: string): void {
        if (messages.length < messagesMinSeedCount()) {
            this.lastPlanDiag = `${reason}:too-short(${messages.length})`;
            return;
        }
        const snap = snapshotMessagesSlice(messages, 0, messages.length, MAX_NON_FROZEN_PREFIX_MSGS);
        if (snap === undefined) {
            this.lastPlanDiag = `${reason}:seed-cap(${messages.length},cap=${MAX_NON_FROZEN_PREFIX_MSGS})`;
            return;
        }
        this.lastPlanDiag = `${reason}:seed-ok(n=${messages.length},m=${snap.mergedCount},nf=${snap.nonFrozenHashes.size})`;
        const key = `${sid}\0${urlKey}`;
        this.pendingColdSeeds.delete(key);
        this.pendingColdSeeds.set(key, {
            sid,
            urlKey,
            count: messages.length,
            frozenRefs: snap.frozenRefs,
            nonFrozenHashes: snap.nonFrozenHashes,
            baseHostCount: snap.hostCount,
            at: Date.now(),
        });
        while (this.pendingColdSeeds.size > MAX_COLD_SEEDS) {
            const oldest = this.pendingColdSeeds.keys().next().value;
            if (oldest !== undefined) this.pendingColdSeeds.delete(oldest);
            else break;
        }
        this.ensureSweepTimer();
    }

    /** Phase B hook called right before `JSON.stringify(mergedBody)` in the host
     *  adapter. Returns a shallow copy `{ ...params, messages: tailMessages }`
     *  ONLY when the entire prefix `[0..baseCount-1]` is verified 100% identical
     *  to the server-acked baseline; otherwise captures a cold-seed snapshot
     *  and returns `undefined` (host falls back to full `JSON.stringify`). */
    planBeforeStringify(input: {
        sid: string;
        urlKey: string;
        params: Record<string, unknown>;
    }): Record<string, unknown> | undefined {
        const { sid, urlKey, params } = input;
        if (!Array.isArray(params.messages) || typeof params.model !== "string") return undefined;
        const messages = params.messages;
        if (messages.length === 0) return undefined;

        const now = Date.now();
        const ackTtlMs = messagesCacheTtlMs();
        const acked = this.ackedBySid.get(sid);

        // Single-flight per session: never overlap two delta turns for the same sid.
        const inFlight = this.inFlightBySid.get(sid);
        if (inFlight !== undefined) {
            if (now - inFlight.at < INFLIGHT_TTL_MS) {
                this.lastPlanDiag = "in-flight";
                return undefined;
            }
            this.inFlightBySid.delete(sid);
        }

        if (
            acked === undefined ||
            acked.urlKey !== urlKey ||
            now - acked.at >= ackTtlMs ||
            messages.length < acked.baseCount
        ) {
            const missWhy = acked === undefined ? "cold" : acked.urlKey !== urlKey ? "url-chg" : now - acked.at >= ackTtlMs ? "ttl" : "shrunk";
            if (acked !== undefined && (acked.urlKey !== urlKey || now - acked.at >= ackTtlMs)) {
                this.ackedBySid.delete(sid);
            }
            this.saveColdSeed(sid, urlKey, messages, missWhy);
            return undefined;
        }

        const prefixDiff = verifyPrefixExact(messages, acked);
        if (prefixDiff !== null) {
            // Mid-prefix mutation or compaction detected — invalidate stale baseline and cold-seed fresh.
            this.ackedBySid.delete(sid);
            this.saveColdSeed(sid, urlKey, messages, `prefix-diff@${prefixDiff.index}/${acked.baseCount}(${prefixDiff.kind})`);
            return undefined;
        }

        const tailMessages = messages.slice(acked.baseCount);
        const remainingNonFrozenBudget = MAX_NON_FROZEN_PREFIX_MSGS - acked.nonFrozenHashes.size;
        const tailSnap = snapshotMessagesSlice(messages, acked.baseCount, messages.length, Math.max(0, remainingNonFrozenBudget));
        if (tailSnap === undefined) {
            this.ackedBySid.delete(sid);
            this.lastPlanDiag = "tail-cap";
            return undefined;
        }

        const slicedParams: Record<string, unknown> = { ...params, messages: tailMessages };
        let tailJson: string;
        let slicedBodyJson: string;
        try {
            tailJson = JSON.stringify(tailMessages);
            slicedBodyJson = JSON.stringify(slicedParams);
        } catch {
            return undefined;
        }
        const slicedBodyHash = sha256Hex(slicedBodyJson);
        const nextChainHash = sha256Hex(`${acked.baseHash}:${tailJson}`);
        const slotId = randomUUID();
        this.lastPlanDiag = `delta-ok(base=${acked.baseCount},tail=${tailMessages.length})`;

        this.pendingDeltas.set(slotId, {
            slotId,
            sid,
            urlKey,
            origParams: params,
            baseCount: acked.baseCount,
            baseHash: acked.baseHash,
            nextChainHash,
            tailMessages,
            slicedBodyHash,
            tailFrozenRefs: tailSnap.frozenRefs,
            tailNonFrozenHashes: tailSnap.nonFrozenHashes,
            baseHostCount: acked.baseHostCount,
            tailHostCount: tailSnap.hostCount,
            prefixPinned: acked.prefixPinned,
            at: now,
        });
        while (this.pendingDeltas.size > MAX_PENDING_DELTAS) {
            const oldest = this.pendingDeltas.keys().next().value;
            if (oldest !== undefined) this.pendingDeltas.delete(oldest);
            else break;
        }
        this.syncPendingDeltaRegistry();
        this.ensureSweepTimer();

        return slicedParams;
    }

    private takeMatchingPendingDelta(url: string, body: string, sid?: string): PendingMessagesDelta | undefined {
        if (this.pendingDeltas.size === 0) return undefined;
        const urlKey = normalizeUpstreamUrlKey(url);
        const bodyHash = sha256Hex(body);
        for (const [slotId, slot] of this.pendingDeltas) {
            if (slot.urlKey !== urlKey || slot.slicedBodyHash !== bodyHash) continue;
            // When caller session id is known, NEVER touch another session's
            // pending slot (eliminates cross-session swap / steal under concurrency).
            if (sid !== undefined && slot.sid !== sid) continue;
            this.pendingDeltas.delete(slotId);
            this.syncPendingDeltaRegistry();
            return slot;
        }
        return undefined;
    }

    /** Synchronous Phase B handoff at the top of `beforeSend`.
     *  Matches the pre-sliced delta by `(urlKey, slicedBodyHash, sid)` and either:
     *  - stamps `x-bili-msg-inc-*` (+ optional `tailMsgIds` on the tiny delta body) and returns `"stamped"`, OR
     *  - restores `init.body = JSON.stringify(origParams)` in place and returns `"restored"`. */
    handoffPhaseBBeforeSend(input: {
        sid: string | undefined;
        url: string;
        init: RequestInit | undefined;
        canStampDelta: boolean;
        /** Optional callback to compute core-aligned tail msgIds when `prefixPinned === true`.
         *  Returns `string[]` (exact 1:1 with `tailMessages`), `null` (when `tailMessages.length === 0`),
         *  or `undefined` (alignment failed → restore full body cleanly). */
        resolveTailMsgIds?: (tailMessages: unknown[], baseHostCount: number) => string[] | null | undefined;
        /** Optional callback to splice `biliMsgIds` onto the tiny delta JSON string. */
        spliceTailMsgIds?: (body: string, tailIds: readonly string[]) => string | undefined;
    }): MessagesHandoffResult {
        const { sid, url, init, canStampDelta, resolveTailMsgIds, spliceTailMsgIds } = input;
        if (init === undefined || typeof init.body !== "string" || this.pendingDeltas.size === 0) {
            return { outcome: "none" };
        }
        const delta = this.takeMatchingPendingDelta(url, init.body, sid);
        if (delta === undefined) return { outcome: "none" };

        const restoreFull = (): MessagesHandoffResult => {
            init.body = JSON.stringify(delta.origParams);
            return { outcome: "restored" };
        };

        if (!canStampDelta || sid === undefined || sid !== delta.sid) {
            return restoreFull();
        }

        // If the server's cached prefix was pinned with biliMsgIds, every delta
        // tail MUST carry valid aligned tail msgIds so pinned + unpinned ids
        // never mix silently. On any alignment doubt, restore full body cleanly.
        if (delta.prefixPinned && delta.tailMessages.length > 0) {
            if (delta.baseHostCount < 0 || !resolveTailMsgIds || !spliceTailMsgIds) {
                return restoreFull();
            }
            const tailIds = resolveTailMsgIds(delta.tailMessages, delta.baseHostCount);
            if (!Array.isArray(tailIds) || tailIds.length === 0) {
                return restoreFull();
            }
            const spliced = spliceTailMsgIds(init.body, tailIds);
            if (spliced === undefined) {
                return restoreFull();
            }
            init.body = spliced;
        }

        const turnId = randomUUID();
        const headers = new Headers(init.headers);
        headers.set(MESSAGES_INC_CAP_HEADER, "1");
        headers.set(MESSAGES_INC_MODE_HEADER, "delta");
        headers.set(MESSAGES_INC_BASE_COUNT_HEADER, String(delta.baseCount));
        headers.set(MESSAGES_INC_BASE_HASH_HEADER, delta.baseHash);
        headers.set(MESSAGES_INC_TURN_HEADER, turnId);
        init.headers = headers;

        const now = Date.now();
        this.setPendingTurn({
            turnId,
            sid: delta.sid,
            urlKey: delta.urlKey,
            mode: "delta",
            origParams: delta.origParams,
            expectedCount: delta.baseCount + delta.tailMessages.length,
            expectedChainHash: delta.nextChainHash,
            deltaAppend: {
                baseCount: delta.baseCount,
                baseHash: delta.baseHash,
                tailFrozenRefs: delta.tailFrozenRefs,
                tailNonFrozenHashes: delta.tailNonFrozenHashes,
                tailHostCount: delta.tailHostCount,
            },
            prefixPinned: delta.prefixPinned,
            at: now,
        });
        this.inFlightBySid.set(delta.sid, { turnId, at: now });
        this.ensureSweepTimer();

        return { outcome: "stamped", tailMessages: delta.tailMessages, turnId };
    }

    /** Stamp `x-bili-msg-inc-cap: 1` on a non-delta Messages request so the
     *  proxy seeds its AnthropicPrefixCache and replies with ack headers. */
    applyColdSeedBeforeSend(input: {
        sid: string;
        url: string;
        init: RequestInit;
        prefixPinned: boolean;
    }): string | undefined {
        const { sid, url, init, prefixPinned } = input;
        const urlKey = normalizeUpstreamUrlKey(url);
        const seedKey = `${sid}\0${urlKey}`;
        const seed = this.pendingColdSeeds.get(seedKey);
        if (seed === undefined) return undefined;
        this.pendingColdSeeds.delete(seedKey);

        const turnId = randomUUID();
        const headers = new Headers(init.headers);
        headers.set(MESSAGES_INC_CAP_HEADER, "1");
        headers.set(MESSAGES_INC_TURN_HEADER, turnId);
        init.headers = headers;

        const now = Date.now();
        this.setPendingTurn({
            turnId,
            sid,
            urlKey,
            mode: "seed",
            expectedCount: seed.count,
            seedSnapshot: seed,
            prefixPinned,
            at: now,
        });
        this.inFlightBySid.set(sid, { turnId, at: now });
        this.ensureSweepTimer();
        return turnId;
    }

    /** Restore full original JSON body for an in-flight delta turn (on 409
     *  resync or dead-proxy direct fallback). When `forResync === true`,
     *  optionally runs `transformForResync` to splice proxy-only `biliMsgIds`
     *  and aligns the re-seed turn's `prefixPinned` to what was actually
     *  stamped (preventing pin-mode drift). Also retains `origParams` on the
     *  re-seed turn ONLY until the retry finishes so a mid-409-retry direct
     *  fallback can restore the raw unspliced body with zero `biliMsgIds`. */
    consumeOriginalBody(
        turnId: string,
        forResync = false,
        transformForResync?: (origParams: Record<string, unknown>, rawBody: string, prevPrefixPinned: boolean) => { body: string; prefixPinned: boolean },
    ): { origParams: Record<string, unknown>; body: string; sid: string; prefixPinned: boolean; resyncTurnId?: string } | undefined {
        const pending = this.pendingTurns.get(turnId);
        if (pending === undefined || pending.origParams === undefined) return undefined;
        const origParams = pending.origParams;
        const rawBody = JSON.stringify(origParams);
        const sid = pending.sid;
        const urlKey = pending.urlKey;
        let bodyOut = rawBody;
        let prefixPinned = pending.prefixPinned;
        if (forResync && transformForResync !== undefined) {
            const transformed = transformForResync(origParams, rawBody, pending.prefixPinned);
            bodyOut = transformed.body;
            prefixPinned = transformed.prefixPinned;
        }
        // Clear stale acked state and release in-flight + delta turn immediately.
        this.ackedBySid.delete(sid);
        const inFlight = this.inFlightBySid.get(sid);
        if (inFlight?.turnId === turnId) this.inFlightBySid.delete(sid);
        pending.origParams = undefined;
        this.pendingTurns.delete(turnId);

        let resyncTurnId: string | undefined;
        if (forResync) {
            const snap = Array.isArray(origParams.messages) && origParams.messages.length >= messagesMinSeedCount()
                ? snapshotMessagesSlice(origParams.messages, 0, origParams.messages.length, MAX_NON_FROZEN_PREFIX_MSGS)
                : undefined;
            resyncTurnId = randomUUID();
            const now = Date.now();
            this.setPendingTurn({
                turnId: resyncTurnId,
                sid,
                urlKey,
                mode: "seed",
                // Retained ONLY for the duration of the 409 retry so direct
                // fallback on mid-retry proxy death can emit raw unspliced
                // origParams (zero biliMsgIds leak). Dropped in noteResponse
                // or releaseTurn immediately when the retry settles.
                origParams,
                expectedCount: snap !== undefined && Array.isArray(origParams.messages) ? origParams.messages.length : -1,
                ...(snap !== undefined && Array.isArray(origParams.messages) ? {
                    seedSnapshot: {
                        sid,
                        urlKey,
                        count: origParams.messages.length,
                        frozenRefs: snap.frozenRefs,
                        nonFrozenHashes: snap.nonFrozenHashes,
                        baseHostCount: snap.hostCount,
                        at: now,
                    },
                } : {}),
                prefixPinned,
                at: now,
            });
            this.inFlightBySid.set(sid, { turnId: resyncTurnId, at: now });
        }
        this.ensureSweepTimer();
        return { origParams, body: bodyOut, sid, prefixPinned, resyncTurnId };
    }

    /** For a 409-resync seed turn whose proxy retry failed and is now degrading
     *  to a direct upstream send: emit the raw unspliced `origParams` (no
     *  `biliMsgIds`) and release the turn immediately. */
    consumeRawDirectBody(turnId: string): string | undefined {
        const pending = this.pendingTurns.get(turnId);
        if (pending === undefined) return undefined;
        const origParams = pending.origParams;
        pending.origParams = undefined;
        const inFlight = this.inFlightBySid.get(pending.sid);
        if (inFlight?.turnId === turnId) this.inFlightBySid.delete(pending.sid);
        this.pendingTurns.delete(turnId);
        this.ensureSweepTimer();
        if (origParams === undefined) return undefined;
        return JSON.stringify(origParams);
    }

    /** Process proxy response headers for a Messages incremental turn (seed or
     *  delta). Drops `origParams` immediately on any terminal response. */
    noteResponse(turnId: string, status: number, respHeaders: Headers): void {
        const pending = this.pendingTurns.get(turnId);
        if (pending === undefined) return;
        if (status === 409 && pending.mode === "delta" && respHeaders.get(MESSAGES_INC_RESYNC_HEADER) === "1") {
            // Preserve `pendingTurns` + `origParams` for the immediate 409 resync
            // retry (`prepareDirectSend(..., forResync = true)` runs right after
            // `onResponse` and calls `consumeOriginalBody(turnId, true)`).
            this.ackedBySid.delete(pending.sid);
            this.ensureSweepTimer();
            return;
        }
        // Never retain origParams past any terminal response.
        pending.origParams = undefined;
        const inFlight = this.inFlightBySid.get(pending.sid);
        if (inFlight?.turnId === turnId) this.inFlightBySid.delete(pending.sid);
        this.pendingTurns.delete(turnId);

        if (status < 200 || status >= 300) {
            this.ensureSweepTimer();
            return;
        }

        const ackCountRaw = respHeaders.get(MESSAGES_INC_ACK_COUNT_HEADER);
        const ackHash = respHeaders.get(MESSAGES_INC_ACK_HASH_HEADER);
        const ackBytesRaw = respHeaders.get(MESSAGES_INC_ACK_BYTES_HEADER);
        if (!ackCountRaw || !ackHash) {
            this.ensureSweepTimer();
            return;
        }
        const ackCount = Number.parseInt(ackCountRaw, 10);
        const ackBytes = ackBytesRaw ? Number.parseInt(ackBytesRaw, 10) : 0;
        if (!Number.isSafeInteger(ackCount) || ackCount !== pending.expectedCount) {
            this.ackedBySid.delete(pending.sid);
            this.ensureSweepTimer();
            return;
        }

        const now = Date.now();
        if (pending.mode === "seed" && pending.seedSnapshot !== undefined) {
            this.setAcked({
                sid: pending.sid,
                urlKey: pending.urlKey,
                baseCount: ackCount,
                baseHash: ackHash,
                prefixByteLen: Number.isSafeInteger(ackBytes) && ackBytes > 0 ? ackBytes : 0,
                frozenRefs: pending.seedSnapshot.frozenRefs,
                nonFrozenHashes: pending.seedSnapshot.nonFrozenHashes,
                baseHostCount: pending.seedSnapshot.baseHostCount,
                prefixPinned: pending.prefixPinned,
                at: now,
            });
        } else if (pending.mode === "delta" && pending.deltaAppend !== undefined) {
            const cur = this.ackedBySid.get(pending.sid);
            if (
                cur !== undefined &&
                cur.urlKey === pending.urlKey &&
                cur.baseCount === pending.deltaAppend.baseCount &&
                cur.baseHash === pending.deltaAppend.baseHash &&
                (pending.expectedChainHash === undefined || ackHash === pending.expectedChainHash)
            ) {
                for (const r of pending.deltaAppend.tailFrozenRefs) cur.frozenRefs.push(r);
                for (const [idx, hash] of pending.deltaAppend.tailNonFrozenHashes) cur.nonFrozenHashes.set(idx, hash);
                cur.baseCount = ackCount;
                cur.baseHash = ackHash;
                cur.baseHostCount =
                    cur.baseHostCount >= 0 && pending.deltaAppend.tailHostCount >= 0
                        ? cur.baseHostCount + pending.deltaAppend.tailHostCount
                        : -1;
                if (Number.isSafeInteger(ackBytes) && ackBytes > 0) cur.prefixByteLen = ackBytes;
                cur.at = now;
                this.setAcked(cur);
            } else {
                this.ackedBySid.delete(pending.sid);
            }
        }
        this.ensureSweepTimer();
    }

    consumePendingDeltaByBody(url: string, body: string): string | undefined {
        const matched = this.takeMatchingPendingDelta(url, body);
        if (matched === undefined) return undefined;
        return JSON.stringify(matched.origParams);
    }

    discardPendingDeltaByBody(url: string, body: string): void {
        this.takeMatchingPendingDelta(url, body);
    }

    releaseTurn(turnId: string): void {
        const pending = this.pendingTurns.get(turnId);
        if (pending !== undefined) {
            pending.origParams = undefined;
            const inFlight = this.inFlightBySid.get(pending.sid);
            if (inFlight?.turnId === turnId) this.inFlightBySid.delete(pending.sid);
            this.pendingTurns.delete(turnId);
        }
        this.ensureSweepTimer();
    }

    clearAcked(): void {
        this.ackedBySid.clear();
        this.pendingColdSeeds.clear();
        this.ensureSweepTimer();
    }

    resetAll(): void {
        this.ackedBySid.clear();
        this.pendingColdSeeds.clear();
        this.pendingDeltas.clear();
        this.pendingTurns.clear();
        this.inFlightBySid.clear();
        this.syncPendingDeltaRegistry();
        if (this.sweepTimer !== undefined) {
            clearTimeout(this.sweepTimer);
            this.sweepTimer = undefined;
        }
    }
}
