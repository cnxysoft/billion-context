// Native Responses incremental transport (Phase B beforeStringify + Phase A
// zero-parse string slicing). Host-bundle safe: zero server module imports.

import { createHash, randomUUID, type Hash } from "node:crypto";

export const RESPONSES_BEFORE_STRINGIFY_SYMBOL = Symbol.for("bili.responses.beforeStringify");

export const RESPONSES_INC_CAP_HEADER = "x-bili-resp-inc-cap";
export const RESPONSES_INC_MODE_HEADER = "x-bili-resp-inc-mode";
export const RESPONSES_INC_BASE_COUNT_HEADER = "x-bili-resp-inc-base-count";
export const RESPONSES_INC_BASE_HASH_HEADER = "x-bili-resp-inc-base-hash";
export const RESPONSES_INC_TURN_HEADER = "x-bili-resp-inc-turn";

export const RESPONSES_INC_ACK_COUNT_HEADER = "x-bili-resp-inc-ack-count";
export const RESPONSES_INC_ACK_HASH_HEADER = "x-bili-resp-inc-ack-hash";
export const RESPONSES_INC_ACK_BYTES_HEADER = "x-bili-resp-inc-ack-bytes";
export const RESPONSES_INC_RESYNC_HEADER = "x-bili-resp-inc-resync";

/** All client→proxy headers stamped by Responses incremental transport.
 *  Must be stripped before forwarding to any upstream LLM provider AND before
 *  any degraded direct-send fallback. */
export const RESPONSES_INC_CLIENT_HEADERS: readonly string[] = [
    RESPONSES_INC_CAP_HEADER,
    RESPONSES_INC_MODE_HEADER,
    RESPONSES_INC_BASE_COUNT_HEADER,
    RESPONSES_INC_BASE_HASH_HEADER,
    RESPONSES_INC_TURN_HEADER,
];

/** Delta-only headers stripped on 409 resync retry (keep CAP so retry re-seeds). */
export const RESPONSES_INC_DELTA_HEADERS: readonly string[] = [
    RESPONSES_INC_MODE_HEADER,
    RESPONSES_INC_BASE_COUNT_HEADER,
    RESPONSES_INC_BASE_HASH_HEADER,
    RESPONSES_INC_TURN_HEADER,
];

export const RESPONSES_INC_ALL_HOP_HEADERS: readonly string[] = [
    ...RESPONSES_INC_CLIENT_HEADERS,
    RESPONSES_INC_ACK_COUNT_HEADER,
    RESPONSES_INC_ACK_HASH_HEADER,
    RESPONSES_INC_ACK_BYTES_HEADER,
    RESPONSES_INC_RESYNC_HEADER,
];

export function isResponsesIncrementalEnabled(): boolean {
    if ((process.env.BILI_RESPONSES_PREFIX_CACHE ?? "").trim() === "0") return false;
    if ((process.env.BILI_RESPONSES_INCREMENTAL ?? "").trim() === "0") return false;
    return true;
}

export const DEFAULT_RESPONSES_CACHE_TTL_MS = 14_400_000; // 4 hours (aligned across server prefix cache, client ack, and active hints)
export const MIN_RESPONSES_CACHE_TTL_MS = 60_000; // 1 minute floor
export const MAX_RESPONSES_CACHE_TTL_MS = 86_400_000; // 24 hours ceiling (safe below 32-bit setTimeout cap)
export const DEFAULT_RESPONSES_CACHE_MAX_ENTRIES = 2; // 1 hot main session + 1 aux session
export const MAX_RESPONSES_CACHE_MAX_ENTRIES = 16;

export function responsesCacheTtlMs(): number {
    const raw = (process.env.BILI_RESPONSES_CACHE_TTL_MS ?? "").trim();
    if (!/^\d+$/.test(raw)) return DEFAULT_RESPONSES_CACHE_TTL_MS;
    const n = Number(raw);
    if (!Number.isSafeInteger(n)) return DEFAULT_RESPONSES_CACHE_TTL_MS;
    return Math.min(MAX_RESPONSES_CACHE_TTL_MS, Math.max(MIN_RESPONSES_CACHE_TTL_MS, n));
}

export function responsesCacheMaxEntries(): number {
    const raw = (process.env.BILI_RESPONSES_CACHE_MAX_ENTRIES ?? "").trim();
    if (!/^\d+$/.test(raw)) return DEFAULT_RESPONSES_CACHE_MAX_ENTRIES;
    const n = Number(raw);
    if (!Number.isSafeInteger(n)) return DEFAULT_RESPONSES_CACHE_MAX_ENTRIES;
    return Math.min(MAX_RESPONSES_CACHE_MAX_ENTRIES, Math.max(1, n));
}

const STREAM_HASH_CHUNK_CHARS = 65_536;
const INFLIGHT_TTL_MS = 30_000;
const PENDING_ORIGINAL_TTL_MS = 120_000;
const MAX_PENDING_TURNS = 32;
const MAX_PENDING_STAGED = 16;
const DEFAULT_PHASE_A_MIN_BYTES = 16_384;
const DEFAULT_PHASE_B_MIN_ITEMS = 4;
const MAX_DEEP_SNAP_DEPTH = 12;

/** Feed `str[start .. end)` into a SHA-256 Hash in 64 KiB chunks without
 *  allocating a full-body UTF-8 Buffer, never splitting a UTF-16 surrogate pair
 *  across chunk boundaries (preserving exact UTF-8 byte parity with Buffer). */
export function streamSha256Utf8Feed(hash: Hash, str: string, start: number, end: number): void {
    let pos = start;
    while (pos < end) {
        let next = Math.min(pos + STREAM_HASH_CHUNK_CHARS, end);
        if (next < end) {
            const lastCode = str.charCodeAt(next - 1);
            // High surrogate (0xD800..0xDBFF): include its paired low surrogate in the same chunk.
            if (lastCode >= 0xD800 && lastCode <= 0xDBFF) {
                const nextCode = str.charCodeAt(next);
                if (nextCode >= 0xDC00 && nextCode <= 0xDFFF) {
                    next += 1;
                }
            }
        }
        hash.update(str.slice(pos, next), "utf8");
        pos = next;
    }
}

export function streamSha256Utf8(str: string, start: number, end: number): string {
    const h = createHash("sha256");
    streamSha256Utf8Feed(h, str, start, end);
    return h.digest("hex");
}

function skipWsStr(s: string, pos: number): number {
    const len = s.length;
    while (pos < len) {
        const c = s.charCodeAt(pos);
        if (c === 0x20 || c === 0x09 || c === 0x0A || c === 0x0D) pos++;
        else break;
    }
    return pos;
}

function trimTrailingWsStr(s: string, start: number, end: number): number {
    let pos = end;
    while (pos > start) {
        const c = s.charCodeAt(pos - 1);
        if (c === 0x20 || c === 0x09 || c === 0x0A || c === 0x0D) pos--;
        else break;
    }
    return pos;
}

function skipJsonStringStr(s: string, startQuote: number): number {
    const len = s.length;
    let pos = startQuote + 1;
    while (pos < len) {
        const c = s.charCodeAt(pos);
        if (c === 0x22) return pos + 1; // '"'
        if (c === 0x5C) { pos += 2; continue; } // '\\'
        pos++;
    }
    return -1;
}

function skipJsonValueStr(s: string, start: number): number {
    const len = s.length;
    let pos = skipWsStr(s, start);
    if (pos >= len) return -1;
    const first = s.charCodeAt(pos);
    if (first === 0x22) return skipJsonStringStr(s, pos); // '"'
    if (first === 0x7B || first === 0x5B) { // '{' or '['
        let depth = 1;
        pos++;
        while (pos < len && depth > 0) {
            const c = s.charCodeAt(pos);
            if (c === 0x22) {
                pos = skipJsonStringStr(s, pos);
                if (pos === -1) return -1;
                continue;
            }
            if (c === 0x7B || c === 0x5B) depth++;
            else if (c === 0x7D || c === 0x5D) depth--;
            pos++;
        }
        return depth === 0 ? pos : -1;
    }
    if (first === 0x74) return s.startsWith("true", pos) ? pos + 4 : -1;
    if (first === 0x66) return s.startsWith("false", pos) ? pos + 5 : -1;
    if (first === 0x6E) return s.startsWith("null", pos) ? pos + 4 : -1;
    if (first === 0x2D || (first >= 0x30 && first <= 0x39)) {
        pos++;
        while (pos < len) {
            const c = s.charCodeAt(pos);
            if ((c >= 0x30 && c <= 0x39) || c === 0x2E || c === 0x65 || c === 0x45 || c === 0x2B || c === 0x2D) pos++;
            else break;
        }
        return pos;
    }
    return -1;
}

/** Parse a JSON key string token at `startQuote..endQuoteExcl`. Fast path for
 *  plain ASCII keys with no backslash escapes; falls back to JSON.parse for
 *  unicode-escaped keys (e.g. `\u0070revious_response_id`). */
function decodeJsonKeyStr(s: string, startQuote: number, endQuoteExcl: number): string | null {
    const innerStart = startQuote + 1;
    const innerEnd = endQuoteExcl - 1;
    const raw = s.slice(innerStart, innerEnd);
    if (!raw.includes("\\")) return raw;
    try {
        const parsed = JSON.parse(s.slice(startQuote, endQuoteExcl));
        return typeof parsed === "string" ? parsed : null;
    } catch {
        return null;
    }
}

/** Check if a JSON value starting at `valStart` is a non-null, non-empty value
 *  for `previous_response_id`. */
function isNonEmptyPreviousResponseIdValue(s: string, valStart: number): boolean {
    const pos = skipWsStr(s, valStart);
    if (pos >= s.length) return true; // malformed → fail-safe treat as present
    const c = s.charCodeAt(pos);
    if (c === 0x6E && s.startsWith("null", pos)) return false; // null
    if (c === 0x22) {
        const end = skipJsonStringStr(s, pos);
        if (end === -1) return true;
        return end - pos > 2; // non-empty string ""
    }
    return true;
}

/** Locate top-level `"input":[` inside a JSON object string without scanning
 *  the `"input"` array body itself, and simultaneously detect whether any
 *  top-level `"previous_response_id"` appeared BEFORE `"input"`. */
export function findTopLevelInputArrayStr(s: string): { openBracket: number; firstElemPos: number; prevRespIdBefore: boolean } | null {
    const len = s.length;
    let pos = skipWsStr(s, 0);
    if (pos >= len || s.charCodeAt(pos) !== 0x7B) return null; // '{'
    pos = skipWsStr(s, pos + 1);
    if (pos >= len || s.charCodeAt(pos) === 0x7D) return null; // '{}'

    let prevRespIdBefore = false;
    while (pos < len) {
        if (s.charCodeAt(pos) !== 0x22) return null;
        const keyEndQuote = skipJsonStringStr(s, pos);
        if (keyEndQuote === -1) return null;
        const keyName = decodeJsonKeyStr(s, pos, keyEndQuote);
        if (keyName === null) return null;
        pos = skipWsStr(s, keyEndQuote);
        if (pos >= len || s.charCodeAt(pos) !== 0x3A) return null; // ':'
        pos = skipWsStr(s, pos + 1);
        if (pos >= len) return null;
        if (keyName === "input") {
            if (s.charCodeAt(pos) !== 0x5B) return null; // '['
            const openBracket = pos;
            const firstElemPos = skipWsStr(s, openBracket + 1);
            return { openBracket, firstElemPos, prevRespIdBefore };
        }
        if (keyName === "previous_response_id" && isNonEmptyPreviousResponseIdValue(s, pos)) {
            prevRespIdBefore = true;
        }
        pos = skipJsonValueStr(s, pos);
        if (pos === -1) return null;
        pos = skipWsStr(s, pos);
        if (pos >= len) return null;
        const sep = s.charCodeAt(pos);
        if (sep === 0x2C) {
            pos = skipWsStr(s, pos + 1);
            continue;
        }
        if (sep === 0x7D) return null;
        return null;
    }
    return null;
}

/** Scan top-level keys AFTER `"input":[...]`'s closing `]` to check for a
 *  non-empty `"previous_response_id"` (or duplicate `"input"` key). Ignores
 *  any occurrences inside string values such as `"instructions"`. */
function hasUnsafeTopLevelKeyAfterInput(s: string, closeBracket: number): boolean {
    const len = s.length;
    let pos = skipWsStr(s, closeBracket + 1);
    while (pos < len) {
        const sep = s.charCodeAt(pos);
        if (sep === 0x7D) return false; // '}' reached cleanly
        if (sep !== 0x2C) return true; // malformed → fail-safe
        pos = skipWsStr(s, pos + 1);
        if (pos >= len || s.charCodeAt(pos) !== 0x22) return true;
        const keyEndQuote = skipJsonStringStr(s, pos);
        if (keyEndQuote === -1) return true;
        const keyName = decodeJsonKeyStr(s, pos, keyEndQuote);
        if (keyName === null) return true;
        pos = skipWsStr(s, keyEndQuote);
        if (pos >= len || s.charCodeAt(pos) !== 0x3A) return true;
        pos = skipWsStr(s, pos + 1);
        if (pos >= len) return true;
        if (keyName === "input") return true; // duplicate top-level input key
        if (keyName === "previous_response_id" && isNonEmptyPreviousResponseIdValue(s, pos)) {
            return true;
        }
        pos = skipJsonValueStr(s, pos);
        if (pos === -1) return true;
        pos = skipWsStr(s, pos);
    }
    return true;
}

/** Scan from inside an open `[` array starting at `pos` (after an element or
 *  comma, at depth 1) to find the matching closing `']'` index — O(tail) only! */
function findMatchingArrayCloseStr(s: string, startPos: number): number {
    const len = s.length;
    let pos = startPos;
    let depth = 1;
    while (pos < len && depth > 0) {
        const c = s.charCodeAt(pos);
        if (c === 0x22) {
            pos = skipJsonStringStr(s, pos);
            if (pos === -1) return -1;
            continue;
        }
        if (c === 0x7B || c === 0x5B) depth++;
        else if (c === 0x7D || c === 0x5D) {
            depth--;
            if (depth === 0) return c === 0x5D ? pos : -1;
        }
        pos++;
    }
    return -1;
}

/** Locate the full char span of `"input":[ ... ]` on a cold seed string. */
export function scanInputArraySpanStr(s: string): { openBracket: number; firstElemPos: number; trimmedEnd: number; closeBracket: number; prevRespIdBefore: boolean } | null {
    const loc = findTopLevelInputArrayStr(s);
    if (!loc) return null;
    const arrayEnd = skipJsonValueStr(s, loc.openBracket);
    if (arrayEnd === -1 || s.charCodeAt(arrayEnd - 1) !== 0x5D) return null;
    const closeBracket = arrayEnd - 1;
    if (loc.firstElemPos >= closeBracket) return null; // empty []
    const trimmedEnd = trimTrailingWsStr(s, loc.firstElemPos, closeBracket);
    if (trimmedEnd <= loc.firstElemPos) return null;
    return { openBracket: loc.openBracket, firstElemPos: loc.firstElemPos, trimmedEnd, closeBracket, prevRespIdBefore: loc.prevRespIdBefore };
}

/** Extract the raw `"input":[...]` substring (including `[` and `]`) from a
 *  small Phase B delta body (handles BOTH empty `[]` and non-empty `[...]`). */
function extractRawInputArrayStr(s: string): string | null {
    const loc = findTopLevelInputArrayStr(s);
    if (!loc) return null;
    const closeBracket = findMatchingArrayCloseStr(s, loc.openBracket + 1);
    if (closeBracket === -1) return null;
    return s.slice(loc.openBracket, closeBracket + 1);
}

function hashInputArrayBodyMatch(body: string, expectedInputHash: string): boolean {
    const rawArr = extractRawInputArrayStr(body);
    if (rawArr === null) return false;
    if (createHash("sha256").update(rawArr, "utf8").digest("hex") === expectedInputHash) {
        return true;
    }
    // Pretty-printed fallback (tiny ~8 KiB delta bodies only)
    try {
        const canonical = JSON.stringify(JSON.parse(rawArr));
        return createHash("sha256").update(canonical, "utf8").digest("hex") === expectedInputHash;
    } catch {
        return false;
    }
}

// ── Deep structural snapshot for Phase B (zero silent-mutation holes) ──────
// JS primitives (including V8 strings) are immutable, and comparing identical
// V8 string references via Object.is / === is O(1) pointer equality. Recording
// every own enumerable property recursively guarantees that ANY in-place
// mutation anywhere in an input item (content[k].text, summary[k].text,
// output arrays, custom_tool_call.input, added/deleted keys, etc.) is caught,
// AND also allows Phase B to hit even if the host allocates fresh wrapper
// objects reusing the same immutable strings.

type DeepSnap =
    | string
    | number
    | boolean
    | null
    | undefined
    | { readonly k: 1; readonly items: readonly DeepSnap[] } // Array
    | { readonly k: 2; readonly keys: readonly string[]; readonly vals: readonly DeepSnap[] }; // Plain Object

function snapshotDeep(val: unknown, depth: number): { ok: true; snap: DeepSnap } | { ok: false } {
    if (val === null || val === undefined) return { ok: true, snap: val };
    const t = typeof val;
    if (t === "string" || t === "number" || t === "boolean") return { ok: true, snap: val as DeepSnap };
    if (t !== "object" || depth >= MAX_DEEP_SNAP_DEPTH) return { ok: false };

    if (Array.isArray(val)) {
        const items: DeepSnap[] = new Array(val.length);
        for (let i = 0; i < val.length; i++) {
            const r = snapshotDeep(val[i], depth + 1);
            if (!r.ok) return r;
            items[i] = r.snap;
        }
        return { ok: true, snap: { k: 1, items } };
    }

    const proto = Object.getPrototypeOf(val);
    if (proto !== Object.prototype && proto !== null) return { ok: false };
    const obj = val as Record<string, unknown>;
    if (typeof obj.toJSON === "function") return { ok: false };

    const keys = Object.keys(obj);
    const vals: DeepSnap[] = new Array(keys.length);
    for (let i = 0; i < keys.length; i++) {
        const key = keys[i]!;
        const desc = Object.getOwnPropertyDescriptor(obj, key);
        // Reject accessor properties (getters could return different values at JSON.stringify time).
        if (!desc || !("value" in desc)) return { ok: false };
        const r = snapshotDeep(desc.value, depth + 1);
        if (!r.ok) return r;
        vals[i] = r.snap;
    }
    return { ok: true, snap: { k: 2, keys, vals } };
}

function deepSnapMatches(val: unknown, snap: DeepSnap): boolean {
    if (snap === null || snap === undefined || typeof snap !== "object") {
        return Object.is(val, snap);
    }
    if (snap.k === 1) {
        if (!Array.isArray(val) || val.length !== snap.items.length) return false;
        const items = snap.items;
        for (let i = 0; i < items.length; i++) {
            if (!deepSnapMatches(val[i], items[i]!)) return false;
        }
        return true;
    }
    if (val === null || typeof val !== "object" || Array.isArray(val)) return false;
    const proto = Object.getPrototypeOf(val);
    if (proto !== Object.prototype && proto !== null) return false;
    const obj = val as Record<string, unknown>;
    if (typeof obj.toJSON === "function") return false;
    const keys = Object.keys(obj);
    const snapKeys = snap.keys;
    if (keys.length !== snapKeys.length) return false;
    const snapVals = snap.vals;
    for (let i = 0; i < snapKeys.length; i++) {
        const key = snapKeys[i]!;
        if (keys[i] !== key) return false;
        if (!deepSnapMatches(obj[key], snapVals[i]!)) return false;
    }
    return true;
}

function snapshotInputArrayDeep(input: readonly unknown[]): DeepSnap[] | null {
    const snaps: DeepSnap[] = new Array(input.length);
    for (let i = 0; i < input.length; i++) {
        const item = input[i];
        if (item === null || typeof item !== "object" || Array.isArray(item)) return null;
        const r = snapshotDeep(item, 0);
        if (!r.ok) return null;
        snaps[i] = r.snap;
    }
    return snaps;
}

interface AckedResponsesState {
    sid: string;
    serverCount: number;
    serverChainHash: string;
    urlKey: string;
    at: number;
    // Phase A (bytes mode) tracking
    localPrefixCharLen?: number;
    localFullHash?: string;
    // Phase B (beforeStringify deep structural snapshot) tracking
    ackedSnaps?: DeepSnap[];
}

type PendingTurn =
    | {
          mode: "refs";
          sid: string;
          urlKey: string;
          baseCount: number;
          baseHash: string;
          tailSnaps: DeepSnap[];
          origParams: Record<string, unknown>;
          at: number;
      }
    | {
          mode: "seed-dual";
          sid: string;
          urlKey: string;
          inputSnaps?: DeepSnap[];
          localPrefixCharLen?: number;
          localFullHash?: string;
          at: number;
      }
    | {
          mode: "bytes";
          sid: string;
          urlKey: string;
          baseCount: number;
          baseHash: string;
          nextLocalPrefixCharLen: number;
          nextLocalFullHash: string;
          origBody: string;
          at: number;
      };

interface PendingBeforeStringifyDelta {
    turnId: string;
    sid: string;
    urlKey: string;
    baseCount: number;
    baseHash: string;
    tailSnaps: DeepSnap[];
    expectedInputHash: string;
    maxExpectedBodyLen: number;
    origParams: Record<string, unknown>;
    at: number;
}

interface PendingBeforeStringifySeed {
    sid: string;
    urlKey: string;
    inputCount: number;
    inputSnaps: DeepSnap[];
    at: number;
}

export interface ResponsesBeforeStringifyContext {
    params: Record<string, unknown>;
    sessionId?: string;
    baseUrl?: string;
    model?: string;
    api?: string;
}

export interface ResponsesIncClientOptions {
    phaseAMinBytes?: number;
    phaseBMinItems?: number;
}

/** Normalize a raw or `/bili/<upstream>` URL into its canonical upstream
 *  `origin + pathname` key so Phase B (`baseUrl`) and Phase A (`fetch` URL)
 *  always compare identically and never cross-contaminate across providers. */
export function normalizeUpstreamUrlKey(rawUrl: string): string {
    let target = rawUrl;
    const routedMatch = rawUrl.match(/\/bili\/(?:(?:responses|openai|anthropic|google)\/)?(https?:\/\/.+)$/i);
    if (routedMatch !== null && routedMatch[1]) {
        target = routedMatch[1];
    }
    try {
        const u = new URL(target);
        return `${u.origin}${u.pathname}`;
    } catch {
        return target.split("?")[0] ?? target;
    }
}

export function isEligibleResponsesIncUrl(rawUrl: string): boolean {
    let pathname = rawUrl;
    try {
        pathname = new URL(rawUrl).pathname;
    } catch {
        pathname = rawUrl.split("?")[0] ?? rawUrl;
    }
    const lower = pathname.toLowerCase();
    if (!lower.endsWith("/responses") && !lower.includes("/responses/")) return false;
    if (lower.includes("/compact") || lower.includes("/count_tokens")) return false;
    return true;
}

// Process-wide registry of ResponsesIncrementalClient instances that currently
// hold at least one unconsumed Phase B pre-sliced delta body. Empty (size === 0)
// outside the microsecond window between `beforeStringify` and `fetch`, so
// steady-state checks in `native-intercept.ts` cost a single Set.size read.
const clientsWithPendingDelta = new Set<ResponsesIncrementalClient>();

export function hasAnyPendingResponsesSlice(): boolean {
    return clientsWithPendingDelta.size > 0;
}

/** Restore the full original JSON body if `body` matches ANY pending Phase B
 *  pre-sliced delta across active clients (works even when ALS attribution
 *  dropped or the plugin deactivated between `beforeStringify` and `fetch`). */
export function restorePendingResponsesSliceByBody(url: string, body: string): string | undefined {
    if (clientsWithPendingDelta.size === 0) return undefined;
    for (const client of clientsWithPendingDelta) {
        const restored = client.consumePendingDeltaByBody(url, body);
        if (restored !== undefined) return restored;
    }
    return undefined;
}

/** Discard a matching pending Phase B delta slot when a request is refused
 *  locally (403/422) so `origParams` is freed immediately. */
export function discardPendingResponsesSliceByBody(url: string, body: string): void {
    if (clientsWithPendingDelta.size === 0) return;
    for (const client of clientsWithPendingDelta) {
        client.discardPendingDeltaByBody(url, body);
    }
}

export class ResponsesIncrementalClient {
    private readonly ackedBySid = new Map<string, AckedResponsesState>();
    private readonly inFlightBySid = new Map<string, { turnId: string; at: number }>();
    private readonly pendingTurns = new Map<string, PendingTurn>();
    private readonly pendingDelta = new Map<string, PendingBeforeStringifyDelta>();
    private readonly pendingSeedBySid = new Map<string, PendingBeforeStringifySeed>();
    private sweepTimer: ReturnType<typeof setTimeout> | undefined;
    private sweepTimerDueAt = 0;
    private readonly phaseAMinBytes: number;
    private readonly phaseBMinItems: number;

    constructor(opts: ResponsesIncClientOptions = {}) {
        this.phaseAMinBytes = opts.phaseAMinBytes ?? DEFAULT_PHASE_A_MIN_BYTES;
        this.phaseBMinItems = opts.phaseBMinItems ?? DEFAULT_PHASE_B_MIN_ITEMS;
    }

    private syncPendingDeltaRegistry(): void {
        if (this.pendingDelta.size > 0) clientsWithPendingDelta.add(this);
        else clientsWithPendingDelta.delete(this);
    }

    private ensureSweepTimer(): void {
        const ackTtlMs = responsesCacheTtlMs();
        let nextDueAt = Infinity;
        for (const v of this.ackedBySid.values()) {
            const due = v.at + ackTtlMs;
            if (due < nextDueAt) nextDueAt = due;
        }
        for (const v of this.inFlightBySid.values()) {
            const due = v.at + INFLIGHT_TTL_MS;
            if (due < nextDueAt) nextDueAt = due;
        }
        for (const v of this.pendingTurns.values()) {
            const due = v.at + PENDING_ORIGINAL_TTL_MS;
            if (due < nextDueAt) nextDueAt = due;
        }
        for (const v of this.pendingDelta.values()) {
            const due = v.at + INFLIGHT_TTL_MS;
            if (due < nextDueAt) nextDueAt = due;
        }
        for (const v of this.pendingSeedBySid.values()) {
            const due = v.at + INFLIGHT_TTL_MS;
            if (due < nextDueAt) nextDueAt = due;
        }
        if (!Number.isFinite(nextDueAt)) {
            if (this.sweepTimer !== undefined) {
                clearTimeout(this.sweepTimer);
                this.sweepTimer = undefined;
                this.sweepTimerDueAt = 0;
            }
            return;
        }
        // Keep existing one-shot timer if already aligned within 500ms; otherwise
        // re-arm for the exact earliest deadline so long idle acks cause ZERO
        // periodic wakeups on mobile.
        if (this.sweepTimer !== undefined && Math.abs(this.sweepTimerDueAt - nextDueAt) <= 500) {
            return;
        }
        if (this.sweepTimer !== undefined) {
            clearTimeout(this.sweepTimer);
        }
        const delayMs = Math.min(MAX_RESPONSES_CACHE_TTL_MS, Math.max(50, nextDueAt - Date.now()));
        this.sweepTimerDueAt = nextDueAt;
        this.sweepTimer = setTimeout(() => {
            this.sweepTimer = undefined;
            this.sweepTimerDueAt = 0;
            this.sweep();
        }, delayMs);
        this.sweepTimer.unref?.();
    }

    private sweep(): void {
        const now = Date.now();
        const ackTtlMs = responsesCacheTtlMs();
        for (const [k, v] of this.ackedBySid) {
            if (now - v.at >= ackTtlMs) this.ackedBySid.delete(k);
        }
        for (const [k, v] of this.inFlightBySid) {
            if (now - v.at >= INFLIGHT_TTL_MS) this.inFlightBySid.delete(k);
        }
        for (const [k, v] of this.pendingTurns) {
            if (now - v.at >= PENDING_ORIGINAL_TTL_MS) this.pendingTurns.delete(k);
        }
        for (const [k, v] of this.pendingDelta) {
            if (now - v.at >= INFLIGHT_TTL_MS) this.pendingDelta.delete(k);
        }
        for (const [k, v] of this.pendingSeedBySid) {
            if (now - v.at >= INFLIGHT_TTL_MS) this.pendingSeedBySid.delete(k);
        }
        this.syncPendingDeltaRegistry();
        this.ensureSweepTimer();
    }

    private setAcked(state: AckedResponsesState): void {
        const maxAckSessions = responsesCacheMaxEntries();
        this.ackedBySid.delete(state.sid);
        this.ackedBySid.set(state.sid, state);
        while (this.ackedBySid.size > maxAckSessions) {
            const oldest = this.ackedBySid.keys().next().value;
            if (oldest !== undefined) this.ackedBySid.delete(oldest);
            else break;
        }
        this.ensureSweepTimer();
    }

    private putPendingTurn(turnId: string, turn: PendingTurn): void {
        this.pendingTurns.set(turnId, turn);
        while (this.pendingTurns.size > MAX_PENDING_TURNS) {
            const oldest = this.pendingTurns.keys().next().value;
            if (oldest !== undefined) this.pendingTurns.delete(oldest);
            else break;
        }
        this.ensureSweepTimer();
    }

    private putPendingDelta(slot: PendingBeforeStringifyDelta): void {
        // Evict any earlier unconsumed delta for the same sid so retries never pile up.
        for (const [k, existing] of this.pendingDelta) {
            if (existing.sid === slot.sid) this.pendingDelta.delete(k);
        }
        this.pendingDelta.set(slot.turnId, slot);
        while (this.pendingDelta.size > MAX_PENDING_STAGED) {
            const oldest = this.pendingDelta.keys().next().value;
            if (oldest !== undefined) this.pendingDelta.delete(oldest);
            else break;
        }
        this.syncPendingDeltaRegistry();
        this.ensureSweepTimer();
    }

    /** Phase B hook invoked from `openai-responses.js` BEFORE `JSON.stringify(params)`.
     *  Never mutates `params` or `params.input`; returns a shallow copy with ONLY
     *  the delta tail items on verified deep-snapshot hit, or `undefined` on
     *  seed/ineligible turns. */
    planBeforeStringify(opts: {
        sid: string;
        urlKey: string;
        params: Record<string, unknown>;
        canRun: boolean;
    }): Record<string, unknown> | undefined {
        if (!isResponsesIncrementalEnabled() || !opts.canRun) return undefined;
        const { sid, urlKey, params } = opts;
        if (!sid || !urlKey || params === null || typeof params !== "object" || Array.isArray(params)) return undefined;
        if (params.previous_response_id !== undefined && params.previous_response_id !== null && params.previous_response_id !== "") {
            return undefined;
        }
        const input = params.input;
        if (!Array.isArray(input) || input.length < this.phaseBMinItems) return undefined;
        this.sweep();
        this.pendingSeedBySid.delete(sid);
        // Evict any earlier orphaned pre-fetch delta for this sid before
        // planning or falling through to cold seed so origParams is freed immediately.
        let evictedOrphan = false;
        for (const [k, existing] of this.pendingDelta) {
            if (existing.sid === sid) {
                this.pendingDelta.delete(k);
                evictedOrphan = true;
            }
        }
        if (evictedOrphan) {
            this.syncPendingDeltaRegistry();
            this.ensureSweepTimer();
        }
        if (this.inFlightBySid.has(sid)) return undefined;

        const acked = this.ackedBySid.get(sid);
        if (
            acked !== undefined &&
            acked.urlKey === urlKey &&
            acked.ackedSnaps !== undefined &&
            acked.ackedSnaps.length === acked.serverCount &&
            input.length >= acked.serverCount
        ) {
            let prefixMatched = true;
            for (let i = 0; i < acked.serverCount; i++) {
                if (!deepSnapMatches(input[i], acked.ackedSnaps[i]!)) {
                    prefixMatched = false;
                    break;
                }
            }
            if (prefixMatched) {
                const tailItems = input.slice(acked.serverCount);
                const tailSnaps = snapshotInputArrayDeep(tailItems);
                if (tailSnaps !== null) {
                    let expectedInputJson: string;
                    let envelopeLen: number;
                    try {
                        expectedInputJson = JSON.stringify(tailItems);
                        envelopeLen = JSON.stringify({ ...params, input: [] }).length;
                    } catch {
                        return undefined;
                    }
                    const expectedInputHash = createHash("sha256").update(expectedInputJson, "utf8").digest("hex");
                    const turnId = `rinc_${randomUUID()}`;
                    this.putPendingDelta({
                        turnId,
                        sid,
                        urlKey,
                        baseCount: acked.serverCount,
                        baseHash: acked.serverChainHash,
                        tailSnaps,
                        expectedInputHash,
                        // Exact envelope + tail bound (2x margin for pretty-printed JSON)
                        // so arbitrarily large tools/instructions envelopes never self-reject,
                        // while unrelated multi-MiB full bodies still skip in O(1).
                        maxExpectedBodyLen: (envelopeLen + expectedInputJson.length) * 2 + 65_536,
                        origParams: params,
                        at: Date.now(),
                    });
                    // Shallow copy with ONLY delta tail items; zero extra private fields.
                    return { ...params, input: tailItems };
                }
            }
        }

        // Cold seed or prefix changed: snapshot deeply so HTTP 200 arms Phase B
        // WITHOUT blocking Phase A (applyBeforeSend will still allow Phase A hit
        // or dual-seed both Phase B + Phase A).
        const inputSnaps = snapshotInputArrayDeep(input);
        if (inputSnaps !== null) {
            this.pendingSeedBySid.set(sid, {
                sid,
                urlKey,
                inputCount: input.length,
                inputSnaps,
                at: Date.now(),
            });
            this.ensureSweepTimer();
        }
        return undefined;
    }

    /** Find and remove a matching Phase B delta slot by `(urlKey, inputHash)`
     *  (optionally constrained to `sid`). */
    private takeMatchingPendingDelta(url: string, body: string, requireSid?: string): PendingBeforeStringifyDelta | undefined {
        if (this.pendingDelta.size === 0) return undefined;
        const urlKey = normalizeUpstreamUrlKey(url);
        for (const [turnId, slot] of this.pendingDelta) {
            if (requireSid !== undefined && slot.sid !== requireSid) continue;
            if (slot.urlKey !== urlKey) continue;
            if (body.length > slot.maxExpectedBodyLen) continue;
            if (hashInputArrayBodyMatch(body, slot.expectedInputHash)) {
                this.pendingDelta.delete(turnId);
                this.syncPendingDeltaRegistry();
                this.ensureSweepTimer();
                return slot;
            }
        }
        return undefined;
    }

    /** Synchronous Phase B handoff — MUST run FIRST in `beforeSend` before any
     *  async hooks that could throw or lose ALS attribution.
     *  - If `canStampDelta` is true and `body` matches a staged Phase B delta:
     *    stamps `x-bili-resp-inc-*` headers atomically and returns `"stamped"`.
     *  - If `canStampDelta` is false (e.g. toolsReady flipped or attribution
     *    failed) and `body` matches a staged Phase B delta: RESTORES `init.body`
     *    to the full original JSON in place and returns `"restored"` so a
     *    headerless delta NEVER leaves the host!
     *  - Otherwise returns `"none"`. */
    handoffPhaseBBeforeSend(opts: {
        sid: string | undefined;
        url: string;
        init: RequestInit | undefined;
        canStampDelta: boolean;
    }): "stamped" | "restored" | "none" {
        if (this.pendingDelta.size === 0) return "none";
        const { sid, url, init, canStampDelta } = opts;
        if (init === undefined || typeof init.body !== "string" || init.body.length === 0) return "none";
        this.sweep();

        const matched = this.takeMatchingPendingDelta(url, init.body, canStampDelta ? sid : undefined);
        if (matched === undefined) return "none";

        if (!canStampDelta || !isResponsesIncrementalEnabled() || !isEligibleResponsesIncUrl(url) || !sid || matched.sid !== sid) {
            // Cannot stamp delta headers — restore full original body in place
            // and drop any stale content-length stamped for the tiny delta.
            init.body = JSON.stringify(matched.origParams);
            if (init.headers !== undefined) {
                const h = new Headers(init.headers);
                if (h.has("content-length")) {
                    h.delete("content-length");
                    init.headers = h;
                }
            }
            return "restored";
        }

        const headers = new Headers(init.headers);
        headers.set(RESPONSES_INC_CAP_HEADER, "1");
        headers.set(RESPONSES_INC_MODE_HEADER, "refs");
        headers.set(RESPONSES_INC_BASE_COUNT_HEADER, String(matched.baseCount));
        headers.set(RESPONSES_INC_BASE_HASH_HEADER, matched.baseHash);
        headers.set(RESPONSES_INC_TURN_HEADER, matched.turnId);
        init.headers = headers;
        this.inFlightBySid.set(sid, { turnId: matched.turnId, at: Date.now() });
        this.putPendingTurn(matched.turnId, {
            mode: "refs",
            sid,
            urlKey: matched.urlKey,
            baseCount: matched.baseCount,
            baseHash: matched.baseHash,
            tailSnaps: matched.tailSnaps,
            origParams: matched.origParams,
            at: Date.now(),
        });
        return "stamped";
    }

    /** Called in `dsh-native` `state.beforeSend` for full-body Responses turns
     *  (after Phase B handoff returned `"none"`). Handles Phase A zero-parse
     *  string slicing + dual-seeding BOTH Phase B snapshots and Phase A hashes. */
    applyBeforeSend(opts: { sid: string; url: string; init: RequestInit }): void {
        if (!isResponsesIncrementalEnabled()) return;
        const { sid, url, init } = opts;
        if (!sid || !isEligibleResponsesIncUrl(url)) return;
        const body = init.body;
        if (typeof body !== "string" || body.length === 0) return;

        this.sweep();
        const urlKey = normalizeUpstreamUrlKey(url);
        const headers = new Headers(init.headers);
        headers.set(RESPONSES_INC_CAP_HEADER, "1");

        // Pop any Phase B cold-seed snapshot captured during beforeStringify for this sid+urlKey.
        let stagedSeed = this.pendingSeedBySid.get(sid);
        if (stagedSeed !== undefined) {
            this.pendingSeedBySid.delete(sid);
            if (stagedSeed.urlKey !== urlKey) stagedSeed = undefined;
        }

        // 1. Try Phase A (zero-parse string slicing + streaming SHA-256) whenever
        //    we have an acked Phase A hash — Phase B seed-refs NEVER starves Phase A!
        const acked = this.ackedBySid.get(sid);
        if (
            body.length >= this.phaseAMinBytes &&
            !this.inFlightBySid.has(sid) &&
            acked !== undefined &&
            acked.urlKey === urlKey &&
            acked.localPrefixCharLen !== undefined &&
            acked.localFullHash !== undefined &&
            acked.serverCount > 0 &&
            acked.serverChainHash.length > 0
        ) {
            const loc = findTopLevelInputArrayStr(body);
            if (loc !== null && !loc.prevRespIdBefore) {
                const prefixEnd = loc.firstElemPos + acked.localPrefixCharLen;
                if (prefixEnd < body.length) {
                    const h = createHash("sha256");
                    streamSha256Utf8Feed(h, body, loc.firstElemPos, prefixEnd);
                    const prefixHashNow = h.copy().digest("hex");
                    if (prefixHashNow === acked.localFullHash) {
                        const afterPrefix = skipWsStr(body, prefixEnd);
                        if (afterPrefix < body.length) {
                            const nextChar = body.charCodeAt(afterPrefix);
                            if (nextChar === 0x5D) {
                                // Exact resend (0-delta): input becomes []
                                if (!hasUnsafeTopLevelKeyAfterInput(body, afterPrefix)) {
                                    const turnId = `rinc_${randomUUID()}`;
                                    const deltaBody = `${body.slice(0, loc.firstElemPos)}${body.slice(afterPrefix)}`;
                                    init.body = deltaBody;
                                    headers.delete("content-length");
                                    headers.set(RESPONSES_INC_MODE_HEADER, "bytes");
                                    headers.set(RESPONSES_INC_BASE_COUNT_HEADER, String(acked.serverCount));
                                    headers.set(RESPONSES_INC_BASE_HASH_HEADER, acked.serverChainHash);
                                    headers.set(RESPONSES_INC_TURN_HEADER, turnId);
                                    init.headers = headers;
                                    this.inFlightBySid.set(sid, { turnId, at: Date.now() });
                                    this.putPendingTurn(turnId, {
                                        mode: "bytes",
                                        sid,
                                        urlKey,
                                        baseCount: acked.serverCount,
                                        baseHash: acked.serverChainHash,
                                        nextLocalPrefixCharLen: acked.localPrefixCharLen,
                                        nextLocalFullHash: acked.localFullHash,
                                        origBody: body,
                                        at: Date.now(),
                                    });
                                    return;
                                }
                            } else if (nextChar === 0x2C) {
                                // Pure append: scan ONLY the tail to find matching ']'
                                const tailStart = skipWsStr(body, afterPrefix + 1);
                                const closeBracket = findMatchingArrayCloseStr(body, tailStart);
                                if (closeBracket > tailStart && !hasUnsafeTopLevelKeyAfterInput(body, closeBracket)) {
                                    const trimmedEnd = trimTrailingWsStr(body, tailStart, closeBracket);
                                    if (trimmedEnd > tailStart) {
                                        streamSha256Utf8Feed(h, body, prefixEnd, trimmedEnd);
                                        const nextLocalFullHash = h.digest("hex");
                                        const nextLocalPrefixCharLen = trimmedEnd - loc.firstElemPos;
                                        const tailStr = body.slice(tailStart, trimmedEnd);
                                        const deltaBody = `${body.slice(0, loc.firstElemPos)}${tailStr}${body.slice(closeBracket)}`;
                                        const turnId = `rinc_${randomUUID()}`;
                                        init.body = deltaBody;
                                        headers.delete("content-length");
                                        headers.set(RESPONSES_INC_MODE_HEADER, "bytes");
                                        headers.set(RESPONSES_INC_BASE_COUNT_HEADER, String(acked.serverCount));
                                        headers.set(RESPONSES_INC_BASE_HASH_HEADER, acked.serverChainHash);
                                        headers.set(RESPONSES_INC_TURN_HEADER, turnId);
                                        init.headers = headers;
                                        this.inFlightBySid.set(sid, { turnId, at: Date.now() });
                                        this.putPendingTurn(turnId, {
                                            mode: "bytes",
                                            sid,
                                            urlKey,
                                            baseCount: acked.serverCount,
                                            baseHash: acked.serverChainHash,
                                            nextLocalPrefixCharLen,
                                            nextLocalFullHash,
                                            origBody: body,
                                            at: Date.now(),
                                        });
                                        return;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // 2. Cold seed / prefix changed: dual-seed BOTH Phase B snapshots (if
        //    captured) AND Phase A streaming hash (if body >= phaseAMinBytes).
        let localPrefixCharLen: number | undefined;
        let localFullHash: string | undefined;
        if (body.length >= this.phaseAMinBytes) {
            const span = scanInputArraySpanStr(body);
            if (span !== null && !span.prevRespIdBefore && !hasUnsafeTopLevelKeyAfterInput(body, span.closeBracket)) {
                localFullHash = streamSha256Utf8(body, span.firstElemPos, span.trimmedEnd);
                localPrefixCharLen = span.trimmedEnd - span.firstElemPos;
            }
        }
        const inputSnaps = stagedSeed?.inputSnaps;
        if (inputSnaps !== undefined || (localPrefixCharLen !== undefined && localFullHash !== undefined) || acked !== undefined) {
            const turnId = `rinc_${randomUUID()}`;
            headers.set(RESPONSES_INC_TURN_HEADER, turnId);
            init.headers = headers;
            this.putPendingTurn(turnId, {
                mode: "seed-dual",
                sid,
                urlKey,
                ...(inputSnaps !== undefined ? { inputSnaps } : {}),
                ...(localPrefixCharLen !== undefined && localFullHash !== undefined ? { localPrefixCharLen, localFullHash } : {}),
                at: Date.now(),
            });
            return;
        }

        init.headers = headers;
    }

    /** Called immediately when HTTP response headers arrive (before SSE stream ends).
     *  Releases original body/params references immediately on 200 or non-409-resync
     *  so 64 MiB strings/objects never pile up in V8 heap. */
    noteResponse(status: number, respHeaders: Headers, reqHeaders?: Record<string, string>): void {
        const turnId = reqHeaders?.[RESPONSES_INC_TURN_HEADER];
        if (!turnId) return;
        const pending = this.pendingTurns.get(turnId);
        if (pending === undefined) return;

        const inFlight = this.inFlightBySid.get(pending.sid);
        if (inFlight?.turnId === turnId) this.inFlightBySid.delete(pending.sid);

        const isDeltaTurn = pending.mode === "refs" || pending.mode === "bytes";
        // 409 resync on a DELTA turn: clear acked state, keep pendingTurn for
        // native-intercept's immediate prepareResyncRetry / consumeOriginalBody.
        if (status === 409 && respHeaders.get(RESPONSES_INC_RESYNC_HEADER) === "1") {
            this.ackedBySid.delete(pending.sid);
            if (!isDeltaTurn) this.pendingTurns.delete(turnId);
            this.ensureSweepTimer();
            return;
        }

        // Any other status (200 or error): release original body/params IMMEDIATELY!
        this.pendingTurns.delete(turnId);

        if (status !== 200) {
            this.ensureSweepTimer();
            return;
        }
        const ackCountRaw = respHeaders.get(RESPONSES_INC_ACK_COUNT_HEADER);
        const ackHash = respHeaders.get(RESPONSES_INC_ACK_HASH_HEADER);
        const ackCount = ackCountRaw ? Number(ackCountRaw) : NaN;
        if (!ackHash || !Number.isInteger(ackCount) || ackCount <= 0) {
            // Server returned 200 without ack (e.g. cache evicted on echoReplaced /
            // compaction / overflowRefold / early hold, or host stamped biliMsgIds
            // on a full turn). Clear any stale client ack so Turn N+1 cleanly
            // re-seeds instead of wasting a guaranteed 409 or overriding biliMsgIds!
            this.ackedBySid.delete(pending.sid);
            this.ensureSweepTimer();
            return;
        }

        const now = Date.now();
        if (pending.mode === "seed-dual") {
            const validSnaps = pending.inputSnaps !== undefined && pending.inputSnaps.length === ackCount
                ? pending.inputSnaps
                : undefined;
            const hasBytes = pending.localPrefixCharLen !== undefined && pending.localFullHash !== undefined;
            if (validSnaps === undefined && !hasBytes) {
                this.ackedBySid.delete(pending.sid);
                this.ensureSweepTimer();
                return;
            }
            this.setAcked({
                sid: pending.sid,
                serverCount: ackCount,
                serverChainHash: ackHash,
                urlKey: pending.urlKey,
                at: now,
                ...(validSnaps !== undefined ? { ackedSnaps: validSnaps } : {}),
                ...(hasBytes ? { localPrefixCharLen: pending.localPrefixCharLen, localFullHash: pending.localFullHash } : {}),
            });
        } else if (pending.mode === "refs") {
            const prev = this.ackedBySid.get(pending.sid);
            if (
                prev !== undefined &&
                prev.ackedSnaps !== undefined &&
                prev.serverCount === pending.baseCount &&
                pending.baseCount + pending.tailSnaps.length === ackCount
            ) {
                for (let i = 0; i < pending.tailSnaps.length; i++) {
                    prev.ackedSnaps.push(pending.tailSnaps[i]!);
                }
                prev.serverCount = ackCount;
                prev.serverChainHash = ackHash;
                prev.urlKey = pending.urlKey;
                prev.at = now;
                // Phase B advanced past Phase A's raw byte offset — drop stale Phase A
                // byte hash so a future Phase B miss cleanly re-seeds Phase A.
                prev.localPrefixCharLen = undefined;
                prev.localFullHash = undefined;
                this.setAcked(prev);
            } else {
                this.ackedBySid.delete(pending.sid);
                this.ensureSweepTimer();
            }
        } else if (pending.mode === "bytes") {
            this.setAcked({
                sid: pending.sid,
                serverCount: ackCount,
                serverChainHash: ackHash,
                urlKey: pending.urlKey,
                at: now,
                localPrefixCharLen: pending.nextLocalPrefixCharLen,
                localFullHash: pending.nextLocalFullHash,
            });
        }
    }

    /** Restore and delete the original full body for a delta turn (used by
     *  #3304 degraded direct-send guard AND 409 transparent resync).
     *  When `armResyncSeed` is true (409 proxy retry), also registers a fresh
     *  seed `PendingTurn` under `resyncTurnId` so the 200 retry response
     *  immediately re-seeds the client on that very same turn! */
    consumeOriginalBody(turnId: string, armResyncSeed = false): { body: string; resyncTurnId?: string } | undefined {
        const pending = this.pendingTurns.get(turnId);
        if (pending === undefined) return undefined;
        this.pendingTurns.delete(turnId);
        const inFlight = this.inFlightBySid.get(pending.sid);
        if (inFlight?.turnId === turnId) this.inFlightBySid.delete(pending.sid);

        if (pending.mode === "refs") {
            const fullBody = JSON.stringify(pending.origParams);
            if (!armResyncSeed) {
                this.ensureSweepTimer();
                return { body: fullBody };
            }
            const resyncTurnId = `rinc_${randomUUID()}`;
            const input = Array.isArray(pending.origParams.input) ? pending.origParams.input : undefined;
            const inputSnaps = input ? snapshotInputArrayDeep(input) ?? undefined : undefined;
            let localPrefixCharLen: number | undefined;
            let localFullHash: string | undefined;
            if (fullBody.length >= this.phaseAMinBytes) {
                const span = scanInputArraySpanStr(fullBody);
                if (span !== null && !span.prevRespIdBefore && !hasUnsafeTopLevelKeyAfterInput(fullBody, span.closeBracket)) {
                    localFullHash = streamSha256Utf8(fullBody, span.firstElemPos, span.trimmedEnd);
                    localPrefixCharLen = span.trimmedEnd - span.firstElemPos;
                }
            }
            this.putPendingTurn(resyncTurnId, {
                mode: "seed-dual",
                sid: pending.sid,
                urlKey: pending.urlKey,
                ...(inputSnaps !== undefined ? { inputSnaps } : {}),
                ...(localPrefixCharLen !== undefined && localFullHash !== undefined ? { localPrefixCharLen, localFullHash } : {}),
                at: Date.now(),
            });
            return { body: fullBody, resyncTurnId };
        }
        if (pending.mode === "bytes") {
            const fullBody = pending.origBody;
            if (!armResyncSeed) {
                this.ensureSweepTimer();
                return { body: fullBody };
            }
            const resyncTurnId = `rinc_${randomUUID()}`;
            this.putPendingTurn(resyncTurnId, {
                mode: "seed-dual",
                sid: pending.sid,
                urlKey: pending.urlKey,
                localPrefixCharLen: pending.nextLocalPrefixCharLen,
                localFullHash: pending.nextLocalFullHash,
                at: Date.now(),
            });
            return { body: fullBody, resyncTurnId };
        }
        this.ensureSweepTimer();
        return undefined;
    }

    /** Emergency content-bound restore if a request bypasses `beforeSend` after
     *  Phase B `beforeStringify` already sliced `params`. Matches by
     *  `(urlKey, inputHash)` so it works even if ALS/attribution was lost or
     *  the plugin deactivated mid-request. */
    consumePendingDeltaByBody(url: string, body: string): string | undefined {
        const matched = this.takeMatchingPendingDelta(url, body);
        if (matched === undefined) return undefined;
        return JSON.stringify(matched.origParams);
    }

    /** Discard a matching pending Phase B delta slot (e.g. local 403/422 refusal). */
    discardPendingDeltaByBody(url: string, body: string): void {
        this.takeMatchingPendingDelta(url, body);
    }

    /** Discard any in-flight/pending state for a turn whose fetch threw before
     *  reaching `noteResponse` (after direct-send / retry has finished). */
    releaseTurn(turnId: string): void {
        const pending = this.pendingTurns.get(turnId);
        if (pending !== undefined) {
            const inFlight = this.inFlightBySid.get(pending.sid);
            if (inFlight?.turnId === turnId) this.inFlightBySid.delete(pending.sid);
            this.pendingTurns.delete(turnId);
        }
        this.ensureSweepTimer();
    }

    /** Clear only acked session states (e.g. on proxy give-up), preserving
     *  `pendingTurns` AND `pendingDelta` so the failing turn's immediate
     *  `directSendOrRefuse` can still restore its full original body (#3304). */
    clearAcked(): void {
        this.ackedBySid.clear();
        this.inFlightBySid.clear();
        this.pendingSeedBySid.clear();
        this.ensureSweepTimer();
    }

    clear(): void {
        this.ackedBySid.clear();
        this.inFlightBySid.clear();
        this.pendingTurns.clear();
        this.pendingDelta.clear();
        this.pendingSeedBySid.clear();
        this.syncPendingDeltaRegistry();
        this.ensureSweepTimer();
    }

    /** Test seam: observe active ack/pending sizes. */
    statsForTest(): { acked: number; inFlight: number; pendingTurns: number; pendingStaged: number } {
        return {
            acked: this.ackedBySid.size,
            inFlight: this.inFlightBySid.size,
            pendingTurns: this.pendingTurns.size,
            pendingStaged: this.pendingDelta.size + this.pendingSeedBySid.size,
        };
    }
}
