/**
 * Legacy → unified mapping (#2671 Phase 1).
 *
 * ingestSession() converts a session as returned by SessionStore.loadSync
 * into UnifiedStore rows. loadLegacyView() reconstructs, from those rows
 * alone, the same view object the corpus pins digests for.
 *
 * Migration contract (every line here is load-bearing for digest equality):
 *  - messages is an APPEND-ONLY LOG keyed by identity (session, msg_id,
 *    content_hash). Split tool-call cores share an id but hold different
 *    content parts → distinct rows. Byte-identical resends are the same row
 *    (kernel identity is id-based; #1476 renumbers new instances, which get
 *    new ids anyway). seq = first-seen arrival order.
 *  - pluginSnapshot / lastMessages are POINTER SEQUENCES into that log
 *    (tail_json): they are views (subsequences), never re-stored as content.
 *    pluginSnapshot is the frozen raw prefix; lastMessages is the folded
 *    visible tail — a suffix SLICE of the log would be wrong because
 *    folding removes entries from the middle.
 *  - ref numbers come from state.messageRefs.byRaw verbatim (TEXT, may be
 *    \"BLOCKED\"); ref_num is the numeric projection for ordering queries.
 *  - blocks.ord = state.blocks array order (== blockContents Map order);
 *    payload_json carries the verbatim CompressionBlock.
 *  - the state object is rebuilt in mergeState field order (persist.ts) —
 *    canonical digests are key-order sensitive.
 *  - dead_refs.ord preserves the kernel's numeric-ascending array order.
 */

import type { CoreMessage, CompressionBlock } from "../../kernel/src/types.js";
import type { BlockView } from "../session.js";
import { refToIndex } from "../../kernel/src/refs.js";
import { sha256Hex, type BlockRow, type CcrEntryRow, type IngestSessionInput, type MessageRow, type RefRow, type SessionRow } from "./store.js";
import { serializeAndDescribeCoreMessage, splitMediaContent, identityOfStoredContent } from "./identity.js";
import { cacheLedgerFingerprint } from "../cache-ledger.js";
import { CcrLedgerRow, hydrateMetadataJson, hydrateSlimCcrStore, isEmptyStateValue, ROW_BACKED_KSTATE_FIELDS, ROW_BACKED_METADATA_SET, slimCcrEnvelope, type MetadataSplitPayload } from "./slim.js";
import { log as loggerLog } from "../logger.js";

/**
 * Field order of the hydration merge output — DERIVED from mergeState itself
 * (src/state-hydration.ts), not hand-kept: the hand list had already drifted
 * (#4192). The loader rebuilds the state object in exactly this order.
 */
import { COMPRESSION_STATE_FIELDS as MERGE_STATE_FIELDS } from "../state-hydration.js";
import { KSTATE_RESIDUAL_FIELDS } from "./egress-block.js";

/** Fields owned by dedicated tables/columns — never inside kstate_json. */
const TABLE_OWNED_FIELDS = new Set(["blocks", "messageRefs", "deadRefs", "nextBlockId", "nextRunId"]);

export interface LegacySessionLike {
    id: string;
    createdAt: number;
    lastSeen: number;
    meta: Record<string, unknown>;
    stats: Record<string, unknown>;
    metadata: Record<string, unknown>;
    state: {
        blocks: CompressionBlock[];
        messageRefs: { byRaw: Record<string, string>; byRef: Record<string, string> };
        deadRefs?: string[];
        nextBlockId: number;
        nextRunId: number;
        [k: string]: unknown;
    };
    blockContents: Map<string, { one: BlockView | null; full: BlockView }>;
    lastMessages?: CoreMessage[];
    lastMessagesFolded?: boolean;
    pluginSnapshot?: CoreMessage[];
    /** #3301: external-converter import payload — original message
     *  decompositions interned BEFORE the snapshot/tail so their rows get the
     *  lowest seqs (they are the oldest evidence). Consumed by the full
     *  ingest only; the delta planner falls back to the full path while it is
     *  present (its rows would otherwise be skipped as "trusted prefix"). */
    decompositionLog?: CoreMessage[];
    contentStore?: { version: 1; byHash: Record<string, string>; byRef: Record<string, unknown> };
}

interface IngestPlan extends IngestSessionInput {
    /** Resolved log seqs for pluginSnapshot entries (null when absent). */
    pluginSnapshotSeqs: number[] | null;
    tailSeqs: number[] | null;
    /** Window re-anchor (#7474): every plan row is RESOLVED by indexed
     *  identity point lookup inside the ingest transaction (existing row
     *  keeps its seq, new rows continue after max(seq)) instead of the
     *  full path's O(all rows) identity-map scan. A plan with zero
     *  resolvable rows (nothing anchored yet) refuses in-txn and falls to
     *  the full ingest. */
    reanchor?: boolean;
}

/** #3133 test instrumentation: per-message JSON serializations performed by
 *  the planners in this process (intern pass, delta probe, delta new-tail
 *  pass). The watermark fix exists to make this O(new messages) per save
 *  instead of O(full log) — the storage watermark tests assert exactly
 *  that; production code never reads it. */
export const ingestSerializations = { count: 0 };

/** One messages-log entry with its ABSOLUTE seq already assigned (intern
 *  assigns first-seen order; the delta planner continues after the trusted
 *  prefix). */
/**
 * #3762 media CAS split: pull the top-level imageBase64 payload out of the
 * serialized message. The stored content keeps the key POSITION but carries
 * a {"$media": sha256(bytes)} reference; the bytes themselves live in the
 * content CAS, refcounted via message_media rows. Key order is preserved by
 * JSON.parse, so hydrate-and-restringify is byte-identical — every existing
 * reader (getMessages hydrates before returning) sees the verbatim original.
 * No media (or empty) → passthrough with the plain content hash.
 */
interface LogEntry {
    seq: number;
    msgId: string;
    content: string;
    hash: string;
    identity: string;
    role: string;
    kind: string;
    ref: string | null;
    media?: { hash: string; bytes: string }[];
    /** #4313: first-sight wall-clock stamp carried by the message object
     *  (absent for pre-feature / imported payloads). Stored into the
     *  messages.ts column verbatim; the value is NEVER part of content
     *  (see serializeForStore). */
    ts?: number;
}

/** Adapts any Session-shaped object (persist loadSync output) to the
 *  ingest input type. Structural on purpose: no import of src/session.ts
 *  (avoids a module cycle through persist.ts). */
export function toLegacyLike(s: {
    id: string;
    createdAt: number;
    lastSeen: number;
    meta: Record<string, unknown>;
    stats: Record<string, unknown>;
    metadata: Record<string, unknown>;
    state: unknown;
    blockContents: LegacySessionLike["blockContents"];
    lastMessages?: LegacySessionLike["lastMessages"];
    lastMessagesFolded?: boolean;
    pluginSnapshot?: LegacySessionLike["pluginSnapshot"];
    decompositionLog?: LegacySessionLike["decompositionLog"];
    contentStore?: LegacySessionLike["contentStore"];
}): LegacySessionLike {
    return {
        id: s.id,
        createdAt: s.createdAt,
        lastSeen: s.lastSeen,
        meta: s.meta,
        stats: s.stats,
        metadata: s.metadata,
        state: s.state as unknown as LegacySessionLike["state"],
        blockContents: s.blockContents,
        lastMessages: s.lastMessages,
        lastMessagesFolded: s.lastMessagesFolded,
        pluginSnapshot: s.pluginSnapshot,
        decompositionLog: s.decompositionLog,
        contentStore: s.contentStore,
    };
}

/** #4313: storage serialization of a message — ts rides the dedicated
 *  column, NEVER the content bytes: stored content stays byte-identical to
 *  what a pre-feature save wrote for the same logical message, so content
 *  hash / identity / boundary probes cannot churn when stamps attach.
 *  ts is appended last by its producers (stamper node, row hydration), so
 *  deleting it restores the pre-feature key order exactly. */
function serializeForStore(m: CoreMessage): string {
    if (m.ts === undefined) return stringifyForStore(m, m.id);
    const copy = { ...m };
    delete copy.ts;
    return stringifyForStore(copy, m.id);
}

function stringifyForStore(m: unknown, msgId?: string): string {
    try {
        return JSON.stringify(m);
    } catch (err) {
        if (err instanceof RangeError) {
            throw new RangeError(`message ${msgId ?? "unknown"}: nesting too deep for JSON serialization (engine call-stack overflow) — remove or flatten this message to unblock the unified store`);
        }
        throw err;
    }
}

function serializeAndDescribeForStore(m: CoreMessage) {
    ingestSerializations.count++;
    return serializeAndDescribeCoreMessage(m, {
        stripTs: true,
        stringify: (value) => stringifyForStore(value, m.id),
    });
}

/** A persisted turn-final reply row. Stored under the session's
 *  `metadata.handoffReply` (see src/server/handoff-response.ts) — OUTSIDE the
 *  messages table on purpose: the table's seq space is the ref-ledger
 *  substrate (persist.maybeRestampToLedger aligns live refs onto row seq+1,
 *  #4316), so non-view rows would desync every post-fold ref. metadata_json
 *  is persisted in both the legacy file and the unified DB (identical in
 *  both views ⇒ digest-equal), so the reply still lands durably in the DB —
 *  #6947 — without touching the view, the ledger, or any wire. */
export interface HandoffReplyStashRow {
    msgId: string;
    content: string;
    hash: string;
    identity: string;
    role: string;
    kind: string;
    media?: { hash: string; bytes: string }[];
    ts?: number;
}

/** Plan-ready representation of a core the store has never seen through a
 *  request — the turn-final handoff reply. Runs the EXACT serialization
 *  chain the planners use (serializeForStore → splitMediaContent →
 *  identityOfStoredContent), so the row's identity equals the one a client
 *  re-send of the same reply would derive — DB readers can dedup the stash
 *  against view rows by (msgId, identity) if they ever join. Exported so the
 *  host capture (handoff-response.ts) and this module cannot drift apart. */
export function planStoredMessageRow(m: CoreMessage): HandoffReplyStashRow {
    const split = serializeAndDescribeForStore(m);
    return {
        msgId: m.id,
        content: split.content,
        hash: split.hash,
        identity: split.identity,
        role: typeof split.role === "string" ? split.role : "assistant",
        kind: typeof split.contentType === "string" ? split.contentType : "message",
        ...(split.media.length > 0 ? { media: split.media } : {}),
        ...(typeof m.ts === "number" ? { ts: m.ts } : {}),
    };
}

/** Builds rows + pointer sequences. Pure: no database touched, so tests can
 *  assert the mapping itself. seq assignment: first-seen over the ordered
 *  union (pluginSnapshot first — frozen raw prefix — then fresh tail ids). */
export function planIngest(session: LegacySessionLike): IngestPlan {
    const byRawRef = session.state.messageRefs.byRaw;

    // Pass 1: ordered union of identities (msg_id + content hash).
    // #3133: no cross-save memo — the wire entry points replace the message
    // array with freshly parsed objects on every request, so an object-
    // identity WeakMap never hits on the production save path. The cost cut
    // lives in planIngestDelta + the sessions.last_ingested_seq watermark.
    const log: LogEntry[] = [];
    const seqByIdentity = new Map<string, number>();
    const intern = (m: CoreMessage): number => {
        const entry = serializeAndDescribeForStore(m);
        // #4390: the cross-save JOIN key is the POSITION-INDEPENDENT identity
        // (stored-bytes serialization minus id/wireIndex). content_hash stays
        // the byte-faithful CAS key; only the join moves to identity.
        const { identity } = entry;
        const key = `${m.id}\u0000${identity}`;
        const existing = seqByIdentity.get(key);
        if (existing !== undefined) return existing;
        const seq = log.length;
        seqByIdentity.set(key, seq);
        log.push({ seq, msgId: m.id, content: entry.content, hash: entry.hash, identity, role: entry.role, kind: entry.contentType ?? "message", ref: byRawRef[m.id] ?? null, ...(entry.media.length > 0 ? { media: entry.media } : {}), ...(typeof m.ts === "number" ? { ts: m.ts } : {}) });
        return seq;
    };
    // #3301: import payload first — its rows must sit below the snapshot/tail
    // seqs so the stored log reads oldest-evidence-first.
    if (session.decompositionLog && session.decompositionLog.length > 0) session.decompositionLog.forEach(intern);
    const pluginSnapshotSeqs = session.pluginSnapshot ? session.pluginSnapshot.map(intern) : null;
    const tailSeqs = session.lastMessages ? session.lastMessages.map(intern) : null;

    return finishPlan(session, byRawRef, log, pluginSnapshotSeqs, tailSeqs);
}

/** #3133 fast-path planner: build the ingest plan for a session whose
 *  stored tail is a VERIFIED trusted prefix — the sessions row's watermark
 *  names the absolute seq backing the LAST tail message at save time, and
 *  `trustedTailSeqs` is that save's persisted tailSeqs (same transaction
 *  wrote both, so they cannot disagree). Soundness of skipping rows 0..L-1:
 *  every one of them was part of the tail that set the watermark (rows
 *  written by that save), and the probe pins slot L-1 to row `watermark`
 *  with nothing above it — so this save only has to append tail[L..] at
 *  watermark+1, watermark+2, … Only messages PAST the trusted prefix pay
 *  stringify+hash; given the same log, finishPlan() emits every row family
 *  byte-identical to planIngest's. The store-state equivalence holds under
 *  a strict-append precondition (#4182): no message in tail[L..] may
 *  carry an ALREADY-STORED identity (msg_id + content_hash). The planner
 *  cannot see stored prefix identities — that is the point of skipping
 *  them — so a resent/replayed message (#3661-class: content-derived ids
 *  mean a resend IS the same identity) is appended as a fresh placeholder
 *  slot, and the RAW PLAN diverges from planIngest, which dedups it onto
 *  its existing seq via seqByIdentity. That divergence is by design,
 *  neutralized at the store layer: UnifiedStore.ingestSession's delta
 *  branch probes every new message's identity against the messages table
 *  inside its transaction (the strictly-append guard behind
 *  UNIQUE(session_id, msg_id, content_hash), SQLite + MySQL) and refuses
 *  the whole plan on any hit; the caller then runs the exact full path,
 *  whose dedup makes the COMMITTED store state equal to a pure full
 *  ingest's anyway. Cost of a violation: one refused delta attempt + one
 *  redundant full write — never wrong rows.
 *
 *  A second, intra-plan facet of the #4182 divergence stays open: two NEW
 *  byte-identical messages inside the same tail share ONE content-derived
 *  identity, so both pass the stored-identity probe above; the UNIQUE
 *  constraint then silently skips the second insert, leaving its tailSeqs
 *  slot pointing at nothing — the read view drops that entry for one save
 *  cycle. The next save self-heals: the boundary probe finds no row at the
 *  new watermark, refuses the delta, and the exact full path re-dedups.
 *  Bounded and unusual-input-only; closing it (an intra-plan seen-set in
 *  the store guard) changes fallback behavior and is a separate decision.
 *
 *  Returns null (→ full ingest) when: a pluginSnapshot is present (its
 *  entries may dedup against the trusted prefix and renumber the log),
 *  the tail is absent or not longer than the trusted prefix (shrunk /
 *  rewound / folded-in-place), or the boundary identity disagrees with the
 *  tail slot at L-1 (edited/deleted/re-minted history). Interior edits
 *  BELOW the boundary are the watermark design's accepted trade-off — they
 *  never mis-attribute, only leave stale rows, and the sampled verify
 *  digest is the backstop. Exception (#3919): the HEAD slot (index 0) is
 *  additionally probed via `head` (id-only, zero serialization cost — core
 *  ids are content-derived, so a rewrite changes the id) so prefix rewrites
 *  fail the delta immediately instead of riding it for ≤ VERIFY_EVERY_
 *  INGESTS saves; deeper same-id byte drift below the boundary stays the
 *  sampled backstop's job. */
export function planIngestDelta(
    session: LegacySessionLike,
    watermark: number,
    trustedTailSeqs: number[],
    boundary: { msgId: string; contentHash: string },
    hasRawTail: boolean,
    head?: { msgId: string } | null,
): IngestPlan | null {
    if (session.pluginSnapshot && session.pluginSnapshot.length > 0) return null;
    // #3301: an import payload would be skipped as "trusted prefix" here — force
    // the full path so its rows actually land.
    if (session.decompositionLog && session.decompositionLog.length > 0) return null;
    const tail = session.lastMessages;
    const trustedLen = trustedTailSeqs.length;
    if (
        !tail ||
        trustedLen === 0 ||
        !Number.isSafeInteger(watermark) ||
        watermark < 0 ||
        // An equal-length tail is a VALID empty delta, but ONLY on the raw
        // lineage: a caller passing the envelope's bounded folded RE-RENDER
        // (no rawTail — e.g. the stale-convergence record(disk) path) may
        // present the SAME identities in a DIFFERENT order (#2960 ⑤: the
        // table holds the raw tail; the envelope re-renders it folded), and
        // the boundary probe can match while the served view would stay on
        // the raw ordering instead of the envelope render the disk record
        // promised. Envelope renders must fall through to the full ingest,
        // which rebuilds tailSeqs in the envelope's order.
        (tail.length === trustedLen && !hasRawTail) ||
        tail.length < trustedLen ||
        trustedTailSeqs[trustedLen - 1] !== watermark
    ) {
        return null;
    }
    // Boundary probe, content side: ONE serialization+hash of the tail slot
    // at the trusted prefix's end. Identities are content-derived and
    // unique within one conversion pass, so a match proves this tail slot
    // IS the message the watermark was set from.
    const probe = serializeForStore(tail[trustedLen - 1]);
    ingestSerializations.count++;
    // #3762: the stored boundary hash covers the MEDIA-SPLIT serialization;
    // split the probe the same way so image messages verify identically.
    if (tail[trustedLen - 1].id !== boundary.msgId || splitMediaContent(probe).hash !== boundary.contentHash) return null;
    // #3919 head probe: the positional assumption covers the whole trusted
    // prefix, but historically only its LAST slot was vouched for — a
    // rewrite of an older message below the boundary rode the delta until
    // the sampled verify cleared the watermark ≤ VERIFY_EVERY_INGESTS saves
    // later (in full mode those stale bytes could even be served from the
    // index). Id-only compare: core ids are content-derived, so a rewrite
    // changes the id at zero serialization cost per save; mismatch fails
    // soft to the exact full path. Deeper same-id byte drift below the
    // boundary stays the sampled backstop's job (trade-off unchanged).
    if (head !== undefined && head !== null && trustedLen > 1 && tail[0].id !== head.msgId) return null;
    const byRawRef = session.state.messageRefs.byRaw;
    const log: LogEntry[] = [];
    const appended: number[] = [];
    for (let i = trustedLen; i < tail.length; i++) {
        const m = tail[i];
        const split = serializeAndDescribeForStore(m);
        // Placeholder seqs under the aligned assumption (no rows above the
        // watermark); ingestSession renumbers from max(seq)+1 inside the
        // transaction when a fold left rows above the trusted tip.
        const seq = watermark + 1 + log.length;
        appended.push(seq);
        log.push({
            seq,
            msgId: m.id,
            content: split.content,
            hash: split.hash,
            identity: split.identity,
            role: split.role,
            kind: split.contentType ?? "message",
            ref: byRawRef[m.id] ?? null,
            ...(split.media.length > 0 ? { media: split.media } : {}),
            ...(typeof m.ts === "number" ? { ts: m.ts } : {}),
        });
    }
    // planIngest's snapshot ternary replicated on the ORIGINAL value: an
    // array (even empty, as fork receipts carry) maps to [], null stays
    // null — loadLegacyView distinguishes the two, so they must not collapse.
    const pluginSnapshotSeqs = session.pluginSnapshot ? [] : null;
    // tailSeqs stay ABSOLUTE (the trusted prefix's seqs are the stored ones,
    // holes included — folding removes log positions from the middle); the
    // delta path skips remapPlanToAbsolute by construction.
    const tailSeqs = [...trustedTailSeqs, ...appended];
    return finishPlan(session, byRawRef, log, pluginSnapshotSeqs, tailSeqs);
}

/** #7474 window re-anchor planner: the pf-window lane persists only the
 *  tail window (~56 rows), so planIngestDelta's strict-append assumption
 *  (the tail EXTENDS the trusted prefix) is structurally false — equal /
 *  sliding / shrinking windows refuse at the gate, and the full ingest
 *  pays O(all session rows) per HIT turn to re-derive what one indexed
 *  point lookup per window row can answer (idx_messages_identity):
 *  existing rows keep their seq, new rows continue after max(seq). Every
 *  window row is identity-probed inside the transaction — no positional
 *  assumption rides below the window (the same trust model the full path
 *  gives window plans; the sampled digest stays the backstop). Any doubt
 *  (all rows new, a tombstone, changed bytes at a stable identity) refuses
 *  to the exact full path. */
export function planIngestReanchor(session: LegacySessionLike): IngestPlan | null {
    if (session.pluginSnapshot && session.pluginSnapshot.length > 0) return null;
    // #3301: import payloads need the full path (sweep + lowest-seq rows).
    if (session.decompositionLog && session.decompositionLog.length > 0) return null;
    const tail = session.lastMessages;
    if (!tail || tail.length === 0) return null;
    const byRawRef = session.state.messageRefs.byRaw;
    const log: LogEntry[] = [];
    for (let i = 0; i < tail.length; i++) {
        const m = tail[i];
        const raw = serializeForStore(m);
        ingestSerializations.count++;
        const parsed = JSON.parse(raw) as { role: string; contentType?: string };
        const split = splitMediaContent(raw);
        // Placeholder seqs in WINDOW ORDER (1..n); the transaction resolves
        // each to its absolute seq (existing row's seq or max(seq)+k) and
        // remaps tailSeqs + block bounds through the same map.
        log.push({
            seq: i + 1,
            msgId: m.id,
            content: split.content,
            hash: split.hash,
            identity: identityOfStoredContent(split.content),
            role: parsed.role,
            kind: parsed.contentType ?? "message",
            ref: byRawRef[m.id] ?? null,
            ...(split.media.length > 0 ? { media: split.media } : {}),
            ...(typeof m.ts === "number" ? { ts: m.ts } : {}),
        });
    }
    const pluginSnapshotSeqs = session.pluginSnapshot ? [] : null;
    const plan = finishPlan(session, byRawRef, log, pluginSnapshotSeqs, log.map((e) => e.seq));
    plan.reanchor = true;
    return plan;
}

/** Shared plan tail (everything except the messages log): given the same
 *  log + session, byte-identical output for both planners — the watermark
 *  fast path must not change what a full ingest would write. (#4182: the
 *  duplicate-identity case feeds this function DIFFERENT logs by design;
 *  see planIngestDelta's strict-append precondition.) */
const blockViewJsonMemo = new WeakMap<object, { firstKey: string; text: unknown; count: unknown; json: string; hash: string }>();

function serializeBlockView(view: BlockView): { json: string; hash: string } {
    const keys = Object.keys(view);
    const simpleTwoKey =
        keys.length === 2 &&
        ((keys[0] === "text" && keys[1] === "count") || (keys[0] === "count" && keys[1] === "text"));
    if (simpleTwoKey) {
        const firstKey = keys[0]!;
        const cached = blockViewJsonMemo.get(view);
        if (cached !== undefined && cached.firstKey === firstKey && cached.text === view.text && cached.count === view.count) {
            return { json: cached.json, hash: cached.hash };
        }
        const json = JSON.stringify(view);
        const hash = sha256Hex(json);
        blockViewJsonMemo.set(view, { firstKey, text: view.text, count: view.count, json, hash });
        return { json, hash };
    }
    const json = JSON.stringify(view);
    return { json, hash: sha256Hex(json) };
}

const refRowsCache = new WeakMap<Record<string, string>, RefRow[]>();
const refRowsBySessionCache = new Map<string, RefRow[]>();
const MAX_REF_ROWS_SESSIONS = 64;

function rememberRefRows(
    byRawRef: Record<string, string>,
    rows: RefRow[],
    sessionId?: string,
): void {
    refRowsCache.set(byRawRef, rows);
    if (!sessionId) return;
    if (refRowsBySessionCache.has(sessionId)) refRowsBySessionCache.delete(sessionId);
    refRowsBySessionCache.set(sessionId, rows);
    if (refRowsBySessionCache.size > MAX_REF_ROWS_SESSIONS) {
        const oldest = refRowsBySessionCache.keys().next().value;
        if (oldest !== undefined) refRowsBySessionCache.delete(oldest);
    }
}

export function buildRefRows(byRawRef: Record<string, string>, sessionId?: string): RefRow[] {
    const keys = Object.keys(byRawRef);
    const prev = refRowsCache.get(byRawRef) ?? (sessionId ? refRowsBySessionCache.get(sessionId) : undefined);
    if (prev !== undefined && keys.length >= prev.length) {
        let prefixOk = true;
        for (let i = 0; i < prev.length; i++) {
            const row = prev[i]!;
            const key = keys[i]!;
            if (key !== row.rawId || byRawRef[key] !== row.ref) {
                prefixOk = false;
                break;
            }
        }
        if (prefixOk) {
            if (keys.length === prev.length) {
                rememberRefRows(byRawRef, prev, sessionId);
                return prev.slice();
            }
            const next = prev.slice();
            for (let ord = prev.length; ord < keys.length; ord++) {
                const rawId = keys[ord]!;
                const ref = byRawRef[rawId]!;
                next.push({ ord, rawId, ref, refNum: refToIndex(ref) });
            }
            rememberRefRows(byRawRef, next, sessionId);
            return next.slice();
        }
    }
    const rows: RefRow[] = new Array<RefRow>(keys.length);
    for (let ord = 0; ord < keys.length; ord++) {
        const rawId = keys[ord]!;
        const ref = byRawRef[rawId]!;
        rows[ord] = { ord, rawId, ref, refNum: refToIndex(ref) };
    }
    rememberRefRows(byRawRef, rows, sessionId);
    return rows.slice();
}

const ROW_BACKED_KSTATE_SET: ReadonlySet<string> = new Set(ROW_BACKED_KSTATE_FIELDS);
const stateArrayJsonCache = new WeakMap<unknown[], { len: number; first: unknown; mid: unknown; last: unknown; json: string; hash: string }>();
const stateRecordJsonCache = new WeakMap<object, { len: number; firstKey: string; midKey: string; lastKey: string; firstVal: unknown; midVal: unknown; lastVal: unknown; json: string; hash: string }>();

function serializeCachedKstateField(field: string, v: unknown): { json: string; hash?: string } {
    if (field === "lastPassIds" && Array.isArray(v) && v.length >= 32) {
        const len = v.length;
        const midIdx = len >> 1;
        const first = v[0];
        const mid = v[midIdx];
        const last = v[len - 1];
        const cached = stateArrayJsonCache.get(v);
        if (cached !== undefined && cached.len === len && cached.first === first && cached.mid === mid && cached.last === last) {
            return { json: cached.json, hash: cached.hash };
        }
        const json = JSON.stringify(v);
        const hash = sha256Hex(json);
        stateArrayJsonCache.set(v, { len, first, mid, last, json, hash });
        return { json, hash };
    }
    if ((field === "tsStamps" || field === "tokenSnapshot") && v !== null && typeof v === "object" && !Array.isArray(v) && typeof (v as { toJSON?: unknown }).toJSON !== "function") {
        const rec = v as Record<string, unknown>;
        const keys = Object.keys(rec);
        const len = keys.length;
        if (len >= 32) {
            const midIdx = len >> 1;
            const firstKey = keys[0]!;
            const midKey = keys[midIdx]!;
            const lastKey = keys[len - 1]!;
            const firstVal = rec[firstKey];
            const midVal = rec[midKey];
            const lastVal = rec[lastKey];
            const cached = stateRecordJsonCache.get(v);
            if (
                cached !== undefined &&
                cached.len === len &&
                cached.firstKey === firstKey &&
                cached.midKey === midKey &&
                cached.lastKey === lastKey &&
                cached.firstVal === firstVal &&
                cached.midVal === midVal &&
                cached.lastVal === lastVal
            ) {
                return { json: cached.json, hash: cached.hash };
            }
            const json = JSON.stringify(v);
            const hash = sha256Hex(json);
            stateRecordJsonCache.set(v, { len, firstKey, midKey, lastKey, firstVal, midVal, lastVal, json, hash });
            return { json, hash };
        }
    }
    return { json: JSON.stringify(v) };
}

function splitKstateCached(
    fields: readonly string[],
    state: Record<string, unknown>,
): { column: Record<string, unknown>; rows: Record<string, string>; rowHashes: Record<string, string> } {
    const column: Record<string, unknown> = {};
    const rows: Record<string, string> = {};
    const rowHashes: Record<string, string> = {};
    for (const field of fields) {
        const v = state[field];
        if (v === undefined) continue;
        if (ROW_BACKED_KSTATE_SET.has(field)) {
            const ser = serializeCachedKstateField(field, v);
            rows[field] = ser.json;
            if (ser.hash !== undefined) rowHashes[field] = ser.hash;
        } else {
            column[field] = v;
        }
    }
    return { column, rows, rowHashes };
}

const FOLD_OBJECT_KEYS = new Set(["foldAnchors", "foldCoverageByBlock"]);
const FOLD_ARRAY_KEYS = new Set(["foldAnchorOrder", "foldEpisodeOrder"]);
const foldObjectJsonCache = new WeakMap<object, { json: string; hash: string }>();
const foldArrayJsonCache = new WeakMap<unknown[], { len: number; first: unknown; last: unknown; json: string; hash: string }>();
const foldPositionsJsonCache = new WeakMap<object, { idsRef: unknown; canonRef: unknown; idsLen: number; canonLen: number; lastId: unknown; json: string; hash: string }>();
const cacheLedgerJsonCache = new WeakMap<object, { fp: string; json: string }>();
const cacheLedgerLinesPrefixCache = new WeakMap<unknown[], { prefixLen: number; prefixJson: string; firstObj: unknown; lastPrefixObj: unknown }>();

function serializeCacheLedgerSlim(val: Record<string, unknown>): string {
    const keys = Object.keys(val);
    const parts: string[] = [];
    for (let i = 0; i < keys.length; i++) {
        const k = keys[i]!;
        if (k === "lines") {
            parts.push(`"lines":[]`);
            continue;
        }
        const v = val[k];
        if (v === undefined || typeof v === "function" || typeof v === "symbol") continue;
        const enc = JSON.stringify(v);
        if (enc !== undefined) parts.push(`${JSON.stringify(k)}:${enc}`);
    }
    return `{${parts.join(",")}}`;
}

function serializeCacheLedgerIncremental(val: Record<string, unknown>): string {
    const keys = Object.keys(val);
    const parts: string[] = [];
    for (let i = 0; i < keys.length; i++) {
        const k = keys[i]!;
        const v = val[k];
        if (v === undefined || typeof v === "function" || typeof v === "symbol") continue;
        if (k === "lines" && Array.isArray(v) && v.length >= 2) {
            const len = v.length;
            const targetPrefixLen = len - 1;
            const cached = cacheLedgerLinesPrefixCache.get(v);
            let prefixJson: string;
            if (
                cached !== undefined &&
                cached.prefixLen <= targetPrefixLen &&
                cached.prefixLen >= 1 &&
                v[0] === cached.firstObj &&
                v[cached.prefixLen - 1] === cached.lastPrefixObj
            ) {
                prefixJson = cached.prefixJson;
                if (cached.prefixLen < targetPrefixLen) {
                    const extra: string[] = [];
                    for (let j = cached.prefixLen; j < targetPrefixLen; j++) {
                        extra.push(JSON.stringify(v[j]));
                    }
                    prefixJson = `${prefixJson},${extra.join(",")}`;
                    cacheLedgerLinesPrefixCache.set(v, {
                        prefixLen: targetPrefixLen,
                        prefixJson,
                        firstObj: v[0],
                        lastPrefixObj: v[targetPrefixLen - 1],
                    });
                }
            } else {
                const encoded: string[] = new Array<string>(targetPrefixLen);
                for (let j = 0; j < targetPrefixLen; j++) encoded[j] = JSON.stringify(v[j]);
                prefixJson = encoded.join(",");
                cacheLedgerLinesPrefixCache.set(v, {
                    prefixLen: targetPrefixLen,
                    prefixJson,
                    firstObj: v[0],
                    lastPrefixObj: v[targetPrefixLen - 1],
                });
            }
            parts.push(`"lines":[${prefixJson},${JSON.stringify(v[len - 1])}]`);
            continue;
        }
        const enc = JSON.stringify(v);
        if (enc !== undefined) parts.push(`${JSON.stringify(k)}:${enc}`);
    }
    return `{${parts.join(",")}}`;
}

function serializeCachedMetadataValueWithHash(key: string, val: unknown): { json: string; hash?: string } | undefined {
    if (val === null || typeof val !== "object" || typeof (val as { toJSON?: unknown }).toJSON === "function") {
        const json = JSON.stringify(val);
        return json === undefined ? undefined : { json };
    }
    if (key === "cacheLedger") {
        const fp = cacheLedgerFingerprint(val);
        if (fp !== null) {
            const cached = cacheLedgerJsonCache.get(val);
            if (cached !== undefined && cached.fp === fp) return { json: cached.json };
            const json = serializeCacheLedgerIncremental(val as Record<string, unknown>);
            cacheLedgerJsonCache.set(val, { fp, json });
            return { json };
        }
        const json = JSON.stringify(val);
        return json === undefined ? undefined : { json };
    }
    if (FOLD_OBJECT_KEYS.has(key) && !Array.isArray(val)) {
        const cached = foldObjectJsonCache.get(val);
        if (cached !== undefined) return cached;
        const json = JSON.stringify(val);
        const entry = { json, hash: sha256Hex(json) };
        foldObjectJsonCache.set(val, entry);
        return entry;
    }
    if (FOLD_ARRAY_KEYS.has(key) && Array.isArray(val)) {
        const len = val.length;
        const first = len > 0 ? val[0] : undefined;
        const last = len > 0 ? val[len - 1] : undefined;
        const cached = foldArrayJsonCache.get(val);
        if (cached !== undefined && cached.len === len && cached.first === first && cached.last === last) {
            return { json: cached.json, hash: cached.hash };
        }
        const json = JSON.stringify(val);
        const hash = sha256Hex(json);
        foldArrayJsonCache.set(val, { len, first, last, json, hash });
        return { json, hash };
    }
    if (key === "foldPositions" && !Array.isArray(val)) {
        const pos = val as { ids?: unknown; canon?: unknown };
        if (Array.isArray(pos.ids) && Array.isArray(pos.canon)) {
            const idsLen = pos.ids.length;
            const canonLen = pos.canon.length;
            const lastId = idsLen > 0 ? pos.ids[idsLen - 1] : undefined;
            const cached = foldPositionsJsonCache.get(val);
            if (
                cached !== undefined &&
                cached.idsRef === pos.ids &&
                cached.canonRef === pos.canon &&
                cached.idsLen === idsLen &&
                cached.canonLen === canonLen &&
                cached.lastId === lastId
            ) {
                return { json: cached.json, hash: cached.hash };
            }
            const json = JSON.stringify(val);
            const hash = sha256Hex(json);
            foldPositionsJsonCache.set(val, { idsRef: pos.ids, canonRef: pos.canon, idsLen, canonLen, lastId, json, hash });
            return { json, hash };
        }
    }
    const json = JSON.stringify(val);
    return json === undefined ? undefined : { json };
}

function serializeCachedMetadataValue(key: string, val: unknown): string | undefined {
    return serializeCachedMetadataValueWithHash(key, val)?.json;
}

/** Byte-identical to JSON.stringify(metadata), while caching the serialized
 *  JSON of multi-MB metadata subtrees (cacheLedger, foldAnchors, foldPositions,
 *  foldAnchorOrder, foldEpisodeOrder, foldCoverageByBlock) across saves. */
export function serializeSessionMetadata(metadata: Record<string, unknown>): string {
    if (metadata === null || typeof metadata !== "object" || Array.isArray(metadata) || typeof (metadata as { toJSON?: unknown }).toJSON === "function") {
        return JSON.stringify(metadata);
    }
    const keys = Object.keys(metadata);
    const parts: string[] = [];
    for (let i = 0; i < keys.length; i++) {
        const key = keys[i]!;
        const val = metadata[key];
        if (val === undefined || typeof val === "function" || typeof val === "symbol") continue;
        const encoded = serializeCachedMetadataValue(key, val);
        if (encoded !== undefined) parts.push(`${JSON.stringify(key)}:${encoded}`);
    }
    return `{${parts.join(",")}}`;
}

/** Splits large session metadata fields (ROW_BACKED_METADATA_FIELDS) and
 *  cacheLedger.lines off sessions.metadata_json without materializing the full
 *  multi-MB metadata JSON string on steady-state SQLite saves. */
export function splitSessionMetadata(metadata: Record<string, unknown>): MetadataSplitPayload | undefined {
    if (metadata === null || typeof metadata !== "object" || Array.isArray(metadata) || typeof (metadata as { toJSON?: unknown }).toJSON === "function") {
        return undefined;
    }
    const keys = Object.keys(metadata);
    const slimParts: string[] = [];
    const fields: Record<string, string> = {};
    const fieldHashes: Record<string, string> = {};
    let cacheLedgerSplit = false;
    let cacheLedgerLines: readonly unknown[] | null = null;
    let cacheLedgerLinesLen = 0;
    let cacheLedgerLastLineJson: string | null = null;
    for (let i = 0; i < keys.length; i++) {
        const key = keys[i]!;
        const val = metadata[key];
        if (val === undefined || typeof val === "function" || typeof val === "symbol") continue;
        if (ROW_BACKED_METADATA_SET.has(key)) {
            const encoded = serializeCachedMetadataValueWithHash(key, val);
            if (encoded !== undefined) {
                fields[key] = encoded.json;
                if (encoded.hash !== undefined) fieldHashes[key] = encoded.hash;
            }
            continue;
        }
        if (
            key === "cacheLedger" &&
            val !== null &&
            typeof val === "object" &&
            !Array.isArray(val) &&
            typeof (val as { toJSON?: unknown }).toJSON !== "function" &&
            Array.isArray((val as Record<string, unknown>)["lines"])
        ) {
            const clObj = val as Record<string, unknown>;
            const liveLines = clObj["lines"] as readonly unknown[];
            // Shallow snapshot immune to post-plan push/truncate/splice mutations
            // (async MySQL backend or deferred plan consumers).
            const lines = liveLines.slice();
            cacheLedgerSplit = true;
            cacheLedgerLines = lines;
            cacheLedgerLinesLen = lines.length;
            cacheLedgerLastLineJson = lines.length > 0 ? (JSON.stringify(lines[lines.length - 1]) ?? "null") : null;
            // Serialize cacheLedger header fresh (lines: [] keeps it tiny; avoids
            // any cacheLedgerFingerprint blind spots on seamEvents/agg/recovery).
            const slimCl = serializeCacheLedgerSlim(clObj);
            slimParts.push(`"cacheLedger":${slimCl}`);
            continue;
        }
        const encoded = serializeCachedMetadataValue(key, val);
        if (encoded !== undefined) slimParts.push(`${JSON.stringify(key)}:${encoded}`);
    }
    return {
        slimMetadataJson: `{${slimParts.join(",")}}`,
        fields,
        fieldHashes,
        cacheLedgerSplit,
        cacheLedgerLines,
        cacheLedgerLinesLen,
        cacheLedgerLastLineJson,
    };
}

interface SurvivalTemplate {
    beforeFirst: string;
    between: string;
    afterSecond: string;
    survivedFirst: boolean;
    basePayloadJson: string;
}

interface CachedBlockSerialization {
    eff: readonly string[];
    dir: readonly string[];
    coveredIds: readonly string[];
    coveredHash: string;
    keys: readonly string[];
    snapshot: Record<string, unknown>;
    payloadJson: string;
    survivalTemplate?: SurvivalTemplate;
}

function buildSurvivalTemplate(
    rec: Record<string, unknown>,
    keys: readonly string[],
    expectedPayloadJson: string,
): SurvivalTemplate | undefined {
    const sc = rec.survivedCount;
    const gen = rec.generation;
    if (typeof sc !== "number" || !Number.isFinite(sc)) return undefined;
    if (gen !== "young" && gen !== "old") return undefined;
    const scIdx = keys.indexOf("survivedCount");
    const genIdx = keys.indexOf("generation");
    if (scIdx < 0 || genIdx < 0) return undefined;
    const firstKey = scIdx < genIdx ? "survivedCount" : "generation";
    const secondKey = scIdx < genIdx ? "generation" : "survivedCount";
    let beforeFirst = "{";
    let between = "";
    let afterSecond = "";
    let phase: 0 | 1 | 2 = 0;
    let firstProp = true;
    for (let i = 0; i < keys.length; i++) {
        const k = keys[i]!;
        const v = rec[k];
        if (v === undefined || typeof v === "function" || typeof v === "symbol") continue;
        const prefix = firstProp ? "" : ",";
        firstProp = false;
        if (k === firstKey) {
            beforeFirst += `${prefix}${JSON.stringify(k)}:`;
            phase = 1;
            continue;
        }
        if (k === secondKey) {
            between += `${prefix}${JSON.stringify(k)}:`;
            phase = 2;
            continue;
        }
        const piece = `${prefix}${JSON.stringify(k)}:${JSON.stringify(v)}`;
        if (phase === 0) beforeFirst += piece;
        else if (phase === 1) between += piece;
        else afterSecond += piece;
    }
    afterSecond += "}";
    const survivedFirst = firstKey === "survivedCount";
    const firstVal = survivedFirst ? JSON.stringify(sc) : JSON.stringify(gen);
    const secondVal = survivedFirst ? JSON.stringify(gen) : JSON.stringify(sc);
    if (`${beforeFirst}${firstVal}${between}${secondVal}${afterSecond}` !== expectedPayloadJson) {
        return undefined;
    }
    return { beforeFirst, between, afterSecond, survivedFirst, basePayloadJson: expectedPayloadJson };
}

function renderSurvivalTemplate(
    tpl: SurvivalTemplate,
    survivedCount: number,
    generation: "young" | "old",
): string {
    const scStr = JSON.stringify(survivedCount);
    const genStr = JSON.stringify(generation);
    return tpl.survivedFirst
        ? `${tpl.beforeFirst}${scStr}${tpl.between}${genStr}${tpl.afterSecond}`
        : `${tpl.beforeFirst}${genStr}${tpl.between}${scStr}${tpl.afterSecond}`;
}

const blockSerBySessionCache = new Map<string, Map<string, CachedBlockSerialization>>();
const MAX_BLOCK_SER_SESSIONS = 64;

function stringArraysEqual(a: readonly string[] | undefined, b: readonly string[] | undefined): boolean {
    if (a === b) return true;
    if (!a || !b || a.length !== b.length) return false;
    for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
    return true;
}

function blockSerializationMapFor(sessionId: string): Map<string, CachedBlockSerialization> {
    let map = blockSerBySessionCache.get(sessionId);
    if (map !== undefined) {
        blockSerBySessionCache.delete(sessionId);
        blockSerBySessionCache.set(sessionId, map);
        return map;
    }
    map = new Map<string, CachedBlockSerialization>();
    blockSerBySessionCache.set(sessionId, map);
    if (blockSerBySessionCache.size > MAX_BLOCK_SER_SESSIONS) {
        const oldest = blockSerBySessionCache.keys().next().value;
        if (oldest !== undefined) blockSerBySessionCache.delete(oldest);
    }
    return map;
}

interface CachedContentStoreSerialization {
    version: unknown;
    byRefRef: Record<string, unknown>;
    byHashRef: Record<string, string>;
    byRefKeys: string[];
    byRefVals: unknown[];
    byHashKeys: string[];
    byHashVals: string[];
    entries: CcrEntryRow[];
    json: string;
}

const contentStoreSerializationCache = new WeakMap<object, CachedContentStoreSerialization>();

function serializeContentStoreCached(
    cs: NonNullable<LegacySessionLike["contentStore"]>,
): { entries: CcrEntryRow[]; json: string } {
    const cached = contentStoreSerializationCache.get(cs);
    const byRefKeys = Object.keys(cs.byRef);
    const byHashKeys = Object.keys(cs.byHash);
    if (
        cached !== undefined &&
        cached.version === cs.version &&
        cached.byRefRef === cs.byRef &&
        cached.byHashRef === cs.byHash &&
        cached.byRefKeys.length === byRefKeys.length &&
        cached.byHashKeys.length === byHashKeys.length
    ) {
        let same = true;
        for (let i = 0; i < byRefKeys.length; i++) {
            const k = byRefKeys[i]!;
            if (k !== cached.byRefKeys[i] || cs.byRef[k] !== cached.byRefVals[i]) {
                same = false;
                break;
            }
        }
        if (same) {
            for (let i = 0; i < byHashKeys.length; i++) {
                const k = byHashKeys[i]!;
                if (k !== cached.byHashKeys[i] || cs.byHash[k] !== cached.byHashVals[i]) {
                    same = false;
                    break;
                }
            }
        }
        if (same) return { entries: cached.entries, json: cached.json };
    }
    const byRefVals = byRefKeys.map((k) => cs.byRef[k]);
    const byHashVals = byHashKeys.map((k) => cs.byHash[k]!);
    const entries: CcrEntryRow[] = byRefKeys.map((key, ord) => {
        const value = byRefVals[ord];
        const content = JSON.stringify(value);
        // #6785 step 6: the orig half — the kernel invariant
        // (content-store.ts storeOriginal) pins byHash[entry.hash]
        // as the original text behind each entry; the slim column
        // keeps no bytes, so the CAS row must carry them.
        const entry = value as { hash?: unknown } | null;
        const origKey = entry !== null && typeof entry === "object" && typeof entry.hash === "string" ? entry.hash : null;
        if (origKey === null) {
            return { ord, key, content, contentHash: sha256Hex(content), origContent: "", origHash: sha256Hex("") };
        }
        const stored = cs.byHash[origKey];
        const orig = stored === undefined ? null : stored;
        return { ord, key, content, contentHash: sha256Hex(content), origContent: orig, origHash: orig === null ? null : sha256Hex(orig) };
    });
    const json = JSON.stringify(slimCcrEnvelope(cs));
    contentStoreSerializationCache.set(cs, {
        version: cs.version,
        byRefRef: cs.byRef,
        byHashRef: cs.byHash,
        byRefKeys,
        byRefVals,
        byHashKeys,
        byHashVals,
        entries,
        json,
    });
    return { entries, json };
}

interface CachedOrphansSerialization {
    keys: string[];
    ones: unknown[];
    fulls: unknown[];
    json: string;
}

const orphansSerializationCache = new WeakMap<object, CachedOrphansSerialization>();

function serializeOrphansCached(
    blockContents: LegacySessionLike["blockContents"],
    blocks: ReadonlyArray<{ blockId: string }>,
): string | null {
    const knownBlockIds = new Set(blocks.map((b) => b.blockId));
    const keys: string[] = [];
    const ones: unknown[] = [];
    const fulls: unknown[] = [];
    for (const [blockId, view] of blockContents) {
        if (!knownBlockIds.has(blockId)) {
            keys.push(blockId);
            ones.push(view.one);
            fulls.push(view.full);
        }
    }
    if (keys.length === 0) return null;
    const cached = orphansSerializationCache.get(blockContents);
    if (cached !== undefined && cached.keys.length === keys.length) {
        let same = true;
        for (let i = 0; i < keys.length; i++) {
            if (keys[i] !== cached.keys[i] || ones[i] !== cached.ones[i] || fulls[i] !== cached.fulls[i]) {
                same = false;
                break;
            }
        }
        if (same) return cached.json;
    }
    const orphanEntries: Record<string, { one: unknown; full: unknown }> = {};
    for (let i = 0; i < keys.length; i++) {
        orphanEntries[keys[i]!] = { one: ones[i], full: fulls[i] };
    }
    const json = JSON.stringify(orphanEntries);
    orphansSerializationCache.set(blockContents, { keys, ones, fulls, json });
    return json;
}

function serializeBlockMetadata(
    b: CompressionBlock,
    sessionCache: Map<string, CachedBlockSerialization>,
): {
    coveredHash: string;
    payloadJson: string;
    coveredIds: readonly string[];
    survivalMeta?: { basePayloadJson: string; survivedCount: number; generation: "young" | "old" };
} {
    const prev = sessionCache.get(b.blockId);
    const sameCoverage =
        prev !== undefined &&
        stringArraysEqual(prev.eff, b.effectiveMessageIds) &&
        stringArraysEqual(prev.dir, b.directMessageIds);
    const coveredHash = sameCoverage
        ? prev!.coveredHash
        : sha256Hex(JSON.stringify({ effectiveMessageIds: b.effectiveMessageIds, directMessageIds: b.directMessageIds }));
    const coveredIds = sameCoverage
        ? prev!.coveredIds
        : (b.directMessageIds && b.directMessageIds.length > 0
            ? [...b.effectiveMessageIds, ...b.directMessageIds]
            : [...b.effectiveMessageIds]);

    const rec = b as unknown as Record<string, unknown>;
    const keys = Object.keys(rec);
    if (sameCoverage && prev !== undefined && keys.length === prev.keys.length) {
        let samePayload = true;
        let sameNonSurvival = true;
        for (let i = 0; i < keys.length; i++) {
            const k = keys[i]!;
            if (k !== prev.keys[i]) { samePayload = false; sameNonSurvival = false; break; }
            if (k === "effectiveMessageIds" || k === "directMessageIds") continue;
            const curVal = rec[k];
            const prevVal = prev.snapshot[k];
            if (curVal === prevVal && (curVal === null || typeof curVal !== "object")) continue;
            if (k === "directBlockIds" && Array.isArray(curVal) && Array.isArray(prevVal) && stringArraysEqual(curVal as string[], prevVal as string[])) {
                continue;
            }
            samePayload = false;
            if (k !== "survivedCount" && k !== "generation") {
                sameNonSurvival = false;
                break;
            }
        }
        if (samePayload) {
            const gen = rec.generation;
            const survivalMeta: { basePayloadJson: string; survivedCount: number; generation: "young" | "old" } | undefined =
                prev.survivalTemplate !== undefined
                && typeof rec.survivedCount === "number" && Number.isFinite(rec.survivedCount)
                && (gen === "young" || gen === "old")
                    ? { basePayloadJson: prev.survivalTemplate.basePayloadJson, survivedCount: rec.survivedCount, generation: gen }
                    : undefined;
            return { coveredHash, payloadJson: prev.payloadJson, coveredIds, survivalMeta };
        }
        if (sameNonSurvival && prev.survivalTemplate !== undefined
            && typeof rec.survivedCount === "number" && Number.isFinite(rec.survivedCount)
            && (rec.generation === "young" || rec.generation === "old")) {
            const gen: "young" | "old" = rec.generation;
            const payloadJson = renderSurvivalTemplate(prev.survivalTemplate, rec.survivedCount, gen);
            prev.snapshot.survivedCount = rec.survivedCount;
            prev.snapshot.generation = gen;
            prev.payloadJson = payloadJson;
            return {
                coveredHash,
                payloadJson,
                coveredIds,
                survivalMeta: {
                    basePayloadJson: prev.survivalTemplate.basePayloadJson,
                    survivedCount: rec.survivedCount,
                    generation: gen,
                },
            };
        }
    }

    const payloadJson = JSON.stringify(b);
    const snapshot: Record<string, unknown> = {};
    for (let i = 0; i < keys.length; i++) {
        const k = keys[i]!;
        const v = rec[k];
        snapshot[k] = k === "directBlockIds" && Array.isArray(v) ? [...v] : v;
    }
    const survivalTemplate = buildSurvivalTemplate(rec, keys, payloadJson);
    sessionCache.set(b.blockId, {
        eff: [...b.effectiveMessageIds],
        dir: [...b.directMessageIds],
        coveredIds,
        coveredHash,
        keys,
        snapshot,
        payloadJson,
        survivalTemplate,
    });
    const survivalMeta = survivalTemplate !== undefined
        ? {
            basePayloadJson: survivalTemplate.basePayloadJson,
            survivedCount: rec.survivedCount as number,
            generation: rec.generation as "young" | "old",
        }
        : undefined;
    return { coveredHash, payloadJson, coveredIds, survivalMeta };
}

function finishPlan(
    session: LegacySessionLike,
    byRawRef: Record<string, string>,
    log: LogEntry[],
    pluginSnapshotSeqs: number[] | null,
    tailSeqs: number[] | null,
): IngestPlan {
    // Ref ledger: verbatim, ordered by the persisted map's key order.
    // Ghost ids (dead refs) have rows here and nowhere else — by design.
    const refs: RefRow[] = buildRefRows(byRawRef, session.id);

    const messages: MessageRow[] = log.map((e) => ({
        seq: e.seq,
        msgId: e.msgId,
        ref: e.ref,
        refNum: e.ref === null ? null : refToIndex(e.ref),
        role: e.role,
        kind: e.kind,
        content: e.content,
        contentHash: e.hash,
        identity: e.identity,
        ...(e.media && e.media.length > 0 ? { media: e.media } : {}),
        ...(typeof e.ts === "number" ? { ts: e.ts } : {}),
    }));

    // #4316 layer 3: the ledger positions of a block's covered messages —
    // min/max seq over the rows its coverage resolves to. Ghost ids (no row
    // in this plan's log) are skipped; a block whose coverage resolves to no
    // row keeps the -1/-1 "unknown bounds" shape (pre-layer-3
    // rows stored 0/0 placeholders; both are simply "no interval evidence"). These bounds are the durable interval form of coverage:
    // independent of message ids, so byte churn can never invalidate them.
    const seqById = new Map<string, number>();
    for (const e of log) if (!seqById.has(e.msgId)) seqById.set(e.msgId, e.seq);

    const blockContents = completeBlockContents(session.blockContents, session.state.blocks);
    const blockSerCache = blockSerializationMapFor(session.id);
    const blocks: BlockRow[] = session.state.blocks.map((b, ord) => {
        const views = blockContents.get(b.blockId);
        const full = views?.full ?? { text: b.summary, count: 0 };
        const one = views?.one ?? null;
        const fullSer = serializeBlockView(full);
        const oneSer = one === null ? null : serializeBlockView(one);
        const { coveredHash, payloadJson, coveredIds, survivalMeta } = serializeBlockMetadata(b, blockSerCache);
        let startSeq = -1;
        let endSeq = -1;
        if (seqById.size > 0) {
            for (const id of b.effectiveMessageIds) {
                const s = seqById.get(id);
                if (s === undefined) continue;
                if (startSeq === -1 || s < startSeq) startSeq = s;
                if (s > endSeq) endSeq = s;
            }
        }
        // #7439 follow-up (C6): the kernel's OWN attested coverage bounds,
        // carried on their native 1-based display space (CoreMessage.ledgerSeq
        // / refs #4316 L3). The transcript resolution above lives in 0-based
        // table space and is what eg-off keeps; egress-on sessions bind from
        // these (see the per-block rule in ingestSession) — without it the
        // flow-folded ids are already D'd from the view at save time and the
        // bound would resolve to the honest no-claim sentinel.
        const proven = typeof b.startSeq === "number" && typeof b.endSeq === "number" && b.startSeq >= 1 && b.endSeq >= b.startSeq
            ? { provenStartSeq: b.startSeq, provenEndSeq: b.endSeq }
            : {};
        return {
            blockId: b.blockId,
            ord,
            startSeq,
            endSeq,
            ...proven,
            startRef: b.startRef !== undefined ? refToIndex(b.startRef) : null,
            endRef: b.endRef !== undefined ? refToIndex(b.endRef) : null,
            tier: b.tier,
            summary: fullSer.json,
            one: oneSer === null ? null : oneSer.json,
            // #5744: carry the digests so ingestSession can compare against the
            // stored row BEFORE any CAS op (putContent with a precomputed hash
            // recomputes nothing — same bytes, same utf8, same sha256).
            summaryHash: fullSer.hash,
            oneHash: oneSer === null ? null : oneSer.hash,
            supersedesBlockId: null,
            active: b.active,
            createdAt: b.createdAt,
            coveredHash,
            payloadJson,
            coveredIds,
            ...(survivalMeta ? { survivalMeta } : {}),
        };
    });

    // #4216/#4242: the orphan journal — blockContents entries whose block is
    // gone from state.blocks (#2695 reap keeps the contents for decompress).
    // Rides every plan; the store merges it into sessions.orphans_json in the
    // same transaction as the rest of the session. This is what makes the
    // reap shape REPRESENTABLE, so record() no longer skips the ingest (the
    // freeze in #4216: sessions stuck at hours-old rows).
    const orphansJson = serializeOrphansCached(session.blockContents, session.state.blocks);

    const deadRefs = (session.state.deadRefs ?? []).map((ref, ord) => ({
        ord,
        ref,
        refNum: refToIndex(ref) ?? Number.MAX_SAFE_INTEGER,
        recordedAt: session.lastSeen,
    }));

    const ccrSerialized = session.contentStore ? serializeContentStoreCached(session.contentStore) : null;
    const ccrEntries: CcrEntryRow[] = ccrSerialized ? ccrSerialized.entries : [];

    // #7577 D4: egress-on sessions do not persist tsStamps/tokenSnapshot/
    // lastPassIds in the kstate column: tsStamps is derived on load from the
    // egress view (the I rows carry the kernel raw msgid + first-observed
    // wall-clock ts), tokenSnapshot is recomputed by the kernel's render
    // pass, and lastPassIds self-heals after the first compress pass.
    // Excluding them keeps the column bounded (<2KB residual sidecar).
    const egressOn = session.metadata["egressAuthority"] === true;
    const KSTATE_TRIM_FIELDS = new Set(["tsStamps", "tokenSnapshot", "lastPassIds"]);
    // #7658 PR-B: the write-side half of the kstate retirement. When an
    // egress-on session DOES get a unified write (the arm point, or the first
    // legacy ingest after the plane rolls back with a stale in-memory state),
    // the column carries ONLY the bounded residual — the same field set the
    // block-ledger sidecar carries. Everything else (blocks, messageRefs,
    // tsStamps, tokenSnapshot, lastPassIds) is rebuildable from the op log at
    // load (rebuildEgressKstateOverlay); storing it would only grow the
    // column and create a second, stale authority.
    // NOTE: an armed egress-on session's unified legs are frozen anyway
    // (egressProjectionFrozen) — this gate covers the arm-point and
    // rollback-window writes.
    // KDD #25 (owner ruling 2026-11-26): folded into egressPlane — ONE
    // switch; the former egressKstateRetireWrites gate was removed.
    const retireWrites = egressOn;
    const KSTATE_RESIDUAL_SET = new Set<string>(KSTATE_RESIDUAL_FIELDS);
    const kstateRaw: Record<string, unknown> = {};
    for (const field of MERGE_STATE_FIELDS) {
        if (TABLE_OWNED_FIELDS.has(field)) continue;
        if (egressOn && KSTATE_TRIM_FIELDS.has(field)) continue;
        if (retireWrites && !KSTATE_RESIDUAL_SET.has(field)) continue;
        const v = (session.state as Record<string, unknown>)[field];
        if (v !== undefined) kstateRaw[field] = v;
    }
    // #6785 step 8: the kstate slim split — bounded fields stay in the
    // column (order preserved), unbounded record/array fields ride one row
    // each in state_fields (with WeakMap serialization+hash caching for
    // multi-MB steady-state fields like tsStamps/lastPassIds).
    const { column: kstateColumn, rows: stateFields, rowHashes: stateFieldHashes } = splitKstateCached(MERGE_STATE_FIELDS, kstateRaw);

    const metadataSplit = splitSessionMetadata(session.metadata);
    const sessionRow: SessionRow = {
        sessionId: session.id,
        // #4390: fork lineage into the unified row — the envelope's
        // metadata.derivedFromSessionId (written by handle.ts at fork time)
        // used to be the ONLY carrier; envelope loss orphaned the family.
        parentSessionId: typeof session.metadata.derivedFromSessionId === "string" && session.metadata.derivedFromSessionId.length > 0
            ? session.metadata.derivedFromSessionId
            : null,
        forkPointSeq: null,
        protocol: typeof session.meta.protocol === "string" ? session.meta.protocol : null,
        label: typeof session.meta.label === "string" ? session.meta.label : null,
        title: typeof session.meta.title === "string" ? session.meta.title : null,
        hostTitle: typeof session.meta.hostTitle === "string" ? session.meta.hostTitle : null,
        // #2960: identity columns — the agent namespace that owns the
        // conversation and the upstream origin the JSON shard was written
        // under. Descriptive here; R2.1 promotes them into the row key.
        namespace: typeof session.metadata.pluginAgent === "string" && session.metadata.pluginAgent
            ? session.metadata.pluginAgent
            : "proxy",
        origin: typeof session.meta.upstreamOrigin === "string" ? session.meta.upstreamOrigin : null,
        status: "active",
        createdAt: session.createdAt,
        updatedAt: session.lastSeen,
        orphansJson,
        nextBlockId: session.state.nextBlockId,
        nextRunId: session.state.nextRunId,
        metaJson: JSON.stringify(session.meta),
        statsJson: JSON.stringify(session.stats),
        metadataJson: metadataSplit ? "" : serializeSessionMetadata(session.metadata),
        kstateJson: JSON.stringify(kstateColumn),
        tailJson: JSON.stringify({ pluginSnapshotSeqs, tailSeqs, tailFolded: session.lastMessagesFolded === true }),
        // #6785 step 6: slim envelope — the column keeps key→hash only; the
        // original bytes live in the CAS behind ccr_entries and are re-fetched
        // on read (byte-identical by construction).
        ccrJson: ccrSerialized ? ccrSerialized.json : null,
    };

    const plan: IngestPlan = {
        session: sessionRow,
        messages,
        blocks,
        deadRefs,
        refs,
        ccrEntries,
        stateFields,
        stateFieldHashes,
        ...(metadataSplit ? { metadataSplit } : {}),
        pluginSnapshotSeqs,
        tailSeqs,
    };
    if (metadataSplit) {
        let materialized: string | null = null;
        Object.defineProperty(sessionRow, "metadataJson", {
            enumerable: true,
            configurable: true,
            get(): string {
                if (materialized !== null) return materialized;
                const lineJsons: string[] = [];
                if (metadataSplit.cacheLedgerSplit && metadataSplit.cacheLedgerLines) {
                    const effectiveLen = Math.min(metadataSplit.cacheLedgerLinesLen, metadataSplit.cacheLedgerLines.length);
                    if (effectiveLen > 0) {
                        const lastIdx = effectiveLen - 1;
                        for (let i = 0; i < lastIdx; i++) {
                            lineJsons.push(JSON.stringify(metadataSplit.cacheLedgerLines[i]) ?? "null");
                        }
                        lineJsons.push(
                            effectiveLen === metadataSplit.cacheLedgerLinesLen && metadataSplit.cacheLedgerLastLineJson !== null
                                ? metadataSplit.cacheLedgerLastLineJson
                                : (JSON.stringify(metadataSplit.cacheLedgerLines[lastIdx]) ?? "null"),
                        );
                    }
                }
                materialized = hydrateMetadataJson(metadataSplit.slimMetadataJson, metadataSplit.fields, lineJsons);
                return materialized;
            },
            set(value: string): void {
                materialized = value;
                // Explicit caller override (e.g. tests mutating plan.session.metadataJson):
                // mark the split payload invalidated (survives shallow `{ ...plan }` copies)
                // and detach it from plan so the store writes the overridden string verbatim.
                metadataSplit.invalidated = true;
                plan.metadataSplit = undefined;
            },
        });
    }

    return plan;
}

/** Rebuilds the legacy load view from unified rows alone. */
/** Digest/enrichment symmetry (#2960 R2.2): sessions MAY carry state.blocks
 *  entries with no blockContents map slot (hand-built records, web seeds —
 *  real compression always populates both). planIngest synthesizes a view for
 *  such blocks ({text: block.summary, count: 0}, one: null) so the index can
 *  replay every block row; the replay side (loadLegacyView) then shows MORE
 *  than the sparse original and the shadow digest would false-alarm. The
 *  expect leg must apply the same completion — single source, both legs. */
export function completeBlockContents(
    views: Map<string, { one: BlockView | null; full: BlockView }>,
    blocks: ReadonlyArray<{ blockId: string; summary?: string | undefined }>,
): Map<string, { one: BlockView | null; full: BlockView }> {
    if (blocks.length === 0 || (views.size >= blocks.length && blocks.every((b) => views.has(b.blockId)))) return views;
    const out = new Map(views);
    for (const b of blocks) {
        if (!out.has(b.blockId)) out.set(b.blockId, { one: null, full: (b.summary === undefined ? { count: 0 } : { text: b.summary, count: 0 }) as BlockView });
    }
    return out;
}

interface LegacyViewRows {
    session: {
        sessionId: string;
        createdAt: number;
        updatedAt: number;
        nextBlockId: number;
        nextRunId: number;
        metaJson: string;
        statsJson: string;
        metadataJson: string;
        kstateJson: string;
        tailJson: string;
        ccrJson: string | null;
        orphansJson?: string | null;
    };
    messages: { seq: number; msgId: string; ref: string | null; content: string }[];
    blocks: { blockId: string; summary: string; one: string | null; payloadJson: string }[];
    deadRefs: { ord: number; ref: string }[];
    refs: { ord: number; rawId: string; ref: string }[];
}

interface LegacyView {
    id: string;
    createdAt: number;
    lastSeen: number;
    meta: Record<string, unknown>;
    stats: Record<string, unknown>;
    metadata: Record<string, unknown>;
    state: Record<string, unknown>;
    blockContents: Map<string, { one: BlockView | null; full: BlockView }>;
    lastMessages?: CoreMessage[];
    lastMessagesFolded?: boolean;
    pluginSnapshot?: CoreMessage[];
    contentStore?: LegacySessionLike["contentStore"];
    /** #4390: tail/pluginSnapshot pointers whose backing row is missing. */
    tailGaps?: number;
}

type BlockContents = LegacyView["blockContents"];

/** Shared by full-view and resident-field reads; each page is released after parsing. */
export function appendBlockContents(contents: BlockContents, rows: Pick<LegacyViewRows["blocks"][number], "blockId" | "summary" | "one">[]): void {
    for (const b of rows) {
        contents.set(b.blockId, {
            one: b.one === null ? null : (JSON.parse(b.one) as BlockView),
            full: JSON.parse(b.summary) as BlockView,
        });
    }
}

export function mergeOrphanBlockContents(contents: BlockContents, orphansJson: string | null | undefined): void {
    // Reaped originals survive without resurrecting their state.blocks rows.
    if (orphansJson !== null && orphansJson !== undefined && orphansJson !== "") {
        try {
            const orphans = JSON.parse(orphansJson) as Record<string, { one: BlockView | null; full: BlockView }>;
            for (const [blockId, view] of Object.entries(orphans)) {
                if (!contents.has(blockId)) contents.set(blockId, view);
            }
        } catch {
            // corrupt journal → skip; the JSON envelope still carries the text
        }
    }
}

/** Incremental cold-load assembly keeps raw CAS strings to one page at a time. */
export class LegacyViewBuilder {
    readonly messageSeqs: number[];
    private readonly tail: {
        pluginSnapshotSeqs: number[] | null;
        tailSeqs: number[] | null;
        tailFolded: boolean;
    };
    private readonly state: Record<string, unknown> = {};
    private readonly blocks: unknown[] = [];
    private readonly blockContents: BlockContents = new Map();
    private readonly messagesBySeq = new Map<number, CoreMessage>();
    private ccrRows: readonly CcrLedgerRow[] = [];
    private orphanViews?: Record<string, { one: unknown; full: unknown }>;
    private stateFieldsRows: Record<string, string> | null = null;
    /** The kstate column as stored — needed by applyStateFieldsRows to
     *  tell an older build's default from a value written after the rows
     *  (#7574 rollback). */
    private columnKstate: Record<string, unknown> = {};

    constructor(
        private readonly session: LegacyViewRows["session"],
        refs: LegacyViewRows["refs"],
        deadRefs: LegacyViewRows["deadRefs"],
    ) {
        const kstate = JSON.parse(session.kstateJson) as Record<string, unknown>;
        this.columnKstate = kstate;
        this.tail = JSON.parse(session.tailJson);
        this.messageSeqs = [...new Set([...(this.tail.tailSeqs ?? []), ...(this.tail.pluginSnapshotSeqs ?? [])])];

        // messageRefs rebuilt from the ref ledger verbatim: ord preserves the
        // persisted map's key order (digest-sensitive), and ghost ids survive
        // even though no message row backs them (#2362 Kernel Contract).
        const byRaw: Record<string, string> = {};
        const byRef: Record<string, string> = {};
        for (const r of refs) {
            byRaw[r.rawId] = r.ref;
            // "BLOCKED" is a byRaw-only token: the in-memory map keeps the
            // inverse projection strictly mNNNNN→rawId. Admitting it into byRef
            // mints a key the persisted state never had (#2671 soak: sub-agent
            // sessions with protected messages drifted on every save).
            if (r.ref !== "BLOCKED" && byRef[r.ref] === undefined) byRef[r.ref] = r.rawId;
        }

        const state = this.state;
        for (const field of MERGE_STATE_FIELDS) {
            switch (field) {
                case "blocks":
                    state.blocks = this.blocks;
                    break;
                case "messageRefs":
                    state.messageRefs = { byRaw, byRef };
                    break;
                case "deadRefs":
                    state.deadRefs = deadRefs.length > 0 ? deadRefs.map((d) => d.ref) : undefined;
                    break;
                case "nextBlockId":
                    state.nextBlockId = session.nextBlockId;
                    break;
                case "nextRunId":
                    state.nextRunId = session.nextRunId;
                    break;
                default:
                    // #6785 step 8: row-backed fields ride state_fields and
                    // are overlaid at finish() (addStateFields); the legacy
                    // column (pre-upgrade rows) still carries them, so the
                    // column value is the base either way.
                    if (kstate[field] !== undefined) state[field] = kstate[field];
                    break;
            }
        }
    }

    /** #6785 step 8: the unbounded CompressionState field rows (state_fields
     *  table). Call AFTER constructing, BEFORE finish(); rows overlay the
     *  column values (legacy sessions have no rows → column serves). */
    addStateFields(fields: Record<string, string>): void {
        this.stateFieldsRows = fields;
    }

    /** #6785 step 8: apply the row-backed state fields OVER the column
     *  values (rows win; corrupt row → column value, if any, stays).
     *  #7574 (rollback): a build that predates the rows does not know the
     *  nine fields moved out of the column — it loads a session WITHOUT
     *  them and writes the column back. When this build returns, a column
     *  that carries one of the fields means "written by the older build
     *  after the rows": a NON-EMPTY column value is newer than the row
     *  (something was added while the older build ran) and stays; an EMPTY
     *  one (the older build's default) gives way to the row, which still
     *  holds the value from before. Every row used to win unconditionally,
     *  so a rule or a token-snapshot entry added while the older build ran
     *  silently vanished on the next load. */
    private applyStateFieldsRows(): void {
        if (this.stateFieldsRows === null) return;
        for (const [field, valueJson] of Object.entries(this.stateFieldsRows)) {
            let value: unknown;
            try {
                value = JSON.parse(valueJson);
            } catch { continue; /* corrupt row → column value (if any) stays */ }
            const column = this.columnKstate[field];
            if (column !== undefined && !isEmptyStateValue(column)) continue;
            this.state[field] = value;
        }
    }

    addBlocks(rows: LegacyViewRows["blocks"]): void {
        for (const b of rows) this.blocks.push(JSON.parse(b.payloadJson));
        appendBlockContents(this.blockContents, rows);
    }

    addMessages(rows: LegacyViewRows["messages"]): void {
        for (const m of rows) this.messagesBySeq.set(m.seq, JSON.parse(m.content) as CoreMessage);
    }

    /** #6785 step 6: the ccr_entries ledger (CAS content) that backs a slim
     *  ccr_json envelope — finish() hydrates the store from these rows. */
    addCcrEntries(rows: readonly CcrLedgerRow[]): void {
        this.ccrRows = rows;
    }

    /** #6785 step 7: the merged orphan journal (orphan_blocks table ∪
     *  legacy column, pre-merged by the caller). finish() merges these into
     *  blockContents INSTEAD of sessions.orphans_json once provided.
     *  undefined = not provided (callers without table access fall back to
     *  the column). */
    addOrphanViews(views: Record<string, { one: unknown; full: unknown }>): void {
        this.orphanViews = views;
    }

    finish(): LegacyView {
        const s = this.session;
        const tail = this.tail;
        this.applyStateFieldsRows();
        // #6785 step 7: the table-backed journal (addOrphanViews) wins over
        // the legacy orphans_json column; no views fed ⇒ column fallback.
        if (this.orphanViews !== undefined) {
            if (Object.keys(this.orphanViews).length > 0) mergeOrphanBlockContents(this.blockContents, JSON.stringify(this.orphanViews));
        } else {
            mergeOrphanBlockContents(this.blockContents, s.orphansJson);
        }
        // #4390: a tail pointer whose row is gone used to be silently filtered
        // out — the view shrank with no trace. Count the gaps so callers can
        // warn (persist logs them); the surviving members still load.
        let tailGaps = 0;
        const resolveSeqs = (seqs: number[]): CoreMessage[] => {
            const out: CoreMessage[] = [];
            for (const seq of seqs) {
                const m = this.messagesBySeq.get(seq);
                if (m === undefined) tailGaps++;
                else out.push(m);
            }
            return out;
        };
        const lastMessages = tail.tailSeqs ? resolveSeqs(tail.tailSeqs) : undefined;
        const pluginSnapshot = tail.pluginSnapshotSeqs ? resolveSeqs(tail.pluginSnapshotSeqs) : undefined;

        const out: LegacyView = {
            id: s.sessionId,
            createdAt: s.createdAt,
            lastSeen: s.updatedAt,
            tailGaps,
            meta: JSON.parse(s.metaJson),
            stats: JSON.parse(s.statsJson),
            metadata: JSON.parse(s.metadataJson),
            state: this.state,
            blockContents: this.blockContents,
            lastMessages,
            lastMessagesFolded: tail.tailFolded,
        };
        if (pluginSnapshot) out.pluginSnapshot = pluginSnapshot;
        out.contentStore = resolveCcrContentStore(s.ccrJson, this.ccrRows, s.sessionId);
        return out;
    }
}

/**
 * #6785 step 6: the ONE definition of "what does a sessions.ccr_json column
 * mean" — shared by the builder (finish), the verifier header and
 * loadLegacyView, so the slim/full/legacy degradation rule cannot drift
 * between legs. Slim envelope → hydrate from the CAS-backed ledger; a slim
 * row whose ledger is empty or still carries legacy NULL-orig rows is an
 * inconsistency: no store (the file lane still has it), never a partial one.
 * Full (pre-step-6) envelopes parse verbatim. Corrupt JSON → undefined.
 *
 * #7574: no longer a SILENT degradation. The one way this shape arises in
 * practice is a rollback: an older build (everything before the unified
 * storage) parses the slim column as if it were the old full envelope, so
 * its save rewrites the ledger rows to the bare `{ hash }` stubs it saw and
 * drops the link to the original text. Those texts cannot be linked back —
 * the session loads without its content store and the log says why (the
 * nine row-backed state fields DO come back, see applyStateFieldsRows).
 */
export function resolveCcrContentStore(
    ccrJson: string | null,
    ccrRows: readonly CcrLedgerRow[],
    sessionId = "?",
): LegacyView["contentStore"] {
    if (ccrJson === null) return undefined;
    try {
        const head = JSON.parse(ccrJson) as { ccrSlim?: number };
        if (head.ccrSlim === 1) {
            const store = hydrateSlimCcrStore(JSON.parse(ccrJson) as Parameters<typeof hydrateSlimCcrStore>[0], ccrRows);
            if (store === null && ccrRows.length > 0) {
                const linkDropped = ccrRows.some((r) => r.origContent === null);
                loggerLog("warn", `[storage] session=${sessionId}: the content store could not be rebuilt from its ${ccrRows.length} ledger row(s) (${linkDropped
                    ? "the rows carry no original text — this is what an older build leaves behind after it saved this session; those tool-output and file-read texts cannot be restored"
                    : "a body the content table no longer has, or a key the ledger no longer lists"}) — the session is loaded without it`);
            }
            return store ?? undefined;
        }
        return JSON.parse(ccrJson) as LegacyView["contentStore"];
    } catch {
        return undefined;
    }
}

/** Compatibility wrapper for callers that already hold all rows. */
export function loadLegacyView(rows: LegacyViewRows, ccrRows?: readonly CcrLedgerRow[], stateFieldsRows?: Record<string, string> | null, orphanViews?: Record<string, { one: unknown; full: unknown }>): LegacyView {
    const builder = new LegacyViewBuilder(rows.session, rows.refs, rows.deadRefs);
    builder.addBlocks(rows.blocks);
    builder.addMessages(rows.messages);
    if (ccrRows) builder.addCcrEntries(ccrRows);
    if (stateFieldsRows) builder.addStateFields(stateFieldsRows);
    if (orphanViews !== undefined) builder.addOrphanViews(orphanViews);
    return builder.finish();
}
