import { sha256Hex } from "./store.js";
import type { MessageContentStore, StoredEntry } from "acp-kernel";

/**
 * #6785 step 6 — the slim ccr envelope.
 *
 * The sessions.ccr_json column used to carry the FULL content store
 * (byHash: hash → original text, byRef: ref → entry), so every
 * steady-state flush re-wrote the whole CCR body through the sessions
 * row even when nothing changed. The content now lives in the
 * content-addressed store behind ccr_entries — one row per entry with
 * BOTH halves: the entry metadata (content_hash) and the original text
 * it points at (orig_hash, #6785 step 6). The column therefore only
 * needs the ENVELOPE: which refs exist and which content-hash backs
 * each entry. Bytes come back through the CAS on read.
 *
 * Kernel invariant this leans on (content-store.ts storeOriginal):
 * byHash[entry.hash] === original text, entry.hash = hashContent(text).
 */
interface SlimCcrEnvelope {
    version: 1;
    ccrSlim: 1;
    byRef: Record<string, { hash: string }>;
    /** byHash entries no byRef entry points at (host-pruned refs — the
     *  "retained CCR" case). Rare and small; they ride the envelope so the
     *  slim round-trip stays lossless in both halves. */
    orphanByHash?: Record<string, string>;
}

export function slimCcrEnvelope(contentStore: { byRef: Record<string, unknown>; byHash?: Record<string, string> }): SlimCcrEnvelope {
    const byRef: Record<string, { hash: string }> = {};
    for (const [key, value] of Object.entries(contentStore.byRef)) {
        byRef[key] = { hash: sha256Hex(JSON.stringify(value)) };
    }
    // "referenced" = the original hashes some entry points at (entry.hash,
    //    kernel invariant) — NOT the envelope's content-hash values.
    const referenced = new Set(
        Object.values(contentStore.byRef)
            .map((v) => (v !== null && typeof v === "object" && typeof (v as { hash?: unknown }).hash === "string" ? (v as { hash: string }).hash : null)),
    );
    const orphanByHash: Record<string, string> = {};
    for (const [hash, text] of Object.entries(contentStore.byHash ?? {})) {
        if (!referenced.has(hash)) orphanByHash[hash] = text;
    }
    return Object.keys(orphanByHash).length > 0
        ? { version: 1, ccrSlim: 1, byRef, orphanByHash }
        : { version: 1, ccrSlim: 1, byRef };
}

export interface CcrLedgerRow {
    key: string;
    /** JSON.stringify(byRef[key]) as planIngest wrote it. */
    content: string;
    /** The original text behind entry.hash (CAS-served); null when the
     *  row predates the orig_hash column (legacy rows — the full column
     *  envelope still carries those stores). */
    origContent: string | null;
}

/**
 * Rebuilds the content store from ccr_entries rows (CAS-served content) in
 * ledger order. byRef[key] is the parsed entry — the row content IS
 * JSON.stringify(value) as planIngest wrote it, so the round-trip is exact.
 * byHash is rebuilt from the SAME rows through each entry's own hash key,
 * matching the live store's canonical form (the kernel invariant above).
 * A legacy row (origContent null) contributes its byRef entry only — the
 * full column envelope remains the authority for pre-step-6 stores, so no
 * partial byHash is ever mixed with a slim one. Returns null when there
 * are no rows at all — callers degrade to the file lane, never a partial
 * store.
 */
function hydrateCcrContentStore(
    rows: readonly CcrLedgerRow[],
): MessageContentStore | null {
    if (rows.length === 0) return null;
    const byHash: Record<string, string> = {};
    const byRef: Record<string, StoredEntry> = {};
    for (const r of rows) {
        let entry: unknown;
        try {
            entry = JSON.parse(r.content);
        } catch {
            continue;
        }
        byRef[r.key] = entry as StoredEntry;
        if (
            r.origContent !== null
            && entry !== null
            && typeof entry === "object"
            && typeof (entry as { hash?: unknown }).hash === "string"
        ) {
            byHash[(entry as { hash: string }).hash] = r.origContent;
        }
    }
    return { version: 1, byHash, byRef };
}

/**
 * The ONE definition of "rebuild a slim column's store" — used by BOTH the
 * view leg (resolveCcrContentStore) and the direct getCcr path. Legacy
 * NULL-orig rows, an EMPTY ledger (unless the orphans half alone forms a
 * real store), a MISSING content body, or an envelope/ledger KEY-SET MISMATCH
 * ⇒ null (the file lane stays authority; never a partial store). Orphan
 * byHash entries ride the envelope and are merged over the ledger's byHash.
 */
export function hydrateSlimCcrStore(
    parsed: { ccrSlim?: number; orphanByHash?: unknown; byRef?: Record<string, unknown> },
    rows: readonly CcrLedgerRow[],
): MessageContentStore | null {
    if (parsed.ccrSlim !== 1) return null;
    const orphans: Record<string, string> =
        parsed.orphanByHash !== undefined && parsed.orphanByHash !== null && typeof parsed.orphanByHash === "object"
            ? (parsed.orphanByHash as Record<string, string>)
            : {};
    // A ledger row whose CAS body was lost (getCcrEntries maps a missing
    // body to "") would otherwise be silently DROPPED by the JSON.parse
    // catch below — serving a partial store. Degrade instead.
    if (rows.some((r) => r.content === "")) return null;
    // Envelope/ledger key-set coverage: every byRef key the column
    // declares must have a ledger row, or the hydrated byRef is a strict
    // subset of the column's — a partial store the file lane would serve
    // whole. (Column and ledger are written in one tx; this is the
    // read-side safety net for the invariant, not a fast path.)
    if (parsed.byRef !== undefined && parsed.byRef !== null) {
        const rowKeys = new Set(rows.map((r) => r.key));
        for (const key of Object.keys(parsed.byRef)) {
            if (!rowKeys.has(key)) return null;
        }
    }
    if (rows.length === 0) {
        // Empty envelope + empty ledger is the ALWAYS-empty store: server.ts
        // materializes createContentStore() ({byHash:{},byRef:{}}) for every
        // session (contentStoreOf ?? fallback), so the column carries a slim
        // envelope with zero refs for every plain session. The envelope's own
        // key-set coverage check above already proved nothing is declared,
        // so this is a COMPLETE empty store, not a partial one.
        return { version: 1, byHash: orphans, byRef: {} };
    }
    if (!rows.every((r) => r.origContent !== null)) return null;
    const store = hydrateCcrContentStore(rows);
    if (!store) return null;
    store.byHash = { ...store.byHash, ...orphans };
    return store;
}

/**
 * #6785 step 8: the kstate slim split. The sessions.kstate_json column keeps
 * only the BOUNDED fields (nudge, stats, latches, counters, digests); the
 * UNBOUNDED record/array fields (each can grow to MB across a long session)
 * ride one row each in state_fields. The set is frozen: adding a field here
 * is a read-path decision (the builder must know it is row-backed), so it is
 * pinned by tests/issue5874-state-fields.test.ts and reviewed with the
 * kernel-type pin (kernel/src/types.ts field shapes).
 */
export const ROW_BACKED_KSTATE_FIELDS: readonly string[] = Object.freeze([
    "tokenSnapshot",
    "tsStamps",
    "lastPassIds",
    "hiddenOrphanRefs",
    "sweptOrphanCallIds",
    "renderDeferredRefs",
    "viewLatches",
    "absorbed",
    "rules",
]);

const ROW_BACKED_SET = new Set(ROW_BACKED_KSTATE_FIELDS);

/** Split an ordered kstate object (MERGE_STATE_FIELDS order) into the
 *  column part (order-preserving, row-backed fields removed) and the row
 *  part (field → serialized value, only for DEFINED row-backed fields). */
export function splitKstate(
    fields: readonly string[],
    state: Record<string, unknown>,
): { column: Record<string, unknown>; rows: Record<string, string> } {
    const column: Record<string, unknown> = {};
    const rows: Record<string, string> = {};
    for (const field of fields) {
        const v = state[field];
        if (v === undefined) continue;
        if (ROW_BACKED_SET.has(field)) rows[field] = JSON.stringify(v);
        else column[field] = v;
    }
    return { column, rows };
}

/**
 * #7574 (review of #6785) — "is this value the older build's default?".
 * A build that predates the state_fields rows loads a session WITHOUT the
 * nine row-backed fields and writes the column back with whatever its own
 * code put there — nothing, or an empty container. Used by the view
 * builder to tell "the older build had nothing" (empty) from "something
 * was added while the older build ran" (non-empty = newer than the row).
 */
export function isEmptyStateValue(v: unknown): boolean {
    if (v === null || v === undefined || v === "" || v === 0 || v === false) return true;
    if (Array.isArray(v)) return v.length === 0;
    if (typeof v === "object") return Object.keys(v as object).length === 0;
    return false;
}

/**
 * Row-backed large session metadata fields split out of sessions.metadata_json
 * into the `metadata_fields` table so steady-state saves do not rewrite
 * multi-MB unchanged reconciliation maps through the sessions row.
 *
 * `cacheLedger` stays in sessions.metadata_json with `lines: []` while its
 * unbounded `lines` array is stored append-only in `cache_ledger_lines`, so
 * `listWebSummaries()` still reads `agg`/`folds` directly without extra joins.
 */
export const ROW_BACKED_METADATA_FIELDS: readonly string[] = Object.freeze([
    "foldAnchors",
    "foldPositions",
    "foldAnchorOrder",
    "foldEpisodeOrder",
    "recoveredMessageRefAliases",
    "foldExpectedRebase",
]);

export const ROW_BACKED_METADATA_SET: ReadonlySet<string> = new Set(ROW_BACKED_METADATA_FIELDS);

export interface MetadataSplitPayload {
    /** sessions.metadata_json without ROW_BACKED_METADATA_FIELDS and with
     *  cacheLedger.lines replaced by [] when cacheLedgerSplit is true. */
    slimMetadataJson: string;
    /** Present ROW_BACKED_METADATA_FIELDS serialized as JSON strings. */
    fields: Record<string, string>;
    /** Optional precomputed SHA-256 hex digests for `fields` entries so
     *  UnifiedStore can diff without retaining raw multi-MB strings in RAM. */
    fieldHashes?: Record<string, string>;
    /** True when cacheLedger was a plain object with an Array `lines` property
     *  whose entries live in `cache_ledger_lines`. */
    cacheLedgerSplit: boolean;
    /** Shallow-snapshotted copy of cacheLedger.lines at plan creation time
     *  (immune to post-plan push/truncate/splice mutations). */
    cacheLedgerLines: readonly unknown[] | null;
    /** Snapshot length of cacheLedger.lines at plan creation time. */
    cacheLedgerLinesLen: number;
    /** Pre-serialized JSON of cacheLedger.lines[len - 1] at plan creation time
     *  (captures in-place mutations on the last line before any later mutation). */
    cacheLedgerLastLineJson: string | null;
    /** Set true when a caller mutates `plan.session.metadataJson` directly
     *  (survives shallow `{ ...plan }` copies). */
    invalidated?: boolean;
}

function isPlainJsonRecord(v: unknown): v is Record<string, unknown> {
    return v !== null && typeof v === "object" && !Array.isArray(v) && typeof (v as { toJSON?: unknown }).toJSON !== "function";
}

function serializePlainObjectWithLineOverride(obj: Record<string, unknown>, linesJsonArray: string): string {
    const keys = Object.keys(obj);
    const parts: string[] = [];
    for (let i = 0; i < keys.length; i++) {
        const k = keys[i]!;
        if (k === "lines") {
            parts.push(`"lines":[${linesJsonArray}]`);
            continue;
        }
        const v = obj[k];
        if (v === undefined || typeof v === "function" || typeof v === "symbol") continue;
        const enc = JSON.stringify(v);
        if (enc !== undefined) parts.push(`${JSON.stringify(k)}:${enc}`);
    }
    return `{${parts.join(",")}}`;
}

/**
 * Rehydrates sessions.metadata_json with its row-backed `metadata_fields` and
 * append-only `cache_ledger_lines` without parsing/re-stringifying the multi-MB
 * field blobs or individual ledger lines.
 *
 * Rollback safety (#7574 discipline):
 * - If the column ALREADY carries a field (written by an older build that does
 *   not read `metadata_fields`), the column wins for that field.
 * - If `cacheLedger.lines` in the column is non-empty (legacy DB or older-build
 *   write), the column's lines win.
 */
export function hydrateMetadataJson(
    slimMetadataJson: string,
    fields: Readonly<Record<string, string>>,
    ledgerLines: readonly string[],
): string {
    const fieldKeys = Object.keys(fields).sort();
    if (fieldKeys.length === 0 && ledgerLines.length === 0) return slimMetadataJson;
    let parsed: unknown;
    try {
        parsed = JSON.parse(slimMetadataJson);
    } catch {
        return slimMetadataJson;
    }
    if (!isPlainJsonRecord(parsed)) return slimMetadataJson;
    const validLedgerLines: string[] = [];
    for (let i = 0; i < ledgerLines.length; i++) {
        const line = ledgerLines[i];
        if (typeof line === "string" && line.trim().length > 0) validLedgerLines.push(line);
    }
    const cl = parsed["cacheLedger"];
    const hydrateLines =
        validLedgerLines.length > 0 &&
        isPlainJsonRecord(cl) &&
        Array.isArray(cl["lines"]) &&
        cl["lines"].length === 0;
    const missingFields: Array<[string, string]> = [];
    for (let i = 0; i < fieldKeys.length; i++) {
        const k = fieldKeys[i]!;
        const raw = fields[k];
        if (typeof raw !== "string" || raw.trim().length === 0) continue;
        if (!Object.hasOwn(parsed, k)) missingFields.push([k, raw]);
    }
    if (!hydrateLines && missingFields.length === 0) return slimMetadataJson;
    const topKeys = Object.keys(parsed);
    const parts: string[] = [];
    for (let i = 0; i < topKeys.length; i++) {
        const k = topKeys[i]!;
        if (k === "cacheLedger" && hydrateLines) {
            parts.push(`"cacheLedger":${serializePlainObjectWithLineOverride(cl as Record<string, unknown>, validLedgerLines.join(","))}`);
            continue;
        }
        const v = parsed[k];
        if (v === undefined || typeof v === "function" || typeof v === "symbol") continue;
        const enc = JSON.stringify(v);
        if (enc !== undefined) parts.push(`${JSON.stringify(k)}:${enc}`);
    }
    for (let i = 0; i < missingFields.length; i++) {
        const [k, rawJson] = missingFields[i]!;
        parts.push(`${JSON.stringify(k)}:${rawJson}`);
    }
    return `{${parts.join(",")}}`;
}
