import { test } from "node:test";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import type { CoreMessage } from "acp-kernel";
import { UnifiedStore } from "../src/storage/store.ts";
import { openSqliteDatabase } from "../src/storage/driver.ts";
import { migrateSchema } from "../src/storage/schema.ts";
import { planIngest, planIngestDelta, type LegacySessionLike } from "../src/storage/ingest.ts";
import { ROW_BACKED_METADATA_FIELDS, hydrateMetadataJson } from "../src/storage/slim.ts";
import { SessionStore } from "../src/persist.ts";
import { createSession, snapshotMessages } from "../src/session.ts";
import { rmrf } from "./tmp-rm.ts";
process.env.BILI_ROLLOUT_EGRESS_PLANE = "0";

function tmpDir(prefix: string): string {
    return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function makeMsg(id: string, text: string, role: "user" | "assistant" = "user"): CoreMessage {
    return { id, role, contentType: "text", text } as unknown as CoreMessage;
}

function makeLegacy(id: string, metadata: Record<string, unknown>, msgs: CoreMessage[]): LegacySessionLike {
    const now = Date.now();
    return {
        id,
        createdAt: now,
        lastSeen: now,
        meta: { protocol: "responses", upstreamOrigin: "http://127.0.0.1:9999" },
        stats: { requests: 1 },
        metadata,
        state: { blocks: [], nextBlockId: 1, nextRunId: 1, messageRefs: { byRaw: {}, byRef: {} } },
        blockContents: new Map(),
        lastMessages: msgs,
        lastMessagesFolded: false,
        pluginSnapshot: undefined,
        contentStore: undefined,
    } as unknown as LegacySessionLike;
}

test("metadata_fields + append-only cache_ledger_lines: slim column, lossless hydration, incremental append & last-line mutation, shrink, and override", () => {
    const dir = tmpDir("bili-meta-split-");
    const dbPath = path.join(dir, "index.db");
    const store = UnifiedStore.open(dbPath);
    try {
        const sid = "sess-meta-split";
        const lines: Array<Record<string, unknown>> = [
            { seq: 1, at: 1000, input: 1000, cached: 0, output: 50 },
            { seq: 2, at: 2000, input: 1200, cached: 900, output: 60 },
        ];
        const metadata: Record<string, unknown> = {
            pluginAgent: "dsh",
            foldAnchors: { m1: { r: "user", c: "hello" }, m2: { r: "assistant", c: "world" } },
            foldPositions: { ids: ["m1", "m2"], canon: [0, 1] },
            foldAnchorOrder: ["m1", "m2"],
            foldEpisodeOrder: ["m1", "m2"],
            recoveredMessageRefAliases: { m1: "m00001" },
            foldExpectedRebase: { m1: "oneshot/image" },
            cacheLedger: {
                v: 1,
                sampleSeq: 2,
                agg: { requests: 2, input: 2200, cached: 900, output: 110 },
                folds: [{ seq: 1, S: 500, sigma: 50, T: 100, requestsAfter: 1 }],
                lines,
            },
        };
        const legacy = makeLegacy(sid, metadata, [makeMsg("m1", "hello"), makeMsg("m2", "world")]);
        const plan1 = planIngest(legacy);
        assert.ok(store.ingestSession(plan1, undefined, { completeLog: true }));

        // Raw SQLite inspection: sessions.metadata_json must stay slim while keeping cacheLedger.agg/folds
        const rawRow = (store as unknown as { db: { prepare: (s: string) => { get: (...a: unknown[]) => unknown; all: (...a: unknown[]) => unknown[] } } })
            .db.prepare("SELECT metadata_json FROM sessions WHERE session_id = ?").get(sid) as { metadata_json: string };
        const rawParsed = JSON.parse(rawRow.metadata_json) as Record<string, unknown>;
        for (const f of ROW_BACKED_METADATA_FIELDS) {
            assert.equal(Object.hasOwn(rawParsed, f), false, `slim metadata_json must omit ${f}`);
        }
        const rawLedger = rawParsed.cacheLedger as { agg: { requests: number }; folds: unknown[]; lines: unknown[] };
        assert.equal(rawLedger.agg.requests, 2, "cacheLedger.agg stays in sessions.metadata_json for listWebSummaries");
        assert.equal(rawLedger.folds.length, 1, "cacheLedger.folds stays in sessions.metadata_json");
        assert.deepEqual(rawLedger.lines, [], "cacheLedger.lines is slimmed to [] in sessions.metadata_json");

        // Hydrated reads match 100% lossless and byte-identical to plan.session.metadataJson
        const hydratedRow = store.getSessionRow(sid);
        assert.ok(hydratedRow);
        assert.deepEqual(JSON.parse(hydratedRow.metadataJson), metadata);
        assert.equal(hydratedRow.metadataJson, plan1.session.metadataJson, "plan lazy getter matches hydrated DB row");
        assert.equal(store.getMetadataJson(sid), hydratedRow.metadataJson);

        // Storage footprint accounting includes split rows
        const stats = store.sessionStorageStats(sid);
        assert.ok(stats.inlineBytes > rawRow.metadata_json.length, "inlineBytes accounts for metadata_fields + cache_ledger_lines");

        // Incremental append + in-place mutation of previous last line (detectSeam pattern)
        lines[1]!.seam = 1;
        lines[1]!.prov = "ttl";
        lines.push({ seq: 3, at: 3000, input: 1500, cached: 1200, output: 70 });
        (metadata.cacheLedger as Record<string, unknown>).sampleSeq = 3;
        delete metadata.foldExpectedRebase;
        const plan2 = planIngest(makeLegacy(sid, metadata, [makeMsg("m1", "hello"), makeMsg("m2", "world"), makeMsg("m3", "next")]));
        assert.ok(store.ingestSession(plan2, undefined, { completeLog: true }));

        const afterAppend = JSON.parse(store.getSessionRow(sid)!.metadataJson) as Record<string, unknown>;
        assert.equal(Object.hasOwn(afterAppend, "foldExpectedRebase"), false, "deleted row-backed field removed");
        const afterLines = (afterAppend.cacheLedger as { lines: Array<Record<string, unknown>> }).lines;
        assert.equal(afterLines.length, 3);
        assert.equal(afterLines[1]!.seam, 1, "in-place mutation on previous last line persisted");
        assert.equal(afterLines[1]!.prov, "ttl");
        assert.equal(afterLines[2]!.seq, 3);

        // Shrink cacheLedger.lines → excess rows deleted
        lines.length = 1;
        const plan3 = planIngest(makeLegacy(sid, metadata, [makeMsg("m1", "hello"), makeMsg("m2", "world"), makeMsg("m3", "next")]));
        assert.ok(store.ingestSession(plan3, undefined, { completeLog: true }));
        const afterShrink = JSON.parse(store.getSessionRow(sid)!.metadataJson) as { cacheLedger: { lines: unknown[] } };
        assert.equal(afterShrink.cacheLedger.lines.length, 1);

        // Explicit plan.session.metadataJson override clears split tables and writes verbatim
        const plan4 = planIngest(makeLegacy(sid, metadata, [makeMsg("m1", "hello")]));
        plan4.session.metadataJson = JSON.stringify({ customOverride: "ok" });
        assert.ok(store.ingestSession(plan4, undefined, { completeLog: true }));
        assert.deepEqual(JSON.parse(store.getSessionRow(sid)!.metadataJson), { customOverride: "ok" });
    } finally {
        store.close();
        rmrf(dir);
    }
});

test("metadata split rollback safety (#7574) and external writer PRAGMA data_version cache invalidation", () => {
    // Rollback unit proof: column wins when an older build wrote directly into sessions.metadata_json
    const olderColumn = JSON.stringify({
        foldAnchors: { newer: { r: "user" } },
        cacheLedger: { v: 1, lines: [{ seq: 99 }] },
    });
    const merged = JSON.parse(
        hydrateMetadataJson(
            olderColumn,
            { foldAnchors: JSON.stringify({ stale: { r: "user" } }), foldAnchorOrder: JSON.stringify(["a"]) },
            [JSON.stringify({ seq: 1 })],
        ),
    ) as Record<string, unknown>;
    assert.deepEqual(merged.foldAnchors, { newer: { r: "user" } }, "column foldAnchors wins over stale metadata_fields row");
    assert.deepEqual((merged.cacheLedger as { lines: unknown[] }).lines, [{ seq: 99 }], "non-empty column cacheLedger.lines wins");
    assert.deepEqual(merged.foldAnchorOrder, ["a"], "absent column field hydrates from metadata_fields");

    // Cross-connection data_version invalidation proof
    const dir = tmpDir("bili-meta-dataver-");
    const dbPath = path.join(dir, "index.db");
    const storeA = UnifiedStore.open(dbPath);
    const storeB = UnifiedStore.open(dbPath);
    try {
        const sid = "sess-dataver";
        const metaA: Record<string, unknown> = {
            foldAnchorOrder: ["m1"],
            cacheLedger: { v: 1, lines: [{ seq: 1 }] },
        };
        assert.ok(storeA.ingestSession(planIngest(makeLegacy(sid, metaA, [makeMsg("m1", "a")])), undefined, { completeLog: true }));

        // External connection B overwrites with different values
        const metaB: Record<string, unknown> = {
            foldAnchorOrder: ["m1", "m2"],
            cacheLedger: { v: 1, lines: [{ seq: 1 }, { seq: 2 }] },
        };
        assert.ok(storeB.ingestSession(planIngest(makeLegacy(sid, metaB, [makeMsg("m1", "a"), makeMsg("m2", "b")])), undefined, { completeLog: true }));

        // Connection A writes metaA again — must detect data_version bump and overwrite B's rows instead of skipping via stale cache
        assert.ok(storeA.ingestSession(planIngest(makeLegacy(sid, metaA, [makeMsg("m1", "a")])), undefined, { completeLog: true }));
        const finalMeta = JSON.parse(storeB.getSessionRow(sid)!.metadataJson) as Record<string, unknown>;
        assert.deepEqual(finalMeta.foldAnchorOrder, ["m1"]);
        assert.deepEqual((finalMeta.cacheLedger as { lines: unknown[] }).lines, [{ seq: 1 }]);
    } finally {
        storeA.close();
        storeB.close();
        rmrf(dir);
    }
});

test("metadata_fields + cache_ledger_lines survive archive/restore and are swept cleanly on deleteSession", () => {
    const dir = tmpDir("bili-meta-archive-");
    const archiveDir = path.join(dir, "archive");
    const store = UnifiedStore.open(path.join(dir, "index.db"));
    try {
        const sid = "sess-arch";
        const metadata: Record<string, unknown> = {
            foldAnchors: { m1: { r: "user", c: "keep" } },
            cacheLedger: { v: 1, lines: [{ seq: 1, input: 500 }, { seq: 2, input: 600 }] },
        };
        assert.ok(store.ingestSession(planIngest(makeLegacy(sid, metadata, [makeMsg("m1", "keep")])), undefined, { completeLog: true }));

        const arch = store.archiveSession(sid, { archiveDir });
        assert.equal(arch.ok, true);

        const rawDb = (store as unknown as { db: { prepare: (s: string) => { get: (...a: unknown[]) => { n: number } } } }).db;
        assert.equal(rawDb.prepare("SELECT COUNT(*) AS n FROM metadata_fields WHERE session_id = ?").get(sid).n, 0);
        assert.equal(rawDb.prepare("SELECT COUNT(*) AS n FROM cache_ledger_lines WHERE session_id = ?").get(sid).n, 0);

        const restored = store.restoreArchived(sid, { archiveDir });
        assert.equal(restored.ok, true);
        assert.deepEqual(JSON.parse(store.getSessionRow(sid)!.metadataJson), metadata);

        // Re-ingest splits again, then deleteSession sweeps everything
        assert.ok(store.ingestSession(planIngest(makeLegacy(sid, metadata, [makeMsg("m1", "keep")])), undefined, { completeLog: true }));
        assert.equal(rawDb.prepare("SELECT COUNT(*) AS n FROM metadata_fields WHERE session_id = ?").get(sid).n, 1);
        assert.equal(rawDb.prepare("SELECT COUNT(*) AS n FROM cache_ledger_lines WHERE session_id = ?").get(sid).n, 2);

        store.deleteSession(sid);
        assert.equal(rawDb.prepare("SELECT COUNT(*) AS n FROM metadata_fields WHERE session_id = ?").get(sid).n, 0);
        assert.equal(rawDb.prepare("SELECT COUNT(*) AS n FROM cache_ledger_lines WHERE session_id = ?").get(sid).n, 0);
    } finally {
        store.close();
        rmrf(dir);
    }
});

test("foldedRawTailBridge keeps between-turn plugin tool saves and the next turn on the delta path", async () => {
    const dir = tmpDir("bili-tail-bridge-");
    const prevUnified = process.env.BILI_STORAGE_UNIFIED;
    const prevWriter = process.env.BILI_STORAGE_JSON_WRITER;
    process.env.BILI_STORAGE_UNIFIED = "sqlite";
    process.env.BILI_STORAGE_JSON_WRITER = "off";
    const store = new SessionStore({ dir, debounceMs: 1, enabled: true });
    try {
        const session = createSession("sess-bridge");
        const rawMsgs = Array.from({ length: 12 }, (_, i) => makeMsg(`m${i + 1}`, `message body ${i + 1}`));
        snapshotMessages(session, rawMsgs);
        session.transient = { pluginMessages: { processed: rawMsgs, original: rawMsgs } };

        // Turn 1 save: establishes 12-row raw watermark and folds resident tail while idle
        await store.writeNow(session);
        assert.equal(session.lastMessagesFolded, true, "idle save folds resident tail");

        const shadow = (store as unknown as { shadow: { stats: { ingests: number; deltaIngests: number } } }).shadow;
        const ingestsBeforeTool = shadow.stats.ingests;
        const deltasBeforeTool = shadow.stats.deltaIngests;

        // Between-turn plugin tool #1 mutates metadata and saves while lastMessagesFolded === true
        session.metadata.compressFailKeys = ["m00001..m00005"];
        await store.writeNow(session);
        assert.equal(shadow.stats.ingests, ingestsBeforeTool + 1);
        assert.equal(shadow.stats.deltaIngests, deltasBeforeTool + 1, "between-turn tool save #1 stays on delta path via foldedRawTailBridge");

        // Between-turn plugin tool #2 after second foldResidentTail must ALSO stay on delta path (L1)
        session.metadata.compressFailKeys = ["m00001..m00005", "m00006..m00009"];
        await store.writeNow(session);
        assert.equal(shadow.stats.ingests, ingestsBeforeTool + 2);
        assert.equal(shadow.stats.deltaIngests, deltasBeforeTool + 2, "between-turn tool save #2 stays on delta path after repeated foldResidentTail");

        // Turn 2 arrives appending 2 more raw messages: must STILL hit delta path (no path=full!)
        const nextRaw = [...rawMsgs, makeMsg("m13", "msg 13"), makeMsg("m14", "msg 14")];
        snapshotMessages(session, nextRaw);
        session.transient = { pluginMessages: { processed: nextRaw, original: nextRaw } };
        await store.writeNow(session);
        assert.equal(shadow.stats.ingests, ingestsBeforeTool + 3);
        assert.equal(shadow.stats.deltaIngests, deltasBeforeTool + 3, "turn after plugin tool stays on delta path");

        // Guard: if lastMessages is replaced independently, bridge must NOT fire
        session.lastMessages = [makeMsg("m99", "replaced")];
        session.lastMessagesFolded = true;
        const rawCheck = (store as unknown as { rawTailForUnifiedSave: (s: typeof session) => CoreMessage[] | undefined }).rawTailForUnifiedSave(session);
        assert.equal(rawCheck, undefined, "bridge refuses mismatched foldedRef");
    } finally {
        store.closeQuietly();
        if (prevUnified === undefined) delete process.env.BILI_STORAGE_UNIFIED;
        else process.env.BILI_STORAGE_UNIFIED = prevUnified;
        if (prevWriter === undefined) delete process.env.BILI_STORAGE_JSON_WRITER;
        else process.env.BILI_STORAGE_JSON_WRITER = prevWriter;
        rmrf(dir);
    }
});

test("messagesForIds batched content fetch handles >500 ids across chunks with includeNeighbors=false", () => {
    const dir = tmpDir("bili-batch-ids-");
    const store = UnifiedStore.open(path.join(dir, "index.db"));
    try {
        const sid = "sess-batch";
        const msgs = Array.from({ length: 650 }, (_, i) => makeMsg(`id-${i}`, `body-${i}`));
        assert.ok(store.ingestSession(planIngest(makeLegacy(sid, {}, msgs)), undefined, { completeLog: true }));
        const wanted = Array.from({ length: 560 }, (_, i) => `id-${i}`);
        const rows = store.messagesForIds(sid, wanted, false);
        assert.equal(rows.length, 560, "returns exact 560 requested rows without neighbors");
        for (let i = 0; i < rows.length; i++) {
            assert.equal(rows[i]!.msgId, `id-${i}`);
            assert.ok(rows[i]!.content.includes(`"body-${i}"`));
            if (i > 0) assert.ok(rows[i]!.seq > rows[i - 1]!.seq, "ordered by ascending seq");
        }
    } finally {
        store.close();
        rmrf(dir);
    }
});

test("audit regressions: pre-existing legacy DB with legacyTables:false (C1), post-plan lines mutation (H3), corrupt split rows (H4), ensureEgressIdentity sweep (M1), shallow plan copy override (L2)", () => {
    // C1: pre-existing legacy DB missing metadata_fields/cache_ledger_lines upgraded with legacyTables:false
    const dirC1 = tmpDir("bili-audit-c1-");
    const dbPathC1 = path.join(dirC1, "index.db");
    try {
        const opened = openSqliteDatabase(dbPathC1);
        migrateSchema(opened.db, { legacyTables: true });
        // Simulate pre-upgrade legacy DB (has messages, lacks the two new tables)
        opened.db.exec("DROP TABLE metadata_fields; DROP TABLE cache_ledger_lines;");
        opened.db.close();

        // Reopen with legacyTables:false (egressPlane enabled on an upgraded legacy DB)
        const store = UnifiedStore.open(dbPathC1, undefined, { legacyTables: false });
        try {
            const sid = "sess-c1";
            const meta = { foldAnchors: { m1: { r: "user" } }, cacheLedger: { v: 1, lines: [{ seq: 1 }] } };
            assert.ok(store.ingestSession(planIngest(makeLegacy(sid, meta, [makeMsg("m1", "hi")])), undefined, { completeLog: true }));
            assert.deepEqual(JSON.parse(store.getSessionRow(sid)!.metadataJson), meta);
        } finally {
            store.close();
        }
    } finally {
        rmrf(dirC1);
    }

    // H3 + H4 + M1 + L2 on one DB
    const dir = tmpDir("bili-audit-rest-");
    const store = UnifiedStore.open(path.join(dir, "index.db"));
    try {
        // H3: mutating/truncating cacheLedger.lines AFTER planIngest must not corrupt plan or DB
        const sidH3 = "sess-h3";
        const liveLines: Array<Record<string, unknown>> = [{ seq: 1 }, { seq: 2 }, { seq: 3 }];
        const metaH3 = { cacheLedger: { v: 1, lines: liveLines } };
        const planH3 = planIngest(makeLegacy(sidH3, metaH3, [makeMsg("m1", "a")]));
        liveLines.length = 0; // mutate live array after plan creation!
        assert.ok(store.ingestSession(planH3, undefined, { completeLog: true }));
        assert.deepEqual(
            (JSON.parse(planH3.session.metadataJson) as { cacheLedger: { lines: unknown[] } }).cacheLedger.lines,
            [{ seq: 1 }, { seq: 2 }, { seq: 3 }],
            "H3: lazy metadataJson getter is immune to post-plan lines truncation",
        );
        assert.deepEqual(
            (JSON.parse(store.getSessionRow(sidH3)!.metadataJson) as { cacheLedger: { lines: unknown[] } }).cacheLedger.lines,
            [{ seq: 1 }, { seq: 2 }, { seq: 3 }],
            "H3: DB rows are immune to post-plan lines truncation",
        );

        // H4: corrupt/empty row in metadata_fields or cache_ledger_lines must not brick getSessionRow
        const rawDb = (store as unknown as { db: { prepare: (s: string) => { run: (...a: unknown[]) => unknown } } }).db;
        rawDb.prepare("INSERT INTO metadata_fields (session_id, field, value_json) VALUES (?, ?, ?)").run(sidH3, "foldAnchors", "{broken");
        rawDb.prepare("INSERT INTO cache_ledger_lines (session_id, ord, line_json) VALUES (?, ?, ?)").run(sidH3, 99, "");
        const recovered = JSON.parse(store.getSessionRow(sidH3)!.metadataJson) as Record<string, unknown>;
        assert.equal(Object.hasOwn(recovered, "foldAnchors"), false, "H4: corrupt metadata_fields row skipped");
        assert.equal((recovered.cacheLedger as { lines: unknown[] }).lines.length, 3, "H4: empty cache_ledger_lines row skipped");

        // M1: ensureEgressIdentity clears stale metadata_fields / cache_ledger_lines
        const sidM1 = "sess-m1";
        assert.ok(
            store.ingestSession(
                planIngest(makeLegacy(sidM1, { foldAnchors: { m1: { r: "user" } }, cacheLedger: { v: 1, lines: [{ seq: 1 }] } }, [makeMsg("m1", "x")])),
                undefined,
                { completeLog: true },
            ),
        );
        store.ensureEgressIdentity({
            sessionId: sidM1,
            parentSessionId: null,
            protocol: "responses",
            label: null,
            title: null,
            hostTitle: null,
            namespace: "dsh",
            origin: "http://127.0.0.1:9999",
            createdAt: Date.now(),
            updatedAt: Date.now(),
            metaJson: "{}",
            metadataJson: JSON.stringify({ egressAuthority: true, pluginAgent: "dsh" }),
        });
        assert.deepEqual(
            JSON.parse(store.getSessionRow(sidM1)!.metadataJson),
            { egressAuthority: true, pluginAgent: "dsh" },
            "M1: stale legacy metadata_fields do not leak into sanitized egress identity row",
        );

        // L2: shallow `{ ...plan }` copy respects session.metadataJson override
        const sidL2 = "sess-l2";
        const planL2 = planIngest(makeLegacy(sidL2, { foldAnchors: { m1: { r: "user" } } }, [makeMsg("m1", "x")]));
        const copyL2 = { ...planL2 };
        copyL2.session.metadataJson = JSON.stringify({ shallowCopyOverride: true });
        assert.ok(store.ingestSession(copyL2, undefined, { completeLog: true }));
        assert.deepEqual(JSON.parse(store.getSessionRow(sidL2)!.metadataJson), { shallowCopyOverride: true });
    } finally {
        store.close();
        rmrf(dir);
    }
});
