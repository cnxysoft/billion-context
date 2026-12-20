import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setLogCapture } from "../src/logger.ts";
import { openSqliteDatabase, type SqliteDatabase } from "../src/storage/driver.ts";
import { planIngest, type LegacySessionLike } from "../src/storage/ingest.ts";
import { UnifiedShadow } from "../src/storage/shadow.ts";
import type { DeltaBlockTrace, DeltaWriteMarks, UnifiedStore } from "../src/storage/store.ts";

process.env.BILI_ROLLOUT_EGRESS_PLANE = "0";

function fixture(t: TestContext, count = 3, padding = 0) {
    const dir = mkdtempSync(join(tmpdir(), "bili-round4-storage-"));
    const shadow = UnifiedShadow.maybeOpen(dir, { BILI_STORAGE_UNIFIED: "shadow" }, r => r as LegacySessionLike);
    assert.ok(shadow);
    const store = (shadow as unknown as { sync: UnifiedStore }).sync;
    const db = (store as unknown as { db: SqliteDatabase }).db;
    const peer = openSqliteDatabase((db.prepare("PRAGMA database_list").get() as { file: string }).file).db;
    t.after(() => {
        peer.close();
        shadow.close();
        rmSync(dir, { recursive: true, force: true, maxRetries: 5 });
    });
    const session: LegacySessionLike = {
        id: "private-session", createdAt: 1, lastSeen: 2, meta: {}, stats: {}, metadata: { pluginAgent: "dsh" },
        state: { blocks: [], messageRefs: { byRaw: {}, byRef: {} }, nextBlockId: count + 1, nextRunId: 2 },
        blockContents: new Map(), lastMessages: [{ id: "private-source", role: "user", contentType: "text", text: "private-message" }],
    };
    const blocks = session.state.blocks;
    for (let i = 0; i < count; i++) {
        const blockId = `private-block-${i}`;
        blocks.push({
            blockId, runId: "private-run", tier: 1, active: i >= count - 50, createdAt: i + 1,
            summary: `private-payload-${i}${"x".repeat(padding)}`, compressedTokens: 5, generation: "young", survivedCount: 0,
            effectiveMessageIds: ["private-source"], directMessageIds: [], directBlockIds: [],
        } as typeof blocks[number]);
        session.blockContents.set(blockId, { one: null, full: { text: `private-summary-${i}`, count: 1 } });
    }
    let trace: DeltaBlockTrace = {};
    let marks: DeltaWriteMarks = {};
    const ingest = store.ingestSession.bind(store);
    t.mock.method(store, "ingestSession", (...args: Parameters<typeof ingest>) => {
        if (args[1]) {
            trace = args[1].blockTrace!;
            marks = args[1].writeMarks!;
        }
        return ingest(...args);
    });
    let scans = 0;
    const prepare = db.prepare.bind(db);
    t.mock.method(db, "prepare", (sql: string) => {
        if (sql.includes("payload_json") && sql.includes("FROM blocks WHERE session_id")) scans++;
        return prepare(sql);
    });
    const save = (asyncVerify = false) => {
        scans = 0;
        const before = shadow.stats.ingests;
        shadow.record(session, { lastMessages: session.lastMessages! }, undefined, asyncVerify ? { asyncVerify: true } : { deferVerify: true });
        assert.equal(shadow.stats.ingests, before + 1, shadow.stats.lastError ?? "save failed");
        return { trace, marks, scans };
    };
    save();
    return { db, peer, store, shadow, session, blocks, save };
}

test("17 append deltas: only 50 active payloads age, no reread of 1,104 blocks, exact CAS and bounds", t => {
    const { session, db, blocks, save, shadow, store } = fixture(t, 1104, 9700);
    const shape = db.prepare(`SELECT count(*) AS n, sum(length(payload_json)) AS bytes FROM blocks
        WHERE start_seq = 0 AND end_seq = 0 AND start_msgid IS NULL AND end_msgid IS NULL`).get() as { n: number; bytes: number };
    assert.equal(shape.n, blocks.length);
    assert.ok(shape.bytes > 10_900_000);
    for (let i = 0; i < 17; i++) {
        store.setKv("test", "cursor", i);
        store.setSessionExt(session.id, "test", i);
        if (i % 2) {
            store.deleteKv("test", "cursor");
            store.deleteSessionExt(session.id, "test");
        }
        for (const b of blocks) if (b.active) b.survivedCount++;
        session.lastMessages!.push({ id: `private-next-${i}`, role: "user", contentType: "text", text: `private-body-${i}` });
        const { trace, scans, marks } = save();
        assert.equal(trace.decision, "payload");
        assert.equal(trace.changedPayloads, 50);
        assert.equal(trace.source, "snapshot");
        assert.equal(scans, 0);
        assert.equal(marks.BlockRead, undefined);
        assert.ok(marks.BlockProbe !== undefined && marks.Commit !== undefined);
    }
    assert.equal(shadow.stats.deltaIngests, 17);
    assert.equal(save().trace.decision, "hit");
    const rows = db.prepare(`SELECT start_seq, end_seq, refcount FROM blocks
        JOIN content ON content.hash = blocks.summary_hash ORDER BY ord`).all() as Record<string, unknown>[];
    const loadedBlocks = store.getBlocks(session.id);
    assert.equal(rows.length, blocks.length);
    assert.equal(loadedBlocks.length, blocks.length);
    for (const [i, row] of rows.entries()) {
        assert.equal(loadedBlocks[i].payloadJson, JSON.stringify(blocks[i]));
        assert.deepEqual([row.start_seq, row.end_seq, row.refcount], [0, 0, 1]);
    }
});

test("local writes, intervening shadow saves and peer commits never let the payload path hide a repair", t => {
    const { session, store, peer, db, blocks, save } = fixture(t);
    blocks[1].survivedCount++;
    db.exec("UPDATE blocks SET summary_bytes = NULL, start_msgid = 'partial' WHERE ord = 2");
    const local = save();
    assert.equal(local.trace.proof, "localChange");
    assert.equal(local.scans, 1);
    assert.equal(store.getBlocks(session.id)[2].summary, planIngest(session).blocks[2].summary);
    blocks[0].survivedCount++;
    assert.equal(save().trace.source, "snapshot");
    assert.equal((db.prepare("SELECT start_msgid FROM blocks WHERE ord = 2").get() as {start_msgid: string}).start_msgid, "partial");
    peer.exec("UPDATE blocks SET payload_json = '{}', summary_bytes = NULL WHERE ord = 1");
    const external = save();
    assert.equal(external.trace.decision, "external");
    assert.equal(external.scans, 1);
    assert.equal(store.getBlocks(session.id)[1].payloadJson, JSON.stringify(blocks[1]));
    blocks[2].survivedCount++;
    const interleaved = save(true);
    assert.equal(interleaved.trace.source, "snapshot");
    assert.equal(save().trace.source, "skip");
    blocks[0].summary = "private-change";
    session.blockContents.get(blocks[0].blockId)!.full.text = "private-change";
    assert.equal(save().trace.decision, "summary");
    assert.equal(store.getBlocks(session.id)[0].summary, planIngest(session).blocks[0].summary);
});

test("covered delta, aggregate drift, unknown version, and cold snapshots retain the exact SQL path", t => {
    const { store, session, db, blocks, save } = fixture(t);
    blocks[0].effectiveMessageIds.push("private-later");
    assert.equal(save().trace.decision, "coverage");
    session.lastMessages!.push({ id: "private-later", role: "user", contentType: "text", text: "new" });
    blocks[0].survivedCount++;
    const touched = save();
    assert.equal(touched.trace.decision, "covered");
    assert.equal(touched.scans, 1);
    assert.equal(store.getBlocks(session.id)[0].endSeq, 1);
    db.exec("UPDATE blocks SET active=0 WHERE ord=1");
    assert.equal(save().trace.decision, "aggregate");
    assert.ok(store.ingestSession(planIngest(session), undefined, { envelopeImport: true }));
    assert.equal(save().trace.decision, "cold");
    const prepare = db.prepare.bind(db);
    t.mock.method(db, "prepare", (sql: string) => {
        if (sql === "PRAGMA data_version") throw new Error("unavailable");
        return prepare(sql);
    });
    blocks[0].survivedCount++;
    const unknown = save();
    assert.equal(unknown.trace.decision, "versionUnknown");
    assert.equal(unknown.scans, 1);
});

test("outer rollback invalidates a released savepoint even when all aggregate fields still match", t => {
    const { db, store, session, blocks, save } = fixture(t);
    blocks[1].survivedCount++;
    assert.throws(() => db.transaction(() => {
        assert.equal(save().trace.source, "snapshot");
        throw new Error("outer rollback");
    }), /outer rollback/);
    assert.equal(JSON.parse(store.getBlocks(session.id)[1].payloadJson).survivedCount, 0);
    const retry = save();
    assert.equal(retry.scans, 1);
    assert.equal(JSON.parse(store.getBlocks(session.id)[1].payloadJson).survivedCount, 1);
    blocks[1].survivedCount++;
    assert.equal(save().trace.source, "snapshot");
});

test("same-connection DDL, TEMP triggers and dirty keep cannot renew block proof", t => {
    const { db, store, session, blocks, save } = fixture(t);
    db.exec("CREATE TABLE other_table(n); DROP TABLE other_table");
    blocks[0].survivedCount++;
    assert.equal(save().scans, 1);
    db.exec("CREATE TEMP TRIGGER invalidate AFTER INSERT ON kv_store BEGIN UPDATE blocks SET summary_bytes=NULL WHERE ord=0; END");
    store.setKv("test", "trigger", 1);
    assert.equal(save().scans, 1);
    db.exec("DROP TRIGGER invalidate");
    assert.equal(save().scans, 1);
    db.exec("UPDATE blocks SET payload_json='{}' WHERE ord=0");
    assert.equal(save().scans, 1);
    assert.equal(store.getBlocks(session.id)[0].payloadJson, JSON.stringify(blocks[0]));
    assert.equal(save().trace.source, "skip");
});

test("commit failure cannot publish an aged block; retry reads committed rows", t => {
    const { session, store, db, blocks, save } = fixture(t);
    blocks[0].survivedCount++;
    const tx = db.transaction.bind(db);
    const abort = t.mock.method(db, "transaction", <T>(fn: () => T) => tx(() => {
        fn();
        throw new Error("simulated late failure");
    }));
    const plan = planIngest(session);
    const boundary = store.probeIngestBoundary(session.id, 0)!;
    const blockTrace: DeltaBlockTrace = {};
    assert.throws(() => store.ingestSession({ ...plan, messages: [] }, {
        trustedSeq: 0, trustedTailSeqs: [0], boundaryMsgId: boundary.msgId, boundaryHash: boundary.contentHash, blockTrace,
    }), /simulated late failure/);
    abort.mock.restore();
    assert.equal(blockTrace.source, "snapshot");
    assert.equal(blockTrace.publish, undefined);
    assert.equal(JSON.parse(store.getBlocks(session.id)[0].payloadJson).survivedCount, 0);
    assert.equal(save().trace.decision, "cold");
    assert.equal(JSON.parse(store.getBlocks(session.id)[0].payloadJson).survivedCount, 1);
});

test("slow-ingest partitions the write, separates SQL from mapping and reports only fixed reasons/counts", t => {
    const { peer, db, save, blocks } = fixture(t);
    const logs: string[] = [];
    setLogCapture((level, line) => { if (level === "warn" && line.includes("slow-ingest:")) logs.push(line); });
    t.after(() => setLogCapture(null));
    let now = 0;
    t.mock.method(performance, "now", () => now);
    const prepare = db.prepare.bind(db);
    t.mock.method(db, "prepare", (sql: string) => {
        if (sql.includes("MAX(ord) AS") || sql.includes("MAX(ord), -1) AS max_ord")) now += 510;
        if (sql.includes("payload_json") && sql.includes("FROM blocks WHERE session_id")) now += 530;
        return prepare(sql);
    });
    peer.exec("UPDATE blocks SET summary_bytes = NULL WHERE ord=0");
    save();
    blocks[0].survivedCount++;
    save(true);
    assert.equal(logs.length, 2);
    assert.match(logs[0], /dwBlockReadMs=530 dwBlockMapMs=0 .*dwBlockDecision=external dwBlockSource=sql .*verifyMode=deferred/);
    assert.match(logs[1], /dwBlockCheckMs=0 dwBlockProbeMs=510 dwBlockMapMs=0 .*dwBlockDecision=payload dwBlockSource=snapshot .*dwChangedPayloads=1 verifyMode=async/);
    assert.doesNotMatch(logs[1], /dwBlockReadMs/);
    for (const line of logs) {
        const prefix = "[storage] slow-ingest: private-session path=delta ";
        assert.ok(line.startsWith(prefix));
        assert.doesNotMatch(line.slice(prefix.length), /private-|NaN|undefined/);
        const parts = [...line.matchAll(/\bdw\w+Ms=(\d+)/g)].map(m => Number(m[1]));
        assert.equal(parts.reduce((a, b) => a + b, 0), Number(/deltaWriteMs=(\d+)/.exec(line)![1]));
    }
});
