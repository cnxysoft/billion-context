import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setLogCapture } from "../src/logger.ts";
import { openSqliteDatabase, type SqliteDatabase } from "../src/storage/driver.ts";
import { planIngest, planIngestDelta, type LegacySessionLike } from "../src/storage/ingest.ts";
import { UnifiedShadow } from "../src/storage/shadow.ts";
import { UnifiedStore, sha256Hex, type BlockRow, type DeltaWriteMarks } from "../src/storage/store.ts";

process.env.BILI_ROLLOUT_EGRESS_PLANE = "0";

function fixture(t: TestContext) {
    const dir = mkdtempSync(join(tmpdir(), "bili-dsh-write-"));
    const shadow = UnifiedShadow.maybeOpen(dir, { BILI_STORAGE_UNIFIED: "shadow" }, r => r as LegacySessionLike);
    assert.ok(shadow);
    const store = (shadow as unknown as { sync: UnifiedStore }).sync;
    const db = (store as unknown as { db: SqliteDatabase }).db;
    const file = (db.prepare("PRAGMA database_list").get() as { file: string }).file;
    const peer = openSqliteDatabase(file).db;
    t.after(() => {
        peer.close();
        shadow.close();
        rmSync(dir, { recursive: true, force: true, maxRetries: 5 });
    });
    const session: LegacySessionLike = {
        id: "round3", createdAt: 1, lastSeen: 2, meta: {}, stats: {}, metadata: { pluginAgent: "dsh" },
        state: { blocks: [], messageRefs: { byRaw: { source: "m00001" }, byRef: { m00001: "source" } }, nextBlockId: 1, nextRunId: 1 },
        blockContents: new Map(), lastMessages: [{ id: "source", role: "user", contentType: "text", text: "private-message" }],
    };
    function delta() {
        const mark = store.ingestWatermark(session.id)!;
        const boundary = store.probeIngestBoundary(session.id, mark.seq)!;
        const plan = planIngestDelta(session, mark.seq, mark.tailSeqs, boundary, true)!;
        assert.equal(plan.messages.length, 0);
        const writeMarks: DeltaWriteMarks = {};
        const proof = { trustedSeq: mark.seq, trustedTailSeqs: mark.tailSeqs, boundaryMsgId: boundary.msgId, boundaryHash: boundary.contentHash, writeMarks };
        return { plan, proof, writeMarks };
    }
    return { session, store, db, peer, delta, shadow };
}

function block(ord: number, text: string): BlockRow {
    const summary = JSON.stringify({ text, count: 1 });
    const coveredIds = ["source"];
    return {
        blockId: `b${ord}`, ord, startSeq: 0, endSeq: 0, startRef: 1, endRef: 1, tier: 1, summary,
        summaryHash: sha256Hex(summary), one: null, oneHash: null, supersedesBlockId: null, active: true,
        createdAt: 1, coveredHash: "same", coveredIds, payloadJson: JSON.stringify({ effectiveMessageIds: coveredIds }),
    };
}

test("zero-message delta with a new block reads presence, not historical summary bytes, and preserves CAS", t => {
    const { store, db, session, delta } = fixture(t);
    const initial = planIngest(session);
    const first = block(0, "large".repeat(100_000));
    initial.blocks = [first];
    assert.ok(store.ingestSession(initial));
    const { plan, proof, writeMarks } = delta();
    plan.blocks = [first, block(1, "new")];
    const prepare = db.prepare.bind(db);
    const scans: string[] = [];
    t.mock.method(db, "prepare", (sql: string) => {
        if (sql.includes("FROM blocks WHERE session_id") && sql.includes("payload_json")) scans.push(sql);
        return prepare(sql);
    });
    assert.ok(store.ingestSession(plan, proof));
    assert.equal(scans.length, 1);
    const rows = prepare(scans[0]).all(session.id) as Record<string, unknown>[];
    assert.deepEqual(rows.map(r => r.has_summary), [1, 1]);
    assert.ok(rows.every(r => !("summary_bytes" in r)));
    assert.ok(writeMarks.BlockRead !== undefined);
    assert.deepEqual(store.getBlocks(session.id).map(b => b.summary), plan.blocks.map(b => b.summary));
    assert.equal((prepare("SELECT refcount FROM content WHERE hash = ?").get(first.summaryHash) as { refcount: number }).refcount, 1);
    assert.deepEqual(store.ingestWatermark(session.id), { seq: 0, tailSeqs: [0] });
});

test("external NULL is repaired but a non-NULL empty summary is not rewritten; changed hashes still replace bytes", t => {
    const { store, db, peer, session, delta } = fixture(t);
    const initial = planIngest(session);
    initial.blocks = [block(0, "old"), block(1, "other")];
    assert.ok(store.ingestSession(initial));
    peer.exec("UPDATE blocks SET summary_bytes = CASE WHEN ord = 0 THEN NULL ELSE zeroblob(0) END");
    const repair = delta();
    repair.plan.blocks = initial.blocks;
    assert.ok(store.ingestSession(repair.plan, repair.proof));
    assert.deepEqual(store.getBlocks(session.id).map(b => b.summary), [initial.blocks[0].summary, ""]);
    const change = delta();
    change.plan.blocks = [block(0, "replacement"), initial.blocks[1]];
    assert.ok(store.ingestSession(change.plan, change.proof));
    assert.equal(store.getBlocks(session.id)[0].summary, change.plan.blocks[0].summary);
    assert.equal(db.prepare("SELECT 1 FROM content WHERE hash = ?").get(initial.blocks[0].summaryHash), undefined);
});

test("cold ref proof crosses 65,536 rows; exact page EOF, interior drift, gaps and stale suffixes", t => {
    const { session, db, store, peer, delta } = fixture(t);
    const byRaw = session.state.messageRefs.byRaw;
    for (let i = 1; i < 65536; i++) byRaw[`ref-${i}`] = `m${String(i + 1).padStart(5, "0")}`;
    assert.ok(store.ingestSession(planIngest(session)));
    const prepare = db.prepare.bind(db);
    let scans = 0;
    let proofs = 0;
    t.mock.method(db, "prepare", (sql: string) => {
        if (sql.includes("SELECT raw_id, ord, ref, ref_num FROM refs")) scans++;
        if (sql.includes("json_group_array(json_array(ord")) proofs++;
        return prepare(sql);
    });
    const save = (path: "RefsProven" | "RefsDiff" | "RefsCached") => {
        const { plan, proof, writeMarks } = delta();
        scans = 0;
        proofs = 0;
        assert.ok(store.ingestSession(plan, proof));
        assert.ok(writeMarks[path] !== undefined);
        assert.equal(scans, Number(path === "RefsDiff"));
    };
    byRaw['quoted"\\🌊'] = "BLOCKED";
    peer.exec("UPDATE sessions SET updated_at = updated_at + 1");
    save("RefsProven");
    assert.ok(proofs > 1);
    save("RefsCached");
    assert.equal(proofs, 0);
    byRaw["ref-37093"] = "BLOCKED";
    save("RefsDiff");
    assert.equal(proofs, 0, "known interior mismatch goes directly to exact diff");
    assert.equal((prepare("SELECT ref FROM refs WHERE ord = 37093").get() as { ref: string }).ref, "BLOCKED");
    save("RefsCached");
    peer.exec("UPDATE refs SET ref_num = NULL WHERE ord = 16384");
    save("RefsDiff");
    assert.ok(proofs > 0, "external invalidation still tries the complete prefix proof");
    assert.equal((prepare("SELECT ref_num FROM refs WHERE ord = 16384").get() as { ref_num: number }).ref_num, 16385);
    peer.exec("UPDATE refs SET ref = CAST(ref AS BLOB) WHERE ord = 32769");
    save("RefsDiff");
    peer.exec("DELETE FROM refs WHERE ord = 32768");
    save("RefsDiff");
    peer.exec("INSERT INTO refs VALUES ('round3', 99999, 'surplus', 'BLOCKED', NULL)");
    save("RefsDiff");
    assert.deepEqual(store.getRefs(session.id), planIngest(session).refs);
});

test("late ref failure rolls back a new block and its content before a successful retry", t => {
    const { store, session, db, delta } = fixture(t);
    assert.ok(store.ingestSession(planIngest(session)));
    session.state.messageRefs.byRaw.added = "m00002";
    const added = block(0, "rollback");
    db.exec("CREATE TEMP TRIGGER deny_ref BEFORE INSERT ON refs BEGIN SELECT RAISE(ABORT, 'late ref failure'); END");
    const failed = delta();
    failed.plan.blocks = [added];
    assert.throws(() => store.ingestSession(failed.plan, failed.proof), /late ref failure/);
    assert.equal(failed.writeMarks.Commit, undefined);
    assert.deepEqual(store.getBlocks(session.id), []);
    assert.equal(db.prepare("SELECT 1 FROM content WHERE hash = ?").get(added.summaryHash), undefined);
    db.exec("DROP TRIGGER deny_ref");
    const retry = delta();
    retry.plan.blocks = [added];
    assert.ok(store.ingestSession(retry.plan, retry.proof));
    assert.deepEqual(store.getRefs(session.id), retry.plan.refs);
    assert.equal(store.getBlocks(session.id)[0].summary, added.summary);
});

test("slow-ingest subdivides a zero-row delta, including COMMIT, without logging user content", t => {
    const { shadow, session, db } = fixture(t);
    const save = () => shadow.record(session, { lastMessages: session.lastMessages! }, undefined, { deferVerify: true });
    save();
    const warnings: string[] = [];
    setLogCapture((level, line) => { if (level === "warn" && line.includes("slow-ingest:")) warnings.push(line); });
    t.after(() => setLogCapture(null));
    let now = 0;
    t.mock.method(performance, "now", () => now);
    const tx = db.transaction.bind(db);
    t.mock.method(db, "transaction", <T>(fn: () => T) => {
        const result = tx(() => { now += 50; return fn(); });
        now += 510;
        return result;
    });
    save();
    assert.equal(warnings.length, 1);
    assert.match(warnings[0], /deltaWriteMs=560 .*planRows=0 .*dwBeginMs=50 .*dwLedgerMs=0 .*dwBlocksMs=0 .*dwRefsCachedMs=0 .*dwCommitMs=510 dwPublishMs=0 dwWalMs=0/);
    assert.doesNotMatch(warnings[0], /private-message|dwBlockReadMs|dwRefsDiffMs|dwRefsProvenMs/);
});

test("async verification pages refs by key, rereading a single snapshot on intervening local or peer writes", t => {
    const { store, db, peer, session } = fixture(t);
    for (let i = 1; i < 4096; i++) session.state.messageRefs.byRaw[`msg-${i}`] = `m${String(i + 1).padStart(5, "0")}`;
    assert.ok(store.ingestSession(planIngest(session)));
    db.exec("UPDATE refs SET ord = -4 WHERE ord = 1; UPDATE refs SET ord = 9999 WHERE ord = 3");
    const full = store.getRefs.bind(store);
    const fallback = t.mock.method(store, "getRefs");
    const stable = store.getVerificationRefs(session.id);
    assert.equal(stable.next().done, false);
    assert.equal(stable.next().done, false);
    assert.deepEqual(stable.next(), { done: true, value: full(session.id) });
    assert.equal(fallback.mock.callCount(), 0);
    for (const writer of [db, peer]) {
        const interrupted = store.getVerificationRefs(session.id);
        assert.equal(interrupted.next().done, false);
        writer.exec("UPDATE refs SET ref = ref || 'x' WHERE ord = 0");
        assert.deepEqual(interrupted.next(), { done: true, value: full(session.id) });
    }
    assert.equal(fallback.mock.callCount(), 2);
    const prepare = db.prepare.bind(db);
    t.mock.method(db, "prepare", (sql: string) => {
        if (sql.includes("total_changes()")) throw new Error("counter unavailable");
        return prepare(sql);
    });
    assert.deepEqual(store.getVerificationRefs(session.id).next(), { done: true, value: full(session.id) });
    assert.equal(fallback.mock.callCount(), 3);
});
