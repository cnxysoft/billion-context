import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { openSqliteDatabase, type SqliteDatabase } from "../src/storage/driver.ts";
import { planIngest, planIngestDelta, type LegacySessionLike } from "../src/storage/ingest.ts";
import { UnifiedStore, type DeltaBlockTrace } from "../src/storage/store.ts";

process.env.BILI_ROLLOUT_EGRESS_PLANE = "0";

function fixture(t: TestContext) {
    const dir = mkdtempSync(join(tmpdir(), "bili-round5-storage-"));
    const path = join(dir, "index.db");
    const store = UnifiedStore.open(path);
    const db = (store as unknown as { db: SqliteDatabase }).db;
    const peer = openSqliteDatabase(path).db;
    t.after(() => {
        peer.close();
        store.close();
        rmSync(dir, { recursive: true, force: true, maxRetries: 5 });
    });
    const session: LegacySessionLike = {
        id: "a", createdAt: 1, lastSeen: 2, meta: {}, stats: {}, metadata: { pluginAgent: "dsh" },
        state: { blocks: [], messageRefs: { byRaw: {}, byRef: {} }, nextBlockId: 2, nextRunId: 2 },
        blockContents: new Map([["b1", { one: null, full: { text: "summary", count: 1 } }]]),
        lastMessages: ["left", "right", "tail"].map(id => ({ id, role: "user", contentType: "text", text: id })),
    };
    const block: typeof session.state.blocks[number] = {
        blockId: "b1", runId: "run", tier: 1, active: true, createdAt: 1, summary: "summary", survivedCount: 0,
        compressedTokens: 3, generation: "young", effectiveMessageIds: ["left", "right"], directMessageIds: [], directBlockIds: [],
    };
    session.state.blocks.push(block);
    const full = (id = session.id) => assert.ok(store.ingestSession(planIngest({ ...session, id }), undefined, { completeLog: true }));
    const bounds = () => store.getBlocks(session.id).map(b => [b.startSeq, b.endSeq]);
    const prepare = db.prepare.bind(db);
    let payloadReads = 0;
    let retirementCounts = 0;
    t.mock.method(db, "prepare", (sql: string) => {
        if (/payload_json.*FROM blocks WHERE session_id/s.test(sql)) payloadReads++;
        if (/COUNT\(\*\).*FROM messages WHERE session_id = \? AND retired_at IS NOT NULL/s.test(sql)) retirementCounts++;
        return prepare(sql);
    });
    const delta = (source: DeltaBlockTrace["source"], id = session.id) => {
        const { seq, tailSeqs } = store.ingestWatermark(id)!;
        const boundary = store.probeIngestBoundary(id, seq)!;
        const plan = planIngestDelta({ ...session, id }, seq, tailSeqs, boundary, true)!;
        assert.equal(plan.messages.length, 0);
        const trace: DeltaBlockTrace = {};
        payloadReads = retirementCounts = 0;
        assert.ok(store.ingestSession(plan, {
            trustedSeq: seq, trustedTailSeqs: tailSeqs, boundaryMsgId: boundary.msgId,
            boundaryHash: boundary.contentHash, blockTrace: trace,
        }));
        assert.equal(trace.source, source, JSON.stringify(trace));
        assert.equal(payloadReads, Number(source === "sql"));
        assert.equal(retirementCounts, 0);
        return trace;
    };
    return { db, peer, full, delta, session, store, bounds, block };
}

test("zero-row deltas stay certified across unrelated SQL and another session's ingests", t => {
    const { db, peer, full, delta, block } = fixture(t);
    const schema = db.prepare("PRAGMA main.schema_version").get();
    full();
    full("other");
    assert.deepEqual(db.prepare("PRAGMA main.schema_version").get(), schema);
    assert.equal(peer.prepare("SELECT 1 FROM sqlite_temp_master WHERE type='trigger'").get(), undefined);
    for (let i = 0; i < 17; i++) {
        db.exec("UPDATE sessions SET updated_at = updated_at + 1; UPDATE messages SET ts=0 WHERE session_id='other'");
        assert.equal(delta("sql", "other").proof, "localChange");
        const trace = delta("skip");
        assert.equal(trace.proof, "valid");
        assert.equal(trace.decision, "hit");
    }
    block.survivedCount++;
    db.exec("UPDATE blocks SET payload_json='{}' WHERE session_id='other'");
    assert.equal(delta("snapshot").decision, "payload");
    assert.equal(delta("sql", "other").proof, "localChange");
});

test("unchanged aggregates never certify direct edits, external commits or changed schemas", t => {
    const { db, peer, full, delta, store, block } = fixture(t);
    full();
    db.exec("UPDATE blocks SET payload_json='{}', start_seq=31");
    const local = delta("sql");
    assert.equal(local.decision, "hit");
    assert.equal(local.proof, "localChange");
    assert.equal(store.getBlocks("a")[0].payloadJson, JSON.stringify(block));
    assert.equal(store.getBlocks("a")[0].startSeq, 0);
    peer.exec("UPDATE blocks SET summary_bytes=NULL");
    assert.equal(delta("sql").decision, "external");
    assert.ok(store.getBlocks("a")[0].summary);
    for (const kind of ["", "TEMP"]) {
        db.exec(`CREATE ${kind} TABLE scratch(n); DROP TABLE scratch`);
        assert.equal(delta("sql").proof, "localChange");
        delta("skip");
    }
});

test("equal retirement counts still move bounds, including on payload changes and full sweeps", t => {
    const { db, full, delta, block, session, bounds } = fixture(t);
    full();
    db.exec("UPDATE messages SET retired_at=1 WHERE seq=0");
    delta("sql");
    assert.deepEqual(bounds(), [[1, 1]]);
    delta("skip");
    db.exec("UPDATE messages SET retired_at=CASE WHEN seq=1 THEN 2 END");
    block.survivedCount++;
    assert.equal(delta("sql").decision, "payload");
    assert.deepEqual(bounds(), [[0, 0]]);
    session.lastMessages!.shift(); // reactivate right and retire left during the same save
    full();
    assert.deepEqual(bounds(), [[1, 1]]);
    delta("skip");
});

test("rollback restores a clean proof but not one published by a released inner savepoint", t => {
    const { db, full, delta, bounds } = fixture(t);
    full();
    assert.throws(() => db.transaction(() => {
        db.exec("UPDATE blocks SET payload_json='{}'");
        throw new Error("undo edit");
    }), /undo edit/);
    delta("skip");
    assert.throws(() => db.transaction(() => {
        db.exec("UPDATE messages SET retired_at=1 WHERE seq=0");
        delta("sql");
        assert.deepEqual(bounds(), [[1, 1]]);
        delta("skip");
        throw new Error("undo save");
    }), /undo save/);
    assert.equal(delta("sql").proof, "localChange");
    assert.deepEqual(bounds(), [[0, 1]]);
    delta("skip");
});

test("REPLACE across sessions invalidates the implicit rowid victim with recursive triggers off", t => {
    const { db, full, delta, bounds } = fixture(t);
    full();
    full("other");
    db.exec(`PRAGMA recursive_triggers=OFF;
        UPDATE OR REPLACE messages SET rowid=(SELECT rowid FROM messages WHERE session_id='a' AND seq=0)
        WHERE session_id='other' AND seq=0`);
    assert.equal(delta("sql").proof, "localChange");
    assert.deepEqual(bounds(), [[1, 1]]);
    assert.equal(delta("sql", "other").proof, "localChange");
});

test("foreign triggers and a replaced watcher cannot issue a new proof", t => {
    const { db, full, delta, block, store } = fixture(t);
    full();
    for (const kind of ["", "TEMP"]) {
        db.exec(`CREATE ${kind} TRIGGER mutate AFTER UPDATE ON sessions BEGIN UPDATE blocks SET payload_json='{}'; END`);
        delta("sql");
        assert.equal(delta("sql").proof, "unstamped");
        db.exec("DROP TRIGGER mutate");
        delta("sql");
        delta("skip");
    }
    db.exec(`DROP TRIGGER temp.bili_watch_blocks_UPDATE;
        CREATE TEMP TRIGGER bili_watch_blocks_UPDATE BEFORE UPDATE ON main.blocks BEGIN SELECT 1; END`);
    delta("sql");
    db.exec("UPDATE blocks SET payload_json='{}'");
    assert.equal(delta("sql").proof, "unstamped");
    assert.equal(store.getBlocks("a")[0].payloadJson, JSON.stringify(block));
});

test("a missing TEMP watcher remains fail-closed, even after a successful SQL repair", t => {
    const { db, full, delta, bounds } = fixture(t);
    full();
    db.exec("DROP TRIGGER temp.bili_watch_messages_UPDATE");
    assert.equal(delta("sql").proof, "unavailable");
    db.exec("UPDATE messages SET retired_at=1 WHERE seq=0");
    assert.equal(delta("sql").proof, "unstamped");
    assert.deepEqual(bounds(), [[1, 1]]);
    assert.equal(delta("sql").proof, "unstamped");
});

test("a dropped TEMP table loses every proof without breaking the next write", t => {
    const { db, full, delta, block } = fixture(t);
    full();
    full("other");
    db.exec("DROP TABLE temp.bili_block_proof");
    block.survivedCount++;
    assert.equal(delta("sql").proof, "unavailable");
    assert.equal(delta("sql", "other").proof, "localChange");
    delta("skip");
});

test("partial watcher installation rolls back independently of the ingest and can retry", t => {
    const { db, full, delta, bounds } = fixture(t);
    const exec = db.exec.bind(db);
    const failure = t.mock.method(db, "exec", (sql: string) => {
        if (sql.includes("CREATE TEMP TRIGGER")) {
            exec(sql.slice(0, sql.indexOf("CREATE TEMP TRIGGER")));
            throw new Error("TEMP triggers unavailable");
        }
        exec(sql);
    });
    full();
    assert.deepEqual(bounds(), [[0, 1]]);
    assert.equal(db.prepare("SELECT 1 FROM sqlite_temp_master WHERE name='bili_block_proof'").get(), undefined);
    assert.equal(delta("sql").proof, "unstamped");
    failure.mock.restore();
    assert.equal(delta("sql").proof, "unstamped");
    delta("skip");
});

test("a cross-session unique index disables certification until it is removed", t => {
    const { db, full, delta } = fixture(t);
    full();
    db.exec("CREATE UNIQUE INDEX custom_id ON blocks(block_id)");
    assert.equal(delta("sql").proof, "localChange");
    assert.equal(delta("sql").proof, "unstamped");
    db.exec("DROP INDEX custom_id");
    delta("sql");
    delta("skip");
});
