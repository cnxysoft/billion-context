import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { openSqliteDatabase, type SqliteDatabase } from "../src/storage/driver.ts";
import { UnifiedStore, sha256Hex, type IngestSessionInput } from "../src/storage/store.ts";

function input(sessionId = "target"): IngestSessionInput {
    const orphan = JSON.stringify({
        "b-c": { one: null, full: { text: "stale orphan", count: 1 } },
        orphan: { one: null, full: { text: "retained orphan", count: 1 } },
    });
    return {
        session: {
            sessionId, createdAt: 1, updatedAt: 2, nextBlockId: 5, nextRunId: 1,
            metaJson: "{}", statsJson: "{}", metadataJson: "{}", kstateJson: "{}", tailJson: "{}",
            ccrJson: null, orphansJson: orphan,
        },
        messages: Array.from({ length: 5 }, (_, seq) => ({
            seq, msgId: `m${seq}`, ref: null, refNum: null, role: "user", kind: "message",
            content: JSON.stringify({ id: `m${seq}`, role: "user", contentType: "text", text: `source ${seq}` }),
        })),
        refs: [], deadRefs: [], ccrEntries: [], orphansJson: orphan,
        blocks: ["b-z", "b-c", "b-b", "b-a"].map((blockId, i) => {
            const summary = JSON.stringify({ text: `${sessionId} ${blockId} 海🌊\u0000`, count: 2 });
            const one = i === 3 ? null : i === 0 ? summary : JSON.stringify({ text: `one ${blockId}`, count: 1 });
            return {
                blockId, ord: i === 1 ? 0 : 1, startSeq: i, endSeq: i + 1, startRef: i + 1, endRef: i + 2,
                tier: i % 2, summary, one, summaryHash: sha256Hex(summary), oneHash: one === null ? null : sha256Hex(one),
                supersedesBlockId: i === 2 ? "b-c" : null, active: i !== 2, createdAt: 1000 + i,
                coveredHash: `coverage-${i}`, payloadJson: JSON.stringify({
                    blockId, directMessageIds: [`m${i}`, `m${i + 1}`], effectiveMessageIds: [`m${i}`, `m${i + 1}`], untouched: true,
                }),
            };
        }),
    };
}

function setup(engine: "node:sqlite" | "better-sqlite3", t: TestContext) {
    const dir = mkdtempSync(join(tmpdir(), "bili-block-join-"));
    const file = join(dir, "index.db");
    let store: UnifiedStore;
    try { store = UnifiedStore.open(file, engine); }
    catch (error) {
        rmSync(dir, { recursive: true, force: true });
        if (engine === "better-sqlite3" && String(error).includes("[storage:better-sqlite3]")) {
            t.skip(String(error));
            return;
        }
        throw error;
    }
    const writer = openSqliteDatabase(file, engine).db;
    t.after(() => { writer.close(); store.close(); rmSync(dir, { recursive: true, force: true }); });
    store.ingestSession(input());
    return { store, writer };
}

for (const engine of ["node:sqlite", "better-sqlite3"] as const) {
    test(`${engine}: complete and paginated block reads retain fields, order and null views`, (t) => {
        const fixture = setup(engine, t);
        if (!fixture) return;
        const { store } = fixture;
        const expected = input().blocks.slice().sort((a, b) => a.ord - b.ord || a.blockId.localeCompare(b.blockId));
        assert.deepEqual(store.getBlocks("target"), expected);
        for (const [limit, offset] of [[1, 0], [2, 1], [2, 3], [2, 9], [0, 0]]) {
            const page = expected.slice(offset, offset + limit);
            assert.deepEqual(store.getBlocks("target", { limit, offset }), page);
            assert.deepEqual(store.getBlockContents("target", { limit, offset }), page.map(({ blockId, summary, one }) => ({ blockId, summary, one })));
        }
    });

    test(`${engine}: identical block ids in other sessions cannot duplicate or replace results`, (t) => {
        const fixture = setup(engine, t);
        if (!fixture) return;
        const { store } = fixture;
        const before = store.getBlocks("target");
        store.ingestSession(input("other"));
        assert.deepEqual(store.getBlocks("target"), before);
        assert.equal(store.getBlocks("other").length, 4);
        assert.deepEqual(store.getBlocks("missing"), []);
        assert.deepEqual(store.getBlockContents("missing", { limit: 5 }), []);
    });

    test(`${engine}: missing CAS rows preserve empty-summary and null-one fallbacks`, (t) => {
        const fixture = setup(engine, t);
        if (!fixture) return;
        const { store, writer } = fixture;
        const target = input().blocks[1];
        // Ruling 7439-2: fresh ingests are self-contained (summary_bytes stamped) and
        // readers prefer those inline bytes — null the inline copy so this test still
        // exercises the legacy (NULL inline) content-table fallback it was written for.
        writer.prepare("UPDATE blocks SET summary_bytes = NULL WHERE session_id = ? AND block_id = ?").run("target", target.blockId);
        writer.exec("PRAGMA foreign_keys=OFF");
        writer.prepare("DELETE FROM content WHERE hash IN (?, ?)").run(target.summaryHash!, target.oneHash!);
        const full = store.getBlocks("target")[0];
        assert.equal(full.blockId, target.blockId);
        assert.equal(full.summary, "");
        assert.equal(full.one, null);
        assert.equal(full.summaryHash, target.summaryHash);
        assert.equal(full.oneHash, target.oneHash);
        assert.deepEqual(store.getBlockContents("target", { limit: 1 }), [{ blockId: target.blockId, summary: "", one: null }]);
        assert.equal(store.getBlocks("target").length, 4);
    });

    test(`${engine}: raw invalid UTF-8 and zero-byte CAS payloads decode exactly as before`, (t) => {
        const fixture = setup(engine, t);
        if (!fixture) return;
        const { store, writer } = fixture;
        const target = input().blocks[1];
        // Ruling 7439-2: readers prefer the self-contained inline bytes — null this
        // fresh row's copy so the raw content-table decode contract is what is tested.
        writer.prepare("UPDATE blocks SET summary_bytes = NULL WHERE session_id = ? AND block_id = ?").run("target", target.blockId);
        const bytes = Buffer.from([0x66, 0x80, 0x00, 0x6f]);
        writer.prepare("UPDATE content SET bytes = ?, byte_len = ? WHERE hash = ?").run(bytes, bytes.length, target.summaryHash!);
        writer.prepare("UPDATE content SET bytes = ?, byte_len = 0 WHERE hash = ?").run(Buffer.alloc(0), target.oneHash!);
        const expected = { blockId: target.blockId, summary: bytes.toString("utf8"), one: "" };
        const { blockId, summary, one } = store.getBlocks("target")[0];
        assert.deepEqual({ blockId, summary, one }, expected);
        assert.deepEqual(store.getBlockContents("target", { limit: 1 }), [expected]);
    });
}

for (const engine of ["node:sqlite", "better-sqlite3"] as const) {
    test(`${engine}: large coverage resolves live generations when the bounded scan completes or overflows`, (t) => {
        const fixture = setup(engine, t);
        if (!fixture) return;
        const { store, writer } = fixture;
        const db = (store as unknown as { db: SqliteDatabase }).db;
        const prepare = db.prepare.bind(db);
        const sql: string[] = [];
        t.mock.method(db, "prepare", (q: string) => {
            sql.push(q);
            return prepare(q);
        });
        const scanned = () => sql.some(q => q.startsWith("SELECT msg_id, seq FROM messages WHERE session_id = ? AND retired_at IS NULL ORDER BY seq LIMIT"));
        const probed = () => sql.some(q => q.includes("FROM messages WHERE session_id = ? LIMIT 1 OFFSET ?"));
        const plan = input();
        const block = plan.blocks[0];
        const ids = ["m0", "m2", ...Array.from({ length: 8192 }, (_, i) => `missing-${i}`)];
        block.payloadJson = JSON.stringify({ blockId: block.blockId, directMessageIds: ["later"], effectiveMessageIds: ids });
        const insert = writer.prepare(`INSERT INTO messages (session_id, seq, msg_id, role, kind, content_hash, retired_at)
            SELECT session_id, ?, ?, role, kind, content_hash, ? FROM messages WHERE session_id = ? AND seq = ?`);
        insert.run(6, "m2", null, "target", 3);
        insert.run(7, "m2", 1, "target", 4);
        insert.run(8, "uncovered", null, "target", 4);
        insert.run(9, "later", null, "target", 4);
        store.ingestSession({ ...plan, messages: [], blocks: [block] });
        const bounds = () => store.getBlocks("target").map(({ startSeq, endSeq }) => [startSeq, endSeq]);
        assert.deepEqual(bounds(), [[0, 9]]);
        assert.ok(scanned() && probed());

        writer.prepare(`WITH RECURSIVE filler(seq) AS (
            SELECT 10 UNION ALL SELECT seq + 1 FROM filler WHERE seq < 16410
        ) INSERT INTO messages (session_id, seq, msg_id, role, kind, content_hash)
            SELECT session_id, filler.seq, 'uncovered-' || filler.seq, role, kind, content_hash
            FROM filler CROSS JOIN messages WHERE session_id = ? AND messages.seq = 0`).run("target");
        writer.prepare("UPDATE messages SET seq = ? WHERE session_id = ? AND msg_id = ?").run(100_000, "target", "later");
        writer.prepare("UPDATE messages SET retired_at = 1 WHERE session_id = ? AND seq BETWEEN 10 AND 16410").run("target");
        sql.length = 0;
        store.ingestSession({ ...plan, messages: [], blocks: [block] });
        assert.deepEqual(bounds(), [[0, 100_000]]);
        assert.ok(probed() && !scanned(), "tombstones count toward the cap without materializing the overflow page");
        assert.ok(sql.some(q => q.includes("FROM messages WHERE session_id = ? AND msg_id IN")));

        writer.prepare("UPDATE messages SET retired_at = ? WHERE session_id = ? AND msg_id = ?").run(1, "target", "later");
        store.ingestSession({ ...plan, messages: [], blocks: [block] });
        assert.deepEqual(bounds(), [[0, 6]]);
    });
}
