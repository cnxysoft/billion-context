import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import type { SqliteDatabase } from "../src/storage/driver.ts";
import { planIngest, type LegacySessionLike } from "../src/storage/ingest.ts";
import { UnifiedStore } from "../src/storage/store.ts";

process.env.BILI_ROLLOUT_EGRESS_PLANE = "0";

test("full remap repairs live and retired byte-identical siblings without rescanning history", t => {
    const dir = mkdtempSync(join(tmpdir(), "bili-dsh-r7-"));
    const store = UnifiedStore.open(join(dir, "index.db"));
    t.after(() => {
        store.close();
        rmSync(dir, { recursive: true, force: true, maxRetries: 5 });
    });
    const db = (store as unknown as { db: SqliteDatabase }).db;
    const sid = "dsh-cross-wire";
    const count = 512;
    const repairs = 64;
    const media = "QUJD".repeat(700);
    const message = (i: number, wireIndex = i) => ({
        id: `msg-${i}`, role: "user" as const, contentType: "text" as const, text: `text ${i}`, wireIndex,
        ...(i < 2 ? { imageBase64: media } : {}),
    });
    const plan = (lastMessages: LegacySessionLike["lastMessages"]) => planIngest({
        id: sid, createdAt: 1, lastSeen: 2, meta: {}, stats: {}, metadata: { pluginAgent: "dsh" },
        state: { blocks: [], messageRefs: { byRaw: {}, byRef: {} }, nextBlockId: 1, nextRunId: 1 },
        blockContents: new Map(), lastMessages,
    });
    const seed = plan(Array.from({ length: count }, (_, i) => message(i)));
    const shifted = Array.from({ length: repairs }, (_, i) => message(i, i + 1));
    const siblings = plan(shifted);
    // Model an older generation with an empty identity. The same message ID
    // and new position bytes already occupy the unique triple at another seq.
    for (let i = 0; i < repairs; i++) {
        seed.messages[repairs + i] = { ...siblings.messages[i]!, seq: repairs + i, identity: "" };
    }
    assert.equal(store.ingestSession(seed, undefined, { completeLog: true }), true);
    // Seed an already-retired sibling through ingest so the media mapping
    // takes the real retirement path while all other siblings stay live.
    const retireOne = plan(Array.from({ length: count }, (_, i) => message(i)));
    for (let i = 0; i < repairs; i++) {
        retireOne.messages[repairs + i] = { ...siblings.messages[i]!, seq: repairs + i, identity: "" };
    }
    retireOne.messages.splice(repairs + 1, 1);
    retireOne.messages.pop(); // omit one genuine logical row as well as the duplicate
    retireOne.tailSeqs = retireOne.messages.map(row => row.seq);
    assert.equal(store.ingestSession(retireOne, undefined, { completeLog: true }), true);
    const readRows = () => db.prepare("SELECT seq, msg_id, content_hash, retired_at FROM messages WHERE session_id = ? ORDER BY seq").all(sid) as
        { seq: number; msg_id: string; content_hash: string; retired_at: number | null }[];
    const readCas = () => db.prepare("SELECT hash, refcount FROM content ORDER BY hash").all();
    const readMedia = () => db.prepare("SELECT seq, media_hash FROM message_media ORDER BY seq, media_hash").all();
    const before = { rows: readRows(), cas: readCas(), media: readMedia(), tail: store.tailSeqs(sid) };
    assert.equal(before.rows[repairs]!.retired_at, null);
    assert.notEqual(before.rows[repairs + 1]!.retired_at, null);
    const edited = { ...message(2 * repairs), text: "logical edit: new generation" };
    const newMessage = message(count);
    const keep = message(2 * repairs + 1, count + 1);
    const bringBack = message(count - 1, count + 2);
    const save = () => store.ingestSession(plan([...shifted, edited, keep, bringBack, newMessage]), undefined, { completeLog: true });

    db.exec(`CREATE TRIGGER r7_abort_new BEFORE INSERT ON messages WHEN NEW.msg_id = '${newMessage.id}'
        BEGIN SELECT RAISE(ABORT, 'round7 rollback'); END`);
    assert.throws(save, /round7 rollback/);
    assert.deepEqual({ rows: readRows(), cas: readCas(), media: readMedia(), tail: store.tailSeqs(sid) }, before);
    db.exec("DROP TRIGGER r7_abort_new");

    const prepare = db.prepare.bind(db);
    let historicalIdReads = 0;
    let historicalSeqReads = 0;
    t.mock.method(db, "prepare", (sql: string) => {
        const statement = prepare(sql);
        if (sql !== "SELECT seq, msg_id, identity, content_hash, retired_at, ref FROM messages WHERE session_id = ? ORDER BY seq") return statement;
        const all = statement.all.bind(statement);
        t.mock.method(statement, "all", (...args: unknown[]) => (all(...args) as { msg_id: string; seq: number }[]).map(row => {
            const { msg_id, seq } = row;
            return Object.defineProperties(row, {
                msg_id: { get() { historicalIdReads++; return msg_id; } },
                seq: { get() { historicalSeqReads++; return seq; } },
            });
        }));
        return statement;
    });
    assert.equal(save(), true);
    const rows = readRows();
    const live = rows.filter(row => row.retired_at === null);
    assert.deepEqual(live.map(row => row.seq), [...shifted.map((_, i) => i), 2 * repairs + 1, count - 1, count, count + 1]);
    assert.equal(rows.length, count - repairs + 2);
    const bySeq = new Map(rows.map(row => [row.seq, row]));
    for (let i = 0; i < repairs; i++) {
        assert.equal(bySeq.get(i)?.content_hash, siblings.messages[i]!.contentHash);
        assert.equal(bySeq.has(repairs + i), false);
    }
    assert.equal(bySeq.get(2 * repairs)?.msg_id, edited.id);
    assert.notEqual(bySeq.get(2 * repairs)?.retired_at, null);
    assert.equal(bySeq.get(count)?.msg_id, edited.id);
    assert.equal(bySeq.get(2 * repairs + 1)?.content_hash, plan([keep]).messages[0]!.contentHash);
    assert.equal(bySeq.get(count - 1)?.content_hash, plan([bringBack]).messages[0]!.contentHash);
    assert.deepEqual(store.tailSeqs(sid), [...shifted.map((_, i) => i), count, 2 * repairs + 1, count - 1, count + 1]);
    assert.deepEqual(readMedia().map(row => (row as { seq: number }).seq), [0, 1]);
    assert.deepEqual(db.prepare(`SELECT hash FROM content
        WHERE refcount <> (SELECT count(*) FROM messages WHERE content_hash = hash)
            + (SELECT count(*) FROM message_media WHERE media_hash = hash)`).all(), []);
    assert.deepEqual(db.prepare("PRAGMA foreign_key_check").all(), []);
    assert.ok(historicalIdReads > 0 && historicalIdReads <= 4 * count, `historical ID reads: ${historicalIdReads}`);
    assert.ok(historicalSeqReads > 0 && historicalSeqReads <= 10 * count, `historical seq reads: ${historicalSeqReads}`);
});
