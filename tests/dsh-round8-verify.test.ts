import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { setLogCapture } from "../src/logger.ts";
import { _resetStoreForTest, _setStoreForTest, SessionStore } from "../src/persist.ts";
import { _resetSessionsForTest, acquireInFlight, getSession, releaseInFlight } from "../src/session.ts";
import type { LegacySessionLike } from "../src/storage/ingest.ts";
import { UnifiedShadow } from "../src/storage/shadow.ts";
import type { UnifiedStore } from "../src/storage/store.ts";

process.env.BILI_ROLLOUT_EGRESS_PLANE = "0";

function fixture(t: TestContext, blockCount = 0, messageCount = 1024, pluginAgent = "dsh") {
    const dir = mkdtempSync(join(tmpdir(), "bili-r8-verify-"));
    const shadow = UnifiedShadow.maybeOpen(dir, { BILI_STORAGE_UNIFIED: "shadow" }, r => r as LegacySessionLike);
    assert.ok(shadow);
    const internals = shadow as unknown as {
        sync: UnifiedStore;
        activeAsyncVerify: Map<string, unknown>;
        readyDshVerifiers: Map<string, { blocks: boolean }>;
        dshVerifyTimer: ReturnType<typeof setTimeout> | null;
    };
    const blocks: LegacySessionLike["state"]["blocks"] = Array.from({ length: blockCount }, (_, i) => ({
        blockId: `b${i + 1}`, runId: `run-${i}`, tier: 1, summary: `private summary ${i}`,
        directMessageIds: [], effectiveMessageIds: [], directBlockIds: [],
        compressedTokens: 10, createdAt: 1, survivedCount: 1, generation: "young", active: true,
    }));
    const messages: NonNullable<LegacySessionLike["lastMessages"]> = Array.from({ length: messageCount }, (_, i) => ({
        id: `private-msg-${i}`, role: "user", contentType: "text", text: `private-body-${i}`,
    }));
    const session: LegacySessionLike = {
        id: "private-history", createdAt: 1, lastSeen: 2, meta: {}, stats: {}, metadata: { pluginAgent },
        state: { blocks, messageRefs: { byRaw: {}, byRef: {} }, nextBlockId: blockCount + 1, nextRunId: blockCount + 1 },
        blockContents: new Map(blocks.map(b => [b.blockId, { one: null, full: { text: b.summary, count: 1 } }])),
        lastMessages: messages,
    };
    const logs: string[] = [];
    setLogCapture((_, line) => logs.push(line));
    _setStoreForTest(new SessionStore({ dir: join(dir, "resident"), enabled: false }));
    let closed = false;
    const close = () => {
        if (closed) return;
        closed = true;
        shadow.close();
    };
    t.after(() => {
        setLogCapture(null);
        close();
        _resetSessionsForTest();
        _resetStoreForTest();
        rmSync(dir, { recursive: true, force: true, maxRetries: 5 });
    });
    const foreground = () => {
        // A foreground request on ANOTHER session shares this event loop.
        const resident = getSession("private-foreground");
        acquireInFlight(resident);
        return () => releaseInFlight(resident);
    };
    const save = (opts = { asyncVerify: true }, raw = true) =>
        shadow.record(session, raw ? { lastMessages: messages } : undefined, undefined, opts);
    return { shadow, store: internals.sync, internals, session, messages, logs, close, foreground, save };
}

async function until(check: () => boolean) {
    const deadline = performance.now() + 6000;
    while (!check() && performance.now() < deadline) await delay(2);
    assert.ok(check());
}

test("foreground block work makes bounded progress, then resumes full pages and detects a late drift", async t => {
    const { foreground, store, shadow, save, logs, internals } = fixture(t, 21);
    const release = foreground();
    const pages: { limit: number; offset: number; at: number }[] = [];
    let headerFinished = 0;
    let elapsed = 0;
    const clock = performance.now.bind(performance);
    t.mock.method(performance, "now", () => clock() + elapsed);
    const readHeader = store.getOrphanViews.bind(store);
    t.mock.method(store, "getOrphanViews", (id: string) => {
        const views = readHeader(id);
        headerFinished = clock();
        return views;
    });
    const read = store.getBlocks.bind(store);
    t.mock.method(store, "getBlocks", (...args: Parameters<typeof read>) => {
        const opts = args[1]!;
        pages.push({ limit: opts.limit, offset: opts.offset ?? 0, at: clock() });
        const rows = read(...args);
        // Separate a slow synchronous read and compare without sleeping the loop.
        elapsed += 60;
        if (rows[0] && pages.length === 1) {
            const row = rows[0];
            const json = row.payloadJson;
            Object.defineProperty(row, "payloadJson", { get() {
                elapsed += 55;
                return json;
            } });
        }
        for (const row of rows) {
            if (row.blockId === "b21") row.summary = JSON.stringify({ text: "different summary", count: 1 });
        }
        return rows;
    });
    save();
    await until(() => Boolean(headerFinished));
    assert.equal(pages.length, 0);
    await until(() => pages.length > 0);
    assert.equal(pages[0].limit, 4);
    assert.equal(pages[0].offset, 0);
    assert.ok(pages[0].at - headerFinished >= 90);
    assert.equal(shadow.stats.verifySamples, 0);
    // Let comparison run under sustained foreground load, then release.
    await until(() => logs.some(line => line.includes("blockOp=compare foreground=busy")));
    assert.equal(pages.length, 1);
    release();
    await until(() => !internals.activeAsyncVerify.size);
    assert.deepEqual(pages.map(({ limit, offset }) => [limit, offset]), [[4, 0], [16, 4], [16, 20]]);
    assert.equal(shadow.stats.verifySamples, 1);
    assert.equal(shadow.stats.verifyDrift, 1);
    assert.equal(store.ingestWatermark("private-history"), null);
    const blockLogs = logs.filter(line => line.includes("[dsh-verify-ms] phase=blocks "));
    const took = (op: string) => {
        const line = blockLogs.find(entry => entry.endsWith(`blockOp=${op} foreground=busy`));
        return Number(/took=([\d.]+)/.exec(line ?? "")?.[1]);
    };
    assert.ok(took("read") >= 60);
    assert.ok(took("compare") >= 55);
    assert.ok(blockLogs.every(line => !line.includes("private-")));
});

test("a current DSH sample completes while the foreground request remains in flight", async t => {
    const { foreground, store, shadow, save, internals } = fixture(t, 5);
    const release = foreground();
    try {
        const reads = t.mock.method(store, "getBlocks");
        save();
        await until(() => !internals.activeAsyncVerify.size);
        assert.deepEqual(reads.mock.calls.map(({ arguments: args }) => args[1]), [
            { limit: 4, offset: 0 }, { limit: 4, offset: 4 },
        ]);
        assert.equal(shadow.stats.verifyOk, 1, shadow.stats.lastError ?? "expected a clean sample");
    } finally {
        release();
    }
});

test("closing during foreground deferral clears the scheduler without a block read or sample", async t => {
    const { foreground, store, shadow, save, close, internals, session } = fixture(t, 65, 10);
    const release = foreground();
    const reads = t.mock.method(store, "getBlocks");
    save();
    await until(() => internals.readyDshVerifiers.get(session.id)?.blocks === true);
    assert.equal(reads.mock.callCount(), 0);
    close();
    release();
    await delay(120);
    assert.equal(internals.dshVerifyTimer, null);
    assert.equal(internals.readyDshVerifiers.size, 0);
    assert.equal(internals.activeAsyncVerify.size, 0);
    assert.equal(reads.mock.callCount(), 0);
    assert.equal(shadow.stats.verifySamples, 0);
});

test("non-DSH verification keeps its normal block pages during another request", async t => {
    const { foreground, store, shadow, save, internals } = fixture(t, 33, 1024, "pi");
    const release = foreground();
    const reads = t.mock.method(store, "getBlocks");
    save();
    await until(() => !internals.activeAsyncVerify.size);
    release();
    assert.deepEqual(reads.mock.calls.map(({ arguments: args }) => args[1]), [
        { limit: 32, offset: 0 }, { limit: 32, offset: 32 },
    ]);
    assert.equal(shadow.stats.verifyOk, 1, shadow.stats.lastError ?? "expected a clean sample");
});

test("full fallback reports which existing gate fired; steady delta avoids the diagnostic", t => {
    const { session, logs, store, shadow, messages } = fixture(t, 0, 10_000);
    const save = () => shadow.record(session, { lastMessages: messages }, undefined, { deferVerify: true });
    const reasons = () => logs.filter(line => line.includes("full-ingest-diagnostic:"));
    save();
    assert.ok(reasons()[0]?.includes("fullReason=watermark-missing"));
    logs.length = 0;
    messages.push({ id: "private-append", role: "user", contentType: "text", text: "private append" });
    save();
    assert.equal(shadow.stats.deltaIngests, 1);
    assert.deepEqual(reasons(), []);

    logs.length = 0;
    const head = messages[0];
    messages[0] = { ...head, id: "private-rewritten-head" };
    save();
    assert.equal(shadow.stats.deltaIngests, 1);
    assert.match(reasons()[0] ?? "", /fullReason=delta-plan-refused/);
    assert.equal(store.getMessages(session.id)[0].msgId, "private-msg-1");
    assert.equal(store.tailSeqs(session.id)?.length, messages.length);

    logs.length = 0;
    const ingest = store.ingestSession.bind(store);
    const attempts: string[] = [];
    t.mock.method(store, "ingestSession", (...args: Parameters<typeof ingest>) => {
        attempts.push(args[1] ? "delta" : "full");
        return args[1] ? false : ingest(...args);
    });
    messages.push({ id: "private-retry", role: "user", contentType: "text", text: "private retry" });
    save();
    assert.deepEqual(attempts, ["delta", "full"]);
    assert.equal(shadow.stats.deltaIngests, 1);
    assert.equal(reasons().length, 2);
    assert.ok(reasons().every(line => line.includes("fullReason=delta-write-refused") && !line.includes("private-")));
    assert.equal(store.getMessages(session.id).at(-1)?.msgId, "private-retry");
});
