import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setLogCapture } from "../src/logger.ts";
import type { LegacySessionLike } from "../src/storage/ingest.ts";
import { UnifiedShadow } from "../src/storage/shadow.ts";
import type { UnifiedStore } from "../src/storage/store.ts";

process.env.BILI_ROLLOUT_EGRESS_PLANE = "0";

function fixture(t: TestContext) {
    const dir = mkdtempSync(join(tmpdir(), "bili-r6-verify-"));
    const shadow = UnifiedShadow.maybeOpen(dir, { BILI_STORAGE_UNIFIED: "shadow" }, r => r as LegacySessionLike);
    assert.ok(shadow);
    const { sync: store, activeAsyncVerify: jobs } = shadow as unknown as { sync: UnifiedStore; activeAsyncVerify: Map<string, unknown> };
    const view: LegacySessionLike = {
        id: "private-a", createdAt: 1, lastSeen: 2, meta: {}, stats: {}, metadata: { pluginAgent: "dsh" },
        state: { blocks: [], messageRefs: { byRaw: { ghost: "m00001", protected: "BLOCKED" }, byRef: { m00001: "ghost" } }, nextBlockId: 1, nextRunId: 1 },
        blockContents: new Map(), lastMessagesFolded: false,
        lastMessages: Array.from({ length: 1024 }, (_, i) => ({ id: `src-${i}`, role: "user", contentType: "text", text: `private-${i}` })),
    };
    const logs: string[] = [];
    setLogCapture((_, msg) => { logs.push(msg); });
    t.after(() => {
        setLogCapture(null);
        shadow.close();
        rmSync(dir, { recursive: true, force: true, maxRetries: 5 });
    });
    const verify = (isStale?: () => boolean, session = view) => {
        shadow.record(session, undefined, undefined, { asyncVerify: true, isStale });
    };
    async function settled() {
        const deadline = process.hrtime.bigint() + 6_000_000_000n;
        while (jobs.size && process.hrtime.bigint() < deadline) await new Promise(resolve => setTimeout(resolve, 5));
        assert.equal(jobs.size, 0);
    }
    return { shadow, store, view, verify, settled, logs };
}

test("long DSH jobs alternate across real turns, including all four header side reads", async t => {
    const { shadow, store, view, verify, settled } = fixture(t);
    const stages: string[] = [];
    for (const key of ["getSessionRow", "getRefs", "getDeadRefs", "getCcrEntries", "getStateFields", "getOrphanViews"] as const) {
        const read = store[key].bind(store);
        t.mock.method(store, key, (id: string) => {
            stages.push(`${key}:${id}`);
            setImmediate(() => stages.push("poll"));
            return read(id);
        });
    }
    verify();
    verify(undefined, { ...view, id: "private-b" });
    await settled();
    assert.equal(shadow.stats.verifyOk, 2, shadow.stats.lastError ?? "clean samples expected");
    assert.deepEqual(stages, ["getSessionRow", "getRefs", "getDeadRefs", "getCcrEntries", "getStateFields", "getOrphanViews"]
        .flatMap(k => [`${k}:private-a`, "poll", `${k}:private-b`, "poll"]));
});

test("queue and slice timestamps follow wall-clock jumps; elapsed time remains monotonic", async t => {
    const { store, verify, settled, logs, shadow } = fixture(t);
    let wall = 1_700_000_000_000;
    let tick = 20;
    t.mock.method(Date, "now", () => wall);
    t.mock.method(performance, "now", () => tick);
    const read = store.getSessionRow.bind(store);
    t.mock.method(store, "getSessionRow", (id: string) => {
        wall -= 90_000;
        tick += 12.5;
        return read(id);
    });
    verify();
    wall += 30_000;
    await settled();
    assert.equal(shadow.stats.verifyOk, 1);
    const samples = logs.filter(s => s.includes("[dsh-verify-ms]"));
    assert.match(samples[0], /phase=session queuedAtMs=1700000000000 sliceAtMs=1700000030000 took=12\.5/);
    assert.match(samples[1], /phase=refs queuedAtMs=1700000000000 sliceAtMs=1699999940000 took=0\.0/);
    assert.ok(samples.every(s => !s.includes("private-")));
});

test("expired finish slice publishes no partial drift or sample; pending save checks both message legs", async t => {
    const { store, view, verify, settled, shadow, logs } = fixture(t);
    const messages = view.lastMessages!;
    view.pluginSnapshot = [messages[1000], messages[3], messages[1000]];
    const read = store.getMessages.bind(store);
    t.mock.method(store, "getMessages", (...args: Parameters<typeof read>) => {
        const rows = read(...args);
        for (const row of rows) if (row.msgId === "src-1000") row.content = JSON.stringify({ ...JSON.parse(row.content), text: "changed" });
        return rows;
    });
    let armed = false, stale = false, lateReads = 0, elapsed = 0;
    const clock = performance.now.bind(performance);
    t.mock.method(performance, "now", () => clock() + elapsed);
    for (const i of [65, 900]) {
        Object.defineProperty(messages[i], "text", { enumerable: true, get() {
            if (armed && i === 65) {
                elapsed += 20;
                queueMicrotask(() => { stale = true; });
            }
            if (armed && i === 900) lateReads++;
            return `private-${i}`;
        } });
    }
    verify(() => stale);
    armed = true;
    await settled();
    assert.ok(stale);
    assert.equal(lateReads, 0);
    assert.equal(shadow.stats.verifySamples, 0);
    assert.equal(shadow.stats.lastError, null);
    assert.ok(store.ingestWatermark(view.id));
    armed = false;
    verify();
    await settled();
    assert.equal(shadow.stats.verifySamples, 1);
    assert.equal(shadow.stats.verifyDrift, 1);
    assert.equal(store.ingestWatermark(view.id), null);
    assert.ok(logs.some(s => s.includes("lastMessages,pluginSnapshot") && s.includes("tail slot 1000")));
});

for (const change of ["canonical", "ledger", "refs"] as const) {
    test(`header equality checks late ledger and inverse ref entries: ${change}`, async t => {
        const { view, store, shadow, verify, settled, logs } = fixture(t);
        const lines = Array.from({ length: 193 }, (_, i) => ({ n: i, at: 1_700_000_000_000 }));
        view.metadata.cacheLedger = { lines };
        const read = store.getSessionRow.bind(store);
        t.mock.method(store, "getSessionRow", (id: string) => {
            const row = read(id)!;
            const metadata = JSON.parse(row.metadataJson);
            if (change === "ledger") metadata.cacheLedger.lines[191].n++;
            if (change === "canonical") metadata.cacheLedger.lines[191].at++;
            return { ...row, metadataJson: JSON.stringify(metadata) };
        });
        if (change === "refs") view.state.messageRefs.byRef.m00001 = "not-ghost";
        verify();
        await settled();
        assert.equal(shadow.stats.verifyOk, Number(change === "canonical"), shadow.stats.lastError ?? change);
        assert.equal(shadow.stats.verifyDrift, Number(change !== "canonical"));
        if (change !== "canonical") assert.ok(logs.some(s => s.includes(change === "refs" ? "state: messageRefs" : "diverged: metadata")));
    });
}

test("superseded header failure cannot delete a replacement job", async t => {
    const { store, verify, settled, shadow } = fixture(t);
    t.mock.method(store, "getCcrEntries", () => {
        verify();
        throw new Error("obsolete reader");
    }, { times: 1 });
    verify();
    await settled();
    assert.equal(shadow.stats.ingests, 2);
    assert.equal(shadow.stats.verifySamples, 1);
    assert.equal(shadow.stats.verifyOk, 1);
    assert.equal(shadow.stats.lastError, null);
});

for (const failure of ["stale predicate", "state read"] as const) {
    test(`a throwing ${failure} does not disable storage or strand the next job`, async t => {
        const { store, view, verify, settled, shadow } = fixture(t);
        const fail = () => { throw new Error("synthetic failure"); };
        if (failure === "state read") t.mock.method(store, "getStateFields", fail, { times: 1 });
        verify(failure === "stale predicate" ? fail : undefined);
        verify(undefined, { ...view, id: "private-other" });
        await settled();
        assert.match(shadow.stats.lastError ?? "", /synthetic failure.*phase=verify-sample/);
        assert.equal(shadow.stats.disabled, false);
        assert.equal(shadow.stats.verifySamples, 1);
        assert.equal(shadow.stats.verifyOk, 1);
    });
}

test("slow block read yields before decoding; remove discards the pending page", async t => {
    const { store, view, verify, settled, shadow } = fixture(t);
    let elapsed = 0, decoded = false, removed = false;
    const clock = performance.now.bind(performance);
    t.mock.method(performance, "now", () => clock() + elapsed);
    const read = store.getBlocks.bind(store);
    t.mock.method(store, "getBlocks", (...args: Parameters<typeof read>) => {
        const rows = read(...args);
        elapsed += 20;
        queueMicrotask(() => {
            shadow.remove(view.id);
            removed = true;
        });
        return [...rows, { get payloadJson() { decoded = true; throw new Error("cancelled page"); } }];
    });
    verify();
    await settled();
    assert.ok(removed);
    assert.equal(decoded, false);
    assert.equal(shadow.stats.verifySamples, 0);
    assert.equal(shadow.stats.lastError, null);
});

test("close cancels both queued and resumed jobs before the next side read", async t => {
    const { store, view, verify, settled, shadow } = fixture(t);
    const fields = t.mock.method(store, "getStateFields");
    const read = store.getCcrEntries.bind(store);
    let closed = false;
    t.mock.method(store, "getCcrEntries", (id: string) => {
        queueMicrotask(() => {
            shadow.close();
            closed = true;
        });
        return read(id);
    });
    verify();
    verify(undefined, { ...view, id: "private-b" });
    await settled();
    assert.ok(closed);
    assert.equal(fields.mock.callCount(), 0);
    assert.equal(shadow.stats.verifySamples, 0);
    assert.equal(shadow.stats.lastError, null);
});
