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

function fixture(t: TestContext, agent: string, n: number) {
    const dir = mkdtempSync(join(tmpdir(), "bili-round5-verify-"));
    const shadow = UnifiedShadow.maybeOpen(dir, { BILI_STORAGE_UNIFIED: "shadow" }, r => r as LegacySessionLike);
    assert.ok(shadow);
    const store = (shadow as unknown as { sync: UnifiedStore }).sync;
    const view: LegacySessionLike = {
        id: "private-session", createdAt: 1, lastSeen: 2, meta: {}, stats: {}, metadata: { pluginAgent: agent },
        state: { blocks: [], messageRefs: { byRaw: { ghost: "m00001" }, byRef: { m00001: "ghost" } }, nextBlockId: 1, nextRunId: 1 },
        blockContents: new Map(), lastMessagesFolded: false,
        lastMessages: Array.from({ length: n }, (_, i) => ({ id: `private-source-${i}`, role: "user", contentType: "text", text: `private-message-${i}` })),
    };
    const logs: string[] = [];
    setLogCapture((_, msg) => { if (msg.includes("[dsh-verify-ms]")) logs.push(msg); });
    t.after(() => {
        setLogCapture(null);
        shadow.close();
        rmSync(dir, { recursive: true, force: true, maxRetries: 5 });
    });
    const verify = (isStale?: () => boolean) => shadow.record(view, undefined, undefined, { asyncVerify: true, isStale });
    const settled = async (drift = false) => {
        const jobs = (shadow as unknown as { activeAsyncVerify: Map<string, unknown> }).activeAsyncVerify;
        const deadline = performance.now() + 5000;
        while (jobs.has(view.id) && performance.now() < deadline) await new Promise(resolve => setTimeout(resolve, 5));
        assert.equal(jobs.has(view.id), false);
        if (drift) assert.match(shadow.stats.lastError ?? "", /digest drift/);
        else assert.equal(shadow.stats.lastError, null);
    };
    return { store, shadow, verify, settled, logs };
}

for (const [agent, count, split] of [["dsh", 1024, true], ["dsh", 1023, false], ["pi", 1024, false]] as const) {
    test(`async header ${agent}/${count}: split=${split}; intact verification`, { timeout: 6000 }, async t => {
        const { store, shadow, verify, settled, logs } = fixture(t, agent, count);
        const stages: string[] = [];
        for (const key of ["getSessionRow", "getRefs", "getDeadRefs"] as const) {
            const read = store[key].bind(store);
            t.mock.method(store, key, (id: string) => {
                stages.push(key);
                queueMicrotask(() => stages.push(`after:${key}`));
                return read(id);
            });
        }
        verify();
        assert.equal(shadow.stats.verifySamples, 0);
        await settled();
        assert.equal(shadow.stats.verifyOk, 1);
        assert.equal(shadow.stats.verifyDrift, 0);
        const at = stages.indexOf("getSessionRow");
        assert.ok(at >= 0);
        assert.equal(stages.indexOf("after:getSessionRow") < stages.indexOf("getRefs"), split);
        assert.equal(stages.indexOf("after:getRefs") < stages.indexOf("getDeadRefs"), split);
        assert.deepEqual(logs.slice(0, 3).map(s => /phase=(\w+)/.exec(s)?.[1]), split ? ["session", "refs", "header"] : []);
        assert.ok(logs.every(s => !s.includes("private-") && /sliceAtMs=\d+ took=\d+\.\d/.test(s)));
    });
}

test("stale between DSH header reads: no stale ref scan; next save still detects drift", { timeout: 6000 }, async t => {
    const { store, shadow, verify, settled } = fixture(t, "dsh", 1024);
    let stale = false;
    const getSession = store.getSessionRow.bind(store);
    t.mock.method(store, "getSessionRow", (id: string) => {
        queueMicrotask(() => { stale = true; });
        return getSession(id);
    });
    const refs = t.mock.method(store, "getRefs", () => []);
    verify(() => stale);
    await settled();
    assert.ok(stale);
    assert.equal(refs.mock.callCount(), 0);
    assert.equal(shadow.stats.verifySamples, 0);
    verify();
    await settled(true);
    assert.equal(refs.mock.callCount(), 1);
    assert.equal(shadow.stats.verifyDrift, 1);
    assert.equal(shadow.stats.verifyOk, 0);
});
