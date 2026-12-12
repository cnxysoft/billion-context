import { strict as assert } from "node:assert";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { test } from "node:test";
import { defaultCountTokens, prune, type CoreMessage } from "acp-kernel";
import { SessionStore, type IdleSpillTiming } from "../src/persist.ts";
import { getSession, snapshotMessages } from "../src/session.ts";
import { rmrf } from "./tmp-rm.ts";

process.env.BILI_PERSIST_ZSTD = "0";
process.env.BILI_STORAGE_UNIFIED = "legacy";
process.env.BILI_ROLLOUT_EGRESS_PLANE = "0";
process.env.BILI_PERSIST_TAIL_TOKENS = "50";

test("idle timing follows the durable-revision gate; suffix truncation preserves exact fits and oversized survivors", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "bili-spill-marks-"));
    process.env.BILI_CONFIG_FILE = path.join(dir, "no-config.json");
    const store = new SessionStore({ dir, enabled: true, debounceMs: 0 });
    try {
        const session = getSession("spill-timing-large", { protocol: "openai", label: "test" });
        for (const texts of [["x", "文".repeat(50), ""], ["A".repeat(400), "尾".repeat(51)], ["a", "b", ""], ["a".repeat(200)], ["文".repeat(80), "1234", ""], ["x", "", "a".repeat(196)]]) {
            const raw: CoreMessage[] = texts.map((text, i) => ({ role: i % 2 ? "assistant" : "user", id: `m${i}`, contentType: "text", text }));
            const expected = [...prune(raw, session.state)];
            while (expected.length > 1 && expected.reduce((n, m) => n + defaultCountTokens(m.text ?? ""), 0) > 50) expected.shift();
            session.inFlight = 1;
            snapshotMessages(session, raw);
            session.revisionEpoch = (session.revisionEpoch ?? 0) + 1;
            const busy: IdleSpillTiming = {};
            await store.spillBetweenTurns(session, busy);
            assert.deepEqual(busy, {});
            session.inFlight = 0;
            const unproven: IdleSpillTiming = {};
            await store.spillBetweenTurns(session, unproven);
            assert.equal(unproven.folding, undefined);
            assert.equal(session.lastMessagesFolded === true, false);
            session.inFlight = 1;
            await store.writeNow(session);
            session.inFlight = 0;
            const timing: IdleSpillTiming = {};
            await store.spillBetweenTurns(session, timing);
            const marks = [timing.flushed, timing.checked, timing.folding, timing.folded, timing.dropped];
            assert.ok(marks.every((v, i) => v !== undefined && (i === 0 || v >= marks[i - 1]!)));
            assert.deepEqual(session.lastMessages, expected);
            assert.equal(session.lastMessagesFolded, true);
        }
    } finally {
        store.closeQuietly();
        rmrf(dir);
    }
});

test("writeNow: afterNextFlush waits through overlapping writes, resolves failure, and does not retain a phantom writer", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "bili-flush-barrier-"));
    const store = new SessionStore({ dir, enabled: true, debounceMs: 0 });
    const s = getSession("spill-timing-overlap", { protocol: "openai", label: "test" });
    s.inFlight = 1;
    try {
        const writer = (store as unknown as { store: { writeNow: (...args: unknown[]) => Promise<void> } }).store;
        const real = writer.writeNow.bind(writer);
        let release!: () => void;
        const gate = new Promise<void>(resolve => { release = resolve; });
        let calls = 0;
        writer.writeNow = async (...args: unknown[]) => {
            if (++calls === 2) {
                await gate;
                throw new Error("simulated late write failure");
            }
            return real(...args);
        };
        const first = store.writeNow(s);
        const second = store.writeNow(s);
        let resolved = false;
        const waiting = store.afterNextFlush(s.id).then(ok => { resolved = true; return ok; });
        await first;
        await new Promise<void>(resolve => setImmediate(resolve));
        assert.equal(resolved, false, "first write cannot prove the pending second write");
        const late = store.afterNextFlush(s.id);
        release();
        await assert.rejects(second, /simulated late write failure/);
        assert.equal(await waiting, false);
        assert.equal(await late, false);
        assert.equal(await store.afterNextFlush(s.id), true, "failed writer no longer in flight");
        await store.writeNow(s);
        assert.equal(await store.afterNextFlush(s.id), true, "successful writer no longer in flight");
    } finally {
        store.closeQuietly();
        rmrf(dir);
    }
});
