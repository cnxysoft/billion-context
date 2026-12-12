import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import type { CoreMessage } from "acp-kernel";
import { setLogCapture } from "../src/logger.ts";
import { ingestSerializations, type LegacySessionLike } from "../src/storage/ingest.ts";
import { UnifiedShadow } from "../src/storage/shadow.ts";
import type { UnifiedStore } from "../src/storage/store.ts";

process.env.BILI_ROLLOUT_EGRESS_PLANE = "0";

function fixture(t: TestContext) {
    const dir = mkdtempSync(join(tmpdir(), "bili-dsh-ingest-"));
    const shadow = UnifiedShadow.maybeOpen(dir, { BILI_STORAGE_UNIFIED: "shadow" }, r => r as LegacySessionLike);
    assert.ok(shadow);
    const store = (shadow as unknown as { sync: UnifiedStore }).sync;
    const warnings: string[] = [];
    setLogCapture((level, line) => {
        if (level === "warn" && line.includes("slow-ingest:")) warnings.push(line);
    });
    t.after(() => {
        setLogCapture(null);
        shadow.close();
        rmSync(dir, { recursive: true, force: true, maxRetries: 5 });
    });
    const clock = { now: 0, plan: 0, write: 0, failDelta: 0 };
    t.mock.method(performance, "now", () => clock.now);
    const wal = t.mock.method(store, "walDiagnosticsSuffix", () => ", 1 MiB WAL");
    const ingest = store.ingestSession.bind(store);
    t.mock.method(store, "ingestSession", (...args: Parameters<typeof ingest>) => {
        if (args[1] && clock.failDelta) {
            clock.now += clock.failDelta;
            throw new Error("private-failure");
        }
        clock.now += clock.write;
        const applied = ingest(...args);
        Object.defineProperty(args[0].session, "metadataJson", {
            get() { throw new Error("diagnostics must not hydrate the cache ledger"); },
        });
        return applied;
    });
    const messages: CoreMessage[] = Array.from({ length: 5 }, (_, i) => ({
        id: `private-msg-${i}`, role: "user", contentType: "text", text: `private-body-${i}`,
    }));
    const session: LegacySessionLike = {
        id: "dsh-correlator", createdAt: 1, lastSeen: 2,
        meta: { toJSON() { clock.now += clock.plan; return { title: "private-title" }; } },
        stats: {}, metadata: { pluginAgent: "dsh", cacheLedger: { lines: ["private-line"] } },
        state: { blocks: [], messageRefs: { byRaw: {}, byRef: {} }, nextBlockId: 1, nextRunId: 1 },
        blockContents: new Map(),
    };
    const save = (tail: CoreMessage[], raw = true) => {
        shadow.record({ ...session, lastMessages: tail }, raw ? { lastMessages: tail } : undefined, undefined, { deferVerify: true });
        assert.equal(shadow.stats.lastError, null);
    };
    save(messages.slice(0, 3));
    return { save, messages, warnings, clock, wal, store, shadow, session };
}

test("slow-ingest: sync delta splits trust, watermark, probes, plan and transaction without touching the prefix or lazy JSON", (t) => {
    const { save, messages, warnings, clock, store, shadow, session } = fixture(t);
    const prime = store.primeIngestTrust.bind(store);
    const mark = store.ingestWatermark.bind(store);
    const head = store.headRowMsgId.bind(store);
    t.mock.method(store, "primeIngestTrust", (id: string) => { clock.now += 10; return prime(id); });
    t.mock.method(store, "ingestWatermark", (id: string) => { clock.now += 20; return mark(id); });
    t.mock.method(store, "headRowMsgId", (id: string, seq: number) => { clock.now += 30; return head(id, seq); });
    clock.plan = 140;
    clock.write = 400;
    const tail = messages.slice(0, 4);
    Object.defineProperty(tail, 1, { get() { throw new Error("unexpected prefix scan"); } });
    const before = ingestSerializations.count;
    save(tail);
    assert.equal(ingestSerializations.count - before, 2);
    assert.equal(shadow.stats.deltaIngests, 1);
    assert.deepEqual(store.tailSeqs(session.id), [0, 1, 2, 3]);
    assert.equal(warnings.length, 1);
    const [line] = warnings;
    assert.match(line, /^\[storage\] slow-ingest: dsh-correlator path=delta took=600ms, 1 MiB WAL /);
    assert.match(line, /trustMs=10 watermarkMs=20 probeMs=30 deltaPlanMs=140 deltaWriteMs=400/);
    assert.match(line, /raw=1 trusted=3 tail=4 snapshot=0 planRows=1 refs=0 blocks=0 ccr=0 ledgerLines=1 slimMetaChars=\d+/);
    assert.doesNotMatch(line, /private-|reanchor\w+Ms|full\w+Ms/);
});

test("slow-ingest: threshold stays strict and WAL diagnostics stay off the fast path", (t) => {
    const { save, messages, warnings, clock, wal } = fixture(t);
    clock.write = 500;
    save(messages);
    assert.equal(warnings.length, 0);
    assert.equal(wal.mock.callCount(), 0);
    clock.write = 501;
    save(messages);
    assert.equal(warnings.length, 1);
    assert.match(warnings[0], /path=delta took=501ms, .*deltaWriteMs=501 .*planRows=0/);
    assert.equal(wal.mock.callCount(), 1);
});

test("slow-ingest: window re-anchor stays a delta, with its own plan and write times", (t) => {
    const { save, messages, warnings, clock, store, shadow, session } = fixture(t);
    clock.plan = 200;
    clock.write = 450;
    save(messages.slice(2), false);
    assert.equal(shadow.stats.deltaIngests, 1);
    assert.deepEqual(store.tailSeqs(session.id), [2, 3, 4]);
    assert.match(warnings[0], /path=delta took=650ms, .*deltaPlanMs=0 reanchorPlanMs=200 reanchorWriteMs=450 raw=0 trusted=3 tail=3 snapshot=0 planRows=3/);
    assert.doesNotMatch(warnings[0], /deltaWriteMs|full\w+Ms/);
});

test("slow-ingest: a throwing delta retains its elapsed time separately from the full retry", (t) => {
    const { save, messages, warnings, clock, store, shadow, session } = fixture(t);
    clock.plan = 50;
    clock.write = 70;
    clock.failDelta = 380;
    save(messages);
    assert.equal(shadow.stats.deltaIngests, 0);
    assert.equal(shadow.stats.ingests, 2);
    assert.deepEqual(store.tailSeqs(session.id), [0, 1, 2, 3, 4]);
    assert.match(warnings[0], /path=full took=550ms, .*deltaPlanMs=50 deltaWriteMs=380 fullPlanMs=50 fullWriteMs=70 .*planRows=5/);
    assert.doesNotMatch(warnings[0], /private-/);
});
