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

function fixture(t: TestContext, count: number) {
    const dir = mkdtempSync(join(tmpdir(), "bili-r7-diagnostics-"));
    const shadow = UnifiedShadow.maybeOpen(dir, { BILI_STORAGE_UNIFIED: "shadow" }, r => r as LegacySessionLike);
    assert.ok(shadow);
    const store = (shadow as unknown as { sync: UnifiedStore }).sync;
    const logs: string[] = [];
    setLogCapture((_, line) => logs.push(line));
    t.after(() => {
        setLogCapture(null);
        shadow.close();
        rmSync(dir, { recursive: true, force: true, maxRetries: 5 });
    });
    const session: LegacySessionLike = {
        id: "private-session-id", createdAt: 1, lastSeen: 2, meta: {}, stats: {},
        metadata: { pluginAgent: "dsh" },
        state: { blocks: [], messageRefs: { byRaw: {}, byRef: {} }, nextBlockId: 1, nextRunId: 1 },
        blockContents: new Map(),
        lastMessages: Array.from({ length: count }, (_, i) => ({ id: `private-msg-${i}`, role: "user", contentType: "text", text: `private-body-${i}` })),
    };
    return { shadow, store, logs, session, save: () => shadow.record(session, { lastMessages: session.lastMessages ?? [] }, undefined, { deferVerify: true }) };
}

test("full-ingest diagnostics report the plan before synchronous storage and redact identity/content", t => {
    const { save, logs, store, session } = fixture(t, 10_000);
    const read = store.ingestWatermark.bind(store);
    t.mock.method(store, "ingestWatermark", (id: string) => { read(id); return null; });
    t.mock.method(performance, "now", () => 1);
    save();
    const lines = logs.filter(line => line.includes("full-ingest-diagnostic:"));
    assert.deepEqual(lines.map(line => /phase=([\w-]+)/.exec(line)?.[1]), ["start", "planned"]);
    assert.match(lines[1], /messages=10000 rows=10000 refs=0 blocks=0 store=pending/);
    assert.ok(lines.every(line => !line.includes(session.id) && !line.includes("private-")));
    assert.ok(!logs.some(line => line.includes("slow-ingest:")));
});

test("full-ingest diagnostics stay off below threshold", t => {
    const { save, logs, store } = fixture(t, 1);
    t.mock.method(performance, "now", () => 1);
    save();
    assert.equal(logs.filter(line => line.includes("full-ingest-diagnostic:")).length, 0);
    assert.ok(store.ingestWatermark("private-session-id"));
});

test("full-ingest diagnostics stay off on the large-session delta fast path", t => {
    const { save, logs, store, session } = fixture(t, 10_000);
    t.mock.method(performance, "now", () => 1);
    save();
    session.lastMessages!.push({ id: "private-tail-id", role: "user", contentType: "text", text: "private-tail" });
    logs.length = 0;
    save();
    assert.equal(logs.filter(line => line.includes("full-ingest-diagnostic:")).length, 0);
    assert.ok(store.ingestWatermark(session.id));
});

test("planned breadcrumb remains when synchronous ingest is pending", t => {
    const { save, logs, store } = fixture(t, 10_000);
    t.mock.method(performance, "now", () => 1);
    t.mock.method(store, "ingestWatermark", () => null);
    const ingest = store.ingestSession.bind(store);
    t.mock.method(store, "ingestSession", (...args: Parameters<typeof ingest>) => {
        if (args[1]) return ingest(...args);
        throw new Error("synthetic blocked store");
    });
    save();
    assert.ok(logs.some(line => line.includes("full-ingest-diagnostic: phase=planned") && line.includes("store=pending")));
    const diagnostics = logs.filter(line => line.includes("full-ingest-diagnostic:"));
    assert.ok(diagnostics.every(line => !line.includes("private-")));
});
