import assert from "node:assert/strict";
import test from "node:test";
import type { CoreMessage } from "acp-kernel";
import { _resetStoreForTest, _setStoreForTest, SessionStore } from "../src/persist.ts";
import { rememberPluginMessages } from "../src/plugin.ts";
import { _resetSessionsForTest, getSession, type Session } from "../src/session.ts";

const previousCap = process.env.BILI_PUBLIC_SNAPSHOT_CAP_BYTES;
test.before(() => _setStoreForTest(new SessionStore({ enabled: false })));
test.afterEach(() => {
    _resetSessionsForTest();
    if (previousCap === undefined) delete process.env.BILI_PUBLIC_SNAPSHOT_CAP_BYTES;
    else process.env.BILI_PUBLIC_SNAPSHOT_CAP_BYTES = previousCap;
});
test.after(() => _resetStoreForTest());

function message(text: string, id = "m0"): CoreMessage {
    return { id, role: "user", contentType: "text", text };
}

function plugin() {
    const session = getSession("round4-snapshot");
    session.metadata.pluginAgent = "dsh";
    return session;
}

function remember(session: Session, original: CoreMessage[], cap: number) {
    process.env.BILI_PUBLIC_SNAPSHOT_CAP_BYTES = String(cap);
    rememberPluginMessages(session.id, original, original);
}

function assertDropped(session: Session) {
    assert.equal(session.metadata.publicSnapshotCapped, true);
    assert.equal(session.pluginSnapshot, undefined);
    assert.equal(session.metadata.publicSnapshotBytes, undefined);
}

test("capped snapshots recover at equality, with a higher cap, or with the original zero-cap behavior", () => {
    const s = plugin();
    const rows = [message("text"), message("second", "m1")];
    const exact = JSON.stringify(rows).length;
    for (const cap of [exact, exact + 1, 0]) {
        remember(s, rows, exact - 1);
        assertDropped(s);
        remember(s, rows, exact - 1);
        assertDropped(s);
        remember(s, rows, cap);
        assert.equal(s.metadata.publicSnapshotCapped, undefined);
        assert.equal(s.metadata.publicSnapshotBytes, exact);
        assert.deepEqual(s.pluginSnapshot, rows);
        assert.notEqual(s.pluginSnapshot?.[0], rows[0]);
    }
});

test("in-place shrink under identical ids, array and objects recovers the current view and resumes CoW", () => {
    const s = plugin();
    const block = { data: "x".repeat(4096) };
    const first = { ...message("a".repeat(4096)), raw: [block] };
    const rows: CoreMessage[] = [first, message("tail", "m1")];
    remember(s, rows, 512);
    first.text = "short";
    remember(s, rows, 512);
    assertDropped(s);
    block.data = "small";
    remember(s, rows, 512);
    const recovered = s.pluginSnapshot;
    assert.deepEqual(recovered, rows);
    assert.equal(s.metadata.publicSnapshotBytes, JSON.stringify(rows).length);
    rows.push(message("extension", "m2"));
    remember(s, rows, 512);
    assert.equal(s.pluginSnapshot, recovered);
    assert.equal(s.metadata.publicSnapshotBytes, JSON.stringify(rows).length);
    block.data = "mutated";
    assert.deepEqual(recovered?.[0], { ...first, raw: [{ data: "small" }] });
});

test("UTF-16 boundaries match the exact serializer for escaped strings, omitted keys and nested data", () => {
    const s = plugin();
    // These dense data-only fixtures serialize to the same length in any key order.
    for (const text of ["汉字🙂", "\ud800\ud800", "\u0000\n\t\"\\".repeat(50), ""]) {
        const row = { ...message(text), ["omitted".repeat(100)]: undefined,
            nested: [{ 'key"\n': text }, null, 0, true, -1.25, false, []] };
        Object.defineProperty(row, "hidden", { value: "x".repeat(4096) });
        const rows = [row];
        const exact = JSON.stringify(rows).length;
        if (text === "汉字🙂") assert.ok(Buffer.byteLength(JSON.stringify(rows)) > exact);
        remember(s, rows, 1);
        remember(s, rows, exact - 1);
        assertDropped(s);
        remember(s, rows, exact);
        assert.equal(s.metadata.publicSnapshotBytes, exact);
        assert.deepEqual(s.pluginSnapshot, rows);
    }
});

test("a later getter can shrink an earlier field during stableJson's filter pass", () => {
    const s = plugin();
    const row = message("x".repeat(1024));
    const rows = [row];
    remember(s, rows, 128);
    assertDropped(s);
    let reads = 0;
    Object.defineProperty(row, "rewrite", { enumerable: true, get() {
        reads++;
        row.text = "short";
        return undefined;
    } });
    remember(s, rows, 128);
    assert.equal(reads, 2, "only the exact serializer and clone may invoke the getter");
    assert.deepEqual(s.pluginSnapshot, [{ ...message("short"), rewrite: undefined }]);
    assert.equal(s.metadata.publicSnapshotBytes, JSON.stringify([message("short")]).length);
});

test("sparse nested arrays use stableJson's empty slots, not JSON nulls or inherited size estimates", () => {
    const s = plugin();
    const rows = [{ ...message(""), sparse: new Array(4) }];
    const exact = JSON.stringify(rows).replace("[null,null,null,null]", "[,,,]").length;
    remember(s, rows, 1);
    remember(s, rows, exact);
    assert.equal(s.metadata.publicSnapshotBytes, exact);
    assert.deepEqual(s.pluginSnapshot, rows);
});

test("proxies and overly deep payloads fall back without probing getters", () => {
    const s = plugin();
    remember(s, [message("seed")], 1);
    let deep: unknown = "x".repeat(1024);
    for (let i = 0; i < 24; i++) deep = [deep];
    for (const payload of [new Proxy({ data: "x".repeat(1024) }, {}), deep]) {
        let reads = 0;
        const rows = [{ ...message(""), payload }, { ...message("", "m1"), get probe() { reads++; return true; } }];
        remember(s, rows, 512);
        assertDropped(s);
        assert.equal(reads, 2, "only stableJson's filter and value passes should read the tail");
    }
});

test("54,500 messages: nested image data proves a repeat drop before the tail; wire evidence still advances", () => {
    const s = plugin();
    const cap = 100 * 1024 * 1024;
    remember(s, [message("seed")], 1);
    assertDropped(s);
    const text = "x".repeat(800);
    const data = "A".repeat(512 * 1024);
    const rows = Array.from({ length: 54_500 }, (_, i) => {
        const row = message(text, `m${i}`);
        return i % 400 === 0 ? { ...row, parts: [{ type: "image", source: { data } }] } : row;
    });
    let reads = 0;
    Object.defineProperty(rows.at(-1)!, "probe", { enumerable: true, get() { reads++; return "tail"; } });
    const epoch = s.revisionEpoch ?? 0;
    process.env.BILI_PUBLIC_SNAPSHOT_CAP_BYTES = String(cap);
    const processed = [message("new view")];
    rememberPluginMessages(s.id, processed, rows, undefined, { wireHash: "next", textComparable: false });
    assertDropped(s);
    assert.equal(reads, 0, "full serialization would have read the last row");
    assert.equal(s.transient?.pluginMessages?.original, rows);
    assert.equal(s.transient?.pluginMessages?.processed, processed);
    assert.equal(s.metadata.publicSnapshotWireHash, "next");
    assert.equal(s.metadata.publicSnapshotTextComparable, false);
    assert.equal(s.revisionEpoch, epoch + 1);
});
