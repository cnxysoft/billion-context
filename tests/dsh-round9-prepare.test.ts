import assert from "node:assert/strict";
import test from "node:test";
import { createInitialState } from "acp-kernel";
import { detectUnannouncedHistoryRewrite, REF_FLOOR_RAW_ID, snapshotRewriteRefs, type Session } from "../src/session.ts";

test("Messages rewrite fast negative needs at least half the incoming occurrences known before processTurn", () => {
    const byRaw = createInitialState().messageRefs.byRaw;
    for (let i = 0; i < 32; i++) byRaw["old-" + i] = "m" + String(i + 1).padStart(5, "0");
    byRaw[REF_FLOOR_RAW_ID] = "m00050";
    const session = { state: { blocks: [{}] } } as unknown as Session;
    const prior = new Set(Object.keys(byRaw));
    for (const size of [9, 10, 11, 32, 65]) {
        for (let matches = 0; matches <= size; matches++) {
            const msgs = Array.from({ length: size }, (_, i) => ({ id: i < matches ? "old-" + (i % 4) : "new-" + i }));
            const ids = msgs.map(m => m.id);
            const refs = snapshotRewriteRefs(byRaw, msgs);
            assert.equal(refs === undefined, matches * 2 >= size);
            for (const rec of [undefined, { kind: "resend" as const, unmatched: 0 }, { kind: "reanchored" as const, unmatched: 1 }]) {
                const expected = detectUnannouncedHistoryRewrite(session, prior, ids, rec);
                if (refs) assert.deepEqual(detectUnannouncedHistoryRewrite(session, refs, ids, rec), expected);
                else assert.ok(!expected.detected && !expected.churnExplained);
            }
        }
    }
});

test("rewrite fallback snapshots only enumerable own ids and doesn't observe later ref assignments", () => {
    const byRaw = createInitialState().messageRefs.byRaw;
    byRaw.a = "m00001";
    Object.defineProperty(byRaw, "hidden", { value: "m00002", enumerable: false });
    const snapshot = snapshotRewriteRefs(byRaw, ["a", "hidden", "toString", "new"].map(id => ({ id })));
    byRaw.new = "m00003";
    assert.deepEqual(snapshot, new Set(["a"]));
});

test("append proof neither enumerates the historical map nor reads past the ratio gate", () => {
    const byRaw = new Proxy({ hit: "m00001" }, { ownKeys() { throw new Error("full ref enumeration"); } });
    assert.equal(snapshotRewriteRefs(byRaw, [{ id: "hit" }, { get id(): string { throw new Error("tail read"); } }]), undefined);
});
