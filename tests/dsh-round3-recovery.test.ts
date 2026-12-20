import assert from "node:assert/strict";
import { test } from "node:test";
import type { CoreMessage } from "acp-kernel";
import {
    type ReconcileOptions, hasCleanFoldReconcileWitness, planReconciliation, positionalFingerprint,
    positionalFingerprintWorkCount, reconcileFoldCoverage, resetPositionalFingerprintWork,
} from "../src/fold-reconcile.ts";
import { foldMaxOrder } from "../src/knobs.ts";
import type { Session } from "../src/session.ts";

function msg(i: number): CoreMessage {
    return { id: `r3-${i}`, role: "user", contentType: "text", text: `message number ${i}` };
}

function fixture(n: number) {
    const wire = Array.from({ length: 40 }, (_, i) => msg(i));
    const ids = wire.map(m => m.id);
    const missing = Array.from({ length: n }, (_, i) => `lost-${i}`);
    const covered = [...ids.slice(0, 24), ...missing];
    const session = {
        id: "r3", metadata: { pluginAgent: "dsh", foldDriftStreak: 1, foldAnchorOrder: ids,
            foldEpisodeOrder: [...ids.slice(0, 5), ...missing, ...ids.slice(5)] },
        state: { blocks: [{ active: true, blockId: "b1", effectiveMessageIds: covered, directMessageIds: covered.slice() }] },
    } as unknown as Session;
    const diagnostics: NonNullable<ReconcileOptions["diagnostics"]> = {};
    function step(storedRowLookup: ReconcileOptions["storedRowLookup"]) {
        wire.push(msg(wire.length));
        return reconcileFoldCoverage(session, wire, { mode: "repair", pureAppendTail: 1, diagnostics, storedRowLookup });
    }
    return { session, wire, missing, diagnostics, step };
}

const carrier = JSON.stringify({ role: "user", contentType: "text", text: "Current runtime context: window 200000 tokens" });

test("37,093 losses: backfill every id, retry off-window images, and read the final carrier before arming", () => {
    const { session, wire, missing, diagnostics: d, step } = fixture(37_093);
    // One possible 8 x 9 + 3 call trace: 90 historical images, not 10 reads of the whole set.
    const images = new Set(missing.slice(0, 90));
    const seen = new Set<string>();
    const last = missing.at(-1)!;
    for (let i = 0; i < 10; i++) {
        let calls = 0;
        const result = step(ids => {
            calls++;
            return ids.flatMap(msgId => {
                if (images.has(msgId)) return [{ msgId, seq: 1, content: '{"text":"[image]"}' }];
                assert.ok(!seen.has(msgId));
                seen.add(msgId);
                return msgId === last ? [{ msgId, seq: 9, content: carrier }, { msgId, seq: 3, content: "{}" }] : [];
            });
        });
        assert.equal(calls, i < 9 ? 8 : 3);
        assert.equal(d.rowIds, i < 9 ? 4096 : 1039);
        assert.equal(d.imagesOutsideOrder, 90);
        assert.equal(d.rowHits, i < 9 ? 90 : 91);
        assert.equal(result.claims, 0);
        assert.equal(result.unmatched, missing.length - Number(i === 9));
        assert.equal(d.arm, i < 9 ? "row-limit" : "residual");
        assert.equal(hasCleanFoldReconcileWitness(session, wire.length, wire.at(-1)!.id, wire[0].id, false), i === 9);
    }
    assert.equal(seen.size + images.size, missing.length);
    assert.deepEqual(session.metadata.foldExpectedRebase, { [last]: "durable/runtime-context" });
    step(() => assert.fail("settled append should not read rows"));
    assert.equal(d.path, "fast-residual");
    for (const key of ["rowIds", "rowChars", "rowHits", "imagesOutsideOrder", "headCanonReason"]) assert.ok(!(key in d));
});

test("unavailable batches stay pending; negative evidence is local to the session and classifier", () => {
    const { session, missing, diagnostics: d, step } = fixture(600);
    session.metadata.pluginAgent = "pi";
    let calls = 0;
    step(() => ++calls === 1 ? [] : null);
    assert.equal(d.arm, "row-unavailable");
    assert.equal(d.rowIds, 600);
    step(ids => { assert.deepEqual(ids, missing.slice(512)); return []; });
    assert.equal(d.rowIds, 88);
    session.metadata.pluginAgent = "dsh";
    step(ids => ids.includes(missing[0]) ? [{ seq: 1, msgId: missing[0], content: carrier }] : []);
    assert.equal(d.rowIds, 600);
    assert.equal(d.rowChars, carrier.length);
    assert.deepEqual(session.metadata.foldExpectedRebase, { [missing[0]]: "durable/runtime-context" });
    const other = fixture(600);
    other.step(() => []);
    assert.equal(other.diagnostics.rowIds, 600);
});

test("the character budget defers remaining ids without caching or losing them", () => {
    const { missing, diagnostics: d, step } = fixture(513);
    const content = "x".repeat(65_536);
    step(ids => ids.map(msgId => ({ seq: 1, msgId, content })));
    assert.equal(d.arm, "row-bytes");
    assert.equal(d.rowChars, 32 * 1024 * 1024);
    assert.equal(d.rowIds, 512);
    const result = step(ids => {
        assert.deepEqual(ids, [missing[512]]);
        return [{ seq: 2, msgId: ids[0], content: carrier }];
    });
    assert.equal(d.rowIds, 1);
    assert.equal(result.expectedRetired, 1);
    assert.equal(result.unmatched, 512);
});

test("a rewritten tail does not require discarded fingerprints unless a missing slot could claim them", () => {
    const cap = foldMaxOrder();
    const wire = Array.from({ length: cap + 32 }, (_, i) => msg(i + 100_000));
    const prior = wire.slice(32);
    prior[cap - 1] = msg(-1);
    prior[0] = { ...wire[0], id: "claimable" };
    const ids = prior.map(m => m.id);
    const positions = { ids, canon: prior.map(positionalFingerprint) };
    const byId = new Map(wire.map(m => [m.id, m]));
    for (const claimable of [false, true]) {
        const covered = new Set(["lost", claimable ? "claimable" : ids[1]]);
        resetPositionalFingerprintWork();
        const plan = planReconciliation(ids, {}, wire, covered, positions, undefined, byId, "write-back");
        if (!claimable) assert.equal(positionalFingerprintWorkCount(), 2);
        assert.equal(plan.headCanonReason, claimable ? "missing-slot" : "unaligned");
        assert.equal(plan.skippedHeadCanon ?? 0, claimable ? 0 : 32);
        const full = planReconciliation(ids, {}, wire, covered, positions);
        assert.deepEqual(plan.nextCanon!.slice(-cap), full.nextCanon!.slice(-cap));
        assert.deepEqual(plan.claims, full.claims);
        assert.deepEqual(plan.unmatched, full.unmatched);
        if (claimable) assert.deepEqual(plan.claims.get("claimable"), [wire[0].id]);
    }
});
