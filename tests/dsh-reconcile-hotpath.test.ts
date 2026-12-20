import assert from "node:assert/strict";
import { test } from "node:test";
import type { CoreMessage } from "acp-kernel";
import { simhashHex } from "../src/affinity-simhash.ts";
import {
    type ReconcileOptions, normalizedIdentityNoToolCallId, normalizedIdentityWorkCount, planReconciliation,
    positionalFingerprint, positionalFingerprintWorkCount, reconcileFoldCoverage,
    resetNormalizedIdentityWork, resetPositionalFingerprintWork, wordBagDigest,
} from "../src/fold-reconcile.ts";
import { foldMaxOrder } from "../src/knobs.ts";
import type { Session } from "../src/session.ts";

function message(i: number): CoreMessage {
    return { id: `wire-${i}`, role: "user", contentType: "text", text: `message ${i}` };
}

function session(ids: string[]): Session {
    return {
        id: "dsh-hotpath",
        metadata: { pluginAgent: "dsh" },
        state: { blocks: [{ blockId: "b1", active: true, effectiveMessageIds: ids, directMessageIds: ids.slice() }] },
    } as unknown as Session;
}

test("a lost residual witness runs full reconciliation without normalizing an unclaimable tail", () => {
    const wire = Array.from({ length: 40 }, (_, i) => message(i));
    const missing = Array.from({ length: 12 }, (_, i) => "lost-" + i);
    const ids = wire.map((m) => m.id);
    const s = session([...ids.slice(0, 24), ...missing]);
    // Interior loss in the frozen episode, now outside the rolling backbone.
    s.metadata.foldEpisodeOrder = [...ids.slice(0, 5), ...missing, ...ids.slice(5)];
    s.metadata.foldAnchorOrder = ids;
    s.metadata.foldDriftStreak = 1;
    s.metadata.foldAnchors = Object.fromEntries(missing.map((id) => [id, { c: "text", b: 20 }]));
    const diagnostics: ReconcileOptions["diagnostics"] = {};
    const opts = { mode: "repair", diagnostics } as const;
    assert.equal(reconcileFoldCoverage(s, wire, opts).unmatched, 12);
    assert.equal(diagnostics.witnessMiss, "absent");
    assert.equal(diagnostics.path, "full");
    assert.ok(diagnostics.planMs! >= 0);
    const control = structuredClone(s);
    for (let i = 40; i < 44; i++) {
        wire.push({ ...message(i), role: "tool", contentType: "tool-result", toolCallId: "call-" + i });
        // Identical data but new object identity must invalidate the witness.
        if (i % 2) s.metadata.foldPositions = structuredClone(s.metadata.foldPositions);
        resetNormalizedIdentityWork();
        const result = reconcileFoldCoverage(s, wire, { ...opts, pureAppendTail: 1 });
        assert.equal(normalizedIdentityWorkCount(), 0);
        if (i % 2) {
            assert.equal(diagnostics.path, "full");
            assert.equal(diagnostics.witnessMiss, "metadata");
            assert.equal(diagnostics.arm, "residual");
        } else assert.deepEqual({ ...diagnostics }, { path: "fast-residual" });
        assert.equal(result.unmatched, 12);
        assert.equal(result.claims, 0);
        assert.deepEqual(result, reconcileFoldCoverage(control, wire, { mode: "repair", suppressWitness: true }));
        assert.deepEqual(s, control);
    }
    wire.push({ ...message(44), id: missing[0] });
    assert.equal(reconcileFoldCoverage(s, wire, { ...opts, pureAppendTail: 1 }).unmatched, 11);
    assert.equal(diagnostics.path, "full");
    assert.equal(diagnostics.witnessMiss, "tail-evidence");
});

test("clean hits clear old miss diagnostics; a dirty block signature still falls back", () => {
    const wire = Array.from({ length: 16 }, (_, i) => message(i));
    const s = session([wire[0].id]);
    const diagnostics: ReconcileOptions["diagnostics"] = {};
    reconcileFoldCoverage(s, wire, { mode: "repair", diagnostics });
    assert.equal(diagnostics.witnessMiss, "absent");
    assert.equal(diagnostics.path, "full");
    assert.ok(diagnostics.planMs! >= 0);
    wire.push(message(16));
    reconcileFoldCoverage(s, wire, { mode: "repair", pureAppendTail: 1, diagnostics });
    assert.deepEqual({ ...diagnostics }, { path: "fast-clean" });
    s.state.blocks[0].effectiveMessageIds.push("lost");
    wire.push(message(17));
    assert.equal(reconcileFoldCoverage(s, wire, { mode: "repair", pureAppendTail: 1, diagnostics }).unmatched, 1);
    assert.equal(diagnostics.path, "full");
    assert.equal(diagnostics.witnessMiss, "blocks");
});

test("tool rewrite evidence survives outside the backbone and reuses the twin digest inside it", () => {
    const tool: CoreMessage = { id: "new", role: "tool", contentType: "tool-result", toolCallId: "new-call", text: "output" };
    // Force the twin length guard to fail: evidence, not a claim.
    const anchors = { old: { t: "old-call", m: normalizedIdentityNoToolCallId(tool), r: tool.role, b: 4096 } };
    for (const order of [[], ["old"]]) {
        resetNormalizedIdentityWork();
        const plan = planReconciliation(order, anchors, [tool], new Set(["old"]));
        assert.equal(plan.idRewriteSuspects, 1);
        assert.deepEqual(plan.unmatched, ["old"]);
        assert.equal(plan.claims.size, 0);
        assert.equal(normalizedIdentityWorkCount(), 1 + order.length, "one no-tool digest, plus Pass 2 only inside the window");
    }
});

test("FIFO churn keeps positional and residual evidence exact on same-id edits", () => {
    const wire = Array.from({ length: 8300 }, (_, i) => message(i + 1000));
    const last = wire[wire.length - 1];
    const text = last.text!;
    const anchors = { gone: { c: "text", b: text.length, wh: wordBagDigest(text), sh: simhashHex(text) } };
    const run = (msgs: CoreMessage[]) => planReconciliation([], anchors, msgs, new Set(["gone"]));
    assert.deepEqual(run(wire).nearDupResidual, ["gone"]);
    resetPositionalFingerprintWork();
    run([last, wire[0]]);
    assert.equal(positionalFingerprintWorkCount(), 1, "newest retained, oldest evicted after two cache capacities");
    const edited = { ...last, text: "changed content" };
    const plan = run([edited]);
    assert.deepEqual(plan.nextCanon, [positionalFingerprint(edited)]);
    assert.deepEqual(plan.nearDupResidual, []);
    assert.deepEqual(plan.absentEverywhere, ["gone"]);
});

test("18,281 residual ids: unavailable rows retry, then five bounded passes before witness reuse", () => {
    const wire = Array.from({ length: 40 }, (_, i) => message(i));
    const missing = Array.from({ length: 18_281 }, (_, i) => `missing-${i}`);
    const ids = wire.map(m => m.id);
    const s = session([...ids.slice(0, 24), ...missing]);
    s.metadata.foldEpisodeOrder = [...ids.slice(0, 5), ...missing, ...ids.slice(5)];
    s.metadata.foldAnchorOrder = ids;
    s.metadata.foldDriftStreak = 1;
    const diagnostics: ReconcileOptions["diagnostics"] = {};
    const checked = new Set<string>();
    const paths: string[] = [];
    for (let i = 0; i < 7; i++) {
        wire.push(message(wire.length));
        const result = reconcileFoldCoverage(s, wire, { mode: "repair", diagnostics, pureAppendTail: 1,
            storedRowLookup(batch) {
                if (i === 0) return null;
                assert.ok(batch.length <= 512);
                for (const id of batch) { assert.ok(!checked.has(id)); checked.add(id); }
                return [];
            },
        });
        assert.equal(result.unmatched, missing.length);
        assert.equal(result.claims, 0);
        paths.push(diagnostics.arm ?? diagnostics.path!);
    }
    assert.equal(checked.size, missing.length);
    assert.deepEqual(paths, ["row-unavailable", "row-limit", "row-limit", "row-limit", "row-limit", "residual", "fast-residual"]);
});

test("DSH hashes only surviving fresh anchors, preserving slot order, full/lite boundary and below-cap history", () => {
    const cap = foldMaxOrder();
    const wire: CoreMessage[] = Array.from({ length: cap + 20 }, (_, i) => ({
        id: `tool-${i}`, role: "tool", contentType: "tool-result", text: `v${i}`, toolCallId: `t${i}`,
    }));
    // An uncovered tail means the retained order and covered order differ.
    // Above the cap the first 20 anchors must be pruned; at the cap they
    // must survive even though their ids are outside the retained order.
    for (const count of [cap, cap + 1]) {
        const ids = wire.slice(0, count).map(m => m.id);
        if (count === cap) ids.push("absent-with-no-prior");
        const s = session(ids);
        const control = structuredClone(s);
        control.metadata.pluginAgent = "pi";
        const diagnostics: ReconcileOptions["diagnostics"] = {};
        resetNormalizedIdentityWork();
        const r = reconcileFoldCoverage(s, wire, { mode: "repair", diagnostics });
        const work = normalizedIdentityWorkCount();
        const skip = count > cap ? 20 : 0;
        assert.equal(diagnostics.skippedAnchors, skip);
        resetNormalizedIdentityWork();
        assert.deepEqual(r, reconcileFoldCoverage(control, wire, { mode: "repair" }));
        assert.equal(normalizedIdentityWorkCount() - work, skip * 2);
        assert.equal(JSON.stringify(s.metadata.foldAnchors), JSON.stringify(control.metadata.foldAnchors));
        assert.deepEqual(s.metadata.foldPositions, control.metadata.foldPositions);
    }
});

test("outside-window loss keeps the full census but fingerprints only the new tail on session write-back", () => {
    const cap = foldMaxOrder();
    const wire = Array.from({ length: cap + 32 }, (_, i) => message(100_000 + i));
    const prior = wire.slice(32);
    const ids = prior.map((m) => m.id);
    const positions = { ids, canon: prior.map(positionalFingerprint) };
    const s = session(["lost", ids[0]]);
    const text = wire[1].text!;
    const anchors = { lost: { c: "text", b: text.length, wh: wordBagDigest(text), sh: simhashHex(text) } };
    s.metadata.foldAnchorOrder = ids;
    s.metadata.foldPositions = positions;
    s.metadata.foldAnchors = anchors;
    wire.push(message(100_000 + wire.length), message(100_001 + wire.length));
    const diagnostics: ReconcileOptions["diagnostics"] = {};
    resetPositionalFingerprintWork();
    const result = reconcileFoldCoverage(s, wire, { mode: "repair", suppressWitness: true, diagnostics });
    assert.equal(diagnostics.path, "full");
    assert.equal(result.unmatched, 1);
    assert.equal(result.claims, 0);
    assert.equal(positionalFingerprintWorkCount(), 2);
    assert.equal(diagnostics.skippedHeadCanon, 32, "two more old slots leave the window by reuse, not deferral");
    assert.equal(s.metadata.foldShapeChurnNoted, true, "the discarded head still supplies residual word evidence");
    const full = planReconciliation(ids, anchors, wire, new Set(["lost", ids[0]]), positions);
    assert.deepEqual(full.nearDupResidual, ["lost"]);
    assert.deepEqual(full.nextCanon!.slice(0, 32), wire.slice(0, 32).map(positionalFingerprint));
    assert.deepEqual(s.metadata.foldPositions, { ids: full.newOrder.slice(-cap), canon: full.nextCanon!.slice(-cap) });
    reconcileFoldCoverage(s, [], { mode: "repair", diagnostics });
    assert.equal(diagnostics.path, "noop");
    assert.ok(!("skippedHeadCanon" in diagnostics), "a reused diagnostic cannot leak the previous count");
});

test("a missing window slot can still claim a position in the discarded head", () => {
    const wire = Array.from({ length: foldMaxOrder() + 32 }, (_, i) => message(200_000 + i));
    const prior = wire.slice(32);
    wire[0].text = prior[0].text;
    prior[1] = { ...wire[1], id: "lost-slot" };
    const ids = prior.map((m) => m.id);
    const s = session(["lost-slot"]);
    s.metadata.foldAnchorOrder = ids;
    s.metadata.foldPositions = { ids, canon: prior.map(positionalFingerprint) };
    const diagnostics: ReconcileOptions["diagnostics"] = {};
    const result = reconcileFoldCoverage(s, wire, { mode: "repair", suppressWitness: true, diagnostics });
    assert.equal(result.byPos, 1);
    assert.equal(diagnostics.skippedHeadCanon, 0, "deferred but materialized for Pass 0");
    assert.deepEqual(s.state.blocks[0].effectiveMessageIds, [wire[1].id]);
});

test("fragmented textless losses scan the order linearly without inventing flanks", () => {
    const ids = Array.from({ length: 512 }, (_, i) => "lost-" + i);
    const textless = ids.filter((_, i) => i % 2 === 0);
    const anchors = Object.fromEntries(textless.map(id => [id, { c: "tool-result", b: 0 }]));
    let reads = 0;
    const order = new Proxy(ids, { get(target, key, receiver) {
        if (typeof key === "string" && /^\d+$/.test(key)) reads++;
        return Reflect.get(target, key, receiver);
    } });
    const plan = planReconciliation(order, anchors, [message(1)], new Set(ids));
    assert.equal(plan.claims.size, 0);
    assert.deepEqual(plan.unmatched, ids);
    assert.deepEqual(plan.absentEverywhere, textless);
    assert.ok(reads < 8 * ids.length, `repeated old-order probes: ${reads}`);
});

test("textless runs sharing flanks skip mismatched counts, then consume the exact family once in order", () => {
    const missing = ["a", "gap1", "b", "c", "gap2", "d", "e"];
    const anchors = Object.fromEntries(["a", "b", "c", "d", "e"].map(id => [id, { c: "image", b: 0 }]));
    const wire = [0, 1, 2, 3].map(message);
    const run = (order: string[]) => planReconciliation(order, anchors, wire, new Set(missing));
    assert.deepEqual([...run([wire[0].id, ...missing, wire[3].id]).claims], [["b", [wire[1].id]], ["c", [wire[2].id]]]);
    assert.equal(run([wire[3].id, ...missing, wire[0].id]).claims.size, 0, "inverted flanks");
    assert.equal(run([wire[0].id, ...missing]).claims.size, 0, "open right flank");
});
