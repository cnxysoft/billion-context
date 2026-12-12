import assert from "node:assert/strict";
import { test } from "node:test";
import type { CoreMessage } from "acp-kernel";
import { simhashHex } from "../src/affinity-simhash.ts";
import {
    type FoldAnchor, type ReconcileOptions, USER_IMAGE_PLACEHOLDER, normalizedIdentity,
    normalizedIdentityNoToolCallId, normalizedIdentityWorkCount, planReconciliation, positionalFingerprint,
    positionalFingerprintWorkCount, reconcileFoldCoverage, resetNormalizedIdentityWork,
    resetPositionalFingerprintWork, turnContexts, wordBagDigest,
} from "../src/fold-reconcile.ts";
import { foldMaxOrder } from "../src/knobs.ts";
import type { Session } from "../src/session.ts";

function tool(i: number): CoreMessage {
    return { id: `r6-${i}`, role: "tool", contentType: "tool-result", toolCallId: `call-${i}`, text: `result ${i}` };
}

function displaced(head: number) {
    const wire = Array.from({ length: foldMaxOrder() + head }, (_, i) => tool(i));
    const prior = wire.slice(head - 1, -1);
    const old = prior[0].id!;
    const ids = prior.map(m => m.id!);
    const positions = { ids, canon: prior.map(positionalFingerprint) };
    const covered = new Set(wire.slice(5).map(m => m.id!));
    const anchor: FoldAnchor = { t: "retired-call", r: "tool", c: "tool-result", b: 12 };
    const anchors: Record<string, FoldAnchor> = { [old]: anchor };
    function run(mode: "write-back" | "debug" = "write-back") {
        const byId = new Map(wire.map(m => [m.id!, m]));
        return planReconciliation(ids, anchors, wire, covered, positions, undefined, byId, mode);
    }
    function check() {
        const plan = run();
        assert.equal(plan.headCanonReason, "displaced");
        assert.deepEqual(plan, { ...run("debug"), headCanonReason: "displaced" });
        return plan;
    }
    return { wire, old, anchor, anchors, prior, ids, covered, run, check };
}

test("displaced lite tools: a head larger than the FIFO still verifies every position without rebuilding unused indexes", () => {
    const { wire, old, anchor, run, check, prior } = displaced(4200);
    wire[1] = { id: "bare", role: "assistant", contentType: "text", text: "unrelated" };
    wire[2] = { id: "plain", role: "user", contentType: "text", text: "unrelated" };
    resetNormalizedIdentityWork();
    const cold = run();
    assert.deepEqual(cold.unmatched, [old]);
    assert.equal(normalizedIdentityWorkCount(), 0);
    resetPositionalFingerprintWork();
    assert.deepEqual(run(), cold);
    assert.ok(positionalFingerprintWorkCount() <= 1, "only the appended slot may need rehashing");
    wire[0].text = prior[0].text;
    assert.equal(check().byPos, 1, "an edited discarded slot can still claim");
    wire[0].text = "not the same result";
    wire[0].toolCallId = anchor.t;
    assert.equal(check().byTool, 1);
    wire[3].toolCallId = anchor.t;
    assert.equal(check().claims.size, 0, "ambiguous tool ids must not claim");
});

test("displaced full anchors: reuse is exact even on in-place edits and the residual census is live", () => {
    const { wire, old, anchor, run, check } = displaced(32);
    const m = wire[0];
    anchor.n = "absent";
    anchor.m = normalizedIdentityNoToolCallId(m);
    anchor.b = 4096;
    anchor.wh = wordBagDigest(m.text!);
    anchor.sh = simhashHex(m.text!);
    const first = check();
    assert.equal(first.idRewriteSuspects, 1);
    assert.deepEqual(first.nearDupResidual, [old]);
    resetNormalizedIdentityWork();
    assert.deepEqual(run(), first);
    assert.equal(normalizedIdentityWorkCount(), 0);
    m.text = "new payload";
    const edited = check();
    assert.deepEqual(edited.absentEverywhere, [old]);
    assert.equal(edited.idRewriteSuspects, 0);
    anchor.b = m.text.length;
    anchor.m = normalizedIdentityNoToolCallId(m);
    assert.equal(check().byTwin, 1);
    m.toolName = "other";
    assert.equal(check().claims.size, 0);
    anchor.n = normalizedIdentity(m);
    assert.equal(check().byNorm, 1);
    for (const edit of [{ toolCallId: "new-call" }, { role: "assistant" }, { contentType: "text" }]) {
        Object.assign(m, edit);
        assert.equal(check().claims.size, 0);
        anchor.n = normalizedIdentity(m);
        assert.equal(check().byNorm, 1);
    }
});

test("other missing slots still consume assistant-turn and image-variant indexes alongside a displaced tool", () => {
    const { wire, ids, covered, anchors, check } = displaced(32);
    const assistant: CoreMessage = { id: "reply", role: "assistant", contentType: "text", text: "tail reply" };
    const user: CoreMessage = { id: "photo", role: "user", contentType: "text", text: "photo" };
    wire[1] = assistant;
    wire[2] = user;
    ids[1] = "old-reply";
    ids[2] = "old-photo";
    covered.add(ids[1]);
    covered.add(ids[2]);
    anchors[ids[1]] = { p: turnContexts([assistant]).get("reply")!.p, b: 10 };
    anchors[ids[2]] = { n: normalizedIdentity({ ...user, text: `photo\n${USER_IMAGE_PLACEHOLDER}` }), b: 5 };
    const plan = check();
    assert.equal(plan.byTurn, 1);
    assert.equal(plan.byImage, 1);
});

test("compact image rows stay retryable; latest carrier evidence wins after unavailable and malformed reads", () => {
    const wire = Array.from({ length: 16 }, (_, i) => tool(i));
    const ids = ["image", "broken", "tag", "plain"];
    const s = { id: "r6", metadata: { pluginAgent: "dsh" }, state: { blocks: [{ active: true, blockId: "b",
        directMessageIds: ids.slice(), effectiveMessageIds: ids.slice() }] } } as unknown as Session;
    const diagnostics: NonNullable<ReconcileOptions["diagnostics"]> = {};
    const step = (storedRowLookup: ReconcileOptions["storedRowLookup"]) =>
        reconcileFoldCoverage(s, wire, { mode: "repair", diagnostics, storedRowLookup });
    const carrier = (text: string) => JSON.stringify({ role: "user", contentType: "text", text });
    const runtime = carrier("Current runtime context: update");
    assert.equal(step(() => null).unmatched, 4);
    const first = step(batch => {
        assert.deepEqual(batch, ids);
        return [
            { msgId: "image", seq: 2, content: JSON.stringify({ imageBase64: "A".repeat(256_000) }) },
            { msgId: "image", seq: 1, content: runtime },
            { msgId: "broken", seq: 2, content: runtime.slice(0, -1) },
            { msgId: "tag", seq: 1, content: carrier("\x3cmcp_catalog\x3e") },
            { msgId: "plain", seq: 1, content: carrier("value") },
        ];
    });
    assert.equal(first.unmatched, 3);
    assert.equal(diagnostics.imagesOutsideOrder, 1);
    assert.deepEqual(s.metadata.foldExpectedRebase, { tag: "durable/mcp-catalog" });
    const next = step(batch => {
        assert.deepEqual(batch, ["image", "broken"]);
        return batch.map(msgId => ({ msgId, seq: 3, content: runtime }));
    });
    assert.equal(next.unmatched, 1);
    assert.deepEqual(s.metadata.foldExpectedRebase, { tag: "durable/mcp-catalog", image: "durable/runtime-context", broken: "durable/runtime-context" });
});
