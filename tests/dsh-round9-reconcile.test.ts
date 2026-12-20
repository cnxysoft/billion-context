import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import { simhashHex } from "../src/affinity-simhash.ts";
import type { CoreMessage } from "acp-kernel";
import type { ReconcileOptions } from "../src/fold-reconcile.ts";
import type { Session } from "../src/session.ts";

process.env.BILI_FOLD_MAX_ORDER = "1024";
process.env.FOLD_RECONCILE_DEBUG = "0";
const {
    canonicalTextOf, normalizedIdentityNoToolCallId, normalizedIdentityWorkCount, planReconciliation,
    positionalFingerprint, reconcileFoldCoverage, resetNormalizedIdentityWork, wordBagDigest,
} = await import("../src/fold-reconcile.ts");

function core(i: number): CoreMessage {
    return { id: "slot-" + i, role: "user", contentType: "text", text: "message " + i };
}

function observe(
    session: Session, wire: CoreMessage[],
    rows?: ReconcileOptions["storedRowLookup"],
) {
    const diagnostics: NonNullable<ReconcileOptions["diagnostics"]> = {};
    const queries: string[][] = [];
    const logs: string[][] = [];
    const result = reconcileFoldCoverage(session, wire, {
        mode: "repair",
        diagnostics,
        storedRowLookup: rows && ((ids) => {
            queries.push([...ids]);
            return rows(ids);
        }),
        log: (level, text) => logs.push([level, text]),
    });
    delete diagnostics.planMs;
    const digest = createHash("sha256")
        .update(JSON.stringify([result, session.metadata, session.state, diagnostics, queries, logs])).digest("hex");
    return { result, diagnostics, queries, logs, digest };
}

test("full passes match the baseline through rolling head loss, row retries and expected rebases", t => {
    t.mock.method(Date, "now", () => 1_700_000_000_000);
    const original = Array.from({ length: 1300 }, (_, i) => core(i));
    const prior = original.slice(-1024);
    const ids = prior.map(m => m.id!);
    const residual = ["plain-row", "image-row", "bad-row", "catalog-row", "reasoning-row"];
    const covered = [...original.slice(0, 850).map(m => m.id!), ...residual];
    const session = {
        id: "r9-rolling",
        metadata: {
            pluginAgent: "dsh", foldAnchorOrder: ids,
            foldPositions: { ids, canon: prior.map(positionalFingerprint) },
            foldAnchors: { "reasoning-row": { c: "reasoning", r: "assistant", b: 9 } },
            foldDriftStreak: 1, foldEpisodeOrder: [ids[0], ...residual, ...ids.slice(1)],
        },
        state: { blocks: [
            { blockId: "live", active: true, effectiveMessageIds: covered, directMessageIds: [...covered] },
            { blockId: "recover", active: false, effectiveMessageIds: ["recovery-row", covered[30]] },
            { blockId: "expanded", active: false, expanded: true, effectiveMessageIds: ["should-not-query"] },
        ] },
    } as unknown as Session;
    const carrier = (text: string) => JSON.stringify({ role: "user", contentType: "text", text });
    const catalog = carrier("\x3cmcp_catalog\x3e");
    const job = carrier("Current runtime context: pending");
    const wire = [...original];
    const results = Array.from({ length: 6 }, (_, i) => {
        if (i === 2) wire.splice(0, 5);
        if (i === 3) wire.splice(300, 1);
        if (i === 4) wire[80] = { ...wire[81] }; // duplicated identity in the full wire
        if (i === 5) {
            const { id: _id, ...idless } = wire[80];
            wire[80] = idless as CoreMessage;
        }
        wire.push(core(1300 + i));
        return observe(session, wire, batch => {
            if (i === 0) return null;
            if (i === 1) return batch.flatMap(msgId => {
                if (msgId === "catalog-row") return [{ msgId, seq: 2, content: catalog }, { msgId, seq: 1, content: "older" }];
                if (msgId === "bad-row") return [{ msgId, seq: 2, content: job.slice(0, -1) }];
                if (msgId === "image-row") return [{ msgId, seq: 1, content: '{"imageBase64":"A"}' }];
                return [{ msgId, seq: 1, content: carrier("ordinary [MNEMON RUNTIME MEMORX] text") }];
            });
            return batch.flatMap(msgId => msgId === "bad-row" ? [{ msgId, seq: 3, content: job }] : []);
        });
    });
    assert.ok(results.every(r => r.diagnostics.path === "full"));
    assert.ok(results[0].queries[0].includes("recovery-row"));
    assert.ok(results.every(r => r.queries.flat().every(id => id !== "should-not-query")));
    assert.deepEqual(results[2].queries.flat(), [...original.slice(0, 5).map(m => m.id), "image-row", "bad-row"]);
    assert.deepEqual(session.metadata.foldExpectedRebase, {
        "catalog-row": "durable/mcp-catalog", "bad-row": "durable/runtime-context",
    });
    // These digests come from cc76846f8, including insertion order, the full
    // metadata (especially foldAnchors) and every ordered lookup and log.
    assert.deepEqual(results.map(r => r.digest), [
        "ea4ff1f0db9a256f48761330bf99b06f0c94fde302a5d7ccabab5c662b7b24a9",
        "2ee15691d7f6a2956b19f9a42d907a5a2203ee6fdf1641fa64c6d3e6c4b8a8d2",
        "6f6392e2dbb00f696c48d4919178c92848542a3dffa8c0e069b0c5169c884c34",
        "8dc05415d6fa1bb3a7e3ee01936e9e7552885ea81c76faee65a37ebb7f85339b",
        "8846955a77a4e42ba0a7c1a7094c5867c8db418b2da425e6c7500703fb88ba37",
        "8482610a90a56f4c299e87ab7846abc3486f5075b41617f1fdebaecaea7fd763",
    ]);
});

test("continuity matches the baseline with duplicate witnesses, gaps and an empty intersection", t => {
    t.mock.method(Date, "now", () => 1_700_000_000_000);
    const old = Array.from({ length: 24 }, (_, i) => core(i));
    const padded = Array.from({ length: 22 }, (_, i) => core(100 + i));
    const shapes = [
        { name: "head cut", witnessed: [old[0], ...old], wire: [...old.slice(4), ...padded] },
        { name: "tail cut", witnessed: [...old.slice(0, 3), old[2], ...old.slice(3)], wire: [...old.slice(0, 3), old[2], ...old.slice(3, 18)] },
        { name: "interior gap", witnessed: [...old, old[23]], wire: [...old.slice(0, 8), ...old.slice(12), ...padded] },
        { name: "too many inbound duplicates", witnessed: [old[0], old[1]], wire: [...Array.from({ length: 26 }, () => old[0]), ...padded] },
        { name: "unrelated", witnessed: [...old.slice(0, 8), old[3]], wire: padded },
    ];
    const results = shapes.map(({ name, witnessed, wire }) => {
        const missing = old.filter(message => !wire.some(other => other.id === message.id));
        const order = old.map(m => m.id!);
        const covered = [...missing.map(m => m.id!), wire[0].id!];
        const session = {
            id: name,
            metadata: {
                pluginAgent: "dsh", foldAnchorOrder: order, foldPositions: { ids: order, canon: old.map(positionalFingerprint) },
                foldEpisodeOrder: witnessed.map(m => m.id!), foldDriftStreak: 1,
                foldAnchors: Object.fromEntries(missing.map(m => [m.id, { c: "text", b: 5 }])),
            },
            state: { blocks: [{ blockId: "b-0", active: true, effectiveMessageIds: covered, directMessageIds: covered.slice() }] },
        } as unknown as Session;
        return observe(session, wire);
    });
    assert.deepEqual(results.map(r => r.digest), [
        "44ca004fd4f3ef920c3ae34d747b788aaf7ec69a68aeb62b29145a3bb63c3bcb",
        "2cdcca46114df2fca7a94978334d8d079c550798652574af6895d9f187d2c698",
        "811e77a7355cdcbd899fa088440951c371081f39869899170df655ec3743d758",
        "cbb0f4a0e5104f447828a698309cca96220e1548f8846dfea6aa51b5ccbab626",
        "1d7c9d9f5e131c447d05c94aa4cccafa87315e719ef9447cf32ee04cc2c35840",
    ]);
});

test("large candidate evidence survives a fresh object replay and rechecks edited fields", () => {
    const anchorMessage: CoreMessage = {
        id: "r9-missing", role: "tool", contentType: "tool-result",
        toolCallId: "old-call", toolName: "probe", text: '{"exact":"a long candidate witness"}',
    };
    const canonical = canonicalTextOf(anchorMessage.text!);
    const missing = anchorMessage.id;
    const anchors = {
        [missing]: {
            c: "tool-result", r: "tool", t: anchorMessage.toolCallId, b: anchorMessage.text!.length,
            m: normalizedIdentityNoToolCallId(anchorMessage), sh: simhashHex(canonical), wh: wordBagDigest(canonical),
        },
    };
    const wire: CoreMessage[] = Array.from({ length: 8192 }, (_, i) => ({
        id: "r9-candidate-" + i, role: "tool", contentType: "tool-result",
        toolCallId: "call-" + i, toolName: "probe", text: "output from slot " + i,
    }));
    wire[0].text = anchorMessage.text;
    const run = (messages: CoreMessage[], memo: boolean) => planReconciliation(
        [], anchors, messages, new Set([missing]), undefined, undefined, undefined, "write-back", memo,
    );
    const reference = run(wire, false);
    assert.equal(reference.idRewriteSuspects, 1);
    assert.deepEqual(reference.nearDupResidual, [missing]);
    assert.deepEqual(run(wire, true), reference);
    const recreated = wire.map(message => ({ ...message }));
    resetNormalizedIdentityWork();
    assert.deepEqual(run(recreated, true), reference);
    assert.equal(normalizedIdentityWorkCount(), 0);
    for (const patch of [
        { toolCallId: "old-call" }, { toolName: "other" }, { text: '{"exact":"different output"}' },
        { role: "assistant" as const }, { contentType: "text" as const },
    ]) {
        const changed = [ { ...recreated[0], ...patch }, ...recreated.slice(1) ];
        assert.deepEqual(run(changed, true), run(changed, false));
        assert.equal(run(changed, true).idRewriteSuspects, 0);
    }
    assert.deepEqual(run(recreated, true), reference);
});
