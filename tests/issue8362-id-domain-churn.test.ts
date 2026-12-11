// #8362: a host that RE-MINTS every message id (dsh desktop after an upgrade)
// makes the whole fold-coverage set look "missing" even though no content was
// compacted. The #2432 detector then reads the dsh checkpoint framing + the
// decimated coverage as a REAL native compaction and rebases the ACP state —
// which throws away the fold state of a long session (the 0.1.219 incident:
// 1.7M tokens re-compressed from scratch on the next turn). The lane now runs
// the fold-reconcile claim ladder in observe-only mode first: when nearly
// every covered id can be re-anchored onto unchanged content, the id domain
// churned and no rebase happens. This file pins the directions: churn keeps
// the fold, legitimately retired ids do not dilute the ratio, and a genuine
// compacted view still rebases.

import assert from "node:assert/strict";
import http from "node:http";
import { once } from "node:events";
import test from "node:test";

process.env.NODE_ENV = "test";
process.env.BILI_PERSIST = "0";

import { defaultConfig } from "acp-kernel";
import { startServer } from "../src/server.ts";
import type { ProxyOptions } from "../src/config.ts";
import { SessionStore, _setStoreForTest } from "../src/persist.ts";
import { _setForTest as setRegistryForTest } from "../src/registry.ts";
import { getSession, _resetSessionsForTest } from "../src/session.ts";
import { _resetPluginStateForTest } from "../src/plugin.ts";
import { conflictEventsOf } from "../src/conflict-watch.ts";
import { MSG_IDS_BODY_FIELD } from "../src/msgid-pin.ts";
import { DSH_CHECKPOINT_OPEN_TAG, DSH_CHECKPOINT_PREAMBLE_PREFIX } from "../src/server/dsh-compaction-guard.ts";
import { METADATA_EXPECTED_REBASE, METADATA_ORDER } from "../src/fold-reconcile.ts";

const MODEL = "deepseek-flash";

type Rig = {
    proxyPort: number;
    upstreamPort: number;
    bodies: string[];
    close: () => Promise<void>;
};

async function startRig(): Promise<Rig> {
    const bodies: string[] = [];
    const upstream = http.createServer((req, res) => {
        const chunks: Buffer[] = [];
        req.on("data", (c: Buffer) => chunks.push(c));
        req.on("end", () => {
            const raw = Buffer.concat(chunks).toString("utf8");
            bodies.push(raw);
            const promptTokens = Math.max(1, Math.round(raw.length / 4));
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({
                id: "chatcmpl-1",
                object: "chat.completion",
                choices: [{ index: 0, message: { role: "assistant", content: "ok" }, finish_reason: "stop" }],
                usage: { prompt_tokens: promptTokens, completion_tokens: 3, total_tokens: promptTokens + 3 },
            }));
        });
    });
    upstream.listen(0, "127.0.0.1");
    await once(upstream, "listening");
    const upstreamPort = (upstream.address() as { port: number }).port;

    _setStoreForTest(new SessionStore({ enabled: false }));
    setRegistryForTest({});
    _resetSessionsForTest();
    _resetPluginStateForTest();
    const proxy = await startServer({
        port: 0,
        host: "127.0.0.1",
        upstream: "http://127.0.0.1",
        routes: { [`http://127.0.0.1:${upstreamPort}`]: { models: { [MODEL]: { context: 30_000 } } } },
        modelContextLimit: 30_000,
        kernelConfig: defaultConfig(30_000),
        compress: { injectTool: true, injectNudge: false },
        promptCache: { routing: "auto" },
        sessionHeader: "x-acp-session",
        log: false,
        debug: false,
        passthrough: false,
        autoUpdate: false,
        compat: { roles: {} },
        streamErrorShape: "protocol",
        passthroughSource: null,
        autoRestartOnUpdate: false,
        updateTag: "latest",
        advisoryCheck: false,
        releaseNotesCheck: false,
        mitm: { enabled: false, domains: [] },
    } as ProxyOptions);
    await once(proxy, "listening");
    return {
        proxyPort: (proxy.address() as { port: number }).port,
        upstreamPort,
        bodies,
        close: async () => {
            proxy.close();
            proxy.closeIdleConnections?.();
            await once(proxy, "close");
            upstream.close();
            upstream.closeIdleConnections?.();
            await once(upstream, "close");
        },
    };
}

const chatUrl = (rig: Rig) => `http://127.0.0.1:${rig.proxyPort}/bili/http://127.0.0.1:${rig.upstreamPort}/v1/chat/completions`;

function dshHeaders(conv: string): Record<string, string> {
    return { "content-type": "application/json", "x-bili-plugin": "dsh", "x-bili-plugin-conversation": conv };
}

function seedInput() {
    return Array.from({ length: 14 }, (_, i) => ({
        role: i % 2 === 0 ? "user" : "assistant",
        content: `Message ${i} of the folded conversation. ` + `FILLER_${i}_content_`.repeat(230),
    }));
}

function checkpointMessage() {
    return {
        role: "user",
        content: `${DSH_CHECKPOINT_PREAMBLE_PREFIX} of the conversation so far, as context for continuing. The harness drove one fold, then dsh compacted natively. Continue the task directly from the messages that follow, without acknowledging this checkpoint.\n\n${DSH_CHECKPOINT_OPEN_TAG}\n## Primary Request and Intent\n- drive a fold, then replay the compacted view`,
    };
}

const FOLD_SUMMARY = "MAIN-SUMMARY-SETUP-CONTEXT-FOLDED-BY-COMPRESSION-LONG-ENOUGH-FOR-KERNEL-MIN-LENGTH-CHECK";

async function seedAndFold(rig: Rig, conv: string): Promise<void> {
    const r1 = await fetch(chatUrl(rig), {
        method: "POST",
        headers: dshHeaders(conv),
        body: JSON.stringify({ model: MODEL, messages: [checkpointMessage(), ...seedInput()] }),
    });
    assert.equal(r1.status, 200, "seed request succeeds");
    await r1.text();
    const s = getSession(conv);
    assert.ok(s, "seed session exists under the conversation key");

    const r2 = await fetch(`http://127.0.0.1:${rig.proxyPort}/__bili/plugin/tool`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ conversationId: conv, tool: "compress", args: { content: [{ startId: "m00001", endId: "m00009", summary: FOLD_SUMMARY }] } }),
    });
    const j = (await r2.json()) as { ok: boolean; result?: string };
    assert.ok(j.ok, `fold accepted (${r2.status})`);
    assert.ok(!j.result?.includes("[Compression FAILED"), `fold succeeded: ${j.result?.slice(0, 200)}`);
    const covered = new Set((s!.state.blocks ?? []).flatMap((b) => (b.active ? b.effectiveMessageIds : [])));
    assert.ok(covered.size >= 8, `fold covers >=8 ids (got ${covered.size})`);
}

/** One fresh id per message, in wire order — the post-upgrade host resends the
 *  SAME bytes under a completely new id domain (content hashes no longer line
 *  up with anything bili persisted). */
function reMintedIds(tag: string, n: number): string[] {
    return Array.from({ length: n }, (_, i) => `sim8362_${tag}_${String(i).padStart(4, "0")}`);
}

async function post(rig: Rig, conv: string, messages: unknown[], ids?: string[]): Promise<Headers> {
    const body: Record<string, unknown> = { model: MODEL, messages };
    if (ids !== undefined) body[MSG_IDS_BODY_FIELD] = ids;
    const r = await fetch(chatUrl(rig), { method: "POST", headers: dshHeaders(conv), body: JSON.stringify(body) });
    const text = await r.text();
    assert.equal(r.status, 200, `request succeeds: ${text.slice(0, 200)}`);
    return r.headers;
}

test("e2e #8362: re-minted ids on a dsh replay keep the fold state (no rebase)", async () => {
    const rig = await startRig();
    const conv = "dshc-idchurn-openai";
    try {
        await seedAndFold(rig, conv);
        // A normal long-session turn replays the same bytes and records the
        // order backbone / anchors / positional canon in the OLD id domain —
        // the evidence the claim ladder needs to re-anchor after the upgrade
        // re-mints every id.
        await post(rig, conv, [checkpointMessage(), ...seedInput()]);
        const primed = getSession(conv)!;
        assert.equal((primed.metadata[METADATA_ORDER] as string[] | undefined)?.length, 15, "priming pass recorded the order backbone in the old id domain");
        assert.equal(primed.metadata.dshIdDomainChurnRescues, undefined, "priming pass did not need a churn rescue");
        const s0 = getSession(conv)!;
        const activeBefore = (s0.state.blocks ?? []).filter((b) => b.active);
        assert.ok(activeBefore.length >= 1, "precondition: live fold block");
        const ids = reMintedIds("churn", 15);

        await post(rig, conv, [checkpointMessage(), ...seedInput()], ids);

        const s = getSession(conv)!;
        const byRaw = Object.keys(s.state.messageRefs.byRaw);
        for (const id of ids) assert.ok(byRaw.includes(id), `the declared ids pin the wire onto the host id domain (${id})`);
        assert.equal(s.metadata.dshIdDomainChurnRescues, 1, "id-domain churn rescue counted once");
        assert.equal(s.metadata.nativeCompactionBoundary, undefined, "no native-compaction rebase recorded");
        const events = conflictEventsOf(s);
        assert.ok(!events.some((e) => e.kind === "native-compaction"), "not classified as a native compaction in the conflict ledger");

        const active = (s.state.blocks ?? []).filter((b) => b.active);
        assert.ok(active.length >= 1, "fold state survives the id-domain churn");
        const coveredNow = new Set(active.flatMap((b) => b.effectiveMessageIds));
        assert.ok(coveredNow.size >= 8, `fold still covers >=8 ids (got ${coveredNow.size})`);
        for (const id of coveredNow) {
            assert.ok(ids.includes(id), `covered id ${id} migrated onto the rebuilt id domain`);
        }
        const forward = rig.bodies[rig.bodies.length - 1]!;
        assert.ok(forward.includes(DSH_CHECKPOINT_OPEN_TAG), "checkpoint framing forwarded upstream");
        assert.ok(forward.includes("FILLER_13_"), "full retained history forwarded upstream");
        assert.ok(!forward.includes(MSG_IDS_BODY_FIELD), "biliMsgIds never reaches the upstream");
    } finally {
        await rig.close();
    }
});

test("negative #8362: id churn alone does not rescue a genuinely compacted view", async () => {
    const rig = await startRig();
    const conv = "dshc-idchurn-real-compaction";
    try {
        await seedAndFold(rig, conv);
        // Arm the claim ladder the way a live session does (one normal replay
        // records the old-domain backbone), so the negative proves the 95%
        // gate itself rejects a real compaction — not missing evidence.
        await post(rig, conv, [checkpointMessage(), ...seedInput()]);
        const s0 = getSession(conv)!;
        assert.ok((s0.state.blocks ?? []).some((b) => b.active), "precondition: live fold block");
        // A REAL dsh compaction drops covered messages. The host then re-mints
        // every id, so the id domain is fully churned and the claim ladder CAN
        // re-anchor the surviving covered messages — but only 7 of the 9
        // covered ids remain (77.8% < 95%), so the ratio gate must still
        // reject the rescue and the #2432 rebase must run. The wire stays
        // above SIDE_REQUEST_MAX_MSGS (10) so the ratio gate itself is
        // exercised, never the short-circuit.
        const compacted = [checkpointMessage(), ...seedInput().filter((_, i) => i !== 3 && i !== 4)];
        assert.ok(compacted.length >= 10, "wire stays above the side-request short-circuit");
        await post(rig, conv, compacted, reMintedIds("real", compacted.length));

        const s = getSession(conv)!;
        assert.equal(s.metadata.dshIdDomainChurnRescues, undefined, "no churn rescue counted");
        assert.equal((s.state.blocks ?? []).length, 0, "block list empty after the rebase reset");
        const boundary = s.metadata.nativeCompactionBoundary as { pendingRebase?: boolean } | undefined;
        assert.ok(boundary, "native-compaction boundary recorded");
        assert.equal(boundary?.pendingRebase, false, "rebase consumed within the same request");
        const events = conflictEventsOf(s);
        assert.ok(events.some((e) => e.kind === "native-compaction"), "still classified as native-compaction");
        const forward = rig.bodies[rig.bodies.length - 1]!;
        assert.ok(forward.includes(DSH_CHECKPOINT_OPEN_TAG), "checkpoint framing forwarded upstream");
        assert.ok(forward.includes("FILLER_13_"), "retained tail forwarded upstream");
    } finally {
        await rig.close();
    }
});

test("side-request #8362: a sub-threshold wire does not rescue (the repair pass would noop)", async () => {
    const rig = await startRig();
    const conv = "dshc-idchurn-side-request";
    try {
        await seedAndFold(rig, conv);
        await post(rig, conv, [checkpointMessage(), ...seedInput()]);
        const primed = getSession(conv)!;
        assert.ok((primed.state.blocks ?? []).some((b) => b.active), "precondition: live fold block");
        // A side request carries fewer than SIDE_REQUEST_MAX_MSGS (10) messages.
        // The claim ladder alone would call this id-domain churn (every covered
        // id is on the wire, only the ids changed), but the repair pass later on
        // the same turn noops on sub-threshold wires — rescuing here would
        // deactivate the fold with no reconcile behind it, so the guard must
        // decline and the destructive rebase stays in charge.
        const wire = [checkpointMessage(), ...seedInput().slice(0, 8)];
        assert.ok(wire.length < 10, "wire stays below SIDE_REQUEST_MAX_MSGS");
        await post(rig, conv, wire, reMintedIds("side", wire.length));

        const s = getSession(conv)!;
        assert.equal(s.metadata.dshIdDomainChurnRescues, undefined, "no rescue on a side request");
        assert.equal((s.state.blocks ?? []).length, 0, "destructive rebase still runs");
        const boundary = s.metadata.nativeCompactionBoundary as { pendingRebase?: boolean } | undefined;
        assert.ok(boundary, "native-compaction boundary recorded");
        assert.equal(boundary?.pendingRebase, false, "rebase consumed within the same request");
        assert.ok(conflictEventsOf(s).some((e) => e.kind === "native-compaction"), "classified as native-compaction");
    } finally {
        await rig.close();
    }
});

test("retired covered ids do not dilute the churn ratio (#8362)", async () => {
    const rig = await startRig();
    const conv = "dshc-idchurn-retired";
    try {
        await seedAndFold(rig, conv);
        await post(rig, conv, [checkpointMessage(), ...seedInput()]);
        const primed = getSession(conv)!;
        const order = primed.metadata[METADATA_ORDER] as string[] | undefined;
        assert.equal(order?.length, 15, "priming pass recorded the wire order");
        // The host legitimately retires one COVERED message (it will not resend
        // it, and bili's own ledger already expects it absent). With 8 of 9
        // covered ids left, the churn ratio is 88.9% < 95% — the rescue would
        // be rejected unless retired ids leave the denominator, which is what
        // production requires (survey: up to 167 harness-retired ids/session).
        const retiredId = order![8]!;
        primed.metadata[METADATA_EXPECTED_REBASE] = { [retiredId]: "simulated host retirement" };
        const wire = [checkpointMessage(), ...seedInput()].filter((_, i) => i !== 8);
        const ids = reMintedIds("retire", wire.length);
        await post(rig, conv, wire, ids);

        const s = getSession(conv)!;
        assert.equal(s.metadata.dshIdDomainChurnRescues, 1, "retired covered ids are excluded from the ratio denominator");
        assert.equal(s.metadata.nativeCompactionBoundary, undefined, "no rebase for a legitimate resend");
        const active = (s.state.blocks ?? []).filter((b) => b.active);
        assert.ok(active.length >= 1, "fold state survives the retired-id resend");
        const coveredNow = new Set(active.flatMap((b) => b.effectiveMessageIds));
        assert.ok(coveredNow.size >= 8, `fold still covers the surviving ids (got ${coveredNow.size})`);
        for (const id of coveredNow) {
            assert.ok(ids.includes(id) || id === retiredId, `covered id ${id} migrated onto the rebuilt id domain (the retired id keeps its old id)`);
        }
        const forward = rig.bodies[rig.bodies.length - 1]!;
        assert.ok(forward.includes(DSH_CHECKPOINT_OPEN_TAG), "checkpoint framing forwarded upstream");
        assert.ok(!forward.includes(MSG_IDS_BODY_FIELD), "biliMsgIds never reaches the upstream");
    } finally {
        await rig.close();
    }
});
