import assert from "node:assert/strict";
import type { IncomingMessage } from "node:http";
import test from "node:test";
import { createCore, defaultConfig, defaultPrompts } from "acp-kernel";
import type { ProxyOptions } from "../src/config.ts";
import { SessionStore, _setStoreForTest } from "../src/persist.ts";
import { _setForTest as setRegistryForTest } from "../src/registry.ts";
import { prepareResponses } from "../src/server/prepare-responses.ts";
import { getSession } from "../src/session.ts";

process.env.NODE_ENV = "test";
process.env.BILI_ROLLOUT_EGRESS_PLANE = "0";
delete process.env.BILI_FOLD_RECONCILE;
_setStoreForTest(new SessionStore({ enabled: false }));
setRegistryForTest({});

let seq = 0;
async function prepare(agent: string, log: boolean, reconcile: "repair" | "off" = "repair") {
    const origin = "https://example.invalid";
    const config = defaultConfig(200_000);
    const opts = {
        upstream: origin, routes: { [origin]: {} }, modelContextLimit: 200_000, kernelConfig: config,
        compress: { injectTool: false, injectNudge: false, reconcile }, promptCache: { routing: "auto" },
        sessionHeader: "x-acp-session", log, debug: false, passthrough: false, compat: { roles: {} },
    } as unknown as ProxyOptions;
    const session = getSession(`secret-session-${++seq}`);
    if (agent) session.metadata.pluginAgent = agent;
    const req = { headers: agent ? { "x-bili-plugin": agent, "x-bili-plugin-conversation": session.id } : {} } as IncomingMessage;
    const input = Array.from({ length: 12 }, (_, i) => ({ type: "message", role: i % 2 ? "user" : "assistant", content: `secret-${i}` }));
    const result = await prepareResponses({ model: "test", stream: true, input }, req, opts, createCore(), config,
        defaultPrompts, {}, () => {}, session, { value: session.id, source: "header", clientProvided: true },
        !!agent, origin, 200_000, undefined, false);
    assert.ok(result.phaseTimingSummary);
    assert.doesNotMatch(result.phaseTimingSummary, /secret|undefined|NaN/);
    assert.doesNotMatch(result.body.toString(), /recProof|recPath|turnKernel/);
    return Object.fromEntries(result.phaseTimingSummary.split(" ").map(part => part.split("=")));
}

test("DSH slow-log detail partitions rec and turn, without activating lazy reads or leaking history", async () => {
    const m = await prepare("dsh", true);
    assert.equal(m.recPath, "noop");
    assert.equal(m.recProof, "miss");
    assert.equal(m.recTail, "none");
    assert.equal(m.turnMsgs, "12");
    assert.equal(m.turnBlocks, "0");
    for (const key of ["recStored", "recStoredN", "recRows", "recRowsN", "recSkippedHeadCanon", "recMissing", "recClaims", "recUnmatched"]) assert.equal(m[key], "0");
    function partition(total: string, parts: string[]) {
        for (const k of parts) assert.match(m[k], /^\d+$/);
        const sum = parts.reduce((n, k) => n + Number(m[k]), 0);
        assert.ok(Math.abs(sum - Number(m[total])) <= (parts.length + 1) / 2);
    }
    partition("rec", ["recPrep", "recGuard", "recCoverage", "recCalls", "recFold"]);
    partition("turn", ["turnPlan", "turnYield", "turnSetup", "turnKernel"]);
});

test("disabled reconciliation stays disabled, and quiet, non-DSH and proxy paths keep their old summaries", async () => {
    const off = await prepare("dsh", true, "off");
    assert.equal(off.recPath, "off");
    assert.equal(off.recStoredN, "0");
    assert.equal(off.recRowsN, "0");
    for (const m of [await prepare("dsh", false), await prepare("pi", true), await prepare("", true)]) {
        assert.ok(m.seed);
        assert.equal(m.recPath, undefined);
        assert.equal(m.turnKernel, undefined);
    }
});
