import assert from "node:assert/strict";
import { channel } from "node:diagnostics_channel";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
    apply, _envelopeMsgIdsForTest as envelope, _hostMessagesCanHaveEnvelopeIdsForTest as canStamp,
    _hostMsgIdsOfForTest as strictIds, _pfSlotIdsOfForTest as slots, _resetRegisterForTest,
    _stateBeforeSendForTest, _stateTakeoverGateForTest, type PluginContext,
} from "../src/agent/dsh-native.ts";
import { pfLearnStamp, pfRequestHeaders } from "../src/agent/pf-channel.ts";
import { defaultLogFile } from "../src/paths.ts";

test("DSH host-hop: sample wall time at each matching event, even across a clock correction", async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "dsh-round6-"));
    const keys = ["BILLION_CONTEXT_PROXY", "BILLION_CONTEXT_ATTACH", "BILI_PROVIDER_REWRITES", "BILI_NATIVE_DSH", "BILLION_CONTEXT_PLUGIN", "XDG_STATE_HOME"];
    const saved = keys.map(key => process.env[key]);
    t.after(() => {
        _resetRegisterForTest(undefined);
        keys.forEach((key, i) => {
            if (saved[i] === undefined) delete process.env[key];
            else process.env[key] = saved[i];
        });
        rmSync(dir, { recursive: true, force: true });
    });
    for (const key of keys) delete process.env[key];
    process.env.XDG_STATE_HOME = dir;
    type Stream = (options: { sessionId: string; messages: unknown[] }, next: () => AsyncIterable<unknown>) => AsyncIterable<unknown>;
    let stream: Stream | undefined;
    const ctx: PluginContext = {
        agents: {}, commands: { register() {} }, tools: { register() {} },
        inject(deps, cb) { if (deps.length === 1 && deps[0] === "llm") cb(ctx); },
        on(name, fn) { if (name === "llm/stream") stream = fn as Stream; },
    };
    await apply(ctx);
    assert.ok(stream);
    const gate = _stateTakeoverGateForTest();
    const before = _stateBeforeSendForTest();
    assert.ok(gate && before);
    const create = channel("undici:request:create");
    const sent = channel("undici:request:bodySent");
    const subscribed = [create.hasSubscribers, sent.hasSubscribers];
    const sessionId = "private-session";
    const headers = { "x-bili-plugin-conversation": sessionId };
    const messages = Array.from({ length: 2200 }, (_, i) => ({ id: `m${i}` }));
    let reads = 0;
    Object.defineProperty(messages[1], "id", { get: () => { reads++; return "m1"; } });
    messages[2198].id = "bad id";
    messages[2199].id = "m0"; // duplicate outside the bounded PF window, not inside it
    pfLearnStamp(headers, 200, new Headers({ "x-bili-pf-seq": "2198" }));
    const adapter = async function* () {
        assert.equal(pfRequestHeaders(headers)["x-bili-pf-tail-ids"], "m2197,%3F,m0");
        const url = "https://private.invalid/v1/responses";
        const init = { method: "POST", body: "{}" };
        assert.equal(await gate(url, { bytes: 2 }, init), true);
        await before(url, init);
        const request = { method: "POST", origin: "http://127.0.0.1", path: "/v1/responses" };
        let wall = 1_800_000_650_000;
        let tick = performance.now();
        const clock = t.mock.method(Date, "now", () => wall);
        const monotonic = t.mock.method(performance, "now", () => tick);
        try {
            create.publish({ request: { ...request, origin: "https://private.invalid" } });
            create.publish({ request });
            sent.publish({ request: { ...request } });
            wall -= 650_000;
            tick += 12.5;
            sent.publish({ request });
            wall += 42;
            tick += 3;
            await new Promise<void>(resolve => setImmediate(resolve));
        } finally {
            clock.mock.restore();
            monotonic.mock.restore();
        }
        yield 1;
    };
    for await (const _ of stream({ sessionId, messages }, adapter)) { /* drain */ }
    assert.deepEqual([create.hasSubscribers, sent.hasSubscribers], subscribed);
    const lines = readFileSync(defaultLogFile(), "utf8").split("\n").filter(line => line.includes("host-hop-ms"));
    assert.equal(lines.length, 1);
    assert.match(lines[0], /createAtMs=1800000650000 sentAtMs=1800000000000 toCreate=[\d.]+ createToSent=12\.5 nextTick=3\.0/);
    assert.doesNotMatch(lines[0], /private|m2197|NaN/);
    assert.equal(reads, 1, "one dispatch snapshot for both collectors");
});

test("DSH strict and watermark IDs keep distinct duplicate, missing and literal '?' semantics", () => {
    const messages = [{ id: "?" }, { id: "second" }];
    assert.deepEqual(strictIds(messages), ["?", "second"]);
    for (const bad of [{ id: "second" }, null, {}, { id: "acp_summary_x" }, { id: "a\u200bb" }]) {
        const mixed = [...messages, bad, { id: "last" }];
        assert.equal(strictIds(mixed), undefined);
        assert.deepEqual(slots(mixed), ["?", "second", bad?.id === "second" ? "second" : "?", "last"]);
    }
});

test("DSH projection preserves frozen history, normalizes only for pairing and rechecks each dispatch", () => {
    const call = Object.freeze({ type: "tool-call", name: "read", id: "c", arguments: "{}" });
    const signed = Object.freeze({ type: "thinking", thinking: "  ", thinkingSignature: "signed" });
    const content = Object.freeze([signed, call]);
    const host: Record<string, unknown>[] = [
        { role: "system", content: "S" },
        { role: "user", id: "u", content: [{ type: "text", text: "hi" }] },
        Object.freeze({ role: "assistant", id: "a", content }),
        { role: "tool", id: "t", toolCallId: "c", content: [{ type: "text", text: "result" }] },
    ];
    const wire = { input: [
        { type: "message", role: "user", content: "hi" },
        { type: "function_call", call_id: "c", name: "read", arguments: "{}" },
        { type: "function_call_output", call_id: "c", output: "result" },
    ] };
    const original = JSON.stringify({ host, wire });
    assert.equal(canStamp(host), true);
    assert.deepEqual(envelope(wire, host), ["u", "a", "t"]);
    assert.equal(JSON.stringify({ host, wire }), original);
    host[3] = { ...host[3], toolCallId: "" };
    assert.equal(canStamp(host), false);
    assert.equal(envelope(wire, host), undefined);
    assert.equal(canStamp([{ role: "assistant", content: [call] }]), false);
});
