import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { apply, _resetRegisterForTest, _stateBeforeSendForTest, _stateTakeoverGateForTest, type PluginContext } from "../src/agent/dsh-native.ts";
import { defaultLogFile } from "../src/paths.ts";

test("DSH reports first-dispatch host boundary slices without changing IDs or including retry time", async t => {
    const dir = mkdtempSync(join(tmpdir(), "bili-host-r9-"));
    const keys = ["BILLION_CONTEXT_PROXY", "BILLION_CONTEXT_ATTACH", "BILI_PROVIDER_REWRITES", "BILI_NATIVE_DSH", "BILLION_CONTEXT_PLUGIN", "XDG_STATE_HOME"];
    const saved = keys.map(key => process.env[key]);
    t.after(() => {
        _resetRegisterForTest(undefined);
        keys.forEach((key, i) => {
            if (saved[i] === undefined) delete process.env[key];
            else process.env[key] = saved[i];
        });
        rmSync(dir, { recursive: true, force: true, maxRetries: 5 });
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

    const messages = Array.from({ length: 55_000 }, (_, i) => ({ id: `synthetic-${i}` }));
    const sessionId = "synthetic-r9-session";
    const url = "https://example.invalid/v1/messages";
    const init: RequestInit = { method: "POST", body: "{}" };
    const adapter = async function* () {
        assert.equal(await gate(url, { bytes: 86 * 1024 * 1024 }, init), true);
        await before(url, init);
        const retry = { method: "POST", body: "{}" };
        assert.equal(await gate(url, { bytes: 86 * 1024 * 1024 }, retry), true);
        await before(url, retry);
        yield 1;
    };
    for await (const _ of stream({ sessionId, messages }, adapter)) { /* drain synthetic dispatch */ }

    const smallInit: RequestInit = { method: "POST", body: "{}" };
    const small = async function* () {
        assert.equal(await gate(url, { bytes: 2 }, smallInit), true);
        await before(url, smallInit);
        yield 1;
    };
    for await (const _ of stream({ sessionId, messages: [{ id: "small-id" }] }, small)) { /* below diagnostic gate */ }

    assert.equal(messages[0].id, "synthetic-0");
    assert.equal(messages.at(-1)?.id, "synthetic-54999");
    assert.equal(smallInit.body, "{}");
    const lines = readFileSync(defaultLogFile(), "utf8").split("\n").filter(s => s.includes("host-front-ms"));
    assert.equal(lines.length, 2, "only the large request and its retry emit the diagnostic");
    const [line] = lines;
    assert.ok(line, "large synthetic dispatch emits the host-front diagnostic");
    assert.match(line, /idScan=[\d.]+ pfCapture=[\d.]+ toIter=[\d.]+ iterToGate=[\d.]+/);
    assert.doesNotMatch(line, /synthetic-r9-session|synthetic-0|synthetic-54999/);
    assert.match(lines[1], /idScan=- pfCapture=- toIter=- iterToGate=-/);
});
