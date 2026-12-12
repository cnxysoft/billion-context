import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import type { IncomingMessage, ServerResponse } from "node:http";
import test from "node:test";
import { createCore, defaultConfig, type CoreMessage } from "acp-kernel";
import type { ProxyOptions } from "../src/config.ts";
import { withFetchTransport } from "../src/fetch-transport.ts";
import { SessionStore, _setStoreForTest } from "../src/persist.ts";
import { DshResponsesStreamTiming, pipePluginResponsesWithStrip } from "../src/plugin.ts";
import type { Prepared } from "../src/server.ts";
import { forward } from "../src/server/relay.ts";
import { getSession } from "../src/session.ts";

process.env.NODE_ENV = "test";
process.env.BILI_FAKE_COMPLETION_RETRIES = "0";
_setStoreForTest(new SessionStore({ enabled: false }));

const prefix = "[dsh-responses-stream-timing] ";
const frame = (type: string, fields: Record<string, unknown> = {}) => "data: " + JSON.stringify({ type, ...fields }) + "\n\n";
const text = (delta: string) => frame("response.output_text.delta", { delta });
const completed = frame("response.completed", { response: { id: "secret-response", status: "completed", output: [] } });

class Sink extends EventEmitter {
    wire = "";
    destroyed = false;
    writable = true;
    writableEnded = false;
    writeHead() {}
    write(chunk: Buffer | string) {
        this.wire += chunk.toString();
        return true;
    }
    end() { this.writableEnded = true; }
}

function capture() {
    const lines: string[] = [];
    const log = (_level: string, msg: string) => { if (msg.startsWith(prefix)) lines.push(msg.slice(prefix.length)); };
    return { log, lines, result() {
        assert.equal(lines.length, 1);
        assert.doesNotMatch(lines[0], /secret/);
        return JSON.parse(lines[0]) as Record<string, number | string>;
    } };
}

test("stream timing captures wall time at fetch even when wall and monotonic clocks diverge", t => {
    const c = capture();
    let wall = 1797106960981;
    let mono = 1_000;
    t.mock.method(Date, "now", () => wall);
    const timing = new DshResponsesStreamTiming(c.log, () => mono);
    wall += 650_500;
    mono += 23;
    timing.headers();
    wall -= 900_000;
    mono += 57;
    timing.finish(false);
    const m = c.result();
    assert.equal(m.fetchAtMs, 1797106960981);
    assert.equal(m.headersMs, 23);
    assert.equal(m.endMs, 80);
});

// Zero prefetch: scripted arrivals advance a monotonic clock only inside read().
function stream(parts: string[], tick = () => {}) {
    let i = 0;
    return new ReadableStream<Uint8Array>({ pull(controller) {
        tick();
        if (i === parts.length) controller.close();
        else controller.enqueue(Buffer.from(parts[i++]));
    } }, { highWaterMark: 0 });
}

function pipe(source: ReadableStream<Uint8Array>, sink: Sink, timing: DshResponsesStreamTiming,
    retry?: () => Promise<ReadableStream<Uint8Array> | null>) {
    return pipePluginResponsesWithStrip(source, sink as unknown as ServerResponse, undefined, undefined, retry,
        undefined, undefined, undefined, undefined, undefined, false, undefined, timing);
}

test("DSH Responses separates framing, useful deltas, filtered text, write acceptance, drain and EOF", async () => {
    let now = 0;
    const c = capture();
    const timing = new DshResponsesStreamTiming(c.log, () => now);
    now = 5;
    timing.headers();
    const sink = new Sink();
    const created = frame("response.created", { response: { id: "secret-id" } }) + text("");
    const reasoning = frame("response.reasoning_summary_text.delta", { delta: "secret-thought" });
    const answer = text("secret-answer");
    const tool = frame("response.function_call_arguments.delta", { delta: "secret-args" });
    const source = stream([": ping\n\n", created, reasoning, text("\n"), answer, tool, completed], () => { now += 10; });
    const write = sink.write.bind(sink);
    sink.write = chunk => {
        write(chunk);
        if (chunk.toString() !== reasoning) return true;
        queueMicrotask(() => { now += 32; sink.emit("drain"); });
        return false;
    };
    await pipe(source, sink, timing);
    assert.equal(sink.wire, created + reasoning + answer + tool + completed);
    const m = c.result();
    assert.equal(typeof m.fetchAtMs, "number");
    assert.deepEqual(m, {
        fetchAtMs: m.fetchAtMs, outcome: "completed", headersMs: 5, chunks: 7, firstChunkMs: 15, lastChunkMs: 107,
        firstWriteMs: 25, deltas: 4, firstDeltaMs: 35, firstDeltaWriteMs: 35, firstTextDeltaMs: 77, firstTextWriteMs: 87,
        lastDeltaMs: 97, lastDeltaWriteMs: 97, maxChunkGapMs: 42, maxDeltaGapMs: 42, maxReadWaitMs: 10,
        backpressureCount: 1, backpressureMs: 32, maxBackpressureMs: 32,
        completedMs: 107, completedWriteMs: 107, eofMs: 117, endMs: 117,
    });
});

test("synchronous commit and timer lateness are separate from the observed header time", () => {
    let now = 100;
    const c = capture();
    const timing = new DshResponsesStreamTiming(c.log, () => now);
    now += 2_315;
    timing.commit(280, 250);
    now += 450;
    timing.headers();
    timing.commit(2_765); // finally runs again, but the commit was already consumed
    timing.finish(false);
    const m = c.result();
    assert.equal(m.commitTimerLagMs, 30);
    assert.equal(m.commitStartMs, 280);
    assert.equal(m.commitEndMs, 2_315);
    assert.equal(m.headersMs, 2_765);
});

test("a held text tail is timed on release rather than on receipt", async () => {
    let now = 0;
    const c = capture();
    const sink = new Sink();
    const timing = new DshResponsesStreamTiming(c.log, () => now);
    await pipe(stream([text("\x3c"), completed], () => { now += 10; }), sink, timing);
    assert.match(sink.wire, /"delta":"\x3c"/);
    const m = c.result();
    assert.equal(m.firstDeltaMs, 10);
    assert.equal(m.firstTextWriteMs, 20);
    assert.equal(m.lastDeltaWriteMs, 20);
});

test("missing points stay absent; failed, incomplete and synthetic terminal events are not successes", async () => {
    for (const [wire, outcome] of [
        [frame("response.failed"), "failed"], [frame("response.incomplete"), "incomplete"],
        [frame("error", { message: "secret-error" }) + completed, "failed"],
        ["data: [DONE]\n\n", "missing_completed"], [": ping\n\n", "missing_completed"],
    ]) {
        const c = capture();
        await pipe(stream([wire]), new Sink(), new DshResponsesStreamTiming(c.log));
        const m = c.result();
        assert.equal(m.outcome, outcome);
        assert.equal(m.deltas, 0);
        for (const key of ["firstDeltaMs", "firstDeltaWriteMs", "lastDeltaMs", "maxChunkGapMs", "maxDeltaGapMs"]) assert.ok(!(key in m));
        if (!wire.includes(completed)) assert.ok(!("completedMs" in m));
    }
});

test("client close while draining and reader rejection never simulate EOF", async () => {
    const c = capture();
    const sink = new Sink();
    sink.write = () => {
        queueMicrotask(() => { sink.destroyed = true; sink.emit("close"); });
        return false;
    };
    await pipe(stream([text("secret"), completed]), sink, new DshResponsesStreamTiming(c.log));
    assert.equal(c.result().outcome, "client_closed");
    assert.equal(c.result().backpressureCount, 1);
    assert.ok(!("eofMs" in c.result()));
    const failed = capture();
    await pipe(new ReadableStream({ start(ctrl) { ctrl.error(new Error("test cut")); } }), new Sink(), new DshResponsesStreamTiming(failed.log));
    assert.equal(failed.result().outcome, "pipe_error");
    assert.ok(!("eofMs" in failed.result()));
});

test("zero-byte and empty-turn retries never splice timestamps from different attempts", async () => {
    for (const initial of [[], [frame("response.reasoning_summary_text.delta", { delta: "secret-thought" }), completed]]) {
        const c = capture();
        const sink = new Sink();
        await pipe(stream(initial), sink, new DshResponsesStreamTiming(c.log), async () => stream([text("retry"), completed]));
        assert.match(sink.wire, /retry/);
        assert.deepEqual(c.lines, []);
    }
});

test("relay emits one content-free summary only on the live DSH plugin path", async () => {
    const config = defaultConfig(200_000);
    const url = "http://127.0.0.1/v1/responses";
    const opts: ProxyOptions = {
        host: "127.0.0.1", port: 0, upstream: url, routes: {}, proxy: "", proxyMode: "direct", proxySource: "direct",
        modelContextLimit: 200_000, kernelConfig: config, compress: { injectTool: false, injectNudge: false },
        promptCache: { routing: "auto" }, compat: { roles: {} }, streamErrorShape: "protocol", sessionHeader: "x-acp-session",
        log: true, debug: false, passthrough: false, passthroughSource: null, autoUpdate: false, autoRestartOnUpdate: false,
        updateTag: "latest", advisoryCheck: false, releaseNotesCheck: false, mitm: { enabled: false, domains: [] },
    };
    const body = JSON.stringify({ model: "secret-model", stream: true, input: [{ role: "user", content: "secret-input" }] });
    const messages: CoreMessage[] = [{ id: "m1", role: "user", contentType: "text", text: "secret-input" }];
    const wire = text("secret-output") + completed;
    for (const mode of ["dsh", "sticky", "commitFirst", "other", "quiet", "buffered", "refold"]) {
        const session = getSession("secret-session-" + mode);
        session.metadata.pluginAgent = "dsh";
        const prepared: Prepared = { body, session, processedMessages: messages, originalMessages: messages,
            protocol: "responses", stream: true, pluginMode: true, compressInjected: false };
        const req = { method: "POST", url, headers: { "content-type": "application/json",
            "x-bili-plugin": mode === "sticky" ? undefined : mode === "other" ? "pi" : "dsh" } } as unknown as IncomingMessage;
        const sink = new Sink();
        const c = capture();
        let calls = 0;
        let committed = false;
        let resolve!: () => void;
        const durable = new Promise<void>(done => { resolve = done; });
        if (mode !== "sticky") {
            prepared.deferredDurabilityCommit = () => {
                if (committed) return;
                assert.equal(sink.wire, "");
                committed = true;
                resolve();
            };
        }
        process.env.BILI_FAKE_COMPLETION_RETRIES = mode === "buffered" ? "1" : "0";
        await withFetchTransport(async () => {
            if (++calls === 1 && mode === "refold") return new Response(JSON.stringify({ error: {
                type: "invalid_request_error", message: "prompt is too long: 130000 tokens > 128000 maximum",
            } }), { status: 400 });
            if (mode === "commitFirst") {
                // Keep the loop alive for the unref'ed timer, without racing a sleep.
                const timeout = setTimeout(() => resolve(), 5_000);
                try { await durable; } finally { clearTimeout(timeout); }
                assert.equal(committed, true);
            }
            return new Response(stream([wire]), { headers: { "content-type": "text/event-stream" } });
        }, () => forward(req, sink as unknown as ServerResponse, { ...opts, log: mode !== "quiet" }, body,
            prepared, createCore(), config, c.log, undefined, "timing", undefined,
            async () => ({ body: body + " ", prepared: { ...prepared, body: body + " " } })));
        assert.equal(calls, mode === "refold" ? 2 : 1, mode);
        assert.equal(sink.wire, wire, mode);
        if (mode === "dsh" || mode === "sticky" || mode === "commitFirst") {
            const m = c.result();
            assert.equal(m.outcome, "completed");
            if (mode === "sticky") {
                assert.ok(!("commitStartMs" in m));
            } else {
                assert.equal(committed, true);
                assert.ok(m.commitEndMs >= m.commitStartMs);
                if (mode === "commitFirst") {
                    assert.equal(typeof m.commitTimerLagMs, "number");
                    assert.ok(m.commitEndMs <= m.headersMs);
                } else {
                    assert.ok(!("commitTimerLagMs" in m));
                    assert.ok(m.commitStartMs >= m.headersMs && m.commitEndMs <= m.firstChunkMs);
                }
            }
            let previous = 0;
            for (const key of ["headersMs", "firstChunkMs", "firstDeltaMs", "firstDeltaWriteMs", "completedMs", "completedWriteMs", "eofMs", "endMs"]) {
                const t = m[key];
                assert.ok(typeof t === "number" && t >= previous, key);
                previous = t;
            }
        } else assert.deepEqual(c.lines, [], mode);
    }
});
