import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import type { ServerResponse } from "node:http";
import test from "node:test";
import { DshAnthropicStreamTiming, pipePluginChatWithStrip } from "../src/plugin.ts";

class Sink extends EventEmitter {
    wire = "";
    destroyed = false;
    writableEnded = false;
    write(chunk: Buffer | string) { this.wire += chunk.toString(); return true; }
    end() { this.writableEnded = true; }
}

const event = (value: Record<string, unknown>) => `event: ${String(value.type)}\ndata: ${JSON.stringify(value)}\n\n`;
const text = event({ type: "content_block_delta", index: 2, delta: { type: "text_delta", text: "PRIVATE visible" } });
const thinking = event({ type: "content_block_delta", index: 1, delta: { type: "thinking_delta", thinking: "PRIVATE thought" } });
const empty = event({ type: "content_block_delta", index: 2, delta: { type: "text_delta", text: "" } });
const tool = event({ type: "content_block_delta", index: 3, delta: { type: "input_json_delta", partial_json: "PRIVATE args" } });
const stop = event({ type: "message_stop" });

function scripted(parts: string[], onRead: () => void = () => {}) {
    let i = 0;
    return new ReadableStream<Uint8Array>({ pull(c) {
        onRead();
        if (i === parts.length) c.close();
        else c.enqueue(Buffer.from(parts[i++]));
    } }, { highWaterMark: 0 });
}

test("DSH Anthropic timing classifies parsed deltas, measures write acceptance, and preserves SSE bytes", async () => {
    let now = 10;
    const logs: string[] = [];
    const timing = new DshAnthropicStreamTiming((_level, line) => logs.push(line), () => now);
    timing.headers();
    timing.commit(2);
    const sink = new Sink();
    const wire = thinking + empty + tool + text + stop;
    const parts = [wire.slice(0, 31), wire.slice(31, 89), wire.slice(89)];
    await pipePluginChatWithStrip(scripted(parts, () => { now += 5; }), sink as unknown as ServerResponse, "anthropic",
        undefined, () => {}, async () => null, undefined, false, "", { status: 200 },
        undefined, "protocol", false, undefined, "error", timing);
    assert.equal(sink.wire, wire);
    assert.equal(logs.length, 1);
    assert.doesNotMatch(logs[0], /PRIVATE/);
    const m = JSON.parse(logs[0].slice(logs[0].indexOf("{"))) as Record<string, unknown>;
    assert.equal(m.outcome, "completed");
    assert.equal(m.thinkingDeltas, 1);
    assert.equal(m.emptyDeltas, 1);
    assert.equal(m.nonTextDeltas, 1);
    assert.equal(m.textDeltas, 1);
    assert.equal(typeof m.firstChunkMs, "number");
    assert.equal(typeof m.firstTextDeltaMs, "number");
    assert.equal(typeof m.firstTextWriteMs, "number");
    assert.equal(typeof m.commitStartMs, "number");
    assert.equal(typeof m.headersMs, "number");
});

test("retry invalidation emits no mixed-attempt timings", () => {
    const logs: string[] = [];
    const timing = new DshAnthropicStreamTiming((_level, line) => logs.push(line), () => 1);
    timing.invalidate();
    timing.finish("upstream_cut");
    assert.deepEqual(logs, ["[dsh-anthropic-stream-timing] {\"outcome\":\"retry_excluded\"}"]);
});

test("timing logger failure cannot fail stream completion", () => {
    const timing = new DshAnthropicStreamTiming(() => { throw new Error("diagnostic sink failed"); }, () => 7);
    assert.doesNotThrow(() => timing.finish("completed"));
});

test("client close is distinguished from a clean upstream terminal", async () => {
    let now = 0;
    const logs: string[] = [];
    const timing = new DshAnthropicStreamTiming((_level, line) => logs.push(line), () => ++now);
    const sink = new Sink();
    const write = sink.write.bind(sink);
    sink.write = chunk => { const accepted = write(chunk); sink.destroyed = true; return accepted; };
    await pipePluginChatWithStrip(scripted([text, stop]), sink as unknown as ServerResponse, "anthropic",
        undefined, () => {}, async () => null, undefined, false, "", { status: 200 },
        undefined, "protocol", false, undefined, "error", timing);
    const m = JSON.parse(logs[0].slice(logs[0].indexOf("{"))) as Record<string, unknown>;
    assert.equal(m.outcome, "client_closed");
});
