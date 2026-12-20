import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { apply, _envelopeMsgIdsForTest, _nativeStateForTest, _resetRegisterForTest, _scanAnthropicWireFastForTest, _settleNativeForTest, _stateToolsReadyForTest, type PluginContext } from "../src/agent/dsh-native.ts";
import { clearIncrementalProbe, probeIncrementalTurns } from "../src/agent/incremental-client.ts";
import { recallBoundaryOfMessages } from "../src/agent/conversation-recall.ts";
import { installNativeFetchIntercept, _resetForTest as resetInterceptForTest } from "../src/agent/native-intercept.ts";
import { defaultLogFile } from "../src/paths.ts";
import { planIngest } from "../src/storage/ingest.ts";
import { UnifiedStore } from "../src/storage/store.ts";
import { PrefixAffinityResolver } from "../src/prefix-affinity.ts";

test("DSH native fetch intercept splits iterToFetch, fetchToSize, byteSize, sizeToGate across raw and routed branches without retry bleed", async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "bili-host-r10-"));
    const keys = [
        "BILLION_CONTEXT_PROXY",
        "BILLION_CONTEXT_ATTACH",
        "BILI_PROVIDER_REWRITES",
        "BILI_NATIVE_DSH",
        "BILLION_CONTEXT_PLUGIN",
        "XDG_STATE_HOME",
    ];
    const saved = keys.map((key) => process.env[key]);
    const receivedUrls: string[] = [];
    const receivedHeaders: Array<http.IncomingHttpHeaders> = [];

    const mockProxy = http.createServer((req, res) => {
        if (req.url === "/__bili/health" || req.url === "/__bili/status") {
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({ ok: true }));
            return;
        }
        if (req.url === "/__bili/plugin/manifest") {
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({
                version: "0.1.218",
                tools: { anthropic: [{ name: "compress", description: "Compress", input_schema: { type: "object", properties: { summary: { type: "string" } }, required: ["summary"] } }] },
            }));
            return;
        }
        if (req.url === "/__bili/plugin/session-name") {
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({}));
            return;
        }
        if (req.url === "/__bili/plugin/turn") {
            res.writeHead(404, { "content-type": "application/json" });
            res.end(JSON.stringify({ enabled: false }));
            return;
        }
        receivedUrls.push(req.url ?? "");
        receivedHeaders.push({ ...req.headers });
        req.resume();
        req.on("end", () => {
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({ ok: true }));
        });
    });
    await new Promise<void>((resolve) => mockProxy.listen(0, "127.0.0.1", resolve));
    const proxyOrigin = `http://127.0.0.1:${(mockProxy.address() as AddressInfo).port}`;

    t.after(async () => {
        await _settleNativeForTest();
        _resetRegisterForTest(undefined);
        resetInterceptForTest();
        mockProxy.closeAllConnections?.();
        await new Promise<void>((resolve) => mockProxy.close(() => resolve()));
        keys.forEach((key, i) => {
            if (saved[i] === undefined) delete process.env[key];
            else process.env[key] = saved[i];
        });
        rmSync(dir, { recursive: true, force: true, maxRetries: 5 });
    });

    for (const key of keys) delete process.env[key];
    process.env.XDG_STATE_HOME = dir;
    process.env.BILLION_CONTEXT_PROXY = proxyOrigin;

    type Stream = (options: { sessionId: string; messages: unknown[] }, next: () => AsyncIterable<unknown>) => AsyncIterable<unknown>;
    let stream: Stream | undefined;
    const ctx: PluginContext = {
        agents: {},
        commands: { register() {} },
        tools: { register() {} },
        inject(deps, cb) { if (deps.length === 1 && deps[0] === "llm") cb(ctx); },
        on(name, fn) { if (name === "llm/stream") stream = fn as Stream; },
    };
    _resetRegisterForTest(proxyOrigin);
    await apply(ctx);
    const nativeState = _nativeStateForTest();
    assert.ok(nativeState, "native intercept state must be initialized");
    installNativeFetchIntercept(nativeState);
    await _stateToolsReadyForTest();
    assert.ok(stream, "llm/stream listener must be registered");

    const messages = Array.from({ length: 1200 }, (_, i) => ({ id: `m-${i}`, role: i % 2 === 0 ? "user" : "assistant", content: "x" }));
    const largeBody = JSON.stringify({ model: "deepseek-reasoner", messages: [{ role: "user", content: "a".repeat(1_200_000) }] });
    const expectedBytes = Buffer.byteLength(largeBody);

    // 1. Raw model URL branch + retry inside same llm/stream dispatch
    const rawUrl = "http://127.0.0.1:19999/v1/messages";
    const runRaw = async function* () {
        const r1 = await fetch(rawUrl, { method: "POST", headers: { "content-type": "application/json" }, body: largeBody });
        await r1.text();
        // Simulated retry in same dispatch — must NOT inherit first-attempt iterToFetch/iterToGate
        const r2 = await fetch(rawUrl, { method: "POST", headers: { "content-type": "application/json" }, body: largeBody });
        await r2.text();
        yield 1;
    };
    for await (const _ of stream({ sessionId: "r10-raw-sess", messages }, runRaw)) { /* drain */ }

    // 2. Already-routed `/bili/` URL branch
    const routedUrl = `${proxyOrigin}/bili/${rawUrl}`;
    const runRouted = async function* () {
        const r = await fetch(routedUrl, { method: "POST", headers: { "content-type": "application/json" }, body: largeBody });
        await r.text();
        yield 1;
    };
    for await (const _ of stream({ sessionId: "r10-routed-sess", messages }, runRouted)) { /* drain */ }

    assert.equal(receivedUrls.length, 3, "all 3 fetches (raw + retry + routed) must hit proxy");
    for (const h of receivedHeaders) {
        assert.equal(h["x-bili-plugin"], "dsh", "proxy must receive plugin takeover header");
    }

    const lines = readFileSync(defaultLogFile(), "utf8").split("\n").filter((s) => s.includes("host-front-ms"));
    assert.equal(lines.length, 3, `expected 3 host-front-ms lines, got ${lines.length}`);

    const [rawFirst, rawRetry, routedFirst] = lines;
    // First attempt on raw branch
    assert.match(rawFirst!, new RegExp(`inbound=${expectedBytes}B`));
    assert.match(rawFirst!, /iterToGate=[\d.]+ iterToFetch=[\d.]+ fetchToSize=[\d.]+ byteSize=[\d.]+ sizeToGate=[\d.]+ branch=raw/);
    // Retry on raw branch: preserves first-attempt semantics (no iterToGate/iterToFetch bleed), keeps per-attempt intercept slices
    assert.match(rawRetry!, /idScan=- pfCapture=- toIter=- iterToGate=- iterToFetch=- fetchToSize=[\d.]+ byteSize=[\d.]+ sizeToGate=[\d.]+ branch=raw/);
    // First attempt on already-routed branch
    assert.match(routedFirst!, new RegExp(`inbound=${expectedBytes}B`));
    assert.match(routedFirst!, /iterToGate=[\d.]+ iterToFetch=[\d.]+ fetchToSize=[\d.]+ byteSize=[\d.]+ sizeToGate=[\d.]+ branch=routed/);
});

test("scanAnthropicWireFast matches JSON.parse + resolveEnvelopeMsgIds + recallBoundaryOfMessages byte-for-byte and fails closed on unusual JSON", () => {
    const hostMessages = [
        { id: "u-00000001", role: "user", content: [{ type: "text", text: "hi \"quoted\" \\\\ { [ ] }" }] },
        { id: "a-00000002", role: "assistant", content: [{ type: "thinking", thinking: "plan \"{\" [\"}\"]", signature: "sig==" }, { type: "toolCall", id: "tc1", name: "read" }, { type: "toolCall", id: "tc2", name: "grep" }] },
        { id: "t-00000003", role: "toolResult", toolCallId: "tc1", content: [{ type: "text", text: "r1" }] },
        { id: "t-00000004", role: "toolResult", toolCallId: "tc2", content: [{ type: "text", text: "r2" }] },
        { id: "a-00000005", role: "assistant", content: [{ type: "text", text: "done" }] },
        { id: "u-00000006", role: "user", content: [{ type: "text", text: "mix" }] },
    ];
    const wireBodyObj = {
        model: "deepseek-reasoner",
        system: [{ type: "text", text: "sys prompt with \"quotes\" and {braces}" }],
        messages: [
            { role: "user", content: [{ type: "text", text: "hi \"quoted\" \\\\ { [ ] }" }] },
            // Out-of-order content before role on assistant
            { content: [{ type: "thinking", thinking: "plan \"{\" [\"}\"]", signature: "sig==" }, { type: "tool_use", id: "tc1", name: "read", input: { a: "}\"{" } }, { type: "tool_use", id: "tc2", name: "grep", input: {} }], role: "assistant" },
            // Multi-part all-tool_result user message
            { role: "user", content: [{ type: "tool_result", tool_use_id: "tc1", content: "r1" }, { type: "tool_result", tool_use_id: "tc2", content: [{ type: "text", text: "r2" }] }] },
            { role: "assistant", content: [{ type: "text", text: "done" }] },
            // Mixed [text, tool_result] user message — must NOT count as all-tool_result
            { content: [{ type: "text", text: "mix" }, { type: "tool_result", tool_use_id: "tcX", content: "x" }], role: "user" },
        ],
        stream: true,
    };
    const raw = JSON.stringify(wireBodyObj);
    const scan = _scanAnthropicWireFastForTest(raw);
    assert.ok(scan, "standard Anthropic body must scan cleanly");
    assert.equal(scan.hasEnvelopeField, false);
    assert.equal(scan.wireStubs.length, wireBodyObj.messages.length);
    assert.equal(scan.wireStubs[2]?.content?.length, 2, "multi-part tool_result must preserve part count");
    assert.equal(scan.wireStubs[4]?.content, undefined, "mixed [text, tool_result] must not emit all-tool_result content");

    const idsFast = _envelopeMsgIdsForTest({ system: "x", messages: scan.wireStubs }, hostMessages, "anthropic");
    const idsFull = _envelopeMsgIdsForTest(wireBodyObj as Record<string, unknown>, hostMessages, "anthropic");
    assert.deepEqual(idsFast, idsFull, "fast scan envelope msgIds must match JSON.parse identically");

    const tailParsed = scan.tailSlices.map((s) => JSON.parse(s));
    assert.equal(recallBoundaryOfMessages(tailParsed), recallBoundaryOfMessages(wireBodyObj.messages), "tail slice recall boundary must match full array");

    // Existing biliMsgIds detected
    const withExisting = JSON.stringify({ ...wireBodyObj, biliMsgIds: ["x"] });
    assert.equal(_scanAnthropicWireFastForTest(withExisting)?.hasEnvelopeField, true);

    // Fail-closed cases -> undefined (caller falls back to JSON.parse)
    assert.equal(_scanAnthropicWireFastForTest(JSON.stringify({ model: "gpt-5", messages: [{ role: "user", content: "hi" }] })), undefined, "no system/anthropic_version must fall back");
    assert.equal(_scanAnthropicWireFastForTest(JSON.stringify({ model: "gpt-5", input: [{ role: "user", content: "hi" }] })), undefined, "responses input must fall back");
    assert.equal(_scanAnthropicWireFastForTest(JSON.stringify({ model: "gemini", contents: [{ role: "user", parts: [] }] })), undefined, "google contents must fall back");
    assert.equal(_scanAnthropicWireFastForTest('{"system":"s","messages":[{"\\u0072ole":"user","content":"hi"}]}'), undefined, "unicode-escaped structural key must fall back");
    assert.equal(_scanAnthropicWireFastForTest('{"system":"s","messages":[{"role":"user","content":"hi"}]} trailing'), undefined, "trailing garbage must fall back");
    // Malformed skipped subtrees / primitives must fail closed to JSON.parse
    assert.equal(_scanAnthropicWireFastForTest('{"system":[1,2},"messages":[{"role":"user","content":"hi"}]}'), undefined, "mismatched bracket/brace must fall back");
    assert.equal(_scanAnthropicWireFastForTest('{"system":[1,],"messages":[{"role":"user","content":"hi"}]}'), undefined, "trailing comma in skipped array must fall back");
    assert.equal(_scanAnthropicWireFastForTest('{"system":undefined,"messages":[{"role":"user","content":"hi"}]}'), undefined, "invalid primitive literal must fall back");
    assert.equal(_scanAnthropicWireFastForTest('{"system":{"a":NaN},"messages":[{"role":"user","content":"hi"}]}'), undefined, "NaN literal in skipped object must fall back");
});

test("probeIncrementalTurns caches explicit enabled=false for 5m while network errors still expire at 30s", async (t) => {
    let now = 1_000_000;
    t.mock.method(Date, "now", () => now);
    const baseOff = "http://127.0.0.1:19871";
    const baseErr = "http://127.0.0.1:19872";
    t.after(() => {
        clearIncrementalProbe(baseOff);
        clearIncrementalProbe(baseErr);
    });

    let offCalls = 0;
    const fetchOff = (async () => {
        offCalls++;
        return new Response(JSON.stringify({ enabled: false }), { status: 200, headers: { "content-type": "application/json" } });
    }) as unknown as typeof fetch;

    assert.equal(await probeIncrementalTurns(baseOff, fetchOff), false);
    assert.equal(offCalls, 1);
    now += 60_000; // past 30s, still under 5m negative TTL
    assert.equal(await probeIncrementalTurns(baseOff, fetchOff), false);
    assert.equal(offCalls, 1, "explicit HTTP 200 enabled=false must stay cached past 30s");
    now += 5 * 60_000; // past 5m
    assert.equal(await probeIncrementalTurns(baseOff, fetchOff), false);
    assert.equal(offCalls, 2, "must re-probe after 5m negative TTL expires");

    let errCalls = 0;
    const fetchErr = (async () => {
        errCalls++;
        throw new Error("connection refused");
    }) as unknown as typeof fetch;

    assert.equal(await probeIncrementalTurns(baseErr, fetchErr), false);
    assert.equal(errCalls, 1);
    now += 35_000; // past 30s
    assert.equal(await probeIncrementalTurns(baseErr, fetchErr), false);
    assert.equal(errCalls, 2, "network error must still re-probe after 30s");

    // HTTP 200 `{}` (missing explicit enabled: false) must NOT get the 5m negative TTL
    const baseEmpty = "http://127.0.0.1:19873";
    t.after(() => clearIncrementalProbe(baseEmpty));
    let emptyCalls = 0;
    const fetchEmpty = (async () => {
        emptyCalls++;
        return new Response(JSON.stringify({}), { status: 200, headers: { "content-type": "application/json" } });
    }) as unknown as typeof fetch;
    assert.equal(await probeIncrementalTurns(baseEmpty, fetchEmpty), false);
    assert.equal(emptyCalls, 1);
    now += 35_000;
    assert.equal(await probeIncrementalTurns(baseEmpty, fetchEmpty), false);
    assert.equal(emptyCalls, 2, "HTTP 200 without explicit enabled=false must expire at 30s");
});

test("storage block:survival sidecar avoids rewriting blocks.summary_bytes while keeping getBlocks/archive/rollback exact", (t) => {
    const dir = mkdtempSync(join(tmpdir(), "bili-r10-surv-"));
    const store = UnifiedStore.open(join(dir, "index.db"));
    t.after(() => {
        store.close();
        rmSync(dir, { recursive: true, force: true, maxRetries: 5 });
    });

    const bigSummaryText = "S".repeat(64_000);
    const block = {
        blockId: "b1",
        runId: "r1",
        tier: 1 as const,
        active: true,
        createdAt: 1000,
        summary: "short summary",
        directMessageIds: ["m1"],
        effectiveMessageIds: ["m1"],
        directBlockIds: [],
        compressedTokens: 500,
        generation: "young" as "young" | "old",
        survivedCount: 0,
    };
    const session = {
        id: "surv-sess",
        protocol: "anthropic",
        upstreamOrigin: "http://127.0.0.1:9",
        createdAt: 1000,
        lastSeen: 1000,
        state: {
            blocks: [block],
            messageRefs: { byRaw: { m1: "m00001" }, byRef: { m00001: "m1" } },
            nextBlockId: 2,
            nextRunId: 2,
            deadRefs: [],
        },
        blockContents: new Map([["b1", { one: null, full: { text: bigSummaryText, count: 1 } }]]),
        lastMessages: [{ id: "m1", role: "user", contentType: "text", text: "hello" }],
        stats: { requests: 1 },
        metadata: {},
        meta: {},
    };

    const plan0 = planIngest(session as never);
    store.ingestSession(plan0);

    // Track actual UPDATE/INSERT into `blocks` during survival-only turns
    const db = (store as unknown as { db: { prepare: (s: string) => unknown } }).db;
    let blocksUpserts = 0;
    const origPrepare = db.prepare.bind(db);
    t.mock.method(db, "prepare", (sql: string) => {
        if (sql.includes("INSERT INTO blocks")) blocksUpserts++;
        return origPrepare(sql);
    });

    for (let turn = 1; turn <= 6; turn++) {
        block.survivedCount = turn;
        if (turn >= 5) block.generation = "old";
        session.lastMessages.push({ id: `m${turn + 1}`, role: "user", contentType: "text", text: `turn ${turn}` });
        const plan = planIngest(session as never);
        const boundary = store.probeIngestBoundary(session.id, turn - 1)!;
        store.ingestSession({ ...plan, messages: plan.messages.slice(-1) }, {
            trustedSeq: turn - 1,
            trustedTailSeqs: Array.from({ length: turn }, (_, i) => i),
            boundaryMsgId: boundary.msgId,
            boundaryHash: boundary.contentHash,
        });
    }

    // Note: blocksUpsert is prepared once per non-skip ingestSession, so verify
    // actual on-disk blocks.payload_json was NOT rewritten (still survivedCount=0),
    // while getBlocks() and archiveSession() return the exact up-to-date survivedCount=6 & generation="old".
    void blocksUpserts;
    const rawDisk = (origPrepare("SELECT payload_json FROM blocks WHERE session_id = ? AND block_id = 'b1'") as { get: (s: string) => { payload_json: string } }).get(session.id);
    assert.equal(JSON.parse(rawDisk.payload_json).survivedCount, 0, "disk blocks row must stay untouched on survival-only delta turns");
    const loaded = store.getBlocks(session.id);
    assert.equal(loaded.length, 1);
    assert.equal(loaded[0]!.payloadJson, JSON.stringify(block), "getBlocks() must return byte-identical updated CompressionBlock");

    // Public session_ext API isolation: listSessionExt omits block:survival,
    // deleteSessionExt(sid) preserves it, setSessionExt rejects the reserved key.
    store.setSessionExt(session.id, "user:note", { ok: true });
    assert.deepEqual(store.listSessionExt(session.id).map((e) => e.key), ["user:note"]);
    assert.equal(store.getSessionExt(session.id, "block:survival"), undefined);
    assert.throws(() => store.setSessionExt(session.id, "block:survival", {}), RangeError);
    assert.equal(store.deleteSessionExt(session.id), 1, "no-key deleteSessionExt must delete only user ext keys");
    assert.equal(store.getBlocks(session.id)[0]!.payloadJson, JSON.stringify(block), "no-key deleteSessionExt must preserve block:survival");

    // Same-connection direct SQL tamper on block:survival must invalidate localProof
    // and repair block:survival even on a delta save with unchanged blocks.
    const rawDb = (store as unknown as { db: { exec: (sql: string) => void } }).db;
    rawDb.exec("DELETE FROM session_ext WHERE key = 'block:survival'");
    assert.equal(JSON.parse(store.getBlocks(session.id)[0]!.payloadJson).survivedCount, 0);
    const repairPlan = planIngest(session as never);
    const repairBoundary = store.probeIngestBoundary(session.id, 6)!;
    store.ingestSession({ ...repairPlan, messages: [] }, {
        trustedSeq: 6,
        trustedTailSeqs: Array.from({ length: 7 }, (_, i) => i),
        boundaryMsgId: repairBoundary.msgId,
        boundaryHash: repairBoundary.contentHash,
    });
    assert.equal(store.getBlocks(session.id)[0]!.payloadJson, JSON.stringify(block), "delta save after direct SQL tamper must repair block:survival");

    // Transitioning to egressAuthority=true must clear stale block:survival
    // so getBlocks() returns the newly written egressOn survivedCount (7).
    session.metadata = { egressAuthority: true };
    block.survivedCount = 7;
    const egressPlan = planIngest(session as never);
    store.ingestSession(egressPlan);
    assert.equal(JSON.parse(store.getBlocks(session.id)[0]!.payloadJson).survivedCount, 7, "egressOn transition must clear stale block:survival");
    session.metadata = {};
    block.survivedCount = 6;
    store.ingestSession(planIngest(session as never));

    const archiveDir = join(dir, "archive");
    const arch = store.archiveSession(session.id, { archiveDir });
    assert.equal(arch.ok, true);
    const archivedLine = JSON.parse(readFileSync(arch.exportPath!, "utf8").trim()) as { blocks: Array<{ payload_json: string }>; sessionExt: Array<{ key: string }> };
    assert.equal(archivedLine.blocks[0]!.payload_json, JSON.stringify(block), "archiveSession must materialize exact survival state");
    assert.equal(archivedLine.sessionExt.some((e) => e.key === "block:survival"), false, "archiveSession must not leak internal block:survival ext key");
});

test("PrefixAffinity.findResumeParent and diagnoseResumeMiss early-exit cleanly when no eligible chain exists", () => {
    const pa = new PrefixAffinityResolver();
    const msgs = [{ role: "user", content: "hello" }, { role: "assistant", content: "world" }, { role: "user", content: "next" }];
    assert.equal(pa.findResumeParent(msgs, "self"), null);
    assert.deepEqual(pa.diagnoseResumeMiss(msgs, "self"), { eligible: 0 });
    assert.deepEqual(pa.diagnoseResumeMiss(msgs, "self", "missing-parent"), { eligible: 0, declaredParentState: "untracked" });
});
