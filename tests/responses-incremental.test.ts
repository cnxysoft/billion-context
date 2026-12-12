import { test, beforeEach, afterEach } from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { once } from "node:events";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { defaultConfig } from "acp-kernel";
import type { ResponseInputItem, ResponsesRequestBody } from "acp-kernel/wire";
import {
    DEFAULT_RESPONSES_CACHE_MAX_ENTRIES,
    DEFAULT_RESPONSES_CACHE_TTL_MS,
    hasAnyPendingResponsesSlice,
    MAX_RESPONSES_CACHE_MAX_ENTRIES,
    MAX_RESPONSES_CACHE_TTL_MS,
    MIN_RESPONSES_CACHE_TTL_MS,
    normalizeUpstreamUrlKey,
    RESPONSES_INC_ACK_COUNT_HEADER,
    RESPONSES_INC_ACK_HASH_HEADER,
    RESPONSES_INC_BASE_COUNT_HEADER,
    RESPONSES_INC_BASE_HASH_HEADER,
    RESPONSES_INC_CAP_HEADER,
    RESPONSES_INC_CLIENT_HEADERS,
    RESPONSES_INC_MODE_HEADER,
    RESPONSES_INC_RESYNC_HEADER,
    RESPONSES_INC_TURN_HEADER,
    responsesCacheMaxEntries,
    responsesCacheTtlMs,
    ResponsesIncrementalClient,
    restorePendingResponsesSliceByBody,
    streamSha256Utf8,
} from "../src/agent/responses-incremental.ts";
import {
    _resetForTest as resetNativeInterceptForTest,
    installNativeFetchIntercept,
    outgoingHeadersOf,
    type NativeInterceptState,
} from "../src/agent/native-intercept.ts";
const PLUGIN_CONVERSATION_HEADER = "x-bili-plugin-conversation";
import { clearResponsesPrefixCache, evictResponsesPrefixEntry, getResponsesPrefixCacheStats } from "../src/server/responses-prefix-cache.ts";
import { setLogCapture } from "../src/logger.ts";
import { startServer } from "../src/server.ts";
import type { ProxyOptions } from "../src/config.ts";
import { _setForTest as setRegistryForTest } from "../src/registry.ts";
import { _resetSessionsForTest } from "../src/session.ts";

process.env.NODE_ENV = "test";
process.env.BILI_PERSIST = "0";

function makeBaseHistory(pairCount: number, padLen = 180): ResponseInputItem[] {
    const items: ResponseInputItem[] = [
        { type: "message", role: "developer", content: "You are a helpful coding assistant. Never mention previous_response_id in user replies." },
    ];
    for (let i = 0; i < pairCount; i++) {
        const pad = `中文测试🚀_${i}_` + "x".repeat(padLen);
        items.push({
            type: "message",
            role: "user",
            content: [{ type: "input_text", text: `User turn ${i}: ${pad}` }],
        } as unknown as ResponseInputItem);
        items.push({
            type: "message",
            role: "assistant",
            content: [{ type: "output_text", text: `Assistant reply ${i}: ${pad}` }],
        } as unknown as ResponseInputItem);
    }
    return items;
}

function makeFakeUpstream() {
    const received: Array<{
        url: string;
        headers: http.IncomingHttpHeaders;
        body: ResponsesRequestBody;
        rawBytes: number;
    }> = [];
    const server = http.createServer((req, res) => {
        const chunks: Buffer[] = [];
        req.on("data", (c: Buffer) => chunks.push(c));
        req.on("end", () => {
            const buf = Buffer.concat(chunks);
            const parsed = JSON.parse(buf.toString("utf8")) as ResponsesRequestBody;
            received.push({
                url: req.url ?? "",
                headers: { ...req.headers },
                body: parsed,
                rawBytes: buf.length,
            });
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({
                id: `resp_${received.length}`,
                object: "response",
                status: "completed",
                output: [{ type: "message", role: "assistant", content: [{ type: "output_text", text: `ok-${received.length}` }] }],
                usage: { input_tokens: 100, output_tokens: 10, total_tokens: 110 },
            }));
        });
    });
    return {
        received,
        start: () => new Promise<string>((resolve) => {
            server.listen(0, "127.0.0.1", () => {
                const { port } = server.address() as AddressInfo;
                resolve(`http://127.0.0.1:${port}`);
            });
        }),
        close: () => new Promise<void>((resolve) => {
            server.closeAllConnections?.();
            server.close(() => resolve());
        }),
    };
}

function makeProxyOptions(upstreamOrigin: string): ProxyOptions {
    setRegistryForTest({});
    return {
        port: 0,
        host: "127.0.0.1",
        upstream: upstreamOrigin,
        routes: { [upstreamOrigin]: {} },
        modelContextLimit: 200_000,
        kernelConfig: defaultConfig(200_000),
        compress: { injectTool: false, injectNudge: false },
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
    } as unknown as ProxyOptions;
}

async function closeServer(srv: http.Server): Promise<void> {
    srv.closeAllConnections?.();
    await new Promise<void>((resolve) => srv.close(() => resolve()));
}

beforeEach(() => {
    clearResponsesPrefixCache();
    _resetSessionsForTest();
    resetNativeInterceptForTest();
    delete process.env.BILI_RESPONSES_INCREMENTAL;
    delete process.env.BILI_RESPONSES_PREFIX_CACHE;
});

afterEach(() => {
    clearResponsesPrefixCache();
    _resetSessionsForTest();
    resetNativeInterceptForTest();
    delete process.env.BILI_RESPONSES_INCREMENTAL;
    delete process.env.BILI_RESPONSES_PREFIX_CACHE;
});

test("streamSha256Utf8 matches Buffer UTF-8 SHA-256 across 65536-char surrogate-pair boundaries, CJK, and lone surrogates", () => {
    // Place a 4-byte emoji (UTF-16 surrogate pair: 2 code units) straddling exact index 65535..65536
    const before = "a".repeat(65_535);
    const emoji = "🚀"; // \uD83D\uDE80
    const cjk = "你好世界测试字符串";
    const loneHigh = "\uD83D";
    const loneLow = "\uDE80";
    const cases = [
        before + emoji + "tail",
        "中".repeat(40_000) + emoji.repeat(500) + cjk,
        "b".repeat(65_535) + loneHigh + "X" + "c".repeat(65_534) + loneLow + "Y",
        emoji.repeat(70_000),
        "",
    ];
    for (const s of cases) {
        const expected = createHash("sha256").update(Buffer.from(s, "utf8")).digest("hex");
        const actual = streamSha256Utf8(s, 0, s.length);
        assert.equal(actual, expected);
    }
    // Slice parity
    const big = "PREFIX_" + before + emoji + cjk + "_SUFFIX";
    const start = 7;
    const end = big.length - 7;
    assert.equal(
        streamSha256Utf8(big, start, end),
        createHash("sha256").update(Buffer.from(big.slice(start, end), "utf8")).digest("hex"),
    );
});

test("normalizeUpstreamUrlKey unwraps /bili/ and explicit /bili/responses/ overlays", () => {
    assert.equal(
        normalizeUpstreamUrlKey("http://127.0.0.1:41234/bili/https://api.example.com/v1/responses?foo=1"),
        "https://api.example.com/v1/responses",
    );
    assert.equal(
        normalizeUpstreamUrlKey("http://127.0.0.1:41234/bili/responses/https://api.example.com/v1/responses"),
        "https://api.example.com/v1/responses",
    );
    assert.equal(
        normalizeUpstreamUrlKey("https://api.example.com/v1/responses"),
        "https://api.example.com/v1/responses",
    );
});

test("Phase B DeepSnap detects all nested in-place mutations, hits on re-allocated wrappers, and supports >600KiB envelopes", () => {
    const client = new ResponsesIncrementalClient({ phaseBMinItems: 2, phaseAMinBytes: 64 });
    const sid = "sess-deep-snap";
    const url = "https://api.example.com/v1/responses";
    const urlKey = normalizeUpstreamUrlKey(url);

    const largeTools = [{ type: "function", name: "big_tool", description: "D".repeat(620_000), parameters: { type: "object" } }];
    const baseInput: Record<string, unknown>[] = [
        { type: "message", role: "user", content: [{ type: "input_text", text: "alpha" }, { type: "input_text", text: "middle" }, { type: "input_text", text: "omega" }] },
        { type: "reasoning", summary: [{ type: "summary_text", text: "thought-0" }] },
        { type: "function_call_output", call_id: "c1", output: [{ type: "input_text", text: "tool-out" }] },
        { type: "custom_tool_call", call_id: "c2", name: "edit", input: "patch-v1", status: "completed" },
    ];

    // Turn 1: seed
    const params1 = { model: "gpt-5", instructions: "sys", tools: largeTools, input: baseInput };
    assert.equal(client.planBeforeStringify({ sid, urlKey, params: params1, canRun: true }), undefined);
    const init1: RequestInit = { method: "POST", body: JSON.stringify(params1), headers: { "content-type": "application/json" } };
    client.applyBeforeSend({ sid, url, init: init1 });
    const req1Hdrs = outgoingHeadersOf(url, init1);
    const resp1Hdrs = new Headers({
        [RESPONSES_INC_ACK_COUNT_HEADER]: String(baseInput.length),
        [RESPONSES_INC_ACK_HASH_HEADER]: "hash-v1",
    });
    client.noteResponse(200, resp1Hdrs, req1Hdrs);

    // 1a. Re-allocated wrapper objects with identical immutable strings MUST HIT (HIGH-1) AND >600KiB envelope MUST handoff cleanly (R2-CRITICAL-1)!
    const clonedWrappers = JSON.parse(JSON.stringify(baseInput)) as Record<string, unknown>[];
    const nextItem = { type: "message", role: "user", content: [{ type: "input_text", text: "turn-2" }] };
    const params2 = { model: "gpt-5", instructions: "sys", tools: largeTools, input: [...clonedWrappers, nextItem] };
    const sliced2 = client.planBeforeStringify({ sid, urlKey, params: params2, canRun: true });
    assert.ok(sliced2, "Phase B should hit on structurally identical re-allocated wrappers");
    assert.deepEqual(sliced2.input, [nextItem]);
    const init2: RequestInit = { method: "POST", body: JSON.stringify(sliced2), headers: { "content-type": "application/json" } };
    assert.equal(client.handoffPhaseBBeforeSend({ sid, url, init: init2, canStampDelta: true }), "stamped");
    const req2Hdrs = outgoingHeadersOf(url, init2)!;
    assert.equal(req2Hdrs[RESPONSES_INC_MODE_HEADER], "refs");
    assert.equal(req2Hdrs[RESPONSES_INC_BASE_COUNT_HEADER], String(baseInput.length));
    client.noteResponse(200, new Headers({
        [RESPONSES_INC_ACK_COUNT_HEADER]: String(baseInput.length + 1),
        [RESPONSES_INC_ACK_HASH_HEADER]: "hash-v2",
    }), req2Hdrs);

    // 1b. Every nested mutation MUST MISS (CRITICAL-3):
    const mutations: Array<[string, (arr: Record<string, unknown>[]) => void]> = [
        ["content[middle].text mutated", (a) => { ((a[0]!.content as Array<{ text: string }>)[1]!.text) = "MUTATED"; }],
        ["content[0].text mutated", (a) => { ((a[0]!.content as Array<{ text: string }>)[0]!.text) = "MUTATED"; }],
        ["summary[0].text mutated", (a) => { ((a[1]!.summary as Array<{ text: string }>)[0]!.text) = "MUTATED"; }],
        ["output[0].text mutated", (a) => { ((a[2]!.output as Array<{ text: string }>)[0]!.text) = "MUTATED"; }],
        ["custom_tool_call.input mutated", (a) => { a[3]!.input = "patch-v2"; }],
        ["status mutated", (a) => { a[3]!.status = "incomplete"; }],
        ["extra key added", (a) => { a[3]!.extra = 1; }],
    ];
    for (const [label, mutate] of mutations) {
        const mutated = JSON.parse(JSON.stringify([...clonedWrappers, nextItem])) as Record<string, unknown>[];
        mutate(mutated);
        const res = client.planBeforeStringify({
            sid,
            urlKey,
            params: { model: "gpt-5", instructions: "sys", input: mutated },
            canRun: true,
        });
        assert.equal(res, undefined, `Phase B MUST miss when ${label}`);
    }

    // 1c. Different urlKey MUST MISS (HIGH-2)
    assert.equal(
        client.planBeforeStringify({
            sid,
            urlKey: normalizeUpstreamUrlKey("https://other-provider.example.com/v1/responses"),
            params: { model: "gpt-5", input: [...clonedWrappers, nextItem] },
            canRun: true,
        }),
        undefined,
    );

    client.clear();
});

test("Phase A ignores previous_response_id inside instructions text, rejects top-level/escaped previous_response_id, and strips stale content-length", () => {
    const client = new ResponsesIncrementalClient({ phaseAMinBytes: 64 });
    const sid = "sess-phase-a-unit";
    const url = "https://api.example.com/v1/responses";

    const items1 = makeBaseHistory(3, 80);
    // Mentions "previous_response_id" inside instructions string — MUST still seed & hit Phase A (LOW-1)
    const body1 = JSON.stringify({
        model: "gpt-5",
        instructions: 'Note: do not confuse "previous_response_id":"resp_fake" inside prose.',
        input: items1,
    });
    const init1: RequestInit = { method: "POST", body: body1, headers: { "content-type": "application/json" } };
    client.applyBeforeSend({ sid, url, init: init1 });
    client.noteResponse(200, new Headers({
        [RESPONSES_INC_ACK_COUNT_HEADER]: String(items1.length),
        [RESPONSES_INC_ACK_HASH_HEADER]: "chain-1",
    }), outgoingHeadersOf(url, init1));

    // Turn 2: pure append WITH pre-stamped content-length → Phase A slices AND deletes stale content-length (R2-MEDIUM-1)
    const tail = [{ type: "message", role: "user", content: "follow-up" }];
    const body2 = JSON.stringify({
        model: "gpt-5",
        instructions: 'Note: do not confuse "previous_response_id":"resp_fake" inside prose.',
        input: [...items1, ...tail],
    });
    const init2: RequestInit = {
        method: "POST",
        body: body2,
        headers: { "content-type": "application/json", "content-length": String(Buffer.byteLength(body2)) },
    };
    client.applyBeforeSend({ sid, url, init: init2 });
    const hdrs2 = outgoingHeadersOf(url, init2)!;
    assert.equal(hdrs2[RESPONSES_INC_MODE_HEADER], "bytes");
    assert.equal(hdrs2["content-length"], undefined, "stale content-length MUST be stripped");
    assert.deepEqual((JSON.parse(init2.body as string) as ResponsesRequestBody).input, tail);
    client.noteResponse(200, new Headers({
        [RESPONSES_INC_ACK_COUNT_HEADER]: String(items1.length + 1),
        [RESPONSES_INC_ACK_HASH_HEADER]: "chain-2",
    }), hdrs2);

    // Turn 3: actual top-level previous_response_id (including unicode-escaped key) MUST NOT slice!
    const body3 = `{"model":"gpt-5","\\u0070revious_response_id":"resp_real","input":${JSON.stringify([...items1, ...tail])}}`;
    const init3: RequestInit = { method: "POST", body: body3, headers: { "content-type": "application/json" } };
    client.applyBeforeSend({ sid, url, init: init3 });
    assert.equal(outgoingHeadersOf(url, init3)?.[RESPONSES_INC_MODE_HEADER], undefined);
    assert.equal(init3.body, body3);

    client.clear();
});

test("E2E HTTP proxy — Phase B (beforeStringify) hits, 0-delta, 409 transparent resync + immediate re-seed, zero header leak, upstream parity", async () => {
    const upstream = makeFakeUpstream();
    const upstreamOrigin = await upstream.start();
    const proxy = await startServer(makeProxyOptions(upstreamOrigin));
    await once(proxy, "listening");
    const proxyOrigin = `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;
    const client = new ResponsesIncrementalClient({ phaseBMinItems: 2, phaseAMinBytes: 64 });

    const sid = "sess-e2e-phase-b";
    const rawUrl = `${upstreamOrigin}/v1/responses`;
    const urlKey = normalizeUpstreamUrlKey(rawUrl);

    const state: NativeInterceptState = {
        origin: proxyOrigin,
        ready: Promise.resolve(proxyOrigin),
        // Same-process test harness: do not re-intercept the proxy server's own outbound relay fetch (which stamps x-bili-hop).
        takeoverGate: (_url, _size, init) => outgoingHeadersOf(_url, init)?.["x-bili-hop"] === undefined,
        headersFor: () => ({
            "x-bili-plugin": "dsh",
            [PLUGIN_CONVERSATION_HEADER]: sid,
        }),
        beforeSend: async (url, init) => {
            if (hasAnyPendingResponsesSlice()) {
                const outcome = client.handoffPhaseBBeforeSend({ sid, url, init, canStampDelta: true });
                if (outcome === "stamped") return;
            }
            if (init) client.applyBeforeSend({ sid, url, init });
        },
        onResponse: (_url, resp, headers) => {
            client.noteResponse(resp.status, resp.headers, headers);
        },
        onSendError: (_url, headers) => {
            const turnId = headers?.[RESPONSES_INC_TURN_HEADER];
            if (turnId) client.releaseTurn(turnId);
        },
        prepareDirectSend: (_url, input, init, forResync) => {
            const hdrs = outgoingHeadersOf(input, init);
            const mode = hdrs?.[RESPONSES_INC_MODE_HEADER];
            const turnId = hdrs?.[RESPONSES_INC_TURN_HEADER];
            if (mode !== undefined) {
                if (turnId) {
                    const r = client.consumeOriginalBody(turnId, forResync === true);
                    if (r) return { outcome: "restored", body: r.body, ...(r.resyncTurnId ? { resyncTurnId: r.resyncTurnId } : {}) };
                }
                return { outcome: "unrestorable" };
            }
            return { outcome: "as-is" };
        },
    };
    installNativeFetchIntercept(state);

    const sendWithHook = async (params: Record<string, unknown>) => {
        const sliced = client.planBeforeStringify({ sid, urlKey, params, canRun: true });
        const wireObj = sliced ?? params;
        const bodyStr = JSON.stringify(wireObj);
        const resp = await fetch(rawUrl, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: bodyStr,
        });
        assert.equal(resp.status, 200);
        await resp.json();
        return { usedDelta: sliced !== undefined, wireBytes: Buffer.byteLength(bodyStr) };
    };

    try {
        const items = makeBaseHistory(12, 300);

        // Turn 1: cold seed
        const t1 = await sendWithHook({ model: "gpt-5", instructions: "sys", input: items.slice() });
        assert.equal(t1.usedDelta, false);
        assert.equal(client.statsForTest().pendingTurns, 0, "pendingTurns released immediately on 200");
        assert.equal(client.statsForTest().acked, 1);

        // Turn 2: Phase B delta hit!
        const items2 = [...items, { type: "message", role: "user", content: "Turn 2 question" } as ResponseInputItem];
        const t2 = await sendWithHook({ model: "gpt-5", instructions: "sys", input: items2 });
        assert.equal(t2.usedDelta, true, "Turn 2 MUST hit Phase B beforeStringify");
        assert.ok(t2.wireBytes < t1.wireBytes / 5, `Turn 2 wireBytes (${t2.wireBytes}) should shrink dramatically vs Turn 1 (${t1.wireBytes})`);
        assert.equal(client.statsForTest().pendingTurns, 0, "origParams released immediately on 200");
        assert.equal(upstream.received.length, 2);
        // Upstream MUST see the FULL reconstructed history, NEVER just the delta tail!
        assert.ok(
            Array.isArray(upstream.received[1]!.body.input) && upstream.received[1]!.body.input.length >= items2.length,
            `Upstream should receive full reconstructed history (>=${items2.length}), got ${Array.isArray(upstream.received[1]!.body.input) ? upstream.received[1]!.body.input.length : "non-array"}`,
        );

        // Turn 3: Phase B 0-delta exact resend!
        const t3 = await sendWithHook({ model: "gpt-5", instructions: "sys", input: items2.slice() });
        assert.equal(t3.usedDelta, true, "Turn 3 (0-delta) MUST hit Phase B");
        assert.ok(t3.wireBytes < 200);
        assert.equal(upstream.received.length, 3);
        assert.deepEqual(upstream.received[2]!.body.input, upstream.received[1]!.body.input);

        // Turn 4: Simulate proxy restart / cache eviction → server returns 409 resync → client transparently retries full body AND immediately re-seeds (HIGH-4)!
        evictResponsesPrefixEntry(sid);
        const items4 = [...items2, { type: "message", role: "assistant", content: "Turn 2 reply" } as ResponseInputItem, { type: "message", role: "user", content: "Turn 4 question" } as ResponseInputItem];
        const t4 = await sendWithHook({ model: "gpt-5", instructions: "sys", input: items4 });
        assert.equal(t4.usedDelta, true, "Turn 4 initially attempted delta before 409 transparent resync");
        assert.equal(upstream.received.length, 4, "Upstream only saw the successful full retry (not the 409)");
        assert.ok(Array.isArray(upstream.received[3]!.body.input) && upstream.received[3]!.body.input.length >= items4.length);
        assert.equal(client.statsForTest().acked, 1, "409 full retry MUST immediately re-seed client on 200 (HIGH-4)");

        // Turn 5: Immediately hits Phase B delta again on the VERY NEXT turn!
        const items5 = [...items4, { type: "message", role: "user", content: "Turn 5 after resync" } as ResponseInputItem];
        const t5 = await sendWithHook({ model: "gpt-5", instructions: "sys", input: items5 });
        assert.equal(t5.usedDelta, true, "Turn 5 MUST hit Phase B immediately after 409 re-seed");
        assert.equal(upstream.received.length, 5);
        assert.ok(Array.isArray(upstream.received[4]!.body.input) && upstream.received[4]!.body.input.length >= items5.length);

        // Verify ZERO x-bili-resp-inc-* headers EVER reached upstream across all 5 turns!
        for (const rec of upstream.received) {
            for (const h of RESPONSES_INC_CLIENT_HEADERS) {
                assert.equal(rec.headers[h], undefined, `Upstream must NEVER receive ${h}`);
            }
        }
        assert.ok(getResponsesPrefixCacheStats().hits >= 3);
    } finally {
        client.clear();
        await closeServer(proxy);
        await upstream.close();
    }
});

test("E2E HTTP proxy — Phase A (zero-parse raw string slicing without hook) hits, 0-delta, prefix-edit fallback, 409 resync, and kill-switch", async () => {
    const upstream = makeFakeUpstream();
    const upstreamOrigin = await upstream.start();
    const proxy = await startServer(makeProxyOptions(upstreamOrigin));
    await once(proxy, "listening");
    const proxyOrigin = `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;
    const client = new ResponsesIncrementalClient({ phaseAMinBytes: 512 });

    const sid = "sess-e2e-phase-a";
    const rawUrl = `${upstreamOrigin}/v1/responses`;
    let lastClientWireBytes = 0;
    let lastSentMode: string | undefined;

    const state: NativeInterceptState = {
        origin: proxyOrigin,
        ready: Promise.resolve(proxyOrigin),
        // Same-process test harness: do not re-intercept the proxy server's own outbound relay fetch (which stamps x-bili-hop).
        takeoverGate: (_url, _size, init) => outgoingHeadersOf(_url, init)?.["x-bili-hop"] === undefined,
        headersFor: () => ({
            "x-bili-plugin": "dsh",
            [PLUGIN_CONVERSATION_HEADER]: sid,
        }),
        beforeSend: async (url, init) => {
            if (init) {
                client.applyBeforeSend({ sid, url, init });
                lastClientWireBytes = typeof init.body === "string" ? Buffer.byteLength(init.body) : 0;
                lastSentMode = outgoingHeadersOf(url, init)?.[RESPONSES_INC_MODE_HEADER];
            }
        },
        onResponse: (_url, resp, headers) => {
            client.noteResponse(resp.status, resp.headers, headers);
        },
        prepareDirectSend: (_url, input, init, forResync) => {
            const hdrs = outgoingHeadersOf(input, init);
            const mode = hdrs?.[RESPONSES_INC_MODE_HEADER];
            const turnId = hdrs?.[RESPONSES_INC_TURN_HEADER];
            if (mode !== undefined) {
                if (turnId) {
                    const r = client.consumeOriginalBody(turnId, forResync === true);
                    if (r) return { outcome: "restored", body: r.body, ...(r.resyncTurnId ? { resyncTurnId: r.resyncTurnId } : {}) };
                }
                return { outcome: "unrestorable" };
            }
            return { outcome: "as-is" };
        },
    };
    installNativeFetchIntercept(state);

    const sendRaw = async (params: Record<string, unknown>) => {
        const resp = await fetch(rawUrl, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify(params),
        });
        assert.equal(resp.status, 200);
        await resp.json();
        return { mode: lastSentMode, wireBytes: lastClientWireBytes };
    };

    try {
        const items1 = makeBaseHistory(10, 300);

        // Turn 1: Phase A cold seed
        const r1 = await sendRaw({ model: "gpt-5", instructions: "sys", input: items1 });
        assert.equal(r1.mode, undefined);
        assert.equal(client.statsForTest().pendingTurns, 0);

        // Turn 2: Phase A bytes delta hit!
        const items2 = [...items1, { type: "message", role: "user", content: "Phase A tail 🚀" } as ResponseInputItem];
        const r2 = await sendRaw({ model: "gpt-5", instructions: "sys", input: items2 });
        assert.equal(r2.mode, "bytes");
        assert.ok(r2.wireBytes < r1.wireBytes / 5, `Phase A wireBytes (${r2.wireBytes}) should shrink drastically vs seed (${r1.wireBytes})`);
        assert.equal(client.statsForTest().pendingTurns, 0, "64 MiB origBody released immediately on 200");
        assert.ok(Array.isArray(upstream.received[1]!.body.input) && upstream.received[1]!.body.input.length >= items2.length);

        // Turn 3: Phase A 0-delta resend
        const r3 = await sendRaw({ model: "gpt-5", instructions: "sys", input: items2 });
        assert.equal(r3.mode, "bytes");
        assert.ok(r3.wireBytes < 200);
        assert.deepEqual(upstream.received[2]!.body.input, upstream.received[1]!.body.input);

        // Turn 4: Prefix edited in place → Phase A misses cleanly, resends full body, re-seeds!
        const edited = JSON.parse(JSON.stringify(items2)) as ResponseInputItem[];
        (edited[1] as { content: Array<{ text: string }> }).content[0]!.text += "_EDITED";
        const r4 = await sendRaw({ model: "gpt-5", instructions: "sys", input: edited });
        assert.equal(r4.mode, undefined, "Prefix edit MUST fall back to full resend without 409");
        assert.equal(upstream.received.length, 4);

        // Turn 5: Evict server cache → 409 transparent resync + immediate re-seed
        evictResponsesPrefixEntry(sid);
        const items5 = [...edited, { type: "message", role: "user", content: "Turn 5 after edit" } as ResponseInputItem];
        const r5 = await sendRaw({ model: "gpt-5", instructions: "sys", input: items5 });
        assert.equal(r5.mode, "bytes");
        assert.equal(upstream.received.length, 5);
        assert.equal(client.statsForTest().acked, 1);

        // Turn 6: Kill switch BILI_RESPONSES_INCREMENTAL=0 disables incremental cleanly
        process.env.BILI_RESPONSES_INCREMENTAL = "0";
        const items6 = [...items5, { type: "message", role: "user", content: "Turn 6 kill-switch" } as ResponseInputItem];
        const r6 = await sendRaw({ model: "gpt-5", instructions: "sys", input: items6 });
        assert.equal(r6.mode, undefined);
        assert.equal(upstream.received.length, 6);

        for (const rec of upstream.received) {
            for (const h of RESPONSES_INC_CLIENT_HEADERS) {
                assert.equal(rec.headers[h], undefined, `Upstream must NEVER receive ${h}`);
            }
        }
    } finally {
        client.clear();
        await closeServer(proxy);
        await upstream.close();
    }
});

test("Direct-send #3304 safety & Phase B bypass protection: restores full body & strips headers on proxy death, throwing beforeSend, and orphaned slots", async () => {
    const upstream = makeFakeUpstream();
    const upstreamOrigin = await upstream.start();
    const client = new ResponsesIncrementalClient({ phaseBMinItems: 2, phaseAMinBytes: 64 });

    const sid = "sess-direct-safety";
    const rawUrl = `${upstreamOrigin}/v1/responses`;
    const urlKey = normalizeUpstreamUrlKey(rawUrl);
    const items = makeBaseHistory(5, 100);

    // Seed client ack directly
    const params1 = { model: "gpt-5", instructions: "sys", input: items };
    client.planBeforeStringify({ sid, urlKey, params: params1, canRun: true });
    const seedInit: RequestInit = { method: "POST", body: JSON.stringify(params1), headers: { "content-type": "application/json" } };
    client.applyBeforeSend({ sid, url: rawUrl, init: seedInit });
    client.noteResponse(200, new Headers({
        [RESPONSES_INC_ACK_COUNT_HEADER]: String(items.length),
        [RESPONSES_INC_ACK_HASH_HEADER]: "seed-hash",
    }), outgoingHeadersOf(rawUrl, seedInit));

    // Scenario A: Proxy is unreachable (dead port) + onGiveUp calls clearAcked() → directSendOrRefuse MUST restore FULL original body & strip ALL x-bili-resp-inc-* headers!
    const deadProxyOrigin = "http://127.0.0.1:1"; // connection refused
    let giveUpCalled = false;
    const state: NativeInterceptState = {
        origin: deadProxyOrigin,
        ready: Promise.resolve(deadProxyOrigin),
        respawn: async () => undefined,
        onGiveUp: () => {
            giveUpCalled = true;
            client.clearAcked(); // MUST preserve pendingTurns & pendingDelta!
        },
        headersFor: () => ({ "x-bili-plugin": "dsh", [PLUGIN_CONVERSATION_HEADER]: sid }),
        beforeSend: async (url, init) => {
            if (hasAnyPendingResponsesSlice()) {
                client.handoffPhaseBBeforeSend({ sid, url, init, canStampDelta: true });
            }
        },
        prepareDirectSend: (_url, input, init, forResync) => {
            const hdrs = outgoingHeadersOf(input, init);
            const mode = hdrs?.[RESPONSES_INC_MODE_HEADER];
            const turnId = hdrs?.[RESPONSES_INC_TURN_HEADER];
            if (mode !== undefined) {
                if (turnId) {
                    const r = client.consumeOriginalBody(turnId, forResync === true);
                    if (r) return { outcome: "restored", body: r.body };
                }
                return { outcome: "unrestorable" };
            }
            if (hasAnyPendingResponsesSlice() && typeof init?.body === "string") {
                const orig = client.consumePendingDeltaByBody(rawUrl, init.body);
                if (orig) return { outcome: "restored", body: orig };
            }
            return { outcome: "as-is" };
        },
    };
    installNativeFetchIntercept(state);

    try {
        const items2 = [...items, { type: "message", role: "user", content: "direct-fallback-turn" } as ResponseInputItem];
        const params2 = { model: "gpt-5", instructions: "sys", input: items2 };
        const sliced2 = client.planBeforeStringify({ sid, urlKey, params: params2, canRun: true });
        assert.ok(sliced2, "Phase B sliced before proxy failure");

        const resp = await fetch(rawUrl, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify(sliced2),
        });
        assert.equal(resp.status, 200);
        await resp.json();
        assert.equal(giveUpCalled, true);
        assert.equal(upstream.received.length, 1);
        assert.deepEqual(upstream.received[0]!.body.input, items2, "Direct fallback MUST receive FULL restored history, NOT delta!");
        for (const h of RESPONSES_INC_CLIENT_HEADERS) {
            assert.equal(upstream.received[0]!.headers[h], undefined, `Direct fallback MUST strip ${h}`);
        }

        // Scenario B: Re-seed, slice in Phase B, then verify orphaned slot does NOT hijack an unrelated full-body request (CRITICAL-2),
        // AND verify process-wide restorePendingResponsesSliceByBody restores the sliced delta (CRITICAL-1 / R2-HIGH-1).
        client.planBeforeStringify({ sid, urlKey, params: params1, canRun: true });
        const seedInit2: RequestInit = { method: "POST", body: JSON.stringify(params1), headers: { "content-type": "application/json" } };
        client.applyBeforeSend({ sid, url: rawUrl, init: seedInit2 });
        client.noteResponse(200, new Headers({
            [RESPONSES_INC_ACK_COUNT_HEADER]: String(items.length),
            [RESPONSES_INC_ACK_HASH_HEADER]: "seed-hash-2",
        }), outgoingHeadersOf(rawUrl, seedInit2));

        const slicedB = client.planBeforeStringify({ sid, urlKey, params: params2, canRun: true });
        assert.ok(slicedB);
        assert.equal(hasAnyPendingResponsesSlice(), true);

        // Unrelated full-body request arrives while slicedB is orphaned → handoff MUST return "none" (NEVER hijack!)
        const unrelatedFullInit: RequestInit = { method: "POST", body: JSON.stringify(params2), headers: { "content-type": "application/json" } };
        assert.equal(client.handoffPhaseBBeforeSend({ sid, url: rawUrl, init: unrelatedFullInit, canStampDelta: true }), "none");
        assert.equal(outgoingHeadersOf(rawUrl, unrelatedFullInit)?.[RESPONSES_INC_MODE_HEADER], undefined);

        // Actual slicedB body hitting process-wide restore helper (e.g. empty slot / throwing beforeSend) restores FULL params2!
        const restoredJson = restorePendingResponsesSliceByBody(rawUrl, JSON.stringify(slicedB));
        assert.ok(restoredJson);
        assert.deepEqual((JSON.parse(restoredJson) as ResponsesRequestBody).input, items2);
        assert.equal(hasAnyPendingResponsesSlice(), false);
    } finally {
        client.clear();
        await upstream.close();
    }
});

test("Responses incremental: coexists with #6525 biliMsgIds and yields cleanly on egressPlane", async () => {
    const upstream = makeFakeUpstream();
    const upstreamOrigin = await upstream.start();
    const proxy = await startServer(makeProxyOptions(upstreamOrigin));
    await once(proxy, "listening");
    const proxyPort = (proxy.address() as AddressInfo).port;
    const proxyOrigin = `http://127.0.0.1:${proxyPort}`;
    // Use production defaults (phaseBMinItems=4, phaseAMinBytes=16_384) so
    // Step 3 proves sub-threshold rewritten full turns also clear stale acks.
    const client = new ResponsesIncrementalClient();
    const prevEgress = process.env.BILI_ROLLOUT_EGRESS_PLANE;
    process.env.BILI_ROLLOUT_EGRESS_PLANE = "0";

    try {
        const rawUrl = `${upstreamOrigin}/v1/responses`;
        const urlKey = normalizeUpstreamUrlKey(rawUrl);
        const routedUrl = `${proxyOrigin}/bili/${rawUrl}`;

        // 1. Real dsh-native order: applyBeforeSend runs BEFORE maybeStampEnvelopeMsgIds
        //    splices biliMsgIds onto init.body. Server must strip biliMsgIds + hop headers
        //    and withhold x-bili-resp-inc-ack-* so #6525 stays active.
        const sidPinned = "sess-resp-inc-pinned-ids";
        const pinnedItems = [
            { type: "message", role: "user", content: "Pinned turn 1" } as ResponseInputItem,
            { type: "message", role: "assistant", content: [{ type: "output_text", text: "Reply 1" }] } as ResponseInputItem,
            { type: "message", role: "user", content: "Pinned turn 2" } as ResponseInputItem,
        ];
        const pinnedBaseParams = {
            model: "gpt-5",
            instructions: "sys",
            input: pinnedItems,
        };
        const pinnedInit: RequestInit = {
            method: "POST",
            headers: {
                "content-type": "application/json",
                "x-bili-plugin": "dsh",
                [PLUGIN_CONVERSATION_HEADER]: sidPinned,
            },
            body: JSON.stringify(pinnedBaseParams),
        };
        client.applyBeforeSend({ sid: sidPinned, url: rawUrl, init: pinnedInit });
        // Splice biliMsgIds AFTER applyBeforeSend (mirrors maybeStampEnvelopeMsgIds)
        const baseBodyStr = pinnedInit.body as string;
        pinnedInit.body = `${baseBodyStr.slice(0, -1)},"biliMsgIds":["u1","a1","u2"]}`;
        const respPinned = await fetch(routedUrl, pinnedInit);
        assert.equal(respPinned.status, 200);
        await respPinned.json();
        assert.equal(respPinned.headers.get(RESPONSES_INC_ACK_COUNT_HEADER), null, "server must withhold resp-inc ack when biliMsgIds is stamped");
        assert.equal((upstream.received[0]!.body as unknown as Record<string, unknown>).biliMsgIds, undefined, "upstream must not see biliMsgIds");
        for (const h of RESPONSES_INC_CLIENT_HEADERS) {
            assert.equal(upstream.received[0]!.headers[h], undefined, `upstream must not see ${h}`);
        }
        client.noteResponse(respPinned.status, respPinned.headers, outgoingHeadersOf(rawUrl, pinnedInit));
        assert.equal(client.statsForTest().acked, 0, "client must not enter delta mode when biliMsgIds succeeded");

        // 2. When Turn 1 has NO biliMsgIds (e.g. agentic Responses turn where
        //    resolveEnvelopeMsgIds bails), server acks delta mode and Turn 2 hits Phase B refs.
        const sidAgentic = "sess-resp-inc-agentic";
        const items1 = makeBaseHistory(4); // 9 items (>= phaseBMinItems=4)
        const params1 = { model: "gpt-5", instructions: "sys", input: items1 };
        client.planBeforeStringify({ sid: sidAgentic, urlKey, params: params1, canRun: true });
        const init1: RequestInit = {
            method: "POST",
            headers: {
                "content-type": "application/json",
                "x-bili-plugin": "dsh",
                [PLUGIN_CONVERSATION_HEADER]: sidAgentic,
            },
            body: JSON.stringify(params1),
        };
        client.applyBeforeSend({ sid: sidAgentic, url: rawUrl, init: init1 });
        const resp1 = await fetch(routedUrl, init1);
        assert.equal(resp1.status, 200);
        await resp1.json();
        assert.ok(resp1.headers.get(RESPONSES_INC_ACK_COUNT_HEADER), "server must issue resp-inc ack when no biliMsgIds/env");
        client.noteResponse(resp1.status, resp1.headers, outgoingHeadersOf(rawUrl, init1));
        assert.equal(client.statsForTest().acked, 1);

        // Turn 2: Phase B refs delta hit!
        const items1Next = [...items1, { type: "message", role: "user", content: "Turn 2 agentic append" } as ResponseInputItem];
        const params1Next = { model: "gpt-5", instructions: "sys", input: items1Next };
        const slicedTurn2 = client.planBeforeStringify({ sid: sidAgentic, urlKey, params: params1Next, canRun: true });
        assert.ok(slicedTurn2, "Turn 2 must slice via Phase B refs");
        const initTurn2: RequestInit = {
            method: "POST",
            headers: {
                "content-type": "application/json",
                "x-bili-plugin": "dsh",
                [PLUGIN_CONVERSATION_HEADER]: sidAgentic,
            },
            body: JSON.stringify(slicedTurn2),
        };
        assert.equal(client.handoffPhaseBBeforeSend({ sid: sidAgentic, url: rawUrl, init: initTurn2, canStampDelta: true }), "stamped");
        assert.equal(outgoingHeadersOf(rawUrl, initTurn2)?.[RESPONSES_INC_MODE_HEADER], "refs");
        const respTurn2 = await fetch(routedUrl, initTurn2);
        assert.equal(respTurn2.status, 200);
        await respTurn2.json();
        assert.equal(respTurn2.headers.get(RESPONSES_INC_ACK_COUNT_HEADER), String(items1Next.length));
        client.noteResponse(respTurn2.status, respTurn2.headers, outgoingHeadersOf(rawUrl, initTurn2));
        assert.equal(client.statsForTest().acked, 1);

        // 3. Sub-threshold rewritten full turn (< 4 items AND < 16 KiB) that now stamps
        //    biliMsgIds (no server ack) MUST still clear stale ackedBySid!
        assert.equal(client.planBeforeStringify({ sid: sidAgentic, urlKey, params: pinnedBaseParams, canRun: true }), undefined);
        const initRewritten: RequestInit = {
            method: "POST",
            headers: {
                "content-type": "application/json",
                "x-bili-plugin": "dsh",
                [PLUGIN_CONVERSATION_HEADER]: sidAgentic,
            },
            body: JSON.stringify(pinnedBaseParams),
        };
        client.applyBeforeSend({ sid: sidAgentic, url: rawUrl, init: initRewritten });
        const rewrittenStr = initRewritten.body as string;
        initRewritten.body = `${rewrittenStr.slice(0, -1)},"biliMsgIds":["u1","a1","u2"]}`;
        const respRewritten = await fetch(routedUrl, initRewritten);
        assert.equal(respRewritten.status, 200);
        await respRewritten.json();
        assert.equal(respRewritten.headers.get(RESPONSES_INC_ACK_COUNT_HEADER), null);
        client.noteResponse(respRewritten.status, respRewritten.headers, outgoingHeadersOf(rawUrl, initRewritten));
        assert.equal(client.statsForTest().acked, 0, "200 without ack on sub-threshold rewritten full turn must clear stale ackedBySid");

        // 4. Live egressPlane activation: server replies 409 resync (egress-plane) on any delta turn!
        const initSeed2: RequestInit = {
            method: "POST",
            headers: {
                "content-type": "application/json",
                "x-bili-plugin": "dsh",
                [PLUGIN_CONVERSATION_HEADER]: sidAgentic,
            },
            body: JSON.stringify(params1),
        };
        client.planBeforeStringify({ sid: sidAgentic, urlKey, params: params1, canRun: true });
        client.applyBeforeSend({ sid: sidAgentic, url: rawUrl, init: initSeed2 });
        const respSeed2 = await fetch(routedUrl, initSeed2);
        assert.equal(respSeed2.status, 200);
        await respSeed2.json();
        client.noteResponse(respSeed2.status, respSeed2.headers, outgoingHeadersOf(rawUrl, initSeed2));
        assert.equal(client.statsForTest().acked, 1);

        const items2 = [...items1, { type: "message", role: "user", content: "Turn after egress flip" } as ResponseInputItem];
        const params2 = { model: "gpt-5", instructions: "sys", input: items2 };
        const sliced2 = client.planBeforeStringify({ sid: sidAgentic, urlKey, params: params2, canRun: true });
        assert.ok(sliced2);
        const initDelta: RequestInit = {
            method: "POST",
            headers: {
                "content-type": "application/json",
                "x-bili-plugin": "dsh",
                [PLUGIN_CONVERSATION_HEADER]: sidAgentic,
            },
            body: JSON.stringify(sliced2),
        };
        assert.equal(client.handoffPhaseBBeforeSend({ sid: sidAgentic, url: rawUrl, init: initDelta, canStampDelta: true }), "stamped");

        process.env.BILI_ROLLOUT_EGRESS_PLANE = "1";
        const respEgressResync = await fetch(routedUrl, initDelta);
        assert.equal(respEgressResync.status, 409, "egressPlaneGateOn() must 409-resync any stale delta turn");
        assert.equal(respEgressResync.headers.get(RESPONSES_INC_RESYNC_HEADER), "1");
        const resyncBody = await respEgressResync.json() as { reason?: string };
        assert.equal(resyncBody.reason, "egress-plane");
    } finally {
        if (prevEgress === undefined) delete process.env.BILI_ROLLOUT_EGRESS_PLANE;
        else process.env.BILI_ROLLOUT_EGRESS_PLANE = prevEgress;
        client.clear();
        await closeServer(proxy);
        await upstream.close();
    }
});

test("Responses cache TTL (4h default) & max entries (2 default): env parsing, clamping, and aligned LRU caps", () => {
    const prevTtl = process.env.BILI_RESPONSES_CACHE_TTL_MS;
    const prevMax = process.env.BILI_RESPONSES_CACHE_MAX_ENTRIES;
    try {
        delete process.env.BILI_RESPONSES_CACHE_TTL_MS;
        delete process.env.BILI_RESPONSES_CACHE_MAX_ENTRIES;

        assert.equal(responsesCacheTtlMs(), DEFAULT_RESPONSES_CACHE_TTL_MS);
        assert.equal(responsesCacheTtlMs(), 4 * 60 * 60 * 1000);
        assert.equal(responsesCacheMaxEntries(), DEFAULT_RESPONSES_CACHE_MAX_ENTRIES);
        assert.equal(responsesCacheMaxEntries(), 2);

        // Valid custom values
        process.env.BILI_RESPONSES_CACHE_TTL_MS = "7200000";
        assert.equal(responsesCacheTtlMs(), 7_200_000);
        process.env.BILI_RESPONSES_CACHE_MAX_ENTRIES = "4";
        assert.equal(responsesCacheMaxEntries(), 4);

        // Floor & ceiling clamps
        process.env.BILI_RESPONSES_CACHE_TTL_MS = "100";
        assert.equal(responsesCacheTtlMs(), MIN_RESPONSES_CACHE_TTL_MS);
        process.env.BILI_RESPONSES_CACHE_TTL_MS = "9999999999";
        assert.equal(responsesCacheTtlMs(), MAX_RESPONSES_CACHE_TTL_MS);
        process.env.BILI_RESPONSES_CACHE_MAX_ENTRIES = "0";
        assert.equal(responsesCacheMaxEntries(), 1);
        process.env.BILI_RESPONSES_CACHE_MAX_ENTRIES = "99";
        assert.equal(responsesCacheMaxEntries(), MAX_RESPONSES_CACHE_MAX_ENTRIES);

        // Invalid values fall back safely to defaults
        for (const bad of ["", "abc", "-5000", "12.5", "100ms", "999999999999999999999"]) {
            process.env.BILI_RESPONSES_CACHE_TTL_MS = bad;
            assert.equal(responsesCacheTtlMs(), DEFAULT_RESPONSES_CACHE_TTL_MS, `bad TTL ${bad}`);
            process.env.BILI_RESPONSES_CACHE_MAX_ENTRIES = bad;
            assert.equal(responsesCacheMaxEntries(), DEFAULT_RESPONSES_CACHE_MAX_ENTRIES, `bad max ${bad}`);
        }

        // Client ackedBySid LRU respects default cap of 2 and dynamic override of 3
        delete process.env.BILI_RESPONSES_CACHE_TTL_MS;
        delete process.env.BILI_RESPONSES_CACHE_MAX_ENTRIES;
        const client = new ResponsesIncrementalClient({ phaseBMinItems: 2, phaseAMinBytes: 64 });
        const url = "https://api.example.com/v1/responses";
        const urlKey = normalizeUpstreamUrlKey(url);
        const seedOne = (sid: string) => {
            const items = makeBaseHistory(2);
            const params = { model: "gpt-5", instructions: "sys", input: items };
            client.planBeforeStringify({ sid, urlKey, params, canRun: true });
            const init: RequestInit = { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(params) };
            client.applyBeforeSend({ sid, url, init });
            client.noteResponse(200, new Headers({
                [RESPONSES_INC_ACK_COUNT_HEADER]: String(items.length),
                [RESPONSES_INC_ACK_HASH_HEADER]: `hash-${sid}`,
            }), outgoingHeadersOf(url, init));
        };
        seedOne("s1");
        seedOne("s2");
        assert.equal(client.statsForTest().acked, 2);
        seedOne("s3");
        assert.equal(client.statsForTest().acked, 2, "default LRU cap must stay at 2");
        process.env.BILI_RESPONSES_CACHE_MAX_ENTRIES = "3";
        seedOne("s4");
        assert.equal(client.statsForTest().acked, 3, "overridden LRU cap of 3 must retain 3 acked sessions");
        client.clear();
    } finally {
        if (prevTtl === undefined) delete process.env.BILI_RESPONSES_CACHE_TTL_MS;
        else process.env.BILI_RESPONSES_CACHE_TTL_MS = prevTtl;
        if (prevMax === undefined) delete process.env.BILI_RESPONSES_CACHE_MAX_ENTRIES;
        else process.env.BILI_RESPONSES_CACHE_MAX_ENTRIES = prevMax;
    }
});

test("DSH post-response timings cover only large plugin requests without changing the wire", async () => {
    const upstream = makeFakeUpstream();
    const origin = await upstream.start();
    const proxy = await startServer({ ...makeProxyOptions(origin), log: true });
    await once(proxy, "listening");
    const lines: string[] = [];
    const idle: string[] = [];
    const yields: string[] = [];
    setLogCapture((_level, msg) => {
        if (msg.includes("[dsh-post-ms]")) lines.push(msg);
        if (msg.includes("[dsh-idle-ms]")) idle.push(msg);
        if (msg.includes("[dsh-yield-ms]")) yields.push(msg);
    });
    try {
        for (const [agent, pairs] of [["dsh", 512], ["dsh", 2], ["pi", 512]] as const) {
            const sid = `secret-${agent}-${pairs}`;
            const response = await fetch(`http://127.0.0.1:${(proxy.address() as AddressInfo).port}/v1/responses`, {
                method: "POST", headers: { "content-type": "application/json", "x-bili-plugin": agent, [PLUGIN_CONVERSATION_HEADER]: sid },
                body: JSON.stringify({ model: "gpt-5", input: makeBaseHistory(pairs, 1) }),
            });
            assert.equal(response.status, 200);
            assert.doesNotMatch(await response.text(), /handlerAtMs|postAtMs|releaseAtMs/);
        }
        assert.equal(upstream.received.length, 3);
        assert.doesNotMatch(JSON.stringify(upstream.received), /handlerAtMs|postAtMs|releaseAtMs/);
        assert.equal(lines.length, 1);
        assert.match(lines[0], /handlerAtMs=\d+ preRead=[\d.]+ postAtMs=\d+ lock=[\d.]+ remember=[\d.]+ releaseAtMs=\d+ release=[\d.]+/);
        assert.match(lines[0], /httpAtMs=\d+ entry=[\d.]+/);
        for (let i = 0; i < 100 && (!idle.length || !yields.length); i++) {
            await new Promise<void>((resolve) => setTimeout(resolve, 10));
        }
        assert.equal(idle.length, 1);
        assert.equal(yields.length, 1);
        const postKey = lines[0]!.match(/postAtMs=\d+/)?.[0];
        assert.ok(postKey && idle[0]!.includes(postKey) && yields[0]!.includes(postKey));
        assert.match(idle[0]!, /idleAtMs=\d+ settled=1 total=[\d.]+ flushWait=/);
        assert.match(yields[0]!, /timerLag=[\d.]+ active=[\d.]+ idle=[\d.]+ cpu=[\d.]+/);
        assert.doesNotMatch([...lines, ...idle, ...yields].join(" "), /secret|NaN|undefined|User turn|Assistant reply/);
    } finally {
        setLogCapture(null);
        await closeServer(proxy);
        await upstream.close();
    }
});
