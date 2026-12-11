import { test, beforeEach, afterEach } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import http from "node:http";
import { once } from "node:events";
import type { AddressInfo } from "node:net";
import { defaultConfig } from "acp-kernel";
import { UnifiedStore } from "../src/storage/store.ts";
import type { ResponseInputItem, ResponsesProjection, ResponsesRequestBody } from "acp-kernel/wire";
import {
    buildIncrementalResponsesProjection,
    clearResponsesPrefixCache,
    commitIncrementalResponsesPrefixEntry,
    findTopLevelInputArray,
    getResponsesPrefixCacheStats,
    scanInputArraySpan,
    seedResponsesPrefixCache,
    tryMatchResponsesPrefix,
} from "../src/server/responses-prefix-cache.ts";
import { responsesToCoreWithToolImages } from "../src/responses-tool-output.ts";
import { stripRawStage } from "../src/marker/engine.ts";
import { startServer } from "../src/server.ts";
import type { ProxyOptions } from "../src/config.ts";
import { _setStoreForTest, getStore, SessionStore } from "../src/persist.ts";
import { _setForTest as setRegistryForTest } from "../src/registry.ts";
import { _resetSessionsForTest, createSession, peekSession, registerPendingDurability, warmMostRecentSessionNow, withSessionLock } from "../src/session.ts";
import { hasCleanFoldReconcileWitness, reconcileFoldCoverage } from "../src/fold-reconcile.ts";
import { runStage0 } from "../src/snapshot/stage0.ts";
import { stripResponsesText } from "../src/loop/tag-echo-filter.ts";
import { reconcilePluginFoldCallIds } from "../src/plugin.ts";
import { dropCompressReasoningIds } from "../src/reasoning-drop.ts";
import type { CoreMessage } from "acp-kernel";
import type { BiliMessage } from "acp-kernel/wire";
process.env.BILI_ROLLOUT_EGRESS_PLANE = "0";

process.env.NODE_ENV = "test";
process.env.BILI_PERSIST = "0";

function snapshotProjection(p: ResponsesProjection) {
    return {
        msgs: p.msgs.map((m) => ({
            id: m.id,
            role: m.role,
            contentType: m.contentType,
            text: m.text,
            toolName: m.toolName,
            toolCallId: m.toolCallId,
            wireIndex: m.wireIndex,
            originalRole: m.originalRole,
            imagePart: m.imagePart,
            imageMediaType: m.imageMediaType,
            imageBase64: m.imageBase64,
        })),
        layout: p.layout.map((s) => ({
            coreId: s.coreId,
            coreIds: s.coreIds,
            original: s.original,
        })),
        systemParts: p.systemParts,
        preamble: p.preamble,
        customToolCallIds: [...p.customToolCallIds].sort(),
        droppedReasoning: p.droppedReasoning,
        headRole: p.headRole,
    };
}

const TINY_PNG_DATA_URL =
    "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";

beforeEach(() => {
    clearResponsesPrefixCache();
    delete process.env.BILI_RESPONSES_PREFIX_CACHE;
    delete process.env.ACP_REASONING_KEEP;
});

afterEach(() => {
    clearResponsesPrefixCache();
    delete process.env.BILI_RESPONSES_PREFIX_CACHE;
    delete process.env.ACP_REASONING_KEEP;
});

test("findTopLevelInputArray & scanInputArraySpan handle compact, pretty, escaped quotes, CJK, and decoy strings", () => {
    const body = {
        model: "gpt-5",
        instructions: "Decoy string containing \"input\":[1,2,3] and backslash \\\"input\\\":[4] and 中文🚀",
        metadata: { nested: { input: [{ fake: true }] }, arr: [1, true, false, null, -3.14e+2] },
        input: [
            { type: "message", role: "user", content: "你好，世界 \"quoted\" \\\\ end" },
            { type: "message", role: "assistant", content: "收到 🚀" },
        ],
        stream: true,
    };

    for (const space of [0, 2]) {
        const buf = Buffer.from(JSON.stringify(body, null, space), "utf8");
        const loc = findTopLevelInputArray(buf);
        assert.ok(loc, `space=${space}: should find top-level input array`);
        assert.equal(buf[loc.openBracket], 0x5B);

        const span = scanInputArraySpan(buf);
        assert.ok(span, `space=${space}: should find full input span`);
        assert.equal(buf[span.closeBracket], 0x5D);
        const reconstructed = JSON.parse("[" + buf.subarray(span.firstElemPos, span.trimmedEnd).toString("utf8") + "]");
        assert.deepEqual(reconstructed, body.input);
    }

    // Non-array string input -> null
    assert.equal(findTopLevelInputArray(Buffer.from(JSON.stringify({ model: "m", input: "hello" }))), null);
    // Empty array -> scanInputArraySpan returns null
    assert.equal(scanInputArraySpan(Buffer.from(JSON.stringify({ model: "m", input: [] }))), null);
});

test("tryMatchResponsesPrefix verifies SHA-256 bit-for-bit, detects 1-byte tamper, supports 0-delta & envelope changes", () => {
    const turn1Items: ResponseInputItem[] = [
        { type: "message", role: "developer", content: "Head dev prompt" },
        { type: "message", role: "user", content: "First user turn with enough text to exceed 32 bytes easily" },
        { type: "message", role: "assistant", content: "First assistant reply" },
    ];
    const turn1Body: ResponsesRequestBody = {
        model: "deepseek-chat",
        instructions: "System v1",
        input: turn1Items,
        stream: true,
    };
    const buf1 = Buffer.from(JSON.stringify(turn1Body), "utf8");
    const proj1 = responsesToCoreWithToolImages(turn1Body);
    const seedRes = seedResponsesPrefixCache({
        sessionId: "sess-1",
        seed: { bodyBuffer: buf1, rawWireCount: turn1Items.length, rawTextComparable: true, bodyMayCarryImages: false },
        parsed: turn1Body,
        postStripInput: turn1Items,
        projection: proj1,
        typedItems: 0,
        droppedEmpty: 0,
        markerCounts: stripRawStage({ input: [] }, "responses"),
    });
    assert.equal(seedRes.seeded, true);

    // 1. Warm append with CHANGED instructions + tools -> HIT!
    const turn2Tail: ResponseInputItem[] = [
        { type: "message", role: "user", content: "Second user turn" },
    ];
    const turn2Body: ResponsesRequestBody = {
        model: "deepseek-chat",
        instructions: "System v2 (updated!)",
        tools: [{ type: "function", name: "read_file" }],
        input: [...turn1Items, ...turn2Tail],
        stream: true,
    };
    const buf2 = Buffer.from(JSON.stringify(turn2Body), "utf8");
    const hit2 = tryMatchResponsesPrefix(buf2, "sess-1");
    assert.ok(hit2, "Turn 2 should hit prefix cache");
    assert.deepEqual(hit2.tailItems, turn2Tail);
    assert.equal(hit2.envelope.instructions, "System v2 (updated!)");
    assert.deepEqual(hit2.envelope.tools, turn2Body.tools);

    // 2. 1-byte tamper in the middle of item #1 -> MUST MISS!
    const tamperedItems = structuredClone(turn1Items);
    (tamperedItems[1] as { content: string }).content = "First user turn with enough text to exceed 32 bytes easilZ";
    const tamperedBuf = Buffer.from(JSON.stringify({ ...turn2Body, input: [...tamperedItems, ...turn2Tail] }), "utf8");
    assert.equal(tryMatchResponsesPrefix(tamperedBuf, "sess-1"), null, "1-byte edit inside prefix MUST miss SHA-256");

    // 3. 0-delta resend (identical input[]) -> HIT with empty tail!
    const hitZero = tryMatchResponsesPrefix(buf1, "sess-1");
    assert.ok(hitZero, "0-delta resend should hit");
    assert.deepEqual(hitZero.tailItems, []);
    assert.equal(hitZero.nextPrefixHash, hitZero.entry.prefixHash);
});

test("buildIncrementalResponsesProjection achieves 100% parity with full responsesToCore across tools, duplicates, mid-sys/dev, images, and reasoning", () => {
    const prefixItems: ResponseInputItem[] = [
        { type: "message", role: "developer", content: "Leading dev rule" },
        { type: "message", role: "system", content: "Leading sys rule" },
        { type: "message", role: "user", content: "继续" },
        {
            type: "reasoning",
            summary: [{ type: "summary_text", text: "Thinking step 1" }],
        } as unknown as ResponseInputItem,
        {
            type: "function_call",
            call_id: "call_prefix_1",
            name: "read_file",
            arguments: JSON.stringify({ path: "a.ts" }),
        } as unknown as ResponseInputItem,
        {
            type: "function_call_output",
            call_id: "call_prefix_1",
            output: "file contents a",
        } as unknown as ResponseInputItem,
        {
            type: "function_call",
            call_id: "call_prefix_pending",
            name: "bash",
            arguments: JSON.stringify({ cmd: "ls" }),
        } as unknown as ResponseInputItem,
        {
            type: "custom_tool_call",
            call_id: "ctc_1",
            name: "apply_patch",
            input: "*** Begin Patch",
        } as unknown as ResponseInputItem,
        { type: "message", role: "user", content: "继续" },
        { type: "message", role: "developer", content: "Mid-history developer notification #1" },
        { type: "message", role: "user", content: "继续" },
    ];

    const turn1Body: ResponsesRequestBody = {
        model: "gpt-5",
        instructions: "Top-level instructions v1",
        input: structuredClone(prefixItems),
    };
    const buf1 = Buffer.from(JSON.stringify(turn1Body), "utf8");
    const proj1 = responsesToCoreWithToolImages(turn1Body);
    const seedRes = seedResponsesPrefixCache({
        sessionId: "parity-sess",
        seed: { bodyBuffer: buf1, rawWireCount: prefixItems.length, rawTextComparable: true, bodyMayCarryImages: false },
        parsed: turn1Body,
        postStripInput: turn1Body.input as ResponseInputItem[],
        projection: proj1,
        typedItems: 0,
        droppedEmpty: 0,
        markerCounts: stripRawStage({ input: [] }, "responses"),
    });
    assert.equal(seedRes.seeded, true);

    // Turn 2 tail exercises EVERY tricky interaction:
    // - function_call_output referencing call_id from prefix (`call_prefix_pending` -> toolName="bash")
    // - custom_tool_call_output referencing prefix custom_tool_call (`ctc_1` -> toolName="apply_patch")
    // - TWO more duplicate "继续" user messages (prefix had 3 -> must become _3 and _4!)
    // - mid-history developer + system items (must stay positioned sidecar cores, NOT hoisted!)
    // - multi-part user message with text + image data URL
    // - reasoning item + new function_call + output
    const tail2Items: ResponseInputItem[] = [
        {
            type: "function_call_output",
            call_id: "call_prefix_pending",
            output: "README.md\nsrc/",
        } as unknown as ResponseInputItem,
        {
            type: "custom_tool_call_output",
            call_id: "ctc_1",
            output: "patched ok",
        } as unknown as ResponseInputItem,
        { type: "message", role: "user", content: "继续" },
        { type: "message", role: "developer", content: "Mid-history developer notification #2" },
        { type: "message", role: "system", content: "Mid-history system note" },
        {
            type: "message",
            role: "user",
            content: [
                { type: "input_text", text: "继续" },
                { type: "input_image", image_url: TINY_PNG_DATA_URL },
            ],
        } as unknown as ResponseInputItem,
        {
            type: "reasoning",
            summary: [{ type: "summary_text", text: "Thinking step 2" }],
        } as unknown as ResponseInputItem,
        {
            type: "function_call",
            call_id: "call_tail_2",
            name: "bash",
            arguments: JSON.stringify({ cmd: "pwd" }),
        } as unknown as ResponseInputItem,
        {
            type: "function_call_output",
            call_id: "call_tail_2",
            output: "/repo",
        } as unknown as ResponseInputItem,
    ];

    const turn2Body: ResponsesRequestBody = {
        model: "gpt-5",
        instructions: "Top-level instructions v2",
        input: [...prefixItems, ...tail2Items],
    };
    const buf2 = Buffer.from(JSON.stringify(turn2Body), "utf8");
    const hit2 = tryMatchResponsesPrefix(buf2, "parity-sess");
    assert.ok(hit2, "Turn 2 should hit");

    const parsed2: ResponsesRequestBody = {
        ...(hit2.envelope as ResponsesRequestBody),
        input: hit2.entry.prefixPostStripInput.concat(hit2.tailItems as ResponseInputItem[]),
    };
    const inc2 = buildIncrementalResponsesProjection(hit2.entry, parsed2, hit2.tailItems as ResponseInputItem[]);
    assert.ok(inc2, "Incremental projection should succeed");

    // Compare against ground-truth full responsesToCoreWithToolImages!
    const truth2 = responsesToCoreWithToolImages(structuredClone(turn2Body));
    assert.deepEqual(snapshotProjection(inc2.projection), snapshotProjection(truth2));

    // Commit Turn 2 and verify Turn 3 chains seamlessly!
    const committed = commitIncrementalResponsesPrefixEntry({
        sessionId: "parity-sess",
        hit: hit2,
        nextPostStripInput: parsed2.input as ResponseInputItem[],
        nextProjection: inc2.projection,
        tailMsgs: inc2.tailMsgs,
        tailToolNames: inc2.tailToolNames,
        tailCanonicalSysDev: inc2.tailCanonicalSysDev,
        nextTypedItems: 0,
        nextDroppedEmpty: 0,
        nextMarkerCounts: hit2.entry.prefixMarkerCounts,
        nextRawTextComparable: true,
        nextMayCarryImages: true,
    });
    assert.ok(committed !== null);

    const tail3Items: ResponseInputItem[] = [
        { type: "message", role: "user", content: "继续" },
        { type: "message", role: "assistant", content: "Done!" },
    ];
    const turn3Body: ResponsesRequestBody = {
        model: "gpt-5",
        instructions: "Top-level instructions v2",
        input: [...prefixItems, ...tail2Items, ...tail3Items],
    };
    const buf3 = Buffer.from(JSON.stringify(turn3Body), "utf8");
    const hit3 = tryMatchResponsesPrefix(buf3, "parity-sess");
    assert.ok(hit3, "Turn 3 should chain-hit from incremental SHA-256 hash");
    const parsed3: ResponsesRequestBody = {
        ...(hit3.envelope as ResponsesRequestBody),
        input: hit3.entry.prefixPostStripInput.concat(hit3.tailItems as ResponseInputItem[]),
    };
    const inc3 = buildIncrementalResponsesProjection(hit3.entry, parsed3, hit3.tailItems as ResponseInputItem[]);
    assert.ok(inc3, "Turn 3 incremental projection should succeed");
    const truth3 = responsesToCoreWithToolImages(structuredClone(turn3Body));
    assert.deepEqual(snapshotProjection(inc3.projection), snapshotProjection(truth3));
});

test("edge cases: ACP_REASONING_KEEP toggle, kill-switch, missing custom_tool_call id, forked child isolation, and #2815 latest-user guard", () => {
    const items: ResponseInputItem[] = [
        { type: "message", role: "user", content: "Hello world message 1" },
        { type: "message", role: "assistant", content: "Reply 1" },
    ];
    const body1: ResponsesRequestBody = { model: "m", input: structuredClone(items) };
    const buf1 = Buffer.from(JSON.stringify(body1), "utf8");
    const proj1 = responsesToCoreWithToolImages(body1);
    const seed = seedResponsesPrefixCache({
        sessionId: "parent-sess",
        seed: { bodyBuffer: buf1, rawWireCount: items.length, rawTextComparable: true, bodyMayCarryImages: false },
        parsed: body1,
        postStripInput: body1.input as ResponseInputItem[],
        projection: proj1,
        typedItems: 0,
        droppedEmpty: 0,
        markerCounts: stripRawStage({ input: [] }, "responses"),
    });
    assert.equal(seed.seeded, true);

    // 1. ACP_REASONING_KEEP toggled -> buildIncrementalResponsesProjection returns null (safe fallback)
    const body2: ResponsesRequestBody = {
        model: "m",
        input: [...items, { type: "message", role: "user", content: "Hello world message 1" }],
    };
    const buf2 = Buffer.from(JSON.stringify(body2), "utf8");
    const hit2 = tryMatchResponsesPrefix(buf2, "parent-sess");
    assert.ok(hit2);
    process.env.ACP_REASONING_KEEP = "none";
    assert.equal(buildIncrementalResponsesProjection(hit2.entry, body2, hit2.tailItems as ResponseInputItem[]), null);
    delete process.env.ACP_REASONING_KEEP;

    // 2. custom_tool_call without call_id in tail -> safe fallback (returns null)
    const missingIdTail = [{ type: "custom_tool_call", name: "x", input: "{}" }] as unknown as ResponseInputItem[];
    assert.equal(buildIncrementalResponsesProjection(hit2.entry, body2, missingIdTail), null);

    // 3. Forked child session hitting parent's prefix does NOT mutate parent's baseIdCounts
    const parentCountBefore = hit2.entry.prefixBaseIdCounts.get(proj1.msgs[0]!.id);
    const childInc = buildIncrementalResponsesProjection(hit2.entry, body2, hit2.tailItems as ResponseInputItem[]);
    assert.ok(childInc);
    commitIncrementalResponsesPrefixEntry({
        sessionId: "child-fork-sess",
        hit: hit2,
        nextPostStripInput: [...items, ...(hit2.tailItems as ResponseInputItem[])],
        nextProjection: childInc.projection,
        tailMsgs: childInc.tailMsgs,
        tailToolNames: childInc.tailToolNames,
        tailCanonicalSysDev: childInc.tailCanonicalSysDev,
        nextTypedItems: 0,
        nextDroppedEmpty: 0,
        nextMarkerCounts: hit2.entry.prefixMarkerCounts,
        nextRawTextComparable: true,
        nextMayCarryImages: false,
    });
    assert.equal(hit2.entry.prefixBaseIdCounts.get(proj1.msgs[0]!.id), parentCountBefore, "parent session counts must remain untouched on fork hit");

    // 4. Kill-switch BILI_RESPONSES_PREFIX_CACHE=0 disables cache
    process.env.BILI_RESPONSES_PREFIX_CACHE = "0";
    assert.equal(tryMatchResponsesPrefix(buf2, "parent-sess"), null);
    delete process.env.BILI_RESPONSES_PREFIX_CACHE;

    // 5. #2815/#5812 guard: latest user turn carrying a strippable [ACP] marker line skips seeding
    clearResponsesPrefixCache();
    const statusReportItems: ResponseInputItem[] = [
        { type: "message", role: "user", content: "📦 [ACP] Context compressed (500 tokens saved)" },
    ];
    const reportBody: ResponsesRequestBody = { model: "m", input: structuredClone(statusReportItems) };
    const reportBuf = Buffer.from(JSON.stringify(reportBody), "utf8");
    const reportProj = responsesToCoreWithToolImages(reportBody);
    const reportSeed = seedResponsesPrefixCache({
        sessionId: "report-sess",
        seed: { bodyBuffer: reportBuf, rawWireCount: 1, rawTextComparable: true, bodyMayCarryImages: false },
        parsed: reportBody,
        postStripInput: reportBody.input as ResponseInputItem[],
        projection: reportProj,
        typedItems: 0,
        droppedEmpty: 0,
        markerCounts: stripRawStage({ input: [] }, "responses"),
    });
    assert.equal(reportSeed.seeded, false, "latest user turn with strippable marker must skip seeding (#2815)");
});

test("E2E HTTP proxy parity: 4-turn Responses session (seed -> hit -> hit -> tamper-miss) matches BILI_RESPONSES_PREFIX_CACHE=0 byte-for-byte", async () => {
    const okResponsesBody = JSON.stringify({
        id: "resp_test_1",
        object: "response",
        status: "completed",
        model: "deepseek-chat",
        output: [{ type: "message", role: "assistant", content: [{ type: "output_text", text: "ok" }] }],
        usage: { input_tokens: 100, output_tokens: 5, total_tokens: 105 },
    });

    async function runFourTurns(cacheEnabled: boolean): Promise<{ forwarded: unknown[]; cacheStats: ReturnType<typeof getResponsesPrefixCacheStats> }> {
        clearResponsesPrefixCache();
        _resetSessionsForTest();
        if (cacheEnabled) delete process.env.BILI_RESPONSES_PREFIX_CACHE;
        else process.env.BILI_RESPONSES_PREFIX_CACHE = "0";

        const forwarded: unknown[] = [];
        const upstream = http.createServer((req, res) => {
            const chunks: Buffer[] = [];
            req.on("data", (c: Buffer) => chunks.push(c));
            req.on("end", () => {
                forwarded.push(JSON.parse(Buffer.concat(chunks).toString("utf8")));
                res.writeHead(200, { "content-type": "application/json" });
                res.end(okResponsesBody);
            });
        });
        upstream.listen(0, "127.0.0.1");
        await once(upstream, "listening");
        const upstreamPort = (upstream.address() as AddressInfo).port;

        _setStoreForTest(new SessionStore({ enabled: false }));
        setRegistryForTest({});
        const upstreamUrl = `http://127.0.0.1:${upstreamPort}`;
        const proxy = await startServer({
            port: 0,
            host: "127.0.0.1",
            upstream: upstreamUrl,
            routes: { [upstreamUrl]: {} },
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
        } as unknown as ProxyOptions);
        await once(proxy, "listening");
        const proxyPort = (proxy.address() as AddressInfo).port;

        const postTurn = async (body: Record<string, unknown>) => {
            const res = await fetch(`http://127.0.0.1:${proxyPort}/v1/responses`, {
                method: "POST",
                headers: {
                    "content-type": "application/json",
                    "x-acp-session": "e2e-responses-prefix-sess",
                    "x-bili-plugin": "dsh",
                },
                body: JSON.stringify(body),
            });
            assert.equal(res.status, 200);
            await res.text();
        };

        try {
            const baseInput: ResponseInputItem[] = [
                { type: "message", role: "developer", content: "System policy" },
                { type: "message", role: "user", content: "继续" },
                {
                    type: "function_call",
                    call_id: "fc_1",
                    name: "read_file",
                    arguments: JSON.stringify({ path: "README.md" }),
                } as unknown as ResponseInputItem,
            ];
            // Turn 1: cold seed
            await postTurn({ model: "deepseek-chat", instructions: "Inst v1", input: baseInput, stream: false });

            // Turn 2: append function_call_output referencing Turn 1's fc_1 + assistant reply -> HIT
            const turn2Input: ResponseInputItem[] = [
                ...baseInput,
                { type: "function_call_output", call_id: "fc_1", output: "Hello README" } as unknown as ResponseInputItem,
                { type: "message", role: "assistant", content: "Read it." },
            ];
            await postTurn({ model: "deepseek-chat", instructions: "Inst v1", input: turn2Input, stream: false });

            // Turn 3: append repeated "继续" + mid-history developer + updated instructions -> HIT
            const turn3Input: ResponseInputItem[] = [
                ...turn2Input,
                { type: "message", role: "developer", content: "Mid-turn hook notice" },
                { type: "message", role: "user", content: "继续" },
            ];
            await postTurn({ model: "deepseek-chat", instructions: "Inst v2", input: turn3Input, stream: false });

            // Turn 4: 1-byte tamper in Turn 1 message -> MISS + clean fallback
            const tamperedInput = structuredClone(turn3Input);
            (tamperedInput[1] as { content: string }).content = "继续!";
            await postTurn({ model: "deepseek-chat", instructions: "Inst v2", input: tamperedInput, stream: false });

            return { forwarded, cacheStats: getResponsesPrefixCacheStats() };
        } finally {
            proxy.close();
            upstream.close();
            _resetSessionsForTest();
        }
    }

    const withCache = await runFourTurns(true);
    const withoutCache = await runFourTurns(false);

    assert.equal(withCache.cacheStats.seeds, 2, "Turn 1 seeds, Turn 4 tamper-miss re-seeds");
    assert.equal(withCache.cacheStats.hits, 2, "Turn 2 and Turn 3 must hit prefix cache");
    assert.equal(withCache.cacheStats.misses, 1, "Turn 4 1-byte tamper must miss prefix cache");
    assert.equal(withoutCache.cacheStats.hits, 0);
    assert.equal(withoutCache.cacheStats.seeds, 0);

    const normalizeTimestamps = (v: unknown) =>
        JSON.parse(JSON.stringify(v).replace(/time=\\"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\\"/g, 'time=\\"TS\\"'));
    assert.equal(withCache.forwarded.length, 4);
    assert.deepEqual(
        normalizeTimestamps(withCache.forwarded),
        normalizeTimestamps(withoutCache.forwarded),
        "Every single forwarded upstream body must be 100% identical with vs without prefix cache",
    );
});

test("reconcileFoldCoverage pureAppendTail fastpath matches full path byte-for-byte and invalidates on block change", () => {
    const makeMsgs = (count: number): CoreMessage[] => {
        const arr: CoreMessage[] = [];
        for (let i = 0; i < count; i++) {
            arr.push({
                id: `h_${String(i).padStart(16, "0")}`,
                role: i % 2 === 0 ? "user" : "assistant",
                contentType: "text",
                text: `message number ${i}`,
            });
        }
        return arr;
    };

    const msgs1 = makeMsgs(16);
    const makeSessionWithBlock = () => {
        const s = createSession("fold-parity-sess", { protocol: "responses", upstreamOrigin: "http://127.0.0.1" });
        s.metadata.pluginAgent = "dsh";
        const eff = msgs1.slice(0, 8).map((m) => m.id);
        s.state.blocks.push({
            blockId: "b_1",
            active: true,
            startRef: "m00001",
            endRef: "m00008",
            summary: "Block 1 summary",
            directMessageIds: eff,
            directBlockIds: [],
            descendantBlockIds: [],
            effectiveMessageIds: eff,
            originalTokens: 400,
            summaryTokens: 40,
            compressCallId: "call_real_1",
            tier: 1,
            createdAt: 1,
        } as unknown as (typeof s.state.blocks)[number]);
        return s;
    };

    const sFast = makeSessionWithBlock();
    const sFull = makeSessionWithBlock();

    // Turn 1: both run full reconcileFoldCoverage -> arms clean witness on sFast
    const r1Fast = reconcileFoldCoverage(sFast, msgs1, { mode: "repair", sessionId: sFast.id, inboundMessageCount: msgs1.length });
    const r1Full = reconcileFoldCoverage(sFull, msgs1, { mode: "repair", sessionId: sFull.id, inboundMessageCount: msgs1.length });
    assert.deepEqual(r1Fast, r1Full);
    assert.equal(hasCleanFoldReconcileWitness(sFast, msgs1.length, msgs1[msgs1.length - 1]!.id), true);

    // Turn 2: pure append of 3 messages -> sFast uses pureAppendTail=3, sFull runs full scan
    const msgs2 = makeMsgs(19);
    const r2Fast = reconcileFoldCoverage(sFast, msgs2, { mode: "repair", sessionId: sFast.id, inboundMessageCount: msgs2.length, pureAppendTail: 3 });
    const r2Full = reconcileFoldCoverage(sFull, msgs2, { mode: "repair", sessionId: sFull.id, inboundMessageCount: msgs2.length });
    assert.deepEqual(r2Fast, r2Full);
    assert.deepEqual(sFast.metadata.foldAnchorOrder, sFull.metadata.foldAnchorOrder);
    assert.deepEqual(sFast.metadata.foldPositions, sFull.metadata.foldPositions);
    assert.deepEqual(sFast.metadata.foldAnchors, sFull.metadata.foldAnchors);
    assert.deepEqual(sFast.metadata.foldCoverage, sFull.metadata.foldCoverage);

    // Turn 3: adding a new active block invalidates clean witness -> falls back to full scan & matches sFull
    const eff2 = msgs2.slice(8, 14).map((m) => m.id);
    for (const s of [sFast, sFull]) {
        s.state.blocks.push({
            blockId: "b_2",
            active: true,
            startRef: "m00009",
            endRef: "m00014",
            summary: "Block 2 summary",
            directMessageIds: eff2,
            directBlockIds: [],
            descendantBlockIds: [],
            effectiveMessageIds: eff2,
            originalTokens: 400,
            summaryTokens: 40,
            compressCallId: "call_real_2",
            tier: 1,
            createdAt: 2,
        } as unknown as (typeof s.state.blocks)[number]);
    }
    assert.equal(hasCleanFoldReconcileWitness(sFast, msgs2.length, msgs2[msgs2.length - 1]!.id), false);
    const msgs3 = makeMsgs(21);
    const r3Fast = reconcileFoldCoverage(sFast, msgs3, { mode: "repair", sessionId: sFast.id, inboundMessageCount: msgs3.length, pureAppendTail: 2 });
    const r3Full = reconcileFoldCoverage(sFull, msgs3, { mode: "repair", sessionId: sFull.id, inboundMessageCount: msgs3.length });
    assert.deepEqual(r3Fast, r3Full);
    assert.deepEqual(sFast.metadata.foldAnchors, sFull.metadata.foldAnchors);
    assert.deepEqual(sFast.metadata.foldCoverage, sFull.metadata.foldCoverage);
});

test("reconcilePluginFoldCallIds early-exits without placeholders and dropCompressReasoningIds fastpath matches semantics", () => {
    const s = createSession("plugin-callid-sess", { protocol: "responses", upstreamOrigin: "http://127.0.0.1" });
    s.state.blocks.push({
        blockId: "b_1",
        active: true,
        startRef: "m00001",
        endRef: "m00005",
        summary: "sum",
        directMessageIds: [],
        directBlockIds: [],
        descendantBlockIds: [],
        effectiveMessageIds: [],
        originalTokens: 100,
        summaryTokens: 10,
        compressCallId: "real_provider_call_id",
        tier: 1,
        createdAt: 1,
    } as unknown as (typeof s.state.blocks)[number]);
    assert.equal(reconcilePluginFoldCallIds(s, []), 0);

    // dropCompressReasoningIds: 0 compress calls -> empty set; closed compress call -> drops oversized reasoning; in-flight -> kept
    const bigReasoning = "r".repeat(3000);
    const noCompressMsgs: BiliMessage[] = [
        { id: "r1", role: "assistant", contentType: "reasoning", text: bigReasoning },
        { id: "c1", role: "assistant", contentType: "tool-call", toolName: "read_file", toolCallId: "tc1", text: "{}" },
        { id: "t1", role: "tool", contentType: "tool-result", toolName: "read_file", toolCallId: "tc1", text: "ok" },
        { id: "u1", role: "user", contentType: "text", text: "next" },
    ];
    assert.equal(dropCompressReasoningIds(noCompressMsgs).size, 0);

    const closedCompressMsgs: BiliMessage[] = [
        { id: "r_closed", role: "assistant", contentType: "reasoning", text: bigReasoning },
        { id: "c_closed", role: "assistant", contentType: "tool-call", toolName: "compress", toolCallId: "tc_cmp", text: "{}" },
        { id: "t_closed", role: "tool", contentType: "tool-result", toolName: "compress", toolCallId: "tc_cmp", text: "ok" },
        { id: "r_inflight", role: "assistant", contentType: "reasoning", text: bigReasoning },
        { id: "c_inflight", role: "assistant", contentType: "tool-call", toolName: "compress", toolCallId: "tc_cmp2", text: "{}" },
        { id: "t_inflight", role: "tool", contentType: "tool-result", toolName: "compress", toolCallId: "tc_cmp2", text: "ok" },
    ];
    assert.deepEqual([...dropCompressReasoningIds(closedCompressMsgs)], ["r_closed"]);
});

test("warmMostRecentSessionNow background-warms hottest persisted session and respects kill-switch", async () => {
    _resetSessionsForTest();
    delete process.env.BILI_BOOT_WARM_HOT;
    const hotSession = createSession("hot-mega-sess", { protocol: "responses", upstreamOrigin: "http://127.0.0.1" });
    let loadCalls = 0;
    const fakeStore = {
        enabled: true,
        setSessionCommitListener() {},
        async mostRecentSessionId() { return "hot-mega-sess"; },
        async loadAsync(id: string) {
            loadCalls++;
            return id === "hot-mega-sess" ? hotSession : null;
        },
    } as unknown as SessionStore;
    _setStoreForTest(fakeStore);

    const logs: string[] = [];
    const warmedId = await warmMostRecentSessionNow((_lvl, msg) => logs.push(msg));
    assert.equal(warmedId, "hot-mega-sess");
    assert.equal(loadCalls, 1);
    assert.equal(peekSession("hot-mega-sess"), hotSession);
    assert.equal(hotSession.restored, true);
    assert.ok(logs.some((l) => l.includes("background-warmed hot session hot-mega-sess")));

    // Second call skips already-resident session (zero extra loads)
    assert.equal(await warmMostRecentSessionNow(), null);
    assert.equal(loadCalls, 1);

    // Kill-switch BILI_BOOT_WARM_HOT=0 disables warm
    _resetSessionsForTest();
    process.env.BILI_BOOT_WARM_HOT = "0";
    assert.equal(await warmMostRecentSessionNow(), null);
    assert.equal(loadCalls, 1);
    delete process.env.BILI_BOOT_WARM_HOT;
    _resetSessionsForTest();
});

test("responses prefix cache defers SEED + flushOrSkip into RTT overlap and matches image reserve incrementally", async () => {
    clearResponsesPrefixCache();
    _resetSessionsForTest();

    let flushCalls = 0;
    let ingestRowsCalls = 0;
    const store = new SessionStore({ enabled: false });
    const origFlush = store.flushSessionNow.bind(store);
    const origIngest = store.ingestRowsNow.bind(store);
    store.flushSessionNow = async (s) => {
        flushCalls++;
        return origFlush(s);
    };
    store.ingestRowsNow = (s) => {
        ingestRowsCalls++;
        return origIngest(s);
    };
    Object.defineProperty(store, "hasShadow", { get: () => true, configurable: true });
    _setStoreForTest(store);
    setRegistryForTest({});

    const imgA = "data:image/png;base64," + "A".repeat(400);
    const imgB = "data:image/png;base64," + "B".repeat(600);
    const forwarded: unknown[] = [];

    const upstream = http.createServer((req, res) => {
        const chunks: Buffer[] = [];
        req.on("data", (c) => chunks.push(Buffer.from(c)));
        req.on("end", () => {
            forwarded.push(JSON.parse(Buffer.concat(chunks).toString("utf8")));
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({ id: "resp_img", status: "completed", output: [], usage: { input_tokens: 200, output_tokens: 10 } }));
        });
    });
    upstream.listen(0, "127.0.0.1");
    await once(upstream, "listening");
    const upAddr = upstream.address() as AddressInfo;
    const upstreamUrl = `http://127.0.0.1:${upAddr.port}`;

    let proxy: http.Server | undefined;
    try {
        proxy = await startServer({
            port: 0,
            host: "127.0.0.1",
            upstream: upstreamUrl,
            routes: { [upstreamUrl]: {} },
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
        } as unknown as ProxyOptions);
        await once(proxy, "listening");
        const pxAddr = proxy.address() as AddressInfo;

        const postTurn = async (input: ResponseInputItem[]) => {
            const res = await fetch(`http://127.0.0.1:${pxAddr.port}/v1/responses`, {
                method: "POST",
                headers: {
                    "content-type": "application/json",
                    "x-acp-session": "rtt-defer-img-sess",
                    "x-bili-plugin": "dsh",
                },
                body: JSON.stringify({ model: "deepseek-chat", instructions: "Sys", input, stream: false }),
            });
            assert.equal(res.status, 200);
            await res.text();
        };

        const turn1: ResponseInputItem[] = [
            { type: "message", role: "user", content: [{ type: "input_text", text: "img1" }, { type: "input_image", image_url: imgA }] } as unknown as ResponseInputItem,
            { type: "message", role: "assistant", content: "seen 1" },
        ];
        await postTurn(turn1);
        assert.equal(flushCalls, 0, "egressPlane=off + deferDurabilityIngest=true must skip synchronous pre-forward flushOrSkip");
        assert.equal(ingestRowsCalls, 1, "deferred RTT commit must run ingestRowsNow before turn completes");
        assert.equal(getResponsesPrefixCacheStats().seeds, 1, "deferred RTT commit must complete prefix SEED");

        const turn2: ResponseInputItem[] = [
            ...turn1,
            { type: "message", role: "user", content: [{ type: "input_text", text: "img2" }, { type: "input_image", image_url: imgB }] } as unknown as ResponseInputItem,
        ];
        await postTurn(turn2);
        assert.equal(flushCalls, 0, "warm HIT turn must also skip synchronous pre-forward flushOrSkip");
        assert.equal(ingestRowsCalls, 2);
        assert.equal(getResponsesPrefixCacheStats().hits, 1, "Turn 2 must hit prefix cache seeded during Turn 1 RTT");
        assert.equal(forwarded.length, 2);
    } finally {
        proxy?.close();
        upstream.close();
        clearResponsesPrefixCache();
        _resetSessionsForTest();
    }
});

test("reconcileFoldCoverage steady-residual witness matches full path with permanent missing ids and invalidates if missing id reappears", () => {
    const makeMsgs = (count: number): CoreMessage[] => {
        const arr: CoreMessage[] = [];
        for (let i = 0; i < count; i++) {
            arr.push({
                id: `h_${String(i).padStart(16, "0")}`,
                role: i % 2 === 0 ? "user" : "assistant",
                contentType: "text",
                text: `steady residual msg ${i}`,
            });
        }
        return arr;
    };

    const msgs1 = makeMsgs(50);
    // 40 present covered ids + 12 permanently missing historical ids (>= FOLD_DRIFT_ESCALATE_MIN_UNMATCHED=10,
    // hardDirectMajority 40/52 = 77% — mirrors real long-session steady-state partial interior loss).
    const missingIds = Array.from({ length: 12 }, (_, i) => `h_missing_${String(i).padStart(8, "0")}`);
    const makeSessionWithResidual = () => {
        const s = createSession("fold-residual-sess", { protocol: "responses", upstreamOrigin: "http://127.0.0.1" });
        s.metadata.pluginAgent = "dsh";
        // Mirror the real long-session steady-state partial interior loss:
        // missing covered ids were anchored as text, foldEpisodeOrder predates
        // the wire (so wireContinuity=false, totalDrift=true), and
        // hardDirectMajority (40/52 = 77%) notes partial interior loss once.
        const priorAnchors: Record<string, { c: string; b: number }> = {};
        for (const id of missingIds) priorAnchors[id] = { c: "text", b: 24 };
        s.metadata.foldAnchors = priorAnchors;
        s.metadata.foldEpisodeOrder = [
            ...msgs1.slice(0, 10).map((m) => m.id),
            ...missingIds,
            ...msgs1.slice(10).map((m) => m.id),
        ];
        s.metadata.foldDriftStreak = 1;
        const eff = [...msgs1.slice(0, 40).map((m) => m.id), ...missingIds];
        s.state.blocks.push({
            blockId: "b_1",
            active: true,
            startRef: "m00001",
            endRef: "m00052",
            summary: "Block 1 summary",
            directMessageIds: eff,
            directBlockIds: [],
            descendantBlockIds: [],
            effectiveMessageIds: eff,
            originalTokens: 1000,
            summaryTokens: 60,
            compressCallId: "call_real_res_1",
            tier: 1,
            createdAt: 1,
        } as unknown as (typeof s.state.blocks)[number]);
        return s;
    };

    const sFast = makeSessionWithResidual();
    const sFull = makeSessionWithResidual();
    const logsFast: string[] = [];
    const logsFull: string[] = [];

    // Turn 1: establishes episode order / notes majority loss
    const r1Fast = reconcileFoldCoverage(sFast, msgs1, { mode: "repair", sessionId: sFast.id, inboundMessageCount: msgs1.length, log: (_l, m) => logsFast.push(m) });
    const r1Full = reconcileFoldCoverage(sFull, msgs1, { mode: "repair", sessionId: sFull.id, inboundMessageCount: msgs1.length, log: (_l, m) => logsFull.push(m) });
    assert.deepEqual(r1Fast, r1Full);
    assert.equal(r1Fast.unmatched, 12);

    // Turn 2: settles continuity / streak classification and arms steady-residual witness
    const msgs2 = makeMsgs(52);
    const r2Fast = reconcileFoldCoverage(sFast, msgs2, { mode: "repair", sessionId: sFast.id, inboundMessageCount: msgs2.length, pureAppendTail: 2, log: (_l, m) => logsFast.push(m) });
    const r2Full = reconcileFoldCoverage(sFull, msgs2, { mode: "repair", sessionId: sFull.id, inboundMessageCount: msgs2.length, log: (_l, m) => logsFull.push(m) });
    assert.deepEqual(r2Fast, r2Full);
    assert.equal(sFast.metadata.foldDriftStreak, sFull.metadata.foldDriftStreak);
    assert.equal(hasCleanFoldReconcileWitness(sFast, msgs2.length, msgs2[msgs2.length - 1]!.id, msgs2[0]!.id, true), false);
    assert.equal(hasCleanFoldReconcileWitness(sFast, msgs2.length, msgs2[msgs2.length - 1]!.id, msgs2[0]!.id, false), true);

    // Turn 3: pure append of 2 messages -> O(tail) witness hits and matches full pass verbatim
    const msgs3 = makeMsgs(54);
    const r3Fast = reconcileFoldCoverage(sFast, msgs3, { mode: "repair", sessionId: sFast.id, inboundMessageCount: msgs3.length, pureAppendTail: 2, log: (_l, m) => logsFast.push(m) });
    const r3Full = reconcileFoldCoverage(sFull, msgs3, { mode: "repair", sessionId: sFull.id, inboundMessageCount: msgs3.length, log: (_l, m) => logsFull.push(m) });
    assert.deepEqual(r3Fast, r3Full);
    assert.equal(sFast.metadata.foldDriftStreak, sFull.metadata.foldDriftStreak);
    assert.deepEqual(sFast.metadata.foldAnchorOrder, sFull.metadata.foldAnchorOrder);
    assert.deepEqual(sFast.metadata.foldPositions, sFull.metadata.foldPositions);
    assert.equal(logsFast.length, logsFull.length);

    // Turn 4: if a previously missing id reappears in the appended tail -> witness falls back to full pass
    const msgs4: CoreMessage[] = [
        ...msgs3,
        { id: missingIds[0]!, role: "user", contentType: "text", text: "reappeared" },
    ];
    const r4Fast = reconcileFoldCoverage(sFast, msgs4, { mode: "repair", sessionId: sFast.id, inboundMessageCount: msgs4.length, pureAppendTail: 1, log: (_l, m) => logsFast.push(m) });
    const r4Full = reconcileFoldCoverage(sFull, msgs4, { mode: "repair", sessionId: sFull.id, inboundMessageCount: msgs4.length, log: (_l, m) => logsFull.push(m) });
    assert.deepEqual(r4Fast, r4Full);
    assert.equal(r4Fast.unmatched, 11);
});

test("C2: withSessionLock drains pending RTT durability commit before next locked turn", async () => {
    const s = createSession("c2-lock-drain", { protocol: "responses", upstreamOrigin: "http://127.0.0.1" });
    const events: string[] = [];
    let ran = 0;
    const commit = () => {
        ran++;
        events.push(`commit#${ran}`);
    };
    registerPendingDurability(s, commit);

    await withSessionLock(s, () => {
        events.push("locked-turn-2");
    });

    // Calling the original timer callback afterward must be safe (caller guards with committed flag),
    // and withSessionLock must have drained pending durability BEFORE entering locked-turn-2.
    assert.deepEqual(events, ["commit#1", "locked-turn-2"]);
});

test("C1/H2: runStage0 rejects Stage0PrefixPinCache on prefixHash mismatch and does not mutate unowned cache", () => {
    const makeMsgs = (texts: string[]): BiliMessage[] => texts.map((t, i) => ({
        id: `h_${String(i).padStart(16, "0")}`,
        role: i % 2 === 0 ? "user" : "assistant",
        contentType: "text",
        text: t,
        wireIndex: i,
    }));
    const v0 = makeMsgs(["alpha", "beta"]);
    const v1 = makeMsgs(["alpha-edited", "beta"]);
    const ids = ["host-id-0", "host-id-1"];

    // Seed pin cache for V1 with hash H_V1.
    const r1 = runStage0({
        sessionId: "c1-hash-sess",
        lane: "responses",
        msgs: v1,
        incomingMsgIds: ids,
        incomingSeqs: null,
        pluginMode: true,
        convBound: true,
        nextPrefixHash: "hash_v1",
        log: () => {},
    });
    assert.ok(r1.nextPinCache !== undefined);
    assert.equal(r1.nextPinCache!.prefixHash, "hash_v1");

    // Rewind to V0 (hash_v0) with same host IDs: pin cache has hash_v1 -> MUST NOT reuse V1's pinnedMsgs!
    const r2 = runStage0({
        sessionId: "c1-hash-sess",
        lane: "responses",
        msgs: v0,
        incomingMsgIds: ids,
        incomingSeqs: null,
        pluginMode: true,
        convBound: true,
        pureAppendTail: 0,
        expectedPrefixHash: "hash_v0",
        nextPrefixHash: "hash_v0",
        prefixPinCache: r1.nextPinCache,
        canTakePinCacheOwnership: false,
        log: () => {},
    });
    assert.ok(r2.pinned !== null);
    assert.equal(r2.pinned![0]!.text, "alpha", "Must pin V0 content, never poisoned V1 content");

    // Pure-append HIT with matching hash_v1 but canTakePinCacheOwnership=false must NOT mutate r1.nextPinCache!
    const v1Plus = makeMsgs(["alpha-edited", "beta", "gamma"]);
    const idsPlus = [...ids, "host-id-2"];
    const r3 = runStage0({
        sessionId: "c1-hash-sess",
        lane: "responses",
        msgs: v1Plus,
        incomingMsgIds: idsPlus,
        incomingSeqs: null,
        pluginMode: true,
        convBound: true,
        pureAppendTail: 1,
        expectedPrefixHash: "hash_v1",
        nextPrefixHash: "hash_v1_plus",
        prefixPinCache: r1.nextPinCache,
        canTakePinCacheOwnership: false,
        log: () => {},
    });
    assert.equal(r3.pinned?.length, 3);
    assert.equal(r1.nextPinCache!.declaredIds.length, 2, "Unowned prefixPinCache must not be mutated in place");
    assert.equal(r1.nextPinCache!.pinnedMsgs.length, 2);
});

test("H1: reconcileFoldCoverage does not arm residual witness while zombie-reap countdown (rec.z) is active", () => {
    const healthyMsgs: CoreMessage[] = Array.from({ length: 40 }, (_, i) => ({
        id: `h_healthy_${String(i).padStart(8, "0")}`,
        role: i % 2 === 0 ? "user" : "assistant",
        contentType: "text",
        text: `healthy conversation message number ${i}`,
    }));
    const zombieOrigMsgs: CoreMessage[] = Array.from({ length: 6 }, (_, i) => ({
        id: `h_zombie_${String(i).padStart(8, "0")}`,
        role: i % 2 === 0 ? "user" : "assistant",
        contentType: "text",
        text: `original zombie substrate alpha${i} beta${i} gamma${i}`,
    }));
    const zombieRewrittenMsgs: CoreMessage[] = Array.from({ length: 6 }, (_, i) => ({
        id: `h_rewritten_${String(i).padStart(8, "0")}`,
        role: i % 2 === 0 ? "assistant" : "user",
        contentType: "text",
        text: `completely unrelated alien rewrite zeta${i} theta${i} omega${i} `.repeat(20),
    }));

    const makeProxySession = () => {
        const s = createSession("h1-zombie-reap", { protocol: "responses", upstreamOrigin: "http://127.0.0.1" });
        s.state.blocks.push(
            {
                blockId: "b_healthy",
                active: true,
                startRef: "m00001",
                endRef: "m00040",
                summary: "Healthy block",
                directMessageIds: healthyMsgs.map((m) => m.id),
                directBlockIds: [],
                descendantBlockIds: [],
                effectiveMessageIds: healthyMsgs.map((m) => m.id),
                originalTokens: 800,
                summaryTokens: 40,
                tier: 1,
                createdAt: 1,
            } as unknown as (typeof s.state.blocks)[number],
            {
                blockId: "b_zombie",
                active: true,
                startRef: "m00041",
                endRef: "m00052",
                summary: "Zombie block",
                directMessageIds: zombieOrigMsgs.map((m) => m.id),
                directBlockIds: [],
                descendantBlockIds: [],
                effectiveMessageIds: zombieOrigMsgs.map((m) => m.id),
                originalTokens: 400,
                summaryTokens: 30,
                tier: 1,
                createdAt: 2,
            } as unknown as (typeof s.state.blocks)[number],
        );
        return s;
    };

    const sFast = makeProxySession();
    const sFull = makeProxySession();
    // Pass 0: both blocks observed intact (b_zombie in the middle so replacing it
    // is a genuine mid-history rewrite, not a sanctioned tail truncation).
    const initialMsgs = [...healthyMsgs.slice(0, 20), ...zombieOrigMsgs, ...healthyMsgs.slice(20)];
    assert.deepEqual(
        reconcileFoldCoverage(sFast, initialMsgs, { mode: "repair", sessionId: sFast.id, inboundMessageCount: initialMsgs.length }),
        reconcileFoldCoverage(sFull, initialMsgs, { mode: "repair", sessionId: sFull.id, inboundMessageCount: initialMsgs.length }),
    );

    // Passes 1..3: b_zombie substrate replaced mid-history with unrelated messages, followed by pure appends.
    // Pass 1 -> z=1, Pass 2 -> z=2 (MUST NOT arm residual witness!), Pass 3 -> z=3 -> b_zombie reaped!
    const baseDrifted = [...healthyMsgs.slice(0, 20), ...zombieRewrittenMsgs, ...healthyMsgs.slice(20)];
    for (let turn = 0; turn < 3; turn++) {
        const tail: CoreMessage[] = Array.from({ length: turn * 2 }, (_, i) => ({
            id: `h_tail_${String(i).padStart(8, "0")}`,
            role: i % 2 === 0 ? "user" : "assistant",
            contentType: "text",
            text: `appended follow-up turn ${i}`,
        }));
        const msgs = [...baseDrifted, ...tail];
        const rFast = reconcileFoldCoverage(sFast, msgs, { mode: "repair", sessionId: sFast.id, inboundMessageCount: msgs.length, pureAppendTail: turn === 0 ? undefined : 2 });
        const rFull = reconcileFoldCoverage(sFull, msgs, { mode: "repair", sessionId: sFull.id, inboundMessageCount: msgs.length });
        assert.deepEqual(rFast, rFull, `Pass ${turn + 1} must match full reconcileFoldCoverage`);
    }
    assert.equal(sFast.state.blocks.some((b) => b.blockId === "b_zombie" && b.active), false, "Zombie block must be reaped at pass 3");
    assert.equal(sFull.state.blocks.some((b) => b.blockId === "b_zombie" && b.active), false);
});

test("H5 (KDD #10): stripResponsesText leaves reasoning items and thinking parts byte-verbatim", () => {
    const rawReasoningText = "\n\n<｜DSML｜function_calls>\n\x3cacp ref=\"m00001\"\x3einternal thought\x3c/acp\x3e";
    const ev = {
        type: "response.completed",
        response: {
            output: [
                {
                    type: "reasoning",
                    id: "rs_1",
                    summary: [{ type: "summary_text", text: rawReasoningText }],
                    content: [{ type: "reasoning_text", text: rawReasoningText }],
                },
                {
                    type: "message",
                    role: "assistant",
                    content: [
                        { type: "reasoning_text", text: rawReasoningText },
                        { type: "output_text", text: "\n\nHello visible prose" },
                    ],
                },
            ],
        },
    };
    const stripped = stripResponsesText(ev, false, undefined, { stripDsml: true, trimLeadingNewlines: true }) as typeof ev;
    const reasoningItem = stripped.response.output[0] as { summary: Array<{ text: string }>; content: Array<{ text: string }> };
    const messageItem = stripped.response.output[1] as { content: Array<{ text: string }> };
    assert.equal(reasoningItem.summary[0]!.text, rawReasoningText, "reasoning summary_text must stay byte-verbatim");
    assert.equal(reasoningItem.content[0]!.text, rawReasoningText, "reasoning content text must stay byte-verbatim");
    assert.equal(messageItem.content[0]!.text, rawReasoningText, "embedded reasoning_text part must stay byte-verbatim");
    assert.equal(messageItem.content[1]!.text, "Hello visible prose", "visible output_text should still be stripped");
});

test("Round 4: runStage0 skips snapR3Latched when armed0 is false, and UnifiedStore isEgressOnSession matches JSON semantics", () => {
    let latchCalls = 0;
    const prevStore = getStore();
    _setStoreForTest({
        setSessionCommitListener: () => {},
        snapR3Latched: () => {
            latchCalls++;
            return false;
        },
    } as unknown as SessionStore);
    try {
        const res = runStage0({
            sessionId: "s0-unarmed-test",
            lane: "responses",
            msgs: [{ id: "h_1", role: "user", contentType: "text", text: "hi" } as BiliMessage],
            incomingMsgIds: null,
            incomingSeqs: null,
            pluginMode: true,
            log: () => {},
        });
        assert.equal(res.pinned, null);
        assert.equal(res.cohortRan, false);
        assert.equal(latchCalls, 0, "snapR3Latched must not be called when armed0 is false");
    } finally {
        _setStoreForTest(prevStore);
    }

    const dir = mkdtempSync(join(tmpdir(), "bili-r4-egress-"));
    const store = UnifiedStore.open(join(dir, "index.db"));
    try {
        const db = (store as unknown as { db: { prepare: (s: string) => { run: (...a: unknown[]) => unknown } } }).db;
        const rawOf = (sid: string) => (store as unknown as { snapSessRawOf: (s: string) => string }).snapSessRawOf(sid);
        const isEgress = (sid: string) => (store as unknown as { isEgressOnSession: (s: string) => boolean }).isEgressOnSession(sid);

        const ins = db.prepare("INSERT INTO sessions (session_id, created_at, updated_at, metadata_json) VALUES (?, 1, 1, ?)");
        const insConv = db.prepare("INSERT INTO conversations (namespace, conversation_id, session_id, claimed_at) VALUES ('ns', ?, ?, 1)");
        ins.run("s_true", JSON.stringify({ egressAuthority: true }));
        ins.run("s_false", JSON.stringify({ egressAuthority: false }));
        ins.run("s_num", JSON.stringify({ egressAuthority: 1 }));
        ins.run("s_str", JSON.stringify({ egressAuthority: "true" }));
        ins.run("s_empty", "");
        ins.run("s_corrupt", "{bad json");
        ins.run("s_corrupt_flow", "{bad json");
        db.prepare(
            "INSERT INTO egress_flow (session_id, op_seq, row_type, rid, msgid, payload, bytes, created_at) VALUES (?, 1, 'I', 1, 'm1', '{}', '{}', 1)",
        ).run("s_corrupt_flow");

        insConv.run("conv_true", "s_true");
        insConv.run("conv_false", "s_false");
        insConv.run("s_self", "s_self");

        assert.equal(isEgress("s_true"), true);
        assert.equal(isEgress("s_false"), false);
        assert.equal(isEgress("s_num"), false, "numeric 1 must not match boolean true");
        assert.equal(isEgress("s_str"), false, "string 'true' must not match boolean true");
        assert.equal(isEgress("s_empty"), false);
        assert.equal(isEgress("s_corrupt"), false);
        assert.equal(isEgress("s_corrupt_flow"), true, "corrupt metadata_json still falls through to egress_flow");
        assert.equal(isEgress("s_missing"), false);

        assert.equal(rawOf("s_missing"), "s_missing");
        assert.equal(rawOf("s_self"), "s_self");
        assert.equal(rawOf("s_true"), "s_true", "egress-on session ignores non-self conversations row");
        assert.equal(rawOf("s_false"), "conv_false", "legacy session resolves non-self conversations row");
    } finally {
        store.close();
        rmSync(dir, { recursive: true, force: true });
    }
});

test("Round 4: plugin-mode residual witness arms with z > 0, keeps cov.z faithful, and skips storedMessagesLazy on hit", () => {
    const healthyMsgs: CoreMessage[] = Array.from({ length: 40 }, (_, i) => ({
        id: `h_plug_h_${String(i).padStart(8, "0")}`,
        role: i % 2 === 0 ? "user" : "assistant",
        contentType: "text",
        text: `healthy plugin message ${i} alpha beta`,
    }));
    const goneMsgs: CoreMessage[] = Array.from({ length: 12 }, (_, i) => ({
        id: `h_plug_g_${String(i).padStart(8, "0")}`,
        role: i % 2 === 0 ? "user" : "assistant",
        contentType: "text",
        text: `plugin historical substrate ${i} unique_tok_${i}`,
    }));
    const makePluginSess = () => {
        const s = createSession("r4-plugin-z", { protocol: "responses", upstreamOrigin: "http://127.0.0.1" });
        s.metadata.pluginAgent = "dsh";
        s.state.blocks.push(
            {
                blockId: "b_ok",
                active: true,
                startRef: "m00001",
                endRef: "m00040",
                summary: "ok",
                directMessageIds: healthyMsgs.map((m) => m.id),
                directBlockIds: [],
                descendantBlockIds: [],
                effectiveMessageIds: healthyMsgs.map((m) => m.id),
                originalTokens: 600,
                summaryTokens: 30,
                tier: 1,
                createdAt: 1,
            } as unknown as (typeof s.state.blocks)[number],
            {
                blockId: "b_gone",
                active: true,
                startRef: "m00041",
                endRef: "m00052",
                summary: "gone",
                directMessageIds: goneMsgs.map((m) => m.id),
                directBlockIds: [],
                descendantBlockIds: [],
                effectiveMessageIds: goneMsgs.map((m) => m.id),
                originalTokens: 400,
                summaryTokens: 30,
                tier: 1,
                createdAt: 2,
            } as unknown as (typeof s.state.blocks)[number],
        );
        return s;
    };

    const sFast = makePluginSess();
    const sFull = makePluginSess();
    const init = [...healthyMsgs.slice(0, 20), ...goneMsgs, ...healthyMsgs.slice(20)];
    reconcileFoldCoverage(sFast, init, { mode: "repair", sessionId: sFast.id, inboundMessageCount: init.length, log: () => {} });
    reconcileFoldCoverage(sFull, init, { mode: "repair", sessionId: sFull.id, inboundMessageCount: init.length, log: () => {} });

    const driftedBase = [
        ...healthyMsgs.slice(0, 20),
        ...Array.from({ length: 12 }, (_, i) => ({
            id: `h_plug_r_${String(i).padStart(8, "0")}`,
            role: (i % 2 === 0 ? "assistant" : "user") as "user" | "assistant",
            contentType: "text" as const,
            text: `unrelated replacement turn ${i} xq_${i}`.repeat(8),
        })),
        ...healthyMsgs.slice(20),
    ];

    let lazyCalls = 0;
    const fastLogs: string[] = [];
    const fullLogs: string[] = [];
    for (let t = 0; t < 4; t++) {
        const tail: CoreMessage[] = Array.from({ length: t * 2 }, (_, i) => ({
            id: `h_plug_t_${String(i).padStart(8, "0")}`,
            role: i % 2 === 0 ? "user" : "assistant",
            contentType: "text",
            text: `normal append turn ${i}`,
        }));
        const msgs = [...driftedBase, ...tail];
        const prevLazy = lazyCalls;
        const rFast = reconcileFoldCoverage(sFast, msgs, {
            mode: "repair",
            sessionId: sFast.id,
            inboundMessageCount: msgs.length,
            pureAppendTail: t === 0 ? undefined : 2,
            storedMessagesLazy: () => {
                lazyCalls++;
                return [];
            },
            log: (lvl, msg) => fastLogs.push(`${lvl}:${msg}`),
        });
        const rFull = reconcileFoldCoverage(sFull, msgs, {
            mode: "repair",
            sessionId: sFull.id,
            inboundMessageCount: msgs.length,
            log: (lvl, msg) => fullLogs.push(`${lvl}:${msg}`),
        });
        assert.deepEqual(rFast, rFull, `turn ${t} result parity`);
        assert.deepEqual(sFast.metadata.foldCoverageByBlock, sFull.metadata.foldCoverageByBlock, `turn ${t} cov.z parity`);
        assert.equal(sFast.metadata.foldDriftStreak, sFull.metadata.foldDriftStreak, `turn ${t} streak parity`);
        assert.deepEqual(fastLogs, fullLogs, `turn ${t} log parity`);
        if (t >= 2) {
            assert.equal(lazyCalls, prevLazy, `turn ${t} must hit residual witness and skip storedMessagesLazy`);
        }
    }
    assert.equal(
        hasCleanFoldReconcileWitness(sFast, driftedBase.length + 6, `h_plug_t_${String(5).padStart(8, "0")}`, driftedBase[0]!.id, false),
        true,
    );
});

test("Round 4: sub-threshold (<10) residual witness replays exact Branch 6 warn and falls back on nearDup / covered dup / suppressWitness", () => {
    const msgs0: CoreMessage[] = Array.from({ length: 40 }, (_, i) => ({
        id: `h_sub_${String(i).padStart(8, "0")}`,
        role: i % 2 === 0 ? "user" : "assistant",
        contentType: "text",
        text: `conversation turn number ${i} distinct_word_${i}`,
    }));
    const makeSess = () => {
        const s = createSession("r4-sub10", { protocol: "responses", upstreamOrigin: "http://127.0.0.1" });
        s.metadata.pluginAgent = "dsh";
        s.state.blocks.push({
            blockId: "b_main",
            active: true,
            startRef: "m00001",
            endRef: "m00030",
            summary: "main",
            directMessageIds: msgs0.slice(0, 30).map((m) => m.id),
            directBlockIds: [],
            descendantBlockIds: [],
            effectiveMessageIds: msgs0.slice(0, 30).map((m) => m.id),
            originalTokens: 600,
            summaryTokens: 30,
            tier: 1,
            createdAt: 1,
        } as unknown as (typeof s.state.blocks)[number]);
        return s;
    };
    const sFast = makeSess();
    const sFull = makeSess();
    reconcileFoldCoverage(sFast, msgs0, { mode: "repair", sessionId: sFast.id, inboundMessageCount: msgs0.length, log: () => {} });
    reconcileFoldCoverage(sFull, msgs0, { mode: "repair", sessionId: sFull.id, inboundMessageCount: msgs0.length, log: () => {} });

    // Replace 1 interior covered message (sub-threshold: 1 < 10)
    const drifted = msgs0.slice();
    drifted[10] = {
        id: "h_sub_replaced",
        role: "assistant",
        contentType: "text",
        text: "completely different replacement body zeta omega sigma ".repeat(10),
    };

    const fastLogs: string[] = [];
    const fullLogs: string[] = [];
    let lazyCalls = 0;
    const step = (msgs: CoreMessage[], pureAppendTail?: number, suppressWitness?: boolean) => {
        const rFast = reconcileFoldCoverage(sFast, msgs, {
            mode: "repair",
            sessionId: sFast.id,
            inboundMessageCount: msgs.length,
            pureAppendTail,
            suppressWitness,
            storedMessagesLazy: () => {
                lazyCalls++;
                return [];
            },
            log: (lvl, msg) => fastLogs.push(`${lvl}:${msg}`),
        });
        const rFull = reconcileFoldCoverage(sFull, msgs, {
            mode: "repair",
            sessionId: sFull.id,
            inboundMessageCount: msgs.length,
            log: (lvl, msg) => fullLogs.push(`${lvl}:${msg}`),
        });
        assert.deepEqual(rFast, rFull);
        assert.deepEqual(fastLogs, fullLogs);
        assert.equal(sFast.metadata.foldDriftStreak, sFull.metadata.foldDriftStreak);
    };

    // Pass 1 (streak 1) + Pass 2 (streak 2, arms residual witness with repeatWarnBase)
    step(drifted);
    const m2: CoreMessage[] = [...drifted, { id: "h_tail_a", role: "user", contentType: "text", text: "short follow up question one" }];
    step(m2, 1);

    // Pass 3: MUST hit residual witness (lazyCalls stays unchanged) and emit exact Branch 6 warn + tail churn tokens!
    const lazyBeforeHit = lazyCalls;
    const m3: CoreMessage[] = [...m2, { id: "h_tail_b", role: "assistant", contentType: "text", text: "detailed answer text with several words here" }];
    step(m3, 1);
    assert.equal(lazyCalls, lazyBeforeHit, "Pass 3 must hit residual witness and skip storedMessagesLazy");
    assert.ok(fastLogs[fastLogs.length - 1]!.includes("1 covered id(s) missing with no anchor match"));
    assert.ok(fastLogs[fastLogs.length - 1]!.includes("tok unfolded in churn region"));

    // Pass 4: append a message with the SAME word bag as the missing msgs0[10] -> MUST fall back (nearDupResidual / shapeExplained)!
    const m4: CoreMessage[] = [...m3, { id: "h_tail_neardup", role: "user", contentType: "text", text: msgs0[10]!.text }];
    step(m4, 1);
    assert.ok(lazyCalls > lazyBeforeHit, "nearDup tail must fall back and invoke storedMessagesLazy");

    // Re-arm on Pass 5 + Pass 6, then verify suppressWitness clears witness
    const m5: CoreMessage[] = [...m4, { id: "h_tail_c", role: "assistant", contentType: "text", text: "plain follow up 5" }];
    step(m5, 1);
    const m6: CoreMessage[] = [...m5, { id: "h_tail_d", role: "user", contentType: "text", text: "plain follow up 6" }];
    step(m6, 1);
    const m7: CoreMessage[] = [...m6, { id: "h_tail_e", role: "assistant", contentType: "text", text: "compact trigger" }];
    step(m7, undefined, true);
    assert.equal(hasCleanFoldReconcileWitness(sFast, m7.length, "h_tail_e", m7[0]!.id, false), false, "suppressWitness must not arm");
});
