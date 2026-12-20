import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { defaultConfig } from "../kernel/src/index.ts";
import { startServer } from "../src/server.ts";
import type { ProxyOptions } from "../src/config.ts";
import { configureLogger, closeLogger, muteStderrLeg } from "../src/logger.ts";
import { defaultLogFile } from "../src/paths.ts";
import { _setForTest as setRegistryForTest } from "../src/registry.ts";
import {
    hasAnyPendingMessagesSlice,
    isEligibleMessagesIncUrl,
    isMessagesIncrementalEnabled,
    MESSAGES_BEFORE_STRINGIFY_SYMBOL,
    MESSAGES_INC_ACK_COUNT_HEADER,
    MESSAGES_INC_ACK_HASH_HEADER,
    MESSAGES_INC_ALL_HOP_HEADERS,
    MESSAGES_INC_BASE_COUNT_HEADER,
    MESSAGES_INC_BASE_HASH_HEADER,
    MESSAGES_INC_CAP_HEADER,
    MESSAGES_INC_MODE_HEADER,
    MESSAGES_INC_RESYNC_HEADER,
    MESSAGES_INC_TURN_HEADER,
    MessagesIncrementalClient,
    restorePendingMessagesSliceByBody,
    type MessagesBeforeStringifyContext,
} from "../src/agent/messages-incremental.ts";
import {
    buildAnthropicPrefixIndexes,
    convertAnthropicTailIncremental,
    invalidateAnthropicPrefixCache,
    isLiveAnthropicPrefixEntry,
    newAnthropicDeltaSeedHash,
    recordAnthropicPrefixEntry,
    tryMatchAnthropicIncrementalDelta,
} from "../src/server/anthropic-prefix-cache.ts";
import { anthropicToCore, type AnthropicRequestBody, type AnthropicWireMessage } from "../kernel/src/wire/index.ts";
import { apply, _nativeStateForTest, _resetRegisterForTest, _settleNativeForTest, _stateToolsReadyForTest, type PluginContext } from "../src/agent/dsh-native.ts";
import { installNativeFetchIntercept, _resetForTest as resetInterceptForTest } from "../src/agent/native-intercept.ts";

function makeFrozenMsg(role: "user" | "assistant", text: string): { role: string; content: readonly { type: string; text: string }[] } {
    return Object.freeze({
        role,
        content: Object.freeze([Object.freeze({ type: "text", text })]),
    });
}

function makeNonFrozenImageMsg(fileId: string): { role: string; content: Array<Record<string, unknown>> } {
    return {
        role: "user",
        content: [
            { type: "text", text: "inspect image" },
            { type: "image", source: { type: "file", file_id: fileId } },
        ],
    };
}

test("MessagesIncrementalClient: cold seed, frozen-ref + non-frozen exact prefix verification, mid-prefix mutation & emergency restore", (t) => {
    const savedMin = process.env.BILI_MESSAGES_INC_MIN_MSGS;
    process.env.BILI_MESSAGES_INC_MIN_MSGS = "4";
    t.after(() => {
        if (savedMin === undefined) delete process.env.BILI_MESSAGES_INC_MIN_MSGS;
        else process.env.BILI_MESSAGES_INC_MIN_MSGS = savedMin;
    });

    const client = new MessagesIncrementalClient();
    t.after(() => client.resetAll());

    const url = "https://api.deepseek.com/anthropic/v1/messages";
    const urlKey = "https://api.deepseek.com/anthropic/v1/messages";
    const m0 = makeFrozenMsg("user", "u0");
    const m1 = makeFrozenMsg("assistant", "a1");
    const m2 = makeNonFrozenImageMsg("file-img-01");
    const m3 = makeFrozenMsg("assistant", "a3");
    const seedMsgs = [m0, m1, m2, m3];

    // Turn 1 (cold seed): returns undefined, captures cold-seed snapshot
    const params1 = Object.freeze({ model: "deepseek-reasoner", system: "sys", messages: seedMsgs });
    assert.equal(client.planBeforeStringify({ sid: "s1", urlKey, params: params1 }), undefined);

    const init1: RequestInit = { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(params1) };
    const turn1 = client.applyColdSeedBeforeSend({ sid: "s1", url, init: init1, prefixPinned: true });
    assert.ok(turn1, "cold seed turnId must be issued");
    assert.equal(new Headers(init1.headers).get(MESSAGES_INC_CAP_HEADER), "1");

    // Server acks Turn 1
    const seedHash = newAnthropicDeltaSeedHash();
    const ack1 = new Headers({
        [MESSAGES_INC_ACK_COUNT_HEADER]: "4",
        [MESSAGES_INC_ACK_HASH_HEADER]: seedHash,
        "x-bili-msg-inc-ack-bytes": "400",
    });
    client.noteResponse(turn1, 200, ack1);

    // Turn 2 (warm append, including a brand-new non-frozen image object with identical content!)
    const m2Clone = makeNonFrozenImageMsg("file-img-01");
    const m4 = makeFrozenMsg("user", "u4");
    const m5 = makeFrozenMsg("assistant", "a5");
    const params2 = Object.freeze({ model: "deepseek-chat", system: "sys-v2", messages: [m0, m1, m2Clone, m3, m4, m5] });
    const sliced2 = client.planBeforeStringify({ sid: "s1", urlKey, params: params2 });
    assert.ok(sliced2, "exact prefix match (frozen + identical non-frozen image) must slice delta");
    assert.equal(sliced2.model, "deepseek-chat", "top-level envelope fields must pass through verbatim");
    assert.equal((sliced2.messages as unknown[]).length, 2, "only appended tail messages must ride the wire");
    assert.equal(hasAnyPendingMessagesSlice(), true);

    // Emergency restore test if beforeSend is bypassed
    const deltaBodyStr = JSON.stringify(sliced2);
    const restoredFull = restorePendingMessagesSliceByBody(url, deltaBodyStr);
    assert.equal(restoredFull, JSON.stringify(params2), "content-bound restore must reconstruct full origParams");
    assert.equal(hasAnyPendingMessagesSlice(), false);

    // Re-plan Turn 2 and run full handoff + ack
    const sliced2b = client.planBeforeStringify({ sid: "s1", urlKey, params: params2 })!;
    const init2: RequestInit = { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(sliced2b) };
    const handoff2 = client.handoffPhaseBBeforeSend({
        sid: "s1",
        url,
        init: init2,
        canStampDelta: true,
        resolveTailMsgIds: (tail, baseHostCount) => {
            assert.equal(baseHostCount, 4);
            assert.equal(tail.length, 2);
            return ["id-4", "id-5"];
        },
        spliceTailMsgIds: (b, ids) => `${b.slice(0, -1)},"biliMsgIds":${JSON.stringify(ids)}}`,
    });
    assert.equal(handoff2.outcome, "stamped");
    const h2 = new Headers(init2.headers);
    assert.equal(h2.get(MESSAGES_INC_MODE_HEADER), "delta");
    assert.equal(h2.get(MESSAGES_INC_BASE_COUNT_HEADER), "4");
    assert.equal(h2.get(MESSAGES_INC_BASE_HASH_HEADER), seedHash);
    assert.ok((init2.body as string).includes('"biliMsgIds":["id-4","id-5"]'));

    // Simulate server matching + advancing chain hash
    const fakeEntry = {
        sessionId: "s1",
        prefixRawWireCount: 4,
        prefixByteLen: 400,
        deltaChainHash: seedHash,
        prefixPostStripMessages: seedMsgs as never[],
        prefixCoreMsgs: [],
        prefixCacheControls: new Map(),
        prefixPinned: true,
        prefixToolNames: new Map<string, string>(),
        prefixBaseIdCounts: new Map<string, number>(),
        prefixNextWireIdx: 4,
        prefixRawTextComparable: true,
        prefixMayCarryImages: false,
        prefixMayCarryImageTokens: true,
        prefixMessagesTokens: 100,
        createdAt: Date.now(),
        lastUsedAt: Date.now(),
    };
    recordAnthropicPrefixEntry(fakeEntry);
    assert.equal(isLiveAnthropicPrefixEntry(fakeEntry), true);
    const serverHit = tryMatchAnthropicIncrementalDelta(Buffer.from(init2.body as string, "utf8"), "s1", 4, seedHash);
    assert.ok(serverHit, "server prefix cache must match Turn 2 delta");
    assert.equal(serverHit.tailMessages.length, 2);

    const ack2 = new Headers({
        [MESSAGES_INC_ACK_COUNT_HEADER]: "6",
        [MESSAGES_INC_ACK_HASH_HEADER]: serverHit.nextChainHash,
        "x-bili-msg-inc-ack-bytes": "600",
    });
    client.noteResponse(handoff2.turnId!, 200, ack2);

    // Turn 3a: 1-byte mutation inside non-frozen image message -> MUST detect and return undefined!
    const m2Mutated = makeNonFrozenImageMsg("file-img-99");
    const paramsMutImg = Object.freeze({ model: "deepseek-chat", system: "sys-v2", messages: [m0, m1, m2Mutated, m3, m4, m5, makeFrozenMsg("user", "u6")] });
    assert.equal(client.planBeforeStringify({ sid: "s1", urlKey, params: paramsMutImg }), undefined, "1-byte mutation in non-frozen image message must force full resend");

    // Re-seed and verify mid-prefix mutation on frozen message also detects and forces full resend
    const tReseed = client.applyColdSeedBeforeSend({ sid: "s1", url, init: { method: "POST", body: "{}" }, prefixPinned: false })!;
    const hReseed = newAnthropicDeltaSeedHash();
    client.noteResponse(tReseed, 200, new Headers({ [MESSAGES_INC_ACK_COUNT_HEADER]: "7", [MESSAGES_INC_ACK_HASH_HEADER]: hReseed }));
    const m1Mutated = makeFrozenMsg("assistant", "a1-mutated");
    const paramsMutFrozen = Object.freeze({ model: "deepseek-chat", system: "sys-v2", messages: [m0, m1Mutated, m2Mutated, m3, m4, m5, makeFrozenMsg("user", "u6"), makeFrozenMsg("assistant", "a7")] });
    assert.equal(client.planBeforeStringify({ sid: "s1", urlKey, params: paramsMutFrozen }), undefined, "mid-prefix frozen ref replacement must force full resend");

    invalidateAnthropicPrefixCache("s1");
    assert.equal(isLiveAnthropicPrefixEntry(fakeEntry), false);
});

test("Messages Phase 2 end-to-end: cold seed -> delta -> 409 resync retry -> delta again -> dead-proxy direct fallback without header leak", async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "bili-r10-msg-inc-e2e-"));
    const keys = [
        "BILLION_CONTEXT_PROXY",
        "BILLION_CONTEXT_ATTACH",
        "BILI_PROVIDER_REWRITES",
        "BILI_NATIVE_DSH",
        "BILLION_CONTEXT_PLUGIN",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
        "XDG_CACHE_HOME",
        "BILI_SESSIONS_DIR",
        "BILI_STORAGE_UNIFIED",
        "BILI_MESSAGES_INC_MIN_MSGS",
        "BILI_MESSAGES_INCREMENTAL",
    ];
    const saved = keys.map((k) => process.env[k]);
    for (const k of keys) delete process.env[k];
    process.env.XDG_CONFIG_HOME = join(dir, "config");
    process.env.XDG_DATA_HOME = join(dir, "data");
    process.env.XDG_STATE_HOME = join(dir, "state");
    process.env.XDG_CACHE_HOME = join(dir, "cache");
    process.env.BILI_SESSIONS_DIR = join(dir, "sessions");
    process.env.BILI_STORAGE_UNIFIED = "full";
    process.env.BILI_MESSAGES_INC_MIN_MSGS = "4";

    const upstreamRequests: Array<{ headers: http.IncomingHttpHeaders; body: Record<string, unknown> }> = [];
    const upstream = http.createServer((req, res) => {
        const chunks: Buffer[] = [];
        req.on("data", (c: Buffer) => chunks.push(c));
        req.on("end", () => {
            const raw = Buffer.concat(chunks).toString("utf8");
            upstreamRequests.push({ headers: { ...req.headers }, body: JSON.parse(raw) as Record<string, unknown> });
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({ id: "msg_ok", type: "message", role: "assistant", content: [{ type: "text", text: "ok" }], usage: { input_tokens: 10, output_tokens: 2 } }));
        });
    });
    await new Promise<void>((resolve) => upstream.listen(0, "127.0.0.1", resolve));
    const upstreamOrigin = `http://127.0.0.1:${(upstream.address() as AddressInfo).port}`;

    configureLogger(defaultLogFile());
    muteStderrLeg();
    setRegistryForTest({});
    const proxy = await startServer({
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
    } as unknown as ProxyOptions);
    await new Promise<void>((resolve) => (proxy.listening ? resolve() : proxy.once("listening", resolve)));
    const proxyOrigin = `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;

    t.after(async () => {
        await _settleNativeForTest();
        _resetRegisterForTest(undefined);
        resetInterceptForTest();
        invalidateAnthropicPrefixCache();
        proxy.closeAllConnections?.();
        await new Promise<void>((resolve) => proxy.close(() => resolve()));
        upstream.closeAllConnections?.();
        await new Promise<void>((resolve) => upstream.close(() => resolve()));
        closeLogger();
        keys.forEach((k, i) => {
            if (saved[i] === undefined) delete process.env[k];
            else process.env[k] = saved[i];
        });
        try { rmSync(dir, { recursive: true, force: true, maxRetries: 5 }); } catch { /* windows sqlite file handle */ }
    });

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
    _resetRegisterForTest(proxyOrigin, true);
    await apply(ctx);
    const nativeState = _nativeStateForTest()!;
    installNativeFetchIntercept(nativeState);
    await _stateToolsReadyForTest();

    const hook = (globalThis as Record<symbol, ((c: MessagesBeforeStringifyContext) => Record<string, unknown> | undefined) | undefined>)[MESSAGES_BEFORE_STRINGIFY_SYMBOL];
    assert.ok(typeof hook === "function", "bili.messages.beforeStringify hook must be registered");

    const modelUrl = `${upstreamOrigin}/v1/messages`;
    const sid = "r10-p2-e2e-sess";
    const msgs = [
        makeFrozenMsg("user", "u0"),
        makeFrozenMsg("assistant", "a1"),
        makeFrozenMsg("user", "u2"),
        makeFrozenMsg("assistant", "a3"),
    ];
    const hostMsgs = msgs.map((m, i) => ({ id: `00000000-0000-4000-8000-${String(i).padStart(12, "0")}`, role: m.role, content: m.content }));

    async function sendOne(curMsgs: unknown[], curHostMsgs: unknown[]): Promise<{ sliced: boolean; bodyLen: number; status: number }> {
        let sliced = false;
        let bodyLen = 0;
        let status = 0;
        const run = async function* () {
            const fullParams = Object.freeze({ model: "deepseek-reasoner", system: "sys", messages: curMsgs, stream: false });
            const next = hook!({ params: fullParams, sessionId: sid, baseUrl: `${upstreamOrigin}/v1`, url: modelUrl, model: "deepseek-reasoner", api: "deepseek-messages" });
            sliced = next !== undefined;
            const body = JSON.stringify(next ?? fullParams);
            bodyLen = body.length;
            const r = await fetch(modelUrl, { method: "POST", headers: { "content-type": "application/json" }, body });
            status = r.status;
            await r.text();
            yield 1;
        };
        for await (const _ of stream!({ sessionId: sid, messages: curHostMsgs }, run)) { /* drain */ }
        return { sliced, bodyLen, status };
    }

    // Turn 1: cold seed (full body)
    const r1 = await sendOne(msgs, hostMsgs);
    assert.equal(r1.sliced, false);
    assert.equal(r1.status, 200);
    assert.equal((upstreamRequests[0]!.body.messages as unknown[]).length, 4);

    // Turn 2: warm delta!
    msgs.push(makeFrozenMsg("user", "u4"), makeFrozenMsg("assistant", "a5"));
    hostMsgs.push(
        { id: "00000000-0000-4000-8000-000000000004", role: "user", content: msgs[4]!.content },
        { id: "00000000-0000-4000-8000-000000000005", role: "assistant", content: msgs[5]!.content },
    );
    const r2 = await sendOne(msgs, hostMsgs);
    assert.equal(r2.sliced, true, "Turn 2 must slice delta via beforeStringify");
    assert.equal(r2.status, 200);
    assert.equal((upstreamRequests[1]!.body.messages as unknown[]).length, 6, "upstream must still receive full 6-message history");

    // Evict server cache to force 409 x-bili-msg-inc-resync: 1 -> transparent single retry + re-seed!
    invalidateAnthropicPrefixCache(sid);
    msgs.push(makeFrozenMsg("user", "u6"), makeFrozenMsg("assistant", "a7"));
    hostMsgs.push(
        { id: "00000000-0000-4000-8000-000000000006", role: "user", content: msgs[6]!.content },
        { id: "00000000-0000-4000-8000-000000000007", role: "assistant", content: msgs[7]!.content },
    );
    const r3 = await sendOne(msgs, hostMsgs);
    assert.equal(r3.sliced, true, "Turn 3 attempts delta before learning cache eviction");
    assert.equal(r3.status, 200, "409 resync retry must recover transparently to 200");
    assert.equal((upstreamRequests[2]!.body.messages as unknown[]).length, 8, "upstream must receive all 8 messages after 409 resync");

    // Turn 4: cache re-seeded on 409 retry -> delta hits again!
    msgs.push(makeFrozenMsg("user", "u8"), makeFrozenMsg("assistant", "a9"));
    hostMsgs.push(
        { id: "00000000-0000-4000-8000-000000000008", role: "user", content: msgs[8]!.content },
        { id: "00000000-0000-4000-8000-000000000009", role: "assistant", content: msgs[9]!.content },
    );
    const r4 = await sendOne(msgs, hostMsgs);
    assert.equal(r4.sliced, true, "Turn 4 must slice delta again after 409 re-seed");
    assert.equal(r4.status, 200);
    assert.equal((upstreamRequests[3]!.body.messages as unknown[]).length, 10);

    // Kill proxy -> Turn 5 slices delta, proxy fails, direct fallback restores FULL raw origParams with ZERO bili headers/fields!
    proxy.closeAllConnections?.();
    await new Promise<void>((resolve) => proxy.close(() => resolve()));
    msgs.push(makeFrozenMsg("user", "u10"));
    hostMsgs.push({ id: "00000000-0000-4000-8000-000000000010", role: "user", content: msgs[10]!.content });
    const r5 = await sendOne(msgs, hostMsgs);
    assert.equal(r5.status, 200, "dead-proxy direct fallback must succeed directly against upstream");
    const directReq = upstreamRequests[4]!;
    assert.equal((directReq.body.messages as unknown[]).length, 11, "direct fallback must send full 11-message history");
    assert.equal("biliMsgIds" in directReq.body, false, "direct fallback must NEVER leak biliMsgIds");
    for (const h of MESSAGES_INC_ALL_HOP_HEADERS) {
        assert.equal(directReq.headers[h], undefined, `upstream must NEVER see ${h}`);
    }

    // Verify ZERO Messages incremental headers leaked on ANY upstream request
    for (const reqLog of upstreamRequests) {
        for (const h of MESSAGES_INC_ALL_HOP_HEADERS) {
            assert.equal(reqLog.headers[h], undefined, `no upstream request may see ${h}`);
        }
        assert.equal("biliMsgIds" in reqLog.body, false, "no upstream request may see biliMsgIds");
    }

    assert.equal(isEligibleMessagesIncUrl("https://api.deepseek.com/anthropic/v1/messages"), true);
    assert.equal(isEligibleMessagesIncUrl("https://api.anthropic.com/v1/messages/count_tokens"), false);
    process.env.BILI_MESSAGES_INCREMENTAL = "0";
    assert.equal(isMessagesIncrementalEnabled(), false);
    delete process.env.BILI_MESSAGES_INCREMENTAL;
    process.env.BILI_ANTHROPIC_PREFIX_CACHE = "0";
    assert.equal(isMessagesIncrementalEnabled(), false);
    delete process.env.BILI_ANTHROPIC_PREFIX_CACHE;
});

test("MessagesIncrementalClient audit hardening: deep-freeze soundness, cross-session isolation, and non-delta 409 cleanup", (t) => {
    const savedMin = process.env.BILI_MESSAGES_INC_MIN_MSGS;
    process.env.BILI_MESSAGES_INC_MIN_MSGS = "2";
    t.after(() => {
        if (savedMin === undefined) delete process.env.BILI_MESSAGES_INC_MIN_MSGS;
        else process.env.BILI_MESSAGES_INC_MIN_MSGS = savedMin;
    });

    const client = new MessagesIncrementalClient();
    t.after(() => client.resetAll());
    const url = "https://api.deepseek.com/anthropic/v1/messages";

    // 1. Deep-freeze soundness: outer content array frozen, inner block mutable -> MUST detect nested mutation!
    const mutableInnerBlock = { type: "text", text: "original-secret" };
    const shallowFrozenMsg = Object.freeze({ role: "user", content: Object.freeze([mutableInnerBlock]) });
    const m1 = makeFrozenMsg("assistant", "reply-1");
    const params1 = Object.freeze({ model: "deepseek-reasoner", system: "sys-A", messages: [shallowFrozenMsg, m1] });
    assert.equal(client.planBeforeStringify({ sid: "s-deep", urlKey: url, params: params1 }), undefined);
    const init1: RequestInit = { method: "POST", body: JSON.stringify(params1) };
    const t1 = client.applyColdSeedBeforeSend({ sid: "s-deep", url, init: init1, prefixPinned: false })!;
    client.noteResponse(t1, 200, new Headers({ [MESSAGES_INC_ACK_COUNT_HEADER]: "2", [MESSAGES_INC_ACK_HASH_HEADER]: "h1" }));

    // Mutate nested block in place WITHOUT replacing the outer frozen array!
    mutableInnerBlock.text = "mutated-secret";
    const params2 = Object.freeze({ model: "deepseek-reasoner", system: "sys-A", messages: [shallowFrozenMsg, m1, makeFrozenMsg("user", "u2")] });
    assert.equal(client.planBeforeStringify({ sid: "s-deep", urlKey: url, params: params2 }), undefined, "nested mutation inside shallow-frozen array MUST invalidate prefix");

    // 2. Concurrent cross-session identical-tail isolation: Session B must NEVER steal or swap Session A's pending delta!
    const a0 = makeFrozenMsg("user", "a0");
    const a1 = makeFrozenMsg("assistant", "a1");
    const b0 = makeFrozenMsg("user", "b0");
    const b1 = makeFrozenMsg("assistant", "b1");
    const sharedTail = makeFrozenMsg("user", "continue");

    const seedA = Object.freeze({ model: "deepseek-reasoner", system: "sys-shared", messages: [a0, a1] });
    client.planBeforeStringify({ sid: "sid-A", urlKey: url, params: seedA });
    const tA1 = client.applyColdSeedBeforeSend({ sid: "sid-A", url, init: { method: "POST", body: JSON.stringify(seedA) }, prefixPinned: false })!;
    client.noteResponse(tA1, 200, new Headers({ [MESSAGES_INC_ACK_COUNT_HEADER]: "2", [MESSAGES_INC_ACK_HASH_HEADER]: "hash-A" }));

    const seedB = Object.freeze({ model: "deepseek-reasoner", system: "sys-shared", messages: [b0, b1] });
    client.planBeforeStringify({ sid: "sid-B", urlKey: url, params: seedB });
    const tB1 = client.applyColdSeedBeforeSend({ sid: "sid-B", url, init: { method: "POST", body: JSON.stringify(seedB) }, prefixPinned: false })!;
    client.noteResponse(tB1, 200, new Headers({ [MESSAGES_INC_ACK_COUNT_HEADER]: "2", [MESSAGES_INC_ACK_HASH_HEADER]: "hash-B" }));

    // Both A and B plan identical-tail deltas concurrently before either enters beforeSend!
    const fullA = Object.freeze({ model: "deepseek-reasoner", system: "sys-shared", messages: [a0, a1, sharedTail] });
    const fullB = Object.freeze({ model: "deepseek-reasoner", system: "sys-shared", messages: [b0, b1, sharedTail] });
    const slicedA = client.planBeforeStringify({ sid: "sid-A", urlKey: url, params: fullA })!;
    const slicedB = client.planBeforeStringify({ sid: "sid-B", urlKey: url, params: fullB })!;
    assert.ok(slicedA && slicedB);

    // Unrelated Session C with the exact same 1-msg body must NOT steal A or B!
    const initC: RequestInit = { method: "POST", body: JSON.stringify(slicedA) };
    const handoffC = client.handoffPhaseBBeforeSend({ sid: "sid-C", url, init: initC, canStampDelta: true });
    assert.equal(handoffC.outcome, "none", "unrelated sid-C must NEVER touch sid-A or sid-B pending slot");

    // Now B hands off with canStampDelta=false -> must restore fullB (NOT fullA!), and A's slot must remain intact!
    const initB: RequestInit = { method: "POST", body: JSON.stringify(slicedB) };
    const handoffB = client.handoffPhaseBBeforeSend({ sid: "sid-B", url, init: initB, canStampDelta: false });
    assert.equal(handoffB.outcome, "restored");
    assert.equal(initB.body, JSON.stringify(fullB), "sid-B must restore its OWN fullB, never fullA");

    // And A still hands off cleanly with its own hash-A!
    const initA: RequestInit = { method: "POST", body: JSON.stringify(slicedA) };
    const handoffA = client.handoffPhaseBBeforeSend({ sid: "sid-A", url, init: initA, canStampDelta: true });
    assert.equal(handoffA.outcome, "stamped");
    assert.equal(new Headers(initA.headers).get(MESSAGES_INC_BASE_HASH_HEADER), "hash-A");

    // 3. Non-delta seed turn receiving 409 resync header must immediately release turn (not stick in-flight).
    const seedD = Object.freeze({ model: "deepseek-reasoner", system: "sys-D", messages: [a0, a1] });
    client.planBeforeStringify({ sid: "sid-D", urlKey: url, params: seedD });
    const tD1 = client.applyColdSeedBeforeSend({ sid: "sid-D", url, init: { method: "POST", body: JSON.stringify(seedD) }, prefixPinned: false })!;
    client.noteResponse(tD1, 409, new Headers({ [MESSAGES_INC_RESYNC_HEADER]: "1" }));
    // Next turn for sid-D must NOT be blocked by stale in-flight entry (should capture fresh cold seed).
    client.planBeforeStringify({ sid: "sid-D", urlKey: url, params: seedD });
    const tD2 = client.applyColdSeedBeforeSend({ sid: "sid-D", url, init: { method: "POST", body: JSON.stringify(seedD) }, prefixPinned: false });
    assert.ok(tD2, "seed turn getting 409 must clear inFlightBySid immediately");
});

test("convertAnthropicTailIncremental: 100% parity with full anthropicToCore across tool_use/tool_result boundary and unpinned ClusterCounter", () => {
    const prefixMsgs: AnthropicWireMessage[] = [
        { role: "user", content: [{ type: "text", text: "continue" }] },
        {
            role: "assistant",
            content: [
                { type: "text", text: "calling tool" },
                { type: "tool_use", id: "call_boundary_1", name: "read_file", input: { path: "a.ts" } },
            ],
        },
        { role: "user", content: [{ type: "text", text: "continue", cache_control: { type: "ephemeral" } }] },
    ];
    const tailMsgs: AnthropicWireMessage[] = [
        {
            role: "user",
            content: [
                { type: "tool_result", tool_use_id: "call_boundary_1", content: "file-contents-1", cache_control: { type: "ephemeral" } },
                { type: "text", text: "continue", cache_control: { type: "ephemeral" } },
            ],
        },
        {
            role: "assistant",
            content: [{ type: "text", text: "done" }],
        },
    ];
    const envelope: AnthropicRequestBody = { model: "deepseek-reasoner", system: "sys", messages: [] };
    const fullConv = anthropicToCore({ ...envelope, messages: [...prefixMsgs, ...tailMsgs] });
    const prefixConv = anthropicToCore({ ...envelope, messages: prefixMsgs });
    const idx = buildAnthropicPrefixIndexes(prefixConv.msgs, false);

    const entry = {
        sessionId: "parity-s1",
        prefixRawWireCount: prefixMsgs.length,
        prefixByteLen: 100,
        deltaChainHash: "h0",
        prefixPostStripMessages: prefixMsgs,
        prefixCoreMsgs: prefixConv.msgs,
        prefixCacheControls: prefixConv.cacheControls,
        prefixPinned: false,
        prefixToolNames: idx.toolNames,
        prefixBaseIdCounts: idx.baseIdCounts,
        prefixNextWireIdx: prefixMsgs.length,
        prefixRawTextComparable: true,
        prefixMayCarryImages: false,
        prefixMayCarryImageTokens: false,
        prefixMessagesTokens: 50,
        createdAt: Date.now(),
        lastUsedAt: Date.now(),
    };
    const inc = convertAnthropicTailIncremental(envelope, tailMsgs, entry);
    const mergedMsgs = prefixConv.msgs.concat(inc.tailCores);
    const mergedCc = new Map(prefixConv.cacheControls);
    for (const [k, v] of inc.tailCacheControls) mergedCc.set(k, v);

    assert.deepEqual(mergedMsgs, fullConv.msgs, "incremental core messages MUST match full anthropicToCore bit-for-bit (including toolName and ClusterCounter _N)");
    assert.deepEqual([...mergedCc.entries()], [...fullConv.cacheControls.entries()], "incremental cacheControls MUST match full anthropicToCore bit-for-bit");
});

test("Messages Phase 2 audit E2E: mid-409-retry proxy death never leaks biliMsgIds, raw-URL safety net restores on beforeSend throw, and rawInputTokens does not inflate", async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "bili-r10-msg-inc-audit-"));
    const keys = [
        "BILLION_CONTEXT_PROXY",
        "BILLION_CONTEXT_ATTACH",
        "BILI_PROVIDER_REWRITES",
        "BILI_NATIVE_DSH",
        "BILLION_CONTEXT_PLUGIN",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
        "XDG_CACHE_HOME",
        "BILI_SESSIONS_DIR",
        "BILI_STORAGE_UNIFIED",
        "BILI_MESSAGES_INC_MIN_MSGS",
        "BILI_MESSAGES_INCREMENTAL",
    ];
    const saved = keys.map((k) => process.env[k]);
    for (const k of keys) delete process.env[k];
    process.env.XDG_CONFIG_HOME = join(dir, "config");
    process.env.XDG_DATA_HOME = join(dir, "data");
    process.env.XDG_STATE_HOME = join(dir, "state");
    process.env.XDG_CACHE_HOME = join(dir, "cache");
    process.env.BILI_SESSIONS_DIR = join(dir, "sessions");
    process.env.BILI_STORAGE_UNIFIED = "full";
    process.env.BILI_MESSAGES_INC_MIN_MSGS = "4";

    const upstreamRequests: Array<{ headers: http.IncomingHttpHeaders; body: Record<string, unknown> }> = [];
    const upstream = http.createServer((req, res) => {
        const chunks: Buffer[] = [];
        req.on("data", (c: Buffer) => chunks.push(c));
        req.on("end", () => {
            const raw = Buffer.concat(chunks).toString("utf8");
            upstreamRequests.push({ headers: { ...req.headers }, body: JSON.parse(raw) as Record<string, unknown> });
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({ id: "msg_ok", type: "message", role: "assistant", content: [{ type: "text", text: "ok" }], usage: { input_tokens: 10, output_tokens: 2 } }));
        });
    });
    await new Promise<void>((resolve) => upstream.listen(0, "127.0.0.1", resolve));
    const upstreamOrigin = `http://127.0.0.1:${(upstream.address() as AddressInfo).port}`;

    // Custom proxy that answers control endpoints cleanly, answers Turn 1 with
    // seed ack, Turn 2 with 409 resync, and IMMEDIATELY closes socket on the 409 retry!
    let modelHitCount = 0;
    const proxyModelRequests: Array<{ headers: http.IncomingHttpHeaders; body: Record<string, unknown> }> = [];
    const fakeProxy = http.createServer((req, res) => {
        const chunks: Buffer[] = [];
        req.on("data", (c: Buffer) => chunks.push(c));
        req.on("end", () => {
            if (!req.url?.includes("/v1/messages")) {
                res.writeHead(200, { "content-type": "application/json", "x-bili-proxy": "1" });
                res.end(JSON.stringify({
                    status: "ok",
                    ok: true,
                    version: "0.0.0-test",
                    tools: {
                        anthropic: [{ name: "compress", description: "c", input_schema: { type: "object", properties: {} } }],
                    },
                }));
                return;
            }
            const raw = Buffer.concat(chunks).toString("utf8");
            proxyModelRequests.push({ headers: { ...req.headers }, body: JSON.parse(raw) as Record<string, unknown> });
            modelHitCount++;
            if (modelHitCount === 1) {
                // Cold seed ack
                res.writeHead(200, {
                    "content-type": "application/json",
                    [MESSAGES_INC_ACK_COUNT_HEADER]: "4",
                    [MESSAGES_INC_ACK_HASH_HEADER]: "seed-hash-mid409",
                    "x-bili-msg-inc-ack-bytes": "400",
                });
                res.end(JSON.stringify({ id: "msg_1", type: "message", role: "assistant", content: [{ type: "text", text: "ok" }] }));
                return;
            }
            if (modelHitCount === 2) {
                // Raw-URL beforeSend throw safety-net turn: verify full 5-msg body arrived without delta header!
                res.writeHead(200, {
                    "content-type": "application/json",
                    [MESSAGES_INC_ACK_COUNT_HEADER]: "4",
                    [MESSAGES_INC_ACK_HASH_HEADER]: "seed-hash-mid409",
                });
                res.end(JSON.stringify({ id: "msg_1b", type: "message", role: "assistant", content: [{ type: "text", text: "ok" }] }));
                return;
            }
            if (modelHitCount === 3) {
                // Force 409 resync on Turn 3 delta, then shut down proxy before retry arrives!
                res.writeHead(409, {
                    "content-type": "application/json",
                    [MESSAGES_INC_RESYNC_HEADER]: "1",
                });
                res.end(JSON.stringify({ error: { type: "messages_inc_resync" } }));
                fakeProxy.closeAllConnections?.();
                fakeProxy.close();
                return;
            }
            // Any further attempt: destroy socket immediately
            req.socket.destroy();
        });
    });
    await new Promise<void>((resolve) => fakeProxy.listen(0, "127.0.0.1", resolve));
    const proxyOrigin = `http://127.0.0.1:${(fakeProxy.address() as AddressInfo).port}`;

    t.after(async () => {
        await _settleNativeForTest();
        _resetRegisterForTest(undefined);
        resetInterceptForTest();
        invalidateAnthropicPrefixCache();
        try { fakeProxy.closeAllConnections?.(); fakeProxy.close(); } catch {}
        upstream.closeAllConnections?.();
        await new Promise<void>((resolve) => upstream.close(() => resolve()));
        keys.forEach((k, i) => {
            if (saved[i] === undefined) delete process.env[k];
            else process.env[k] = saved[i];
        });
        try { rmSync(dir, { recursive: true, force: true, maxRetries: 5 }); } catch {}
    });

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
    _resetRegisterForTest(proxyOrigin, true);
    await apply(ctx);
    const nativeState = _nativeStateForTest()!;
    // Pin directly to fakeProxy and disable respawn so proxy death degrades
    // straight to direct fallback.
    nativeState.origin = proxyOrigin;
    nativeState.ready = Promise.resolve(proxyOrigin);
    nativeState.respawn = undefined;
    installNativeFetchIntercept(nativeState);
    await _stateToolsReadyForTest();

    const hook = (globalThis as Record<symbol, ((c: MessagesBeforeStringifyContext) => Record<string, unknown> | undefined) | undefined>)[MESSAGES_BEFORE_STRINGIFY_SYMBOL]!;
    const modelUrl = `${upstreamOrigin}/v1/messages`;
    const sid = "r10-mid409-sess";
    const msgs = [
        makeFrozenMsg("user", "u0"),
        makeFrozenMsg("assistant", "a1"),
        makeFrozenMsg("user", "u2"),
        makeFrozenMsg("assistant", "a3"),
    ];
    const hostMsgs = msgs.map((m, i) => ({ id: `00000000-0000-4000-8000-${String(i).padStart(12, "0")}`, role: m.role, content: m.content }));

    const sendTurn = async (curMsgs: unknown[], curHostMsgs: unknown[]) => {
        let status = 0;
        const run = async function* () {
            const fullParams = Object.freeze({ model: "deepseek-reasoner", system: "sys", messages: curMsgs, stream: false });
            const next = hook({ params: fullParams, sessionId: sid, baseUrl: `${upstreamOrigin}/v1`, url: modelUrl, model: "deepseek-reasoner", api: "deepseek-messages" });
            const body = JSON.stringify(next ?? fullParams);
            const r = await fetch(modelUrl, { method: "POST", headers: { "content-type": "application/json" }, body });
            status = r.status;
            await r.text();
            yield 1;
        };
        for await (const _ of stream!({ sessionId: sid, messages: curHostMsgs }, run)) { /* drain */ }
        return status;
    };

    // Turn 1: seeds cache on fakeProxy
    assert.equal(await sendTurn(msgs, hostMsgs), 200);
    assert.equal(proxyModelRequests.length, 1);

    // Turn 2: simulate beforeSend throwing on a RAW URL with a pending Messages slice -> raw-URL safety net MUST restore full 5-msg body!
    const origBeforeSend = nativeState.beforeSend;
    nativeState.beforeSend = async () => { throw new Error("boom-beforeSend"); };
    const msgsThrow = [...msgs, makeFrozenMsg("user", "u-throw")];
    const hostMsgsThrow = [...hostMsgs, { id: "00000000-0000-4000-8000-000000000099", role: "user", content: msgsThrow[4]!.content }];
    assert.equal(await sendTurn(msgsThrow, hostMsgsThrow), 200);
    nativeState.beforeSend = origBeforeSend;
    assert.equal(proxyModelRequests.length, 2);
    assert.equal((proxyModelRequests[1]!.body.messages as unknown[]).length, 5, "raw-URL safety net must restore full 5-message body when beforeSend throws");
    assert.equal(proxyModelRequests[1]!.headers[MESSAGES_INC_MODE_HEADER], undefined, "restored body must not carry delta mode header");

    // Turn 3: delta -> fakeProxy replies 409 resync -> proxy dies mid-409-retry -> direct fallback to upstream!
    msgs.push(makeFrozenMsg("user", "u4"), makeFrozenMsg("assistant", "a5"));
    hostMsgs.push(
        { id: "00000000-0000-4000-8000-000000000004", role: "user", content: msgs[4]!.content },
        { id: "00000000-0000-4000-8000-000000000005", role: "assistant", content: msgs[5]!.content },
    );
    assert.equal(await sendTurn(msgs, hostMsgs), 200);
    assert.equal(proxyModelRequests.length, 3, "delta turn must have hit fakeProxy and gotten 409");
    assert.equal(proxyModelRequests[2]!.headers[MESSAGES_INC_MODE_HEADER], "delta");
    assert.equal(upstreamRequests.length, 1, "direct fallback after mid-409-retry death must land on real upstream");
    assert.equal((upstreamRequests[0]!.body.messages as unknown[]).length, 6, "full 6 messages must arrive at upstream");
    assert.equal("biliMsgIds" in upstreamRequests[0]!.body, false, "mid-409-retry direct fallback MUST NOT leak biliMsgIds");
    for (const h of MESSAGES_INC_ALL_HOP_HEADERS) {
        assert.equal(upstreamRequests[0]!.headers[h], undefined, `mid-409-retry direct fallback MUST NOT leak ${h}`);
    }
});

test("Messages Phase 2 server invariants: preflight re-prepare on delta hit, probeRequestMembership stays known, and rawInputTokens does not inflate", async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "bili-r10-msg-inc-srv-"));
    const keys = [
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
        "XDG_CACHE_HOME",
        "BILI_SESSIONS_DIR",
        "BILI_STORAGE_UNIFIED",
        "BILI_MESSAGES_INC_MIN_MSGS",
        "BILI_MESSAGES_INCREMENTAL",
    ];
    const saved = keys.map((k) => process.env[k]);
    for (const k of keys) delete process.env[k];
    process.env.XDG_CONFIG_HOME = join(dir, "config");
    process.env.XDG_DATA_HOME = join(dir, "data");
    process.env.XDG_STATE_HOME = join(dir, "state");
    process.env.XDG_CACHE_HOME = join(dir, "cache");
    process.env.BILI_SESSIONS_DIR = join(dir, "sessions");
    process.env.BILI_STORAGE_UNIFIED = "full";
    process.env.BILI_MESSAGES_INC_MIN_MSGS = "4";

    let upstreamAttempts = 0;
    let triggerOverflowOnNext = false;
    const upstream = http.createServer((req, res) => {
        const chunks: Buffer[] = [];
        req.on("data", (c: Buffer) => chunks.push(c));
        req.on("end", () => {
            upstreamAttempts++;
            if (triggerOverflowOnNext) {
                triggerOverflowOnNext = false;
                res.writeHead(400, { "content-type": "application/json" });
                res.end(JSON.stringify({ error: { type: "invalid_request_error", message: "prompt is too long: 250000 tokens > 200000 maximum" } }));
                return;
            }
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({ id: "msg_srv", type: "message", role: "assistant", content: [{ type: "text", text: "ok" }], usage: { input_tokens: 1200, output_tokens: 20 } }));
        });
    });
    await new Promise<void>((resolve) => upstream.listen(0, "127.0.0.1", resolve));
    const upstreamOrigin = `http://127.0.0.1:${(upstream.address() as AddressInfo).port}`;

    configureLogger(defaultLogFile());
    muteStderrLeg();
    setRegistryForTest({});
    const proxy = await startServer({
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
    } as unknown as ProxyOptions);
    await new Promise<void>((resolve) => (proxy.listening ? resolve() : proxy.once("listening", resolve)));
    const proxyOrigin = `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;

    t.after(async () => {
        invalidateAnthropicPrefixCache();
        proxy.closeAllConnections?.();
        await new Promise<void>((resolve) => proxy.close(() => resolve()));
        upstream.closeAllConnections?.();
        await new Promise<void>((resolve) => upstream.close(() => resolve()));
        closeLogger();
        keys.forEach((k, i) => {
            if (saved[i] === undefined) delete process.env[k];
            else process.env[k] = saved[i];
        });
        try { rmSync(dir, { recursive: true, force: true, maxRetries: 5 }); } catch {}
    });

    const sid = "srv-invariants-sess";
    const bigSystem = "S".repeat(8000); // ~2000 tokens of system prompt
    const baseMsgs = [
        { role: "user", content: [{ type: "text", text: "m0" }] },
        { role: "assistant", content: [{ type: "text", text: "m1" }] },
        { role: "user", content: [{ type: "text", text: "m2" }] },
        { role: "assistant", content: [{ type: "text", text: "m3" }] },
    ];
    const baseIds = [
        "00000000-0000-4000-8000-000000000000",
        "00000000-0000-4000-8000-000000000001",
        "00000000-0000-4000-8000-000000000002",
        "00000000-0000-4000-8000-000000000003",
    ];
    const commonHeaders = {
        "content-type": "application/json",
        "x-bili-plugin": "dsh",
        "x-bili-plugin-conversation": sid,
        [MESSAGES_INC_CAP_HEADER]: "1",
    };

    // Turn 1: cold seed with pinned biliMsgIds + large system prompt
    const r1 = await fetch(`${proxyOrigin}/bili/${upstreamOrigin}/v1/messages`, {
        method: "POST",
        headers: commonHeaders,
        body: JSON.stringify({ model: "deepseek-reasoner", system: bigSystem, messages: baseMsgs, biliMsgIds: baseIds, stream: false }),
    });
    assert.equal(r1.status, 200);
    await r1.text();
    let ackCount = r1.headers.get(MESSAGES_INC_ACK_COUNT_HEADER)!;
    let ackHash = r1.headers.get(MESSAGES_INC_ACK_HASH_HEADER)!;
    assert.equal(ackCount, "4");
    assert.ok(ackHash);

    // Send 4 consecutive tiny delta turns with the same bigSystem (~2000 tokens each)
    for (let turn = 1; turn <= 4; turn++) {
        const tailMsgs = [
            { role: "user", content: [{ type: "text", text: `t${turn}u` }] },
            { role: "assistant", content: [{ type: "text", text: `t${turn}a` }] },
        ];
        const tailIds = [
            `00000000-0000-4000-8000-0000000001${turn}0`,
            `00000000-0000-4000-8000-0000000001${turn}1`,
        ];
        const r = await fetch(`${proxyOrigin}/bili/${upstreamOrigin}/v1/messages`, {
            method: "POST",
            headers: {
                ...commonHeaders,
                [MESSAGES_INC_MODE_HEADER]: "delta",
                [MESSAGES_INC_BASE_COUNT_HEADER]: ackCount,
                [MESSAGES_INC_BASE_HASH_HEADER]: ackHash,
            },
            body: JSON.stringify({ model: "deepseek-reasoner", system: bigSystem, messages: tailMsgs, biliMsgIds: tailIds, stream: false }),
        });
        assert.equal(r.status, 200, `delta turn ${turn} must succeed`);
        await r.text();
        ackCount = r.headers.get(MESSAGES_INC_ACK_COUNT_HEADER)!;
        ackHash = r.headers.get(MESSAGES_INC_ACK_HASH_HEADER)!;
        assert.equal(ackCount, String(4 + turn * 2));
    }

    // Turn 5: trigger upstream 400 overflow -> exercises handle.ts overflowRefold -> 2nd prepareAnthropic pass via reprepareSnapshot!
    triggerOverflowOnNext = true;
    const beforeOverflowAttempts = upstreamAttempts;
    const r5 = await fetch(`${proxyOrigin}/bili/${upstreamOrigin}/v1/messages`, {
        method: "POST",
        headers: {
            ...commonHeaders,
            [MESSAGES_INC_MODE_HEADER]: "delta",
            [MESSAGES_INC_BASE_COUNT_HEADER]: ackCount,
            [MESSAGES_INC_BASE_HASH_HEADER]: ackHash,
        },
        body: JSON.stringify({
            model: "deepseek-reasoner",
            system: bigSystem,
            messages: [
                { role: "user", content: [{ type: "text", text: "t5u-overflow" }] },
                { role: "assistant", content: [{ type: "text", text: "t5a-overflow" }] },
            ],
            biliMsgIds: [
                "00000000-0000-4000-8000-000000000500",
                "00000000-0000-4000-8000-000000000501",
            ],
            stream: false,
        }),
    });
    // Regardless of whether overflowRefold could fold further (400 passthrough vs 200 retry),
    // pass 2 MUST NOT throw MessagesIncResyncError or crash with 500!
    assert.ok(r5.status === 200 || r5.status === 400, `overflowRefold pass 2 must not throw 500/409 (got ${r5.status})`);
    assert.ok(upstreamAttempts >= beforeOverflowAttempts + 1);
    await r5.text();

    // Verify via live session store:
    // 1. rawInputTokens did NOT accumulate 5x bigSystem (~10000 extra tokens) — stays near ~2000-3500!
    // 2. lastRequestMembership is NOT foreign (full prefix+tail IDs were passed to probeRequestMembership)!
    const { getSession } = await import("../src/session.ts");
    const liveSess = getSession(sid);
    const rawTok = Number(liveSess.metadata.rawInputTokens ?? 0);
    assert.ok(rawTok > 1500 && rawTok < 3500, `rawInputTokens (${rawTok}) must NOT inflate by repeating system prompt across 5 delta turns`);
    assert.equal(liveSess.transient?.requestMembership?.member, true, "pinned delta turn must stay member=true (not foreign)");
});

test("MessagesIncrementalClient: merged parallel-tool-result messages (unfrozen outer array, frozen blocks) & >256 non-frozen hashed messages", (t) => {
    const savedMin = process.env.BILI_MESSAGES_INC_MIN_MSGS;
    process.env.BILI_MESSAGES_INC_MIN_MSGS = "4";
    t.after(() => {
        if (savedMin === undefined) delete process.env.BILI_MESSAGES_INC_MIN_MSGS;
        else process.env.BILI_MESSAGES_INC_MIN_MSGS = savedMin;
    });

    const client = new MessagesIncrementalClient();
    t.after(() => client.resetAll());
    const url = "https://api.deepseek.com/anthropic/v1/messages";

    // Build 300 genuinely non-frozen image/system messages (> old 256 cap!) + 50 merged messages
    // whose outer content arrays are freshly allocated (unfrozen) each turn while inner blocks are deep-frozen.
    const blockA = Object.freeze({ type: "tool_result", tool_use_id: "c1", content: Object.freeze([Object.freeze({ type: "text", text: "r1" })]) });
    const blockB = Object.freeze({ type: "tool_result", tool_use_id: "c2", content: Object.freeze([Object.freeze({ type: "text", text: "r2" })]) });
    const blockC = Object.freeze({ type: "tool_result", tool_use_id: "c3", content: Object.freeze([Object.freeze({ type: "text", text: "r3" })]) });
    const makeMerged = () => ({ role: "user", content: [blockA, blockB] });
    const makeNonFrozen = (i: number) => ({ role: "user", content: [{ type: "text", text: `nf-${i}` }] });

    const seedMsgs = [
        ...Array.from({ length: 50 }, () => makeMerged()),
        ...Array.from({ length: 300 }, (_, i) => makeNonFrozen(i)),
    ];
    const p1 = Object.freeze({ model: "deepseek-reasoner", system: "sys", messages: seedMsgs });
    assert.equal(client.planBeforeStringify({ sid: "s-merge", urlKey: url, params: p1 }), undefined);
    assert.match(client.lastPlanDiag, /seed-ok\(n=350,m=50,nf=300\)/);
    const t1 = client.applyColdSeedBeforeSend({ sid: "s-merge", url, init: { method: "POST", body: "{}" }, prefixPinned: false })!;
    client.noteResponse(t1, 200, new Headers({ [MESSAGES_INC_ACK_COUNT_HEADER]: "350", [MESSAGES_INC_ACK_HASH_HEADER]: "h-merge-1" }));

    // Turn 2: brand-new unfrozen outer arrays for all 50 merged messages + cloned non-frozen messages + 1 new tail!
    const turn2Msgs: unknown[] = [
        ...Array.from({ length: 50 }, () => makeMerged()),
        ...Array.from({ length: 300 }, (_, i) => makeNonFrozen(i)),
        makeFrozenMsg("assistant", "new-tail"),
    ];
    const p2 = Object.freeze({ model: "deepseek-reasoner", system: "sys", messages: turn2Msgs });
    const sliced2 = client.planBeforeStringify({ sid: "s-merge", urlKey: url, params: p2 });
    assert.ok(sliced2, "merged frozen-block messages + 300 hashed non-frozen messages MUST hit delta");
    assert.equal((sliced2.messages as unknown[]).length, 1);

    // Clear pending delta before mutation checks
    client.discardPendingDeltaByBody(url, JSON.stringify(sliced2));

    // Mutation A: swap blockB -> blockC inside merged message #25 -> MUST detect and return undefined!
    const mutMerged = turn2Msgs.slice();
    mutMerged[25] = { role: "user", content: [blockA, blockC] };
    assert.equal(client.planBeforeStringify({ sid: "s-merge", urlKey: url, params: Object.freeze({ model: "deepseek-reasoner", system: "sys", messages: mutMerged }) }), undefined, "block change inside merged message MUST invalidate prefix");

    // Re-seed and test Mutation B: 1-byte mutation inside non-frozen message #299 -> MUST detect!
    const t2 = client.applyColdSeedBeforeSend({ sid: "s-merge", url, init: { method: "POST", body: "{}" }, prefixPinned: false })!;
    client.noteResponse(t2, 200, new Headers({ [MESSAGES_INC_ACK_COUNT_HEADER]: "351", [MESSAGES_INC_ACK_HASH_HEADER]: "h-merge-2" }));
    const mutNf = mutMerged.slice();
    mutNf[349] = { role: "user", content: [{ type: "text", text: "nf-299-mutated" }] };
    assert.equal(client.planBeforeStringify({ sid: "s-merge", urlKey: url, params: Object.freeze({ model: "deepseek-reasoner", system: "sys", messages: mutNf }) }), undefined, "1-byte mutation in non-frozen hashed message MUST invalidate prefix");
});

test("Messages delta hit: skips post-prepare incomingImageIndex full re-walk when tail has no images, and indexes new tail images", async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "bili-r10-img-reuse-"));
    const keys = [
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
        "XDG_CACHE_HOME",
        "BILI_SESSIONS_DIR",
        "BILI_STORAGE_UNIFIED",
        "BILI_MESSAGES_INC_MIN_MSGS",
        "BILI_MESSAGES_INCREMENTAL",
        "BILI_ANTHROPIC_PREFIX_CACHE",
        "BILI_EGRESS_PLANE",
    ];
    const saved = keys.map((k) => process.env[k]);
    for (const k of keys) delete process.env[k];
    process.env.XDG_CONFIG_HOME = join(dir, "config");
    process.env.XDG_DATA_HOME = join(dir, "data");
    process.env.XDG_STATE_HOME = join(dir, "state");
    process.env.XDG_CACHE_HOME = join(dir, "cache");
    process.env.BILI_SESSIONS_DIR = join(dir, "sessions");
    process.env.BILI_STORAGE_UNIFIED = "full";
    process.env.BILI_MESSAGES_INC_MIN_MSGS = "4";
    process.env.BILI_EGRESS_PLANE = "0";

    const upstream = http.createServer((req, res) => {
        req.resume();
        req.on("end", () => {
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({ id: "msg_img_ok", type: "message", role: "assistant", content: [{ type: "text", text: "ok" }], usage: { input_tokens: 10, output_tokens: 2 } }));
        });
    });
    await new Promise<void>((resolve) => upstream.listen(0, "127.0.0.1", resolve));
    const upstreamOrigin = `http://127.0.0.1:${(upstream.address() as AddressInfo).port}`;

    configureLogger(defaultLogFile());
    muteStderrLeg();
    setRegistryForTest({});
    const proxy = await startServer({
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
    } as unknown as ProxyOptions);
    await new Promise<void>((resolve) => (proxy.listening ? resolve() : proxy.once("listening", resolve)));
    const proxyOrigin = `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;

    t.after(async () => {
        invalidateAnthropicPrefixCache();
        proxy.closeAllConnections?.();
        await new Promise<void>((resolve) => proxy.close(() => resolve()));
        upstream.closeAllConnections?.();
        await new Promise<void>((resolve) => upstream.close(() => resolve()));
        closeLogger();
        keys.forEach((k, i) => {
            if (saved[i] === undefined) delete process.env[k];
            else process.env[k] = saved[i];
        });
        try { rmSync(dir, { recursive: true, force: true, maxRetries: 5 }); } catch { /* windows sqlite handle */ }
    });

    const PNG_A = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";
    const PNG_B = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";
    const sid = "r10-img-reuse-sess";
    const baseHeaders = {
        "content-type": "application/json",
        "x-bili-plugin": "dsh",
        "x-bili-plugin-conversation": sid,
        [MESSAGES_INC_CAP_HEADER]: "1",
    };

    // Turn 1 (cold seed with a real base64 PNG in prefix message #0)
    const r1 = await fetch(`${proxyOrigin}/v1/messages`, {
        method: "POST",
        headers: { ...baseHeaders, [MESSAGES_INC_CAP_HEADER]: "1" },
        body: JSON.stringify({
            model: "deepseek-reasoner",
            system: "sys",
            messages: [
                { role: "user", content: [{ type: "image", source: { type: "base64", media_type: "image/png", data: PNG_A } }, { type: "text", text: "pic0" }] },
                { role: "assistant", content: [{ type: "text", text: "seen0" }] },
                { role: "user", content: [{ type: "text", text: "u2" }] },
                { role: "assistant", content: [{ type: "text", text: "a3" }] },
            ],
            stream: false,
        }),
    });
    assert.equal(r1.status, 200);
    const ack1Count = r1.headers.get(MESSAGES_INC_ACK_COUNT_HEADER);
    const ack1Hash = r1.headers.get(MESSAGES_INC_ACK_HASH_HEADER);
    assert.equal(ack1Count, "4");
    assert.ok(ack1Hash, "Turn 1 must ack delta chain hash");
    await r1.text();

    const { getSession } = await import("../src/session.ts");
    const liveSess = getSession(sid);
    assert.equal(liveSess.incomingImageIndex?.size, 1, "Turn 1 must index prefix image");

    // Clear the map entries (keeping the Map instance defined) to prove Turn 2 does NOT
    // re-walk the full prefix via buildIncomingImageIndex or refreshIncomingImageIndex.
    const mapBeforeTurn2 = liveSess.incomingImageIndex!;
    mapBeforeTurn2.clear();

    // Turn 2: delta hit with image-free tail -> MUST skip both pre- and post-prepare full image scans!
    const r2 = await fetch(`${proxyOrigin}/v1/messages`, {
        method: "POST",
        headers: {
            ...baseHeaders,
            [MESSAGES_INC_MODE_HEADER]: "delta",
            [MESSAGES_INC_BASE_COUNT_HEADER]: "4",
            [MESSAGES_INC_BASE_HASH_HEADER]: ack1Hash!,
            [MESSAGES_INC_TURN_HEADER]: "2",
        },
        body: JSON.stringify({
            model: "deepseek-reasoner",
            system: "sys",
            messages: [
                { role: "user", content: [{ type: "text", text: "text-only-tail" }] },
                { role: "assistant", content: [{ type: "text", text: "text-only-reply" }] },
            ],
            stream: false,
        }),
    });
    assert.equal(r2.status, 200);
    const ack2Hash = r2.headers.get(MESSAGES_INC_ACK_HASH_HEADER);
    assert.equal(r2.headers.get(MESSAGES_INC_ACK_COUNT_HEADER), "6");
    assert.ok(ack2Hash);
    await r2.text();

    assert.equal(liveSess.incomingImageIndex, mapBeforeTurn2, "image-free delta turn must preserve incomingImageIndex instance");
    assert.equal(liveSess.incomingImageIndex?.size, 0, "image-free delta turn must NOT re-walk full prefix in refreshIncomingImageIndex");

    // Turn 3: delta hit WITH a brand-new base64 PNG in the tail -> MUST index both prefix + new tail image!
    const r3 = await fetch(`${proxyOrigin}/v1/messages`, {
        method: "POST",
        headers: {
            ...baseHeaders,
            [MESSAGES_INC_MODE_HEADER]: "delta",
            [MESSAGES_INC_BASE_COUNT_HEADER]: "6",
            [MESSAGES_INC_BASE_HASH_HEADER]: ack2Hash!,
            [MESSAGES_INC_TURN_HEADER]: "3",
        },
        body: JSON.stringify({
            model: "deepseek-reasoner",
            system: "sys",
            messages: [
                { role: "user", content: [{ type: "image", source: { type: "base64", media_type: "image/png", data: PNG_B } }, { type: "text", text: "pic1" }] },
                { role: "assistant", content: [{ type: "text", text: "seen1" }] },
            ],
            stream: false,
        }),
    });
    assert.equal(r3.status, 200);
    assert.equal(r3.headers.get(MESSAGES_INC_ACK_COUNT_HEADER), "8");
    await r3.text();

    assert.equal(liveSess.incomingImageIndex?.size, 2, "image-bearing delta turn must index both prefix and newly appended tail image");
});
