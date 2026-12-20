import { strict as assert } from "node:assert";
import { once } from "node:events";
import type { AddressInfo } from "node:net";
import test from "node:test";
import { createInitialState, defaultConfig } from "acp-kernel";
import { anthropicToCore, type AnthropicRequestBody } from "acp-kernel/wire";
import { withFetchTransport } from "../src/fetch-transport.ts";
import { buildIncomingImageIndex, projectAnthropicForPrepare, refreshIncomingImageIndex, type AnthropicImagePass } from "../src/image-restore.ts";
import { MARKER_INTEGRITY_NOTE } from "../src/marker/anchors.ts";
import { _setStoreForTest, getStore, SessionStore } from "../src/persist.ts";
import { _setForTest as setRegistryForTest } from "../src/registry.ts";
import { startServer } from "../src/server.ts";
import { _resetSessionsForTest } from "../src/session.ts";

const image = {
    type: "image", source: { type: "base64", media_type: "image/png",
        data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==" },
};
const thinking = { type: "thinking", thinking: "  signed\ntext ", signature: "test-signature" };
const body = () => ({
    model: "test", max_tokens: 2048, stream: false,
    messages: [
        { role: "user", content: [image, { type: "text", text: "one", cache_control: { type: "ephemeral" } }] },
        { role: "assistant", content: [thinking, { type: "text", text: "two" }] },
        { role: "user", content: [{ type: "text", text: "three" }] },
    ],
}) as AnthropicRequestBody;

test("Messages image projection is request-local, single-use and reindexes newly assigned refs", () => {
    const input = body();
    const state = createInitialState();
    const pass: AnthropicImagePass = {};
    const index = buildIncomingImageIndex(input, "anthropic", state, "dsh-r8", pass);
    assert.equal(index.size, 0);
    const entry = pass.projection;
    assert.ok(entry);
    const converted = projectAnthropicForPrepare(input, pass, true);
    assert.equal(converted, entry);
    assert.deepEqual(converted, anthropicToCore(input));
    assert.equal(pass.projection, undefined);
    assert.equal(pass.candidates?.length, 1);
    const raw = pass.candidates![0]!.rawId;
    state.messageRefs.byRaw[raw] = "m00001";
    const refreshed = refreshIncomingImageIndex(input, "anthropic", state, "dsh-r8", index, pass.candidates);
    assert.equal(refreshed.get("m00001")?.length, 1);
    assert.deepEqual(refreshed, refreshIncomingImageIndex(input, "anthropic", state, "dsh-r8", index));
    assert.notEqual(projectAnthropicForPrepare(input, pass, true), entry);
    const other: AnthropicImagePass = {};
    buildIncomingImageIndex(input, "anthropic", state, "dsh-r8", other);
    input.messages = [{ role: "user", content: "different history" }];
    assert.deepEqual(projectAnthropicForPrepare(input, other, false), anthropicToCore(input));
    assert.deepEqual(other.candidates, []);
});

test("DSH image requests preserve signed thinking and never replay stripped user or assistant text", async t => {
    const old = getStore();
    _setStoreForTest(new SessionStore({ enabled: false }));
    setRegistryForTest({});
    t.after(() => {
        _resetSessionsForTest();
        _setStoreForTest(old);
    });
    const upstream = "http://127.0.0.1:1";
    const forwarded: string[] = [];
    const server = await withFetchTransport(async (_url, opts) => {
        forwarded.push(String(opts.body));
        return Response.json({ id: "msg_test", type: "message", role: "assistant",
            content: [{ type: "text", text: "ok" }], stop_reason: "end_turn", usage: { input_tokens: 10, output_tokens: 2 } });
    }, () => startServer({
        host: "127.0.0.1", port: 0, upstream, routes: { [upstream]: {} },
        modelContextLimit: 200_000, kernelConfig: defaultConfig(200_000),
        compress: { injectTool: false, injectNudge: false }, promptCache: { routing: "auto" },
        sessionHeader: "x-acp-session", log: false, debug: false, passthrough: false, autoUpdate: false,
        compat: { roles: {} }, streamErrorShape: "protocol", passthroughSource: null, autoRestartOnUpdate: false,
        updateTag: "latest", advisoryCheck: false, releaseNotesCheck: false, mitm: { enabled: false, domains: [] },
    }));
    t.after(() => { server.close(); });
    if (!server.listening) await once(server, "listening");
    const url = "http://127.0.0.1:" + (server.address() as AddressInfo).port + "/v1/messages";
    for (const variant of ["clean", "assistant", "user"]) {
        const input = body();
        if (variant === "assistant") input.messages.unshift({ role: "assistant", content: "This is an efficiency nudge to compress early." + MARKER_INTEGRITY_NOTE });
        if (variant === "user") input.messages.unshift({ role: "user", content: "[acp-cache] grand ledger: 4.8% hit rate over 9 requests\n[/acp-cache]" });
        const res = await fetch(url, { method: "POST", body: JSON.stringify(input), signal: AbortSignal.timeout(10000),
            headers: { "content-type": "application/json", "x-bili-plugin": "dsh", "x-acp-session": "r8-" + variant } });
        assert.equal(res.status, 200, await res.text());
        const wire = forwarded.at(-1)!;
        assert.doesNotMatch(wire, /efficiency nudge|grand ledger/);
        assert.ok(wire.includes(image.source.data));
        const blocks = JSON.parse(wire).messages.flatMap((m: { content: unknown }) => m.content);
        assert.deepEqual(blocks.find((b: { type?: string }) => b.type === "thinking"), thinking);
    }
    assert.equal(forwarded.length, 3);
});
