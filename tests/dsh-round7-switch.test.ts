import { strict as assert } from "node:assert";
import { once } from "node:events";
import type { ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import test from "node:test";
import { defaultConfig } from "acp-kernel";
import { withFetchTransport } from "../src/fetch-transport.ts";
import { _setStoreForTest, getStore, SessionStore } from "../src/persist.ts";
import { _setForTest as setRegistryForTest } from "../src/registry.ts";
import { startServer } from "../src/server.ts";
import { _resetSessionsForTest } from "../src/session.ts";

test("DSH Responses ↔ Messages commits once before a billable fetch only on a switch", async (t) => {
    const events: string[] = [];
    const old = getStore();
    const store = new SessionStore({ enabled: false });
    let cancel: ServerResponse | undefined;
    store.ingestRowsNow = () => {
        events.push("commit");
        cancel?.destroy();
    };
    Object.defineProperty(store, "hasShadow", { get: () => true });
    _setStoreForTest(store);
    setRegistryForTest({});
    t.after(() => {
        _resetSessionsForTest();
        _setStoreForTest(old);
    });
    const upstream = "http://127.0.0.1:1";
    const server = await withFetchTransport(async (url) => {
        events.push("fetch");
        const usage = { input_tokens: 20, output_tokens: 2 };
        return Response.json(url.endsWith("/messages") ? {
            id: "msg_test", type: "message", role: "assistant", content: [{ type: "text", text: "ok" }],
            stop_reason: "end_turn", usage,
        } : { id: "resp_test", status: "completed", output: [], usage });
    }, () => startServer({
        host: "127.0.0.1", port: 0, upstream, routes: { [upstream]: {} },
        modelContextLimit: 200_000, kernelConfig: defaultConfig(200_000),
        compress: { injectTool: false, injectNudge: false }, promptCache: { routing: "auto" },
        sessionHeader: "x-acp-session", log: false, debug: false, passthrough: false,
        autoUpdate: false, compat: { roles: {} }, streamErrorShape: "protocol", passthroughSource: null,
        autoRestartOnUpdate: false, updateTag: "latest", advisoryCheck: false, releaseNotesCheck: false,
        mitm: { enabled: false, domains: [] },
    }));
    t.after(() => { server.close(); });
    if (!server.listening) await once(server, "listening");
    const base = "http://127.0.0.1:" + (server.address() as AddressInfo).port;
    const turn = async (agent: string, lane: "messages" | "responses") => {
        events.length = 0;
        const message = { role: "user", content: "history" };
        const shape = lane === "messages" ? { max_tokens: 1024, messages: [message] }
            : { max_output_tokens: 1024, input: [{ type: "message", ...message }] };
        const response = await fetch(base + "/v1/" + lane, {
            method: "POST", signal: AbortSignal.timeout(10000),
            headers: { "content-type": "application/json", "x-acp-session": "switch-" + agent, "x-bili-plugin": agent },
            body: JSON.stringify({ model: "test", stream: false, ...shape }),
        });
        const body = await response.text();
        assert.equal(response.status, 200, body);
        return [...events];
    };
    const overlap = ["fetch", "commit"];
    assert.deepEqual(await turn("dsh", "responses"), overlap);
    assert.deepEqual(await turn("dsh", "messages"), ["commit", "fetch"]);
    assert.deepEqual(await turn("dsh", "messages"), overlap);
    assert.deepEqual(await turn("dsh", "responses"), ["commit", "fetch"]);
    assert.deepEqual(await turn("opencode", "responses"), overlap);
    assert.deepEqual(await turn("opencode", "messages"), overlap);

    server.prependOnceListener("request", (_req, res) => { cancel = res; });
    await assert.rejects(turn("dsh", "messages"), /fetch failed/);
    await new Promise<void>(resolve => setImmediate(resolve));
    assert.deepEqual(events, ["commit"], "disconnect during the switch must not reach the provider");
});
