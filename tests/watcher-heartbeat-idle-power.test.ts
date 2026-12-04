import { test } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { once } from "node:events";
import type { AddressInfo } from "node:net";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { defaultConfig } from "acp-kernel";
import type { ProxyOptions } from "../src/config.ts";
import { runOwnerHeartbeatWorker } from "../src/launcher.ts";
import { setLogCapture } from "../src/logger.ts";
import { planIngest } from "../src/storage/ingest.ts";
import { UnifiedStore } from "../src/storage/store.ts";
import { rmrf } from "./tmp-rm.ts";

test("owner heartbeat worker sends connection:close, adapts from heartbeatGraceMs, and resets on downgrade", async () => {
    const timestamps: number[] = [];
    const connHeaders: Array<string | undefined> = [];
    let advertiseGrace: number | undefined = 18_000;
    const srv = http.createServer((req, res) => {
        if (req.method === "POST" && req.url === "/__bili/watcher") {
            let body = "";
            req.on("data", (c) => { body += c; });
            req.on("end", () => {
                timestamps.push(Date.now());
                connHeaders.push(req.headers.connection);
                res.writeHead(200, { "content-type": "application/json" });
                res.end(JSON.stringify({
                    ok: true,
                    watchers: 1,
                    ...(advertiseGrace !== undefined ? { heartbeatGraceMs: advertiseGrace } : {}),
                }));
            });
            return;
        }
        res.writeHead(404);
        res.end();
    });
    srv.listen(0, "127.0.0.1");
    await once(srv, "listening");
    const port = (srv.address() as AddressInfo).port;
    const stop = runOwnerHeartbeatWorker(`http://127.0.0.1:${port}`, process.pid, 60);
    try {
        const deadline = Date.now() + 10_000;
        while (timestamps.length < 1 && Date.now() < deadline) {
            await new Promise((r) => setTimeout(r, 30));
        }
        assert.equal(timestamps.length, 1, "first heartbeat arrived");
        assert.equal(connHeaders[0]?.toLowerCase(), "close", "heartbeat uses connection:close to avoid delayed idle-FIN wakeup");
        await new Promise((r) => setTimeout(r, 450));
        assert.equal(timestamps.length, 1, "adapted 6000ms interval suppressed rapid 60ms follow-up beats");
    } finally {
        stop();
        srv.close();
        srv.closeAllConnections?.();
    }

    // Downgrade/reset case: server advertises 15_000ms (→ 5000ms) on beat 1? Too slow for unit test;
    // instead start with intervalMs=60, beat 1 omits grace (stays 60), beat 2 returns 15_000, wait:
    // test explicitly that when grace drops below 15_000 (or disappears), worker resets to intervalMs.
    let resetBeats = 0;
    advertiseGrace = undefined;
    const srv2 = http.createServer((req, res) => {
        if (req.method === "POST" && req.url === "/__bili/watcher") {
            req.resume();
            req.on("end", () => {
                resetBeats++;
                res.writeHead(200, { "content-type": "application/json" });
                // Beat 1 returns grace=15_000 (5000ms? No, we want to verify downgrade cleanly without sleeping 5s):
                // Beat 1 returns grace=10_000 (< 15_000 -> else branch resets to intervalMs=80).
                res.end(JSON.stringify(resetBeats === 1 ? { ok: true, watchers: 1, heartbeatGraceMs: 10_000 } : { ok: true, watchers: 1 }));
            });
            return;
        }
        res.writeHead(404);
        res.end();
    });
    srv2.listen(0, "127.0.0.1");
    await once(srv2, "listening");
    const port2 = (srv2.address() as AddressInfo).port;
    const stop2 = runOwnerHeartbeatWorker(`http://127.0.0.1:${port2}`, process.pid, 80);
    try {
        const deadline = Date.now() + 10_000;
        while (resetBeats < 3 && Date.now() < deadline) {
            await new Promise((r) => setTimeout(r, 40));
        }
        assert.ok(resetBeats >= 3, `legacy/short-grace server keeps/resets initial 80ms cadence (got ${resetBeats} beats)`);
    } finally {
        stop2();
        srv2.close();
        srv2.closeAllConnections?.();
    }
});

test("POST /__bili/watcher advertises heartbeatGraceMs, silences watcher-only sockets, and logs mixed keep-alive sockets", async () => {
    const root = mkdtempSync(path.join(tmpdir(), "bili-watcher-quiet-"));
    const keeper = spawn(process.execPath, ["-e", "setInterval(() => {}, 60000)"], { stdio: "ignore" });
    const prevParent = process.env.BILI_PARENT_PID;
    const prevCfg = process.env.BILI_CONFIG_FILE;
    const prevGrace = process.env.BILI_WATCHER_HEARTBEAT_GRACE_MS;
    process.env.BILI_PARENT_PID = String(keeper.pid ?? 0);
    process.env.BILI_CONFIG_FILE = path.join(root, "billion-context.json");
    delete process.env.BILI_WATCHER_HEARTBEAT_GRACE_MS;
    writeFileSync(process.env.BILI_CONFIG_FILE, '{"providers":{}}\n', "utf8");
    const captured: Array<{ level: string; msg: string }> = [];
    setLogCapture((level, msg) => captured.push({ level, msg }));
    try {
        const [{ startServer }, { SessionStore, _setStoreForTest }, { _setForTest: setRegistryForTest }] = await Promise.all([
            import("../src/server.ts"),
            import("../src/persist.ts"),
            import("../src/registry.ts"),
        ]);
        _setStoreForTest(new SessionStore({ enabled: false }));
        setRegistryForTest({});
        const opts: ProxyOptions = {
            port: 0,
            host: "127.0.0.1",
            upstream: "http://127.0.0.1:1",
            routes: {},
            proxy: "",
            proxyMode: "direct",
            proxySource: "direct",
            modelContextLimit: 400_000,
            kernelConfig: defaultConfig(400_000),
            compress: { injectTool: true, injectNudge: true },
            promptCache: { routing: "auto" },
            sessionHeader: "x-acp-session",
            log: true,
            debug: true,
            passthrough: false,
            autoUpdate: false,
            autoRestartOnUpdate: false,
            advisoryCheck: false,
            releaseNotesCheck: false,
            compat: { roles: {} },
            streamErrorShape: "protocol",
            passthroughSource: null,
            updateTag: "latest",
            mitm: { enabled: false, domains: [] },
        };
        const proxy = await startServer(opts);
        if (!proxy.listening) await once(proxy, "listening");
        const port = (proxy.address() as AddressInfo).port;
        try {
            // Poll until startServer's own startup GET /__bili/health probe (conn#1)
            // completes and logs its close, proving non-watcher sockets still log.
            const closeDeadline = Date.now() + 5000;
            while (!captured.some((c) => /\[conn#1\].*closed reason=/.test(c.msg)) && Date.now() < closeDeadline) {
                await new Promise((r) => setTimeout(r, 25));
            }
            assert.ok(captured.some((c) => /\[conn#1\].*closed reason=/.test(c.msg)), "non-watcher startup health socket still logs normally");

            // 1. Pure watcher-only socket -> silent close & silent linger.
            captured.length = 0;
            const res = await fetch(`http://127.0.0.1:${port}/__bili/watcher`, {
                method: "POST",
                headers: { "content-type": "application/json", connection: "close" },
                body: JSON.stringify({ pid: keeper.pid, hb: true }),
            });
            assert.equal(res.status, 200);
            const json = (await res.json()) as { ok?: boolean; heartbeatGraceMs?: number };
            assert.equal(json.ok, true);
            assert.equal(
                json.heartbeatGraceMs,
                process.platform === "win32" ? 15_000 : 90_000,
                "advertised heartbeatGraceMs matches platform policy",
            );
            await new Promise((r) => setTimeout(r, 150));
            const noisy = captured.filter((c) => /closed reason=|post-response close: lingering|linger complete/.test(c.msg));
            assert.equal(noisy.length, 0, `watcher-only clean close must emit zero log lines, got: ${JSON.stringify(noisy)}`);

            // 2. Mixed keep-alive socket (POST /__bili/watcher followed by GET /__bili/health
            // on the SAME socket) -> watcherOnly must flip to false and log its close.
            captured.length = 0;
            const agent = new http.Agent({ keepAlive: true, maxSockets: 1 });
            const reqOnce = (method: string, urlPath: string, body?: string, connHeader = "keep-alive"): Promise<number> =>
                new Promise((resolve, reject) => {
                    const req = http.request(
                        {
                            host: "127.0.0.1",
                            port,
                            path: urlPath,
                            method,
                            agent,
                            headers: {
                                ...(body ? { "content-type": "application/json", "content-length": String(Buffer.byteLength(body)) } : {}),
                                connection: connHeader,
                            },
                        },
                        (r) => {
                            r.resume();
                            r.on("end", () => resolve(r.statusCode ?? 0));
                        },
                    );
                    req.once("error", reject);
                    if (body) req.write(body);
                    req.end();
                });
            try {
                assert.equal(await reqOnce("POST", "/__bili/watcher", JSON.stringify({ pid: keeper.pid, hb: true }), "keep-alive"), 200);
                assert.equal(await reqOnce("GET", "/__bili/health", undefined, "close"), 200);
            } finally {
                agent.destroy();
            }
            const mixDeadline = Date.now() + 3000;
            while (!captured.some((c) => /closed reason=.*reqs=2/.test(c.msg)) && Date.now() < mixDeadline) {
                await new Promise((r) => setTimeout(r, 25));
            }
            assert.ok(
                captured.some((c) => /closed reason=.*reqs=2/.test(c.msg)),
                `mixed watcher+health keep-alive socket must flip watcherOnly=false and log close (got ${JSON.stringify(captured)})`,
            );
        } finally {
            proxy.close();
            proxy.closeAllConnections?.();
        }
    } finally {
        setLogCapture(null);
        if (prevParent === undefined) delete process.env.BILI_PARENT_PID; else process.env.BILI_PARENT_PID = prevParent;
        if (prevCfg === undefined) delete process.env.BILI_CONFIG_FILE; else process.env.BILI_CONFIG_FILE = prevCfg;
        if (prevGrace === undefined) delete process.env.BILI_WATCHER_HEARTBEAT_GRACE_MS; else process.env.BILI_WATCHER_HEARTBEAT_GRACE_MS = prevGrace;
        try { keeper.kill(); } catch {}
        rmrf(root);
    }
});

test("splitKstateCached caches large state_fields with exact hashes and invalidates on append or copy-on-write permutation", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "bili-state-cache-"));
    const store = UnifiedStore.open(path.join(dir, "index.db"));
    try {
        const tsStamps: Record<string, number> = {};
        const tokenSnapshot: Record<string, number> = {};
        const lastPassIds: string[] = [];
        for (let i = 0; i < 64; i++) {
            const id = `m_${i}`;
            tsStamps[id] = 1_700_000_000 + i;
            tokenSnapshot[`m${String(i + 1).padStart(5, "0")}`] = 10 + i;
            lastPassIds.push(id);
        }
        const session = {
            id: "sess-kstate-cache",
            createdAt: 1,
            lastSeen: 2,
            meta: { protocol: "responses" },
            stats: { requests: 1 },
            metadata: {},
            state: {
                blocks: [],
                messageRefs: { byRaw: {}, byRef: {} },
                nextBlockId: 1,
                nextRunId: 1,
                tokenSnapshot,
                tsStamps,
                lastPassIds,
                nudge: { lastNudgeTokens: 0, lastNudgeShownTokens: 0, lastShownByTier: {}, totalNudges: 0 },
            },
            blockContents: new Map(),
            lastMessages: [{ id: "m_0", role: "user", contentType: "text", text: "hi" }],
        };
        const p1 = planIngest(session as never);
        const p2 = planIngest(session as never);
        assert.equal(p1.stateFields?.tsStamps, JSON.stringify(tsStamps));
        assert.equal(p1.stateFields?.tokenSnapshot, JSON.stringify(tokenSnapshot));
        assert.equal(p1.stateFields?.lastPassIds, JSON.stringify(lastPassIds));
        assert.equal(p1.stateFieldHashes?.tsStamps, p2.stateFieldHashes?.tsStamps);
        assert.equal(p1.stateFieldHashes?.tokenSnapshot, p2.stateFieldHashes?.tokenSnapshot);
        assert.equal(p1.stateFieldHashes?.lastPassIds, p2.stateFieldHashes?.lastPassIds);
        store.ingestSession(p1);
        store.ingestSession(p2);

        // Append mutation invalidates immediately.
        tsStamps["m_64"] = 1_700_000_064;
        lastPassIds.push("m_64");
        // Copy-on-write permutation (same len, first, mid, last) invalidates WeakMap by reference.
        const nextSnap = { ...tokenSnapshot };
        nextSnap["m00040"] = 9999;
        session.state.tokenSnapshot = nextSnap;

        const p3 = planIngest(session as never);
        assert.equal(p3.stateFields?.tsStamps, JSON.stringify(tsStamps));
        assert.equal(p3.stateFields?.tokenSnapshot, JSON.stringify(nextSnap));
        assert.equal(p3.stateFields?.lastPassIds, JSON.stringify(lastPassIds));
        assert.notEqual(p3.stateFieldHashes?.tsStamps, p1.stateFieldHashes?.tsStamps);
        assert.notEqual(p3.stateFieldHashes?.tokenSnapshot, p1.stateFieldHashes?.tokenSnapshot);
        assert.notEqual(p3.stateFieldHashes?.lastPassIds, p1.stateFieldHashes?.lastPassIds);
        store.ingestSession(p3);

        const loaded = store.getStateFields("sess-kstate-cache");
        assert.equal(loaded?.tsStamps, JSON.stringify(tsStamps));
        assert.equal(loaded?.tokenSnapshot, JSON.stringify(nextSnap));
        assert.equal(loaded?.lastPassIds, JSON.stringify(lastPassIds));
    } finally {
        store.close();
        rmrf(dir);
    }
});
