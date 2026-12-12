import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import type { IncomingMessage } from "node:http";
import test from "node:test";
import { createCore, defaultConfig, defaultPrompts } from "acp-kernel";
import { buildSessionCacheReport, handleAcpCache, noteForwardedBody, settleUsageReport } from "../src/cache-ledger.ts";
import type { ProxyOptions } from "../src/config.ts";
import { noteCanonicalSystemFingerprint, noteSystemPromptFingerprint } from "../src/fold-reconcile.ts";
import { SessionStore, _setStoreForTest } from "../src/persist.ts";
import { _setForTest as setRegistryForTest } from "../src/registry.ts";
import { RESPONSES_SYSTEM_SECTION_SEPARATOR } from "../src/responses-system-sections.ts";
import { prepareResponses } from "../src/server/prepare-responses.ts";
import { getSession, type Session } from "../src/session.ts";

process.env.NODE_ENV = "test";
process.env.BILI_ROLLOUT_EGRESS_PLANE = "0";
_setStoreForTest(new SessionStore({ enabled: false }));
setRegistryForTest({});

const prefix = "private-system-" + "记忆".repeat(300);
const fp = (value: unknown) => {
    const json = JSON.stringify(value);
    return { fp: createHash("sha256").update(json).digest("hex").slice(0, 16), size: json.length };
};

test("both system fingerprints detect equal-length tail edits, discard legacy plaintext and keep the ledger encoding", () => {
    const session = getSession("round5-legacy");
    const canonical = (text: string) => [{ role: "instructions", text }];
    const a = prefix + "A", b = prefix + "B";
    session.metadata.systemFp = { ...fp(a), head: JSON.stringify(a).slice(0, 256) };
    session.metadata.canonicalSysFp = { ...fp(canonical(a)), head: JSON.stringify(canonical(a)).slice(0, 256) };
    const logs: string[] = [];
    const opts = { log: (_level: string, message: string) => logs.push(message) };
    for (const text of [b, b, a]) {
        noteSystemPromptFingerprint(session, text, opts);
        noteCanonicalSystemFingerprint(session, canonical(text));
        assert.deepEqual(session.metadata.systemFp, fp(text));
        assert.deepEqual(session.metadata.canonicalSysFp, fp(canonical(text)));
    }
    assert.equal(logs.length, 2);
    assert.doesNotMatch(logs.join(""), /private|[a-f0-9]{16}/);
    for (const empty of [null, undefined]) {
        noteSystemPromptFingerprint(session, empty, opts);
        noteCanonicalSystemFingerprint(session, empty);
        assert.deepEqual(session.metadata.systemFp, { fp: "-", size: 0 });
        assert.deepEqual(session.metadata.canonicalSysFp, { fp: "-", size: 0 });
    }
    assert.equal(logs.length, 3);
});

test("a head byte difference can be in history with a full hit; mid can still be system text", () => {
    const session = getSession("round5-cache");
    for (const [start, end] of [["a", "x"], ["b", "x"], ["b", "y"]]) {
        const messages = [{ role: "user", content: start }, { role: "system", content: prefix + end }, { role: "user", content: "z".repeat(150) }];
        noteForwardedBody(session, JSON.stringify({ messages }));
        settleUsageReport(session, { total: 10000, reportedCached: 10000, output: 0, protocol: "openai", upstream: "https://example.invalid" });
    }
    const report = buildSessionCacheReport(session);
    assert.equal(report.stability.head, 1);
    assert.equal(report.stability.mid, 1);
    assert.equal(report.totals.cached, 30000);
    const { text } = handleAcpCache(session);
    assert.match(text, /first differing byte within the first 1 KiB/);
    assert.match(text, /does not prove a cache miss/);
    assert.match(text, /1 mid-body divergence.*long system prompt/);
    assert.doesNotMatch(text, /host-side parameter change|NOT a bili history rewrite|real prefix rewrites/);
});

const tools = [
    { type: "function", name: "private-name", description: "private-description-A" },
    { type: "function", name: "compress", description: "private-compress" },
];

async function prepare(session: Session, {
    agent = "dsh", log = true, instructions = prefix + "A", catalog = tools, injectTool = false,
    user = "private-history", debug = false, throwOnObservation = false,
} = {}) {
    const origin = "https://example.invalid";
    const config = defaultConfig(200_000);
    const opts = {
        upstream: origin, routes: { [origin]: {} }, modelContextLimit: 200_000, kernelConfig: config,
        compress: { injectTool, injectNudge: false }, promptCache: { routing: "disabled" },
        sessionHeader: "x-acp-session", log, debug, passthrough: false, compat: { roles: {} },
    } as unknown as ProxyOptions;
    if (agent) session.metadata.pluginAgent = agent;
    const req = { headers: agent ? { "x-bili-plugin": agent, "x-bili-plugin-conversation": session.id } : {} } as IncomingMessage;
    const logs: string[] = [];
    const result = await prepareResponses({ model: "private-model", instructions, tools: structuredClone(catalog),
        input: [{ type: "message", role: "user", content: user }] }, req, opts, createCore(), config, defaultPrompts, {},
        (_level, message) => {
            logs.push(message);
            if (throwOnObservation && message.startsWith("[dsh-prompt]")) throw new Error("private-logger-failure");
        }, session, { value: session.id, source: "header", clientProvided: true },
        !!agent, origin, 200_000, undefined, false);
    const lines = logs.filter(line => line.startsWith("[dsh-prompt]"));
    assert.ok(lines.length <= 1);
    assert.doesNotMatch(logs.join("\n"), /kernel transform failed/);
    assert.doesNotMatch(logs.join("\n"), /private-logger-failure/);
    if (debug) assert.match(logs.join("\n"), /responses forward tools=\[function:private-name,function:compress\]/);
    assert.doesNotMatch(lines.join("\n"), /private|[0-9a-f]{16}/);
    const fields: Record<string, number> = {};
    for (const field of lines[0]?.split(" ").slice(1) ?? []) {
        assert.match(field, /^(?:baseline|host\.(?:system|chars)|bili\.(?:added|chars)|assembled\.(?:system|chars)|tools\.(?:list|defs|order|count|chars))=\d+$/);
        const [key, value] = field.split("=");
        fields[key] = Number(value);
    }
    const bits = ["baseline", "host.system", "bili.added", "assembled.system", "tools.list", "tools.defs", "tools.order"];
    const changes = lines.length ? bits.map(key => fields[key]) : [];
    return { changes, fields, body: result.body.toString() };
}

test("DSH observes the leading host, bili-only suffix and assembled message independently; no history churn", async () => {
    const session = getSession("private-session");
    const first = await prepare(session, { debug: true });
    assert.deepEqual(first.changes, [1, 0, 0, 0, 0, 0, 0]);
    const assembled = JSON.parse(first.body).input[0].content as string;
    assert.ok(assembled.startsWith(prefix + "A" + RESPONSES_SYSTEM_SECTION_SEPARATOR));
    assert.equal(first.fields["host.chars"], prefix.length + 1);
    assert.equal(first.fields["assembled.chars"], assembled.length);
    assert.equal(first.fields["bili.chars"], assembled.length - prefix.length - 1 - RESPONSES_SYSTEM_SECTION_SEPARATOR.length);
    assert.equal(first.fields["tools.count"], 2);
    assert.equal(first.fields["tools.chars"], JSON.stringify(tools).length);
    assert.deepEqual((await prepare(session, { user: "different-history" })).changes, []);
    const host = await prepare(session, { instructions: prefix + "B" });
    assert.deepEqual(host.changes, [0, 1, 0, 1, 0, 0, 0]);
    assert.deepEqual(session.metadata.systemFp, fp(prefix + "B"));
    assert.deepEqual(session.metadata.canonicalSysFp, fp([{ role: "instructions", text: prefix + "B" }]));
    const bc = await prepare(session, { instructions: prefix + "B", injectTool: true });
    assert.deepEqual(bc.changes, [0, 0, 1, 1, 0, 0, 0]);
    const removed = await prepare(session, { instructions: "", injectTool: true });
    assert.deepEqual(removed.changes, [0, 1, 0, 1, 0, 0, 0]);
    assert.equal(removed.fields["host.chars"], 0);
    assert.equal(removed.fields["bili.chars"], bc.fields["bili.chars"]);
});

test("DSH separates definition edits from order changes, including simultaneous edits", async () => {
    const session = getSession("round5-tools");
    await prepare(session);
    const edit = [{ ...tools[0], description: "private-description-B" }, tools[1]];
    assert.deepEqual((await prepare(session, { catalog: edit })).changes, [0, 0, 0, 0, 1, 1, 0]);
    assert.deepEqual((await prepare(session, { catalog: [...edit].reverse() })).changes, [0, 0, 0, 0, 1, 0, 1]);
    assert.deepEqual((await prepare(session)).changes, [0, 0, 0, 0, 1, 1, 1]);
    assert.deepEqual((await prepare(session)).changes, []);
});

test("only logged DSH plugin prepares observe; baselines are per session and requests byte-identical", async () => {
    const session = getSession("round5-enabled");
    const quiet = await prepare(session, { log: false });
    assert.deepEqual(quiet.changes, []);
    const active = await prepare(session);
    assert.equal(active.body, quiet.body);
    assert.equal(active.fields.baseline, 1);
    assert.equal((await prepare(getSession("round5-other"))).fields.baseline, 1);
    for (const agent of ["pi", ""]) {
        assert.deepEqual((await prepare(getSession(`round5-other-${agent}`), { agent })).changes, []);
    }
});

test("observation logger failures leave the prepared bytes intact and reset the baseline", async () => {
    const session = getSession("round5-throw");
    const quiet = await prepare(session, { log: false });
    const throwing = await prepare(session, { throwOnObservation: true });
    assert.equal(throwing.fields.baseline, 1);
    assert.equal(throwing.body, quiet.body);
    assert.equal((await prepare(session)).fields.baseline, 1);
});
