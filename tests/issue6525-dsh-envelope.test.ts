/**
 * #6525: dsh full-resend envelope (carrier ①) — resolver tests.
 *
 * The envelope stamps the model body's own parallel id array
 * (`biliMsgIds`, WIRE-ELEMENT-aligned — #7439 follow-up: the kernel splits
 * one element into N cores on agentic turns; the server dual-modes the pin,
 * per-core when 1:1, wire-groups with derived sibling ids when split) so
 * host-pinned prefixes exist on EVERY full-resend turn, not only the
 * anthropic-wire incremental lane.
 *
 * #8098 REWRITE (2026-12-02 owner ruling): the walkers stamp POSITIONALLY —
 * the client sends its msgids, it does not re-prove the content (the server
 * ledger is authoritative: freeze + hard identity/invariant gates catch any
 * drift loudly). Content fields (reasoning_content, byte drift) no longer
 * bail; only STRUCTURAL mismatches do (missing id, mid-history system,
 * exhausted pool, leftover, duplicates — the reject-class parity that keeps
 * the all-or-nothing envelope honest). These tests pin that accept/bail
 * matrix against REAL walker behavior (no re-implementations).
 */
import assert from "node:assert";
import { test } from "node:test";
import { _envelopeMsgIdsForTest as resolve, _hostMessagesCanHaveEnvelopeIdsForTest as canHaveIds } from "../src/agent/dsh-native.js";

// dsh host messages = pi-ai Message shape (id added by the host):
// user: string | (text|image)[]; assistant: (text|thinking|toolCall)[];
// toolResult: toolCallId + (text|image)[]; system: hoisted/folded prefix.
const sys = (content: string) => ({ id: "s0", role: "system", content, timestamp: 1 });
const user = (id: string, content: string | unknown[]) => ({ id, role: "user", content, timestamp: 1 });
const asst = (id: string, content: unknown[]) => ({ id, role: "assistant", content, api: "openai-completions", provider: "fake", model: "fake-model", usage: { input: 1, output: 1, cacheRead: 0, cacheWrite: 0, totalTokens: 2, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } }, stopReason: "stop", timestamp: 1 });
const toolResult = (id: string, toolCallId: string, text: string) => ({ id, role: "toolResult", toolCallId, toolName: "bash", content: [{ type: "text", text }], isError: false, timestamp: 1 });
const text = (t: string) => ({ type: "text", text: t });
const oai = (messages: unknown[]) => ({ model: "fake-model", messages });

test("openai: leading system + plain conversation → core-aligned ids, lead dropped", () => {
    const wire = oai([
        { role: "system", content: "S" },
        { role: "user", content: "hello" },
        { role: "assistant", content: "hi" },
        { role: "tool", tool_call_id: "c1", content: "r1" },
    ]);
    const host = [sys("S"), user("u1", "hello"), asst("a1", [text("hi")]), toolResult("t1", "c1", "r1")];
    assert.deepStrictEqual(resolve(wire, host), ["u1", "a1", "t1"]);
});

test("openai: no leading system → every id", () => {
    const wire = oai([{ role: "user", content: "a" }, { role: "user", content: "b" }]);
    const host = [user("u1", "a"), user("u2", "b")];
    assert.deepStrictEqual(resolve(wire, host), ["u1", "u2"]);
});

test("openai: user [text, image_url] → element id (kernel splits one element into N cores; the server pins the split via wire groups)", () => {
    const wire = oai([{ role: "user", content: [{ type: "text", text: "see" }, { type: "image_url", image_url: { url: "x" } }] }]);
    const host = [user("u1", [text("see"), { type: "image", data: "x", mimeType: "image/png" }])];
    assert.deepStrictEqual(resolve(wire, host), ["u1"]);
});

test("openai: assistant with parallel tool_calls → element id (N tool_call cores, one host id; the server pins the split via wire groups)", () => {
    const wire = oai([{ role: "assistant", content: null, tool_calls: [{ id: "c1", type: "function", function: { name: "f", arguments: "{}" } }, { id: "c2", type: "function", function: { name: "g", arguments: "{}" } }] }]);
    const host = [asst("a1", [{ type: "toolCall", id: "c1", name: "f", arguments: {} }, { type: "toolCall", id: "c2", name: "g", arguments: {} }])];
    assert.deepStrictEqual(resolve(wire, host), ["a1"]);
});

// #8098: content fields no longer gate the stamp. reasoning_content is a
// content field, not a role — the openai walker classifies by role only and
// stamps positionally. (The old fingerprint walker bailed here because the
// conversion of reasoning_content was "not statically provable"; the server
// ledger now owns byte authority, so the client just sends its ids.)
test("openai: reasoning_content anywhere → stamps positionally (#8098)", () => {
    const wire = oai([{ role: "user", content: "a" }, { role: "assistant", content: "hi", reasoning_content: "R" }]);
    const host = [user("u1", "a"), asst("a1", [text("hi")])];
    assert.deepStrictEqual(resolve(wire, host), ["u1", "a1"]);
});

test("openai: non-leading system element → bail (ambiguous placement)", () => {
    const wire = oai([{ role: "user", content: "a" }, { role: "system", content: "mid" }, { role: "user", content: "b" }]);
    const host = [user("u1", "a"), sys("mid"), user("u2", "b")];
    assert.strictEqual(resolve(wire, host), undefined);
});

test("openai: host list shorter than the wire (dropped message) → bail (leftover proof fails)", () => {
    const wire = oai([{ role: "user", content: "a" }, { role: "user", content: "b" }]);
    const host = [user("u1", "a")];
    assert.strictEqual(resolve(wire, host), undefined);
});

// #8098: byte drift no longer gates the stamp — pairing is positional, never
// a fingerprint match. The host's bytes and the wire bytes differ here, but
// the ids still align positionally; the server-side freeze keeps the
// accepted ledger bytes authoritative if the drift is real.
test("openai: host entry with a different byte stream → stamps positionally (#8098)", () => {
    const wire = oai([{ role: "user", content: "a" }, { role: "user", content: "b" }]);
    const host = [user("u1", "a"), user("u2", "c")];
    assert.deepStrictEqual(resolve(wire, host), ["u1", "u2"]);
});

test("duplicate host ids → bail (reject-class parity with hostMsgIdsOf / validateMsgIds)", () => {
    const wire = oai([{ role: "user", content: "a" }, { role: "user", content: "b" }]);
    const host = [user("dup", "a"), user("dup", "b")];
    assert.strictEqual(resolve(wire, host), undefined);
});

test("openai: host entry missing an id → bail (all-or-nothing)", () => {
    const wire = oai([{ role: "user", content: "a" }, { role: "user", content: "b" }]);
    const host = [user("u1", "a"), { role: "user", content: "b", timestamp: 1 }];
    assert.strictEqual(resolve(wire, host), undefined);
});

test("openai: dsh flat host shape (role tool + block tool-call) → core-aligned (churn fix #6525 B7)", () => {
    // dsh's flat host messages differ from the pi-ai form the shared walker's
    // host fingerprint assumes: tool results carry role "tool" (not
    // "toolResult") and assistant tool-call blocks are type "tool-call"
    // (hyphen, not camel "toolCall"). Without the resolver's fingerprint-only
    // normalization, EVERY tool-bearing turn bailed the all-or-nothing
    // envelope and the host ids churned back to content digests on the next
    // full-resend (the B7 root cause found via a real-dsh e2e dump).
    const wire = oai([
        { role: "system", content: "S" },
        { role: "user", content: "hello" },
        { role: "assistant", content: null, tool_calls: [{ id: "call_1", type: "function", function: { name: "acp_status", arguments: "{}" } }] },
        { role: "tool", tool_call_id: "call_1", content: "r1" },
        { role: "assistant", content: "done" },
    ]);
    const host = [
        sys("S"),
        user("u1", "hello"),
        { id: "a1", role: "assistant", content: [{ type: "tool-call", id: "call_1", name: "acp_status", arguments: "{}" }], timestamp: 1 },
        { id: "t1", role: "tool", toolCallId: "call_1", content: [{ type: "text", text: "r1" }], timestamp: 1 },
        { id: "a2", role: "assistant", content: [{ type: "text", text: "done" }], timestamp: 1 },
    ];
    assert.deepStrictEqual(resolve(wire, host), ["u1", "a1", "t1", "a2"]);
});

test("openai: dsh parallel tool_calls → element id (dsh flat shape, one host id per wire element)", () => {
    const wire = oai([{ role: "assistant", content: null, tool_calls: [{ id: "c1", type: "function", function: { name: "f", arguments: "{}" } }, { id: "c2", type: "function", function: { name: "g", arguments: "{}" } }] }]);
    const host = [{ id: "a1", role: "assistant", content: [{ type: "tool-call", id: "c1", name: "f", arguments: "{}" }, { type: "tool-call", id: "c2", name: "g", arguments: "{}" }], timestamp: 1 }];
    assert.deepStrictEqual(resolve(wire, host), ["a1"]);
});

test("anthropic: system field separate, full conversation → 1:1 ids", () => {
    const wire = { model: "fake-model", max_tokens: 100, system: "S", messages: [
        { role: "user", content: "hi" },
        { role: "assistant", content: [{ type: "text", text: "yo" }] },
        { role: "user", content: [{ type: "tool_result", tool_use_id: "c1", content: "r1" }] },
    ] };
    const host = [sys("S"), user("u1", "hi"), asst("a1", [text("yo")]), toolResult("t1", "c1", "r1")];
    assert.deepStrictEqual(resolve(wire, host), ["u1", "a1", "t1"]);
});

test("non-openai/anthropic payload → undefined (google/responses stay content-derived, #6525 v1)", () => {
    const wire = { model: "fake-model", input: [{ role: "user", content: "hi" }] };
    assert.strictEqual(resolve(wire, [user("u1", "hi")]), undefined);
});

test("degenerate inputs → undefined (never throws)", () => {
    assert.strictEqual(resolve({ model: "m" }, []), undefined);
    assert.strictEqual(resolve({ model: "m", messages: [] }, [user("u1", "a")]), undefined);
    assert.strictEqual(resolve({ model: "m", messages: [{ role: "user", content: "a" }] }, null), undefined);
    assert.strictEqual(resolve({ model: "m", messages: [{ role: "user", content: "a" }] }, [null]), undefined);
});

test("hostMessagesCanHaveEnvelopeIds: zero-parse pre-check rejects id-less dsh-session messages and stays sound on empty/skipped entries", () => {
    // dsh-session deriveMessages() emits host messages without `.id` -> immediate false on index 0 (0 JSON.parse)
    assert.strictEqual(canHaveIds([{ role: "user", content: "hello" }]), false);
    assert.strictEqual(canHaveIds([sys("S"), { role: "user", content: [{ type: "text", text: "hello" }] }]), false);
    assert.strictEqual(canHaveIds([{ role: "assistant", content: [{ type: "tool-call", id: "c1", name: "f" }] }]), false);
    assert.strictEqual(canHaveIds([{ role: "tool", toolCallId: "c1", content: "ok" }]), false);
    assert.strictEqual(canHaveIds([{ id: "t1", role: "tool", content: "ok" }]), false); // missing toolCallId
    assert.strictEqual(canHaveIds([{ id: "a1", role: "assistant", content: "plain string" }]), true); // #8098 accepts non-empty assistant string
    assert.deepStrictEqual(resolve(oai([{ role: "assistant", content: "plain string" }]), [{ id: "a1", role: "assistant", content: "plain string" }]), ["a1"]);
    assert.strictEqual(canHaveIds([{ role: "assistant", content: "plain string" }]), false); // id-less assistant string still bails
    assert.strictEqual(canHaveIds([{ id: "x1", role: "custom_unknown", content: "hi" }]), false);
    assert.strictEqual(canHaveIds([{ role: "assistant", content: [{ type: "unknown_block" }] }]), false);
    assert.strictEqual(canHaveIds([null]), false);

    // Soundness (no false negatives): entries skipped by branchCandidates (#8098:
    // system, empty string/array user content, degenerate assistant without text/toolCall)
    // must still return true when remaining visible entries carry valid ids!
    const hostWithSkipped = [
        { role: "system", content: "sys without id" },
        { role: "assistant", content: [{ type: "text" }] }, // no non-empty text or toolCall -> skipped on openai
        { role: "user", content: "" }, // empty string -> skipped by branchCandidates
        { role: "user", content: [] }, // empty array -> skipped by branchCandidates
        user("u1", "hello"),
    ];
    assert.strictEqual(canHaveIds(hostWithSkipped), true);
    assert.deepStrictEqual(resolve(oai([{ role: "user", content: "hello" }]), hostWithSkipped), ["u1"]);
    // Non-empty whitespace user without id produces a null-id candidate in #8098 and must bail:
    assert.strictEqual(canHaveIds([{ role: "user", content: "   " }, user("u1", "hello")]), false);
});
