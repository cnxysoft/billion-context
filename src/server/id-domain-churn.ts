// #8362: id-domain churn vs a genuinely compacted history.
//
// A plugin host may re-mint the ids of the messages it resends while the BYTES
// stay identical — a bili upgrade that changes identity derivation, or a
// host-side identity alignment, flips every content-hash id at once. The dsh
// native-compaction detectors (#2432, four wire lanes) read that as "checkpoint
// framing in the resent history + decimated fold coverage" and destructively
// rebase the ACP state onto the shortened view: fold state is discarded and the
// next preflight fold re-compresses the entire history from scratch (the #8362
// 1.7M-token blow-up). The framing gate cannot tell the two apart because the
// checkpoint id itself was re-minted too — the novelty check (#2621) passes.
//
// The claim ladder in fold-reconcile already knows how to re-anchor covered ids
// onto churned bytes by content/position/order evidence (#1921). This probe
// runs that judgment in observe-only mode and reports whether nearly all of the
// decimated coverage is recoverable: when it is, the history is intact and only
// the ids changed, so the repair pass later on the same turn re-anchors the
// blocks in place; when it is not, the messages are genuinely gone (a real host
// compaction), so the destructive rebase is correct.

import { METADATA_ANCHORS, METADATA_EXPECTED_REBASE, METADATA_ORDER, METADATA_POSITIONS, SIDE_REQUEST_MAX_MSGS, planReconciliation } from "../fold-reconcile.js";
import type { FoldAnchor } from "../fold-reconcile.js";
import { log as loggerLog } from "../logger.js";
import { coveredRealHistoryIds } from "../session.js";
import type { Session } from "../session.js";
import type { CoreMessage } from "acp-kernel";

/** Fraction of the covered ids that must be recoverable for the decimated
 *  coverage to count as id-domain churn: 19/20 = 95%. A real compaction keeps
 *  only a small retained tail whose ids claim, and drops the folded span
 *  entirely (no content on the wire, so nothing to claim) — far below this
 *  bar. Ordinary drift (edits/deletions) also keeps the bar unreachable. */
const RECOVERABLE_NUMERATOR = 19;
const RECOVERABLE_DENOMINATOR = 20;

interface IdDomainChurn {
    expected: number;
    matched: number;
    claims: number;
    unmatched: number;
    recoverable: number;
}

/** Observe-only run of the fold-reconcile claim ladder. The metadata read is
 *  exactly what `reconcileFoldCoverage` consumes (order backbone, content
 *  anchors, positional canon, expected-retired ids), but `planReconciliation`
 *  is pure — it returns the plan and touches no session state, so the repair
 *  pass later on the same turn still reconciles against the OLD id domain.
 *  (A warn-mode reconcileFoldCoverage would NOT be observe-only: it rolls the
 *  backbone/anchors forward onto the churned ids, which is precisely the
 *  evidence the repair pass needs to re-anchor the covered blocks.) */
function probeReanchors(session: Session, msgs: CoreMessage[]): { claims: number; unmatched: number; retiredCovered: number } {
    const covered = coveredRealHistoryIds(session.state.blocks);
    if (covered.size === 0) return { claims: 0, unmatched: 0, retiredCovered: 0 };
    const anchors = (session.metadata[METADATA_ANCHORS] as Record<string, FoldAnchor> | undefined) ?? {};
    const oldOrder = (session.metadata[METADATA_ORDER] as string[] | undefined) ?? [];
    const storedRaw = session.metadata[METADATA_POSITIONS] as { ids?: unknown; canon?: unknown } | string[] | undefined;
    let positions: { ids: string[]; canon: string[] } | undefined;
    if (Array.isArray(storedRaw)) {
        positions = storedRaw.length === oldOrder.length ? { ids: oldOrder, canon: storedRaw } : undefined;
    } else if (storedRaw !== undefined && Array.isArray(storedRaw.ids) && Array.isArray(storedRaw.canon)) {
        positions = { ids: storedRaw.ids as string[], canon: storedRaw.canon as string[] };
    }
    const byId = new Map<string, CoreMessage>();
    for (const m of msgs) if (m.id !== undefined) byId.set(m.id, m);
    const expected = session.metadata[METADATA_EXPECTED_REBASE] as Record<string, string> | undefined;
    // Ids the host legitimately retired (one-shot carriers, image-offload
    // rewrites) are absent from the wire by design: no re-anchor can ever
    // recover them, so they must not dilute the churn ratio (#8362). The memo
    // is never pruned on purpose, so an id the host resends after a rewind is
    // still recorded yet PRESENT on the wire — counting it as retired would
    // both shrink the denominator and stay in `matched`, inflating the ratio.
    let retiredCovered = 0;
    if (expected !== undefined) for (const id of covered) if (!byId.has(id) && Object.prototype.hasOwnProperty.call(expected, id)) retiredCovered++;
    const expectedAbsent = expected === undefined ? undefined : new Set(Object.keys(expected));
    const plan = planReconciliation(oldOrder, anchors, msgs, covered, positions, expectedAbsent, byId);
    // The ratio's denominator is the active covered set, so count only claims
    // that land inside it (a claim for an inactive-lineage id cannot make up
    // for a genuinely lost active span).
    let claims = 0;
    for (const id of plan.claims.keys()) if (covered.has(id)) claims++;
    let unmatched = 0;
    for (const id of plan.unmatched) if (covered.has(id)) unmatched++;
    return { claims, unmatched, retiredCovered };
}

/** Observe-only id-domain-churn judgment (#8362). Returns the verdict when the
 *  decimated coverage is (nearly) fully explainable by re-anchoring onto
 *  unchanged content, null when the wire really lost the messages. */
export function assessIdDomainChurn(
    session: Session,
    msgs: CoreMessage[],
    coverage: { expected: number; matched: number },
    sessionId?: string,
    inboundMessageCount?: number,
): IdDomainChurn | null {
    if (coverage.expected <= 0) return null;
    // A rescue is only meaningful when the repair pass later on this turn will
    // actually reconcile: `reconcileFoldCoverage` noops on side requests, and a
    // rescue that suppresses the rebase/detect gates without that repair would
    // silently deactivate the blocks (fold state lost, no boundary recorded).
    if (msgs.length < SIDE_REQUEST_MAX_MSGS || (inboundMessageCount !== undefined && inboundMessageCount < SIDE_REQUEST_MAX_MSGS)) return null;
    let probe: { claims: number; unmatched: number; retiredCovered: number };
    try {
        probe = probeReanchors(session, msgs);
    } catch (error) {
        // A probe failure must not be indistinguishable from "this really was a
        // compaction": keep a trace so an incident can tell the two apart.
        loggerLog("warn", `[#8362] id-domain churn probe failed (${sessionId ?? "?"}): ${error instanceof Error ? error.message : String(error)}`);
        return null;
    }
    if (probe.claims <= 0) return null;
    const expected = coverage.expected - probe.retiredCovered;
    if (expected <= 0) return null;
    const recoverable = Math.min(expected, coverage.matched + probe.claims);
    if (recoverable * RECOVERABLE_DENOMINATOR < expected * RECOVERABLE_NUMERATOR) return null;
    return {
        expected,
        matched: coverage.matched,
        claims: probe.claims,
        unmatched: probe.unmatched,
        recoverable,
    };
}
