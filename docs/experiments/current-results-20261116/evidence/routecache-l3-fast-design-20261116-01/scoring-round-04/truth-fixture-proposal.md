# Proposed independent configuration-answer fixture

Status: proposal only. No M13 implementation, existing benchmark or old result
has been changed. The v4 cache candidate is independently implemented and tested.

The current fixed Mock copies the original question and node into its answer,
without answering the requested configuration fact. Consequently, natural
paraphrases of one question become different response identities. Safe numerical
answer proof cannot establish equivalence for those simulated bodies.

Authoritative facts for the current frozen C64_B configuration:

| Evaluation label | Question target | Value | Source |
| --- | --- | --- | --- |
| S1 | Active L2 TTL | 1800 seconds | cache.l2.ttl_seconds |
| S2 | Actual collection dimension | 512 | Qdrant collection config params.vectors.size |
| S3 | Rerank shortlist maximum | 2 candidates | cache.l3.rerank_candidates |
| S4 | L1 maximum capacity | 10000 entries | cache.l1.max_entries |

These are active-runtime facts, not universal defaults. The current L2 driver is
memory, so the phrase cross-replica shared cache does not prove a Redis deployment.

Proposed new protocol:

1. Keep the original lfc01–lfc04 runs immutable. Create a separately named truth
   fixture; freeze configuration, input, answer/oracle files, runner and binary hashes.
2. Provide the simulated backend with explicit answer fixtures scoped by complete
   original request identity. Evaluation labels and expected answers never become
   gateway request headers, cache keys, scores or runtime gate rules.
3. Include independent near negatives that change quantity, target, unit, scope,
   required output or negation, as well as paraphrases of unchanged tasks. Bind
   expected content to the frozen configuration, not the current candidate output.
4. Preserve simulated queue/prefill/decode work and report the output-event/work-unit
   definition explicitly. A body-format change must be measured, not assumed neutral.
5. Run old gateway, new gateway and direct RR against the same new fixture. Report
   gateway-code changes separately from the effect of replacing simulated answers.
6. Audit each HIT against its independent expected answer; record wrong reuse and
   NEW reuse separately. A matched C64 result is still fixed-Mock evidence, not a
   real-model or double-GPU deployment claim.

The documented M13 CLI has no answer-fixture capability. Implementing this proposal
requires the M13 module owner and an explicit change of evaluation scope; this round
does not silently change M13 or replace the benchmark with an easier one.
