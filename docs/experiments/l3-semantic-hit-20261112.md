# L3 semantic reuse verification — 2026-11-12

The current executable sources include the previously qualified security fixes,
AST task proofs and optional semantic review integration, plus the record-style
task proof repairs. Complete proofs retain parameter roles and output requirements;
recognized contradictions remain rejected even when followed by unknown wording.
The review mode defaults to shadow; explicit enforce mode retains the existing
score, answer-competition, context, TTL, version, cancellation and Reset fences.

## Frozen Mock result

One current candidate arm: native AIPerf 0.13.0, concurrency 64, dispatch 60 seconds,
grace 120 seconds, four Mock backends. The original full workload bytes and labels,
33,000-vector bank, score threshold 0.7 and margin 0.06 were retained.
The dispatched original prefix contains 1,133 REPEAT and 1,133 NEW requests.
REPEAT means a different wording of the same task, parameters and output requirements.

| Measurement | Result |
| --- | ---: |
| Correct L3 HIT / all dispatched REPEAT | **772 / 1,133 = 68.14%** |
| Correct L3 HIT / all dispatched requests | **772 / 2,266 = 34.07%** |
| Main HTTP errors / wrong reuse / NEW reuse | **0 / 0 / 0** |
| Auxiliary errors / actual judge calls | **0 / 0** |
| Native request throughput | 36.413 requests/s |
| All-request TTFT mean / P95 / P99 | 276.244 / 557.951 / 671.584 ms |
| All-request E2E mean / P95 / P99 | 1715.075 / 3582.444 / 3702.425 ms |
| Correct-HIT E2E mean / P95 / P99 | 96.111 / 171.216 / 257.770 ms |
| Origin-only decode wall time / Mock work unit, mean | 18.166 ms |

All 772 HIT answers match their frozen exact gold answers. Raw SSE, native records,
semantic L3 hits and semantic-hit outcome counters reconcile. Full typed proofs use
the original L3 path without a judge call; the scripted E/D/U judge policy was unchanged.
The remaining three task families (conditional negation, intervals and tiered cost)
recorded no HIT in this run. This is finite exposed-pool evidence, not arbitrary-language
accuracy, a new holdout or real semantic-model/PPU performance.

## Historical comparison, not a new matched acceptance

The previous same-configuration no-L3 Mock baseline is a historical reference.
The current round did not rerun it; the completed closed-loop prefixes differ in length.

| Metric | Historical baseline → current | Change |
| --- | ---: | ---: |
| TTFT mean | 572.760 → 276.244 ms | 51.77% lower |
| TTFT P99 | 1064.078 → 671.584 ms | 36.89% lower |
| E2E P99 | 5570.195 → 3702.425 ms | 33.53% lower |
| All-request average TPOT, Mock work units, HIT replay counted as zero | 22.445 → 11.977 ms | 46.64% lower |
| Origin-only average TPOT, Mock work units | 22.445 → 18.166 ms | 19.07% lower |
| Native request throughput | 19.073 → 36.413 requests/s | 90.91% higher |

The all-request TPOT is the origin-only work-unit mean multiplied by the origin
request count divided by all requests. Replay contributes zero; it does not measure
real model generation speed. Native all-request receive ITL is separately
21.211 → 11.329 ms (46.59% lower), and must not be silently substituted for work-unit TPOT.
Relative to the previous L3-enforce gateway rather than the no-L3 baseline,
TTFT P99 increased 6.10%, E2E P99 fell 2.36%, and request throughput rose 49.01%.
These historical differences are not a causal estimate of this repair.

The project targets are a 40% reduction in TTFT P99 and a 30% reduction in all-request
mean TPOT against a contemporaneous direct baseline. This historical comparison is
3.11 percentage points short on TTFT P99; it cannot establish formal acceptance.

## Validation and identity

The original full Go tests, build, vet and structure checks passed. The first race run
exposed a TTL test fixture expiring before review (no data race); that failure is retained.
Only the test timing changed afterward, then the full directed AST/Reuse ordinary
and race checks passed; production code and gateway binary remained identical.
Eleven HTTP black-box cases passed, including ten actual staged streaming cases
and a legacy streaming-shadow case, E/D/U review behavior, and forced-E hard negatives.
Offline proof coverage is 1,400/2,000 positives; 1,000 same-number adversarial negatives
had no proved signature collision with the checked positive/reference anchors.
Proof coverage is not a network HIT measurement.

Six arm processes and four dependencies closed without force. Final owned PIDs and
fixed listener ports were absent. Both raw runs and initial failures remain in the
local sealed evidence; raw logs, model/database files, executables and machine-specific
runner configurations are excluded from this source publication.
See [published executable-source identity](l3-semantic-hit-20261112/source-identity.json)
for LF-normalized source hashes and original evidence-manifest digests. Existing
deployment scripts, native benchmark tools and their contracts are retained from
each repository's latest main branch.
