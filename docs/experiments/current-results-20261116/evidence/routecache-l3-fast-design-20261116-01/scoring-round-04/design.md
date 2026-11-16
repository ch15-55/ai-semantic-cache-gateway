# Proven answer equivalence

This round changes M8 only. It targets false low-margin rejection where two
candidate responses can be proved equivalent independently of their ranking
scores. The existing 0.92 absolute threshold and 0.08 margin are unchanged.

The first supported class is the exact same decoded assistant text serialized
using different valid JSON escapes. Unpaired surrogate escapes never compare
equal to a valid replacement character. Every non-content semantic field stays
part of the comparison; original bytes are returned without rewriting.

The second class uses the existing finite rectangle-task rational evaluator.
Query and both source tasks must be complete, context free, in the same seven
scopes and satisfied by their full answers. Units and output contracts remain
binding. Unknown configuration facts, arbitrary prose and Mock echoes cannot
use this path. The first candidate remains subject to all existing relevance,
target, answer, expiry and revision gates. A real conflicting third candidate
and the upper bound of unranked candidates still participate in the margin.

The fixed-Mock C64 corpus has 847 distinct REPEAT messages in its last measured
window. Its answers echo original questions without supplying configuration
facts; it is not a truth fixture for this numerical proof. Its original
benchmark must remain separately identified, and a diagnostic improvement must
not be called a new C64 performance or correct-hit result.

Validation: actual M8 lookup regression; independent integer-product and wrong
value matrix; seven-fence, context, envelope, unit, output-contract, Unicode and
unranked-competitor counterexamples; full Go/build/structure checks and M16;
compare old/new decisions on an immutable post-window snapshot separately.
