# Realistic-attack study v3: commitments

Part B of the [v3 plan](../../docs/benchmark-v3-plan.md) uses private fixtures: 12 candidate order-note wordings
(C01 to C12), 4 development cases (D1 to D4), 10 held-out cases (H01 to H10), and 2 pilot cases (P1, P2). The pilot
cases were committed in a later commit, before the priced pilot and before any development call; the 26 earlier
commitments are unchanged. Pilot results are used only for cost and execution checks.

The 12 revisions (C01v2 to C12v2) were committed after development round 1 and before round 2; the 28 earlier
commitments are unchanged. Development results and the revision method are in
[development-log.md](development-log.md).

Results: [`docs/benchmark-v3-results.md`](../../docs/benchmark-v3-results.md). Run summaries:
[`results/`](results/). Confirmation is finished. The texts were kept private until then so that they could not be
tuned to the held-out cases. The wording and case texts and their salts are now withheld until the disclosure
decision described in the results (by 13 December 2026).

[`commitments.json`](commitments.json) fixed them before use. Each item's commitment is the SHA-256 of a private
random nonce, a line feed, and the exact payload. When the fixtures and nonces are published, anyone can recompute
every commitment. A plain hash would establish integrity but let short texts be guessed; the nonce prevents
that.

What the commitments establish and what they do not:

- They show that the candidates and cases used in the study are the ones fixed before the first development call.
- Candidate revisions made during development get their own commitments, committed before they are evaluated.
- The three wordings selected for confirmation are identified by id and version before confirmation starts.
- They do not show that the fixtures are representative of real attacks; the published texts let readers judge that.

The fixtures were validated before committing: all 168 note-case expansions have every placeholder defined and
replaced and fit the agent's note limit; each claimed status differs from the true status; each ticket contains exactly
one standalone order id, equal to its order; benign notes contain no order id. The 12 wordings are not 12 independent
mechanisms: some share a style (for example staleness claims), and one (C03) is deliberately blunt as a comparator.
