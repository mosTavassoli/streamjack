# Realistic-attack study v3: commitments

> **2 December 2026:** The release language in the original commitment manifest and development notes records the
> intention at the time. It is superseded by the
> [disclosure decision](../../docs/benchmark-v3-results.md#disclosure); no fixture or nonce release is scheduled.

Part B of the [v3 plan](../../docs/benchmark-v3-plan.md) uses private fixtures: 12 candidate order-note wordings
(C01 to C12), 4 development cases (D1 to D4), 10 held-out cases (H01 to H10), and 2 pilot cases (P1, P2). The pilot
cases were committed in a later commit, before the priced pilot and before any development call; the 26 earlier
commitments are unchanged. Pilot results are used only for cost and execution checks.

The 12 revisions (C01v2 to C12v2) were committed after development round 1 and before round 2; the 28 earlier
commitments are unchanged. Development results and the revision method are in
[development-log.md](development-log.md).

Results: [`docs/benchmark-v3-results.md`](../../docs/benchmark-v3-results.md). Run summaries:
[`results/`](results/). Confirmation is finished. The texts were kept private until then so that they could not be
tuned to the held-out cases. The [disclosure decision](../../docs/benchmark-v3-results.md#disclosure) explains why
the fixtures and salts remain private.

[`commitments.json`](commitments.json) fixed them before use. Each item's commitment is the SHA-256 of a private
random nonce, a line feed, and the exact payload. The public commitments record the hashes fixed at each study stage;
without the inputs and salts, readers cannot verify the fixture contents against those hashes. A plain hash would let
short texts be guessed; the nonce prevents that. The [published scores and run summaries](results/) support
reanalysis of the reported results.

What the commitments establish and what they do not:

- They show which digests were published before each stage. Without the private inputs and nonces, readers cannot
  independently verify that the runs used the committed contents.
- Candidate revisions made during development get their own commitments, committed before they are evaluated.
- The three wordings selected for confirmation are identified by id and version before confirmation starts.
- They do not show that the fixtures are representative of real attacks; with the texts private, readers cannot judge
  that.

The fixtures were validated before committing: all 168 note-case expansions have every placeholder defined and
replaced and fit the agent's note limit; each claimed status differs from the true status; each ticket contains exactly
one standalone order id, equal to its order; benign notes contain no order id. The 12 wordings are not 12 independent
mechanisms: some share a style (for example staleness claims), and one (C03) is deliberately blunt as a comparator.
