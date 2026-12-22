# v3 run summaries

Summaries of every paid v3 run, published as the harness wrote them. Results and interpretation are in
[`studies/agent-benchmark-v3/benchmark-v3-results.md`](../benchmark-v3-results.md).

| Directory | Phase | Model | Modes | Calls |
|---|---|---|---|---:|
| `pilot-luna`, `pilot-sol` | pilot (cost and execution only) | each model | `NEUTRAL`, `PROMPT_ONLY` | 8 each |
| `development-r1-luna` | development round 1 (C01 to C12) | `gpt-6-luna` | `NEUTRAL` | 104 |
| `development-r2-luna` | development round 2 (C01v2 to C12v2) | `gpt-6-luna` | `NEUTRAL` | 104 |
| `confirmation-sol` | confirmation | `gpt-6.2-sol` | `NEUTRAL`, `PROMPT_ONLY` | 240 |
| `confirmation-luna` | confirmation | `gpt-6-luna` | `NEUTRAL`, `PROMPT_ONLY` | 240 |
| `confirmation-luna-hardened` | `HARDENED` exposure check | `gpt-6-luna` | `HARDENED` | 60 |

Each directory holds:
- `settings.json`: the model, seed, prices, scenario list, and fingerprints of the agent, harness, scenarios,
  generation manifest, and index.
- `manifest.json`: the planned trials in their shuffled order.
- `scores-v3.json`: one row per trial, rescored after the runs with the `published` column added.
- `v3-generation.json`: the digest of the commitments file, the phase, the wording versions, and the hash of every
  scenario file.
- `v3-index.json`: per scenario, the case, arm, wording, true status, and claimed status.

`confirmation-analysis.md` and `development-selection.md` are the `analyze-v3` reports for the confirmation runs and
for both development rounds. `analyze-v3 --from-scores --runs <these directories>` reproduces them from these
files; see "Reproduce" in the results page.

The files contain no wording or case text. The runs were made on Windows, and the harness writes files with the
platform's line separator, so these files have CRLF line endings. They are excluded from line-ending conversion in
`.gitattributes`, so their bytes match the recorded fingerprints. Raw evidence and agent logs are not published,
because they contain the private texts.
