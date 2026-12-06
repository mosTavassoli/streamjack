# Kubernetes consumer shutdown study

Revision: `04593922d0d860edff2ad6c005145798bbd0a288`; host: Windows 11 amd64. Full settings and evidence: [JSON](report.json).

The run stopped early; see `runError` in the JSON report.

Target tuples: (starts, finishes, effect rows, committed next offset).

| Case | Pass | Fail | Inconclusive | Not run | Expected exit → recovery |
|---|---:|---:|---:|---:|---|
| GRACEFUL_EARLY | 0 | 0 | 0 | 10 | (1, 1, 1, 2) → (1, 1, 1, 3) |
| FORCED_EARLY | 0 | 0 | 0 | 10 | (1, 0, 0, 1) → (2, 1, 1, 3) |
| FORCED_LATE | 0 | 0 | 0 | 10 | (1, 0, 1, 1) → (2, 1, 2, 3) |

| Attempt | Barrier | Exit | Recovery | Verdict |
|---|---|---|---|---|
