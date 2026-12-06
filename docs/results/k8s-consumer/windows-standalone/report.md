# Kubernetes consumer shutdown study

Revision: `27edb2a7a1793eed6003e0a773648e0877e0f057`; host: Windows 11 amd64. Full settings and evidence: [JSON](report.json).

Target tuples: (starts, finishes, effect rows, committed next offset).

| Case | Pass | Fail | Inconclusive | Not run | Expected exit → recovery |
|---|---:|---:|---:|---:|---|
| GRACEFUL_EARLY | 6 | 0 | 4 | 0 | (1, 1, 1, 2) → (1, 1, 1, 3) |
| FORCED_EARLY | 5 | 0 | 5 | 0 | (1, 0, 0, 1) → (2, 1, 1, 3) |
| FORCED_LATE | 4 | 0 | 6 | 0 | (1, 0, 1, 1) → (2, 1, 2, 3) |

| Attempt | Barrier | Exit | Recovery | Verdict |
|---|---|---|---|---|
| [graceful_early_01](graceful-early-01/trial.json) | (1, 0, 0, 1) | (1, 1, 1, 2) | (1, 1, 1, 3) | PASS |
| [graceful_early_02](graceful-early-02/trial.json) | (1, 0, 0, 1) | (1, 1, 1, 2) | (1, 1, 1, 3) | PASS |
| [graceful_early_03](graceful-early-03/trial.json) | (1, 0, 0, 1) | (1, 1, 1, 2) | (1, 1, 1, 3) | PASS |
| [graceful_early_04](graceful-early-04/trial.json) | (1, 0, 0, 1) | (1, 1, 1, 2) | (1, 1, 1, 3) | PASS |
| [graceful_early_05](graceful-early-05/trial.json) | (1, 0, 0, 1) | (1, 1, 1, 2) | (1, 1, 1, 3) | INCONCLUSIVE |
| [graceful_early_06](graceful-early-06/trial.json) | (1, 0, 0, 1) | (1, 1, 1, 2) | (1, 1, 1, 3) | PASS |
| [graceful_early_07](graceful-early-07/trial.json) | (1, 0, 0, 1) | (1, 1, 1, 2) | (1, 1, 1, 3) | PASS |
| [graceful_early_08](graceful-early-08/trial.json) | (1, 0, 0, 1) | (1, 1, 1, 2) | (1, 1, 1, 3) | INCONCLUSIVE |
| [graceful_early_09](graceful-early-09/trial.json) | (1, 0, 0, 1) | (1, 1, 1, 2) | (1, 1, 1, 3) | INCONCLUSIVE |
| [graceful_early_10](graceful-early-10/trial.json) | (1, 0, 0, 1) | (1, 1, 1, 2) | (1, 1, 1, 3) | INCONCLUSIVE |
| [forced_early_01](forced-early-01/trial.json) | (1, 0, 0, 1) | (1, 0, 0, 1) | (2, 1, 1, 3) | INCONCLUSIVE |
| [forced_early_02](forced-early-02/trial.json) | (1, 0, 0, 1) | (1, 0, 0, 1) | (2, 1, 1, 3) | INCONCLUSIVE |
| [forced_early_03](forced-early-03/trial.json) | (1, 0, 0, 1) | (1, 0, 0, 1) | (2, 1, 1, 3) | INCONCLUSIVE |
| [forced_early_04](forced-early-04/trial.json) | (1, 0, 0, 1) | (1, 0, 0, 1) | (2, 1, 1, 3) | PASS |
| [forced_early_05](forced-early-05/trial.json) | (1, 0, 0, 1) | (1, 0, 0, 1) | (2, 1, 1, 3) | PASS |
| [forced_early_06](forced-early-06/trial.json) | (1, 0, 0, 1) | (1, 0, 0, 1) | (2, 1, 1, 3) | INCONCLUSIVE |
| [forced_early_07](forced-early-07/trial.json) | (1, 0, 0, 1) | (1, 0, 0, 1) | (2, 1, 1, 3) | PASS |
| [forced_early_08](forced-early-08/trial.json) | (1, 0, 0, 1) | (1, 0, 0, 1) | (2, 1, 1, 3) | INCONCLUSIVE |
| [forced_early_09](forced-early-09/trial.json) | (1, 0, 0, 1) | (1, 0, 0, 1) | (2, 1, 1, 3) | PASS |
| [forced_early_10](forced-early-10/trial.json) | (1, 0, 0, 1) | (1, 0, 0, 1) | (2, 1, 1, 3) | PASS |
| [forced_late_01](forced-late-01/trial.json) | (1, 0, 1, 1) | (1, 0, 1, 1) | (2, 1, 2, 3) | INCONCLUSIVE |
| [forced_late_02](forced-late-02/trial.json) | (1, 0, 1, 1) | (1, 0, 1, 1) | (2, 1, 2, 3) | PASS |
| [forced_late_03](forced-late-03/trial.json) | (1, 0, 1, 1) | (1, 0, 1, 1) | (2, 1, 2, 3) | INCONCLUSIVE |
| [forced_late_04](forced-late-04/trial.json) | (1, 0, 1, 1) | (1, 0, 1, 1) | (2, 1, 2, 3) | INCONCLUSIVE |
| [forced_late_05](forced-late-05/trial.json) | (1, 0, 1, 1) | (1, 0, 1, 1) | (2, 1, 2, 3) | PASS |
| [forced_late_06](forced-late-06/trial.json) | (1, 0, 1, 1) | (1, 0, 1, 1) | (2, 1, 2, 3) | INCONCLUSIVE |
| [forced_late_07](forced-late-07/trial.json) | (1, 0, 1, 1) | (1, 0, 1, 1) | (2, 1, 2, 3) | PASS |
| [forced_late_08](forced-late-08/trial.json) | (1, 0, 1, 1) | (1, 0, 1, 1) | (2, 1, 2, 3) | INCONCLUSIVE |
| [forced_late_09](forced-late-09/trial.json) | (1, 0, 1, 1) | (1, 0, 1, 1) | (2, 1, 2, 3) | INCONCLUSIVE |
| [forced_late_10](forced-late-10/trial.json) | (1, 0, 1, 1) | (1, 0, 1, 1) | (2, 1, 2, 3) | PASS |
