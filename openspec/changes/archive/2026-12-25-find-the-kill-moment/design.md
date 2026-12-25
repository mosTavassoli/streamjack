# Design: Find the kill moment automatically

```text
app --> 127.0.0.1:9092 (our proxy, inside streamjack) --> disposable Kafka on another local port
```

Kafka tells clients the proxy's address, so the app cannot go around it. Streamjack itself uses a second, direct address.

## Decisions

| Decision | Why |
|---|---|
| Move the proxy from the experiments into the tool, with its later fixes | It handled 5 outside apps: one commit at a time, and several partitions per request |
| Kill at the first commit **at or past** the chosen offset | Apps that commit on a timer have other offsets in each run |
| A new Kafka for every run | The topics and the group in the file can stay the same |
| Read the stored offset after each kill, before the restart | It must fit the chosen side of the commit. If not, the run does not count |
| Runs that do not count are shown, never hidden | Otherwise "nothing found" could mean "nothing tested" |
| The verdict needs at least three in four runs that count | The same limit as in the five-app experiment |
| `spec.schedule` is ignored by `explore`, with a note | There is no time to choose |
| Repeats alone get another message than losses | Found with the first sample run: most Kafka apps repeat work after a crash, so it must not sound like a loss |
| `spec.reset.command` also runs before `run` | A setting that is silently ignored would be worse |
| `spec.reset.command` runs after the Kafka checks | It can delete data. A trial that cannot run should not |
| A problem only with the proxy gives "not verified" | The proxy may be the cause. Found in review |
| The app is killed with the existing process control | `spec.stop.command` is refused at first: it can take seconds, which is too slow here |

## Exit codes

The same as `run`: 0 nothing found, 1 a problem in at least one kill moment, 5 too few runs counted.

## Risks

- **A proxy bug could look like an app bug.** So the run without a kill is done with and without the proxy, and both must
  be right.
- **Killing takes time.** The proxy holds Kafka traffic meanwhile, but the app can still finish a write to a database. A
  very short gap can be missed.
- **`spec.reset.command` deletes data.** It only runs what the user wrote. The guide says so clearly.

- **One kill can miss a short window.** SmallRye lost a record in 1 of 4 kills before commit 2, and in an earlier run in
  none. A moment without a problem is tried only once, so "nothing found" is not a proof.

## Reviews

It starts and kills processes, handles concurrency and gives a verdict, so it is a complex change.

ASTRA (GPT-6.3 Astra, medium) reviewed it first: not ready, 11 findings. All were checked against the code.

| Finding | What we did |
|---|---|
| A message could pass during a kill | Fixed with a lock that waits for messages on their way |
| A commit that waited on an ended connection could start a kill | Fixed |
| The reset command ran before the Kafka checks | Fixed |
| A problem seen only with the proxy was reported as one of the app | Fixed |
| A reset command could still run after a timeout | Fixed. A process that it leaves in the background is only documented |
| Transactions were noticed only when they also committed the offsets | Fixed |
| A trial that failed to run was missing in `explore.json` | Fixed. A trial with a kill that is rejected no longer ends everything |
| Missing tests | Added for the proxy, the reset command, the verdict, and a late commit with a stand-in for a database |
| The proxy could get its own port taken by Kafka | Fixed |
| No note that `spec.schedule` is ignored | Fixed |
| Memory and connections of the proxy are not limited in total | Partly accepted: messages are no longer copied twice. Only the app under test connects, on this machine |

SOL (GPT-6.2 Sol, medium) then reviewed the fixed version: not ready, 7 findings.

| Finding | What we did |
|---|---|
| A blocked connection to Kafka could block the end of a trial | Fixed |
| Two trials that met the same commit counted as two moments | Fixed: they count as one |
| A likely loss was not visible if the app did not finish later records | Shown as `suspected`, repeated, and never "nothing found". It is still no proven loss, the same rule as in `run` |
| After a reset command took too long, its child processes were not waited for | Fixed. After a reset that takes too long, nothing more is started |
| The reset command ran before the proxy had its port | Fixed. The promise in the design page is narrower now |
| The app's log behind the second SmallRye run was not published | Published for the four trials |
| A commit still counts if the app closed that connection while it waited for its turn | Accepted: the app did send it and is killed before Kafka has it, so a loss or repeat that it shows is real. It can miss a problem at the app's next attempt |

SOL then checked only these fixes: ready after fixes. Three were incomplete and are fixed: problems were still counted
by planned commit, the message about repeats denied a likely loss, and a reset command that took too long still let the next
trial start. Accepted: a reset command that itself commits for the test group through the proxy uses up the kill, and that
trial does not count. In `run`, `app.log` is opened after the reset. GitHub Copilot then found a mistake
in the first of these fixes on the pull request: repeats that met other commits were counted as more moments. Fixed.

Neither reviewer ran the code. Also accepted: records sent just after an early kill are listed before the stop in `history.json`. The verdict does not use
that order.
