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
| The app is killed with the existing process control | `spec.stop.command` is refused at first: it can take seconds, which is too slow here |

## Exit codes

The same as `run`: 0 nothing found, 1 a problem in at least one kill moment, 5 too few runs counted.

## Risks

- **A proxy bug could look like an app bug.** So the run without a kill is done with and without the proxy, and both must
  be right.
- **Killing takes time.** The proxy holds Kafka traffic meanwhile, but the app can still finish a write to a database. A
  very short gap can be missed.
- **`spec.reset.command` deletes data.** It only runs what the user wrote. The guide says so clearly.

## Reviews

It starts and kills processes, handles concurrency and gives a verdict, so it is a complex change.
