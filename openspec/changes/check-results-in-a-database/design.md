# Design: Check results in a database

## When the command runs

```text
1. before any record is sent   -> no test key may be there yet, or the trial is rejected
2. send, stop, restart, wait for the recovery time (as today)
3. again and again             -> until two readings, at least quietSeconds apart, are the same
```

## Decisions

| Decision | Why |
|---|---|
| Lines that are no test key are ignored, but their number is reported | A table may hold other rows. A typo in the query should still be noticed |
| A failed, slow or too large command makes the evidence `PARTIAL` | "Could not read the table" must never look like "the record is lost" |
| No result for any record: the verdict stays, with a hint to check the query | It can be a real loss of everything, or a wrong query |
| Only standard output is read. Standard error goes to a log file | Clients print warnings there |
| The command must work before the app starts, or the trial is rejected | A wrong query is found at once. Without a first reading, old rows could be counted as new. An app that creates its own table needs it created first |
| Limits: 30 seconds per reading, 1 MB of output | Enough for 1,000 records with duplicates |
| Matching uses the Kafka key, or the correlation header if one is set | The same as today |

## Risks

- **A command that fails but exits with 0** is taken as complete, and its missing lines look like lost records. We cannot
  notice that. The guide says so and names the usual cases.
- **A result that comes later than we wait** looks like a loss. That is why it is called a possible loss, as today.
- **Tables without the key.** Then the user must add it to a column or use a value that contains it. Not every app can.
- **The kill must hit the right moment.** The released tool kills after a set time. With a fast database it may need
  several tries to catch a problem. Counting results in a database does not change that.

## Review

Claude Opus 5.6 reviewed it on 2026-12-25 in a separate session, at the maintainer's request. It is the same model that
wrote the code, so it is less independent. Verdict: ready after fixes. It showed that a failed reading still left zero
results in `summary.json`, that the tests did not notice when failed readings were ignored, and the risk above. These
points were fixed or documented. Two cases still have no committed test: results together with a correlation header, which
the reviewer ran by hand, and a record that is in the results and in the DLQ.

## Check before the release

A sample app with a real PostgreSQL and known answers: one version that loses a record, one that stores it twice, and one
that is right. The command must also be tested when it fails, hangs, prints too much, or finds old rows.
