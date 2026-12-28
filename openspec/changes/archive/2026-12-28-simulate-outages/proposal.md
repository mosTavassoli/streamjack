# Proposal: Kill an app while its database is out of reach

> Status: approved on 2026-12-27, before any code was written.

## Why

Streamjack can kill an app, but everything around the app always works. Some apps lose a record only when two things
go wrong together: the database does not answer, and the app dies while it waits.

We found such a loss in Jitsu ([#1737](https://github.com/jitsucom/jitsu/issues/1737)) with test code written for that
experiment. Killed during an outage, it lost the waiting record, and again in 3 of 3 repeats. With a healthy database it
lost nothing in 10 kill runs. The released tool cannot do this test.

## What Changes

One new optional setting for `run`:

```yaml
spec:
  outage:
    listen: "127.0.0.1:15432"   # your app connects here instead of to its database
    target: "127.0.0.1:5432"    # the real, disposable database
    startWhenSent: "order-25"   # the outage starts when the app sends this text
    killAfterMillis: 8000       # then the app is killed this much later
```

1. Streamjack passes all traffic between the app and the database on, unchanged.
2. When the app sends the chosen text, nothing new is passed on to the database. The connection stays open and silent, like a
   network that stopped working.
3. After `killAfterMillis` the app is killed. What had not reached the database is dropped.
4. The database can be reached again, the app is restarted, and every record is checked as today.

A record that Kafka counts as done but that is nowhere is a `POSSIBLE LOSS`. The verdicts do not change.

If the text is never seen, the app dies too early, or the kill comes too late, the result is `NOT VERIFIED`. It is never
`CLEAN`, because the planned test did not happen.

## Is It Good Enough?

- **Must pass:** the normal CLI and one YAML file, without any code for Jitsu, report the record that waited in the outage as
  a possible loss in 3 of 3 runs. The same file without `outage` reports no loss.
- **Control:** a small app of ours that commits only after the database answered must lose nothing.
- Setting up containers, a table and topics is allowed. If Jitsu needs anything else, we stop and decide again.

This shows that the tool can catch a bug we already know. Whether it finds unknown ones is the next step, on new apps.

## Safety

- Both addresses must be on this computer (`127.0.0.1`). This keeps the test away from production databases.
- Streamjack never writes the traffic to a file or a log. It reports only times and the number of dropped bytes.

## Out of Scope

- Outages in `explore`. It refuses a file with `outage`. First we see if the simple version is useful.
- An outage without a kill, several outages, slow answers, refused connections, and Kafka outages.
- Encrypted or compressed database connections, because the text cannot be seen in them.
- The Svix bug. It is a repeat after a kill at a commit, not an outage. It gets its own check.
- An app in a container on plain Linux, unless it uses the host's network. Docker Desktop can reach `127.0.0.1` of the
  computer through `host.docker.internal`.

## Impact

- `streamjack.dev/v1alpha1` gets an optional setting. Old files keep working and give the same result.
- `summary.json` gets an `outage` part, only when the setting is used.
- Guide, README, `docs/design.md`, and the changelog.
- It changes a contract and has concurrent code, so it needs the full review: ASTRA, then SOL.
