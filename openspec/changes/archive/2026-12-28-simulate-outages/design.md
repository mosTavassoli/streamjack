# Design

The start is `OutageRelay`, the relay of the Jitsu experiment (branch `hunt-three-apps`, not merged yet). It becomes one class in `streamjack-consumer`, inside the runner, next to the Kafka proxy of `explore`. It needs no new module or
dependency and knows nothing about databases: it passes bytes on.

## Order of one trial

1. The usual checks. `listen` must be free and `target` must accept a connection, or the trial is rejected.
2. The relay starts before the app and stays until the trial ends, because the restarted app uses it too.
3. The app starts and the records are sent, as today.
4. The text is seen. From this moment nothing passes to the database on any connection, including new ones. Answers from
   the database still pass. Bytes that arrived together with the text are held too.
5. `killAfterMillis` is counted from there, not from the last record. `schedule.toleranceMillis` applies.
6. After the app is confirmed dead, the relay drops what it held and closes the old connections. Only then does it pass
   traffic again. Held data must never reach the database late, because that could hide a loss.
7. Restart and checks as today. The outage happens only once, so sending the text again does nothing.

## Decisions

- **Start at a text, not at a time.** Then the outage hits a known record, whatever the speed of the computer. The text is
  searched across packet borders. A text that every record contains would hit the first one, so the guide says to pick a unique
  one.
- **The outage lasts until the app is dead.** The experiment used a fixed 15 seconds. This is simpler and cannot end too
  early.
- **At most 60 seconds of waiting for the text**, counted from the last record sent.
- **`schedule.stopAfterMillis` and `outage` together are an error.** Two kill times would be unclear.
- **`spec.stop.command` works**, because an app in a container needs it.
- **The result command does not go through the relay.** It uses its own address and still works during the outage.

## Review

ASTRA found 10 points, and all were fixed. The main one: a blocked connection could delay the start of the outage, and with it
the kill, and the result still counted. Now the start is taken at once, and a write that stays blocked makes the trial not
verified. Also: a text after the 60 seconds no longer counts, a connection broken by the database is reported, and data of
the dead app cannot pass even if the relay itself has a problem.

SOL then found that a failed outage was `NOT VERIFIED` on the screen but `NOT_CLEAN` in `summary.json`, that the relay closed
both directions when only one side had ended, and that a text after the deadline still started an outage. These are fixed.

Accepted:

- Data passed on before the text can arrive after it, even after the kill, from a buffer of the operating system. It can hide a
  loss of the record it belongs to. A write still blocked in the relay after 250 ms is noticed, a full system buffer is not. SOL
  showed this with a database that does not read. The guide and the design page say so.
- The kill waits until all records are sent. If that makes it late, the trial is a missed window. The guide says so.
- The kill time is the start of the stop command, as in every `run`. The guide asks for a command that kills at once.
- A connection of the dead app that reaches this computer only after the app is confirmed dead would count as a new one. On one
  computer this is very unlikely, and we have not seen it.
- If the runner itself hangs for over 60 seconds right after the last record, a late text can still start an outage. The trial is a
  missed window in any case.
- If the app has ended its side, a database that then breaks the connection is not reported. Some databases do that normally.

## Risks

- The relay accepts data that the database never gets. A real network does this too: a write succeeds when it is in the
  buffer of the computer. It is no proof that the database stored it.
- A `POSSIBLE LOSS` can come from the outage alone, without the kill. It is a loss either way, but the guide must not say
  that the kill caused it.
- The app may give up waiting before the kill and handle the error. That is a valid test of its error handling.
- Jitsu puts failed records into its own retry topic. If we did not look there, a waiting record would look lost. The
  Jitsu file must name that topic as the DLQ, and we check that its records keep their key.
