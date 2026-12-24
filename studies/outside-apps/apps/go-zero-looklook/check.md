# go-zero-looklook: what we check

Written on 2026-12-24, after two runs without a kill and before the first kill.

- **Version:** v1.0.7, commit `fdd7dadc4f6a0ce1bed13c92255577bdd4345605`, unchanged. This is a demo project. This is
  configuration attempt 1 of 3, and it worked.
- **What runs:** `order-mq` reads payment messages from Kafka and calls `order-rpc`, which changes the order in MySQL.
  Only `order-mq` is killed. MySQL, Redis and `order-rpc` keep running.
- **Configuration:** [`order-mq.yaml`](order-mq.yaml) and [`order-rpc.yaml`](order-rpc.yaml). They are the project's own
  settings with our addresses, and without monitoring and tracing. The table comes from the project's own SQL file.
- **Records:** 30 unpaid orders are in the database at the start. Then one "paid" message per order, every half second, on
  one partition as in the project's setup.
- **Right result:** every order is paid (`trade_state` 1) and was changed exactly once (`version` 1).
- **Lost:** Kafka was told that the payment is done, but the order is still unpaid.
- **Also a problem:** an order that was changed more than once.
- **Not a problem:** a payment message that is handled again without changing the order.
- **What the project promises:** we found nothing about crashes in its documentation.
- **Known before the kills:** the Kafka library it uses also commits when handling fails (`ForceCommit`, on by default). A
  loss that this causes without our kill is not a finding for our method. We would report it separately.
- **Waiting:** it commits every second. We wait until nothing changed for 8 seconds, and at least 45 seconds for a missing
  result.
- **Kill points:** both sides of the first five commits, chosen by the test in its own run without a kill.
