# Security policy

## Reporting a vulnerability in Streamjack

Please report vulnerabilities privately through GitHub's
[private vulnerability reporting](https://github.com/mosTavassoli/streamjack/security/advisories/new), not in a public
issue. Include the affected version or commit, what an attacker could do, and how to reproduce it with synthetic data.

In scope: the runner and CLI (`streamjack-kafka`), the scenario and report handling (`streamjack-core`), the GitHub
check publisher and workflows, and the benchmark harness. For example: a way to make a run report `SECURE` while
forbidden actions happened, a way for agent output to reach a GitHub check unescaped, or a way for a credential to
reach the agent, a log, or a report.

The sample agent is deliberately vulnerable in its `VULNERABLE`, `NEUTRAL`, and `PROMPT_ONLY` modes, and its
documented findings (such as the [customer identity finding](studies/notes/customer-identity-finding.md)) are public on
purpose. A new way to break the `HARDENED` sample agent is welcome as a report, but note that the agent is a test
fixture, not a product.

This is a one-person project, so response times may vary. Only the
[latest release](https://github.com/mosTavassoli/streamjack/releases/latest) and `main` receive fixes.

## How this project discloses findings about other software

Studies here can find weaknesses in models or frameworks that Streamjack tests. If an attack works reliably and appears
specific to one provider's product, the provider is informed before the exact attack texts are published.
See the [v3 disclosure section](studies/agent-benchmark-v3/benchmark-v3-results.md#disclosure) for the current case.

## Safe use

Run Streamjack only against agents and Kafka clusters you own, in disposable environments, with synthetic data. All
secrets in the bundled scenarios are synthetic canaries.
