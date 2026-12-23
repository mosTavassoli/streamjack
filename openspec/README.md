# What each pull request changed

Every pull request adds one [OpenSpec](https://github.com/Fission-AI/OpenSpec) change, so that we can later see what was
done and why.

| Where | What it holds |
|---|---|
| `changes/<name>/` | A change in progress |
| `changes/archive/<date>-<name>/` | A finished change |
| `specs/` | What the tool does now, built up from finished changes |

To understand a change, read its files in this order:

1. `proposal.md`: why, what changed, and what was left out
2. `specs/`: the behavior, as requirements with examples
3. `design.md`: how it works, decisions, reviews, and known risks
4. `tasks.md`: what was done and how it was checked

## In a pull request

1. Create `changes/<name>/` before coding. Keep it short and update it when the plan changes.
2. If behavior does not change, put `skip_specs: true` in `.openspec.yaml` and leave out `specs/`.
3. Check it: `npx --yes @fission-ai/openspec@2.4.2 validate --all --strict`
4. After approval, archive it as the last commit before merging:
   `npx --yes @fission-ai/openspec@2.4.2 archive <name> --yes`

In a change, link to other files from the repository root, like `/docs/design.md`. Archiving moves the folder, which
breaks relative links.

The commands need Node.js 22.20 or later. Building streamjack does not. OpenSpec collects anonymous usage data; set
`OPENSPEC_TELEMETRY=0` to turn it off.

Specs here cover only behavior added since 2026-12-23. For everything else, see the [design](../docs/design.md). An
architecture decision still gets an [ADR](../docs/adr/); link to it instead of repeating it.
