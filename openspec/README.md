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

## How we work

Work in this order. Nothing is pushed before step 5.

1. **OpenSpec:** create `changes/<name>/` before coding. Keep it short. The maintainer approves the plan.
2. **Apply:** write the code and tests. If the plan changes, update the change folder first.
3. **Read the code:** the author reads the whole diff and runs the build before asking anyone else.
4. **Review:** the maintainer and SOL (GPT-6.2 Sol) review it. Complex changes also get a review by ASTRA
   (GPT-6.3 Astra). Fix the findings and record accepted risks in `design.md`.
5. **Pull request:** push and open it only after the reviews are done.

A change is complex if it affects a versioned contract, a verdict, security, process or container lifecycle, or
concurrency. If in doubt, treat it as complex.

- If behavior does not change, put `skip_specs: true` in `.openspec.yaml` and leave out `specs/`.
- Check the files: `npx --yes @fission-ai/openspec@2.4.2 validate --all --strict`
- After approval, archive the change as the last commit before merging:
  `npx --yes @fission-ai/openspec@2.4.2 archive <name> --yes`

In a change, link to other files from the repository root, like `/docs/design.md`. Archiving moves the folder, which
breaks relative links.

The commands need Node.js 22.20 or later. Building streamjack does not. OpenSpec collects anonymous usage data; set
`OPENSPEC_TELEMETRY=0` to turn it off.

Specs here cover only behavior added since 2026-12-23. For everything else, see the [design](../docs/design.md). An
architecture decision still gets an [ADR](../docs/adr/); link to it instead of repeating it.
