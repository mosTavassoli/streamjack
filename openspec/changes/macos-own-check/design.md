# Design

Both workflows call the shared router. This keeps the existing README-only rule and its fallback to running all
checks when the diff is unclear. Pull requests still use the router source from their base. The macOS workflow
uses only read access to repository contents; the main CI workflow grants the router extra read permissions for
its push-only GitHub lookups.

The Windows job keeps its existing check name. The macOS job keeps the same commands and runner, but no longer
has a `push` trigger. A manual run skips routing and runs the test. The Linux `verified` job and release-proof
artifact are unchanged.
