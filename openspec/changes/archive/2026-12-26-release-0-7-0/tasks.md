## 1. Prepare

- [x] 1.1 Get maintainer approval for this plan. Do not wait for a macOS runner to prepare the release.
- [x] 1.2 Update versions, docs, and the changelog. The bundled sample already references the unversioned download name.

## 2. Verify and release

- [x] 2.1 Read the diff and run `mvn -Pall verify` (all 17 modules passed). The packaged CLI sample reported `CLEAN`
  in an empty folder with disposable Kafka; the other JAR reported version 0.7.0.
- [x] 2.2 Get SOL review, address findings, and have the fixes checked before opening the PR. SOL approved after the
  changelog clarified that the Windows experiment flagged possible loss in the known SmallRye case.
- [ ] 2.3 Wait for the maintainer to merge. On the merged commit, confirm Linux and Windows pass and that any
  unsuccessful macOS check is a confirmed runner-capacity cancellation, not a test failure. Build assets from that commit.
- [ ] 2.4 Show the release notes and asset list to the maintainer. Publish only after approval, then verify the
  downloadable CLI and sample.
