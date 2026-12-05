
## PR description
<!-- One sentence on why reviewers should prioritize this, then what changed. -->

## Fixed Issue(s)
<!-- Please link to fixed issue(s) here using format: fixes #<issue number> -->
<!-- Example: "fixes #2" -->

## Spec reference
<!-- For a fix or feature defined by a spec (Engine API, JSON-RPC, EIP, execution-specs, devp2p):
     link the section and quote the text you implement. Delete this section otherwise. -->

## Evidence
<!-- What you ran, and what you didn't. For a spec fix, name the failing test (hive suite and test,
     EEST fixture or rpc-compat file) and whether it fails on main and passes on this branch.
     Before you request review, check this description still matches the diff. -->

### Thanks for sending a pull request! Have you done the following?

- [ ] Checked out our [contribution guidelines](https://github.com/besu-eth/besu/blob/main/CONTRIBUTING.md)? If you used a coding agent, it should follow [AGENTS.md](https://github.com/besu-eth/besu/blob/main/AGENTS.md).
- [ ] Considered documentation and added the `doc-change-required` label to this PR if updates are required in the [Besu documentation](https://github.com/besu-eth/besu-docs).
- [ ] Considered the changelog and [included an update if required](https://github.com/besu-eth/besu/blob/main/CONTRIBUTING.md#changelog).
- [ ] For database changes (e.g. KeyValueSegmentIdentifier) considered compatibility and performed forwards and backwards compatibility tests

### Locally, you can run these tests to catch failures early:

- [ ] spotless: `./gradlew spotlessApply`
- [ ] unit tests: `./gradlew build`
- [ ] acceptance tests: `./gradlew acceptanceTest`
- [ ] integration tests: `./gradlew integrationTest`
- [ ] reference tests: `./gradlew ethereum:referenceTests:referenceTests`
- [ ] hive tests: [Engine or other RPCs modified?](https://github.com/besu-eth/besu/wiki/Working-through-Hive-tests)


