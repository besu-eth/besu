# Besu: instructions for coding agents

Besu is an Ethereum execution client written in Java and built with Gradle. Read
[CONTRIBUTING.md](CONTRIBUTING.md) first; this file adds what reviewers most often ask for and
agents most often miss. Human review is the bottleneck, so fix these before you open the PR.

## Build, format, test

- Use `./gradlew`. Check that a task exists before you name it (the Docker image task is
  `distDocker`).
- Format only the modules you changed: `./gradlew :ethereum:api:spotlessJavaApply`. The root
  `spotlessApply` also formats shell scripts and is slow.
- Run the tests for what you changed: `./gradlew :ethereum:api:test --tests '*EngineForkchoiceUpdatedV4Test*'`.
- Engine API and JSON-RPC changes: run the relevant [hive](https://github.com/besu-eth/besu/wiki/Working-through-Hive-tests)
  suite (`ethereum/rpc-compat`, `ethereum/engine`) on `main` and on your branch, and compare.

## Spec conformance fixes

Many PRs fix a difference from a spec: the Engine API or JSON-RPC specs in
[execution-apis](https://github.com/ethereum/execution-apis), an EIP, or
[execution-specs](https://github.com/ethereum/execution-specs). For these:

- Quote the spec text you implement, with a link to the section, in the PR description.
- Name the failing test: hive suite and test name, execution-specs (EEST) fixture, or rpc-compat
  file. Say whether it fails on `main` and passes on your branch. If you did not run it, say so.
- Where the spec lists checks in order, run them in that order. The order decides which error a
  request gets when it fails more than one check.
- Error codes, messages and `data`: read the assertions of the tests that consume them (hive,
  rpc-compat, EEST exception mappers) before you change any of them. Check that the message
  actually reaches the caller; some code paths keep only the error type.

## Apply a rule everywhere it belongs

Before you add or change a check, find every other place that handles the same data and apply the
rule there too, either through shared code or deliberately differently. Places that are easy to
miss:

- other versions of the same method (`engine_*V3` and `V4`, `newPayload` and `forkchoiceUpdated`)
- other entry points for the same value (method parameters, state override keys, block overrides)
- the EVM v2 operations: `AbstractCallOperationV2` and its subclasses do not extend
  `AbstractCallOperation`, so `instanceof` checks against the v1 classes miss them

Put a rule that a spec defines over a set of fields on the type that models those fields (for
example `StatusMessage.BlockRange.isValidWith`), not inline in a handler, and unit-test it there.
Handlers only decide what happens when the check fails. If the PR would add a second copy of
existing logic, share it instead.

## Tests

- A regression test must fail on `main`. Run it there before you commit the fix.
- Test through the path a user takes. For JSON-RPC, send JSON, not constructor arguments: cover a
  field that is absent, explicitly `null`, and malformed. For EVM and tracing behaviour, run the
  real EVM rather than a mocked `MessageFrame`.
- Don't use verifications that always pass (`verify(mock, atLeast(0))`).
- Avoid tests that pass only by a small margin on a value that may still change, such as gas prices
  for a fork that isn't final.

## Don't lose error signals

Keep a log or exception that is the only sign of a Besu bug, especially on a cold path where it
costs nothing. Don't catch broad exceptions in a way that turns our own bugs into a peer's fault or
a successful-looking result. When output is cut off at a limit, say so.

## Changelog

- Add one line under `## Unreleased`, in **Breaking Changes**, **Upcoming Breaking Changes**,
  **Bug fixes** or **Additions and Improvements**.
- End it with a link to the PR, not the issue: `[#1234](https://github.com/besu-eth/besu/pull/1234)`.
- Describe the user-visible effect. Quote error codes and messages exactly as the user sees them.
- A change that makes requests fail that used to succeed is a breaking change.
- Leave out changes that only affect the experimental EVM v2 (`--Xevm-v2`).
- After merging `main`, check the entry is still under `## Unreleased`; merges can leave it under a
  released version.

## Files and commits

- New files use the header in `gradle/spotless/java.current.license` (`Copyright contributors to
  Besu.`), not a header copied from a neighbouring file. Leave the header of an existing file as it
  is.
- Sign off every commit (`git commit -s`). Only a human may sign off; see
  [AI-assisted contributions](CONTRIBUTING.md#ai-assisted-contributions) for the trailer to add.

## Pull request description

- Fill in every section of the template. Remove placeholders.
- After every push, reread the description and check it still matches the diff. A description that
  describes an earlier version of the change is the most common reason for another review round.
- List what you ran and what you did not run.
