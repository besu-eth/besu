# Checking Hive coverage

The Hive workflow records the resolved Besu, Hive and workflow commits, local
client image ID, client configuration digest and simulator arguments in
`run-inputs.json`. Download it with the result artifact when investigating a
run. The manifest identifies the client build and invocation; it does not pin
remote fixture downloads or make every simulator image reproducible.

For a development-fork run, set `minimum_tests` and `expected_tests` on the
workflow dispatch. Each nonempty line in `expected_tests` is a Python regular
expression matched against `suite name/test name`. Use expressions for the
specific cases the run must exercise, rather than only a broad fork label.

The gate rejects missing result files, failed or unfinished cases, and runs
where too few tests passed. A skipped test cannot satisfy a required expression
or count toward the minimum. Hive reports skips through its result details;
the checker also recognizes an explicit `skipped` boolean when supplied by a
simulator. Unknown skip encodings require a corresponding checker update.

To check downloaded results locally:

```sh
EXPECTED_TESTS='FrameReceipt.*zero blobs' \
  python3 scripts/check_hive_coverage.py workspace/logs --minimum 1
python3 -m unittest discover -s scripts -p test_check_hive_coverage.py
```

Use the actual names emitted by the chosen simulator. A typo in a required
expression fails the job instead of producing a green run with no coverage.
