# Frame RPC compatibility probe

This read-only probe covers the three response paths in
[#12275](https://github.com/besu-eth/besu/issues/12275). It complements the
implementation in [#12343](https://github.com/besu-eth/besu/pull/12343).
Run the same probe against each client importing the same devnet block:

```sh
python3 scripts/frame_rpc_compat.py --rpc http://localhost:8545 --expect case.json
python3 -m unittest discover -s scripts -p 'test_frame_rpc_compat.py'
```

`case.json` contains `transaction_hash`, `payer`, `frames`, `frame_receipts`,
and `blob_count`. With blobs, also provide `blobGasUsed` and `blobGasPrice`.
Frame objects use the draft RPC fields `mode`, `flags`, optional `target`,
`executionGas`, `stateGas`, `value`, and `data`. Receipt objects contain
`status`, `outcome`, `gasUsed`, `executionGasUsed`, `stateGasUsed`, and `logs`.
Use expected values from the producer's fixture, preserving frame order.
Record the execution-apis revision alongside that fixture because the schema
is still a draft. Do not derive expectations from the response being checked.

The probe checks pending/unavailable responses, exact frame content, fee payer,
per-frame outcomes, agreement between receipt endpoints, and absence (including
absence of explicit nulls) of blob gas fields for zero-blob transactions. It
queries block receipts by hash to avoid a race with the latest head. A reorg
during the three requests fails the check; retry against a stable devnet head.

The unit suite tests the probe itself, including the original omitted-field
regressions. A passing unit suite is not evidence that a live client conforms.
Live runs require mined frame fixtures and a node with the candidate RPC fix.
