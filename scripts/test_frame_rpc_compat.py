# SPDX-License-Identifier: Apache-2.0
"""Exercise the probe against missing fields and inconsistent RPC projections."""

import copy
import unittest

from frame_rpc_compat import check, validate
from unittest.mock import patch


class FrameRpcCompatTest(unittest.TestCase):
    def setUp(self):
        self.expected = {
            "transaction_hash": "0x" + "11" * 32,
            "payer": "0x" + "22" * 20,
            "frames": [{"mode": "0x1", "flags": "0x3", "executionGas": "0x100",
                        "stateGas": "0x0", "value": "0x0", "data": "0x"}],
            "frame_receipts": [{"status": "0x1", "outcome": "succeeded", "gasUsed": "0x10",
                                "executionGasUsed": "0x10", "stateGasUsed": "0x0", "logs": []}],
            "blob_count": 0,
        }
        self.transaction = {"type": "0x6", "hash": self.expected["transaction_hash"],
                            "blockHash": "0x" + "33" * 32, "transactionIndex": "0x1",
                            "frames": copy.deepcopy(self.expected["frames"])}
        self.receipt = {"type": "0x6", "transactionHash": self.expected["transaction_hash"],
                        "blockHash": self.transaction["blockHash"], "transactionIndex": "0x1",
                        "payer": self.expected["payer"],
                        "frameReceipts": copy.deepcopy(self.expected["frame_receipts"])}

    def test_complete_projections(self):
        validate(self.expected, self.transaction, self.receipt, [self.receipt])

    def test_omitted_frames(self):
        del self.transaction["frames"]
        with self.assertRaisesRegex(ValueError, "frames differ"):
            validate(self.expected, self.transaction, self.receipt, [self.receipt])

    def test_each_receipt_path_requires_fields(self):
        for field in ("payer", "frameReceipts"):
            for block_path in (False, True):
                with self.subTest(field=field, block_path=block_path):
                    broken = copy.deepcopy(self.receipt)
                    del broken[field]
                    with self.assertRaises(ValueError):
                        validate(self.expected, self.transaction,
                                 self.receipt if block_path else broken,
                                 [broken if block_path else self.receipt])

    def test_zero_blob_fields_must_be_absent_even_if_null(self):
        for value in (None, "0x0"):
            for field in ("blobGasUsed", "blobGasPrice"):
                broken = dict(self.receipt, **{field: value})
                with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                    validate(self.expected, self.transaction, broken, [broken])

    def test_blob_fields_are_required_and_compared(self):
        self.expected.update(blob_count=1, blobGasUsed="0x20000", blobGasPrice="0x1")
        with self.assertRaises(ValueError):
            validate(self.expected, self.transaction, self.receipt, [self.receipt])
        self.receipt.update(blobGasUsed="0x20000", blobGasPrice="0x1")
        validate(self.expected, self.transaction, self.receipt, [self.receipt])
        broken = dict(self.receipt, blobGasUsed="0x0")
        with self.assertRaises(ValueError):
            validate(self.expected, self.transaction, self.receipt, [broken])

    def test_changed_frame_outcome_is_detected(self):
        for outcome in ("failed", "rolledBack", "skipped"):
            broken = copy.deepcopy(self.receipt)
            broken["frameReceipts"][0]["outcome"] = outcome
            with self.subTest(outcome=outcome), self.assertRaises(ValueError):
                validate(self.expected, self.transaction, self.receipt, [broken])

    def test_missing_duplicate_and_reorged_receipts(self):
        for receipts in ([], [self.receipt, self.receipt],
                         [dict(self.receipt, blockHash="0x" + "44" * 32)]):
            with self.subTest(receipts=receipts), self.assertRaises(ValueError):
                validate(self.expected, self.transaction, self.receipt, receipts)

    def test_null_transaction_is_not_a_pass(self):
        with self.assertRaises(ValueError):
            validate(self.expected, None, self.receipt, [self.receipt])

    def test_probe_uses_receipt_block_hash_not_latest(self):
        with patch("frame_rpc_compat.rpc", side_effect=[self.transaction, self.receipt,
                                                       [self.receipt]]) as rpc:
            check("http://localhost:8545", self.expected)
            self.assertEqual(rpc.call_args.args[1:],
                             ("eth_getBlockReceipts", [self.receipt["blockHash"]]))


if __name__ == "__main__":
    unittest.main()
