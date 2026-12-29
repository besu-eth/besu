# SPDX-License-Identifier: Apache-2.0
"""Check a mined frame transaction across the three public RPC lookup paths.

Supply expectations from the transaction producer and execution fixture, not
from a snapshot of the client under test. This probe never submits transactions.
"""

import argparse
import json
import re
import urllib.request
from pathlib import Path


def require(condition, message):
    if not condition:
        raise ValueError(message)


def validate(expected, transaction, receipt, block_receipts):
    """Compare frame data and receipt projections with independent expectations."""
    require(isinstance(transaction, dict), "transaction unavailable")
    require(isinstance(receipt, dict), "receipt unavailable")
    require(isinstance(block_receipts, list), "block receipts unavailable")
    require(transaction.get("type") == "0x6", "not a frame transaction")
    require(transaction.get("hash") == expected["transaction_hash"], "wrong transaction")
    require(transaction.get("frames") == expected["frames"], "frames differ")
    require(receipt.get("type") == "0x6", "wrong receipt type")
    require(receipt.get("transactionHash") == expected["transaction_hash"], "wrong receipt")
    require(transaction.get("blockHash") is not None, "transaction is pending")
    require(transaction["blockHash"] == receipt.get("blockHash"), "block hashes differ")
    require(transaction.get("transactionIndex") == receipt.get("transactionIndex"),
            "transaction indices differ")
    matches = [item for item in block_receipts if isinstance(item, dict)
               and item.get("transactionHash") == expected["transaction_hash"]]
    require(len(matches) == 1, "block receipts must contain the transaction exactly once")
    for label, item in (("receipt", receipt), ("block receipt", matches[0])):
        require(item.get("payer") == expected["payer"], f"{label}: payer differs")
        require(item.get("frameReceipts") == expected["frame_receipts"],
                f"{label}: frame receipts differ")
        for field in ("type", "blockHash", "transactionHash", "transactionIndex",
                      "payer", "frameReceipts"):
            require(item.get(field) == receipt.get(field), f"{label}: {field} differs")
        if expected["blob_count"] == 0:
            require("blobGasUsed" not in item and "blobGasPrice" not in item,
                    f"{label}: zero-blob receipt exposes blob gas fields")
        else:
            for field in ("blobGasUsed", "blobGasPrice"):
                value = item.get(field)
                require(isinstance(value, str) and
                        re.fullmatch(r"0x(?:0|[1-9a-f][0-9a-f]*)", value),
                        f"{label}: missing or invalid {field}")
                require(value == expected[field], f"{label}: {field} differs")


def rpc(url, method, params):
    payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    request = urllib.request.Request(url, json.dumps(payload).encode(),
                                     {"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=15) as response:
        message = json.load(response)
    require(message.get("jsonrpc") == "2.0" and message.get("id") == 1,
            f"{method}: invalid response envelope")
    require("error" not in message and "result" in message, f"{method}: RPC failed")
    return message["result"]


def check(url, expected):
    tx_hash = expected["transaction_hash"]
    transaction = rpc(url, "eth_getTransactionByHash", [tx_hash])
    receipt = rpc(url, "eth_getTransactionReceipt", [tx_hash])
    require(isinstance(receipt, dict) and receipt.get("blockHash"), "receipt unavailable")
    block_receipts = rpc(url, "eth_getBlockReceipts", [receipt["blockHash"]])
    validate(expected, transaction, receipt, block_receipts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rpc", required=True)
    parser.add_argument("--expect", required=True, type=Path)
    args = parser.parse_args()
    check(args.rpc, json.loads(args.expect.read_text()))
    print("Frame RPC compatibility checks passed")


if __name__ == "__main__":
    main()
