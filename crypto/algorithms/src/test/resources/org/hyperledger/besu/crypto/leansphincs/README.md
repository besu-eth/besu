# leanSPHINCS test vector

`python_key0_0.yaml` is the vector `python_key0_0` of `evm/test/LeanSphincs.t.sol` in [ethereum/lean-sphincs](https://github.com/ethereum/lean-sphincs) at commit `e03316dff00781c6e11a9ddaba15d3f6b63a87d5`, the commit that EIP-8141 pins for `LEANSPHINCS_VERIFIER`.
The repository's Python reference signer, `evm/sphincs.py`, made it with `evm/gen.py`.
The test passes the vector to its verifier as `verify(P, root, m0, m1, sig)`, with each value in a 32-byte word. Here, `public_key` is `P || root`, the first 18 bytes of each word, and `message` is `m0 || m1`, the first 4 bytes of `m1`; the remaining bytes of those words are zero.
ethereum/lean-sphincs is released under MIT or Apache-2.0.

Besu keeps this one vector to check its own wrapper, and to fail if lean-pq stops matching the pinned specification.
