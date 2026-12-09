# Parallel transaction processing

Block processing, the loop in `AbstractBlockProcessor.processBlock`, executes a block's transactions one after another. This package runs them on other threads ahead of time, so that block processing can often use a result instead of executing the transaction. A result is only used when it is what executing the transaction at its turn would give. Otherwise block processing executes the transaction itself. Parallel execution saves time, but never changes the block's result.

For a step-by-step walkthrough with an example block, see [Optimistic parallel transaction processing](../../../../../../../../../../../docs/block-processing/optimistic-parallel-processing.md).

## How a block goes through it

1. `MainnetParallelBlockProcessor` picks a processor for the block and calls `runAsyncBlock`, which starts running the transactions on other threads.
2. For each transaction, block processing calls `getProcessingResult`, which returns a result to use or nothing.
3. If nothing, block processing executes the transaction and calls `onExecutedSequentially` with what it changed.
4. `abort` ends the block's work.

## Classes

| Class | What it does |
|---|---|
| `MainnetParallelBlockProcessor` | The block processor on Bonsai with parallel processing on (the default). Picks the processor for each block. If a block without a block access list fails, runs it again without parallel processing. |
| `ParallelBlockTransactionProcessor` | Base class with the calls above. |
| `BalConcurrentTransactionProcessor` | Blocks with a block access list (Amsterdam). The list gives each transaction its inputs up front. `prefetch/BalPrefetcher` loads the accounts and slots it names. |
| `OptimisticConcurrentTransactionProcessor` | Runs each transaction on the parent block's state, a sender's transactions in order. A result is used only if the transactions before it didn't change what it touched. |
| `HandoffTransactionProcessor` | Used for blocks without a block access list. Extends the optimistic processor: when earlier transactions change a value a run read, it runs the transaction again on the new value before block processing gets there. |
| `TransactionCollisionDetector` | Decides whether a result can be used, and which balance changes are added on top of it. |
| `BlockReadWriteSets` | The storage slots each run read and wrote. Finds the runs to repeat and the values to start them from. |
| `ParallelizedTransactionContext` | One run's result and the state changes it made. |
| `BlockProcessingExecutors` | The thread pools. |

## Good to know

- Block processing never waits for an optimistic or handoff run. A run that hasn't finished in time is cancelled, and the transaction is executed.
- The integration tests in this package's test directory process each block both ways and compare the state root, the block access list and the trie log.
