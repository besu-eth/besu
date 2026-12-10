# Optimistic parallel transaction processing

This document explains how Besu executes the transactions of a block in parallel when the block has no block access list. On mainnet, that is every block before Amsterdam. It covers `OptimisticConcurrentTransactionProcessor` and `HandoffTransactionProcessor`, which extends it. Blocks with a block access list go through `BalConcurrentTransactionProcessor`, which this document does not cover. It is written for developers who are new to this part of the code.

- [Where the processor runs](#where-the-processor-runs)
- [The example block](#the-example-block)
- [Speculative runs](#speculative-runs)
- [Balance changes](#balance-changes)
- [Same-sender chains](#same-sender-chains)
- [Read/write sets](#readwrite-sets)
- [Refreshes](#refreshes)
- [Heavy runs and waits](#heavy-runs-and-waits)
- [Threads](#threads)
- [Tests](#tests)
- [Where to start reading](#where-to-start-reading)
- [Glossary](#glossary)

## Where the processor runs

When Besu imports a block, through `engine_newPayload`, `blocks import` or sync, `MainnetBlockValidator.validateAndProcessBlock` validates the header against its parent. `AbstractBlockProcessor.processBlock` then does the following, in order:

1. **System calls** before the first transaction: the parent beacon block root (EIP-4788) and the block hash history (EIP-2935).
2. **Starting parallel execution** with `startParallelExecution`. The processor starts running the block's transactions on other threads before the first one is executed.
3. **The transaction loop.** For each transaction in block order: get its result, from the processor or by executing it, then commit it to the block's updater, add up its gas and create its receipt.
4. **After the loop:** the blob gas check, withdrawals, execution requests (EIP-7685) and rewards.
5. **Outputs and persist.** Before anything is persisted, `BlockBodyValidator.validateBody` checks the outputs against the header: gas used, receipts root, logs bloom and requests. `worldState.persist` then computes the state root, compares it with the header's and writes the new state.

The thread that runs this loop is called **block processing** in the rest of this document. Everything else follows one rule:

> After transaction *i*, the block's state must be exactly the state that executing transactions 0 to *i* one after another would leave.

Parallel execution can only save time; it never decides what the block's state is. Whenever a result from another thread might differ from what executing the transaction at its turn would give, block processing executes the transaction itself.

On Bonsai with `--bonsai-parallel-tx-processing-enabled`, which is the default, the block processor is `MainnetParallelBlockProcessor`. On Forest, or with parallel processing off, `MainnetBlockProcessor` executes every transaction in the loop itself. `MainnetParallelBlockProcessor.startParallelExecution` picks a processor for each block:

| Block | Processor |
|---|---|
| No block access list | `HandoffTransactionProcessor`, which extends `OptimisticConcurrentTransactionProcessor`, on EVM v1 and v2 |
| Has a block access list (Amsterdam) | `BalConcurrentTransactionProcessor`, not covered here. With `--Xbal-perfect-parallelization-enabled=false`, these blocks use the handoff processor as well. |

A block access list (EIP-7928) states which accounts and slots each transaction touches and the values it leaves there, so the BAL processor knows every transaction's inputs in advance. The optimistic processor has no such list. It learns what a transaction touches only by running it.

They all extend `ParallelBlockTransactionProcessor`:

- `runAsyncBlock` starts the work for the block.
- `getProcessingResult` returns the result for the transaction block processing has reached, or nothing, in which case block processing executes the transaction itself.
- `onExecutedSequentially` tells the processor what a transaction that block processing executed itself changed.
- `abort` ends the block's work.

## The example block

The rest of this document follows one made-up block of 13 transactions. A mainnet block has about 250 transactions, most of them independent of each other.

| # | Transaction | Sender | What makes it hard |
|---|---|---|---|
| 0 | swap, pool P | A | writes pool P's price |
| 1 | ETH transfer to I | B | raises I's balance |
| 2 | WETH deposit | C | adds to WETH's balance |
| 3 | WETH deposit | F | adds to WETH's balance after tx 2 |
| 4 | swap, pool Q, private | E, nonce n | its sender is unknown when the block arrives |
| 5 | USDC transfer, private | E, nonce n+1 | same sender as tx 4, next nonce |
| 6 | batch call, 8.6 Mgas | G | one long run |
| 7 | swap, pool P | D | reads pool P after tx 0 wrote it |
| 8 | approve token X | J, nonce m | sender known from the transaction pool |
| 9 | swap X, pool R | J, nonce m+1 | same sender as tx 8; needs its approval |
| 10 | swap, pool S | I | its sender received ETH in tx 1 |
| 11 | swap, pool P | H | reads pool P after tx 0 and tx 7 wrote it |
| 12 | swap, pool S | K | reads pool S after tx 10 wrote it |

Private transactions are sent straight to a builder, so the node has not recovered their senders when the block arrives.

The timeline in [Same-sender chains](#same-sender-chains) is schematic. It keeps the order of events and rough proportions, not measured times, and it shows six workers where a node has one per core. Time runs left to right and each row is a thread. The top row is block processing, with the transaction numbers above it.

- **Blue:** a speculative run, and block processing taking its result.
- **Orange:** block processing executes the transaction itself.
- **Grey:** the start and end of the block, sender recovery, and runs that fail their nonce check.
- **Hatched:** a run that is thrown away.
- **+:** block processing takes the result and carries a balance change over to the block, as [Balance changes](#balance-changes) explains.

## Speculative runs

`OptimisticConcurrentTransactionProcessor.runAsyncBlock` hands every transaction to the block's worker threads. Each worker runs its transaction alone on the parent state, in an accumulator of its own, and keeps what it read and wrote together with the result (`ParallelizedTransactionContext`). A worker skips a transaction that block processing has already reached.

When block processing reaches a transaction, `getProcessingResult` does three things:

1. If the transaction's run has not finished, block processing executes the transaction itself and the run is thrown away. The handoff processor first waits for a run that has started, as [Heavy runs and waits](#heavy-runs-and-waits) explains.
2. `TransactionCollisionDetector.carryOverIfNoCollision` checks whether the earlier transactions of the block changed anything the run touched: the nonce, balance or code of an account, a storage slot, or storage that was cleared. A run that touched the coinbase account usually finds its balance changed, since every transaction with a priority fee pays the fee to it. A change to a balance, or to a balance and a nonce, is often no collision, as [Balance changes](#balance-changes) explains.
3. Without a collision, block processing **takes** the result: it imports the run's changes into the block's accumulator and credits the transaction's fee to the coinbase account, which the run kept aside. A run whose transaction touched the coinbase account itself already holds the fee, as [The coinbase account](#balance-changes) explains.

A reverted or halted result is taken like a successful one when nothing it read has changed. An invalid result is never taken.

A collision means the run read something that has changed since, so block processing executes the transaction itself. The run still helped, because what it read is now in the caches.

## Balance changes

Many transactions touch an account whose balance an earlier transaction of the block changed: a payment to WETH, to the Uniswap v4 pool manager, to the ERC-4337 entry point, or to an account that received ETH earlier in the block. Most of them only add to that balance, or only need it to be large enough for what they spend. Their result still holds when the transaction's balance change is carried over to the balance the block has reached.

**Balance observations.** The EVM reports which balances a transaction depends on. BALANCE, SELFBALANCE and SELFDESTRUCT report through `WorldUpdater.observeBalance`, and so does a value-carrying CALL, CREATE or PAY whose balance is too small. One whose balance is large enough reports by how much it was large enough (`observeSufficientBalance`). Each updater sends the reports straight to the updater that records them, which it looks up once when it is created (`WorldUpdater.balanceObserver()`); an updater that does not say otherwise reports where its parent does. Only a worker's accumulator records them (`recordBalanceObservations`), keeping the smallest margin per account.

**When a balance change is carried over.** An earlier transaction may have changed the balance of an account the run touched, but not its code. That is no collision when all of these hold:

- If the block changed the account's nonce, the account has no code, the nonce was not zero before or after, and the run did not read its exact value. Calling or paying an account does not read the nonce. The exact value is read for the transaction's sender, for an EIP-7702 authority, and to create a contract from the account. A creation in a frame that reverts leaves the nonce as it was although the created address depended on it, so an account with code, which can create, does not qualify. Emptiness and the collision check of a contract created at the account's address only ask whether the nonce is zero.
- The run did not observe the account's balance.
- The account is not empty in the parent state, at the transaction's turn or after the run. Whether an account is empty decides call costs and state clearing.
- If the account is the transaction's sender, the block only raised its balance. The upfront cost and every spending the run observed sufficed on the parent's balance, so they suffice on a higher one.
- For any other account, the run only added to the balance, or the block's balance plus the smallest margin still covers the balance the run started from, so every spending would still find enough.

When block processing takes such a result, it sets each of these balances to the block's balance plus the run's change, in the state and, when a block access list is being built, in its post balance. Where the block changed the nonce, the block's nonce stays.

**The coinbase account.** Every transaction with a priority fee pays the fee to the coinbase account, so a run that touched the coinbase account, such as a direct payment to the block's builder, usually finds a changed balance. The same rules apply to it as to any other account. Such a run already holds its own fee, so block processing does not credit the fee again. A zero fee still touches the coinbase account, and state clearing then deletes it if it is empty. The result of a run leaves out a coinbase account the transaction touched only for its fee, and such a deletion with it. So a run that deleted the coinbase account collides when the block holds it as an existing empty account. When the block does not hold it, as on a network with free gas whose coinbase account does not exist, the transaction creates it and state clearing deletes it again, so its result is taken.

A chained result, described next, carries no balance change over.

## Same-sender chains

On the parent state, a sender's second transaction in a block fails its nonce check, because the first one has not happened there. Block processing then executes it with nothing in the caches. Chains run the transactions of one sender in order instead.

**Chains.** The transactions of one sender run in order on one worker, each on the state the one before it left (`runChain`). A chain holds at most 64 transactions, and the sender's later ones run alone. Each member's result carries the changes of the members before it, which block processing checks and imports again, so without the cap a chain would cost the square of its length.

**Taking a chained result.** A chained result is taken when, for everything it touched, the block holds at its turn the value the chain started from: the predecessor's value where the predecessor touched it, the parent's otherwise. Storage cleared on either side is a collision, and so is touching the coinbase account beyond its fee. A deletion of it follows [The coinbase account](#balance-changes). No balance change is carried over.

**Where a chain stops.** A member whose run fails with an error is reported and executed by block processing, and so are the members after it. An invalid member ends the chain as well, because the sender's next transaction would fail its nonce check. So does a member that block processing reaches before it ran: the members after it would run without the state it leaves.

**Warm-ups.** While a chain runs, each later member is also executed once against the parent state on the I/O thread pool (`warmUp`). Its nonce and gas payment checks are relaxed, as its predecessors have not run there, and the result is discarded. What the member reads is then cached by the time its turn comes, in the chain or, if the chain stopped before it, in block processing.

**Unknown senders and late chains.** The transaction pool knows the senders of the transactions it saw, but not of those sent to builders directly. Those transactions run alone at first. Their senders are recovered on the block's workers, eight per task. The recoveries are queued behind the block's first runs, twice as many as there are worker threads, and ahead of the rest. Once every sender is recovered, the unknown transactions that turn out to share a sender run again as a **late chain**, together with that sender's transactions the transaction pool knew (`chainUnknownSenders`). A late chain continues from the last result that already ran on the state before it: the run of the last known transaction before the first unknown one, or the first unknown one's own run. Block processing prefers a late-chained result to the transaction's run alone. A signature that recovers no key leaves its transaction unchained.

![The example block on the optimistic processor with same-sender chains](images/optimistic-processor.svg)

In the figure:

1. The runs start once block processing has made the system calls, and block processing gets to tx 0 right away. Tx 0's run has only just started, so block processing executes tx 0 itself and the run is thrown away.
2. J's two transactions run as one chain on one worker. Tx 9 runs on the state tx 8 left, and block processing takes both results.
3. E's transactions were private. Tx 5's own run fails its nonce check, because tx 4 has not happened on the parent state.
4. Once E is recovered, a late chain runs tx 5 on the result of tx 4's run. Block processing gets to tx 5 before the chain ends, so it executes tx 5 itself and the chain is thrown away. A transaction further into the block leaves a late chain more time.
5. Tx 3's deposit adds to WETH's balance, which tx 2 changed. The deposit does not read that balance, so block processing takes its result and adds the deposit to the balance tx 2 left.
6. The batch call's run is long. Block processing reaches the call before the run ends, throws the run away and executes the call from the start. That alone takes more than a third of the block.
7. Tx 7, 11 and 12 collide, on pool P, pool P and pool S. Block processing executes them.
8. Tx 1 raised the balance of tx 10's sender. Tx 10's run paid for its gas from the parent's balance, which was lower, so block processing takes its result and carries its payment over to the balance tx 1 left.

Without chains, block processing executes tx 9 as well, 7 of the 13 transactions instead of 6. The dashed line marks where that block ends.

## Read/write sets

`BlockReadWriteSets` records what each speculative run of a block read and wrote, and finds the runs whose inputs changed before block processing reaches them. Running such a transaction again on the new values is a **refresh**. `HandoffTransactionProcessor` runs the refreshes, as [Refreshes](#refreshes) describes.

**Read/write sets.** When a run finishes, `BlockReadWriteSets.ReadWriteSet.of` records its **read/write set**. Every storage slot in the run's accumulator counts as read, with the value the run started from: its seed, the value its chain predecessor left, or the parent's value, in that order. Every slot whose value changed counts as written. Storage the run cleared is kept separately. Creating a contract clears its storage too, which counts only where the account had storage when the run started.

Block access lists and trie logs describe similar changes. The writers side of the index is what a block access list's storage changes would be if every run's result held: for each slot, the value each transaction leaves. Finding the value before a position works like `BlockAccessListOverlay` finding the latest change before a transaction index. What a block access list lacks is the read side: it names the slots a transaction read but not the values it read, and building one for every run before Amsterdam would track every slot access. A trie log keeps only the parent's value of a slot and leaves out slots read as empty. The runs' accumulators hold a slot's parent and end values, but not the value a chained or refreshed run started from, and finding the value before a position from them would mean scanning every earlier run. A read/write set keeps both the value a run started from and the parent's value, for every slot it read. Positions here are transaction indexes, one lower than a block access list's index of the same transaction.

**The index.** `BlockReadWriteSets` indexes the read/write sets by slot: for each slot, its writers and readers by position, plus the latest read/write set of each position. A stored read/write set is compared, read by read, with the value the read/write sets before it leave in that slot, which is the latest writer's value. A different value **invalidates** it, because the run read a value the block will not have at its turn. Its writes in turn invalidate the readers after it that read something else.

**Reports from block processing.** Block processing reports each transaction it takes or executes (`reportTaken`, `reportExecuted`). The writes of the read/write set it took, or of the transaction it executed, replace what was indexed for the position, which can be a refresh stored after the take. Neither is invalidated again, and its read/write set is dropped. The reports are queued and `applyReported` indexes them on another thread, so block processing never waits for the index's lock.

**Seeds.** `takeInvalidated` returns the first invalidated position after the one block processing reaches next, with the values the read/write sets before it leave in the slots its run read. These **seeds** are the values a refresh starts from. A position whose reads all hold again is no longer invalidated, and the take moves on. `seedFor` returns that value for any slot, so that a refresh that reads a slot its run did not can start it from there too. The take counts each refresh it returns, and returns none once the block has no refreshes left.

**Settled first.** `takeInvalidated` skips a position that is not **settled**: one where the latest writer before it of a slot it read is invalidated or being refreshed itself, and block processing's report of that writer is not indexed yet. A refresh seeded with such a writer's value would read a value about to change, and would be invalidated again. This holds for the transaction block processing reaches next, and for one it has reached, too: when block processing executes it itself, its writes change. A position counts as being refreshed from `takeInvalidated` until `refreshEnds`, which comes after its new read/write set is stored and wakes the workers. `takeInvalidated` skips a position being refreshed, so that two workers never refresh the same position; one invalidated again meanwhile is taken again after `refreshEnds`. It also skips a position a refresh can't help: a chain member, one that cleared storage, and one that read a slot no longer tracked, which gets no seed. Such a position stays invalidated, so its readers wait for block processing's report of it. The take checks a position, computes its seeds and counts its refresh in one section under the lock, which also reads the position block processing has reached, so that every position it returns is refreshed.

A few limits keep the index cheap:

- A slot with more than 64 writers is no longer tracked, and a run that read such a slot gets no seeds.
- A slot's readers past the 64th are not indexed. Later writes don't invalidate them, but they still get seeds.
- A read/write set whose run cleared storage is marked as not refreshable.
- A block starts at most 128 refreshes.

The system calls before the block's first transaction (EIP-4788 beacon roots, EIP-2935 block hashes) write slots that the runs read at the parent's value. The index doesn't record those writes, so it doesn't invalidate the runs that read them, and their refreshes get no seeds for them. The take rejects such a run, as it does without the index.

## Refreshes

`HandoffTransactionProcessor` extends the optimistic processor and runs every block the BAL processor does not, on EVM v1 and v2. Everything the optimistic processor does still applies. In addition, it runs a transaction whose run read values the block will not have again on the new values, before block processing gets there.

**Storing read/write sets.** Each run that finishes with a valid result stores its read/write set (`onRunFinished`), runs alone and chained runs alike.

**The refresh workers.** Three refresh workers per block (`refreshInvalidated`) index the reports from block processing and take the settled invalidated positions nearest to block processing first. They leave the transaction block processing reaches next to block processing. A worker with nothing to take waits until an invalidation, the end of a refresh, a report of an executed transaction or the end of the block (`waitForWork`), which wakes every waiting worker, or for at most 2 ms. A refresh (`runSeeded`) runs the transaction on the parent state, with each slot it loads started from its seed, which the transaction sees as the slot's original value. Its read/write set replaces the old one and is checked like any other, so a refresh whose seeds change in turn is invalidated again. A chain member after the first is not refreshed: it ran on its predecessor's result, which a refresh on the parent state lacks. Without a refresh executor, which the tests use, block processing runs the refreshes the workers would itself before each transaction (`nextInvalidated`, then `refresh`), so that the tests know which results are taken.

**Seeds on load.** The refresh's world state has a `RefreshAccumulator`, which sets a slot's seed when it loads the slot (`onStorageValueLoaded`), as the BAL accumulator applies its overlay. A slot the refresh reads beyond its seeds starts from the value the read/write sets before it leave there (`moreSeeds`), if any writes it. The accumulator records the values it set, so that the refresh's read/write set reads those slots at them, and a seed of a slot the refresh doesn't load is no read. It loads the parent's value at once as the slot's prior, since the run's world state is closed by the time the take reads it.

**Taking a refreshed result.** When block processing reaches a transaction whose latest read/write set is a refresh, it takes the transaction's runs over (`takeOverRuns`) and checks the refreshed result first (`takeOrRejectRefresh`). Its storage is checked against its read/write set (`carryOverRefreshIfNoCollision`): for each slot the refresh read, the block must hold at the transaction's turn the value the refresh started from, its seed or the parent's value. A refresh that cleared storage is not taken. Accounts collide, and balance and nonce changes are carried over, as for any run. If the refresh is rejected, block processing checks the transaction's run as the optimistic processor does. The run can hold when its refresh doesn't: a refresh starts from the writes the runs before it predict, and when the transaction right before it is executed and doesn't make its predicted write, it is too late for another refresh, while the block may still hold the value the run read.

**Block processing never waits for a refresh.** If no refresh of a transaction has finished when block processing gets there, block processing takes or rejects the transaction's earlier run as the optimistic processor does. When it executes a transaction itself, `onExecutedSequentially` reports the transaction's writes before they are committed, and a refresh worker indexes them.

In the example block, tx 7, 11 and 12 read pool prices that earlier transactions of the block change. Their refreshes run on those prices, and block processing takes the ones that hold when it gets there instead of executing the transactions.

## Heavy runs and waits

**Heavy runs.** The handoff processor runs a transaction whose gas limit is 2,000,000 or more alone on a pool of its own (`runExecutor`), with half as many threads as there are cores. Such a run starts as soon as the block does, instead of queueing behind the light runs, and the light runs don't queue behind it. Chains and late chains stay on the block's workers.

**Waiting for a run that has started.** When block processing reaches a transaction whose run alone has started but not ended, it waits for the run, for at most half a second (`takeOverRuns`, `startedRunWait`), instead of throwing the run away and executing the transaction from the start. A run that has started is ahead of block processing, and if its result collides, what it read is cached. Block processing doesn't wait for a run that hasn't started, which a worker then skips, nor for a chained run or a late chain, and it still never waits for a refresh. The optimistic processor on its own doesn't wait.

In the example block, block processing waits for tx 0's run, which has just started, and takes its result. Tx 6's batch call runs on the heavy pool from the start of the block, so block processing waits for the rest of its run instead of executing the call from the start.

**The preloads of a taken result.** Taking a result imports its changes into the block's accumulator. The import submits a trie preload for each account and slot the result changed, and merges the result's slot hashes into the block's. Both only warm caches for the state root, so the handoff processor leaves them to a thread of its own (`importTaken`, which calls `importStateChangesFromSource` with an executor), and block processing only puts the values in place.

## Threads

| Thread | Count | Runs |
|---|---|---|
| block processing | 1 | the transaction loop: takes results and executes the rest |
| `besu-block-cpu-N` | one per core | runs, chains, late chains, sender recovery |
| `besu-block-heavy-N` | one per two cores | the runs alone of heavy transactions |
| `besu-block-io-N` | two per core | warm-ups of chain members |
| `besu-block-refresh-N` | three per block | the refreshes of a block |
| `besu-block-preload-0` | 1 | the trie preloads of taken results |

The system properties `besu.block.cpuThreads`, `besu.block.heavyRunThreads` and `besu.block.ioThreads` change the counts.

## Tests

- `TransactionCollisionDetectorTest` tests the collision rules, for runs alone, chained runs and refreshes, and when a balance change is carried over.
- `BalanceObservationTest` in the `evm` module tests that the operations report the balances they depend on.
- `OptimisticTransactionProcessorUnitTest` tests chains, where they stop, sender recovery, late chains, warm-ups, the seeds a refresh starts the slots it loads from, where heavy runs go and which runs block processing waits for.
- `BonsaiWorldStateUpdateAccumulatorTest` tests which trie paths an import preloads, also when it leaves them to an executor.
- `RefreshAccumulatorTest` tests which value a slot a refresh loads starts from, and that its prior stays the parent's.
- `BlockReadWriteSetsTest` tests what a read/write set records, the slot index, invalidation, reports, seeds and which positions are settled.
- `HandoffParallelBlockProcessorIntegrationTest` imports blocks on EVM v1 and v2, before Amsterdam and from Amsterdam on while they build their block access list, with refreshes on their worker and before each transaction, and compares the outcome with sequential execution.
- `OptimisticParallelBlockProcessorIntegrationTest` imports blocks on a genesis built at runtime and compares the outcome with sequential execution. Its reuse tests run on both processors, the handoff processor with its refreshes before each transaction.

```
./gradlew :ethereum:core:test --tests 'org.hyperledger.besu.ethereum.mainnet.parallelization.*'
```

## Where to start reading

1. `AbstractBlockProcessor.processBlock`: the loop and the rule it keeps.
2. `MainnetParallelBlockProcessor`: picking the processor, and falling back to execution.
3. `OptimisticConcurrentTransactionProcessor`: runs, chains, late chains, warm-ups and takes.
4. `TransactionCollisionDetector`: what counts as a collision, for runs alone and chained runs, and which balance changes are carried over.
5. `BlockReadWriteSets`: read/write sets, the slot index and seeds.
6. `HandoffTransactionProcessor`: storing read/write sets, the refresh workers, taking refreshed results, heavy runs and waiting for runs.

## Glossary

- **Block processing:** the thread that runs the transaction loop. It alone decides the block's state.
- **Speculative run:** a transaction executed on another thread before block processing reaches it.
- **Take:** block processing using a run's result instead of executing the transaction.
- **Collision:** something a run touched changed in the block before the run's turn, so its result cannot be taken.
- **Carry-over:** taking a result although an earlier transaction changed a balance it touched, by adding the run's change to the block's balance.
- **Chain:** a sender's transactions run in order on one worker, each on the state the one before it left.
- **Late chain:** a chain formed once the senders the transaction pool did not know are recovered, after their transactions already ran alone.
- **Warm-up:** a chain member executed once against the parent state, only so that what it reads is cached.
- **Read/write set:** the storage slots a run read, with the values it read, and the slots it wrote.
- **Invalidated:** a read/write set whose run read a slot at a value the transactions before it no longer leave there.
- **Seed:** the value the transactions before a refresh leave in a slot in its read/write set.
- **Refresh:** a transaction run again on its seeds after its read/write set was invalidated.
- **Heavy transaction:** one whose gas limit is 2,000,000 or more. Its run alone goes to a pool of its own.
