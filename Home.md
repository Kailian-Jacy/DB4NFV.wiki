# DB4NFV: An Transactional Streaming  Processing Engine for NFV Racing States

# Solving Case

---

# Pros & Limitation

---

Pros:

- Scaling well.
- High throughput with decent latency.

Cons:

- Implemented only on single machine multiple threads. Optimized for multi-threads but not for distributed system.
- Simple operator handler pattern. Each handler could have multiple input state but only one write output. Complex data structure like hashmap could not be implemented.
- Single thread constructing dependency topology until now, which could be the temporary limitation of scaling.

## What’s especially good compared to MorphStream?

- **Eliminating the border created by batching disposal to access better efficiency**. By nature, transactions comes streaming without batch border, adding this border enables convenient disposal but resulting high latency. Our system uses nature border of transaction: When it’s triggered, it borns and goes disposal; when all the dependency it requires ready, it’s executed to produce timely results; when all the results it produced out-of-date to become useless to newer transactions, all resources released. Nature lifecycle brought clean logic and max efficiency in theory.
- **Properly introduce streaming transactions to network field**.
- **Lock-free storage with cyclic ring buffer**.
- **Written in Rust**. A language of performance comparable to C++.
- (Option. Is it valuable?) **Use runtime information, estimate the runtime for each operation, support complex strategy to arrange execution order of operations**. By default, we choose to dispose earlier nodes to make uncommitted graph thin, so abortion cost would decrease and enable lower variance of latency.

# System Architecture

---

## Working Principle

Briefly:

1. VNFs send transactions.
2. Engine receive, decompose each transaction to state accesses.
3. Engine analyze the dependency of state accesses with a DAG (Directed Acyclic Graph).
4. Execute the state accesses with maximum parallelism.
5. Return result to VNFs or report abortion, revert states modification back.

## System Guarantee

ACID Transactions implemented:

- Atomic: commit or reversion.
- Consistency: clean modification on states.
- Isolation: each transactions sees the very state it was dispatched.
- Durability: saved to centered DB once committed.

## Tech Stack

- Simple VNFs: C++.
- VNF Runtime: C++. Deeply modified from `libVNF`
    - libVNF: https://www.cse.iitb.ac.in/~mythili/research/papers/2018-libvnf-socc.pdf
- TSPE engine runtime: Rust.

# Implementation

---

## API Design

## Storage API

Storage hidden under traits. Anyone fulfilling this traits can be used as storage engine.

Exposing API: 

- Write:
    - reset_version(table, key, ts);
        - Mark version to be empty. Used when event is rolled back for aborted parents.
        - Frequency: Moderate. Often linear (parent being reset would cause son reset);
    - write_version(table, key, ts, value);
        - Write temporary staged result. Used for accepted events.
        - Frequency: Very often.
    - copy_last_version(table, key, ts);
        - Used for aborted event. Copy last version and pass to parents.
        - Frequency: Moderate. The same as reset_version.
- Delete:
    - release_version(table, key, ts);
        - Delete version from database.
        - Frequency: Could be very rare. Deletion could easily be designed to happen in batch, since deletion does not have to be in time. Same ts, multiple version for same key.
- Read:
    - get_version(table, key, ts);
        - Get actual state from database. When states required to process version.
        - Frequency: Very often. For every event. Visited states often in similar timestamp.

Character:

- Simple operations. Single thread writing for each state version.
- Write / Delete happens in the order or time stamp.

Could be promoted largely. But I believe such simple database may not be the bottleneck. 

## Special Cases

Normally, we let the nodes to be executed when dependency for nodes are fulfilled.

Write-Read-Write Sequence:

- Strong constraint: Read when write finished.
- Next write could happen but not cover the state to be used.

Write-Write Sequence:

- Could be executed at the same time.
- Leave a blank.

## Execution Sequence

First, let me propose the whole execution sequence. Here comes the execution sequence in the view of each transaction. 

We must state that, **Streaming in, Construction and Execution are ALL IN PARALLEL, FULLY ASYNCHRONOUS**. We implemented the system in a streaming way rather than batching.

### Streaming in

When we receives transactions (With events encompassed inside), we sort them to make correct order. We have an ordered transaction queue.

### TPG Construction

Then comes construction stage. `construct_thread` will:

- Fetch transaction and make Nodes.
- Decompose events from transactions, link with dependent nodes. The last modifier of each state has been stored in a hashmap.
- So we also know the dependency between transactions. We make another TPG to express transaction dependency.
- Atomically set event state to be READY to be executed.
- If there is no dependency, push the event node into ready queue.
- If there is dependency unfulfilled, the event will be reached when parents events node finished.

### Execution

Then event nodes comes to execution stage. A group of `execution_threads` will:

- Get ready event nodes (All dependent states are updated to the correct version). Thread get event nodes either from ready queue or from last finished events(Introduced later). So they must be ready.
- Try to get states demanded for this event node. Go to the database, and fetch the corresponding version of states.
- Try to execute the handler bind to this event node. Produce the result to write.
- There are two possible results returned by the handler. `ACCEPT` or `ABORT`.
    - `ACCEPT` Cause staging the output to database. The versioned result would be stored in a lock-free cyclic buffer for other event handlers usage. And then it would check if transactions needs to be committed or garbage-collected.
    - `ABORT` Cause all the events in the transaction to be aborted and roll back the related state change.
- Then it goes to the next node.

There are tons of tricky details to be unveiled. Let’s go through them one by one.

## Further details

### When to Commit or Mark Transaction as garbage?

As suggested more below, the commitment of a transaction can only happens when:

- The last event in the transaction accepted.
- The parent transactions committed.

The second situation is non-negligible. If we allow a transaction to be committed before all the parents does, it would be a disaster: if the parents transactions has to roll back, so will this transaction because he used the wrong results produced by parents! But changing a committed result is breaking the intact semantics of transaction, and make the code much more complex.

[Graph]

So, we need to maintain two counters to record these two conditions.

Also, any transaction turns to garbage only when all the produced states are not needed, namely:

- All the following transactions using its results are committed.

### How to safely inform related nodes when one event node is aborted?

When abortion happens, according to Isolation from ACID, we need to roll back the state changed, and inform the reader to read the older version of state.

We tends to maintain the topology of both graph unchanged during the disposal. So instead of migrating the linking on the graph, we choose to do it on the database:

1. There are A, B, C three operators writing or reading some certain state in order. A is the last one to change state before B, and C depend on B because C needs the result of B.
2. Event handler A produced state version 1. Stored in database.
3. Event handler B failed to produce version 2 for that state. It leaves a `DISCARD` mark on the version of state in database . But it also sets the counter of C to decrease by 1 to inform ready of the dependent state.
4. When C being executed, it goes to database to find the state which should have been produced by B, but found `DISCARD`. So it dates back in the version array, and gets valid result from A.

This solution is highly performant and extensible, even for multiple nested abortion.

### How do we effectively manage the versioned results?

We want to prevent:

- Linear traversing cost of finding some version. So we don’t use linked list(it’s also hard to implement in rust…).
- Shifting and expansion cost from the vector, which requires lock and the whole system has to suspend. So we are not using vector.
- Massive data racing. Since we are editing, if we are using hashmap, we have to lock the whole hashmap to prevent copy scaling or rehashing.

So we chose to use a pre-allocated cyclic buffer. 

- We only need fixed size of state versions. As transactions being recycled, former states released and later version produced and inserted.
- It’s lockless but thread safe! That’s very very important to our system. Our system guarantee that at the same time there will only be one writer to each state, so we don’t need lock to protect; and when version release happens, we don’t need to lock the buffer. It would bring high performance.

[Graph]

The drawback is obvious: system panics when buffer full. 

However, as a network supporting database, the system is not designed for long-term, heavy and huge transactions. We argue that transactions should be finished in relatively short time. In addition, it’s easy to apply more memory or even implement a dynamic-size ring buffer in extreme cases.

### How to keep graph change safe and efficiency?

Upgrade from morphStream, who split tpg construction and execution as two separate stage, this project merges them as one, which means execution could face shifting topology and construction of topology could face complex execution of worker threads.

We minimized the graph change. Graph change happens only when:

1. New transaction comes. It’s unavoidable to link them up to TPG.
2. Transaction faded as garbage. 

TODO. 

# Highlights

---

## True Lockless Ring Buf As Queue

Since we are designing a state tracing system, cross-thread state visit is inevitable despite fully designed system trying to avoid. 

- Waiting Queue of messages;
- Versioned history of applied events;

Modern CPU architecture suggests the most efficient way in theory is using CAS(compare and swap) atomic operation. 

## Lockless and Lockless

Lockless itself is clear: Not using lock. But it could be implemented in many ways:

- We do have lock. But the lock seldom triggers.
- We use CAS (Compare and Swap) Atomic Operation to replace lock.
- We do not use lock. We use polling to make synchronization.
- We avoid racing somehow.

Generally, lockless means polling: use lock causes system context switching, frequent context switching would highly delay the program. 

When event triggering frequently enough, like I/O intensive program, polling is much faster.

But:

- Introducing high CPU burden.

### MESI Cache Coherence Protocol and Architecture Atomicity

MESI, as a cache coherence protocol, provides a prototype of modern CPU synchronization. 

A good walk through for this: 

[[基础软件开发新坑 -- 神秘的MESI和坑爹的LockFree（一）](https://mp.weixin.qq.com/s/bt2YVej-vXTHPA1Nfi_mHw)](https://mp.weixin.qq.com/s/bt2YVej-vXTHPA1Nfi_mHw)

It introduce four states for Cache line, including:

- Modified. Someone wrote to this cache. It’s dirty.
- Exclusive. Someone claimed, you need to wait his writing finished.
- Shared. You can just read.
- Invalid. It’s dirty. Don’t read.

It’s a simple state machine that require Cores to make request before writing or reading. Details omit here.

In summary, it outlines the basic rule of synchronization:

`#takeaway`

- When some core write, another core see the change after some time. The interval is up to the message vehicle (bus, L3 cache, memory etc)
- Cores operates on cache lines. So operations on a cache line is atomic. Align your code to cache lines.

Just align data to cache line, and leave the atomicity to MESI protocol. 

- 一是为了避免伪共享（False-Sharing），将**不同**线程对**不同**对象的读写（通常是**并行**的读写）从 CPU 核心缓存的层面隔离开来。
- 二是为了保证**有相关性**的数据不会跨多个cacheline，利用访存**局部性**的优势。如果被访问的数据跨越了 cacheline 边界，那么每次访问/同步的数据量更多。

### Lock and CAS Atomic Operation?

TL,DR; 

Choose CAS if possible. For applications, use CAS freely.

Simply:

- CAS is provided by hardware architecture. That means hundreds of cycle cost.
- Generally speaking Lock is provided by kernel. That means context switching and ms level cost.

Or, there is another choice for high-performance: polling in userland. That consumes CPU though.

Rust std lock is based on system call:

![Untitled](https://prod-files-secure.s3.us-west-2.amazonaws.com/36e7f2de-3c01-40a8-8058-ff35624c317b/94d06131-ad44-4aa1-ad2a-d68444bac97a/Untitled.png)

But CAS from `CrossBeam`is using hardware CAS if possible:

![Untitled](https://prod-files-secure.s3.us-west-2.amazonaws.com/36e7f2de-3c01-40a8-8058-ff35624c317b/b284348c-548e-4aab-ac3f-6d80fa2fab56/Untitled.png)

### To make a ringbuf queue

Ringbuf queue with the following technique adopted is the best choice for inevitable synchronization:

- `Cacheline` alignment.
- CAS atomic operation.
- Fixed size so no migration.

Threads just read and set the queue pointer. Read gets the empty slot, and set move the pointer to the next. 

The only part involving conflict is moving the pointer, which is addressed by CAS operations.

# Constraints

---

## About Transaction

### 1. An operation could be re-executed before the transaction being committed.

So before we commit, we should not release the resource needed for redo.

We should prepare resource according to the expansion of transaction.

### 2. A state version should be released after the last possible read happen.

### 3. A transaction is not possible to be aborted after commitment, so any change will not happen, therefore any resources used for this transaction execution could be released.

A transaction should only leave the result for descendants to execute.

### 4. A ancient transaction should be committed before every descendant.

Or we break rule 3.

### 5. A transaction should not be released before all its parents released.

So we are not breaking the TPG topology, we are not producing holes on the database versions.

## About Operations

### 1. An

## About Dependency

### 0. There is no dependency on operations requiring disjoint state set.

### 1. Write-Read-Write could be dispatched to two threads with state duplication.

### 2. Write-Write could be done in parallel and just write the later result.

### 3. Single write with any number of reads could be done parallel with thread-safe versioned database.

# Possible Strategy

---

### Split Transaction Life Cycles into 4 Stages: Construction, Execution, Committed/Aborted, Garbage.

Transactions:

- Require some states for execution. So it must be waiting before having.
    - Execution stage. Could be redo because of abortions.
- Produce some unstable states for others execution.
    - Execution stage. It could be aborted, causing a chain of change to others.
- Stablize the states for other execution.
    - Committed/Aborted. It’s fixed. It won’t be affected or producing change.
- The states it produced are used. Nobody needs them.
    - Garbage. Should be GCed.

GC is used to release the transaction along with all the resources it produced.

- Remove from TPG.
- Remove the produced version from the Database.

## When to commit transaction?

Obviously:

- When all operations inside are ACCEPTed.

And:

- All the parents are committed. (Rule 4)

## When to GC a transaction?

All transactions that reads its state are committed. (Rule 2)

## How to inform my descendants that I’m aborted?

- Tell them I’m done. Mark the result as ABT. When they look at it, they dates back fro earlier accepted states.
- It requires write order. No blank in database.

# Hypothesis & Reasoning

---

<aside>
💡 I tried to raise & prove hypothesis before going down to coding. I believe fully consideration keeps smooth & faultless coding.

</aside>

## The transaction dependency graph are layered. Top Garbage, following Committed, then Executed, bottom Constructed.

Obvious from Rule 3,5.

## Ownership & Life Cycle Chain

Transactions:

- Allocated when the request is received.
- Deallocated when the transaction is committed or aborted.

Events:

- Events are owned by Transactions.
- When transactions committed or aborted, events are sure to be handled.

TPG Node:

- The topology information of Transactions / Events.
- Should be allocated when transactions sewed to TPG.
- Should be deallocated when transactions handled done.

# Why it’s Hard?

---

## Complex Multi-Thread Execution Despite High-Performance Requirements

## Expense for Heavy Transaction Semantics Despite Low Latency Requirements

## Mutual Referencing Data Structure comes awkward in rust.

Despite rust’s guarantee of thread safety, it sets much more syntax prohibition for ‘dangerous’ situations. Nested data structure is sure to be one of them.

Say we have transactionNode and its eventNode, who needs to reach mutually:

```rust
struct txnNode {
	ev_node: Arc<EvNode>,
	...
}
struct EvNode {
	txn: Weak<EvNode>,
	...
}
```

# Test Bench Example

---

Test bench: a generated CSV recording SL requests.

- Total 9993 requests (transactions).
- There are about 4% task aborts.

![Untitled](https://prod-files-secure.s3.us-west-2.amazonaws.com/36e7f2de-3c01-40a8-8058-ff35624c317b/5014c9a3-aad7-4e86-9a65-658f373147e3/Untitled.png)

Distribution:

![Untitled](https://prod-files-secure.s3.us-west-2.amazonaws.com/36e7f2de-3c01-40a8-8058-ff35624c317b/916f00ad-a979-4cd4-91bb-552b5e3d1e24/Untitled.png)

# TODO List

---

- [x]  [Medium] Lock and atomic sync apis provided by rust. The cost.
- [x]  [Medium] How to solve loop referencing Arcs?
- [x]  [Hard] Event execution and abortion. Abortion requires recovery. How to safely do that.
- [x]  [Medium] How to define dynamic life cycle. Use Arc, or with Option<&txn>
- [x]  [Easy] Serialization and Deserialization of txn commitment.
- [x]  [Medium] Count references Arc<txnNode>, shift unnecessary ones to `Weak`, and remove then when used to trigger GC.
- [x]  [Hard] Add abortion logic to the cycle.
- [ ]  [Hard] Go-through the whole state machine to check vulnerability.
    - [ ]  Check each object life cycle.
    - [ ]  Consider type possibility for each function entry. Use assertion to limit state feature.
    - [ ]  Go further into thread safety concern.
    - [ ]  Plan for testing plan for the system.
    - [ ]  Enrich the doc.
- [x]  [Medium] Add empty slot to the database. Expose corresponding API.
- [x]  [Easy] Add find back api to Ringbuf.
- [ ]  [Easy] Migrate all the query from ringbuf to be using reference but not clone. We have ensured its lifecycle.
- [x]  [Easy] Actually connect to libVNF when it compiles.
    - [x]  Debug the template transmission.
- [ ]  [Hard] Performance test. Along with experiment.
- [ ]  [Medium] Life Cycle management and bug fix. Take down to practice.
- [ ]  [Medium] Replace ring buffer RwLock with other things. Avoid clone when reading.
- [x]  Dyn problem:
- [x]  Global variable management. Once.
- [ ]  Life cycle within closure.
- [ ]  The cost of lock without racing?

Next stage:

- [ ]  [Medium] Heap to allocate the transaction list.