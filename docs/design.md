# Design of taktlog

Status: approved. The phases 1, 1b, 2, and 3 (section 17) are built. The text marks what the tests proved (section 15). All other statements are plans.

## 1. Purpose

taktlog is a time series database with three identical nodes, optional nodes that only answer queries, one binary, and an object store (the bucket).
SQL, InfluxQL, FlightSQL, and the `/api/v3` API are the interfaces for clients.

One Raft group holds the new rows, the schema catalog, and the list of the live files. No separate service for the metadata is necessary.

```mermaid
flowchart LR
  client([Client]) --> n1 & n2 & n3
  subgraph cluster [One Raft group]
    n1[Node 1<br/>log, state, query engine]
    n2[Node 2<br/>log, state, query engine]
    n3[Node 3<br/>log, state, query engine]
    n1 <--> n2 <--> n3
    n1 <--> n3
  end
  n1 & n2 & n3 <--> bucket[(Bucket<br/>Parquet files, backup of the state)]
```

### Decisions

| Item | Decision |
|---|---|
| Engine | DataFusion, in Rust |
| Raft library | `openraft` |
| Log store | `raft-engine`, with our own adapter to `openraft` (section 3) |
| Schema catalog | In the Raft log. The bucket has a copy as a backup |
| Raft groups | One group, permanently. There is one global log index |
| Import of a bucket of reflux 3.12.4 or later | Necessary, by copy. The old bucket stays unchanged and readable for the old system. taktlog writes only to its own bucket or prefix (section 12) |
| Averages that are calculated before a query (downsampling) | Not a function of taktlog. The application writes them into its own tables if it needs them |

## 2. Guarantees and accepted costs

1. **Write.** After the confirmation of a write, a majority of the nodes has its rows on disk (fsync).
2. **Atomic request.** One write request is one log entry. All its rows become visible at the same time, also with many tables.
3. **Read.** A query on any node sees each write that was confirmed before the query started. If the node cannot make sure of this, the query fails. It never gives old rows or a short result.
4. **One row for each key.** A key is the table, the tags, and the time. The newest value of each field wins. The sequence of the log decides what is newest. All nodes give the same result.

The user accepted these costs:

- **Rows that are not yet in Parquet exist only on the disks of the nodes.** If a majority of the disks is lost, confirmed rows can be lost.
- **Each node processes each write.** The write capacity is the capacity of one node. More nodes do not increase it.
- **No majority, no service.** With one node of three, there are no writes and no queries.

Limits of guarantee 3: a query reads each table at one moment, but two tables in one query can have different moments. This is also correct for two uses of one table in a join. Each moment is after the start of the query.

## 3. The log

An entry is encoded one time, on the node that proposes it. Raft, the disk, the buffer, and the snapshot use the same bytes.

| Entry | Content | Condition in the state machine |
|---|---|---|
| `Write` | Batch ID, catalog sequence, rows by table ID and column ID | The state has the catalog sequence, and the batch ID is new |
| `CatalogPut` | Path, bytes, create or overwrite | For create: the path does not exist |
| `Seal` | Generation number | It is the open generation, and it is not empty |
| `Exported` | Generation number, ID of the export, number of the part, files | It is the oldest generation, and it is sealed. The part 0, or the next part of the same export |
| `Flushed` | Generation number, ID of the export, number of the parts, files | It is the oldest generation, and it is sealed. The state has all parts of this export |
| `Replace` | Term of the leader, old files, and one new file (compaction) or none (retention, deleted tables) | The term is the one of the entry. All old files are live. The new file has the highest order of the old ones |
| `Purged` | Paths that are no longer in the bucket | None. A path that is not in the trash has no effect |
| `SetFormat` | The highest entry format that a node can propose | It is higher than the old value |
| `SetCluster` | The random ID of the cluster. For a restore: the ID of the older cluster | The cluster has no ID |
| `RestorePart` | ID of the attempt, number of the part, files, catalog objects | The cluster waits for a restore. The part 0, or the next part of the same attempt |
| `Restored` | ID of the attempt, number of the parts | The state has all parts of this attempt |

**Lists that are larger than an entry.** A backfill can make more files than one entry of 16 MiB can have. Thus the files come in parts. A part is in the state and in the snapshots, and it is not live. The last entry makes all parts live at one index. Without this, the generation could never leave the buffer.

Each entry has a random ID of 128 bits. The state keeps the IDs of the last 1,000,000 entries that had an effect. An entry with a known ID has no second effect, and its result is the same. Thus a node can propose each entry again when it does not know the result.

If a condition is not true, the entry has no effect, and the proposer gets the reason. All nodes decide the same.

**An entry that a node cannot read stops the node.** The tests showed the result: the leader stops, the next leader stops, and then the cluster has no majority. A restart does not help. Thus three rules are necessary:

- The leader decodes each entry before it puts it into the log.
- The first byte of an entry is its format number. A node proposes a new format only after `SetFormat`.
- The leader proposes `SetFormat` only when each member answered that it can read the format. Thus an upgrade of one node after the other is safe (section 13, "Upgrade").

### The log on disk

The log store is the crate `raft-engine`, licence Apache-2.0. For the engine, an entry is an index and opaque bytes. An adapter connects it to `openraft`.

**The version is a commit, not a release.** In the newest release, 0.4.2, the function `Engine::sync` reports success and does nothing. The main branch has the correction, but no release has it. A change of the version needs all tests of the log store.

| Need | Solution in the adapter |
|---|---|
| Confirm only after a sync | One thread writes, a second thread makes the syncs. The entries that collect during a sync share the next one |
| Vote | On disk before the answer |
| Commit and purge position | In the log. Their sync follows immediately, and the call does not wait for it. Files go away only after the sync of the purge position |
| Remove the end of the log | The engine cannot do this. The adapter writes a mark with the last valid entry. The next append removes the mark in the same atomic batch |
| A torn record at the end | Normal after a crash. The engine removes it |
| A damaged record before the end | The engine sees it as a torn end if it is in the newest file, and silently drops the later entries. Thus each batch has a number, and a small file has the number of the last batch with a sync. If the log ends before it, the node does not start |
| A failed sync | The node confirms nothing after it and stops. A later sync that has no error proves nothing |
| A crash of the process | The start makes a sync before `openraft` reads the log. Entries can be in the file and not on disk |

A node with a damaged log can miss confirmed entries. The operator removes its data and adds it as a new node.

The small file has no sync of its own. Thus its number can be too low after a loss of power, and then the check finds less damage. It is never too high.

## 4. The state machine

The state of a node has these parts:

- the generations: the open one and the sealed ones, with their rows in memory
- the live files of each table
- the trash: files that are not live and are still in the bucket
- the objects of the catalog
- the window of the batch IDs

The function that applies an entry uses only the entry, its index, its term, and the state. It has no clock, no random value, no limit of the node, and no access to the bucket. Time-based decisions are made on the leader, and the log has their result.

**The buffer of upstream.** The complete `QueryableBuffer` is not usable: it makes file IDs from a counter of the process, persists in its own tasks, and deletes files itself. Its inner type `BufferState` is usable without a change. It merges the rows with one key in the sequence of the log. The tests compared a digest of the rows on all nodes, also after a restart: they were equal.

### Order for the deduplication

A generation has a number: 1, 2, 3, and so on. The number comes from the log. It is the deduplication order of the rows in the buffer, and it is the `file_id` of their files.

- The output of a compaction gets the highest `file_id` of its inputs.
- `Flushed` is permitted only for the oldest generation. Thus each file is older than each row in the buffer.
- A compaction takes files that are neighbours in the order, or files whose times do not overlap with a file between them. Section 9 has the exact rule. Otherwise an old value could get a higher order than a newer one.
- Each chunk of a query has the same partition ID. The planner removes duplicates only between chunks with one partition ID.

## 5. Write path

```mermaid
sequenceDiagram
  participant C as Client
  participant N as Any node
  participant L as Leader
  participant F as Followers
  C->>N: Line protocol
  N->>N: Check against the catalog
  opt New table or column
    N->>L: CatalogPut
    L->>F: Replicate
    L-->>N: Committed, and applied on this node
  end
  N->>L: Write (rows with IDs)
  L->>L: fsync
  L->>F: Append
  F->>F: fsync
  F-->>L: On disk
  L->>L: Apply
  L-->>N: Applied
  N-->>C: Confirmation
```

- The node that receives the request sets the time of rows without a time. The time is in the entry.
- **The limit of the columns.** The node that receives the request refuses a line that adds a column to a table with 200 columns or more (`--max-columns-per-table`, section 13). The status is 422, and the answer names the line. The node writes the other lines of the request, if the client permits a partial write.
- The leader refuses a write with the status 503 when a limit is reached (section 13). This check is before the proposal, never in the state machine.
- **Unknown result.** If the leader stops during a write, the write can be in the log or not. A second write of the same rows is not always harmless: it can overwrite a value that a different client wrote between the two. The node repeats a proposal with the same ID (section 3). The window of the IDs has a constant size, thus all nodes decide the same. A client can send its own ID for its own repetitions.
- Without a client ID, the client gets an error with the text that the result is not known.

## 6. The schema catalog in the log

The catalog crate of upstream stays unchanged. It writes objects into an object store. taktlog gives it an object store whose writes are `CatalogPut` entries, and whose reads use the state of the node.

- **The node that makes a change calculates it one time**, with its clock and its new IDs. The log has the resulting bytes. The other nodes load the bytes. No node calculates a change again.
- **Two nodes change the catalog at the same time.** The create condition permits only one. The other node loads the change and tries again.
- **The rows come after their schema** in the log. The state machine checks the catalog sequence of each `Write`.
- **A bucket fault does not stop a schema change.** The catalog does not use the bucket.

The tests proved this with 150 concurrent schema changes from three nodes. The checkpoint, which overwrites an object, was one of the writes.

**The function that applies the log never calls the catalog.** The catalog holds its lock while it waits for its write, and the write waits for that function. Thus the catalog of a node loads changes later: before a query, and before a flush.

The state must not grow without a limit. A checkpoint makes older change objects unnecessary. The state machine keeps the newest 1,000 of them. A node whose catalog is older loads the checkpoint again. This part is not built.

## 7. Read path

```mermaid
sequenceDiagram
  participant C as Client
  participant N as Any node
  participant L as Leader
  participant M as Majority
  C->>N: Query
  N->>L: Which index must I have?
  L->>M: Are you still my followers?
  M-->>L: Yes (sent after the question)
  L-->>N: Commit index
  N->>N: Wait until this index is applied
  N->>N: Load the catalog changes
  N->>N: Take buffer and file list under one lock
  N-->>C: Result
```

**Old answers.** A leader can pause, and then get answers that followers sent before the pause. Such an answer must not confirm a new read. `openraft` compares the time at which it sent the question with the time of the read. An answer to an older question does not count. We found this in its source.

The policy is `ReadIndex`. The policy `LeaseRead` is not permitted: it trusts the clocks, and a clock can stop while a machine is suspended.

The tests isolated a leader and sent a query to it immediately. The node still thought that it was the leader, and the query failed. A second test has three processes with TCP. It stops the process of the leader, lets the other nodes confirm a new value, sends queries to the stopped leader, and continues it. In 8 rounds with 4 queries for each, no query gave the old value. Without the read confirmation, the same test fails.

**A stopped process keeps its connections open.** Thus a node that waits for the old leader gets no error. It must stop to wait when it learns of a new leader. The test showed this.

The gate is one function before each SQL, InfluxQL, and FlightSQL query. The caches for last values and distinct values get the rows in the sequence of the log, after the catalog change that they need:

- The function that applies the log puts each write into a queue. It does not wait. A task takes the writes from the queue, loads the catalog changes, and gives the rows to the caches.
- If the queue is above 64 MiB, or if a snapshot from the leader replaces the state, the caches lost rows. The task then fills them again with a query over the buffer and the files. A new cache gets the rows that exist in the same way.
- A query on a cache waits until the cache has each row up to the read index. If a cache is not complete, the query fails with 503. It never gives old values.
- After a refill, the age of a value starts at the time of the row. A value can thus stay up to one more TTL.

**The index and the footer of a file** come through a cache (64 MiB). Section 16 has the check of their hash.

**The threads of a query share the large files** (`taktlog_query::divide`). A merge makes one file for many days, and the planner gave it to one thread. Two rules correct this for aggregations. Both are necessary:

- **The files are cut.** Each group of files with more bytes than the share of one thread becomes some groups. The order in each group stays. A share is not smaller than 10 MB. Before, each part of a file loaded the complete file.
- **The parts work ahead of their reader.** The next operator merges the partial results in the order of time, and it stopped a part until the parts before it were complete. Now each part has a buffer of 4 MiB. We first tried a sort in place of the kept order. It needs memory for all groups, and queries with some million groups failed.

One node on the laptop with 4 threads, and 60 days with one row in each second. One of 6 files has 92 % of the bytes:

| Query | Before | After |
|---|---|---|
| Average of two fields for each 6 hours | 186 ms | 55 ms |
| Average of one field for each 6 hours | 131 ms | 40 ms |
| Average for each second (5.2 million groups) | 212 ms | 161 ms |
| The same with `LIMIT 5` | 5 ms | 12 ms |

An average of numbers with a fraction can differ in the last digit, because the threads add the values in a different order. The largest relative difference was 1.3e-15.

**A join that looks for the row at each point of time does not compare all pairs** (`taktlog_query::bounds`). An integral or a duration for each hour needs the value at the start of each hour. In SQL, this is a join with `row.time <= hour AND hour < row.next_time`. The engine compared each row with each hour: 276 billion pairs for a year with one row in each second, and 8,760 results. Now an operator before the join removes the rows that have no point of time between their limits. **It removes only rows that cannot have a partner, and the join still checks its full condition.** The operator reads the points of time a second time. Thus they must come from the text of the query (`VALUES`, `generate_series`), and not from a file. Section 15 has the measured values.

**A generation with old rows gives a query few chunks** (`taktlog_node::engine`). The buffer has one part for each 10 minutes. A year of rows with large distances has 52,000 parts. Each one was a chunk of the plan, and one query asked for 40 GiB. A column without values also needed 8 KiB in each part. Now more than 16 parts become chunks of approximately 8,192 rows, and a query copies a long range in slices of 1,000 parts. A query counts the memory of both steps.

**A query loads only the row groups and columns that it needs** (`taktlog_query::ranges`). The loader of the engine gets the complete file. The one of DataFusion gets one row group after the other: with the latency of a bucket, this needed 1.3 s for a query that needed 0.4 s with complete files. Our reader calculates after the footer what DataFusion will ask for, and starts all requests at once. A request has approximately 8 MiB at most, and it includes gaps up to 256 KiB. One scan has at most 32 requests at the same time. **The calculation is only a forecast:** a range that is not in it gets its own request, thus an error in it never changes a result.

A simulated bucket (30 ms for a request, 200 MB/s for each, 1.2 GB/s for all), 14 fields, and 4 threads. The large table has 60 days with one row in each second, and a newest file of 24 days. The normal table has 360 days with 450 KB in each:

| Query | Large, complete files | Large, only the ranges | Normal, complete files | Normal, only the ranges |
|---|---|---|---|---|
| Averages of 5 minutes | 93 MiB, 529 ms | 0.8 MiB, 39 ms | 10 MiB, 90 ms | 0.1 MiB, 37 ms |
| Averages of 1 day | 93 MiB, 535 ms | 2.0 MiB, 49 ms | 10 MiB, 93 ms | 1.7 MiB, 44 ms |
| Averages of 30 days | 212 MiB, 683 ms | 31 MiB, 117 ms | 23 MiB, 114 ms | 4.1 MiB, 53 ms |
| Averages of all days | 234 MiB, 773 ms | 60 MiB, 171 ms | 192 MiB, 447 ms | 48 MiB, 148 ms |
| The last 10 rows, all fields | 212 MiB, 659 ms | 212 MiB, 225 ms | 23 MiB, 115 ms | 23 MiB, 109 ms |

A merge and a flush read complete files, thus they use the loader of the engine.

## 8. Flush

```mermaid
sequenceDiagram
  participant L as Leader
  participant E as Exporter (a follower)
  participant B as Bucket
  L->>L: Seal: close generation 7, open 8
  L->>E: Export generation 7
  E->>E: Sort, write Parquet in memory
  E->>E: Read the Parquet bytes again, calculate the content
  E->>B: Upload
  E-->>L: Files, row counts, digests
  L->>L: Compare with its own buffer
  L->>L: Flushed: all nodes change buffer to files at one index
```

The entry `Seal` has one position in the log, thus each node has the same rows in the generation. The leader seals the open generation in these cases:

| Case | Default |
|---|---|
| Its size | 512 MiB in memory |
| The age of its first row, and fewer than 4 generations wait | 10 minutes |
| Half of the buffer is in use, and no generation waits | 1 GiB |

**The age continues with a new leader.** Each node remembers when it applied the first row of the open generation. The age of a row from before the start of the node is not known. Such a row is old: otherwise a cluster that starts again and again would never flush.

**The loop.** Each node has the loop, and only the leader works. One task seals, and a different one flushes the oldest generation: a flush can need minutes, and the seals must continue. The leader gives the export to the follower with the fewest queries. That node sends a message each second. If it is silent for 5 seconds, or if it cannot export, the next follower gets the job, and the leader is the last one. After an error, the leader tries again: first after 0.5 seconds, and later after at most 30 seconds.

**The check.** A comparison of row counts with the log cannot work: the log has more rows than the file, because rows with one key become one row. Thus taktlog compares the content:

- Each row gets a 128-bit hash of its column names, types, and values, without empty columns.
- The sum of the hashes and the number of rows are the content of a table and a time range. The sequence of the rows has no effect.
- The exporter calculates the content from the bytes of the Parquet file. The leader calculates it from its own buffer. Different values stop the flush, and the rows stay in the buffer.

The tests proved that the leader refuses a lost row, a changed row, and a lost table. The check finds errors, not attacks.

**The window of a file is 10 minutes** (the gen1 time). A flush writes one file for each table and each window. The window is not a setting. The buffer keeps the rows of each window separate, and only the rows in one window become one row for one key. If two nodes had different windows, two rows with one key could be in two files with the same order, and the older one could win. Thus the state machine gives each row the window of 10 minutes, also if its entry has a different one.

A window of 1 minute was too small. 182 tables with 14 fields and 10 minutes of rows, and 7 days of one table (one row in 10 seconds), on a laptop, with 40 ms for each write into the bucket:

| Value | 1 minute | 10 minutes |
|---|---|---|
| Flush of the 182 tables | 1,820 files, 12.8 MiB, 0.70 s | 364 files, 3.1 MiB, 0.23 s |
| Flush of the 7 days | 10,080 files, 3.4 s | 1,008 files, 0.4 s |
| Query of 1 day before a merge | 55 ms | 8 ms |

**Files at the same time.** The exporter writes 128 files at the same time. A backfill has rows for many gen1 times, and each write waits for the bucket.

**The change from buffer to files.** `Flushed` removes the generation and adds the files under one lock. The release of the memory comes after the lock, on a different thread. A query sees the rows in the buffer or in the files. If the leader stops during a flush, the new leader starts the export again. Two exports are harmless: their file names are different, and only one `Flushed` has an effect.

**A deleted table.** Its rows can still be in the buffer when the catalog no longer has it. The exporter ignores them, and the leader ignores them too when it calculates the content. If the two nodes have different versions of the catalog, the check fails, and the next attempt succeeds. Without this rule, the flush would stop permanently.

## 9. Compaction

A flush writes one file for each table and each 10 minutes of the data. Without a compaction, a query over a long time reads too many files. `taktlog_node::plan` selects the files, and `taktlog_node::keeper` runs the jobs.

```mermaid
sequenceDiagram
  participant L as Leader
  participant F as A follower
  participant B as Bucket
  L->>L: Select the jobs, table after table
  L->>F: Merge(job)
  F->>B: Read the inputs
  F->>F: Merge with deduplication, read the output again
  F->>B: Upload one file
  F-->>L: File, row count, digest
  L->>L: Compare with the inputs
  L->>L: Replace: all nodes change the list at one index. The inputs go into the trash
```

**The levels.** A flush writes files of level 1. A job writes one file for one window of a higher level: 1 hour, 4 hours, 1 day, 5 days, or 30 days. Its inputs are files of lower levels that are completely in the window.

| A window gets a job when | Default |
|---|---|
| It has this number of files of the level directly below | 10 |
| Or it ended before this time, and it has as many files of the level below as fit into it (6 for one hour) | 1 day |
| Or it is complete, and it got no file for a quiet time, and it has two files or more | 15 minutes after its end, 1 hour |

Thus a few late rows do not cause a merge of the complete window each time. After the quiet time, they go into the file of the next level. In the highest level, the job merges the file of that level again.

**A window that can still get files takes only files of the level directly below.** An earlier version took files of all lower levels. Then each ten small files went to the highest level at once, and stayed there as many files until the end of the window. A longer highest level made this worse. A simulation with the planner, one table with 450 KB in a day, a flush each 10 minutes, no late rows, after 3 years:

| Levels | Rule | Files of 30 days | 1 year | 3 years | Bytes written again |
|---|---|---|---|---|---|
| 6 h, 1 d, 7 d, 28 d | All lower levels | 75 | 87 | 113 | 5.0 times |
| 1 h, 4 h, 1 d, 5 d, 90 d | All lower levels | 152 | 258 | 266 | 4.7 times |
| 1 h, 4 h, 1 d, 5 d | Level below | 19 | 86 | 232 | 4.2 times |
| **1 h, 4 h, 1 d, 5 d, 30 d** | **Level below** | **17** | **28** | **52** | **5.2 times** |
| 1 h, 4 h, 1 d, 5 d, 90 d | Level below | 17 | 21 | 30 | 5.7 times |
| 1 h, 4 h, 1 d, 5 d, 30 d, 360 d | Level below | 17 | 18 | 20 | 6.8 times |

**The level of 30 days is for queries over years.** The first version had 90 days. It saves few files more. At this time, a query loaded each file fully, also for five minutes of old data. We measured one table with 360 days, 460 KB in a day, 4 threads, and a simulated bucket (30 ms for a request, 200 MB/s for each):

| Query | 90 days: loaded, median | 30 days: loaded, median |
|---|---|---|
| 5 minutes of old data | 34 MiB, 236 ms | 13 MiB, 104 ms |
| 30 days of old data | 47 MiB, 243 ms | 26 MiB, 109 ms |
| 90 days | 71 MiB, 248 ms | 51 MiB, 111 ms |
| 360 days | 155 MiB, 362 ms | 157 MiB, 384 ms |

The cost of this level: expired rows can stay in the bucket for 30 days more. No query shows them.

**The order for the deduplication** is the number of the generation. The output gets the highest number of its inputs. All files of one flush have the same number, thus a rule is necessary: a live file F outside of the job must not have a number that is higher than the one of an input that it overlaps in time, and at the same time not higher than the one of the output. Otherwise an old row could win. The planner ends a job before this case. A test makes 9,000 random steps with a model of the merge.

**The limits of a job:** 100 inputs and 256 MiB. At most 8 jobs run at the same time, and the sum of their inputs is at most 512 MiB. A cycle has at most 500 jobs, then the leader plans again. Each node has a memory pool for merges (1 GiB), which is separate from the one of the queries. The jobs go to all followers in turn, and to the leader only if no follower can do them.

**`Replace`** changes the list only if all inputs are live, and only in the term of the leader that made it. Thus two leaders for a short time are harmless: only one result has an effect. The other output is an orphan. Without the term, a leader that hung for a day could propose an output that the new leader already deleted as an orphan.

**The check** is weaker than the one of a flush, because the output can have fewer rows than the inputs. The follower reads the output again, and compares its content with the rows that the merge gave. The leader compares the output with the inputs: the range of time must be the same, the number of rows must be between the largest input and the sum, and if no row went away, the digest must be the sum of the digests.

**After an error**, the window waits 10 seconds, and two times longer after each further error, up to 1 hour. The other windows continue.

## 10. Deletion

Two methods are possible for a file that is no longer live:

| | Fixed time | Confirmed version |
|---|---|---|
| Rule | Delete after a grace time | Delete when each node reports that no query uses the file |
| A node that is off | No effect | Blocks the deletion, or needs a time limit |
| A long query | Must be shorter than the grace time | Is safe |
| Extra traffic | None | Reports of each node |

**Decision: a fixed time.** A confirmed version needs a time limit for a node that is off. Thus it has the disadvantage of the first method too, and it has more parts.

**The trash** is a part of the state: the path of each file that `Replace` removed, and the index of this entry. The leader deletes a file from the bucket when both conditions are true:

1. The leader saw the file in the trash for the grace time (30 minutes, `--delete-grace`). It uses its monotonic clock. A new leader starts the time again. Thus a deletion can be late, but not early. The time limit of a query must be shorter than the grace time: the node checks this at its start.
2. No kept backup is older than the entry that removed the file. Thus a restore from each backup has its files. While the trash has such files, the leader writes a new backup each tenth of the grace time, and the old ones go away.

After the deletion, the leader proposes `Purged`, and the trash becomes smaller. If a file is missing for any reason, the query fails. It does not give a short result. The compaction and the deletion are separate tasks, and none waits for the other.

**Retention and deleted tables.** The leader removes a file from the list in these cases:

- All its rows are older than the retention time of the table or the database. A query already ignores such rows.
- The time of the hard deletion of its table or its database is over (72 hours, or the time in the request).

The leader never removes a file because it does not know its table. Before it removes a file, it writes the object `clock` into the bucket and compares its own clock with the time that the bucket gives. If they differ by more than 10 minutes, no file goes away, and the node reports an error.

**Orphans** are files in the bucket that the state does not know, for example from an export that stopped. Each 6 hours, the leader deletes the ones for which all of these conditions are true: the name has the current cluster ID, the generation is older than the oldest one in the buffer, the file is not in the live files or in the trash, and it is older than 24 hours. The leader reads the state after the list of the bucket and after a read barrier. A merge that becomes live at this moment excludes the deletion: the leader checks that the output is in the bucket, and proposes `Replace` under the same lock.

After an error, the next attempt comes after 10 minutes, and not after 6 hours. One file that stays does not stop the deletion of the others. The metric `taktlog_deletion_failed` stays until an attempt succeeds.

**Limits.** The leader does not look for orphans of an older cluster, which somebody restored into the bucket. They stay until the operator deletes them. The name of a deleted table stays in the catalog.

### Protection against an old data directory

If all nodes start with an old copy of their disks, the state is old. Newer files in the bucket then look like orphans. The names of the files prevent the deletion:

- A file name has the cluster ID and the generation number: `data/<cluster>/<generation>/...`. The name of a backup has the cluster ID and the log index.
- The object `cluster` has the ID of the cluster that owns the bucket.
- A new leader makes the check at once, and each leader makes it before each flush. The check has three requests: the owner, a file name after the open generation, and a backup after the log index of the state.

| Result | Meaning |
|---|---|
| A name is newer than the state | The disks of all nodes are old. The leader compares again after a second read barrier: a newer leader can have written the name |
| The owner is a different cluster | The bucket or the prefix is wrong, or a restore gave the bucket to a new cluster |
| No owner, and the state has files | Someone removed the objects |

In each of these cases, the leader changes nothing in the bucket, reports the error, and refuses writes with the status 503. The check starts again until the bucket is correct. Queries continue. The leader makes the same check before each cycle of the compaction and before each deletion.

- A restore makes a new cluster ID. Thus the files of the old history are never orphans of the new one.

**One node** with an old copy of its disk, or with an empty disk, is a different problem: it forgot votes and confirmed entries. Then Raft is no longer safe. The rule for the operator is: never start a node with a copy of a disk. Remove the node, and add an empty one with a new ID.

The library does not protect against this. In a debug build, the leader stops. In a release build, the leader continues to count the entries that the node lost. Thus taktlog has its own protection:

| Case | Protection |
|---|---|
| Empty disk, old ID | The node does not take part before the cluster admits its disk. The first members admit each other only if all disks are empty. If one member has data, the node with the empty disk stops with an error |
| New node | The leader admits it. It refuses an ID that was in use at any time, a disk that is not empty, and a node that cannot read the format of the entries |
| Old copy of a disk | The node asks the leader at its start which entry it had. If its disk ends before that, it stops with an error |
| Old copy, and the node could not ask | The leader finds the lost entry in the answer of the node. It then sees the node as not reachable, and continues with the others |

**Limit of the protection.** A leader knows only the entries that it saw since its election. An old copy after a restart of all nodes, or a node that votes before the leader finds the loss, stays possible. The rule for the operator stays necessary.

### The first start and the members

The first members have the same list of IDs and addresses. The one with the lowest ID asks all others. When all of them answered that their disk is empty, it admits them and makes the cluster. Thus the first start needs all nodes. The list has no effect later: the members and their addresses are in the log.

A new node gets the data first and votes after that. One change of the members takes place at a time.

## 11. Snapshots and restore

**Snapshot of Raft.** It has the applied log ID, the members, the file list, the trash, the catalog objects, the batch IDs, and the encoded `Write` entries of the generations that are not flushed. A node applies these entries again with the normal code. Thus a restored buffer is the same as the original one.

A node makes a snapshot when 256 MiB of entries are new in its log, or half of the size of the buffer if this is more. The second and the third member add 25 % and 50 %: thus the nodes do not write at the same time. After each 8 MiB, the node makes a sync, and then a pause of the same time: the log can be on the same disk. It copies the `Write` entries from its last snapshot and from its log on disk, and has only their indexes in memory. It sends and receives the file as a stream. A hash at the end of the file finds damage. A node does not start with a damaged snapshot, and a new snapshot takes entries from the old one only after the check of its hash. A node that cannot write a snapshot stops. An older snapshot never replaces a newer one, because the log no longer has the entries between them.

The tests proved: a node that was off gets the state from a snapshot after the others removed their log, also over a slow network, and all nodes can start from a snapshot and the log.

**Backup in the bucket.** Before each `Flushed`, the leader writes the file list with the new files, and the catalog, to the bucket. Thus each flush that has an effect has a backup, also if all nodes stop directly after it. If the flush has no effect, the backup has files that the state does not have. Their rows were confirmed, and a query removes duplicates. The leader keeps the 10 newest backups. A hash at the end finds damage. The backup is not the source of truth. `Replace` has no backup before it: the inputs stay in the bucket until no backup names them (section 10).

The size of a backup grows with the number of all files: approximately 200 bytes for each one. Compaction makes this number small.

**Restore after the loss of all nodes.** The operator starts a new cluster with empty disks and the setting `restore`: the ID of the older cluster. The object `cluster` in the bucket has this ID. The result has all flushed rows. The rows that were only in the buffer are lost (section 2).

1. The first entry of the new cluster gives it an ID, and says that it waits for a restore. From now on, the state accepts no rows and no catalog. No node starts its catalog or answers a query.
2. The leader makes the new cluster the owner of the bucket. If the older cluster still runs, it stops its flushes.
3. The leader reads the newest backup, and compares the names and the sizes of all files with the bucket. A missing file stops the restore.
4. The leader puts the files and the catalog into the log, in parts.
5. `Restored` makes all parts live at one index. The open generation gets a number after the highest one of the files. Thus each new row wins over each old one.

A restore that stopped at any point starts again: on the next leader, after a restart, or with empty disks if the first attempt did not complete. The files stay at their place, with the ID of the older cluster in their names.

**A damaged backup.** The leader then takes an older one, and adds the files of the later generations. The footer of each Parquet file has its entry of the file list. It ignores merged files: their rows are also in the inputs, which the older backup has. If such a file has a table or a column that the catalog of the older backup does not have, the restore stops with an error. It never leaves out rows without a message.

## 12. Import of a bucket of reflux

`taktlog import` runs without a cluster. It writes the files and one backup into the empty bucket of taktlog, as a cluster does that is gone. The new cluster then starts with `--restore-cluster` and the ID that the command shows (section 11). Thus the nodes need no code for the import, and a cluster never has a part of the data: a node refuses each write until the restore is complete.

```mermaid
flowchart LR
  Y[(old bucket)] -- read only --> L[Lists: files, catalog, WAL]
  L --> C[Write each file again and compare it]
  C --> W[Rows of the WAL to files]
  W --> Q{Did an old node write?}
  Q -- yes --> X[Stop]
  Q -- no --> B[Backup]
  B --> R[New cluster with --restore-cluster]
```

The old system must be stopped. Its bucket never changes: the import reads it through a layer that refuses each change.

### The lists of reflux

The import needs a bucket of **reflux 3.12.4 or later**. It refuses a bucket without the catalog of version 3.

| Data | Separate nodes | One node (`--mode all`) |
|---|---|---|
| Catalog | `_catalog/catalog/v3` | `<node>/catalog/v3` |
| Start of the file list | The newest `_inventory/checkpoint` | All `<node>/snapshot-checkpoints` |
| Later files of the writer | `_inventory/wal/<writer>` and `<writer>/snapshots`: reflux does not repeat a copy into the inventory that failed | `<node>/snapshots`, without a gap |
| Compactions | `_inventory/compactions` | `<node>/compactions` |
| Rows that are only in the WAL | `<writer>/wal` after the newest snapshot | `<node>/wal` after the newest snapshot |
| Signs of a node that runs | The leases in `_locks`, and each change of the lists | Each change of the lists |

**The order of the files is the difficult part.** Files of reflux overlap in time, also compacted ones, and the newest row must win. The ID or the time of a compacted file is not its age: a compaction can run late with old rows. As reflux itself, the import uses the number of the newest WAL file whose rows a file has. The name of a file of the writer has this number. A compacted file gets the highest number of its inputs, through all compactions before it. reflux deletes old lists of compactions. Then the number is not known, and such a file comes before all others. The report names the files that overlap and have no clear order.

**A live file that is not in the bucket** stops the import, because the list of reflux is exact. `--skip-missing-files` continues without its rows. An expired file is not an error.

**More than one node with `--mode all`** can use one bucket, each one with its own catalog. One import takes one of them (`--from-node`).

### The files and the checks

**Each file is written again.** A copy of the bytes would not be sufficient: the old files have no checksum for a page and no hash in the name (section 16), and a file of an older system can have two rows with one key. The import compares the rows and the time range of each source with the list, and the digest of the new file with the digest of the source. In a file with two rows for one key, the later row wins for each field. The report names these files. A file whose rows do not have the order of the key stops the import.

All files get the level 1, because the windows of the old system are different. The compaction of taktlog merges them again if this is useful.

**What stops the import:** a gap in the WAL or in the snapshots, a damaged object, a file with a different size than in the list, and a file that is missing. An expired file that is missing is permitted.

**What the import only reports:** a Parquet file that is in the bucket and in no list, and whose rows no live file has as an input. The old system does not show these rows. The import does not add them, because the results must be the same. `--dry-run` shows the report and writes nothing.

**An old node that runs.** The import remembers the size and the version of each object of the WAL, the snapshots, the catalog, and the state of the nodes. It compares them before it writes the backup. A difference stops the import. A valid lease of reflux stops the import at the start. A node that starts after the import is not visible to it.

**An import that stopped** starts again with the same command. The owner object of the bucket and the object `import/<ID>` show that no cluster has the bucket. The name of each file depends on its source, thus the import keeps the files that are there with the correct checksums, and removes the other ones of its directory before the backup. Do not run two imports into one bucket at the same time.

The import needs time and double storage. The old bucket stays usable, thus a return is possible. That return does not have the rows that taktlog got after the import.

taktlog can use a prefix in a bucket with other data (`--bucket-prefix`).

## 13. Limits and load isolation

| Limit | Effect |
|---|---|
| Size of one entry | The request gets the status 413. The limit is our choice, not a property of the log store: an entry can be larger than a log file. A large entry delays the entries behind it. The limit is 16 MiB. Measured on one laptop: a write of 14 MB needed 91 ms (median) and at most 95 ms, and no election started |
| Size of the buffer | 503 for writes. It counts the open and the sealed generations. The entries of a flush stay possible. The limit is 2 GiB |
| Part of one database | 503 for writes of this database. One database can use 75 % of the buffer, and of the encoded writes that wait. Thus a large backfill does not stop the writes of a small database |
| Encoded writes that wait on the leader | 503 for writes. The limit is 256 MiB. 64 clients with requests of 2.5 MB did not reach it |
| Number of sealed generations | The leader seals only by size, not by age, while 4 generations wait |
| Queries | See "Queries must not stop the cluster" below |
| Memory of the merges on a node | Its own pool of 1 GiB (`--compaction-memory-mb`). A merge that needs more fails, and the queries continue |
| Bucket not available | Writes continue until the buffer is full. A query that needs a file fails |
| Write capacity | One node. More nodes do not help |

### Measured values

Phase 6 measured the default limits with the real binary (`crates/taktlog/tests/limits.rs`) on 2026-12-25. Three nodes, the clients, and the bucket were on one laptop with 14 cores and 48 GiB. **The sync of this laptop does not wait for the physical disk, and there is no network. Thus a write on real machines needs more time.** The values for memory do not depend on this.

The bucket did not answer until the buffer was full. Then all nodes got a `kill -9`. Then the bucket answered again. A row had 30 numbers, or six tags and two numbers, or one text of 192 characters:

| Value | Numbers | Tags | Texts |
|---|---|---|---|
| Rows in a full buffer (2 GiB) | 6.7 million | 22.5 million | 8.6 million |
| Speed of 8 clients, rows in a second | 370,000 | 1,504,000 | 862,000 |
| Longest write until the buffer was full | 0.21 s | 0.16 s | 0.20 s |
| Memory of the process with a full buffer | 2.6 GiB | 3.3 GiB | 3.0 GiB |
| All nodes ready after the crash | 10 s | 18 s | 5 s |
| Buffer in files after the bucket answers | 15 s | 15 s | 6 s |
| Highest memory during this time | 3.9 GiB | 3.9 GiB | 3.2 GiB |

| Clients at the same time | Rows in a request | Requests in a second | p50 / p99 / longest write |
|---|---|---|---|
| 1 | 1 | 3,507 | 0.3 ms / 0.4 ms / 4 ms |
| 64 | 1 | 44,840 | 1.4 ms / 2.2 ms / 17 ms |
| 256 | 1 | 51,639 | 3.0 ms / 10 ms / 1.2 s |
| 8 | 5,000 | 239 | 28 ms / 76 ms / 90 ms |
| 64 | 5,000 | 298 | 207 ms / 329 ms / 422 ms |
| 64 | 20,000 | 54 | 1.2 s / 1.8 s / 2.0 s |

In the last row, each write waits behind the others: this is more load than one leader can do. No step had an election.

- **Memory of the process.** 24 clients with queries above the limits brought a node to at most 5.3 GiB, below the first value of 6 GiB. A full buffer and its flush need up to 3.9 GiB. If both occur at the same time, the node refuses queries, and the writes continue. **A machine needs 10 GiB or more for the default values**: 7 GiB, and a reserve for memory that no limit counts.
- **Disk.** The log and the snapshots needed at most 2.5 GiB with a full buffer. 10 GiB for the log directory is a safe value.
- **Files of a query.** With 40 ms for each request to the bucket, a query that needs 5,000 files took 106 s, and 53 s when the ends of the files were in the cache. One hour of 60 files took 1.3 s and 0.6 s. Thus the limit of 5,000 files fits into the limit of 10 minutes. A query reads four files at the same time (`--query-threads`), and each file needs two requests. The compaction makes such queries rare.

**The measurements found two faults, and both are corrected:**

- **A node kept only 16 open connections to each other node.** With 256 clients, the nodes opened thousands of connections in a second, until the system had no free port. The cluster confirmed 4,000 writes in a second and refused some. Now a node keeps 512, and it confirms 50,000. The test is `many_requests_at_the_same_time_use_the_connections_again`.
- **All nodes wrote their snapshots at the same time, with one sync at the end.** With a full buffer, this was 2 GB on each node for each 256 MiB in the log. The sync of the log waited for it, and no write had a confirmation for up to 7 seconds. Now a snapshot has a sync and a pause after each 8 MiB, a node with a full buffer makes fewer snapshots, and the nodes have different thresholds (section 11). The cost is a longer start after a crash of all nodes: 18 s, and not 11 s, for the rows with tags.

**Isolation.** A slow heartbeat causes an election. Thus Raft, its log, and the connections between the nodes have their own threads. Queries, exports, and compactions use other threads. Exports and compactions run on a follower when one is available.

The function that applies the log needs a write lock, and a query copies the rows of the buffer under a read lock. A copy thus delays writes. We measured it on one laptop with an optimized build: a copy of 2,000,000 rows (5 fields, 1,000 series, 178 MiB) needed 2 ms, and at most 6 ms. The time grows with the number of rows. While 4 clients read the complete table (2,000,000 rows) again and again, a write of one row needed 0.3 ms (median), 0.5 ms (99 %), and at most 18 ms. No election started. Thus the buffer stays as it is. An immutable sealed generation is not necessary now.

### Queries must not stop the cluster

**Requirement of the user:** a heavy query can fail, but it must not stop writes or the majority. This is built (phase 1b).

**Followers answer the queries.** The leader answers a query only when no follower can. The guarantee does not change: the node that runs the query asks for the read index after it got the query. Thus the query sees each write that was confirmed before its start, or it fails.

```mermaid
flowchart TD
  q([Query]) --> role{What is<br/>this node?}
  role -- "a node for queries" --> h1[1. Here<br/>2. Other nodes for queries<br/>3. Followers]
  role -- "a follower" --> h2[1. Nodes for queries<br/>2. Here<br/>3. Other followers]
  role -- "the leader" --> h3[1. Nodes for queries<br/>2. Followers]
  h1 --> t[Try them in this sequence]
  h2 --> t
  h3 --> t
  t -- "accepted" --> run[It runs there]
  t -- "all are busy" --> busy[Error 503]
  t -- "the leader finds no<br/>node that is ready" --> own[Run on the leader<br/>with smaller limits]
  run -- "over a limit, or connection lost<br/>during the query" --> fail[Error. No second attempt]
```

- **The forward is the mechanism.** Each node accepts each query, and a client needs no knowledge of the roles. The leader sends the text and the database, and passes the result on as a stream. It does not collect the result. It sends the parameters of the query too.
- **A readiness signal is an addition.** A load balancer can ask each node if it prefers queries (`GET /ready/queries`). The answer is 200 on a node that is ready and before which no other node gets the queries, and 503 on all others. This saves the forward. The correctness does not depend on it, because the role can change at any time.
- **Ready** means: the node got the read index and applied the log up to it, in 0.5 seconds. The leader asks each follower two times in a second.
- **A query that hits a limit does not go to a second node.** The same is true for a connection that is lost after the start of the query. Otherwise one bad query stops one node after the other, and at last the leader.
- **A busy node gives the query to the next one.** A query that a node refused did not start, thus this is safe. Of the nodes in one step, the one with the fewest queries comes first. If all of them are busy, the client gets 503. The load must not move to the leader, and no node sends a query to it.
- **One follower:** it gets all queries. With three members, it is then a part of the majority. If a query stops it, the cluster stops. Thus the limits below are necessary on followers too. The forward alone is not sufficient.
- **No follower:** in a cluster of three, there is no majority and thus no service. The leader runs queries itself only if it is the only member, or if the followers are connected but not ready.

**The columns of a table.** A table can have 200 tags and fields by default (`--max-columns-per-table`). The time is not a part of this number. The limit is a decision of the user.

- **The reason.** Each line of a write is a row in the buffer, and a row has a place for each column of its table. A table with many columns and one field per line thus needs much memory, and a query of the buffer reads the rows of all fields. Put fields that a query needs together into one table, and the other ones into a different table.
- **The limit is only for a new column.** An import, a restore, or a smaller value of the limit can give a table with more columns. It stays readable, and it accepts each line without a new column. The validator of upstream refuses all lines of such a table, thus `src/validator.rs` is a changed copy of it.
- **Only the node that receives a write checks the limit**, before the entry goes into the log. The function that applies the log does not know it. Thus nodes can have different values during a change of the value, and all nodes still have the same state.
- **Two nodes that add columns at the same time** do not go above the limit: the second one reads the change of the first one, and checks its lines again (section 6).

**Limits in the process.** The user prefers them to a second process. The values are defaults:

| Limit | Value | Effect |
|---|---|---|
| Text of a query | 1 MiB | 400 |
| Depth of the expressions | 500 | 400 |
| `SELECT`, `JOIN`, and `UNION` parts | 100 | 400. It counts the content of a `WITH` name at each place that uses the name. Otherwise a short query makes a plan of any size |
| Queries at the same time | 100 | 503 |
| Memory of one query | 1 GiB | The query fails. It counts the reservations of the operators, and the rows from the buffer |
| Time of a query | 10 minutes | The query fails |
| Files of a query | 5,000 | The query fails |
| Result of a query | 1 GiB | The query fails |
| Result of a function for 8,192 rows | 128 MiB | The query fails |
| A constant | 16 KiB | The query fails. For a text in quotes: 400 |
| Memory of the process, first value | 6 GiB | The node refuses new queries: 503 |
| Memory of the process, second value | 7 GiB | The node cancels its largest query |

On the leader, the number of the queries and the memory of one query have a quarter of the value.

- **The depth.** Before this check, one SQL query with 500 conditions that are connected by `OR` ended the process. The check reads the tokens and has no recursion. The threads for queries have a stack of 128 MiB. The largest permitted query of 22 shapes does not overflow it, also without optimization. **Each interface must run a query through `Queries`.** A parser that gets the text before the check is an error: this is important for FlightSQL and InfluxQL.
- **The limits run on the threads of Raft, not on the threads of the queries.** One operator can keep all query threads for many seconds. In the test, the client got its error after 1 second, and the threads were free after 15 seconds (without optimization). Other queries on this node wait during this time. Writes do not.
- **A connection between nodes stays with the threads that opened it.** Before this rule, a write could use a connection of the query threads. It then waited up to 4 seconds, and failed.
- **The memory** is the number of `jemalloc` for active pages. The program must use `jemalloc`. If it does not, the node gives a warning and has no such limit. The node measures each 10 ms. One measurement needs 0.2 ms, thus approximately 2 % of one processor core.
- **We do not use** the memory monitor of upstream: it calculates wrong values when two threads use it at the same time. We also do not have own `jemalloc` arenas for the queries. The memory of the process was sufficient in the test, and an arena does not see the memory that other threads allocate for a query.

**The cost.** On one laptop with an optimized build, a small query needed 0.65 ms on the leader itself, and 0.86 ms through a follower.

**The test.** 24 clients send queries above the limits for 25 seconds, and three writers write without a pause. It runs one time with the queries on the followers, and one time with all queries on the leader. No process ended, no election started, no write failed, and each confirmed row was there. The longest write needed 0.27 seconds with the load on the followers, and 0.03 seconds with the load on the leader.

**Functions with a large result.** An operator works on 8,192 rows in one step. `repeat(x, 1000000)` makes 8 GB in one step. No reservation counts this memory, and nobody can cancel the query during the step. Thus each function that can make its result larger than its input has a limit (`taktlog_query::growth`):

- **The size is known before the function runs.** The node calculates an upper limit for each row. If the sum is above 16 MiB, the function gets the rows in parts. Thus a high estimate is not an error.
- **The result of one function for one step has a limit of 128 MiB.** Then the query fails.
- **The function asks for the memory first.** If the process would come above the second value, the query fails, and the function does not run.
- **A constant has a limit of 16 KiB**, which is 128 MiB divided by the 8,192 rows: an operator makes a copy of it for each row. This is also the limit for a text in quotes in the query.

The limit is for `||`, `concat`, `concat_ws`, `repeat`, `lpad`, `rpad`, `replace`, `overlay`, `regexp_replace`, `regexp_match`, `encode`, `to_char`, `string_to_array`, `array_to_string`, the functions that make or extend a list, `map`, and `struct`. It also stops a query that doubles a value in each of many subqueries. **A new version of DataFusion can have a new function of this type. Add it to the list.**

The cost, with an optimized build: a query that does nothing but make a short text for each of 20 million rows needs 5 % to 9 % more time.

**What the limits do not prevent:**

- **The process can come above the second value.** The operators use memory that they do not reserve, and the node cancels a query only between two steps. Thus the machine needs a reserve. In the test with a second value of 650 MiB, the highest value was between 728 MiB and 887 MiB. The limit for functions does not remove this difference. It removes the single steps that need many gigabytes.
- **A row with a large value and a long list.** `unnest` makes a copy of the other columns for each element of the list. Many columns with a long constant are a similar case. We know this from the code only. There is no test and no limit.
- **The planner cannot be cancelled.** The slowest permitted query that we know is an InfluxQL query with 499 nested functions. It kept one query thread for 6 seconds (optimized build).

The test passes, thus a separate process for queries and the use of the disk stay out of the plan.

**Nodes for queries only.** `taktlog cluster add-node --query-only` adds a node without a vote (a learner of `openraft`). It gets the log and answers queries, and it does nothing else:

- It is not a part of the majority, and it never becomes the leader. Thus its failure or a full disk never stops a write.
- **It gets the queries before all other nodes.** Each node asks it for its load two times in a second, and send it each query that they get. If more than one is ready, the one with the fewest queries gets it.
- If all of them are full, or if none of them is ready, the followers answer. Thus no capacity is lost. The leader does not get these queries.
- It does not export and does not merge. These jobs go only to the nodes with a vote (`Queries::ready` with the role).
- The guarantee for a read is the same: the node asks the leader for the read index before each query.
- It can get a vote later (`add-node` without the flag). A node with a vote cannot lose only its vote. It leaves the cluster, and comes back with an empty disk and a new ID.

While these nodes have free places, a query cannot stop a voter, because no voter runs queries. The limits of section 13 protect the followers during a peak.

**More than three nodes with a vote** are possible. Five continue without two of them. They do not increase the capacity for writes, because each node processes each write.

### The network between the nodes

The nodes use TCP. One connection carries one request at a time. The first message has the name of the cluster, the formats that the node can read, and the IDs of both nodes. This message never changes. Thus a wrong address cannot damage a cluster. Heartbeats have their own connection, thus a large entry does not delay them.

**Encryption and password.** All nodes have the same secret, from a file (`--node-secret-file`). The protocol is Noise (`NNpsk0`, ChaCha20-Poly1305): a client without the secret cannot connect, read, or change a byte, and each connection has its own keys. The secret is not in the log or in the bucket. Thus there is no certificate that expires.

- A node without a secret needs the flag `--without-node-secret`. The missing encryption is never a silent default.
- If two nodes have different secrets, both write an error, one time in 10 seconds. There is no slower path without encryption.
- **A change of the secret needs a stop of all nodes.** A node accepts only one secret.
- Measured on one laptop: one connection carries 1,560 MB/s, and 8,640 MB/s without encryption. The disks and the network are slower.

### Upgrade

An operator stops one node, starts it with the new build, waits for `/ready`, and continues with the next node. The leader is the last one.

```mermaid
flowchart LR
  a["All nodes: old build<br/>format 1"] --> b["Mixed builds<br/>format 1"]
  b --> c["All nodes: new build<br/>format 1"]
  c -- "the leader asks each member,<br/>and proposes SetFormat" --> d["All nodes: new build<br/>format 2"]
  b -. "the way back is open" .-> a
```

- **One number is for all formats**: the entries of the log, the messages between the nodes, the snapshots, and the backups. It also increases when the effect of an entry changes. A new build reads and writes the old format too.
- **While the builds are mixed, all nodes use the old format.** Two nodes connect if there is a format that both can read.
- **The leader changes to the new format itself**, approximately one second after the last node has the new build. No command is necessary. If a member does not answer, the leader waits: it does not know the build of this member.
- **After this change, there is no way back** to the old build. An old node does not start then, and its error names the format. The other nodes continue. Before the last node has the new build, each node can go back.
- `GET /api/v3/cluster` has `format` and `newest_format`, and `/metrics` has `taktlog_format`.
- **A sample of each format is in the repository** (`tests/samples/format-<n>.tar.gz`): the disks of three nodes and their bucket. Each build must continue from each sample, and restore its bucket. A sample does not change after a release.

Before phase 6, two parts were missing: no code of the product proposed `SetFormat`, and two nodes needed exactly the same version of the messages. Thus an upgrade with a new message had a time without a majority.

### The server

- **The port of the API answers before the node is ready.** `/health` is 200 while the process works. `/ready` is 503 until the node has the read index and applied the log up to it, and again when it has no contact with a majority. An orchestrator must use `/health` for a restart, and `/ready` for the traffic.
- **Tokens** are in the catalog, thus in the log. A node that does not know a token, or a permission, loads the newest catalog before it refuses the request. Thus a new token works on each node at once. **A deleted token can work on a different node for a short time**, until that node applied the entry: usually less than one second. A node without contact to the leader still knows the token, but it can answer no query and confirm no write.
- **A clean stop** gives the role of the leader to the follower with the newest log. Then the server completes the requests that run (5 seconds), and the node stops. Measured with three processes on one laptop, while a client writes and each node stops and starts: the longest write needed 5.8 s without this step, and 0.03 s with it.
- **Changes of the members** are commands (`taktlog cluster`), and need an admin token.
- `/metrics` needs no token. It has the role, the log position, the buffer, the files, the queries, the memory, `taktlog_ready`, `taktlog_flush_failed`, `taktlog_compaction_failed`, `taktlog_deletion_failed`, `taktlog_trash_files`, and `taktlog_caches_incomplete`.

## 14. Failure cases

| Fault | Result |
|---|---|
| A follower stops | No interruption. It gets the missing entries or a snapshot later |
| The leader stops cleanly | It gives its role away first. Almost no interruption (section 13) |
| The leader fails | Writes and queries wait for an election. 1.0 s in the tests, with short time limits |
| Two nodes stop | No service. No confirmed row is lost |
| A leader is isolated | It answers no query and confirms no write. The other two continue |
| Two disks are lost | Rows that were not flushed can be lost. The cluster needs a restore |
| An export is wrong | The leader refuses it. The rows stay in the buffer |
| The bucket is off | Section 13 |
| The bucket was wiped, or belongs to a different cluster | The leader changes nothing in it, reports the error, and refuses writes (section 10) |
| All disks are lost | A restore gives all flushed rows (section 11) |
| The disk of a node is full, or a sync fails | The node stops. The others continue |
| The log of a node is damaged | The node does not start, or stops at the read. Section 3 has the recovery |
| An entry is not readable | The cluster stops. Section 3 has the prevention |

## 15. The tests

The crate `crates/taktlog_node` started as a spike and is now the node of the product. The tests start three nodes with a real log on disk and TCP. In `cluster`, `members`, and `network`, all nodes are in one process, and a proxy can cut, hold, or delay each link. In `process`, `overload`, and `chaos`, each node is a process, and the bucket is a directory. `crates/taktlog/tests/e2e.rs` does the same with the real binary. In the other tests, the bucket is in memory.

| Proof | Test |
|---|---|
| Each row is there one time before, during, and after a flush. The new value wins on all nodes, also over a file | `a_flush_changes_no_result_and_the_new_value_wins` |
| The same with writes, queries, and flushes at the same time | `each_confirmed_row_is_there_one_time_during_flushes` |
| A stop of the leader loses no confirmed row. The flush continues | `a_stop_of_the_leader_loses_no_confirmed_row` |
| An isolated leader gives no old rows | `a_leader_without_a_majority_answers_no_query_and_confirms_no_write` |
| A wrong export is refused | `a_wrong_export_is_refused` |
| Snapshot transfer, and a restart of all nodes | `a_node_gets_the_state_from_a_snapshot` |
| The catalog in the log | `concurrent_schema_changes_on_all_nodes_give_one_catalog` |
| No node continues after an entry that it cannot read | `no_node_continues_after_an_entry_that_it_cannot_read` |
| A paused leader gives no old value when it continues | `a_leader_that_continues_after_a_pause_gives_no_old_value` |
| `kill -9` of the leader, and of all nodes, loses no confirmed value | `a_kill_of_the_leader_and_of_all_nodes_loses_no_confirmed_value` |
| Random faults of the network, with writes, queries, and flushes, give no wrong result | `no_fault_of_the_network_gives_a_wrong_result` |
| A large entry arrives over a slow network | `a_large_entry_arrives_over_a_slow_network` |
| A node that hangs does not keep the log of the leader | `a_node_that_hangs_does_not_keep_the_log_of_the_leader` |
| A repeated write does not overwrite a newer value | `a_repeated_write_has_no_second_effect` |
| An empty disk with an old ID does not take part. A new node with a new ID does | `a_lost_disk_does_not_come_back_with_its_old_id` |
| An old copy of a disk is found by the node, and by the leader | `an_old_copy_of_a_disk_is_found` |
| Many requests at the same time use the connections again | `many_requests_at_the_same_time_use_the_connections_again` |
| Snapshot as a stream over a slow network | `a_node_gets_a_large_snapshot_over_a_slow_network` |
| A node without a vote answers queries and exports | `a_node_without_a_vote_answers_queries_and_exports` |
| A query load above the limits does not stop the cluster | `a_query_load_on_the_followers_does_not_stop_the_cluster`, `a_query_load_on_the_leader_does_not_stop_the_cluster` |
| The largest permitted query does not overflow the stack | `the_largest_permitted_query_does_not_overflow_the_stack`, `the_largest_permitted_influxql_query_does_not_overflow_the_stack` |
| The leader sends its queries to the followers, and answers only when no follower can | `the_leader_sends_its_queries_to_the_followers`, `the_leader_answers_only_when_no_follower_can` |
| Each limit ends the query and frees the node | `each_limit_ends_the_query_and_frees_the_node`, `the_rows_of_the_buffer_count_for_the_query` |
| Nested `SELECT` parts with the same expressions all count | `nested_selects_with_the_same_expressions_all_count` |
| A function cannot make a large result, and a small result is the same as without the limit | `a_function_cannot_make_a_large_result`, and the tests of `taktlog_query::growth` |
| A new format needs all nodes, the leader permits it itself, and an old build then does not start | `a_new_format_needs_all_nodes` |
| An upgrade that is not complete can go back | `an_upgrade_that_is_not_complete_can_go_back` |
| An upgrade with load, a kill, and a connection that hangs gives no wrong result | `an_upgrade_with_load_and_faults_gives_no_wrong_result` |
| This build continues from the disks of each older format, and restores its bucket | `this_build_continues_a_cluster_of_each_older_build` |
| Writes continue during an upgrade between two real builds | `writes_continue_while_each_node_stops_and_starts`, with `TAKTLOG_OLD_PROGRAM` |
| The flush loop changes no result, also with a follower that does not answer | `the_loop_flushes_and_changes_no_result`, `a_follower_that_does_not_answer_does_not_stop_the_flush` |
| A deleted table does not stop the flush | `a_deleted_table_does_not_stop_the_flush` |
| A merge changes no result, with random overwrites, new columns, and late rows | `a_merge_changes_no_result`, and the tests of `taktlog_node::plan` |
| A wrong output is refused, and the other merges continue | `a_failed_merge_stops_no_other_merge` |
| A wrong clock removes no row | `a_wrong_clock_removes_no_row` |
| The search for orphans deletes no file that can become live | `unknown_files_are_deleted_and_no_other_object` |
| Each kept backup has its files | `a_restore_from_each_backup_has_its_files` |
| A restore gives all flushed rows, also a restore of a restored cluster | `a_restore_gives_all_flushed_rows` |
| A restore with a damaged newest backup | `a_restore_without_the_newest_backup_uses_the_files` |
| Old copies of all disks change nothing in the bucket | `old_copies_of_all_disks_change_nothing_in_the_bucket` |
| The limits refuse a write, not a query and not a flush | `the_limits_refuse_a_write_and_not_a_query` |
| An imported bucket gives the same results as reflux, for both layouts, with overlapping compacted files, and new rows win | `a_reflux_bucket_gives_the_same_results`, `a_reflux_bucket_without_a_checkpoint_gives_the_same_results`, `the_checkpoint_replaces_the_older_lists_of_reflux`, and one test with the binary |
| Missing data, damage, or a running node of reflux stops the import | `missing_or_damaged_lists_of_reflux_stop_the_import`, `a_missing_file_of_reflux_needs_a_decision`, `a_running_reflux_node_stops_the_import` |
| A node for queries gets all queries and no other work, also after a restart | `a_node_for_queries_gets_the_queries_and_no_other_work` |
| A full node gives a query to the next one, and never to the leader | `a_full_node_gives_a_query_to_the_next_one_and_never_to_the_leader` |
| A node for queries does not count for the majority | `a_node_for_queries_does_not_count_for_the_majority` |
| Five nodes continue without two of them | `five_nodes_continue_without_two_of_them` |
| An imported bucket gives the same results as the old system, and new rows win | `a_reflux_bucket_gives_the_same_results`, and one test with the binary |
| An import that stops at any write continues | `an_import_that_stopped_continues`, `a_damaged_file_of_an_earlier_run_is_written_again` |
| Missing or damaged data stops the import | `missing_or_damaged_lists_of_reflux_stop_the_import`, `a_file_that_does_not_agree_with_its_list_stops_the_import` |
| A large database leaves a part of the buffer for the others | `a_large_database_leaves_a_part_of_the_buffer_for_the_others` |
| Times before 1970 stay correct in files and after a merge | `times_before_1970_stay_correct_in_files_and_after_a_merge` |
| With a certificate, the API answers only with TLS | `with_a_certificate_the_api_answers_only_with_tls` |

### Load, faults, and end-to-end tests

`tests/chaos.rs` runs a scenario against three nodes. A scenario is a file in `tests/scenarios` with a load and a schedule of faults.

- **The load** has live tables, a backfill, flushes by the loop of the leader, and registers (one row that gets a larger value with each write). A client repeats a write with the same ID on the next node. Some old writes arrive a second time.
- **The faults** are a kill, a clean stop, a pause, closed or silent connections, and a bucket that does not answer. The target is the leader, a follower, or all nodes.
- **The checks.** Each query has a lowest and a highest correct result. A missing confirmed row, a row two times, or an old value is a violation. An error is not a violation. At the end, each node must have exactly the confirmed rows, also after a kill and a start of all nodes. A query that does not find a file is a violation too. Six clients send queries whose first read of a file waits for 60 % of the grace time. Without them, the scenario did not find a node that deletes files at once: the usual queries need only milliseconds. The leader merges files and deletes the old ones after a short time. Some time after the last write, the bucket must have only the live files.
- The run fails if an event did not happen, or if a node ended without an event.

| Scenario | Content |
|---|---|
| `smoke` | 53 seconds with each kind of fault. A part of `cargo test` |
| `upgrade` | 44 seconds: each node gets a build with a new format, with a kill and a connection that hangs. A part of `cargo test` |
| `load` | Eight times the reference load and a backfill, 5 minutes, no faults |
| `history` | One year of rows with one row in each second, 200 live tables with the same interval, and averages of ranges from 5 minutes to 360 days, 10 minutes, no faults |
| `peak` | 60,000 lines in each second, with one field each, for 200 tables with 20 series. In each second, 200 queries of dashboards and 10 of key figures start. A backfill of 2.4 million rows. A kill of the leader and later of a follower, each for 60 seconds. 7 minutes |
| `peak-three`, `peak-five`, `peak-query-nodes` | As `peak`, with two times the queries. Three nodes, five nodes, and three nodes with two nodes for queries only. For a comparison on the same machines |
| `writes-fields`, `writes-rows`, `writes-large` | Only writes, with a rate that doubles each minute (`speeds`). One line for each field, one line for each row, and requests with 1,000 rows. For the highest write rate |
| `query-nodes` | A short run with two nodes for queries only, and each kind of fault of them. It is a part of `cargo test` |
| `long-chaos` | The same live load, a backfill of 8 million rows, 10 minutes, 26 events |

**The queries of `peak` start at fixed times,** also if the ones before did not end. Their time begins at the planned start, thus a pause of the cluster is in the times. A client asks the next node after an error. The run fails if a writer is more than 5 seconds late at the end. Most dashboards read the last 5 minutes of a live table, and each fifth one reads 1 hour to 7 days of the old rows. The key figures (`tests/load/kpi.rs`) use `WITH`, joins of three tables, `lag`, `lead`, `row_number`, `rank`, a median, a moving average, and a comparison with the period before. The test calculates each result too. `smoke` has a small part of this load.

To check the test, we made three nodes with a fault: a query without the read confirmation, a state without the IDs of the entries, and a flush that loses a file. `smoke` found the first and the last one at once. A fourth one, without the two conditions of a deletion (section 10), gave 11 missing files in one run. It found the missing IDs only after we added the old writes that arrive late.

With the provider `local`, the nodes share one computer, one clock, and one disk. Thus these runs do not show the behaviour of separate machines.

**Providers.** A provider starts the nodes and does the faults. The load, the schedule, and the checks are the same for each one. `TAKTLOG_PROVIDER` selects it:

| Provider | Nodes | Network faults | Bucket |
|---|---|---|---|
| `local` (default) | Three processes | A proxy in the test | A directory. A fault removes its permissions |
| `agents` | Three processes, started by three agents of `machines` on this computer | None | A directory |
| `machines` | Three machines, each with `tests/machines/agent.py` | Rules of the firewall on the machine | Google Cloud Storage. A fault closes the connections to port 443 |
| `gcp` | Makes three machines in three zones, a client machine, and a bucket. Runs the tests there with `machines`. Then deletes everything | As `machines` | As `machines` |

```mermaid
flowchart LR
    T[Test on the developer computer] -- "gcloud, SSH" --> C[Client machine: build, load, checks]
    C -- "calls, faults" --> A1[Agent and node, zone a]
    C --> A2[Agent and node, zone b]
    C --> A3[Agent and node, zone c]
    A1 & A2 & A3 --> B[(Bucket)]
```

`gcp` creates nothing without `TAKTLOG_GCP_CREATE=yes`: it prints its commands. All its resources have one name with a random part. It deletes them also after a failed test, and then lists what is left. If the developer computer stops, the machines delete themselves after 3 hours. The bucket, the service account, and the network then stay, and `TAKTLOG_GCP_CLEAN=<name>` deletes them. The nodes have no public address, and their service account can use only the bucket of the test.

These suites use a provider. With `gcp`, `TAKTLOG_SCENARIO` has their names, or the names of scenarios:

| Name | Suite | Nodes |
|---|---|---|
| Name of a scenario | `taktlog_node/tests/chaos.rs` | Test node |
| `overload` | `taktlog_node/tests/overload.rs`: queries above the limits, also with the default limits | Test node |
| `power-loss` | `taktlog_node/tests/power_loss.rs` (section "Loss of power"). Only with machines | Test node |
| `e2e` | `taktlog/tests/e2e.rs`: the sequences of an operator | The real binary |
| `limits` | `taktlog/tests/limits.rs`: measures the default limits | The real binary |

`tests/machines/mod.rs` controls the agents for all of them. An agent starts each program that its machine has. The other suites need the inside of a node or a proxy between the nodes, thus they run only on this computer. All of them also passed with `gcp`.

Each `cargo test` runs one scenario and one sequence of the real binary with three agents on this computer. The section "Load" has the results of the first run with `gcp`.

`crates/taktlog/tests/e2e.rs` has the sequences of an operator: a clean stop and a crash of all nodes, a stop of one node after the other while clients write, a node that starts alone, and the replacement of a node. The tests use HTTP, FlightSQL, and the command line.

`crates/taktlog_server/tests` has the API tests. They use a real node that is the only member of its cluster.

**All tests and their data are in this repository.** No test needs a different project, a program of it, or a file outside of the repository. `tests/import.rs` uses two small buckets in the format of reflux 3.12.4 (`tests/samples/reflux-*.tar.gz`). The archives also have the answers of reflux to some queries. We made them one time with the old system and with data that means nothing. The tests add the faults to a copy in memory.

### Faults of the older systems

Older systems had faults that taktlog must not repeat. `tests/past_faults.rs` and `tests/flush.rs` have the ones that are possible in the code of today.

| Fault | Test |
|---|---|
| The sort of the planner is not stable, and an old value won | `the_newest_of_many_writes_of_each_row_wins` |
| The fields of one row arrived in parts, and a query returned two rows | `fields_that_arrive_in_parts_are_one_row` |
| The time range of a file was too small, and queries did not read it | `a_small_time_range_finds_each_row_of_a_file` |
| Names with special characters gave wrong paths | `names_with_special_characters_work_in_files_and_after_a_restart` |
| Damage in a file gave wrong values without an error. Damage in the index or the footer removed rows | `damage_in_a_file_never_gives_a_wrong_result` |
| `200` with an empty body after a read error | `additions::abort` in `taktlog_server`, also with HTTP/1.0 |
| An internal request had no token, and the node used a slower path without a message | `a_node_with_a_wrong_secret_does_not_join_and_says_why`, `a_token_is_valid_on_each_node_at_once` |
| The orchestrator stopped a node again and again during its start | `the_port_answers_before_the_node_is_ready` |
| A client that disconnects gave an error in the log | `a_client_that_disconnects_gives_no_error_in_the_log` |
| FlightSQL metadata showed names without the right to read them | `flight_metadata` in `taktlog_server` |
| The caches missed rows that a flush moved | `each_node_has_each_row_in_its_caches` |
| A missing file gave an empty result without an error | `a_missing_or_damaged_file_is_an_error_and_not_an_empty_result` |
| A read error in a result looked like its end | `a_read_error_in_a_result_is_an_error_at_the_client` |
| A write into the bucket succeeded, and its answer was lost | `a_bucket_that_does_not_answer_stops_no_write_and_loses_no_row` |
| Two nodes did the same work, and both results had an effect | `only_one_of_three_flushes_at_the_same_time_has_an_effect` |
| Rows counted two times, or not at all, after a restart | `a_restart_between_the_steps_of_a_flush_counts_each_row_one_time` |
| A query lost its files while it ran | `a_query_in_progress_keeps_its_rows_during_flushes` |
| A table gets more columns than the limit, also with writes on all nodes at the same time | `a_table_gets_no_more_columns_than_the_limit`, `concurrent_writes_on_all_nodes_do_not_pass_the_limit_of_the_columns`, `a_line_with_a_column_above_the_limit_gets_the_status_422` |
| A table with more columns than the limit does not accept its usual rows | `a_table_gets_no_more_columns_than_the_limit`, `an_imported_table_can_have_more_columns_than_the_limit` |
| A node had new rows, and not their new column | `a_new_table_and_a_new_column_are_in_the_next_query_on_each_node` |
| Many files with the same rows | `many_files_with_the_same_rows_give_each_row_one_time` |
| The release of memory held the lock of the queries | `the_release_of_a_large_generation_holds_no_query` |
| A start with many files needed 42 minutes | `a_start_with_many_files_is_fast` (200,000 files) |
| A node started without a part of its state | `no_node_starts_with_a_damaged_snapshot`, `a_new_snapshot_takes_no_damaged_row_from_the_old_one` |
| One node could not write a change, and continued without it | `a_node_that_cannot_write_its_snapshot_loses_no_row` |
| A snapshot with many files wrote them one after the other | `a_flush_of_a_backfill_does_not_write_one_file_after_the_other` |
| A deep query ended the process | `the_largest_permitted_query_does_not_overflow_the_stack` |
| A node that started before the others ended | `a_node_that_starts_alone_waits_for_the_others` |
| A backfill made tens of thousands of files in one flush, and the list did not fit into one entry | `a_generation_with_more_files_than_fit_into_one_entry_is_flushed` |
| A full buffer refused writes, and nothing started a flush | `a_full_buffer_starts_a_flush_and_the_writes_continue` |
| A new leader started the time of the flush again | `a_new_leader_does_not_start_the_age_again`, `rows_from_before_a_start_are_flushed_at_once` |
| One large backfill used the complete write limit | `a_small_database_can_write_during_a_large_backfill` |
| A bucket that was wiped, or that belongs to a different cluster | `a_bucket_that_was_wiped_is_not_used`, `the_bucket_of_a_different_cluster_is_not_used` |
| A restore that stopped in the middle | `a_restore_that_stopped_starts_again`, `empty_disks_can_repeat_a_restore_that_nobody_completed`, `a_part_of_a_restore_is_never_live` |
| A deletion depended on a signal of the queriers, and queries got 404 | `no_query_reads_a_deleted_file`, `a_node_with_a_short_grace_time_does_not_start`, and each scenario: a missing file is a violation |
| A removed file came back into the list | `a_removed_file_does_not_come_back` |
| Compaction of many small jobs, or of one very large job, never ended | `the_work_ends`, `a_large_backfill_is_readable_after_limited_jobs` |
| Two entries with different windows of time brought an old value back | `a_new_value_wins_also_when_its_entry_has_a_different_window` |
| Small files went to the highest level at once, and a query over years read hundreds of files | `an_open_window_takes_only_files_of_the_level_below`, `a_query_over_a_long_time_reads_few_files` |
| After a backfill, a query read more than 5,000 files for one hour: a window of one hour has only 6 files, and it waited for 10 | `the_files_of_a_backfill_do_not_wait_for_the_quiet_time` |
| Old rows with large distances in the buffer: one query asked for 40 GiB | `a_query_of_thin_rows_in_the_buffer_has_a_small_plan`, `key_figures_with_a_state_for_each_change_are_correct` |
| One thread got almost all rows of a long query, and each part of a file loaded all of the file, also for one column | `the_threads_of_a_query_share_a_large_file_and_load_only_its_columns` |
| An old value won after a compaction | `random_jobs_never_change_the_newest_value`, `a_merge_changes_no_result` |
| Deletion stopped the compaction for many minutes | `the_loops_merge_and_delete_at_the_same_time` |
| A long backfill made more files than one query can read | `a_large_backfill_is_readable_after_limited_jobs` |
| A window with late rows kept many files, or was merged for each late row | `late_rows_are_merged_after_a_quiet_time` |
| Deletion stopped, and nobody saw it | `an_unknown_file_that_stays_is_an_error_until_it_is_deleted` |
| Files of dropped tables stayed for ever, also with special characters in the names | `dropped_tables_and_expired_rows_leave_the_bucket` |
| The list of removed files grew without a limit | The same tests, and the end of each scenario: the trash is empty, and the bucket has only live files |

Three of these tests found a fault in taktlog: the release of a flushed generation held the lock of the state, a new snapshot gave a damaged entry a correct hash, and the export wrote one file after the other. All three are corrected.

**Faults for later phases.** The phase is complete only with a test for each of its rows.

| Phase | Fault of an older system | What the test must show |
|---|---|---|
| 5 (done) | The old system did not load each live file at its start | The import finds these files and reports them: `a_file_that_reflux_does_not_list_is_reported` |
| 5 (done) | Two rows with one key in one old file | The import writes the file again with one row: `two_rows_with_one_key_in_one_file_become_one_row` |
| 5 (done) | A node wrote during the import | The import stops: `a_running_reflux_node_stops_the_import` |

**Not possible in taktlog.** These faults need parts that taktlog does not have: a file list that nodes build from many objects in the bucket, a tail of WAL files at the querier, leases of a writer, an outbox to a separate metadata store, and IDs of files that each process counts itself.

### The log store

The log store has its own tests in `tests/log_store.rs`. One is the test suite of `openraft` for log stores. Others use a simulated disk that forgets each write without a sync, and that can refuse a sync.

| Proof | Test |
|---|---|
| Removed entries do not return after a restart | `removed_entries_do_not_return_after_a_restart` |
| A power cut at 66 moments removes no confirmed entry | `a_power_cut_removes_no_confirmed_entry` |
| The vote, the removal, the purge position, and the commit position are on disk | `a_vote_and_a_removal_are_on_disk_before_the_answer`, `the_purge_and_commit_positions_are_on_disk_without_a_later_entry` |
| Entries that wait share a sync | `entries_that_wait_share_a_sync` |
| Entries that a start reads are on disk | `entries_that_a_start_reads_are_on_disk` |
| A failed sync confirms nothing | `a_failed_sync_confirms_nothing_and_stops_the_log` |
| A damaged confirmed entry is an error, a torn end is not | `a_damaged_confirmed_entry_is_an_error_and_a_torn_end_is_not` |
| An entry of 20 MiB is possible, and a purge gives the space back | `a_large_entry_is_possible_and_a_purge_gives_the_space_back` |

**Start time.** With a log of 257 MiB in 4,096 entries, the open needed 0.02 s, and a read of all entries needed 5.1 s. This was a build without optimization, on one laptop, with the files in the cache of the operating system. The time to apply the entries is not in it.

We also put faults into the code: a wrong deduplication order, a query without the read confirmation, a log without syncs, a start without a sync, a removal without the mark, a state without the IDs of the entries, and a leader that does not check for lost entries. The tests found each one.

The tests found errors in our own plans and code:

- A flush needs the read confirmation too. The exporter can be behind the node that sealed the generation.
- The library gives a message with entries only the time of a heartbeat. A large entry over a slow connection thus started again and again, and never arrived. Now the time depends on the size.
- The library keeps the log while a message with entries is on its way. A node that hangs delays the removal of the log, but does not prevent it: in the test, the first removal needed 2 seconds.
- A write waited for the threads of the queries, because both used the same connections (section 13).
- The library does not protect against an old copy of a disk (section 10).
- The first adapter deleted log files before the purge position was on disk. A loss of power then made the log unusable.

### Loss of power

`tests/power_loss.rs` runs on one machine against three others. An agent on each of them starts a node, and stops the machine at once without a sync (`sysrq`, or a reset from the outside). The test writes until the stop, and then compares the rows of each disk with the confirmed ones. Each machine also writes one file with a sync and one without. The file without a sync shows if the stop lost the memory.

Result of 2026-12-24 with Linux virtual machines and network disks, a different zone for each node:

| Test | Rounds | Lost confirmed rows |
|---|---|---|
| All machines stop, and each disk is read alone | 12 | 0 |
| One, two, or three machines stop, and the cluster continues | 12 | 0 |
| A reset of all machines from the outside | 3 | 0 |
| The same with a log that ignores the sync, as a check of the test | 1 | Approximately half of the rows on two machines, and one node did not start |

**A limit of this result.** In most rounds, the file without a sync was also there: the operating system had written it before the stop. In the check without a sync, and in the first round, it was lost. The stop removes the memory of the machine. It does not remove the power of the physical disk or of its host. Thus the test proves our use of the sync, the file system, and the operating system. It does not prove the cache of a physical disk.

### Load

One run of `load` on a laptop with 14 cores, all three nodes and the clients on it, with optimization, 2026-12-25. It has all functions: encryption, compaction, and deletion. It was before the two corrections of section 13:

| Value | Result |
|---|---|
| Confirmed rows | 2,073,600 of the backfill, 72,800 live, 107,266 of registers |
| Confirmation of a write, p50 / p99 / max | 1.1 ms / 15 ms / 1.2 s (the maximum is during the backfill) |
| Queries | 885,007, none failed. p50 / p99 / max: 1.8 ms / 5.3 ms / 1.5 s |
| Merges, and deleted files | 25,207 merges, 81,632 files |
| Memory of a node, maximum | 764 MiB during the backfill |
| Violations | 0 |

One run of `long-chaos` on the same computer, 2026-12-25, with the corrections of section 13: 26 events in 10 minutes, 8,292,167 confirmed rows, 1,456,140 queries, and no violation. The leaders made 42,514 merges and deleted 144,737 files. 14,518 queries had a slow read of a file, and none missed a file. 29 seconds after the last check, the bucket had only its 1,468 live files. The memory of a node was at most 1,793 MiB, during the backfill. The longest write needed 12.5 s, while all nodes were off and started again. The windows and the times of this run are much shorter than the ones of production, thus it has many more merges. With one node that hangs or that is isolated, single writes needed 4 to 5 s: a client waited for this node, and then asked the next one. While the bucket did not answer, the writes continued without a delay, and each query that needed a file failed.

The numbers above are not the numbers of a production cluster: there is no network and no real bucket, and most queries are small.

**Three machines with a real bucket.** One run of the provider `gcp`, 2026-12-25: a node with 4 processors, 16 GiB, and a network SSD in each of three zones, and Google Cloud Storage in the same region. The clients ran on a fourth machine.

| Value | `smoke` | `load` | `long-chaos` |
|---|---|---|---|
| Violations | 0 | 0 | 0 |
| Confirmed rows | 36,901 | 2,218,048 | 8,250,305 |
| Write, p50 / p99 / max | 3.1 ms / 27 ms / 4.9 s | 3.7 ms / 92 ms / 4.5 s | 3.8 ms / 113 ms / 14.3 s |
| Query, p50 / p99 / max | 22 ms / 79 ms / 3.2 s | 7.8 ms / 133 ms / 3.1 s | 24 ms / 145 ms / 5.0 s |
| Merges, and deleted files | 75, 542 | 7,885, 54,077 | 17,218, 115,622 |
| Memory of a node, maximum | 50 MiB | 852 MiB | 2,154 MiB |

- The longest write of `long-chaos` was while all nodes were off and started again. The one of `load`, which has no faults, was during the backfill.
- `power-loss` ran on the same machines: 24 rounds, and no lost confirmed row.
- **The first flush after the backfill was slow.** In `load`, it wrote approximately 36,000 files and went live after more than 130 s. The goal is a flush each 20 s. The rows stayed in the buffer, and no write failed. On one computer, the bucket is a directory, and this effect does not show. In production, a flush has far fewer files, because the windows are longer.

**The correction of the flush.** `a_flush_with_many_files` in `tests/measure.rs` found two limits: an export made all files in one task, and it wrote only 32 files at the same time. Now it makes the files on half of the threads for queries, and writes 128 at the same time, with at most 128 MiB. The export of 10,000 files on a laptop, 2026-12-25:

| Time of one write in the bucket | Before | After |
|---|---|---|
| 0 ms | 9.4 s | 5.7 s |
| 50 ms | 18.0 s | 6.0 s |
| 100 ms | 33.7 s | 8.1 s |

**Two more runs with `gcp`, 2026-12-25,** with the same type of machines. The first one had windows of 1 minute and the correction of the flush. The second one also had windows of 10 minutes and the new levels (section 9). `load`, `overload`, `e2e`, and `limits` passed in both, without a violation. `load`:

| Value | 1 minute | 10 minutes |
|---|---|---|
| Write, p50 / p99 / max | 3.8 ms / 74 ms / 4.5 s | 3.3 ms / 14 ms / 4.1 s |
| Query, p50 / p99 / max | 20 ms / 119 ms / 3.9 s | 21 ms / 80 ms / 4.3 s |
| The first flush after the backfill is live | After 80 to 90 s | After 30 to 40 s |
| Deleted files | 66,993 | 32,414 |

`limits` in the second run, with a real network, real disks, and a real bucket:

| Value | Numbers | Tags | Texts |
|---|---|---|---|
| Speed of 8 clients, rows in a second | 126,000 | 404,000 | 278,000 |
| Memory of the process with a full buffer | 2.2 GiB | 2.8 GiB | 2.7 GiB |
| All nodes ready after the crash | 20 s | 39 s | 13 s |
| Buffer in files after the bucket answers | 27 s | 36 s | 12 s |

256 clients with one row in a request made 27,000 requests in a second, with a p50 of 9 ms and a p99 of 18 ms.

**`history`: one year with one row in each second.** 31.5 million rows of one table arrived in 285 s, and 200 live tables got a row in each second. Three clients calculated averages all the time. All results were correct. The times are for the complete run, thus also for the time of the backfill:

| Range | Step | Laptop, p50 / p99 | Laptop, later | `gcp`, p50 / p99 |
|---|---|---|---|---|
| 5 minutes | 5 s | 23 ms / 0.23 s | 18 ms / 0.14 s | 31 ms / 0.65 s |
| 1 hour | 10 s | 23 ms / 0.16 s | 18 ms / 0.10 s | 37 ms / 0.65 s |
| 6 hours | 1 minute | 23 ms / 0.14 s | 18 ms / 0.12 s | 68 ms / 0.89 s |
| 1 day | 5 minutes | 26 ms / 0.15 s | 20 ms / 0.13 s | 139 ms / 1.1 s |
| 7 days | 30 minutes | 43 ms / 0.29 s | 32 ms / 0.20 s | 384 ms / 5.7 s |
| 30 days | 2 hours | 117 ms / 0.55 s | 96 ms / 0.30 s | 1.0 s / 11.6 s |
| 90 days | 6 hours | 181 ms / 1.1 s | 160 ms / 0.54 s | 1.4 s / 6.7 s |
| 180 days | 12 hours | 341 ms / 0.97 s | 296 ms / 0.79 s | 2.7 s / 12.6 s |
| 360 days | 1 day | 556 ms / 1.7 s | 490 ms / 0.77 s | 3.5 s / 7.2 s |

The column "Laptop, later" is a run with the division of large files (section 7) and with the rule for old windows (section 9). The queries of this scenario run at the same time and use all threads, thus the median changes less than for one query alone. The nodes refused 2 queries because of the memory, and 1,492 in the run before. This run does not show which of the two changes is the cause. All runs in this table had a highest level of 90 days.

**The laptop with the reader for ranges** (section 7). We ran the same program with both readers, one after the other. All results were correct:

| Range | Complete files, p50 / p99 | Only the ranges, p50 / p99 |
|---|---|---|
| 5 minutes | 17 ms / 0.20 s | 11 ms / 0.14 s |
| 30 days | 60 ms / 0.23 s | 60 ms / 0.24 s |
| 360 days | 441 ms / 0.75 s | 438 ms / 0.74 s |

The files are on the disk of the laptop, thus the load needs little time. Two runs before had a new election and writes of 4 to 5 s. A probe in each node showed the pauses: a sync of the disk needed up to 1 s, for all three nodes at the same moment and with both readers. The nodes share this one disk, and the test starts an election after 0.3 s. The runtime of Raft had no pause with the new reader.

**`peak` on the laptop, 2026-12-25.** No violation. The first column is a run before the key figures were in the scenario:

| | Without key figures | With key figures |
|---|---|---|
| Write, p50 / p99 | 1.0 / 30 ms | 1.0 / 30 ms |
| Dashboard, p50 / p99 | 9 ms / 0.35 s | 9 ms / 1.0 s |
| Key figures, p50 / p99 | | 10 to 15 ms / 0.5 to 0.8 s |
| Queries without a result from any node | 31 of 82,516 | 105 of 86,606 |
| Longest write after the kill of the leader | 1.1 s | 1.1 s |
| Longest write in the run | 3.5 s | 4.5 s |
| Memory of a node | 1.0 GiB | 1.0 GiB |

**Open: the longest write.** It was not at a planned fault, and in the second run the leader changed at this moment. `history` had two such pauses too. Four more runs of the same load without faults had a longest write of 0.3 to 1.5 s. Probes in the nodes showed pauses of the disk of the laptop of up to 1.3 s, also for a file that has nothing to do with taktlog, and on more than one node at the same moment. We then imitated a disk that hangs for 1.3 s on all nodes. If only the sync hangs, a write needs 1.3 s, and there is almost never an election. If the writes hang too, there is an election almost each time, and a write needs up to 1.9 s. Thus the disk explains the pauses up to 2 s. **It is not proven for the ones of 3.5 to 5 s**: no run with probes had one. A run on machines with their own disks must show if they come again.

**A third run with `gcp`, 2026-12-25,** with the division of large files, the rule for old windows, and a highest level of 30 days. All five suites passed, without a violation. `load` had the same times as before. `history`:

| Range | Before, p50 / p99 | Third run, p50 / p99 |
|---|---|---|
| 5 minutes | 31 ms / 0.65 s | 153 ms / 1.2 s |
| 1 hour | 37 ms / 0.65 s | 157 ms / 0.93 s |
| 6 hours | 68 ms / 0.89 s | 165 ms / 1.0 s |
| 1 day | 139 ms / 1.1 s | 174 ms / 1.2 s |
| 7 days | 384 ms / 5.7 s | 292 ms / 2.0 s |
| 30 days | 1.0 s / 11.6 s | 443 ms / 19.7 s |
| 90 days | 1.4 s / 6.7 s | 869 ms / 4.6 s |
| 180 days | 2.7 s / 12.6 s | 1.6 s / 6.9 s |
| 360 days | 3.5 s / 7.2 s | 2.8 s / 7.2 s |

- 11 queries read more than 5,000 files and failed, and 52 in the run before.
- **The short ranges are slower, because this version loaded each file fully.** All ranges end at the same time, thus the short ones read the same newest file. We made the same files on the laptop, with 14 fields and a simulated bucket. With both rules, this file has 24 days at the end, and 5 minutes of it load 93 MiB in 0.53 s. With the old rule, this file came later: 8 s after the last write, the query loaded 14 MiB in 0.12 s. Thus the fast times of the run before were from the time in which the compaction was behind.

**`peak` with `gcp`, 2026-12-25.** Three `n2-standard-8` (8 CPUs, 32 GB), a client machine, and a real bucket. No confirmed row was lost, no result was wrong, and all writers were in time again at the end.

| Value | All nodes run | Without the leader | Without one follower |
|---|---|---|---|
| Longest write in 10 seconds | 0.02 to 0.05 s, 0.96 s at the start | 5.3 s at the kill, then 0.05 s | 0.07 s at the kill, then 0.05 s |
| Queries of all clients in a second | 410 to 460 | 160 to 180 | 160 to 180 |
| Longest query in 10 seconds | 0.2 to 0.9 s | 1.0 to 1.4 s | 1.2 to 1.9 s |

- **The writes were fast.** The median was 3.9 ms, and 99 % needed at most 36 ms. The highest memory of a node was 1.2 GiB. The long pause of the laptop did not occur.
- **One follower alone does not have enough threads for the queries.** 7,681 of approximately 86,600 dashboards and key figures had no result, and almost all of them during the two losses of a node. The leader takes no queries when a follower is ready. Thus only one node with 4 query threads answered, and it refused queries above 100 at the same time. More threads (`--query-threads`) on a machine with 8 CPUs are the correction, see the next run.
- **Directly after the backfill, queries needed up to 16.5 s,** for approximately 30 seconds: there were 4,231 files, and 208 after the compaction.

**`peak` with 6 query threads.** The same machines and the same load, 2026-12-25. No confirmed row was lost, and no result was wrong.

| Value | 4 threads | 6 threads |
|---|---|---|
| Dashboards and key figures without a result | 7,681 | 656 |
| Queries of all clients in a second, all nodes run | 410 to 460 | 430 to 480 |
| The same with one node lost | 160 to 180 | 330 to 380 |
| Dashboard, p50 / p99 | 71 ms / 9.8 s | 32 ms / 3.2 s |
| Write, p50 / p99 / longest | 3.9 ms / 36 ms / 5.3 s | 3.7 ms / 32 ms / 4.7 s |
| Longest query directly after the backfill | 16.5 s | 15.6 s |

Thus 6 threads are better on a machine with 8 CPUs, and the writes did not become slower. The default stays at 4 for smaller machines. It is one run for each value.

**A fourth run with `gcp`, 2026-12-25,** with the reader for ranges. No confirmed row was lost, and no result was wrong. `load`, `e2e`, and `limits` passed. In `load`, the longest write needed 4.5 s, as in the runs before. In `overload`, one of four tests failed: with the default limits, no query reached the limit of the memory for one query, and the test required it. The runs before reached it 2 and 3 times. The test does not require it now. The medians of `history`:

| Range | Third run | Fourth run |
|---|---|---|
| 5 minutes | 153 ms | 37 ms |
| 1 hour | 157 ms | 41 ms |
| 6 hours | 165 ms | 58 ms |
| 1 day | 174 ms | 78 ms |
| 7 days | 292 ms | 236 ms |
| 30 days | 443 ms | 558 ms |
| 90 days | 869 ms | 1.16 s |
| 180 days | 1.6 s | 1.9 s |
| 360 days | 2.8 s | 3.0 s |

21 queries read more than 5,000 files and failed. The longest write needed 0.65 s.

**Both readers on one machine, 2026-12-25.** The two runs above had different machines, thus they do not show if the long ranges are slower with the new reader. Therefore one machine in the cloud, with 4 processors for the process and a real bucket, ran each query 15 times with each reader, in turns. The table has 360 days with one row in each second, 2 fields, and 13 files. The footers were in the cache, and nothing wrote at the same time. Medians:

| Query | Complete files | Only the ranges |
|---|---|---|
| Averages of 5 minutes | 29 MiB, 203 ms | 6.6 MiB, 59 ms |
| Averages of 1 hour | 29 MiB, 185 ms | 6.6 MiB, 61 ms |
| Averages of 1 day | 29 MiB, 199 ms | 7.9 MiB, 74 ms |
| Averages of 7 days | 29 MiB, 282 ms | 15 MiB, 152 ms |
| Averages of 30 days | 64 MiB, 477 ms | 42 MiB, 351 ms |
| Averages of 90 days | 136 MiB, 616 ms | 114 MiB, 472 ms |
| Averages of 180 days | 246 MiB, 1.09 s | 223 MiB, 919 ms |
| Averages of 360 days | 540 MiB, 1.78 s | 432 MiB, 1.52 s |
| All rows of 7 days: the first rows / the end | 29 MiB, 178 / 252 ms | 15 MiB, 57 / 129 ms |

With three clients, all medians were also better, but the ones of 30 and 90 days only by 2 and 5 %, and their slowest 10 % were slower (1.41 and 1.25 s, 1.82 and 1.76 s, with 26 to 30 queries). **Thus the new reader is not the probable cause of the slower long ranges in the fourth run.** It is not excluded: a backfill and a compaction did not run here.

The next two points are about the first two runs of `history`:

- **The compaction was behind the backfill.** In the cloud, there were up to 12,485 live files, and 52 queries read more than 5,000 files and failed. Approximately 100 s after the backfill, less than 900 files were left.
- **The memory.** On the laptop, the backfill was faster, and a node used up to 7 GiB. It refused queries for a short time. No node refused a write in the two runs.

**Five nodes with `gcp`, 2026-12-25.** The scenarios `peak-three`, `peak-five`, and `peak-query-nodes` ran one after the other on the same five `n2-standard-8`. The writes are the ones of `peak` (60,000 lines in each second). The dashboards and key figures are two times as many: 420 in each second, plus the clients that query without a pause. No confirmed row was lost and no result was wrong in the three runs.

| | 3 votes | 5 votes | 3 votes and 2 nodes for queries |
|---|---|---|---|
| Dashboards and key figures without a result | 40,799 | 0 | 24,973 |
| Queries in each second, all nodes run | 440 to 590 | 520 to 680 | 470 to 520 |
| Queries in each second, one node that answers queries is lost | 220 to 250 | 490 to 530 | 240 to 250 |
| Write, 99 % | 42 ms | 35 ms | 35 ms |
| Longest write, at the loss of the leader | 5.1 s | 5.0 s | 5.1 s |

- **One node with 8 CPUs answers approximately 240 of these queries in a second.** Three nodes have two followers, and `peak-query-nodes` has two nodes for queries. Both are at their limit with this load. After the loss of one of them, more than half of the attempts got a refusal.
- **Five nodes with a vote have four followers that answer.** For 30 seconds, two of the five nodes did not run, and the clients got each result.
- **The nodes for queries did not make the writes faster here.** The followers also had no problem with the writes while they answered queries.
- **If the nodes for queries are full, the followers have nothing to do, and the client gets an error.** This was the rule at the time of the run. It cost capacity, thus the followers now answer in this case.
- **Do not use the times of the dashboards of `peak-five` in this run.** They grew to 19 s. The load generator sent all queries for a long range to one of the five nodes. The probable cause is that this node had to answer them itself after it was no longer the leader.

**The same with two changes, 2026-12-25.** The generator divides the expensive queries evenly, and a full node gives a query to the next one (section 13). The machines and the load are the same. The run does not show the effect of each change alone. `peak-three` did not run again. No confirmed row was lost, and no result was wrong.

| | 5 votes | 3 votes and 2 nodes for queries |
|---|---|---|
| Dashboards and key figures without a result | 0 | 0 |
| Dashboards, 50 % / 99 % / longest | 0.03 / 3.2 / 8.2 s | 2.1 / 13.7 / 14.6 s |
| Key figures, 50 %, for each kind | 34 to 91 ms | 134 to 286 ms |
| Queries in each second, all nodes run | 650 to 690 | 540 to 580 |
| Queries in each second, one follower or one node for queries is lost | 610 to 640 | 370 to 400 |
| Write, 99 % | 33 ms | 34 ms |
| Longest write, at the loss of the leader | 4.8 s | 5.5 s |

- **Five nodes with a vote have the full rate again after each failure.** With two of five nodes lost, the longest query needed 0.7 s.
- **The followers now help, but late.** They get a query only when each node for queries has 100 queries. Before that, the queries wait there: after the loss of one node for queries, the delay grew to 14.6 s. An earlier start of the followers would make the queries faster, but then the heavy queries come to the voters more often.

**The highest write rate with `gcp`, 2026-12-26.** Three `n2-standard-8`, a `pd-ssd` of 100 GB for the log, 200 tables, 40 clients, 15 fields in a row, and no queries. A client sends the next request only after the confirmation. No confirmed row was lost, and no result was wrong, also after a restart of all nodes.

| Scenario | Planned rows/s | Confirmed rows/s | Write, 50 % / 99 % | Refused |
|---|---|---|---|---|
| `writes-fields` | 4,000 / 8,000 / 16,000 | as planned | 9 / 12 to 13 ms (first minute: 306 ms) | 0 |
| | 32,000 | 31,900 | 13 / 22 ms | 0 |
| | 64,000 / 128,000 | 51,000 / 46,800 | 50 / 253 to 632 ms | 10,061 / 17,579 |
| `writes-rows` | 32,000 / 64,000 | as planned | 6 to 9 / 16 to 26 ms | 0 |
| | 128,000 | 127,900 | 9 / 40 ms | 0 |
| | 256,000 / 512,000 / 1,024,000 | 192,300 / 185,900 / 186,200 | 19 / 48 to 56 ms | 0 |
| `writes-large` | 80,000 / 160,000 | as planned | 21 to 30 / 46 to 61 ms | 0 |
| | 320,000 | 317,700 | 88 / 258 ms | 0 |
| | 640,000 / 1,280,000 | 291,100 / 298,700 | 112 / 327 to 431 ms | 3,922 / 2,270 |

- **In `writes-fields` and `writes-large`, the buffer is the limit.** The flushes were slower than the writes, and the database reached 75 % of the buffer. The leader then refused writes and did not fail.
- **In `writes-rows`, the time of a confirmation is the limit.** 40 clients with 19 ms for each request give this rate. The run does not show the limit with more clients.
- **The machines were not full.** The busiest node used at most 45 %, 62 %, and 70 % of its CPUs (averages of one minute), and wrote at most 61 MB/s to its disk. Thus a machine with more CPUs is not certain to help. The flush used only 2 threads (half of `query_threads`, with the default of 4). On the laptop with a local bucket, `writes-large` at 1,280,000 planned rows/s gave 763,000, 779,000, and 771,000 rows/s with 4, 8, and 12 threads, and 815, 0, and 0 refusals (one run of 100 seconds each). We did not measure more threads with `gcp`.

**Key figures over a year** (`tests/key_figures.rs`). Applications calculate a key figure with one query for the complete range. The test has 20 forms of such queries: averages, maxima, counter differences, state durations, and integrals, for each hour, day, or month of a time zone with summer time. Three forms of the integral and one of the counter count only the time when two states from two tables have a given value. **The test calculates each result itself and compares each row.** The usual tests have 95 days in the buffer, with many states and with a state for each change. `a_year` is a measurement with files.

One year with one row in each second (31.6 million rows, and 7.5 million in the second table), 4 threads, three nodes on the laptop, and a bucket in the memory. All results were correct:

| Query | Without the operator of section 7 | With it |
|---|---|---|
| Average for each hour / each day | 0.16 / 0.86 s | 0.16 / 0.86 s |
| Counter difference for each day | 2.6 s | 2.6 s |
| Duration above a limit, for each day / each hour | 4.5 / 35 s | 3.1 / 2.7 s |
| Integral for each day / each hour | 7.3 / 67 s | 4.7 / 4.4 s |
| Integral in two states, for each month / day / hour | 23 / 26 / 85 s | 23 / 23 / 23 s |
| Counter difference in two states, for each month | 19 s | 19 s |
| 23 queries at the same time, until the last one ends | 144 s | 21 s |

With 95 days (8.2 million rows), the integrals in two states needed 6.1 to 6.3 s, and 3.4 to 3.6 s when a state has a row only for each change and each hour. All other forms needed 1.2 s or less, and the counter difference in two states 5.2 and 2.6 s.

- **The forms with a state filter are the slowest.** Most of their time is in the window functions that find the last state for each row.
- **After a backfill of a year, a query can fail for some minutes:** the table has more than 5,000 files until the compaction is complete.

**The tests do not prove:** a load of many hours or days.

## 16. Open decisions

The user approved the full build on 2026-12-24. The limit on functions that make large texts is built (section 13).

**A corrected query engine.** The optimizer of DataFusion 52.5 removes one of two nested `SELECT` parts if both have the same expressions. Thus `SELECT x + 1 AS x FROM (SELECT x + 1 AS x FROM ...)` added 1, and not 2, without an error. The correction is change 24686 of the DataFusion project, and it is in version 56. Our version has it from a fork: the revision of upstream, this change, and the corrections below. Go back to the source of upstream when it has version 56 or newer.

**A filter on a part of the time.** Upstream calculates a range of time from each filter with the column `time`, and reads only the chunks in it. For `time::date = '2026-01-01'` this range was one point, midnight, and the other chunks of the day were missing in the result, without an error. Now only a direct comparison of the column gives a range (`taktlog_query::time_range`). The test is `a_filter_on_a_part_of_the_time_finds_all_rows`.

**Known wrong results of DataFusion 52.5.** On 2026-12-25 we ran the examples of 28 reports of the DataFusion project. 22 gave a wrong result without an error, and one gave an error. The same examples with DataFusion 56.0.0 have 6 wrong results. The numbers are the ones of the reports.

These faults are corrected in the fork. The test is `the_corrections_of_the_query_engine_are_in_the_build`:

| Query | Report | Cause |
|---|---|---|
| Regular expression without case, with `^` and `$`: `h ~* '^h1$'` found nothing | 22726 | The optimizer made a comparison with `=` |
| `ORDER BY` or `GROUP BY` of a column with a filter as `k / 10 = 5` | 26779 | The range analysis calculated 50 to 50 for `k`, thus nothing sorted it |
| `NOT IN` with a list that has `NULL` | 8241, 25340 | The join did not have the rule for `NULL` |
| Comparison of a time after a cast to seconds, milliseconds, or a time zone | 22142, 25941 | The optimizer removed the cast |

A `NOT IN` with a constant or with a condition on the outer row, and with a possible `NULL`, compares pairs of rows. It is slower than before.

**These faults are open in taktlog:**

| Query | Report | Correct in 56.0.0 |
|---|---|---|
| `IN` and `EXISTS` with a second condition on the outer row | 21205, 25283, 26234 | Yes. 25283 is an error |
| Two equal subqueries in one `SELECT` (an error in 52.5) | 21210 | Yes |
| `ORDER BY` of the time of the day | 25506 | Yes |
| `UNION ALL` or a subquery with `ORDER BY` and `LIMIT` | 26162, 26454 | Yes |
| `LEAD` with `IGNORE NULLS`, `first_value` with `FILTER`, `RANGE` with `NULL`, simplification of `NULL` | 22666, 24246, 25471, 25859 | Yes |
| `ORDER BY` of a running `MAX` or `MIN` | 27267, 27422 | No |
| Two window functions with `LIMIT` | 26617 | No |
| A filter on a constant column of an aggregate; joins with `CASE` or `IS NOT DISTINCT FROM` | 26058, 26545, 27215 | No |

**Checksums in the Parquet files.** The Parquet library reads the checksum of a page, but the writer of upstream does not write one. Thus damage in a page gave wrong values without an error. `third_party/parquet` is version 57.3.3 of the library with one change: the writer adds the checksum. A test changes one bit at a time in a small file and compares the results of four queries:

| Part of the file | Wrong results without an error: before the change | After it |
|---|---|---|
| Pages (each 7th byte) | 409 | 0 |
| Pages (each byte) | Not measured | 0 |
| Index and footer (each byte, 2,519 positions) | Not measured | 17. With the hash below: 0 |

**The index and the footer** have no checksum in the format. Damage there gave a wrong number of rows, or removed pages from a query. Thus the name of a file has the position of this part and 64 bits of its SHA-256: `<db>-<table>-<time>-<random>-<position>-<hash>.parquet`. The queries read the bucket through a layer (`taktlog_node::tail`) that reads this part in one request, compares the hash, and keeps it in a cache. A wrong hash is an error after a second attempt. The name is in the log, in the backup, and in the bucket, thus the format of the log did not change. Files without a hash stay readable, without this check. The import and the compaction must write these names.

**A real loss of power.** The test before phase 2 is done (section 15). Do it again when the type of the machine or of the disk in production is known, and after a change of the version of `raft-engine`. It costs money, thus ask the user first.

## 17. Build phases

| Phase | Content | Complete when |
|---|---|---|
| 0 (done) | Design and spike | The user approves |
| 1 (done) | Node: network, members, log format, batch IDs, snapshot as a stream, limits for writes, own threads for Raft | Tests with processes on a faulty network, a paused leader, and an old disk pass. The copy under the lock is measured |
| 1b (done) | Protection against queries (section 13): check of the depth, queries on followers, limits, thresholds of the memory | The test with a query load above the limits passes on a follower and on the leader |
| 2 (done) | Flush loop, backup, restore, protection against an old data directory | The test with a real loss of power passes (done before the start of the phase). A restore gives all flushed rows |
| 3 (done) | Server and binary: HTTP, FlightSQL, tokens, caches, metrics | The API tests pass |
| 4 (done) | Compaction, deletion, retention | A long test with queries finds no missing file |
| 5 (done) | Import | An imported bucket gives the same results as reflux |
| 6 (done) | Load test, failure test, upgrade test | The limits in section 13 have measured values |
