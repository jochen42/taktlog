# Operation of taktlog

This document is for the person who operates a cluster. `docs/design.md` has the reasons. `taktlog serve --help` has all options. Each option also has an environment variable, for example `TAKTLOG_NODE_ID` for `--node-id`.

## Five rules

1. **Never start a node with a copy of a disk**, for example from a snapshot of a virtual machine. The node forgot votes and confirmed rows. Replace the node.
2. **An ID of a node never comes back.** A node with a new disk gets a new ID.
3. **One bucket or prefix belongs to one cluster.** Do not add, change, or delete objects in it, and set no rule that deletes objects by their age.
4. **A majority of the nodes with a vote must run:** two of three, or three of five. Stop only one node at a time, and wait until it is ready again.
5. **Keep the log directory on a disk that stays after a restart.** The newest rows are only there.

## What you need

| Item | Value |
|---|---|
| Nodes | Three, in different zones. More are possible (see "More than three nodes") |
| Memory | 10 GiB or more for each node with the default limits |
| Log directory | 10 GiB or more on an SSD. Each write waits for a sync of this disk |
| Object store | Google Cloud Storage (`google`) or S3 (`s3`). The node must list, read, create, replace, and delete objects |
| Clock | Synchronized. taktlog deletes no expired file if the clock differs from the bucket by more than 10 minutes |

The tests use Google Cloud Storage and local directories. **No test uses S3.** Test it before you use it in production.

**Size of the machines.** We measured three machines with 8 CPUs and 32 GB, with 60,000 lines (one field each) in a second and approximately 450 queries in a second. 99 % of the writes needed at most 32 ms. The highest memory of a node was below 1 GiB. Use `--query-threads 6` on such a machine: with the default of 4, one follower alone refused many queries.

**Ports.** Both listen only on `127.0.0.1` by default.

| Option | Default port | Who needs it |
|---|---|---|
| `--http-listen` | 8181 | Clients, the load balancer, and the monitoring. HTTP and FlightSQL use the same port |
| `--node-listen` | 8182 | Only the other nodes. Block it for all others |

**Credentials of the bucket.** `google` uses the default credentials of the machine, or `--google-service-account <file>`. `s3` uses the environment variables `AWS_*`.

## Start a cluster of three nodes

1. Make the secret of the cluster and the first admin token one time. Copy both files to all nodes, and let only the user of taktlog read them:

   ```sh
   openssl rand -hex 32 > node.secret
   taktlog create token --admin --offline --name ops --output-file admin.token
   chmod 600 node.secret admin.token
   ```

2. Start all three nodes. The first start waits for all of them. Only `--node-id` is different:

   ```sh
   taktlog serve --node-id 1 --log-dir /var/lib/taktlog \
     --node-listen 0.0.0.0:8182 --http-listen 0.0.0.0:8181 \
     --first-members 1=node-1.example:8182,2=node-2.example:8182,3=node-3.example:8182 \
     --node-secret-file /etc/taktlog/node.secret --admin-token-file /etc/taktlog/admin.token \
     --tls-cert /etc/taktlog/tls.crt --tls-key /etc/taktlog/tls.key \
     --object-store google --bucket <bucket> --bucket-prefix <prefix>
   ```

3. Examine the result. `members` must have three nodes with `"voter":true`, and all errors must be `null`:

   ```sh
   export TAKTLOG_HOST_URL=https://node-1.example:8181 TAKTLOG_AUTH_TOKEN=<admin token>
   taktlog cluster status
   ```

Use host names, not IP addresses, in `--first-members`: the cluster keeps the addresses, and there is no command that changes them. The list has no effect after the first start.

An example for systemd, with the options as variables in `/etc/taktlog/taktlog.env`:

```ini
[Unit]
After=network-online.target
Wants=network-online.target

[Service]
User=taktlog
EnvironmentFile=/etc/taktlog/taktlog.env
ExecStart=/usr/local/bin/taktlog serve
Restart=on-failure
RestartSec=5
TimeoutStopSec=30

[Install]
WantedBy=multi-user.target
```

**In a container.** The image `jochen42/taktlog` has the same binary and takes the same options, also as variables `TAKTLOG_*`. Use a fixed version, not `latest`. These things are different:

- It listens on `0.0.0.0:8181` and `0.0.0.0:8182`. Publish the port 8182 only for the other nodes.
- The log is in `/var/lib/taktlog/log`. **Put a volume on `/var/lib/taktlog` that belongs to one node and stays.** A node that lost its volume needs a new ID, see "Replace a node".
- The process has the user 65532. It must be able to write into the volume, and to read the files with the secrets.
- The container needs at least 30 seconds to stop: `docker stop -t 30`.
- There is no shell in the image. The command line is there: `docker exec <container> taktlog cluster status`.

## One node alone

A cluster can have one member. There is no special mode: use a list with one node, for example `--first-members 1=node-1.example:8182`.

- **There is no protection against a failure.** If the node stops, there is no service.
- **If its disk is lost, the rows that are not in files yet are lost.** With the default values, these are the rows of approximately the last 10 minutes. A smaller `--flush-age` decreases this time and makes more files. See "The time until rows go to the bucket".
- **It is always the leader, and a leader has a quarter of the query limits:** 25 queries at the same time, and 256 MiB for one query. This is on purpose: if queries use too much memory and the process ends, no other node continues. If you accept this risk, use `--max-concurrent-queries 400 --query-memory-mb 4096`. Remove these values before you add nodes: a follower uses them fully.

**From one node to three:** start each new node without `--first-members`, and then add it. The first node needs an address that the new ones can reach, not `127.0.0.1`. Add both nodes directly one after the other: **a cluster of two nodes stops when one of them fails.**

```sh
taktlog cluster add-node 2 node-2.example:8182
taktlog cluster add-node 3 node-3.example:8182
```

## More than three nodes

There are two types of nodes. Both have the full data of the log and the same API, and both need the full memory and disk.

| | Node with a vote | Node for queries only |
|---|---|---|
| Command | `taktlog cluster add-node <id> <address>` | `taktlog cluster add-node --query-only <id> <address>` |
| `taktlog cluster status` | `"voter":true` | `"voter":false` |
| Counts for the majority | Yes | No. Its failure never stops a write |
| Can become the leader | Yes | No |
| Writes and merges the Parquet files | Yes, as a follower | No |
| Gets queries | If the nodes for queries are full or not ready. The leader only if no other node is ready | First |

**What more nodes give you:**

- **More queries at the same time.** Each node has its own limits. One query does not become faster: it runs on one node.
- **More failures without a stop, with an odd number of votes.** Three nodes continue without one, and five without two. Four nodes also continue only without one, thus they give nothing. More than five have no advantage: the leader sends each write to each node.
- **Not more writes.** Each node processes each write. See "Scale the writes".

**Nodes for queries only protect the writes from heavy queries.** When one of them is ready, the nodes with a vote send it all their queries. If there is more than one, the node with the fewest queries gets the next one. If all of them are full or not ready, the followers answer. If these are full too, the client gets the status 503. The leader does not get this load.

To add a node, start it with a **new ID**, an **empty** log directory, and **without** `--first-members`. Then run the command from the table. To remove it, use `taktlog cluster remove-node <id>`. A node for queries gets a vote with the same command without `--query-only`. The other direction needs a removal and a new ID.

A change from three nodes to five needs two commands, directly one after the other. Put the nodes into three zones, and never three of five into one zone.

**Which one is better?** We measured both on machines with 8 CPUs. One node answers approximately 240 dashboard queries in a second, and only the followers or the nodes for queries count:

| Machines | Nodes that answer | After the loss of one of them |
|---|---|---|
| 3 with a vote | 2 | 1 |
| 5 with a vote | 4 | 3 |
| 3 with a vote and 2 for queries only | 2, and at a peak also the 2 followers | 1, and at a peak also the 2 followers |

**Use five nodes with a vote, if you have no special reason.** With 60,000 lines and 420 dashboards and key figures in each second, five machines gave these results:

| | 5 with a vote | 3 with a vote and 2 for queries only |
|---|---|---|
| Dashboards, 50 % / 99 % | 0.03 / 3.2 s | 2.1 / 13.7 s |
| Queries in each second, all nodes run | 650 to 690 | 540 to 580 |
| Write, 99 % | 33 ms | 34 ms |

Five nodes with a vote also continue without two of them. Nodes for queries only keep the normal load away from the nodes that confirm the writes. Use them if heavy queries must not disturb these nodes. The followers help only when the nodes for queries are full, thus plan sufficient nodes for queries for the time of a failure.

A follower gives a query to a different one only when it is full. Thus divide the queries evenly between the nodes, for example with a load balancer that selects the node with the fewest open requests.

## Scale the writes

**More nodes do not increase the write rate.** One leader puts all writes into one log, and each node stores and applies all of them. These steps help, the cheapest first:

1. **Send more rows in one request.** This has the largest effect. Collect the rows for one second, or up to some thousand rows. A request can have 10 MiB (`--max-http-request-size`), and one entry of the log at most 16 MiB.
2. **Put all fields of a row into one line.** `m,machine=1 a=1,b=2,c=3 <time>` is better than three lines with one field each.
3. **Send requests at the same time.** The writes that arrive during a sync of the disk share the next one. One client that waits for each confirmation cannot use this.
4. **Put a load balancer in front of all nodes with a vote, also for the writes.** Each node accepts writes, and a client does not need to know the leader. The node that gets a request reads and checks its text, and sends the result to the leader. If all requests go to one node, this node does that work alone. This divides only the work with the text: each node still stores all data, and each write still goes through the one leader. Our measurements below use all nodes in this way.
5. **Use larger machines, for all nodes.** Each of them can become the leader. More CPUs, a disk with a shorter sync time, or more network can help. Examine first which of them is busy: in our measurement with 8 CPUs, none was at its limit. In a cloud, the rate of a disk often depends on its size.
6. **Increase the buffer** if writes get the status 503 with "the buffer is full" or "the database uses its part of the buffer". One database can use 75 % of the buffer. Use `--buffer-mb` and `--flush-mb`, and increase `--memory-mb` and the memory of the machines too. A larger buffer helps only for a peak: if the flushes are always slower than the writes, it also becomes full.
7. **Use more `--query-threads`** if the buffer becomes full and the CPUs are free. A flush runs on a follower and uses half of these threads: with the default of 4, only 2. Use 6 to 8 on a machine with 8 CPUs. On one laptop with three nodes, 8 threads in place of 4 stopped the refusals at the highest rate, but the rate itself did not increase. We did not measure this on separate machines.
8. **Use more than one cluster.** This is the only way above the limit of one leader. See "When all other steps are done".

**How much three nodes can do.** Measured on three machines with 8 CPUs, 32 GB, and an SSD disk of 100 GB in Google Cloud. 40 clients sent the requests, each row had 15 fields, and each rate ran for one minute. No queries ran at the same time:

| Form of a request | Good rate (99 % of the writes) | Highest rate | What happened at the highest rate |
|---|---|---|---|
| 100 rows, one line for each field | 32,000 rows/s = 480,000 field values/s (22 ms) | 51,000 rows/s | Status 503: the buffer of the database was full |
| 100 rows, one line for each row | 128,000 rows/s = 1,900,000 field values/s (40 ms) | 190,000 rows/s | No refusals. All 40 clients waited for confirmations. More clients can possibly reach more |
| 1,000 rows, one line for each row | 160,000 rows/s = 2,400,000 field values/s (61 ms) | 320,000 rows/s (0.26 s) | Status 503 above this rate: the buffer of the database was full |

- **One line for each row gives four times the good rate** of one line for each field, with the same requests of 100 rows.
- **Requests with one row are the slowest form.** We have a number only from one laptop with three nodes: 10,000 rows in each second, and 440,000 with 100 rows in each request.
- **Plan with half of the good rate.** Queries, a node that is lost, and a backfill need the other half. The clients of the test did not use HTTP, and one minute for each rate does not show the effect of hours.

**Find the limit** with these signs:

| Sign | Cause | Step |
|---|---|---|
| Status 503, "too many writes at the same time" | More than 256 MiB wait for their confirmation, or 192 MiB of one database. The disk, the network, or the leader is too slow | 5, 8 |
| Status 503 about the buffer, and `taktlog_buffer_bytes` stays high | The flushes are slower than the writes, or the bucket has a problem (`taktlog_flush_failed`) | 2, 7, 6, 8 |
| Slow writes, and the CPUs of the leader are busy | One leader is at its limit | 1, 2, 4, then 5, 8 |
| Slow writes, and the CPUs are free | The sync of the disk or the network | 1, 3, 5 |

### When all other steps are done

**Then divide the data between two or more clusters.** Each cluster has its own leader, log, and bucket, thus the write rates add up. taktlog does not divide the data itself: your clients select the cluster. More nodes in the same cluster do not help.

```mermaid
flowchart LR
    W1[Writers of site A] --> A[Cluster A: 3 nodes]
    W2[Writers of site B] --> B[Cluster B: 3 nodes]
    A --> BA[(Bucket A)]
    B --> BB[(Bucket B)]
    Q[Application] -- "site A" --> A
    Q -- "site B" --> B
```

**When to start.** Do not wait for the first status 503. Start when the peak of the writes stays above half of the good rate of your form of requests, and steps 1 to 7 are done. Measure this rate on your machines.

**How many clusters:** the expected peak, divided by half of the good rate, and rounded up. An example with 1,900,000 field values/s as the good rate: one cluster is for 950,000, thus a peak of 2,500,000 needs three clusters. Each one has three machines.

**How to divide.** One query reads only one cluster. Thus select a rule that keeps the data of a query together:

| Rule | Good for | Disadvantage |
|---|---|---|
| By customer, site, or plant | Most applications: a dashboard shows one site | A comparison of all sites needs one query for each cluster, and the application adds the results |
| By database | Different applications with their own databases | Does not help if one database has most of the writes |
| By machine or a hash of a tag | One very large site | Most queries need all clusters |

Keep the rule in one place, for example a table `site -> URL of the cluster` that the writers and the application use. For an average over two clusters, get the sum and the count from each one, not the average.

**The easy way: only new data goes to the new cluster.** Start a second cluster (see "Start a cluster of three nodes") with its own bucket or prefix, secret, and `--cluster` name. Create the databases and tokens in it, and send new sites there. The old sites stay where they are. No data moves. This is sufficient if the growth comes from new sites.

#### Move databases to a second cluster

Use this if the existing data must be divided. The first cluster continues to run. The second one starts as a copy of it, and then each one deletes what it does not need. A database can also be in both clusters, for example to divide its sites: then both keep its old rows until they expire, and each query must go to the correct cluster.

1. **Let the first cluster keep its old files during the copy.** Restart its nodes, one after the other, with a `--delete-grace` that is much longer than the copy, for example `24h`.
2. **Copy the bucket, `backup` and `cluster` first, and `data` after that.** In the other order, the copy can miss files that the backup names. An error about an old backup that is gone is harmless: the cluster keeps only the 10 newest ones. An example for Google Cloud Storage:

   ```sh
   gcloud storage cp -r 'gs://<bucket A>/<prefix>/backup' 'gs://<bucket B>/<prefix>/'
   gcloud storage cp 'gs://<bucket A>/<prefix>/cluster' 'gs://<bucket B>/<prefix>/cluster'
   gcloud storage cp -r 'gs://<bucket A>/<prefix>/data' 'gs://<bucket B>/<prefix>/'
   ```

3. **Start the second cluster with a restore:** new machines, empty log directories, `--bucket <bucket B>`, its own secret and `--cluster` name, and `--restore-cluster <ID>`. The ID is the text in the object `cluster`. **Examine the name of the bucket two times: a restore in bucket A takes it away from the first cluster, which then stops its flushes.** Wait for `/ready`, and remove the option. The databases, tokens, and retention periods are the same as in the first cluster.
4. **Send the writes of the databases that move to both clusters.** Write down the time. The queries continue to use the first cluster, which stays complete. This does not decrease its load yet. If the writers cannot send to two clusters, send only to the second one, and do steps 5 to 7 directly: until step 7, the queries do not have the newest rows, and there is no simple way back.
5. **Copy the rows that are missing.** The second cluster does not have the rows between its backup and step 4. Read them from the first cluster, and write them as line protocol to the second one. Start some hours before the copy: a row with the same table, tags, and time only replaces itself. taktlog has no command for this step. If the writers can keep their rows, there is an easier way: stop the writes of these databases, wait until they are in files (two times `--flush-age`), and only then do steps 2 to 4. Then nothing is missing. Rows that arrive late with an old time need the same care.
6. **Compare both clusters:** for each table that moves, the number of rows and the sum of one field for each day up to step 4.
7. **Send the queries to the second cluster, and then stop the writes of these databases to the first one.** Until you stop these writes, you can go back without a loss.
8. **After some days, delete what is not necessary:** the moved databases in the first cluster, and all others in the second one. **Examine the URL before each command:**

   ```sh
   taktlog delete database --host <URL of cluster A> <database that moved>
   taktlog delete database --host <URL of cluster B> <database that stayed>
   ```

9. Set `--delete-grace` back. Delete tokens that a cluster does not need, and add the second cluster to the monitoring.

Steps 2, 3, and 8 have a test with a small bucket (`a_copy_of_the_bucket_gives_a_second_cluster`). **We did not do the complete procedure with a large bucket.** Try it first with a copy that no client uses: steps 1 to 3 and 6 change nothing for the clients.

## Clients and the load balancer

| Path | Answer | Use |
|---|---|---|
| `/health` | 200 while the process works | Restart of the process |
| `/ready` | 200 when the node has contact with a majority and all data | Traffic of the load balancer |
| `/ready/queries` | 200 on the ready nodes for queries only. If there is none: 200 on a ready follower. 503 on all others | Optional, for a separate target for queries. One node alone always gives 503 |

These paths and `/metrics` need no token. Do not use `/ready` for a restart: without a majority, a restart of all nodes does not help.

**A client must send a request again after a lost connection or the status 503,** with a pause that increases. This is safe for writes with timestamps: a row with the same table, tags, and time replaces the older one. A row without a timestamp gets a new time and is then there two times.

| Status | Meaning |
|---|---|
| 400 | The line protocol or the query has an error |
| 401, 403 | The token is missing, wrong, or has no permission |
| 413 | The request is too large. The default is 10 MiB |
| 422 | The table would have more than 200 columns |
| 503 | The node has too much work, or no majority or no correct bucket. The text has the reason |

**Tables.** Put fields that a query needs together into one table. Put the other ones into a different table. A table with few columns needs less memory.

## Databases and tokens

```sh
taktlog create database plant --retention-period 1y
taktlog update database -d plant --retention-period 2y
taktlog create token --name writer --permissions 'db:plant:write'
taktlog create token --name reader --permissions 'db:plant:read' --expiry 1y
taktlog show tokens
taktlog delete token --token-name reader
```

The node shows the text of a token only one time. Queries hide a row as soon as it expires. Its file goes away later.

## The time until rows go to the bucket

The leader starts a flush, which moves the rows from the buffer into Parquet files, when the oldest row in the buffer is 10 minutes old (`--flush-age`), or when 512 MiB are in it (`--flush-mb`). **This time does not change the protection of confirmed rows in normal operation:** before the confirmation, a majority of the nodes has each row on disk. Queries find a row at once, also before the flush.

| | Shorter, for example `1m` | Longer, for example `1h` |
|---|---|---|
| Rows that are lost with all disks | Approximately the last minute | Approximately the last hour |
| Files | Up to ten times as many small files | Fewer flushes, but not larger files |
| Load and cost | More requests to the bucket, and more merges | Fewer requests |
| Memory and disk | Smaller buffer and log | Larger buffer and log |
| Restart of a node | Usually faster | Usually slower: it reads more rows again |
| Queries | More files until the merges are complete | The newest rows come from the memory for a longer time |

- **Keep 10 minutes for three nodes.** A file has at most 10 minutes of the data of one table. A shorter time makes more than one file for the same 10 minutes. A longer time saves almost no files, if the rows arrive without a large delay.
- **Use 2 to 5 minutes for one node alone,** because the loss of its one disk is sufficient to lose these rows. Also use it if a loss of 10 minutes after a disaster is too much.
- **With a high load, the size starts the flush before the age does.** Then a longer time has no effect.
- **The time does not increase the write rate.** If the flushes are slower than the writes, the buffer becomes full with each value.

The table comes from the design. We did not compare different times in a measurement.

## Monitoring

`/metrics` has the Prometheus format. Collect it from each node.

| Metric | Alarm when | Meaning and action |
|---|---|---|
| `taktlog_ready` | 0 for more than 1 minute | The node has no majority, or it starts. Examine the other nodes and the network |
| `taktlog_flush_failed` | 1 for more than 5 minutes | **Urgent.** The rows do not go to the bucket. Writes stop when the buffer is full, or at once if the bucket belongs to a different cluster. Examine the bucket and its permissions |
| `taktlog_buffer_bytes` | Above 75 % of `--buffer-mb` | Writes get 503 at 100 % |
| `taktlog_compaction_failed` | 1 for more than 1 hour | Files collect, and queries become slow |
| `taktlog_deletion_failed` | 1 for more than 1 day | Files stay in the bucket and cost money |
| `taktlog_process_memory_bytes` | Above 6 GiB | The node refuses new queries. At 7 GiB, it cancels the largest one |
| `taktlog_raft_term` | Increases often | Elections. Examine the network and the disk |
| `taktlog_raft_applied_index` | One node stays behind the others | This node is too slow |
| `taktlog_query_timeouts_total` | Increases | Queries need more than `--max-query-duration` |

**`taktlog_ready` does not show a problem of the bucket.** You need the alarm for `taktlog_flush_failed` too. The leader has its text in `flush_error` of `taktlog cluster status`. Also monitor the free space of the log directory: a node with a full disk stops.

Logs go to the output of the process. `--log-filter warn,taktlog_node=debug` shows more.

## Stop, restart, and upgrade

`SIGTERM` stops a node cleanly: it gives the leadership away, and completes its requests. For each node, the leader last:

1. Stop the node.
2. Install the new binary or the new options, and start the node.
3. Wait until `/ready` gives 200. Then continue with the next node.

- Each node can go back to the old version until all nodes have the new one. After that, the cluster can change to a new data format, and there is no way back. `format` in `taktlog cluster status` shows it.
- **A change of the node secret needs a stop of all nodes.** A node accepts only one secret.

## Replace a node

Use this for a lost disk, a damaged log, or a new machine. The other nodes must run. For a node for queries only, add `--query-only` to the command.

1. Stop the old node for good.
2. Start the new node with a **new ID**, an **empty** log directory, and **without** `--first-members`.
3. Add the new node, and then remove the old one:

   ```sh
   taktlog cluster add-node 4 node-4.example:8182
   taktlog cluster remove-node 1
   ```

4. Wait for `/ready` of the new node, and examine `taktlog cluster status`.

## Restore after the loss of all disks

If the disks are intact, only start the nodes again: then no confirmed row is lost. **This procedure loses the rows that were not in files yet**, with the default values approximately the last 10 minutes.

1. Make sure that no old node runs.
2. Read the ID of the cluster from the object `cluster` in the bucket, below the prefix.
3. Start all nodes with empty log directories, the full list in `--first-members`, and `--restore-cluster <ID>`.
4. Wait for `/ready`, and examine the data. The databases, the tokens, and the retention periods come back too.
5. Remove `--restore-cluster` from the options. The cluster has a new ID.

The bucket has the 10 newest backups of the file list. They are not a protection against the deletion of the bucket itself, or against `taktlog delete`. If you need this protection, copy the bucket, or use the versions of objects or the soft delete of the object store.

## Import from reflux

`taktlog import` copies the data of a reflux bucket into the empty bucket of a new cluster. It reads the bucket directly, and it never changes it. All databases, tables, tokens, and retention periods come with it.

**The bucket must be from reflux 3.12.4 or later.** If it is older, start this version on it first.

1. Examine the bucket. This writes nothing, and reflux can continue to run:

   ```sh
   taktlog import --from-object-store google --from-bucket <old bucket> \
     --object-store google --bucket <new bucket> --dry-run
   ```

2. Read the warnings (see the table).
3. Stop **all** nodes of reflux: the writer, the compactor, and the queriers. After a crash, a lease can stay for a short time. The import then says how long.
4. Run the same command without `--dry-run`. If it stops, run it again: it keeps the files that are complete.
5. Start each node of the new cluster with an empty disk, and with `--restore-cluster` and the ID that the command shows.
6. Compare some results with reflux before you change the clients. A return to reflux is possible, but it does not have the rows that taktlog got later.

| Message | Meaning |
|---|---|
| `select a node with --from-node` | More than one node with `--mode all` uses the bucket. Each one has its own data. Import each one into its own cluster |
| Live files that are not in the bucket | reflux lost them. The import stops. `--skip-missing-files` continues without their rows |
| Files that the old system does not have in its list | The results of reflux do not have their rows. The import does not use them |
| Files with an overlap, and it is not known which one has the newer rows | reflux deleted the lists of its older compactions. This is important only if a row was written again with a different value: the result can then have the older value |
| `the WAL has a gap` | A file with confirmed rows is gone from the bucket. The import does not continue without them |

The import reads and writes each file. Do it on a machine near the bucket, because the time depends on the network. If the old bucket has a replica, use `--dry-run` with the replica first. `--jobs` changes the number of files at the same time.

## Problems

| Observation | Cause and action |
|---|---|
| The first start does not become ready | Not all first members run, their lists or secrets are different, or port 8182 is blocked. The log has the reason |
| `the bucket belongs to the cluster …` | The bucket or the prefix is wrong, or the log directory is empty and the bucket has old data. Correct the option, or make a restore. **Do not delete the object `cluster`** |
| A node stops with an error about its disk or its log | Its data is old or damaged. Replace the node |
| `too many queries at the same time` | Use more `--query-threads` if the CPUs are free, or fewer clients |
| A query needs too much memory or too many files | Use a shorter range or fewer columns. Directly after a large import of old rows, wait until the compaction is complete |
| Two nodes are lost, and one is intact | There is no majority and no service. Start one of the two again with its own disk. If both disks are lost, make a restore |
