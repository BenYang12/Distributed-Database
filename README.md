# Distributed-Database

Hello! I'm really interested in distributed systems and pursuing a career in infrastructure, so I recently embarked on building a **Redis-like distributed key-value store** using Golang(Go) and deploying it on Amazon Web Services (AWS).

I decided to use **single-leader replication**, where one parent owns every write, child nodes serve reads,and new children can join a running cluster and catch up automatically.

It uses the Go standard library, ships as a Docker image, and runs live on AWS as a 3-node cluster of Docker containers on EC2.

## Why this design?

A database that lives on one server has two big problems. First, it can only handle so much traffic (One machine has a fixed amount of CPU and memory). Second, if it goes down, everything goes down!

The obvious fix is to add more servers. But if every server accepts writes, two servers can accept conflicting writes to the same key at the same moment, and then you have to decide who wins. That is one of the hardest problems in distributed systems.

Most applications are read-heavy. Roughly 80% of requests just read data, so I used a design that takes advantage of that:

- One parent node handles every write. This node is the single source of truth, so writes can never conflict.
- Many child nodes. Each holds a full copy of the data and answers reads. If you need more read capacity, just simply add more children!

TLDR: I implemented single-leader replication. It's the same idea behind PostgreSQL read replicas, MySQL replication, and Redis replicas.

## How it works

Every running copy of the program is one node. The same binary can start as either a parent or a child, depending on command-line flags and environment variables. Nodes talk to each other over plain HTTP with JSON bodies.

### Reads: any node, in parallel

Any node answers GET /get?key=... straight from its own in-memory map.Many HTTP requests are handled at the same time (Go runs each one in its own goroutine), so the map is protected by a sync.RWMutex (a read-write lock). Reads take the read lock, which lets any number of them run at once. Writes take the write lock, which gives them exclusive access. These locks help me prevent two goroutines from touching the same map at the same time (race condition).

### Writes: the parent stores, then fans out

When the parent receives POST /put, it:

1. stores the key under the write lock
2. starts one goroutine per child that sends the change to that child's /replicate endpoint, and replies to the client right away without waiting for the children (asynchronous replication)

Writes sent to a child are forwarded to the parent

### Deletes: redirect up, replicate down

If a client sends DELETE to a child, the child responds with a 307 Temporary Redirect pointing to the parent. The parent deletes the key and sends the delete to every child with an {X-Replication: true} header. When a child sees that header, it knows the request came from the parent, so it applies the delete locally and stops. Without that marker, the child would redirect the parent's own delete back to the parent, which leads to a loop.

### Joining a running cluster

Children don't have to be listed ahead of time. When a new child starts, it:

1. finds its own address
2. registers with the parent (POST /addChild)
3. pulls a full snapshot of the parent's data (GET /display)

It registers before syncing. If it synced first, any write that arrived between the sync and the registration would be missed. This is the same idea as auto-scaling in the cloud: start another container, and it joins the cluster and fills itself in.

## Going further

Once the basic cluster worked, I went back and fixed its biggest weaknesses one at a time.

### Persistence: a write-ahead log

Everything used to live only in memory, so restarting the parent wiped the database. Now, if you start the parent with `-wal <file>`, every write is appended to that file as one JSON line and flushed to disk with `fsync` **before** the map changes and before the client gets an OK. This is a write-ahead log: log first, then apply, then acknowledge.

On boot, the parent replays the log to rebuild its map. If the last line is half-written (the process crashed mid-write), it gets trimmed off, because that write was never acknowledged. A broken line in the _middle_ of the log stops startup with an error instead, since silently skipping it would drop every write after it. Only the parent keeps a log, because children can always rebuild from the parent.

### Health checks: noticing dead children

Before, a dead child stayed in the replica set forever, and every write logged another `Failed to replicate` error. Now the parent checks each child (`GET /`) every 2 seconds with a 1-second timeout. After 3 missed checks in a row, that child is removed. If it comes back, it just registers again.

The tricky part is that a node can't tell "dead" from "slow". All it can know is "didn't answer in time." A short timeout and a low miss count find failures fast but sometimes remove healthy nodes. A long timeout is safer but slower. 1 second and 3 misses is my middle ground.

### Parent failover

The parent was a single point of failure. Now each child checks on the parent every 2 seconds, and each check also downloads the current list of children (`GET /children`). If the parent misses 3 checks in a row, every child independently sorts the list of surviving children and picks the lowest address. Since they all have the same list, they all pick the same node without talking to each other. That node promotes itself to parent and takes the others as its children, and the rest switch over and sync from it.

In my tests, a new parent took over about 6 seconds after I killed the old one, and writes sent to any child kept working. This is **not** Raft: there's no voting and no terms, so it can end up with two parents (see the limitations below). Building it showed me exactly which problems consensus is designed to solve.

### Sharding: consistent hashing

A single parent means all writes go through one machine. With `-shards`, the cluster can run several independent shards (each one a parent plus its children). Every node gets the same list of shard parents and places them on a hash ring (CRC32, with 100 virtual nodes per shard so keys spread evenly). A key belongs to the first shard point on the ring after the key's hash. If a request reaches the wrong shard, it gets a 307 redirect to the right one.

The point of consistent hashing is what happens when you add a shard. With plain `hash(key) % N`, going from 2 to 3 shards moves about two-thirds of all keys. With the ring, it moved **34.5% of 10,000 keys**, and every moved key went to the new shard.

### Tunable consistency: quorums

Every write now gets a version number from a counter on the parent, and clients can choose how safe each request should be:

- `PUT /put?w=2` doesn't reply until 2 nodes have the write (otherwise it returns 503).
- `GET /get?key=k&r=2` asks the replicas, waits for 2 answers, and returns the one with the highest version.

If `R + W > N`, any set of nodes you read from overlaps with any set that took the write, so a read always sees the latest acknowledged write. I tested this by giving a child an old value on purpose: reading from it with `r=1` returned the old value, and `r=2` returned the newest one. The default is `w=1` and `r=1`, which is the original fast behavior.

### Fixing replica divergence with versions

Each replicated write is sent by its own goroutine, so two writes to the same key can reach a child in the wrong order. After 200 concurrent writes, the parent had `k0=200`, but the children were stuck at `160`, `155`, and `170` **permanently**. That isn't lag, it's divergence.

The fix uses the version numbers. Each child remembers the version of every key and ignores any update that isn't newer. Deletes are versioned too: instead of forgetting the key, a child records "deleted at version N" (a **tombstone**), so an old write that shows up late can't bring a deleted key back. New children also sync with versions now (`GET /snapshot`) and merge key by key, keeping whichever version is newer. After the fix, the same 200-write test ends with every node identical, including two children that joined in the middle of it.

### Bugs I found with the race detector

Running the cluster with `go build -race` turned up real bugs that I then fixed:

- **Data races:** replication looped over the child list while new children were being added, and handlers read the parent's address while it was being changed. Now those values are read under the lock, and the loops work on a copy of the list.
- **Join gap:** a new child registered before its HTTP server was listening, so a write sent in that window was lost. Now it opens its port first, then registers and syncs.
- **No timeouts:** a hung node made the parent wait forever. Every node-to-node call now uses one shared client with a 1-second timeout.
- **Small ones:** keys with spaces or `&` broke delete URLs (now escaped), and a restarted child was added to the list twice (now deduped).

## Measuring it

To check that adding nodes really adds read capacity, I wrote a load tester in Go (`tests/stresstest.go`). It sends 10,000 `GET` requests, spreads them round-robin across the nodes, and times the whole run. Building it taught me several core Go concurrency tools:

- a **buffered channel used as a semaphore**, to cap how many requests are in flight at once,
- a **`sync.WaitGroup`**, to wait until every request goroutine has finished,
- **`sync/atomic`**, for a counter that many goroutines can safely increment, and
- a shared **`http.Transport`**, which reuses TCP connections instead of opening a new one for every request.
  **Result:** 10,000 reads took **1.74 s on one node and 0.62 s across three**, which is a **2.8× throughput increase** (5,747 → 16,047 requests/second).

These numbers come from my laptop, so all three nodes shared one CPU. That makes the result conservative. Next, I'm re-running the benchmarks with one node per EC2 instance and a separate load-generator machine, and adding latency percentiles (p50/p99) and replication-lag measurements.

## Deployment

I packaged the node as a **multi-stage Docker image**. The first stage uses the full Go toolchain to compile a static Linux binary. The second stage copies only that binary into a small Alpine image, so the final image doesn't carry the compiler.

On AWS, the cluster runs on an **EC2 t3.micro** instance (Amazon Linux 2023). I build the image on the instance and start three containers on a shared Docker network, where they find each other by container name (`parent`, `child1`, `child2`). The **security group** only allows SSH and the three node ports from my own IP, so the database isn't open to the public internet.

All three nodes currently share one VM. That's a real cloud deployment, but not real fault tolerance, because if that one machine fails, the whole cluster goes down. Spreading the nodes across separate instances is on my roadmap.

## Quick start

```bash
go run . -parent -port 8080                                                  # parent
PARENT_NODE=localhost:8080 SELF_ADDRESS=localhost:8081 go run . -port 8081   # child
PARENT_NODE=localhost:8080 SELF_ADDRESS=localhost:8082 go run . -port 8082   # child

curl -X POST localhost:8081/put -d '{"key":"name","value":"ben"}'   # write via a child (forwarded)
curl "localhost:8082/get?key=name"                                  # read from another child
curl -X DELETE "localhost:8080/delete?key=name"
curl localhost:8082/display                                         # dump a node's data
```

With Docker (containers find each other by name on a shared network):

```bash
docker build -t distdb . && docker network create distnet
docker run -d --name parent --network distnet -p 8080:8080 distdb -parent -port 8080
docker run -d --name child1 --network distnet -p 8081:8080 \
  -e PARENT_NODE=parent:8080 -e SELF_ADDRESS=child1:8080 distdb -port 8080
docker run -d --name child2 --network distnet -p 8082:8080 \
  -e PARENT_NODE=parent:8080 -e SELF_ADDRESS=child2:8080 distdb -port 8080
```

Persistence and quorums:

```bash
go run . -parent -port 8080 -wal data.wal                                   # parent that survives restarts
curl -X POST "localhost:8081/put?w=3" -d '{"key":"name","value":"ben"}'     # wait until 3 nodes have it
curl "localhost:8082/get?key=name&r=2"                                      # ask 2 replicas, newest wins
curl localhost:8080/children                                                # current replica set
```

Two shards (every node gets the same `-shards` list, and each parent's `SELF_ADDRESS` must match it):

```bash
SELF_ADDRESS=localhost:8080 go run . -parent -port 8080 -shards localhost:8080,localhost:9090
SELF_ADDRESS=localhost:9090 go run . -parent -port 9090 -shards localhost:8080,localhost:9090

curl -L -X POST localhost:8080/put -d '{"key":"name","value":"ben"}'   # -L follows the redirect to the owning shard
curl -L "localhost:9090/get?key=name"
```

## What I learned

**Go**

- Structs, methods with pointer receivers, maps, slices, and constructor functions
- Writing HTTP servers and clients with `net/http`: handlers, custom requests, headers, redirects, and proxying
- JSON encoding and decoding, and Go's explicit error handling
- Concurrency: goroutines, `sync.RWMutex`, `sync.WaitGroup`, `sync/atomic`, and channels as semaphores
- Gotchas like passing loop variables into goroutines, and why you can't copy a mutex
- Interfaces and type assertions (`addr.(*net.IPNet)`) when walking network interfaces
- Using the race detector to find bugs that normal testing misses
- Multi-stage Docker builds for Go
  **Distributed systems**
- Single-leader replication, and why a single writer avoids conflicts
- Synchronous vs. asynchronous replication, and the latency vs. consistency trade-off
- Eventual consistency, and the difference between replication _lag_ and replica _divergence_
- Message reordering, and why systems need version numbers or logical clocks
- Idempotency, and using a marker header to prevent replication loops
- Cluster membership, bootstrapping a new replica, and state transfer
- The limits of this design: the parent is a write bottleneck and a single point of failure
- Durability: write-ahead logs, `fsync`, crash recovery by replay, and torn writes
- Failure detection: timeouts, miss thresholds, and why "dead" and "slow" look the same
- Leader election, and why doing it without consensus can end with two leaders
- Partitioning with consistent hashing and virtual nodes
- Quorums (`R + W > N`), last-writer-wins with version numbers, and tombstones

## Known limitations

These are the problems I know about and haven't solved yet:

- **Two parents at once (split brain):** if the old parent comes back after a failover, or the network splits the cluster in two, both sides can act as parent. Fixing this properly needs consensus (Raft), with terms and majority votes.
- **Lost writes on failover:** replication is asynchronous by default, so writes the old parent hadn't replicated yet are gone. The promoted child also has no write-ahead log.
- **A failed quorum write isn't rolled back:** a 503 from `?w=` means "not confirmed on enough nodes", but the parent and some children may still keep the write.
- **Shards don't move data:** adding a shard changes who owns some keys, but those keys aren't copied over to it. Failover inside a sharded cluster also isn't wired into the ring yet.
- **Tombstones are never cleaned up**, so deleted keys still take up a little memory.
- **No authentication between nodes:** anyone who can reach a child can send it a request marked `X-Replication: true`.

## Next steps

- [ ] **Persistence:** append-only log and snapshots, so a node survives a restart
- [x] **Health checks:** heartbeat children and drop dead ones from the replica set
- [ ] **Parent failover:** remove the single point of failure with leader election (**Raft**)
- [x] **Sharding:** consistent hashing to scale _writes_, not just reads
- [x] **Tunable consistency:** quorum reads/writes (`R + W > N`)
- [ ] **Multi-machine deploy:** one node per EC2 instance (or ECS), with EC2 load-test numbers
- [ ] **Real tests:** table-driven `httptest` unit tests under `go test -race`, plus fixes
      for the two bugs above (per-key sequence numbers; listen before registering)

## Credits

This project started as a rebuild of Mihir Sharma's GoMiniDistro, described in [Building a Distributed Database in Go: The Parent-Child Approach](https://medium.com/@mailid4manu/building-a-distributed-database-in-go-the-parent-child-approach-ff51ff859d8a). I rebuilt the original parent-child design step by step to learn Go and distributed systems, then extended it with everything under [Going further](#going-further).

## License

[MIT](LICENSE)
