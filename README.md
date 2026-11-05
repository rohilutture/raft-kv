# raft-kv

A linearizable key-value store replicated with Raft, in Go, with a Jepsen-style fault-injection test suite.

## Results
Measured on Windows 11, Go 1.27.3, AMD Ryzen 9 7950X (16 cores, 32 threads). Transport is in-process
(no real network), so latency numbers exclude network round trips.

| test | result |
|---|---|
| Raft: election, re-election, agreement, partitions, persistence, lossy network (7 tests) | all pass, 5 repeated runs (`-count=5`) |
| KV: put/get/append, leader crash, retried append applied once (3 tests) | all pass, 5 repeated runs |
| KV: linearizable under partitions + crashes (Porcupine) | pass: 3,858 operations checked as linearizable |
| Throughput (`BenchmarkPut`, 3 servers, 4 parallel clients per CPU) | about 1.3 ms per put across all clients, roughly 750 puts/s (3 runs of 5 s) |

Not measured: `-race` (needs cgo and a C compiler, not installed), cluster sizes other than 3, and real network latency.

## Status
- [x] Tests compile and pass (`go vet` clean); `-count=5` passes for both packages
- [ ] Run with `-race` (needs a C compiler)
- [ ] Throughput vs cluster size (1, 3, 5 nodes); the benchmark is hard-coded to 3
- [ ] Snapshots / log compaction (MIT 6.824 Lab 3D-style)
- [ ] Leader no-op on election; read-only fast path (ReadIndex / leases)
- [ ] Real RPC transport (net/rpc or gRPC) + `cmd/` server binary; benchmark with real network latency

## Run
```bash
go mod tidy                      # fetches github.com/anishathalye/porcupine
go test ./raft/ -race -v
go test ./kv/ -race -v
go test ./kv/ -run xxx -bench Put -benchtime 5s
```

## Design
- `raft/raft.go` — one mutex per node; RPCs are never sent while holding it. Followers hint
  `ConflictIndex` so a leader backs up a whole term at once instead of one entry per RPC.
- `raft/network.go` — a `Call` is lost if either direction of the link is cut or randomly dropped, so
  "handler ran but reply was lost" is exercised (the hard case for duplicate detection).
- `kv/kv.go` — every op, including `Get`, goes through the log (simple and linearizable, but slower than a
  ReadIndex read). A client op that times out is reported as *unknown*; the checker treats unknown writes as
  possibly taking effect at any later time and drops failed reads.

## Known limitations
- Whole log is re-serialized on every persist (O(log size)).
- Leader does not commit a no-op after election, so entries from earlier terms commit only when a new command arrives.
- No snapshots, so restarts replay the full log.
