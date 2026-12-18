# Fencepost

[![CI](https://github.com/Milindpatel/fencepost/actions/workflows/ci.yml/badge.svg)](https://github.com/Milindpatel/fencepost/actions/workflows/ci.yml)

Fencepost is a durable commit-log broker in C# / .NET 10: the core ideas of Kafka (partitioned topics, replayable offsets, consumer groups, idempotent producers, log compaction) in a single process small enough to read in an afternoon. The storage engine is written from scratch with no NuGet packages, and its guarantees are tested by cutting files at every byte, failing fsyncs and killing the broker in the middle of writes.

## Features

**Storage engine**
- Segmented append-only log with CRC32C-checked batches and a sparse index
- Group commit: concurrent appends share one fsync, and readers never see a record that is not yet on disk
- Crash recovery that removes a torn tail (keeping the bytes in a `.torn` file) but refuses to hide corruption in older segments
- Retention by age or size, and key compaction with tombstones, both while the log is in use

**Broker**
- Idempotent produce: a retried batch is recognised and returns its original offsets, also after a restart
- Consumer groups with incremental rebalancing: only partitions that change owner pause, and former owners are fenced
- Committed offsets stored in the broker's own compacted log
- JSON over HTTP with long polling, server-sent events, RFC 9457 errors with stable codes, optional API key, Prometheus metrics

**Tools**
- .NET client with a batching producer and a group consumer
- CLI for topics, producing, consuming, lag, benchmarking and offline verification
- Dashboard with partitions, live records and group lag

## Architecture

```mermaid
flowchart LR
    P[Producer<br/>batches, sequence numbers] -->|POST records| API
    C[Consumer group<br/>one loop per partition] -->|fetch, heartbeat, commit| API
    CLI[CLI and dashboard] --> API

    subgraph Broker process
        API[HTTP API] --> B[Broker<br/>topics and validation]
        API --> G[Group coordinator<br/>target vs. held partitions]
        B --> L[Commit log<br/>one per partition]
        G --> O[Offset store]
        O --> L2[Commit log<br/>compacted]
        J[Maintenance<br/>retention, compaction] --> L
        J --> L2
    end

    L --> D[(Segment files)]
    L2 --> D
```

How one write becomes readable:

```mermaid
sequenceDiagram
    participant A as Producer A
    participant B as Producer B
    participant L as Commit log
    participant F as Flush loop
    A->>L: append batch (offsets 10-14)
    B->>L: append batch (offsets 15-17)
    L->>F: signal
    F->>F: one fsync covers both
    F->>L: high watermark = 18
    L-->>A: durable at 10
    L-->>B: durable at 15
    Note over L: only now can consumers read 10-17
```

| Project | Contents |
| --- | --- |
| `src/Fencepost.Core` | `Storage/` (log, segments, batch format), `Groups/` (coordinator, assignor, offsets), `Brokering/` |
| `src/Fencepost.Server` | ASP.NET Core minimal API, maintenance service, dashboard |
| `src/Fencepost.Client` | `Producer`, `Consumer`, typed HTTP client |
| `src/Fencepost.Contracts` | Messages and the key partitioner shared by both sides |
| `src/Fencepost.Cli` | The `fencepost` command |
| `tests/Fencepost.Tests` | Unit, model-based and end-to-end tests |

**Stack:** C# 14, .NET 10, ASP.NET Core, Docker, GitHub Actions. No third-party packages.

## Quick start

You need the [.NET 10 SDK](https://dotnet.microsoft.com/download).

```bash
dotnet build -c Release
dotnet run -c Release --no-build --project src/Fencepost.Server --urls http://localhost:7070
```

In a second terminal:

```bash
alias fencepost='dotnet run -c Release --no-build --project src/Fencepost.Cli --'

fencepost create clicks --partitions 3
fencepost produce clicks --key user-1 "hello"
fencepost consume clicks --group billing     # Ctrl+C to stop
fencepost group billing                      # committed offsets and lag

fencepost demo                               # sample workload for the dashboard
```

The dashboard is at <http://localhost:7070>.

With Docker, broker and demo workload together:

```bash
docker compose --profile demo up --build
```

### From .NET

```csharp
using var client = new FencepostClient(new Uri("http://localhost:7070/"));

await using var producer = new Producer(client);
await producer.SendAsync("orders", key: "customer-42", value: """{"sku":"A1"}""");

var consumer = new Consumer(client, group: "fulfilment", topics: ["orders"]);
await consumer.RunAsync(async (batch, ct) =>
{
    foreach (var record in batch.Records) await ShipAsync(record.Value!, ct);
}, stoppingToken);   // offsets are committed after the handler returns
```

### HTTP API

| Request | Purpose |
| --- | --- |
| `POST /v1/topics` | Create: `{"name":"t","partitions":3,"compact":false,"retentionMs":null}` |
| `GET /v1/topics`, `GET` / `DELETE /v1/topics/{t}` | Describe, delete |
| `POST /v1/topics/{t}/records` | Produce, partition chosen by key |
| `POST /v1/topics/{t}/partitions/{p}/records` | Produce one atomic batch; add `producerId` and `baseSequence` for idempotence, `?acks=none` to skip the fsync wait |
| `GET /v1/topics/{t}/partitions/{p}/records?offset=0&waitMs=5000` | Fetch with long polling |
| `GET /v1/topics/{t}/partitions/{p}/tail` | Server-sent events, resumable with `Last-Event-ID` |
| `GET /v1/topics/{t}/partitions/{p}/offsets?timestamp=` | First offset at or after a time (ms) |
| `POST /v1/groups/{g}/heartbeat`, `/commit`, `/leave` | Group membership |
| `GET /v1/groups`, `GET /v1/groups/{g}` | Members, owners, lag |
| `PUT /v1/groups/{g}/offsets` | Reset offsets of a stopped group |
| `GET /metrics`, `GET /healthz` | Operations |

Keys and values are UTF-8 strings by default; use `encoding=base64` for binary data.

### Configuration

Set through `appsettings.json`, environment variables (`Fencepost__DataDir`) or arguments (`--Fencepost:DataDir=/data`).

| Setting | Default | |
| --- | --- | --- |
| `DataDir` | `data` | Locked while the broker runs |
| `ApiKey` | empty | If set, clients must send `X-Api-Key` |
| `SegmentBytes` | 64 MiB | Default for new topics |
| `MaintenanceIntervalSeconds` | 30 | Retention and compaction |

## Testing

```bash
dotnet run -c Release --project tests/Fencepost.Tests              # everything, about 30 s
dotnet run -c Release --project tests/Fencepost.Tests CommitLog    # filter by name
dotnet format --verify-no-changes                                  # lint
```

The tests worth reading:

- **Torn writes:** a log is cut at every possible byte, reopened and written to again. Every byte of the last batch is also flipped in turn.
- **Kill -9:** a real broker process is killed repeatedly while eight clients write. Every acknowledged record must be there afterwards, at the offset that was acknowledged.
- **Failed fsync:** nothing is acknowledged, and the log stays closed for writes even if fsync "recovers".
- **Compaction against a model:** random writes, deletes, maintenance and restarts are compared with a dictionary.
- **Lost responses:** a client that loses a third of its responses produces 600 records with no duplicates and per-key order intact.
- **Group churn:** members join, leave and stall at random. No partition ever has two owners, and the assignment settles into balance.

A process kill does not lose the page cache, so it cannot prove that fsync is called at the right moment. The injected-fsync tests cover that part; a real power-cut test is on the roadmap.

## Performance

`fencepost bench` on a 2-vCPU cloud container, client and broker sharing the machine, 200-byte records, 4 partitions, every batch fsynced before it is acknowledged:

| Workload | Throughput | p50 | p99 |
| --- | --- | --- | --- |
| Batches of 100, 16 clients | 117,000 records/s | 12 ms | 36 ms |
| Single records, 64 clients | 6,300 records/s | 9 ms | 33 ms |

These are single runs, meant as an order of magnitude. Fsync cost depends heavily on the disk, and virtual disks are often faster than honest ones.

## Design decisions and trade-offs

- **Visibility follows durability.** The high watermark moves only after an fsync. If readers could see unsynced records, a crash might reuse those offsets for different data, and a consumer would have processed something that never happened. The cost is that `acks=none` speeds up producers, not consumers.
- **A failed fsync is final.** Linux may drop dirty pages after reporting an fsync error and succeed on the next call, so retrying could acknowledge lost data. The partition goes read-only until a restart re-reads what is really on disk.
- **Torn tail versus corruption.** Only the newest segment can contain a half-finished write, because a segment is fsynced before the next one is created. Damage there is trimmed; damage anywhere else is reported and stops the broker from starting.
- **Compaction ignores records that are not yet durable.** Otherwise it could delete an old value in favour of a new one that a crash then loses. It also works from oldest to newest, so a tombstone never disappears before the values it hides.
- **Two-step rebalancing.** The coordinator tracks the target assignment separately from what members hold. A partition is granted only after its previous holder stops listing it, or its session expires. This follows Kafka's KIP-848 and replaces the stop-the-world join barrier.
- **At-least-once consumption.** Fencing stops a former owner from committing, but cannot undo side effects it already caused. Handlers should be idempotent.
- **JSON over HTTP** costs throughput compared with a binary protocol, and in return `curl` is a complete client.
- **No packages, including for tests.** The storage engine only needs the base class library. The test runner is one small file instead of xUnit, so the repository restores and builds offline. The price is no IDE test explorer.
- **Compaction keeps its key map in memory**, so a compacted partition is limited by its number of distinct keys.

**Not included:** replication, transactions across partitions, TLS (put a proxy in front) and adding partitions to an existing topic. One broker means one machine: do not use this where you need Kafka's availability.

## Roadmap

Tracked in the [issues](https://github.com/Milindpatel/fencepost/issues): leader/follower replication, batch compression, dead-letter handling, a power-failure simulator and a binary fetch path.

## License

[MIT](LICENSE)
