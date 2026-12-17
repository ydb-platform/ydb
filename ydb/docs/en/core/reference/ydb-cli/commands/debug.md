# Measuring request latency

Use `debug ping` to time sequential requests. Use `debug latency` to measure latency and throughput at different concurrency levels. Specify [global options](global-options.md), including connection settings, before `debug`.

## debug ping {#ping}

The command sends a series of requests. For each request, it prints the sequence number, status (`ok` or `failed`), and duration in microseconds.

```bash
{{ ydb-cli }} [global options] debug ping [options]
```

| Option | Description |
| --- | --- |
| `-k`, `--kind KIND` | [Request type](#kinds). Defaults to `Select1`. |
| `-c`, `--count N` | Number of requests to measure. Defaults to `100`. |
| `-i`, `--interval N` | Pause between requests in milliseconds. Defaults to `100`. |

For warm-up, the command sends one request for `Select1` or 100 `PlainGrpc` requests for other types. Warm-up requests do not count toward `--count` or the final statistics.

The summary shows the total number of requests, the number of failures, and the 50th, 90th, 95th, and 99th percentiles of request duration. The percentiles include failed requests. For `PlainGrpc`, the command also reports time before and after the gRPC response callback if timestamps are available.

Example for three `SELECT 1;` queries to the `/Root/test` database. Timings depend on the workload and network.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test debug ping --count 3
```

```text
0 ok in 643 us
1 ok in 980 us
2 ok in 991 us

Total: 3, failed: 0
50%: 980 us
90%: 991 us
95%: 991 us
99%: 991 us
```

## debug latency {#latency}

This command generates load on the cluster. For each [request type](#kinds), it starts at `--min-inflight` threads, increases the count by one up to 16, then doubles it without exceeding `--max-inflight`. Each thread sends its next request after the previous one finishes.

```bash
{{ ydb-cli }} [global options] debug latency [options]
```

| Option | Description |
| --- | --- |
| `-k`, `--kind KIND` | Request type. Defaults to `AllKinds`, which tests all types in sequence. |
| `--min-inflight N` | Initial number of concurrent requests. Defaults to `1`. |
| `-m`, `--max-inflight N` | Maximum number of concurrent requests. Defaults to `128`. |
| `-i`, `--interval N` | Measurement duration in seconds for each combination of request type and thread count. Defaults to `5`. |
| `-p`, `--percentile P` | Latency percentile. Specify the option multiple times to select multiple percentiles, such as `-p 95 -p 99.9`. Defaults to the 50th, 90th, and 99th percentiles. |
| `-f`, `--format FORMAT` | Output format: `Plain` (default), `CSV`, or `JSON`. |
| `--chain-length N` | Number of [actors](../../../concepts/glossary.md#actor) in the chain for `ActorChain`. Defaults to `10`. |
| `--chain-work-duration N` | Work duration per actor in microseconds for `ActorChain`. Defaults to `5`. |
| `--no-tail-chain` | Disables `Tail` mode for message delivery and actor registration in `ActorChain`. |

Each measurement starts after one second of warm-up requests. Results include latency percentiles in microseconds for successful requests and the number of successful requests per second. If a measurement takes less than two seconds or at least 1% of requests fail, the command skips that result and writes the reason to standard error.

This example measures `SELECT 1;` latency with one thread and then two threads, for three seconds each. Columns `1` and `2` indicate the number of threads.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test debug latency --kind Select1 --min-inflight 1 --max-inflight 2 --interval 3 --format CSV
```

```text

Latencies, p50
Kind,1,2
Select1,330,302

Latencies, p90
Kind,1,2
Select1,384,346

Latencies, p99
Kind,1,2
Select1,434,389

Throughputs
Kind,1,2
Select1,2967,6486
```

## Request types {#kinds}

The `--kind` option determines how far the server processes each request. Values are case-sensitive. Only `debug latency` supports `AllKinds`.

| Value | Server action |
| --- | --- |
| `PlainGrpc` | Returns a response from the gRPC layer. |
| `GrpcProxy` | Routes the request to the gRPC proxy. |
| `PlainKqp` | Reaches the query processing layer without executing SQL. |
| `Select1` | Executes `SELECT 1;`. |
| `SchemeCache` | Accesses the schema cache. |
| `TxProxy` | Allocates a transaction ID. |
| `ActorChain` | Creates a chain of actors to process the request. |
