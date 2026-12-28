# Replication checksum stress workload

## Prerequisites

Enable `enable_checksum_table` and `enable_async_replication_checksum_check`
on both the source and destination clusters. On the destination, also enable
`enable_async_replication_schema_changes` for the column changes and keep
`enable_replication` enabled (the default).

The destination must expose the `replication` gRPC service. The workload calls
`DescribeReplication` before creating any objects and again during cleanup.
For a single-cluster run, apply all these settings to that cluster.

## Running the workload

Reserve `--path` exclusively for one run. It names a disposable namespace in
both databases. The workload creates and deletes `<path>_source` on the source
and `<path>_replication` and `<path>_destination` on the destination.

A one-shot run appends a random UUID to the relative prefix automatically.
For separate phases, a unique prefix is recommended for each run. A UUID can
be appended as shown below. Keep the same prefix, endpoints and databases for
`prepare`, every `run` and `clean`.

```bash
prefix="checks_$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
./replication_checksum --path "$prefix" --phase prepare
./replication_checksum --path "$prefix" --phase run --duration 60
./replication_checksum --path "$prefix" --phase clean
```

If `prepare` reports a path already in use, leave that namespace alone and
choose a new prefix. Cleanup checks the source connection and the entire
replication mapping before using `CASCADE`. If no replication exists, cleanup
can still drop either table to recover from interrupted setup. The prefix is
the only ownership check for those tables.
