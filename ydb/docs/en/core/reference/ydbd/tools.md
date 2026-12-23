# ydbd tools

The `ydbd tools` utilities work with local configuration files and disks and perform administrative operations using internal server APIs.

## Validate a configuration {#config}

The `ydbd tools config validate` command checks changes to the [static group](../../concepts/glossary.md#static-group) in two local YAML files without applying them. Use `--current` for the current configuration and `--candidate` for the proposed configuration.

```bash
ydbd tools config validate --current current.yaml --candidate candidate.yaml
```

The command writes the result to stderr. Exit code `0` means validation passed (`OK`), `1` indicates an error, and `2` indicates a warning.

## Manage local disks {#disk}

The `ydbd tools disk` commands operate on a [physical disk (PDisk)](../../concepts/glossary.md#pdisk) on the server where you run the utility. Use the path to the block device as `PATH`.

Command | Description
--- | ---
`ydbd tools disk info --main-key NUM PATH` | Displays disk format information. Use `--verbose` for details and `--lock` to lock the device while reading it.
`ydbd tools disk format --guid NUM --main-key NUM PATH` | Formats the disk using the specified identifier (`--guid`) and encryption key (`--main-key`).
`ydbd tools disk obliterate PATH` | Clears {{ ydb-short-name }} metadata so that the server can reformat the disk on startup.

{% note warning %}

Check the device path before running `format` or `obliterate`. These commands make existing data on the disk inaccessible. Before running `format`, also verify that `--guid` matches the ID in the PDisk configuration and that the node can access the key specified by `--main-key` at startup. Otherwise, the node cannot open the disk.

{% endnote %}

Additional `disk format` options. Specify sizes in bytes or use the `K`, `M`, `G`, or `T` suffix.

Option | Description
--- | ---
`-d, --disk-size` | Device size. The default value `0` enables automatic detection.
`-c, --chunk-size` | Usable chunk size. Defaults to `128M`.
`--physical-chunk-size` | On-disk chunk size including metadata. Use instead of `--chunk-size`. The size must be a multiple of both 2 MiB and the sector size.
`-s, --sector-size` | Actual device sector size. Defaults to `4K`.
`-t, --text-message` | Text to store in the format sector, up to 4,000 characters.
`-e, --erasure-encode` | Enable erasure coding to recover from a single-sector failure.

## Schema operations {#scheme}

The `ydbd tools scheme execute` command sends administrative operations to the internal [SchemeShard](../../concepts/glossary.md#scheme-shard) API. Pass a `TModifyScript` message in protobuf text format or the path to a file containing the message. For routine schema operations, use [`ydbd client scheme` commands](../ydb-cli/commands.md).

Specify the connection options after `execute`. This example reads the message from `schema-script.pb.txt` and prints the transaction ID:

```bash
ydbd tools scheme execute -s grpc://host-01:2135 --txid schema-script.pb.txt
```

Option | Description
--- | ---
`-s, --server HOST[:PORT]` | Server address. Use the `grpcs://` prefix for TLS. If you omit `--server`, the command checks `YDB_SERVER` first, then `KIKIMR_SERVER`. The default address is `localhost:2135`.
`-f, --token-file PATH` | Token file.
`-k, --token TOKEN` | Token. Use `--token-file` to keep it off the command line.
`--user NAME` | Username for password authentication.
`--password-file PATH` | User password file.
`--no-password` | Do not prompt for a password.
`--ca-file PATH` | Root certificates in PEM format.
`--client-cert-file PATH` | Client certificate in PEM or PKCS#12 format.
`--client-cert-key-file PATH` | Client certificate private key in PEM format.
`--client-cert-key-password-file PATH` | Password file for the private key.
`-t, --txid` | Print the transaction ID if the server returned one.

## Temporary administration commands {#admin}

For temporary `tools admin` commands, specify the connection options before `tools`.

The `ydbd tools admin bs` commands for distributed storage and the `ydbd tools admin console` commands for Console use internal server APIs. As the public API adds equivalent operations, the plan is to move them to `ydbd client` and remove commands that are no longer needed.
