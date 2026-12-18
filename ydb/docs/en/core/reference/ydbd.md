# ydbd commands

The `ydbd` executable lets you start a [{{ ydb-short-name }} node](../concepts/glossary.md#node) or run a [{{ ydb-short-name }} CLI](ydb-cli/index.md) command without installing a separate client.

## Command list {#commands}

Run `ydbd --help` to see which commands your version supports. Run `ydbd -hh` to see the subcommand tree and additional options.

Command | Description
--- | ---
[`ydbd server`](#server) | Starts a node.
[`ydbd client`](#client) | Runs the embedded {{ ydb-short-name }} CLI.
[`ydbd admin`](#admin) | Manages databases, nodes, tablets, and distributed storage.
[`ydbd cms`](#cms) | Requests maintenance permissions and retrieves cluster status from [CMS](../concepts/glossary.md#cms).
[`ydbd config validate`](#config) | Compares two local static group configurations.
`ydbd db` | Performs database schema operations (`schema`) and runs MiniKQL queries (`minikql`).
`ydbd discovery list` | Lists endpoints. Use `-d` or `--db` to specify the database path.
`ydbd whoami` | Shows the identity used to connect.

The `ydbd admin blobstorage config` (also `ydbd admin bs config`) and `ydbd admin console` commands currently use internal server APIs. The plan is to move these operations to `ydbd client` once the public API supports them, or remove them if they are no longer needed.

## ydbd client {#client}

Replace `ydb` with `ydbd client` in [{{ ydb-short-name }} CLI commands](ydb-cli/commands.md). Specify [global client options](ydb-cli/commands/global-options.md) **after** `client` and before the command. Passing root `ydbd` options before `client` results in an error.

```bash
ydbd client [global options] <command> [command options]
```

- `[global options]` specify [connection and authentication settings](ydb-cli/connect.md). For example, `-e` (`--endpoint`) specifies the address, `-d` (`--database`) specifies the database, and `-p` (`--profile`) selects a {{ ydb-short-name }} CLI profile.
- `<command>` specifies a command and its subcommands, such as [`scheme ls`](ydb-cli/commands/scheme-ls.md).
- `[command options]` include options and arguments for the selected command.

Without a command, `ydbd client` starts an interactive session. Run `ydbd client --help` for help on the embedded client.

The client ships with the server and does not check for updates. It does not include `version`, `update`, or the `config completion` command for setting up shell completion.

For example, the following command lists the contents of the [`shop` directory](ydb-cli/commands/scheme-cp.md#examples) in the `/Root/test` database at `grpc://localhost:2136`. The `-1` option prints one name per line.

```bash
ydbd client -e grpc://localhost:2136 -d /Root/test scheme ls -1 shop
```

```text
orders
```

## ydbd server {#server}

This command starts one node. Startup options depend on the node type and [configuration version](../devops/configuration-management/compare-configs.md). See the [deployment instructions](../devops/deployment-options/manual/initial-deployment/index.md) for examples.

### Node and configuration {#server-node}

Specify `--node` for a static node. With `--node static`, also specify `--ic-port`. For a dynamic database node, specify `--tenant`, `--ic-port`, and either `--node-broker` or `--node-broker-port`. Run `ydbd server --help` for options available in your build.

Option | Description
--- | ---
`--yaml-config PATH` | Path to the YAML configuration file.
`--config-dir PATH` | Directory for storing and reading node configuration.
`--seed-nodes PATH` | File listing cluster seed nodes.
`--cluster-name NAME`; `--label KEY=VALUE` | Cluster name and node label, respectively.
`-n`, `--node ID` | Numeric [static node](../concepts/glossary.md#static-node) ID or `static` to detect the ID using the configuration and `--ic-port`.
`--node-broker ADDR` | [NodeBroker](../concepts/glossary.md#node-broker) address for [dynamic node](../concepts/glossary.md#dynamic) registration. Repeat to specify multiple addresses.
`--node-broker-port PORT`; `--node-broker-use-tls BOOL` | Port and TLS setting for NodeBroker when using hosts from the cluster configuration.
`--tenant PATH` | Absolute path of the database served by the node.
`--node-address ADDR`; `--node-host NAME`; `--node-resolve-host NAME`; `--node-domain NAME` | Address, hostname, name to resolve, and registration domain of the dynamic node.
`--data-center NAME`; `--module NAME`; `--rack NAME`; `--body NUM` | Dynamic node location: data center, module, rack, and chassis.
`--node-kind NAME`; `--node-type NAME` | Set of services to start (`ydb` or `yq`) and node type.
`--tiny-mode` | Run the node with a reduced set of services.
`--workload NAME` | Workload type: `hybrid`, `analytical`, or `operational`.
`--udf PATH`; `--udfs-dir PATH` | User-defined function library or directory of such libraries.
`--bridge-pile-name NAME` | [Pile](../concepts/glossary.md#pile) name in bridge mode.

Changing the primary [pile](../concepts/glossary.md#pile) when a static storage node starts in [bridge mode](../devops/deployment-options/manual/bridge-management.md) requires all four options:

Option | Description
--- | ---
`--bridge-failover-pile NAME` | Previous primary pile. It must be stopped or fenced before failover.
`--bridge-failover-new-primary NAME` | New primary pile in the `SYNCHRONIZED` state in the specified generation. Before the first attempt, make sure the static storage node you start belongs to this pile.
`--bridge-failover-expected-generation NUM` | Latest committed cluster state generation. Verify the generation and the new primary pile's state independently because the node's local information may be stale.
`--bridge-failover-attempt-file PATH` | Absolute path to a new marker file in a trusted directory on persistent storage. The file prevents repeated attempts. After the attempt, keep the file and remove all four options.

### Network options {#server-network}

Option | Description
--- | ---
`--tcp`; `--ic-port PORT` | Enable TCP for node-to-node communication and set the port.
`--ic-cert PATH`; `--ic-key PATH`; `--ic-ca PATH` | PEM certificate, private key, and CA certificate for node-to-node communication. Aliases: `--cert`, `--key`, `--ca`.
`--grpc-port PORT`; `--grpcs-port PORT` | Ports for gRPC without and with TLS, respectively.
`--grpc-public-host HOST`; `--grpc-public-port PORT`; `--grpcs-public-port PORT` | Hostname and gRPC ports advertised to clients by the discovery service.
`--grpc-cert PATH`; `--grpc-key PATH`; `--grpc-ca PATH` | PEM certificate, private key, and CA certificate for gRPC.
`--kafka-address ADDR`; `--kafka-port PORT` | Kafka proxy address and port.
`--sqs-port PORT`; `--http-proxy-port PORT` | SQS and HTTP proxy ports, respectively.
`--mon-address ADDR`; `--mon-port PORT`; `--mon-threads NUM` | Monitoring HTTP server address, port, and thread count.
`--mon-cert PATH`; `--mon-key PATH`; `--mon-ca PATH` | Monitoring server certificate and private key, and the CA certificate used to verify client certificates.

### Logging and diagnostics {#server-logs}

When using `--yaml-config`, set the log level, format, sampling, and syslog settings in the [`log_config`](configuration/log_config.md) section. The `--log-level`, `--log-format`, `--log-sampling-level`, `--log-sampling-rate`, and `--syslog` options do not override this section. If the YAML file omits `default_level`, the default is `5` (`NOTICE`).

Option | Description
--- | ---
`--log-level NUM` | [Log level](configuration/log_config.md#log-levels).
`--log-format NAME` | Log format: `full` (default), `short`, or `json`.
`--log-sampling-level NUM`; `--log-sampling-rate N` | For levels above `--log-level` and up to and including `--log-sampling-level`, the server logs one message in `N` on average. If `N = 0`, it skips all messages in this range.
`--syslog`; `--syslog-service-tag NAME` | Send logs to syslog instead of stderr and specify the service tag.
`--log-file-name PATH` | Log output file.
`--log-file PATH`; `--audit-file PATH` | Log and audit configuration files, respectively.
`--breakpad-minidumps-path PATH`; `--breakpad-minidumps-script SCRIPT` | [Minidump](../devops/observability/minidumps.md) directory and processing script.

## ydbd config validate {#config}

The command checks changes to the [static group](../concepts/glossary.md#static-group) between two local YAML files. Both options are required: `--current` specifies the current configuration and `--candidate` specifies the proposed configuration. The command does not apply the changes.

```bash
ydbd config validate --current current.yaml --candidate candidate.yaml
```

The command writes the result to stderr. Exit code `0` means validation passed (`OK`), `1` indicates an error, and `2` indicates a warning.

## ydbd admin {#admin}

Use `ydbd admin database` to manage databases. The `list` and `options` subcommands show the list of databases and the available database creation options, respectively. For an individual database, specify its path after `database` and before `create`, `status`, or `remove`.

The `ydbd admin node` and `ydbd admin tablet` commands manage nodes and [tablets](../concepts/glossary.md#tablet). Use `ydbd admin debug` for diagnostics.

The `ydbd admin blobstorage disk` subcommands work with local disks: `info` displays disk information, `format` formats the disk, and `obliterate` clears {{ ydb-short-name }} metadata from the disk.

## ydbd cms {#cms}

The `ydbd cms state` command retrieves the cluster state. To limit the result to specific hosts, specify `--host NAME` for each host.

The `request` subcommand manages maintenance requests, `permission` manages permissions already granted, and `notify` sends notifications about external work. A request to restart a host asks for permission. It does not restart the host.

## ydbd options {#options}

Specify these options before the command, for example before `admin`. For the [embedded client](#client), specify {{ ydb-short-name }} CLI options after `client`.

Option | Description
--- | ---
`-h`, `--help`; `-hh` | Brief and detailed help, respectively.
`-s`, `--server HOST[:PORT]` | Server address. You can prefix the address with `grpc://` or `grpcs://`.
`--profile NAME` | Name of the `ydbd` profile.
`-k`, `--token TOKEN` | Authentication token. To avoid passing the token on the command line, use `--token-file`.
`-f`, `--token-file PATH` | Token file. Cannot be combined with `--user`.
`--user NAME` | Username for password authentication.
`--password-file PATH` | Password file for `--user`.
`--no-password` | Do not prompt for a password.
`--ca-file PATH` | PEM file containing trusted TLS root certificates.
`--client-cert-file PATH` | Client certificate in PEM or PKCS#12 format.
`--client-cert-key-file PATH` | Client private key in PEM format.
`--client-cert-key-password-file PATH` | File containing the password for the encrypted private key.
`-t`, `--time`; `-o`, `--progress` | Show request duration and progress of long-running operations, respectively.
`--allocator-info`; `--compatibility-info` | Print memory allocator or build compatibility information and exit.
