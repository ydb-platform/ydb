# ydbd server

The `ydbd server` command starts a single [{{ ydb-short-name }} node](../../concepts/glossary.md#node). Startup options depend on the node type and [configuration version](../../devops/configuration-management/compare-configs.md).

## Start a static node {#example}

This example uses the files from the [V2 cluster deployment instructions](../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v2.md#start-storage). Run the command as the `ydb` user on a server with the configuration file and certificates in place:

```bash
export LD_LIBRARY_PATH=/opt/ydb/lib
/opt/ydb/bin/ydbd server --log-level 3 --syslog --tcp --yaml-config /opt/ydb/cfg/config.yaml --grpcs-port 2135 --ic-port 19001 --mon-port 8765 --mon-cert /opt/ydb/certs/web.pem --node static
```

## Node and configuration {#server-node}

Specify `--node` for a static node. With `--node static`, also specify `--ic-port`. For a dynamic database node, specify `--tenant`, `--ic-port`, and either `--node-broker` or `--node-broker-port`. Run `ydbd server --help` for options available in your build.

Option | Description
--- | ---
`--yaml-config PATH` | Path to the YAML configuration file.
`--config-dir PATH` | Directory for storing and reading node configuration.
`--seed-nodes PATH` | File listing cluster seed nodes.
`--cluster-name NAME`; `--label KEY=VALUE` | Cluster name and node label, respectively.
`-n`, `--node ID` | Numeric [static node](../../concepts/glossary.md#static-node) ID or `static` to detect the ID using the configuration and `--ic-port`.
`--node-broker ADDR` | [NodeBroker](../../concepts/glossary.md#node-broker) address for [dynamic node](../../concepts/glossary.md#dynamic) registration. Repeat to specify multiple addresses.
`--node-broker-port PORT`; `--node-broker-use-tls BOOL` | Port and TLS setting for NodeBroker when using hosts from the cluster configuration.
`--tenant PATH` | Absolute path of the database served by the node.
`--node-address ADDR`; `--node-host NAME`; `--node-resolve-host NAME`; `--node-domain NAME` | Address, hostname, name to resolve, and registration domain of the dynamic node.
`--data-center NAME`; `--module NAME`; `--rack NAME`; `--body NUM` | Dynamic node location: data center, module, rack, and chassis.
`--node-kind NAME`; `--node-type NAME` | Set of services to start (`ydb` or `yq`) and node type.
`--tiny-mode` | Run the node with a reduced set of services.
`--workload NAME` | Workload type: `hybrid`, `analytical`, or `operational`.
`--udf PATH`; `--udfs-dir PATH` | User-defined function library or directory of such libraries.
`--bridge-pile-name NAME` | [Pile](../../concepts/glossary.md#pile) name in bridge mode.

Changing the primary [pile](../../concepts/glossary.md#pile) when a static storage node starts in [bridge mode](../../devops/deployment-options/manual/bridge-management.md) requires all four options:

Option | Description
--- | ---
`--bridge-failover-pile NAME` | Previous primary pile. It must be stopped or fenced before failover.
`--bridge-failover-new-primary NAME` | New primary pile in the `SYNCHRONIZED` state in the specified generation. Before the first attempt, make sure the static storage node you start belongs to this pile.
`--bridge-failover-expected-generation NUM` | Latest committed cluster state generation. Verify the generation and the new primary pile's state independently because the node's local information may be stale.
`--bridge-failover-attempt-file PATH` | Absolute path to a new marker file in a trusted directory on persistent storage. The file prevents repeated attempts. After the attempt, keep the file and remove all four options.

## Network options {#server-network}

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

## Logging and diagnostics {#server-logs}

To configure logging in YAML, use the [`log_config`](../configuration/log_config.md) section.

Option | Description
--- | ---
`--log-level NUM` | [Log level](../configuration/log_config.md#log-levels).
`--log-format NAME` | Log format: `full` (default), `short`, or `json`.
`--log-sampling-level NUM`; `--log-sampling-rate N` | For levels above `--log-level` and up to and including `--log-sampling-level`, the server logs one message in `N` on average. If `N = 0`, it skips all messages in this range.
`--syslog`; `--syslog-service-tag NAME` | Send logs to syslog instead of stderr and specify the service tag.
`--log-file-name PATH` | Log output file.
`--log-file PATH`; `--audit-file PATH` | Log and audit configuration files, respectively.
`--breakpad-minidumps-path PATH`; `--breakpad-minidumps-script SCRIPT` | [Minidump](../../devops/observability/minidumps.md) directory and processing script.
