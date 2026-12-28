# ydbd server

The `ydbd server` command starts a single [{{ ydb-short-name }} node](../../concepts/glossary.md#node). Startup options depend on the node type.

- A [static node](../../concepts/glossary.md#static-node) is listed in the cluster configuration in advance. It typically acts as a [storage node](../../concepts/glossary.md#storage-node) but can also serve a database.
- A [dynamic node](../../concepts/glossary.md#dynamic) registers with a running cluster and serves the database specified at startup.

## Startup examples {#example}

Choose the instructions for your [cluster configuration version](../../devops/configuration-management/compare-configs.md). Each guide shows how to start nodes manually and with systemd.

Configuration | Static node | Dynamic node | Verification
--- | --- | --- | ---
V1 | [Start with `--yaml-config`](../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v1.md#start-storage) | [Start a database node](../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v1.md#start-dynnode) | [Test the database](../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v1.md#try-first-db)
V2 | [Start with `--config-dir`](../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v2.md#start-storage) | [Start a database node](../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v2.md#start-dynnode) | [Test the database](../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v2.md#try-first-db)

In these examples, the dynamic node connects to static nodes on port `2135` to register (`--node-broker`) and accepts client connections on port `2136` (`--grpcs-port`).

## Common startup options {#server-node}

Run `ydbd server --help` to see the options available in your build.

### Static node {#static}

Specify the numeric node ID with `--node` or use `--node static`. With `--node static`, the server looks up the node ID in the cluster configuration by matching the hostname and the [Interconnect](../../concepts/glossary.md#actor-system-interconnect) port specified by `--ic-port`.

Option | Description
--- | ---
`--yaml-config PATH` | For V1, specify the path to the local YAML configuration file.
`--config-dir PATH` | For V2, specify the directory where the node saves its current configuration and reads it on restart.

### Dynamic node {#dynamic}

To start a database node, specify `--tenant`, `--ic-port`, and either `--node-broker` or `--node-broker-port`. [NodeBroker](../../concepts/glossary.md#node-broker) assigns the node ID during registration.

Option | Description
--- | ---
`--tenant PATH` | Absolute database path, for example, `/Root/testdb`.
`--node-broker ADDR` | Static node address, for example, `grpcs://ydb-node-zone-a.local:2135`. Repeat this option to specify multiple addresses.
`--node-broker-port PORT` | Shared port for hosts listed in the cluster configuration. Use this instead of listing individual addresses. To connect over TLS, add `--node-broker-use-tls true`.
`--yaml-config PATH` | Path to the YAML file with startup settings. Both the V1 and V2 examples use this file.
`--bridge-pile-name NAME` | Name of the [pile](../../concepts/glossary.md#pile) that the node belongs to in [bridge mode](../../devops/deployment-options/manual/bridge-management.md#add-pile).

## Network options {#server-network}

Option | Description
--- | ---
`--ic-port PORT` | Interconnect port for node-to-node communication.
`--tcp` | Enables TCP for node-to-node communication.
`--grpc-port PORT`; `--grpcs-port PORT` | Ports for gRPC client connections without and with TLS, respectively.
`--grpc-public-host HOST`; `--grpc-public-port PORT`; `--grpcs-public-port PORT` | Hostname and gRPC ports advertised to clients by the discovery service.
`--mon-address ADDR`; `--mon-port PORT` | Monitoring HTTP server address and port.
`--kafka-port PORT` | Kafka proxy port.

### TLS certificates {#tls}

Specify the paths to the certificate and key files. [Dynamic node authentication](../../devops/concepts/node-authorization.md) uses the gRPC options.

Interface | Certificate | Private key | Certificate authority
--- | --- | --- | ---
Interconnect | `--ic-cert` (`--cert`) | `--ic-key` (`--key`) | `--ic-ca` (`--ca`)
gRPC | `--grpc-cert` | `--grpc-key` | `--grpc-ca`
Monitoring | `--mon-cert` | `--mon-key` | `--mon-ca`

## Logging and diagnostics {#server-logs}

To configure logging in YAML, use the [`log_config`](../configuration/log_config.md) section.

Option | Description
--- | ---
`--log-level NUM` | [Log level](../configuration/log_config.md#log-levels).
`--syslog`; `--syslog-service-tag NAME` | Send logs to syslog instead of stderr and specify the service tag.
`--breakpad-minidumps-path PATH`; `--breakpad-minidumps-script SCRIPT` | [Minidump](../../devops/observability/minidumps.md) directory and processing script.
