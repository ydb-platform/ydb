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

Specify the absolute database path (`--tenant /Root/testdb`) and the node’s own Interconnect port (`--ic-port 19002`). To obtain a node ID from [NodeBroker](../../concepts/glossary.md#node-broker), the dynamic node connects to a static node over gRPC.

Choose how to specify the addresses of the static nodes for registration:

- **List addresses explicitly**. Specify a host and port, for example, `--node-broker grpcs://ydb-node-zone-a.local:2135`. Repeat `--node-broker` for each additional address.
- **Use the hosts in the YAML configuration**. If all static nodes use the same gRPC port, set `--node-broker-port` to that port. The dynamic node appends the port to each hostname in the [`hosts`](../configuration/hosts.md) section. For a TLS connection on port `2135`, use `--node-broker-port 2135 --node-broker-use-tls true`.

If you specify both `--node-broker` and `--node-broker-port`, the server uses only the addresses from `--node-broker`.

Option | Description
--- | ---
`--yaml-config PATH` | Path to the YAML file with startup settings. Both the V1 and V2 examples use this file.
`--bridge-pile-name NAME` | Name of the [pile](../../concepts/glossary.md#pile) that the node belongs to in [bridge mode](../../devops/deployment-options/manual/bridge-management.md#add-pile).

## Network options {#server-network}

The `--tcp` option lets other cluster nodes connect to this node over TCP using Interconnect. Use `--ic-port` to set the port for these connections. The YAML configurations in the [deployment examples](#example) already enable TCP for Interconnect. The `--tcp` option does not affect gRPC client connections.

Option | Purpose | If omitted
--- | --- | ---
`--ic-port PORT` | Interconnect port. | Required with `--node static` and when registering a dynamic node. For a static node, the port must match `hosts[].port` (defaults to `19001` in YAML).
`--grpc-port PORT` | gRPC client connections without TLS. | Uses `grpc_config.port`. If the YAML lists multiple hosts and has no `grpc_config` section, the port defaults to `2135`.
`--grpcs-port PORT` | gRPC client connections with [TLS](#tls). | Uses `grpc_config.ssl_port`. If no port is set, the node does not accept gRPC connections over TLS.
`--mon-address ADDR`; `--mon-port PORT` | Address and port of the monitoring HTTP server. | Uses `monitoring_config`. If no port is set, the monitoring HTTP server does not start.
`--kafka-port PORT` | Enables the Kafka proxy and sets its port. | The proxy is disabled by default. If enabled in YAML without an explicit port, it uses `9092`.

If clients connect to a different address, specify the address that the discovery service advertises. These options do not change the address or ports on which the node listens:

- `--grpc-public-host HOST`: hostname. Defaults to `grpc_config.host` or, if that value is empty or `[::]`, the node’s fully qualified domain name.
- `--grpc-public-port PORT` and `--grpcs-public-port PORT`: ports without and with TLS, respectively. If the configuration does not specify separate public ports, the discovery service advertises the actual gRPC ports.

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
