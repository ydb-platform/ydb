## Managing {{ ydb-short-name }} configuration

{% note info %}

Before YDB CLI 2.20.0, the `{{ ydb-cli }} admin cluster config` commands had the following format: `{{ ydb-cli }} admin config`.

{% endnote %}

This section contains commands for managing the {{ ydb-short-name }} [cluster configuration](../../devops/configuration-management/configuration-v1/config-overview.md).

{% include [experimental-config](commands/_includes/experimental-config.md) %}

In these examples, the `cluster` [profile](profile/index.md) connects to the root domain `/Root`.

- Apply the `dynconfig.yaml` configuration to the cluster:

    ```bash
    {{ ydb-cli }} -p cluster admin cluster config replace -f dynconfig.yaml
    ```

- Check if it is possible to apply the configuration dynconfig.yaml to the cluster (check all validators, the configuration version in the yaml file must be 1 higher than the cluster configuration version, the cluster name must match):

    ```bash
    {{ ydb-cli }} -p cluster admin cluster config replace -f dynconfig.yaml --dry-run
    ```

- Apply the `dynconfig.yaml` configuration to the cluster, ignoring version and cluster checks (the version and cluster values will be overwritten with correct values):

    ```bash
    {{ ydb-cli }} -p cluster admin cluster config replace -f dynconfig.yaml --force
    ```

- Fetch the main cluster configuration:

    ```bash
    {{ ydb-cli }} -p cluster admin cluster config fetch
    ```

- Generate all possible final configurations for `dynconfig.yaml`:

    ```bash
    {{ ydb-cli }} -p cluster admin cluster config resolve --all -f dynconfig.yaml
    ```

- Generate the final configuration for `dynconfig.yaml` with the `tenant=/Root/test` and `canary=true` labels:

    ```bash
    {{ ydb-cli }} -p cluster admin cluster config resolve -f dynconfig.yaml --label tenant=/Root/test --label canary=true
    ```

- Generate the final configuration for `dynconfig.yaml` for labels from node 100:

    ```bash
    {{ ydb-cli }} -p cluster admin cluster config resolve -f dynconfig.yaml --node-id 100
    ```

    The `--node-id` option requires the `enable_get_node_labels` flag on the server. The flag is off by default. To specify labels manually, use `--label` without `--node-id`. With `--node-id`, the command ignores all labels supplied with `--label`. [Check availability](../configuration/feature_flags.md#check-availability).

- Generate a dynamic configuration file, based on a static configuration on the cluster:

    ```bash
    {{ ydb-cli }} -p cluster admin cluster config generate
    ```

- Initialize a directory with the configuration, using the path to the configuration file:

    ```bash
    {{ ydb-cli }} admin node config init --config-dir <path_to_directory> --from-config <path_to_configuration_file>
    ```

- Initialize a directory with the configuration, using the configuration from the cluster:

    ```bash
    {{ ydb-cli }} admin node config init --config-dir <path_to_directory> --seed-node <cluster_node_endpoint>
    ```

## Managing temporary configuration

This section contains commands for managing [temporary configurations](../../devops/configuration-management/configuration-v1/dynamic-config-volatile-config.md).

{% include [experimental-commands](commands/_includes/experimental-commands.md) %}

- Fetch all temporary configurations from the cluster:

    ```bash
    {{ ydb-cli }} -p cluster admin volatile-config fetch --all --output-directory <dir>
    ```

- Fetch the temporary configuration with id 1 from the cluster:

    ```bash
    {{ ydb-cli }} -p cluster admin volatile-config fetch --id 1
    ```

- Apply the `volatile.yaml` temporary configuration to the cluster:

    ```bash
    {{ ydb-cli }} -p cluster admin volatile-config add -f volatile.yaml
    ```

- Delete temporary configurations with ids 1 and 3 on the cluster:

    ```bash
    {{ ydb-cli }} -p cluster admin volatile-config drop --id 1 --id 3
    ```

- Delete all temporary configurations on the cluster:

    ```bash
    {{ ydb-cli }} -p cluster admin volatile-config drop --all
    ```

## Parameters

- `-f`, `--filename FILE`: read a configuration file. For `replace`, use `-` to read from standard input.
- `--directory DIR`: for `resolve`, read the main configuration from `dynconfig.yaml` and volatile configurations from `volatile_*.yaml` in the same directory.
- `--output-directory DIR`: save the output to the specified directory.
- `--strip-metadata`: omit the `metadata` field from the output.
- `--all`: resolve all label combinations in `config resolve`, or select all volatile configurations in `volatile-config fetch` or `drop`.
- `--allow-unknown-fields`: allow unknown fields in the configuration.

## Scenarios

### Update the main cluster configuration

```bash
# Fetch the cluster configuration
{{ ydb-cli }} -p cluster admin cluster config fetch > dynconfig.yaml
# Edit the configuration with your favorite editor
vim dynconfig.yaml
# Apply the configuration dynconfig.yaml to the cluster
{{ ydb-cli }} -p cluster admin cluster config replace -f dynconfig.yaml
```

Example output of `replace` without warnings:

```text
Status: SUCCESS
```

To verify the saved values, fetch the cluster configuration again and check the settings you changed:

```bash
{{ ydb-cli }} -p cluster admin cluster config fetch
```

### View the configuration for a specific set of labels

```bash
{{ ydb-cli }} -p cluster admin cluster config resolve --from-cluster --label tenant=/Root/db1 --label canary=true
```

Command output:

```yaml
---
label_sets:
- dynamic:
    type: COMMON
    value: true
config:
  actor_system_config:
    use_auto_config: true
    node_type: COMPUTE
    cpu_count: 4
```

### View the configuration for a specific node

The `--node-id` option requires the `enable_get_node_labels` flag on the server. The flag is off by default. You can specify labels manually with `--label`. [Check availability](../configuration/feature_flags.md#check-availability).

```bash
{{ ydb-cli }} -p cluster admin cluster config resolve --from-cluster --node-id <node_id>
```

Command output:

```yaml
---
label_sets:
- dynamic:
    type: COMMON
    value: true
config:
  actor_system_config:
    use_auto_config: true
    node_type: COMPUTE
    cpu_count: 4
```

### Save the main and volatile configurations locally

For a V1 configuration, save the main configuration to `dynconfig.yaml` and the volatile configurations to separate files in the same directory:

```bash
mkdir -p configs
{{ ydb-cli }} -p cluster admin cluster config fetch > configs/dynconfig.yaml
{{ ydb-cli }} -p cluster admin volatile-config fetch --all --output-directory configs
ls configs
```

Example output for a volatile configuration with version `1` and ID `1`:

```text
dynconfig.yaml  volatile_1_1.yaml
```

### View the final configuration for a specific node from the locally saved original configuration

Even for a local configuration, `--node-id` fetches labels from the server. The `--node-id` option requires the `enable_get_node_labels` flag on the server. The flag is off by default. You can specify labels manually with `--label`. [Check availability](../configuration/feature_flags.md#check-availability).

```bash
{{ ydb-cli }} -p cluster admin cluster config resolve --directory configs --node-id 100
```

Command output:

```yaml
---
label_sets:
- dynamic:
    type: COMMON
    value: true
config:
  actor_system_config:
    use_auto_config: true
    node_type: COMPUTE
    cpu_count: 4
```
