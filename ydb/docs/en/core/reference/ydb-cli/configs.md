## Managing  {{ ydb-short-name }} configuration

{% note info %}

Before YDB CLI 2.20.0, the `{{ ydb-cli }} admin cluster config` commands had the following format: `{{ ydb-cli }} admin config`.

{% endnote %}

This section contains commands for managing the {{ ydb-short-name }} [cluster configuration](../../devops/configuration-management/configuration-v1/config-overview.md).

- Apply the `dynconfig.yaml` configuration to the cluster:

    ```bash
    {{ ydb-cli }} admin cluster config replace -f dynconfig.yaml
    ```

- Check if it is possible to apply the configuration dynconfig.yaml to the cluster (check all validators, the configuration version in the yaml file must be 1 higher than the cluster configuration version, the cluster name must match):

    ```bash
    {{ ydb-cli }} admin cluster config replace -f dynconfig.yaml --dry-run
    ```

- Apply the `dynconfig.yaml` configuration to the cluster, ignoring version and cluster checks (the version and cluster values will be overwritten with correct values):

    ```bash
    {{ ydb-cli }} admin cluster config replace -f dynconfig.yaml --force
    ```

- Fetch the main cluster configuration:

    ```bash
    {{ ydb-cli }} admin cluster config fetch
    ```

- Generate all possible final configurations for `dynconfig.yaml`:

    ```bash
    {{ ydb-cli }} admin cluster config resolve --all -f dynconfig.yaml
    ```

- Generate the final configuration for `dynconfig.yaml` with the `tenant=/Root/test` and `canary=true` labels:

    ```bash
    {{ ydb-cli }} admin cluster config resolve -f dynconfig.yaml --label tenant=/Root/test --label canary=true
    ```

- Generate the final configuration for `dynconfig.yaml` for labels from node 100:

    ```bash
    {{ ydb-cli }} admin cluster config resolve -f dynconfig.yaml --node-id 100
    ```

    The `--node-id` option requires the `enable_get_node_labels` flag on the server. The flag is off by default. To specify labels manually, use `--label` without `--node-id`. With `--node-id`, the command ignores all labels supplied with `--label`. [Check availability](../configuration/feature_flags.md#check-availability).

- Generate a dynamic configuration file, based on a static configuration on the cluster:

    ```bash
    {{ ydb-cli }} admin cluster config generate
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

- Fetch all temporary configurations from the cluster:

    ```bash
    {{ ydb-cli }} admin volatile-config fetch --all --output-directory <dir>
    ```

- Fetch the temporary configuration with id 1 from the cluster:

    ```bash
    {{ ydb-cli }} admin volatile-config fetch --id 1
    ```

- Apply the `volatile.yaml` temporary configuration to the cluster:

    ```bash
    {{ ydb-cli }} admin volatile-config add -f volatile.yaml
    ```

- Delete temporary configurations with ids 1 and 3 on the cluster:

    ```bash
    {{ ydb-cli }} admin volatile-config drop --id 1 --id 3
    ```

- Delete all temporary configurations on the cluster:

    ```bash
    {{ ydb-cli }} admin volatile-config drop --all
    ```

## Parameters

* `-f, --filename <filename.yaml>` — read input from a file, `-` for STDIN. For commands that accept multiple files (e.g., resolve), you can specify it multiple times, the file type will be determined by the metadata field
* `--output-directory <dir>` — dump/resolve files to a directory
* `--strip-metadata` — remove the metadata field from the output
* `--all` — extends the output of commands to the entire configuration (see advanced configuration)
* `--allow-unknown-fields` — allows ignoring unknown fields in the configuration

## Scenarios

### Update the main cluster configuration

```bash
# Fetch the cluster configuration
{{ ydb-cli }} admin cluster config fetch > dynconfig.yaml
# Edit the configuration with your favorite editor
vim dynconfig.yaml
# Apply the configuration dynconfig.yaml to the cluster
{{ ydb-cli }} admin cluster config replace -f dynconfig.yaml
```

Similarly, in one line:

```bash
{{ ydb-cli }} admin cluster config fetch | yq '.config.actor_system_config.scheduler.resolution = 128' | {{ ydb-cli }} admin cluster config replace -f -
```

Command output:

```text
OK
```

### View the configuration for a specific set of labels

```bash
{{ ydb-cli }} admin cluster config resolve --from-cluster --label tenant=/Root/db1 --label canary=true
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
{{ ydb-cli }} admin cluster config resolve --from-cluster --node-id <node_id>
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

### Save all configurations locally

```bash
{{ ydb-cli }} admin cluster config fetch --all --output-directory <configs_dir>
ls <configs_dir>
```

Command output:

```text
dynconfig.yaml volatile_1.yaml volatile_3.yaml
```

### View all configurations locally

```bash
{{ ydb-cli }} admin cluster config fetch --all
```

Command output:

```yaml
---
metadata:
  kind: main
  cluster: unknown
  version: 1
config:
  actor_system_config:
    use_auto_config: true
    node_type: COMPUTE
    cpu_count: 4
allowed_labels: {}
selector_config: []
---
metadata:
  kind: volatile
  cluster: unknown
  version: 1
  id: 1
# some comment example
selectors:
- description: test
  selector:
    tenant: /Root/db1
  config:
    actor_system_config: !inherit
      use_auto_config: true
      cpu_count: 12
```

### View the final configuration for a specific node from the locally saved original configuration

Even for a local configuration, `--node-id` fetches labels from the server. The `--node-id` option requires the `enable_get_node_labels` flag on the server. The flag is off by default. You can specify labels manually with `--label`. [Check availability](../configuration/feature_flags.md#check-availability).

```bash
{{ ydb-cli }} admin cluster config resolve --directory <configs_dir> --node-id <node_id>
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
