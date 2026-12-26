# admin cluster bridge set-s3-keys

{% include [feature_enterprise.md](../../../../_includes/feature_enterprise.md) %}

This command sets or rotates S3 credentials for a backup [pile](../../../../concepts/glossary.md#pile) in [bridge mode](../../../../concepts/bridge.md).

{% include [experimental-command](../_includes/experimental-command.md) %}

{% include [danger-warning](../_includes/danger-warning.md) %}

```bash
{{ ydb-cli }} [global options] -y admin cluster bridge set-s3-keys --pile <name> --from-stdin
```

The command reads credentials from standard input, so it requires the [global option](../global-options.md) `-y` (`--assume-yes`) to confirm the operation.

| Required command option | Description |
| --- | --- |
| `--pile <name>` | Name of the backup pile. |
| `--from-stdin` | Read JSON from standard input. Redirect a file or pipe the data to the command. Interactive input is not supported. |

The JSON object must contain exactly two fields: `access_key` and `secret_key`. Both values must be nonempty strings.
