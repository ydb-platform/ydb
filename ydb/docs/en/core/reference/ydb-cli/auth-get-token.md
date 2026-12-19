# Getting an authentication token

The `auth get-token` command prints the token for the [authentication method](connect.md) configured through command-line options, environment variables, or a connection profile.

```bash
{{ ydb-cli }} [global options] auth get-token [options]
```

Specify [global options](commands/global-options.md) before `auth` and [command options](#options) after `get-token`. The command does not accept positional arguments.

## Options {#options}

| Option | Description |
| --- | --- |
| `-f`, `--force` | Print the token without asking for confirmation. |
| `--timeout DURATION` | The CLI accepts this common option but does not pass the timeout to the authentication provider. |

## Examples {#examples}

{% include [ydb-cli-profile](../../_includes/ydb-cli-profile.md) %}

### Getting a token with confirmation {#with-prompt}

By default, the command asks for confirmation before printing the token to standard output. The default answer is no.

```bash
{{ ydb-cli }} -p quickstart auth get-token
```

### Getting a token without confirmation {#without-prompt}

Use `--force` to skip the prompt. The token is sensitive. Do not send the output to logs or share it.

```bash
{{ ydb-cli }} -p quickstart auth get-token --force
```

If no authentication information is available, the command prints `No authentication provided` to standard error and exits with a nonzero status.
