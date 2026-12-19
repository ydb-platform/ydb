# Command completion

The `config completion` command prints a Bash or Zsh completion script for {{ ydb-short-name }} CLI commands and options to standard output. It does not connect to a database or change your shell settings.

```bash
{{ ydb-cli }} [global options...] config completion [shell]
```

In addition to [global options](global-options.md), the command accepts one optional argument, `shell`: `bash` or `zsh`. If you omit the argument, {{ ydb-short-name }} CLI detects the shell using the `SHELL` environment variable. If it cannot detect a supported shell, the command prints usage guidance and exits with an error.

## Examples {#examples}

Save the Bash script to `ydb-completion.bash` in the current directory:

```bash
{{ ydb-cli }} config completion bash > ydb-completion.bash
```

Check the first line of the Zsh script without saving it to a file. The `sed` command prints only the first line:

```bash
{{ ydb-cli }} config completion zsh | sed -n '1p'
```

Result:

```text
#compdef ydb
```
