# Database attributes

Use `admin database attribute` to view, set, or delete database attributes. Each attribute has a name and a string value. You can use `attr` as an alias for `attribute`.

Specify the [connection parameters](../connect.md) explicitly or use `-p` to select a [profile](../profile/index.md). By default, the command targets the database specified by `-d` or the selected profile. To target a different database or connect without `-d`, specify the absolute path with `--database-path PATH`. Use `--timeout DURATION` to set the operation timeout, for example `30s`.

The `set` and `delete` commands prompt for confirmation before making changes. To skip the prompt, use the [global option](global-options.md) `-y` (`--assume-yes`).

## View attributes {#get}

The `get` command (alias: `list`) prints all attributes, one per line, in the format `name: value`. If the database has no attributes, the output is empty.

```bash
{{ ydb-cli }} [global options...] admin database attribute get [--database-path PATH] [--timeout DURATION]
```

## Set attributes {#set}

The `set` command adds new attributes and updates existing ones. Pass one or more space-separated `NAME=VALUE` pairs. Each pair must contain exactly one `=` sign. The command trims leading and trailing whitespace from each value and rejects empty values. If a name occurs more than once, the last value takes precedence.

```bash
{{ ydb-cli }} [global options...] admin database attribute set [--database-path PATH] [--timeout DURATION] NAME=VALUE [NAME=VALUE ...]
```

## Delete attributes {#delete}

The `delete` command (aliases: `del`, `remove`, `rm`) deletes one or more attributes. Pass the names separated by spaces, without values.

```bash
{{ ydb-cli }} [global options...] admin database attribute delete [--database-path PATH] [--timeout DURATION] NAME [NAME ...]
```

## Example {#example}

The `/Root/test` database initially has no attributes. Set `stage` to `test` and list the attributes.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test -y admin database attribute set stage=test
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test admin database attribute get
```

```text
stage: test
```

Delete the attribute and list the attributes again. Neither command produces output because the database no longer has any attributes.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test -y admin database attribute delete stage
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test admin database attribute get
```
