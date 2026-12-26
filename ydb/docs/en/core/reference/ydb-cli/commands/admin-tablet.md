# Managing tablets

Use `admin tablet` to run a MiniKQL program against a [tablet's local database](../../../concepts/glossary.md#local-database) or restart a [tablet](../../../concepts/glossary.md#tablet). Both commands take a [tablet ID](../../../concepts/glossary.md#tabletid) (`TABLET_ID`), a positive integer.

{% include [experimental-commands](_includes/experimental-commands.md) %}

Both commands, including `execute` with `--dry-run`, require [cluster administrator privileges](../../configuration/security_config.md#security-access-levels). If `security_config.administration_allowed_sids` is not empty, it must include the SID of the user or one of their groups.

Specify [connection parameters](../connect.md) explicitly or select a profile with `-p`. The database path (`-d`) is optional. Use `--timeout DURATION` to set the client timeout, for example `5s`. A value without a unit is in milliseconds.

{% note warning %}

A MiniKQL program can change the tablet's internal state. Restarting a tablet can temporarily interrupt its operation. The CLI asks for confirmation. The [global option](global-options.md) `-y` (`--assume-yes`) skips the prompt.

{% endnote %}

## Running a MiniKQL program {#execute}

```bash
{{ ydb-cli }} [global options...] admin tablet execute TABLET_ID (--program TEXT | --file PATH) [--dry-run] [--timeout DURATION]
```

Supply the program in one of two ways:

- `--program TEXT` takes the program text on the command line.
- `--file PATH` reads the program text from a file.

With `--dry-run`, the server compiles the program without running it. Otherwise, the CLI prints the result as JSON if the program returns a value.

For example, save the following program for the root [SchemeShard](../../../concepts/glossary.md#scheme-shard) in `read-path.mkql`. It reads the `Id` and `Name` columns of the row with key `1` in the local `Paths` table and returns them in the `row` field:

```text
(
    (let key '('('Id (Uint64 '1))))
    (let select '('Id 'Name))
    (return (AsList
        (SetResult 'row (SelectRow 'Paths key select))
    ))
)
```

In this test cluster, the root SchemeShard has ID `72057594046644480`. Check the program, then run it:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin tablet execute 72057594046644480 --file read-path.mkql --dry-run
{{ ydb-cli }} -e grpc://localhost:2136 admin tablet execute 72057594046644480 --file read-path.mkql
```

## Restarting a tablet {#restart}

The command requests a restart of the specified tablet. On success, the CLI produces no output.

```bash
{{ ydb-cli }} [global options...] admin tablet restart TABLET_ID [--timeout DURATION]
```

For example, to restart tablet `72057594046678944` in a test cluster, run:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin tablet restart 72057594046678944
```
