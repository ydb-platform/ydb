# Copying schema objects

The `scheme cp` command (alias: `scheme copy`) copies a row table or a directory of row tables within the same database. It leaves the source objects unchanged.

```bash
{{ ydb-cli }} [global options] scheme cp [options] <source> <destination>
```

Specify [connection options](../connect.md) before `scheme`. Both paths can be absolute or relative to the database root. Neither path can contain a `..` component.

| Argument | Description |
| --- | --- |
| `<source>` | Path to a row table or directory. A directory requires `-r`. |
| `<destination>` | A new path or an existing directory. If you specify an existing directory, the copy keeps the source name. For example, copying `shop/orders` into an existing `archive` directory creates `archive/orders`. |

The parent directory of the copy must exist. The command does not overwrite existing objects or copy a directory into itself.

## Options {#options}

| Option | Description |
| --- | --- |
| `-r`, `--recursive` | Copy a directory and the row tables directly inside it. The directory can be empty. This version does not support nested directories. |
| `--best-effort` | When copying a directory, skip unsupported objects, including nested directories. The command writes their paths to standard error and returns a nonzero exit code if it skips any objects. |
| `--timeout DURATION` | Timeout for each server request, for example, `30s` or `1m`. A number without a unit specifies milliseconds. |

By default, the command checks the directory contents before copying. If it finds an unsupported object, it fails without creating the destination directory.

A table copy error stops the command even with `--best-effort`. Objects already created remain in place because the command copies each table in a separate request. To copy multiple tables in a single transaction, use [`tools copy`](../tools-copy.md).

## Examples {#examples}

The examples use a test database named `/Root/test` at `grpc://localhost:2136`. Create a [directory](dir.md#mkdir) and an empty table using [`sql`](../sql.md):

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test scheme mkdir shop
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test sql -s 'CREATE TABLE `shop/orders` (id Uint64 NOT NULL, PRIMARY KEY (id));'
```

### Copy a directory {#directory}

Copy `shop` to a new directory named `archive`:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test scheme cp -r shop archive
```

```text
Created directory: /Root/test/archive
Copied: /Root/test/shop/orders -> /Root/test/archive/orders
```

### Copy a single table {#table}

Copy the table under a different name:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test scheme cp shop/orders shop/old_orders
```

```text
Copied: /Root/test/shop/orders -> /Root/test/shop/old_orders
```

Use [`scheme ls`](scheme-ls.md) to check the directory. The `-1` option prints one name per line:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test scheme ls -1 shop
```

```text
old_orders
orders
```

### Skipping a topic when copying a directory {#best-effort}

This example starts with only the `orders` table in `shop`. If you already copied it to `old_orders`, [remove the copy](scheme-rm.md#example) first. Add a [topic](../topic-create.md) to `shop` and copy the directory with `--best-effort`. The last command prints the exit code of `scheme cp`.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test topic create shop/events
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test scheme cp -r --best-effort shop partial
echo $?
```

The command copied the table but returned exit code `1` because it skipped the topic:

```text
Skipped: /Root/test/shop/events (Topic is not supported)
Created directory: /Root/test/partial
Copied: /Root/test/shop/orders -> /Root/test/partial/orders
1
```
