# Removing schema objects

The `scheme rm` command removes an object by its path in the database. You do not need to specify the object type. By default, the command prompts for confirmation once, even when removing a single table.

```bash
{{ ydb-cli }} [global options] scheme rm [options] <path>
```

Specify [connection options](../connect.md) before `scheme`. The `<path>` argument accepts an absolute path or a path relative to the database root. For example, in the `/Root/test` database, `shop/orders` and `/Root/test/shop/orders` refer to the same object. You cannot use a `..` component, cross database boundaries, or remove the database itself.

## Options {#options}

| Option | Description |
| --- | --- |
| `-r`, `--recursive` | Remove a directory and its contents or a backup collection and all its snapshots. Required even for an empty directory. To remove a directory only if it is empty, use [`scheme rmdir`](dir.md#rmdir) without `-r`. |
| `-I` | Prompt once before removal. This is the default. |
| `-i` | Prompt before removing each object. The command removes objects one at a time. |
| `-f`, `--force` | Skip confirmation. Removal errors still stop the command. |
| `--in-flight N` | Limit recursive removal to `N` concurrent removals. Must be positive. The default is `16`. The `-i` option disables parallel removal. |
| `--timeout DURATION` | Timeout for each server request, for example, `30s` or `1m`. A number without a unit specifies milliseconds. |

If you answer `n`, press Enter without answering, or reach the end of standard input, the command skips removal. Declining removal is not an error, so exit code `0` does not guarantee that the object was removed. With `-i`, the command also preserves the parent directories of any skipped object.

## Object types {#types}

Supported objects include row and column tables, column stores, topics, views, external tables and data sources, coordination nodes, replications, transfers, streaming queries, secrets, resource pools, `SolomonVolume` volumes, directories, and backup collections.

Recursive removal uses separate requests. If a request fails, previously removed objects are not restored.

## Example {#example}

The `shop` directory contains the `orders` table and its [copy](scheme-cp.md#table), `old_orders`. List the contents with [`scheme ls`](scheme-ls.md), one name per line:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test scheme ls -1 shop
```

```text
old_orders
orders
```

Remove only the copy without prompting. The command prints nothing when it successfully removes a table:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test scheme rm -f shop/old_orders
```

Only the original table remains:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test scheme ls -1 shop
```

```text
orders
```
