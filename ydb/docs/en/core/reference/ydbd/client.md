# ydbd client

The embedded `ydbd client` lets you run [{{ ydb-short-name }} CLI commands](../ydb-cli/commands.md) without installing a separate client.

In the examples from the {{ ydb-short-name }} CLI help, replace `ydb` with `ydbd client`. Specify [global client options](../ydb-cli/commands/global-options.md) immediately after `ydbd client`.

```bash
ydbd client [global options] <command> [command options]
```

- `[global options]` specify [connection and authentication settings](../ydb-cli/connect.md). For example, `-e` (`--endpoint`) specifies the address, `-d` (`--database`) specifies the database, and `-p` (`--profile`) selects a {{ ydb-short-name }} CLI profile.
- `<command>` specifies a command with its subcommands, such as [`scheme ls`](../ydb-cli/commands/scheme-ls.md).
- `[command options]` include options and arguments for the selected command.

If no subcommand is specified, `ydbd client` starts an interactive session. Run `ydbd client --help` to display help for the embedded client.

The embedded client ships with the server and does not check for updates. It does not include the `version` and `update` commands. The `config completion` command for setting up shell autocompletion is available only in the standalone `ydb` client.

For example, for the `/Root/test` database at `grpc://localhost:2136`, the command below lists the contents of the [`shop` directory](../ydb-cli/commands/scheme-cp.md#examples). The `-1` option prints one name per line.

```bash
ydbd client -e grpc://localhost:2136 -d /Root/test scheme ls -1 shop
```

```text
orders
```
