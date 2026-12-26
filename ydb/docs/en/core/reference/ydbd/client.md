# ydbd client

The embedded `ydbd client` runs [{{ ydb-short-name }} CLI commands](../ydb-cli/commands.md) without a separate client installation.

In the {{ ydb-short-name }} CLI examples, replace `ydb` with `ydbd client`. Specify [global client options](../ydb-cli/commands/global-options.md) immediately after `ydbd client`.

```bash
ydbd client [global options] <command> [command options]
```

- `[global options]` specify [connection and authentication settings](../ydb-cli/connect.md). For example, `-e` (`--endpoint`) specifies the address, `-d` (`--database`) specifies the database, and `-p` (`--profile`) selects a {{ ydb-short-name }} CLI profile.
- `<command>` specifies a command and its subcommands, such as [`scheme ls`](../ydb-cli/commands/scheme-ls.md).
- `[command options]` include options and arguments for the selected command.

Without a command, `ydbd client` starts an interactive session. Run `ydbd client --help` for help on the embedded client.

The client ships with the server and does not check for updates. It does not include `version`, `update`, or the `config completion` command for setting up shell completion.

For example, the following command lists the contents of the [`shop` directory](../ydb-cli/commands/scheme-cp.md#examples) in the `/Root/test` database at `grpc://localhost:2136`. The `-1` option prints one name per line.

```bash
ydbd client -e grpc://localhost:2136 -d /Root/test scheme ls -1 shop
```

```text
orders
```
