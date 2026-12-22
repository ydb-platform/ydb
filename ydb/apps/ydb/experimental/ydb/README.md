# Experimental YDB CLI

This is an experimental build of the YDB command-line client that hosts
**experimental** commands. It is intended for YDB developers and early adopters
who need to validate functionality that is not yet ready to be exposed in the
official client ([`ydb/apps/ydb`](../..)).

The binary is **not** distributed as an official release artifact, has no
versioning guarantees, and its commands and flags may change or be removed at
any time without prior notice.

## Relationship with the official `ydb` client

| Aspect                      | `ydb/apps/ydb`                  | `ydb/apps/ydb/experimental/ydb`   |
|-----------------------------|---------------------------------|-----------------------------------|
| Audience                    | End users                       | YDB developers, contributors      |
| Distribution                | Official releases, packages     | Built locally from source         |
| Stability of commands       | Backwards-compatible guarantees | No guarantees                     |
| Experimental commands       | Hidden / unavailable            | Additional commands and features  |

The experimental client is built on top of the same client infrastructure as
the official `ydb` client ([`ydb/public/lib/ydb_cli`](../../../../public/lib/ydb_cli))
and adds the `experimental` (alias `exp`) command tree on top of it. The rest
of the behaviour (authentication options, profiles, output formats, etc.)
largely matches the official `ydb` client.

### Tablet channel reassignment

```bash
./ydb/apps/ydb/experimental/ydb/ydb -e grpc://localhost:2135 -d /Root/db \
  experimental reassign-tablets --storage-pool /Root/db:rot
```

The database selects the Hive; the storage pool and group filters select the
affected tablets. Use `ydb operation get <id>` to check progress and
`ydb operation cancel <id>` to stop scheduling new work. Run
`ydb experimental reassign-tablets --help` for all options.

### Deferred topic publication

Under `experimental topic`:

```bash
./ydb/apps/ydb/experimental/ydb/ydb experimental topic deferred-publication --help
./ydb/apps/ydb/experimental/ydb/ydb experimental topic write --help
```

Typical flow:

```bash
INT_ID=$(ydb experimental topic deferred-publication begin --ext-publication-id order-42)
echo "payload" | ydb experimental topic write /Root/my-topic --deferred-int-publication-id "$INT_ID"
ydb experimental topic deferred-publication publish --int-publication-id "$INT_ID"
```

Commands: `begin`, `publish`, `cancel`, `list`, `describe`.
`write` accepts `--deferred-int-publication-id` and optional `--deferred-ext-publication-id`.
Run `publish` / `cancel` only after `write` exits successfully; they do not wait
for in-flight writes from another process.

## Building

```bash
./ya make --build relwithdebinfo ydb/apps/ydb/experimental/ydb
```

The resulting binary is placed at `ydb/apps/ydb/experimental/ydb/ydb`.

## Running

The invocation mirrors the official `ydb` client, with additional commands
including the `experimental` command tree:

```bash
./ydb/apps/ydb/experimental/ydb/ydb experimental --help
```

### IMDb workload

The experimental client provides `workload imdb` with the 21-table IMDb schema,
file import with automatic column statistics collection, and all 113 Join Order
Benchmark queries:

```bash
./ydb/apps/ydb/experimental/ydb/ydb workload imdb --help
```

See the [IMDb workload documentation](../../../../library/workload/imdb/README.md)
for initialization, import, and benchmark commands.

### Scheme workload

Use `workload scheme` to stress SchemeShard by creating, altering and describing
tables and topics and listing directories.

```bash
./ydb/apps/ydb/experimental/ydb/ydb workload scheme run --help
```

See the [scheme workload documentation](../../../../library/workload/scheme/README.md)
for YAML configuration, command-line options and examples.

### Interactive transactions (draft)

In interactive mode (invoke the binary without a subcommand), the experimental
client supports multi-statement transactions over a Query service session.

Syntax (case-insensitive, trailing semicolon allowed):

```sql
-- Begin a transaction. Default mode: serializable-rw.
BEGIN [TRANSACTION] [<mode>]

-- Commit / rollback:
COMMIT [TRANSACTION]
ROLLBACK [TRANSACTION]
```

Supported `<mode>` values are the YDB-native mode names also accepted by
`ydb table query --tx-mode`. Only modes that the Query service can open via
`BeginTransaction` are listed here; `online-ro` and `stale-ro` are *not*
supported as interactive transaction modes (the server rejects open
transactions for them — they exist only as one-shot per-query tx modes).

| Mode                | YDB SDK equivalent                    | Notes                                         |
|---------------------|---------------------------------------|-----------------------------------------------|
| `serializable-rw`   | `TTxSettings::SerializableRW()`       | Default if no mode is specified.              |
| `snapshot-ro`       | `TTxSettings::SnapshotRO()`           |                                               |
| `snapshot-rw`       | `TTxSettings::SnapshotRW()`           | Requires `EnableSnapshotIsolationRW` on server. |
| `read-committed-rw` | `TTxSettings::ReadCommittedRW()`      | Requires server support (newer versions).     |

The PostgreSQL-style `ISOLATION LEVEL ...` wording is intentionally not
supported: we keep the YDB-native names from `--tx-mode` so that the user
always knows which YDB transaction mode is actually used.

While a transaction is open, the prompt is suffixed with `*` and the YDB
driver is kept alive between input lines. Exiting (`exit` / `quit` / Ctrl-D)
with an open transaction prints a warning and rolls it back implicitly.

This feature is **not** available in the official `ydb` client; it is
controlled by the `EnableInteractiveTransactions` client setting that is set
only by the experimental client.

## Adding a new experimental command

The recipe below describes the minimum set of steps required to introduce a
new command. The `experimental` command tree itself is defined in
[`commands/ydb_service_experimental.cpp`](commands/ydb_service_experimental.cpp);
that file is the single entry point for registering new commands.

### 1. Declare the command class

Choose a base class according to what the command needs:

| Base class            | Use when                                                                |
|-----------------------|-------------------------------------------------------------------------|
| `TClientCommand`      | The command does not need a YDB connection (e.g. local utility).        |
| `TYdbCommand`         | The command needs a YDB driver (most common case).                      |
| `TTableCommand`       | The command operates on tables via the Table service SDK.               |
| `TClientCommandTree`  | The command is a subtree that groups other commands.                    |

Add the declaration to
[`commands/ydb_service_experimental.h`](commands/ydb_service_experimental.h)
(or to a dedicated header if the command is large):

```cpp
class TCommandMyFeature : public TYdbCommand {
public:
    TCommandMyFeature();
    void Config(TConfig& config) override;
    void Parse(TConfig& config) override;
    int Run(TConfig& config) override;

private:
    TString InputFile;
    bool Force = false;
};
```

### 2. Implement the command

In the corresponding `.cpp` file inside `commands/`:

```cpp
TCommandMyFeature::TCommandMyFeature()
    : TYdbCommand("my-feature", {"mf"}, "Short, imperative description of the command")
{}

void TCommandMyFeature::Config(TConfig& config) {
    TYdbCommand::Config(config);

    config.Opts->AddLongOption('f', "file", "Path to the input file")
        .RequiredArgument("PATH").StoreResult(&InputFile);
    config.Opts->AddLongOption("force", "Proceed even if a conflict is detected")
        .NoArgument().StoreTrue(&Force);

    config.SetFreeArgsNum(0);
}

void TCommandMyFeature::Parse(TConfig& config) {
    TYdbCommand::Parse(config);

    if (InputFile.empty()) {
        throw TMisuseException() << "Option --file is required";
    }
}

int TCommandMyFeature::Run(TConfig& config) {
    auto driver = CreateDriver(config);
    // ... perform the operation ...
    return EXIT_SUCCESS;
}
```

### 3. Register the command

Add the command to the `experimental` command tree by appending an
`AddCommand` call to the constructor of `TCommandExperimental` in
[`commands/ydb_service_experimental.cpp`](commands/ydb_service_experimental.cpp):

```cpp
TCommandExperimental::TCommandExperimental()
    : TClientCommandTree("experimental", {"exp"}, "Experimental operations")
{
    // ... existing commands ...
    AddCommand(std::make_unique<TCommandMyFeature>());
}
```

### 4. Update the build description

If a new `.cpp` file was introduced, list it in
[`commands/ya.make`](commands/ya.make) under `SRCS`. If the command depends on
a library that is not already pulled in transitively, add it to `PEERDIR`.

### 5. Build and verify

```bash
./ya make --build relwithdebinfo ydb/apps/ydb/experimental/ydb
./ydb/apps/ydb/experimental/ydb/ydb experimental my-feature --help
```

## Requirements and conventions

The following rules apply to every command added to the experimental client.
They exist to keep the experimental binary usable for the developers around
you and to ease the eventual promotion of a command to the official client.

* **Naming.** Use short, kebab-case names for commands and long options (e.g.
  `my-feature`, `--input-file`). Provide a meaningful one-letter short option
  only when it is unambiguous and will not collide with existing global flags.
* **Help text.** Every command and option must have a concise, single-sentence
  description. Mention default values explicitly when they are not obvious.
* **Validation in `Parse`.** Reject invalid combinations of options as early as
  possible by throwing `TMisuseException` from `Parse`; do not defer such
  checks to `Run`.
* **Error handling.** Surface SDK errors via
  `NStatusHelpers::ThrowOnErrorOrPrintIssues` (or `ThrowOnError` inside polling
  loops, to avoid repeating the same issue list on every iteration). Return
  `EXIT_FAILURE` or throw for terminal failures; never silently ignore
  non-`OK` statuses (this also applies to Arrow / protobuf builder APIs).

## Promoting a command to the official client

The experimental client is the proving ground for new functionality, not its
permanent home. Once a command has stabilised, its options have been agreed
upon, and it provides value to end users, move the corresponding sources to
[`ydb/public/lib/ydb_cli/commands`](../../../../public/lib/ydb_cli/commands),
register it in [`ydb/apps/ydb`](../..), and remove the experimental version
from this build.
