# ydbd tools

The `ydbd tools` commands provide low-level administrative functions for {{ ydb-short-name }}.

Command | Description
--- | ---
`ydbd tools config validate` | Checks changes to the [static group](../../concepts/glossary.md#static-group) by comparing two local YAML files without applying the changes.
`ydbd tools disk info` | Displays format information for a local [physical disk (PDisk)](../../concepts/glossary.md#pdisk).
`ydbd tools disk format` | Formats a local disk, making existing data inaccessible.
`ydbd tools disk obliterate` | Removes {{ ydb-short-name }} metadata from a local disk, making existing data inaccessible.
`ydbd tools scheme execute` | Performs low-level administrative operations in [SchemeShard](../../concepts/glossary.md#scheme-shard). For routine schema operations, use [`ydbd client scheme`](../ydb-cli/commands.md#scheme).
`ydbd tools admin bs` | A temporary group of commands for managing [distributed storage](../../concepts/glossary.md#distributed-storage) through an internal server API.
`ydbd tools admin console` | A temporary group of commands for working with [Console](../../concepts/glossary.md#console) through an internal server API.
