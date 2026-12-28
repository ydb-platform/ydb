# List of endpoints

The `discovery list` command displays the [endpoints](../../../../concepts/connect.md#endpoint) you can use to connect to a database.

```bash
{{ ydb-cli }} [connection options] discovery list [--show-discovery-location]
```

{% include [conn_options_ref.md](conn_options_ref.md) %}

Each line shows the address with the protocol and port, the availability zone in square brackets, and the services prefixed with `#`. In bridge mode, the line can also include the pile name in parentheses.

The `--show-discovery-location` option adds the availability zone of the node that handled the discovery request at the top of the output. If the server does not report the zone, the command prints `Discovery location: [unknown]`.

## Example

List endpoints in three availability zones:

```bash
{{ ydb-cli }} -p quickstart discovery list
```

```text
grpcs://vm-etn01q5-ysor.etn01q5k.ydb.mdb.yandexcloud.net:2135 [sas] #table_service #scripting #discovery #rate_limiter #locking #kesus
grpcs://vm-etn01q5-arum.etn01ftr.ydb.mdb.yandexcloud.net:2135 [vla] #table_service #scripting #discovery #rate_limiter #locking #kesus
grpcs://vm-etn01q5beftr.ydb.mdb.yandexcloud.net:2135 [myt] #table_service #scripting #discovery #rate_limiter #locking #kesus
```

Run the same command with `--show-discovery-location`. In this example, a node in the `vla` zone handled the request:

```bash
{{ ydb-cli }} -p quickstart discovery list --show-discovery-location
```

```text
Discovery location: [vla]
grpcs://vm-etn01q5-ysor.etn01q5k.ydb.mdb.yandexcloud.net:2135 [sas] #table_service #scripting #discovery #rate_limiter #locking #kesus
grpcs://vm-etn01q5-arum.etn01ftr.ydb.mdb.yandexcloud.net:2135 [vla] #table_service #scripting #discovery #rate_limiter #locking #kesus
grpcs://vm-etn01q5beftr.ydb.mdb.yandexcloud.net:2135 [myt] #table_service #scripting #discovery #rate_limiter #locking #kesus
```
