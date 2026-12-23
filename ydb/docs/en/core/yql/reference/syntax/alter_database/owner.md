# Change database owner

<<<<<<< HEAD
{% if feature_flags.enable_alter_database == false %}
{% note warning "Experimental feature" %}

This feature is under development and is disabled by default by the [`enable_alter_database`](../../../../reference/configuration/feature_flags.md) flag. Its behavior may change without backward compatibility, and the feature may never become generally available. Enabling the flag may cause errors, cluster instability, or make it impossible to change the YDB version. Do not enable this flag in production clusters.

{% endnote %}
{% endif %}
=======
{% include [alter-database-experimental-warning](../../../../_includes/alter-database-experimental-warning.md) %}
>>>>>>> 7a81e42822b ([docs] add description about feature flag enable_alter_database (#64081))

Changes the database owner. Only a database administrator can perform this operation.

## Syntax

```yql
ALTER DATABASE path OWNER TO user_name;
```

### Parameters

* `path` — path to the database;
* `user_name` — name of the user who will become the database owner.

## Examples

Make user `user1` the owner of database `/Root/test`:

```yql
ALTER DATABASE `/Root/test` OWNER TO user1;
```
