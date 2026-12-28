# ALTER DATABASE

{% include [alter-database-experimental-warning](../../../../_includes/alter-database-experimental-warning.md) %}

Changes database settings.

## Syntax

```yql
ALTER DATABASE path action;
```

### Parameters

* `path` — path to the database;
* `action` — any of the database modification actions described below:
  * [Change database owner](owner.md).
  * [Change database settings](settings.md).
