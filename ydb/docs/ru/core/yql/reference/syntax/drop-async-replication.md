# DROP ASYNC REPLICATION

Вызов `DROP ASYNC REPLICATION` удаляет экземпляр [асинхронной репликации](../../../database-management/async-replication/principles.md). Вместе с экземпляром асинхронной репликации [могут быть удалены](../../../database-management/async-replication/principles.md#drop):

* автоматически созданные [потоки изменений](../../../concepts/glossary.md#changefeed) (по умолчанию);
* [объекты-реплики](../../../concepts/glossary.md#replica-object) (опционально).

## Синтаксис {#syntax}

```yql
DROP ASYNC REPLICATION <name> [CASCADE] [FORCE];
```

где:

* `name` — имя экземпляра асинхронной репликации.
* `CASCADE` — каскадное удаление объектов-реплик, созданных в рамках данного экземпляра асинхронной репликации.
* `FORCE` — пропускает удаление потоков изменений в источнике. Используйте `FORCE`, если источник недоступен. Когда доступ восстановится, вручную удалите оставшиеся потоки изменений, созданные для данного экземпляра репликации.

Если обычный `DROP ASYNC REPLICATION` уже ожидает ответа от источника, повторите команду, добавив `FORCE`. Если в исходной команде был указан `CASCADE`, сохраните его перед `FORCE`.

## Примеры {#examples}

Рассмотрим примеры удаления экземпляра асинхронной репликации, созданного следующим запросом:

```yql
CREATE ASYNC REPLICATION my_replication
FOR original_table AS replica_table
WITH (
    CONNECTION_STRING = 'grpcs://example.com:2135/?database=/Root/another_database',
    TOKEN_SECRET_PATH = 'my_secret'
);
```

Удаление экземпляра асинхронной репликации и автоматически созданного потока изменений в таблице `original_table`, таблица `replica_table` остается:

```yql
DROP ASYNC REPLICATION my_replication;
```

Удаление экземпляра асинхронной репликации, автоматически созданного потока изменений в таблице `original_table` и таблицы `replica_table`:

```yql
DROP ASYNC REPLICATION my_replication CASCADE;
```

Удаление экземпляра асинхронной репликации при недоступном источнике, таблица `replica_table` остается:

```yql
DROP ASYNC REPLICATION my_replication FORCE;
```

Удаление экземпляра асинхронной репликации и таблицы `replica_table` при недоступном источнике:

```yql
DROP ASYNC REPLICATION my_replication CASCADE FORCE;
```

## См. также

* [CREATE ASYNC REPLICATION](create-async-replication.md)
* [ALTER ASYNC REPLICATION](alter-async-replication.md)
