# ALTER ASYNC REPLICATION

Вызов `ALTER ASYNC REPLICATION` изменяет параметры и состояние экземпляра [асинхронной репликации](../../../database-management/async-replication/principles.md).

## Синтаксис {#syntax}

```yql
ALTER ASYNC REPLICATION <name> SET (option = value [, ...])
```

где:

* `name` — имя экземпляра асинхронной репликации.
* `SET (option = value [, ...])` — [параметры](#params) асинхронной репликации.

### Параметры {#params}

* `STATE` — состояние асинхронной репликации. Возможные значения:
  * `PAUSED`: приостановить применение изменений. Потоки изменений в источнике продолжают накапливать записи согласно [политике доступности](../../../database-management/async-replication/principles.md#availability-period), заданной параметром `AVAILABILITY_PERIOD`. Уже подключённые объекты-реплики остаются доступны только для чтения.
  * `STANDBY`: запустить или возобновить репликацию изменений. Для репликации, созданной с `INITIAL_SCAN = FALSE`, подключает заранее восстановленные целевые таблицы. Перед запуском завершите импорт всех таблиц, как описано в [руководстве по первоначальной синхронизации](../../../database-management/async-replication/initial-sync.md).
  * `DONE` — [завершение процесса асинхронной репликации](../../../database-management/async-replication/principles.md#done). Для принудительного завершения укажите также `FAILOVER_MODE = 'FORCE'`.
* `FAILOVER_MODE` — режим завершения репликации. Применимо только совместно с `STATE = 'DONE'`. Для `PAUSED` и `STANDBY` этот параметр не требуется. Возможные значения:
  * `FORCE` — принудительное переключение состояния.
* Настройки для аутентификации в базе-источнике одним из способов:

  {% include [x](_includes/async_replication_authentification.md) %}

## Примеры {#examples}

Следующий запрос запускает репликацию после [импорта первоначальных данных](../../../database-management/async-replication/initial-sync.md#import):

```yql
ALTER ASYNC REPLICATION my_replication SET (STATE = 'STANDBY');
```

Следующий запрос приостанавливает применение изменений:

```yql
ALTER ASYNC REPLICATION my_replication SET (STATE = 'PAUSED');
```

Для возобновления используйте `STATE = 'STANDBY'`. При конечном `AVAILABILITY_PERIOD` учитывайте возраст уже накопленных сообщений, время приостановки и последующей обработки: пауза не останавливает отсчёт периода доступности. При `'UNLIMITED'` неподтверждённые изменения сохраняются до обработки; контролируйте свободное место в источнике.

Следующий запрос принудительно завершит процесс асинхронной репликации:

```yql
ALTER ASYNC REPLICATION my_replication SET (STATE = "DONE", FAILOVER_MODE = "FORCE");
```

Следующий запрос изменяет секрет:

```yql
ALTER ASYNC REPLICATION my_replication SET (TOKEN_SECRET_PATH = "my_token");
```

## См. также

* [Первоначальная синхронизация с помощью резервного копирования и восстановления](../../../database-management/async-replication/initial-sync.md)
* [CREATE ASYNC REPLICATION](create-async-replication.md)
* [DROP ASYNC REPLICATION](drop-async-replication.md)
