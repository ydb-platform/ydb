# Список эндпоинтов

Команда `discovery list` показывает [эндпоинты](../../../../concepts/connect.md#endpoint), через которые можно подключиться к базе данных.

```bash
{{ ydb-cli }} [connection options] discovery list [--show-discovery-location]
```

{% include [conn_options_ref.md](conn_options_ref.md) %}

В каждой строке указаны адрес с протоколом и портом, зона доступности в квадратных скобках и сервисы с префиксом `#`. В режиме bridge в круглых скобках также может быть указано имя pile.

Опция `--show-discovery-location` добавляет в начало вывода зону узла, который обработал запрос обнаружения эндпоинтов. Если сервер не сообщил зону, команда выводит `Discovery location: [unknown]`.

## Пример

Список эндпоинтов в трёх зонах:

```bash
{{ ydb-cli }} -p quickstart discovery list
```

```text
grpcs://vm-etn01q5-ysor.etn01q5k.ydb.mdb.yandexcloud.net:2135 [sas] #table_service #scripting #discovery #rate_limiter #locking #kesus
grpcs://vm-etn01q5-arum.etn01ftr.ydb.mdb.yandexcloud.net:2135 [vla] #table_service #scripting #discovery #rate_limiter #locking #kesus
grpcs://vm-etn01q5beftr.ydb.mdb.yandexcloud.net:2135 [myt] #table_service #scripting #discovery #rate_limiter #locking #kesus
```

Тот же запрос с `--show-discovery-location`. В этом примере на него ответил узел из зоны `vla`:

```bash
{{ ydb-cli }} -p quickstart discovery list --show-discovery-location
```

```text
Discovery location: [vla]
grpcs://vm-etn01q5-ysor.etn01q5k.ydb.mdb.yandexcloud.net:2135 [sas] #table_service #scripting #discovery #rate_limiter #locking #kesus
grpcs://vm-etn01q5-arum.etn01ftr.ydb.mdb.yandexcloud.net:2135 [vla] #table_service #scripting #discovery #rate_limiter #locking #kesus
grpcs://vm-etn01q5beftr.ydb.mdb.yandexcloud.net:2135 [myt] #table_service #scripting #discovery #rate_limiter #locking #kesus
```
