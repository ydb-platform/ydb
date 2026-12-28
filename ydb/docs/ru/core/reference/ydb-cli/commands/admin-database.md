# Управление базами данных

Команды `admin database` позволяют просматривать, создавать и удалять базы данных в кластере, изменять количество [групп хранения](../../../concepts/glossary.md#storage-group) и задавать квоты на объём данных.

## Параметры команд {#parameters}

Укажите [параметры подключения](../connect.md) явно или выберите профиль с помощью `-p`. Активный профиль по умолчанию не используется. Глобальная опция `-d` задаёт базу для подключения. Опция команды `--database-path PATH` задаёт абсолютный путь к базе, с которой нужно выполнить операцию.

| Команды | Как выбрать базу |
| --- | --- |
| `list`, `options` | Команды относятся ко всему кластеру. Подключитесь без указания базы или укажите корневой домен, например `-d /Root`. |
| `create`, `remove` | Явно укажите `--database-path` даже при наличии `-d`. |
| `status`, `storage-units`, `quotas`, [`attribute`](database-attribute.md) | Если `--database-path` не указан, команда работает с базой подключения. |

Опция `--timeout DURATION` задаёт таймаут операции, например `30s` или `1m`. Число без единиц измерения задаёт миллисекунды. Команды чтения (`list`, `options`, `status`, `quotas get`) принимают `--format pretty` (по умолчанию) или `--format json`.

Для создания, изменения и удаления баз данных нужны [права администратора кластера](../../configuration/security_config.md#security-access-levels). Команды, которые изменяют данные или настройки, запрашивают подтверждение. Чтобы пропустить запрос, используйте [глобальную опцию](global-options.md) `-y` (`--assume-yes`).

## Список баз данных {#list}

Команда `list` выводит пути баз данных, зарегистрированных в кластере. Пример для кластера с двумя базами:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin database list
```

```text
Databases:
  /Root/orders
  /Root/sales
```

## Доступные ресурсы {#options}

Команда `options` выводит поддерживаемые типы групп хранения (`Storage unit kinds`), зоны доступности и типы вычислительных ресурсов. Используйте имена из `Storage unit kinds` при создании базы и изменении количества групп хранения.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin database options
```

## Состояние базы данных {#status}

Команда `status` выводит состояние базы (`State`), поколение её настроек (`Generation`), сведения о ресурсах и квотах. Запрошенные и фактически выделенные ресурсы могут различаться, пока кластер применяет изменения.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root admin database status --database-path /Root/orders
```

Фрагмент вывода для базы с семью запрошенными группами `ssd`:

```text
Database: /Root/orders
State: RUNNING
Generation: 5
Required resources:
  Storage ssd: 7
```

Чтобы изменить количество групп хранения или квоты только при условии, что настройки не изменились после проверки, передайте `--expected-generation N` в `storage-units add`, `storage-units remove` или `quotas set`. Вместо `N` укажите значение `Generation` из вывода `status`. При несовпадении поколений команда завершится с ошибкой.

## Создание базы данных {#create}

Для всех трёх вариантов `create` укажите `--database-path PATH`. Дополнительно можно задать:

- `--attribute KEY=VALUE`: [атрибут базы данных](database-attribute.md). Повторяйте опцию для разных ключей.
- `--data-size-hard-quota BYTES` и `--data-size-soft-quota BYTES`: [квоты на объём данных](#quotas-set) в байтах.

Успешное создание не означает, что база уже готова к работе. Проверьте состояние с помощью [`status`](#status): запущенная база находится в состоянии `RUNNING`.

### База с выделенными ресурсами {#create-dedicated}

Команда `create dedicated` создаёт базу с собственными ресурсами. Обязательная опция `--storage-units KIND:COUNT` задаёт [тип](#options) и положительное количество групп хранения. Повторите опцию для разных типов. Опция `--no-tx` отключает инициализацию транзакционных сервисов.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin database create dedicated --database-path /Root/test --storage-units ssd:5 --attribute stage=test
```

### База с разделяемыми ресурсами {#create-shared}

Команда `create shared` создаёт базу, ресурсы которой смогут использовать бессерверные базы. Как и для `create dedicated`, укажите одну или несколько опций `--storage-units KIND:COUNT`.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin database create shared --database-path /Root/shared --storage-units ssd:3
```

### Бессерверная база {#create-serverless}

Команда `create serverless` использует ресурсы запущенной базы с разделяемыми ресурсами. Вместо групп хранения укажите абсолютный путь к этой базе в обязательной опции `--shared-database-path PATH`.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin database create serverless --database-path /Root/shop --shared-database-path /Root/shared
```

## Добавление групп хранения {#storage-units-add}

Команда `storage-units add` добавляет группы в базу с выделенными или разделяемыми ресурсами. Для базы с разделяемыми ресурсами можно расширить только существующий [пул хранения](../../../concepts/glossary.md#storage-pool).

Передайте одну или несколько пар `KIND:COUNT` через пробел, например `ssd:2 hdd:1`. Укажите, сколько групп добавить, а не итоговое количество. В примере база с пятью группами `ssd` получит ещё две:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin database storage-units add --database-path /Root/test ssd:2
```

Проверьте результат командой [`status`](#status) для `/Root/test`. В разделе `Required resources` должно быть `Storage ssd: 7`. Если ответ на запрос потерян, проверьте это значение перед повторным запуском: команда может добавить ещё две группы.

## Удаление групп хранения {#storage-units-remove}

Команда `storage-units remove` уменьшает количество групп в базе с выделенными ресурсами. Передайте одну или несколько пар `KIND:COUNT` с количеством групп для удаления. В каждом пуле должна остаться хотя бы одна группа.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin database storage-units remove --database-path /Root/test ssd:1
```

Команда проверяет изменение запрошенного количества групп, но не ждёт их физического освобождения. Если не удалось проверить результат, перед повторным вызовом проверьте [состояние базы](#status): повторный запуск может удалить дополнительные группы.

## Просмотр квот {#quotas-get}

Команда `quotas get` выводит [квоты на объём данных](#quotas-set). Чтобы получить одно число в байтах, укажите `--name data-size-hard-quota` или `--name data-size-soft-quota`. Например, для базы с верхним пределом 10 ГиБ:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/orders admin database quotas get --name data-size-hard-quota
```

```text
10737418240
```

## Изменение квот {#quotas-set}

Команда `quotas set` изменяет только указанные квоты. Задайте хотя бы одну из опций. Значения задаются в байтах целыми неотрицательными числами.

| Опция | Описание |
| --- | --- |
| `--data-size-hard-quota BYTES` | При превышении этого объёма база перестаёт принимать новые данные. |
| `--data-size-soft-quota BYTES` | При снижении объёма ниже этого порога база снова принимает данные. |

Если заданы два ненулевых значения, нижний порог не должен превышать верхний. Если только одно значение ненулевое, оно используется для обоих порогов.

Например, установите верхний предел 10 ГиБ и нижний порог 9 ГиБ, если поколение настроек по-прежнему равно `5`:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/orders admin database quotas set --data-size-hard-quota 10737418240 --data-size-soft-quota 9663676416 --expected-generation 5
```

## Удаление базы данных {#remove}

Команда `remove` удаляет базу **вместе со всеми данными**. Проверьте путь в обязательной опции `--database-path PATH` перед подтверждением.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin database remove --database-path /Root/test
```
