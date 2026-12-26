# admin cluster config version

Команда `admin cluster config version` показывает, сколько узлов кластера используют каждую [версию конфигурации](../../../../../devops/configuration-management/compare-configs.md): V1 или V2. В группу `unknown` входят узлы, которые не ответили вовремя или вернули неизвестную версию. Команда не показывает номер ревизии YAML из поля `metadata.version`.

{% include [experimental-command](../../_includes/experimental-command.md) %}

```bash
{{ ydb-cli }} [global options...] admin cluster config version [--list-nodes] [--format FORMAT]
```

Укажите эндпоинт в [глобальных параметрах](../../global-options.md) или явно выберите профиль с помощью `-p`. Путь базы данных не требуется.

Параметр | Описание
--- | ---
`--list-nodes` | Вывести ID, имя хоста и порт каждого узла с указанием версии конфигурации.
`--format FORMAT` | Формат вывода: `pretty` (по умолчанию), `json` или `csv`.

В форматах `pretty` и `json` списки узлов дополняют счётчики. В формате `csv` без флага `--list-nodes` выводятся столбцы `config_version,nodes_count`, а с флагом вместо них выводятся `config_version,node_id,hostname,port`.

## Пример {#example}

На одном хосте запущены три узла: один статический и два динамических. Все три используют конфигурацию V1.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin cluster config version --list-nodes --format csv
```

```text
config_version,node_id,hostname,port
v1,1,"localhost",19001
v1,50000,"localhost",31101
v1,50001,"localhost",31102
```
