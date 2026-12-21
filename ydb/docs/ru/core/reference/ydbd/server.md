# ydbd server

Команда `ydbd server` запускает один [узел {{ ydb-short-name }}](../../concepts/glossary.md#node). Параметры запуска зависят от типа узла и [версии конфигурации](../../devops/configuration-management/compare-configs.md).

## Пример запуска статического узла {#example}

В примере используются файлы из [инструкции по развёртыванию кластера с конфигурацией V2](../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v2.md#start-storage). Выполните команду от имени пользователя `ydb` на сервере, где подготовлены конфигурация и сертификаты:

```bash
export LD_LIBRARY_PATH=/opt/ydb/lib
/opt/ydb/bin/ydbd server --log-level 3 --syslog --tcp --yaml-config /opt/ydb/cfg/config.yaml --grpcs-port 2135 --ic-port 19001 --mon-port 8765 --mon-cert /opt/ydb/certs/web.pem --node static
```

## Узел и конфигурация {#server-node}

Для статического узла задайте `--node`. При использовании `--node static` укажите также `--ic-port`. Для динамического узла базы данных задайте `--tenant`, `--ic-port` и один из параметров `--node-broker` или `--node-broker-port`. Справку по параметрам установленной сборки выводит `ydbd server --help`.

Опция | Назначение
--- | ---
`--yaml-config PATH` | Путь к файлу конфигурации YAML.
`--config-dir PATH` | Каталог для хранения и чтения конфигурации узла.
`--seed-nodes PATH` | Файл со списком начальных узлов кластера.
`--cluster-name NAME`; `--label KEY=VALUE` | Имя кластера и метка узла соответственно.
`-n`, `--node ID` | Числовой идентификатор [статического узла](../../concepts/glossary.md#static-node) или `static` для автоматического определения по конфигурации и порту `--ic-port`.
`--node-broker ADDR` | Адрес [NodeBroker](../../concepts/glossary.md#node-broker) для регистрации [динамического узла](../../concepts/glossary.md#dynamic). Опцию можно повторять.
`--node-broker-port PORT`; `--node-broker-use-tls BOOL` | Порт и использование TLS для NodeBroker, если хосты берутся из конфигурации кластера.
`--tenant PATH` | Абсолютный путь к БД, которую обслуживает узел.
`--node-address ADDR`; `--node-host NAME`; `--node-resolve-host NAME`; `--node-domain NAME` | Адрес, имя хоста, имя для разрешения адреса и домен регистрации динамического узла.
`--data-center NAME`; `--module NAME`; `--rack NAME`; `--body NUM` | Расположение динамического узла: дата-центр, модуль, стойка и корпус.
`--node-kind NAME`; `--node-type NAME` | Набор запускаемых сервисов (`ydb` или `yq`) и тип узла.
`--tiny-mode` | Запустить узел с сокращённым набором сервисов.
`--workload NAME` | Тип нагрузки: `hybrid`, `analytical` или `operational`.
`--udf PATH`; `--udfs-dir PATH` | Библиотека пользовательских функций или каталог таких библиотек.
`--bridge-pile-name NAME` | Имя [pile](../../concepts/glossary.md#pile) в режиме bridge.

Для смены основного [pile](../../concepts/glossary.md#pile) при запуске статического узла хранения в [режиме bridge](../../devops/deployment-options/manual/bridge-management.md) требуются все четыре опции:

Опция | Назначение
--- | ---
`--bridge-failover-pile NAME` | Прежний основной pile. До переключения он должен быть остановлен или изолирован.
`--bridge-failover-new-primary NAME` | Новый основной pile в состоянии `SYNCHRONIZED` в указанном поколении. До первой попытки убедитесь, что запускаемый статический узел хранения находится в этом pile.
`--bridge-failover-expected-generation NUM` | Последнее зафиксированное поколение состояния кластера. Поколение и состояние нового основного pile требуют независимой проверки: локальные данные узла могут устареть.
`--bridge-failover-attempt-file PATH` | Абсолютный путь к новому файлу отметки в защищённом каталоге на постоянном диске. Файл предотвращает повторную попытку. После попытки сохраните файл и уберите все четыре опции.

## Сетевые параметры {#server-network}

Опция | Назначение
--- | ---
`--tcp`; `--ic-port PORT` | Включить TCP для межузлового обмена и указать порт обмена.
`--ic-cert PATH`; `--ic-key PATH`; `--ic-ca PATH` | Сертификат, закрытый ключ и сертификат удостоверяющего центра для межузлового обмена в формате PEM. Короткие формы: `--cert`, `--key`, `--ca`.
`--grpc-port PORT`; `--grpcs-port PORT` | Порты gRPC без TLS и с TLS соответственно.
`--grpc-public-host HOST`; `--grpc-public-port PORT`; `--grpcs-public-port PORT` | Имя хоста и порты gRPC, которые сервис обнаружения сообщает клиентам.
`--grpc-cert PATH`; `--grpc-key PATH`; `--grpc-ca PATH` | Сертификат, закрытый ключ и сертификат удостоверяющего центра для gRPC в формате PEM.
`--kafka-address ADDR`; `--kafka-port PORT` | Адрес и порт Kafka-прокси.
`--sqs-port PORT`; `--http-proxy-port PORT` | Порты SQS и HTTP-прокси соответственно.
`--mon-address ADDR`; `--mon-port PORT`; `--mon-threads NUM` | Адрес, порт и число потоков HTTP-сервера мониторинга.
`--mon-cert PATH`; `--mon-key PATH`; `--mon-ca PATH` | Сертификат и ключ сервера мониторинга, сертификат удостоверяющего центра для проверки клиентских сертификатов.

## Журналы и диагностика {#server-logs}

Для настройки журналирования в YAML используйте секцию [`log_config`](../configuration/log_config.md).

Опция | Назначение
--- | ---
`--log-level NUM` | [Уровень журналирования](../configuration/log_config.md#log-levels).
`--log-format NAME` | Формат записей: `full` (по умолчанию), `short` или `json`.
`--log-sampling-level NUM`; `--log-sampling-rate N` | Из сообщений с уровнем выше `--log-level` и до `--log-sampling-level` включительно записывается в среднем одно из `N`. При `N = 0` сообщения этого диапазона не записываются.
`--syslog`; `--syslog-service-tag NAME` | Направить журнал в syslog вместо stderr и задать тег сервиса.
`--log-file-name PATH` | Файл для записи журнала.
`--log-file PATH`; `--audit-file PATH` | Файлы настроек журналирования и аудита соответственно.
`--breakpad-minidumps-path PATH`; `--breakpad-minidumps-script SCRIPT` | Каталог для [минидампов](../../devops/observability/minidumps.md) и скрипт для их обработки.
