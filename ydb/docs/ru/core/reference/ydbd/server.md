# ydbd server

Команда `ydbd server` запускает один [узел {{ ydb-short-name }}](../../concepts/glossary.md#node). Параметры запуска зависят от типа узла.

- [Статический узел](../../concepts/glossary.md#static-node) заранее указан в конфигурации кластера. Обычно он выполняет роль [узла хранения](../../concepts/glossary.md#storage-node), но может также обслуживать базу данных.
- [Динамический узел](../../concepts/glossary.md#dynamic) регистрируется в работающем кластере и обслуживает указанную при запуске базу данных.

## Примеры запуска {#example}

Выберите инструкцию для вашей [версии конфигурации кластера](../../devops/configuration-management/compare-configs.md). В инструкциях показано, как запустить узлы вручную или через systemd.

Конфигурация | Статический узел | Динамический узел | Проверка
--- | --- | --- | ---
V1 | [Запуск с `--yaml-config`](../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v1.md#start-storage) | [Запуск узла базы данных](../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v1.md#start-dynnode) | [Проверка работы БД](../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v1.md#try-first-db)
V2 | [Запуск с `--config-dir`](../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v2.md#start-storage) | [Запуск узла базы данных](../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v2.md#start-dynnode) | [Проверка работы БД](../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v2.md#try-first-db)

В примерах динамический узел подключается к статическим узлам на порту `2135` для регистрации (`--node-broker`), а сам принимает клиентские подключения на порту `2136` (`--grpcs-port`).

## Основные параметры запуска {#server-node}

Чтобы посмотреть параметры установленной сборки, выполните `ydbd server --help`.

### Статический узел {#static}

Укажите числовой идентификатор узла в `--node` или задайте `--node static`. Во втором случае сервер находит идентификатор в конфигурации кластера по имени хоста и порту [Interconnect](../../concepts/glossary.md#actor-system-interconnect), заданному в `--ic-port`.

Опция | Назначение
--- | ---
`--yaml-config PATH` | В конфигурации V1 укажите путь к локальному файлу YAML.
`--config-dir PATH` | В конфигурации V2 укажите каталог, в котором узел сохраняет актуальную конфигурацию и откуда читает её при перезапуске.

### Динамический узел {#dynamic}

Для запуска узла базы данных укажите `--tenant`, `--ic-port` и одну из опций `--node-broker` или `--node-broker-port`. Идентификатор узла назначает [NodeBroker](../../concepts/glossary.md#node-broker) при регистрации.

Опция | Назначение
--- | ---
`--tenant PATH` | Абсолютный путь к базе данных, например `/Root/testdb`.
`--node-broker ADDR` | Адрес статического узла, например `grpcs://ydb-node-zone-a.local:2135`. Чтобы указать несколько адресов, повторите опцию.
`--node-broker-port PORT` | Общий порт для хостов из конфигурации кластера. Используйте вместо явного списка адресов. Для подключения по TLS добавьте `--node-broker-use-tls true`.
`--yaml-config PATH` | Путь к файлу YAML с настройками для запуска узла. В примерах этот файл используется и для V1, и для V2.
`--bridge-pile-name NAME` | Имя [pile](../../concepts/glossary.md#pile), к которому относится узел в [режиме bridge](../../devops/deployment-options/manual/bridge-management.md#add-pile).

## Сетевые параметры {#server-network}

Опция | Назначение
--- | ---
`--ic-port PORT` | Порт Interconnect для обмена данными между узлами.
`--tcp` | Включает TCP для межузлового обмена.
`--grpc-port PORT`; `--grpcs-port PORT` | Порты для подключения клиентов по gRPC без TLS и с TLS соответственно.
`--grpc-public-host HOST`; `--grpc-public-port PORT`; `--grpcs-public-port PORT` | Имя хоста и порты gRPC, которые сервис обнаружения сообщает клиентам.
`--mon-address ADDR`; `--mon-port PORT` | Адрес и порт HTTP-сервера мониторинга.
`--kafka-port PORT` | Порт Kafka-прокси.

### Сертификаты TLS {#tls}

В параметрах укажите пути к файлам сертификатов и ключей. При [аутентификации динамического узла](../../devops/concepts/node-authorization.md) используются параметры gRPC.

Интерфейс | Сертификат | Закрытый ключ | Удостоверяющий центр
--- | --- | --- | ---
Interconnect | `--ic-cert` (`--cert`) | `--ic-key` (`--key`) | `--ic-ca` (`--ca`)
gRPC | `--grpc-cert` | `--grpc-key` | `--grpc-ca`
Мониторинг | `--mon-cert` | `--mon-key` | `--mon-ca`

## Журналы и диагностика {#server-logs}

Для настройки журналирования в YAML используйте секцию [`log_config`](../configuration/log_config.md).

Опция | Назначение
--- | ---
`--log-level NUM` | [Уровень журналирования](../configuration/log_config.md#log-levels).
`--syslog`; `--syslog-service-tag NAME` | Вывод журнала в syslog вместо stderr и тег сервиса.
`--breakpad-minidumps-path PATH`; `--breakpad-minidumps-script SCRIPT` | Каталог для [минидампов](../../devops/observability/minidumps.md) и скрипт для их обработки.
