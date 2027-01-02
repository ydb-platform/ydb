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

Укажите абсолютный путь к базе данных (`--tenant /Root/testdb`) и порт Interconnect динамического узла (`--ic-port 19002`). Чтобы получить идентификатор узла у [NodeBroker](../../concepts/glossary.md#node-broker), динамический узел подключается к одному из статических узлов по gRPC.

Выберите, откуда взять адреса статических узлов для регистрации:

- **Из командной строки**. Укажите адрес вместе с портом, например `--node-broker grpcs://ydb-node-zone-a.local:2135`. Для каждого дополнительного адреса повторите `--node-broker`.
- **Из конфигурации YAML**. Если на всех статических узлах gRPC работает на одном порту, укажите этот порт в `--node-broker-port`. Динамический узел добавит порт к каждому имени хоста из секции [`hosts`](../configuration/hosts.md). Например, для TLS используйте `--node-broker-port 2135 --node-broker-use-tls true`.

Если заданы и `--node-broker`, и `--node-broker-port`, сервер использует только адреса из `--node-broker`.

Опция | Назначение
--- | ---
`--yaml-config PATH` | Путь к файлу YAML с настройками для запуска узла. В примерах этот файл используется и для V1, и для V2.
`--bridge-pile-name NAME` | Имя [pile](../../concepts/glossary.md#pile), к которому относится узел в [режиме bridge](../../devops/deployment-options/manual/bridge-management.md#add-pile).

## Сетевые параметры {#server-network}

Опция `--tcp` позволяет другим узлам кластера подключаться к этому узлу по TCP через Interconnect. Порт для таких подключений задаёт `--ic-port`. В [примерах развёртывания](#example) TCP для Interconnect уже включён в конфигурации YAML. На подключения клиентов по gRPC опция `--tcp` не влияет.

Опция | Назначение | Если опция не указана
--- | --- | ---
`--ic-port PORT` | Порт Interconnect. | При `--node static` и при регистрации динамического узла порт нужно указать явно. Для статического узла он должен совпадать с `hosts[].port` (по умолчанию `19001` в YAML).
`--grpc-port PORT` | Подключения клиентов по gRPC без TLS. | Используется `grpc_config.port`. Если в `hosts` несколько узлов и секция `grpc_config` отсутствует, порт по умолчанию равен `2135`.
`--grpcs-port PORT` | Подключения клиентов по gRPC с [TLS](#tls). | Используется `grpc_config.ssl_port`. Если порт не задан, узел не принимает подключения по gRPC с TLS.
`--mon-address ADDR`; `--mon-port PORT` | Адрес и порт HTTP-сервера мониторинга. | Используются настройки `monitoring_config`. Если порт не задан, HTTP-сервер мониторинга не запускается.
`--kafka-port PORT` | Включает Kafka-прокси и задаёт его порт. | По умолчанию прокси выключен. Если его включили в YAML без указания порта, используется `9092`.

Если клиенты подключаются к узлу по другому адресу, укажите его для сервиса обнаружения. Эти опции не меняют адрес и порты, на которых узел принимает подключения:

- `--grpc-public-host HOST`: имя хоста. По умолчанию используется `grpc_config.host`, а для пустого значения или `[::]` берётся полное доменное имя узла.
- `--grpc-public-port PORT` и `--grpcs-public-port PORT`: порты без TLS и с TLS соответственно. Если в конфигурации не заданы отдельные публичные порты, сервис сообщает клиентам фактические порты gRPC.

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
