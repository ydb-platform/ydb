# Команды ydbd

Исполняемый файл `ydbd` позволяет запустить [узел {{ ydb-short-name }}](../concepts/glossary.md#node) или выполнить команду [{{ ydb-short-name }} CLI](ydb-cli/index.md) без отдельной установки клиента.

## Список команд {#commands}

Чтобы узнать, какие команды доступны в установленной версии, выполните `ydbd --help`. Для просмотра дерева подкоманд и дополнительных опций выполните `ydbd -hh`.

Команда | Назначение
--- | ---
[`ydbd server`](#server) | Запускает узел.
[`ydbd client`](#client) | Запускает встроенный {{ ydb-short-name }} CLI.
[`ydbd admin`](#admin) | Управляет базами данных, узлами, таблетками и распределённым хранилищем.
[`ydbd cms`](#cms) | Запрашивает разрешения на обслуживание и получает сведения о состоянии кластера от [CMS](../concepts/glossary.md#cms).
[`ydbd config validate`](#config) | Сравнивает две локальные конфигурации статической группы.
`ydbd db` | Выполняет операции со схемой БД (`schema`) и запросы MiniKQL (`minikql`).
`ydbd discovery list` | Выводит список эндпоинтов. Опция `-d`, `--db` задаёт путь к БД.
`ydbd whoami` | Показывает, от имени какого пользователя выполнено подключение.

Команды `ydbd admin blobstorage config` (также `ydbd admin bs config`) и `ydbd admin console` пока используют внутренние API сервера. После появления аналогов в публичном API соответствующие операции планируется перенести в `ydbd client`. Невостребованные операции планируется удалить.

## ydbd client {#client}

В [командах {{ ydb-short-name }} CLI](ydb-cli/commands.md) замените `ydb` на `ydbd client`. Укажите [глобальные параметры клиента](ydb-cli/commands/global-options.md) **после** `client` и перед командой. Если передать опции самого `ydbd` перед `client`, команда завершится с ошибкой.

```bash
ydbd client [global options] <command> [command options]
```

- `[global options]` задают [подключение и аутентификацию](ydb-cli/connect.md). Например, `-e` (`--endpoint`) задаёт адрес, `-d` (`--database`) указывает БД, `-p` (`--profile`) выбирает профиль {{ ydb-short-name }} CLI.
- `<command>` задаёт команду с подкомандами, например [`scheme ls`](ydb-cli/commands/scheme-ls.md).
- `[command options]` включают опции и аргументы выбранной команды.

Если подкоманда не задана, `ydbd client` запускает интерактивный режим. Справку по встроенному клиенту выводит `ydbd client --help`.

Встроенный клиент поставляется вместе с сервером и не проверяет наличие обновлений. В нём нет команд `version` и `update`. Команда `config completion` для настройки автодополнения в командной оболочке доступна только в отдельном клиенте `ydb`.

Например, для базы данных `/Root/test` на `grpc://localhost:2136` команда ниже выводит содержимое [директории `shop`](ydb-cli/commands/scheme-cp.md#examples). Опция `-1` выводит по одному имени на строку.

```bash
ydbd client -e grpc://localhost:2136 -d /Root/test scheme ls -1 shop
```

```text
orders
```

## ydbd server {#server}

Команда запускает один узел. Параметры запуска зависят от типа узла и [версии конфигурации](../devops/configuration-management/compare-configs.md). Примеры запуска приведены в [инструкции по развёртыванию](../devops/deployment-options/manual/initial-deployment/index.md).

### Узел и конфигурация {#server-node}

Для статического узла задайте `--node`. При использовании `--node static` укажите также `--ic-port`. Для динамического узла базы данных задайте `--tenant`, `--ic-port` и один из параметров `--node-broker` или `--node-broker-port`. Справку по параметрам установленной сборки выводит `ydbd server --help`.

Опция | Назначение
--- | ---
`--yaml-config PATH` | Путь к файлу конфигурации YAML.
`--config-dir PATH` | Каталог для хранения и чтения конфигурации узла.
`--seed-nodes PATH` | Файл со списком начальных узлов кластера.
`--cluster-name NAME`; `--label KEY=VALUE` | Имя кластера и метка узла соответственно.
`-n`, `--node ID` | Числовой идентификатор [статического узла](../concepts/glossary.md#static-node) или `static` для автоматического определения по конфигурации и порту `--ic-port`.
`--node-broker ADDR` | Адрес [NodeBroker](../concepts/glossary.md#node-broker) для регистрации [динамического узла](../concepts/glossary.md#dynamic). Опцию можно повторять.
`--node-broker-port PORT`; `--node-broker-use-tls BOOL` | Порт и использование TLS для NodeBroker, если хосты берутся из конфигурации кластера.
`--tenant PATH` | Абсолютный путь к БД, которую обслуживает узел.
`--node-address ADDR`; `--node-host NAME`; `--node-resolve-host NAME`; `--node-domain NAME` | Адрес, имя хоста, имя для разрешения адреса и домен регистрации динамического узла.
`--data-center NAME`; `--module NAME`; `--rack NAME`; `--body NUM` | Расположение динамического узла: дата-центр, модуль, стойка и корпус.
`--node-kind NAME`; `--node-type NAME` | Набор запускаемых сервисов (`ydb` или `yq`) и тип узла.
`--tiny-mode` | Запустить узел с сокращённым набором сервисов.
`--workload NAME` | Тип нагрузки: `hybrid`, `analytical` или `operational`.
`--udf PATH`; `--udfs-dir PATH` | Библиотека пользовательских функций или каталог таких библиотек.
`--bridge-pile-name NAME` | Имя [pile](../concepts/glossary.md#pile) в режиме bridge.

Для смены основного [pile](../concepts/glossary.md#pile) при запуске статического узла хранения в [режиме bridge](../devops/deployment-options/manual/bridge-management.md) требуются все четыре опции:

Опция | Назначение
--- | ---
`--bridge-failover-pile NAME` | Прежний основной pile. До переключения он должен быть остановлен или изолирован.
`--bridge-failover-new-primary NAME` | Новый основной pile в состоянии `SYNCHRONIZED` в указанном поколении. До первой попытки убедитесь, что запускаемый статический узел хранения находится в этом pile.
`--bridge-failover-expected-generation NUM` | Последнее зафиксированное поколение состояния кластера. Поколение и состояние нового основного pile требуют независимой проверки: локальные данные узла могут устареть.
`--bridge-failover-attempt-file PATH` | Абсолютный путь к новому файлу отметки в защищённом каталоге на постоянном диске. Файл предотвращает повторную попытку. После попытки сохраните файл и уберите все четыре опции.

### Сетевые параметры {#server-network}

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

### Журналы и диагностика {#server-logs}

При запуске с `--yaml-config` задайте уровень, формат, параметры выборки и отправку в syslog в секции [`log_config`](configuration/log_config.md). Параметры `--log-level`, `--log-format`, `--log-sampling-level`, `--log-sampling-rate` и `--syslog` не переопределяют эту секцию. Если `default_level` в YAML не задан, используется `5` (`NOTICE`).

Опция | Назначение
--- | ---
`--log-level NUM` | [Уровень журналирования](configuration/log_config.md#log-levels).
`--log-format NAME` | Формат записей: `full` (по умолчанию), `short` или `json`.
`--log-sampling-level NUM`; `--log-sampling-rate N` | Из сообщений с уровнем выше `--log-level` и до `--log-sampling-level` включительно записывается в среднем одно из `N`. При `N = 0` сообщения этого диапазона не записываются.
`--syslog`; `--syslog-service-tag NAME` | Направить журнал в syslog вместо stderr и задать тег сервиса.
`--log-file-name PATH` | Файл для записи журнала.
`--log-file PATH`; `--audit-file PATH` | Файлы настроек журналирования и аудита соответственно.
`--breakpad-minidumps-path PATH`; `--breakpad-minidumps-script SCRIPT` | Каталог для [минидампов](../devops/observability/minidumps.md) и скрипт для их обработки.

## ydbd config validate {#config}

Команда проверяет изменения [статической группы](../concepts/glossary.md#static-group) между двумя локальными YAML-файлами. Обе опции обязательны: `--current` указывает на действующую конфигурацию, `--candidate` указывает на предлагаемую. Команда не применяет изменения.

```bash
ydbd config validate --current current.yaml --candidate candidate.yaml
```

Результат проверки выводится в stderr. Код завершения `0` означает, что проверка пройдена (`OK`). При ошибке команда возвращает `1`, а при предупреждении `2`.

## ydbd admin {#admin}

Для операций с базами данных используйте `ydbd admin database`. Команды `list` и `options` выводят список баз данных и доступные параметры создания соответственно. Для операций с отдельной БД укажите её путь после `database`, перед подкомандой `create`, `status` или `remove`.

Команды `ydbd admin node` и `ydbd admin tablet` управляют узлами и [таблетками](../concepts/glossary.md#tablet). Для диагностики предусмотрена команда `ydbd admin debug`.

Для работы с локальными дисками предназначены подкоманды `ydbd admin blobstorage disk`: `info` выводит сведения о диске, `format` форматирует диск, `obliterate` удаляет с него метаданные {{ ydb-short-name }}.

## ydbd cms {#cms}

Команда `ydbd cms state` запрашивает состояние кластера. Чтобы получить сведения только о выбранных хостах, укажите `--host NAME` для каждого из них.

Подкоманда `request` управляет заявками на обслуживание, `permission` работает с уже выданными разрешениями, а `notify` отправляет уведомления о внешних работах. Заявка на перезапуск хоста запрашивает разрешение и не перезапускает хост.

## Параметры ydbd {#options}

Указывайте эти параметры перед командой, например перед `admin`. Для [встроенного клиента](#client) используйте параметры {{ ydb-short-name }} CLI после `client`.

Опция | Назначение
--- | ---
`-h`, `--help`; `-hh` | Краткая и подробная справка соответственно.
`-s`, `--server HOST[:PORT]` | Адрес сервера. Перед адресом можно указать протокол: `grpc://` или `grpcs://`.
`--profile NAME` | Имя профиля `ydbd`.
`-k`, `--token TOKEN` | Токен для аутентификации. Чтобы не передавать его в командной строке, используйте `--token-file`.
`-f`, `--token-file PATH` | Файл с токеном. Несовместим с `--user`.
`--user NAME` | Имя пользователя для аутентификации по паролю.
`--password-file PATH` | Файл с паролем для `--user`.
`--no-password` | Не запрашивать пароль интерактивно.
`--ca-file PATH` | Файл корневых сертификатов для TLS в формате PEM.
`--client-cert-file PATH` | Клиентский сертификат в формате PEM или PKCS#12.
`--client-cert-key-file PATH` | Закрытый ключ клиента в формате PEM.
`--client-cert-key-password-file PATH` | Файл с паролем для расшифровки закрытого ключа.
`-t`, `--time`; `-o`, `--progress` | Время выполнения запроса и прогресс длительных операций соответственно.
`--allocator-info`; `--compatibility-info` | Вывести сведения об аллокаторе памяти или о совместимости сборки и завершить работу.
