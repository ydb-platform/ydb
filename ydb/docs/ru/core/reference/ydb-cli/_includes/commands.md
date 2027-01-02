# Команды {{ ydb-short-name }} CLI

Общий синтаксис вызова команд {{ ydb-short-name }} CLI:

``` bash
{{ ydb-cli }} [global options] <command> [<subcommand> ...] [command options]
```

, где:

- `{{ ydb-cli}}` - команда запуска {{ ydb-short-name }} CLI из командной строки операционной системы
- `[global options]` - [глобальные опции](../commands/global-options.md), одинаковые для всех команд {{ ydb-short-name }} CLI
- `<command>` - команда
- `[<subcommand> ...]` - подкоманды, указываемые в случае если выбранная команда содержит подкоманды
- `[command options]` - опции команды, специфичные для каждой команды и подкоманд

## Команды {#list}

Чтобы увидеть дерево команд установленной версии {{ ydb-short-name }} CLI, выполните `{{ ydb-cli }} -hh`. Для справки по отдельной команде укажите `--help`, например `{{ ydb-cli }} scheme ls --help`.

### admin cluster {#admin-cluster}

Команда / подкоманда | Краткое описание
--- | ---
[admin cluster bootstrap](../commands/cluster-bootstrap.md) | Инициализация подготовленного кластера
[admin cluster config fetch](../commands/configuration/cluster/fetch.md) | Получение текущей динамической конфигурации [кластера](../../../concepts/glossary.md#cluster)
[admin cluster config generate](../commands/configuration/cluster/generate.md) | **[Экспериментально]** Генерация динамической конфигурации из статической конфигурации запуска
[admin cluster config replace](../commands/configuration/cluster/replace.md) | Замена динамической конфигурации [кластера](../../../concepts/glossary.md#cluster)
[admin cluster config resolve](../configs.md) | Вычисление итоговой динамической конфигурации [кластера](../../../concepts/glossary.md#cluster) на основе базовой конфигурации и селекторов переопределения
[admin cluster config version](../commands/configuration/cluster/version.md) | **[Экспериментально]** Отображение версии конфигурации [кластера](../../../concepts/glossary.md#cluster) на узлах
[admin cluster diagnostics collect](../../../devops/observability/diagnostics.md) | Сбор диагностических данных кластера
[admin cluster dump](../export-import/tools-dump.md#cluster) | Выгрузка метаданных кластера в файловую систему
[admin cluster restore](../export-import/tools-restore.md#cluster) | Восстановление метаданных кластера из файловой системы

### admin cluster bridge [Экспериментально] {#admin-cluster-bridge}

Команда / подкоманда | Краткое описание
--- | ---
[admin cluster bridge convert](../commands/bridge/convert.md) | Преобразование обычного [кластера](../../../concepts/glossary.md#cluster) в [bridge](../../../concepts/bridge.md) с одним pile
[admin cluster bridge destroy-pile](../commands/bridge/destroy-pile.md) | Удаление хранилища и данных отключённого [pile](../../../concepts/glossary.md#pile)
[admin cluster bridge failover](../commands/bridge/failover.md) | Аварийное переключение при недоступности [pile](../../../concepts/glossary.md#pile)
[admin cluster bridge join-pile (rejoin)](../commands/bridge/rejoin.md) | Подключение подготовленного [pile](../../../concepts/glossary.md#pile) или возврат после обслуживания
[admin cluster bridge list](../commands/bridge/list.md) | Список состояния каждого [pile](../../../concepts/glossary.md#pile) в [режиме bridge](../../../concepts/bridge.md)
[admin cluster bridge provision-pile](../commands/bridge/provision-pile.md) | Подготовка хранилища нового [pile](../../../concepts/glossary.md#pile)
[admin cluster bridge rollback](../commands/bridge/rollback.md) | Возврат преобразованного [кластера](../../../concepts/glossary.md#cluster) из режима bridge в обычный режим
[admin cluster bridge set-database-mode](../commands/bridge/set-database-mode.md) | Переключение [базы данных](../../../concepts/glossary.md#database) между режимом bridge и обычным хранилищем
[admin cluster bridge set-s3-keys](../commands/bridge/set-s3-keys.md) | Установка или замена ключей доступа к S3 для резервного pile
[admin cluster bridge switchover](../commands/bridge/switchover.md) | Плановая смена `PRIMARY` [pile](../../../concepts/glossary.md#pile)
[admin cluster bridge takedown](../commands/bridge/takedown.md) | Вывод [pile](../../../concepts/glossary.md#pile) из [кластера](../../../concepts/glossary.md#cluster) для обслуживания

### admin cluster maintenance [Экспериментально] {#admin-cluster-maintenance}

Команда / подкоманда | Краткое описание
--- | ---
[admin cluster maintenance complete](../commands/maintenance.md#complete) | Освобождение выбранных блокировок
[admin cluster maintenance drop](../commands/maintenance.md#drop) | Отмена задачи обслуживания и снятие всех её блокировок
[admin cluster maintenance get](../commands/maintenance.md#get) | Просмотр состояния задачи обслуживания
[admin cluster maintenance list](../commands/maintenance.md#list) | Список задач обслуживания пользователя
[admin cluster maintenance lock host](../commands/maintenance.md#lock-host) | Запрос разрешения на обслуживание хостов или выбранных на них узлов
[admin cluster maintenance lock node](../commands/maintenance.md#lock-node) | Запрос разрешения на обслуживание узлов по ID
[admin cluster maintenance lock pdisk](../commands/maintenance.md#lock-pdisk) | Запрос разрешения на обслуживание физических дисков
[admin cluster maintenance refresh](../commands/maintenance.md#refresh) | Повторный запрос ещё не выданных разрешений

### admin database {#admin-database}

Команда / подкоманда | Краткое описание
--- | ---
[admin database attribute delete](../commands/database-attribute.md#delete) | Удаление атрибутов базы данных
[admin database attribute get](../commands/database-attribute.md#get) | Просмотр атрибутов базы данных
[admin database attribute set](../commands/database-attribute.md#set) | Добавление или изменение атрибутов базы данных
[admin database config fetch](../commands/configuration/database.md#fetch) | Получение текущей динамической конфигурации [базы данных](../../../concepts/glossary.md#database)
[admin database config generate](../commands/configuration/database.md#generate) | **[Экспериментально]** Генерация конфигурации кластера `MainConfig`
[admin database config replace](../commands/configuration/database.md#replace) | Замена динамической конфигурации [базы данных](../../../concepts/glossary.md#database)
[admin database config resolve](../commands/configuration/database.md#resolve) | Вычисление итоговой динамической конфигурации [базы данных](../../../concepts/glossary.md#database) на основе базовой конфигурации и селекторов переопределения
[admin database config version](../commands/configuration/database.md#version) | **[Экспериментально]** Просмотр версий конфигурации на узлах кластера
[admin database create dedicated](../commands/admin-database.md#create-dedicated) | Создание базы данных с выделенными ресурсами
[admin database create serverless](../commands/admin-database.md#create-serverless) | Создание бессерверной базы данных
[admin database create shared](../commands/admin-database.md#create-shared) | Создание базы данных с разделяемыми ресурсами
[admin database dump](../export-import/tools-dump.md#db) | Выгрузка метаданных и данных базы данных в файловую систему
[admin database list](../commands/admin-database.md#list) | Список баз данных кластера
[admin database options](../commands/admin-database.md#options) | Доступные варианты ресурсов базы данных
[admin database quotas get](../commands/admin-database.md#quotas-get) | Просмотр квот базы данных
[admin database quotas set](../commands/admin-database.md#quotas-set) | Изменение квот базы данных
[admin database remove](../commands/admin-database.md#remove) | Удаление базы данных
[admin database restore](../export-import/tools-restore.md#db) | Восстановление метаданных и данных базы данных из файловой системы
[admin database status](../commands/admin-database.md#status) | Состояние и ресурсы базы данных
[admin database storage-units add](../commands/admin-database.md#storage-units-add) | Добавление групп хранения
[admin database storage-units remove](../commands/admin-database.md#storage-units-remove) | Уменьшение числа групп хранения

### admin node {#admin-node}

Команда / подкоманда | Краткое описание
--- | ---
[admin node config init](../commands/configuration/node/init.md) | Инициализация конфигурации [узла](../../../concepts/glossary.md#node)
[admin node cordon](../commands/admin-node.md#cordon) | **[Экспериментально]** Запрет на размещение новых таблеток на узле
[admin node drain](../commands/admin-node.md#drain) | **[Экспериментально]** Перенос таблеток с узла
[admin node get](../commands/admin-node.md#get) | **[Экспериментально]** Информация об узле по ID
[admin node list](../commands/admin-node.md#list) | **[Экспериментально]** Список узлов кластера

### admin tablet [Экспериментально] {#admin-tablet}

Команда / подкоманда | Краткое описание
--- | ---
[admin tablet execute](../commands/admin-tablet.md#execute) | Выполнение программы MiniKQL на таблетке
[admin tablet restart](../commands/admin-tablet.md#restart) | Перезапуск таблетки

### auth, config {#auth-config}

Команда / подкоманда | Краткое описание
--- | ---
[auth get-token](../auth-get-token.md) | Получение [аутентификационного токена](../../../concepts/glossary.md#auth-token) из параметров аутентификации
[config completion](../commands/config-completion.md) | Генерация скрипта автодополнения команд
[config info](../commands/config-info.md) | Просмотр [параметров соединения](../connect.md)
[config profile activate](../profile/activate.md) | Активация [профиля](../profile/index.md)
[config profile create](../profile/create.md) | Создание [профиля](../profile/index.md)
[config profile delete](../profile/create.md) | Удаление [профиля](../profile/index.md)
[config profile deactivate](../profile/activate.md) | Деактивация текущего активного [профиля](../profile/index.md)
[config profile get](../profile/list-and-get.md) | Получение параметров [профиля](../profile/index.md)
[config profile list](../profile/list-and-get.md) | Список [профилей](../profile/index.md)
[config profile replace](../profile/create.md) | Создание или замена [профиля](../profile/index.md) с новыми значениями параметров
[config profile set](../profile/activate.md) | Синоним команды `config profile activate`
[config profile update](../profile/create.md) | Обновление существующего [профиля](../profile/index.md)

### debug, discovery {#debug-discovery}

Команда / подкоманда | Краткое описание
--- | ---
[debug latency](../commands/debug.md#latency) | Проверка базовой задержки с переменным количеством параллельных запросов
[debug ping](../commands/debug.md#ping) | Проверка доступности {{ ydb-short-name }}
[discovery list](../commands/discovery-list.md) | Список эндпоинтов
[discovery whoami](../commands/discovery-whoami.md) | Проверка аутентификации

### export, import {#export-import}

Команда / подкоманда | Краткое описание
--- | ---
[export nfs](../export-import/export-nfs.md) | Экспорт данных на сетевую файловую систему NFS
[export s3](../export-import/export-s3.md) | Экспорт данных в хранилище S3
[import file csv](../export-import/import-file.md) | Импорт данных из CSV-файла
[import file json](../export-import/import-file.md) | Импорт данных из JSON-файла
[import file parquet](../export-import/import-file.md) | Импорт данных из Parquet-файла
[import file tsv](../export-import/import-file.md) | Импорт данных из TSV-файла
[import nfs](../export-import/import-nfs.md) | Импорт данных из сетевой файловой системы NFS
[import s3](../export-import/import-s3.md) | Импорт данных из хранилища S3

### init, monitoring, operation {#init-monitoring-operation}

Команда / подкоманда | Краткое описание
--- | ---
[init](../profile/create.md) | Инициализация CLI, создание [профиля](../profile/index.md)
[monitoring healthcheck](../commands/monitoring-healthcheck.md) | Проверка состояния базы
[operation cancel](../operation-cancel.md) | Прерывание исполнения фоновой операции
[operation forget](../operation-forget.md) | Удаление фоновой операции из списка
[operation get](../operation-get.md) | Статус фоновой операции
[operation list](../operation-list.md) | Список фоновых операций

### scheme {#scheme}

Команда / подкоманда | Краткое описание
--- | ---
[scheme cp](../commands/scheme-cp.md) | Копирование строковой таблицы или директории со строковыми таблицами
[scheme describe](../commands/scheme-describe.md) | Описание объекта схемы данных
[scheme ls](../commands/scheme-ls.md) | Список объектов схемы данных
[scheme mkdir](../commands/dir.md#mkdir) | Создание директории
[scheme permissions chown](../commands/scheme-permissions.md#chown) | Смена владельца объекта или дерева объектов
[scheme permissions clear](../commands/scheme-permissions.md#clear) | Очистка разрешений
[scheme permissions grant](../commands/scheme-permissions.md#grant-revoke) | Предоставление разрешения
[scheme permissions revoke](../commands/scheme-permissions.md#grant-revoke) | Удаление разрешения
[scheme permissions set](../commands/scheme-permissions.md#set) | Установка разрешений
[scheme permissions list](../commands/scheme-permissions.md#list) | Просмотр разрешений
[scheme permissions clear-inheritance](../commands/scheme-permissions.md#clear-inheritance) | Запрет наследования разрешений
[scheme permissions set-inheritance](../commands/scheme-permissions.md#set-inheritance) | Установка наследования разрешений
[scheme rm](../commands/scheme-rm.md) | Удаление объекта схемы или дерева объектов
[scheme rmdir](../commands/dir.md#rmdir) | Удаление директории

### scripting, sql {#scripting-sql}

Команда / подкоманда | Краткое описание
--- | ---
[scripting yql](../scripting-yql.md) | Выполнение YQL-скрипта (команда устарела, используйте [`ydb sql`](../sql.md))
[sql](../sql.md) | Выполнение любого запроса

### table {#table}

Команда / подкоманда | Краткое описание
--- | ---
[table attribute add](../table-attribute-add.md) | Добавление атрибута для строковой или колоночной [таблицы](../../../concepts/glossary.md#table)
[table attribute drop](../table-attribute-drop.md) | Удаление атрибута у строковой или колоночной [таблицы](../../../concepts/glossary.md#table)
[table drop](../table-drop.md) | Удаление строковой или колоночной [таблицы](../../../concepts/glossary.md#table)
[table index add global-async](../commands/secondary_index.md#add) | Добавление асинхронного [вторичного индекса](../../../concepts/glossary.md#secondary-index) для строковых [таблиц](../../../concepts/glossary.md#row-oriented-table)
[table index add global-sync](../commands/secondary_index.md#add) | Добавление синхронного [вторичного индекса](../../../concepts/glossary.md#secondary-index) для строковых [таблиц](../../../concepts/glossary.md#row-oriented-table)
[table index drop](../commands/secondary_index.md#drop) | Удаление [вторичного индекса](../../../concepts/glossary.md#secondary-index) у строковых [таблиц](../../../concepts/glossary.md#row-oriented-table)
[table index rename](../commands/secondary_index.md#rename) | Переименование [вторичного индекса](../../../concepts/glossary.md#secondary-index) для указанной [таблицы](../../../concepts/glossary.md#table)
[table query execute](../table-query-execute.md) | Исполнение YQL-запроса (команда устарела, используйте [`ydb sql`](../sql.md))
[table query explain](../commands/explain-plan.md) | Получение плана исполнения YQL-запроса (команда устарела, используйте [`ydb sql --explain`](../sql.md))
[table read](../commands/readtable.md) | Потоковое чтение строковой [таблицы](../../../concepts/glossary.md#row-oriented-table)
[table ttl set](../table-ttl-set.md) | Установка параметров [TTL](../../../concepts/glossary.md#ttl) для строковых и колоночных [таблиц](../../../concepts/glossary.md#table)
[table ttl reset](../table-ttl-reset.md) | Сброс параметров [TTL](../../../concepts/glossary.md#ttl) для строковых и колоночных [таблиц](../../../concepts/glossary.md#table)

### tools {#tools}

Команда / подкоманда | Краткое описание
--- | ---
[tools copy](../tools-copy.md) | Копирование [таблиц](../../../concepts/glossary.md#table)
[tools dump](../export-import/tools-dump.md#schema-objects) | Выгрузка отдельных схемных объектов в файловую систему
[tools infer csv](../tools-infer.md) | Генерация текста запроса `CREATE TABLE SQL` из CSV файла
[tools rename](../commands/tools/rename.md) | Переименование строковых [таблиц](../../../concepts/glossary.md#row-oriented-table)
[tools restore](../export-import/tools-restore.md#schema-objects) | Восстановление отдельных схемных объектов из файловой системы

### topic {#topic}

Команда / подкоманда | Краткое описание
--- | ---
[topic create](../topic-create.md) | Создание [топика](../../../concepts/glossary.md#topic)
[topic alter](../topic-alter.md) | Модификация параметров [топика](../../../concepts/glossary.md#topic) и перечня [читателей](../../../concepts/glossary.md#consumer)
[topic drop](../topic-drop.md) | Удаление [топика](../../../concepts/glossary.md#topic)
[topic consumer add](../topic-consumer-add.md) | Добавление [читателя](../../../concepts/glossary.md#consumer) в [топик](../../../concepts/glossary.md#topic)
[topic consumer describe](../topic-consumer-describe.md) | Описание [читателя](../../../concepts/glossary.md#consumer) [топика](../../../concepts/glossary.md#topic)
[topic consumer drop](../topic-consumer-drop.md) | Удаление [читателя](../../../concepts/glossary.md#consumer) из [топика](../../../concepts/glossary.md#topic)
[topic consumer offset commit](../topic-consumer-offset-commit.md) | Сохранение [смещения](../../../concepts/glossary.md#offset) чтения
[topic consumer offset reset](../topic-consumer-offset-reset.md) | Сброс позиции чтения во всех партициях топика
[topic read](../topic-read.md) | Чтение сообщений из [топика](../../../concepts/glossary.md#topic)
[topic write](../topic-write.md) | Запись сообщений в [топик](../../../concepts/glossary.md#topic)

{% if ydb-cli == "ydb" %}

### update, version {#update-version}

Команда / подкоманда | Краткое описание
--- | ---
[update](../commands/service.md) | Обновление {{ ydb-short-name }} CLI
[version](../commands/service.md) | Вывод информации о версии {{ ydb-short-name }} CLI

{% endif %}

### workload {#workload}

Команда / подкоманда | Краткое описание
--- | ---
[workload clickbench init](../workload-click-bench.md#init) | Создание и инициализация [таблиц](../../../concepts/glossary.md#table) для нагрузки `Clickbench`
[workload clickbench import files](../workload-click-bench.md#load) | Загрузка набора данных `Clickbench` из файлов
[workload clickbench run](../workload-click-bench.md#run) | Выполнение бенчмарка `Clickbench`
[workload clickbench clean](../workload-click-bench.md#cleanup) | Удаление [таблиц](../../../concepts/glossary.md#table), созданных на этапе инициализации нагрузки `Clickbench`
[workload splitmerge init](../workload-splitmerge.md#init) | Создание и инициализация [таблиц](../../../concepts/glossary.md#table) для нагрузки split/merge
[workload splitmerge run](../workload-splitmerge.md#run) | Запуск одного из видов нагрузки split/merge
[workload splitmerge clean](../workload-splitmerge.md#clean) | Удаление [таблиц](../../../concepts/glossary.md#table), созданных на этапе инициализации нагрузки split/merge
[workload kv init](../workload-kv.md#init) | Создание и инициализация [таблиц](../../../concepts/glossary.md#table) для `Key-Value` нагрузки
[workload kv run upsert](../workload-kv.md#upsert-kv) | Вставка случайных кортежей в [таблицу](../../../concepts/glossary.md#table) при помощи конструкции `UPSERT` в `Key-Value` нагрузке
[workload kv run insert](../workload-kv.md#insert-kv) | Вставка случайных кортежей в [таблицу](../../../concepts/glossary.md#table) при помощи конструкции `INSERT` в `Key-Value` нагрузке
[workload kv run mixed](../workload-kv.md#mixed-kv) | Одновременная вставка и чтение кортежей с проверкой успешности чтения записанных данных в `Key-Value` нагрузке
[workload kv run read-rows](../workload-kv.md#read-rows-kv) | Выполнение ReadRows запросов, возвращающих строки по точному совпадению [первичного ключа](../../../concepts/glossary.md#primary-key) в `Key-Value` нагрузке
[workload kv run select](../workload-kv.md#select-kv) | Выборка данных, возвращающих строки по точному совпадению [первичного ключа](../../../concepts/glossary.md#primary-key) в `Key-Value` нагрузке
[workload kv clean](../workload-kv.md#clean) | Удаление [таблиц](../../../concepts/glossary.md#table), созданных на этапе инициализации `Key-Value` нагрузки
[workload log init](../workload-log.md#init) | Создание и инициализация [таблиц](../../../concepts/glossary.md#table) для `Log` нагрузки
[workload log import generator](../workload-log.md#load-generator) | Генератор случайных данных в `Log` нагрузке
[workload log run bulk-upsert](../workload-log.md#run-bulk-upsert) | Массовая вставка случайных строк в [таблицу](../../../concepts/glossary.md#table) около текущего времени в `Log` нагрузке
[workload log run delete](../workload-log.md#run-delete) | Выполнение запросов `DELETE` по сгенерированным значениям в нагрузке `Log`
[workload log run insert](../workload-log.md#run-insert) | Вставка случайных строк в [таблицу](../../../concepts/glossary.md#table) около текущего времени в `Log` нагрузке с помощью команды `INSERT`
[workload log run upsert](../workload-log.md#run-upsert) | Вставка случайных строк в [таблицу](../../../concepts/glossary.md#table) около текущего времени в `Log` нагрузке с помощью команды `UPSERT`
[workload log run select](../workload-log.md#run-select) | Выполнение набора аналитических запросов для анализа логов: подсчет записей, агрегация по уровням, сервисам и компонентам, анализ метаданных и временные диапазоны в `Log` нагрузке
[workload log clean](../workload-log.md#cleanup) | Удаление [таблиц](../../../concepts/glossary.md#table), созданных на этапе инициализации `Log` нагрузки
[workload query init](../workload-query.md#init) | Инициализация [таблиц](../../../concepts/glossary.md#table) и их конфигураций для `Query` нагрузки
[workload query import](../workload-query.md#load) | Заполнение [таблиц](../../../concepts/glossary.md#table) данными для `Query` нагрузки
[workload query run](../workload-query.md#run) | Запуск нагрузочного тестирования `Query` нагрузки
[workload query clean](../workload-query.md#cleanup) | Удаление [таблиц](../../../concepts/glossary.md#table), используемых для `Query` нагрузки
[workload stock init](../commands/workload/stock.md#init) | Создание и инициализация [таблиц](../../../concepts/glossary.md#table) для `Stock` нагрузки
[workload stock run add-rand-order](../commands/workload/stock.md#insert-random-order) | Вставка заказов со случайным ID без их обработки в `Stock` нагрузке
[workload stock run put-rand-order](../commands/workload/stock.md#submit-random-order) | Отправка случайных заказов с обработкой в `Stock` нагрузке
[workload stock run put-same-order](../commands/workload/stock.md#submit-same-order) | Отправка заказов с одинаковыми продуктами в `Stock` нагрузке
[workload stock run rand-user-hist](../commands/workload/stock.md#get-random-customer-history) | Выборка заказов случайного клиента в `Stock` нагрузке
[workload stock run user-hist](../commands/workload/stock.md#get-customer-history) | Выборка заказов 10000-го клиента в `Stock` нагрузке
[workload stock clean](../commands/workload/stock.md#clean) | Удаление [таблиц](../../../concepts/glossary.md#table), созданных на этапе инициализации `Stock` нагрузки
[workload topic init](../workload-topic.md#init) | Создание и инициализация [топика](../../../concepts/glossary.md#topic) для `Topic` нагрузки
[workload topic run full](../workload-topic.md#run-full) | Выполнение полной нагрузки на [топик](../../../concepts/glossary.md#topic) с одновременным чтением и записью сообщений в `Topic` нагрузке
[workload topic run read](../workload-topic.md#run-read) | Выполнение нагрузки на чтение сообщений из [топика](../../../concepts/glossary.md#topic) в `Topic` нагрузке
[workload topic run write](../workload-topic.md#run-write) | Выполнение нагрузки на запись сообщений в [топик](../../../concepts/glossary.md#topic) в `Topic` нагрузке
[workload topic clean](../workload-topic.md#clean) | Удаление [топика](../../../concepts/glossary.md#topic), созданного на этапе инициализации `Topic` нагрузки
[workload tpcc init](../workload-tpcc.md#init) | Создание и инициализация [таблиц](../../../concepts/glossary.md#table) для бенчмарка `TPC-C`
[workload tpcc import](../workload-tpcc.md#load) | Заполнение [таблиц](../../../concepts/glossary.md#table) начальными данными бенчмарка `TPC-C`
[workload tpcc check](../workload-tpcc.md#consistency_check) | Проверка согласованности данных `TPC-C`
[workload tpcc run](../workload-tpcc.md#run) | Запуск бенчмарка `TPC-C`
[workload tpcc clean](../workload-tpcc.md#cleanup) | Удаление [таблиц](../../../concepts/glossary.md#table), созданных бенчмарком `TPC-C`
[workload tpcds init](../workload-tpcds.md#init) | Создание и инициализация [таблиц](../../../concepts/glossary.md#table) для бенчмарка  `TPC-DS`
[workload tpcds import generator](../workload-tpcds.md#load) | Генерация набора данных `TPC-DS` с помощью встроенного генератора
[workload tpcds run](../workload-tpcds.md#run) | Выполнение бенчмарка `TPC-DS`
[workload tpcds clean](../workload-tpcds.md#cleanup) | Удаление [таблиц](../../../concepts/glossary.md#table), созданных на этапе инициализации `TPC-DS`
[workload tpch init](../workload-tpch.md#init) | Создание и инициализация [таблиц](../../../concepts/glossary.md#table) для бенчмарка `TPC-H`
[workload tpch import generator](../workload-tpch.md#load) | Генерация набора данных `TPC-H` с помощью встроенного генератора
[workload tpch run](../workload-tpch.md#run) | Выполнение бенчмарка `TPC-H`
[workload tpch clean](../workload-tpch.md#cleanup) | Удаление [таблиц](../../../concepts/glossary.md#table), созданных на этапе инициализации `TPC-H`
[workload transfer topic-to-table init](../workload-transfer.md#init) | Создание и инициализация [топика](../../../concepts/glossary.md#topic) с консьюмерами и [таблиц](../../../concepts/glossary.md#table) для нагрузки на передачу данных из топика в таблицу
[workload transfer topic-to-table run](../workload-transfer.md#run) | Запуск нагрузки с чтением сообщений из [топика](../../../concepts/glossary.md#topic) и записью в [таблицу](../../../concepts/glossary.md#table) в транзакциях
[workload transfer topic-to-table clean](../workload-transfer.md#clean) | Удаление [топика](../../../concepts/glossary.md#topic) и [таблиц](../../../concepts/glossary.md#table), созданных на этапе инициализации
[workload vector init](../workload-vector.md#init) | Создание и инициализация [таблиц](../../../concepts/glossary.md#table) для `Vector` нагрузки
[workload vector import files](../workload-vector.md#load-files) | Импорт векторов из файлов
[workload vector import generator](../workload-vector.md#load-generator) | Генерация векторов для тестирования
[workload vector build-index](../workload-vector.md#build-index) | Построение векторного индекса
[workload vector drop-index](../workload-vector.md#drop-index) | Удаление векторного индекса
[workload vector run select](../workload-vector.md#run-select) | Получение топ-K векторов в `Vector` нагрузке
[workload vector run upsert](../workload-vector.md#run-upsert) | Upsert векторных строк в [таблицу](../../../concepts/glossary.md#table) в `Vector` нагрузке
[workload vector clean](../workload-vector.md#cleanup) | Удаление [таблиц](../../../concepts/glossary.md#table), созданных на этапе инициализации `Vector` нагрузки
[workload fulltext init](../workload-fulltext.md#init) | Создание и инициализация [таблиц](../../../concepts/glossary.md#table) для `Fulltext` нагрузки
[workload fulltext import files](../workload-fulltext.md#load-files) | Импорт полнотекстовых данных из файлов в `Fulltext` нагрузке
[workload fulltext import generator](../workload-fulltext.md#load-generator) | Генерация синтетических текстовых данных с помощью модели цепи Маркова в `Fulltext` нагрузке
[workload fulltext run select](../workload-fulltext.md#run-select) | Выполнение полнотекстовых поисковых запросов в `Fulltext` нагрузке
[workload fulltext run upsert](../workload-fulltext.md#run-upsert) | Вставка или обновление документов в [таблице](../../../concepts/glossary.md#table) в `Fulltext` нагрузке
[workload fulltext clean](../workload-fulltext.md#cleanup) | Удаление [таблиц](../../../concepts/glossary.md#table), созданных на этапе инициализации `Fulltext` нагрузки
[workload fulltext model](../workload-fulltext.md#model) | Построение модели цепи Маркова из текстового датасета для `Fulltext` нагрузки

### yql {#yql}

Команда / подкоманда | Краткое описание
--- | ---
[yql](../yql.md) | Выполнение YQL-скрипта с поддержкой стриминга (команда устарела, используйте [`ydb sql`](../sql.md))
