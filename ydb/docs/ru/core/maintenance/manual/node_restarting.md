# Безопасный рестарт и выключение узлов

## Остановка/рестарт процесса {{ ydb-short-name }} на узле {#restart_process}

Чтобы убедиться, что процесс можно остановить, надо выполнить следующие шаги.

1. Перейти в узел по ssh.

1. Выполнить команду

    ```bash
    ydbd cms request restart host {node_id} --user {user} --duration 60 --dry --reason 'some-reason'
    ```

    При разрешение выведет `ALLOW`.

1. Остановить процесс

    ```bash
    sudo service ydbd stop
    ```

1. Если потребуется, запустить процесс

   ```bash
    sudo service ydbd start
    ```

## Замена оборудования {#replace-hardware}

Перед заменой оборудования [проверьте возможность остановки процесса {{ ydb-short-name }}](#restart_process). В команде с флагом `--dry` вместо `{node_id}` укажите имя хоста, под которым он зарегистрирован в CMS. Тогда CMS проверит все узлы на хосте. Числовой идентификатор ограничивает проверку одним узлом. Запрос с `--dry` выполняет только предварительную проверку и не даёт разрешения на выключение хоста.

По умолчанию для [планового переноса VDisk](../../devops/concepts/selfheal-storage.md#planned-maintenance) используется режим `FAULTY`. В этом режиме [Sentinel](../../concepts/glossary.md#cms) помечает даже исправные [PDisk](../../concepts/glossary.md#pdisk) как неисправные. При одновременном обслуживании нескольких PDisk одной группы хранения число дисков со статусом `FAULTY` может превысить предел, заданный [моделью отказа](../../concepts/topology.md#cluster-config), и заблокировать перенос VDisk.

Чтобы избежать такой ситуации, установите для параметра [`cms_config.sentinel_config.evict_vdisks_status`](../../reference/configuration/cms_config.md#evict-vdisks-status) значение `MAINTENANCE`. Исправные PDisk сохраняют статус `ACTIVE` и не учитываются как неисправные при проверке модели отказа. [SelfHeal](../../devops/concepts/selfheal-storage.md) переносит VDisk внутри группы по очереди, проверяя отказоустойчивость перед каждым переносом.

Если перед заменой оборудования нужно освободить хост от VDisk, выполните следующие действия.

1. До начала переноса определите, какие группы хранения он затронет. Выполните команду [{{ ydb-short-name }} DSTool](../../reference/ydb-dstool/index.md). Она показывает VDisk только [динамических групп](../../concepts/glossary.md#dynamic-group).

    ```bash
    ydb-dstool -e grpcs://ydb-02.example.com:2135 vdisk list --columns GroupId FQDN VSlotStatus
    ```

    Вместо `grpcs://ydb-02.example.com:2135` укажите [эндпоинт](../../reference/ydb-dstool/connect.md#endpoints) узла хранения вашего кластера. Найдите все строки, в которых `FQDN` совпадает с именем обслуживаемого хоста (в примере `ydb-01.example.com`), и сохраните значения `GroupId`.

1. Запросите в CMS разрешение на обслуживание хоста. Флаг `--evict-vdisks` запускает перенос VDisk.

    ```bash
    ydbd cms request restart host ydb-01.example.com --user admin --duration 60 --evict-vdisks
    ```

    Укажите имя обслуживаемого хоста вместо `ydb-01.example.com` и имя пользователя CMS вместо `admin`. В этом примере разрешение действует 60 минут с момента выдачи (`--duration 60`).

1. Если CMS вернула `DISALLOW_TEMP` и `RequestId`, сохраните идентификатор запроса. Проверяйте запрос с тем же именем пользователя, пока CMS не вернёт `ALLOW`.

    ```bash
    ydbd cms request check admin-r-123 --user admin
    ```

    Вместо `admin-r-123` подставьте полученный `RequestId`.

1. После получения `ALLOW` повторите команду `vdisk list` из первого шага. Разрешение CMS не гарантирует завершения репликации. Для каждого сохранённого `GroupId` найдите строки по всем хостам и дождитесь, пока в каждой из них будет `VSlotStatus = READY`. Статус `REPLICATING` означает, что репликация ещё идёт.

1. Если на хосте есть динамические узлы, откройте [Hive web-viewer](../../reference/ydb-ui/hive.md) и нажмите **View Nodes**. Отключите **Active** для всех динамических узлов на этом хосте, чтобы запретить размещение на них новых [таблеток](../../concepts/glossary.md#tablet). Затем нажмите **Drain** для каждого из этих узлов и дождитесь переноса всех таблеток на другие узлы.

1. Убедитесь, что разрешение CMS всё ещё действует, и выключите хост.
