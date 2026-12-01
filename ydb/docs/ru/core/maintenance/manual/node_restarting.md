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

Перед заменой оборудования [проверьте возможность остановки процесса {{ ydb-short-name }}](#restart_process). Запрос с флагом `--dry` выполняет только предварительную проверку.

Если перед заменой нужно освободить хост от VDisk, установите для параметра [`cms_config.sentinel_config.evict_vdisks_status`](../../reference/configuration/cms_config.md#evict-vdisks-status) значение `MAINTENANCE`. В этом режиме при [плановом переносе VDisk](../../devops/concepts/selfheal-storage.md#planned-maintenance) исправные PDisk сохраняют статус `ACTIVE`.

1. Выполните команду с флагом `--evict-vdisks`, чтобы запустить перенос и запросить разрешение на обслуживание одного хоста.

    ```bash
    ydbd cms request restart host <node_id> --user <user> --duration 60 --evict-vdisks
    ```

    Укажите идентификатор узла на этом хосте вместо `<node_id>` и имя пользователя CMS вместо `<user>`. Параметр `--duration 60` задаёт срок действия разрешения в минутах.

1. Если CMS вернула `DISALLOW_TEMP` и `RequestId`, сохраните идентификатор и проверяйте тот же запрос с тем же именем пользователя.

    ```bash
    ydbd cms request check <request_id> --user <user>
    ```

    Подставьте значение `RequestId` вместо `<request_id>`.

1. Дождитесь ответа `ALLOW` и завершения репликации. Выключайте хост, пока действует разрешение CMS.

Чтобы отключение динамического узла не оказало влияние на обработку запросов, необходимо перед отключением выполнить мягкий перенос (drain) таблеток с этого узла.

Стоит перейти на страницу [Hive web-viewer](../../reference/ydb-ui/hive.md).
После нажатия на кнопку "View Nodes" отобразится список всех узлов.

Перед отключением узла, сначала требуется отключить перевоз таблеток через кнопку Active, после чего нажать Drain и дождаться увоза всех таблеток.
