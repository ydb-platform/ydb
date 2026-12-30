# Команды ydbd

Исполняемый файл `ydbd` объединяет сервер {{ ydb-short-name }}, встроенный клиент и служебные утилиты.

Команда | Назначение
--- | ---
[`ydbd server`](server.md) | Запускает статический или динамический узел {{ ydb-short-name }}.
[`ydbd client`](client.md) | Выполняет команды {{ ydb-short-name }} CLI без отдельной установки клиента.
[`ydbd tools`](tools.md) | Проверяет локальную конфигурацию, работает с дисками и выполняет служебные операции через внутренние API сервера.

Скачать сервер: [YDB Open-Source Database](../../downloads/ydb-open-source-database.md) или [Yandex Enterprise Database](../../downloads/yandex-enterprise-database.md).

Чтобы посмотреть справку, выполните `ydbd --help` или добавьте `--help` к нужной команде, например `ydbd server --help`.
