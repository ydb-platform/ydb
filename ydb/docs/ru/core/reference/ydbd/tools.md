# ydbd tools

Команды `ydbd tools` предназначены для низкоуровневого администрирования {{ ydb-short-name }}.

Команда | Назначение
--- | ---
`ydbd tools config validate` | Проверяет изменения [статической группы](../../concepts/glossary.md#static-group) по двум локальным файлам YAML, не применяя их.
`ydbd tools disk info` | Выводит сведения о формате локального [физического диска (PDisk)](../../concepts/glossary.md#pdisk).
`ydbd tools disk format` | Форматирует локальный диск. Существующие данные становятся недоступны.
`ydbd tools disk obliterate` | Удаляет метаданные {{ ydb-short-name }} с локального диска. Существующие данные становятся недоступны.
`ydbd tools scheme execute` | Выполняет низкоуровневые административные операции в [SchemeShard](../../concepts/glossary.md#scheme-shard). Для обычной работы со схемой используйте [`ydbd client scheme`](../ydb-cli/commands.md#scheme).
`ydbd tools admin bs` | Временная группа команд для управления [распределённым хранилищем](../../concepts/glossary.md#distributed-storage) через внутренний API сервера.
`ydbd tools admin console` | Временная группа команд для работы с [Console](../../concepts/glossary.md#console) через внутренний API сервера.
