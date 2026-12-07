# Загрузка {{ ydb-short-name }} CLI

[{{ ydb-short-name }} CLI](../reference/ydb-cli/index.md) (`ydb`) — утилита командной строки для работы с базами данных {{ ydb-short-name }}. Распространяется под [лицензией Apache 2.0](https://github.com/ydb-platform/ydb/blob/main/LICENSE).

{% note tip %}

Рекомендуемый способ установки {{ ydb-short-name }} CLI — с помощью [скрипта установки](../reference/ydb-cli/install.md). Скрипт автоматически скачает подходящий бинарный файл и добавит его в `PATH`.

{% endnote %}

## Linux (amd64)

#|
|| Версия | Дата выпуска | Скачать | Список изменений ||
<<<<<<< HEAD
=======
|| v.2.36.0 | 26.11.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.36.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-36-0) ||
|| v.2.35.0 | 30.10.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.35.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-35-0) ||
|| v.2.34.0 | 18.10.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.34.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-34-0) ||
|| v.2.33.0 | 23.06.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.33.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-33-0) ||
|| v.2.32.0 | 22.06.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.32.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-32-0) ||
>>>>>>> a406622c4dd (Add release notes for YDB CLI 2.36.0 (#61011))
|| v.2.31.0 | 20.04.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.31.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-31-0) ||
|| v.2.30.0 | 07.04.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.30.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-30-0) ||
|| v.2.29.0 | 11.02.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.29.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-29-0) ||
|| v.2.28.0 | 19.12.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.28.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-28-0) ||
|| v.2.27.0 | 30.10.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.27.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-27-0) ||
|| v.2.26.0 | 25.09.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.26.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-26-0) ||
|| v.2.25.0 | 01.09.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.25.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-25-0) ||
|| v.2.24.1 | 28.07.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.24.1/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-24-1) ||
|| v.2.24.0 | 23.07.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.24.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-24-0) ||
|| v.2.23.0 | 16.07.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.23.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-23-0) ||
|| v.2.22.1 | 17.06.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.22.1/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-22-1) ||
|| v.2.22.0 | 04.06.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.22.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-22-0) ||
|| v.2.21.0 | 22.05.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.21.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-21-0) ||
|| v.2.20.0 | 05.03.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.20.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-20-0) ||
|| v.2.19.0 | 05.02.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.19.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-19-0) ||
|| v.2.18.0 | 24.12.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.18.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-18-0) ||
|| v.2.17.0 | 04.12.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.17.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-17-0) ||
|| v.2.16.0 | 26.11.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.16.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-16-0) ||
|| v.2.15.0 | 17.10.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.15.0/linux/amd64/ydb) | ||
|| v.2.14.0 | 03.10.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.14.0/linux/amd64/ydb) | ||
|| v.2.13.0 | 23.09.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.13.0/linux/amd64/ydb) | ||
|| v.2.12.0 | 19.09.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.12.0/linux/amd64/ydb) | ||
|| v.2.11.0 | 15.07.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.11.0/linux/amd64/ydb) | ||
|| v.2.10.0 | 24.06.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.10.0/linux/amd64/ydb) | [См. список](../changelog-cli.md#2-10-0) ||
|#

## Linux (arm64)

#|
|| Версия | Дата выпуска | Скачать | Список изменений ||
<<<<<<< HEAD
=======
|| v.2.36.0 | 26.11.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.36.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-36-0) ||
|| v.2.35.0 | 30.10.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.35.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-35-0) ||
|| v.2.34.0 | 18.10.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.34.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-34-0) ||
|| v.2.33.0 | 23.06.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.33.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-33-0) ||
|| v.2.32.0 | 22.06.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.32.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-32-0) ||
>>>>>>> a406622c4dd (Add release notes for YDB CLI 2.36.0 (#61011))
|| v.2.31.0 | 20.04.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.31.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-31-0) ||
|| v.2.30.0 | 07.04.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.30.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-30-0) ||
|| v.2.29.0 | 11.02.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.29.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-29-0) ||
|| v.2.28.0 | 19.12.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.28.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-28-0) ||
|| v.2.27.0 | 30.10.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.27.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-27-0) ||
|| v.2.26.0 | 25.09.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.26.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-26-0) ||
|| v.2.25.0 | 01.09.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.25.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-25-0) ||
|| v.2.24.1 | 28.07.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.24.1/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-24-1) ||
|| v.2.24.0 | 23.07.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.24.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-24-0) ||
|| v.2.23.0 | 16.07.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.23.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-23-0) ||
|| v.2.22.1 | 17.06.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.22.1/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-22-1) ||
|| v.2.22.0 | 04.06.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.22.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-22-0) ||
|| v.2.21.0 | 22.05.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.21.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-21-0) ||
|| v.2.20.0 | 05.03.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.20.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-20-0) ||
|| v.2.19.0 | 05.02.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.19.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-19-0) ||
|| v.2.18.0 | 24.12.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.18.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-18-0) ||
|| v.2.17.0 | 04.12.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.17.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-17-0) ||
|| v.2.16.0 | 26.11.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.16.0/linux/arm64/ydb) | [См. список](../changelog-cli.md#2-16-0) ||
|| v.2.15.0 | 17.10.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.15.0/linux/arm64/ydb) | ||
|| v.2.14.0 | 03.10.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.14.0/linux/arm64/ydb) | ||
|#

## macOS (Intel)

Используйте бинарный файл amd64, если ваш Mac на базе процессора Intel.

#|
|| Версия | Дата выпуска | Скачать | Список изменений ||
<<<<<<< HEAD
=======
|| v.2.36.0 | 26.11.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.36.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-36-0) ||
|| v.2.35.0 | 30.10.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.35.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-35-0) ||
|| v.2.34.0 | 18.10.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.34.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-34-0) ||
|| v.2.33.0 | 23.06.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.33.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-33-0) ||
|| v.2.32.0 | 22.06.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.32.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-32-0) ||
>>>>>>> a406622c4dd (Add release notes for YDB CLI 2.36.0 (#61011))
|| v.2.31.0 | 20.04.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.31.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-31-0) ||
|| v.2.30.0 | 07.04.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.30.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-30-0) ||
|| v.2.29.0 | 11.02.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.29.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-29-0) ||
|| v.2.28.0 | 19.12.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.28.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-28-0) ||
|| v.2.27.0 | 30.10.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.27.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-27-0) ||
|| v.2.26.0 | 25.09.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.26.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-26-0) ||
|| v.2.25.0 | 01.09.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.25.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-25-0) ||
|| v.2.24.1 | 28.07.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.24.1/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-24-1) ||
|| v.2.24.0 | 23.07.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.24.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-24-0) ||
|| v.2.23.0 | 16.07.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.23.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-23-0) ||
|| v.2.22.1 | 17.06.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.22.1/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-22-1) ||
|| v.2.22.0 | 04.06.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.22.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-22-0) ||
|| v.2.21.0 | 22.05.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.21.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-21-0) ||
|| v.2.20.0 | 05.03.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.20.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-20-0) ||
|| v.2.19.0 | 05.02.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.19.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-19-0) ||
|| v.2.18.0 | 24.12.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.18.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-18-0) ||
|| v.2.17.0 | 04.12.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.17.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-17-0) ||
|| v.2.16.0 | 26.11.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.16.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-16-0) ||
|| v.2.15.0 | 17.10.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.15.0/darwin/amd64/ydb) | ||
|| v.2.14.0 | 03.10.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.14.0/darwin/amd64/ydb) | ||
|| v.2.13.0 | 23.09.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.13.0/darwin/amd64/ydb) | ||
|| v.2.12.0 | 19.09.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.12.0/darwin/amd64/ydb) | ||
|| v.2.11.0 | 15.07.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.11.0/darwin/amd64/ydb) | ||
|| v.2.10.0 | 24.06.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.10.0/darwin/amd64/ydb) | [См. список](../changelog-cli.md#2-10-0) ||
|#

## macOS (Apple Silicon)

Используйте бинарный файл arm64, если ваш Mac на базе процессора Apple Silicon (M1, M2 или более поздние).

#|
|| Версия | Дата выпуска | Скачать | Список изменений ||
<<<<<<< HEAD
=======
|| v.2.36.0 | 26.11.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.36.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-36-0) ||
|| v.2.35.0 | 30.10.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.35.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-35-0) ||
|| v.2.34.0 | 18.10.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.34.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-34-0) ||
|| v.2.33.0 | 23.06.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.33.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-33-0) ||
|| v.2.32.0 | 22.06.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.32.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-32-0) ||
>>>>>>> a406622c4dd (Add release notes for YDB CLI 2.36.0 (#61011))
|| v.2.31.0 | 20.04.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.31.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-31-0) ||
|| v.2.30.0 | 07.04.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.30.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-30-0) ||
|| v.2.29.0 | 11.02.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.29.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-29-0) ||
|| v.2.28.0 | 19.12.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.28.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-28-0) ||
|| v.2.27.0 | 30.10.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.27.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-27-0) ||
|| v.2.26.0 | 25.09.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.26.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-26-0) ||
|| v.2.25.0 | 01.09.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.25.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-25-0) ||
|| v.2.24.1 | 28.07.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.24.1/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-24-1) ||
|| v.2.24.0 | 23.07.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.24.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-24-0) ||
|| v.2.23.0 | 16.07.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.23.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-23-0) ||
|| v.2.22.1 | 17.06.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.22.1/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-22-1) ||
|| v.2.22.0 | 04.06.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.22.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-22-0) ||
|| v.2.21.0 | 22.05.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.21.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-21-0) ||
|| v.2.20.0 | 05.03.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.20.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-20-0) ||
|| v.2.19.0 | 05.02.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.19.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-19-0) ||
|| v.2.18.0 | 24.12.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.18.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-18-0) ||
|| v.2.17.0 | 04.12.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.17.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-17-0) ||
|| v.2.16.0 | 26.11.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.16.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-16-0) ||
|| v.2.15.0 | 17.10.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.15.0/darwin/arm64/ydb) | ||
|| v.2.14.0 | 03.10.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.14.0/darwin/arm64/ydb) | ||
|| v.2.13.0 | 23.09.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.13.0/darwin/arm64/ydb) | ||
|| v.2.12.0 | 19.09.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.12.0/darwin/arm64/ydb) | ||
|| v.2.11.0 | 15.07.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.11.0/darwin/arm64/ydb) | ||
|| v.2.10.0 | 24.06.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.10.0/darwin/arm64/ydb) | [См. список](../changelog-cli.md#2-10-0) ||
|#

## Windows

#|
|| Версия | Дата выпуска | Скачать | Список изменений ||
<<<<<<< HEAD
=======
|| v.2.36.0 | 26.11.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.36.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-36-0) ||
|| v.2.35.0 | 30.10.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.35.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-35-0) ||
|| v.2.34.0 | 18.10.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.34.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-34-0) ||
|| v.2.33.0 | 23.06.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.33.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-33-0) ||
|| v.2.32.0 | 22.06.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.32.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-32-0) ||
>>>>>>> a406622c4dd (Add release notes for YDB CLI 2.36.0 (#61011))
|| v.2.31.0 | 20.04.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.31.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-31-0) ||
|| v.2.30.0 | 07.04.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.30.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-30-0) ||
|| v.2.29.0 | 11.02.2026 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.29.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-29-0) ||
|| v.2.28.0 | 19.12.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.28.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-28-0) ||
|| v.2.27.0 | 30.10.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.27.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-27-0) ||
|| v.2.26.0 | 25.09.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.26.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-26-0) ||
|| v.2.25.0 | 01.09.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.25.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-25-0) ||
|| v.2.24.1 | 28.07.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.24.1/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-24-1) ||
|| v.2.24.0 | 23.07.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.24.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-24-0) ||
|| v.2.23.0 | 16.07.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.23.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-23-0) ||
|| v.2.22.1 | 17.06.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.22.1/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-22-1) ||
|| v.2.22.0 | 04.06.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.22.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-22-0) ||
|| v.2.21.0 | 22.05.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.21.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-21-0) ||
|| v.2.20.0 | 05.03.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.20.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-20-0) ||
|| v.2.19.0 | 05.02.2025 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.19.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-19-0) ||
|| v.2.18.0 | 24.12.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.18.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-18-0) ||
|| v.2.17.0 | 04.12.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.17.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-17-0) ||
|| v.2.16.0 | 26.11.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.16.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-16-0) ||
|| v.2.15.0 | 17.10.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.15.0/windows/amd64/ydb.exe) | ||
|| v.2.14.0 | 03.10.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.14.0/windows/amd64/ydb.exe) | ||
|| v.2.13.0 | 23.09.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.13.0/windows/amd64/ydb.exe) | ||
|| v.2.12.0 | 19.09.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.12.0/windows/amd64/ydb.exe) | ||
|| v.2.11.0 | 15.07.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.11.0/windows/amd64/ydb.exe) | ||
|| v.2.10.0 | 24.06.24 | [Бинарный файл](https://storage.yandexcloud.net/yandexcloud-ydb/release/2.10.0/windows/amd64/ydb.exe) | [См. список](../changelog-cli.md#2-10-0) ||
|#
