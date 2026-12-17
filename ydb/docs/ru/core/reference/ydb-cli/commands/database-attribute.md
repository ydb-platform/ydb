# Атрибуты базы данных

Команды `admin database attribute` позволяют просматривать, задавать и удалять атрибуты базы данных. Атрибут состоит из имени и строкового значения. Вместо `attribute` можно написать `attr`.

Укажите [параметры подключения](../connect.md) перед `admin`. Например, передайте эндпоинт и путь к базе данных в [глобальных параметрах](global-options.md) `-e` (`--endpoint`) и `-d` (`--database`) или явно выберите [профиль](../profile/index.md) с помощью `-p` (`--profile`). Команды не используют активный профиль по умолчанию. Отдельный путь к базе данных после команды не нужен.

Перед изменениями `set` и `delete` запрашивают подтверждение. Чтобы пропустить запрос, укажите `-y` (`--assume-yes`) перед `admin`.

## Просмотр атрибутов {#get}

Команда `get` (синоним `list`) выводит все атрибуты по одному на строку в формате `имя: значение`. Если атрибутов нет, вывод пуст.

```bash
{{ ydb-cli }} [global options...] admin database attribute get
```

## Установка атрибутов {#set}

Команда `set` добавляет новые атрибуты и обновляет значения существующих. Передайте одну или несколько пар `NAME=VALUE` через пробел. Каждая пара должна содержать ровно один знак `=`. Команда удаляет пробелы по краям значения и отклоняет пустые значения. Если имя повторяется, используется последнее значение.

```bash
{{ ydb-cli }} [global options...] admin database attribute set NAME=VALUE [NAME=VALUE ...]
```

## Удаление атрибутов {#delete}

Команда `delete` (синонимы `del`, `remove`, `rm`) удаляет один или несколько атрибутов. Передайте имена через пробел без значений.

```bash
{{ ydb-cli }} [global options...] admin database attribute delete NAME [NAME ...]
```

## Пример {#example}

В тестовой базе данных `/Root/test` нет атрибутов. Задайте атрибут `stage` со значением `test` и запросите список атрибутов. Опция `-y` отключает запрос подтверждения.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test -y admin database attribute set stage=test
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test admin database attribute get
```

```text
stage: test
```

Удалите атрибут и снова запросите список. Обе команды завершаются без вывода: атрибутов в БД больше нет.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test -y admin database attribute delete stage
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test admin database attribute get
```
