# Атрибуты базы данных

Команды `admin database attribute` позволяют просматривать, задавать и удалять атрибуты базы данных. Атрибут состоит из имени и строкового значения. Вместо `attribute` можно написать `attr`.

Укажите [параметры подключения](../connect.md) явно или выберите [профиль](../profile/index.md) с помощью `-p`. По умолчанию команда работает с базой из `-d` или выбранного профиля. Чтобы указать другую базу или подключиться без `-d`, передайте абсолютный путь в `--database-path PATH`. Опция `--timeout DURATION` задаёт таймаут операции, например `30s`.

Перед изменениями `set` и `delete` запрашивают подтверждение. Чтобы пропустить запрос, используйте [глобальную опцию](global-options.md) `-y` (`--assume-yes`).

## Просмотр атрибутов {#get}

Команда `get` (синоним `list`) выводит все атрибуты по одному на строку в формате `имя: значение`. Если атрибутов нет, вывод пуст.

```bash
{{ ydb-cli }} [global options...] admin database attribute get [--database-path PATH] [--timeout DURATION]
```

## Установка атрибутов {#set}

Команда `set` добавляет новые атрибуты и обновляет значения существующих. Передайте одну или несколько пар `NAME=VALUE` через пробел. Каждая пара должна содержать ровно один знак `=`. Команда удаляет пробелы по краям значения и отклоняет пустые значения. Если имя повторяется, используется последнее значение.

```bash
{{ ydb-cli }} [global options...] admin database attribute set [--database-path PATH] [--timeout DURATION] NAME=VALUE [NAME=VALUE ...]
```

## Удаление атрибутов {#delete}

Команда `delete` (синонимы `del`, `remove`, `rm`) удаляет один или несколько атрибутов. Передайте имена через пробел без значений.

```bash
{{ ydb-cli }} [global options...] admin database attribute delete [--database-path PATH] [--timeout DURATION] NAME [NAME ...]
```

## Пример {#example}

В тестовой базе данных `/Root/test` нет атрибутов. Задайте атрибут `stage` со значением `test` и запросите список атрибутов.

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
