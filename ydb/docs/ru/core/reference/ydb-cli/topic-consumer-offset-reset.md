# Сброс позиции чтения

Команда `topic consumer offset reset` меняет [позицию чтения](../../concepts/datamodel/topic.md#consumer-offset) указанного читателя во всех партициях топика и закрывает его активные сессии чтения. Чтобы сохранить смещение только в одной партиции, используйте [`topic consumer offset commit`](topic-consumer-offset-commit.md).

```bash
{{ ydb-cli }} [global options...] topic consumer offset reset --consumer NAME --position POSITION TOPIC
```

Укажите [глобальные параметры](commands/global-options.md), путь топика `TOPIC` и обе обязательные опции:

Опция | Описание
--- | ---
`-c`, `--consumer NAME` | Имя читателя.
`--position POSITION` | `earliest` для первого сохранившегося сообщения, `latest` для конца партиции или время записи в формате ISO 8601 (например, `2026-01-15T12:00:00Z`) или Unix в секундах. По умолчанию сервер округляет время вниз до целой секунды.

При ошибке позиции чтения в некоторых партициях уже могут измениться. Проверьте их командой [`topic consumer describe --partition-stats`](topic-consumer-describe.md).

## Пример

Чтобы читатель `my-consumer` заново прочитал сохранившиеся сообщения топика `my-topic`, выполните команду с [профилем](profile/index.md) `quickstart`:

```bash
{{ ydb-cli }} -p quickstart topic consumer offset reset --consumer my-consumer --position earliest my-topic
```

```text
OK
```
