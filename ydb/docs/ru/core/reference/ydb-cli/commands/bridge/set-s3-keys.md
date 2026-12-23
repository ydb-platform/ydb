# admin cluster bridge set-s3-keys

{% include [feature_enterprise.md](../../../../_includes/feature_enterprise.md) %}

Команда устанавливает или заменяет ключи доступа к S3 для резервного [pile](../../../../concepts/glossary.md#pile) в режиме [bridge](../../../../concepts/bridge.md).

{% include [experimental-command](../_includes/experimental-command.md) %}

{% include [danger-warning](../_includes/danger-warning.md) %}

```bash
{{ ydb-cli }} [global options] -y admin cluster bridge set-s3-keys --pile <name> --from-stdin
```

Команда читает ключи из стандартного ввода, поэтому для подтверждения операции требуется [глобальная опция](../global-options.md) `-y` (`--assume-yes`).

| Обязательная опция команды | Описание |
| --- | --- |
| `--pile <name>` | Имя резервного pile. |
| `--from-stdin` | Читать JSON из стандартного ввода. Передайте данные через перенаправление из файла или конвейер. Интерактивный ввод не поддерживается. |

JSON-объект должен содержать ровно два поля: `access_key` и `secret_key`. Значения обоих полей должны быть непустыми строками.
