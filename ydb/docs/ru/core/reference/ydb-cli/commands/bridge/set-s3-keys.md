# admin cluster bridge set-s3-keys

{% include [feature_enterprise.md](../../../../_includes/feature_enterprise.md) %}

Команда устанавливает или заменяет ключи доступа к S3 для резервного [pile](../../../../concepts/glossary.md#pile) в режиме [bridge](../../../../concepts/bridge.md).

{% include [danger-warning](../_includes/danger-warning.md) %}

```bash
{{ ydb-cli }} [global options] -y admin cluster bridge set-s3-keys --pile <name> --from-stdin
```

Помимо [параметров подключения](../../connect.md), укажите все три параметра:

| Параметр | Описание |
| --- | --- |
| `-y`, `--assume-yes` | Глобальная опция перед `admin`. Отключает запрос подтверждения, поскольку команда читает ключи из стандартного ввода. |
| `--pile <name>` | Имя резервного pile. |
| `--from-stdin` | Читать JSON из стандартного ввода. Передайте данные через перенаправление из файла или конвейер. Интерактивный ввод не поддерживается. |

JSON-объект должен содержать ровно два поля: `access_key` и `secret_key`. Значения обоих полей должны быть непустыми строками.
