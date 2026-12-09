# Публикация GitHub proxy probe

Исходник: `github_proxy_probe.py`. Workflow `publish_github_proxy_probe.yml`
публикует его из `main` в Yandex Cloud Object Storage. Раннеры скачивают его
до checkout без S3-ключей.

Используются настройки S3 для CI-артефактов: `AWS_ENDPOINT`, `AWS_BUCKET`
и секреты `AWS_KEY_ID`, `AWS_KEY_VALUE`. Секреты получает только шаг
публикации. `public-read` выставляется на сам объект probe, не на весь бакет.
Не удаляйте активные версии через lifecycle policy.

Версия — SHA-256 содержимого. Workflow создаёт объект
`ci-tools/github-proxy-probe/<sha256>/probe.py` без перезаписи и проверяет, что
публичный URL отдаёт правильные байты. Повторный запуск с тем же содержимым
проверяет уже опубликованный объект.

Канал выбирается по ветке workflow (`github.ref`, базовая ветка для
`pull_request_target`):

- `dev/ci-github-proxy-probe-test` читает `GH_PROXY_PROBE_TEST_SHA256`.
- Остальные ветки читают `GH_PROXY_PROBE_PROD_SHA256`.

Изменения скрипта в `main` публикуются автоматически, но не активируются сами.
Для публикации тестовой версии запустите workflow с `main` и выберите `test`:
он возьмёт скрипт из `dev/ci-github-proxy-probe-test`. Обновите только
переменную тестового канала на SHA-256 из итогов публикации:

```shell
gh variable set GH_PROXY_PROBE_TEST_SHA256 --repo ydb-platform/ydb --body "$sha"
```

Для активации версии, опубликованной из `main`, обновите
`GH_PROXY_PROBE_PROD_SHA256` на SHA-256 этой версии.

Для отката верните прежний SHA-256. При пустой переменной канала,
недоступности S3 или несовпадении хеша checkout остаётся прямым.
