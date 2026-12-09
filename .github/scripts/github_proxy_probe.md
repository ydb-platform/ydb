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

При изменении скрипта обновите `PROBE_SHA256` во всех шагах `Probe GitHub speed`
(`sha256sum .github/scripts/github_proxy_probe.py`). После merge версия
публикуется автоматически; публикацию также можно повторить вручную с `main`.
До публикации, а также при недоступности S3 или неверном хеше, checkout остаётся
прямым. Для отката верните `PROBE_SHA256` ранее опубликованной версии.
