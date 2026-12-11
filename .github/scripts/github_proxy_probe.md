# GitHub proxy probe

Шаг `Probe GitHub speed` запускается до checkout при заданном `GH_PROXY_URL`.
Он ждёт первых данных от GitHub до 45 с и замеряет скорость до 15 с.
Пауза от 5 с к концу замера незавершённой загрузки считается зависанием.
После замера процесс clone убивается, каталог пробы удаляется.

Probe проверяет proxy при скорости GitHub ниже 1 МБ/с, ошибке или зависании.
Рабочий proxy выбирается при сбое GitHub или при более высокой скорости.
Успешный proxy без замера скорости берём только если прямой маршрут упал;
иначе остаёмся на GitHub. При успешном прямом clone без замера — GitHub.

`GH_PROXY_PROXY_STATUS` — причина замера proxy (`skipped`, `sample completed`,
`pack stalled`, `git error (...)` и т.п.). `GH_PROXY_PROXY_MBPS=0.00` при
`status=skipped` значит, что proxy не меряли, а не нулевой transfer.

После сбоя checkout повторяется один раз через другой маршрут, если задан
`GH_PROXY_URL`. Перед повтором шаг `Switch checkout route` останавливает
оставшийся git с cwd в workspace, дожидается его выхода и очищает каталог. Лимит на попытку —
15 минут, а для `rebase` с полной историей — 60 минут. Git прерывает
HTTP-передачу при скорости ниже 1 КиБ/с в течение минуты.

Тест `.github/scripts/tests/test_github_proxy_probe.py` проверяет логику
probe и совпадение встроенных скриптов probe и switch в пяти workflow.
