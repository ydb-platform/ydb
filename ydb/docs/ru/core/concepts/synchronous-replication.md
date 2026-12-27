# Синхронная репликация

{% include [feature_enterprise.md](../_includes/feature_enterprise.md) %}

В [режиме bridge](bridge.md) {{ ydb-short-name }} синхронно реплицирует данные между частями одного кластера, которые называются *pile*. Каждый pile использует собственную [топологию хранения](topology.md#cluster-config). Запись в [хранилище в режиме bridge](bridge.md#storage-pools) должна пройти в каждом участвующем pile. Если один из них недоступен, обработка запросов приостанавливается до его отключения от репликации.

Подробнее об [устройстве режима bridge и обработке отказов](bridge.md#description).
