# Администрирование кластеров

В этом разделе документации {{ ydb-short-name }} описано всё, что нужно знать для работы с кластерами {{ ydb-short-name }}.

Перед началом работы рекомендуется ознакомиться с [системными требованиями {{ ydb-short-name }}](concepts/system-requirements.md).

Основные подразделы:

* [{#T}](concepts/index.md) — дополнения к общему разделу [концепций](../concepts/index.md), актуальные для администрирования кластеров.
* [{#T}](configuration-management/index.md) — управление конфигурацией кластеров {{ ydb-short-name }}.
* [{#T}](deployment-options/index.md) — способы развёртывания кластеров {{ ydb-short-name }}.
    * **[Ansible](deployment-options/ansible/index.md)**: для развертываний на физическом оборудовании и виртуальных машинах.
    * **[Kubernetes](deployment-options/kubernetes/index.md)**: для развёртываний в контейнерах.
    * **[Вручную](deployment-options/manual/index.md)**: развертывание кластера вручную.

* [{#T}](observability/index.md) — инструменты для наблюдения за кластерами {{ ydb-short-name }}.
* [{#T}](backup-and-recovery/index.md) — резервное копирование и восстановление кластеров {{ ydb-short-name }}.
* [{#T}](migration/index.md) – выбор способа миграции между кластерами и [миграция с использованием асинхронной репликации](../recipes/async-replication/migration.md), в том числе с [первоначальной синхронизацией через резервную копию](async-replication-initial-sync.md).
* [{#T}](async-replication-initial-sync.md) – перенос первоначальных данных с помощью резервного копирования и восстановления и запуск асинхронной репликации.
