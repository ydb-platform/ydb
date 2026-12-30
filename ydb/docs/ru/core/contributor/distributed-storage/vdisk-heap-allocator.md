# Heap-аллокатор VDisk

{% if feature_flags.enable_v_disk_heap_allocator == false %}
{% note warning "Экспериментальная функциональность" %}

Функциональность находится в разработке и по умолчанию выключена флагом [`enable_vdisk_heap_allocator`](../../reference/configuration/feature_flags.md). Её поведение может измениться без сохранения обратной совместимости, а сама функциональность может так и не стать общедоступной. Включение флага может привести к ошибкам, нестабильной работе кластера или невозможности сменить версию YDB. Не включайте флаг в production-кластерах. [Подробнее](../../reference/configuration/feature_flags.md#experimental).

{% endnote %}
{% endif %}

В статье описана внутренняя реализация heap-аллокатора. Настройка, мониторинг и совместимость при откате приведены в [эксплуатационной статье](../../devops/concepts/vdisk-heap-allocator.md).

## Размещение данных {#utilization-model}

По умолчанию крупный [LogoBlob](../../concepts/glossary.md#logoblob) занимает слот фиксированного размера из выбранного класса. Неиспользуемый хвост этого слота нельзя отдать другому блобу. Heap-аллокатор использует непрерывные экстенты переменного размера, выровненные по блокам записи [PDisk](../../concepts/glossary.md#pdisk). Это устраняет большую часть округления до класса размера, кроме необходимого выравнивания.

В одних общих чанках могут находиться крупные блобы и небольшие [SST](../../concepts/glossary.md#sst) метаданных: SST Blocks содержат блокировки поколений таблеток, а SST Barriers содержат барьеры сборки мусора. Старые слоты фиксированного размера и новые экстенты переменного размера доступны для чтения в любом режиме выделения.

После освобождения экстентов переменного размера свободное место может стать фрагментированным. Чтобы освободить малозаполненные чанки, дефрагментация читает и переписывает актуальные крупные блобы, а компакшн переписывает метаданные.

## Выбор режима при запуске {#configuration}

Для выделения экстентов переменного размера необходимы одновременно включённый фича-флаг и число ведущих дисков, превышающее порядковый номер VDisk в группе. Режим выбирается независимо при запуске каждого VDisk.

| Настройка | Значение по умолчанию | Назначение |
| --- | --- | --- |
| `feature_flags.enable_vdisk_heap_allocator` | `false` | Разрешает heap-аллокатор. Имя в protobuf: `EnableVDiskHeapAllocator`. Флаг имеет пометку `RequireRestart`. |
| `blob_storage_config.vdisk_heap_allocator_num_leading_disks` | `0` | Выбирает VDisk с порядковыми номерами от 0 до N-1 в каждой группе. |
| Настройка пула `VDiskHeapAllocatorNumLeadingDisks` | Наследует глобальное число | Заменяет глобальное число для одного пула хранения, включая явно заданное значение 0. |

Изменение конфигурации не перезапускает работающие VDisk. Новое число дисков вступает в силу при следующем запуске VDisk после того, как NodeWarden получит обновлённую конфигурацию.

Если узел хранения был отключён при изменении настройки пула, при последующем запуске его VDisk могут использовать кешированную конфигурацию со старым значением. Более позднее обновление BS_CONTROLLER заменит запись, но не перезапустит и не перенастроит уже работающий VDisk. После получения NodeWarden обновлённой записи такой VDisk необходимо перезапустить и проверить счётчики режима.

## Смешанный режим и восстановление {#mixed-mode}

Включение и отключение меняет только новые выделения. VDisk может неограниченно долго содержать оба формата, а VDisk в одной группе хранения могут использовать разные режимы. Восстановление после перезапуска поддерживает оба формата независимо от режима новых записей. Обычный компакшн и дефрагментация могут постепенно переписать существующие экстенты.

## Исходный код и тесты {#source-and-test-map}

Модульные тесты и сценарии на кластере разработки проверяют выделение места, восстановление, дефрагментацию, повторные перезапуски, смешанные группы, компакшн метаданных и настройки пулов.

| Область | Исходный код |
| --- | --- |
| Выделение места и восстановление | [Stripe heap](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/huge/blobstorage_hullhugestripe.cpp), [восстановление HugeKeeper](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/huge/blobstorage_hullhugerecovery.cpp) |
| Дефрагментация и размещение SST | [Дефрагментация](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/defrag/defrag_search.h), [компакшн](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullcompactworker.h) |
| Настройка и включение | [NodeWarden](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/nodewarden/node_warden_vdisk.cpp), [фича-флаг](https://github.com/ydb-platform/ydb/blob/main/ydb/core/protos/feature_flags.proto), [DSTool](https://github.com/ydb-platform/ydb/blob/main/ydb/apps/dstool/lib/dstool_cmd_pool_set.py) |
| Тесты | [Сценарии на кластере разработки](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/ut_blobstorage/heap_allocator.cpp), [модульные тесты аллокатора](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/huge/blobstorage_hullhugestripe_ut.cpp), [модульные тесты дефрагментации](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/defrag/defrag_search_ut.cpp) |
