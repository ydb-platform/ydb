# Прогнозирование занимаемого места Fresh на VDisk

В статье описана внутренняя реализация упреждающего резервирования для компакшна Fresh. Настройка и наблюдаемые эффекты для операторов приведены в статье [Прогнозирование места для компакшна Fresh](../../devops/concepts/vdisk-fresh-space-projection.md).

## Оценка и резервирование {#reservation}

Небольшие блобы сначала находятся в журнале восстановления VDisk и структуре Fresh в оперативной памяти без выделения им чанков данных. Последующий [компакшн](../../concepts/glossary.md#compaction) Fresh записывает их в [SST](../../concepts/glossary.md#sst) нулевого уровня, для которых [PDisk](../../concepts/glossary.md#pdisk) выделяет чанки.

На записываемых VDisk с включённым компакшном Fresh механизм оценивает число чанков, необходимых для компакшна накопленных данных, и резервирует недостающие чанки до приёма новых клиентских записей. Запись может ожидать обработки резервирования PDisk.

| Ситуация | Результат |
| --- | --- |
| Резервирование соответствует ограничениям операции | VDisk продолжает обычную обработку записи. |
| Резервирование превысит ограничение по цвету свободного места | VDisk возвращает `OUT_OF_SPACE` до добавления Fresh-записи в журнал. |
| Компакшн использует меньше места, чем консервативная оценка | Неиспользованные чанки возвращаются PDisk. |

`OUT_OF_SPACE` является ответом отдельного VDisk. DSProxy учитывает его как ошибку этого VDisk, а итог записи зависит от кворума группы хранения.

Зарезервированные чанки сразу считаются выделенными. Прогнозирование применяет существующие ограничения операций к текущему использованию вместе с будущим результатом Fresh. Обычные записи `USER` прекращаются при `PRE_ORANGE`, обычные записи `SYSTEM` сохраняют более высокий предел до `RED`. Сборка мусора, неизбежные записи и обновления блокировок используют собственные существующие ограничения.

## Восстановление и взаимодействие с другими подсистемами {#lifecycle}

Упреждающие резервы являются состоянием приёма во время работы VDisk и не добавляют новый формат журнала восстановления или SST. К восстановленным данным Fresh такой резерв не привязан. При их компакшне необходимые чанки выделяются по требованию.

- **Крупные блобы:** место для индексной записи Fresh резервируется до выделения места под полезную нагрузку. Если резервирование отклонено, выделение полезной нагрузки не начинается.
- **Heap-аллокатор VDisk:** флаги независимы. Если результат SST метаданных размещается в heap stripe вместо выделенных чанков, неиспользованный резерв возвращается PDisk.
- **Репликация и восстановление:** часть внутренних записей намеренно обходит приём клиентских записей, чтобы репликация и восстановление могли продолжаться.
- **VDisk только для чтения и выключенный компакшн Fresh:** механизм не создаётся, поскольку такие VDisk не формируют новый результат компакшна Fresh по этому пути.

## Внутренняя диагностика {#diagnostics}

Панель **Fresh Admission** показывает ожидающие операции, активное резервирование с его ограничением по цвету и текущие отказы, пока очередь не пуста. Сведения об отказах удаляются при опустошении очереди.

- `BSVSFA01`: запрошено резервирование для приёма в Fresh.
- `BSVSFA02`: PDisk отклонил резервирование для приёма в Fresh.
- `BSHC50`: компакшну требуется больше чанков, чем было зарезервировано заранее, что возможно после внутренних записей вне механизма приёма.

[Отчёт об использовании места VDisk](../vdisk-space-report.md) помогает исследовать выделенное место. Его независимо собираемая статистика не является консистентным снимком состояния управления приёмом.

## Исходный код и тесты {#sources}

| Область | Исходный код |
| --- | --- |
| Флаг и запуск | [feature_flags.proto](https://github.com/ydb-platform/ydb/blob/main/ydb/core/protos/feature_flags.proto), [localrecovery_public.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/localrecovery/localrecovery_public.cpp) |
| Приём и ограничения по цвету | [skeleton_fresh_admission.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/skeleton/skeleton_fresh_admission.h), [skeleton_fresh_admission.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/skeleton/skeleton_fresh_admission.cpp), [blobstorage_skeleton.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/skeleton/blobstorage_skeleton.cpp), [skeleton_oos_logic.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/skeleton/skeleton_oos_logic.cpp) |
| Оценки и резервирование | [fresh_output_estimate.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/fresh/fresh_output_estimate.h), [fresh_data.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/fresh/fresh_data.h), [fresh_segment.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/fresh/fresh_segment.h) |
| Жизненный цикл компакшна | [blobstorage_hullactor.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullactor.cpp), [blobstorage_hullcompactworker.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullcompactworker.h) |

Модульные тесты проверяют оценку и учёт резерва в `fresh_output_estimate_ut.cpp` и `fresh_data_reservation_ut.cpp`; компакшн, отказ записей, прерывание и перезапуск в `fresh_space_projection.cpp`; взаимодействие с крупными блобами и Heap-аллокатором в `huge_space_admission.cpp` и `heap_allocator.cpp`. Цели тестов находятся в `ydb/core/blobstorage/vdisk/hulldb/fresh/ut` и `ydb/core/blobstorage/ut_blobstorage`.
