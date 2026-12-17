# Монтирование диска между cell NBS1 и NBS2

Локальные рабочие заметки, актуализированы 17 декабря 2026 года. Под
MountSession здесь понимается создание клиентской сессии через
`StartEndpoint` и `MountVolume`. Endpoint находится в cell 1 с NBS1,
а диск — в cell 2.

Текущие исходники: NBS1 main
`7126f9749a3f9a69236abe06c90753dd033ce2b9` в `/home/yudovmaksim/nbs1`;
YDB/NBS2 `6746b1dd0fe1fce06d4cd286f1eb446880d4b6f9` плюс текущие правки
документации в `/home/yudovmaksim/ydbwork/ydb`. Версии последнего E2E
указаны отдельно ниже. После исправления замечаний PR и повторного E2E
нужно подготовить переносимое описание для кода, PR или тикета; этот файл
пока сохраняет локальные пути.

## Обычный cells путь через NBS1 сервис

1. `StartEndpoint` вызывает `CellManager::DescribeVolume`. Запросы идут
   в локальный сервис и настроенные соседние cell. Первый подходящий успешный
   ответ определяет cell диска. Ответ содержит `Volume` и `CellId`, а не адрес
   хоста для последующего Mount.
2. По `CellId` выбирается живой хост A второго cell. Предпочтение отдаётся
   настроенным хостам; при их недоступности используются ранее обнаруженные.
   A может отличаться от ответившего на Describe и от хоста таблетки.
   Соединение с A создаётся **до** отправки `MountVolume`.
3. NBS1-сервис на A выполняет Mount и отправляет `AddClient` в volume-таблетку
   диска через tablet pipe. Таблетка может находиться на другом хосте B.
   `AddClientResponse.TabletHost` передаётся в `MountVolumeResponse.TabletHost`.
   `WaitReady` возможен в ветках запуска или ожидания таблетки, но не обязателен
   для каждого Mount.
4. Если B отличается от A, соединение начинает переход на B. Его запускает
   `TCellConnection::OnMountResponse`; наличие observer для этого не требуется.
5. Подключение к B готовится асинхронно; Mount не ждёт завершения перехода.
   Пока новое подключение готовится, запросы идут через A. Затем меняются
   маршруты управляющих запросов и I/O. Уже отправленные запросы сохраняют
   старый маршрут. При неудаче подготовки соединение остаётся на A.

```text
Первый Mount: cell 1 NBS1 → cell 2 сервис A → tablet pipe → volume на B
После перехода, если на B NBS1: cell 1 NBS1 → сервис B → tablet pipe → volume
После перехода, если на B NBS2: cell 1 NBS1 → gRPC frontend B → partition
```

Это переход клиентского соединения, а не перенос таблетки или данных диска.
После переключения Mount отправляется на `B:port` по RPC
`/NCloud.NBlockStore.NProto.TBlockStoreService/MountVolume`. Клиент не выбирает
между NBS1 и NBS2: обработчик определяется сервисом, слушающим этот адрес.
Порт берётся из конфигурации второго cell, а не из ответа Mount.

Сам `StartMigration` не выполняет Mount или Unmount и не вызывает методы
таблетки. Если до первого I/O сервис B ещё не получил успешный Mount, он
возвращает `E_BS_INVALID_SESSION`, клиент делает remount через B и повторяет
I/O. Remount также может произойти по таймеру до первого I/O.
Если на B NBS1, remount повторно вызывает `AddClient` с тем же `ClientId`
через другой pipe. Если на B frontend NBS2, действует путь сессии партиции,
описанный ниже. NBS1-сервис A, принимавший первоначальный Mount, после
переключения перестаёт получать активность клиента. По таймауту неактивности
он может удалить свою регистрацию через `RemoveClient`. NBS1 с endpoint
в cell 1 при этом продолжает работать.

## Remount через frontend NBS2

Простой вариант MVP — разместить volume и partition на одном узле, в одном
процессе `ydbd` на B. Volume сейчас возвращает собственный `FQDNHostName()`,
а frontend ищет partition в локальном registry своего процесса. Совместное
размещение только на одной физической машине с разными `ydbd` этого не обеспечивает.
Frontend должен быть включён, а partition — готова и опубликована в его registry.

1. Первый Mount через A создаёт сессию NBS1-сервиса и регистрацию в volume.
   Он не монтирует сессию партиции NBS2.
2. После переключения клиенту нужен успешный Mount на B. В локальном прогоне
   11 декабря remount произошёл по таймеру через четыре секунды до первого
   I/O. Если раньше приходит I/O со старым `SessionId` от A, проверка
   `TPartitionSession::AcquireIoBackend` возвращает `E_BS_INVALID_SESSION`,
   после чего NBS1 делает remount и повторяет I/O.
3. gRPC-адаптер NBS2 передаёт
   `MountVolume` во frontend, тот вызывает `registration.Control->Mount`,
   а актор partition — `Session->Mount`.
4. Partition возвращает свой `SessionId`. Клиент сохраняет его; Read/Write
   с этим идентификатором идут в backend партиции через fast path. Для
   проверки рабочего I/O нужно дождаться перехода на B и успешного Mount
   во frontend. Один успешный первоначальный Mount через A этого не гарантирует.

Общая логика сессии уже находится в `TPartitionSession` и
`TPartitionSessionState`; frontend доставляет команды владельцу сессии.
Для этого пути переносить логику во volume или отправлять из volume ещё один
gRPC Mount не требуется. Поздний `RemoveClient` от A сейчас меняет только
`ClientPipes` в volume и не закрывает сессию партиции на B.

Cells-клиент NBS1 ставит `Headers.CellId`, очищает `EncryptionSpec` и выставляет
`ForceDisableEncryption=true`; этот флаг принимается frontend. Общая
`ValidateMountParameters` вызывается и для `AddClient`, и для `MountVolume`:
разрешены доступ `READ_WRITE`, mount mode `LOCAL` или `REMOTE`, нулевые
mount/fill sequence numbers и fill generation, отсутствие mount flags и
throttling flag. Требуется непустой `ClientId`. Во frontend дополнительно
отклоняются token и параметры шифрования, кроме отсутствующего шифрования.
Полноценная семантика writer generations и fencing не реализована.

Реальная сессия partition допускает только один `ClientId`: Mount другого
клиента при активной сессии возвращает `E_BS_MOUNT_CONFLICT`. Ранний Mount
через volume проверяет только существующие регистрации; после их очистки
другой ClientId может получить S_OK до последующего конфликта на frontend.
Такой многоклиентный сценарий исключён требованиями текущего MVP.

## Настройка адреса frontend

В файле `--cells-file` NBS1 первого cell нужно согласовать `GrpcPort` второго
cell с фактическим основным gRPC-портом `ydbd` на B. Порт общий для A и B;
переопределения порта для отдельного хоста сейчас нет. B, обнаруженный через
`TabletHost`, наследует эти настройки и не обязан присутствовать в `Hosts`.

Пример фрагмента cells-конфига с портом `31001` (`CellsEnabled` должен быть включён):

```protobuf
Cells {
    CellId: "cell-2"
    GrpcPort: 31001
    SecureGrpcPort: 0
    Transport: CELL_DATA_TRANSPORT_GRPC
    Hosts { Fqdn: "host-a" }
}
```

В проверенном NBS1 main поле `HostMigrationEnabled` удалено, его номер 13
зарезервирован в `cells.proto`; переключение на TabletHost выполняется
автоматически. Этот параметр ещё присутствует в сохранённых конфигах прогона
11 декабря, но добавлять его в текущий конфиг не нужно.

NBS1-сервис A также должен принимать запросы на `31001`, напрямую или через
прокси. На B нужны следующие настройки YDB в дополнение к конфигурации NBS2:

```yaml
grpc_config:
  port: 31001
nbs_config:
  enabled: true
  nbs_frontend_config:
    enabled: true
```

`--grpc-port` переопределяет значение YAML. В `scripts/run_ydb_local.sh`
compute-узел запускается с `--grpc-port 31001`, поэтому для него нужно сверять
именно этот порт. Совместимый сервис публикуется при сборке с
`YDB_EMBEDDED_NBS_ENABLED` на основном незашифрованном `GRpcConfig.Port`;
на TLS-порту и дополнительных gRPC endpoints этой регистрации сейчас нет.
Поэтому `SecureGrpcPort` в cells должен быть нулевым: ненулевое значение имеет
приоритет над `GrpcPort`. Изменения файла cells применяются при запуске NBS1.

Проверка запущенного стенда:

- На NBS1 первого cell открыть `/blockstore/cells`: сверить загруженные
  столбцы `gRPC` и `Secure gRPC`, после миграции проверить B в `Intercell mounts`.
- На B выполнить `ss -ltnp 'sport = :31001'`: слушателем должен быть нужный `ydbd`.
- С первого cell вызвать собранный клиент NBS1:
  `/home/yudovmaksim/nbs1/cloud/blockstore/apps/client/blockstore-client ping --config /dev/null --host host-b --port 31001`.
  Ожидается `OK`. Ping поддерживает и NBS1, поэтому его нужно сопоставить с PID
  слушателя; при debug-логировании gRPC NBS2 пишет
  `ClassicNbsGrpc incoming request: Ping`.

## Ограничения перехода

Требования текущего MVP:

- Один диск, одна активная сессия одного client/writer. Multi-client и writer
  handoff в этот этап не входят.
- Фиксированное размещение: volume и partition находятся в одном процессе
  ydbd, frontend включён. Динамическое размещение и восстановление маршрута
  не считаются готовыми возможностями MVP.
- После создания VolumeConfig неизменяем. `AlterBlockStoreVolume`, включая
  resize, изменение набора partition и metadata, запрещён на уровне требований;
  программного отказа не добавлено. Нарушение может дать ложный успех,
  расхождение геометрии, ошибки I/O или падение ydbd при добавлении partition.
  Повторная доставка UpdateVolumeConfig с прежней конфигурацией допускается.
- Состояние сессии partition хранится в памяти и теряется при пересоздании
  partition или перезапуске процесса. Persistence, полноценные writer fencing
  и автоматическое recovery пока отсутствуют; для стенда допустимо ручное
  восстановление. Frontend возвращает `InactiveClientsTimeout=0`, таймера
  истечения сессии partition нет. Промежуточной является реализация сессий.

Совместное размещение и согласованные порты обеспечивают маршрут после
завершения переключения. Прозрачная работа всего перехода пока не обеспечена:
Mount не ждёт миграцию, и ранний I/O через A попадает в volume-заглушку с
`E_NOT_IMPLEMENTED`. При обычных настройках NBS1 это ошибка запроса, а не
автоматический remount: тот срабатывает на `E_BS_INVALID_SESSION`.

Frontend NBS2 поддерживает `Ping`, `MountVolume`, `UnmountVolume`, `ReadBlocks`
и `WriteBlocks`; `ZeroBlocks` и `DescribeVolume` в этом gRPC subset отсутствуют.
Поэтому первоначальный Describe в описанном сценарии обслуживает NBS1-сервис
второго cell. I/O допускает только нулевые flags/replica options и запросы
не более 32 MiB; checkpoints и write checksums не поддерживаются.

## Что проверено

11 декабря прошёл локальный E2E с двумя логическими cells на одной машине:
NBS1 main `7126f9749a3f9a69236abe06c90753dd033ce2b9` и
YDB `ce4a9d9fd74b1714a6314a42f8873cac3c9f37b2`. Проверены создание диска,
обнаружение и StartEndpoint через NBS1, переход по TabletHost, remount во
frontend, NBD read/write, гостевой direct I/O в QEMU и StopEndpoint/Unmount.
Remount произошёл по таймеру до I/O; восстановление после
`E_BS_INVALID_SESSION` в этом прогоне отдельно не воспроизводилось.

В локальном стенде NBS1 второго cell слушал `[::1]:12135`; для frontend NBS2
на том же порту клиент использовал FQDN с локальным IPv4-адресом.
Использовались один динамический slot NBS2 для
совместного размещения volume/partition, `DisableLocalService` на NBS1,
явные конфиги и gRPC без TLS. Вспомогательные изменения скриптов и поведение
гостевой ВМ описаны в
[отчёте прогона](/home/yudovmaksim/documents/nbs1-cross-cell/VALIDATION-2026-12-11.md).
TCP relay и статический Nbs2DataRoute не использовались.

Исправления замечаний PR 17 декабря проверены unit-тестами; повторный E2E
на итоговых ревизиях ещё предстоит. Тест на нескольких ВМ, RDMA, рестарты и
writer fencing этим локальным прогоном не подтверждены.

## Интерфейс volume таблетки NBS2 для этого пути

Когда NBS1-сервис второго cell обращается к volume-таблетке NBS2, та должна
понимать события NBS1 с исходными числовыми ID и protobuf-полями. Добавленные
обработчики обеспечивают базовую совместимость; полный I/O через этот путь
пока не реализован.

| Методы | Текущее поведение NBS2 |
| --- | --- |
| `AddClient` | Проверяет DiskId и параметры Mount, регистрирует `ClientId` на конкретном pipe. Повторы того же ClientId разрешены; при существующей регистрации другого ClientId возвращает `E_BS_MOUNT_CONFLICT`. Возвращает `Volume`, `TabletId`, `TabletHost`. |
| `RemoveClient` | Удаляет регистрацию только своего pipe, не затрагивает другие pipe и сессию партиции. Повторное удаление даёт `S_ALREADY`. |
| `WaitReady` | Проверяет сохранённые метаданные, возвращает описание диска. До настройки даёт `E_REJECTED`; готовность партиции не ждёт. |
| `StatVolume` | Проверяет DiskId и сохранённые metadata, возвращает `Volume` либо ошибку. Статистика partition и список активных сессий не заполняются; готовность partition не ждёт. |
| `ReadBlocks`, `WriteBlocks`, `ZeroBlocks` | Возвращают `E_NOT_IMPLEMENTED`. Для рабочего I/O в этом MVP нужен переход на frontend NBS2. |

Регистрации клиентов хранятся в памяти, теряются при рестарте и удаляются
сразу при разрыве pipe. Поддерживаемое подмножество режимов доступа, mount
flags и sequence/generation numbers проверяется; расширенная семантика этих
параметров и специальное поведение `IsMonRequest` не реализованы. Метаданные
диска сохраняются в БД вместе с идентификатором partition. Регистрация в
volume не создаёт `SessionId` NBS2 и не открывает доступ к backend партиции.
Пустые `ClientPipes` или `StatVolume.Clients` не доказывают отсутствие
активной сессии partition; безопасное удаление занятого диска этой правкой
не обеспечивается.

`ReadBlocksLocal` и `WriteBlocksLocal` для этого tablet-pipe интерфейса
не добавлены: NBS1 преобразует буферы процесса в сериализуемые `ReadBlocks`
и `WriteBlocks` перед таким переходом. Внутренние локальные операции NBS2
уже существуют. Статистика, чекпойнты и административные методы переходом
соединения не инициируются.

## Исторический MVP путь напрямую во frontend NBS2

Вариант NBS1 с `StaticNbs2Disk`, `Nbs2DataRoute` и `CreateNbs2Endpoint` есть
в коммите `bc75d4533040f24a2e8aa3c630abc31152af0c3a`. В нём Describe может
вернуть статический `Host` и `GrpcPort` NBS2. Тогда endpoint
направляет Mount и I/O сразу в совместимый gRPC frontend NBS2, обходя выбор A
и обычный `CreateConnection` cells. Этот frontend использует сессию партиции
и fast path; добавленные методы volume-таблетки в этом пути не участвуют.
В проверенном NBS1 main `7126f9749a3f9a69236abe06c90753dd033ce2b9` этих
изменений нет. Наличие варианта определяется исходниками, а не именем checkout.
Локальный прогон 11 декабря использовал обычный cells-путь из main.

Исторический исходник доступен в локальном Git:

```bash
git -C /home/yudovmaksim/nbs1 show bc75d4533040f24a2e8aa3c630abc31152af0c3a:cloud/blockstore/libs/endpoints/session_manager.cpp
```

## Ссылки на код

- NBS1: [выбор соединения до Mount](/home/yudovmaksim/nbs1/cloud/blockstore/libs/endpoints/session_manager.cpp:905), [переход по TabletHost](/home/yudovmaksim/nbs1/cloud/blockstore/libs/cells/impl/connection.cpp:480), [remount при INVALID_SESSION](/home/yudovmaksim/nbs1/cloud/blockstore/libs/client/session.cpp:972).
- NBS2: [обработчики volume](../cloud/blockstore/libs/storage/volume/volume_actor.cpp), [контракты событий](cloud/blockstore/libs/storage/api/volume.h), [frontend и сессия партиции](../cloud/blockstore/libs/nbs_frontend/blockstore_facade.cpp).
- Сессия NBS2: [команда Mount в partition](../cloud/blockstore/libs/storage/partition_direct_tablet/partition_direct_actor.cpp#L918), [создание и проверка сессии](../cloud/blockstore/libs/storage/partition_direct/session/partition_session_state.cpp#L77), [gRPC-пути и тесты](../../../services/nbs/classic_grpc_service_ut.cpp#L285).
- Порты: [наследование cells-настроек](/home/yudovmaksim/nbs1/cloud/blockstore/libs/cells/iface/config.cpp:174), [выбор gRPC или TLS](/home/yudovmaksim/nbs1/cloud/blockstore/libs/cells/impl/endpoint_bootstrap_impl.cpp:39), [регистрация frontend в ydbd](../../../core/driver_lib/run/run.cpp#L1460), [переопределение порта CLI](../../../core/driver_lib/run/config_parser.cpp#L156), [запуск compute-узла](../scripts/run_ydb_local.sh#L213).
