# Монтирование диска между cell NBS1 и NBS2

Состояние на 8 октября 2026 года. Под MountSession здесь понимается создание
клиентской сессии через `StartEndpoint` и `MountVolume`. Endpoint находится
в cell 1 с NBS1, а диск — в cell 2. Для обычного cells-пути ниже используется
актуальный NBS1 из `/home/yudovmaksim/nbs1`; NBS2 находится в
`/home/yudovmaksim/ydbwork/ydb`.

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
4. Если B отличается от A и включён `HostMigrationEnabled`, соединение начинает
   переход на B. Флаг по умолчанию выключен. Переход работает без observer:
   его запускает сам `TCellConnection::OnMountResponse`.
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
таблетки. Но сервис B может ещё не знать сессию: первый I/O тогда получает
`E_BS_INVALID_SESSION`, клиент делает remount через B и повторяет I/O.
Если на B NBS1, remount повторно вызывает `AddClient` с тем же `ClientId`
через другой pipe. Если на B frontend NBS2, действует путь сессии партиции,
описанный ниже. На A старая сессия позднее может удалиться по таймауту,
вызвав `RemoveClient`.

## Remount через frontend NBS2

Простой вариант MVP — разместить volume и partition на одном узле, в одном
процессе `ydbd` на B. Volume сейчас возвращает собственный `FQDNHostName()`,
а frontend ищет partition в локальном registry своего процесса. Совместное
размещение только на одной физической машине с разными `ydbd` этого не обеспечивает.
Frontend должен быть включён, а partition — готова и опубликована в его registry.

1. Первый Mount через A создаёт сессию NBS1-сервиса и регистрацию в volume.
   Он не монтирует сессию партиции NBS2.
2. После переключения Read/Write на B приходит со старым `SessionId` от A.
   Проверка `TPartitionSession::AcquireIoBackend` возвращает
   `E_BS_INVALID_SESSION`.
3. Клиент NBS1 автоматически делает remount на B. gRPC-адаптер NBS2 передаёт
   `MountVolume` во frontend, тот вызывает `registration.Control->Mount`,
   а актор partition — `Session->Mount`.
4. Partition возвращает свой `SessionId`. Клиент сохраняет его и повторяет
   I/O с новым идентификатором; Read/Write идут в backend партиции через fast path.

Общая логика сессии уже находится в `TPartitionSession` и
`TPartitionSessionState`; frontend доставляет команды владельцу сессии.
Для этого пути переносить логику во volume или отправлять из volume ещё один
gRPC Mount не требуется. Поздний `RemoveClient` от A сейчас меняет только
`ClientPipes` в volume и не закрывает сессию партиции на B.

Cells-клиент NBS1 ставит `Headers.CellId`, очищает `EncryptionSpec` и выставляет
`ForceDisableEncryption=true`. В актуальном frontend NBS2 проверка этого флага
убрана: сам флаг принимается и игнорируется. Остальные ограничения Mount остаются:
непустой `ClientId`, доступ `READ_WRITE`, mount mode `LOCAL` или `REMOTE`,
нулевые mount/fill sequence numbers и fill generation, отсутствие mount flags,
throttling flag и token. Поддерживается одна активная сессия на диск;
Mount другого `ClientId` возвращает `E_BS_MOUNT_CONFLICT`.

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
    HostMigrationEnabled: true
    Hosts { Fqdn: "host-a" }
}
```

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
  `blockstore-client ping --config /dev/null --host host-b --port 31001`.
  Ожидается `OK`. Ping поддерживает и NBS1, поэтому его нужно сопоставить с PID
  слушателя; при debug-логировании gRPC NBS2 пишет
  `ClassicNbsGrpc incoming request: Ping`.

## Ограничения перехода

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

Проверка отдельных gRPC-путей Mount, Read/Write и Unmount: три теста
`TClassicNbsGrpcPathsTest` прошли. Полный переход A → B на двух узлах не запускался.

## Интерфейс volume таблетки NBS2 для этого пути

Когда NBS1-сервис второго cell обращается к volume-таблетке NBS2, та должна
понимать события NBS1 с исходными числовыми ID и protobuf-полями. Добавленные
обработчики обеспечивают базовую совместимость; полный I/O через этот путь
пока не реализован.

| Методы | Текущее поведение NBS2 |
| --- | --- |
| `AddClient` | Регистрирует `ClientId` на конкретном pipe, допускает повторный вызов, возвращает `Volume`, `TabletId`, `TabletHost`. |
| `RemoveClient` | Удаляет регистрацию только своего pipe, не затрагивает другие pipe и сессию партиции. Повторное удаление даёт `S_ALREADY`. |
| `WaitReady` | Проверяет сохранённые метаданные, возвращает описание диска. До настройки даёт `E_REJECTED`; готовность партиции не ждёт. |
| `ReadBlocks`, `WriteBlocks`, `ZeroBlocks` | Заглушки с `E_NOT_IMPLEMENTED`. Нужен мост к backend партиции и согласование сессий. |

Регистрации клиентов хранятся в памяти, теряются при рестарте и удаляются
сразу при разрыве pipe. Режимы доступа, mount flags, sequence numbers и
специальное поведение `IsMonRequest` не реализованы. Метаданные диска сохраняются
в БД. Регистрация в volume не создаёт `SessionId` NBS2 и не открывает доступ
к backend партиции. Связка `AddClient → сессия partition` пока отсутствует.

`ReadBlocksLocal` и `WriteBlocksLocal` для этого tablet-pipe интерфейса
не добавлены: NBS1 преобразует буферы процесса в сериализуемые `ReadBlocks`
и `WriteBlocks` перед таким переходом. Внутренние локальные операции NBS2
уже существуют. Статистика, чекпойнты и административные методы переходом
соединения не инициируются.

## Отдельный MVP путь напрямую во frontend NBS2

В `/home/yudovmaksim/nbs` есть изменения `StaticNbs2Disk` и `Nbs2DataRoute`.
Describe может вернуть статический `Host` и `GrpcPort` NBS2. Тогда endpoint
направляет Mount и I/O сразу в совместимый gRPC frontend NBS2, обходя выбор A
и обычный `CreateConnection` cells. Этот frontend использует сессию партиции
и fast path; добавленные методы volume-таблетки в этом пути не участвуют.
В `/home/yudovmaksim/nbs1` описанной статической ветки нет.

## Ссылки на код

- NBS1: [выбор соединения до Mount](/home/yudovmaksim/nbs1/cloud/blockstore/libs/endpoints/session_manager.cpp:869), [переход по TabletHost](/home/yudovmaksim/nbs1/cloud/blockstore/libs/cells/impl/connection.cpp:432), [remount при INVALID_SESSION](/home/yudovmaksim/nbs1/cloud/blockstore/libs/client/session.cpp:960).
- NBS2: [обработчики volume](../cloud/blockstore/libs/storage/volume/volume_actor.cpp), [контракты событий](cloud/blockstore/libs/storage/api/volume.h), [frontend и сессия партиции](../cloud/blockstore/libs/nbs_frontend/blockstore_facade.cpp).
- Сессия NBS2: [команда Mount в partition](../cloud/blockstore/libs/storage/partition_direct_tablet/partition_direct_actor.cpp:887), [создание и проверка сессии](../cloud/blockstore/libs/storage/partition_direct/session/partition_session_state.cpp:77), [gRPC-пути и тесты](../../../services/nbs/classic_grpc_service_ut.cpp:285).
- Порты: [наследование cells-настроек](/home/yudovmaksim/nbs1/cloud/blockstore/libs/cells/iface/config.cpp:133), [выбор gRPC или TLS](/home/yudovmaksim/nbs1/cloud/blockstore/libs/cells/impl/endpoint_bootstrap_impl.cpp:14), [регистрация frontend в ydbd](../../../core/driver_lib/run/run.cpp:1346), [переопределение порта CLI](../../../core/driver_lib/run/config_parser.cpp:156), [запуск compute-узла](../scripts/run_ydb_local.sh:205).
- Отдельный MVP: [ветка Nbs2DataRoute](/home/yudovmaksim/nbs/cloud/blockstore/libs/endpoints/session_manager.cpp:879).
