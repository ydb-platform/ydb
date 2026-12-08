# План исследований и доработки модели памяти Compute Scheduler

Документ фиксирует текущий контекст, таксономию операторов YDB/MKQL/DQ по поведению в памяти, базовые дефекты текущей реализации (`memory-scheduling/4`) и поэтапный план работ с проверкой через симулятор.

> **Правило сборки на хосте:** `ya make` не использовать; сборка и тесты только через `gn` / `ninja` (из `out/gn/main`).

---

## 1. Целевые рамки и принципы

1. **Топология:** пока целимся в **единственную БД на ноде**.
2. **`default`-пул:**
   - Всегда существует у БД (`GetOrCreateDatabase` создаёт `TDefaultPool`).
   - По умолчанию не ограничивается и не трекается как конкурирующий пул (не получает fair share и не участвует в делении между именованными пулами).
   - Потреблённая им память **обязательно вычитается** из доступного бюджета ноды: `Root->MemoryFairShare = TotalMemoryLimit - defaultPoolsUsage`.
3. **Ключевой принцип справедливости:**
   - **Не обижать Благородных в ущерб Халатным.**
   - Преждевременный спиллинг Благородных — плохо (особенно для операторов с необратимым переключением в режим спиллинга).
   - Модель должна различать поведение потребителей и при дефиците памяти в первую очередь ограничивать или убивать (OOM) Халатных.
4. **Критерий приемки:** каждый этап проверяется детерминированными прогонами в симуляторе (сначала базовые инварианты, затем дискретно-событийные сценарии со смешанной нагрузкой).

---

## 2. Таксономия операторов YDB / MKQL / DQ по поведению в памяти

Разбор реальных операторов в `ydb/library/yql/dq/` и `yql/essentials/minikql/comp_nodes/` показывает **5 различных классов поведения** (а не просто 2):

| Класс | Примеры в коде YDB | Как аллоцируют память | Реакция на давление (`avail < 0` / отказ) | Особенности и риски |
|---|---|---|---|---|
| **1. Благородные v2 (проактивные, quota-aware)** | Целевая модель `IDqOperatorMemoryQuota` (RFC `dq_memory_quota_20`, флаг `EnableOperatorMemoryQuota`; интерфейс уже проброшен в `dq_compute_memory_quota.h`, перевод операторов в процессе) | Явно зовут `RequestExtraMemory(bytes, isOptional=true)` до роста; читают числовой `GetMemoryAvailability()` | При отказе `optional` или `avail < 0` спиллят `\|avail\|` байт и зовут `TryShrinkMemory()` | Явно отличимы от Халатных по вызовам `optional=true` и возврату памяти под давлением |
| **2. Полу-благородные / реактивные (YellowZone / OOM-spillers, текущий прод)** | `DqHashCombine` (`dq_hash_combine.cpp`), `DqBlockHashJoin` (`dq_join_common.h`), `GraceJoin` (`mkql_grace_join.cpp`), `WideTopSort` (`mkql_wide_top_sort.cpp`), `WideCombine` (`mkql_wide_combine.cpp`) | Аллоцируют в `TScopedAlloc` → коллбек `IncreaseMemoryLimitCallback` зовёт **`isOptional=false` (mandatory!)**. `TDqMemoryQuota` выставляет `SetMaximumLimitValueReached(avail < 0)`, что включает `IsMemoryYellowZoneEnabled()` при `used >= 80% * Limit` | При `YellowZone` или `TMemoryLimitExceededException` переходят в спиллинг / сбрасывают батч | **Критично:** (а) ходят в шедулер с `optional=false`; (б) `MaximumLimitValueReached` обновляется только на *следующем* запросе роста; (в) у `GraceJoin` переход `InMemory → Spilling` **необратим** — разовый ложный провал `avail < 0` портит весь запрос |
| **3. Транспортные / потоковые (каналы с backpressure)** | `TChannelQuotaManager` (`kqp_query_control_plane.cpp`), `TInputDescriptor` / `TLocalChannel` (`dq_channel_service_impl.h`) | Предоплаченный пул на запрос (`tasks * lightLimit`), добор шагами по `AllocationStep` (1 MiB) с `optional=false`, допускают локальный over-quote до `10 * step`, возвращают лениво. **Единственные, кто сейчас обновляет `ExtraDemand`** | При `GetMemoryAvailability() < 0` сжимают inflight-окно (`MaxInflightBytes → ColdInflightBytes`, backpressure) и могут спиллить чанки | Удерживают буферы на лету; чувствительны к ложному `avail < 0` (резко падает throughput пайплайна) |
| **4. Самоограниченные буферы (MemLimit-flushers)** | `Combine`, `WideCombine` (с `MemLimit`), `Switch` (`mkql_combine.cpp`, `mkql_switch.cpp`) | Растут до фиксированного `MemLimit` из плана, сбрасывают накопленный батч (пилообразный профиль с известным потолком) | Не спиллятся, но сами держат память в рамках своего `MemLimit` | Предсказуемое ограниченное плато; не опасны при нормальном `Minimal + Headroom` |
| **5. Халатные (неспиллируемые stateful-операторы)** | `MapJoin`, `BlockMapJoin`, `JoinDict` (`mkql_map_join.cpp`, `mkql_block_map_join.cpp`), `Collect` (`mkql_collect.cpp`), `BlockAgg` (`mkql_block_agg.cpp`), `Sort` (`mkql_sort.cpp`), `BlockTop` (`mkql_block_top.cpp`), `WindowFrames` | Только `optional=false`. Три подпрофиля: (а) **плато** после build-фазы (`MapJoin`, `Collect`); (б) **монотонный рост** до конца входа (`BlockAgg`, `Sort`); (в) **2x–3x экспоненциальные всплески** при rehash/reserve (`RHHash`, `std::vector`) | **Игнорируют `avail < 0`**, не уменьшают потребление под давлением; отказ в mandatory = OOM | При текущей логике (`optional` режется на 80%, `mandatory` пускает до 100%) **Халатные выдавливают Благородных**: Халатный занимает 80→100%, опускает `avail < 0` всему пулу/ноде, Благородный спиллится и освобождает RAM для Халатного |

### Вывод по наблюдаемости для шедулера

Шедулер не обязан полагаться только на статические хинты плана — в рантайме он наблюдает реальное поведение:
- Использование `optional=true` (явный маркер Благородных v2).
- **Эластичность под давлением (compliance):** когда `avail < 0` держится дольше $\Delta t$, Благородный (v1 и v2) прекращает рост и уменьшает `MemoryUsage` (через `DecreaseUsage`), а Халатный продолжает вызывать `TryIncreaseUsage(..., optional=false)` или держит неснижаемое плато выше своей доли.

---

## 3. Этап 0 — Базовые дыры и баги текущей реализации (приоритет №1)

Этим занимаемся **в первую очередь**, до сложных эвристик и тюнинга.

### B1. `MemoryDemand` не учитывает фактическое потребление `MemoryUsage`
- **Где:**
  - `ydb/core/kqp/node_service/kqp_query_control_plane.cpp` (`PublishDemand`, `AllocateQuota`, `FreeQuota`)
  - `ydb/core/kqp/runtime/scheduler/tree/dynamic.cpp` (`TQuery::TakeSnapshot`)
  - `ydb/core/kqp/runtime/scheduler/tree/snapshot.cpp` (`UpdateBottomUp`, `DistributeMemoryFairShare`)
- **Проблема:**
  - `TQuery::TakeSnapshot()` не копирует `newQuery->MemoryUsage = MemoryUsage.load()`.
  - `TSchedulerQueryQuotaManager::AllocateQuota()` (рост задач) не обновляет `MemoryDemand`, поэтому запрос, выросший с 8 MiB до 400 MiB, при появлении соседа со статическим `demand = 600 MiB` получает `MemoryFairShare = 8 MiB` вместо честной доли `300 MiB`.
  - В `ReportMemoryConsumption()` (`Max(totalUsage, totalDemand)`) при двух запросах `(used=500, demand=10)` и `(used=10, demand=500)` в `MemoryController` уходит `510` вместо `1000`.
- **Что сделать:**
  - Копировать `newQuery->MemoryUsage = MemoryUsage.load()` в `TQuery::TakeSnapshot()` (и аналогично в `TDatabase::TakeSnapshot()`).
  - Определить эффективный demand листа как минимум `Max(MemoryUsage, MemoryDemand)` — и при расчёте `UpdateBottomUp`, и при суммировании в `GetTotalMemoryDemand()`.
  - Проверить, нужно ли дополнительно обновлять `Demand` в `TSchedulerQueryQuotaManager::AllocateQuota()` / `FreeQuota()` (учесть цену contention на `PublishDemandMutex`, если обновление идёт на каждый 1 MiB — возможно, расчёт `Max(MemoryUsage, MemoryDemand)` прямо в дереве дешевле и не требует локов на горячем пути!).

### B2. Пустые (idle) пулы съедают `headroom` и создают Catch-22 для роста
- **Где:** `ydb/core/kqp/runtime/scheduler/tree/snapshot.cpp` (`DistributeMemoryFairShare`, Pass 2).
- **Проблема:** динамические пулы никогда не удаляются из дерева; Pass 2 раздаёт `left` всем не-default пулам по весам независимо от того, есть ли в них активные запросы/usage/demand. При 9 idle-пулах и 1 активном единственный запрос на пустой ноде заперт на `~10%` RAM, не может вырасти (`TryIncreaseUsage` отказывает до роста `Usage`/`Demand`), и начинает спиллиться/OOM-ить при 90% свободной RAM.
- **Что сделать:**
  - В Pass 2 (`headroom`) отдавать остаток только **активным** детям (у которых есть активные запросы / `MemoryUsage > 0` / `MemoryDemand > 0`), либо давать приоритет активным в Pass 2, а неактивным — только остаток (если активные упёрлись в свои `MemoryLimit`).
  - Это напрямую стыкуется с **B3** (как стартовать первому запросу в idle-пуле).

### B3. Холодный старт в пуле с `MemoryFairShare == 0` → мгновенный OOM
- **Где:** `ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler.cpp` (`AddOrUpdateQuery`), `tree/dynamic.cpp` (`InitSnapshot`), `kqp_query_control_plane.cpp` (`AllocateTasks`).
- **Проблема:** если пул A заявил `MemoryDemand >= TotalMemoryLimit` (или если idle-пулу B дали `0` по B2), то при приходе нового запроса в пул B `InitSnapshot` выставляет ему `MemoryFairShare = 0, MemoryPoolFairShare = 0`. Следующий вызов `AllocateTasks` → `TryIncreaseUsage(externalMemory, false)` мгновенно падает с `NOT_ENOUGH_MEMORY`, даже если на ноде свободно 80% RAM и запрос даже не успел заявить свой `Demand`.
- **Варианты решения (выбрать и проверить в симуляции):**
  - *Вариант A:* При старте первого запроса в пуле с недостаточным `MemoryFairShare` (или вообще на `AddOrUpdateQuery` / первой публикации demand) учитывать `initialDemand` до первого `TryIncreaseUsage` и пересчитывать долю, либо
  - *Вариант B:* Для detached `InitSnapshot` (до первого полного снапшота запроса) разрешать стартовую аллокацию в пределах `Min(pool.GetMemoryLimit(), Root.FreeMemory)` (или `Max(pool.MemoryFairShare, minStartShare)`), с пересчётом реальных долей на ближайшем `UpdateFairShare()` — при строгой проверке `Pool->MemoryUsage <= pool.MemoryLimit` и `Root->MemoryUsage <= TotalMemoryLimit`.
  - Проверить также кейс, когда `pool` уже имеет `MemoryFairShare = 0` из-за `MemoryLimit = 0` (там отказ должен сохраняться!).

### B4. `TDefaultPool` с `TQuery` ошибочно делится через `DistributeMemoryFairShare()`
- **Где:** `ydb/core/kqp/runtime/scheduler/tree/snapshot.cpp` (`UpdateMemoryTopDown`, `TRoot::Update`).
- **Проблема:** при наличии `TQuery` внутри `TDefaultPool` (`AccountDefaultPoolInScheduler = true` или симулятор) `TDefaultPool::UpdateMemoryTopDown()` запускает `DistributeMemoryFairShare()`, деля `memoryLimit` между запросами default-пула. В результате один запрос с большим `MemoryDemand` может обнулить `MemoryFairShare` другому запросу в `default`.
- **Что сделать:** для `TDefaultPool` не делить память между дочерними `TQuery` — выставлять каждому (не-readOnly) `TQuery` `MemoryFairShare = memoryLimit` и `MemoryPoolFairShare = memoryLimit` (или `Infinity()`, поскольку реальная граница — `TotalMemoryLimit` на `Root`).

### B5. `LocalMemoryDemand` и пул-уровневый `TSchedulableMemory`
- **Где:** `tree/snapshot.cpp` (`DistributeMemoryFairShare`), `kqp_schedulable_memory.cpp` (`GetMemoryLimits`), `tree/dynamic.cpp` (`TDatabase::TakeSnapshot`).
- **Проблема:**
  - Если в именованном пуле есть `LocalMemoryDemand` (без `TQuery`), он поднимает `pool->MemoryFairShare`, но в `DistributeMemoryFairShare()` эта память целиком уходит дочерним `TQuery`.
  - `TSchedulableMemory(TPoolPtr)` для именованного пула возвращает `{Infinity, Infinity}` и обходит лимит пула.
- **Что сделать:** зафиксировать инвариант (пул без `TQuery` — только `TDefaultPool`, либо если `LocalMemoryDemand > 0` на именованном пуле, вычитать его до раздачи `TQuery` и проверять лимит пула).

### B6. Точечные баги конкурентности и аккаунтинга
- **`TChannelQuotaManager::FreeQuota`** (`kqp_query_control_plane.cpp:526-538`): сделать проверку порога и возврат `AllocationStep` (вместе с `DecreaseDemand`) атомарным через CAS-цикл на `AvailableQuota` / `Limit`, чтобы исключить underflow `ExtraDemand` при параллельных `FreeQuota`.
- **`TSchedulableMemory::TryIncreaseUsage`** (`kqp_schedulable_memory.cpp:116-138`): пересмотреть порядок атомарных проверок (например, сначала быстрый pre-check или порядок `Root → Pool → Query`? Оценить, что меньше даёт ложных отказов соседям при откате).
- **Симулятор `query_end`** (`simulator.h:130-140`): останавливать/удалять (или валидировать отсутствие) живых задач удаляемого запроса в `Tasks`.

---

## 4. Этап 1 — Симулятор и стенд питонячих прогонов (через GN)

Цель: получить быстрый, воспроизводимый и количественно измеримый инструмент, на котором сначала воспроизводим все проблемы Этапа 0 и конфликт «Благородные vs Халатные», а затем сравниваем версии модели.

### 4.1. Инфраструктура сборки под GN
- Проверить сборку `//ydb/core/kqp/runtime/scheduler/ut:ut` и `//ydb/core/kqp/runtime/scheduler/ut/simulator:simulator` через `ninja -C out/gn/main`.
- Починить `ydb/core/kqp/runtime/scheduler/ut/simulator/api/BUILD.gn`, чтобы под GN собиралась разделяемая библиотека `libsimulator_api.so` (с системным аллокатором, совместимым с `ctypes` в Python, как в `ya.make`).

### 4.2. Расширение протокола симулятора (`simulator.h` / `main.cpp` / `api.cpp`)
- Расширить команду `pool`: поддержка `Weight`, `CpuLimit`, `CpuGuarantee` (с сохранением обратной совместимости с текущими тестами `test_simulator.py`).
- Добавить поддержку `default`-пула без `TQuery` (pool-level `TSchedulableMemory`, как в проде по умолчанию) и с `TQuery`.
- Добавить команду `state_full` (или расширить `state` / добавить `qstate`):
  - live `Root`: `TotalMemoryLimit`, `TotalMemoryUsage`, `TotalMemoryDemand`, `DefaultUsage`;
  - по каждому пулу: `CpuFairShare`, `MemoryFairShare`, live `MemoryUsage`, `MemoryDemand`;
  - по каждому запросу: `MemoryFairShare`, `MemoryPoolFairShare`, live `MemoryUsage`, `MemoryDemand`, `avail`.
- Опционально: команда `force_mem <qid> <bytes>` (обёртка над `IncreaseUsage` для моделирования over-quote / неучтённого всплеска).

### 4.3. Дискретно-событийный Python-стенд и набор сценариев
Написать Python-движок (поверх `ctypes` к `libsimulator_api.so`) с event queue (`heapq`), периодическими `update`-тиками (например, 100ms / 500ms / 1s) и моделями запросов всех 5 классов из раздела 2:
- **Метрики каждого прогона:**
  1. `oom_rate` раздельно по классам (**Благородные**, **Полу-благородные**, **Халатные**).
  2. `premature_spill_bytes` / `premature_spill_count` — сколько раз Благородный начал спиллиться, находясь **ниже** своей справедливой доли (или из-за шума Халатного).
  3. `convergence_time` — время выхода на справедливое распределение после прихода нового пула/запроса.
  4. `fairness_index` (Jain's index по памяти относительно весов) и `memory_utilization` (не простаивает ли RAM при наличии спроса).
  5. `scheduler_calls` — число обращений запросов к шедулеру (для оценки оптимизаций headroom на Этапе 3).

- **Базовый набор сценариев:**
  1. `S1_growth_beyond_initial_demand`: лёгкий запрос вырос через `mem`, затем приходит сосед с большим статическим `demand`.
  2. `S2_idle_pools_headroom`: 10 пулов (9 idle, 1 активный) — проверка утилизации RAM.
  3. `S3_cold_start_under_saturation`: пул A держит `demand = 100%` (usage 20%), в пул B приходит новый запрос.
  4. `S4_default_pool_interference`: динамические всплески в `default`-пуле на фоне работы именованных пулов.
  5. `S5_noble_vs_negligent_same_pool`: Благородный + Халатный (плато / линейный рост / 2x-rehash) в одном пуле.
  6. `S6_noble_vs_negligent_cross_pool`: Благородный в пуле A, Халатный в пуле B, общая нода.
  7. `S7_irreversible_spiller_noise`: `GraceJoin`-подобный оператор (необратимый спиллинг) под кратковременными всплесками соседей.
  8. `S8_limit_shrink`: внезапное сжатие `TotalMemoryLimit` на 30–50% под живой нагрузкой (имитация `MemoryController`).
  9. `S9_cpu_memory_coupling`: пул A перерасходовал RAM и должен спиллиться, но зажат по CPU-весу / `CpuLimit` на фоне пула B.

---

## 5. Этап 2 — Исследование и защита Благородных от Халатных

После закрытия базовых дыр (Этап 0) и запуска стенда (Этап 1) — итеративно исследуем и проверяем в симуляции:

1. **Устранение обратного стимула `80% optional vs 100% mandatory`:**
   - **Проблема сейчас:** `GetAvailability()` берёт `Min(Root_elastic - Root_used, Pool_elastic - Pool_used, Query_elastic - Query_used)`. Когда Халатный (или соседний пул) пробивает 80% → 95%, `avail < 0` получают **все**, включая невиновных Благородных ниже своей доли.
   - **Гипотезы для проверки в симуляции:**
     - *Targeted pressure:* если `query->MemoryUsage < query_elastic_share` (и пул ниже своей доли), не отдавать ему отрицательный `avail` из-за перерасхода *чужого* пула/запроса, пока на ноде остаётся физический запас (или применять градиентное давление: сначала тем, у кого наибольший `usage / fairShare`).
     - *Ограничение mandatory-роста Халатных:* если запрос уже выше своего `MemoryFairShare` (или не реагирует на давление `avail < 0` в течение $K$ тиков и не делает `optional`-запросов), резать ему дальнейший `mandatory`-рост **раньше**, чем пускать Благородных в спиллинг — т.е. Халатный получает OOM первым.
2. **Классификация поведения в рантайме (Behavioral Scoring / Elasticity Tracking):**
   - Отслеживать на `NDynamic::TQuery` дешёвые атомики без локов:
     - `OptionalRequests` / `MandatoryGrowth` (за вычетом стартового `ExternalMemory`);
     - `PressureEpochs` — сколько снапшотов подряд запрос был с `usage > fairShare` и при этом *не снизил* `usage` (или продолжил расти mandatory).
   - Проверить на сценариях `S5`/`S6`/`S7`, позволяет ли этот сигнал надёжно отличать:
     - Благородного v2 (есть `optional`, сжимается под давлением);
     - Полу-благородного v1 (нет `optional`, но сжимается под давлением);
     - Халатного (нет `optional`, не сжимается / продолжает расти под давлением).
3. **Защита от преждевременного/необратимого спиллинга (`GraceJoin` и `DqBlockHashJoin`):**
   - Проверка гистерезиса / сглаживания `MemoryFairShare` и `MemoryDemand` (по аналогии с 2-снапшотным сглаживанием `CpuActualDemand` в `TQuery::UpdateBottomUp`), чтобы секундный всплеск соседа не ронял `avail < 0` у Благородного раньше, чем сосед стабилизируется или будет ограничен.
   - Разделение «мягкого» сигнала (`avail == 0`: не расти, но не начинать необратимый спиллинг) и «жёсткого» (`avail < 0`: активно освобождать память).
4. **Невытесняемая память при распределении `TRoot::Update()`:**
   - Проверить поведение, когда пул A держит невытесняемый перерасход (`usageA > shareA`): как корректно считать доступный бюджет для пула B, чтобы B не получал ложных обещаний (приводящих к неожиданному OOM), но и A сохранял давление на спиллинг.

---

## 6. Этап 3 — Декомпозиция компонент памяти, локальный Headroom и тюнинг

1. **Явная декомпозиция компонент памяти (M / T / X / H):**
   - **M (Minimal):** обязательный стартовый минимум задач (`ExternalMemory` без каналов), который нужен для жизни compute actor и не может быть вытеснен.
   - **T (Transport):** память каналов (`TChannelQuotaManager`) — имеет собственную механику препейда, over-quote и backpressure; стоит проверить, нужно ли учитывать её отдельно от compute-памяти (например, не давать канальному буферу голодать из-за compute-операторов или наоборот — притормаживать каналы раньше, чем спиллить join).
   - **X / E (eXtended / Elastic):** динамический рост stateful-операторов (раздельно: спиллируемый vs неспиллируемый).
   - **H (Headroom):** рабочий запас сверх текущего потребления.
2. **Оптимизация изначального и локального `Headroom` (lock-free / меньше походов в шедулер):**
   - Сейчас `TMemoryQuotaManager` ходит в `TSchedulableMemory` на каждый шаг `1 MiB` (3 атомарных CAS в `query`, `Pool`, `Root` + обход предков), а `TChannelQuotaManager` держит буфер до `10 * step`.
   - Исследовать адаптивный локальный грант (batch/headroom на запрос или задачу): сколько можно безопасно выдавать локально (например, долю от `avail`, зажатую `[minStep, maxBatch]`), чтобы:
     - резко снизить число обращений к `TSchedulableMemory` при обилии свободной памяти;
     - не «запирать» память в локальных кэшах при появлении конкуренции (сжатие шага по мере падения `avail` и возврат неиспользованного локального запаса при `avail <= 0`).
3. **Связка CPU + Memory:**
   - Проверить сценарий `S9` (спиллящийся запрос с перерасходом RAM, задушенный по CPU) — оценить, нужен ли временный CPU-буст для запросов в состоянии активного освобождения памяти.
4. **Задел на будущее (вне текущего фокуса):**
   - `MemoryGuarantee` для приоритетных пулов.
   - Multi-DB изоляция и пересмотр `TDatabase::MemoryLimit`.

---

## 7. Ближайший порядок действий

1. Согласовать правки по **Этапу 0 (B1–B6)** — в первую очередь дизайн по **B1** (`Max(Usage, Demand)`), **B2** (idle-пулы и headroom), **B3** (холодный старт при `MemoryFairShare == 0`) и **B4** (`TDefaultPool`).
2. Параллельно (или сразу до правок, чтобы зафиксировать baseline) починить GN-сборку `simulator_api` и поднять базовый прогон `ut` + `simulator` через `ninja -C out/gn/main`.
3. Внести правки Этапа 0, покрыть их C++ unit-тестами и первыми симуляционными сценариями (`S1`–`S4`).
4. Перейти к Этапу 1 (полноценный Python-стенд с 5 классами операторов) и Этапу 2 (защита Благородных от Халатных).
