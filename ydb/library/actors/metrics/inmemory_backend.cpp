#include "inmemory_backend.h"
#include "shared_pool.h"
#include "shared_catalog.h"
#include "lines/dynamic_group_line.h"
#include "lines/on_change_line_frontend.h"
#include "lines/raw_line_frontend.h"

#include <ydb/library/actors/util/datetime.h>

#include <util/datetime/base.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/ptr.h>
#include <util/generic/ymath.h>
#include <util/string/builder.h>
#include <util/system/hp_timer.h>
#include <util/system/yassert.h>
#include <util/thread/lfqueue.h>

#include <array>
#include <atomic>
#include <bit>
#include <cstring>
#include <limits>
#include <memory>

namespace NActors {

    namespace {
        // At most one heap entry per sealed chunk. Explicit removal avoids stale
        // entries and rebuilding the entire heap when a line is evicted.
        class TVictimHeap {
        public:
            bool Empty() const { return Chunks.empty(); }
            size_t Size() const { return Chunks.size(); }
            TChunk* Front() const { return Chunks.front(); }

            void Push(TChunk* chunk) {
                Y_ABORT_UNLESS(chunk->VictimIndex == TChunk::NoVictimIndex);
                chunk->VictimIndex = Chunks.size();
                Chunks.push_back(chunk);
                SiftUp(chunk->VictimIndex);
            }

            void Remove(TChunk* chunk) {
                const size_t index = chunk->VictimIndex;
                if (index == TChunk::NoVictimIndex) {
                    return;
                }
                Swap(index, Chunks.size() - 1);
                Chunks.pop_back();
                chunk->VictimIndex = TChunk::NoVictimIndex;
                if (index < Chunks.size()) {
                    if (index && Before(Chunks[index], Chunks[(index - 1) / 2])) {
                        SiftUp(index);
                    } else {
                        SiftDown(index);
                    }
                }
            }

        private:
            static bool Before(const TChunk* lhs, const TChunk* rhs) {
                const auto leftTs = lhs->LastTs.load(std::memory_order_relaxed);
                const auto rightTs = rhs->LastTs.load(std::memory_order_relaxed);
                return leftTs != rightTs ? leftTs < rightTs : lhs->ChunkId < rhs->ChunkId;
            }

            void Swap(size_t lhs, size_t rhs) {
                std::swap(Chunks[lhs], Chunks[rhs]);
                Chunks[lhs]->VictimIndex = lhs;
                Chunks[rhs]->VictimIndex = rhs;
            }

            void SiftUp(size_t index) {
                while (index && Before(Chunks[index], Chunks[(index - 1) / 2])) {
                    const size_t parent = (index - 1) / 2;
                    Swap(index, parent);
                    index = parent;
                }
            }

            void SiftDown(size_t index) {
                while (index * 2 + 1 < Chunks.size()) {
                    size_t child = index * 2 + 1;
                    if (child + 1 < Chunks.size() && Before(Chunks[child + 1], Chunks[child])) {
                        ++child;
                    }
                    if (!Before(Chunks[child], Chunks[index])) {
                        return;
                    }
                    Swap(index, child);
                    index = child;
                }
            }

            TVector<TChunk*> Chunks;
        };

        constexpr TStringBuf RegistryMetricsPrefix = "inmemory_metrics.";
        struct TStatField {
            TStringBuf Name;
            ui64 TInMemoryMetricsStats::*Member;
        };

        constexpr TStatField StatFields[] = {
            {"memory_used_bytes", &TInMemoryMetricsStats::MemoryUsedBytes},
            {"committed_bytes", &TInMemoryMetricsStats::CommittedBytes},
            {"free_chunks", &TInMemoryMetricsStats::FreeChunks},
            {"used_chunks", &TInMemoryMetricsStats::UsedChunks},
            {"sealed_chunks", &TInMemoryMetricsStats::SealedChunks},
            {"writable_chunks", &TInMemoryMetricsStats::WritableChunks},
            {"retiring_chunks", &TInMemoryMetricsStats::RetiringChunks},
            {"lines", &TInMemoryMetricsStats::Lines},
            {"closed_lines", &TInMemoryMetricsStats::ClosedLines},
            {"reuse_watermark", &TInMemoryMetricsStats::ReuseWatermark},
            {"append_failures_total", &TInMemoryMetricsStats::AppendFailuresTotal},
        };
        constexpr TStringBuf PoolStatsLine = "inmemory_metrics.pool.stats";

        constexpr i32 RetiringBias = std::numeric_limits<i32>::min();

        bool IsRegistryMetricName(TStringBuf name) noexcept {
            return name.StartsWith(RegistryMetricsPrefix);
        }

        void CheckpointOnChange(const TLineReader& line, NHPTimer::STime until) {
            if (line.Meta.FrontendName() != "on_change") {
                return;
            }
            TChunk* chunk = line.WriteState->LastMaterializedChunk.load(std::memory_order_acquire);
            if (chunk && chunk->Owner.load(std::memory_order_relaxed) == &line
                && chunk->CommittedBytes.load(std::memory_order_acquire)) {
                chunk->SharedSlot->ObserveUntil(until);
            }
        }

        bool RemoveChunkFromLine(TLineReader* line, TChunk* chunk) {
            line->Storage.Chunks.Remove(chunk);
            return line->State.load(std::memory_order_acquire) == ELineState::Closed && line->Storage.Chunks.Empty();
        }

        bool TryAccessChunkMemory(const TLineReader& line, TChunk* chunk, void* opaque, TAccessChunkMemoryFn accessChunkMemory) {
            const ui32 previousUsedPayloadBytes = chunk->CommittedBytes.load(std::memory_order_relaxed);
            TWritableChunkMemory chunkMemory{
                .Payload = std::span<char>(chunk->Payload.data(), chunk->Payload.size()),
                .UsedPayloadBytes = previousUsedPayloadBytes,
                .FirstTs = chunk->FirstTs.load(std::memory_order_relaxed),
                .LastTs = chunk->LastTs.load(std::memory_order_relaxed),
            };
            if (!accessChunkMemory(opaque, chunkMemory)) {
                return false;
            }

            const ui32 usedPayloadBytes = chunkMemory.UsedPayloadBytes;
            Y_ABORT_UNLESS(usedPayloadBytes <= chunk->Payload.size());
            if (usedPayloadBytes != 0) {
                if (previousUsedPayloadBytes == 0) {
                    chunk->FirstTs.store(chunkMemory.FirstTs, std::memory_order_relaxed);
                }
                chunk->LastTs.store(chunkMemory.LastTs, std::memory_order_relaxed);
            }
            if (chunk->SharedSlot) {
                chunk->SharedSlot->Commit(usedPayloadBytes, chunkMemory.FirstTs, chunkMemory.LastTs, line.Meta.FrontendName() == "on_change");
            }
            chunk->CommittedBytes.store(usedPayloadBytes, std::memory_order_release);
            return true;
        }
    } // namespace

    class TMetricPool : public TChunkPool {
    public:
        TMetricPool(const TMetricPoolConfig& config, ui32 count)
            : TChunkPool(count, config.ChunkSizeBytes, config.SharedMemoryPath)
            , Name(config.Name)
            , ChunkSize(config.ChunkSizeBytes)
            , MaxLines(config.MaxLines ? config.MaxLines : (count ? Max(1u, count / 2) : 0))
        {
            if (Mapping) {
                Catalog.emplace(config.SharedMemoryPath);
            }
        }

        TInMemoryMetricsStats GetStats() const {
            TInMemoryMetricsStats stats;
            stats.FreeChunks = FreeCount();
            stats.UsedChunks = Storage.size() - stats.FreeChunks;
            stats.MemoryUsedBytes = stats.UsedChunks * ChunkSize;
            stats.RetiringChunks = RetiringCount;
            stats.SealedChunks = VictimHeap.Size();
            stats.CommittedBytes = AccountedCommittedBytes;
            for (const TChunk* chunk : UnaccountedChunks) {
                EChunkState state = chunk->State.load(std::memory_order_acquire);
                stats.CommittedBytes += chunk->CommittedBytes.load(std::memory_order_acquire);
                stats.WritableChunks += state == EChunkState::Writable;
                stats.SealedChunks += state == EChunkState::PendingSeal;
            }
            stats.Lines = UserLines;
            stats.ClosedLines = ClosedUserLines;
            for (const TLineReader* line : OpenLines) {
                if (!IsRegistryMetricName(line->Key.Name)
                    && line->WriteState->Status.load(std::memory_order_acquire) == ELineWriterStatus::Closed) {
                    ++stats.ClosedLines;
                }
            }
            stats.ReuseWatermark = ReuseWatermark;
            stats.AppendFailuresTotal = AppendFailures.load(std::memory_order_relaxed);
            return stats;
        }

        THashSet<TLineReader*> OpenLines;
        ui64 UserLines = 0;
        ui64 ClosedUserLines = 0;
        ui64 ReuseWatermark = 0;
        std::atomic<ui64> AppendFailures = 0;
        std::optional<TSharedMetricCatalog> Catalog;
        TString Name;
        ui32 ChunkSize;
        ui32 MaxLines;
        size_t LiveCatalogSize = 0;
        TVictimHeap VictimHeap;
        THashSet<TLineReader*> ClosedLines;
        TIntrusiveList<TLineReader> RefillLines;
        bool FreeReserveRefilling = false;
        // Pending native histories get a compatible decoder on registration.
        THashMap<uint128, THashSet<TLineReader*>> Unbound;
    };

    namespace {
        void PrepareChunk(TChunk* chunk, TLineReader* line) {
            // The manager owns this free chunk; the SPSC reserve publishes
            // its initialized fields and payload to the next writer.
            chunk->Owner.store(line, std::memory_order_relaxed);
            chunk->OwnerLineId.store(line->LineId, std::memory_order_relaxed);
            chunk->CommittedBytes.store(0, std::memory_order_relaxed);
            chunk->Readers.store(0, std::memory_order_relaxed);
            chunk->FirstTs.store(0, std::memory_order_relaxed);
            chunk->LastTs.store(0, std::memory_order_relaxed);
            if (TSharedMetricSlot* slot = chunk->SharedSlot) {
                slot->Invalidate();
                slot->LastTs[0] = slot->LastTs[1] = 0;
                slot->KeyLow = line->StorageKey.first;
                slot->KeyHigh = line->StorageKey.second;
                slot->LineGeneration = line->LineGeneration;
                slot->Sequence = line->Pool->Mapping->NextSequence();
                slot->BaseCycles = line->TimeAnchor.BaseCycles;
                slot->BaseWallMicros = line->TimeAnchor.BaseWallClock.MicroSeconds();
                slot->CyclesPerSecond = line->TimeAnchor.CyclesPerSecond;
                slot->TimestampStep = line->TimestampStep;
            }
            std::memset(chunk->Payload.data(), 0, chunk->Payload.size());
            chunk->Generation.fetch_add(1, std::memory_order_relaxed);
            chunk->State.store(EChunkState::Reserved, std::memory_order_release);
        }

    }

    class TInMemoryMetricsBackend::TImpl {
    public:
        using TSelfMetricLine = TLine<TOnChangeLineFrontend<>>;

        explicit TImpl(TInMemoryMetricsConfig cfg, std::function<void()> notify)
            : Config(std::move(cfg))
            , CommonLabels(Config.CommonLabels)
            , AllowedMetricPrefixes(Config.AllowedMetricPrefixes)
            , Notify(std::move(notify))
        {
            Y_ABORT_UNLESS(Config.ReserveChunks);
            Y_ABORT_UNLESS(Config.FreeChunkReservePercent <= 100);
            TimeAnchor.BaseCycles = GetCycleCountFast();
            TimeAnchor.BaseWallClock = TInstant::Now();

            static_assert(std::atomic<ui64>::is_always_lock_free);
            TimeAnchor.CyclesPerSecond = NHPTimer::GetClockRate();
            AddPool({.Name = "default", .MemoryBytes = Config.MemoryBytes,
                .ChunkSizeBytes = Config.ChunkSizeBytes, .MaxLines = Config.MaxLines});
            THashSet<TString> names{"default"};
            THashSet<TString> prefixes;
            for (const TMetricPoolConfig& config : Config.Pools) {
                Y_ENSURE(config.Name && names.insert(config.Name).second, "duplicate or empty metrics pool name");
                Y_ENSURE(config.ChunkSizeBytes && config.MemoryBytes >= config.ChunkSizeBytes
                    && !config.Prefixes.empty(), "empty metrics pool: " << config.Name);
                for (const TString& prefix : config.Prefixes) {
                    Y_ENSURE(prefix && prefixes.insert(prefix).second, "ambiguous metrics pool prefix: " << prefix);
                }
                AddPool(config);
            }
        }

        void AddPool(const TMetricPoolConfig& config) {
            ui64 count = config.ChunkSizeBytes ? config.MemoryBytes / config.ChunkSizeBytes : 0;
            Y_ENSURE(count <= Max<ui32>(), "too many chunks in metrics pool " << config.Name);
            Pools.push_back(std::make_shared<TMetricPool>(config, count));
        }

        TMetricPool& SelectPool(TStringBuf name) const {
            size_t selected = 0;
            size_t longest = 0;
            for (size_t i = 0; i < Config.Pools.size(); ++i) {
                for (const TString& prefix : Config.Pools[i].Prefixes) {
                    if (prefix.size() > longest && name.StartsWith(prefix)) {
                        longest = prefix.size();
                        selected = i + 1;
                    }
                }
            }
            return *Pools[selected];
        }

        void CheckpointOpenLines(NHPTimer::STime now) {
            for (const auto& pool : Pools) {
                if (pool->Mapping) {
                    for (const TLineReader* line : pool->OpenLines) {
                        TLineWriterState& state = *line->WriteState;
                        bool closed = state.Status.load(std::memory_order_acquire) == ELineWriterStatus::Closed;
                        CheckpointOnChange(*line, closed ? state.ClosedAtTs : now);
                    }
                }
            }
        }

        TInMemoryMetricsConfig Config;
        std::atomic<ui32> NextLineId = 1;
        std::atomic<ui64> ReuseWatermark = 0;
        std::atomic<ui64> UnattributedAppendFailures = 0;

        TTimeAnchor TimeAnchor;

        // Retain chunks until all intrusive line lists have been destroyed,
        // even if the last external snapshot is released concurrently.
        TVector<std::shared_ptr<TMetricPool>> Pools;
        THashMap<TLineKey, std::shared_ptr<TLineReader>, TLineKeyHash> LinesByKey;
        THashMap<ui32, std::shared_ptr<TLineReader>> LinesById;
        TVector<TLabel> CommonLabels;
        TVector<TString> AllowedMetricPrefixes;

        // Close is infrequent and never requeues a state. Keep it separate from
        // refill traffic so admission can observe completed closes directly.
        TLockFreeQueue<std::shared_ptr<TLineWriterState>> CloseRequests;
        const std::function<void()> Notify;
        std::atomic<bool> MaintenanceScheduled = false;
        std::atomic<bool> Stopping = false;
        TIntrusiveFunnelQueue<TLineWriterState> LineRequests;
        bool SelfMetricsInitialized = false;
        std::array<TSelfMetricLine, std::size(StatFields)> SelfMetrics;
        TVector<TDynamicGroupLine> PoolMetrics;

        template<class TCallback>
        TInMemoryMetricsStats CollectStats(TCallback&& visitPool) const {
            TInMemoryMetricsStats total;
            for (size_t i = 0; i < Pools.size(); ++i) {
                TInMemoryMetricsStats stats = Pools[i]->GetStats();
                for (const TStatField& field : StatFields) {
                    total.*field.Member += stats.*field.Member;
                }
                visitPool(i, stats);
            }
            total.ReuseWatermark = ReuseWatermark.load(std::memory_order_acquire);
            total.AppendFailuresTotal += UnattributedAppendFailures.load(std::memory_order_relaxed);
            return total;
        }
    };

    TInMemoryMetricsBackend::TInMemoryMetricsBackend(TInMemoryMetricsConfig config, std::function<void()> notify)
        : Impl(std::make_unique<TImpl>(std::move(config), std::move(notify)))
    {
        for (auto& pool : Impl->Pools) {
            RecoverPool(*pool);
            pool->SetNotify([this] { RequestMaintenance(); });
        }
    }

    TInMemoryMetricsBackend::~TInMemoryMetricsBackend() {
        if (!Impl) {
            return;
        }

        StopManagement();
        Impl->CheckpointOpenLines(CurrentTimestampTs());
        Impl->PoolMetrics.clear();
        Impl->SelfMetrics = {};
        Impl->SelfMetricsInitialized = false;
        // Writers have stopped; release queue-owned references, including Close
        // requests from the self-metric handles destroyed above.
        DrainClosedLines(std::numeric_limits<size_t>::max());
        DrainLineRequests();
    }

    std::shared_ptr<TLineWriterState> TInMemoryMetricsBackend::CreateLineWithMeta(TStringBuf name, std::span<const TLabel> labels, const TLineMeta& meta) {
        auto state = std::make_shared<TLineWriterState>(this);
        RegisterLine(state, MakeLineKey(name, labels), meta);
        return state;
    }

    void TInMemoryMetricsBackend::RecoverPool(TMetricPool& pool) {
        if (!pool.Mapping) {
            return;
        }
        TVector<TChunk*> retained;
        for (const auto& chunk : pool.Storage) {
            if (chunk->SharedSlot->Publication) {
                retained.push_back(chunk.get());
            }
        }
        // Reserves are delivered FIFO. Their allocation order is the write
        // order within each line, even when timestamps repeat or go backwards.
        Sort(retained, [](const TChunk* lhs, const TChunk* rhs) {
            return lhs->SharedSlot->Sequence < rhs->SharedSlot->Sequence;
        });
        THashMap<ui64, TLineReader*> generations;
        for (TChunk* chunk : retained) {
            const TSharedMetricSlot& slot = *chunk->SharedSlot;
            TLineReader*& line = generations[slot.LineGeneration];
            if (!line) {
                auto owner = std::make_shared<TLineReader>();
                line = owner.get();
                line->Recovered = true;
                line->Pool = &pool;
                line->LineId = Impl->NextLineId.fetch_add(1, std::memory_order_relaxed);
                line->StorageKey = {slot.KeyLow, slot.KeyHigh};
                line->TimeAnchor = {slot.BaseCycles, TInstant::MicroSeconds(slot.BaseWallMicros), slot.CyclesPerSecond};
                line->TimestampStep = slot.TimestampStep;
                line->State = ELineState::Closed;
                line->WriteState = std::make_shared<TLineWriterState>(this);
                line->WriteState->Status = ELineWriterStatus::Closed;
                if (const auto* descriptor = pool.Catalog->RetainRecovered(line->StorageKey, Impl->CommonLabels)) {
                    line->Key = descriptor->Key;
                    line->Meta = descriptor->Meta;
                    line->Bound = true;
                    if (!IsRegistryMetricName(line->Key.Name)) {
                        ++pool.UserLines;
                        ++pool.ClosedUserLines;
                    }
                } else {
                    pool.Unbound[line->StorageKey].insert(line);
                }
                Impl->LinesById.emplace(line->LineId, std::move(owner));
            }

            i64 last = slot.LastTs[slot.Publication & 1];
            line->WriteState->ClosedAtTs = Max(line->WriteState->ClosedAtTs, last);
            chunk->FirstTs = slot.FirstTs;
            chunk->LastTs = last;
            chunk->CommittedBytes = slot.Publication >> 1;
            chunk->AccountedCommittedBytes = chunk->CommittedBytes.load();
            pool.AccountedCommittedBytes += chunk->AccountedCommittedBytes;
            chunk->Owner = line;
            chunk->OwnerLineId = line->LineId;
            chunk->State = EChunkState::Sealed;
            line->Storage.Chunks.PushBack(chunk);
            pool.VictimHeap.Push(chunk);
        }
        pool.Catalog->RemoveOrphans();
    }

    void TInMemoryMetricsBackend::BindRecoveredLines(const TLineReader& current) {
        TMetricPool& pool = *current.Pool;
        auto& pending = pool.Unbound;
        auto it = pending.find(current.StorageKey);
        if (it == pending.end()) {
            return;
        }
        for (TLineReader* previous : it->second) {
            previous->Key = current.Key;
            previous->Meta = current.Meta;
            previous->Bound = true;
            if (!IsRegistryMetricName(current.Key.Name)) {
                ++pool.UserLines;
                ++pool.ClosedUserLines;
            }
        }
        pending.erase(it);
    }

    void TInMemoryMetricsBackend::RegisterLine(const std::shared_ptr<TLineWriterState>& state, TLineKey key, const TLineMeta& meta) {
        if (state->Status.load(std::memory_order_acquire) != ELineWriterStatus::Pending) {
            return;
        }
        auto reject = [&] {
            auto pending = ELineWriterStatus::Pending;
            state->Status.compare_exchange_strong(pending, ELineWriterStatus::Rejected, std::memory_order_release);
        };
        if (Impl->Stopping.load(std::memory_order_acquire) || !IsMetricAllowed(key.Name)) {
            reject();
            return;
        }
        TMetricPool& pool = Impl->SelectPool(key.Name);
        if (pool.Mapping && (!meta.Frontend || meta.Frontend->StorageFormat.empty() || !meta.Frontend->TimestampStep)) {
            reject();
            return;
        }
        DrainClosedLines(pool.LiveCatalogSize >= pool.MaxLines
            ? Max<size_t>(pool.MaxLines, NInMemoryMetricsPrivate::MaintenanceBatchSize)
            : NInMemoryMetricsPrivate::MaintenanceBatchSize);
        if (auto it = Impl->LinesByKey.find(key); it != Impl->LinesByKey.end()) {
            auto previous = it->second;
            if (previous->WriteState->Status.load(std::memory_order_acquire) != ELineWriterStatus::Closed) {
                reject();
                return;
            }
            DropClosedLine(previous.get());
        }
        if (pool.LiveCatalogSize >= pool.MaxLines && !TryDropClosedLine(pool)) {
            reject();
            return;
        }
        auto line = std::make_shared<TLineReader>();
        line->LineId = Impl->NextLineId.fetch_add(1, std::memory_order_relaxed);
        line->Key = std::move(key);
        line->Meta = meta;
        line->TimeAnchor = Impl->TimeAnchor;
        line->TimestampStep = meta.Frontend ? meta.Frontend->TimestampStep : 1;
        line->Pool = &pool;
        if (pool.Mapping) {
            line->StorageKey = MetricStorageKey(line->Key, *meta.Frontend, Impl->CommonLabels);
            if (!pool.Catalog->RetainWriter(line->StorageKey, line->Key, meta)) {
                reject();
                return;
            }
            line->LineGeneration = pool.Mapping->NextSequence();
            BindRecoveredLines(*line);
        }
        ++pool.LiveCatalogSize;
        line->Reserve = std::make_unique<TChunkReserve>(Min<size_t>(Impl->Config.ReserveChunks, Max<size_t>(1, pool.Storage.size())));
        line->WriteState = state;
        state->Reader = line.get();
        state->RegisteredReader = line;
        Impl->LinesById.emplace(line->LineId, line);
        Impl->LinesByKey.emplace(line->Key, line);
        pool.OpenLines.insert(line.get());
        if (!IsRegistryMetricName(line->Key.Name)) {
            ++pool.UserLines;
        }
        auto pending = ELineWriterStatus::Pending;
        if (!state->Status.compare_exchange_strong(pending, ELineWriterStatus::Ready, std::memory_order_release)) {
            // Close won while registration was preparing the reader.
            CloseLineNow(state.get());
        } else {
            RequestLineMaintenance(state.get());
        }
    }

    void TInMemoryMetricsBackend::RequestMaintenance() noexcept {
        if (Impl->Notify && !Impl->Stopping.load(std::memory_order_acquire)
            && !Impl->MaintenanceScheduled.exchange(true, std::memory_order_acq_rel)) {
            Impl->Notify();
        }
    }

    void TInMemoryMetricsBackend::StopManagement() noexcept {
        Impl->Stopping.store(true, std::memory_order_release);
        for (auto& pool : Impl->Pools) {
            pool->StopNotify();
        }
    }

    void TInMemoryMetricsBackend::BeginMaintenance() noexcept {
        // Reset before draining commands and line requests. Every producer
        // publishes its request through an acq_rel exchange, including coalescing.
        Impl->MaintenanceScheduled.exchange(false, std::memory_order_acq_rel);
    }

    void TInMemoryMetricsBackend::ProcessMaintenance() {
        for (auto& pool : Impl->Pools) {
            DrainSealedChunks(*pool);
            if (pool->DrainReleased()) {
                RequestMaintenance();
            }
            ReplenishFreeReserve(*pool);
        }
        DrainClosedLines(Impl->Stopping.load(std::memory_order_acquire)
            ? std::numeric_limits<size_t>::max() : NInMemoryMetricsPrivate::MaintenanceBatchSize);
        DrainLineRequests();
        if (Impl->Stopping.load(std::memory_order_acquire)) {
            return;
        }
        for (auto& pool : Impl->Pools) {
            Refill(*pool);
        }
    }

    void TInMemoryMetricsBackend::Refill(TMetricPool& pool) {
        // Only requested lines participate; one chunk per turn in FIFO order.
        ui32 budget = NInMemoryMetricsPrivate::MaintenanceBatchSize;
        while (budget && !pool.RefillLines.Empty()) {
            --budget;
            TLineReader* line = pool.RefillLines.PopFront();
            if (line->WriteState->Status.load(std::memory_order_acquire) == ELineWriterStatus::Closed) {
                line->WaitingForRefill = false;
                CloseLineNow(line->WriteState.get());
                continue;
            }
            if (line->Reserve->Full()) {
                line->WaitingForRefill = false;
                continue;
            }
            TChunk* chunk = pool.TryAcquire();
            if (!chunk) {
                chunk = TryStealOldestChunk(pool);
            }
            if (!chunk) {
                pool.RefillLines.PushBack(line);
                // Keep the request until a chunk return, new work, or the tick.
                // Do not reschedule ourselves while capacity is pinned.
                return;
            }
            PrepareChunk(chunk, line);
            line->Storage.Chunks.PushBack(chunk);
            Y_ABORT_UNLESS(line->Reserve->TryPush(chunk));
            if (!line->Reserve->Full()) {
                pool.RefillLines.PushBack(line);
            } else {
                line->WaitingForRefill = false;
            }
        }
        if (!pool.RefillLines.Empty()) {
            RequestMaintenance();
        }
    }

    void TInMemoryMetricsBackend::RequestLineMaintenance(TLineWriterState* state) noexcept {
        if (!state->MaintenanceQueued.exchange(true, std::memory_order_acq_rel)) {
            state->QueuedOwner = state->shared_from_this();
            Impl->LineRequests.Push(state);
        }
        RequestMaintenance();
    }

    void TInMemoryMetricsBackend::DrainLineRequests() {
        ui32 budget = NInMemoryMetricsPrivate::MaintenanceBatchSize;
        const bool stopping = Impl->Stopping.load(std::memory_order_acquire);
        while (stopping || budget) {
            if (!stopping) {
                --budget;
            }
            const auto result = Impl->LineRequests.TryPop();
            if (result.Status == TIntrusiveFunnelQueue<TLineWriterState>::ETryPopStatus::Empty) {
                return;
            }
            if (result.Status == TIntrusiveFunnelQueue<TLineWriterState>::ETryPopStatus::Retry) {
                RequestMaintenance();
                return;
            }
            auto state = std::move(result.Item->QueuedOwner);
            // Detach first, then permit a producer to reuse the hook/owner slot.
            // Exchange also acquires coalesced requests before reading Status.
            state->MaintenanceQueued.exchange(false, std::memory_order_acq_rel);
            auto line = state->RegisteredReader.lock();
            if (!line) {
                continue;
            }
            if (state->Status.load(std::memory_order_acquire) == ELineWriterStatus::Closed) {
                CloseLineNow(state.get());
            } else if (!stopping && !line->WaitingForRefill && !line->Reserve->Full()) {
                line->WaitingForRefill = true;
                line->Pool->RefillLines.PushBack(line.get());
            }
        }
        RequestMaintenance();
    }

    bool TInMemoryMetricsBackend::AccessChunkMemory(
        TLineWriterState* state, void* opaque, TAccessChunkMemoryFn accessChunkMemory) noexcept
    {
        if (!state || state->Status.load(std::memory_order_acquire) != ELineWriterStatus::Ready || !state->Reader || Impl->Stopping.load(std::memory_order_acquire)) {
            Impl->UnattributedAppendFailures.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        TLineReader* line = state->Reader;
        auto fail = [&] {
            line->Pool->AppendFailures.fetch_add(1, std::memory_order_relaxed);
            return false;
        };
        TChunk* current = line->Storage.Writable.load(std::memory_order_relaxed);
        if (current && TryAccessChunkMemory(*line, current, opaque, accessChunkMemory)) {
            return true;
        }
        // An unusably small chunk cannot be repaired by consuming more reserves.
        if (current && !current->CommittedBytes.load(std::memory_order_relaxed)) {
            return fail();
        }
        if (current) {
            line->Storage.Writable.store(nullptr, std::memory_order_release);
            // The queue owns a pin until the manager fully detaches the node.
            current->Readers.fetch_add(1, std::memory_order_acq_rel);
            current->State.store(EChunkState::PendingSeal, std::memory_order_release);
            line->Pool->Sealed.Push(current);
        }
        TChunk* next = line->Reserve->TryPop();
        if (next) {
            next->State.store(EChunkState::Writable, std::memory_order_release);
            line->Storage.Writable.store(next, std::memory_order_release);
        }
        // Queue this line on every consumption, or retry after an empty reserve.
        RequestLineMaintenance(state);
        return next && TryAccessChunkMemory(*line, next, opaque, accessChunkMemory) ? true : fail();
    }

    bool TInMemoryMetricsBackend::IsMetricAllowed(TStringBuf name) const noexcept {
        if (Impl->AllowedMetricPrefixes.empty()) {
            return true;
        }

        for (const auto& prefix : Impl->AllowedMetricPrefixes) {
            if (name.StartsWith(prefix)) {
                return true;
            }
        }
        return false;
    }

    void TInMemoryMetricsBackend::SetCommonLabels(std::span<const TLabel> labels) {
        Impl->CommonLabels = NormalizeCommonLabels(labels);
    }

    TVector<TLabel> TInMemoryMetricsBackend::GetCommonLabels() const {
        return Impl->CommonLabels;
    }

    TVector<TMetricPoolUsage> TInMemoryMetricsBackend::GetPoolUsage() const {
        TVector<TMetricPoolUsage> result;
        for (const auto& pool : Impl->Pools) {
            ui32 count = pool->Storage.size();
            result.push_back({pool->Name, pool->ChunkSize,
                count, static_cast<ui32>(pool->FreeCount()), pool->MaxLines});
        }
        return result;
    }

    TInMemoryMetricsStats TInMemoryMetricsBackend::GetStats() const {
        return Impl->CollectStats([](size_t, const auto&) {});
    }

    void TInMemoryMetricsBackend::UpdateSelfMetrics() {
        Impl->CheckpointOpenLines(CurrentTimestampTs());
        if (!Impl->SelfMetricsInitialized) {
            TVector<TDynamicGroupField> fields;
            for (size_t i = 0; i < std::size(StatFields); ++i) {
                TString name = TStringBuilder() << RegistryMetricsPrefix << StatFields[i].Name;
                Impl->SelfMetrics[i] = CreateLine<TOnChangeLineFrontend<>>(name, {});
                fields.push_back({TStringBuilder() << "inmemory_metrics.pool." << StatFields[i].Name, {}});
            }
            for (const auto& pool : Impl->Pools) {
                const TLabel labels[] = {{"pool", pool->Name}};
                Impl->PoolMetrics.push_back(TDynamicGroupLine::Create(this, PoolStatsLine, fields,
                    EGroupUpdateMode::OnChangePartial, labels));
            }
            Impl->SelfMetricsInitialized = true;
        }

        TInMemoryMetricsStats total = Impl->CollectStats([&](size_t i, const TInMemoryMetricsStats& stats) {
            auto& line = Impl->PoolMetrics[i];
            if (line) {
                std::array<TLineNumericValue, std::size(StatFields)> values;
                for (size_t j = 0; j < values.size(); ++j) {
                    values[j] = stats.*StatFields[j].Member;
                }
                line.Append(values);
            }
        });
        for (size_t i = 0; i < std::size(StatFields); ++i) {
            if (auto& line = Impl->SelfMetrics[i]) {
                line.Append(total.*StatFields[i].Member);
            }
        }
    }

    void TInMemoryMetricsBackend::DrainClosedLines(size_t budget) {
        std::shared_ptr<TLineWriterState> state;
        while (budget && Impl->CloseRequests.Dequeue(&state)) {
            --budget;
            CloseLineNow(state.get());
        }
        if (!budget) {
            RequestMaintenance();
        }
    }

    bool TInMemoryMetricsBackend::TryDropClosedLine(TMetricPool& pool) {
        if (pool.ClosedLines.empty()) {
            return false;
        }
        DropClosedLine(*pool.ClosedLines.begin());
        return true;
    }

    void TInMemoryMetricsBackend::DropClosedLine(TLineReader* line) {
        auto keepAlive = Impl->LinesById.at(line->LineId);
        CloseLineNow(line->WriteState.get());
        while (!line->Storage.Chunks.Empty()) {
            RetireChunk(line->Storage.Chunks.PopFront());
        }
        MaybeDropClosedLine(line);
    }

    void TInMemoryMetricsBackend::MaybeDropClosedLine(TLineReader* line) {
        if (line->State.load(std::memory_order_relaxed) != ELineState::Closed || !line->Storage.Chunks.Empty()
            || !Impl->LinesById.contains(line->LineId)) {
            return;
        }
        TMetricPool& pool = *line->Pool;
        if (line->Recovered) {
            if (!line->Bound) {
                auto it = pool.Unbound.find(line->StorageKey);
                it->second.erase(line);
                if (it->second.empty()) {
                    pool.Unbound.erase(it);
                }
            }
        } else {
            pool.ClosedLines.erase(line);
            --pool.LiveCatalogSize;
            Impl->LinesByKey.erase(line->Key);
        }
        if ((!line->Recovered || line->Bound) && !IsRegistryMetricName(line->Key.Name)) {
            --pool.UserLines;
            --pool.ClosedUserLines;
        }
        if (pool.Catalog) {
            pool.Catalog->Release(line->StorageKey);
        }
        Impl->LinesById.erase(line->LineId);
    }

    void TInMemoryMetricsBackend::PublishSealedChunk(TChunk* chunk) {
        chunk->Pool->AccountCommittedBytes(chunk);
        static_cast<TMetricPool*>(chunk->Pool)->VictimHeap.Push(chunk);
    }

    void TInMemoryMetricsBackend::ReturnChunkToFree(TChunk* chunk) {
        chunk->Pool->Return(chunk);
    }


    void TInMemoryMetricsBackend::RetireChunk(TChunk* chunk) {
        static_cast<TMetricPool*>(chunk->Pool)->VictimHeap.Remove(chunk);
        chunk->Pool->AccountCommittedBytes(chunk);
        const auto lastTs = static_cast<ui64>(chunk->LastTs.load(std::memory_order_acquire));
        auto& pool = *static_cast<TMetricPool*>(chunk->Pool);
        pool.ReuseWatermark = Max(pool.ReuseWatermark, lastTs);
        ui64 watermark = Impl->ReuseWatermark.load(std::memory_order_relaxed);
        while (watermark < lastTs
               && !Impl->ReuseWatermark.compare_exchange_weak(watermark, lastTs, std::memory_order_acq_rel, std::memory_order_relaxed)) {
        }

        if (chunk->SharedSlot) {
            chunk->SharedSlot->Invalidate();
        }
        // Publish the state before the CAS lets the last reader reclaim the chunk.
        ++chunk->Pool->RetiringCount;
        chunk->State.store(EChunkState::Retiring, std::memory_order_release);
        i32 readers = chunk->Readers.load(std::memory_order_acquire);
        while (true) {
            Y_ABORT_UNLESS(readers >= 0);
            if (chunk->Readers.compare_exchange_weak(readers, RetiringBias + readers, std::memory_order_acq_rel, std::memory_order_acquire)) {
                break;
            }
        }
        if (readers == 0) {
            --chunk->Pool->RetiringCount;
            ReturnChunkToFree(chunk);
        }
    }

    bool TInMemoryMetricsBackend::RetireOldestChunk(TMetricPool& pool) {
        if (pool.VictimHeap.Empty()) {
            return false;
        }
        TChunk* victim = pool.VictimHeap.Front();
        TLineReader* owner = victim->Owner.load(std::memory_order_relaxed);
        const bool drop = RemoveChunkFromLine(owner, victim);
        RetireChunk(victim);
        if (drop) {
            MaybeDropClosedLine(owner);
        }
        return true;
    }

    TChunk* TInMemoryMetricsBackend::TryStealOldestChunk(TMetricPool& pool) {
        const size_t pendingLimit = Max<ui64>(1,
            ui64(pool.Storage.size()) * Impl->Config.FreeChunkReservePercent / 100);
        while (pool.RetiringCount < pendingLimit && RetireOldestChunk(pool)) {
            if (TChunk* free = pool.TryAcquire()) {
                return free;
            }
        }
        return nullptr;
    }

    void TInMemoryMetricsBackend::DrainSealedChunks(TMetricPool& pool) {
        for (ui32 budget = NInMemoryMetricsPrivate::MaintenanceBatchSize; budget; --budget) {
            auto result = pool.Sealed.TryPop();
            if (result.Status == TIntrusiveFunnelQueue<TChunk>::ETryPopStatus::Empty) {
                return;
            }
            if (result.Status == TIntrusiveFunnelQueue<TChunk>::ETryPopStatus::Retry) {
                RequestMaintenance();
                return;
            }
            TChunk* chunk = result.Item;
            if (chunk->State.load(std::memory_order_acquire) == EChunkState::PendingSeal) {
                chunk->State.store(EChunkState::Sealed, std::memory_order_release);
                PublishSealedChunk(chunk);
            }
            pool.ReleasePin(chunk);
        }
        RequestMaintenance();
    }

    void TInMemoryMetricsBackend::ReplenishFreeReserve(TMetricPool& pool) {
        if (Impl->Stopping.load(std::memory_order_acquire)) {
            return;
        }
        size_t target = ui64(pool.Storage.size()) * Impl->Config.FreeChunkReservePercent / 100;
        const size_t low = (target + 1) / 2;
        if (pool.FreeCount() < low) {
            pool.FreeReserveRefilling = true;
        }
        if (!pool.FreeReserveRefilling) {
            return;
        }
        ui32 budget = NInMemoryMetricsPrivate::MaintenanceBatchSize;
        while (pool.FreeCount() + pool.RetiringCount < target && budget) {
            if (!RetireOldestChunk(pool)) {
                return;
            }
            --budget;
        }
        if (pool.FreeCount() + pool.RetiringCount >= target) {
            pool.FreeReserveRefilling = false;
        } else if (!budget) {
            RequestMaintenance();
        }
    }

    void TInMemoryMetricsBackend::CloseLine(TLineWriterState* state) noexcept {
        if (state) {
            state->ClosedAtTs = CurrentTimestampTs();
            const auto previous = state->Status.exchange(ELineWriterStatus::Closed, std::memory_order_acq_rel);
            if (previous == ELineWriterStatus::Ready) {
                Impl->CloseRequests.Enqueue(state->shared_from_this());
                RequestMaintenance();
            }
            // Pending registration observes Closed and never admits this state.
        }
    }

    void TInMemoryMetricsBackend::CloseLineNow(TLineWriterState* state) noexcept {
        auto owner = state->RegisteredReader.lock();
        TLineReader* line = owner.get();
        if (!line || line->State.load(std::memory_order_relaxed) == ELineState::Closed) {
            return;
        }
        if (line->WaitingForRefill) {
            line->Pool->RefillLines.Remove(line);
            line->WaitingForRefill = false;
        }
        TMetricPool& pool = *line->Pool;
        if (pool.Mapping) {
            CheckpointOnChange(*line, state->ClosedAtTs);
        }
        pool.OpenLines.erase(line);
        line->Pool->ClosedLines.insert(line);
        if (!IsRegistryMetricName(line->Key.Name)) {
            ++pool.ClosedUserLines;
        }
        line->State.store(ELineState::Closed, std::memory_order_relaxed);
        // Status=Closed hands the consumer role over after the last Append.
        while (TChunk* spare = line->Reserve->TryPop()) {
            RemoveChunkFromLine(line, spare);
            ReturnChunkToFree(spare);
        }
        if (TChunk* writable = line->Storage.Writable.exchange(nullptr, std::memory_order_relaxed)) {
            if (writable->CommittedBytes.load(std::memory_order_relaxed)) {
                writable->State.store(EChunkState::Sealed, std::memory_order_release);
                PublishSealedChunk(writable);
            } else {
                RemoveChunkFromLine(line, writable);
                RetireChunk(writable);
            }
        }
        MaybeDropClosedLine(line);
    }

    TInMemorySnapshot TInMemoryMetricsBackend::CaptureSnapshot() const {
        return CaptureSnapshot(nullptr, true);
    }

    TInMemorySnapshot TInMemoryMetricsBackend::CaptureSnapshot(ui32 lineId) const {
        const auto it = Impl->LinesById.find(lineId);
        return CaptureSnapshot(it != Impl->LinesById.end() ? it->second.get() : nullptr, false);
    }

    TInMemorySnapshot TInMemoryMetricsBackend::CaptureSnapshot(TStringBuf name, std::span<const TLabel> labels) const {
        const auto it = Impl->LinesByKey.find(MakeLineKey(name, labels));
        return CaptureSnapshot(it != Impl->LinesByKey.end() ? it->second.get() : nullptr, false);
    }

    TInMemorySnapshot TInMemoryMetricsBackend::CaptureSnapshot(TLineReader* selectedLine, bool allLines) const {
        auto data = std::make_shared<NInMemoryMetricsPrivate::TSnapshot>();
        auto& snapshot = *data;
        for (const auto& pool : Impl->Pools) {
            if (allLines || (selectedLine && selectedLine->Pool == pool.get())) {
                snapshot.Pools.push_back(pool);
            }
        }
        snapshot.CommonLabels = GetCommonLabels();

        snapshot.SnapshotLines.reserve(allLines ? Impl->LinesById.size() : (selectedLine ? 1 : 0));
        auto captureLine = [&](TLineReader* line) {
            if (line->Recovered && !line->Bound) {
                return;
            }
            TLineSnapshot lineSnapshot;
            lineSnapshot.TimeAnchor = line->TimeAnchor;
            lineSnapshot.TimestampStep = line->TimestampStep;
            lineSnapshot.PoolName = line->Pool->Name;
            lineSnapshot.Owner = &snapshot;
            lineSnapshot.LineId = line->LineId;
            lineSnapshot.Name = line->Key.Name;
            lineSnapshot.Labels = line->Key.Labels;
            lineSnapshot.Meta = line->Meta;
            lineSnapshot.Closed = line->WriteState->Status.load(std::memory_order_acquire) == ELineWriterStatus::Closed;
            if (lineSnapshot.Closed) {
                lineSnapshot.ClosedAt = NInMemoryMetricsPrivate::DecodeTs(line->TimeAnchor, line->WriteState->ClosedAtTs);
            }
            lineSnapshot.ChunkBegin = snapshot.SnapshotChunks.size();

            for (TChunk& entry : line->Storage.Chunks) {
                TChunk* chunk = &entry;
                if (chunk->State.load(std::memory_order_acquire) == EChunkState::Reserved) {
                    continue;
                }
                if (!NInMemoryMetricsPrivate::TryPinChunk(chunk)) {
                    continue;
                }

                // Acquire the published prefix once; the writer may keep appending,
                // but the records in this prefix remain immutable while pinned.
                const ui32 committedBytes = chunk->CommittedBytes.load(std::memory_order_acquire);
                const TChunkView view{
                    .ChunkId = chunk->ChunkId,
                    .FirstTs = NInMemoryMetricsPrivate::DecodeTs(line->TimeAnchor, chunk->FirstTs.load(std::memory_order_acquire)),
                    .LastTs = NInMemoryMetricsPrivate::DecodeTs(line->TimeAnchor, chunk->LastTs.load(std::memory_order_acquire)),
                };
                snapshot.SnapshotChunks.push_back(NInMemoryMetricsPrivate::TSnapshotPinnedChunk{
                    .Chunk = chunk,
                    .View = view,
                    .CommittedBytes = committedBytes,
                });
                ++lineSnapshot.ChunkCount;
            }

            if (lineSnapshot.ChunkCount != 0 || lineSnapshot.Closed) {
                snapshot.SnapshotLines.push_back(std::move(lineSnapshot));
            }
        };
        if (allLines) {
            for (const auto& [_, line] : Impl->LinesById) {
                captureLine(line.get());
            }
        } else if (selectedLine) {
            captureLine(selectedLine);
        }

        return TInMemorySnapshot(std::move(data));
    }

    void TInMemoryMetricsBackend::ReadSnapshot(const TReadSnapshotCallback& cb) const {
        CaptureSnapshot().Read(cb);
    }

    ui64 TInMemoryMetricsBackend::GetReuseWatermark() const noexcept {
        return Impl->ReuseWatermark.load(std::memory_order_acquire);
    }

    const TInMemoryMetricsConfig& TInMemoryMetricsBackend::GetConfig() const noexcept {
        return Impl->Config;
    }

    NHPTimer::STime TInMemoryMetricsBackend::CurrentTimestampTs() const noexcept {
        return static_cast<NHPTimer::STime>(GetCycleCountFast());
    }

    std::optional<ui64> TInMemoryMetricsBackend::GetLastMaterializedValue(const TLineWriterState* state) const noexcept {
        if (!state || state->Status.load(std::memory_order_acquire) != ELineWriterStatus::Ready || !state->HasLastMaterialized.load(std::memory_order_acquire)) {
            return std::nullopt;
        }
        {
            if (Impl->Stopping.load(std::memory_order_acquire)) {
                return std::nullopt;
            }
            TChunk* chunk = state->LastMaterializedChunk.load(std::memory_order_acquire);
            if (!chunk || chunk->Generation.load(std::memory_order_acquire) != state->LastMaterializedGeneration.load(std::memory_order_acquire)
                || chunk->Owner.load(std::memory_order_acquire) != state->Reader) {
                return std::nullopt;
            }
            const auto chunkState = chunk->State.load(std::memory_order_acquire);
            if (chunkState != EChunkState::Writable && chunkState != EChunkState::PendingSeal && chunkState != EChunkState::Sealed) {
                return std::nullopt;
            }
        }
        return state->LastMaterializedValue.load(std::memory_order_acquire);
    }

    ui32 TInMemoryMetricsBackend::GetLineId(const TLineWriterState* state) const noexcept {
        return state && state->Status.load(std::memory_order_acquire) == ELineWriterStatus::Ready && state->Reader ? state->Reader->LineId : 0;
    }

    void TInMemoryMetricsBackend::MarkMaterialized(TLineWriterState* state, ui64 value) noexcept {
        if (state) {
            {
                TChunk* chunk = state->Reader->Storage.Writable.load(std::memory_order_acquire);
                state->LastMaterializedChunk.store(chunk, std::memory_order_release);
                state->LastMaterializedGeneration.store(chunk->Generation.load(std::memory_order_acquire), std::memory_order_release);
            }
            state->LastMaterializedValue.store(value, std::memory_order_release);
            state->HasLastMaterialized.store(true, std::memory_order_release);
        }
    }

} // namespace NActors
