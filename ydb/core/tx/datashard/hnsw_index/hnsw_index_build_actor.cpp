#include "hnsw_index_build_actor.h"
#include <ydb/core/tx/datashard/datashard_impl.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <util/string/cast.h>
#include <util/system/env.h>
#include <util/thread/pool.h>
#include <mutex>

namespace NKikimr::NDataShard {

    using namespace NActors;

    namespace {
        // Graph construction shares one bounded CPU pool per process. Scans,
        // compactions and tablet mailboxes never run CreateIndex.
        TThreadPool& HnswBuildPool() {
            InitializeHnswDeletePool();
            static TThreadPool pool(TThreadPoolParams().SetThreadName("HnswBuild"));
            static const bool started = [&] {
                constexpr ui32 DefaultThreads = 2;
                constexpr ui32 MaxThreads = 16;
                ui32 threads = 0;
                if (!TryFromString(GetEnv("YDB_HNSW_BUILD_THREADS"), threads) || threads == 0) {
                    threads = DefaultThreads;
                }
                pool.Start(Min(threads, MaxThreads), 16);
                return true;
            }();
            Y_UNUSED(started);
            return pool;
        }

        struct TEvBuildDone : TEventLocal<TEvBuildDone, EventSpaceBegin(TKikimrEvents::ES_PRIVATE) + 100> {
            THnswIndexBuildResult Result;
            explicit TEvBuildDone(THnswIndexBuildResult&& result) : Result(std::move(result)) {}
        };

        struct TBuildCompletionTarget {
            std::mutex Mutex;
            TActorSystem* System = nullptr;
            TActorId Actor;
            bool Alive = true;

            void Close() {
                std::lock_guard guard(Mutex);
                Alive = false;
            }
            void Send(THnswIndexBuildResult&& result) {
                std::lock_guard guard(Mutex);
                if (Alive) { System->Send(IEventHandle::Create(Actor, TActorId(), NActors::NewEvent<TEvBuildDone>(std::move(result)))); }
            }
        };
    }

    class THnswIndexBuildWorker : public NActors::TActorWithExceptionHandler<TActorBootstrapped<THnswIndexBuildWorker>> {
    public:
        THnswIndexBuildWorker(const Ydb::Table::VectorIndexSettings& settings,
            std::vector<std::pair<TString, TString>> rows, std::shared_ptr<void> reservation,
            ui64 budget, THnswIndexBuildCallback callback, bool allowEmpty,
            std::shared_ptr<std::atomic<bool>> cancelled, std::function<void(ui64)> reduceReservation,
            std::shared_ptr<void> byteL2Reservation)
            : TActorWithExceptionHandler(NKikimrServices::TActivity::DATASHARD_READ_SCAN)
            , Settings(settings), Rows(std::move(rows)), Reservation(std::move(reservation))
            , Budget(budget), Callback(std::move(callback)), AllowEmpty(allowEmpty)
            , Cancelled(cancelled ? std::move(cancelled) : std::make_shared<std::atomic<bool>>(false))
            , ReduceReservation(std::move(reduceReservation))
            , ByteL2Reservation(std::move(byteL2Reservation))
        {}

        ~THnswIndexBuildWorker() {
            Cancelled->store(true, std::memory_order_relaxed);
            if (Target) { Target->Close(); }
        }

        void Bootstrap(const TActorContext& ctx) {
            Become(&TThis::StateWork);
            Target = std::make_shared<TBuildCompletionTarget>();
            Target->System = ctx.ActorSystem();
            Target->Actor = SelfId();
            const bool added = HnswBuildPool().AddFunc([
                target = std::weak_ptr<TBuildCompletionTarget>(Target), cancelled = Cancelled,
                settings = Settings, rows = std::move(Rows), reservation = std::move(Reservation),
                budget = Budget, allowEmpty = AllowEmpty, reduce = std::move(ReduceReservation),
                byteL2Reservation = std::move(ByteL2Reservation)]() mutable {
                THnswIndexBuildResult result;
                try {
                    const bool includeLosslessL2 = !byteL2Reservation;
                    auto index = THnswIndex::Build(settings, rows, budget, result.Error, allowEmpty,
                        cancelled.get(), std::move(byteL2Reservation));
                    rows.clear();
                    rows.shrink_to_fit();
                    if (index && !cancelled->load(std::memory_order_relaxed)) {
                        if (reduce) { reduce(index->EstimatedMemoryBytes(includeLosslessL2)); }
                        result.MemoryReservation = reservation;
                        if (reservation) {
                            index->SetGraphReservation(reservation, /*deferDeletion=*/true);
                        }
                        result.Index = std::move(index);
                    }
                } catch (const std::exception& error) {
                    result.Error = error.what();
                } catch (...) {
                    result.Error = "Unknown exception while building HNSW graph";
                }
                if (auto notifier = target.lock()) { notifier->Send(std::move(result)); }
            });
            if (!added) {
                THnswIndexBuildResult result;
                result.Error = "HNSW node build queue is full";
                Finish(std::move(result), ctx);
            }
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvBuildDone, Handle);
                cFunc(TEvents::TEvPoison::EventType, Cancel);
            }
        }

        bool OnUnhandledException(const std::exception& error) override {
            const auto& ctx = TActivationContext::AsActorContext();
            LOG_ERROR_S(ctx, NKikimrServices::TX_DATASHARD, "HNSW build actor " << SelfId() << ": " << error.what());
            THnswIndexBuildResult result;
            result.Error = error.what();
            Finish(std::move(result), ctx);
            return true;
        }

    private:
        void Handle(TEvBuildDone::TPtr& ev) { Finish(std::move(ev->Get()->Result), TActivationContext::AsActorContext()); }
        void Cancel() {
            Cancelled->store(true, std::memory_order_relaxed);
            THnswIndexBuildResult result;
            result.Error = "HNSW build cancelled";
            Finish(std::move(result), TActivationContext::AsActorContext());
        }
        void Finish(THnswIndexBuildResult&& result, const TActorContext& ctx) {
            if (!Completed) {
                Completed = true;
                Callback(std::move(result), ctx);
            }
            PassAway();
        }

        Ydb::Table::VectorIndexSettings Settings;
        std::vector<std::pair<TString, TString>> Rows;
        std::shared_ptr<void> Reservation;
        ui64 Budget;
        THnswIndexBuildCallback Callback;
        bool AllowEmpty;
        std::shared_ptr<std::atomic<bool>> Cancelled;
        std::function<void(ui64)> ReduceReservation;
        std::shared_ptr<void> ByteL2Reservation;
        std::shared_ptr<TBuildCompletionTarget> Target;
        bool Completed = false;
    };

    IActor* CreateHnswIndexBuildWorker(const Ydb::Table::VectorIndexSettings& settings,
        std::vector<std::pair<TString, TString>> rows, std::shared_ptr<void> reservation,
        ui64 budget, THnswIndexBuildCallback callback, bool allowEmpty,
        std::shared_ptr<std::atomic<bool>> cancelled, std::function<void(ui64)> reduceReservation,
        std::shared_ptr<void> byteL2Reservation) {
        return new THnswIndexBuildWorker(settings, std::move(rows), std::move(reservation), budget,
            std::move(callback), allowEmpty, std::move(cancelled), std::move(reduceReservation), std::move(byteL2Reservation));
    }

    // Retains the existing friendship with TDataShard while adapting the common
    // worker result to DataShard's private lazy-build event.
    class THnswIndexBuildActor {
    public:
        static IActor* Create(const TActorId& replyTo, ui32 localTid, ui32 vectorColumnTag,
                              ui64 rowCountAtBuild,
                              const Ydb::Table::VectorIndexSettings& settings,
                              std::vector<std::pair<TString, TString>> keysAndVectors,
                              std::shared_ptr<void> memoryReservation,
                              ui64 maxMemoryBytes, TRowVersion baseVersion, ui64 buildToken, bool allowEmpty, TPathId indexId, ui64 memoryOwner,
                              std::shared_ptr<std::atomic<bool>> cancelled, std::function<void(ui64)> reduceReservation,
                              std::shared_ptr<void> byteL2Reservation) {
            return CreateHnswIndexBuildWorker(settings, std::move(keysAndVectors),
                                              std::move(memoryReservation), maxMemoryBytes,
                                              [replyTo, localTid, indexId, memoryOwner, vectorColumnTag, rowCountAtBuild, settings, baseVersion, buildToken](THnswIndexBuildResult&& buildResult, const TActorContext& ctx) mutable {
                                                  auto result = NActors::MakeEventUnique<TDataShard::TEvPrivate::TEvHnswIndexBuildResult>();
                                                  result->LocalTid = localTid;
                                                  result->IndexId = indexId;
                                                  result->VectorColumnTag = vectorColumnTag;
                                                  result->RowCountAtBuild = rowCountAtBuild;
                                                  result->Settings = settings;
                                                  result->BaseVersion = baseVersion;
                                                  result->BuildToken = buildToken;
                                                  result->MemoryOwner = memoryOwner;
                                                  result->Index = std::move(buildResult.Index);
                                                  result->MemoryReservation = std::move(buildResult.MemoryReservation);
                                                  result->Error = std::move(buildResult.Error);
                                                  ctx.Send(replyTo, result.release());
                                              }, allowEmpty, std::move(cancelled), std::move(reduceReservation), std::move(byteL2Reservation));
        }
    };

    IActor* CreateHnswIndexBuildActor(const TActorId& replyTo, ui32 localTid, ui32 vectorColumnTag,
                                      ui64 rowCountAtBuild,
                                      const Ydb::Table::VectorIndexSettings& settings,
                                      std::vector<std::pair<TString, TString>> keysAndVectors,
                                      std::shared_ptr<void> memoryReservation,
                                      ui64 maxMemoryBytes, TRowVersion baseVersion, ui64 buildToken, bool allowEmpty, TPathId indexId, ui64 memoryOwner,
                              std::shared_ptr<std::atomic<bool>> cancelled, std::function<void(ui64)> reduceReservation,
                              std::shared_ptr<void> byteL2Reservation) {
        return THnswIndexBuildActor::Create(replyTo, localTid, vectorColumnTag,
                                            rowCountAtBuild, settings, std::move(keysAndVectors),
                                            std::move(memoryReservation), maxMemoryBytes, baseVersion, buildToken,
                                            allowEmpty, indexId, memoryOwner, std::move(cancelled),
                                            std::move(reduceReservation), std::move(byteL2Reservation));
    }

    void TDataShard::Handle(TEvPrivate::TEvHnswSnapshotFinished::TPtr& ev, const TActorContext& ctx) {
        auto& scanned = *ev->Get();
        auto* entry = FindHnswIndexEntry(scanned.LocalTid, scanned.IndexId);
        const bool current = IsHnswBuildCurrent(scanned.LocalTid, scanned.BuildToken, scanned.IndexId);
        if (entry && entry->BuildToken == scanned.BuildToken) { entry->ScanId = 0; }
        if (current && scanned.Result.MemoryExhausted) {
            // Reclaim optional storage before trying the replacement scan again.
            for (const auto& view : entry->Generations) {
                if (auto graph = view.lock()) {
                    graph->ReleaseLosslessL2Bytes();
                }
            }
        }
        if (!current || !CanBuildHnswIndex() || !scanned.Result.Success) {
            auto result = NActors::MakeEventUnique<TEvPrivate::TEvHnswIndexBuildResult>();
            result->LocalTid = scanned.LocalTid;
            result->IndexId = scanned.IndexId;
            result->BuildToken = scanned.BuildToken;
            result->MemoryOwner = scanned.MemoryOwner;
            result->BelowMinRows = scanned.Result.BelowMinRows;
            result->Error = "HNSW snapshot scan cancelled or exceeded its memory budget";
            ctx.Send(SelfId(), result.release());
            return;
        }
        auto& input = scanned.Result;
        auto* worker = CreateHnswIndexBuildActor(SelfId(), scanned.LocalTid, entry->VectorColumnTag,
            input.Rows.size(), entry->Settings, std::move(input.Rows), std::move(input.MemoryReservation),
            input.ReservedBytes, entry->BuildVersion, scanned.BuildToken, input.AllowEmpty,
            scanned.IndexId, scanned.MemoryOwner, entry->CancelBuild,
            std::move(input.ReduceReservation), std::move(input.ByteL2Reservation));
        const auto actor = TActivationContext::Register(worker, SelfId(), TMailboxType::HTSwap, AppData()->BatchPoolId);
        entry->BuildActor = actor;
        Actors.insert(actor);
    }

    void TDataShard::Handle(TEvPrivate::TEvHnswIndexBuildResult::TPtr& ev, const TActorContext& ctx) {
        Actors.erase(ev->Sender);
        auto* result = ev->Get();
        HnswBuildsInFlight.erase(result->BuildToken);
        if (auto* entry = FindHnswIndexEntry(result->LocalTid, result->IndexId);
                entry && entry->BuildToken == result->BuildToken) { entry->BuildActor = {}; }
        if (!IsHnswBuildCurrent(result->LocalTid, result->BuildToken, result->IndexId)) {
            auto* it = FindHnswIndexEntry(result->LocalTid, result->IndexId);
            if (HnswCacheMemoryTracker && (!it || it->MemoryOwner != result->MemoryOwner || it->BuildToken == result->BuildToken)) {
                HnswCacheMemoryTracker->ResetDemand(result->MemoryOwner);
            }
            if (it && it->BuildToken == result->BuildToken) {
                DeferHnswIndexBuild(result->LocalTid, TDuration::Seconds(1), result->IndexId);
                ScheduleHnswRebuild(result->LocalTid, result->IndexId);
            }
            return;
        }
        if (result->BelowMinRows) {
            // A successful scan of a small partition is not a failed build. Writes
            // and settings changes re-enable it; reads alone must not scan again.
            const auto& entry = *FindHnswIndexEntry(result->LocalTid, result->IndexId);
            if (entry.Changes->CountAfter(entry.BuildVersion)) {
                // The table may have grown while the snapshot scan was running.
                DeferHnswIndexBuild(result->LocalTid, TDuration::Zero(), result->IndexId);
                ScheduleHnswRebuild(result->LocalTid, result->IndexId);
            } else {
                DisableHnswIndexBuild(result->LocalTid, result->IndexId, /* belowMinRows */ true);
            }
            return;
        }
        if (result->Index) {
            LOG_INFO_S(ctx, NKikimrServices::TX_DATASHARD,
                       TabletID() << " HNSW: lazy build completed for localTid=" << result->LocalTid << " indexId=" << result->IndexId
                                  << " size=" << result->Index->Size()
                                  << " baseVersion=" << result->BaseVersion << " buildToken=" << result->BuildToken);
            SetHnswIndex(result->LocalTid, std::move(result->Index), std::move(result->MemoryReservation),
                         result->RowCountAtBuild, result->VectorColumnTag, result->Settings,
                         result->BaseVersion, result->BuildToken, result->IndexId);
        } else {
            auto* entry = FindHnswIndexEntry(result->LocalTid, result->IndexId);
            DeferHnswIndexBuild(result->LocalTid, TDuration::Seconds(5), result->IndexId,
                AppData()->FeatureFlags.GetEnableHnswIndex());
            if (entry && !entry->Index && !entry->InitialBuildAttemptsLeft) {
                DisableHnswIndexBuild(result->LocalTid, result->IndexId);
            } else {
                ScheduleHnswRebuild(result->LocalTid, result->IndexId);
            }
            LOG_NOTICE_S(ctx, NKikimrServices::TX_DATASHARD,
                         TabletID() << " HNSW: lazy build failed for localTid=" << result->LocalTid << " indexId=" << result->IndexId
                                    << ": " << result->Error);
        }
    }

} // namespace NKikimr::NDataShard
