#include "datashard_impl.h"
#include <ydb/core/tablet_flat/flat_scan_spent.h>
#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/actor_coroutine.h>
#include <ydb/core/split/split.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/core/tablet_flat/flat_stat_table.h>
#include <ydb/core/tablet_flat/flat_bio_stats.h>
#include <ydb/core/tablet_flat/flat_dbase_sz_env.h>
#include "ydb/core/tablet_flat/shared_sausagecache.h"
#include <ydb/core/protos/datashard_config.pb.h>
#include <util/generic/algorithm.h>

namespace NKikimr {
namespace NDataShard {

using namespace NResourceBroker;
using namespace NSharedCache;
using namespace NTable;

struct TTableStatsCoroBuilderArgs {
    TActorId ReplyTo;
    ui64 TabletId;
    ui64 TableId;
    TActorId ExecutorId;
    ui64 IndexSize;
    TAutoPtr<TSubset> Subset;
    ui64 MemRowCount;
    ui64 MemDataSize;
    ui64 RowCountResolution;
    ui64 DataSizeResolution;
    ui32 HistogramBucketsCount;
    ui64 SearchHeight;
    bool HasSchemaChanges;
    TInstant StatsUpdateTime;
};

class TPrivateStatsPageCache {
public:
    using TResultEvent = NSharedCache::TEvResult;

    template <class THost>
    const TSharedData* TryGetIndexPage(
        THost& host, const TPart* part, const TPageLocation& location, NPage::TGroupId groupId) {
        auto partStore = CheckedCast<const TPrivatePartStore*>(part);
        auto info = partStore->PageCollections.at(part->IndexSlot(groupId)).Get();
        Y_ENSURE(NPage::IsIndexPage(location.Type));

        auto& partPages = Pages[info];
        auto page = partPages.FindPtr(location.Offset);
        if (page != nullptr) {
            return page;
        }

        PagesSize += location.Size;
        host.Send(MakeSharedPageCacheId(),
            NActors::NewEvent<NSharedCache::TEvRequest>(NSharedCache::EPriority::Bkgr, info->PageCollection, TVector<NKikimr::NTable::NPage::TPageLocation>{ location }));

        host.Interrupt();
        auto ev = host.WaitForPageResult();
        if (auto status = ev->Get()->Status; status != NKikimrProto::OK) {
            host.FailPageFetch(status);
        }
        host.Resume();

        for (auto& loaded : ev->Get()->Pages) {
            partPages.emplace(loaded.Offset, TPinnedPageRef(loaded.Page).GetData());
            PageRefs.emplace_back(std::move(loaded.Page));
        }

        page = partPages.FindPtr(location.Offset);
        Y_ENSURE(page != nullptr);

        return page;
    }

    ui64 GetLoadedSize() const noexcept {
        return PagesSize;
    }

    bool HandleEvent(const IEventHandle& ev) {
        return ev.GetTypeRewrite() == ui32(NSharedCache::EEv::EvUpdated);
    }

    template <class THost>
    void Unregister(THost& host) {
        host.Send(MakeSharedPageCacheId(), NActors::NewEvent<NSharedCache::TEvUnregister>());
    }

private:
    THashMap<const NTabletFlatExecutor::TPrivatePageCache::TPageCollection*, THashMap<TPageOffset, TSharedData>> Pages;
    TVector<TSharedPageRef> PageRefs;
    ui64 PagesSize = 0;
};

template <class TPageCache>
class TTableStatsCoroBuilder : public TActorCoroImpl, private IPages, TTableStatsCoroBuilderArgs {
private:
    friend TPageCache;
    using TPageResultEvent = typename TPageCache::TResultEvent;
    using ECode = TDataShard::TEvPrivate::TEvBuildTableStatsError::ECode;

    static constexpr TDuration MaxCoroutineExecutionTime = TDuration::MilliSeconds(5);

    enum {
        EvResume = EventSpaceBegin(TEvents::ES_PRIVATE)
    };

    struct TExTableStatsError {
        TExTableStatsError(ECode code, const TString& msg)
            : Code(code)
            , Message(msg)
        {}

        ECode Code;
        TString Message;
    };

public:
    TTableStatsCoroBuilder(TTableStatsCoroBuilderArgs args)
        : TActorCoroImpl(/* stackSize */ 64_KB, /* allowUnhandledDtor */ true)
        , TTableStatsCoroBuilderArgs(args)
    {}

    void Run() override {
        try {
            RunImpl();
        } catch (const TDtorException&) {
            return; // coroutine terminated
        } catch (const TExTableStatsError& ex) {
            Send(ReplyTo, NActors::NewEvent<TDataShard::TEvPrivate::TEvBuildTableStatsError>(TableId, ex.Code, ex.Message));
        } catch (const std::exception& exc) {
            Send(ReplyTo, NActors::NewEvent<TDataShard::TEvPrivate::TEvBuildTableStatsError>(TableId, std::current_exception(), exc.what()));
        }

        Send(MakeResourceBrokerID(), NActors::NewEvent<TEvResourceBroker::TEvNotifyActorDied>());
        PageCache.Unregister(*this);
    }

    TResult Locate(const TMemTable*, ui64, ui32) override {
        Y_ENSURE(false, "IPages::Locate(TMemTable*, ...) shouldn't be used here");
    }

    TResult Locate(const TPart*, ui64, ELargeObj) override {
        Y_ENSURE(false, "IPages::Locate(TPart*, ...) shouldn't be used here");
    }

    const TSharedData* TryGetPage(const TPart*, const TPageLocation&, TGroupId) override {
        Y_ENSURE(false, "IPages::TryGetPage(...) shouldn't be used here");
    }

    const TSharedData* TryGetIndexPage(const TPart* part, const TPageLocation& location, TGroupId groupId) override {
        return PageCache.TryGetIndexPage(*this, part, location, groupId);
    }

private:
    auto WaitForPageResult() {
        return WaitForSpecificEvent<TPageResultEvent>(&TTableStatsCoroBuilder::ProcessUnexpectedEvent);
    }

    void FailPageFetch(NKikimrProto::EReplyStatus status) {
        YDB_LOG_ERROR_CTX_COMP(GetActorContext(), NKikimrServices::TABLET_STATS_BUILDER, "Failed to build at datashard for table when requested pages",
            {"tabletId", TabletId},
            {"tableId", TableId},
            {"status", status});
        throw TExTableStatsError(ECode::FETCH_PAGE_FAILED, NKikimrProto::EReplyStatus_Name(status));
    }

    void RunImpl() {
        ObtainResources();

        auto ev = THolder(NActors::NewEvent<TDataShard::TEvPrivate::TEvBuildTableStatsResult>());
        ev->TableId = TableId;
        ev->StatsUpdateTime = StatsUpdateTime;
        ev->PartCount = Subset->Flatten.size() + Subset->ColdParts.size();
        ev->MemRowCount = MemRowCount;
        ev->MemDataSize = MemDataSize;
        ev->SearchHeight = SearchHeight;
        ev->HasSchemaChanges = HasSchemaChanges;

        GetPartOwners(*Subset, ev->PartOwners);

        Subset->ColdParts.clear(); // stats won't include cold parts, if any
        Spent = new TSpent(TAppData::TimeProvider.Get());
        CoroutineDeadline = GetCycleCountFast() + DurationToCycles(MaxCoroutineExecutionTime);

        BuildStats(*Subset, ev->Stats, RowCountResolution, DataSizeResolution, HistogramBucketsCount, this, [this](){
            const auto now = GetCycleCountFast();

            if (now > CoroutineDeadline) {
                Send(new IEventHandle(EvResume, 0, SelfActorId, {}, nullptr, 0));

                Interrupt();
                WaitForSpecificEvent([](IEventHandle& ev) {
                    return ev.Type == EvResume;
                }, &TTableStatsCoroBuilder::ProcessUnexpectedEvent);
                Resume();
            }
        }, TStringBuilder() << "Building stats at datashard " << TabletId << ", for tableId " << TableId << ": ");

        Y_ASSERT(IndexSize == ev->Stats.IndexSize.Size);

        YDB_LOG_INFO_CTX_COMP(GetActorContext(), NKikimrServices::TABLET_STATS_BUILDER, "Stats at datashard for tableId LoadedSize",
            {"tabletId", TabletId},
            {"tableId", TableId},
            {"stats", ev->Stats},
            {"partCount", ev->PartCount},
            {"hasBorrowedParts", (ev->PartOwners.size() > 1 || (ev->PartOwners.size() == 1 && *ev->PartOwners.begin() != TabletId))},
            {"hasSchemaChanges", ev->HasSchemaChanges},
            {"loadedSize", PageCache.GetLoadedSize()},
            {"spent", NFmt::Do(*Spent)});

        Send(ReplyTo, ev.Release());
    }

    void ProcessUnexpectedEvent(TAutoPtr<IEventHandle> ev) {
        if (PageCache.HandleEvent(*ev)) {
            return;
        }
        switch (ev->GetTypeRewrite()) {
            case TEvResourceBroker::EvTaskOperationError: {
                const auto* msg = ev->CastAsLocal<TEvResourceBroker::TEvTaskOperationError>();
                YDB_LOG_ERROR_CTX_COMP(GetActorContext(), NKikimrServices::TABLET_STATS_BUILDER, "Failed to allocate resource",
                    {"error", msg->Status.Message},
                    {"tabletId", TabletId},
                    {"tableId", TableId});
                throw TExTableStatsError(ECode::RESOURCE_ALLOCATION_FAILED, msg->Status.Message);
            }

            case ui32(NTabletFlatExecutor::NBlockIO::EEv::Stat): {
                ev->Rewrite(ev->GetTypeRewrite(), ExecutorId);
                Send(ev.Release());
                break;
            }

            case TEvents::TSystem::Poison:
                throw TExTableStatsError(ECode::ACTOR_DIED, "Poisoned");

            default:
                throw TExTableStatsError(ECode::UNHANDLED_EVENT, TStringBuilder() <<
                    "Unhandled event type: " << ev->GetTypeRewrite() << " event: " << ev->ToString());
        }
    }

    void ObtainResources() {
        auto submit = NActors::MakeEventUnique<TEvResourceBroker::TEvSubmitTask>(
            /* task id */ 1,
            /* task name */ TStringBuilder() << "build-stats-table-" << TableId << "-tablet-" << TabletId,
            /* cpu & memory */ TResourceValues{{ 1, 0 }},
            /* task type */ "datashard_build_stats",
            /* priority */ 5,
            /* cookie */ nullptr);
        submit->SetOwner(TabletId);
        Send(MakeResourceBrokerID(), submit.release());

        auto ev = WaitForSpecificEvent<TEvResourceBroker::TEvResourceAllocated>(&TTableStatsCoroBuilder::ProcessUnexpectedEvent);
        auto msg = ev->Get();
        Y_ENSURE(!msg->Cookie.Get(), "Unexpected cookie in TEvResourceAllocated");
        Y_ENSURE(msg->TaskId == 1, "Unexpected task id in TEvResourceAllocated");
    }

    void Interrupt() {
        Spent->Alter(false); // pause measurement
    }

    void Resume() {
        Spent->Alter(true); // resume measurement
        CoroutineDeadline = GetCycleCountFast() + DurationToCycles(MaxCoroutineExecutionTime);
    }

    TPageCache PageCache;
    ui64 CoroutineDeadline;
    TAutoPtr<TSpent> Spent;
};

THolder<TActorCoroImpl> MakeTableStatsBuilder(TTableStatsCoroBuilderArgs args) {
    return MakeHolder<TTableStatsCoroBuilder<TPrivateStatsPageCache>>(std::move(args));
}

class TDataShard::TTxGetTableStats : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
private:
    TEvDataShard::TEvGetTableStats::TPtr Ev;
    TAutoPtr<TEvDataShard::TEvGetTableStatsResult> Result;

public:
    TTxGetTableStats(TDataShard* ds, TEvDataShard::TEvGetTableStats::TPtr ev)
        : TBase(ds)
        , Ev(ev)
    {}

    TTxType GetTxType() const override { return TXTYPE_GET_TABLE_STATS; }

    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        Y_UNUSED(ctx);

        ui64 tableId = Ev->Get()->Record.GetTableId();

        Result = new TEvDataShard::TEvGetTableStatsResult(Self->TabletID(), Self->PathOwnerId, tableId);
        Result->Record.SetFollowerId(Self->FollowerId());
        if (Ev->Get()->Record.HasCdcStreamPathId()) {
            const auto streamId = TPathId::FromProto(Ev->Get()->Record.GetCdcStreamPathId());
            const auto* table = Self->TableInfos.FindPtr(tableId);
            const auto* stream = table ? (*table)->CdcStreams.FindPtr(streamId) : nullptr;
            if (Self->IsFollower() || Self->State != TShardState::Ready) {
                return true;
            }
            if (!stream || stream->State != NKikimrSchemeOp::ECdcStreamStateDisabled) {
                return true;
            }

            // A split child must also wait for delivery from the previous shards.
            const bool pending = AnyOf(Self->ChangesQueue, [&](const auto& item) {
                return item.second.PathId == streamId;
            });
            Result->Record.SetCdcStreamDrained(!pending && Self->ReceiveActivationsFrom.empty());
            return true;
        }

        if (Ev->Get()->Record.HasHnswIndexBuildId()) {
            Result->Record.SetHnswIndexBuildId(Ev->Get()->Record.GetHnswIndexBuildId());
            Result->Record.SetHnswProbeRound(Ev->Get()->Record.GetHnswProbeRound());
            Result->Record.SetHnswStatisticsDisabled(Self->StatisticsDisabled);
        }

        const auto appData = AppData(ctx);
        const bool dropHistogram = appData->FeatureFlags.GetEnableDataShardSplitHistogramOmission();
        const bool selectSplitKey = dropHistogram || appData->FeatureFlags.GetEnableDataShardSplitKeySelection();
        const bool sortHistogram = selectSplitKey || appData->FeatureFlags.GetEnableDataShardSplitHistogramSorting();

        // Set split protocol version before anything else.
        // Follower wouldn't know what table it serves until the first read.
        FillSplitProtocolVersion(Result->Record.MutableTableStats(), sortHistogram, selectSplitKey, dropHistogram);

        const auto tableInfoIt = Self->TableInfos.find(tableId);

        if (tableInfoIt == Self->TableInfos.end()) {
            return true;
        }

        const auto& request = Ev->Get()->Record;
        if (request.HasHnswIndexBuildId() && !Self->IsFollower() && Self->State == TShardState::Ready) {
            const auto& table = *tableInfoIt->second;
            const bool matchingBuild = table.HnswInitialBuildId == request.GetHnswIndexBuildId();
            if (request.GetHnswReleaseBuild() && matchingBuild) {
                // Persist before acknowledging. Split children that inherit this
                // schema must be able to rebuild without the coordinator.
                auto updated = MakeIntrusive<TUserTable>(table);
                NKikimrSchemeOp::TTableDescription schema;
                updated->GetSchema(schema);
                schema.ClearHnswInitialBuildId();
                schema.ClearHnswInitialBuildDeadlineUs();
                updated->HnswInitialBuildId = 0;
                updated->HnswInitialBuildDeadline = TInstant::Zero();
                updated->SetSchema(schema);
                NIceDb::TNiceDb db(txc.DB);
                Self->PersistUserTable(db, tableId, *updated);
                Self->SetUserTable(TPathId(Self->PathOwnerId, tableId), updated);
            } else if (request.GetHnswStartBuild() && appData->FeatureFlags.GetEnableHnswIndex()
                    && (matchingBuild || !table.HnswInitialBuildId)) {
                for (const auto& [indexId, metadata] : table.HnswIndexes) {
                    if (metadata.Settings.vector_type() != Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT) {
                        continue;
                    }
                    auto* entry = Self->GetOrCreateHnswIndexEntry(table.LocalTid, indexId);
                    if (entry && entry->CoordinatedBuildId != request.GetHnswIndexBuildId()) {
                        entry->CoordinatedBuildId = request.GetHnswIndexBuildId();
                        Self->RequestHnswIndexBuild(table.LocalTid, metadata.VectorColumnTag, metadata.Settings, indexId);
                    }
                }
            }
        }
        const TUserTable& tableInfo = *tableInfoIt->second;
        if (request.HasHnswIndexBuildId()) {
            Result->Record.SetShardState(Self->State);
            bool building = false;
            bool finished = !tableInfo.HnswIndexes.empty();
            TString fallback;
            for (const auto& [indexId, metadata] : tableInfo.HnswIndexes) {
                const auto* entry = Self->FindHnswIndexEntry(tableInfo.LocalTid, indexId);
                const bool active = entry && (entry->Building || entry->RebuildScheduled
                    || (entry->InitialBuildAttemptsLeft && entry->NextScanAttemptAt != TInstant::Max()));
                building |= active;
                if (Self->GetHnswIndex(tableInfo.LocalTid, metadata.VectorColumnTag, metadata.Settings,
                        false, TRowVersion::Max(), indexId)) {
                    continue;
                }
                TString reason;
                if (!appData->FeatureFlags.GetEnableHnswIndex()) {
                    reason = "feature disabled";
                } else if (Self->IsHnswCacheMemoryLimitKnown() && !Self->GetHnswCacheMemoryLimit()) {
                    reason = "cache disabled";
                } else if (entry && entry->CoordinatedBuildId == request.GetHnswIndexBuildId() && !active) {
                    reason = "graph build finished without a graph";
                }
                finished &= !reason.empty();
                if (!reason.empty()) {
                    fallback = std::move(reason);
                }
            }
            Result->Record.SetHnswBuildInProgress(building);
            Result->Record.SetHnswBuildFinished(finished);
            Result->Record.SetHnswFallbackReason(fallback);
            Result->Record.SetHnswBuildReleased(!tableInfo.HnswInitialBuildId);
            Result->Record.SetHnswStatsFresh(!tableInfo.StatsNeedUpdate && !tableInfo.StatsUpdateInProgress);
        }

        // Return the key access sample if it has been collected no more
        // than 30 seconds ago or it has been active for at least 5 seconds
        //
        // NOTE: This must be done before calling EnableKeyAccessSampling()
        //       because this function resets StopKeyAccessSamplingAt and clears
        //       the current key access data (if available)
        const auto currentTime = appData->TimeProvider->Now();

        const TDuration sampleMinCollection = TDuration::Seconds(
            appData->DataShardConfig.GetKeyAccessSampleCollectionMinIntervalSeconds()
        );

        const TDuration sampleMaxCollection = TDuration::Seconds(
            appData->DataShardConfig.GetKeyAccessSampleCollectionMaxIntervalSeconds()
        );

        const TDuration sampleValidity = TDuration::Seconds(
            appData->DataShardConfig.GetKeyAccessSampleValidityIntervalSeconds()
        );

        bool returnKeyAccessSample = false;

        if (Self->CurrentKeySampler == Self->EnabledKeySampler) {
            // Key access collection is active
            if (Self->StartedKeyAccessSamplingAt + sampleMinCollection <= currentTime) {
                // The key collection has been active for at least the min required time
                returnKeyAccessSample = true;
            }
        } else {
            // Key access collection is not active
            if (Self->StopKeyAccessSamplingAt + sampleValidity >= currentTime) {
                // There is a valid key access data not older than some min age
                returnKeyAccessSample = true;
            }
        }

        if (returnKeyAccessSample) {
            // NOTE: It is important to return the key access data even if the caller
            //       did not set the collectKeySample flag. SchemeShard may initiate
            //       the split-by-load operation (and use the key access data)
            //       even if it did not want to do the split-by-load when sending
            //       the EvGetTableStats message
            FillSplitByLoad(Result->Record.MutableTableStats(), tableInfo, sortHistogram, selectSplitKey, dropHistogram);
        }

        // Start collecting key samples or extend the duration of the active collection
        if (Ev->Get()->Record.GetCollectKeySample()) {
            Self->EnableKeyAccessSampling(ctx, currentTime + sampleMaxCollection);
        }

        // Fill stats with current mem table size:
        auto memSize = txc.DB.GetTableMemSize(tableInfo.LocalTid);
        auto memRowCount = txc.DB.GetTableMemRowCount(tableInfo.LocalTid);
        if (tableInfo.ShadowTid) {
            memSize += txc.DB.GetTableMemSize(tableInfo.ShadowTid);
            memRowCount += txc.DB.GetTableMemRowCount(tableInfo.ShadowTid);
        }

        Result->Record.MutableTableStats()->SetInMemSize(memSize);
        Result->Record.MutableTableStats()->SetLastAccessTime(tableInfo.Stats.AccessTime.MilliSeconds());
        Result->Record.MutableTableStats()->SetLastUpdateTime(tableInfo.Stats.UpdateTime.MilliSeconds());

        tableInfo.Stats.DataSizeResolution = Ev->Get()->Record.GetDataSizeResolution();
        tableInfo.Stats.RowCountResolution = Ev->Get()->Record.GetRowCountResolution();
        tableInfo.Stats.HistogramBucketsCount = Ev->Get()->Record.GetHistogramBucketsCount();

        // Check if first stats update has been completed (happens only for leaders)
        bool ready = (tableInfo.Stats.StatsUpdateTime != TInstant());
        Result->Record.SetFullStatsReady(ready);

        if (ready) {
            const TStats& stats = tableInfo.Stats.DataStats;
            const auto totalDataSize = stats.DataSize.Size + memSize;
            Result->Record.MutableTableStats()->SetIndexSize(stats.IndexSize.Size);
            Result->Record.MutableTableStats()->SetByKeyFilterSize(stats.ByKeyFilterSize);
            Result->Record.MutableTableStats()->SetDataSize(totalDataSize);
            Result->Record.MutableTableStats()->SetRowCount(stats.RowCount + memRowCount);
            FillHistogram(stats.RowCountHistogram, *Result->Record.MutableTableStats()->MutableRowCountHistogram());

            FillSplitBySize(Result->Record.MutableTableStats(), tableInfo, totalDataSize, selectSplitKey, dropHistogram);

            Result->Record.MutableTableStats()->SetPartCount(tableInfo.Stats.PartCount);
            Result->Record.MutableTableStats()->SetSearchHeight(tableInfo.Stats.SearchHeight);
            Result->Record.MutableTableStats()->SetHasSchemaChanges(tableInfo.Stats.HasSchemaChanges);
            Result->Record.MutableTableStats()->SetLastFullCompactionTs(tableInfo.Stats.LastFullCompaction.Seconds());
            Result->Record.MutableTableStats()->SetHasLoanedParts(Self->Executor()->HasLoanedParts());

            Result->Record.SetShardState(Self->State);
            for (const auto& pi : tableInfo.Stats.PartOwners) {
                Result->Record.AddUserTablePartOwners(pi);
            }

            for (const auto& pi : Self->SysTablesPartOwners) {
                Result->Record.AddSysTablesPartOwners(pi);
            }

            if (tableInfo.SpecialTableType == NKikimrSchemeOp::ESpecialTableType::ESpecialTableTypeFulltextCompact ||
                tableInfo.SpecialTableType == NKikimrSchemeOp::ESpecialTableType::ESpecialTableTypeFulltextCompactRelevance) {
                // For now, only allow to split compact fulltext index table by prefix + __ydb_token
                const auto prefixSize = tableInfo.KeyColumnIds.size() - NTableIndex::NFulltext::CompactTableKeySize;
                auto pb = Result->Record.MutableTableStats();
                if (pb->GetSplitBySizeSuggestedKey().size()) {
                    TSerializedCellVec key(pb->GetSplitBySizeSuggestedKey());
                    if (key.GetCells().size() > prefixSize + 1) {
                        pb->SetSplitBySizeSuggestedKey(TSerializedCellVec::Serialize(key.GetCells().Slice(0, prefixSize + 1)));
                    }
                }
                if (pb->GetSplitByLoadSuggestedKey().size()) {
                    TSerializedCellVec key(pb->GetSplitByLoadSuggestedKey());
                    if (key.GetCells().size() > prefixSize + 1) {
                        pb->SetSplitByLoadSuggestedKey(TSerializedCellVec::Serialize(key.GetCells().Slice(0, prefixSize + 1)));
                    }
                }
            }
        }

        // Also return back the CPU usage data
        auto* resourceMetrics = Self->Executor()->GetResourceMetrics();

        if (resourceMetrics != nullptr) {
            const TInstant now = AppData(ctx)->TimeProvider->Now();
            resourceMetrics->CPU.Increment(0, now);
            resourceMetrics->Fill(*(Result->Record.MutableTabletMetrics()));
            // Report split CPU usage only together with the total one, so that
            // schemeshard can tell "not measured yet" from "no keyed load"
            if (resourceMetrics->CPU.IsValueReady()) {
                Result->Record.MutableTableStats()->SetCPUWithKeys(resourceMetrics->CPU.GetValueWithKeys());
                Result->Record.MutableTableStats()->SetCPUWithoutKeys(resourceMetrics->CPU.GetValueWithoutKeys());
            }
        }

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        ctx.Send(Ev->Sender, Result.Release(), 0, Ev->Get()->Record.HasCdcStreamPathId() ? Ev->Cookie : 0);
    }

private:
    static void FillHistogram(const THistogram& h, NKikimrTableStats::THistogram& pb) {
        for (auto& b : h) {
            auto bucket = pb.AddBuckets();
            bucket->SetKey(b.EndKey);
            bucket->SetValue(b.Value);
        }
    }

    static void FillSplitProtocolVersion(NKikimrTableStats::TTableStats* pb, bool sortHistogram, bool selectSplitKey, bool dropHistogram) {
        const ui32 protocolVersion = [&]() {
            if (dropHistogram) {
                return 3;
            } else if (selectSplitKey) {
                return 2;
            } else if (sortHistogram) {
                return 1;
            } else {
                return 0;
            }
        }();
        pb->SetSplitProtocolVersion(protocolVersion);
    }

    static void FillSplitBySize(NKikimrTableStats::TTableStats* pb, const TUserTable& tableInfo, ui64 totalDataSize, bool selectSplitKey, bool dropHistogram) {
        // Fill SplitBySizeSuggestedKey.
        if (selectSplitKey) {
            const auto& dataSizeHist = tableInfo.Stats.DataStats.DataSizeHistogram;
            const auto splitBoundary = NSplitMerge::SelectShortestMedianKeyPrefix(dataSizeHist, totalDataSize, tableInfo.KeyColumnTypes);
            pb->SetSplitBySizeSuggestedKey(TSerializedCellVec::Serialize(splitBoundary.GetCells()));
        }
        // Fill DataSizeHistogram.
        if (!dropHistogram) {
            const auto& dataSizeHist = tableInfo.Stats.DataStats.DataSizeHistogram;
            FillHistogram(dataSizeHist, *pb->MutableDataSizeHistogram());
        }
    }

    static void FillSplitByLoad(NKikimrTableStats::TTableStats* pb, const TUserTable& tableInfo, bool sortHistogram, bool selectSplitKey, bool dropHistogram) {
        const auto& sample = tableInfo.Stats.AccessStats.GetSample();

        // Fill nothing if there is no sample yet
        if (sample.empty()) {
            return;
        }

        NSplitMerge::TKeyAccessHistogram keysHist;
        keysHist.reserve(sample.size());
        for (const auto& [key, _] : sample) {
            keysHist.emplace_back(std::make_pair(TSerializedCellVec(key), 1));
        }

        // Convert sample to a histogram with sorted, deduplicated entries with accumulated weights.
        // Selection of split boundary also requires this, regardless of sortHistogram.
        if (sortHistogram || selectSplitKey) {
            NSplitMerge::MakeKeyAccessHistogram(keysHist, tableInfo.KeyColumnTypes);
        }

        // Fill KeyAccessSample
        // NOTE: fill it before keyHist is converted to cumulative histogram
        if (!dropHistogram) {
            auto* keyAccessSample = pb->MutableKeyAccessSample();
            for (const auto& [key, value] : keysHist) {
                auto bucket = keyAccessSample->AddBuckets();
                bucket->SetKey(TSerializedCellVec::Serialize(key.GetCells()));
                bucket->SetValue(value);
            }
        }

        // Select split boundary (key prefix) on top of that.
        // Fill SplitByLoadSuggestedKey.
        if (selectSplitKey) {
            NSplitMerge::ConvertToCumulativeHistogram(keysHist);
            const auto splitBoundary = NSplitMerge::SelectShortestMedianKeyPrefix(keysHist, tableInfo.KeyColumnTypes);
            // NOTE: Field will be set to empty cellvec if split boundary cannot be found
            pb->SetSplitByLoadSuggestedKey(TSerializedCellVec::Serialize(splitBoundary.GetCells()));
        }
    }
};

template <class TTables>
void ListTableNames(const TTables& tables, TStringBuilder& names) {
    for (auto& t : tables) {
        if (!names.empty()) {
            names << ", ";
        }
        names << "[" << t.second->Path << "]";
    }
}

void TDataShard::Handle(TEvPrivate::TEvBuildTableStatsResult::TPtr& ev, const TActorContext& ctx) {
    Actors.erase(ev->Sender);

    ui64 tableId = ev->Get()->TableId;

    if (!TableInfos.contains(tableId)) {
        YDB_LOG_INFO_CTX_COMP(ctx, NKikimrServices::TABLET_STATS_BUILDER, "Result dropped at datashard, but table is gone (moved or dropped)",
            {"tabletId", TabletID()},
            {"tableId", tableId});
        return;
    }

    YDB_LOG_INFO_CTX_COMP(ctx, NKikimrServices::TABLET_STATS_BUILDER, "Result received at datashard for tableId",
        {"tabletId", TabletID()},
        {"tableId", tableId},
        {"stats", ev->Get()->Stats});

    const TUserTable& tableInfo = *TableInfos[tableId];

    if (!tableInfo.StatsUpdateInProgress) { // how can this happen?
        YDB_LOG_ERROR_CTX_COMP(ctx, NKikimrServices::TABLET_STATS_BUILDER, "Unexpected async stats update at datashard for tableId",
            {"tabletId", TabletID()},
            {"tableId", tableId});
    }

    tableInfo.Stats.DataStats = std::move(ev->Get()->Stats);
    tableInfo.Stats.PartOwners = std::move(ev->Get()->PartOwners);
    tableInfo.Stats.PartCount = ev->Get()->PartCount;
    tableInfo.Stats.StatsUpdateTime = ev->Get()->StatsUpdateTime;
    tableInfo.Stats.MemRowCount = ev->Get()->MemRowCount;
    tableInfo.Stats.MemDataSize = ev->Get()->MemDataSize;
    tableInfo.Stats.SearchHeight = ev->Get()->SearchHeight;
    tableInfo.Stats.HasSchemaChanges = ev->Get()->HasSchemaChanges;

    tableInfo.StatsUpdateInProgress = false;

    SendPeriodicTableStats(ctx);

    if (static_cast<i64>(tableInfo.Stats.DataStats.DataSize.Size) > HighDataSizeReportThresholdBytes) {
        TInstant now = AppData(ctx)->TimeProvider->Now();

        if (LastDataSizeWarnTime + TDuration::Seconds(HighDataSizeReportIntervalSeconds) > now)
            return;

        LastDataSizeWarnTime = now;

        TStringBuilder names;
        ListTableNames(GetUserTables(), names);

        YDB_LOG_ERROR_CTX_COMP(ctx, NKikimrServices::TX_DATASHARD, "Data size is higher than threshold, consider reconfiguring table partitioning settings",
            {"dataSize", tableInfo.Stats.DataStats.DataSize.Size},
            {"highDataSizeReportThresholdBytes", (i64)HighDataSizeReportThresholdBytes},
            {"tabletId", TabletID()},
            {"names", names});
    }
}

void TDataShard::Handle(TEvPrivate::TEvBuildTableStatsError::TPtr& ev, const TActorContext& ctx) {
    Actors.erase(ev->Sender);

    auto msg = ev->Get();

    YDB_LOG_ERROR_CTX_COMP(ctx, NKikimrServices::TABLET_STATS_BUILDER, "Stats rebuilt error at datashard for tableId",
        {"error", msg->Message},
        {"code", ui32(msg->Code)},
        {"tabletId", TabletID()},
        {"tableId", msg->TableId});

    if (msg->Exception) {
        std::rethrow_exception(msg->Exception);
    }

    auto it = TableInfos.find(msg->TableId);
    if (it != TableInfos.end()) {
        it->second->StatsUpdateInProgress = false;
        it->second->StatsNeedUpdate = true;
    }
}

class TDataShard::TTxInitiateStatsUpdate : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
private:
    TEvDataShard::TEvGetTableStats::TPtr Ev;

public:
    TTxInitiateStatsUpdate(TDataShard* ds)
        : TBase(ds)
    {}

    TTxType GetTxType() const override { return TXTYPE_INITIATE_STATS_UPDATE; }

    void CheckIdleMemCompaction(const TUserTable& table, TTransactionContext& txc, const TActorContext& ctx) {
        // Note: we only care about changes in the main table
        auto lastTableChange = txc.DB.Head(table.LocalTid);
        if (table.LastTableChange != lastTableChange) {
            table.LastTableChange = lastTableChange;
            table.LastTableChangeTimestamp = ctx.Monotonic();
            return;
        }

        // We only want to start idle compaction when there are some operations in the mem table
        if (txc.DB.GetTableMemOpsCount(table.LocalTid) == 0) {
            return;
        }

        // Compact non-empty mem table when there have been no changes for a while
        TDuration elapsed = ctx.Monotonic() - table.LastTableChangeTimestamp;
        TDuration idleInterval = TDuration::Seconds(AppData(ctx)->DataShardConfig.GetIdleMemCompactionIntervalSeconds());
        if (elapsed >= idleInterval) {
            Self->Executor()->CompactMemTable(table.LocalTid);
            table.LastTableChangeTimestamp = ctx.Monotonic();
        }
    }

    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        if (Self->State != TShardState::Ready)
            return true;

        for (auto& ti : Self->TableInfos) {
            const ui32 localTableId = ti.second->LocalTid;
            const ui32 shadowTableId = ti.second->ShadowTid;
            const ui64 tableId = ti.first;

            CheckIdleMemCompaction(*ti.second, txc, ctx);

            if (ti.second->StatsUpdateInProgress) {
                // We don't want to update mem counters during updates, since
                // it would result in value inconsistencies
                continue;
            }

            ui64 memRowCount = txc.DB.GetTableMemRowCount(localTableId);
            ui64 memDataSize = txc.DB.GetTableMemSize(localTableId);
            ui64 searchHeight = txc.DB.GetTableSearchHeight(localTableId);
            if (shadowTableId) {
                memRowCount += txc.DB.GetTableMemRowCount(shadowTableId);
                memDataSize += txc.DB.GetTableMemSize(shadowTableId);
                searchHeight = 0;
            }

            // Note: ignore shadow table for simplicity
            bool hasSchemaChanges = Self->Executor()->HasSchemaChanges(localTableId);

            if (!ti.second->StatsNeedUpdate) {
                auto& stats = ti.second->Stats;
                stats.MemRowCount = memRowCount;
                stats.MemDataSize = memDataSize;
                stats.SearchHeight = searchHeight;
                stats.HasSchemaChanges = hasSchemaChanges;

                YDB_LOG_INFO_CTX_COMP(ctx, NKikimrServices::TABLET_STATS_BUILDER, "Skipped",
                    {"tabletId", Self->TabletID()},
                    {"tableId", tableId},
                    {"dataStats", stats.DataStats},
                    {"partCount", stats.PartCount},
                    {"hasSchemaChanges", (stats.HasSchemaChanges ? ", with schema changes" : "")});

                continue;
            }

            const ui32 MaxBuckets = 500;
            ui64 rowCountResolution = gDbStatsRowCountResolution;
            ui64 dataSizeResolution = gDbStatsDataSizeResolution;
            ui32 histogramBucketsCount = gDbStatsHistogramBucketsCount;

            if (ti.second->Stats.DataSizeResolution &&
                ti.second->Stats.DataStats.DataSize.Size / ti.second->Stats.DataSizeResolution <= MaxBuckets)
            {
                dataSizeResolution = ti.second->Stats.DataSizeResolution;
            }

            if (ti.second->Stats.RowCountResolution &&
                ti.second->Stats.DataStats.RowCount / ti.second->Stats.RowCountResolution <= MaxBuckets)
            {
                rowCountResolution = ti.second->Stats.RowCountResolution;
            }

            if (ti.second->Stats.HistogramBucketsCount) {
                histogramBucketsCount = Min(MaxBuckets, ti.second->Stats.HistogramBucketsCount);
            }

            ti.second->StatsUpdateInProgress = true;
            ti.second->StatsNeedUpdate = false;

            ui64 indexSize = txc.DB.GetTableIndexSize(localTableId);
            if (shadowTableId) {
                indexSize += txc.DB.GetTableIndexSize(shadowTableId);
            }

            TAutoPtr<TSubset> subsetForStats = txc.DB.Subset(localTableId, TEpoch::Max(), { }, { });
            // Remove memtables from the subset as we only want to look at indexes for parts
            subsetForStats->Frozen.clear();

            if (shadowTableId) {
                // HACK: we combine subsets of different tables
                // It's only safe to do as long as stats collector performs
                // index lookups only, and doesn't care about the actual lsm
                // part order.
                auto shadowSubset = txc.DB.Subset(shadowTableId, TEpoch::Max(), { }, { });
                subsetForStats->Flatten.insert(
                    subsetForStats->Flatten.end(),
                    shadowSubset->Flatten.begin(),
                    shadowSubset->Flatten.end());
                subsetForStats->ColdParts.insert(
                    subsetForStats->ColdParts.end(),
                    shadowSubset->ColdParts.begin(),
                    shadowSubset->ColdParts.end());
            }

            auto builder = new TActorCoro(MakeTableStatsBuilder(
                TTableStatsCoroBuilderArgs{
                    .ReplyTo = ctx.SelfID,
                    .TabletId = Self->TabletID(),
                    .TableId = tableId,
                    .ExecutorId = Self->ExecutorID(),
                    .IndexSize = indexSize,
                    .Subset = subsetForStats,
                    .MemRowCount = memRowCount,
                    .MemDataSize = memDataSize,
                    .RowCountResolution = rowCountResolution,
                    .DataSizeResolution = dataSizeResolution,
                    .HistogramBucketsCount = histogramBucketsCount,
                    .SearchHeight = searchHeight,
                    .HasSchemaChanges = hasSchemaChanges,
                    .StatsUpdateTime = AppData(ctx)->TimeProvider->Now()
                }), NKikimrServices::TActivity::DATASHARD_STATS_BUILDER);

            TActorId actorId = ctx.Register(builder, TMailboxType::HTSwap, AppData(ctx)->BatchPoolId);
            Self->Actors.insert(actorId);
        }

        Self->SysTablesPartOwners.clear();
        for (ui32 sysTableId : Self->SysTablesToTransferAtSplit) {
            THashSet<ui64> sysPartOwners;
            auto subset = txc.DB.Subset(sysTableId, TEpoch::Max(), { }, { });
            GetPartOwners(*subset, sysPartOwners);
            Self->SysTablesPartOwners.insert(sysPartOwners.begin(), sysPartOwners.end());
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Y_UNUSED(ctx);
    }
};

void TDataShard::Handle(TEvDataShard::TEvGetTableStats::TPtr& ev, const TActorContext& ctx) {
    if (ev->Get()->Record.HasHnswIndexBuildId() && !IsFollower() && !StatisticsDisabled) {
        // Readiness must not depend on the periodic reporting interval. This
        // transaction starts a builder only when the part statistics changed.
        Executor()->Execute(new TTxInitiateStatsUpdate(this), ctx);
    }
    Executor()->Execute(new TTxGetTableStats(this, ev), ctx);
}

TDuration TDataShard::GetStatsReportInterval(const TAppData& appData) const {
    const auto& userTables = GetUserTables();
    const bool isBackup = !userTables.empty() && std::all_of(userTables.begin(), userTables.end(),
        [](const auto& kv) { return kv.second->IsBackup; });

    if (isBackup) {
        // Clamp the interval for backup tables to the value for ordinary tables, as it
        // makes no sense for the latter to be longer than the former.
        auto interval = std::max(
            appData.DataShardConfig.GetBackupTableStatsReportIntervalSeconds(),
            appData.DataShardConfig.GetStatsReportIntervalSeconds());
        return TDuration::Seconds(interval);
    } else {
        return TDuration::Seconds(appData.DataShardConfig.GetStatsReportIntervalSeconds());
    }
}

void TDataShard::UpdateTableStats(const TActorContext &ctx) {
    if (StatisticsDisabled)
        return;

    auto* appData = AppData(ctx);
    TInstant now = appData->TimeProvider->Now();

    if (LastDbStatsUpdateTime + GetStatsReportInterval(*appData) > now)
        return;

    if (State != TShardState::Ready && State != TShardState::Readonly)
        return;

    LastDbStatsUpdateTime = now;

    YDB_LOG_INFO_CTX_COMP(ctx, NKikimrServices::TABLET_STATS_BUILDER, "UpdateTableStats at datashard",
        {"tabletId", TabletID()});

    Executor()->Execute(new TTxInitiateStatsUpdate(this), ctx);
}

void TDataShard::CollectCpuUsage(const TActorContext &ctx) {
    auto* metrics = Executor()->GetResourceMetrics();
    TInstant now = AppData(ctx)->TimeProvider->Now();

    // Advance CPU usage collectors to the current time and report very small
    // keyless usage from this bookkeeping operation.
    metrics->CPU.Increment(10, now);
    metrics->TryUpdate(ctx);

    if (!metrics->CPU.IsValueReady()) {
        return;
    }

    ui64 cpuUsec = metrics->CPU.GetValue();
    float cpuPercent = cpuUsec / 10000.0;

    if (cpuPercent > CpuUsageReportThresholdPercent) {
        if (LastCpuWarnTime + TDuration::Seconds(CpuUsageReportIntervalSeconds) > now)
            return;

        LastCpuWarnTime = now;

        TStringBuilder names;
        ListTableNames(GetUserTables(), names);

        YDB_LOG_ERROR_CTX_COMP(ctx, NKikimrServices::TX_DATASHARD, "CPU usage is higher than threshold",
            {"cpuPercent", cpuPercent},
            {"cpuUsageReportThresholdPercent", (i64)CpuUsageReportThresholdPercent},
            {"inFlightTx", TxInFly()},
            {"immediateTx", ImmediateInFly()},
            {"readIterators", ReadIteratorsInFly()},
            {"tabletId", TabletID()},
            {"table", names});
    }
}

}}
