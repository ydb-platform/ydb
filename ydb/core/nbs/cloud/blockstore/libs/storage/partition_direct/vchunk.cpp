#include "vchunk.h"

#include "flush_request.h"
#include "partition_direct_service.h"
#include "read_request_executor.h"
#include "write_request.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/diagnostics/trace_helpers.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/trace_service.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/disk_description.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/dirty_map/dirty_map.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/region_geometry.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/protos/dirty_map.pb.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/error.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/future_helper.h>
#include <ydb/core/nbs/cloud/storage/core/libs/coroutine/executor.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <utility>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

using namespace NKikimr;
using namespace NThreading;

////////////////////////////////////////////////////////////////////////////////

namespace {

ui32 CheckedVChunkBlockSize(ui32 blockSize)
{
    Y_ABORT_UNLESS(IsSupportedBlockSize(blockSize));
    return blockSize;
}

NProto::TError MakeVChunkDestroyedError()
{
    return MakeError(E_REJECTED, "VChunk destroyed");
}

NProto::TError MakeVChunkStoppedError()
{
    return MakeError(E_REJECTED, "VChunk stopped");
}

// Finds DDisks that have Behind in the proto.
THostMask GetFreshDDisks(const TDirtyMapStateProto& dirtyMapState)
{
    THostMask result;
    THostIndex host = 0;
    for (const auto& ddiskState: dirtyMapState.GetDDiskStates()) {
        const auto& behind = ddiskState.GetBehind();
        if (behind.GetEncodingCase() != TBlockFieldProto::ENCODING_NOT_SET) {
            result.Set(host);
        }
        ++host;
    }
    return result;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TVChunk::TVChunk(
    NActors::TActorSystem* actorSystem,
    ITraceService* traceService,
    IPartitionDirectService* partitionDirectService,
    const TDiskDescription& diskDescription,
    const TVChunkConfig& vChunkConfig,
    bool touched,
    const TDirtyMapStateProto& dirtyMapState,
    IDirectBlockGroupPtr directBlockGroup,
    ui32 syncRequestsBatchSize,
    ui32 blockSize,
    ui64 vChunkSize)
    : ActorSystem(actorSystem)
    , TraceService(traceService)
    , PartitionDirectService(partitionDirectService)
    , DiskDescription(diskDescription)
    , Executor(directBlockGroup->GetExecutor())
    , DirectBlockGroup(std::move(directBlockGroup))
    , BlockSize(CheckedVChunkBlockSize(blockSize))
    , BlocksCount(GetVChunkBlockCount(BlockSize, vChunkSize))
    , SyncRequestsBatchSize(syncRequestsBatchSize)
    , LogTitle{GetCycleCount(), TLogTitle::TVChunk{
        .DiskId = DiskDescription.DiskId,
        .TabletId = DiskDescription.TabletId,
        .Generation = DiskDescription.Generation,
        .DBGIndex = vChunkConfig.GetDBGIndex(),
        .VChunkIndex = vChunkConfig.GetVChunkIndex()
     }}
    , VChunkConfig(vChunkConfig)
    , TouchedState(
          touched ? ETouchedState::Persisted : ETouchedState::NotTouched)
    , BlocksDirtyMap(std::make_shared<TBlocksDirtyMap>(
          DirectBlockGroup->GetArenaAllocatorPool(),
          VChunkConfig,
          touched,
          dirtyMapState,
          BlockSize,
          BlocksCount))
    , PersistedFreshDDisks(BlocksDirtyMap->GetOutdatedDDisks())
{
    // ActorSystem thread

    LOG_INFO(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s Create",
        LogTitle.GetWithTime().c_str());
}

TVChunk::~TVChunk()
{
    LOG_INFO(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s Destroy",
        LogTitle.GetWithTime().c_str());
}

void TVChunk::Start()
{
    // ActorSystem thread
    Executor->ExecuteSimple(
        [weakSelf = weak_from_this()]() mutable
        {
            // Executor thread
            if (auto self = weakSelf.lock()) {
                self->DoStart();
            }
        });
}

NThreading::TFuture<void> TVChunk::Stop()
{
    Executor->ExecuteSimple(
        [self = shared_from_this()]() mutable
        {
            // Executor thread
            self->DoStop();
        });
    return StopPromise.GetFuture();
}

TFuture<TReadBlocksLocalResponse> TVChunk::ReadBlocksLocal(
    TCallContextPtr callContext,
    std::shared_ptr<TReadBlocksLocalRequest> request,
    const NWilson::TTraceId& traceId)
{
    // VHost thread

    auto span = std::make_shared<NWilson::TSpan>(NWilson::TSpan(
        NKikimr::TWilsonNbs::NbsBasic,
        traceId.Clone(),
        "TVChunk.Read",
        NWilson::EFlags::AUTO_END,
        ActorSystem));
    span->Attribute("VChunkIndex", VChunkConfig.GetVChunkIndex());

    const TBlockRange64 regionRange = TranslateToRegion(
        *request->Headers.VolumeConfig,
        request->Headers.Range);
    const TBlockRange16 vchunkRange =
        TranslateToVChunk(*request->Headers.VolumeConfig, regionRange);

    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s ReadBlocksLocal. Range %s, Region range %s, VChunk range %s",
        LogTitle.GetWithTime().c_str(),
        request->Headers.Range.Print().c_str(),
        regionRange.Print().c_str(),
        vchunkRange.Print().c_str());

    if (vchunkRange.Start >= BlocksCount) {
        return MakeFuture<TReadBlocksLocalResponse>(TReadBlocksLocalResponse{
            .Error = MakeError(E_ARGUMENT, "out of range")});
    }

    auto promise = TTracedPromise<TReadBlocksLocalResponse>(
        span,
        NKikimr::TWilsonNbs::NbsBasic);
    auto future = promise.GetFuture();

    Executor->ExecuteSimple(
        [weakSelf = weak_from_this(),
         promise = std::move(promise),
         vchunkRange,
         callContext = std::move(callContext),
         request = std::move(request),
         span = std::move(span)]() mutable
        {
            // Executor thread
            span->Event("ExecutorTread");

            if (auto self = weakSelf.lock()) {
                self->DoReadBlocksLocal(
                    std::move(promise),
                    vchunkRange,
                    std::move(callContext),
                    std::move(request),
                    std::move(span));
            } else {
                promise.SetValue(TReadBlocksLocalResponse{
                    .Error = MakeVChunkDestroyedError()});
            }
        });

    return future;
}

TFuture<TWriteBlocksLocalResponse> TVChunk::WriteBlocksLocal(
    TCallContextPtr callContext,
    std::shared_ptr<TWriteBlocksLocalRequest> request,
    const NWilson::TTraceId& traceId)
{
    // VHost thread

    const TBlockRange64 regionRange = TranslateToRegion(
        *request->Headers.VolumeConfig,
        request->Headers.Range);
    const TBlockRange16 vchunkRange =
        TranslateToVChunk(*request->Headers.VolumeConfig, regionRange);

    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s WriteBlocksLocal. Range %s, Region range %s, VChunk range %s",
        LogTitle.GetWithTime().c_str(),
        request->Headers.Range.Print().c_str(),
        regionRange.Print().c_str(),
        vchunkRange.Print().c_str());

    if (vchunkRange.Start >= BlocksCount) {
        return MakeFuture<TWriteBlocksLocalResponse>(TWriteBlocksLocalResponse{
            .Error = MakeError(E_ARGUMENT, "out of range")});
    }

    auto bundle = std::make_shared<TWriteRequestBundle>(
        ActorSystem,
        weak_from_this(),
        std::move(request),
        traceId,
        std::move(callContext),
        vchunkRange);

    bundle->GetSpan().Attribute("VChunkIndex", VChunkConfig.GetVChunkIndex());

    auto future = bundle->GetFuture();

    Executor->ExecuteSimple(
        [weakSelf = weak_from_this(), bundle = std::move(bundle)]   //
        () mutable
        {
            // Executor thread
            bundle->GetSpan().Event("ExecutorTread");

            if (auto self = weakSelf.lock()) {
                self->DoWriteBlocksLocal(std::move(bundle));
            } else {
                bundle->SendFinalReply(TWriteBlocksLocalResponse{
                    .Error = MakeVChunkDestroyedError()});
            }
        });

    return future;
}

void TVChunk::SetHostState(THostIndex hostIndex, EHostState state)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    auto prepare = [weakSelf = weak_from_this(), hostIndex, state]()
    {
        if (auto self = weakSelf.lock()) {
            return self->PrepareNewConfig(hostIndex, state);
        }
        return TVChunkConfig{};
    };
    UpdateConfig(
        std::move(prepare),
        TStringBuilder() << "state of " << PrintHostAndNode(hostIndex)
                         << " updated to " << ToString(state));
}

void TVChunk::BalanceDDisks(THostIndex sourceHost, THostIndex targetHost)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    auto message = TStringBuilder()
                   << "Balance from " << PrintHostAndNode(sourceHost) << " -> "
                   << PrintHostAndNode(targetHost);

    LOG_INFO(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s DDisk balancing requested: %s",
        LogTitle.GetWithTime().c_str(),
        message.c_str());

    auto prepare =
        [weakSelf = weak_from_this(), sourceHost, targetHost]() -> TVChunkConfig
    {
        if (auto self = weakSelf.lock()) {
            TVChunkConfig newConfig = self->VChunkConfig;
            if (!newConfig.GetDisabledHosts().Get(targetHost) &&
                !newConfig.GetDDisks().Get(targetHost))
            {
                newConfig.PromoteHost(targetHost);
                self->BalanceSourceHost = sourceHost;
                self->DirectBlockGroup->AllocateDDiskPromotion(
                    newConfig.GetVChunkIndex(),
                    targetHost);
            }
            return newConfig;
        }
        return TVChunkConfig{};
    };

    UpdateConfig(std::move(prepare), message);
}

bool TVChunk::IsTouched() const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    return TouchedState != ETouchedState::NotTouched;
}

void TVChunk::UpdateHostCount(size_t newHostCount)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (VChunkConfig.GetHostCount() >= newHostCount) {
        return;
    }

    auto prepare = [weakSelf = weak_from_this(),
                    newHostCount]() -> TVChunkConfig
    {
        if (auto self = weakSelf.lock()) {
            TVChunkConfig cfg = self->VChunkConfig;
            while (cfg.GetHostCount() < newHostCount) {
                cfg.AppendHost();
            }
            return cfg;
        }
        return TVChunkConfig{};
    };
    UpdateConfig(std::move(prepare), "Host count increased");
}

const TVChunkConfig& TVChunk::GetConfig() const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    return VChunkConfig;
}

THostMask TVChunk::GetHealthyDDisks() const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    return VChunkConfig.GetEnabledDDisks()
        .Exclude(PersistedFreshDDisks)
        .Exclude(BlocksDirtyMap->GetOutdatedDDisks());
}

TExecutorPtr TVChunk::GetExecutor() const
{
    return Executor;
}

TCountAndSize TVChunk::GetPBuffersUsage(THostIndex hostIndex) const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    return BlocksDirtyMap->GetPBuffersUsage(hostIndex);
}

std::optional<TPBufferKey> TVChunk::GetSafeBarrierForErase() const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (!DirtyMapReady.HasValue()) {
        // Not restored yet: this vchunk's records may still exist only in the
        // PBuffers and are not inflight, so an empty dirty map does not mean
        // "no constraint". Block cleanup in this DBG until all of its
        // vchunks finish restoring.
        return TPBufferKey{};
    }

    return BlocksDirtyMap->GetSafeBarrierForErase();
}

TString TVChunk::DebugPrintDirtyMap()
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    TStringBuilder sb;
    sb << "\nVChunk" << VChunkConfig.DebugPrint() << "\n";
    sb << "DDiskStates: " << BlocksDirtyMap->DebugPrintDDiskState() << "\n";
    sb << "PBuffers:\n" << BlocksDirtyMap->DebugPrintPBuffers();
    sb << "Inflight(" << Inflight.size() + InflightFlushes.size() << "):\n"
       << PrintInflight();
    sb << "PBuffersUsage:\n" << BlocksDirtyMap->DebugPrintPBuffersUsage();
    sb << "DDiskLocks: " << BlocksDirtyMap->DebugPrintLockedDDiskRanges()
       << "\n";
    sb << "CloneQueue: " << BlocksDirtyMap->DebugPrintReadyToClone() << "\n";
    sb << "FlushQueue: " << BlocksDirtyMap->DebugPrintReadyToFlush() << "\n";
    sb << "EraseQueue: " << BlocksDirtyMap->DebugPrintReadyToErase() << "\n";
    sb << "BehindBrief: " << BlocksDirtyMap->DebugPrintBehindBrief() << "\n";
    sb << "Behind:\n" << BlocksDirtyMap->DebugPrintBehind();
    sb << "DDiskSyncs: " << BlocksDirtyMap->DebugPrintInflightSync() << "\n";
    return sb;
}

TDirtyMapStats TVChunk::GetDirtyMapStats() const
{
    return BlocksDirtyMap->GetStats();
}

TDirtyMapHostStats TVChunk::GetDirtyMapHostStats(THostIndex hostIndex) const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    return BlocksDirtyMap->GetHostStats(hostIndex);
}

TVChunkSnapshot TVChunk::BuildMonSnapshot()
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    return {
        .VChunkConfig = VChunkConfig,
        .SafeBarrier = GetSafeBarrierForErase(),
        .DirtyMapDump = DebugPrintDirtyMap(),
    };
}

const TVChunkStats& TVChunk::GetStats() const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());
    return Stats;
}

void TVChunk::OnWriteBlocksResponse(
    std::shared_ptr<TWriteRequestBundle> bundle,
    const TWriteRequestResponse& response)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s OnWriteBlocksResponse: %s %s",
        LogTitle.GetWithTime().c_str(),
        bundle->GetVChunkRange().Print().c_str(),
        FormatError(response.Error).Quote().c_str());

    if (!Stopped) {
        --InflightWritesCount;
        PartitionDirectService->OnWritesFinished(1);
    }

    {
        auto dirtyMapSpan = bundle->GetSpan().CreateChild(
            NKikimr::TWilsonNbs::NbsBasic,
            "TVChunk.UpdateDirtyMap",
            NWilson::EFlags::AUTO_END);

        BlocksDirtyMap->WriteFinished(
            response.PBufferKey,
            bundle->GetVChunkRange(),
            response.Hosts);
    }

    bool ok = !HasError(response.Error);
    Stats.RequestFinished(EVChunkOperation::Write, ok);

    bundle->SendFinalReply(TWriteBlocksLocalResponse{.Error = response.Error});

    if (Stopped) {
        return;
    }
    UpdatePendingCounters();
    DoFlush(false);
    ScheduleCleaningUp();
}

void TVChunk::OnBelatedWriteBlocksResponse(
    std::shared_ptr<TWriteRequestBundle> bundle,
    TWriteHostsState hosts)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s OnWriteBlocksNotify. Range %s",
        LogTitle.GetWithTime().c_str(),
        bundle->GetVChunkRange().Print().c_str());

    if (Stopped) {
        return;
    }

    BlocksDirtyMap->OnBelatedWrite(bundle->GetPBufferKey(), hosts);

    DoErase(false, TBlocksDirtyMap::EEraseType::Standard);
    DoErase(false, TBlocksDirtyMap::EEraseType::Belated);
    MaybeStartPersist();
    ScheduleCleaningUp();
}

////////////////////////////////////////////////////////////////////////////////

std::optional<TBlockRange16> TVChunk::GetFreshRange(THostIndex host) const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    return BlocksDirtyMap->GetFreshRange(host);
}

TReadHint TVChunk::MakeReadHint(TBlockRange16 range)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    return BlocksDirtyMap->MakeReadHint(range);
}

TRangeLock TVChunk::MakeDDiskRangeLock(TBlockRange16 range, THostMask mask)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    return TRangeLock(BlocksDirtyMap, range, mask);
}

TSyncHint TVChunk::BeginRangeSync(THostIndex host, TBlockRange16 range)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    return BlocksDirtyMap->BeginRangeSync(host, range);
}

void TVChunk::EndRangeSync(ui64 syncId, bool success)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    BlocksDirtyMap->EndRangeSync(syncId, success);
    // A cleanup tick may have skipped writes overlapping this range while
    // the copier was waiting for I/O, even if the copy was later cancelled.
    if (BlocksDirtyMap->NeedFlush()) {
        ScheduleCleaningUp();
    }
}

void TVChunk::OnCopyProgress(ui64 totalBytes)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    LOG_INFO(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s Copy progress %lu bytes",
        LogTitle.GetWithTime().c_str(),
        totalBytes);

    MaybeStartPersist();
}

////////////////////////////////////////////////////////////////////////////////

void TVChunk::UpdateDirtyMap(const TDBGRestoreResponse& response)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());
    if (Stopped) {
        return;
    }
    if (HasError(response.Error)) {
        LOG_ERROR(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s PBuffer restore failed: %s",
            LogTitle.GetWithTime().c_str(),
            FormatError(response.Error).Quote().c_str());
        // Wake pending I/O without publishing an incomplete dirty map.
        DoStop();
        return;
    }

    for (const auto& meta: response.Meta) {
        BlocksDirtyMap->RestorePBuffer(
            meta.PBufferKey,
            meta.Range,
            meta.HostIndex);
    }
    if (!DirtyMapReady.HasValue()) {
        DirtyMapReady.SetValue();
    }

    DoFlush(false);
    DoErase(false, TBlocksDirtyMap::EEraseType::Standard);
    MaybeStartPersist();
}

void TVChunk::DoStart()
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    DirectBlockGroup->Register(weak_from_this());

    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s DoStart",
        LogTitle.GetWithTime().c_str());

    auto future =
        DirectBlockGroup->RestoreDBGPBuffers(VChunkConfig.GetVChunkIndex());
    future.Subscribe(
        [weakSelf = weak_from_this()]   //
        (const TFuture<TDBGRestoreResponse>& f) mutable
        {
            if (auto self = weakSelf.lock()) {
                self->UpdateDirtyMap(f.GetValue());
            }
        });
}

void TVChunk::DoStop()
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (Stopped) {
        return;
    }

    Stopped = true;
    // A transport reply can outlive the service that owns the write counter.
    if (InflightWritesCount) {
        PartitionDirectService->OnWritesFinished(
            std::exchange(InflightWritesCount, 0));
    }
    StopRequested.SetValue();

    auto stoppingCopiers = std::exchange(Copiers, {});
    TVector<TFuture<TDDiskDataCopier::EResult>> copierStops;
    copierStops.reserve(stoppingCopiers.size());
    for (const auto& [_, copier]: stoppingCopiers) {
        copierStops.push_back(
            copier->Stop(TDDiskDataCopier::EStopMode::FinishRange));
    }

    // Release range waiters without waiting for cooldown timers. Flushes
    // already sent to the transport still report their actual result.
    CancelFlushCooldowns();

    if (copierStops.empty()) {
        OnStopped();
        return;
    }

    LOG_INFO(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s DoStop copiers: %zu",
        LogTitle.GetWithTime().c_str(),
        stoppingCopiers.size());

    // In-flight copy callbacks hold weak references to their copiers.
    WaitAll(copierStops)
        .Subscribe(
            [self = shared_from_this(),
             copiers = std::move(stoppingCopiers)](const auto&)
            {
                Y_UNUSED(copiers);
                self->OnStopped();
            });
}

void TVChunk::OnStopped()
{
    StopPromise.SetValue();
}

void TVChunk::DoReadBlocksLocal(
    TTracedPromise<TReadBlocksLocalResponse> promise,
    TBlockRange16 vchunkRange,
    TCallContextPtr callContext,
    std::shared_ptr<TReadBlocksLocalRequest> request,
    std::shared_ptr<NWilson::TSpan> span)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (Stopped) {
        promise.SetValue(
            TReadBlocksLocalResponse{.Error = MakeVChunkStoppedError()});
        return;
    }

    WaitForDirtyMapReady();
    if (Stopped) {
        promise.SetValue(
            TReadBlocksLocalResponse{.Error = MakeVChunkStoppedError()});
        return;
    }

    TReadHint readHint;
    {
        auto dirtyMapSpan = span->CreateChild(
            NKikimr::TWilsonNbs::NbsBasic,
            "TVChunk.DirtyMap.ReadHint",
            NWilson::EFlags::AUTO_END);

        readHint = BlocksDirtyMap->MakeReadHint(vchunkRange);
        LOG_DEBUG(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s Read hint: %s",
            LogTitle.GetWithTime().c_str(),
            readHint.DebugPrint().c_str());
    }

    if (readHint.RangeHints.empty()) {
        // Will try to repeat the request when the data is ready.
        span->Event("WaitDataReady");

        Executor->ExecuteSimple(
            [weakSelf = weak_from_this(),
             executor = Executor,
             readyOrStopped =
                 WaitAny(readHint.WaitReady, StopRequested.GetFuture()),
             promise = std::move(promise),
             vchunkRange,
             callContext = std::move(callContext),
             request = std::move(request),
             span = std::move(span)]() mutable
            {
                executor->WaitFor(readyOrStopped);
                if (auto self = weakSelf.lock()) {
                    span->Event("DataReady");

                    self->DoReadBlocksLocal(
                        std::move(promise),
                        vchunkRange,
                        std::move(callContext),
                        std::move(request),
                        std::move(span));
                } else {
                    promise.SetValue(TReadBlocksLocalResponse{
                        .Error = MakeVChunkDestroyedError()});
                }
            });
        return;
    }

    span->Event("ReadRequestExecutor");
    span->Attribute(
        "SourceCount",
        static_cast<i64>(readHint.RangeHints.size()));

    auto requestExecutor = CreateReadRequestExecutor(
        ActorSystem,
        LogTitle,
        VChunkConfig,
        DirectBlockGroup,
        std::move(readHint),
        std::move(callContext),
        std::move(request),
        span->GetTraceId(),
        EReadCompletion::FailFast);
    Inflight.push_back(requestExecutor);

    auto future = requestExecutor->GetFuture();
    future.Subscribe(
        [weakSelf = weak_from_this(),
         promise = std::move(promise),
         span]   //
        (const TFuture<IReadRequestExecutor::TResponse>& f) mutable
        {
            auto value = UnsafeExtractValue(f);

            if (auto self = weakSelf.lock()) {
                self->OnReadBlocksResponse(value);
            }

            promise.SetValue(
                TReadBlocksLocalResponse{.Error = std::move(value.Error)});
        });

    span->Event("Run ReadRequestExecutor");
    requestExecutor->Run();
}

void TVChunk::OnReadBlocksResponse(
    const IReadRequestExecutor::TResponse& response)
{
    bool ok = !HasError(response.Error);
    Stats.RequestFinished(EVChunkOperation::Read, ok);
    ScheduleCleaningUp();

    // A fail-fast reply can precede the last unlock by several cleanup ticks.
    if (response.RangeLocksReleased.Initialized()) {
        response.RangeLocksReleased.Subscribe(
            [weakSelf = weak_from_this()](const TFuture<void>& released)
            {
                Y_UNUSED(released);
                if (auto self = weakSelf.lock()) {
                    self->ScheduleCleaningUp();
                }
            });
    }
}

void TVChunk::DoWriteBlocksLocal(std::shared_ptr<TWriteRequestBundle> bundle)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (Stopped) {
        bundle->SendFinalReply(
            TWriteBlocksLocalResponse{.Error = MakeVChunkStoppedError()});
        return;
    }

    WaitForDirtyMapReady();
    if (Stopped) {
        bundle->SendFinalReply(
            TWriteBlocksLocalResponse{.Error = MakeVChunkStoppedError()});
        return;
    }

    // Mint the record id and register the write as inflight on the same
    // executor thread, so the cleanup watermark covers it from the moment of
    // minting.
    const auto lsn = PartitionDirectService->OnWriteStarted();
    const TPBufferKey pBufferKey{
        .Generation = DirectBlockGroup->GetTabletGeneration(),
        .Lsn = lsn};
    bundle->SetPBufferKey(pBufferKey);
    BlocksDirtyMap->RegisterInflightWrite(pBufferKey, bundle->GetVChunkRange());

    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s DoWriteBlocksLocal: pBufferKey %s %s",
        LogTitle.GetWithTime().c_str(),
        pBufferKey.Print().c_str(),
        bundle->GetVChunkRange().Print().c_str());

    auto writeExecutor = CreateWriteRequestExecutor(
        ActorSystem,
        LogTitle,
        VChunkConfig,
        DirectBlockGroup,
        std::move(bundle));
    Inflight.push_back(writeExecutor);

    ++InflightWritesCount;
    writeExecutor->Run();
}

void TVChunk::DoFlush(bool force)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());
    if (!BlocksDirtyMap->NeedFlush()) {
        return;
    }

    Touch();
    if (TouchedState != ETouchedState::Persisted) {
        return;
    }

    auto flushBatch =
        BlocksDirtyMap->MakeFlushHint(force ? 1 : SyncRequestsBatchSize);

    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s DoFlush: %lu %s",
        LogTitle.GetWithTime().c_str(),
        flushBatch.GetAllHints().size(),
        force ? "force" : "normal");

    for (auto& [route, hint]: flushBatch.TakeAllHints()) {
        auto flushExecutor = std::make_shared<TFlushRequestExecutor>(
            ActorSystem,
            LogTitle,
            VChunkConfig,
            DirectBlockGroup,
            route,
            std::move(hint),
            TraceService->CreateRootSpan("Flush"));
        const auto it = InflightFlushes.insert(
            InflightFlushes.end(),
            TInflightFlush{.Request = flushExecutor});

        auto future = flushExecutor->GetFuture();
        future.Subscribe(
            [weakSelf = weak_from_this(), it]   //
            (const TFuture<TFlushRequestExecutor::TResponse>& f) mutable
            {
                // Executor thread
                if (auto self = weakSelf.lock()) {
                    const bool obsolete = it->Obsolete;
                    self->InflightFlushes.erase(it);
                    if (obsolete) {
                        self->ScheduleCleaningUp();
                        return;
                    }
                    self->OnFlushResponse(f.GetValue());
                }
            });

        flushExecutor->Run();
    }
}

void TVChunk::CancelFlushCooldowns()
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    const auto enabled = VChunkConfig.GetEnabledDDisks();
    for (auto it = InflightFlushes.begin(); it != InflightFlushes.end();) {
        auto& flush = *it++;
        if (!enabled.Get(flush.Request->GetDestination())) {
            // UpdateHosts dropped this attempt. Its reply must stay obsolete
            // even if the destination returns before the transport replies.
            flush.Obsolete = true;
        }
        if (Stopped || flush.Obsolete) {
            // CancelCooldown may complete inline and erase this entry.
            auto request = flush.Request;
            request->CancelCooldown();
        }
    }
}

void TVChunk::OnFlushResponse(const TFlushRequestExecutor::TResponse& response)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s OnFlushResponse",
        LogTitle.GetWithTime().c_str());

    BlocksDirtyMap->FlushFinished(
        response.Route,
        response.FlushOk,
        response.FlushFailed);
    if (Stopped) {
        return;
    }

    for (size_t i = 0; i < response.FlushOk.size(); ++i) {
        Stats.RequestFinished(EVChunkOperation::Flush, true);
    }
    for (size_t i = 0; i < response.FlushFailed.size(); ++i) {
        Stats.RequestFinished(EVChunkOperation::Flush, false);
    }

    UpdatePendingCounters();

    DoErase(false, TBlocksDirtyMap::EEraseType::Standard);
    MaybeStartPersist();
    ScheduleCleaningUp();
}

void TVChunk::DoErase(bool force, TBlocksDirtyMap::EEraseType eraseType)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (!BlocksDirtyMap->NeedErase()) {
        return;
    }

    TEraseHints hints;
    switch (eraseType) {
        case TBlocksDirtyMap::EEraseType::Standard:
            hints = BlocksDirtyMap->MakeEraseHint(
                force ? 1 : SyncRequestsBatchSize);
            break;
        case TBlocksDirtyMap::EEraseType::Belated:
            hints = BlocksDirtyMap->MakeEraseBelatedHint();
            break;
    };

    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s DoErase: %lu %s",
        LogTitle.GetWithTime().c_str(),
        hints.GetAllHints().size(),
        force ? "force" : "normal");

    for (auto& [host, hint]: hints.TakeAllHints()) {
        auto eraseExecutor = std::make_shared<TEraseRequestExecutor>(
            ActorSystem,
            LogTitle,
            VChunkConfig,
            DirectBlockGroup,
            host,
            std::move(hint),
            TraceService->CreateRootSpan("Erase"));
        Inflight.push_back(eraseExecutor);

        auto future = eraseExecutor->GetFuture();
        future.Subscribe(
            [weakSelf = weak_from_this(), eraseType]   //
            (const TFuture<TEraseRequestExecutor::TResponse>& f) mutable
            {
                // Executor thread
                if (auto self = weakSelf.lock()) {
                    switch (eraseType) {
                        case TBlocksDirtyMap::EEraseType::Standard:
                            self->OnEraseResponse(f.GetValue());
                            break;
                        case TBlocksDirtyMap::EEraseType::Belated:
                            self->OnEraseBelatedResponse(f.GetValue());
                            break;
                    };
                }
            });

        eraseExecutor->Run();
    }
}

void TVChunk::OnEraseResponse(const TEraseRequestExecutor::TResponse& response)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s OnEraseResponse",
        LogTitle.GetWithTime().c_str());

    if (Stopped) {
        return;
    }

    BlocksDirtyMap->EraseFinished(
        response.Host,
        response.EraseOk,
        response.EraseFailed);

    for (size_t i = 0; i < response.EraseOk.size(); ++i) {
        Stats.RequestFinished(EVChunkOperation::Erase, true);
    }
    for (size_t i = 0; i < response.EraseFailed.size(); ++i) {
        Stats.RequestFinished(EVChunkOperation::Erase, false);
    }

    UpdatePendingCounters();
    DoErase(
        false,   // force
        TBlocksDirtyMap::EEraseType::Standard);
    // EraseFinished may have raised the restore barrier target.
    MaybeStartPersist();
    ScheduleCleaningUp();
}

void TVChunk::OnEraseBelatedResponse(
    const TEraseRequestExecutor::TResponse& response)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    for (size_t i = 0; i < response.EraseOk.size(); ++i) {
        Stats.RequestFinished(EVChunkOperation::EraseBelated, true);
    }
    for (size_t i = 0; i < response.EraseFailed.size(); ++i) {
        Stats.RequestFinished(EVChunkOperation::EraseBelated, false);
    }

    UpdatePendingCounters();
    ScheduleCleaningUp();
}

void TVChunk::MaybeStartPersist()
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (Stopped || Persisting) {
        return;
    }

    if (!PendingVChunkConfigs.empty()) {
        PersistNextPendingConfig();
        return;
    }

    DoPersistDirtyMap();
}

void TVChunk::DoPersistDirtyMap()
{
    Y_ABORT_UNLESS(!Persisting);

    if (!BlocksDirtyMap->NeedPersist()) {
        return;
    }
    Persisting = true;

    auto state = BlocksDirtyMap->GetStateForPersist();
    const ui32 stateGeneration = BlocksDirtyMap->GetCurrentGeneration();
    const THostMask freshDDisks = BlocksDirtyMap->GetOutdatedDDisks();
    const TPBufferKey restoreBarrier =
        BlocksDirtyMap->GetTargetRestoreBarrier();
    LOG_INFO(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s Will persist dirty map. State generation %u",
        LogTitle.GetWithTime().c_str(),
        stateGeneration);

    auto future = PartitionDirectService->UpdateDirtyMapState(
        VChunkConfig.GetVChunkIndex(),
        std::move(state));
    future.Subscribe(
        [weakSelf = weak_from_this(),
         executor = Executor,
         stateGeneration,
         freshDDisks,
         restoreBarrier]   //
        (const TPersistResultFuture& f) mutable
        {
            if (f.GetValue() != EPersistResult::Success) {
                return;
            }
            executor->ExecuteSimple(
                [weakSelf = std::move(weakSelf),
                 stateGeneration,
                 freshDDisks,
                 restoreBarrier]()
                {
                    if (auto self = weakSelf.lock()) {
                        self->OnDirtyMapPersisted(
                            stateGeneration,
                            freshDDisks,
                            restoreBarrier);
                    }
                });
        });
}

bool TVChunk::TryFinishPersist(
    ui32 stateGeneration,
    THostMask freshDDisks,
    TPBufferKey restoreBarrier)
{
    Y_ABORT_UNLESS(Persisting);
    Persisting = false;
    if (Stopped) {
        return false;
    }

    BlocksDirtyMap->StatePersisted(stateGeneration, restoreBarrier);
    PersistedFreshDDisks = freshDDisks;
    return true;
}

void TVChunk::OnDirtyMapPersisted(
    ui32 stateGeneration,
    THostMask freshDDisks,
    TPBufferKey restoreBarrier)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    LOG_INFO(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s Dirty map persisted. State generation: %u",
        LogTitle.GetWithTime().c_str(),
        stateGeneration);

    if (!TryFinishPersist(stateGeneration, freshDDisks, restoreBarrier)) {
        return;
    }

    // Covered records left the map and no longer block newer overlapping ones.
    DoErase(
        false,   // force
        TBlocksDirtyMap::EEraseType::Standard);
    MaybeStartPersist();
    DemoteIfNeeded();
    ScheduleCleaningUp();
}

void TVChunk::Touch()
{
    if (TouchedState == ETouchedState::NotTouched) {
        TouchedState = ETouchedState::Persisting;
        DoPersistTouched();
    }
}

void TVChunk::DoPersistTouched()
{
    Y_ABORT_UNLESS(TouchedState == ETouchedState::Persisting);

    LOG_INFO(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s Will persist touched",
        LogTitle.GetWithTime().c_str());

    auto future =
        PartitionDirectService->SetVChunkTouched(VChunkConfig.GetVChunkIndex());
    future.Subscribe(
        [weakSelf = weak_from_this(),
         executor = Executor]   //
        (const TPersistResultFuture& f) mutable
        {
            if (f.GetValue() != EPersistResult::Success) {
                return;
            }
            executor->ExecuteSimple(
                [weakSelf = std::move(weakSelf)]()
                {
                    if (auto self = weakSelf.lock()) {
                        self->OnTouchedPersisted();
                    }
                });
        });
}

void TVChunk::OnTouchedPersisted()
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    LOG_INFO(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s Touched persisted.",
        LogTitle.GetWithTime().c_str());

    TouchedState = ETouchedState::Persisted;
    ScheduleCleaningUp();
}

void TVChunk::ScheduleCleaningUp()
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (Stopped || CleaningUpScheduled) {
        return;
    }

    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s ScheduleCleaningUp: %s %s",
        LogTitle.GetWithTime().c_str(),
        BlocksDirtyMap->NeedFlush() ? "NeedFlush" : "",
        BlocksDirtyMap->NeedErase() ? "NeedErase" : "");

    CleaningUpScheduled = true;

    DirectBlockGroup->Schedule(
        TDuration::Seconds(1),
        [weakSelf = weak_from_this()]()
        {
            if (auto self = weakSelf.lock()) {
                self->CleaningUpScheduled = false;
                self->CleaningUp();
            }
        });
}

void TVChunk::CleaningUp()
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    Inflight.erase(
        std::remove_if(
            Inflight.begin(),
            Inflight.end(),
            [](const IRequestExecutorWeakPtr& p) { return p.expired(); }),
        Inflight.end());

    if (Stopped || !InflightFlushes.empty() || InflightWritesCount) {
        return;
    }

    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s CleaningUp: %s %s",
        LogTitle.GetWithTime().c_str(),
        BlocksDirtyMap->NeedFlush() ? "NeedFlush" : "",
        BlocksDirtyMap->NeedErase() ? "NeedErase" : "");

    DoFlush(true);
    DoErase(true, TBlocksDirtyMap::EEraseType::Standard);
    MaybeStartPersist();
}

void TVChunk::UpdatePendingCounters()
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    Stats.UpdatePending(
        EVChunkOperation::Flush,
        BlocksDirtyMap->GetFlushPendingCount());
    Stats.UpdatePending(
        EVChunkOperation::Erase,
        BlocksDirtyMap->GetErasePendingCount());
    Stats.UpdatePending(
        EVChunkOperation::EraseBelated,
        BlocksDirtyMap->GetEraseBelatedCount());
    Stats.UpdateMinLsn(
        EVChunkOperation::Flush,
        BlocksDirtyMap->GetMinFlushPendingLsn());
    Stats.UpdateMinLsn(
        EVChunkOperation::Erase,
        BlocksDirtyMap->GetMinErasePendingLsn());
}

void TVChunk::UpdateConfig(TPrepareConfigFunc prepareConfig, TString message)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (Stopped) {
        return;
    }

    PendingVChunkConfigs.push_back(TPendingVChunkConfig{
        .PrepareConfig = std::move(prepareConfig),
        .Message = std::move(message)});

    MaybeStartPersist();
}

void TVChunk::PersistNextPendingConfig()
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    Y_ABORT_UNLESS(!Persisting);
    Y_ABORT_UNLESS(!PendingVChunkConfigs.empty());

    TPendingVChunkConfig& pending = PendingVChunkConfigs.front();
    auto config = std::move(pending.PrepareConfig)();
    auto message = std::move(pending.Message);
    PendingVChunkConfigs.pop_front();

    if (config.Empty() || config == VChunkConfig) {
        LOG_INFO(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s Skip update config: %s %s",
            LogTitle.GetWithTime().c_str(),
            message.Quote().c_str(),
            config.DebugPrint().c_str());

        MaybeStartPersist();
        return;
    }

    Persisting = true;

    Y_ABORT_UNLESS(config.GetVChunkIndex() == VChunkConfig.GetVChunkIndex());
    Y_ABORT_UNLESS(config.IsValid());

    const ui32 stateGeneration = BlocksDirtyMap->GetCurrentGeneration();
    auto dirtyMapState = BlocksDirtyMap->MakeFutureState(config, IsTouched());
    // GetOutdatedDDisks() only sees current DDisks and would miss a newly
    // promoted DDisk. Use the state that will be persisted with the config.
    const THostMask freshDDisks = GetFreshDDisks(dirtyMapState);
    const TPBufferKey restoreBarrier =
        BlocksDirtyMap->GetTargetRestoreBarrier();
    auto onPersisted = PartitionDirectService->UpdateVChunkState(
        config,
        std::move(dirtyMapState));
    onPersisted.Subscribe(
        [weakSelf = weak_from_this(),
         executor = Executor,
         config,
         message = std::move(message),
         stateGeneration,
         freshDDisks,
         restoreBarrier]   //
        (const TPersistResultFuture& f) mutable
        {
            if (f.GetValue() != EPersistResult::Success) {
                // Config persistence must never fail.
                return;
            }
            executor->ExecuteSimple(
                [weakSelf = std::move(weakSelf),
                 config,
                 message = std::move(message),
                 stateGeneration,
                 freshDDisks,
                 restoreBarrier]() mutable
                {
                    if (auto self = weakSelf.lock()) {
                        self->OnConfigPersisted(
                            config,
                            message,
                            stateGeneration,
                            freshDDisks,
                            restoreBarrier);
                    }
                });
        });
}

void TVChunk::OnConfigPersisted(
    const TVChunkConfig& config,
    const TString& message,
    ui32 stateGeneration,
    THostMask freshDDisks,
    TPBufferKey restoreBarrier)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());
    if (!TryFinishPersist(stateGeneration, freshDDisks, restoreBarrier)) {
        return;
    }

    ApplyConfig(config, message);
    DirectBlockGroup->CommitDDiskPromotion(config);
    DoErase(
        false,   // force
        TBlocksDirtyMap::EEraseType::Standard);
    MaybeStartPersist();
    DemoteIfNeeded();
}

void TVChunk::ApplyConfig(
    const TVChunkConfig& newConfig,
    const TString& message)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    LOG_INFO(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s Applying new config %s %s -> %s",
        LogTitle.GetWithTime().c_str(),
        message.Quote().c_str(),
        VChunkConfig.DebugPrint().c_str(),
        newConfig.DebugPrint().c_str());

    const auto previouslyEnabled = VChunkConfig.GetEnabledDDisks();
    VChunkConfig = newConfig;
    if (BalanceSourceHost != InvalidHostIndex &&
        !VChunkConfig.GetDDisks().Get(BalanceSourceHost))
    {
        BalanceSourceHost = InvalidHostIndex;
    }
    BlocksDirtyMap->UpdateConfig(VChunkConfig, IsTouched());
    if (previouslyEnabled != VChunkConfig.GetEnabledDDisks()) {
        CancelFlushCooldowns();
        if (BlocksDirtyMap->NeedFlush()) {
            ScheduleCleaningUp();
        }
    }

    for (THostIndex hostIndex = 0; hostIndex < VChunkConfig.GetHostCount();
         ++hostIndex)
    {
        UpdateCopier(hostIndex);
    }
}

void TVChunk::UpdateCopier(THostIndex hostIndex)
{
    const bool needCopier =
        !VChunkConfig.GetDisabledHosts().Get(hostIndex) &&
        BlocksDirtyMap->GetFreshRange(hostIndex).has_value();
    if (const auto* existing = Copiers.FindPtr(hostIndex)) {
        if (!needCopier) {
            // Keep the copier registered until the transport replies. Stop()
            // may also complete inline and erase it from Copiers.
            auto copier = *existing;
            copier->Stop(TDDiskDataCopier::EStopMode::DiscardRange);
        }
        return;
    }
    if (!needCopier) {
        return;
    }

    LOG_INFO(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s Copier %s started",
        LogTitle.GetWithTime().c_str(),
        PrintHostAndNode(hostIndex).c_str());

    auto copier = Copiers[hostIndex] = std::make_shared<TDDiskDataCopier>(
        ActorSystem,
        TraceService,
        PartitionDirectService,
        DiskDescription,
        VChunkConfig,
        DirectBlockGroup,
        this,
        hostIndex);
    copier->Start().Subscribe(
        [weakSelf = weak_from_this(), hostIndex](const auto& future)
        {
            if (auto self = weakSelf.lock()) {
                self->OnCopyComplete(hostIndex, future.GetValue());
            }
        });
}

TVChunkConfig TVChunk::PrepareNewConfig(
    THostIndex hostIndex,
    EHostState state) const
{
    auto newConfig = VChunkConfig;

    switch (state) {
        case EHostState::Online: {
            newConfig.EnableHost(hostIndex);
            break;
        }
        case EHostState::TemporaryOffline: {
            newConfig.DisableHost(hostIndex);
            break;
        }
        case EHostState::Offline: {
            newConfig.DisableHost(hostIndex);
            if (newConfig.GetEnabledDDisks().Count() <
                QuorumDirectBlockGroupHostCount)
            {
                const THostIndex hostToPromote =
                    DirectBlockGroup->AllocateDDiskForPromote(newConfig);
                if (hostToPromote == InvalidHostIndex) {
                    break;
                }
                LOG_WARN(
                    *ActorSystem,
                    NKikimrServices::NBS_PARTITION,
                    "%s Promote %s %s",
                    LogTitle.GetWithTime().c_str(),
                    PrintHostIndex(hostToPromote).c_str(),
                    newConfig.DebugPrint().c_str());

                newConfig.PromoteHost(hostToPromote);
            }

            break;
        }
    }
    return newConfig;
}

void TVChunk::OnCopyComplete(
    THostIndex hostIndex,
    TDDiskDataCopier::EResult result)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    LOG_LOG(
        *ActorSystem,
        result == TDDiskDataCopier::EResult::Ok ? NActors::NLog::PRI_INFO
                                                : NActors::NLog::PRI_WARN,
        NKikimrServices::NBS_PARTITION,
        "%s CopyDDisk %s finished: %s",
        LogTitle.GetWithTime().c_str(),
        PrintHostAndNode(hostIndex).c_str(),
        ToString(result).c_str());

    Copiers.erase(hostIndex);
    if (result == TDDiskDataCopier::EResult::Ok) {
        MaybeStartPersist();
    } else if (!Stopped && result == TDDiskDataCopier::EResult::Interrupted) {
        // The host may have been enabled again while the old I/O was draining.
        UpdateCopier(hostIndex);
    }
}

void TVChunk::DemoteIfNeeded()
{
    DemoteUnavailableHostsIfNeeded();
    DemoteUnnecessaryHostsIfNeeded();
}

void TVChunk::DemoteUnavailableHostsIfNeeded()
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (GetDDisksFromUnavailableHostsForDemote().Empty()) {
        return;
    }

    auto prepare = [weakSelf = weak_from_this()]()
    {
        if (auto self = weakSelf.lock()) {
            auto newConfig = self->VChunkConfig;
            for (auto hostIndex: self->GetDDisksFromUnavailableHostsForDemote())
            {
                newConfig.DemoteHost(hostIndex);
            }

            return newConfig;
        }
        return TVChunkConfig{};
    };

    UpdateConfig(std::move(prepare), "Demote unavailable hosts");
}

void TVChunk::DemoteUnnecessaryHostsIfNeeded()
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (GetUnnecessaryDDisksForDemote().Empty()) {
        return;
    }

    auto prepare = [weakSelf = weak_from_this()]()
    {
        if (auto self = weakSelf.lock()) {
            auto newConfig = self->VChunkConfig;
            for (auto hostIndex: self->GetUnnecessaryDDisksForDemote()) {
                newConfig.DemoteHost(hostIndex);
            }

            return newConfig;
        }
        return TVChunkConfig{};
    };

    UpdateConfig(std::move(prepare), "Demote unnecessary hosts");
}

THostMask TVChunk::GetDDisksFromUnavailableHostsForDemote() const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    auto healthyDDisks = GetHealthyDDisks();
    if (healthyDDisks.Count() < QuorumDirectBlockGroupHostCount) {
        return THostMask::MakeEmpty();
    }

    auto ddiskToDemote = VChunkConfig.GetDDisks()
                             .Exclude(VChunkConfig.GetEnabledDDisks())
                             .Exclude(healthyDDisks);
    return ddiskToDemote;
}

THostMask TVChunk::GetUnnecessaryDDisksForDemote() const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    auto healthyDDisks = GetHealthyDDisks();
    if (healthyDDisks.Count() < QuorumDirectBlockGroupHostCount + 1) {
        return THostMask::MakeEmpty();
    }

    if (BalanceSourceHost != InvalidHostIndex &&
        healthyDDisks.Get(BalanceSourceHost))
    {
        return THostMask::MakeOne(BalanceSourceHost);
    }

    return DirectBlockGroup->SelectDDiskForDemote(healthyDDisks);
}

void TVChunk::WaitForDirtyMapReady()
{
    if (!DirtyMapReady.HasValue()) {
        const auto readyOrStopped =
            WaitAny(DirtyMapReady.GetFuture(), StopRequested.GetFuture());
        Executor->WaitFor(readyOrStopped);
    }
}

TString TVChunk::PrintHostAndNode(THostIndex host) const
{
    return PrintHostAndNodeId(host, DirectBlockGroup->GetNodeId(host));
}

TString TVChunk::PrintInflight() const
{
    TStringBuilder result;
    for (const auto& flush: InflightFlushes) {
        result << "  " << flush.Request->Print() << "\n";
    }
    for (const auto& weakExecutor: Inflight) {
        if (auto executor = weakExecutor.lock()) {
            result << "  " << executor->Print() << "\n";
        }
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
