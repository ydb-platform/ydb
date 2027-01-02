#include "direct_block_group_impl.h"

#include "partition_direct_service.h"
#include "restore_request.h"
#include "vchunk.h"

#include <ydb/core/nbs/cloud/blockstore/config/config.h>
#include <ydb/core/nbs/cloud/blockstore/libs/common/block_checksums.h>
#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/trace_service.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/disk_description.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/ddisk_balance.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/error_utils.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/future_helper.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/timer.h>
#include <ydb/core/nbs/cloud/storage/core/libs/coroutine/executor.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

using namespace NKikimr;
using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr auto DefaultOracleThinkInterval = TDuration::Seconds(1);
constexpr size_t MinLockedDDiskSessionsToStart =
    QuorumDirectBlockGroupHostCount;
constexpr TDuration MinListRetryDelay = TDuration::MilliSeconds(100);
constexpr TDuration MaxListRetryDelay = TDuration::Seconds(10);

////////////////////////////////////////////////////////////////////////////////

EDBGConnectionType ToDBGConnectionType(
    NTransport::THostConnection::EConnectionType connectionType)
{
    switch (connectionType) {
        case NTransport::THostConnection::EConnectionType::DDisk:
            return EDBGConnectionType::DDisk;
        case NTransport::THostConnection::EConnectionType::PBuffer:
            return EDBGConnectionType::PBuffer;
    }
    Y_ABORT("Unknown EConnectionType: %d", static_cast<int>(connectionType));
}

NProto::TError MakeDirectBlockGroupDestroyedError()
{
    return MakeError(E_REJECTED, "TDirectBlockGroup destroyed");
}

NProto::TError MakeSessionError(ui32 nodeId, THostIndex host)
{
    TStringBuilder result;
    result << "DDisk " << PrintHostAndNodeId(host, nodeId)
           << " session is not established";

    return MakeError(E_REJECTED, result);
}

NProto::TError MakeBlockedGenerationError()
{
    return MakeError(E_REJECTED, "Tablet generation is blocked");
}

// A completion callback may modify state that the caller is still traversing.
template <typename TResponse>
TFuture<TResponse> ReplyAfterCurrentTask(
    TExecutor& executor,
    TResponse response)
{
    return executor.Execute([response = std::move(response)]() mutable
                            { return std::move(response); });
}

bool MatchesBalanceStrategy(
    const TVChunk& vChunk,
    EDDiskBalanceStrategy strategy)
{
    return strategy == EDDiskBalanceStrategy::Configured || vChunk.IsTouched();
}

// Converts a PBuffer list result into volume-block ranges using the volume
// block size, not the 4 KiB DDisk integrity unit.
TListPBufferResponse MakeListPBufferResponse(
    const NKikimrBlobStorage::NDDisk::TEvListPersistentBufferResult& response,
    // Volume block size, distinct from the 4 KiB DDisk integrity unit.
    ui32 blockSize)
{
    TListPBufferResponse result;
    result.Error = TranslateError(response);
    result.Meta.reserve(response.GetRecords().size());
    for (const auto& segment: response.GetRecords()) {
        TPBufferKey pBufferKey{
            .Generation = segment.GetGeneration(),
            .Lsn = segment.GetLsn()};
        ui32 vChunkIndex = segment.GetSelector().GetVChunkIndex();
        const ui16 rangeStart =
            segment.GetSelector().GetOffsetInBytes() / blockSize;
        const ui16 rangeSize = segment.GetSelector().GetSize() / blockSize;
        Y_ABORT_UNLESS(rangeSize);
        const auto range = TBlockRange16::WithLength(rangeStart, rangeSize);
        result.Meta.push_back(
            {.VChunkIndex = vChunkIndex,
             .PBufferKey = pBufferKey,
             .Range = range});
    }
    return result;
}

TDBGWriteBlocksToManyPBuffersResponse MakeWriteToManyPBuffersResponse(
    THostMask hosts,
    const NProto::TError& error)
{
    TDBGWriteBlocksToManyPBuffersResponse result;
    for (auto host: hosts) {
        result.Responses.push_back({.HostIndex = host, .Error = error});
    }
    return result;
}

// help function for TDirectBlockGroup::SyncWithPBuffer
std::function<void(const TFuture<NProto::TError>&)>
CreateWaitSessionCbForSyncWithPBuffer(
    TPromise<TDBGFlushResponse>&& promise,
    std::weak_ptr<TDirectBlockGroup>&& weakSelf,
    ui32 vChunkIndex,
    THostIndex pbufferHostIndex,
    THostIndex ddiskHostIndex,
    ui32 nodeId,
    const TVector<TPBufferSegment>& segments,
    std::shared_ptr<NWilson::TSpan> childSpan)
{
    using TDBGFlushResponseFuture = NThreading::TFuture<TDBGFlushResponse>;
    auto cb = [weakSelf = std::move(weakSelf),
               promise = std::move(promise),
               vChunkIndex,
               pbufferHostIndex,
               ddiskHostIndex,
               nodeId,
               segments = segments,
               childSpan = std::move(childSpan)]   //
        (const TFuture<NProto::TError>& f) mutable
    {
        TDBGFlushResponse flushResponse;
        if (HasError(f.GetValue())) {
            for (size_t i = 0; i < segments.size(); ++i) {
                flushResponse.Errors.push_back(
                    MakeSessionError(nodeId, ddiskHostIndex));
            }
            promise.SetValue(std::move(flushResponse));
            return;
        }

        if (auto self = weakSelf.lock()) {
            NWilson::TTraceId traceId;
            if (childSpan) {
                childSpan->Event("ConnectionReady");
                traceId = childSpan->GetTraceId();
            }

            self->SyncWithPBuffer(
                    vChunkIndex,
                    pbufferHostIndex,
                    ddiskHostIndex,
                    segments,
                    traceId)
                .Subscribe([promise = std::move(promise)]   //
                           (const TDBGFlushResponseFuture& f) mutable
                           { promise.SetValue(f.GetValue()); });
        } else {
            for (size_t i = 0; i < segments.size(); ++i) {
                flushResponse.Errors.push_back(
                    MakeDirectBlockGroupDestroyedError());
            }
            promise.SetValue(std::move(flushResponse));
        }
    };

    return cb;
}

// Builds the DBG read response from a translated transport error and the
// checksums the source attached.
//
// A transport error is returned unchanged, with empty checksums. When
// checksums are disabled, a successful read returns empty checksums: DDisk
// and PBuffer attach none in that mode. When checksums are enabled, a
// success must carry one entry per data part (rangeBytes / ChecksumUnitSize).
// A different count, including zero, fails the read with E_IO. The entries
// themselves are forwarded unchanged: this does not compare them with the
// bytes. A checksum mismatch would mean the data does not match the provided
// values, and that check is not done here.
template <typename TChecksumList>
TDBGReadBlocksResponse MakeReadBlocksResponse(
    const NProto::TError& error,
    const TChecksumList& checksums,
    ui64 rangeBytes,
    EChecksumMode checksumMode)
{
    if (HasError(error) || checksumMode == EChecksumMode::Disabled) {
        return {.Error = error};
    }

    const ui64 expectedCount = rangeBytes / ChecksumUnitSize;
    if (static_cast<ui64>(checksums.size()) != expectedCount) {
        return {
            .Error = MakeError(
                E_IO,
                TStringBuilder()
                    << "checksum count " << checksums.size()
                    << " does not match " << expectedCount << " data parts")};
    }

    TBlockChecksums result;
    result.assign(checksums.begin(), checksums.end());
    return {.Error = error, .Checksums = std::move(result)};
}

// Logs a successful read whose checksum count does not match the number of
// data parts. The values are not compared with the data. A checksum mismatch
// would mean the bytes do not match the provided checksums; that is not what
// this log reports. The caller invokes this only while the DBG is still alive.
void LogReadChecksumCountMismatch(
    NActors::TActorSystem& actorSystem,
    size_t dbgIndex,
    const TString& host,
    ui32 vChunkIndex,
    const TString& range,
    const char* source,
    i64 actualCount,
    ui64 expectedCount)
{
    LOG_CRIT_S(
        actorSystem,
        NKikimrServices::NBS_PARTITION,
        "DBG " << dbgIndex << " " << host << " vchunk " << vChunkIndex
               << " range " << range << " source " << source
               << ": checksum count " << actualCount << " does not match "
               << expectedCount << " data parts");
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TDirectBlockGroup::TDirectBlockGroup(
    IArenaAllocatorPtr arenaAllocator,
    NActors::TActorSystem* actorSystem,
    TStorageConfigPtr storageConfig,
    TExecutorPtr executor,
    const TDiskDescription& diskDescription,
    ui32 blockSize,
    size_t directBlockGroupIndex,
    const TVector<NBsController::TDDiskId>& ddisksIds,
    const TVector<NBsController::TDDiskId>& pbufferIds,
    const TVector<EHostHealth>& hostHealths,
    ui32 dbgConnectionsConfigGeneration,
    NTransport::TStorageTransportPtr storageTransport,
    NMonitoring::TDynamicCounterPtr counters)
    : ArenaAllocatorPool(
          std::make_shared<TArenaAllocatorPool>(std::move(arenaAllocator)))
    , ActorSystem(actorSystem)
    , StorageConfig(std::move(storageConfig))
    , ChecksumMode(
          StorageConfig->GetEnableChecksums() ? EChecksumMode::Enabled
                                              : EChecksumMode::Disabled)
    , Executor(std::move(executor))
    , TabletId(diskDescription.TabletId)
    , TabletGeneration(diskDescription.Generation)
    , BlockSize(blockSize)
    , DirectBlockGroupIndex(directBlockGroupIndex)
    , StorageTransport(std::move(storageTransport))
    , LogTitle(
          GetCycleCount(),
          TLogTitle::TDirectBlockGroup{
              .DiskId = diskDescription.DiskId,
              .TabletId = diskDescription.TabletId,
              .Generation = diskDescription.Generation,
              .DBGIndex = DirectBlockGroupIndex})
    , Connections(
          TabletId,
          TabletGeneration,
          static_cast<ui32>(DirectBlockGroupIndex),
          dbgConnectionsConfigGeneration)
    , Oracle(StorageConfig, this, hostHealths)
    , Counters(std::move(counters))
    , ListRetryDelay(MinListRetryDelay, MaxListRetryDelay)
{
    Y_ABORT_UNLESS(IsSupportedBlockSize(BlockSize));
    Y_ASSERT(pbufferIds.size() == ddisksIds.size());
    Y_ASSERT(hostHealths.size() == ddisksIds.size());
    Y_ASSERT(pbufferIds.size() >= DirectBlockGroupHostCount);

    for (THostIndex host = 0; host < ddisksIds.size(); ++host) {
        AddDDiskAndPBufferConnection(
            host,
            ddisksIds[host],
            pbufferIds[host],
            dbgConnectionsConfigGeneration);
    }
}

TDirectBlockGroup::~TDirectBlockGroup()
{
    LOG_INFO(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s ~TDirectBlockGroup",
        LogTitle.GetWithTime().c_str());
}

TArenaAllocatorPoolPtr TDirectBlockGroup::GetArenaAllocatorPool()
{
    return ArenaAllocatorPool;
}

void TDirectBlockGroup::Register(TVChunkWeakPtr weakVChunk)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    // Catch a vchunk up as it registers: its config can lag the connections
    // after an add-host that committed just before a restart.
    if (auto vChunk = weakVChunk.lock()) {
        vChunk->UpdateHostCount(GetHostCount());
    }
    VChunks.push_back(std::move(weakVChunk));
}

THostIndex TDirectBlockGroup::AllocateDDiskForPromote(
    const TVChunkConfig& config)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());
    Y_ABORT_UNLESS(!PendingDDiskAllocations.contains(config.GetVChunkIndex()));

    std::array<size_t, MaxHostCount> ddiskCountByHost{};
    for (const auto& weakVChunk: VChunks) {
        if (auto vChunk = weakVChunk.lock()) {
            for (THostIndex host: vChunk->GetConfig().GetDDisks()) {
                ++ddiskCountByHost[host];
            }
        }
    }
    for (const auto& [vChunkIndex, host]: PendingDDiskAllocations) {
        Y_UNUSED(vChunkIndex);
        ++ddiskCountByHost[host];
    }

    const auto candidates = THostMask::MakeAll(config.GetHostCount())
                                .Exclude(config.GetDisabledHosts())
                                .Exclude(config.GetDDisks());
    THostIndex selected = InvalidHostIndex;
    for (THostIndex host: candidates) {
        if (selected == InvalidHostIndex ||
            ddiskCountByHost[host] < ddiskCountByHost[selected])
        {
            selected = host;
        }
    }

    if (selected != InvalidHostIndex) {
        AllocateDDiskPromotion(config.GetVChunkIndex(), selected);
    }
    return selected;
}

void TDirectBlockGroup::AllocateDDiskPromotion(
    ui32 vChunkId,
    THostIndex hostIndex)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());
    Y_ABORT_UNLESS(hostIndex < GetHostCount());
    Y_ABORT_UNLESS(!PendingDDiskAllocations.contains(vChunkId));

    PendingDDiskAllocations.emplace(vChunkId, hostIndex);
}

void TDirectBlockGroup::CommitDDiskPromotion(const TVChunkConfig& config)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());
    PendingDDiskAllocations.erase(config.GetVChunkIndex());
}

THostMask TDirectBlockGroup::SelectDDiskForDemote(THostMask candidates) const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (candidates.Empty()) {
        return THostMask::MakeEmpty();
    }

    const auto ddiskCountByHost =
        CountDDisksByHost(EDDiskBalanceStrategy::Configured, candidates);

    THostIndex selected = InvalidHostIndex;
    for (THostIndex host: candidates) {
        if (selected == InvalidHostIndex ||
            ddiskCountByHost[host] > ddiskCountByHost[selected])
        {
            selected = host;
        }
    }

    return THostMask::MakeOne(selected);
}

TExecutorPtr TDirectBlockGroup::GetExecutor()
{
    return Executor;
}

ui32 TDirectBlockGroup::GetTabletGeneration() const
{
    return TabletGeneration;
}

IOraclePtr TDirectBlockGroup::GetOracle()
{
    return &Oracle;
}

void TDirectBlockGroup::Schedule(TDuration delay, TCallback callback)
{
    Y_ABORT_UNLESS(Service);

    Service->ScheduleAfterDelay(Executor, delay, std::move(callback));
}

std::shared_ptr<NWilson::TSpan> TDirectBlockGroup::CreateChildSpan(
    const NWilson::TTraceId& traceId,
    TStringBuf name)
{
    if (!traceId) {
        return nullptr;
    }
    return std::make_shared<NWilson::TSpan>(
        NKikimr::TWilsonNbs::NbsBasic,
        traceId.Clone(),
        TString(name),
        NWilson::EFlags::AUTO_END,
        ActorSystem);
}

NThreading::TFuture<void> TDirectBlockGroup::Run(
    ITraceService* traceService,
    IPartitionDirectService* service)
{
    TraceService = traceService;
    Service = service;
    Oracle.SetDiskStateProvider(service);

    ScheduleOracleThinking();

    Executor->ExecuteSimple(
        [weakSelf = weak_from_this()]   //
        ()
        {
            if (auto self = weakSelf.lock()) {
                self->DoEstablishConnections();
            }
        });

    return InitialReadyPromise.GetFuture();
}

NThreading::TFuture<TDBGReadBlocksResponse>
TDirectBlockGroup::ReadBlocksFromDDisk(
    ui32 vChunkIndex,
    THostIndex hostIndex,
    TBlockRange16 range,
    const TGuardedSgList& guardedSglist,
    const NWilson::TTraceId& traceId)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (BlockedGenerationDetected) {
        return ReplyAfterCurrentTask(
            *Executor,
            TDBGReadBlocksResponse{.Error = MakeBlockedGenerationError()});
    }

    using TEvReadResultFuture =
        TFuture<NKikimrBlobStorage::NDDisk::TEvReadResult>;
    using TDBGReadBlocksResponseFuture =
        NThreading::TFuture<TDBGReadBlocksResponse>;

    auto startAt = TMonotonic::Now();
    auto promise = NewPromise<TDBGReadBlocksResponse>();
    auto result = promise.GetFuture();
    auto childSpan =
        CreateChildSpan(traceId, "NbsPartition.ReadBlocks.ReadDDisk");

    if (Connections.GetDDisk(hostIndex).SessionState !=
        EDDiskSessionState::Locked)
    {
        if (childSpan) {
            childSpan->Event("WaitConnectionReady");
        }

        auto waitReadyCb = [weakSelf = weak_from_this(),
                            promise = std::move(promise),
                            vChunkIndex,
                            hostIndex,
                            nodeId = GetNodeId(hostIndex),
                            range,
                            guardedSglist = guardedSglist,
                            childSpan = std::move(childSpan)]   //
            (const TFuture<NProto::TError>& f) mutable
        {
            if (HasError(f.GetValue())) {
                promise.SetValue(TDBGReadBlocksResponse{
                    .Error = MakeSessionError(nodeId, hostIndex)});
                return;
            }

            if (auto self = weakSelf.lock()) {
                NWilson::TTraceId traceId;
                if (childSpan) {
                    childSpan->Event("ConnectionReady");
                    traceId = childSpan->GetTraceId();
                }

                self->ReadBlocksFromDDisk(
                        vChunkIndex,
                        hostIndex,
                        range,
                        guardedSglist,
                        traceId)
                    .Subscribe([promise = std::move(promise)]   //
                               (const TDBGReadBlocksResponseFuture& f) mutable
                               { promise.SetValue(UnsafeExtractValue(f)); });

            } else {
                promise.SetValue(TDBGReadBlocksResponse{
                    .Error = MakeDirectBlockGroupDestroyedError()});
            }
        };
        Connections.GetDDisk(hostIndex).GetFuture().Subscribe(
            std::move(waitReadyCb));

        return result;
    }

    OnRequest(hostIndex, EOperation::ReadFromDDisk);
    auto future = StorageTransport->ReadFromDDisk(
        Connections.GetDDisk(hostIndex).HostConnection,
        NKikimr::NDDisk::TBlockSelector(
            vChunkIndex,
            range.Start * BlockSize,
            range.Size() * BlockSize),
        NKikimr::NDDisk::TReadInstruction(true),
        guardedSglist,
        childSpan.get());
    const ui64 rangeBytes = static_cast<ui64>(range.Size()) * BlockSize;
    future.Subscribe(
        [weakSelf = weak_from_this(),
         promise = std::move(promise),
         childSpan = std::move(childSpan),
         hostIndex,
         vChunkIndex,
         range,
         startAt,
         executor = Executor,
         threadChecker = ExecutorThreadChecker.CreateDelegate(),
         rangeBytes,
         checksumMode = ChecksumMode]   //
        (const TEvReadResultFuture& f) mutable
        {
            // ActorSystem thread

            executor->ExecuteSimple(
                [weakSelf,
                 promise = std::move(promise),
                 childSpan = std::move(childSpan),
                 hostIndex,
                 vChunkIndex,
                 range,
                 startAt,
                 threadChecker,
                 rangeBytes,
                 checksumMode,
                 f]   //
                () mutable
                {
                    Y_ABORT_UNLESS(threadChecker.Check());
                    // Keeps the trace span alive until this reply is built.
                    Y_UNUSED(childSpan);

                    if (auto self = weakSelf.lock()) {
                        const NProto::TError translated =
                            TranslateError(f.GetValue());
                        auto response = MakeReadBlocksResponse(
                            translated,
                            f.GetValue().GetChecksums(),
                            rangeBytes,
                            checksumMode);
                        // A wrong count is an error for this host read, so
                        // host stats see it before the promise is completed.
                        if (!HasError(translated) && HasError(response.Error)) {
                            LogReadChecksumCountMismatch(
                                *self->ActorSystem,
                                self->DirectBlockGroupIndex,
                                self->PrintHostAndNode(hostIndex),
                                vChunkIndex,
                                range.Print(),
                                "DDisk",
                                f.GetValue().GetChecksums().size(),
                                rangeBytes / ChecksumUnitSize);
                        }

                        self->OnResponse(
                            hostIndex,
                            TMonotonic::Now() - startAt,
                            EOperation::ReadFromDDisk,
                            true,
                            response.Error);

                        promise.SetValue(std::move(response));
                    } else {
                        promise.SetValue(TDBGReadBlocksResponse{
                            .Error = MakeDirectBlockGroupDestroyedError()});
                    }
                });
        });
    return result;
}

NThreading::TFuture<TDBGReadBlocksResponse>
TDirectBlockGroup::ReadBlocksFromPBuffer(
    ui32 vChunkIndex,
    THostIndex hostIndex,
    TPBufferKey pBufferKey,
    TBlockRange16 range,
    const TGuardedSgList& guardedSglist,
    const NWilson::TTraceId& traceId)
{
    // INVARIANT: PBuffer does NOT require a session/lock
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    using TEvReadPersistentBufferResultFuture =
        TFuture<NKikimrBlobStorage::NDDisk::TEvReadPersistentBufferResult>;

    const auto startAt = TMonotonic::Now();

    auto childSpan =
        CreateChildSpan(traceId, "NbsPartition.ReadBlocksFromPBuffer");

    auto promise = NewPromise<TDBGReadBlocksResponse>();
    auto result = promise.GetFuture();
    OnRequest(hostIndex, EOperation::ReadFromPBuffer);
    auto future = StorageTransport->ReadFromPBuffer(
        Connections.GetPBuffer(hostIndex).HostConnection,
        NKikimr::NDDisk::TBlockSelector(
            vChunkIndex,
            range.Start * BlockSize,
            range.Size() * BlockSize),
        pBufferKey,
        NKikimr::NDDisk::TReadInstruction(true),
        guardedSglist,
        childSpan.get());
    const ui64 rangeBytes = static_cast<ui64>(range.Size()) * BlockSize;
    future.Subscribe(
        [weakSelf = weak_from_this(),
         promise = std::move(promise),
         childSpan = std::move(childSpan),
         hostIndex,
         vChunkIndex,
         range,
         startAt,
         executor = Executor,
         threadChecker = ExecutorThreadChecker.CreateDelegate(),
         rangeBytes,
         checksumMode = ChecksumMode]   //
        (const TEvReadPersistentBufferResultFuture& f) mutable
        {
            // ActorSystem thread

            executor->ExecuteSimple(
                [weakSelf,
                 promise = std::move(promise),
                 childSpan = std::move(childSpan),
                 hostIndex,
                 vChunkIndex,
                 range,
                 startAt,
                 threadChecker,
                 rangeBytes,
                 checksumMode,
                 f]   //
                () mutable
                {
                    Y_ABORT_UNLESS(threadChecker.Check());
                    // Keeps the trace span alive until this reply is built.
                    Y_UNUSED(childSpan);

                    const NProto::TError translated =
                        TranslateError(f.GetValue());
                    auto response = MakeReadBlocksResponse(
                        translated,
                        f.GetValue().GetChecksums(),
                        rangeBytes,
                        checksumMode);

                    if (auto self = weakSelf.lock()) {
                        // No ActorSystem once the DBG is gone, so the
                        // critical log stays inside this branch.
                        if (!HasError(translated) && HasError(response.Error)) {
                            LogReadChecksumCountMismatch(
                                *self->ActorSystem,
                                self->DirectBlockGroupIndex,
                                self->PrintHostAndNode(hostIndex),
                                vChunkIndex,
                                range.Print(),
                                "PBuffer",
                                f.GetValue().GetChecksums().size(),
                                rangeBytes / ChecksumUnitSize);
                        }

                        self->OnResponse(
                            hostIndex,
                            TMonotonic::Now() - startAt,
                            EOperation::ReadFromPBuffer,
                            true,
                            response.Error);
                    }

                    promise.SetValue(std::move(response));
                });
        });
    return result;
}

NThreading::TFuture<TDBGWriteBlocksResponse>
TDirectBlockGroup::WriteBlocksToDDisk(
    ui32 vChunkIndex,
    THostIndex hostIndex,
    TBlockRange16 range,
    const TGuardedSgList& guardedSglist,
    const TBlockChecksums& checksums,
    const NWilson::TTraceId& traceId)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (BlockedGenerationDetected) {
        return ReplyAfterCurrentTask(
            *Executor,
            TDBGWriteBlocksResponse{.Error = MakeBlockedGenerationError()});
    }

    using TEvWriterResultFuture =
        NThreading::TFuture<NKikimrBlobStorage::NDDisk::TEvWriteResult>;
    using TDBGWriteBlocksResponseFuture =
        NThreading::TFuture<TDBGWriteBlocksResponse>;

    const auto startAt = TMonotonic::Now();
    auto childSpan =
        CreateChildSpan(traceId, "NbsPartition.WriteBlocksToDDisk");

    auto promise = NewPromise<TDBGWriteBlocksResponse>();
    auto result = promise.GetFuture();

    if (Connections.GetDDisk(hostIndex).SessionState !=
        EDDiskSessionState::Locked)
    {
        if (childSpan) {
            childSpan->Event("WaitConnectionReady");
        }

        auto waitReadyCb = [weakSelf = weak_from_this(),
                            promise = std::move(promise),
                            vChunkIndex,
                            hostIndex,
                            nodeId = GetNodeId(hostIndex),
                            range,
                            guardedSglist = guardedSglist,
                            checksums,
                            childSpan = std::move(childSpan)]   //
            (const TFuture<NProto::TError>& f) mutable
        {
            if (HasError(f.GetValue())) {
                promise.SetValue(TDBGWriteBlocksResponse{
                    .Error = MakeSessionError(nodeId, hostIndex)});
                return;
            }
            if (auto self = weakSelf.lock()) {
                NWilson::TTraceId traceId;
                if (childSpan) {
                    childSpan->Event("ConnectionReady");
                    traceId = childSpan->GetTraceId();
                }

                self->WriteBlocksToDDisk(
                        vChunkIndex,
                        hostIndex,
                        range,
                        guardedSglist,
                        checksums,
                        traceId)
                    .Subscribe([promise = std::move(promise)]   //
                               (const TDBGWriteBlocksResponseFuture& f) mutable
                               { promise.SetValue(f.GetValue()); });

            } else {
                promise.SetValue(TDBGWriteBlocksResponse{
                    .Error = MakeDirectBlockGroupDestroyedError()});
            }
        };
        Connections.GetDDisk(hostIndex).GetFuture().Subscribe(
            std::move(waitReadyCb));

        return result;
    }

    OnRequest(hostIndex, EOperation::WriteToDDisk);
    auto future = StorageTransport->WriteToDDisk(
        Connections.GetDDisk(hostIndex).HostConnection,
        NKikimr::NDDisk::TBlockSelector(
            vChunkIndex,
            range.Start * BlockSize,
            range.Size() * BlockSize),
        NKikimr::NDDisk::TWriteInstruction(0),
        guardedSglist,
        checksums,
        childSpan.get());
    future.Subscribe(
        [weakSelf = weak_from_this(),
         promise = std::move(promise),
         childSpan = std::move(childSpan),
         hostIndex,
         startAt,
         executor = Executor,
         threadChecker = ExecutorThreadChecker.CreateDelegate()]   //
        (const TEvWriterResultFuture& f) mutable
        {
            // ActorSystem thread

            executor->ExecuteSimple(
                [weakSelf,
                 promise = std::move(promise),
                 childSpan = std::move(childSpan),
                 hostIndex,
                 startAt,
                 threadChecker,
                 f]   //
                () mutable
                {
                    Y_ABORT_UNLESS(threadChecker.Check());

                    if (auto self = weakSelf.lock()) {
                        NProto::TError error = TranslateError(f.GetValue());

                        self->OnResponse(
                            hostIndex,
                            TMonotonic::Now() - startAt,
                            EOperation::WriteToDDisk,
                            true,
                            error);

                        promise.SetValue(
                            TDBGWriteBlocksResponse{.Error = std::move(error)});
                    } else {
                        promise.SetValue(TDBGWriteBlocksResponse{
                            .Error = MakeDirectBlockGroupDestroyedError()});
                    }
                });
        });
    return result;
}

NThreading::TFuture<TDBGWriteBlocksResponse>
TDirectBlockGroup::WriteBlocksToPBuffer(
    ui32 vChunkIndex,
    THostIndex hostIndex,
    TPBufferKey pBufferKey,
    TBlockRange16 range,
    const TGuardedSgList& guardedSglist,
    const TBlockChecksums& checksums,
    const NWilson::TTraceId& traceId)
{
    // INVARIANT: PBuffer does NOT require a session/lock
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());
    OnNewPBufferKey(pBufferKey);

    using TEvWritePersistentBufferResultFuture = NThreading::TFuture<
        NKikimrBlobStorage::NDDisk::TEvWritePersistentBufferResult>;

    const auto startAt = TMonotonic::Now();

    auto childSpan =
        CreateChildSpan(traceId, "NbsPartition.WriteBlocksToPBuffer");

    auto promise = NewPromise<TDBGWriteBlocksResponse>();
    auto result = promise.GetFuture();
    OnRequest(hostIndex, EOperation::WriteToPBuffer);
    auto future = StorageTransport->WriteToPBuffer(
        Connections.GetPBuffer(hostIndex).HostConnection,
        NKikimr::NDDisk::TBlockSelector(
            vChunkIndex,
            range.Start * BlockSize,
            range.Size() * BlockSize),
        pBufferKey.Lsn,
        NKikimr::NDDisk::TWriteInstruction(0),
        guardedSglist,
        checksums,
        childSpan.get());
    future.Subscribe(
        [weakSelf = weak_from_this(),
         promise = std::move(promise),
         childSpan = std::move(childSpan),
         hostIndex,
         startAt,
         executor = Executor,
         threadChecker = ExecutorThreadChecker.CreateDelegate()]   //
        (const TEvWritePersistentBufferResultFuture& f) mutable
        {
            // ActorSystem thread

            executor->ExecuteSimple(
                [weakSelf,
                 promise = std::move(promise),
                 childSpan = std::move(childSpan),
                 hostIndex,
                 startAt,
                 threadChecker,
                 f]   //
                () mutable
                {
                    Y_ABORT_UNLESS(threadChecker.Check());

                    NProto::TError error = TranslateError(f.GetValue());

                    if (auto self = weakSelf.lock()) {
                        self->OnResponse(
                            hostIndex,
                            TMonotonic::Now() - startAt,
                            EOperation::WriteToPBuffer,
                            true,
                            error);
                    }

                    promise.SetValue(
                        TDBGWriteBlocksResponse{.Error = std::move(error)});
                });
        });
    return result;
}

void TDirectBlockGroup::WriteBlocksToManyPBuffers(
    ui32 vChunkIndex,
    THostIndex coordinatorHostIndex,
    THostMask hostIndexes,
    TPBufferKey pBufferKey,
    TBlockRange16 range,
    TDuration replyTimeout,
    const TGuardedSgList& guardedSglist,
    const TBlockChecksums& checksums,
    const NWilson::TTraceId& traceId,
    TWriteBlocksToManyPBuffersCallback callback)
{
    using TEvWriteToManyPersistentBuffersResult =
        NTransport::IStorageTransport::TEvWriteToManyPersistentBuffersResult;

    // INVARIANT: PBuffer does NOT require a session/lock
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());
    Y_ABORT_UNLESS(hostIndexes.Count() > 0);
    OnNewPBufferKey(pBufferKey);

    const auto startAt = TMonotonic::Now();

    TVector<NKikimrBlobStorage::NDDisk::TDDiskId> disksIds;
    disksIds.reserve(hostIndexes.Count());

    auto addDDisk = [&](THostIndex host)
    {
        const auto& ddiskId =
            Connections.GetPBuffer(host).HostConnection.DDiskId;
        disksIds.push_back({});
        ddiskId.Serialize(&disksIds.back());
    };

    // The coordinator's DDisk must be first in the request.
    addDDisk(coordinatorHostIndex);
    // The remaining DDisks follow in any order.
    for (auto host:
         hostIndexes.Exclude(THostMask::MakeOne(coordinatorHostIndex)))
    {
        addDDisk(host);
    }

    OnRequest(coordinatorHostIndex, EOperation::WriteToManyPBuffers);

    auto writeToManyPBuffersCB =
        [startAt,
         coordinatorHostIndex,
         hostIndexes,
         executor = Executor,
         threadChecker = ExecutorThreadChecker.CreateDelegate(),
         callback = std::move(callback),
         weakSelf = weak_from_this()]   //
        (const TEvWriteToManyPersistentBuffersResult& result,
         std::shared_ptr<NWilson::TSpan> span) mutable
    {
        // ActorSystem thread
        auto responseSpan =
            span ? std::make_shared<NWilson::TSpan>(span->CreateChild(
                       NKikimr::TWilsonNbs::NbsBasic,
                       "WriteBlocksToManyPBuffers.Response",
                       NWilson::EFlags::AUTO_END))
                 : nullptr;
        executor->ExecuteSimple(
            [responseSpan = std::move(responseSpan),
             startAt,
             coordinatorHostIndex,
             hostIndexes,
             threadChecker,
             result,
             callback,
             weakSelf]() mutable -> void
            {
                Y_ABORT_UNLESS(threadChecker.Check());
                if (responseSpan) {
                    responseSpan->Event("Reply on DBG thread");
                }

                if (auto self = weakSelf.lock()) {
                    self->OnWriteBlocksToManyPBuffersResponse(
                        result,
                        coordinatorHostIndex,
                        std::move(callback),
                        TMonotonic::Now() - startAt);
                } else {
                    callback(MakeWriteToManyPBuffersResponse(
                        hostIndexes,
                        MakeDirectBlockGroupDestroyedError()));
                }
            });
    };

    StorageTransport->WriteToManyPBuffers(
        Connections.GetPBuffer(coordinatorHostIndex).HostConnection,
        NKikimr::NDDisk::TBlockSelector(
            vChunkIndex,
            range.Start * BlockSize,
            range.Size() * BlockSize),
        pBufferKey.Lsn,
        NKikimr::NDDisk::TWriteInstruction(0),
        std::move(disksIds),
        replyTimeout,
        guardedSglist,
        checksums,
        CreateChildSpan(traceId, "NbsPartition.WriteBlocksToManyPBuffers"),
        std::move(writeToManyPBuffersCB));
}

void TDirectBlockGroup::UpdateIndirectWriteHostHealth(
    THostIndex hostIndex,
    bool isCoordinator,
    TDuration executionTime,
    const NProto::TError& error)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (isCoordinator) {
        // Closes the coordinator's request and records its result.
        OnResponse(
            hostIndex,
            executionTime,
            EOperation::WriteToManyPBuffers,
            true /* needDecreaseInflightCounters */,
            error);
        return;
    }

    // The coordinator failed, so this says nothing about the disk's health.
    if (IsCoordinatorFailedError(error)) {
        return;
    }

    // The disk got the forwarded write, so its result is its health.
    OnResponse(
        hostIndex,
        executionTime,
        EOperation::WriteToPBuffer,
        false /* needDecreaseInflightCounters */,
        error);
}

void TDirectBlockGroup::OnWriteBlocksToManyPBuffersResponse(
    const NKikimrBlobStorage::NDDisk::TEvWritePersistentBuffersResult& response,
    THostIndex coordinatorHostIndex,
    TWriteBlocksToManyPBuffersCallback callback,
    TDuration executionTime)
{
    TDBGWriteBlocksToManyPBuffersResponse dbgResponse;

    bool coordinatorFound = false;
    for (const auto& singlePBufferResponse: response.GetResult()) {
        const std::optional<THostIndex> hostIndex = Connections.FindByPBufferId(
            singlePBufferResponse.GetPersistentBufferId());
        if (!hostIndex) {
            LOG_ERROR(
                *ActorSystem,
                NKikimrServices::NBS_PARTITION,
                "%s unexpected PBufferDiskId: %s",
                LogTitle.GetWithTime().c_str(),
                singlePBufferResponse.GetPersistentBufferId()
                    .ShortUtf8DebugString()
                    .c_str());
            continue;
        }
        Y_ABORT_UNLESS(
            Connections.GetPBuffer(*hostIndex).HostConnection.DDiskId ==
            singlePBufferResponse.GetPersistentBufferId());

        NProto::TError error =
            TranslateError(singlePBufferResponse.GetResult());

        const bool isCoordinator = coordinatorHostIndex == *hostIndex;
        coordinatorFound = coordinatorFound || isCoordinator;

        // Health counts only what the disk itself did.
        UpdateIndirectWriteHostHealth(
            *hostIndex,
            isCoordinator,
            executionTime,
            error);

        // The write needs an answer for every disk, whoever failed.
        dbgResponse.Responses.push_back(
            {.HostIndex = *hostIndex, .Error = std::move(error)});
    }

    if (!coordinatorFound) {
        Oracle.OnRequestCancelled(
            coordinatorHostIndex,
            EOperation::WriteToManyPBuffers,
            TInstant::Now());
    }

    callback(std::move(dbgResponse));
}

NThreading::TFuture<TDBGFlushResponse> TDirectBlockGroup::SyncWithPBuffer(
    ui32 vChunkIndex,
    THostIndex pbufferHostIndex,
    THostIndex ddiskHostIndex,
    const TVector<TPBufferSegment>& segments,
    const NWilson::TTraceId& traceId)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (BlockedGenerationDetected) {
        return ReplyAfterCurrentTask(
            *Executor,
            TDBGFlushResponse{
                .Errors = TVector<NProto::TError>(
                    segments.size(),
                    MakeBlockedGenerationError())});
    }

    auto childSpan = CreateChildSpan(traceId, "NbsPartition.SyncWithPBuffer");
    auto promise = NewPromise<TDBGFlushResponse>();
    auto flushFuture = promise.GetFuture();

    if (Connections.GetDDisk(ddiskHostIndex).SessionState !=
        EDDiskSessionState::Locked)
    {
        if (childSpan) {
            childSpan->Event("WaitConnectionReady");
        }

        auto cb = CreateWaitSessionCbForSyncWithPBuffer(
            std::move(promise),
            std::move(weak_from_this()),
            vChunkIndex,
            pbufferHostIndex,
            ddiskHostIndex,
            GetNodeId(ddiskHostIndex),
            segments,
            std::move(childSpan));
        Connections.GetDDisk(ddiskHostIndex)
            .GetFuture()
            .Subscribe(std::move(cb));

        return flushFuture;
    }

    const auto startAt = TMonotonic::Now();

    TVector<NKikimr::NDDisk::TBlockSelector> selectors;
    for (const auto& segment: segments) {
        selectors.push_back(NKikimr::NDDisk::TBlockSelector(
            vChunkIndex,
            segment.Range.Start * BlockSize,
            segment.Range.Size() * BlockSize));
    }

    if (pbufferHostIndex == ddiskHostIndex) {
        OnRequest(ddiskHostIndex, EOperation::Flush);
    } else {
        OnRequest(pbufferHostIndex, EOperation::FlushCrossNode);
        OnRequest(ddiskHostIndex, EOperation::FlushCrossNode);
    }

    auto future = StorageTransport->SyncWithPBuffer(
        Connections.GetPBuffer(pbufferHostIndex).HostConnection,
        Connections.GetDDisk(ddiskHostIndex).HostConnection,
        std::move(selectors),
        TPBufferSegment::MakePBufferKeys(segments),
        childSpan.get());

    future.Subscribe(
        [weakSelf = weak_from_this(),
         promise = std::move(promise),
         childSpan = std::move(childSpan),
         pbufferHostIndex,
         ddiskHostIndex,
         startAt,
         executor = Executor,
         threadChecker = ExecutorThreadChecker.CreateDelegate(),
         segmentCount = segments.size()]   //
        (const TFuture<TEvSyncResult>& f) mutable
        {
            // ActorSystem thread

            executor->ExecuteSimple(
                [weakSelf,
                 promise = std::move(promise),
                 f,
                 childSpan = std::move(childSpan),
                 pbufferHostIndex,
                 ddiskHostIndex,
                 startAt,
                 segmentCount,
                 threadChecker]   //
                () mutable
                {
                    Y_ABORT_UNLESS(threadChecker.Check());

                    TDBGFlushResponse flushResponse;

                    if (auto self = weakSelf.lock()) {
                        flushResponse = self->HandleSyncWithPBufferResponse(
                            ddiskHostIndex,
                            f.GetValue(),
                            segmentCount);
                        self->OnMultiFlushResponse(
                            pbufferHostIndex,
                            ddiskHostIndex,
                            TMonotonic::Now() - startAt,
                            flushResponse.Errors);
                    } else {
                        for (size_t i = 0; i < segmentCount; ++i) {
                            flushResponse.Errors.push_back(
                                MakeDirectBlockGroupDestroyedError());
                        }
                    }

                    promise.SetValue(std::move(flushResponse));
                });
        });

    return flushFuture;
}

TDBGFlushResponse TDirectBlockGroup::HandleSyncWithPBufferResponse(
    THostIndex ddiskHostIndex,
    const TEvSyncResult& response,
    size_t segmentCount)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    TDBGFlushResponse result;

    if (HasSuccess(response) &&
        response.GetSegmentResults().size() == static_cast<int>(segmentCount))
    {
        for (size_t i = 0; i < segmentCount; ++i) {
            const auto& segmentResult = response.GetSegmentResults(i);
            result.Errors.push_back(TranslateError(
                segmentResult,
                ETranslateFlags::TreatOutdatedAsSuccess));
        }
    } else {
        NProto::TError error = TranslateError(response);
        LOG_ERROR(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s SyncWithPBufferResult: Segment count: %d. Response %s %s",
            LogTitle.GetWithTime().c_str(),
            segmentCount,
            response.ShortUtf8DebugString().c_str(),
            FormatError(error).Quote().c_str());

        if (IsSessionBlockedError(error)) {
            HandleBlockedGeneration(ddiskHostIndex, "SyncWithPBuffer");
        } else if (IsDeviceBrokenError(error)) {
            Oracle.OnDDiskBroken(ddiskHostIndex);
        }

        for (size_t i = 0; i < segmentCount; ++i) {
            result.Errors.push_back(error);
        }
    }

    return result;
}

NThreading::TFuture<TDBGEraseResponse> TDirectBlockGroup::BatchEraseFromPBuffer(
    THostIndex hostIndex,
    const TEraseSegments& segments,
    const NWilson::TTraceId& traceId)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    using TEvErasePersistentBufferResult =
        NKikimrBlobStorage::NDDisk::TEvErasePersistentBufferResult;

    const auto startAt = TMonotonic::Now();

    auto childSpan =
        CreateChildSpan(traceId, "NbsPartition.BatchEraseFromPBuffer");

    OnRequest(hostIndex, EOperation::Erase);

    auto future = StorageTransport->BatchEraseFromPBuffer(
        Connections.GetPBuffer(hostIndex).HostConnection,
        MakePBufferKeys(segments),
        childSpan.get());

    auto promise = NewPromise<TDBGEraseResponse>();
    auto result = promise.GetFuture();

    future.Subscribe(
        [weakSelf = weak_from_this(),
         promise = std::move(promise),
         childSpan = std::move(childSpan),
         hostIndex,
         startAt,
         executor = Executor,
         threadChecker = ExecutorThreadChecker.CreateDelegate(),
         segmentCount = segments.size()]   //
        (const TFuture<TEvErasePersistentBufferResult>& f) mutable
        {
            // ActorSystem thread

            executor->ExecuteSimple(
                [weakSelf,
                 promise = std::move(promise),
                 childSpan = std::move(childSpan),
                 hostIndex,
                 startAt,
                 threadChecker,
                 result = UnsafeExtractValue(f)]   //
                () mutable
                {
                    Y_ABORT_UNLESS(threadChecker.Check());

                    NProto::TError error = TranslateError(result);

                    if (auto self = weakSelf.lock()) {
                        self->OnResponse(
                            hostIndex,
                            TMonotonic::Now() - startAt,
                            EOperation::Erase,
                            true,
                            error);
                    }

                    promise.SetValue(
                        TDBGEraseResponse{.Error = std::move(error)});
                });
        });

    return result;
}

void TDirectBlockGroup::OnNewPBufferKey(TPBufferKey pBufferKey)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());
    Y_ABORT_UNLESS(pBufferKey.Generation == TabletGeneration);

    const ui64 step = StorageConfig->GetPBufferCleanupLsnStep();
    if (step && pBufferKey.Lsn % step == 0) {
        PBufferCleanup();
    }
}

std::optional<TPBufferKey> TDirectBlockGroup::ComputeSafeBarrierForErase() const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    std::optional<TPBufferKey> safeBarrier;
    for (const auto& weakVChunk: VChunks) {
        auto vChunk = weakVChunk.lock();
        if (!vChunk) {
            continue;
        }
        const auto candidate = vChunk->GetSafeBarrierForErase();
        if (candidate && (!safeBarrier || *candidate < *safeBarrier)) {
            safeBarrier = candidate;
        }
    }
    return safeBarrier;
}

void TDirectBlockGroup::PBufferCleanup()
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    const auto safeBarrier = ComputeSafeBarrierForErase();
    if (!safeBarrier || safeBarrier->Lsn == 0 ||
        safeBarrier->Generation != TabletGeneration)
    {
        return;
    }

    const ui64 cleanupBound = safeBarrier->Lsn - 1;

    auto span = TraceService->CreateRootSpan("NbsPartition.PBufferCleanup");
    for (THostIndex h = 0; h < Connections.GetSlotCount(); ++h) {
        if (cleanupBound <= LastSentBarrierByPBufferHost[h]) {
            continue;
        }
        LastSentBarrierByPBufferHost[h] = cleanupBound;
        DoBarrierEraseFromPBuffer(h, cleanupBound, span.GetTraceId());
    }
}

void TDirectBlockGroup::DoBarrierEraseFromPBuffer(
    THostIndex hostIndex,
    ui64 lsn,
    const NWilson::TTraceId& traceId)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    using TEvErasePersistentBufferResult =
        NKikimrBlobStorage::NDDisk::TEvErasePersistentBufferResult;

    const auto startAt = TMonotonic::Now();

    auto childSpan =
        CreateChildSpan(traceId, "NbsPartition.DoBarrierEraseFromPBuffer");

    OnRequest(hostIndex, EOperation::BarrierErase);

    auto future = StorageTransport->BarrierEraseFromPBuffer(
        Connections.GetPBuffer(hostIndex).HostConnection,
        lsn,
        childSpan.get());

    future.Subscribe(
        [weakSelf = weak_from_this(),
         childSpan = std::move(childSpan),
         hostIndex,
         startAt,
         executor = Executor,
         threadChecker = ExecutorThreadChecker.CreateDelegate()]   //
        (const TFuture<TEvErasePersistentBufferResult>& f) mutable
        {
            // ActorSystem thread

            executor->ExecuteSimple(
                [weakSelf,
                 childSpan = std::move(childSpan),
                 hostIndex,
                 startAt,
                 threadChecker,
                 result = UnsafeExtractValue(f)]   //
                () mutable
                {
                    Y_ABORT_UNLESS(threadChecker.Check());

                    auto self = weakSelf.lock();
                    if (!self) {
                        return;
                    }
                    self->OnResponse(
                        hostIndex,
                        TMonotonic::Now() - startAt,
                        EOperation::BarrierErase,
                        true,
                        TranslateError(result));
                });
        });
}

NThreading::TFuture<TDBGRestoreResponse> TDirectBlockGroup::RestoreDBGPBuffers(
    ui32 vChunkIndex)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    auto promise = NewPromise<TDBGRestoreResponse>();
    auto result = promise.GetFuture();

    RestoredPBuffersPromise.GetFuture().Subscribe(
        [weakSelf = weak_from_this(),
         promise = std::move(promise),
         threadChecker = ExecutorThreadChecker.CreateDelegate(),
         vChunkIndex]   //
        (const TFuture<void>&) mutable
        {
            Y_ABORT_UNLESS(threadChecker.Check());

            if (auto self = weakSelf.lock()) {
                self->DoRestore(std::move(promise), vChunkIndex);
            } else {
                promise.SetValue(TDBGRestoreResponse{
                    .Error = MakeDirectBlockGroupDestroyedError()});
            }
        });

    return result;
}

NThreading::TFuture<TListPBufferResponse> TDirectBlockGroup::ListPBuffers(
    THostIndex hostIndex)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (hostIndex >= Connections.GetSlotCount()) {
        return MakeFuture(TListPBufferResponse{.Error = MakeError(E_FAIL)});
    }
    // The host may be removed while the listing waits for an earlier host.
    if (Connections.IsSlotDead(hostIndex)) {
        return MakeFuture(TListPBufferResponse{
            .Error = MakeError(E_REJECTED, "host removed")});
    }

    // Hold a local copy of the connect future,
    // do not put an address of changeable field into a wait.
    auto connectFuture = Connections.GetPBuffer(hostIndex).GetFuture();
    // Switch co-routine context if needed.
    const NProto::TError& connectError = Executor->WaitFor(connectFuture);
    if (HasError(connectError)) {
        return MakeFuture(TListPBufferResponse{.Error = connectError});
    }
    // The removal releases only a pending connect, so the host may have been
    // removed after the waited connect succeeded.
    if (Connections.IsSlotDead(hostIndex)) {
        return MakeFuture(TListPBufferResponse{
            .Error = MakeError(E_REJECTED, "host removed")});
    }

    // The connection is looked up after the wait: a host added meanwhile may
    // have relocated the connections.
    const auto& connection = Connections.GetPBuffer(hostIndex);
    // A disconnect handled after the waited connect succeeded resets the
    // connection without failing the waited future, and leaves the token of
    // the reset connection in place. Only a connect that is current and
    // successful permits the listing.
    const auto& currentConnectFuture = connection.GetFuture();
    if (!currentConnectFuture.HasValue()) {
        return MakeFuture(TListPBufferResponse{
            .Error = MakeError(E_REJECTED, "PBuffer connection reset")});
    }
    if (HasError(currentConnectFuture.GetValue())) {
        return MakeFuture(
            TListPBufferResponse{.Error = currentConnectFuture.GetValue()});
    }

    auto promise = NewPromise<TListPBufferResponse>();
    auto result = promise.GetFuture();

    using TEvListPersistentBufferResult =
        NKikimrBlobStorage::NDDisk::TEvListPersistentBufferResult;

    auto future =
        StorageTransport->ListPBufferEntries(connection.HostConnection);

    future.Subscribe(
        [promise = std::move(promise),
         executor = Executor,
         threadChecker = ExecutorThreadChecker.CreateDelegate(),
         blockSize = BlockSize]   //
        (const TFuture<TEvListPersistentBufferResult>& f) mutable
        {
            // ActorSystem thread
            executor->ExecuteSimple(
                [promise = std::move(promise),
                 threadChecker,
                 f,
                 blockSize]   //
                () mutable
                {
                    Y_ABORT_UNLESS(threadChecker.Check());

                    promise.SetValue(
                        MakeListPBufferResponse(f.GetValue(), blockSize));
                });
        });

    return result;
}

void TDirectBlockGroup::OnAddHostFailed(const NProto::TError& error)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    LOG_WARN(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s AddHost request failed: %s",
        LogTitle.GetWithTime().c_str(),
        FormatError(error).Quote().c_str());
}

void TDirectBlockGroup::OnAddHostSucceeded(
    THostIndex newHostIndex,
    NKikimrBlobStorage::NDDisk::TDDiskId ddiskId,
    NKikimrBlobStorage::NDDisk::TDDiskId pbufferId,
    ui32 dbgConnectionsConfigGeneration)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    Y_ABORT_UNLESS(Connections.GetSlotCount() < MaxHostCount);

    AddDDiskAndPBufferConnection(
        newHostIndex,
        NBsController::TDDiskId(ddiskId),
        NBsController::TDDiskId(pbufferId),
        dbgConnectionsConfigGeneration);

    LOG_INFO(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s AddHost %s request OK, DBG connections config generation %u",
        LogTitle.GetWithTime().c_str(),
        PrintHostAndNode(newHostIndex).c_str(),
        Connections.GetGeneration());

    DoEstablishConnection(newHostIndex, EConnectionType::DDisk);
    DoEstablishConnection(newHostIndex, EConnectionType::PBuffer);
}

void TDirectBlockGroup::OnRemoveHostSucceeded(
    THostIndex removeIndex,
    ui32 dbgConnectionsConfigGeneration)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());
    Y_ABORT_UNLESS(removeIndex < Connections.GetSlotCount());

    MarkSlotDead(removeIndex, dbgConnectionsConfigGeneration);

    LOG_INFO(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s RemoveHost committed: slot %s is dead",
        LogTitle.GetWithTime().c_str(),
        PrintHostAndNode(removeIndex).c_str());
}

void TDirectBlockGroup::OnRemoveHostFailed(
    THostIndex removeIndex,
    const NProto::TError& error)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    LOG_WARN(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s RemoveHost %s request failed: %s",
        LogTitle.GetWithTime().c_str(),
        PrintHostIndex(removeIndex).c_str(),
        FormatError(error).c_str());
}

TDuration TDirectBlockGroup::TakeCopyRangeBudget(ui64 byteCount)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    return Service->TakeVolumeCopyRangeBudget(byteCount);
}

ui32 TDirectBlockGroup::GetNodeId(THostIndex host) const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (Connections.GetSlotCount() <= host) {
        return Max<ui32>();
    }
    return Connections.GetDDisk(host).HostConnection.DDiskId.NodeId;
}

NThreading::TFuture<TDBGDumpResponse> TDirectBlockGroup::Dump()
{
    auto promise = NewPromise<TDBGDumpResponse>();
    auto future = promise.GetFuture();
    Executor->ExecuteSimple(
        [weakSelf = weak_from_this(),
         index = DirectBlockGroupIndex,
         promise = std::move(promise)]   //
        () mutable
        {
            if (auto self = weakSelf.lock()) {
                promise.SetValue(self->DoDebugPrintDirtyMap());
            } else {
                promise.SetValue({.DirectBlockGroupIndex = index});
            }
        });

    return future;
}

NThreading::TFuture<TDbgSnapshot> TDirectBlockGroup::BuildMonSnapshot(
    EDbgMonSnapshotDetail detail) const
{
    auto promise = NewPromise<TDbgSnapshot>();
    auto future = promise.GetFuture();
    Executor->ExecuteSimple(
        [weakSelf = weak_from_this(),
         index = DirectBlockGroupIndex,
         detail,
         promise = std::move(promise)]   //
        () mutable
        {
            if (auto self = weakSelf.lock()) {
                promise.SetValue(self->DoBuildMonSnapshot(detail));
            } else {
                promise.SetValue({.Index = index});
            }
        });

    return future;
}

void TDirectBlockGroup::BalanceDDisks(EDDiskBalanceStrategy strategy)
{
    Executor->ExecuteSimple(
        [weakSelf = weak_from_this(), strategy]   //
        ()
        {
            if (auto self = weakSelf.lock()) {
                self->DoBalanceDDisks(strategy);
            }
        });
}

void TDirectBlockGroup::RequestRemoveHost(THostIndex hostIndex)
{
    Executor->ExecuteSimple(
        [weakSelf = weak_from_this(), hostIndex]   //
        ()
        {
            if (auto self = weakSelf.lock()) {
                self->QueryRemoveHost(hostIndex);
            }
        });
}

NThreading::TFuture<TVChunkStatsGatherResult>
TDirectBlockGroup::GatherVChunkStats(EVChunkStatsDetail detail) const
{
    auto promise = NewPromise<TVChunkStatsGatherResult>();
    auto future = promise.GetFuture();
    Executor->ExecuteSimple(
        [weakSelf = weak_from_this(),
         detail,
         promise = std::move(promise)]   //
        () mutable
        {
            if (auto self = weakSelf.lock()) {
                promise.SetValue(self->DoGatherVChunkStats(detail));
            } else {
                promise.SetValue({});
            }
        });

    return future;
}

void TDirectBlockGroup::PersistHostHealth(
    const THostIndex hostIndex,
    const EHostHealth oldHealth,
    const EHostHealth newHealth)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());
    Y_ABORT_UNLESS(Service);

    LOG_WARN(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s %s persisting health change: %s -> %s",
        LogTitle.GetWithTime().c_str(),
        PrintHostAndNode(hostIndex).c_str(),
        ToString(oldHealth).c_str(),
        ToString(newHealth).c_str());

    Service->PersistHostHealth(
        DirectBlockGroupIndex,
        hostIndex,
        oldHealth,
        newHealth);
}

void TDirectBlockGroup::SetHostState(
    THostIndex hostIndex,
    EHostState oldState,
    EHostState newState)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    LOG_WARN(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s %s state changed: %s -> %s",
        LogTitle.GetWithTime().c_str(),
        PrintHostAndNode(hostIndex).c_str(),
        ToString(oldState).c_str(),
        ToString(newState).c_str());

    for (const auto& weakVChunk: VChunks) {
        if (auto vChunk = weakVChunk.lock()) {
            vChunk->SetHostState(hostIndex, newState);
        }
    }
}

void TDirectBlockGroup::QueryAddHost()
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());
    Y_ABORT_UNLESS(Service);

    LOG_INFO(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s QueryAddHost, DBG connections config generation %u",
        LogTitle.GetWithTime().c_str(),
        Connections.GetGeneration());

    Service->QueryAddHost(DirectBlockGroupIndex, Connections.GetGeneration());
}

void TDirectBlockGroup::QueryRemoveHost(THostIndex hostIndex)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());
    Y_ABORT_UNLESS(Service);

    if (const auto reason = ValidateRemoveHost(hostIndex); !reason.empty()) {
        LOG_WARN(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s RemoveHost rejected (hostIndex=%s): %s",
            LogTitle.GetWithTime().c_str(),
            PrintHostAndNode(hostIndex).c_str(),
            reason.c_str());
        return;
    }

    LOG_INFO(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s QueryRemoveHost %s",
        LogTitle.GetWithTime().c_str(),
        PrintHostAndNode(hostIndex).c_str());

    Service->QueryRemoveHost(
        DirectBlockGroupIndex,
        hostIndex,
        Connections.GetGeneration());
}

TCountAndSize TDirectBlockGroup::GetPBuffersUsage(THostIndex hostIndex) const
{
    TCountAndSize result;
    for (const auto& weakVChunk: VChunks) {
        if (auto vChunk = weakVChunk.lock()) {
            result += vChunk->GetPBuffersUsage(hostIndex);
        }
    }
    return result;
}

size_t TDirectBlockGroup::GetHostCount() const
{
    return Connections.GetSlotCount();
}

void TDirectBlockGroup::AddDDiskAndPBufferConnection(
    THostIndex host,
    const NKikimr::NBsController::TDDiskId& ddiskId,
    const NKikimr::NBsController::TDDiskId& pbufferId,
    ui32 dbgConnectionsConfigGeneration)
{
    Connections
        .AddSlot(host, ddiskId, pbufferId, dbgConnectionsConfigGeneration);

    Oracle.AddHostIfNeeded(host);

    for (const auto& weakVChunk: VChunks) {
        if (auto vChunk = weakVChunk.lock()) {
            vChunk->UpdateHostCount(GetHostCount());
        }
    }
}

void TDirectBlockGroup::DoEstablishConnections()
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    Y_ABORT_UNLESS(
        Connections.GetLiveSlotCount() == Connections.GetSlotCount());

    for (size_t i = 0; i < Connections.GetSlotCount(); ++i) {
        DoEstablishConnection(i, EConnectionType::DDisk);
    }

    for (size_t i = 0; i < Connections.GetSlotCount(); ++i) {
        DoEstablishConnection(i, EConnectionType::PBuffer);
    }

    DoListPBuffers(THostMask::MakeAll(Connections.GetSlotCount()));
}

void TDirectBlockGroup::DoEstablishConnection(
    THostIndex hostIndex,
    EConnectionType connectionType)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    Counters.OnConnectAttempt(ToDBGConnectionType(connectionType));

    auto& connection = Connections.Get(connectionType, hostIndex);
    ui64& actualSeqNo = connection.HostConnection.Credentials.DDiskSessionSeqNo;
    if (connectionType == EConnectionType::DDisk) {
        actualSeqNo++;

        LOG_INFO(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s %s starting session: new seq_no: %lu",
            LogTitle.GetWithTime().c_str(),
            PrintHostAndNode(hostIndex).c_str(),
            actualSeqNo);
    }

    using TEvConnectResult = NKikimrBlobStorage::NDDisk::TEvConnectResult;

    const ui64 connectAttempt = ++LastConnectAttempt;
    connection.ConnectAttempt = connectAttempt;

    auto futures = StorageTransport->Connect(connection.HostConnection);
    // The connect result is subscribed to first: when both futures are ready
    // already, the result of the attempt is handled before its disconnect.
    futures.ConnectFuture.Subscribe(
        [weakSelf = weak_from_this(),
         executor = Executor,
         connectionType = connection.HostConnection.ConnectionType,
         hostIndex,
         connectAttempt,
         actualSeqNo]   //
        (const TFuture<TEvConnectResult>& f) mutable
        {
            executor->ExecuteSimple(
                [weakSelf = std::move(weakSelf),
                 connectionType,
                 hostIndex,
                 connectAttempt,
                 f,
                 actualSeqNo]   //
                () mutable
                {
                    if (auto self = weakSelf.lock()) {
                        self->OnConnectResponse(
                            connectionType,
                            hostIndex,
                            connectAttempt,
                            actualSeqNo,
                            f.GetValue());
                    }
                });
        });

    // Both DDisk and PBuffer deactivate a connection when its interconnect
    // session is lost, so either kind must be re-established.
    futures.DisconnectFuture.Subscribe(
        [hostIndex,
         connectionType,
         connectAttempt,
         weakSelf = weak_from_this(),
         executor = Executor]   //
        (const TFuture<ui32>& f)
        {
            executor->ExecuteSimple(
                [hostIndex,
                 connectionType,
                 connectAttempt,
                 nodeId = f.GetValue(),
                 weakSelf]   //
                () mutable -> void
                {
                    if (auto self = weakSelf.lock()) {
                        self->OnNodeDisconnected(
                            connectionType,
                            hostIndex,
                            connectAttempt,
                            nodeId);
                    }
                });
        });
}

void TDirectBlockGroup::OnConnectResponse(
    EConnectionType connectionType,
    THostIndex hostIndex,
    ui64 connectAttempt,
    ui64 seqNo,
    const NKikimrBlobStorage::NDDisk::TEvConnectResult& result)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    TDDiskConnection& connection = Connections.Get(connectionType, hostIndex);
    if (connectAttempt != connection.ConnectAttempt) {
        // The connection has been reset since this attempt, e.g. by a
        // disconnect, and is being re-established already: the result must
        // not resolve the promise of the next attempt.
        LOG_DEBUG(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s OnConnectResponse %s %s ignored for superseded attempt %lu",
            LogTitle.GetWithTime().c_str(),
            ToString(connectionType).c_str(),
            PrintHostAndNode(hostIndex).c_str(),
            connectAttempt);
        return;
    }

    NProto::TError error = TranslateError(result);

    LOG_LOG(
        *ActorSystem,
        HasError(error) ? NActors::NLog::PRI_WARN : NActors::NLog::PRI_INFO,
        NKikimrServices::NBS_PARTITION,
        "%s OnConnectResponse: %s %s",
        LogTitle.GetWithTime().c_str(),
        PrintHostAndNode(hostIndex).c_str(),
        FormatError(error).Quote().c_str());

    if (!HasError(error)) {
        Counters.OnConnectOk(ToDBGConnectionType(connectionType));
        if (connectionType == EConnectionType::DDisk) {
            if (seqNo <= connection.ConfirmedSessionSeqNo) {
                LOG_WARN(
                    *ActorSystem,
                    NKikimrServices::NBS_PARTITION,
                    "%s %s attempt to establish a session with an old "
                    "seq_no: %lu while actual seq_no: %lu",
                    LogTitle.GetWithTime().c_str(),
                    PrintHostAndNode(hostIndex).c_str(),
                    seqNo,
                    connection.ConfirmedSessionSeqNo);
                return;
            }
        }

        connection.HostConnection.Credentials.DDiskInstanceGuid =
            result.GetDDiskInstanceGuid();
        if (result.HasConnectionToken()) {
            auto creds = connectionType == EConnectionType::DDisk
                             ? NDDisk::TQueryCredentials::ToDDisk(
                                   result.GetConnectionToken())
                             : NDDisk::TQueryCredentials::ToPersistentBuffer(
                                   result.GetConnectionToken());
            connection.HostConnection.Credentials.ConnectionToken =
                creds.ConnectionToken;
        } else {
            connection.HostConnection.Credentials.ConnectionToken =
                std::nullopt;
        }

        if (connectionType == EConnectionType::DDisk) {
            connection.SessionState = EDDiskSessionState::Locked;
            connection.ConfirmedSessionSeqNo = seqNo;
            Oracle.OnDDiskConnected(hostIndex, TInstant::Now());
        } else {
            Oracle.OnPBufferConnected(hostIndex);
        }
        // INVARIANT: PBuffer does NOT require a session/lock
    } else if (IsSessionBlockedError(error)) {
        Counters.OnConnectErr(ToDBGConnectionType(connectionType));
        // Terminal: our tablet generation is stale. Suicide, no reconnect.
        HandleBlockedGeneration(hostIndex, "Connect");
        // Unblock waiters on ConnectFuture with the error, unless the call
        // above has done it.
        connection.AbandonPendingConnect(error);
        return;
    } else {
        Counters.OnConnectErr(ToDBGConnectionType(connectionType));
        LOG_ERROR(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s connection failed %s: %s",
            LogTitle.GetWithTime().c_str(),
            PrintHostAndNode(hostIndex).c_str(),
            FormatError(error).Quote().c_str());
        ReEstablishConnection(connectionType, hostIndex);
        return;
    }

    // ConnectPromise resolves both "connection ready" and "session ready" in
    // this phase. Unblocks waiters in ReadFromDDisk/WriteToDDisk/ListPBuffers.
    connection.ConnectPromise.SetValue(error);
    if (!IsInitialized() && HasLockedQuorum() && HasPBufferQuorum()) {
        InitialReadyPromise.SetValue();
        LOG_INFO(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s DBG reached initial locked quorum (>= %zu sessions)",
            LogTitle.GetWithTime().c_str(),
            MinLockedDDiskSessionsToStart);
    }
}

void TDirectBlockGroup::ReEstablishConnection(
    EConnectionType connectionType,
    THostIndex hostIndex)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());
    TDDiskConnection& connection = Connections.Get(connectionType, hostIndex);

    if (Connections.IsSlotDead(hostIndex)) {
        return;   // nothing to reconnect to, the resources are deleted
    }

    Counters.OnReconnect(ToDBGConnectionType(connectionType));

    if (BlockedGenerationDetected) {
        LOG_WARN(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s reconnect %s suppressed: blocked generation, suicide in "
            "progress",
            LogTitle.GetWithTime().c_str(),
            PrintHostAndNode(hostIndex).c_str());
        return;
    }

    connection.ResetSession();
    const TDuration reconnectDelay =
        connectionType == EConnectionType::DDisk
            ? Oracle.GetHostReconnectDelay(hostIndex)
            : Oracle.GetPBufferReconnectDelay(hostIndex);
    Schedule(
        reconnectDelay,
        [hostIndex, weakSelf = weak_from_this(), connectionType]()
        {
            auto self = weakSelf.lock();
            // the host may have been removed, or the generation found blocked,
            // while the reconnect was waiting
            if (self && !self->Connections.IsSlotDead(hostIndex) &&
                !self->BlockedGenerationDetected)
            {
                self->DoEstablishConnection(hostIndex, connectionType);
            }
        });
}

void TDirectBlockGroup::OnNodeDisconnected(
    EConnectionType connectionType,
    THostIndex hostIndex,
    ui64 connectAttempt,
    ui32 nodeId)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    auto& connection = Connections.Get(connectionType, hostIndex);
    if (connectAttempt != connection.ConnectAttempt) {
        // The connection has been reset since this attempt and is being
        // re-established already.
        LOG_DEBUG(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s OnNodeDisconnected %s %s ignored for superseded attempt %lu",
            LogTitle.GetWithTime().c_str(),
            ToString(connectionType).c_str(),
            PrintHostAndNodeId(hostIndex, nodeId).c_str(),
            connectAttempt);
        return;
    }

    LOG_WARN(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s OnNodeDisconnected %s %s",
        LogTitle.GetWithTime().c_str(),
        ToString(connectionType).c_str(),
        PrintHostAndNodeId(hostIndex, nodeId).c_str());

    Counters.OnDisconnect(ToDBGConnectionType(connectionType));
    if (connectionType == EConnectionType::DDisk) {
        Oracle.OnDDiskDisconnected(hostIndex, TInstant::Now());
    }

    // The server has deactivated the connection and its token, so the
    // connection must be re-established for its requests to be accepted.
    ReEstablishConnection(connectionType, hostIndex);
}

void TDirectBlockGroup::MarkSlotDead(
    THostIndex slot,
    ui32 dbgConnectionsConfigGeneration)
{
    Connections.MarkSlotDead(slot, dbgConnectionsConfigGeneration);
    Oracle.OnHostRemoved(slot);
}

bool TDirectBlockGroup::HasPBufferQuorum() const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    size_t sessionsEstablishedCount = 0;
    for (THostIndex h = 0; h < Connections.GetSlotCount(); ++h) {
        // A host removed after it connected is no longer a quorum member.
        if (!Connections.IsSlotDead(h) &&
            Connections.GetPBuffer(h).IsConnected())
        {
            ++sessionsEstablishedCount;
        }
    }
    return sessionsEstablishedCount >= QuorumDirectBlockGroupHostCount;
}

bool TDirectBlockGroup::HasLockedQuorum() const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    size_t lockedCount = 0;
    for (THostIndex h = 0; h < Connections.GetSlotCount(); ++h) {
        // A host removed after it locked is no longer a quorum member.
        if (!Connections.IsSlotDead(h) &&
            Connections.GetDDisk(h).SessionState == EDDiskSessionState::Locked)
        {
            ++lockedCount;
        }
    }
    return lockedCount >= MinLockedDDiskSessionsToStart;
}

TString TDirectBlockGroup::ValidateRemoveHost(THostIndex hostIndex) const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    const size_t slotCount = Connections.GetSlotCount();
    if (hostIndex >= slotCount) {
        return TStringBuilder()
               << "host index is out of range (have " << slotCount << ")";
    }
    if (Connections.IsSlotDead(hostIndex)) {
        return "the slot is already removed";
    }
    // Hosts are removed only after additions, so the group never shrinks
    // below the default host count.
    const size_t liveCount = Connections.GetLiveSlotCount();
    if (liveCount - 1 < DirectBlockGroupHostCount) {
        return TStringBuilder() << "removal would shrink the group below "
                                << DirectBlockGroupHostCount << " hosts";
    }

    for (const auto& weakVChunk: VChunks) {
        auto vChunk = weakVChunk.lock();
        if (!vChunk) {
            continue;
        }
        const auto& cfg = vChunk->GetConfig();
        if (cfg.GetHostCount() != slotCount) {
            return TStringBuilder()
                   << "vchunk " << cfg.GetVChunkIndex()
                   << " config lags the connections (" << cfg.GetHostCount()
                   << " vs " << slotCount << ")";
        }
        if (!cfg.GetDisabledHosts().Get(hostIndex)) {
            return TStringBuilder() << "host is still enabled in vchunk "
                                    << cfg.GetVChunkIndex();
        }
        // Removal is irreversible, so every vchunk must keep a quorum of
        // healthy ddisks. The disabled host is not in that set already.
        const auto healthyCount = vChunk->GetHealthyDDisks().Count();
        if (healthyCount < QuorumDirectBlockGroupHostCount) {
            return TStringBuilder()
                   << "vchunk " << cfg.GetVChunkIndex() << " has "
                   << healthyCount << " healthy ddisks, below the "
                   << QuorumDirectBlockGroupHostCount << "-host quorum";
        }
    }

    // Before the restore is published the drain check below sees no records.
    if (!RestoredPBuffersPromise.HasValue()) {
        return "the PBuffer restore is not finished";
    }

    if (GetPBuffersUsage(hostIndex).Size != 0) {
        return "the removed host's pbuffer is not drained";
    }

    return {};
}

void TDirectBlockGroup::DoListPBuffers(THostMask hosts)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (BlockedGenerationDetected) {
        return;   // the tablet generation is stale, suicide in progress
    }

    THostMask hostsToList;
    for (const auto host: hosts) {
        if (!Connections.IsSlotDead(host)) {
            hostsToList.Set(host);
        }
    }

    // The hosts left to list are removed, so nothing is hidden there anymore.
    if (hostsToList.Empty()) {
        OnPBuffersListed({});
        return;
    }

    auto restoreExecutor = std::make_shared<TRestoreRequestExecutor>(
        ActorSystem,
        shared_from_this(),
        hostsToList);

    auto future = restoreExecutor->GetFuture();
    future.Subscribe(
        [weakSelf = weak_from_this()]   //
        (const NThreading::TFuture<TAggregatedListPBufferResponse>& f) mutable
        {
            // Executor thread
            if (auto self = weakSelf.lock()) {
                self->OnPBuffersListed(f.GetValue());
            }
        });

    restoreExecutor->Run();
}

void TDirectBlockGroup::OnPBuffersListed(
    const TAggregatedListPBufferResponse& response)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (BlockedGenerationDetected) {
        return;   // the tablet generation is stale, suicide in progress
    }

    for (const auto& [hostIndex, metaVector]: response.ListOk) {
        // A host removed while its listing was in flight is not restored from.
        if (Connections.IsSlotDead(hostIndex)) {
            continue;
        }
        for (const auto& meta: metaVector) {
            RestoredPBuffers[meta.VChunkIndex].Meta.push_back(
                {.PBufferKey = meta.PBufferKey,
                 .Range = meta.Range,
                 .HostIndex = hostIndex});
        }
    }

    if (response.ListFailed.Empty()) {
        RestoredPBuffersPromise.SetValue();
        return;
    }

    LOG_WARN(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s PBuffer list failed on %s",
        LogTitle.GetWithTime().c_str(),
        response.ListFailed.Print().c_str());

    // A failed list may hide a copy, so the list is published only after the
    // failed hosts answer.
    Schedule(
        ListRetryDelay.GetDelayAndIncrease(),
        [weakSelf = weak_from_this(), hosts = response.ListFailed]()
        {
            if (auto self = weakSelf.lock()) {
                self->DoListPBuffers(hosts);
            }
        });
}

void TDirectBlockGroup::DoRestore(
    NThreading::TPromise<TDBGRestoreResponse> promise,
    ui32 vChunkIndex)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    promise.SetValue(std::move(RestoredPBuffers[vChunkIndex]));
}

void TDirectBlockGroup::OnRequest(THostIndex hostIndex, EOperation operation)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    Oracle.OnRequestStarted(hostIndex, operation, TInstant::Now());
}

void TDirectBlockGroup::OnResponse(
    THostIndex hostIndex,
    TDuration executionTime,
    EOperation operation,
    bool needDecreaseInflightCounters,
    const NProto::TError& error)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (!needDecreaseInflightCounters) {
        Oracle.OnRequestStarted(hostIndex, operation, TInstant::Now());
    }

    if (HasError(error)) {
        LOG_DEBUG(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s OnResponse %s %s %s",
            LogTitle.GetWithTime().c_str(),
            PrintHostAndNode(hostIndex).c_str(),
            ToString(operation).c_str(),
            FormatError(error).Quote().c_str());

        if (IsCanNotAcquireDataError(error)) {
            Oracle.OnRequestCancelled(hostIndex, operation, TInstant::Now());
        } else if (IsDDiskOperation(operation) && IsSessionBlockedError(error))
        {
            HandleBlockedGeneration(hostIndex, ToString(operation));
        } else if (IsDeviceBrokenError(error)) {
            Oracle.OnDDiskBroken(hostIndex);
        } else {
            Oracle.OnRequestFailed(hostIndex, operation, TInstant::Now());
        }
    } else {
        Oracle.OnRequestSucceeded(
            hostIndex,
            operation,
            TInstant::Now(),
            executionTime);
    }
}

void TDirectBlockGroup::OnMultiFlushResponse(
    THostIndex pbufferHostIndex,
    THostIndex ddiskHostIndex,
    TDuration executionTime,
    const TVector<NProto::TError>& errors)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    const auto now = TInstant::Now();

    const bool hasError = AnyOf(
        errors,
        [](const NProto::TError& error)
        {   //
            return HasError(error);
        });
    const bool cancelled = AllOf(
        errors,
        [](const NProto::TError& error)
        {   //
            return IsCanNotAcquireDataError(error);
        });

    if (cancelled) {
        if (pbufferHostIndex == ddiskHostIndex) {
            Oracle.OnRequestCancelled(pbufferHostIndex, EOperation::Flush, now);
        } else {
            Oracle.OnRequestCancelled(
                ddiskHostIndex,
                EOperation::FlushCrossNode,
                now);
            Oracle.OnRequestCancelled(
                pbufferHostIndex,
                EOperation::FlushCrossNode,
                now);
        }
        return;
    }

    if (hasError) {
        if (pbufferHostIndex == ddiskHostIndex) {
            Oracle.OnRequestFailed(pbufferHostIndex, EOperation::Flush, now);
        } else {
            // Count error only for ddiskHostIndex due-to pull model
            Oracle.OnRequestFailed(
                ddiskHostIndex,
                EOperation::FlushCrossNode,
                now);
            Oracle.OnRequestCancelled(
                pbufferHostIndex,
                EOperation::FlushCrossNode,
                now);
        }
        return;
    }

    // OK
    if (pbufferHostIndex == ddiskHostIndex) {
        Oracle.OnRequestSucceeded(
            pbufferHostIndex,
            EOperation::Flush,
            now,
            executionTime);
    } else {
        Oracle.OnRequestSucceeded(
            ddiskHostIndex,
            EOperation::FlushCrossNode,
            now,
            executionTime);
        Oracle.OnRequestSucceeded(
            pbufferHostIndex,
            EOperation::FlushCrossNode,
            now,
            executionTime);
    }
}

void TDirectBlockGroup::Thinking()
{
    Oracle.Think(TInstant::Now());
}

void TDirectBlockGroup::ScheduleOracleThinking()
{
    const auto delay = TDuration::MilliSeconds(
        StorageConfig->GetOracleConfig().GetThinkingInterval());

    Schedule(
        delay ? delay : DefaultOracleThinkInterval,
        [weakSelf = weak_from_this()]()
        {
            if (auto self = weakSelf.lock()) {
                self->Thinking();
                self->ScheduleOracleThinking();
            }
        });
}

void TDirectBlockGroup::HandleBlockedGeneration(
    THostIndex hostIndex,
    TStringBuf context)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    if (BlockedGenerationDetected) {
        return;
    }
    BlockedGenerationDetected = true;

    Connections.GetDDisk(hostIndex).SessionState = EDDiskSessionState::Broken;
    const TString reason =
        TStringBuilder() << "dbg:" << DirectBlockGroupIndex << " "
                         << PrintHostAndNode(hostIndex)
                         << " DDisk returned BLOCKED (stale tablet generation) "
                         << context;

    LOG_ERROR(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s SUICIDE: %s",
        LogTitle.GetWithTime().c_str(),
        reason.c_str());

    // No retry/reconnect: signal the actor to suicide.
    Service->StopTablet(reason);

    // Nothing reconnects anymore, so the waiters of pending connects, whose
    // results may never come, are released.
    Connections.AbandonPendingConnects(
        MakeError(E_REJECTED, TString(TabletGenerationBlockedErrorMessage)));
}

TDBGDumpResponse TDirectBlockGroup::DoDebugPrintDirtyMap() const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    TStringBuilder sb;
    sb << "DBG[" << DirectBlockGroupIndex << "]\n";

    for (const auto& conn: Connections.GetDDisks()) {
        sb << " " << conn.DebugPrint() << "\n";
    }
    for (const auto& conn: Connections.GetPBuffers()) {
        sb << " " << conn.DebugPrint() << "\n";
    }

    sb << Oracle.Dump();

    TDBGDumpResponse result;
    result.DirectBlockGroupIndex = DirectBlockGroupIndex;
    result.Dump = std::move(sb);
    result.Dumps.reserve(VChunks.size());
    for (const auto& weakVChunk: VChunks) {
        if (auto vChunk = weakVChunk.lock()) {
            result.Dumps.push_back(
                {.VChunkConfig = vChunk->GetConfig(),
                 .Dump = vChunk->DebugPrintDirtyMap()});
        }
    }
    return result;
}

THostMask TDirectBlockGroup::GetBalancingAllowedHosts() const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    auto allowedForBalancing = THostMask::MakeEmpty();
    for (THostIndex host = 0; host < GetHostCount(); ++host) {
        if (!Connections.IsSlotDead(host) &&
            Oracle.GetHostState(host) == EHostState::Online)
        {
            allowedForBalancing.Set(host);
        }
    }
    return allowedForBalancing;
}

std::array<size_t, MaxHostCount> TDirectBlockGroup::CountDDisksByHost(
    EDDiskBalanceStrategy strategy,
    THostMask allowedForBalancing) const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    std::array<size_t, MaxHostCount> ddiskCountByHost{};
    for (const auto& weakVChunk: VChunks) {
        auto vChunk = weakVChunk.lock();
        if (!vChunk || !MatchesBalanceStrategy(*vChunk, strategy)) {
            continue;
        }

        const auto& config = vChunk->GetConfig();
        for (THostIndex host: config.GetEnabledDDisks()) {
            if (allowedForBalancing.Get(host)) {
                ++ddiskCountByHost[host];
            }
        }

        if (const auto* pending =
                PendingDDiskAllocations.FindPtr(config.GetVChunkIndex());
            pending && !config.GetDisabledHosts().Get(*pending) &&
            allowedForBalancing.Get(*pending))
        {
            ++ddiskCountByHost[*pending];
        }
    }
    return ddiskCountByHost;
}

bool TDirectBlockGroup::IsBalancingAllowed(
    const TVChunk& vChunk,
    EDDiskBalanceStrategy strategy) const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    return MatchesBalanceStrategy(vChunk, strategy) &&
           !PendingDDiskAllocations.contains(
               vChunk.GetConfig().GetVChunkIndex());
}

void TDirectBlockGroup::DoBalanceDDisks(EDDiskBalanceStrategy strategy)
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());
    const auto allowedForBalancing = GetBalancingAllowedHosts();

    LOG_INFO(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s DDisk balancing requested: %s",
        LogTitle.GetWithTime().c_str(),
        ToString(strategy).c_str());

    const auto ddiskCountByHost =
        CountDDisksByHost(strategy, allowedForBalancing);

    THashMap<ui32, TVChunkPtr> vChunksById;
    TVector<const TVChunkConfig*> balanceVChunks;
    for (const auto& weakVChunk: VChunks) {
        auto vChunk = weakVChunk.lock();
        if (!vChunk || !IsBalancingAllowed(*vChunk, strategy)) {
            continue;
        }
        const auto& config = vChunk->GetConfig();
        const ui32 vChunkId = config.GetVChunkIndex();
        balanceVChunks.push_back(&config);
        vChunksById.emplace(vChunkId, std::move(vChunk));
    }

    for (
        const auto& request:
        PlanDDiskBalance(balanceVChunks, allowedForBalancing, ddiskCountByHost))
    {
        vChunksById.at(request.VChunkId)
            ->BalanceDDisks(request.SourceHost, request.TargetHost);
    }
}

TDbgSnapshot TDirectBlockGroup::DoBuildMonSnapshot(
    EDbgMonSnapshotDetail detail) const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    const auto allowedForBalancing = GetBalancingAllowedHosts();
    const auto configuredImbalance = CalculateDDiskImbalance(
        CountDDisksByHost(
            EDDiskBalanceStrategy::Configured,
            allowedForBalancing),
        allowedForBalancing);
    const auto touchedImbalance = CalculateDDiskImbalance(
        CountDDisksByHost(EDDiskBalanceStrategy::Touched, allowedForBalancing),
        allowedForBalancing);

    TVector<TConnectionSnapshot> connections;
    connections.reserve(Connections.GetSlotCount());
    for (size_t host = 0; host < Connections.GetSlotCount(); ++host) {
        connections.push_back(MakeConnectionSnapshot(host));
    }

    auto hostsStat = Oracle.BuildHostStats(TInstant::Now());
    // Only the DBG detail page has the remove buttons.
    if (detail == EDbgMonSnapshotDetail::Full) {
        for (auto& host: hostsStat) {
            host.RemoveRejectReason = ValidateRemoveHost(host.Index);
            host.CanBeRemoved = host.RemoveRejectReason.empty();
        }
    }
    TDirtyMapStats dirtyMapStats;
    TCountAndSize pBuffersUsage;
    THashMap<ui32, THostMask> freshDDisks;
    TVector<TDbgVChunkSnapshot> vChunks;
    const bool collectVChunkStats = detail == EDbgMonSnapshotDetail::Full;
    if (collectVChunkStats) {
        vChunks.reserve(VChunks.size());
    }

    for (const auto& weakVChunk: VChunks) {
        if (auto vChunk = weakVChunk.lock()) {
            THostMask fresh;
            ui64 freshBytes = 0;
            ui64 rottenBytes = 0;
            ui64 pBufferBytes = 0;
            for (THostIndex host = 0; host < GetHostCount(); ++host) {
                const auto hostStats = vChunk->GetDirtyMapHostStats(host);
                hostsStat[host].DirtyMapStats.Aggregate(hostStats);
                pBuffersUsage += hostStats.PBuffersUsage;
                if (collectVChunkStats) {
                    freshBytes += hostStats.FreshTotalBytes;
                    rottenBytes += hostStats.RottenTotalBytes;
                    pBufferBytes += hostStats.PBuffersUsage.Size;
                }
                if (hostStats.FreshTotalBytes != 0 ||
                    hostStats.RottenTotalBytes != 0)
                {
                    fresh.Set(host);
                }
            }
            const auto& config = vChunk->GetConfig();
            if (collectVChunkStats) {
                vChunks.push_back(TDbgVChunkSnapshot{
                    .Config = config,
                    .Touched = vChunk->IsTouched(),
                    .FreshBytes = freshBytes,
                    .RottenBytes = rottenBytes,
                    .PBufferBytes = pBufferBytes,
                });
            }
            if (!fresh.Empty()) {
                freshDDisks.emplace(config.GetVChunkIndex(), fresh);
            }
            dirtyMapStats.Aggregate(vChunk->GetDirtyMapStats());
        }
    }

    return {
        .Index = DirectBlockGroupIndex,
        .VChunks = std::move(vChunks),
        .Hosts = std::move(hostsStat),
        .Connections = std::move(connections),
        .ConfiguredDDiskImbalance = configuredImbalance,
        .TouchedDDiskImbalance = touchedImbalance,
        .FreshDDisks = std::move(freshDDisks),
        .MemoryStats = ArenaAllocatorPool->GetMemoryStats(),
        .DetailedMemoryStats = ArenaAllocatorPool->GetDetailedStat(),
        .DirtyMapStats = dirtyMapStats,
        .PBuffersUsage = pBuffersUsage,
        .LatencyHistoryCapacity = Oracle.GetLatencyHistoryCapacity(),
    };
}

TVChunkStatsGatherResult TDirectBlockGroup::DoGatherVChunkStats(
    EVChunkStatsDetail detail) const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());

    TVChunkStatsGatherResult result;
    result.DbgIndex = DirectBlockGroupIndex;
    if (detail == EVChunkStatsDetail::PerVChunk) {
        result.PerVChunk.reserve(VChunks.size());
    }
    for (const auto& weakVChunk: VChunks) {
        auto vChunk = weakVChunk.lock();
        if (!vChunk) {
            continue;
        }
        const TVChunkStats& stats = vChunk->GetStats();
        result.Total.Accumulate(stats);
        if (detail == EVChunkStatsDetail::PerVChunk) {
            result.PerVChunk.push_back(TVChunkStatsSnapshot{
                .VChunkIndex = vChunk->GetConfig().GetVChunkIndex(),
                .DbgIndex = DirectBlockGroupIndex,
                .Stats = stats,
            });
        }
    }
    return result;
}

TConnectionSnapshot TDirectBlockGroup::MakeConnectionSnapshot(
    size_t hostIndex) const
{
    Y_ABORT_UNLESS(ExecutorThreadChecker.Check());
    Y_ABORT_UNLESS(Connections.GetSlotCount() == Connections.GetSlotCount());

    const auto& ddisk = Connections.GetDDisk(hostIndex);
    const auto& pbuffer = Connections.GetPBuffer(hostIndex);

    return {
        .HostIndex = static_cast<THostIndex>(hostIndex),
        .DDiskId = ddisk.HostConnection.DDiskId,
        .PBufferId = pbuffer.HostConnection.DDiskId,
        .DDiskSession = ToString(ddisk.SessionState),
        .DDiskConnected = ddisk.IsConnected(),
        .PBufferConnected = pbuffer.IsConnected(),
    };
}

TString TDirectBlockGroup::PrintHostAndNode(THostIndex host) const
{
    return PrintHostAndNodeId(host, GetNodeId(host));
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
