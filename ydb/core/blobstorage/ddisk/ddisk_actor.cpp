#include "ddisk_actor.h"
#include "direct_io_op.h"
#include "write_persistent_buffers_request_actor.h"

#include <ydb/core/base/counters.h>
#include <ydb/core/blobstorage/base/common_latency_hist_bounds.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/util/stlog.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_DDISK

namespace NKikimr::NDDisk {

namespace {
    const TVector<double> WriteBatchSizeBounds = {
        1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 16, 24, 32, 40, 48, 64, 128
    };

    const TVector<double> NvmeLatencyHistBoundsMs = {
        0.01, 0.02, 0.03, 0.04, 0.05,                   // 10th us
        0.1, 0.25, 0.5, 0.75,                           // 100th us
        1, 2, 4, 8, 32, 128,                            // ms
        1'024,                                          // s
        65'536                                          // minutes
    };

    const TVector<double> RequestSizeBoundsKiB = {
        4, 8, 16, 32, 64, 128, 256, 512,                // KiB
        1024, 2048, 4096,                               // MiB
        1048576,                                        // GiB
    };

} // anonymous

    TDDiskActor::TDDiskActor(TVDiskConfig::TBaseInfo&& baseInfo, TIntrusivePtr<TBlobStorageGroupInfo> info,
            TPersistentBufferFormat&& pbFormat, TDDiskConfig&& ddiskConfig,
            TIntrusivePtr<NMonitoring::TDynamicCounters> counters, const std::vector<ui32>& initPersistentBufferChunks,
            ui64 persistentBufferUniqueId, TIntrusivePtr<TPDiskParams> pDiskParams, NPDisk::TDiskFormatPtr diskFormat,
            TFileHandle&& diskFd)
        : TDDiskActor(std::move(baseInfo), std::move(info), std::move(pbFormat), std::move(ddiskConfig), counters, true)
    {
        PersistentBufferUniqueId = persistentBufferUniqueId;
        PDiskParams = pDiskParams;
        DiskFormat = std::move(diskFormat);
        DiskFd = std::move(diskFd);
        InitPersistentBuffer();
        for (auto idx : initPersistentBufferChunks) {
            auto [it, inserted] = PersistentBufferSectorsChecksum.insert({idx, {}});
            it->second.resize(SectorInChunk);
            if (!inserted) {
                YDB_LOG_ERROR("TDDiskActor::TDDiskActor persistent buffer has duplicated chunk index in log",
                    {"marker", "BSDD10"},
                    {"DDiskId", DDiskId},
                    {"PDiskActorId", BaseInfo.PDiskActorID},
                    {"chunkIdx", idx});
                continue;
            }
            PersistentBufferSpaceAllocator.AddNewChunk(idx);
            ++*Counters.Chunks.ChunksOwned;
        }
    }

    TDDiskActor::TDDiskActor(TVDiskConfig::TBaseInfo&& baseInfo, TIntrusivePtr<TBlobStorageGroupInfo> info,
            TPersistentBufferFormat&& pbFormat, TDDiskConfig&& ddiskConfig,
            TIntrusivePtr<NMonitoring::TDynamicCounters> counters, bool isPersistentBufferActor)
        : BaseInfo(std::move(baseInfo))
        , Config(std::move(ddiskConfig))
        , Info(std::move(info))
        , CountersParent(std::move(counters))
        , CountersBase(GetServiceCounters(CountersParent, "ddisks"))
        , IsPersistentBufferActor(isPersistentBufferActor)
        , SegmentManager(DDiskInstanceGuid)
        , PersistentBufferFormat(std::move(pbFormat))
    {
        if (IsPersistentBufferActor) {
            SetActivityType(NKikimrServices::TActivity::BS_PERSISTENT_BUFFER);
        } else {
            SetActivityType(NKikimrServices::TActivity::BS_DDISK);
        }

        StartedAt = TInstant::Now();
        TVector<double> latencyHistBounds;
        if (BaseInfo.DeviceType == NPDisk::DEVICE_TYPE_NVME || BaseInfo.DeviceType == NPDisk::DEVICE_TYPE_SSD) {
            latencyHistBounds = NvmeLatencyHistBoundsMs;
        } else {
            latencyHistBounds = GetCommonLatencyHistBounds(BaseInfo.DeviceType);
        }

        CountersChain.emplace_back("ddiskPool", BaseInfo.StoragePoolName);
        CountersChain.emplace_back("group", Sprintf("%09" PRIu32, Info->GroupID));
        CountersChain.emplace_back("orderNumber", Sprintf("%02" PRIu32, Info->GetOrderNumber(BaseInfo.VDiskIdShort)));
        CountersChain.emplace_back("pdisk", Sprintf("%09" PRIu32, BaseInfo.PDiskId));
        CountersChain.emplace_back("media", to_lower(NPDisk::DeviceTypeStr(BaseInfo.DeviceType, true)));

        counters = CountersBase;
        for (const auto& [name, value] : CountersChain) {
            counters = counters->GetSubgroup(name, value);
        }

        auto cInterface = counters->GetSubgroup("subsystem", "interface");

#define XX(NAME) auto cInterface##NAME = cInterface->GetSubgroup("operation", #NAME);
        LIST_COUNTERS_INTERFACE_OPS(XX)
#undef XX

        auto cRecoveryLog = counters->GetSubgroup("subsystem", "recovery_log");

        auto cChunks = counters->GetSubgroup("subsystem", "chunks");

        auto cDirectIO = counters->GetSubgroup("subsystem", "direct_io");
        auto cDirectIOWrite = cDirectIO->GetSubgroup("operation", "Write");
        auto cDirectIORead = cDirectIO->GetSubgroup("operation", "Read");

        auto cPersistentBuffer = counters->GetSubgroup("subsystem", "persistent_buffer");

#define COUNTER(GROUP, NAME, DERIV) .NAME = c##GROUP->GetCounter(#NAME, DERIV),
#define HISTOGRAM(GROUP, NAME, BUCKETS) .NAME = c##GROUP->GetHistogram(#NAME, NMonitoring::ExplicitHistogram(BUCKETS)),
#define COUNTER_VALUE(GROUP, NAME, DERIV) c##GROUP->GetCounter(#NAME, DERIV)
#define HISTOGRAM_VALUE(GROUP, NAME, BUCKETS) c##GROUP->GetHistogram(#NAME, NMonitoring::ExplicitHistogram(BUCKETS))

        Counters = TCounters{
            .Interface = {
#define XX(OP) \
                .OP = [&] { \
                    TInterfaceOpCounters c; \
                    c.Requests = COUNTER_VALUE(Interface##OP, Requests, true); \
                    c.RequestsInFlight = COUNTER_VALUE(Interface##OP, RequestsInFlight, false); \
                    c.ReplyOk = COUNTER_VALUE(Interface##OP, ReplyOk, true); \
                    c.ReplyErr = COUNTER_VALUE(Interface##OP, ReplyErr, true); \
                    c.Bytes = COUNTER_VALUE(Interface##OP, Bytes, true); \
                    c.BytesInFlight = COUNTER_VALUE(Interface##OP, BytesInFlight, false); \
                    c.RequestSizeKiB = HISTOGRAM_VALUE(Interface##OP, RequestSizeKiB, RequestSizeBoundsKiB); \
                    c.ResponseTime = HISTOGRAM_VALUE(Interface##OP, ResponseTime, latencyHistBounds); \
                    return c; \
                }(),
                LIST_COUNTERS_INTERFACE_OPS(XX)
#undef XX
            },
            .RecoveryLog = {
                COUNTER(RecoveryLog, ReadLogChunks, false)
                COUNTER(RecoveryLog, LogRecordsProcessed, false)
                COUNTER(RecoveryLog, LogRecordsApplied, false)
                COUNTER(RecoveryLog, LogRecordsWritten, false)
                COUNTER(RecoveryLog, NumChunkMapSnapshots, false)
                COUNTER(RecoveryLog, NumChunkMapIncrements, false)
                COUNTER(RecoveryLog, CutLogMessages, false)
            },
            .Chunks = {
                COUNTER(Chunks, ChunksOwned, false)
            },
            .DirectIO = {
#define XX(OP) \
                .OP = { \
                    COUNTER(DirectIO##OP, Requests, true) \
                    COUNTER(DirectIO##OP, RequestsInFlight, false) \
                    COUNTER(DirectIO##OP, Bytes, true) \
                    COUNTER(DirectIO##OP, BytesInFlight, false) \
                    HISTOGRAM(DirectIO##OP, RequestSizeKiB, RequestSizeBoundsKiB) \
                    HISTOGRAM(DirectIO##OP, ResponseTime, latencyHistBounds) \
                },
                XX(Write)
                XX(Read)
#undef XX

                COUNTER(DirectIO, ShortReads, true)
                COUNTER(DirectIO, ShortWrites, true)

                COUNTER(DirectIO, RegularUringCount, false)
                COUNTER(DirectIO, FallbackUringCount, false)
                COUNTER(DirectIO, FallbackPDiskCount, false)

                COUNTER(DirectIO, QueueSize, false)
                COUNTER(DirectIO, RunningCount, false)
                HISTOGRAM(DirectIO, QueueTime, latencyHistBounds)
            },
#if defined(__linux__)
            .UringCounters = {
                COUNTER(DirectIO, CompletionThreadCPU, true)
                COUNTER(DirectIO, CompletionThreadBusyTimeNs, true)
            },
#endif
            .PersistentBuffer = {
                COUNTER(PersistentBuffer, AllocatedChunks, false)
                COUNTER(PersistentBuffer, TotalBytes, false)
                COUNTER(PersistentBuffer, PendingEventsQueueSize, false)
                COUNTER(PersistentBuffer, InMemoryCacheSize, false)
                HISTOGRAM(PersistentBuffer, WriteBatchSize, WriteBatchSizeBounds)
            },
        };

#undef COUNTER_VALUE
#undef HISTOGRAM_VALUE

        DDiskId = TStringBuilder() << '[' << BaseInfo.PDiskActorID.NodeId() << ':' << BaseInfo.PDiskId
            << ':' << BaseInfo.VDiskSlotId << ']';

        DdiskIoOpPool.Resize(IoOpPoolCapacity);
        PersistentBufferPartIoOpPool.Resize(IoOpPoolCapacity);
        InternalSyncWriteOpPool.Resize(IoOpPoolCapacity);
    }

    TDDiskActor::~TDDiskActor() {
        [[maybe_unused]] constexpr size_t CompleteTypeGuard = sizeof(TDirectIoOpBase);
    }

    void TDDiskActor::Bootstrap() {
        FillPool(DdiskIoOpPool);
        FillPool(PersistentBufferPartIoOpPool);
        FillPool(InternalSyncWriteOpPool);

        YDB_LOG_DEBUG("TDDiskActor::Bootstrap",
            {"marker", "BSDD09"},
            {"DDiskId", DDiskId});
        if (IsPersistentBufferActor) {
            InitUring();
            Become(&TThis::StateFuncPersistentBuffer);
            WritePersistentBuffersActor = Register(new TWritePersistentBuffersRequestActor(SelfId()));
            CollectPbStatsSnapshot();
            StartRestorePersistentBuffer();
        } else {
            Become(&TThis::StateFuncDDisk);
            RegisterMonPage();
            InitPDiskInterface();
        }
    }

    void TDDiskActor::Handle(TEvents::TEvUndelivered::TPtr ev) {
        auto sourceType = ev->Get()->SourceType;
        if (sourceType == TEv::EvRead || sourceType == TEv::EvReadPersistentBuffer) {
            SyncReadCookiesInFlight.erase(ev->Cookie);
            std::vector<TSegmentManager::TSegment> segments;
            ui64 syncId = SegmentManager.GetSync(ev->Cookie);
            SegmentManager.PopRequest(ev->Cookie, &segments);

            auto it = SyncsInFlight.find(syncId);
            if (it == SyncsInFlight.end()) {
                return;
            }
            auto& sync = it->second;

            if (ev->Cookie < sync.FirstRequestId || ev->Cookie >= sync.FirstRequestId + sync.Requests.size()) {
                YDB_LOG_ERROR("TDDiskActor::Handle(TEvUndelivered) request cookie out of range",
                    {"marker", "BSDD23"},
                    {"DDiskId", DDiskId},
                    {"cookie", ev->Cookie},
                    {"syncId", syncId},
                    {"firstRequestId", sync.FirstRequestId},
                    {"requestsCount", sync.Requests.size()},
                    {"sourceType", sourceType});
                return;
            }
            auto& request = sync.Requests[ev->Cookie - sync.FirstRequestId];

            request.Status = NKikimrBlobStorage::NDDisk::TReplyStatus::ERROR;
            request.ErrorReason << "[" << request.Selector.OffsetInBytes << ';'
                << request.Selector.OffsetInBytes + request.Selector.Size
                << "] failed to read; reason: read event undelivered";
            sync.ErrorReason << "[request_idx=" << ev->Cookie - sync.FirstRequestId << "] failed to read; ";
            if (--sync.RequestsInFlight == 0) {
                ReplySync(it);
            }
            return;
        }
    }

    STFUNC(TDDiskActor::StateFuncDDisk) {
        auto handleQuery = [&](auto& ev) {
            if (CanHandleQuery(ev)) {
                Handle(ev);
            }
        };

        STRICT_STFUNC_BODY(
            case TEvents::TSystem::Gone:
                if (ev->Sender == PersistentBufferActorId) {
                    PersistentBufferActorId = {};
                }
                break;
            hFunc(TEvConnect, handleQuery)
            hFunc(TEvDisconnect, handleQuery)
            hFunc(TEvWrite, handleQuery)
            hFunc(TEvRead, handleQuery)
            hFunc(TEvSync, handleQuery)
            hFunc(TEvDeleteTabletChunks, handleQuery)
            hFunc(TEvPrivate::TEvIssuePersistentBufferChunkAllocation, Handle)
            hFunc(TEvPrivate::TEvDeallocatePersistentBufferChunk, Handle)

            hFunc(TEvents::TEvUndelivered, Handle)

            hFunc(TEvReadResult, Handle)
            hFunc(TEvPrivate::TEvInternalSyncWriteResult, Handle)

            hFunc(NPDisk::TEvYardInitResult, Handle)
            hFunc(NPDisk::TEvReadLogResult, Handle)
            cFunc(TEvPrivate::EvHandleSingleQuery, HandleSingleQuery)
            hFunc(NPDisk::TEvChunkReserveResult, Handle)
            hFunc(NPDisk::TEvLogResult, Handle)
            hFunc(TEvPrivate::TEvHandleEventForChunk, Handle)
            hFunc(NPDisk::TEvCutLog, Handle)
            hFunc(TEvReadPersistentBufferResult, Handle)
            hFunc(NPDisk::TEvChunkWriteRawResult, Handle)
            hFunc(NPDisk::TEvChunkReadRawResult, Handle)
#if defined(__linux__)
            hFunc(TEvPrivate::TEvShortIO, HandleShortIO)
#endif

            hFunc(NPDisk::TEvCheckSpaceResult, Handle);

            IgnoreFunc(NNodeWhiteboard::TEvWhiteboard::TEvVDiskStateUpdate)

            hFunc(NMon::TEvHttpInfo, Handle)

            hFunc(TEvents::TEvWakeup, HandleWakeup);
            cFunc(TEvents::TSystem::Poison, PassAway)
        )
    }

    STFUNC(TDDiskActor::StateFuncPersistentBuffer) {
        STRICT_STFUNC_BODY(
            hFunc(TEvConnect, Handle)
            hFunc(TEvDisconnect, Handle)
            hFunc(TEvWritePersistentBuffer, Handle)
            hFunc(TEvReadPersistentBuffer, Handle)
            hFunc(TEvErasePersistentBuffer, Handle)
            hFunc(TEvBatchErasePersistentBuffer, Handle)
            hFunc(TEvListPersistentBuffer, Handle)
            hFunc(TEvGetPersistentBufferInfo, Handle)

            hFunc(TEvPrivate::TEvReadPersistentBufferPart, Handle)
            hFunc(TEvPrivate::TEvWritePersistentBufferPart, Handle)

            hFunc(TEvents::TEvUndelivered, Handle)

            hFunc(TEvPrivate::TEvHandlePersistentBufferEventForChunk, Handle)
            hFunc(TEvPrivate::TEvDeallocatePersistentBufferChunkResult, Handle)

            hFunc(NPDisk::TEvChunkWriteRawResult, Handle)
            hFunc(NPDisk::TEvChunkReadRawResult, Handle)
#if defined(__linux__)
            hFunc(TEvPrivate::TEvShortIO, HandleShortIO)
#endif

            hFunc(NPDisk::TEvCheckSpaceResult, Handle);

            IgnoreFunc(NNodeWhiteboard::TEvWhiteboard::TEvVDiskStateUpdate)

            hFunc(TEvents::TEvWakeup, HandleWakeup);
            cFunc(TEvents::TSystem::Poison, PassAway)

            case TEvReadThenWritePersistentBuffers::EventType:
            case TEvWritePersistentBuffers::EventType: {
                Y_ABORT_UNLESS(WritePersistentBuffersActor);
                TActivationContext::Forward(ev, WritePersistentBuffersActor);
                break;
            }
        )
    }

    STFUNC(TDDiskActor::StateFuncTerminate) {
        // Mirrors VDisk's PDISK_TERMINATE_STATE_FUNC_DEF: remember a stopped child and wait for poison.
        // Reaching this state means PDisk's session for our owner is gone (INVALID_ROUND etc).
        // The owning environment (warden in production, test scaffolding in tests) is expected
        // to send TEvPoison and start a replacement DDisk actor with a fresh OwnerRound.
        switch (ev->GetTypeRewrite()) {
            case TEvents::TSystem::Gone:
                if (ev->Sender == PersistentBufferActorId) {
                    PersistentBufferActorId = {};
                }
                break;
            cFunc(TEvents::TSystem::Poison, PassAway)
            default:
                break;
        }
    }

    bool TDDiskActor::CheckPDiskReply(NKikimrProto::EReplyStatus status,
            const TString& errorReason, TStringBuf source) {
        switch (status) {
        case NKikimrProto::OK:
            return true;
        case NKikimrProto::ERROR:
        case NKikimrProto::INVALID_OWNER:
        case NKikimrProto::INVALID_ROUND:
        case NKikimrProto::CORRUPTED:
        case NKikimrProto::OUT_OF_SPACE:
            YDB_LOG_NOTICE("TDDiskActor: PDisk session lost, switching to terminate state",
                {"marker", "BSDD44"},
                {"DDiskId", DDiskId},
                {"source", source},
                {"status", NKikimrProto::EReplyStatus_Name(status)},
                {"errorReason", errorReason});
            Become(&TThis::StateFuncTerminate);
            return false;
        default:
            Y_ABORT("Unexpected PDisk status %s in %.*s: %s",
                NKikimrProto::EReplyStatus_Name(status).c_str(),
                static_cast<int>(source.size()), source.data(), errorReason.c_str());
        }
    }

    void TDDiskActor::PassAway() {
        if (IsPersistentBufferActor) {
            Send(WritePersistentBuffersActor, new NActors::TEvents::TEvPoison());
        } else if (PersistentBufferActorId) {
            Send(PersistentBufferActorId, new TEvents::TEvPoison());
            Become(&TThis::StateWaitForPersistentBuffer);
            return;
        }
        FinishShutdown();
    }

    STFUNC(TDDiskActor::StateWaitForPersistentBuffer) {
        if (ev->GetTypeRewrite() == TEvents::TSystem::Gone && ev->Sender == PersistentBufferActorId) {
            FinishShutdown();
            return;
        }

        // The actor stays alive only to drain its child. Give tracked requests
        // the same delivery outcome as after the actor has been unregistered.
        if (auto reply = IEventHandle::ForwardOnNondelivery(
                std::move(ev), TEvents::TEvUndelivered::ReasonActorUnknown)) {
            TActivationContext::Send(std::move(reply));
        }
    }

    void TDDiskActor::FailOutstandingReads() {
        using TStatus = NKikimrBlobStorage::NDDisk::TReplyStatus;
        // A sync peer tracks delivery, but once we accept a read it needs
        // an explicit result even if the underlying I/O has not replied.
        auto failQueued = [this](std::queue<TPendingEvent>& queue) {
            while (!queue.empty()) {
                const auto& ev = *queue.front().Ev;
                if (ev.GetTypeRewrite() == TEv::EvRead) {
                    SendReply(ev, std::make_unique<TEvReadResult>(TStatus::ERROR, "DDisk is stopping"));
                } else if (ev.GetTypeRewrite() == TEv::EvReadPersistentBuffer) {
                    SendReply(ev, std::make_unique<TEvReadPersistentBufferResult>(
                        TStatus::ERROR, "PersistentBuffer is stopping"));
                } else if (ev.GetTypeRewrite() == TEv::EvSync) {
                    SendReply(ev, std::make_unique<TEvSyncResult>(TStatus::ERROR, "DDisk is stopping"));
                }
                queue.pop();
            }
        };
        failQueued(PendingQueries);
        failQueued(PendingPersistentBufferEvents);
        for (auto& [_, chunks] : ChunkRefs) {
            for (auto& [index, chunk] : chunks) {
                failQueued(chunk.PendingEventsForChunk);
            }
        }

        if (IsPersistentBufferActor) {
            // Part completions are local messages, possibly still in our
            // mailbox after Stop(). Reply once per reader, not per part.
            for (auto it = PersistentBufferDiskOperationInflight.begin(); it != PersistentBufferDiskOperationInflight.end();) {
                auto& [cookie, op] = *it++;
                if (op.IsRead) {
                    op.Status = TStatus::ERROR;
                    op.ErrorMessage = "PersistentBuffer is stopping";
                    ReplyReadPersistentBuffer(cookie);
                }
            }
        } else {
            // Submitted direct reads reply on the completion thread, which
            // has already joined. Only unsubmitted and fallback reads remain.
            for (auto& [_, pending] : ReadCallbacks) {
                pending.Op->Reply(TActivationContext::ActorSystem(), TStatus::ERROR, "DDisk is stopping");
            }
            while (!DirectIoQueue.empty()) {
                auto& op = DirectIoQueue.front();
                if (op->GetOperationType() == NPDisk::TUringOperationBase::EREAD) {
                    op->Reply(TActivationContext::ActorSystem(), TStatus::ERROR, "DDisk is stopping");
                }
                DirectIoQueue.pop();
            }
        }
    }

    void TDDiskActor::FinishShutdown() {
#if defined(__linux__)
        if (UringRouter) {
            // Stop submits an IO_DRAIN marker and joins the completion thread.
            UringRouter->Stop();
            UringRouter.reset();
        }
#endif
        FailOutstandingReads();

        // A sync accepted before poison may still be waiting for a remote
        // read or a local completion. Its sender already saw delivery.
        using TStatus = NKikimrBlobStorage::NDDisk::TReplyStatus;
        while (!SyncsInFlight.empty()) {
            auto it = SyncsInFlight.begin();
            auto& sync = it->second;
            sync.ErrorReason << "DDisk is stopping";
            for (auto& request : sync.Requests) {
                if (request.Status == TStatus::UNKNOWN) {
                    request.Status = TStatus::ERROR;
                    request.ErrorReason << "DDisk is stopping";
                }
            }
            ReplySync(it);
        }
        CountersBase->RemoveSubgroupChain(CountersChain);
        if (!IsPersistentBufferActor) {
            Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), new TEvents::TEvGone());
        } else if (ParentDDiskId) {
            Send(ParentDDiskId, new TEvents::TEvGone());
        }
        TActorBootstrapped::PassAway();
    }

    IActor *CreateDDiskActor(TVDiskConfig::TBaseInfo&& baseInfo, TIntrusivePtr<TBlobStorageGroupInfo> info,
            TPersistentBufferFormat&& pbFormat, TDDiskConfig&& ddiskConfig,
            TIntrusivePtr<NMonitoring::TDynamicCounters> counters) {
        return new TDDiskActor(std::move(baseInfo), std::move(info), std::move(pbFormat),
            std::move(ddiskConfig), std::move(counters));
    }

} // NKikimr::NDDisk
