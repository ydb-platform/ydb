#include "dsproxy_impl.h"
#include "dsproxy_monactor.h"
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/blobstorage/base/vdisk_sync_common.h>

namespace NKikimr {

    static TMirror3dcPutOptions GetMirror3dcPutOptions() {
        const auto& flags = NKikimr::AppData(TActivationContext::AsActorContext())->FeatureFlags;
        return {
            .EnableRequestMod3x3ForMinLatency = flags.GetEnable3x3RequestsForMirror3DCMinLatencyPut(),
            .Enable3Plus3ForMinLatency = flags.GetEnable3Plus3RequestsForMirror3DCMinLatencyPut(),
        };
    }

    void TBlobStorageGroupProxy::PushRequest(IActor *actor, TInstant deadline) {
        const TActorId actorId = Register(actor);
        if (deadline != TInstant::Max()) {
            ActiveRequests.try_emplace(actorId, DeadlineMap.emplace(deadline, actorId));
        } else {
            ActiveRequests.try_emplace(actorId);
        }
    }

    void TBlobStorageGroupProxy::ScheduleDeadlineCheck() {
        DeadlineChecksStarted = true;
        Schedule(DeadlineCheckInterval, NActors::NewEvent<TEvCheckDeadlines>(++DeadlineCheckGeneration));
    }

    bool TBlobStorageGroupProxy::CanEnterDormant() const {
        return ActiveRequests.empty()
            && InitQueue.empty()
            && PutBatchedBucketQueue.empty()
            && GetBatchedBucketQueue.empty()
            && ResponsivenessTracker.IsEmpty();
    }

    void TBlobStorageGroupProxy::SetDormant(bool isDormant) {
        Y_ABORT_UNLESS(!isDormant || CanEnterDormant());

        if (std::exchange(IsDormant, isDormant) == isDormant) {
            return;
        }

        YDB_LOG_DEBUG_COMP(NKikimrServices::BS_PROXY, "DSProxy dormancy state changed",
            {"group", GroupId},
            {"isDormant", IsDormant});

        if (Mon) {
            Mon->CountDormancyTransition(IsDormant);
            // Reset before the first Put of the new active period can record bytes.
            Mon->ResetThroughput();
        }
        if (MonActor) {
            Send(MonActor, NActors::NewEvent<TEvSetProxyDormant>(IsDormant));
        }
        if (!IsDormant && GroupStatUpdatesStarted) {
            ScheduleUpdateGroupStat();
        }
    }

    void TBlobStorageGroupProxy::HandleRequestActivity() {
        LastRequestActivity = TActivationContext::Monotonic();
        if (IsDormant) {
            SetDormant(false);
        }
        if (!DeadlineChecksStarted) {
            // Ejected proxies start this loop lazily on their first request.
            ScheduleDeadlineCheck();
        }
    }

    void TBlobStorageGroupProxy::Handle(TEvCheckDeadlines::TPtr& ev) {
        if (ev->Get()->Generation != DeadlineCheckGeneration) {
            return;
        }
        DeadlineChecksStarted = false;

        const TInstant now = TActivationContext::Now();
        std::multimap<TInstant, TActorId>::iterator it;
        for (it = DeadlineMap.begin(); it != DeadlineMap.end() && it->first <= now; ++it) {
            TActivationContext::Send(IEventHandle::Create(TEvBlobStorage::EvDeadline, 0, it->second, SelfId(), nullptr, 0));
            auto jt = ActiveRequests.find(it->second);
            Y_ABORT_UNLESS(jt != ActiveRequests.end());
            jt->second = {};
        }
        DeadlineMap.erase(DeadlineMap.begin(), it);

        const i64 dormantTimeoutMinutes = Controls.DormantTimeoutMinutes.Update(now);
        const TMonotonic monotonicNow = TActivationContext::Monotonic();
        const bool dormancyDisabled = dormantTimeoutMinutes == 0 || IsBlobDepotProxy;
        const bool timeoutReached = !dormancyDisabled
            && monotonicNow >= LastRequestActivity + TDuration::Minutes(dormantTimeoutMinutes);

        if (timeoutReached && CanEnterDormant()) {
            SetDormant(true);
        }

        if (!IsDormant) {
            ScheduleDeadlineCheck();
        }
    }

    static bool IsValidReplicationGet(const TEvBlobStorage::TEvGet& get, const TBlobStorageGroupInfo& info) {
        if (!get.ReplicationTarget || !get.ForceGroupGeneration || *get.ReplicationTarget >= info.GetTotalVDisksNum()
                || get.GetHandleClass != NKikimrBlobStorage::AsyncRead || get.MustRestoreFirst || get.IsIndexOnly
                || get.PhantomCheck || get.IsInternal || get.Decommission || get.VerifyKeepFlags || get.TabletId
                || get.AcquireBlockedGeneration || get.ReaderTabletData || get.ForceBlockTabletData) {
            return false;
        }
        if (const auto& replication = get.ReplicationQueues) {
            if (!replication->Queues) {
                return false;
            }
            const ui32 nodeId = TActivationContext::ActorSystem()->NodeId;
            for (const auto& peer : info.GetVDisks()) {
                if (peer.OrderNumber == *get.ReplicationTarget) {
                    continue;
                }
                const auto it = replication->Queues->find(peer.VDiskIdShort);
                if (it == replication->Queues->end() || !it->second || it->second.NodeId() != nodeId) {
                    return false;
                }
            }
        }
        const auto target = info.GetVDiskId(*get.ReplicationTarget);
        ui64 replyBytes = 0;
        for (ui32 i = 0; i < get.QuerySize; ++i) {
            const auto& query = get.Queries[i];
            const auto& id = query.Id;
            if (query.Shift || query.Size || !id || !id.BlobSize() || !id.PartId()
                    || id.PartId() > info.Type.TotalPartCount() || !TErasureType::IsCrcModeValid(id.CrcMode())) {
                return false;
            }
            const ui32 size = info.Type.PartSize(id);
            replyBytes += size;
            if (!size || replyBytes > MaxProtobufSize) {
                return false;
            }
            const ui32 idx = info.GetIdxInSubgroup(target, id.Hash());
            if (idx >= info.Type.BlobSubgroupSize() || !info.Type.PartFits(id.PartId(), idx)) {
                return false;
            }
        }
        return true;
    }

    void TBlobStorageGroupProxy::HandleNormal(TEvBlobStorage::TEvGet::TPtr &ev) {
        const bool replication = ev->Get()->ReplicationTarget.has_value();
        const auto& replicationQueues = ev->Get()->ReplicationQueues;
        if ((replication || replicationQueues) && !IsValidReplicationGet(*ev->Get(), *Info)) {
            ErrorDescription = "invalid replication part request";
            HandleError(ev);
            return;
        }
        if (!replication) {
            for (ui32 i = 0; i < ev->Get()->QuerySize; ++i) {
                const auto& query = ev->Get()->Queries[i];
                if (!query.Id || query.Id.PartId() || query.Shift >= query.Id.BlobSize()) {
                    ErrorDescription = TStringBuilder() << "GET requires a full blob ID and a shift within the blob"
                        << " QueryIndex# " << i << " " << query.ToString();
                    return HandleError(ev);
                }
            }
        }
        if (IsLimitedKeyless && !ev->Get()->PhantomCheck && !replication) {
            ErrorDescription = "Created as LIMITED without keys. It happens when tenant keys are missing on the node.";
            HandleError(ev);
            return;
        }

        if (StopGetBatchingEvent) {
            TActivationContext::Send(StopGetBatchingEvent.Release());
        }
        BatchedGetRequestCount++;

        EnsureMonitoring(true);
        LWTRACK(DSProxyGetHandle, ev->Get()->Orbit);
        EnableWilsonTracing(ev, Mon->GetSamplePPM);

        if (ev->Get()->IsIndexOnly) {
            Mon->EventIndexRestoreGet->Inc();
            PushRequest(CreateBlobStorageGroupIndexRestoreGetRequest(
                TBlobStorageGroupRestoreGetParameters{
                    .Common = {
                        .GroupInfo = Info,
                        .GroupQueues = Sessions->GroupQueues,
                        .Mon = Mon,
                        .Source = ev->Sender,
                        .Cookie = ev->Cookie,
                        .Now = TActivationContext::Monotonic(),
                        .StoragePoolCounters = StoragePoolCounters,
                        .RestartCounter = ev->Get()->RestartCounter,
                        .TraceId = std::move(ev->TraceId),
                        .Event = ev->Get(),
                        .ExecutionRelay = ev->Get()->ExecutionRelay,
                        .ForceGroupGeneration = ev->Get()->ForceGroupGeneration,
                    }
                }),
                ev->Get()->Deadline
            );
        } else {
            TLogoBlobID lastBlobId;
            const ui32 querySize = ev->Get()->QuerySize;
            TArrayHolder<TEvBlobStorage::TEvGet::TQuery> &queries = ev->Get()->Queries;
            ui32 differentBlobCount = 0;
            TQueryResultSizeTracker resultSize;
            resultSize.Init();
            for (ui32 queryIdx = 0; queryIdx < querySize; ++queryIdx) {
                const TEvBlobStorage::TEvGet::TQuery &query = queries[queryIdx];
                if (lastBlobId.IsSameBlob(query.Id) && queryIdx != 0) {
                    continue;
                }
                lastBlobId = query.Id;
                resultSize.AddAllPartsOfLogoBlob(Info->Type, query.Id);
                differentBlobCount++;
            }
            const bool isSmall = !resultSize.IsOverflow() && querySize <= 10000;
            // Keep all parts of a replication batch in one blackboard.
            if (replication && !isSmall) {
                ErrorDescription = "replication part request exceeds single GET limits";
                HandleError(ev);
                return;
            }

            TMaybe<TGroupStat::EKind> kind;
            switch (ev->Get()->GetHandleClass) {
                case NKikimrBlobStorage::FastRead:
                    // do not count async requests and discover requests
                    kind = TGroupStat::EKind::GET_FAST;
                    break;

                default:
                    break;
            }

            if (differentBlobCount == 1 || isSmall) {
                Mon->EventGet->Inc();
                PushRequest(CreateBlobStorageGroupGetRequest(
                    TBlobStorageGroupGetParameters{
                        .Common = {
                            .GroupInfo = Info,
                            .GroupQueues = Sessions->GroupQueues,
                            .Mon = Mon,
                            .Source = ev->Sender,
                            .Cookie = ev->Cookie,
                            .Now = TActivationContext::Monotonic(),
                            .StoragePoolCounters = StoragePoolCounters,
                            .RestartCounter = ev->Get()->RestartCounter,
                            .TraceId = std::move(ev->TraceId),
                            .Event = ev->Get(),
                            .ExecutionRelay = ev->Get()->ExecutionRelay,
                            .LogAccEnabled = ev->Get()->IsVerboseNoDataEnabled || ev->Get()->CollectDebugInfo,
                            .LatencyQueueKind = kind,
                            .ForceGroupGeneration = ev->Get()->ForceGroupGeneration,
                            .EnableStorageRetroTraceGeneration = static_cast<bool>(Controls.EnableStorageRetroTraceGeneration.Update(TActivationContext::Now())),
                            .EnableStorageRetroTraceCollectionSlowRequests = static_cast<bool>(Controls.EnableStorageRetroTraceCollectionSlowRequests.Update(TActivationContext::Now())),
                            .EnableChecksumCalcAndValidationOnDsProxy = static_cast<bool>(Controls.EnableChecksumCalcAndValidationOnDsProxy.Update(TActivationContext::Now())),
                            .ExternalRelevanceWatcher = replicationQueues
                                ? std::optional(replicationQueues->RelevanceWatcher) : std::nullopt,
                        },
                        .NodeLayout = TNodeLayoutInfoPtr(NodeLayoutInfo),
                        .AccelerationParams = GetAccelerationParams(),
                        .LongRequestThreshold = TDuration::MilliSeconds(Controls.LongRequestThresholdMs.Update(TActivationContext::Now())),
                    }),
                    ev->Get()->Deadline
                );
            } else {
                Mon->EventMultiGet->Inc();
                PushRequest(CreateBlobStorageGroupMultiGetRequest(
                    TBlobStorageGroupMultiGetParameters{
                        .Common = {
                            .GroupInfo = Info,
                            .GroupQueues = Sessions->GroupQueues,
                            .Mon = Mon,
                            .Source = ev->Sender,
                            .Cookie = ev->Cookie,
                            .Now = TActivationContext::Monotonic(),
                            .StoragePoolCounters = StoragePoolCounters,
                            .RestartCounter = ev->Get()->RestartCounter,
                            .TraceId = std::move(ev->TraceId),
                            .Event = ev->Get(),
                            .ExecutionRelay = ev->Get()->ExecutionRelay,
                            .LatencyQueueKind = kind,
                            .ForceGroupGeneration = ev->Get()->ForceGroupGeneration,
                        },
                    }),
                    ev->Get()->Deadline
                );
            }
        }
    }

    void TBlobStorageGroupProxy::HandleNormal(TEvBlobStorage::TEvPut::TPtr &ev) {
        if (IsLimitedKeyless && !ev->Get()->AlreadyEncrypted) {
            ErrorDescription = "Created as LIMITED without keys. It happens when tenant keys are missing on the node.";
            HandleError(ev);
            return;
        }
        LWTRACK(DSProxyPutHandle, ev->Get()->Orbit);
        EnsureMonitoring(true);
        const ui64 bytes = ev->Get()->Buffer.size();
        Mon->CountPutEvent(bytes);

        auto replyError = [&](TString errorReason) {
            auto result = NActors::MakeEventUnique<TEvBlobStorage::TEvPutResult>(NKikimrProto::ERROR, ev->Get()->Id, 0, GroupId, 0.f);
            result->ErrorReason = errorReason;
            result->ExecutionRelay = std::move(ev->Get()->ExecutionRelay);
            YDB_LOG_ERROR_COMP(NKikimrServices::BS_PROXY, "HandleNormal",
                {"ev", ev->Get()->Print(false)},
                {"result", result->Print(false)},
                {"marker", "DSP54"});
            Send(ev->Sender, result.release(), 0, ev->Cookie);
        };

        // Make sure blob size is greater than 0
        if (ev->Get()->Id.BlobSize() == 0) {
            TStringStream str;
            str << "Blob size must be greater than 0, LogoBlobId# " << ev->Get()->Id
                << " Group# " << GroupId
                << " Marker# DSP55";
            replyError(str.Str());
            return;
        }

        // Make sure actual data size matches one in the logoblobid.
        if (bytes != ev->Get()->Id.BlobSize()) {
            TStringStream str;
            str << "Actual data size# " << bytes
                << " does not match LogoBlobId# " << ev->Get()->Id
                << " Group# " << GroupId
                << " Marker# DSP53";
            replyError(str.Str());
            return;
        }

        if (StopPutBatchingEvent) {
            TActivationContext::Send(StopPutBatchingEvent.Release());
        }
        BatchedPutRequestCount++;

        Mon->CountThroughput(ev->Get()->HandleClass, bytes);
        EnableWilsonTracing(ev, Mon->PutSamplePPM);

        Y_DEBUG_ABORT_UNLESS(MinHugeBlobInBytes);
        const ui32 partSize = Info->Type.PartSize(ev->Get()->Id);

        TInstant now = TActivationContext::Now();

        if (Controls.EnablePutBatching.Update(now) && partSize < MinHugeBlobInBytes && partSize <= MaxBatchedPutSize &&
                !BatchedPutIds.contains(ev->Get()->Id) &&
                // A restarted cancellable put needs its own watcher when it sends requests to BSQueue.
                !(ev->Get()->RestartCounter && ev->Get()->ExternalRelevanceWatcher)) {
            if (AppData()->FeatureFlags.GetEnablePerPoolHugeBlobSize()) {
                Sessions->EnablePerPoolHugeBlobSize();
            }
            NKikimrBlobStorage::EPutHandleClass handleClass = ev->Get()->HandleClass;
            TEvBlobStorage::TEvPut::ETactic tactic = ev->Get()->Tactic;
            const bool reduceInterpileTraffic = ev->Get()->ReduceInterpileTraffic;
            Y_ABORT_UNLESS(NKikimrBlobStorage::EPutHandleClass_MIN <= handleClass &&
                handleClass <= NKikimrBlobStorage::EPutHandleClass_MAX,
                "incorrect PutHandleClass# %u", static_cast<unsigned>(handleClass));
            Y_ABORT_UNLESS(0 <= tactic && tactic < TEvBlobStorage::TEvPut::TacticCount,
                "incorrect PutTactic# %d", static_cast<int>(tactic));

            TBatchedPutQueue &batchedPuts = BatchedPuts[handleClass][tactic][reduceInterpileTraffic];
            if (batchedPuts.Queue.empty()) {
                PutBatchedBucketQueue.emplace_back(handleClass, tactic, reduceInterpileTraffic);
            }

            if (batchedPuts.Queue.size() == MaxBatchedPutRequests || batchedPuts.Bytes + partSize > MaxBatchedPutSize) {
                *Mon->PutsSentViaPutBatching += batchedPuts.Queue.size();
                ++*Mon->PutBatchesSent;
                ProcessBatchedPutRequests(batchedPuts, handleClass, tactic, reduceInterpileTraffic);
            }

            BatchedPutIds.insert(ev->Get()->Id);
            batchedPuts.Queue.push_back(ev.Release());
            batchedPuts.Bytes += partSize;
        } else {
            TMaybe<TGroupStat::EKind> kind = PutHandleClassToGroupStatKind(ev->Get()->HandleClass);

            PushRequest(CreateBlobStorageGroupPutRequest(
                TBlobStorageGroupPutParameters{
                    .Common = {
                        .GroupInfo = Info,
                        .GroupQueues = Sessions->GroupQueues,
                        .Mon = Mon,
                        .Source = ev->Sender,
                        .Cookie = ev->Cookie,
                        .Now = TActivationContext::Monotonic(),
                        .StoragePoolCounters = StoragePoolCounters,
                        .RestartCounter = ev->Get()->RestartCounter,
                        .TraceId = std::move(ev->TraceId),
                        .Event = ev->Get(),
                        .LatencyQueueKind = kind,
                        .ForceGroupGeneration = ev->Get()->ForceGroupGeneration,
                        .EnableStorageRetroTraceGeneration = static_cast<bool>(Controls.EnableStorageRetroTraceGeneration.Update(now)),
                        .EnableStorageRetroTraceCollectionSlowRequests = static_cast<bool>(Controls.EnableStorageRetroTraceCollectionSlowRequests.Update(now)),
                        .EnableChecksumCalcAndValidationOnDsProxy = static_cast<bool>(Controls.EnableChecksumCalcAndValidationOnDsProxy.Update(now)),
                        .ExternalRelevanceWatcher = ev->Get()->ExternalRelevanceWatcher,
                    },
                    .TimeStatsEnabled = Mon->TimeStats.IsEnabled(),
                    .Stats = PerDiskStats,
                    .Mirror3dcPutOptions = GetMirror3dcPutOptions(),
                    .AccelerationParams = GetAccelerationParams(),
                    .LongRequestThreshold = TDuration::MilliSeconds(Controls.LongRequestThresholdMs.Update(now)),
                    .MaxTimeout = TDuration::Seconds(Controls.MaxPutTimeoutSeconds.Update(now)),
                }),
                ev->Get()->Deadline
            );
        }
    }

    void TBlobStorageGroupProxy::HandleNormal(TEvBlobStorage::TEvCheckIntegrity::TPtr &ev) {
        EnsureMonitoring(true);

        Mon->EventCheckIntegrity->Inc();
        PushRequest(CreateBlobStorageGroupCheckIntegrityRequest(
            TBlobStorageGroupCheckIntegrityParameters{
                .Common = {
                    .GroupInfo = Info,
                    .GroupQueues = Sessions->GroupQueues,
                    .Mon = Mon,
                    .Source = ev->Sender,
                    .Cookie = ev->Cookie,
                    .Now = TActivationContext::Monotonic(),
                    .StoragePoolCounters = StoragePoolCounters,
                    .RestartCounter = ev->Get()->RestartCounter,
                    .TraceId = std::move(ev->TraceId),
                    .Event = ev->Get(),
                    .ExecutionRelay = ev->Get()->ExecutionRelay,
                    .ForceGroupGeneration = ev->Get()->ForceGroupGeneration,
                }
            }),
            ev->Get()->Deadline
        );
    }

    void TBlobStorageGroupProxy::HandleNormal(TEvBlobStorage::TEvBlock::TPtr &ev) {
        EnsureMonitoring(ev->Get()->IsMonitored);
        Mon->EventBlock->Inc();
        PushRequest(CreateBlobStorageGroupBlockRequest(
            TBlobStorageGroupBlockParameters{
                .Common = {
                    .GroupInfo = Info,
                    .GroupQueues = Sessions->GroupQueues,
                    .Mon = Mon,
                    .Source = ev->Sender,
                    .Cookie = ev->Cookie,
                    .Now = TActivationContext::Monotonic(),
                    .StoragePoolCounters = StoragePoolCounters,
                    .RestartCounter = ev->Get()->RestartCounter,
                    .TraceId = std::move(ev->TraceId),
                    .Event = ev->Get(),
                    .ExecutionRelay = ev->Get()->ExecutionRelay,
                    .ForceGroupGeneration = ev->Get()->ForceGroupGeneration,
                }
            }),
            ev->Get()->Deadline
        );
    }

    void TBlobStorageGroupProxy::HandleNormal(TEvBlobStorage::TEvGetBlock::TPtr &ev) {
        EnsureMonitoring(true);
        Mon->EventGetBlock->Inc();
        PushRequest(CreateBlobStorageGroupGetBlockRequest(
            TBlobStorageGroupGetBlockParameters{
                .Common = {
                    .GroupInfo = Info,
                    .GroupQueues = Sessions->GroupQueues,
                    .Mon = Mon,
                    .Source = ev->Sender,
                    .Cookie = ev->Cookie,
                    .Now = TActivationContext::Monotonic(),
                    .StoragePoolCounters = StoragePoolCounters,
                    .RestartCounter = ev->Get()->RestartCounter,
                    .TraceId = std::move(ev->TraceId),
                    .Event = ev->Get(),
                    .ExecutionRelay = ev->Get()->ExecutionRelay,
                    .ForceGroupGeneration = ev->Get()->ForceGroupGeneration,
                }
            }),
            ev->Get()->Deadline
        );
    }

    void TBlobStorageGroupProxy::HandleNormal(TEvBlobStorage::TEvPatch::TPtr &ev) {
        if (IsLimitedKeyless) {
            ErrorDescription = "Created as LIMITED without keys. It happens when tenant keys are missing on the node.";
            HandleError(ev);
            return;
        }
        EnsureMonitoring(true);
        Mon->EventPatch->Inc();
        PushRequest(CreateBlobStorageGroupPatchRequest(
            TBlobStorageGroupPatchParameters{
                .Common = {
                    .GroupInfo = Info,
                    .GroupQueues = Sessions->GroupQueues,
                    .Mon = Mon,
                    .Source = ev->Sender,
                    .Cookie = ev->Cookie,
                    .Now = TActivationContext::Monotonic(),
                    .StoragePoolCounters = StoragePoolCounters,
                    .RestartCounter = ev->Get()->RestartCounter,
                    .TraceId = std::move(ev->TraceId),
                    .Event = ev->Get(),
                    .ExecutionRelay = ev->Get()->ExecutionRelay,
                    .ForceGroupGeneration = ev->Get()->ForceGroupGeneration,
                },
                .UseVPatch = static_cast<bool>(Controls.EnableVPatch.Update(TActivationContext::Now()))
            }),
            ev->Get()->Deadline
        );
    }

    void TBlobStorageGroupProxy::HandleNormal(TEvBlobStorage::TEvDiscover::TPtr &ev) {
        if (IsLimitedKeyless) {
            // Consider adding && ev->Get()->ReadBody
            // to allow !ReadBody discovers (or even make a special discover flag for keyless case)
            ErrorDescription = "Created as LIMITED without keys. It happens when tenant keys are missing on the node.";
            HandleError(ev);
            return;
        }
        EnsureMonitoring(true);
        Mon->EventDiscover->Inc();
        EnableWilsonTracing(ev, Mon->DiscoverSamplePPM);
        TErasureType::EErasureSpecies erasure = Info->Type.GetErasure();
        auto&& callback = erasure == TBlobStorageGroupType::ErasureMirror3dc
            ? CreateBlobStorageGroupMirror3dcDiscoverRequest
            : erasure == TBlobStorageGroupType::ErasureMirror3of4
            ? CreateBlobStorageGroupMirror3of4DiscoverRequest
            : CreateBlobStorageGroupDiscoverRequest;
        PushRequest(callback(
            TBlobStorageGroupDiscoverParameters{
                .Common = {
                    .GroupInfo = Info,
                    .GroupQueues = Sessions->GroupQueues,
                    .Mon = Mon,
                    .Source = ev->Sender,
                    .Cookie = ev->Cookie,
                    .Now = TActivationContext::Monotonic(),
                    .StoragePoolCounters = StoragePoolCounters,
                    .RestartCounter = ev->Get()->RestartCounter,
                    .TraceId = std::move(ev->TraceId),
                    .Event = ev->Get(),
                    .ExecutionRelay = ev->Get()->ExecutionRelay,
                    .LogAccEnabled = (erasure != TBlobStorageGroupType::ErasureMirror3dc) &&
                            (erasure != TBlobStorageGroupType::ErasureMirror3of4),
                    .ForceGroupGeneration = ev->Get()->ForceGroupGeneration,
                }
            }),
            ev->Get()->Deadline
        );
    }

    void TBlobStorageGroupProxy::HandleNormal(TEvBlobStorage::TEvRange::TPtr &ev) {
        const auto& msg = *ev->Get();
        if (msg.From.TabletID() != msg.TabletId || msg.To.TabletID() != msg.TabletId) {
            ErrorDescription = TStringBuilder() << "Range endpoints must belong to tablet " << msg.TabletId
                << " From# " << msg.From << " To# " << msg.To;
            return HandleError(ev);
        }
        if (IsLimitedKeyless) {
            ErrorDescription = "Created as LIMITED without keys. It happens when tenant keys are missing on the node.";
            HandleError(ev);
            return;
        }
        EnsureMonitoring(true);
        Mon->EventRange->Inc();
        PushRequest(CreateBlobStorageGroupRangeRequest(
            TBlobStorageGroupRangeParameters{
                .Common = {
                    .GroupInfo = Info,
                    .GroupQueues = Sessions->GroupQueues,
                    .Mon = Mon,
                    .Source = ev->Sender,
                    .Cookie = ev->Cookie,
                    .Now = TActivationContext::Monotonic(),
                    .StoragePoolCounters = StoragePoolCounters,
                    .RestartCounter = ev->Get()->RestartCounter,
                    .TraceId = std::move(ev->TraceId),
                    .Event = ev->Get(),
                    .ExecutionRelay = ev->Get()->ExecutionRelay,
                    .ForceGroupGeneration = ev->Get()->ForceGroupGeneration,
                }
            }),
            ev->Get()->Deadline
        );
    }

    void TBlobStorageGroupProxy::HandleNormal(TEvBlobStorage::TEvCollectGarbage::TPtr &ev) {
        // Cleanup may arrive through a restart after the group has been restored. Piles receive a generation
        // fence from the bridge proxy, which owns the decommit state and the depot binding.
        if (const auto& msg = *ev->Get(); msg.Decommission && (!msg.ForceGroupGeneration || !msg.DecommissionTabletId ||
                (!Info->GetBridgeProxyGroupId() && (Info->DecommitStatus != NKikimrBlobStorage::TGroupDecommitStatus::IN_PROGRESS ||
                    msg.DecommissionTabletId != Info->BlobDepotId)))) {
            ErrorDescription = "obsolete decommission cleanup";
            return HandleError(ev);
        }
        EnsureMonitoring(ev->Get()->IsMonitored);

        if (!ev->Get()->IsMultiCollectAllowed || ev->Get()->PerGenerationCounterStepSize() == 1) {
            Mon->EventCollectGarbage->Inc();
            PushRequest(CreateBlobStorageGroupCollectGarbageRequest(
                TBlobStorageGroupCollectGarbageParameters{
                    .Common = {
                        .GroupInfo = Info,
                        .GroupQueues = Sessions->GroupQueues,
                        .Mon = Mon,
                        .Source = ev->Sender,
                        .Cookie = ev->Cookie,
                        .Now = TActivationContext::Monotonic(),
                        .StoragePoolCounters = StoragePoolCounters,
                        .RestartCounter = ev->Get()->RestartCounter,
                        .TraceId = std::move(ev->TraceId),
                        .Event = ev->Get(),
                        .ExecutionRelay = ev->Get()->ExecutionRelay,
                        .ForceGroupGeneration = ev->Get()->ForceGroupGeneration,
                    }
                }),
                ev->Get()->Deadline
            );
        } else {
            Mon->EventMultiCollect->Inc();
            PushRequest(CreateBlobStorageGroupMultiCollectRequest(
                TBlobStorageGroupMultiCollectParameters{
                    .Common = {
                        .GroupInfo = Info,
                        .GroupQueues = Sessions->GroupQueues,
                        .Mon = Mon,
                        .Source = ev->Sender,
                        .Cookie = ev->Cookie,
                        .Now = TActivationContext::Monotonic(),
                        .StoragePoolCounters = StoragePoolCounters,
                        .RestartCounter = ev->Get()->RestartCounter,
                        .TraceId = std::move(ev->TraceId),
                        .Event = ev->Get(),
                        .ExecutionRelay = ev->Get()->ExecutionRelay,
                        .ForceGroupGeneration = ev->Get()->ForceGroupGeneration,
                    }
                }),
                ev->Get()->Deadline
            );
        }
    }

    void TBlobStorageGroupProxy::HandleNormal(TEvBlobStorage::TEvStatus::TPtr &ev) {
        if (IsLimitedKeyless) {
            ErrorDescription = "Created as LIMITED without keys. It happens when tenant keys are missing on the node.";
            HandleError(ev);
            return;
        }
        EnsureMonitoring(true);
        Mon->EventStatus->Inc();
        PushRequest(CreateBlobStorageGroupStatusRequest(
            TBlobStorageGroupStatusParameters{
                .Common = {
                    .GroupInfo = Info,
                    .GroupQueues = Sessions->GroupQueues,
                    .Mon = Mon,
                    .Source = ev->Sender,
                    .Cookie = ev->Cookie,
                    .Now = TActivationContext::Monotonic(),
                    .StoragePoolCounters = StoragePoolCounters,
                    .RestartCounter = ev->Get()->RestartCounter,
                    .TraceId = std::move(ev->TraceId),
                    .Event = ev->Get(),
                    .ExecutionRelay = ev->Get()->ExecutionRelay,
                    .ForceGroupGeneration = ev->Get()->ForceGroupGeneration,
                }
            }),
            ev->Get()->Deadline
        );
    }

    void TBlobStorageGroupProxy::HandleNormal(TEvBlobStorage::TEvAssimilate::TPtr &ev) {
        EnsureMonitoring(true);
        Mon->EventAssimilate->Inc();
        PushRequest(CreateBlobStorageGroupAssimilateRequest(
            TBlobStorageGroupAssimilateParameters{
                .Common = {
                    .GroupInfo = Info,
                    .GroupQueues = Sessions->GroupQueues,
                    .Mon = Mon,
                    .Source = ev->Sender,
                    .Cookie = ev->Cookie,
                    .Now = TActivationContext::Monotonic(),
                    .StoragePoolCounters = StoragePoolCounters,
                    .RestartCounter = ev->Get()->RestartCounter,
                    .TraceId = std::move(ev->TraceId),
                    .Event = ev->Get(),
                    .ExecutionRelay = ev->Get()->ExecutionRelay,
                    .ForceGroupGeneration = ev->Get()->ForceGroupGeneration,
                }
            }),
            TInstant::Max()
        );
    }

    void TBlobStorageGroupProxy::Handle(TEvDeathNote::TPtr ev) {
        if (const auto& latency = ev->Get()->Latency; latency.Count) {
            latency.ApplyTo(Stat, TActivationContext::Now());
        }
        const bool wasEmpty = ResponsivenessTracker.IsEmpty();
        for (const auto &item : ev->Get()->Responsiveness) {
            ResponsivenessTracker.Register(item.first, TActivationContext::Now(), item.second);
        }
        if (wasEmpty && !ResponsivenessTracker.IsEmpty()) {
            ScheduleUpdateResponsiveness();
        }
        const auto it = ActiveRequests.find(ev->Sender);
        Y_ABORT_UNLESS(it != ActiveRequests.end());
        if (it->second != std::multimap<TInstant, TActorId>::iterator()) {
            DeadlineMap.erase(it->second);
        }
        ActiveRequests.erase(it);
        LastRequestActivity = TActivationContext::Monotonic();
    }

    void TBlobStorageGroupProxy::Handle(TEvBlobStorage::TEvBunchOfEvents::TPtr ev) {
        ev->Get()->Process(this);
    }

    void TBlobStorageGroupProxy::ProcessBatchedPutRequests(TBatchedPutQueue &batchedPuts,
            NKikimrBlobStorage::EPutHandleClass handleClass, TEvBlobStorage::TEvPut::ETactic tactic,
            bool reduceInterpileTraffic) {
        TMaybe<TGroupStat::EKind> kind = PutHandleClassToGroupStatKind(handleClass);

        for (auto& ev : batchedPuts.Queue) {
            const size_t n = BatchedPutIds.erase(ev->Get()->Id);
            Y_ABORT_UNLESS(n == 1);
        }

        if (Info) {
            if (CurrentStateFunc() == &TThis::StateWork) {
                const auto mirror3dcPutOptions = GetMirror3dcPutOptions();
                TInstant now = TActivationContext::Now();
                auto process = [&](std::optional<ui32> forceGroupGeneration, TBatchedPutQueue& batch) {
                    if (batch.Queue.size() == 1) {
                        auto& ev = batch.Queue.front();
                        PushRequest(CreateBlobStorageGroupPutRequest(
                            TBlobStorageGroupPutParameters{
                                .Common = {
                                    .GroupInfo = Info,
                                    .GroupQueues = Sessions->GroupQueues,
                                    .Mon = Mon,
                                    .Source = ev->Sender,
                                    .Cookie = ev->Cookie,
                                    .Now = TActivationContext::Monotonic(),
                                    .StoragePoolCounters = StoragePoolCounters,
                                    .RestartCounter = ev->Get()->RestartCounter,
                                    .TraceId = std::move(ev->TraceId),
                                    .Event = ev->Get(),
                                    .LatencyQueueKind = kind,
                                    .ForceGroupGeneration = forceGroupGeneration,
                                    .EnableStorageRetroTraceGeneration = static_cast<bool>(Controls.EnableStorageRetroTraceGeneration.Update(now)),
                                    .EnableStorageRetroTraceCollectionSlowRequests = static_cast<bool>(Controls.EnableStorageRetroTraceCollectionSlowRequests.Update(now)),
                                    .EnableChecksumCalcAndValidationOnDsProxy = static_cast<bool>(Controls.EnableChecksumCalcAndValidationOnDsProxy.Update(now)),
                                    .ExternalRelevanceWatcher = ev->Get()->ExternalRelevanceWatcher,
                                },
                                .TimeStatsEnabled = Mon->TimeStats.IsEnabled(),
                                .Stats = PerDiskStats,
                                .Mirror3dcPutOptions = mirror3dcPutOptions,
                                .AccelerationParams = GetAccelerationParams(),
                                .LongRequestThreshold = TDuration::MilliSeconds(Controls.LongRequestThresholdMs.Update(now)),
                                .MaxTimeout = TDuration::Seconds(Controls.MaxPutTimeoutSeconds.Update(now)),
                            }),
                            ev->Get()->Deadline
                        );
                    } else {
                        PushRequest(CreateBlobStorageGroupPutRequest(
                            TBlobStorageGroupMultiPutParameters{
                                .Common = {
                                    .GroupInfo = Info,
                                    .GroupQueues = Sessions->GroupQueues,
                                    .Mon = Mon,
                                    .Now = TActivationContext::Monotonic(),
                                    .StoragePoolCounters = StoragePoolCounters,
                                    .RestartCounter = TBlobStorageGroupMultiPutParameters::CalculateRestartCounter(batch.Queue),
                                    .LatencyQueueKind = kind,
                                    .ForceGroupGeneration = forceGroupGeneration,
                                    .EnableStorageRetroTraceGeneration = static_cast<bool>(Controls.EnableStorageRetroTraceGeneration.Update(now)),
                                    .EnableStorageRetroTraceCollectionSlowRequests = static_cast<bool>(Controls.EnableStorageRetroTraceCollectionSlowRequests.Update(now)),
                                    .EnableChecksumCalcAndValidationOnDsProxy = static_cast<bool>(Controls.EnableChecksumCalcAndValidationOnDsProxy.Update(now)),
                                },
                                .Events = batch.Queue,
                                .TimeStatsEnabled = Mon->TimeStats.IsEnabled(),
                                .Stats = PerDiskStats,
                                .HandleClass = handleClass,
                                .Tactic = tactic,
                                .Mirror3dcPutOptions = mirror3dcPutOptions,
                                .AccelerationParams = GetAccelerationParams(),
                                .LongRequestThreshold = TDuration::MilliSeconds(Controls.LongRequestThresholdMs.Update(now)),
                                .MaxTimeout = TDuration::Seconds(Controls.MaxPutTimeoutSeconds.Update(now)),
                                .ReduceInterpileTraffic = reduceInterpileTraffic,
                            }),
                            TInstant::Max()
                        );
                    }
                };

                if (InlinePileBridgeProxyId || IsBlobDepotProxy) {
                    // requests batched before the outer proxy was put in front of us go to the actor in front of the
                    // group, just like the ones handled by HandleWork
                    auto& queue = batchedPuts.Queue;
                    const auto newEnd = std::remove_if(queue.begin(), queue.end(), [&](auto& ev) {
                        const ui64 partSize = Info->Type.PartSize(ev->Get()->Id);
                        if (!ResendToGroupService(ev)) {
                            return false;
                        }
                        batchedPuts.Bytes -= partSize;
                        return true;
                    });
                    queue.erase(newEnd, queue.end());
                    if (queue.empty()) {
                        batchedPuts.Bytes = 0;
                        return;
                    }
                }

                std::optional<std::optional<ui32>> forceGroupGeneration;
                bool split = false;
                for (const auto& ev : batchedPuts.Queue) {
                    if (!forceGroupGeneration) {
                        forceGroupGeneration.emplace(ev->Get()->ForceGroupGeneration);
                    } else if (*forceGroupGeneration != ev->Get()->ForceGroupGeneration) {
                        split = true;
                        break;
                    }
                }
                if (split) {
                    struct THash {
                        size_t operator ()(std::optional<ui32> x) const { return x.value_or(Max<ui32>()); }
                    };
                    THashMap<std::optional<ui32>, TBatchedPutQueue, THash> m;
                    for (const auto& ev : batchedPuts.Queue) {
                        auto& item = m[ev->Get()->ForceGroupGeneration];
                        item.Bytes += Info->Type.PartSize(ev->Get()->Id);
                        item.Queue.push_back(ev);
                    }
                    for (auto& [forceGroupGeneration, batch] : m) {
                        process(forceGroupGeneration, batch);
                    }
                } else {
                    process(*forceGroupGeneration, batchedPuts);
                }
            } else {
                for (auto it = batchedPuts.Queue.begin(); it != batchedPuts.Queue.end(); ++it) {
                    TAutoPtr<IEventHandle> ev = it->Release();
                    Receive(ev);
                }
            }
        } else {
            for (auto it = batchedPuts.Queue.begin(); it != batchedPuts.Queue.end(); ++it) {
                HandleError(*it);
            }
        }

        batchedPuts.Queue.clear();
        batchedPuts.Bytes = 0;
    }

    void TBlobStorageGroupProxy::Handle(TEvStopBatchingPutRequests::TPtr& ev) {
        StopPutBatchingEvent = ev;
        for (auto &bucket : PutBatchedBucketQueue) {
            auto &batchedPuts = BatchedPuts[bucket.HandleClass][bucket.Tactic][bucket.ReduceInterpileTraffic];
            Y_ABORT_UNLESS(!batchedPuts.Queue.empty());
            *Mon->PutsSentViaPutBatching += batchedPuts.Queue.size();
            ++*Mon->PutBatchesSent;
            ProcessBatchedPutRequests(batchedPuts, bucket.HandleClass, bucket.Tactic, bucket.ReduceInterpileTraffic);
        }
        PutBatchedBucketQueue.clear();
        ++*Mon->EventStopPutBatching;
        LWPROBE(DSProxyBatchedPutRequest, BatchedPutRequestCount, GroupId.GetRawId());
        BatchedPutRequestCount = 0;
        Controls.EnablePutBatching.Update(TActivationContext::Now());
    }

    void TBlobStorageGroupProxy::Handle(TEvStopBatchingGetRequests::TPtr& ev) {
        StopGetBatchingEvent = ev;
        ++*Mon->EventStopGetBatching;
        LWPROBE(DSProxyBatchedGetRequest, BatchedGetRequestCount, GroupId.GetRawId());
        BatchedGetRequestCount = 0;
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    void TBlobStorageGroupRequestActor::Registered(TActorSystem *as, const TActorId& parentId) {
        ProxyActorId = parentId;
        as->Send(IEventHandle::Create(TEvents::TSystem::Bootstrap, 0, SelfId(), parentId, nullptr, 0));
        TActor::Registered(as, parentId);
    }

    STRICT_STFUNC(TBlobStorageGroupRequestActor::InitialStateFunc,
        cFunc(TEvents::TSystem::Bootstrap, BootstrapImpl);
    )

    void TBlobStorageGroupRequestActor::BootstrapImpl() {
        GetActiveCounter()->Inc();
        if (BootstrapCheck()) {
            Bootstrap();
        }
    }

    TActorId TBlobStorageGroupRequestActor::GetVDiskActorId(const TVDiskIdShort &shortId) const {
        return Info->GetActorId(shortId);
    }

    bool TBlobStorageGroupRequestActor::CheckForTermErrors(bool suppressCommonErrors, const NProtoBuf::Message& record,
            ui32 type, NKikimrProto::EReplyStatus status, TVDiskID vdiskId, const NKikimrBlobStorage::TGroupInfo *group,
            bool& setErrorAndPostpone, bool& setRaceToError) {
        if (status == NKikimrProto::NOTREADY) { // special case from BS_QUEUE -- when connection is not yet established
            setErrorAndPostpone = true;
            return true; // event has been processed early
        }

        auto done = [&](NKikimrProto::EReplyStatus status, const TString& message) {
            ErrorReason = message;
            DSP_LOG_LOG_S(PriorityForStatusResult(status), "DSP10", "Query failed " << message);
            ReplyAndDie(status);
            return true;
        };

        // sanity check for matching group id
        if (vdiskId.GroupID != Info->GroupID) {
            return done(NKikimrProto::ERROR, TStringBuilder() << "incorrect VDiskId# " << vdiskId << " GroupId# "
                << Info->GroupID);
        }

        // A queued request can expire or fail after the VDisk switches to a newer generation.
        const TActorId& nodeWardenId = MakeBlobStorageNodeWardenID(SelfId().NodeId());
        if (vdiskId.GroupGeneration > Info->GroupGeneration && (status == NKikimrProto::RACE ||
                (type != TEvBlobStorage::EvVStatusResult && type != TEvBlobStorage::EvVAssimilateResult))) {
            if (group && (group->GetGroupID() != Info->GroupID.GetRawId() || group->GetGroupGeneration() != vdiskId.GroupGeneration)) {
                return done(NKikimrProto::ERROR, "incorrect RecentGroup in VDisk response");
            }
            RacingGeneration = Max(RacingGeneration, vdiskId.GroupGeneration);
            Send(nodeWardenId, NActors::NewEvent<TEvBlobStorage::TEvUpdateGroupInfo>(vdiskId.GroupID, vdiskId.GroupGeneration,
                group ? std::make_optional(*group) : std::nullopt));
            if (status != NKikimrProto::RACE) {
                return done(NKikimrProto::ERROR, TStringBuilder() << "newer group generation in "
                    << NKikimrProto::EReplyStatus_Name(status) << " reply from " << vdiskId);
            }
        }

        if (status != NKikimrProto::RACE && status != NKikimrProto::BLOCKED && status != NKikimrProto::DEADLINE) {
            return false; // these statuses are non-terminal
        } else if (status != NKikimrProto::RACE) {
            if (suppressCommonErrors) {
                return false; // these errors will be handled in host code
            }
            // this status is terminal and we have nothing to do about it
            return done(status, TStringBuilder() << "status# " << NKikimrProto::EReplyStatus_Name(status) << " from# "
                << vdiskId.ToString());
        }

        DSP_LOG_INFO_S("DSP99", "Handing RACE response from " << vdiskId << " GroupGeneration# " << Info->GroupGeneration
            << " Response# " << SingleLineProto(record));

        // process the RACE status
        Y_ABORT_UNLESS(status == NKikimrProto::RACE);
        if (vdiskId.GroupGeneration < Info->GroupGeneration) { // vdisk is older than our group
            RacingDomains |= {&Info->GetTopology(), vdiskId};
            if (RacingDomains.GetNumSetItems() <= 1) {
                // In mirror-3-dc SOLO even one stale domain may require a restart.
                const bool canTreatAsDiskError = Info->IsInNormalState()
                    || Info->CheckFailureModelForGroup({&Info->GetTopology(), vdiskId});
                if (canTreatAsDiskError) {
                    setRaceToError = true;
                    return false;
                }
            }
        }

        // make NodeWarden restart the query just after proxy reconfiguration
        if (ForceGroupGeneration) {
            Y_VERIFY_DEBUG_S(*ForceGroupGeneration == Info->GroupGeneration && *ForceGroupGeneration != vdiskId.GroupGeneration,
                "ForceGroupGeneration# " << *ForceGroupGeneration
                << " Info->GroupGeneration# " << Info->GroupGeneration
                << " VDiskId# " << vdiskId.ToString()
                << " Record# " << SingleLineProto(record)
                << " Type# " << type);
            return done(NKikimrProto::RACE, "forced group generation mismatch");
        } else {
            if (CancelIfIrrelevant()) {
                return true;
            }
            Y_DEBUG_ABORT_UNLESS(RestartCounter < 100);
            auto q = RestartQuery(RestartCounter + 1);
            if (q->Type() != TEvBlobStorage::EvBunchOfEvents) {
                SetExecutionRelay(*q, std::exchange(ExecutionRelay, {}));
                // Restarting rebuilds the request field by field, so carry the admission hint over
                // here rather than in each RestartQuery: a request must not become user data just
                // because it raced with a group reconfiguration. The put path is exempt because it
                // restarts as a bunch of events, each already carrying its own kind.
                auto *common = dynamic_cast<TEvBlobStorage::TEvRequestCommon*>(q.get());
                Y_DEBUG_ABORT_UNLESS(common);
                if (common) {
                    common->DataKind = DataKind;
                    common->IsProxySubrequest = IsProxySubrequest;
                }
            }
            ++*Mon->NodeMon->RestartHisto[Min<size_t>(Mon->NodeMon->RestartHisto.size() - 1, RestartCounter)];
            const TActorId& proxyId = MakeBlobStorageProxyID(Info->GroupID);
            TActivationContext::Send(IEventHandle::Create(nodeWardenId, Source, q.release(), 0, Cookie, &proxyId, Span.GetTraceId()));
        }
        PassAway();
        return true;
    }

    bool TBlobStorageGroupRequestActor::ProcessEvent(TAutoPtr<IEventHandle>& ev, bool suppressCommonErrors) {
        auto processEventKind = [&](auto& record, ui32 type) {
            const auto& id = record.GetVDiskID();
            if (!record.HasStatus() || !record.HasVDiskID() || id.GetRing() > Max<ui8>() ||
                    id.GetDomain() > Max<ui8>() || id.GetVDisk() > Max<ui8>() ||
                    !Info->IsValidId(VDiskIDFromVDiskID(id))) {
                ErrorReason = TStringBuilder() << "Invalid status or VDiskID in " << record.GetTypeName();
                ReplyAndDie(NKikimrProto::ERROR);
                return true;
            }
            bool setErrorAndPostpone = false;
            bool setRaceToError = false;
            const bool result = CheckForTermErrors(suppressCommonErrors, record, type, record.GetStatus(),
                VDiskIDFromVDiskID(record.GetVDiskID()), record.HasRecentGroup() ? &record.GetRecentGroup() : nullptr,
                setErrorAndPostpone, setRaceToError);
            if (setErrorAndPostpone) {
                record.SetStatus(NKikimrProto::ERROR);
                PostponedQ.emplace_back(ev.Release());
                CheckPostponedQueue();
            }
            if (setRaceToError) {
                record.SetStatus(NKikimrProto::ERROR);
                auto adjustStatus = [](auto *v) {
                    for (int i = 0; i < v->size(); ++i) {
                        auto *p = v->Mutable(i);
                        if (p->GetStatus() == NKikimrProto::RACE) {
                            p->SetStatus(NKikimrProto::ERROR);
                        }
                    }
                };
                using TRecord = std::decay_t<decltype(record)>;
                if constexpr (std::is_same_v<TRecord, NKikimrBlobStorage::TEvVGetResult>) {
                    adjustStatus(record.MutableResult());
                } else if constexpr (std::is_same_v<TRecord, NKikimrBlobStorage::TEvVMultiPutResult>) {
                    adjustStatus(record.MutableItems());
                }
            }
            return result;
        };

        switch (const ui32 type = ev->GetTypeRewrite()) {
#define CHECK(T) case TEvBlobStorage::T::EventType: return processEventKind(ev->Get<TEvBlobStorage::T>()->Record, type);
            CHECK(TEvVPutResult);
            CHECK(TEvVMultiPutResult);
            case TEvBlobStorage::EvVGetResult: {
                auto* msg = ev->Get<TEvBlobStorage::TEvVGetResult>();
                for (auto& item : *msg->Record.MutableResult()) {
                    if (!msg->IsPayloadIdValid(item)) {
                        DSP_LOG_ERROR_S("BPG79", "Invalid payload index in TEvVGetResult from "
                            << VDiskIDFromVDiskID(msg->Record.GetVDiskID())
                            << " for " << LogoBlobIDFromLogoBlobID(item.GetBlobID()));
                        item.ClearPayloadId();
                        item.SetStatus(NKikimrProto::ERROR);
                    }
                }
                return processEventKind(msg->Record, type);
            }
            CHECK(TEvVBlockResult);
            CHECK(TEvVGetBlockResult);
            CHECK(TEvVCollectGarbageResult);
            CHECK(TEvVGetBarrierResult);
            CHECK(TEvVStatusResult);
            CHECK(TEvVAssimilateResult);
#undef CHECK

            case TEvBlobStorage::EvProxySessionsState: {
                GroupQueues = ev->Get<TEvProxySessionsState>()->GroupQueues;
                return true;
            }

            case TEvAbortOperation::EventType: {
                if (IsEarlyRequestAbortEnabled) {
                    ErrorReason = "Request got EvAbortOperation, IsEarlyRequestAbortEnabled# true";
                    ReplyAndDie(NKikimrProto::ERROR);
                }
                return true;
            }

            case TEvents::TSystem::Poison: {
                ErrorReason = "Request got Poison";
                ReplyAndDie(NKikimrProto::ERROR);
                return true;
            }

            case TEvBlobStorage::EvDeadline: {
                ErrorReason = "Deadline timer hit";
                ReplyAndDie(NKikimrProto::DEADLINE);
                return true;
            }
        }

        return false;
    }

    TLogoBlobID TBlobStorageGroupRequestActor::GetBlobId(TEvBlobStorage::TEvVPut &ev) {
        Y_ABORT_UNLESS(ev.Record.HasBlobID());
        return LogoBlobIDFromLogoBlobID(ev.Record.GetBlobID());
    }

    TLogoBlobID TBlobStorageGroupRequestActor::GetBlobId(TEvBlobStorage::TEvVMultiPut &ev) {
        Y_ABORT_UNLESS(ev.Record.ItemsSize());
        return LogoBlobIDFromLogoBlobID(ev.Record.GetItems(0).GetBlobID());
    }

    TLogoBlobID TBlobStorageGroupRequestActor::GetBlobId(TEvBlobStorage::TEvVMovedPatch &ev) {
        Y_ABORT_UNLESS(ev.Record.HasPatchedBlobId());
        return LogoBlobIDFromLogoBlobID(ev.Record.GetPatchedBlobId());
    }

    TLogoBlobID TBlobStorageGroupRequestActor::GetBlobId(TEvBlobStorage::TEvVPatchStart &ev) {
        Y_ABORT_UNLESS(ev.Record.HasOriginalBlobId());
        return LogoBlobIDFromLogoBlobID(ev.Record.GetOriginalBlobId());
    }

    TLogoBlobID TBlobStorageGroupRequestActor::GetBlobId(TEvBlobStorage::TEvVPatchDiff &ev) {
        Y_ABORT_UNLESS(ev.Record.HasPatchedPartBlobId());
        return LogoBlobIDFromLogoBlobID(ev.Record.GetPatchedPartBlobId());
    }

    void TBlobStorageGroupRequestActor::SendResponseAndDie(std::unique_ptr<IEventBase>&& ev,
            TBlobStorageGroupProxyTimeStats *timeStats, TActorId source, ui64 cookie) {
        SendResponse(std::move(ev), timeStats, source, cookie);
        PassAway();
    }

    void TBlobStorageGroupRequestActor::SendResponseAndDie(std::unique_ptr<IEventBase>&& ev,
            TBlobStorageGroupProxyTimeStats *timeStats) {
        SendResponseAndDie(std::move(ev), timeStats, Source, Cookie);
    }

    void TBlobStorageGroupRequestActor::SendLatencyReport() {
        if (Latency.Count) {
            SendToProxy(NActors::MakeEventUnique<TEvLatencyReport>(Latency));
            Latency.Count = 0;
        }
    }

    void TBlobStorageGroupRequestActor::PassAway() {
        // ensure we didn't keep execution relay on occasion
        Y_VERIFY_DEBUG_S(!ExecutionRelay, LogCtx.RequestPrefix << " actor died without properly sending response");

        // ensure that we are dying for the first time
        Y_ABORT_UNLESS(!std::exchange(Dead, true));
        GetActiveCounter()->Dec();
        if (DoSendDeathNote) {
            SendToProxy(NActors::MakeEventUnique<TEvDeathNote>(Responsiveness, Latency));
        } else {
            SendLatencyReport();
        }
        for (auto& [nodeId, sessionId] : NodeSubscriptions) {
            TActivationContext::Send(IEventHandle::Create(TEvents::TSystem::Unsubscribe, 0,
                sessionId ?: TActivationContext::InterconnectProxy(nodeId), SelfId(), nullptr, 0));
        }
        TActor::PassAway();
    }

    void TBlobStorageGroupRequestActor::SendResponse(std::unique_ptr<IEventBase>&& ev,
            TBlobStorageGroupProxyTimeStats *timeStats, TActorId source, ui64 cookie, bool term) {
        const TInstant now = TActivationContext::Now();

        NKikimrProto::EReplyStatus status;
        TString errorReason;

        switch (ev->Type()) {
#define XX(T) \
            case TEvBlobStorage::Ev##T##Result: { \
                auto& msg = static_cast<TEvBlobStorage::TEv##T##Result&>(*ev); \
                status = msg.Status; \
                errorReason = msg.ErrorReason; \
                msg.RacingGeneration = RacingGeneration; \
                Mon->RespStat##T->Account(status); \
                break; \
            }

            XX(Put)
            XX(Get)
            XX(GetBlock)
            XX(Block)
            XX(Discover)
            XX(Range)
            XX(CollectGarbage)
            XX(Status)
            XX(Patch)
            XX(Assimilate)
            XX(CheckIntegrity)
            default:
                Y_ABORT();
#undef XX
        }

        if (ExecutionRelay) {
            SetExecutionRelay(*ev, std::exchange(ExecutionRelay, {}));
            ExecutionRelayUsed = true;
        } else {
            Y_ABORT_UNLESS(!ExecutionRelayUsed);
        }

        // ensure that we are dying for the first time
        Y_ABORT_UNLESS(!Dead);
        if (RequestHandleClass && PoolCounters && FirstResponse) {
            PoolCounters->GetItem(*RequestHandleClass, RequestBytes).Register(
                RequestBytes, GeneratedSubrequests, GeneratedSubrequestBytes, Timer.Passed());
        }

        if (timeStats) {
            SendToProxy(NActors::MakeEventUnique<TEvTimeStats>(std::move(*timeStats)));
        }

        if (Latency.Kind) {
            Latency.Add(TActivationContext::Monotonic() - RequestStartTime);
        }

        // KIKIMR-6737
        if (ev->Type() == TEvBlobStorage::EvGetResult) {
            static_cast<TEvBlobStorage::TEvGetResult&>(*ev).Sent = now;
        }

        if (term) {
            if (status == NKikimrProto::OK) {
                ParentSpan.EndOk();
                Span.EndOk();
            } else {
                if (NWilson::TSpan* wilsonSpan = ParentSpan.GetWilsonSpanPtr()) {
                    wilsonSpan->EndError(errorReason);
                } else if (TNamedSpan* retroSpan = ParentSpan.GetRetroSpanPtr()) {
                    retroSpan->EndError();
                }

                if (NWilson::TSpan* wilsonSpan = Span.GetWilsonSpanPtr()) {
                    wilsonSpan->EndError(std::move(errorReason));
                } else if (TNamedSpan* retroSpan = Span.GetRetroSpanPtr()) {
                    retroSpan->EndError();
                }
            }
        }

        // send the reply to original request sender
        Send(source, ev.release(), 0, cookie);
        FirstResponse = false;
    };

    void TBlobStorageGroupRequestActor::SendResponse(std::unique_ptr<IEventBase>&& ev, TBlobStorageGroupProxyTimeStats *timeStats) {
        SendResponse(std::move(ev), timeStats, Source, Cookie);
    }

    double TBlobStorageGroupRequestActor::GetStartTime(const NKikimrBlobStorage::TTimestamps& timestamps) {
        return timestamps.GetSentByDSProxyUs() / 1e6;
    }

    double TBlobStorageGroupRequestActor::GetTotalTimeMs(const NKikimrBlobStorage::TTimestamps& timestamps) {
        return double(timestamps.GetReceivedByDSProxyUs() - timestamps.GetSentByDSProxyUs())/1000.0;
    }

    double TBlobStorageGroupRequestActor::GetVDiskTimeMs(const NKikimrBlobStorage::TTimestamps& timestamps) {
        return double(timestamps.GetSentByVDiskUs() - timestamps.GetReceivedByVDiskUs())/1000.0;
    }

    void TBlobStorageGroupRequestActor::CheckPostponedQueue() {
        if (PostponedQ.size() == RequestsInFlight) {
            for (auto& ev : std::exchange(PostponedQ, {})) {
                TActivationContext::Send(ev.release());
            }
        }
    }

    void TBlobStorageGroupRequestActor::CountPut(ui32 bufferBytes) {
        ++GeneratedSubrequests;
        GeneratedSubrequestBytes += bufferBytes;
    }

    void TBlobStorageGroupRequestActor::CountEvent(IEventBase *ev, ui32 type) const {
        Mon->CountEvent(GetRequestType(), ev, type);
    }

    void TBlobStorageGroupRequestActor::SampleRecoveryEpochs(NKikimrBlobStorage::EVDiskQueueId queueId) {
        for (auto *vdisk : GroupQueues->DisksByOrderNumber) {
            const auto& flowRecord = vdisk->Queues.FlowRecordForQueueId(queueId);
            RecoveryEpochs.push_back(flowRecord ? flowRecord->RecoveryEpoch.load(std::memory_order_acquire) : 0);
        }
    }

    // Finds the successful replies that can't be relied on together with the others: the VDisk could have supplied a baseline
    // to a peer recovering lost data before applying the request, and this peer could have replied before losing the data. As
    // the request is applied by now, it is enough to make sure that the other VDisks still have their data after this moment.
    // The same applies to a VDisk whose epoch wasn't known at the beginning because its queue wasn't connected.
    void TBlobStorageGroupRequestActor::CompareRecoveryEpoch(const IEventBase& ev) {
        auto compare = [&](const auto& record) {
            if (record.GetStatus() != NKikimrProto::OK && record.GetStatus() != NKikimrProto::ALREADY) {
                return;
            }
            const TVDiskIdShort vdiskId(VDiskIDFromVDiskID(record.GetVDiskID()));
            ui64& sampled = RecoveryEpochs[Info->GetOrderNumber(vdiskId)];
            const ui64 received = record.GetRecoveryEpoch();
            if (!received) { // a VDisk of an older version, only VDiskCooldownTimeoutOnProxy limits the use of its reply
                ++*Mon->NodeMon->RecoveryEpochUnknown;
            } else if (sampled != received) {
                ++*Mon->NodeMon->RecoveryEpochMismatches;
                DSP_LOG_INFO_S("DSR20", "RecoveryEpoch mismatch VDiskId# " << vdiskId << " sampled# " << sampled
                    << " received# " << received);
                ++NumRecoveryEpochMismatches;
                sampled = received; // a peer that loses its data later makes the VDisk change this epoch too
            }
        };

        switch (ev.Type()) {
#define XX(T) case TEvBlobStorage::T::EventType: return compare(static_cast<const TEvBlobStorage::T&>(ev).Record);
            XX(TEvVPutResult)
            XX(TEvVMultiPutResult)
            XX(TEvVGetResult)
            XX(TEvVBlockResult)
            XX(TEvVCollectGarbageResult)
#undef XX
        }
    }

    void TBlobStorageGroupRequestActor::SendToQueue(std::unique_ptr<IEventBase> event, ui64 cookie, bool timeStatsEnabled,
            const TReplicationQueues* replicationQueues) {
        const ui32 type = event->Type();

        CountEvent(event.get(), type);

        TVDiskID vdiskId;
        NKikimrBlobStorage::EVDiskQueueId queueId;
        bool userChecksumming = false;

        auto preprocess = [&](auto& ev) {
            Y_DEBUG_ABORT_UNLESS(ev.Record.HasVDiskID());
            vdiskId = VDiskIDFromVDiskID(ev.Record.GetVDiskID());

            using T = std::decay_t<decltype(ev)>;

            if constexpr (std::is_same_v<T, TEvBlobStorage::TEvVPut>) {
                userChecksumming = ev.Record.HasChecksum();
            }

            if constexpr (std::is_same_v<T, TEvBlobStorage::TEvVMultiPut>) {
                userChecksumming = !!ev.Record.ItemsSize();
                for (const auto& item : ev.Record.GetItems()) {
                    userChecksumming &= item.HasChecksum();
                }
            }

            if constexpr (!std::is_same_v<T, TEvBlobStorage::TEvVGetBlock> &&
                    !std::is_same_v<T, TEvBlobStorage::TEvVBlock> &&
                    !std::is_same_v<T, TEvBlobStorage::TEvVStatus> &&
                    !std::is_same_v<T, TEvBlobStorage::TEvVCollectGarbage> &&
                    !std::is_same_v<T, TEvBlobStorage::TEvVAssimilate> &&
                    !std::is_same_v<T, TEvBlobStorage::TEvVGetBarrier>) {
                const ui64 cyclesPerUs = NHPTimer::GetCyclesPerSecond() / 1000000;
                ev.Record.MutableTimestamps()->SetSentByDSProxyUs(GetCycleCountFast() / cyclesPerUs);
            }

            if constexpr (!std::is_same_v<T, TEvBlobStorage::TEvVStatus> &&
                    !std::is_same_v<T, TEvBlobStorage::TEvVAssimilate>) {
                ev.MessageRelevanceTracker = TMessageRelevance(RelevanceOwner, ExternalRelevanceWatcher);
                ui64 cost;
                if constexpr (std::is_same_v<T, TEvBlobStorage::TEvVMultiPut>) {
                    bool internalQueue;
                    cost = CostModel->GetCost(ev, &internalQueue);
                } else {
                    cost = CostModel->GetCost(ev);
                }
                *PoolCounters->DSProxyDiskCostCounter += cost;

                YDB_LOG_TRACE_CTX_COMP(TActivationContext::AsActorContext(), NKikimrServices::BS_REQUEST_COST, "DSProxy Request",
                    {"type", TypeName<T>()},
                    {"cost", cost});
            }

            if constexpr (std::is_same_v<T, TEvBlobStorage::TEvVPut> ||
                    std::is_same_v<T, TEvBlobStorage::TEvVMultiPut> ||
                    std::is_same_v<T, TEvBlobStorage::TEvVPatchDiff> ||
                    std::is_same_v<T, TEvBlobStorage::TEvVMovedPatch> ||
                    std::is_same_v<T, TEvBlobStorage::TEvVPatchStart>) {
                const TLogoBlobID id = GetBlobId(ev);
                LWTRACK(DSProxyPutVPutIsSent, ev.Orbit, Info->GetFailDomainOrderNumber(vdiskId), Info->GroupID.GetRawId(),
                    id.Channel(), id.PartId(), id.ToString(), id.BlobSize());
            }

            if (timeStatsEnabled) {
                if constexpr (!std::is_same_v<T, TEvBlobStorage::TEvVStatus> &&
                        !std::is_same_v<T, TEvBlobStorage::TEvVAssimilate>) {
                    const TInstant now = TAppData::TimeProvider->Now();
                    ev.Record.MutableMsgQoS()->MutableExecTimeStats()->SetSubmitTimestamp(now.GetValue());
                }
            }

            queueId = TGroupQueues::TVDisk::TQueues::VDiskQueueId(ev);
        };

        switch (type) {
#define XX(T) case T::EventType: preprocess(static_cast<T&>(*event)); break;
            DSPROXY_ENUM_DISK_EVENTS(XX)
#undef XX
            default: Y_ABORT_S("unexpected VDisk request Type# " << Sprintf("0x%08" PRIx32, type));
        }

        if (TrackRecoveryEpochs && RecoveryEpochs.empty()) {
            SampleRecoveryEpochs(queueId);
        }

        if (replicationQueues) {
            Y_DEBUG_ABORT_UNLESS(type == TEvBlobStorage::EvVGet && queueId == NKikimrBlobStorage::GetAsyncRead);
            // The VDisk scheduler can stop its queues independently of the group proxy.
            Send(replicationQueues->Queues->at(TVDiskIdShort(vdiskId)), std::move(event),
                IEventHandle::FlagTrackDelivery, cookie, Span.GetTraceId());
        } else {
            GroupQueues->Send(*this, Info->GetTopology(), std::move(event), cookie, userChecksumming, Span.GetTraceId(),
                vdiskId, queueId);
        }
        ++RequestsInFlight;
    }

    void TBlobStorageGroupRequestActor::ProcessReplyFromQueue(IEventBase *ev) {
        Y_ABORT_UNLESS(RequestsInFlight);
        --RequestsInFlight;
        CountEvent(ev, ev->Type());
        if (TrackRecoveryEpochs) {
            CompareRecoveryEpoch(*ev);
        }
        CheckPostponedQueue();
    }

    bool TBlobStorageGroupRequestActor::BootstrapCheck() {
        if (ForceGroupGeneration && *ForceGroupGeneration != Info->GroupGeneration) {
            ErrorReason = "forced group generation mismatch";
            RacingGeneration = Info->GroupGeneration;
            ReplyAndDie(NKikimrProto::RACE);
            return false;
        }
        if (Info->Group && Info->Group->HasBridgeProxyGroupId() && !ForceGroupGeneration) {
            // a part of bridged group is reached through its bridge proxy, which fences every request with the
            // generation of the part; a request addressed to the part directly (e.g. from a monitoring page) is refused
            ErrorReason = "request to a part of bridged group without forced generation";
            ReplyAndDie(NKikimrProto::ERROR);
            return false;
        }
        return true;
    }

    bool TBlobStorageGroupRequestActor::CancelIfIrrelevant() {
        if (CheckForExternalCancellation()) {
            Mon->CancelledEvents->Inc();
            ErrorReason = "external cancellation";
            ReplyAndDie(NKikimrProto::ERROR);
            return true;
        }
        return false;
    }

    bool TBlobStorageGroupRequestActor::CheckForExternalCancellation() const {
        return ExternalRelevanceWatcher && ExternalRelevanceWatcher->expired();
    }

    void TBlobStorageGroupProxy::Handle(TEvGetQueuesInfo::TPtr ev) {
        ui32 groupSize = Info->GetTotalVDisksNum();
        std::unique_ptr<TEvQueuesInfo> res = NActors::MakeEventUnique<TEvQueuesInfo>(groupSize);
        if (Sessions && Sessions->GroupQueues) {
            for (ui32 orderNum = 0; orderNum < groupSize; ++orderNum) {
                TGroupQueues::TVDisk* vdisk = Sessions->GroupQueues->DisksByOrderNumber[orderNum];
                if (vdisk) {
                    const TGroupQueues::TVDisk::TQueues::TQueue& queue = vdisk->Queues.GetQueue(ev->Get()->QueueId);
                    res->AddInfoForQueue(orderNum, queue.ActorId, queue.FlowRecord);
                }
            }
        }
        TActivationContext::Send(ev->Sender, std::move(res));
    }

    void TBlobStorageGroupProxy::Handle(TEvExplicitMultiPut::TPtr ev) {
        IActor *reqActor = CreateBlobStorageGroupPutRequest(std::move(ev->Get()->Parameters));
        TActivationContext::Register(reqActor);
    }

} // NKikimr
