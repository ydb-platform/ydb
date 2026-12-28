#include "dsproxy_get_impl.h"
#include "dsproxy_put_impl.h"

#include "dsproxy_strategy_base.h"
#include "dsproxy_blackboard.h"

#include "dsproxy_strategy_get_mirror3dc.h"
#include "dsproxy_strategy_get_m3of4.h"
#include "dsproxy_strategy_restore.h"
#include "dsproxy_strategy_get_bold.h"
#include "dsproxy_strategy_get_min_iops_block.h"
#include "dsproxy_strategy_get_min_iops_mirror.h"
#include "dsproxy_strategy_get_replication.h"

#include <ydb/core/blobstorage/base/blobstorage_checksum.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_sets.h>

namespace NKikimr {

namespace NDsProxyGetImpl {

bool ValidateVDiskGetResponseChecksum(NKikimrProto::EReplyStatus replyStatus,
        const NKikimrBlobStorage::TQueryResult& result,
        const TRope& resultBuffer) {
    if (replyStatus != NKikimrProto::OK) {
        return true;
    }

    switch (result.GetChecksumType()) {
        case NKikimrBlobStorage::TChecksumType::NoChecksum:
            return true;
        case NKikimrBlobStorage::TChecksumType::XXH3_64BitBlob:
            return result.HasChecksum() && result.GetChecksum() == CalculateXxh3Hash(resultBuffer.Begin(), resultBuffer.GetSize()).second;
        default:
            return false;
    }
}

} // namespace NDsProxyGetImpl

void TGetImpl::PrepareReply(NKikimrProto::EReplyStatus status, TString errorReason, TLogContext &logCtx,
        TAutoPtr<TEvBlobStorage::TEvGetResult> &outGetResult) {
    outGetResult.Reset(NActors::NewEvent<TEvBlobStorage::TEvGetResult>(status, QuerySize, Info->GroupID));
    ReplyBytes = 0;
    outGetResult->BlockedGeneration = BlockedGeneration;
    outGetResult->ErrorReason = errorReason;

    if (status != NKikimrProto::OK) {
        Y_ABORT_UNLESS(status != NKikimrProto::NODATA);
        for (ui32 i = 0, e = QuerySize; i != e; ++i) {
            const TEvBlobStorage::TEvGet::TQuery &query = Queries[i];
            TEvBlobStorage::TEvGetResult::TResponse &outResponse = outGetResult->Responses[i];
            outResponse.Status = status;
            outResponse.Id = query.Id;
            outResponse.Shift = query.Shift;
            outResponse.RequestedSize = query.Size;
            outResponse.LooksLikePhantom = PhantomCheck
                ? std::make_optional(false)
                : std::nullopt;
        }
    } else {
        for (ui32 i = 0, e = QuerySize; i != e; ++i) {
            const TEvBlobStorage::TEvGet::TQuery &query = Queries[i];
            TEvBlobStorage::TEvGetResult::TResponse &outResponse = outGetResult->Responses[i];

            const TBlobState &blobState = Blackboard.GetState(query.Id, 0xff, "PrepareReply");
            outResponse.Id = query.Id;
            outResponse.PartMap = blobState.PartMap;
            if (ReplicationTarget) {
                const auto& data = blobState.Parts[query.Id.PartId() - 1].Data;
                outResponse.Shift = query.Shift;
                outResponse.RequestedSize = query.Size;
                outResponse.Status = data ? NKikimrProto::OK : NKikimrProto::ERROR;
                if (data) {
                    outResponse.Buffer = data.Read(0, Info->Type.PartSize(query.Id));
                    ReplyBytes += outResponse.Buffer.size();
                }
                continue;
            }
            outResponse.LooksLikePhantom = PhantomCheck
                ? std::make_optional(blobState.LooksLikePhantom.value_or(
                    blobState.WholeSituation == TBlobState::ESituation::Absent))
                : std::nullopt;

            if (const auto it = BlobFlags.find(query.Id); it != BlobFlags.end()) {
                const auto& [keep, doNotKeep] = it->second;
                outResponse.MergeKeepFlags(keep, doNotKeep);
            }

            if (blobState.WholeSituation == TBlobState::ESituation::Absent) {
                bool okay = true;

                // extra validation code for phantom logic
                if (PhantomCheck) {
                    TSubgroupPartLayout possiblyPresent;

                    for (ui32 idxInSubgroup = 0; idxInSubgroup < blobState.Disks.size(); ++idxInSubgroup) {
                        const auto& disk = blobState.Disks[idxInSubgroup];
                        if (!Info->IsFailRealmReadable(Info->GetVDiskId(disk.OrderNumber).FailRealm)) {
                            continue;
                        }
                        for (ui32 partIdx = 0; partIdx < disk.DiskParts.size(); ++partIdx) {
                            bool possible;
                            switch (Info->Type.GetErasure()) {
                                case TBlobStorageGroupType::ErasureMirror3dc:
                                    possible = partIdx == idxInSubgroup % 3;
                                    break;

                                case TBlobStorageGroupType::ErasureMirror3of4:
                                    possible = idxInSubgroup >= 4 || partIdx == (idxInSubgroup & 1) || partIdx == 2;
                                    break;

                                default:
                                    possible = idxInSubgroup == partIdx || idxInSubgroup >= Info->Type.TotalPartCount();
                                    break;
                            }
                            if (!possible) {
                                continue;
                            }
                            switch (disk.DiskParts[partIdx].Situation) {
                                case TBlobState::ESituation::Unknown:
                                    Y_DEBUG_ABORT_S("proxy didn't probe some valid parts of the blob while returning NODATA"
                                        << " State# " << blobState.ToString());
                                    [[fallthrough]];
                                case TBlobState::ESituation::Error:
                                case TBlobState::ESituation::Present:
                                case TBlobState::ESituation::Sent:
                                    possiblyPresent.AddItem(idxInSubgroup, partIdx, Info->Type);
                                    break;

                                case TBlobState::ESituation::Absent:
                                case TBlobState::ESituation::Lost:
                                    if (PhantomCheckUnfencedDisks >> disk.OrderNumber & 1) {
                                        // a delayed write of this part may still succeed
                                        possiblyPresent.AddItem(idxInSubgroup, partIdx, Info->Type);
                                    }
                                    break;
                            }
                        }
                    }

                    const TBlobStorageGroupInfo::TSubgroupVDisks zero(&Info->GetTopology());
                    const auto state = Info->GetBlobState(query.Id.Hash(), possiblyPresent, zero);
                    const bool canBeRestored = state != TBlobStorageGroupInfo::EBS_UNRECOVERABLE_FRAGMENTARY;
                    if (canBeRestored) {
                        okay = false; // there is a slight chance that we can restore that blob
                    }
                }

                outResponse.Status = okay ? NKikimrProto::NODATA : NKikimrProto::ERROR;
                IsNoData = true;
            } else if (blobState.WholeSituation == TBlobState::ESituation::Present) {
                outResponse.Status = NKikimrProto::OK;
                outResponse.Shift = query.Shift;
                outResponse.RequestedSize = query.Size;

                ui32 shift = Min(query.Shift, query.Id.BlobSize());
                ui32 size = query.Size ? Min(query.Size, query.Id.BlobSize() - shift) : query.Id.BlobSize() - shift;

                if (!PhantomCheck) {
                    TRope data = blobState.Whole.Data.Read(shift, size);
                    DecryptInplace(data, 0, shift, size, query.Id, *Info);
                    outResponse.Buffer = std::move(data);
                    Y_ABORT_UNLESS(outResponse.Buffer, "%s empty response buffer", RequestPrefix.data());
                    ReplyBytes += outResponse.Buffer.size();
                }
            } else if (blobState.WholeSituation == TBlobState::ESituation::Error) {
                outResponse.Status = NKikimrProto::ERROR;
            } else {
                Y_ABORT_UNLESS(false, "Id# %s BlobState# %s", query.Id.ToString().c_str(), blobState.ToString().data());
            }
        }
    }
    NActors::NLog::EPriority priority = PriorityForStatusOutbound(status);
    DSP_LOG_LOG_SX(logCtx, priority, "BPG29", "Response# " << outGetResult->Print(false));
    if (CollectDebugInfo || (IsVerboseNoDataEnabled && IsNoData)) {
        TStringStream str;
        logCtx.LogAcc.Output(str);
        outGetResult->DebugInfo = str.Str();
    }
    IsReplied = true;
}


ui64 TGetImpl::GetTimeToAccelerateNs(TLogContext &logCtx, NKikimrBlobStorage::EVDiskQueueId queueId) {
    Y_UNUSED(logCtx);
    // Find the slowest disk
    TDiskDelayPredictions worstDisks;
    if (Blackboard.BlobStates.size() == 1) {
        Blackboard.BlobStates.begin()->second.GetWorstPredictedDelaysNs(*Info, *Blackboard.GroupQueues,
                queueId, &worstDisks, AccelerationParams);
    } else {
        Blackboard.GetWorstPredictedDelaysNs(*Info, *Blackboard.GroupQueues, queueId, &worstDisks,
                AccelerationParams);
    }
    return worstDisks[std::min(AccelerationParams.MaxNumOfSlowDisks, (ui32)worstDisks.size() - 1)].PredictedNs;
}

ui64 TGetImpl::GetTimeToAccelerateGetNs(TLogContext &logCtx) {
    return GetTimeToAccelerateNs(logCtx, HandleClassToQueueId(Blackboard.GetHandleClass));
}

ui64 TGetImpl::GetTimeToAcceleratePutNs(TLogContext &logCtx) {
    return GetTimeToAccelerateNs(logCtx, HandleClassToQueueId(Blackboard.PutHandleClass));
}

TString TGetImpl::DumpFullState() const {
    TStringStream str;

    str << "{Deadline# " << Deadline;
    str << Endl;
    str << " Info# " << Info->ToString();
    str << Endl;
    // ...
    str << " QuerySize# " << QuerySize;
    str << Endl;
    str << " IsInternal# " << IsInternal;
    str << Endl;
    str << " IsVerboseNoDataEnabled# " << IsVerboseNoDataEnabled;
    str << Endl;
    str << " CollectDebugInfo# " << CollectDebugInfo;
    str << Endl;
    str << " MustRestoreFirst# " << MustRestoreFirst;
    str << Endl;
    str << " ReportDetailedPartMap# " << ReportDetailedPartMap;
    str << Endl;
    if (ForceBlockTabletData) {
        str << " ForceBlockTabletId# " << ForceBlockTabletData->Id;
        str << Endl;
        str << " ForceBlockTabletGeneration# " << ForceBlockTabletData->Generation;
        str << Endl;
    }

    str << " ReplyBytes# " << ReplyBytes;
    str << Endl;
    str << " BytesToReport# " << BytesToReport;
    str << Endl;
    str << " TabletId# " << TabletId;
    str << Endl;

    str << " BlockedGeneration# " << BlockedGeneration;
    str << Endl;
    str << " VPutRequests# " << VPutRequests;
    str << Endl;
    str << " VPutResponses# " << VPutResponses;
    str << Endl;

    str << " IsNoData# " << IsNoData;
    str << Endl;
    str << " IsReplied# " << IsReplied;
    str << Endl;
    str << " AcquireBlockedGeneration# " << AcquireBlockedGeneration;
    str << Endl;

    str << " Blackboard# " << Blackboard.ToString();
    str << Endl;

    str << " RequestIndex# " << RequestIndex;
    str << Endl;
    str << " ResponseIndex# " << ResponseIndex;
    str << Endl;
    str << "}";

    return str.Str();
}

TAutoPtr<TEvBlobStorage::TEvGetResult> TGetImpl::GenerateInitialRequests(TLogContext &logCtx,
        TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> &outVGets) {
    Y_ABORT_UNLESS(QuerySize != 0, "internal consistency error");

    // TODO(cthulhu): query politics
    // TODO(cthulhu): adaptive request from nearest domain, and from different DC only when local DC failed
    //                (if at all - may be controlled by query settings)


    for (ui32 queryIdx = 0; queryIdx < QuerySize; ++queryIdx) {
        const TEvBlobStorage::TEvGet::TQuery &query = Queries[queryIdx];
        DSP_LOG_DEBUG_SX(logCtx, "BPG56", "query.Id# " << query.Id.ToString()
            << " shift# " << query.Shift
            << " size# " << query.Size);
        if (ReplicationTarget) {
            Blackboard[query.Id.FullID()].NeededPartsMask |= 1u << (query.Id.PartId() - 1);
        } else {
            Blackboard.AddNeeded(query.Id, query.Shift, query.Size);
        }
    }

    TAutoPtr<TEvBlobStorage::TEvGetResult> getResult;
    TDeque<std::unique_ptr<TEvBlobStorage::TEvVPut>> outVPuts;
    bool workDone = Step(logCtx, outVGets, outVPuts, getResult);
    Y_ABORT_UNLESS(outVPuts.empty());
    Y_ABORT_UNLESS(workDone || (ReplicationTarget && getResult));
    return getResult;
}

void TGetImpl::PrepareRequests(TLogContext &logCtx, TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> &outVGets) {
    TStackVec<std::unique_ptr<TEvBlobStorage::TEvVGet>, TypicalDisksInGroup> gets(Info->GetTotalVDisksNum());

    for (auto& get : Blackboard.GroupDiskRequests.GetsPending) {
        auto& vget = gets[get.OrderNumber];
        if (!vget) {
            const TVDiskID vdiskId = Info->GetVDiskId(get.OrderNumber);
            vget = TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(vdiskId, Deadline, Blackboard.GetHandleClass,
                TEvBlobStorage::TEvVGet::EFlags::None, {}, {}, ForceBlockTabletData);
        }
        std::optional<ui64> cookie;
        if (ReportDetailedPartMap) {
            cookie = Blackboard.AddPartMap(get.Id, get.OrderNumber, RequestIndex);
        }
        vget->AddExtremeQuery(get.Id, get.Shift, get.Size, cookie ? &cookie.value() : nullptr);
        vget->Record.SetSuppressBarrierCheck(IsInternal);
        vget->Record.SetTabletId(TabletId);
        vget->Record.SetAcquireBlockedGeneration(AcquireBlockedGeneration);
        if (ReaderTabletData) {
            auto msg = vget->Record.MutableReaderTabletData();
            msg->SetId(ReaderTabletData->Id);
            msg->SetGeneration(ReaderTabletData->Generation);
        }
    }

    for (auto& vget : gets) {
        if (vget) {
            ui32 orderNumber = Info->GetTopology().GetOrderNumber(VDiskIDFromVDiskID(vget->Record.GetVDiskID()));
            DSP_LOG_DEBUG_SX(logCtx, "BPG14", "Send get to orderNumber# " << orderNumber << " vget# " << vget->ToString());
            if (vget->Record.ExtremeQueriesSize() > 0) {
                auto vgetItem = History.CreateVGet(vget->Record.ExtremeQueriesSize(), orderNumber);
                for (const auto& query : vget->Record.GetExtremeQueries()) {
                    TLogoBlobID blobId = LogoBlobIDFromLogoBlobID(query.GetId());
                    vgetItem.AddSubrequest(blobId, query.GetShift(), query.GetSize(), query.GetCookie());
                }
                History.AddVGetToWaitingList(std::move(vgetItem));
            } else {
                History.AddVGetToWaitingList(0, orderNumber);
            }
            outVGets.push_back(std::move(vget));
            ++RequestIndex;
        }
    }

    Blackboard.GroupDiskRequests.GetsPending.clear();
}

void TGetImpl::PrepareVPuts(TLogContext &logCtx, TDeque<std::unique_ptr<TEvBlobStorage::TEvVPut>> &outVPuts) {
    for (auto& put : Blackboard.GroupDiskRequests.PutsPending) {
        const TVDiskID vdiskId = Info->GetVDiskId(put.OrderNumber);
        Y_DEBUG_ABORT_UNLESS(Info->Type.GetErasure() != TBlobStorageGroupType::ErasureMirror3of4 ||
            put.Id.PartId() != 3 || put.Buffer.IsEmpty());
        const bool checksumming = EnableChecksumCalcAndValidationOnDsProxy && Blackboard.GroupQueues->ChecksumExpected(Info->GetTopology(), vdiskId,
            TGroupQueues::TVDisk::TQueues::VDiskQueueId(Blackboard.PutHandleClass));
        auto vput = std::make_unique<TEvBlobStorage::TEvVPut>(put.Id, put.Buffer, vdiskId, true, nullptr, Deadline,
            Blackboard.PutHandleClass, checksumming, TWriteSource::DSProxyGetAccelerate, DataKind);
        DSP_LOG_DEBUG_SX(logCtx, "BPG15", "Send put to orderNumber# " << put.OrderNumber << " vput# " << vput->ToString());
        History.AddVPutToWaitingList(put.Id, put.OrderNumber);
        outVPuts.push_back(std::move(vput));
        ++VPutRequests;
    }
    Blackboard.GroupDiskRequests.PutsPending.clear();
}

EStrategyOutcome TGetImpl::RunBoldStrategy(TLogContext &logCtx) {
    TStackVec<IStrategy*, 1> strategies;
    TBoldStrategy s1(PhantomCheck);
    strategies.push_back(&s1);
    TRestoreStrategy s2;
    if (MustRestoreFirst) {
        strategies.push_back(&s2);
    }
    return Blackboard.RunStrategies(logCtx, strategies, AccelerationParams, nullptr, GetExpiredVDiskSet(),
        TBlobStorageGroupInfo::EQuorum::Read);
}

EStrategyOutcome TGetImpl::RunMirror3dcStrategy(TLogContext &logCtx) {
    if (!PhantomCheck && FailedReadDisks && !Info->CheckFailureModelForGroup(FailedReadDisks)) {
        return EStrategyOutcome::Error("Mirror-3-dc read exceeds the group failure model");
    }
    return Blackboard.RunStrategy(logCtx,
        TMirror3dcGetStrategy(NodeLayout, PhantomCheck, MustRestoreFirst, false), AccelerationParams, nullptr,
        GetExpiredVDiskSet(), TBlobStorageGroupInfo::EQuorum::Read);
}

EStrategyOutcome TGetImpl::RunMirror3of4Strategy(TLogContext &logCtx) {
    TStackVec<IStrategy*, 1> strategies;
    TMirror3of4GetStrategy s1;
    strategies.push_back(&s1);
    TPut3of4Strategy s2(TEvBlobStorage::TEvPut::TacticMaxThroughput);
    if (MustRestoreFirst) {
        strategies.push_back(&s2);
    }
    return Blackboard.RunStrategies(logCtx, strategies, AccelerationParams, nullptr, GetExpiredVDiskSet(),
        TBlobStorageGroupInfo::EQuorum::Read);
}

EStrategyOutcome TGetImpl::RunStrategies(TLogContext &logCtx) {
    if (ReplicationTarget) {
        return Blackboard.RunStrategy(logCtx, TReplicationGetStrategy(*ReplicationTarget), AccelerationParams);
    }
    if (Info->Type.GetErasure() == TErasureType::ErasureMirror3dc) {
        TraceStrategy = "mirror3dc";
        return RunMirror3dcStrategy(logCtx);
    } else if (Info->Type.GetErasure() == TErasureType::ErasureMirror3of4) {
        TraceStrategy = "mirror3of4";
        return RunMirror3of4Strategy(logCtx);
    } else if (MustRestoreFirst || PhantomCheck) {
        TraceStrategy = "bold";
        return RunBoldStrategy(logCtx);
    } else if (Info->Type.ErasureFamily() == TErasureType::ErasureParityBlock) {
        TraceStrategy = "min_iops_block";
        return Blackboard.RunStrategy(logCtx, TMinIopsBlockStrategy(), AccelerationParams);
    } else if (Info->Type.ErasureFamily() == TErasureType::ErasureMirror) {
        TraceStrategy = "min_iops_mirror";
        return Blackboard.RunStrategy(logCtx, TMinIopsMirrorStrategy(), AccelerationParams);
    } else {
        TraceStrategy = "bold";
        return RunBoldStrategy(logCtx);
    }
}

void TGetImpl::ValidateVGetResult(TLogContext& logCtx, TEvBlobStorage::TEvVGetResult& ev,
        const THistory::TVGetEntry& request) {
    auto& record = ev.Record;
    const auto& queries = request.Subrequests;
    const auto status = record.GetStatus();
    const bool badReply = !record.HasStatus() || (status != NKikimrProto::OK && status != NKikimrProto::ERROR &&
        status != NKikimrProto::VDISK_ERROR_STATE) || record.ResultSize() != queries.size();
    if (badReply) {
        record.SetStatus(NKikimrProto::ERROR);
        record.SetErrorReason("Invalid TEvVGetResult status or item count");
        record.ClearBlockedGeneration();
        record.ClearResult();
    }

    // Extreme data queries request one particular part per item, in request order.
    for (ui32 i = 0; i < queries.size(); ++i) {
        const auto& query = queries[i];
        auto* item = badReply ? record.AddResult() : record.MutableResult(i);
        const auto valid = [&] {
            if (!item->HasStatus() || !item->HasBlobID() || LogoBlobIDFromLogoBlobID(item->GetBlobID()) != query.BlobId ||
                    (ReportDetailedPartMap && (!item->HasCookie() || item->GetCookie() != query.Cookie)) ||
                    !ev.IsPayloadIdValid(*item)) {
                return false;
            }
            switch (item->GetStatus()) {
                case NKikimrProto::OK: {
                    const ui32 partSize = Info->Type.PartSize(query.BlobId);
                    if (status != NKikimrProto::OK || item->GetShift() != query.Shift ||
                            (partSize ? query.Shift >= partSize : query.Shift != 0)) {
                        return false;
                    }
                    const ui32 remaining = partSize - query.Shift;
                    return ev.GetBlobSize(*item) == (query.Size ? Min(query.Size, remaining) : remaining);
                }
                case NKikimrProto::NODATA:
                case NKikimrProto::NOT_YET:
                    return status == NKikimrProto::OK;
                case NKikimrProto::ERROR:
                case NKikimrProto::VDISK_ERROR_STATE:
                case NKikimrProto::CORRUPTED:
                    return true;
                default:
                    return false;
            }
        };
        if (badReply || !valid()) {
            if (!badReply || !i) {
                DSP_LOG_ERROR_SX(logCtx, "BPG77", "Invalid TEvVGetResult from " << Info->GetVDiskId(request.OrderNumber)
                    << " item# " << i << " expected# " << query.BlobId << " shift# " << query.Shift << " size# " << query.Size);
            }
            item->Clear();
            item->SetStatus(NKikimrProto::ERROR);
            LogoBlobIDFromLogoBlobID(query.BlobId, item->MutableBlobID());
            if (ReportDetailedPartMap) {
                item->SetCookie(query.Cookie);
            }
        }
    }
}

void TGetImpl::OnVPutResult(TLogContext &logCtx, TEvBlobStorage::TEvVPutResult &ev,
        TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> &outVGets, TDeque<std::unique_ptr<TEvBlobStorage::TEvVPut>> &outVPuts,
        TAutoPtr<TEvBlobStorage::TEvGetResult> &outGetResult, const THistory::TVPutEntry* request) {
    const auto& record = ev.Record;
    const auto vdisk = VDiskIDFromVDiskID(record.GetVDiskID());
    if (!request) {
        request = History.TakeRequest<THistory::TVPutEntry>(vdisk, std::nullopt);
    }
    if (!request) {
        return PrepareReply(NKikimrProto::ERROR, "Unexpected TEvVPutResult", logCtx, outGetResult);
    }
    const ui32 orderNumber = request->OrderNumber;
    const auto blob = request->Subrequests.front().BlobId;
    auto status = record.GetStatus();
    if (!record.HasStatus() || !record.HasBlobID() || LogoBlobIDFromLogoBlobID(record.GetBlobID()) != blob ||
            !TPutImpl::IsValidPutStatus(status)) {
        DSP_LOG_ERROR_SX(logCtx, "BPG76", "Invalid restore TEvVPutResult from " << vdisk << " for " << blob);
        status = NKikimrProto::ERROR;
    }
    ++VPutResponses;
    switch (status) {
        case NKikimrProto::ERROR:
        case NKikimrProto::VDISK_ERROR_STATE:
        case NKikimrProto::OUT_OF_SPACE:
            Blackboard.AddErrorResponse(blob, orderNumber, record.GetErrorReason());
            break;
        case NKikimrProto::OK:
        case NKikimrProto::ALREADY:
            Blackboard.AddPutOkResponse(blob, orderNumber);
            break;
        default:
        Y_ABORT("Unexpected status# %s", NKikimrProto::EReplyStatus_Name(status).data());
    }
    Step(logCtx, outVGets, outVPuts, outGetResult);
    History.AddVPutResult(orderNumber, status, record.GetErrorReason());
}

}//NKikimr
