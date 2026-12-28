#include "dsproxy.h"
#include "dsproxy_mon.h"
#include "dsproxy_quorum_tracker.h"

#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_data_check.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_partlayout.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>

namespace NKikimr {

class TBlobStorageGroupCheckIntegrityRequest : public TBlobStorageGroupRequestActor {
    const TLogoBlobID Id;
    const TInstant Deadline;
    const NKikimrBlobStorage::EGetHandleClass GetHandleClass;
    const bool SingleLine;
    const bool OmitDataInfoUnlessError;

    TGroupQuorumTracker QuorumTracker;

    TSubgroupPartLayout PartLayout;
    TSubgroupPartLayout PartLayoutWithNotYet;

    TBlobStorageGroupInfo::IDataIntegrityChecker::TPartsData PartsData;

    bool HasErrorDisks = false;

    ui32 VGetsInFlight = 0;
    THashMap<ui32, TAutoPtr<TEvBlobStorage::TEvVGetResult>> VGetsResults;

    using TEvCheckIntegrityResult = TEvBlobStorage::TEvCheckIntegrityResult;
    std::unique_ptr<TEvCheckIntegrityResult> PendingResult;

    void ReplyAndDie(NKikimrProto::EReplyStatus status) override {
        if (status != NKikimrProto::OK) {
            PendingResult.reset(NActors::NewEvent<TEvCheckIntegrityResult>(status));
            PendingResult->ErrorReason = ErrorReason;
            PendingResult->PlacementStatus = TEvCheckIntegrityResult::PS_UNKNOWN;
            PendingResult->DataStatus = TEvCheckIntegrityResult::DS_UNKNOWN;
        }

        PendingResult->Id = Id;
        PendingResult->Erasure = Info->Type.GetErasure();
        SendResponseAndDie(std::move(PendingResult));
    }

    TString DumpLayout() const {
        TStringStream str;
        PartLayout.Output(str, Info->Type);
        return str.Str();
    }

    bool IsValidResult(const TEvBlobStorage::TEvVGetResult& msg) const {
        if (!msg.Record.ResultSize()) {
            return false;
        }
        for (const auto& item : msg.Record.GetResult()) {
            const auto id = LogoBlobIDFromLogoBlobID(item.GetBlobID());
            if (!item.HasBlobID() || !item.HasStatus() || id.FullID() != Id || id.PartId() > Info->Type.TotalPartCount()) {
                return false;
            }
            switch (item.GetStatus()) {
                case NKikimrProto::NODATA:
                    break;
                case NKikimrProto::OK:
                    if (!id.PartId() || item.GetShift() || msg.GetBlobSize(item) != Info->Type.PartSize(id)) {
                        return false;
                    }
                    break;
                case NKikimrProto::NOT_YET:
                case NKikimrProto::CORRUPTED: // the disk can neither read this part nor restore it from other disks
                    if (!id.PartId()) {
                        return false;
                    }
                    break;
                default:
                    return false;
            }
        }
        return true;
    }

    void UpdateFromResponseData(TEvBlobStorage::TEvVGetResult* ev,
            const NKikimrBlobStorage::TQueryResult& result, ui32 diskIdx) {
        const auto status = result.GetStatus();
        const ui32 partId = LogoBlobIDFromLogoBlobID(result.GetBlobID()).PartId();
        switch (status) {
            case NKikimrProto::OK:
                PartLayout.AddItem(diskIdx, partId - 1, Info->Type);
                PartLayoutWithNotYet.AddItem(diskIdx, partId - 1, Info->Type);
                PartsData.Parts[partId - 1].push_back(std::make_pair(diskIdx, ev->GetBlobData(result)));
                break;

            case NKikimrProto::NOT_YET:
                PartLayoutWithNotYet.AddItem(diskIdx, partId - 1, Info->Type);
                break;

            default:
                break;
        }
    }

    void Handle(TEvBlobStorage::TEvVGetResult::TPtr &ev) {
        ProcessReplyFromQueue(ev->Get());

        const NKikimrBlobStorage::TEvVGetResult& record = ev->Get()->Record;

        const TVDiskID vDiskId = VDiskIDFromVDiskID(record.GetVDiskID());
        const ui32 idxInSubgroup = Info->GetTopology().GetIdxInSubgroup(vDiskId, Id.Hash());
        if (ev->Cookie != TVDiskIdShort(vDiskId).GetRaw() || idxInSubgroup >= Info->Type.BlobSubgroupSize() ||
                VGetsResults.contains(idxInSubgroup)) {
            ErrorReason = "Unexpected TEvVGetResult in integrity check";
            return ReplyAndDie(NKikimrProto::ERROR);
        }
        --VGetsInFlight;

        auto* msg = ev->Get();
        auto status = record.GetStatus();
        if (!TGroupQuorumTracker::IsValidStatus(status) || (status == NKikimrProto::OK && !IsValidResult(*msg))) {
            DSP_LOG_ERROR_S("BPG78", "Invalid integrity check reply from " << vDiskId << " for " << Id);
            status = NKikimrProto::ERROR;
            msg->Record.SetStatus(status);
        }

        switch (NKikimrProto::EReplyStatus newStatus = QuorumTracker.ProcessReply(vDiskId, status)) {
            case NKikimrProto::ERROR:
                ErrorReason = "Group is disintegrated or has network problems";
                ReplyAndDie(NKikimrProto::ERROR);
                return;

            case NKikimrProto::OK:
            case NKikimrProto::UNKNOWN:
                break;

            default:
                Y_ABORT("unexpected newStatus# %s", NKikimrProto::EReplyStatus_Name(newStatus).data());
        }

        if (status == NKikimrProto::OK) {
            for (size_t i = 0; i < record.ResultSize(); ++i) {
                UpdateFromResponseData(msg, record.GetResult(i), idxInSubgroup);
            }
        } else {
            HasErrorDisks = true;
        }

        VGetsResults[idxInSubgroup] = ev->Release();

        if (!VGetsInFlight) {
            Analyze();
        }
    }

    void Analyze() {
        PendingResult.reset(NActors::NewEvent<TEvCheckIntegrityResult>(NKikimrProto::OK));
        PendingResult->DataStatus = TEvCheckIntegrityResult::DS_UNKNOWN;

        const TBlobStorageGroupInfo::TSubgroupVDisks faultyDisks(&Info->GetTopology());
        const auto state = Info->GetGeometryBlobStateWithoutLayoutCheck(PartLayout, faultyDisks);

        switch (state) {
            case TBlobStorageGroupInfo::EBS_DISINTEGRATED:
                ErrorReason = "Group is disintegrated or has network problems";
                ReplyAndDie(NKikimrProto::ERROR);
                return;

            case TBlobStorageGroupInfo::EBS_FULL:
                PendingResult->PlacementStatus = TEvCheckIntegrityResult::PS_OK;
                break;

            case TBlobStorageGroupInfo::EBS_RECOVERABLE_FRAGMENTARY:
            case TBlobStorageGroupInfo::EBS_UNRECOVERABLE_FRAGMENTARY:
            case TBlobStorageGroupInfo::EBS_RECOVERABLE_DOUBTED: {
                const auto stateNotYet = Info->GetGeometryBlobStateWithoutLayoutCheck(PartLayoutWithNotYet, faultyDisks);

                if (stateNotYet == TBlobStorageGroupInfo::EBS_FULL) {
                    PendingResult->PlacementStatus = TEvCheckIntegrityResult::PS_REPLICATION_IN_PROGRESS;
                } else if (state == TBlobStorageGroupInfo::EBS_RECOVERABLE_FRAGMENTARY) {
                    PendingResult->PlacementStatus = TEvCheckIntegrityResult::PS_BLOB_IS_RECOVERABLE;
                } else if (HasErrorDisks) {
                    PendingResult->PlacementStatus = TEvCheckIntegrityResult::PS_UNKNOWN;
                } else {
                    PendingResult->PlacementStatus = TEvCheckIntegrityResult::PS_BLOB_IS_LOST;
                }
                break;
            }
        }

        char separator = SingleLine ? ' ' : '\n';

        const auto& dataChecker = Info->GetTopology().GetDataIntegrityChecker();
        const ui32 maxRestores = Info->Type.GetErasure() == TBlobStorageGroupType::Erasure8Plus2Block ? 100 : 0;
        auto partsState = dataChecker.GetDataState(Id, PartsData, separator, maxRestores);

        if (partsState.IsOk) {
            PendingResult->DataStatus = (PendingResult->PlacementStatus == TEvCheckIntegrityResult::PS_UNKNOWN) ?
                TEvCheckIntegrityResult::DS_UNKNOWN : TEvCheckIntegrityResult::DS_OK;
        } else {
            PendingResult->DataStatus = TEvCheckIntegrityResult::DS_ERROR;
        }

        const bool omitDataInfo = OmitDataInfoUnlessError
            && PendingResult->PlacementStatus == TEvCheckIntegrityResult::PS_OK
            && PendingResult->DataStatus == TEvCheckIntegrityResult::DS_OK;
        if (!omitDataInfo) {
            TStringStream str;
            str << "Disks:" << separator;
            for (ui32 diskIdx = 0; diskIdx < Info->Type.BlobSubgroupSize(); ++diskIdx) {
                auto vDiskIdShort = Info->GetTopology().GetVDiskInSubgroup(diskIdx, Id.Hash());
                str << diskIdx << ": " << Info->CreateVDiskID(vDiskIdShort);
                if (auto it = VGetsResults.find(diskIdx); it != VGetsResults.end()) {
                    const auto& msg = *it->second;
                    str << " " << NKikimrProto::EReplyStatus_Name(msg.Record.GetStatus());
                    for (const auto& result : msg.Record.GetResult()) {
                        str << " {Part " << LogoBlobIDFromLogoBlobID(result.GetBlobID()).PartId()
                            << " " << NKikimrProto::EReplyStatus_Name(result.GetStatus())
                            << " " << result.GetSize() << "/" << result.GetFullDataSize()
                            << "}";
                    }
                }
                str << separator;
            }

            PendingResult->DataInfo = str.Str();
            PendingResult->DataInfo += partsState.DataInfo;
        }

        ReplyAndDie(NKikimrProto::OK);
    }

    std::unique_ptr<IEventBase> RestartQuery(ui32 counter) override {
        ++*Mon->NodeMon->RestartCheckIntegrity;

        auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvCheckIntegrity>(
            Id, Deadline, GetHandleClass, SingleLine, OmitDataInfoUnlessError);
        ev->RestartCounter = counter;
        return ev;
    }

public:
    ::NMonitoring::TDynamicCounters::TCounterPtr& GetActiveCounter() const override {
        return Mon->ActiveCheckIntegrity;
    }

    ERequestType GetRequestType() const override {
        return ERequestType::CheckIntegrity;
    }

    TBlobStorageGroupCheckIntegrityRequest(TBlobStorageGroupCheckIntegrityParameters& params)
        : TBlobStorageGroupRequestActor(params)
        , Id(params.Common.Event->Id)
        , Deadline(params.Common.Event->Deadline)
        , GetHandleClass(params.Common.Event->GetHandleClass)
        , SingleLine(params.Common.Event->SingleLine)
        , OmitDataInfoUnlessError(params.Common.Event->OmitDataInfoUnlessError)
        , QuorumTracker(Info.Get())
    {}

    void Bootstrap() override {
        PartsData.Parts.resize(Info->Type.TotalPartCount());

        for (const auto& vdisk : Info->GetVDisks()) {
            auto vDiskId = Info->GetVDiskId(vdisk.OrderNumber);
            if (Info->IsFailRealmExcluded(vDiskId.FailRealm)) {
                continue;
            }

            if (!Info->BelongsToSubgroup(vDiskId, Id.Hash())) {
                continue;
            }

            auto vGet = TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(
                vDiskId, Deadline, GetHandleClass, TEvBlobStorage::TEvVGet::EFlags::ShowInternals);
            vGet->AddExtremeQuery(Id, 0, 0);

            SendToQueue(std::move(vGet), TVDiskIdShort(vDiskId).GetRaw());
            ++VGetsInFlight;
        }

        Become(&TBlobStorageGroupCheckIntegrityRequest::StateWait);
    }

    STATEFN(StateWait) {
        if (ProcessEvent(ev)) {
            return;
        }
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvBlobStorage::TEvVGetResult, Handle);
        }
    }
};

IActor* CreateBlobStorageGroupCheckIntegrityRequest(TBlobStorageGroupCheckIntegrityParameters params) {
    return new TBlobStorageGroupCheckIntegrityRequest(params);
}

} //NKikimr
