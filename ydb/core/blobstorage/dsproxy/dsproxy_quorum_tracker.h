#pragma once

#include "defs.h"

#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_sets.h>

namespace NKikimr {

    class TGroupQuorumTracker {
        using EQuorum = TBlobStorageGroupInfo::EQuorum;

        const TBlobStorageGroupInfo *Info;
        const EQuorum Quorum;
        TIntrusivePtr<TBlobStorageGroupInfo> Promotion;

        // a set of disks that replied successfully (with OK)
        TBlobStorageGroupInfo::TGroupVDisks SuccessfulDisks;

        // a set of disks that replied with error (not OK, suddenly)
        TBlobStorageGroupInfo::TGroupVDisks ErroneousDisks;

        // per-vdisk record for VDisks that replied with success
        struct TVDiskInfo {
            TMonotonic ExpireTimestamp; // when the disk successful response expires
            std::optional<ui64> IncarnationGuid;
            ui32 NumMismatches; // received by DS proxy before sending the request that the disk replied to
        };
        std::map<TVDiskID, TVDiskInfo> VDiskMap;

        struct TSentRequest {
            TMonotonic Timestamp;
            ui32 NumMismatches = 0;
        };
        std::vector<TSentRequest> SentRequests; // the last one for each VDisk, by order number
        ui32 NumResendsRemain;
        ui32 NumStatusRemain;

    public:
        TGroupQuorumTracker(const TBlobStorageGroupInfo *info, EQuorum quorum = EQuorum::ReadWrite)
            : Info(info)
            , Quorum(quorum)
            , SuccessfulDisks(&Info->GetTopology())
            , ErroneousDisks(&Info->GetTopology())
            , SentRequests(Info->GetTotalVDisksNum())
            , NumResendsRemain(Info->GetTotalVDisksNum())
            , NumStatusRemain(2 * Info->GetTotalVDisksNum())
        {}

        // Both configurations must see the same set of fresh replies, including after
        // cooldown checks and recovery epoch changes invalidate individual replies.
        bool RequirePromotionQuorum() {
            const auto& state = Info->GetMirror3dcState();
            const auto next = RecoveringComplete({state.State, state.FailRealmStates});
            if (Info->Type.GetErasure() != TBlobStorageGroupType::ErasureMirror3dc || !next) {
                return false;
            }
            TBlobStorageGroupInfo::TDynamicInfo dynamic(Info->GroupID, Info->GroupGeneration);
            dynamic.Mirror3dcState = {next->State, next->Realms};
            dynamic.ServiceIdForOrderNumber.resize(Info->GetTotalVDisksNum());
            Promotion = MakeIntrusive<TBlobStorageGroupInfo>(Info->PickTopology(), std::move(dynamic), TString(),
                TMaybe<TKikimrScopeId>(), NPDisk::DEVICE_TYPE_UNKNOWN);
            return true;
        }

        // Metadata writes require a quorum of their recipients.
        void ExcludeDisk(const TVDiskID& disk) {
            ErroneousDisks |= TBlobStorageGroupInfo::TGroupVDisks(&Info->GetTopology(), disk);
        }

        void Output(IOutputStream &out) {
            out << "{Erroneous# ";
            ErroneousDisks.Output(out);
            out << " Successful# ";
            SuccessfulDisks.Output(out);
            out << "}";
        }

        TString ToString() {
            TStringStream str;
            Output(str);
            return str.Str();
        }

        static bool IsValidStatus(NKikimrProto::EReplyStatus status) {
            return status == NKikimrProto::OK || status == NKikimrProto::ERROR ||
                status == NKikimrProto::VDISK_ERROR_STATE || status == NKikimrProto::OUT_OF_SPACE;
        }

        NKikimrProto::EReplyStatus ProcessReply(const TVDiskID& from, NKikimrProto::EReplyStatus status) {
            // should be handled in CheckForTermErrors
            Y_ABORT_UNLESS(status != NKikimrProto::RACE && status != NKikimrProto::BLOCKED && status != NKikimrProto::DEADLINE);

            Y_ABORT_UNLESS(IsValidStatus(status),
                "unexpected status# %s", NKikimrProto::EReplyStatus_Name(status).data());

            const auto& mask = TBlobStorageGroupInfo::TGroupVDisks(&Info->GetTopology(), from);
            if (status == NKikimrProto::OK) {
                SuccessfulDisks |= mask;
                ErroneousDisks -= mask;
            } else {
                ErroneousDisks |= mask;
                SuccessfulDisks -= mask;
            }

            return CalculateStatus();
        }

        NKikimrProto::EReplyStatus CalculateStatus() {
            if (!Info->CheckFailureModelForGroup(ErroneousDisks, Quorum)
                    || (Promotion && !Promotion->CheckFailureModelForGroup(ErroneousDisks, Quorum))) {
                return NKikimrProto::ERROR;
            }
            return Info->CheckQuorumForGroup(SuccessfulDisks, Quorum)
                && (!Promotion || Promotion->CheckQuorumForGroup(SuccessfulDisks, Quorum))
                ? NKikimrProto::OK : NKikimrProto::UNKNOWN;
        }

        // Has to be called right before sending any request answered through ProcessReplyWithCooldown. The successful response
        // expires in VDiskCooldownTimeoutOnProxy since this moment, no matter how long it takes to arrive.
        // numMismatches is the number of recovery epoch mismatches received so far, here and in ProcessReplyWithCooldown. The
        // response counts only if the request was sent after the last of them, so that the disk still had its data by then.
        // A VDisk of an older version doesn't send its GUID when it has already executed the command. The status can't confirm
        // such a response, so the command is sent again instead.
        void RequestSent(const TVDiskID& to, TMonotonic now, ui32 numMismatches = 0) {
            SentRequests[Info->GetOrderNumber(to)] = {now, numMismatches};
        }

        NKikimrProto::EReplyStatus ProcessReplyWithCooldown(const TVDiskID& from, NKikimrProto::EReplyStatus status,
                TMonotonic now, std::optional<ui64> incarnationGuid, std::vector<TVDiskID>& queryStatus,
                std::vector<TVDiskID>& resend, ui32 numMismatches = 0) {
            if (status == NKikimrProto::OK) {
                auto& info = VDiskMap[from];
                const auto& request = SentRequests[Info->GetOrderNumber(from)];
                info.ExpireTimestamp = request.Timestamp + VDiskCooldownTimeoutOnProxy;
                info.NumMismatches = request.NumMismatches;
                if (!info.IncarnationGuid) {
                    info.IncarnationGuid = incarnationGuid;
                } else if (info.IncarnationGuid != incarnationGuid) {
                    if (NumResendsRemain) {
                        --NumResendsRemain;
                        resend.push_back(from);
                        VDiskMap.erase(from);
                        return NKikimrProto::UNKNOWN;
                    } else {
                        status = NKikimrProto::ERROR;
                    }
                }
            }

            status = ProcessReply(from, status);
            if (status == NKikimrProto::OK) {
                for (auto& [vdiskId, info] : VDiskMap) {
                    if (info.ExpireTimestamp == TMonotonic::Max()) {
                        continue; // the confirmation is already requested
                    }
                    const bool mismatch = info.NumMismatches != numMismatches;
                    if (info.ExpireTimestamp <= now || mismatch) {
                        const auto& mask = TBlobStorageGroupInfo::TGroupVDisks(&Info->GetTopology(), vdiskId);
                        SuccessfulDisks -= mask;
                        info.ExpireTimestamp = TMonotonic::Max();
                        status = NKikimrProto::UNKNOWN;
                        auto& requests = info.IncarnationGuid ? queryStatus : resend;
                        ui32& numRequestsRemain = info.IncarnationGuid ? NumStatusRemain : NumResendsRemain;
                        if (mismatch) { // these requests are limited by the number of epoch changes
                            requests.push_back(vdiskId);
                        } else if (numRequestsRemain) {
                            --numRequestsRemain;
                            requests.push_back(vdiskId);
                        } else {
                            ErroneousDisks += mask;
                        }
                    }
                }
                if (status == NKikimrProto::UNKNOWN) {
                    status = CalculateStatus();
                }
            }
            return status;
        }
    };

} // NKikimr
