#pragma once

#include <ydb/core/base/blobstorage.h>
#include <ydb/core/blobstorage/base/blobstorage_vdiskid.h>
#include <ydb/core/protos/blobstorage.pb.h>

#include <google/protobuf/any.pb.h>

#include <utility>
#include <vector>

namespace NKikimr {

inline constexpr ui32 VDiskLeaderElectionProtocolVersion = 1;

template<typename T>
void FillVDiskLeaderElectionHeader(T& record, const TVDiskID& source, const TVDiskID& target,
        ui64 runGuid, ui64 cookie) {
    record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
    VDiskIDFromVDiskID(source, record.MutableSourceVDiskID());
    VDiskIDFromVDiskID(target, record.MutableTargetVDiskID());
    record.SetRunGuid(runGuid);
    record.SetCookie(cookie);
}

template<typename T>
bool CheckVDiskLeaderElectionHeader(const T& record, const TVDiskID& target, ui64 localRunGuid) {
    return record.GetProtocolVersion() == VDiskLeaderElectionProtocolVersion
        && record.HasSourceVDiskID() && record.HasTargetVDiskID() && target.SameDisk(record.GetTargetVDiskID())
        && record.GetRunGuid() && record.GetRunGuid() != localRunGuid && record.GetCookie();
}

struct TVDiskLeaderToken {
    TVDiskID LeaderId;
    ui64 Term = 0;
    ui64 LeaderRunGuid = 0;

    bool operator==(const TVDiskLeaderToken&) const = default;
};

struct TEvBlobStorage::TEvVDiskLeaderElectionHello : TEventPB<TEvVDiskLeaderElectionHello,
        NKikimrBlobStorage::TEvVDiskLeaderElectionHello, EvVDiskLeaderElectionHello> {};

struct TEvBlobStorage::TEvVDiskLeaderElectionHelloResult : TEventPB<TEvVDiskLeaderElectionHelloResult,
        NKikimrBlobStorage::TEvVDiskLeaderElectionHelloResult, EvVDiskLeaderElectionHelloResult> {};

struct TEvBlobStorage::TEvVDiskLeaderElectionRequestVote : TEventPB<TEvVDiskLeaderElectionRequestVote,
        NKikimrBlobStorage::TEvVDiskLeaderElectionRequestVote, EvVDiskLeaderElectionRequestVote> {};

struct TEvBlobStorage::TEvVDiskLeaderElectionRequestVoteResult : TEventPB<TEvVDiskLeaderElectionRequestVoteResult,
        NKikimrBlobStorage::TEvVDiskLeaderElectionRequestVoteResult, EvVDiskLeaderElectionRequestVoteResult> {};

struct TEvBlobStorage::TEvVDiskLeaderElectionHeartbeat : TEventPB<TEvVDiskLeaderElectionHeartbeat,
        NKikimrBlobStorage::TEvVDiskLeaderElectionHeartbeat, EvVDiskLeaderElectionHeartbeat> {};

struct TEvBlobStorage::TEvVDiskLeaderElectionHeartbeatResult : TEventPB<TEvVDiskLeaderElectionHeartbeatResult,
        NKikimrBlobStorage::TEvVDiskLeaderElectionHeartbeatResult, EvVDiskLeaderElectionHeartbeatResult> {};

struct TEvBlobStorage::TEvVDiskLeaderElectionLeaderRemoved : TEventPB<TEvVDiskLeaderElectionLeaderRemoved,
        NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved, EvVDiskLeaderElectionLeaderRemoved> {};

struct TEvBlobStorage::TEvVDiskLeaderElectionStateReport : TEventPB<TEvVDiskLeaderElectionStateReport,
        NKikimrBlobStorage::TEvVDiskLeaderElectionStateReport, EvVDiskLeaderElectionStateReport> {};

using EVDiskLeaderRemovalReason = NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::EReason;

struct TEvVDiskLeaderUpdateState : TEventLocal<TEvVDiskLeaderUpdateState, TEvBlobStorage::EvVDiskLeaderUpdateState> {
    ui64 StateSeq;
    google::protobuf::Any State;

    TEvVDiskLeaderUpdateState(ui64 stateSeq, google::protobuf::Any state)
        : StateSeq(stateSeq)
        , State(std::move(state))
    {}
};

struct TEvVDiskLeaderElected : TEventLocal<TEvVDiskLeaderElected, TEvBlobStorage::EvVDiskLeaderElected> {
    TVDiskLeaderToken Token;

    explicit TEvVDiskLeaderElected(TVDiskLeaderToken token)
        : Token(token)
    {}
};

struct TEvVDiskLeaderRemoved : TEventLocal<TEvVDiskLeaderRemoved, TEvBlobStorage::EvVDiskLeaderRemoved> {
    TVDiskLeaderToken Token;
    EVDiskLeaderRemovalReason Reason;

    TEvVDiskLeaderRemoved(TVDiskLeaderToken token, EVDiskLeaderRemovalReason reason)
        : Token(token)
        , Reason(reason)
    {}
};

struct TEvVDiskLeaderQuorumChanged : TEventLocal<TEvVDiskLeaderQuorumChanged,
        TEvBlobStorage::EvVDiskLeaderQuorumChanged> {
    TVDiskLeaderToken Token;
    ui64 QuorumEpoch;
    std::vector<TVDiskID> ConnectedVDisks;
    bool HasQuorum;

    TEvVDiskLeaderQuorumChanged(TVDiskLeaderToken token, ui64 quorumEpoch, std::vector<TVDiskID> connectedVDisks,
            bool hasQuorum)
        : Token(token)
        , QuorumEpoch(quorumEpoch)
        , ConnectedVDisks(std::move(connectedVDisks))
        , HasQuorum(hasQuorum)
    {}
};

struct TEvVDiskLeaderVDiskConnected : TEventLocal<TEvVDiskLeaderVDiskConnected,
        TEvBlobStorage::EvVDiskLeaderVDiskConnected> {
    TVDiskID VDiskId;
    ui64 RunGuid;
    ui64 ConnectionEpoch;
    ui64 StateSeq;
    google::protobuf::Any State;
    ui64 ConnectionCookie;

    TEvVDiskLeaderVDiskConnected(const TVDiskID& vdiskId, ui64 runGuid, ui64 connectionEpoch, ui64 stateSeq,
            google::protobuf::Any state, ui64 connectionCookie)
        : VDiskId(vdiskId)
        , RunGuid(runGuid)
        , ConnectionEpoch(connectionEpoch)
        , StateSeq(stateSeq)
        , State(std::move(state))
        , ConnectionCookie(connectionCookie)
    {}
};

struct TEvVDiskLeaderVDiskDisconnected : TEventLocal<TEvVDiskLeaderVDiskDisconnected,
        TEvBlobStorage::EvVDiskLeaderVDiskDisconnected> {
    TVDiskID VDiskId;
    ui64 RunGuid;
    ui64 ConnectionEpoch;

    TEvVDiskLeaderVDiskDisconnected(const TVDiskID& vdiskId, ui64 runGuid, ui64 connectionEpoch)
        : VDiskId(vdiskId)
        , RunGuid(runGuid)
        , ConnectionEpoch(connectionEpoch)
    {}
};

struct TEvVDiskLeaderVDiskStateChanged : TEventLocal<TEvVDiskLeaderVDiskStateChanged,
        TEvBlobStorage::EvVDiskLeaderVDiskStateChanged> {
    TVDiskID VDiskId;
    ui64 RunGuid;
    ui64 ConnectionEpoch;
    ui64 StateSeq;
    google::protobuf::Any State;

    TEvVDiskLeaderVDiskStateChanged(const TVDiskID& vdiskId, ui64 runGuid, ui64 connectionEpoch, ui64 stateSeq,
            google::protobuf::Any state)
        : VDiskId(vdiskId)
        , RunGuid(runGuid)
        , ConnectionEpoch(connectionEpoch)
        , StateSeq(stateSeq)
        , State(std::move(state))
    {}
};

} // namespace NKikimr
