#pragma once

#include <ydb/core/base/blobstorage.h>
#include <ydb/core/blobstorage/base/blobstorage_vdiskid.h>
#include <ydb/core/protos/blobstorage.pb.h>

#include <google/protobuf/any.pb.h>

#include <util/generic/vector.h>

#include <utility>

namespace NKikimr {

inline constexpr ui32 VDiskLeaderElectionProtocolVersion = 1;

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

struct TEvVDiskLeaderElected : TEventLocal<TEvVDiskLeaderElected, TEvBlobStorage::EvVDiskLeaderElected> {
    TVDiskID LeaderId;
    ui64 Term;
    ui64 LeaderRunGuid;

    TEvVDiskLeaderElected(const TVDiskID& leaderId, ui64 term, ui64 leaderRunGuid)
        : LeaderId(leaderId)
        , Term(term)
        , LeaderRunGuid(leaderRunGuid)
    {}
};

struct TEvVDiskLeaderRemoved : TEventLocal<TEvVDiskLeaderRemoved, TEvBlobStorage::EvVDiskLeaderRemoved> {
    TVDiskID LeaderId;
    ui64 Term;
    ui64 LeaderRunGuid;
    EVDiskLeaderRemovalReason Reason;

    TEvVDiskLeaderRemoved(const TVDiskID& leaderId, ui64 term, ui64 leaderRunGuid,
            EVDiskLeaderRemovalReason reason)
        : LeaderId(leaderId)
        , Term(term)
        , LeaderRunGuid(leaderRunGuid)
        , Reason(reason)
    {}
};

struct TEvVDiskLeaderQuorumChanged : TEventLocal<TEvVDiskLeaderQuorumChanged,
        TEvBlobStorage::EvVDiskLeaderQuorumChanged> {
    TVDiskID LeaderId;
    ui64 Term;
    ui64 LeaderRunGuid;
    ui64 QuorumEpoch;
    TVector<TVDiskID> ConnectedVDisks;
    bool HasQuorum;

    TEvVDiskLeaderQuorumChanged(const TVDiskID& leaderId, ui64 term, ui64 leaderRunGuid,
            ui64 quorumEpoch, TVector<TVDiskID> connectedVDisks, bool hasQuorum)
        : LeaderId(leaderId)
        , Term(term)
        , LeaderRunGuid(leaderRunGuid)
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
