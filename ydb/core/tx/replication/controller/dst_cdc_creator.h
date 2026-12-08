#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/library/actors/core/actorsystem_fwd.h>
#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/fwd.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/control_plane.h>

#include <optional>

namespace NKikimr::NReplication::NController {

enum class EConsistencyLevel;

struct TDstCdcSettings {
    TPathId TablePathId;
    Ydb::Table::ChangefeedDescription SourceStream;
    TString Consumer;
    TPathId StreamPathId;
    TPathId TopicPathId;
};

NActors::IActor* CreateDstCdcCreator(const NActors::TActorId& parent, ui64 schemeShardId, const NActors::TActorId& proxy, const TString& database,
    const TPathId& replicationPathId, ui64 rid, ui64 tid, const TString& srcPath, EConsistencyLevel consistency, TDstCdcSettings&& settings);

struct TCdcCreation {
    enum class EPath { Table, Stream, Topic };

    TDstCdcSettings Settings;
    ui64 InitialCreateTxId = 0;
    ui64 TableVersion = 0;
    ui64 TablePartitionCount = 0;
    bool ActivateOnDetach = false;
    bool NeedsTopicSetup = false;
    NKikimrSchemeOp::TCreateCdcStream Definition;
    NKikimrPQ::TPQTabletConfig Topic;
    TString TablePath;
    EPath Describe = EPath::Table;
    struct TRefusal {
        NKikimrSchemeOp::TModifyScheme Proposal;
        NKikimrScheme::EStatus Status;
        TString Reason;
    };
    std::optional<TRefusal> Refusal;

    bool RememberRefusal(const NKikimrSchemeOp::TModifyScheme& proposal, NKikimrScheme::EStatus status, const TString& reason);
    bool MatchesSource(const NYdb::NTable::TTableDescription& table) const;
    bool Prepare(const NYdb::NTopic::TTopicDescription& topic, TString& error);
    bool SetTopicSetup(const NKikimrPQ::TPQTabletConfig& config, TString& error);
    bool CheckTable(const NKikimrScheme::TEvDescribeSchemeResult& record,
        const TPathId& replicationPathId, ui64 schemeShardId, EConsistencyLevel consistency, TString& owner, TString& error);
    bool CheckStream(const NKikimrScheme::TEvDescribeSchemeResult& record, ui64 schemeShardId,
        const TString& owner, TString& error);
    bool CheckTopic(const NKikimrScheme::TEvDescribeSchemeResult& record, ui64 schemeShardId,
        const TString& owner, TString& error);
    void FillCreate(NKikimrSchemeOp::TModifyScheme& tx) const;
    void FillTopicSetup(NKikimrSchemeOp::TModifyScheme& tx,
        const NKikimrScheme::TEvDescribeSchemeResult& record) const;
};

}
