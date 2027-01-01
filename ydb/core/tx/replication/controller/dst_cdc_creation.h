#pragma once

#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/fwd.h>

namespace NKikimrPQ {
    class TPQTabletConfig;
}

namespace NKikimrScheme {
    class TEvDescribeSchemeResult;
}

namespace NKikimrSchemeOp {
    class TCreateCdcStream;
    class TModifyScheme;
}

namespace NYdb::inline Dev::NTopic {
    class TTopicDescription;
}

namespace Ydb::Table {
    class ChangefeedDescription;
}

namespace NKikimr::NReplication::NController {

enum class ECdcCreateFailure;
enum class EConsistencyLevel;

struct TCdcCreation {
    TCdcCreation(NKikimrSchemeOp::TCreateCdcStream& definition, NKikimrPQ::TPQTabletConfig& topic)
        : Definition(definition)
        , Topic(topic)
    {}

    struct {
        TPathId TablePathId;
        TPathId StreamPathId;
        TPathId TopicPathId;
        TString Consumer;
    } Settings;

    ui64 InitialCreateTxId = 0;
    ui64 TableVersion = 0;
    ui64 TablePartitionCount = 0;
    bool ActivateOnDetach = false;
    bool AttachExisting = false;
    bool Switchover = false;
    bool NeedsDisable = false;
    bool NeedsTopicSetup = false;
    NKikimrSchemeOp::TCreateCdcStream& Definition;
    NKikimrPQ::TPQTabletConfig& Topic;
    TString TablePath;

    bool MatchesSource(const NYdb::NTable::TTableDescription& table, const Ydb::Table::ChangefeedDescription& expected) const;
    static bool SupportsPartitions(const NYdb::NTopic::TTopicDescription& topic);
    bool Prepare(const NYdb::NTopic::TTopicDescription& topic, const Ydb::Table::ChangefeedDescription& source, TString& error);
    bool SetTopicSetup(const NKikimrPQ::TPQTabletConfig& config, TString& error);
    bool CheckTable(const NKikimrScheme::TEvDescribeSchemeResult& record,
        const TPathId& replicationPathId, ui64 schemeShardId, EConsistencyLevel consistency, TString& owner, TString& error);
    bool CheckStream(const NKikimrScheme::TEvDescribeSchemeResult& record, ui64 schemeShardId,
        const TString& owner, TString& error, ECdcCreateFailure& failure);
    bool CheckTopic(const NKikimrScheme::TEvDescribeSchemeResult& record, ui64 schemeShardId,
        const TString& owner, TString& error, ECdcCreateFailure& failure);
    void FillDisable(NKikimrSchemeOp::TModifyScheme& tx, ui64 topicVersion) const;
    void FillCreate(NKikimrSchemeOp::TModifyScheme& tx) const;
    void FillTopicSetup(NKikimrSchemeOp::TModifyScheme& tx,
        const NKikimrScheme::TEvDescribeSchemeResult& record) const;
};

}
