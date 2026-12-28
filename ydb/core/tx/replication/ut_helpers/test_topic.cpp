#include "test_topic.h"
#include "test_env.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_replication.h>

namespace NKikimr::NReplication::NTestHelpers {

std::optional<TDuration> DescribeTopicLag(TEnv<true>& env, const TString& replication, const TString& target,
        bool includeStats)
{
    NYdb::NReplication::TReplicationClient client(env.GetDriver());
    auto result = env.RunCall([&] {
        return client.DescribeReplication(replication, NYdb::NReplication::TDescribeReplicationSettings()
            .IncludeStats(includeStats)).ExtractValueSync();
    });
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    for (const auto& item : result.GetReplicationDescription().GetItems()) {
        if (item.DstPath == target) {
            return item.Stats.GetLag();
        }
    }
    UNIT_FAIL("Missing replication target " << target);
    return std::nullopt;
}

void TTestTopicDescription::SerializeTo(NKikimrSchemeOp::TPersQueueGroupDescription& proto) const {
    proto.SetName(Name);
    proto.SetTotalGroupCount(1);

    auto& pq = *proto.MutablePQTabletConfig();
    auto& p = *pq.MutablePartitionConfig();
    p.SetLifetimeSeconds(3600);
}

THolder<NKikimrSchemeOp::TPersQueueGroupDescription> MakeTopicDescription(const TTestTopicDescription& desc) {
    auto result = MakeHolder<NKikimrSchemeOp::TPersQueueGroupDescription>();
    desc.SerializeTo(*result);
    return result;
}

}
