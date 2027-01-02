#include "cdc.h"

#include <ydb/public/api/protos/ydb_topic.pb.h>

#include <util/generic/hash_set.h>

namespace NKikimr::NReplication {

bool HasFixedCdcPartitions(const Ydb::Topic::DescribeTopicResult& topic) {
    const auto& settings = topic.partitioning_settings().auto_partitioning_settings();
    if (topic.partitions().empty() || settings.strategy() != Ydb::Topic::AUTO_PARTITIONING_STRATEGY_DISABLED) {
        return false;
    }

    THashSet<i64> ids;
    for (const auto& partition : topic.partitions()) {
        const bool activeUnsplit = partition.active()
            && partition.parent_partition_ids().empty()
            && partition.child_partition_ids().empty();
        const auto id = partition.partition_id();
        if (!activeUnsplit || id < 0 || id >= topic.partitions_size() || !ids.insert(id).second) {
            return false;
        }
    }

    return true;
}

}
