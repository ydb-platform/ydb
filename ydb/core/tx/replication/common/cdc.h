#pragma once

namespace Ydb::Topic {
    class DescribeTopicResult;
}

namespace NKikimr::NReplication {

bool HasFixedCdcPartitions(const Ydb::Topic::DescribeTopicResult& topic);

}
