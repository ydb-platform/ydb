#pragma once

#include <ydb/core/protos/kqp_stats.pb.h>
#include <ydb/library/yql/dq/actors/protos/dq_stats.pb.h>
#include <util/generic/hash.h>

namespace NKikimr::NKqp {

// One accumulator per report. Direct writers can append to a report populated by the compute actor.
class TWriteStatsAccumulator {
public:
    explicit TWriteStatsAccumulator(NYql::NDqProto::TDqTaskStats& stats);
    NYql::NDqProto::TDqTableStats& Table(const TString& path);
    NKqpProto::TKqpLockStats& LockStats();
    void Finish();

private:
    NYql::NDqProto::TDqTaskStats& Stats;
    THashMap<TString, int> Tables;
    NKqpProto::TKqpTaskExtraStats Extra;
};

} // namespace NKikimr::NKqp
