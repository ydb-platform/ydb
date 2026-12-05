#include "kqp_write_stats.h"

namespace NKikimr::NKqp {

TWriteStatsAccumulator::TWriteStatsAccumulator(NYql::NDqProto::TDqTaskStats& stats)
    : Stats(stats)
{
    if (Stats.HasExtra()) {
        Stats.GetExtra().UnpackTo(&Extra);
    }
}

NYql::NDqProto::TDqTableStats& TWriteStatsAccumulator::Table(const TString& path) {
    // A direct writer can append to a compute actor report, or only contribute lock stats.
    if (Tables.empty()) {
        for (size_t i = 0; i < Stats.TablesSize(); ++i) {
            Tables[Stats.GetTables(i).GetTablePath()] = i;
        }
    }
    auto [it, inserted] = Tables.try_emplace(path, Stats.TablesSize());
    if (inserted) {
        Stats.AddTables()->SetTablePath(path);
    }
    return *Stats.MutableTables(it->second);
}

NKqpProto::TKqpLockStats& TWriteStatsAccumulator::LockStats() {
    return *Extra.MutableLockStats();
}

void TWriteStatsAccumulator::Finish() {
    Stats.MutableExtra()->PackFrom(Extra);
}

} // namespace NKikimr::NKqp
