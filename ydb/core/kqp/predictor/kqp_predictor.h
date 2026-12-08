#pragma once
#include <ydb/library/accessor/accessor.h>
#include <ydb/library/yql/dq/proto/dq_tasks.pb.h>

#include <util/generic/hash_set.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <optional>

namespace NYql {
    class TExprNode;
    struct TExprContext;

    namespace NNodes {
        class TDqConnection;
    }
}

namespace NKikimr::NKqp {
class TRequestPredictor;

class TStagePredictor {
private:
    YDB_READONLY_FLAG(HasFinalCombiner, false);
    YDB_READONLY_FLAG(HasStateCombiner, false);
    YDB_READONLY(ui32, GroupByKeysCount, 0);

    YDB_READONLY_FLAG(HasCondense, false);
    YDB_READONLY(ui32, NodesCount, 0);

    YDB_READONLY_FLAG(HasSort, false);
    YDB_READONLY_FLAG(HasMapJoin, false);
    YDB_READONLY_FLAG(HasUdf, false);
    YDB_READONLY_FLAG(HasFilter, false);
    YDB_READONLY_FLAG(HasTop, false);
    YDB_READONLY_FLAG(HasRangeScan, false);
    YDB_READONLY_FLAG(HasLookup, false);
    YDB_READONLY_FLAG(HasWatermarkGenerator, false);
    YDB_OPT(ui64, WatermarkGeneratorIdleTimeoutUs);
    THashSet<TString> WasmUdfModules_;

    YDB_READONLY(double, InputDataPrediction, 1);
    YDB_READONLY(double, OutputDataPrediction, 1);
    YDB_OPT(double, LevelDataPrediction);
    YDB_READONLY(ui32, StageLevel, 0);
    std::vector<double> InputDataVolumes;
    void Prepare();
    friend class TRequestPredictor;
public:
    void Scan(const TIntrusivePtr<NYql::TExprNode>& stageNode);
    void AcceptInputStageInfo(const TStagePredictor& info, const NYql::NNodes::TDqConnection& connection);
    void SerializeToKqpSettings(NYql::NDqProto::TProgram::TSettings& kqpProto) const;
    bool DeserializeFromKqpSettings(const NYql::NDqProto::TProgram::TSettings& kqpProto);
    TVector<TString> GetWasmUdfModules() const;
    static ui32 GetUsableThreads();
    static ui32 GetPossibleMaxLimitThreads();
    bool NeedLLVM() const;
    ui32 CalcTasksOptimalCount(const ui32 availableThreadsCount, const ui32 nodesCount, const std::optional<ui32> previousStageTasksCount) const;
};

}
