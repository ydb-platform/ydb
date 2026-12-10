#pragma once

#include <library/cpp/json/json_value.h>

#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <functional>

namespace NKqpProto {
class TKqpStatsQuery;
}

namespace NYql::NDqProto {
class TDqExecutionStats;
}

namespace NKikimr::NKqp {

using TColumnNameResolver = std::function<TStringBuf(ui32 columnId)>;
using TColumnResolverFactory = std::function<TColumnNameResolver(ui32 stageId)>;

TString SerializeTxPlans(const TVector<const TString>& txPlans, const TString commonPlanInfo = "",
    const TString& queryStats = "", const NJson::TJsonValue& optimizerStats = {});

/*
 * Fill stages in given txPlan with ExecutionStats fields. Each plan stage stores StageGuid which is
 * used to find corresponding TKqpStatsExecution object.
 */
TString AddExecStatsToTxPlan(const TString& txPlan, const NYql::NDqProto::TDqExecutionStats& stats, bool newRboEnabled,
                             const TColumnResolverFactory& makeColumnResolver = {},
                             const NJson::TJsonValue& runtimeShuffles = {});

// Runtime hash functions keyed by consumer stage GUID and physical input index.
void ApplyRboRuntimeShuffles(NJson::TJsonValue& plan, const NJson::TJsonValue& runtimeShuffles);

// Select the serializer from the actual transaction plan format, which may
// differ from the configured optimizer after fallback. Callers supply plans
// from one compiled query (the data-loading part for split CTAS); scripting
// serializes each subquery separately before assembling the script plan.
TString SerializeAnalyzePlan(const NKqpProto::TKqpStatsQuery& queryStats, const TString& poolId = "", bool enableCompilerOptimizations = false);

TString SerializeScriptPlan(const TVector<const TString>& queryPlans);

// Shared runtime query statistics, published under the root Query node's Stats.
NJson::TJsonValue BuildQueryStats(const NKqpProto::TKqpStatsQuery& queryStats, const TString& poolId);

// Attach the memory samples from the executions that produced each RBO result.
void AddRboQueryMemory(NJson::TJsonValue& root, const NKqpProto::TKqpStatsQuery& queryStats);

TString SerializeRBOExplainPlan(NJson::TJsonValue txPlan, const NJson::TJsonValue& queryStats = {}, bool enableCompilerOptimizations = false);
TString SerializeRBOAnalyzePlan(const TVector<const TString>& txPlans, const NKqpProto::TKqpStatsQuery& queryStats, const TString& poolId = "", bool enableCompilerOptimizations = false);

} // namespace NKikimr::NKqp
