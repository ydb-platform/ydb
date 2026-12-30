#pragma once

#include <ydb/core/kqp/common/simple/generic_plan.h>
#include <ydb/core/kqp/common/simple/table_bindings.h>
#include <ydb/core/kqp/opt/kqp_generic_plan.h>
#include <ydb/core/kqp/tracing/kqp_compile_trace.h>

#include <functional>
#include <memory>
#include <utility>

namespace NKikimr::NKqp {

// One lookup per compile attempt. A hit returns a bound prepared query. On a miss
// the same object receives the optimizer's capture and builds a plan for publication.
class TGenericPlanLookup final : public TGenericPlanner {
public:
    using TQueryResult = NYql::IKikimrGateway::TQueryResult;
    using TAsyncQueryResult = NYql::IKikimrAsyncResult<TQueryResult>;
    using TPrepare = std::function<TIntrusivePtr<TAsyncQueryResult>()>;
    using TMetadata = NYql::IKikimrGateway::TTableMetadataResult;
    struct TTableLoader {
        std::function<NThreading::TFuture<TMetadata>(const TString&)> Schema;
        std::function<NThreading::TFuture<TMetadata>(const NYql::TKikimrTableMetadataPtr&)> Statistics;
    };

    TGenericPlanLookup(std::shared_ptr<const TGenericPlanSettings> settings, TTableBindings::TPtr bindings, TStringBuf logicalText)
        : Settings(std::move(settings))
        , Bindings(std::move(bindings))
        , LogicalText(logicalText)
    {}

    static std::shared_ptr<TGenericPlanLookup> TryCreate(std::shared_ptr<const TGenericPlanSettings> settings, TStringBuf sql,
        const TTableBindings::TLimits& limits);

    static TIntrusivePtr<TAsyncQueryResult> ReuseOrPrepare(std::shared_ptr<TGenericPlanLookup> lookup,
        TTableLoader loader, const TString& sql, TCompileTrace::TPtr trace,
        TPrepare prepare);

    TGenericPlanResult TakeResult() { return std::exchange(Result, {}); }

private:
    class TReuse;

    void StorePlan(const NKikimrKqp::TPreparedQuery& query, const NYql::TKikimrTablesData& tables,
        const TTableParameters& parameters, bool allowCache,
        const TMaybe<TString>& commandTagName, bool compareStatistics) override;

    const std::shared_ptr<const TGenericPlanSettings> Settings;
    const TTableBindings::TPtr Bindings;
    const TString LogicalText;
    TGenericPlanResult Result;
};

} // namespace NKikimr::NKqp
