#include "aggr_common.h"
#include "aggr_keys.h"
#include "custom_registry.h"

#include <ydb/library/arrow_kernels/func_common.h>
#include <ydb/library/arrow_kernels/functions.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/compute/api.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/compute/registry_internal.h>
#include <util/system/yassert.h>
#include <ydb/library/conclusion/verify/verify.h>

#ifndef WIN32
#ifdef NO_SANITIZE_THREAD
#undef NO_SANITIZE_THREAD
#endif
#include <AggregateFunctions/AggregateFunctionAvg.h>
#include <AggregateFunctions/AggregateFunctionCount.h>
#include <AggregateFunctions/AggregateFunctionMinMaxAny.h>
#include <AggregateFunctions/AggregateFunctionNumRows.h>
#include <AggregateFunctions/AggregateFunctionSum.h>
#endif

namespace cp = ::arrow::compute;

using namespace NKikimr::NKernels;

namespace NKikimr::NArrow::NSSA {

static void RegisterMath(cp::FunctionRegistry* registry) {
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeMathUnary<TAcosh>(TAcosh::Name)).ok());
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeMathUnary<TAtanh>(TAtanh::Name)).ok());
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeMathUnary<TCbrt>(TCbrt::Name)).ok());
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeMathUnary<TCosh>(TCosh::Name)).ok());
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeConstNullary<TE>(TE::Name)).ok());
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeMathUnary<TErf>(TErf::Name)).ok());
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeMathUnary<TErfc>(TErfc::Name)).ok());
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeMathUnary<TExp>(TExp::Name)).ok());
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeMathUnary<TExp2>(TExp2::Name)).ok());
    // Temporarily disabled because of compilation error on Windows.
#if 0
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeMathUnary<TExp10>(TExp10::Name)).ok());
#endif
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeMathBinary<THypot>(THypot::Name)).ok());
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeMathUnary<TLgamma>(TLgamma::Name)).ok());
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeConstNullary<TPi>(TPi::Name)).ok());
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeMathUnary<TSinh>(TSinh::Name)).ok());
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeMathUnary<TSqrt>(TSqrt::Name)).ok());
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeMathUnary<TTgamma>(TTgamma::Name)).ok());
}

static void RegisterRound(cp::FunctionRegistry* registry) {
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeArithmeticUnary<TRound>(TRound::Name)).ok());
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeArithmeticUnary<TRoundBankers>(TRoundBankers::Name)).ok());
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeArithmeticUnary<TRoundToExp2>(TRoundToExp2::Name)).ok());
}

static void RegisterArithmetic(cp::FunctionRegistry* registry) {
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeArithmeticIntBinary<TGreatestCommonDivisor>(TGreatestCommonDivisor::Name)).ok());
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeArithmeticIntBinary<TLeastCommonMultiple>(TLeastCommonMultiple::Name)).ok());
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeArithmeticBinary<TModulo>(TModulo::Name)).ok());
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(MakeArithmeticBinary<TModuloOrZero>(TModuloOrZero::Name)).ok());
}

static void RegisterYdbCast(cp::FunctionRegistry* registry) {
    cp::internal::RegisterScalarCast(registry);
    YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(std::make_shared<YdbCastMetaFunction>()).ok());
}

static void RegisterCustomAggregates(cp::FunctionRegistry* registry) {
    YDB_ABORT_UNLESS_OR_THROW(
        registry->AddFunction(std::make_shared<TNumRows>(NAggregation::TAggregateFunction::GetFunctionName(NAggregation::EAggregate::NumRows)))
            .ok());
}

static void RegisterHouseAggregates(cp::FunctionRegistry* registry) {
#ifndef WIN32
    try {
        YDB_ABORT_UNLESS_OR_THROW(registry
                           ->AddFunction(std::make_shared<CH::WrappedAny>(
                               NAggregation::TAggregateFunction::GetHouseFunctionName(NAggregation::EAggregate::Some)))
                           .ok());
        YDB_ABORT_UNLESS_OR_THROW(registry
                           ->AddFunction(std::make_shared<CH::WrappedCount>(
                               NAggregation::TAggregateFunction::GetHouseFunctionName(NAggregation::EAggregate::Count)))
                           .ok());
        YDB_ABORT_UNLESS_OR_THROW(registry
                           ->AddFunction(std::make_shared<CH::WrappedMin>(
                               NAggregation::TAggregateFunction::GetHouseFunctionName(NAggregation::EAggregate::Min)))
                           .ok());
        YDB_ABORT_UNLESS_OR_THROW(registry
                           ->AddFunction(std::make_shared<CH::WrappedMax>(
                               NAggregation::TAggregateFunction::GetHouseFunctionName(NAggregation::EAggregate::Max)))
                           .ok());
        YDB_ABORT_UNLESS_OR_THROW(registry
                           ->AddFunction(std::make_shared<CH::WrappedSum>(
                               NAggregation::TAggregateFunction::GetHouseFunctionName(NAggregation::EAggregate::Sum)))
                           .ok());
        //YDB_ABORT_UNLESS_OR_THROW(registry->AddFunction(std::make_shared<CH::WrappedAvg>(NAggregation::TAggregateFunction::GetHouseFunctionName(NAggregation::EAggregate::Avg))).ok());
        YDB_ABORT_UNLESS_OR_THROW(registry
                           ->AddFunction(std::make_shared<CH::WrappedNumRows>(
                               NAggregation::TAggregateFunction::GetHouseFunctionName(NAggregation::EAggregate::NumRows)))
                           .ok());

        YDB_ABORT_UNLESS_OR_THROW(
            registry->AddFunction(std::make_shared<CH::ArrowGroupBy>(NAggregation::TWithKeysAggregationProcessor::GetHouseGroupByName())).ok());
    } catch (const std::exception& /*ex*/) {
        YDB_ABORT_UNLESS_OR_THROW(false);
    }
#else
    Y_UNUSED(registry);
#endif
}

static std::unique_ptr<cp::FunctionRegistry> CreateCustomRegistry() {
    auto registry = cp::FunctionRegistry::Make();
    RegisterMath(registry.get());
    RegisterRound(registry.get());
    RegisterArithmetic(registry.get());
    RegisterYdbCast(registry.get());
    RegisterCustomAggregates(registry.get());
    RegisterHouseAggregates(registry.get());
    return registry;
}

// Creates singleton custom registry
cp::FunctionRegistry* GetCustomFunctionRegistry() {
    static auto g_registry = CreateCustomRegistry();
    return g_registry.get();
}

// We want to have ExecContext per thread. All these context use one custom registry.
cp::ExecContext* GetCustomExecContext() {
    static thread_local cp::ExecContext context(arrow::default_memory_pool(), nullptr, GetCustomFunctionRegistry());
    return &context;
}

}   // namespace NKikimr::NArrow::NSSA
