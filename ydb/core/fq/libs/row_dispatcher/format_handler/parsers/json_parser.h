#pragma once

#include "parser_abstract.h"

#include <ydb/core/fq/libs/row_dispatcher/common/row_dispatcher_settings.h>

#include <util/generic/size_literals.h>

namespace NKikimr::NMiniKQL {
class IFunctionRegistry;
}   // namespace NKikimr::NMiniKQL

namespace NFq::NRowDispatcher {

struct TJsonParserConfig {
    const NKikimr::NMiniKQL::IFunctionRegistry* FunctionRegistry;
    ui64 BatchSize = 1_MB;
    TDuration LatencyLimit;
    ui64 BufferCellCount = 1000000;   // Target cells per batch; all rows of a message are delivered together.
    bool SkipErrors = false;
    bool StructuredParsing = true;
    // Internal comparison switch; not exposed as a query or service setting.
    bool UseSharedProjections = true;
    bool UseMixedProjections = true;   // Benchmark comparison with Struct/List-only plans.
    std::shared_ptr<NYql::NDq::IMemoryQuotaManager> MemoryQuotaManager;
};

TValueStatus<ITopicParser::TPtr> CreateJsonParser(
    IParsedDataConsumer::TPtr consumer, const TJsonParserConfig& config, const TCountersDesc& counters);
TJsonParserConfig CreateJsonParserConfig(const TRowDispatcherSettings::TJsonParserSettings& parserConfig,
    const NKikimr::NMiniKQL::IFunctionRegistry* functionRegistry, bool skipErrors);

}   // namespace NFq::NRowDispatcher
