#pragma once

#include "kqp_info_unit.h"
#include <ydb/core/kqp/opt/cbo/kqp_statistics.h>
#include <yql/essentials/core/yql_type_annotation.h>

#include <optional>

namespace NKikimr {
namespace NKqp {

using namespace NYql;

class IOperator;
class TColumnLineage;
struct TColumnLineageEntry;

enum ELogicalCardinality: ui32 {
    ZeroOrMore,
    Zero,
    ZeroOrOne,
    One,
    OneOrMore
};

class TRBOMetadata {
public:
    EStatisticsType Type = EStatisticsType::BaseTable;
    EStorageType StorageType = EStorageType::NA;
    ELogicalCardinality LogicalCard = ELogicalCardinality::ZeroOrMore;

    // Keep source-key order for ordered consumers; membership uses Unordered().
    TOrderedIUs<> KeyColumns;
    // Output columns allowed to reuse source-table column statistics.
    TUnorderedIUs SourceStatsColumns;
    // Hint relation at this boundary. Aggregate replaces the relation even for
    // grouping keys whose ID and global value provenance remain unchanged.
    TMappedIUs<ui32> HintRelations;
    ui32 ColumnsCount = 0;
    // nullopt means no known shuffle. An engaged list records the ordered
    // shuffle keys, including [] for a gather, merge or broadcast.
    std::optional<TOrderedIUs<>> ShuffledByColumns;

    TString ToString(ui32 printOptions, const TInfoUnitRegistry& registry);
};

class TRBOStatistics {
public:
    double ERows = 0.0;
    double EBytes = 0.0;
    double Selectivity = 1.0;

    TString ToString(ui32 printOptions);
};

TOptimizerStatistics BuildOptimizerStatistics(IOperator& op, const TColumnLineage& lineage, bool withStatsAndCosts, const NYql::TTypeAnnotationContext& typeCtx);
const TColumnLineageEntry* FindSourceStatistics(const IOperator& op, TInfoUnitId id, const TColumnLineage& lineage);

}
}
