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
    // Alternative names for the same key are useful for estimation only.
    // Logical rewrites still use KeyColumns as their uniqueness proof.
    TIntrusivePtr<TOptimizerStatistics::TKeyColumns> KeyWithEquivalents;
    // Output columns allowed to reuse source-table column statistics.
    TUnorderedIUs SourceStatsColumns;
    // Hint relation at this boundary. Aggregate replaces the relation even for
    // grouping keys whose ID and global value provenance remain unchanged.
    TMappedIUs<ui32> HintRelations;
    ui32 ColumnsCount = 0;

    // Output partitioning guaranteed by the current plan. Parents and CBO can
    // rely on it even before stage assignment. ComputeMetadata treats explicit
    // LeftShuffleBy and RightShuffleBy requests as enforced and derives compatible
    // keys when the join leaves them unset. After stage assignment it uses the
    // actual input connections.
    //
    // nullopt means unknown partitioning. A nonempty list gives the hash keys
    // in order. An empty list means no partition keys, as after a gather,
    // merge or broadcast.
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
