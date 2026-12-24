#pragma once

#include "kqp_info_unit.h"
#include <ydb/core/kqp/opt/cbo/kqp_statistics.h>
#include <yql/essentials/core/yql_type_annotation.h>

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
    // Ordered hash partitioning guaranteed for this operator's output. Empty
    // means no partitioning is known. ComputeMetadata derives this from the
    // current plan, including any shuffles that stage assignment will enforce.
    // Parents and CBO can rely on it before stage assignment, whether or not
    // a join has explicit LeftShuffleBy and RightShuffleBy requests.
    TOrderedIUs<> ShuffledByColumns;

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
