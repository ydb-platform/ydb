#include "schemeshard_export_helpers.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/generated_column.pb.h>

#include <util/generic/hash_set.h>
#include <util/string/builder.h>

#include <algorithm>
#include <ranges>

namespace NKikimr::NSchemeShard {

NKikimrSchemeOp::EPathType GetPathType(const NKikimrScheme::TEvDescribeSchemeResult& describeResult) {
    return describeResult.GetPathDescription().GetSelf().GetPathType();
}

bool FillSnapshotColumns(
    NKikimrSchemeOp::TTableDescription& table,
    const NKikimrSchemeOp::TTableDescription& snapshot,
    TString& error)
{
    using TColumn = NKikimrSchemeOp::TColumnDescription;
    if (!std::ranges::any_of(table.GetColumns(), &TColumn::HasDefaultFromExpression)
        && !std::ranges::any_of(snapshot.GetColumns(), &TColumn::HasDefaultFromExpression))
    {
        return true;
    }

    const auto physicalColumns = std::views::filter([](const TColumn& column) {
        return !column.HasDefaultFromExpression() || column.GetDefaultFromExpression().GetStored();
    });
    const auto samePhysicalColumn = [](const TColumn& source, const TColumn& copy) {
        return source.GetId() == copy.GetId()
            && source.GetName() == copy.GetName()
            && source.GetType() == copy.GetType()
            && source.GetFamily() == copy.GetFamily()
            && source.GetFamilyName() == copy.GetFamilyName()
            && source.GetDefaultFromSequence() == copy.GetDefaultFromSequence();
    };
    // The exported index, family and sequence metadata comes from the live table.
    if (!std::ranges::equal(table.GetColumns() | physicalColumns, snapshot.GetColumns() | physicalColumns,
            samePhysicalColumn))
    {
        error = "Physical columns changed after the export snapshot";
        return false;
    }

    // Indexes come from the live table. A VIRTUAL column can change without
    // changing the physical layout, but cannot be an index key or data column.
    if (table.TableIndexesSize()) {
        THashSet<TStringBuf> physicalNames;
        for (const auto& column : snapshot.GetColumns() | physicalColumns) {
            physicalNames.insert(column.GetName());
        }
        for (const auto& index : table.GetTableIndexes()) {
            const auto checkColumn = [&](const TString& name) {
                if (physicalNames.contains(name)) {
                    return true;
                }
                error = TStringBuilder() << "Index '" << index.GetName() << "' references column '" << name
                    << "' missing from the physical columns of the export snapshot";
                return false;
            };
            if (!std::ranges::all_of(index.GetKeyColumnNames(), checkColumn)
                || !std::ranges::all_of(index.GetDataColumnNames(), checkColumn)) {
                return false;
            }
        }
    }

    table.MutableColumns()->CopyFrom(snapshot.GetColumns());
    table.MutableKeyColumnNames()->CopyFrom(snapshot.GetKeyColumnNames());
    table.MutableKeyColumnIds()->CopyFrom(snapshot.GetKeyColumnIds());
    table.MutableMultiColumnStatistics()->CopyFrom(snapshot.GetMultiColumnStatistics());
    return true;
}

} // namespace NKikimr::NSchemeShard
