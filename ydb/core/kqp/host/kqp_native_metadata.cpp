#include "kqp_native_metadata.h"

#include "new_parser/kqp_new_parser.h"
#include <ydb/core/kqp/provider/yql_kikimr_provider_impl.h>
#include <ydb/core/scheme/scheme_tabledefs.h>

namespace NKikimr::NKqp {
namespace {

NNewYql::ETableKind NativeTableKind(NYql::EKikimrTableKind kind) {
    using NNewYql::ETableKind;
    switch (kind) {
        case NYql::EKikimrTableKind::Datashard: return ETableKind::Row;
        case NYql::EKikimrTableKind::Olap: return ETableKind::Column;
        case NYql::EKikimrTableKind::External: return ETableKind::External;
        case NYql::EKikimrTableKind::View: return ETableKind::View;
        case NYql::EKikimrTableKind::SysView: return ETableKind::SysView;
        default: ythrow TNewYqlParserFallback() << "Unknown native catalog object kind";
    }
}

} // namespace

NNewYql::TTableMetadataPtr MakeNativeTableMetadata(
    const NYql::TKikimrTableDescription& table, bool withSystemColumns)
{
    Y_ENSURE(table.Metadata);
    const auto& metadata = *table.Metadata;
    if (!metadata.DoesExist) { return {}; }
    auto snapshot = std::make_shared<NNewYql::TTableMetadata>();
    snapshot->Cluster = metadata.Cluster;
    snapshot->Path = metadata.Name;
    snapshot->OwnerId = metadata.PathId.OwnerId();
    snapshot->TableId = metadata.PathId.TableId();
    snapshot->SchemaVersion = metadata.SchemaVersion;
    snapshot->Kind = NativeTableKind(metadata.Kind);
    snapshot->SysView = metadata.SysView;
    snapshot->Temporary = metadata.Temporary;
    snapshot->KeyColumns = metadata.KeyColumnNames;
    for (const auto& index : metadata.Indexes) {
        if (!index.ItUsedForWrite()) { continue; }
        snapshot->HasWriteIndexes = true;
        snapshot->WriteIndexes.push_back({index.KeyColumns, index.DataColumns,
            index.Type == NYql::TIndexDescription::EType::GlobalSync});
        snapshot->NeedsWritePrecompute |= NYql::TIndexDescription::NeedsWritePrecompute(index.Type);
        snapshot->HasComplexWriteIndexes |= index.Type != NYql::TIndexDescription::EType::GlobalSync
            && index.Type != NYql::TIndexDescription::EType::GlobalAsync;
    }
    const auto addColumn = [&](const NYql::TKikimrColumnMetadata& column) {
        if (column.IsBuildInProgress || column.SetNotNullInProgress) {
            ythrow TNewYqlParserFallback() << "Column schema change in progress: " << metadata.Name;
        }
        const auto* type = table.GetColumnType(column.Name);
        if (!type) {
            ythrow TNewYqlParserFallback() << "Column type is not available: " << metadata.Name << "." << column.Name;
        }
        const bool hasDefault = column.DefaultKind != NKikimrKqp::TKqpColumnMetadataProto::DEFAULT_KIND_UNSPECIFIED
            || bool(column.DefaultExpression);
        snapshot->Columns.push_back({column.Name, column.Id, NYql::FormatType(type), column.NotNull, hasDefault,
            false, column.IsDefaultFromSequence()});
        snapshot->HasDefaults |= hasDefault;
        snapshot->HasGeneratedColumns |= bool(column.DefaultExpression);
    };
    if (metadata.ColumnOrder.empty()) {
        for (const auto& [name, column] : metadata.Columns) {
            Y_UNUSED(name);
            addColumn(column);
        }
    } else {
        for (const auto& name : metadata.ColumnOrder) { addColumn(metadata.Columns.at(name)); }
    }
    // Use the provider's types and the physical system-column IDs. These fields
    // participate in explicit references, but never in SELECT * or write defaults.
    if (withSystemColumns && snapshot->Kind != NNewYql::ETableKind::View) {
        for (const auto& [name, slot] : NYql::KikimrSystemColumns()) {
            Y_UNUSED(slot);
            const auto* type = table.GetColumnType(name);
            Y_ENSURE(type, "System column was not loaded: " << name);
            snapshot->Columns.push_back({name, GetSystemColumns().at(name).ColumnId,
                NYql::FormatType(type), false, false, true});
        }
    }
    return snapshot;
}

bool IsSameNativeTableMetadata(const NNewYql::TTableMetadata& snapshot,
    const NYql::TKikimrTableMetadata& metadata)
{
    return metadata.DoesExist && metadata.Cluster == snapshot.Cluster && metadata.Name == snapshot.Path
        && metadata.PathId.OwnerId() == snapshot.OwnerId && metadata.PathId.TableId() == snapshot.TableId
        && metadata.SchemaVersion == snapshot.SchemaVersion && NativeTableKind(metadata.Kind) == snapshot.Kind
        && metadata.SysView == snapshot.SysView && metadata.Temporary == snapshot.Temporary;
}

} // namespace NKikimr::NKqp
