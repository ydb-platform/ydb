#include "target_table.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/replication.pb.h>

#include <util/string/builder.h>

namespace NKikimr::NReplication::NController {

TVector<TReplication::ITarget::IConfig::TPtr> GetReplicatedIndexTargets(const NYdb::NTable::TIndexDescription& index,
        const TString& srcTable, const TString& dstTable, bool compactFulltext)
{
    using EIndexTableType = TReplication::EIndexTableType;

    TVector<TReplication::ITarget::IConfig::TPtr> targets;
    const auto type = NTableIndex::TryConvertIndexType(index.GetIndexType(), compactFulltext);
    if (!type || !NTableIndex::HasReplicatedImplTables(*type)) {
        return targets;
    }

    const auto indexName = TString(index.GetIndexName());
    const auto srcIndex = CanonizePath(ChildPath(SplitPath(srcTable), indexName));
    const auto dstIndex = CanonizePath(ChildPath(SplitPath(dstTable), indexName));
    const auto& indexColumns = index.GetIndexColumns();
    if (*type == NKikimrSchemeOp::EIndexTypeGlobal || *type == NKikimrSchemeOp::EIndexTypeGlobalUnique) {
        // Secondary indexes use the index path as the source.
        const bool rowIdIndex = *type == NKikimrSchemeOp::EIndexTypeGlobalUnique
            && indexColumns.size() == 1 && indexColumns.front() == NTableIndex::NFulltext::RowIdColumn;
        targets.emplace_back(std::make_shared<TTargetIndexTable::TIndexTableConfig>(
            srcIndex, CanonizePath(TStringBuilder() << dstIndex << '/' << NTableIndex::ImplTable),
            /*srcIsImpl=*/false, rowIdIndex ? EIndexTableType::RowId : EIndexTableType::Ordinary));
        return targets;
    }

    TVector<TString> columns;
    for (const auto& column : indexColumns) {
        columns.emplace_back(column.data(), column.size());
    }
    const auto indexType = NTableIndex::IsFulltextOrJsonIndex(*type)
        ? EIndexTableType::FulltextOrJson : EIndexTableType::Ordinary;
    for (const auto implTable : NTableIndex::GetImplTables(*type, columns)) {
        targets.emplace_back(std::make_shared<TTargetIndexTable::TIndexTableConfig>(
            CanonizePath(TStringBuilder() << srcIndex << '/' << implTable),
            CanonizePath(TStringBuilder() << dstIndex << '/' << implTable),
            /*srcIsImpl=*/true, indexType));
    }
    return targets;
}

TTargetTable::TTargetTable(TReplication* replication, ui64 id, const IConfig::TPtr& config)
    : TTargetWithStream(replication, ETargetKind::Table, id, config)
{
}

TString TTargetTable::BuildStreamPath() const {
    return CanonizePath(ChildPath(SplitPath(GetSrcPath()), GetStreamName()));
}

TTargetIndexTable::TTargetIndexTable(TReplication* replication, ui64 id, const IConfig::TPtr& config)
    : TTargetWithStream(replication, ETargetKind::IndexTable, id, config)
    , SrcIsImpl(config->GetSrcIsImpl())
{
}

void TTargetIndexTable::SetIndexTableType(TReplication::EIndexTableType type) {
    Config = std::make_shared<TIndexTableConfig>(GetSrcPath(), GetDstPath(), Config->GetSrcIsImpl(), type);
}

TString TTargetIndexTable::GetSrcIndexPath() const {
    if (SrcIsImpl) {
        return CanonizePath(TString(ExtractParent(GetSrcPath())));
    }
    // src is the index itself, dst is the impl table
    return CanonizePath(GetSrcPath());
}

TString TTargetIndexTable::BuildStreamPath() const {
    const auto srcParts = SplitPath(GetSrcPath());
    const auto dstParts = SplitPath(GetDstPath());
    if (SrcIsImpl) {
        return CanonizePath(ChildPath(srcParts, {GetStreamName()}));
    }
    // src is the index itself, dst is the impl table
    return CanonizePath(ChildPath(srcParts, {dstParts.back(), GetStreamName()}));
}

}
