#pragma once

#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/replication.pb.h>

#include <google/protobuf/util/message_differencer.h>
#include <util/generic/algorithm.h>

namespace NKikimr::NReplication::NController {

inline bool EqualFulltextSettings(const Ydb::Table::FulltextIndexSettings& left,
        const Ydb::Table::FulltextIndexSettings& right)
{
    return google::protobuf::util::MessageDifferencer::Equivalent(left, right);
}

inline bool IsFulltextRowIdIndex(const NKikimrSchemeOp::TIndexDescription& index) {
    return index.GetType() == NKikimrSchemeOp::EIndexTypeGlobalUnique
        && index.KeyColumnNamesSize() == 1
        && index.GetKeyColumnNames(0) == NTableIndex::NFulltext::RowIdColumn;
}

inline bool IsFulltextRowIdIndex(const Ydb::Table::TableIndexDescription& index) {
    return index.has_global_unique_index() && index.index_columns_size() == 1
        && index.index_columns(0) == NTableIndex::NFulltext::RowIdColumn;
}

inline bool IsFulltextRowIdIndex(const NKikimrReplication::TSchemaChange::TIndex& index) {
    return index.GetType() == "GlobalUnique" && index.IndexColumnsSize() == 1
        && index.GetIndexColumns(0) == NTableIndex::NFulltext::RowIdColumn;
}

inline bool IsFulltextIndex(const Ydb::Table::TableIndexDescription& index) {
    return index.has_global_fulltext_plain_index()
        || index.has_global_fulltext_relevance_index()
        || index.has_global_json_index();
}

inline bool IsReplicaLocalFulltextSource(const Ydb::Table::DescribeTableResult& table) {
    if (table.columns_size() != 2 || table.primary_key_size() != 1 || table.primary_key(0) != "key"
            || table.indexes_size() != 1 || !table.indexes(0).has_global_fulltext_relevance_index()
            || table.indexes(0).status() != Ydb::Table::TableIndexDescription::STATUS_READY
            || table.indexes(0).index_columns_size() != 1 || table.indexes(0).index_columns(0) != "value"
            || table.indexes(0).data_columns_size() != 0)
    {
        return false;
    }
    const auto key = FindIf(table.columns(), [](const auto& column) { return column.name() == "key"; });
    const auto value = FindIf(table.columns(), [](const auto& column) { return column.name() == "value"; });
    return key != table.columns().end() && value != table.columns().end()
        && key->type().type_id() == Ydb::Type::UINT64
        && value->type().has_optional_type() && value->type().optional_type().item().type_id() == Ydb::Type::UTF8;
}

inline TVector<TString> GetBuildingFulltextIndexes(const Ydb::Table::DescribeTableResult& table) {
    TVector<TString> result;
    for (const auto& index : table.indexes()) {
        if ((IsFulltextIndex(index) || IsFulltextRowIdIndex(index))
            && index.status() != Ydb::Table::TableIndexDescription::STATUS_READY)
        {
            result.emplace_back(index.name());
        }
    }
    return result;
}

inline bool HasBuildingFulltextIndex(const Ydb::Table::DescribeTableResult& table) {
    return !GetBuildingFulltextIndexes(table).empty();
}

inline NKikimrSchemeOp::EIndexType GetSchemaIndexType(const NKikimrReplication::TSchemaChange::TIndex& index) {
    if (index.GetType() == "GlobalSync") {
        return NKikimrSchemeOp::EIndexTypeGlobal;
    }
    NKikimrSchemeOp::EIndexType type;
    return NKikimrSchemeOp::EIndexType_Parse("EIndexType" + index.GetType(), &type)
        ? type : NKikimrSchemeOp::EIndexTypeInvalid;
}

}
