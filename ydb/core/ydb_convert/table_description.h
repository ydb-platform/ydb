#pragma once

#include "table_profiles.h"

#include <ydb/library/mkql_proto/protos/minikql.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/forced_compaction.pb.h>
#include <ydb/core/protos/set_column_constraint.pb.h>
#include <ydb/core/protos/index_builder.pb.h>
#include <ydb/core/protos/kqp_tablemetadata.pb.h>
#include <ydb/core/scheme/scheme_type_info.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

#include <util/generic/hash_set.h>

namespace NKikimrKqp {
    class TKqpAlterTableRequest;
}

namespace NKikimrSchemeOp {
    class TAlterColumnTable;
    class TCdcStreamDescription;
    class TColumnDescription;
    class TColumnTableDescription;
    class TIndexCreationConfig;
    class TIndexDescription;
    class TIndexedTableCreationConfig;
    class TModifyScheme;
    class TMultiColumnStatisticsDescription;
    class TPathDescription;
    class TPartitionConfig;
    class TSequenceDescription;
    class TTableDescription;
    class TTTLSettings;
}

namespace NYql{
    struct TKikimrTableMetadata;
}

namespace NKikimr {

enum class EAlterOperationKind {
    // columns, column families, storage, ttl
    Common,
    // add indices
    AddIndex,
    // drop indices
    DropIndex,
    // add/alter/drop attributes
    Attribute,
    // add changefeeds
    AddChangefeed,
    // drop changefeeds
    DropChangefeed,
    // rename index
    RenameIndex,
    // compact table, possibly with indices
    Compact,
    // set column constraint (not null)
    SetColumnConstraint,
    // rebuild index
    RebuildIndex,
};

struct TPathId;

// The current dump schema cannot represent named tiers or their placement policy.
bool HasDataTieringSettings(const NKikimrSchemeOp::TPartitionConfig& config,
    const NKikimrSchemeOp::TTTLSettings& ttl);
bool HasDataTieringSettings(const NKikimrSchemeOp::TTableDescription& table);


THashSet<EAlterOperationKind> GetAlterOperationKinds(const Ydb::Table::AlterTableRequest* req);
bool BuildAlterTableModifyScheme(const TString& path, const Ydb::Table::AlterTableRequest* req, NKikimrSchemeOp::TModifyScheme* modifyScheme,
    const TTableProfiles& profiles, const TPathId& resolvedPathId,
    Ydb::StatusIds::StatusCode& status, TString& error);
bool BuildAlterTableForExpressionValidation(const TString& path, const Ydb::Table::AlterTableRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme, const TTableProfiles& profiles, const TPathId& resolvedPathId,
    Ydb::StatusIds::StatusCode& status, TString& error);
bool BuildAlterTableModifyScheme(const Ydb::Table::AlterTableRequest* req, NKikimrSchemeOp::TModifyScheme* modifyScheme,
    const TTableProfiles& profiles, const TPathId& resolvedPathId,
    Ydb::StatusIds::StatusCode& status, TString& error);
bool BuildAlterColumnTableModifyScheme(const TString& path, const Ydb::Table::AlterTableRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme, const TIntrusivePtr<NYql::TKikimrTableMetadata>& alteredTable, Ydb::StatusIds::StatusCode& status, TString& error);
bool BuildAlterColumnTableModifyScheme(const Ydb::Table::AlterTableRequest* req, NKikimrSchemeOp::TModifyScheme* modifyScheme,
     const TIntrusivePtr<NYql::TKikimrTableMetadata>& alteredTable, Ydb::StatusIds::StatusCode& status, TString& error);

bool FillAlterTableSettingsDesc(NKikimrSchemeOp::TTableDescription& out,
    const Ydb::Table::AlterTableRequest& in, const TTableProfiles& profiles,
    Ydb::StatusIds::StatusCode& code, TString& error, const TAppData* appData);

bool BuildAlterTableAddIndexRequest(const Ydb::Table::AlterTableRequest* req, NKikimrIndexBuilder::TIndexBuildSettings* settings,
    ui64 flags,
    Ydb::StatusIds::StatusCode& status, TString& error);

bool BuildAlterTableBloomFilterModifyScheme(const TString& path, const Ydb::Table::AlterTableRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme,
    Ydb::StatusIds::StatusCode& status, TString& error);
bool BuildAlterTableBloomFilterModifyScheme(const Ydb::Table::AlterTableRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme,
    Ydb::StatusIds::StatusCode& status, TString& error);

bool BuildAlterTableSetColumnConstraintRequest(const Ydb::Table::AlterTableRequest* req, NKikimrSetColumnConstraint::TSetColumnConstraintSettings* settings,
    Ydb::StatusIds::StatusCode& status, TString& error);
bool BuildAlterTableCompactRequest(const Ydb::Table::AlterTableRequest* req, NKikimrForcedCompaction::TForcedCompactionSettings* settings,
    Ydb::StatusIds::StatusCode& status, TString& error);

// Internal SQL request builders. Public overloads share their implementations.
THashSet<EAlterOperationKind> GetAlterOperationKinds(const NKikimrKqp::TKqpAlterTableRequest* req);
bool BuildAlterTableModifyScheme(const TString& path, const NKikimrKqp::TKqpAlterTableRequest* req, NKikimrSchemeOp::TModifyScheme* modifyScheme,
    const TTableProfiles& profiles, const TPathId& resolvedPathId,
    Ydb::StatusIds::StatusCode& status, TString& error);
bool BuildAlterTableModifyScheme(const NKikimrKqp::TKqpAlterTableRequest* req, NKikimrSchemeOp::TModifyScheme* modifyScheme,
    const TTableProfiles& profiles, const TPathId& resolvedPathId,
    Ydb::StatusIds::StatusCode& status, TString& error);
bool BuildAlterColumnTableModifyScheme(const TString& path, const NKikimrKqp::TKqpAlterTableRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme, const TIntrusivePtr<NYql::TKikimrTableMetadata>& alteredTable, Ydb::StatusIds::StatusCode& status, TString& error);
bool BuildAlterColumnTableModifyScheme(const NKikimrKqp::TKqpAlterTableRequest* req, NKikimrSchemeOp::TModifyScheme* modifyScheme,
     const TIntrusivePtr<NYql::TKikimrTableMetadata>& alteredTable, Ydb::StatusIds::StatusCode& status, TString& error);

bool FillAlterTableSettingsDesc(NKikimrSchemeOp::TTableDescription& out,
    const NKikimrKqp::TKqpAlterTableRequest& in, const TTableProfiles& profiles,
    Ydb::StatusIds::StatusCode& code, TString& error, const TAppData* appData);

bool BuildAlterTableAddIndexRequest(const NKikimrKqp::TKqpAlterTableRequest* req, NKikimrIndexBuilder::TIndexBuildSettings* settings,
    ui64 flags,
    Ydb::StatusIds::StatusCode& status, TString& error);

bool BuildAlterTableBloomFilterModifyScheme(const TString& path, const NKikimrKqp::TKqpAlterTableRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme,
    Ydb::StatusIds::StatusCode& status, TString& error);
bool BuildAlterTableBloomFilterModifyScheme(const NKikimrKqp::TKqpAlterTableRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme,
    Ydb::StatusIds::StatusCode& status, TString& error);

bool BuildAlterTableSetColumnConstraintRequest(const NKikimrKqp::TKqpAlterTableRequest* req, NKikimrSetColumnConstraint::TSetColumnConstraintSettings* settings,
    Ydb::StatusIds::StatusCode& status, TString& error);
bool BuildAlterTableCompactRequest(const NKikimrKqp::TKqpAlterTableRequest* req, NKikimrForcedCompaction::TForcedCompactionSettings* settings,
    Ydb::StatusIds::StatusCode& status, TString& error);

// out
void FillColumnDescription(Ydb::Table::ColumnMeta& out, const NKikimrSchemeOp::TColumnDescription& in);
void FillColumnDescription(Ydb::Table::DescribeTableResult& out,
    NKikimrMiniKQL::TType& splitKeyType, const NKikimrSchemeOp::TTableDescription& in);
void FillColumnDescription(Ydb::Table::DescribeSystemViewResult& out, const NKikimrSchemeOp::TTableDescription& in);
void FillColumnDescription(Ydb::Table::CreateTableRequest& out,
    NKikimrMiniKQL::TType& splitKeyType, const NKikimrSchemeOp::TTableDescription& in);
void FillColumnDescription(Ydb::Table::DescribeTableResult& out, const NKikimrSchemeOp::TColumnTableDescription& in);
void FillColumnDescription(Ydb::Table::CreateTableRequest& out, const NKikimrSchemeOp::TColumnTableDescription& in);
void FillColumnTableIndexDescription(Ydb::Table::CreateTableRequest& out, const NKikimrSchemeOp::TColumnTableDescription& in);
// in
bool FillColumnDescription(NKikimrSchemeOp::TTableDescription& out,
    const google::protobuf::RepeatedPtrField<NKikimrKqp::TKqpColumnMetadataProto>& in,
    Ydb::StatusIds::StatusCode& status, TString& error);
bool FillColumnDescription(NKikimrSchemeOp::TTableDescription& out,
    const google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta>& in, Ydb::StatusIds::StatusCode& status, TString& error);
bool FillColumnsForExpressionValidation(NKikimrSchemeOp::TTableDescription& out,
    const google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta>& in, Ydb::StatusIds::StatusCode& status, TString& error);
bool HasColumnExpressions(const google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta>& columns);
bool FillColumnDescription(NKikimrSchemeOp::TColumnTableDescription& out, const google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta>& in,
    Ydb::StatusIds::StatusCode& status, TString& error);
bool FillColumnDescription(NKikimrSchemeOp::TAlterColumnTable& out, const google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta>& in,
    Ydb::StatusIds::StatusCode& status, TString& error);
bool FillColumnDescription(NKikimrSchemeOp::TAlterColumnTable& out,
    const google::protobuf::RepeatedPtrField<NKikimrKqp::TKqpColumnMetadataProto>& in,
    Ydb::StatusIds::StatusCode& status, TString& error);
bool ExtractColumnTypeInfo(NScheme::TTypeInfo& outTypeInfo, TString& outTypeMod,
    const Ydb::Type& inType, Ydb::StatusIds::StatusCode& status, TString& error);

// out
void FillTableBoundary(Ydb::Table::DescribeTableResult& out,
    const NKikimrSchemeOp::TTableDescription& in, const NKikimrMiniKQL::TType& splitKeyType);
void FillTableBoundary(Ydb::Table::CreateTableRequest& out,
    const NKikimrSchemeOp::TTableDescription& in, const NKikimrMiniKQL::TType& splitKeyType);

bool IsGeneratedBloomIndexName(TStringBuf name, ui32 prefixLength);
TString GenerateBloomIndexName(ui32 prefixLength, THashSet<TString>& usedNames);

// out
// DescribeTableIndex may omit impl tables while an index is being rebuilt.
bool HasCompleteIndexImplTableDescriptions(const NKikimrSchemeOp::TIndexDescription& index, TString* error = nullptr);

void FillIndexDescription(Ydb::Table::DescribeTableResult& out,
    const NKikimrSchemeOp::TTableDescription& in, bool physicalBloomOnly = false);
void FillIndexDescription(Ydb::Table::CreateTableRequest& out,
    const NKikimrSchemeOp::TTableDescription& in, bool physicalBloomOnly = false);

enum class EIndexDescriptionFilter {
    All,
    SkipLocalBloom,
    OnlyLocalBloom,
};

bool FillIndexDescription(NKikimrSchemeOp::TIndexedTableCreationConfig& out,
    const Ydb::Table::CreateTableRequest& in, bool enableCompactFulltext, Ydb::StatusIds::StatusCode& status, TString& error,
    EIndexDescriptionFilter filter = EIndexDescriptionFilter::All);

// out
void FillMultiColumnStatisticsDescription(Ydb::Table::DescribeTableResult& out,
    const NKikimrSchemeOp::TTableDescription& in);
void FillMultiColumnStatisticsDescription(Ydb::Table::CreateTableRequest& out,
    const NKikimrSchemeOp::TTableDescription& in);

// in
void FillMultiColumnStatistics(NKikimrSchemeOp::TMultiColumnStatisticsDescription& out,
    const Ydb::Table::TableMultiColumnStatistics& in);

// out
void FillChangefeedDescription(Ydb::Table::ChangefeedDescription& out,
    const NKikimrSchemeOp::TCdcStreamDescription& in);
void FillChangefeedDescription(Ydb::Table::DescribeTableResult& out,
    const NKikimrSchemeOp::TTableDescription& in);
// in
bool FillChangefeedDescription(NKikimrSchemeOp::TCdcStreamDescription& out,
    const Ydb::Table::Changefeed& in, Ydb::StatusIds::StatusCode& status, TString& error);
bool FillChangefeedDescription(NKikimrSchemeOp::TCdcStreamDescription& out,
    const Ydb::Table::ChangefeedDescription& in, Ydb::StatusIds::StatusCode& status, TString& error);

// out
void FillTableStats(Ydb::Table::DescribeTableResult& out,
    const NKikimrSchemeOp::TPathDescription& in, bool withPartitionStatistic, const TMap<ui64, ui64>& nodeMap);

// out
void FillStorageSettings(Ydb::Table::DescribeTableResult& out,
    const NKikimrSchemeOp::TTableDescription& in);
void FillStorageSettings(Ydb::Table::CreateTableRequest& out,
    const NKikimrSchemeOp::TTableDescription& in);

// out
void FillColumnFamilies(Ydb::Table::DescribeTableResult& out,
    const NKikimrSchemeOp::TTableDescription& in);
void FillColumnFamilies(Ydb::Table::CreateTableRequest& out,
    const NKikimrSchemeOp::TTableDescription& in);
void FillColumnFamilies(Ydb::Table::DescribeTableResult& out,
    const NKikimrSchemeOp::TColumnTableDescription& in);
void FillColumnFamilies(Ydb::Table::CreateTableRequest& out,
    const NKikimrSchemeOp::TColumnTableDescription& in);

// out
void FillAttributes(Ydb::Table::DescribeTableResult& out,
    const NKikimrSchemeOp::TPathDescription& in);
void FillAttributes(Ydb::Table::DescribeSystemViewResult& out,
    const NKikimrSchemeOp::TPathDescription& in);
void FillAttributes(Ydb::Table::CreateTableRequest& out,
    const NKikimrSchemeOp::TPathDescription& in);

// out
void FillPartitioningSettings(Ydb::Table::DescribeTableResult& out,
    const NKikimrSchemeOp::TTableDescription& in);
void FillPartitioningSettings(Ydb::Table::CreateTableRequest& out,
    const NKikimrSchemeOp::TTableDescription& in);
void FillPartitioningSettings(Ydb::Table::CreateTableRequest& out,
    const NKikimrSchemeOp::TColumnTableDescription& in);

// in
bool CopyExplicitPartitions(NKikimrSchemeOp::TTableDescription& out,
    const Ydb::Table::ExplicitPartitions& in, Ydb::StatusIds::StatusCode& status, TString& error);

// out
void FillKeyBloomFilter(Ydb::Table::DescribeTableResult& out,
    const NKikimrSchemeOp::TTableDescription& in);
void FillKeyBloomFilter(Ydb::Table::CreateTableRequest& out,
    const NKikimrSchemeOp::TTableDescription& in);

// out
void FillReadReplicasSettings(Ydb::Table::DescribeTableResult& out,
    const NKikimrSchemeOp::TTableDescription& in);
void FillReadReplicasSettings(Ydb::Table::CreateTableRequest& out,
    const NKikimrSchemeOp::TTableDescription& in);
void FillReadReplicasSettings(Ydb::Table::GlobalIndexSettings& out,
    const NKikimrSchemeOp::TTableDescription& in);

// out
void FillMetricsSettings(Ydb::Table::DescribeTableResult& out,
    const NKikimrSchemeOp::TTableDescription& in);
void FillMetricsSettings(Ydb::Table::CreateTableRequest& out,
    const NKikimrSchemeOp::TTableDescription& in);

// in
THashSet<TStringBuf> GetSequenceBackedColumns(const NKikimrSchemeOp::TTableDescription& table);
TString CheckStoredGeneratedSequenceDependency(const NKikimrSchemeOp::TColumnDescription& column,
    const THashSet<TStringBuf>& sequenceColumns);
bool ApplyColumnExpressionValidationResult(NKikimrSchemeOp::TTableDescription& table,
    const NKikimrSchemeOp::TTableDescription& result, TString& error);
bool CopyValidatedExpressionDependencies(NKikimrSchemeOp::TTableDescription& table,
    const NKikimrSchemeOp::TTableDescription& validatedSchema, Ydb::StatusIds::StatusCode& status, TString& error);
bool FillTableDescription(NKikimrSchemeOp::TModifyScheme& out,
    const Ydb::Table::CreateTableRequest& in, const TTableProfiles& profiles,
    Ydb::StatusIds::StatusCode& status, TString& error, bool indexedTable = false,
    const NKikimrSchemeOp::TTableDescription* validatedColumnSchema = nullptr);
// Validate a row-table Bloom index and ensure its physical prefix has the same settings.
bool ApplyBloomFilterIndex(NKikimrSchemeOp::TTableDescription& table,
    NKikimrSchemeOp::TIndexCreationConfig& index, THashSet<ui32>& bloomPrefixes, TString& error);
// Restore physical Bloom prefixes from a row-table snapshot without creating index objects.
void RestoreRowTableBloomFilterSettings(NKikimrSchemeOp::TTableDescription& out,
    const Ydb::Table::CreateTableRequest& in);
bool FillColumnTableDescription(NKikimrSchemeOp::TModifyScheme& out,
    const Ydb::Table::CreateTableRequest& in, Ydb::StatusIds::StatusCode& status, TString& error,
    const TString& sourceDatabase = {}, const TString& targetDatabase = {});


// out
bool FillSequenceDescription(Ydb::Table::DescribeTableResult& out, const NKikimrSchemeOp::TTableDescription& in, Ydb::StatusIds::StatusCode& status, TString& error);

bool FillSequenceDescription(Ydb::Table::CreateTableRequest& out, const NKikimrSchemeOp::TTableDescription& in, Ydb::StatusIds::StatusCode& status, TString& error);

// in
bool FillSequenceDescription(
    NKikimrSchemeOp::TSequenceDescription& out, const Ydb::Table::SequenceDescription& in,
    Ydb::StatusIds::StatusCode& status, TString& error);

// out
bool FillSysViewDescription(Ydb::Table::DescribeSystemViewResult& out, const NKikimrSchemeOp::TPathDescription& in,
    Ydb::StatusIds_StatusCode& status, TString& error);

} // namespace NKikimr
