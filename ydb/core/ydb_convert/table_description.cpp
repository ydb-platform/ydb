#include "column_families.h"
#include "tiers.h"
#include "table_description.h"
#include "table_settings.h"
#include "ydb_convert.h"

#include <algorithm>

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>
#include <ydb/core/tablet_flat/base/bloom_filter_defaults.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/local_indexes/bloom/const.h>
#include <ydb/core/engine/mkql_proto.h>
#include <ydb/core/formats/arrow/accessor/common/const.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/formats/arrow/switch/switch_type.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/follower_group.pb.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/protos/kqp_physical.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/protos/sys_view_types.pb.h>
#include <ydb/core/protos/table_metrics_settings.pb.h>
#include <ydb/core/protos/table_stats.pb.h>
#include <ydb/core/scheme/protos/type_info.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/core/tx/columnshard/engines/scheme/defaults/common/scalar.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/helper/index_defaults.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/min_max/misc/misc.h>
#include <ydb/library/formats/arrow/protos/accessor.pb.h>
#include <ydb/library/ydb_issue/proto/issue_id.pb.h>
#include <ydb/public/lib/ydb_cli/dump/util/query_utils.h>
#include <yql/essentials/public/issue/yql_issue.h>

#include <library/cpp/protobuf/json/util.h>

#include <contrib/libs/zstd/include/zstd.h>

#include <util/generic/hash_set.h>
#include <util/generic/hash.h>
#include <util/generic/is_in.h>
#include <util/string/cast.h>

#include <optional>

namespace NKikimr {

namespace {

constexpr i32 MinZstdCompressionLevel = 1;

} // anonymous namespace

static NProtoBuf::Timestamp MillisecToProtoTimeStamp(ui64 ms) {
    NProtoBuf::Timestamp timestamp;
    timestamp.set_seconds((i64)(ms / 1000));
    timestamp.set_nanos((i32)((ms % 1000) * 1000000));
    return timestamp;
}

template <typename TStoragePoolHolder>
using TAddStoragePoolFunc = Ydb::Table::StoragePool* (TStoragePoolHolder::*)();

template <typename TStoragePoolHolder>
static void FillStoragePool(TStoragePoolHolder* out, TAddStoragePoolFunc<TStoragePoolHolder> func,
        const NKikimrSchemeOp::TStorageSettings& in)
{
    if (in.GetAllowOtherKinds()) {
        return;
    }

    std::invoke(func, out)->set_media(in.GetPreferredPoolKind());
}

template <typename TRequest>
static THashSet<EAlterOperationKind> GetAlterOperationKindsImpl(const TRequest* req)
{
    THashSet<EAlterOperationKind> ops;

    if (req->add_columns_size() || req->drop_columns_size() ||
        req->alter_columns_size() ||
        req->ttl_action_case() !=
            TRequest::TTL_ACTION_NOT_SET ||
        req->has_alter_storage_settings() || req->add_column_families_size() ||
        req->alter_column_families_size() || req->add_tiers_size() || req->alter_tiers_size() ||
        req->set_compaction_policy() ||
        req->has_alter_partitioning_settings() ||
        req->set_key_bloom_filter() != Ydb::FeatureFlag::STATUS_UNSPECIFIED ||
        req->has_set_read_replicas_settings() ||
        req->add_statistics_size() || req->drop_statistics_size() ||
        req->metrics_settings_action_case() !=
            TRequest::METRICS_SETTINGS_ACTION_NOT_SET)
    {
        ops.emplace(EAlterOperationKind::Common);
    }

    if (req->add_indexes_size()) {
        ops.emplace(EAlterOperationKind::AddIndex);
    }

    if (req->drop_indexes_size()) {
        ops.emplace(EAlterOperationKind::DropIndex);
    }

    if (req->add_changefeeds_size()) {
        ops.emplace(EAlterOperationKind::AddChangefeed);
    }

    if (req->drop_changefeeds_size()) {
        ops.emplace(EAlterOperationKind::DropChangefeed);
    }

    if (req->alter_attributes_size()) {
        ops.emplace(EAlterOperationKind::Attribute);
    }

    if (req->rename_indexes_size()) {
        ops.emplace(EAlterOperationKind::RenameIndex);
    }

    if (req->has_compact()) {
        ops.emplace(EAlterOperationKind::Compact);
    }

    if (req->set_not_null_size()) {
        ops.emplace(EAlterOperationKind::SetColumnConstraint);
    }

    return ops;
}

THashSet<EAlterOperationKind> GetAlterOperationKinds(const Ydb::Table::AlterTableRequest* req)
{
    return GetAlterOperationKindsImpl(req);
}

THashSet<EAlterOperationKind> GetAlterOperationKinds(const NKikimrKqp::TKqpAlterTableRequest* req)
{
    return GetAlterOperationKindsImpl(req);
}

namespace {

bool SplitPathIntoWorkingDirAndName(const TString& path, std::pair<TString, TString>& result, TString& error) {
    auto splitPos = path.find_last_of('/');
    if (splitPos == path.npos || splitPos + 1 == path.size()) {
        error = TStringBuilder() << "wrong path format '" << path << "'";
        return false;
    }
    result = {path.substr(0, splitPos), path.substr(splitPos + 1)};
    return true;
}

bool ValidateRenameIndexRequest(
    const Ydb::Table::RenameIndexItem& rename,
    Ydb::StatusIds::StatusCode& status,
    TString& error
) {
    if (rename.source_name().empty()) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = "Source index name must not be empty";
        return false;
    }

    if (rename.destination_name().empty()) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = "Destination index name must not be empty";
        return false;
    }

    if (rename.source_name() == rename.destination_name()) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = "Source and destination index names must differ";
        return false;
    }

    return true;
}

template <typename TSettings, typename TProto>
void FillLocalBloomNgramProto(TProto* ngram, const TSettings& ngramSettings) {
    if (ngramSettings.ngram_size()) {
        ngram->SetNGrammSize(ngramSettings.ngram_size());
    }

    if (ngramSettings.has_case_sensitive()) {
        ngram->SetCaseSensitive(ngramSettings.case_sensitive());
    }

    if (ngramSettings.has_false_positive_probability()) {
        ngram->SetFalsePositiveProbability(ngramSettings.false_positive_probability());
    }
}

bool FillColumnTableIndexesFromCreateRequest(NKikimrSchemeOp::TColumnTableDescription& tableDesc,
        const Ydb::Table::CreateTableRequest& in, Ydb::StatusIds::StatusCode& status, TString& error) {
    if (!in.indexes_size()) {
        return true;
    }

    THashMap<TString, ui32> nameToId;
    ui32 nextEntityId = 1;
    for (const auto& col : tableDesc.GetSchema().GetColumns()) {
        const ui32 columnId = col.HasId() ? col.GetId() : nextEntityId++;
        nameToId.emplace(col.GetName(), columnId);
        nextEntityId = Max(nextEntityId, columnId + 1);
    }

    auto fail = [&status, &error](const TString& msg) -> bool {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = msg;
        return false;
    };

    for (const auto& index : in.indexes()) {
        if (index.name().empty()) {
            if (index.type_case() == Ydb::Table::TableIndex::kLocalMinMaxIndex) {
                return fail("Local min_max index must have a name");
            } else {
                return fail("Index must have a name");
            }
        }

        if (index.index_columns_size() != 1) {
            if (index.type_case() == Ydb::Table::TableIndex::kLocalMinMaxIndex) {
                return fail(NKikimr::NOlap::NIndexes::NMinMax::IncorrectIndexColumnsErrorMessage(index.index_columns()));
            } else {
                return fail("Only one index column is supported for local bloom indexes");
            }
        }

        if (!index.data_columns().empty()) {
            if (index.type_case() == Ydb::Table::TableIndex::kLocalMinMaxIndex) {
                return fail(NKikimr::NOlap::NIndexes::NMinMax::IncorrectDataColumnsErrorMessage(index.data_columns()));
            } else {
                return fail("Data columns are not supported for local bloom indexes");
            }
        }

        const TString& colName = index.index_columns(0);
        auto idIt = nameToId.find(colName);
        if (idIt == nameToId.end()) {
            if (index.type_case() == Ydb::Table::TableIndex::kLocalMinMaxIndex) {
                TVector<TString> tableColumnNames;
                for (const auto& col: nameToId) {
                    tableColumnNames.push_back(col.first);
                }
                return fail(NKikimr::NOlap::NIndexes::NMinMax::UnknownIndexColumnNameErrorMessage(colName, tableColumnNames));
            } else {
                return fail(TStringBuilder() << "Unknown index column: " << colName);
            }
        }

        const ui32 columnId = idIt->second;

        auto* olapIndex = tableDesc.MutableSchema()->AddIndexes();
        olapIndex->SetId(nextEntityId++);
        olapIndex->SetName(index.name());

        switch (index.type_case()) {
            case Ydb::Table::TableIndex::kLocalBloomFilterIndex: {
                if (!AppData()->FeatureFlags.GetEnableLocalBloomFilterIndex()) {
                    return fail("Local bloom filter index support is disabled");
                }
                olapIndex->SetClassName("BLOOM_FILTER");
                olapIndex->SetInheritPortionStorage(true);
                auto* bloom = olapIndex->MutableBloomFilter();
                const auto& bloomSettings = index.local_bloom_filter_index();
                if (bloomSettings.has_false_positive_probability()) {
                    bloom->SetFalsePositiveProbability(bloomSettings.false_positive_probability());
                }
                bloom->AddColumnIds(columnId);
                break;
            }
            case Ydb::Table::TableIndex::kLocalBloomNgramFilterIndex: {
                if (!AppData()->FeatureFlags.GetEnableLocalBloomNgramFilterIndex()) {
                    return fail("Local bloom ngram filter index support is disabled");
                }
                olapIndex->SetClassName("BLOOM_NGRAMM_FILTER");
                olapIndex->SetInheritPortionStorage(true);
                auto* ngram = olapIndex->MutableBloomNGrammFilter();
                const auto& ngramSettings = index.local_bloom_ngram_filter_index();
                FillLocalBloomNgramProto(ngram, ngramSettings);
                ngram->SetColumnId(columnId);
                break;
            }
            case Ydb::Table::TableIndex::kLocalMinMaxIndex: {
                if (!AppData()->FeatureFlags.GetEnableLocalMinMaxIndex()) {
                    return fail(NKikimr::NOlap::NIndexes::NMinMax::FeatureFlagDisabledErrorMessage);
                }
                olapIndex->SetClassName(NKikimr::NOlap::NIndexes::NMinMax::kMinMaxClassName);
                olapIndex->MutableMinMaxIndex()->SetColumnId(columnId);
                const NKikimrSchemeOp::TOlapColumnDescription* columnDesc = nullptr;
                for (auto& column: tableDesc.GetSchema().GetColumns()) {
                    if (column.GetName() == colName) {
                        columnDesc = &column;
                        break;
                    }
                }
                NKikimr::NOlap::NIndexes::NMinMax::SetAppropriateStoregeIdAndInheritPortionStorageBasedOnType(*olapIndex, columnDesc->GetType());
                break;
            }

            default:
                return fail("Unsupported index type for column table import");
        }
    }
    return true;
}

}


template <typename TRequest>
static bool FillAlterTableSettingsDescImpl(NKikimrSchemeOp::TTableDescription& out,
    const TRequest& in, const TTableProfiles& profiles,
    Ydb::StatusIds::StatusCode& code, TString& error, const TAppData* appData)
{

    bool changed = false;
    auto &partitionConfig = *out.MutablePartitionConfig();

    if (in.set_compaction_policy()) {
        if (!profiles.ApplyCompactionPolicy(in.set_compaction_policy(), partitionConfig, code, error, appData)) {
            return false;
        }

        changed = true;
    }

    return NKikimr::FillAlterTableSettingsDesc(out, in, code, error, changed);
}

bool FillAlterTableSettingsDesc(NKikimrSchemeOp::TTableDescription& out,
    const Ydb::Table::AlterTableRequest& in, const TTableProfiles& profiles,
    Ydb::StatusIds::StatusCode& code, TString& error, const TAppData* appData)
{
    return FillAlterTableSettingsDescImpl(out, in, profiles, code, error, appData);
}

bool FillAlterTableSettingsDesc(NKikimrSchemeOp::TTableDescription& out,
    const NKikimrKqp::TKqpAlterTableRequest& in, const TTableProfiles& profiles,
    Ydb::StatusIds::StatusCode& code, TString& error, const TAppData* appData)
{
    return FillAlterTableSettingsDescImpl(out, in, profiles, code, error, appData);
}

template <typename TRequest>
static bool BuildAlterTableAddIndexRequestImpl(const TRequest* req, NKikimrIndexBuilder::TIndexBuildSettings* settings,
    ui64 flags,
    Ydb::StatusIds::StatusCode& code, TString& error)
{
    const auto ops = GetAlterOperationKinds(req);
    if (ops.size() != 1 || *ops.begin() != EAlterOperationKind::AddIndex) {
        code = Ydb::StatusIds::INTERNAL_ERROR;
        error = "Unexpected build alter table add index call.";
        return false;
    }

    if (req->add_indexes_size() != 1) {
        code = Ydb::StatusIds::UNSUPPORTED;
        error = "Only one index can be added by one operation";
        return false;
    }

    const auto desc = req->add_indexes(0);

    if (!desc.name()) {
        code = Ydb::StatusIds::BAD_REQUEST;
        error = "Index must have a name";
        return false;
    }

    if (!desc.index_columns_size()) {
        code = Ydb::StatusIds::BAD_REQUEST;
        error = "At least one column must be specified";
        return false;
    }

    if (!desc.data_columns().empty() && !AppData()->FeatureFlags.GetEnableDataColumnForIndexTable()) {
        code = Ydb::StatusIds::UNSUPPORTED;
        error = "Data column feature is not supported yet";
        return false;
    }

    if (flags & NKqpProto::TKqpSchemeOperation::FLAG_PG_MODE) {
        settings->set_pg_mode(true);
    }

    if (flags & NKqpProto::TKqpSchemeOperation::FLAG_IF_NOT_EXISTS) {
        settings->set_if_not_exist(true);
    }

    if (flags & NKqpProto::TKqpSchemeOperation::FLAG_REBUILD_INDEX) {
        settings->set_is_rebuild(true);
    }

    if (desc.parallel()) {
        settings->set_max_shards_in_flight(desc.parallel());
    }

    settings->set_source_path(req->path());
    auto tableIndex = settings->mutable_index();
    tableIndex->CopyFrom(req->add_indexes(0));

    return true;
}

bool BuildAlterTableAddIndexRequest(const Ydb::Table::AlterTableRequest* req, NKikimrIndexBuilder::TIndexBuildSettings* settings,
    ui64 flags,
    Ydb::StatusIds::StatusCode& code, TString& error)
{
    return BuildAlterTableAddIndexRequestImpl(req, settings, flags, code, error);
}

bool BuildAlterTableAddIndexRequest(const NKikimrKqp::TKqpAlterTableRequest* req, NKikimrIndexBuilder::TIndexBuildSettings* settings,
    ui64 flags,
    Ydb::StatusIds::StatusCode& code, TString& error)
{
    return BuildAlterTableAddIndexRequestImpl(req, settings, flags, code, error);
}

// For DataShard LocalBloomFilter: converts ADD INDEX ... LOCAL USING bloom_filter into
// ESchemeOpAlterTable that sets ByKeyFilterPrefixes in the partition config.
template <typename TRequest>
static bool BuildAlterTableBloomFilterModifySchemeImpl(const TString& path, const TRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme,
    Ydb::StatusIds::StatusCode& code, TString& error)
{
    std::pair<TString, TString> pathPair;
    if (!SplitPathIntoWorkingDirAndName(path, pathPair, error)) {
        code = Ydb::StatusIds::BAD_REQUEST;
        return false;
    }

    modifyScheme->SetWorkingDir(pathPair.first);
    modifyScheme->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpAlterTable);

    auto* tableDesc = modifyScheme->MutableAlterTable();
    tableDesc->SetName(pathPair.second);

    const bool asSchemeObject = AppData()->FeatureFlags.GetEnableLocalIndexAsSchemeObject();

    // Deduplicate prefix lengths: multiple bloom indexes with the same column count collapse into one.
    // Last specified FPP wins for each prefix length; 0 means "not set, use default".
    TMap<ui32, double> bloomPrefixes;
    for (const auto& index : req->add_indexes()) {
        if (index.type_case() != Ydb::Table::TableIndex::kLocalBloomFilterIndex) {
            continue;
        }
        if (index.index_columns().empty()) {
            code = Ydb::StatusIds::BAD_REQUEST;
            error = "Bloom filter index must specify at least one column";
            return false;
        }

        const ui32 prefixLen = static_cast<ui32>(index.index_columns_size());
        const auto& bloomSettings = index.local_bloom_filter_index();
        double resolvedFpp = 0.0;
        if (bloomSettings.has_false_positive_probability()) {
            const double fpp = bloomSettings.false_positive_probability();
            if (fpp <= 0.0 || fpp >= 1.0) {
                code = Ydb::StatusIds::BAD_REQUEST;
                error = "false_positive_probability must be in range (0, 1)";
                return false;
            }
            resolvedFpp = fpp;
        }

        if (asSchemeObject) {
            // Mirror the prefix bloom filter as a named TTableIndex scheme object. Two indexes
            // over the same PK prefix collapse to a single engine prefix, so reject duplicates.

            if (index.name().empty()) {
                code = Ydb::StatusIds::BAD_REQUEST;
                error = "Bloom filter index name must not be empty";
                return false;
            }
            if (bloomPrefixes.contains(prefixLen)) {
                code = Ydb::StatusIds::BAD_REQUEST;
                error = "Multiple LocalBloomFilter indexes over the same primary-key prefix are not allowed";
                return false;
            }
            auto* indexDesc = modifyScheme->MutableAlterTable()->AddTableIndexes();
            indexDesc->SetName(index.name());
            indexDesc->SetType(NKikimrSchemeOp::EIndexTypeLocalBloomFilter);
            indexDesc->SetState(NKikimrSchemeOp::EIndexState::EIndexStateReady);
            for (const auto& col : index.index_columns()) {
                indexDesc->AddKeyColumnNames(col);
            }
            indexDesc->MutableBloomFilterDescription()->SetFalsePositiveProbability(
                resolvedFpp > 0.0 ? resolvedFpp : NTable::DefaultBloomFilterFpp);
        }

        bloomPrefixes[prefixLen] = resolvedFpp;
    }

    for (auto&& [prefixLen, fpp] : bloomPrefixes) {
        auto* entry = tableDesc->MutablePartitionConfig()->AddByKeyFilterPrefixes();
        entry->SetPrefixLength(prefixLen);
        if (fpp > 0.0) {
            entry->SetFalsePositiveProbability(fpp);
        }
    }

    return true;
}

bool BuildAlterTableBloomFilterModifyScheme(const TString& path, const Ydb::Table::AlterTableRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme,
    Ydb::StatusIds::StatusCode& code, TString& error)
{
    return BuildAlterTableBloomFilterModifySchemeImpl(path, req, modifyScheme, code, error);
}

bool BuildAlterTableBloomFilterModifyScheme(const TString& path, const NKikimrKqp::TKqpAlterTableRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme,
    Ydb::StatusIds::StatusCode& code, TString& error)
{
    return BuildAlterTableBloomFilterModifySchemeImpl(path, req, modifyScheme, code, error);
}

template <typename TRequest>
static bool BuildAlterTableBloomFilterModifySchemeImpl(const TRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme,
    Ydb::StatusIds::StatusCode& code, TString& error)
{
    return BuildAlterTableBloomFilterModifyScheme(req->path(), req, modifyScheme, code, error);
}

bool BuildAlterTableBloomFilterModifyScheme(const Ydb::Table::AlterTableRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme,
    Ydb::StatusIds::StatusCode& code, TString& error)
{
    return BuildAlterTableBloomFilterModifySchemeImpl(req, modifyScheme, code, error);
}

bool BuildAlterTableBloomFilterModifyScheme(const NKikimrKqp::TKqpAlterTableRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme,
    Ydb::StatusIds::StatusCode& code, TString& error)
{
    return BuildAlterTableBloomFilterModifySchemeImpl(req, modifyScheme, code, error);
}

template <typename TRequest>
static bool BuildAlterTableSetColumnConstraintRequestImpl(
    const TRequest* req,
    NKikimrSetColumnConstraint::TSetColumnConstraintSettings* settings,
    Ydb::StatusIds::StatusCode& status,
    TString& error)
{
    const auto ops = GetAlterOperationKinds(req);
    if (ops.size() != 1 || *ops.begin() != EAlterOperationKind::SetColumnConstraint) {
        status = Ydb::StatusIds::INTERNAL_ERROR;
        error = "Unexpected build alter table set column constraint call.";
        return false;
    }

    if (!AppData()->FeatureFlags.GetEnableSetColumnConstraint()) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = "Set column constraint is not allowed";
        return false;
    }

    if (req->set_not_null_size() == 0) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = "No column constraints specified";
        return false;
    }

    for (const auto& constraint : req->set_not_null()) {
        if (!constraint.has_column_name()) {
            status = Ydb::StatusIds::BAD_REQUEST;
            error = "Column name is not specified";
            return false;
        }

        settings->AddNotNullColumns(constraint.column_name());
    }

    settings->SetTablePath(req->path());

    return true;
}

bool BuildAlterTableSetColumnConstraintRequest(
    const Ydb::Table::AlterTableRequest* req,
    NKikimrSetColumnConstraint::TSetColumnConstraintSettings* settings,
    Ydb::StatusIds::StatusCode& status,
    TString& error)
{
    return BuildAlterTableSetColumnConstraintRequestImpl(req, settings, status, error);
}

bool BuildAlterTableSetColumnConstraintRequest(
    const NKikimrKqp::TKqpAlterTableRequest* req,
    NKikimrSetColumnConstraint::TSetColumnConstraintSettings* settings,
    Ydb::StatusIds::StatusCode& status,
    TString& error)
{
    return BuildAlterTableSetColumnConstraintRequestImpl(req, settings, status, error);
}


template <typename TRequest>
static bool BuildAlterTableCompactRequestImpl(const TRequest* req, NKikimrForcedCompaction::TForcedCompactionSettings* settings,
    Ydb::StatusIds::StatusCode& status, TString& error)
{
    const auto ops = GetAlterOperationKinds(req);
    if (ops.size() != 1 || *ops.begin() != EAlterOperationKind::Compact) {
        status = Ydb::StatusIds::INTERNAL_ERROR;
        error = "Unexpected build alter table compact call.";
        return false;
    }

    if (!AppData()->FeatureFlags.GetEnableForcedCompactions()) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = "Compact is not allowed";
        return false;
    }

    if (req->has_compact()) {
        if (req->compact().has_cascade()) {
            settings->set_cascade(req->compact().cascade());
        }
        if (req->compact().has_max_shards_in_flight()) {
            i32 maxShardsInFlight = req->compact().max_shards_in_flight();
            if (maxShardsInFlight <= 0) {
                status = Ydb::StatusIds::BAD_REQUEST;
                error = "MAX_SHARDS_IN_FLIGHT should be positive";
                return false;
            }
            settings->set_max_shards_in_flight(maxShardsInFlight);
        }
    }

    settings->set_source_path(req->path());

    return true;
}

bool BuildAlterTableCompactRequest(const Ydb::Table::AlterTableRequest* req, NKikimrForcedCompaction::TForcedCompactionSettings* settings,
    Ydb::StatusIds::StatusCode& status, TString& error)
{
    return BuildAlterTableCompactRequestImpl(req, settings, status, error);
}

bool BuildAlterTableCompactRequest(const NKikimrKqp::TKqpAlterTableRequest* req, NKikimrForcedCompaction::TForcedCompactionSettings* settings,
    Ydb::StatusIds::StatusCode& status, TString& error)
{
    return BuildAlterTableCompactRequestImpl(req, settings, status, error);
}

static void FillColumnDefault(const NKikimrKqp::TKqpColumnMetadataProto& in,
    NKikimrSchemeOp::TColumnDescription& out)
{
    using TColumn = NKikimrKqp::TKqpColumnMetadataProto;
    switch (in.GetDefaultKind()) {
        case TColumn::DEFAULT_KIND_NULL:
            out.SetEmptyDefault(google::protobuf::NULL_VALUE);
            break;
        case TColumn::DEFAULT_KIND_LITERAL:
            out.MutableDefaultFromLiteral()->CopyFrom(in.GetDefaultFromLiteral());
            break;
        case TColumn::DEFAULT_KIND_SEQUENCE:
            out.SetDefaultFromSequence(in.GetDefaultFromSequence());
            break;
        case TColumn::DEFAULT_KIND_EXPRESSION: {
            const auto& expression = in.GetDefaultFromExpression();
            auto& generated = *out.MutableDefaultFromExpression();
            generated.SetExprText(expression.GetExprText());
            generated.SetExprTextVersion(expression.GetExprTextVersion());
            generated.SetStored(expression.GetStored());
            generated.SetWritable(expression.GetWritable());
            generated.MutableDependencyColumnNames()->CopyFrom(expression.GetDependencies());
            break;
        }
        case TColumn::DEFAULT_KIND_UNSPECIFIED:
            break;
    }
}

static void FillColumnDefaultLiteral(const Ydb::TypedValue& literal,
    NKikimrSchemeOp::TColumnDescription& column)
{
    if (literal.value().has_null_flag_value()) {
        column.SetEmptyDefault(google::protobuf::NULL_VALUE);
    } else {
        column.MutableDefaultFromLiteral()->CopyFrom(literal);
    }
}

static bool FillColumnDefault(const Ydb::Table::ColumnMeta& column, NKikimrSchemeOp::TColumnDescription& out,
    Ydb::StatusIds::StatusCode& status, TString& error)
{
    switch (column.default_value_case()) {
        case Ydb::Table::ColumnMeta::kFromLiteral:
            FillColumnDefaultLiteral(column.from_literal(), out);
            break;
        case Ydb::Table::ColumnMeta::kFromSequence:
            out.SetDefaultFromSequence(column.from_sequence().name());
            break;
        case Ydb::Table::ColumnMeta::kEmptyDefault:
            out.SetEmptyDefault(google::protobuf::NullValue());
            break;
        case Ydb::Table::ColumnMeta::kDefaultFromExpression: {
            auto& expression = *out.MutableDefaultFromExpression();
            expression.SetExprText(column.default_from_expression().expression());
            expression.SetWritable(true);
            expression.SetStored(true);
            break;
        }
        case Ydb::Table::ColumnMeta::kGeneratedFromExpression: {
            const auto& generated = column.generated_from_expression();
            using TGenerated = Ydb::Table::GeneratedExpression;
            const auto mode = generated.mode();
            if (mode != TGenerated::MODE_UNSPECIFIED && mode != TGenerated::MODE_STORED && mode != TGenerated::MODE_VIRTUAL) {
                status = Ydb::StatusIds::BAD_REQUEST;
                error = "Invalid generated column mode for column: " + column.name();
                return false;
            }
            auto& expression = *out.MutableDefaultFromExpression();
            expression.SetExprText(generated.expression());
            expression.SetWritable(false);
            expression.SetStored(mode == TGenerated::MODE_STORED);
            break;
        }
        default:
            break;
    }

    return true;
}

static bool CheckRowColumnCompression(bool hasCompression, Ydb::StatusIds::StatusCode& status, TString& error) {
    if (hasCompression) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = "Column Compression is not supported in row tables. Use COLUMN FAMILY.";
        return false;
    }
    return true;
}

static bool FillRowColumnFamilyAndDefault(const Ydb::Table::ColumnMeta& column, NKikimrSchemeOp::TColumnDescription& out,
    Ydb::StatusIds::StatusCode& status, TString& error)
{
    if (!column.family().empty()) {
        out.SetFamilyName(column.family());
    }
    if (!CheckRowColumnCompression(column.has_compression(), status, error)) {
        return false;
    }
    return FillColumnDefault(column, out, status, error);
}

static bool FillRowColumnFamilyAndDefault(const NKikimrKqp::TKqpColumnMetadataProto& column, NKikimrSchemeOp::TColumnDescription& out,
    Ydb::StatusIds::StatusCode& status, TString& error)
{
    if (column.FamilySize() > 1) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = "Unsupported number of families";
        return false;
    }
    if (column.FamilySize() && !column.GetFamily(0).empty()) {
        out.SetFamilyName(column.GetFamily(0));
    }
    if (!CheckRowColumnCompression(column.HasCompression(), status, error)) {
        return false;
    }
    FillColumnDefault(column, out);
    return true;
}

enum class ERowColumnConversion {
    RejectExpressions,
    PrepareExpressions,
};

static bool FillRowColumns(NKikimrSchemeOp::TTableDescription& out,
    const google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta>& in,
    Ydb::StatusIds::StatusCode& status, TString& error, ERowColumnConversion conversion);

static bool CheckColumnExpressionSupport(const Ydb::Table::ColumnMeta& column,
    Ydb::StatusIds::StatusCode& status, TString& error)
{
    if (column.has_default_from_expression() || column.has_generated_from_expression()) {
        status = Ydb::StatusIds::UNSUPPORTED;
        error = "Column expressions are not supported for column: " + column.name();
        return false;
    }
    return true;
}

static void NormalizeSequenceDefaultPath(NKikimrSchemeOp::TColumnDescription& column, const TString& workingDir) {
    if (column.HasDefaultFromSequence() && !IsStartWithSlash(column.GetDefaultFromSequence())) {
        column.SetDefaultFromSequence(JoinPath({workingDir, column.GetDefaultFromSequence()}));
    }
}

static bool FillAlterColumnDescription(const Ydb::Table::ColumnMeta& alter, NKikimrSchemeOp::TColumnDescription& column,
    Ydb::StatusIds::StatusCode& status, TString& error, ERowColumnConversion conversion)
{
    if (conversion == ERowColumnConversion::RejectExpressions && !CheckColumnExpressionSupport(alter, status, error)) {
        return false;
    }

    column.SetName(alter.name());
    if (alter.Hasnot_null()) {
        column.SetNotNull(alter.Getnot_null());
    }
    return FillRowColumnFamilyAndDefault(alter, column, status, error);
}

static bool FillAlterColumnDescription(const NKikimrKqp::TKqpColumnMetadataProto& alter, NKikimrSchemeOp::TColumnDescription& column,
    Ydb::StatusIds::StatusCode& status, TString& error, ERowColumnConversion)
{
    column.SetName(alter.GetName());
    if (alter.HasNotNull()) {
        column.SetNotNull(alter.GetNotNull());
    }
    return FillRowColumnFamilyAndDefault(alter, column, status, error);
}

static bool FillRowColumns(NKikimrSchemeOp::TTableDescription& out,
    const google::protobuf::RepeatedPtrField<NKikimrKqp::TKqpColumnMetadataProto>& columns,
    Ydb::StatusIds::StatusCode& status, TString& error, ERowColumnConversion)
{
    return FillColumnDescription(out, columns, status, error);
}

template <typename TRequest>
static bool FillAlterTableColumns(const TRequest& request, NKikimrSchemeOp::TTableDescription& table, const TString& workingDir,
    Ydb::StatusIds::StatusCode& status, TString& error, ERowColumnConversion conversion)
{
    for (const auto& name : request.drop_columns()) {
        table.AddDropColumns()->SetName(name);
    }

    if (!FillRowColumns(table, request.add_columns(), status, error, conversion)) {
        return false;
    }
    for (auto& column : *table.MutableColumns()) {
        NormalizeSequenceDefaultPath(column, workingDir);
    }

    for (const auto& change : request.alter_columns()) {
        auto& column = *table.AddColumns();
        if (!FillAlterColumnDescription(change, column, status, error, conversion)) {
            return false;
        }
        NormalizeSequenceDefaultPath(column, workingDir);
    }
    return true;
}

template <typename TRequest>
static bool BuildAlterTableModifySchemeImpl(const TString& path, const TRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme, const TTableProfiles& profiles,
    const TPathId& resolvedPathId,
    Ydb::StatusIds::StatusCode& code, TString& error, ERowColumnConversion conversion = ERowColumnConversion::RejectExpressions)
{
    std::pair<TString, TString> pathPair;
    const auto ops = GetAlterOperationKinds(req);
    if (ops.empty()) {
        code = Ydb::StatusIds::BAD_REQUEST;
        error = "Empty alter";
        return false;
    }

    if (ops.size() > 1) {
        code = Ydb::StatusIds::UNSUPPORTED;
        error = "Mixed alter is unsupported";
        return false;
    }

    const auto OpType = *ops.begin();

    if (!SplitPathIntoWorkingDirAndName(path, pathPair, error)) {
        code = Ydb::StatusIds::BAD_REQUEST;
        return false;
    }

    if (!AppData()->FeatureFlags.GetEnableChangefeeds() && OpType == EAlterOperationKind::AddChangefeed) {
        code = Ydb::StatusIds::UNSUPPORTED;
        error =  "Changefeeds are not supported yet";
        return false;
    }

    if (req->rename_indexes_size() != 1 && OpType == EAlterOperationKind::RenameIndex) {
        code = Ydb::StatusIds::UNSUPPORTED;
        error = "Only one index can be renamed by one operation";
        return false;
    }

    if (req->drop_changefeeds_size() != 1 && OpType == EAlterOperationKind::DropChangefeed) {
        code = Ydb::StatusIds::UNSUPPORTED;
        error = "Only one changefeed can be removed by one operation";
        return false;
    }

    if (req->add_changefeeds_size() != 1 && OpType == EAlterOperationKind::AddChangefeed) {
        code = Ydb::StatusIds::UNSUPPORTED;
        error = "Only one changefeed can be added by one operation";
        return false;
    }

    if (req->drop_indexes_size() != 1 && OpType == EAlterOperationKind::DropIndex) {
        code = Ydb::StatusIds::UNSUPPORTED;
        error = "Only one index can be removed by one operation";
        return false;
    }

    const auto& workingDir = pathPair.first;
    const auto& name = pathPair.second;
    modifyScheme->SetWorkingDir(workingDir);

    for(const auto& rename: req->rename_indexes()) {
        modifyScheme->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpMoveIndex);
        auto& alter = *modifyScheme->MutableMoveIndex();
        alter.SetTablePath(path);
        alter.SetSrcPath(rename.source_name());
        alter.SetDstPath(rename.destination_name());
        alter.SetAllowOverwrite(rename.replace_destination());
    }

    for (const auto& drop : req->drop_changefeeds()) {
        modifyScheme->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpDropCdcStream);
        auto op = modifyScheme->MutableDropCdcStream();
        op->AddStreamName(drop);
        op->SetTableName(name);
    }

    for (const auto &add : req->add_changefeeds()) {
        modifyScheme->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpCreateCdcStream);
        auto op = modifyScheme->MutableCreateCdcStream();
        op->SetTableName(name);

        if (add.has_retention_period()) {
            op->SetRetentionPeriodSeconds(add.retention_period().seconds());
        }

        if (add.has_topic_partitioning_settings()) {
            i64 minActivePartitions =
                add.topic_partitioning_settings().min_active_partitions();
            if (minActivePartitions < 0) {
                code = Ydb::StatusIds::BAD_REQUEST;
                error = "Topic partitions count must be positive";
                return false;
            } else if (minActivePartitions == 0) {
                minActivePartitions = 1;
            }
            if (minActivePartitions > Max<ui32>()) {
                // Internal fields are uint32, a larger value would silently truncate.
                code = Ydb::StatusIds::BAD_REQUEST;
                error = TStringBuilder() << "min_active_partitions must not exceed " << Max<ui32>();
                return false;
            }
            op->SetTopicPartitions(minActivePartitions);

            const bool hasAutoPartitioning = add.topic_partitioning_settings().has_auto_partitioning_settings();
            if (hasAutoPartitioning) {
                auto& partitioningSettings = add.topic_partitioning_settings().auto_partitioning_settings();
                op->SetTopicAutoPartitioning(partitioningSettings.strategy() != ::Ydb::Topic::AutoPartitioningStrategy::AUTO_PARTITIONING_STRATEGY_DISABLED);
            }

            const bool keyRangeEnabled = AppData()->FeatureFlags.GetEnableCdcKeyRangePartitioning();
            if (hasAutoPartitioning || keyRangeEnabled) {
                i64 maxActivePartitions =
                    add.topic_partitioning_settings().max_active_partitions();
                if (maxActivePartitions < 0) {
                    code = Ydb::StatusIds::BAD_REQUEST;
                    error = "Topic max active partitions count must be positive";
                    return false;
                } else if (maxActivePartitions == 0 && !keyRangeEnabled) {
                    // Unset max keeps the historical ceiling of 50, but never
                    // below the requested min. The effective value is
                    // materialized on the wire so older schemeshards keep
                    // accepting the request during a rolling upgrade.
                    maxActivePartitions = std::max<i64>(minActivePartitions, 50);
                }
                if (maxActivePartitions > Max<ui32>()) {
                    // Internal fields are uint32, a larger value would silently truncate.
                    code = Ydb::StatusIds::BAD_REQUEST;
                    error = TStringBuilder() << "max_active_partitions must not exceed " << Max<ui32>();
                    return false;
                }
                if (maxActivePartitions > 0) {
                    op->SetMaxPartitionCount(maxActivePartitions);
                }
            }
        }

        if (!FillChangefeedDescription(*op->MutableStreamDescription(), add, code, error)) {
            return false;
        }
    }

    for (const auto& drop : req->drop_indexes()) {
        modifyScheme->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpDropIndex);
        auto desc = modifyScheme->MutableDropIndex();
        desc->SetIndexName(drop);
        desc->SetTableName(name);
    }

    if (OpType == EAlterOperationKind::Common) {
        modifyScheme->SetOperationType(
            NKikimrSchemeOp::EOperationType::ESchemeOpAlterTable);

        auto desc = modifyScheme->MutableAlterTable();
        desc->SetName(name);

        if (!FillAlterTableColumns(*req, *desc, workingDir, code, error, conversion)) {
            return false;
        }

        bool hadPartitionConfig = desc->HasPartitionConfig();
        TColumnFamilyManager families(desc->MutablePartitionConfig());
        TTierManager tiers(desc->MutablePartitionConfig());

        // Apply storage settings to the default column family
        if (req->has_alter_storage_settings()) {
            if (!families.ApplyStorageSettings(req->alter_storage_settings(), &code,
                                            &error)) {
                return false;
            }
        }

        for (const auto &familySettings : req->add_column_families()) {
            if (!families.ApplyFamilySettings(familySettings, &code, &error)) {
                return false;
            }
        }

        for (const auto &familySettings : req->alter_column_families()) {
            if (!families.ApplyFamilySettings(familySettings, &code, &error)) {
                return false;
            }
        }

        for (const auto& tierSettings : req->add_tiers()) {
            if (!tiers.ApplyTierSettings(tierSettings, &code, &error)) {
                return false;
            }
        }

        for (const auto& tierSettings : req->alter_tiers()) {
            if (!tiers.ApplyTierSettings(tierSettings, &code, &error)) {
                return false;
            }
        }
        if (!tiers.FinalizeCompressionLevels(&code, &error)) {
            return false;
        }

        // Avoid altering partition config unless we changed something
        if (!families.Modified && !tiers.Modified && !hadPartitionConfig) {
            desc->ClearPartitionConfig();
        }

        if (!FillAlterTableSettingsDesc(*desc, *req, profiles, code, error,
                                        AppData())) {
            return false;
        }

        for (const auto& statistics : req->add_statistics()) {
            auto* statisticsDesc = desc->AddMultiColumnStatistics();
            statisticsDesc->SetName(statistics.name());
            for (const auto& column : statistics.columns()) {
                statisticsDesc->AddColumnNames(column);
            }
            for (const auto type : statistics.types()) {
                switch (type) {
                    case Ydb::Table::TableMultiColumnStatistics::COUNT_MIN_SKETCH:
                        statisticsDesc->AddTypes(NKikimrSchemeOp::EMultiColumnStatisticsType::COUNT_MIN_SKETCH);
                        break;
                    case Ydb::Table::TableMultiColumnStatistics::EQ_HEIGHT_HISTOGRAM:
                        statisticsDesc->AddTypes(NKikimrSchemeOp::EMultiColumnStatisticsType::EQ_HEIGHT_HISTOGRAM);
                        break;
                    default:
                        code = Ydb::StatusIds::BAD_REQUEST;
                        error = "Unknown statistic type";
                        return false;
                }
            }
        }

        for (const auto& drop : req->drop_statistics()) {
            desc->AddDropMultiColumnStatistics(drop);
        }
    }

    if (OpType == EAlterOperationKind::Attribute) {
        modifyScheme->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpAlterUserAttributes);
        if (resolvedPathId) {
            modifyScheme->AddApplyIf()->SetPathId(resolvedPathId.LocalPathId);
        }

        auto& alter = *modifyScheme->MutableAlterUserAttributes();
        alter.SetPathName(name);

        for (auto [key, value] : req->alter_attributes()) {
            auto& attr = *alter.AddUserAttributes();
            attr.SetKey(key);
            if (value) {
                attr.SetValue(value);
            }
        }
    }

    return true;
}

bool BuildAlterTableModifyScheme(const TString& path, const Ydb::Table::AlterTableRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme, const TTableProfiles& profiles,
    const TPathId& resolvedPathId,
    Ydb::StatusIds::StatusCode& code, TString& error)
{
    return BuildAlterTableModifySchemeImpl(path, req, modifyScheme, profiles, resolvedPathId, code, error);
}

bool BuildAlterTableForExpressionValidation(const TString& path, const Ydb::Table::AlterTableRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme, const TTableProfiles& profiles, const TPathId& resolvedPathId,
    Ydb::StatusIds::StatusCode& code, TString& error)
{
    return BuildAlterTableModifySchemeImpl(path, req, modifyScheme, profiles, resolvedPathId, code, error,
        ERowColumnConversion::PrepareExpressions);
}

bool BuildAlterTableModifyScheme(const TString& path, const NKikimrKqp::TKqpAlterTableRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme, const TTableProfiles& profiles,
    const TPathId& resolvedPathId,
    Ydb::StatusIds::StatusCode& code, TString& error)
{
    return BuildAlterTableModifySchemeImpl(path, req, modifyScheme, profiles, resolvedPathId, code, error);
}

template <typename TRequest>
static bool BuildAlterTableModifySchemeImpl(const TRequest* req, NKikimrSchemeOp::TModifyScheme* modifyScheme,
    const TTableProfiles& profiles, const TPathId& resolvedPathId, Ydb::StatusIds::StatusCode& code, TString& error)
{
    return BuildAlterTableModifyScheme(req->path(), req, modifyScheme, profiles, resolvedPathId, code, error);
}

bool BuildAlterTableModifyScheme(const Ydb::Table::AlterTableRequest* req, NKikimrSchemeOp::TModifyScheme* modifyScheme,
    const TTableProfiles& profiles, const TPathId& resolvedPathId, Ydb::StatusIds::StatusCode& code, TString& error)
{
    return BuildAlterTableModifySchemeImpl(req, modifyScheme, profiles, resolvedPathId, code, error);
}

bool BuildAlterTableModifyScheme(const NKikimrKqp::TKqpAlterTableRequest* req, NKikimrSchemeOp::TModifyScheme* modifyScheme,
    const TTableProfiles& profiles, const TPathId& resolvedPathId, Ydb::StatusIds::StatusCode& code, TString& error)
{
    return BuildAlterTableModifySchemeImpl(req, modifyScheme, profiles, resolvedPathId, code, error);
}

template <typename TColumn>
static Ydb::Type* AddColumn(Ydb::Table::ColumnMeta* newColumn, const TColumn& column) {
    newColumn->set_name(column.GetName());

    Ydb::Type* columnType = nullptr;
    auto typeDesc = NPg::TypeDescFromPgTypeName(column.GetType());
    if (typeDesc) {
        columnType = newColumn->mutable_type();
        auto* pg = columnType->mutable_pg_type();
        pg->set_type_name(NPg::PgTypeNameFromTypeDesc(typeDesc));
        pg->set_type_modifier(NPg::TypeModFromPgTypeName(column.GetType()));
        pg->set_oid(NPg::PgTypeIdFromTypeDesc(typeDesc));
        pg->set_typlen(0);
        pg->set_typmod(0);
        if (column.GetNotNull()) {
            newColumn->set_not_null(column.GetNotNull());
        }
    } else if (column.HasTypeInfo() && column.GetTypeInfo().HasDecimalPrecision() && column.GetTypeInfo().HasDecimalScale()) {
        if (column.GetNotNull()) {
            columnType = newColumn->mutable_type();
            newColumn->set_not_null(column.GetNotNull());
        } else {
            columnType = newColumn->mutable_type()->mutable_optional_type()->mutable_item();
        }
        Y_ENSURE(columnType);
        auto typeParams = columnType->mutable_decimal_type();
        typeParams->set_precision(column.GetTypeInfo().GetDecimalPrecision());
        typeParams->set_scale(column.GetTypeInfo().GetDecimalScale());
    } else {
        NYql::NProto::TypeIds protoType;
        if (!NYql::NProto::TypeIds_Parse(column.GetType(), &protoType)) {
            throw NYql::TErrorException(NKikimrIssues::TIssuesIds::DEFAULT_ERROR)
                << "Got invalid type: " << column.GetType() << " for column: " << column.GetName();
        }
        if (column.GetNotNull()) {
            columnType = newColumn->mutable_type();
            newColumn->set_not_null(column.GetNotNull());
        } else {
            columnType = newColumn->mutable_type()->mutable_optional_type()->mutable_item();
        }
        Y_ENSURE(columnType);
        NMiniKQL::ExportPrimitiveTypeToProto(protoType, *columnType);
    }
    return columnType;
}

template <>
Ydb::Type* AddColumn<NKikimrSchemeOp::TColumnDescription>(Ydb::Table::ColumnMeta* newColumn, const NKikimrSchemeOp::TColumnDescription& column) {
    newColumn->set_name(column.GetName());

    Ydb::Type* columnType = nullptr;
    auto typeDesc = NPg::TypeDescFromPgTypeName(column.GetType());
    if (typeDesc) {
        columnType = newColumn->mutable_type();
        auto* pg = columnType->mutable_pg_type();
        pg->set_type_name(NPg::PgTypeNameFromTypeDesc(typeDesc));
        pg->set_type_modifier(NPg::TypeModFromPgTypeName(column.GetType()));
        pg->set_oid(NPg::PgTypeIdFromTypeDesc(typeDesc));
        pg->set_typlen(0);
        pg->set_typmod(0);
        if (column.GetNotNull()) {
            newColumn->set_not_null(column.GetNotNull());
        }
    } else if (column.HasTypeInfo() && column.GetTypeInfo().HasDecimalPrecision()) {
        if (column.GetNotNull()) {
            columnType = newColumn->mutable_type();
        } else {
            columnType = newColumn->mutable_type()->mutable_optional_type()->mutable_item();
        }
        Y_ENSURE(columnType);
        auto typeParams = columnType->mutable_decimal_type();
        typeParams->set_precision(column.GetTypeInfo().GetDecimalPrecision());
        typeParams->set_scale(column.GetTypeInfo().GetDecimalScale());
    } else {
        NYql::NProto::TypeIds protoType;
        if (!NYql::NProto::TypeIds_Parse(column.GetType(), &protoType)) {
            throw NYql::TErrorException(NKikimrIssues::TIssuesIds::DEFAULT_ERROR)
                << "Got invalid type: " << column.GetType() << " for column: " << column.GetName();
        }
        if (column.GetNotNull()) {
            columnType = newColumn->mutable_type();
        } else {
            columnType = newColumn->mutable_type()->mutable_optional_type()->mutable_item();
        }
        Y_ENSURE(columnType);
        NMiniKQL::ExportPrimitiveTypeToProto(protoType, *columnType);
    }
    switch (column.GetDefaultValueCase()) {
        case NKikimrSchemeOp::TColumnDescription::kDefaultFromLiteral: {
            auto fromLiteral = newColumn->mutable_from_literal();
            *fromLiteral = column.GetDefaultFromLiteral();
            break;
        }
        case NKikimrSchemeOp::TColumnDescription::kDefaultFromSequence: {
            auto* fromSequence = newColumn->mutable_from_sequence();
            fromSequence->set_name(column.GetDefaultFromSequence());
            break;
        }
        case NKikimrSchemeOp::TColumnDescription::kEmptyDefault: {
            newColumn->set_empty_default(google::protobuf::NullValue());
            break;
        }
        case NKikimrSchemeOp::TColumnDescription::kDefaultFromExpression: {
            const auto& expression = column.GetDefaultFromExpression();
            if (expression.GetWritable()) {
                newColumn->mutable_default_from_expression()->set_expression(expression.GetExprText());
            } else {
                auto& generated = *newColumn->mutable_generated_from_expression();
                generated.set_expression(expression.GetExprText());
                generated.set_mode(expression.GetStored()
                    ? Ydb::Table::GeneratedExpression::MODE_STORED
                    : Ydb::Table::GeneratedExpression::MODE_VIRTUAL);
            }
            break;
        }
        default: break;
    }

    return columnType;
}

void FillColumnDescription(Ydb::Table::ColumnMeta& out, const NKikimrSchemeOp::TColumnDescription& in) {
    AddColumn(&out, in);
}

bool HasDataTieringSettings(const NKikimrSchemeOp::TPartitionConfig& config,
        const NKikimrSchemeOp::TTTLSettings& ttl) 
{
    return config.TiersSize() || config.HasTieringPolicy()
        || AnyOf(ttl.GetEnabled().GetTiers(), [](const auto& tier) { return tier.HasMoveToTier(); });
}

bool HasDataTieringSettings(const NKikimrSchemeOp::TTableDescription& table) {
    return HasDataTieringSettings(table.GetPartitionConfig(), table.GetTTLSettings());
}

template <typename TYdbProto>
void FillColumnDescriptionImpl(TYdbProto& out,
        NKikimrMiniKQL::TType& splitKeyType, const NKikimrSchemeOp::TTableDescription& in) {

    splitKeyType.SetKind(NKikimrMiniKQL::ETypeKind::Tuple);
    splitKeyType.MutableTuple()->MutableElement()->Reserve(in.KeyColumnIdsSize());
    THashMap<ui32, size_t> columnIdToKeyPos;
    for (size_t keyPos = 0; keyPos < in.KeyColumnIdsSize(); ++keyPos) {
        ui32 colId = in.GetKeyColumnIds(keyPos);
        columnIdToKeyPos[colId] = keyPos;
        splitKeyType.MutableTuple()->AddElement();
    }

    for (const auto& column : in.GetColumns()) {
        // DescribeTable exposes ready columns and has no public build-state field.
        // Other output protos retain the full schema for schema-copying and system-view flows.
        if constexpr (std::is_same_v<TYdbProto, Ydb::Table::DescribeTableResult>) {
            if (column.GetIsBuildInProgress()) {
                continue;
            }
        }
        auto newColumn = out.add_columns();
        Ydb::Type* columnType = AddColumn(newColumn, column);

        if (columnIdToKeyPos.count(column.GetId())) {
            size_t keyPos = columnIdToKeyPos[column.GetId()];
            auto tupleElement = splitKeyType.MutableTuple()->MutableElement(keyPos);
            tupleElement->SetKind(NKikimrMiniKQL::ETypeKind::Optional);
            ConvertYdbTypeToMiniKQLType(*columnType, *tupleElement->MutableOptional()->MutableItem());
        }

        if (column.HasFamilyName()) {
            newColumn->set_family(column.GetFamilyName());
        }
    }

    if constexpr (!std::is_same_v<TYdbProto, Ydb::Table::DescribeSystemViewResult>) {
        if (in.HasTTLSettings()) {
            if (in.GetTTLSettings().HasEnabled()) {
                const auto* ttl = &in.GetTTLSettings().GetEnabled();
                NKikimrSchemeOp::TTTLSettings::TEnabled publicTtl;
                if constexpr (std::is_same_v<TYdbProto, Ydb::Table::DescribeTableResult>) {
                    if (AnyOf(ttl->GetTiers(), [](const auto& tier) { return tier.HasMoveToTier(); })) {
                        // Describe the supported TTL settings until the public API exposes tiers.
                        // Schema export must continue using the strict conversion below.
                        publicTtl.CopyFrom(*ttl);
                        publicTtl.ClearTiers();
                        for (const auto& tier : ttl->GetTiers()) {
                            if (!tier.HasMoveToTier()) {
                                publicTtl.AddTiers()->CopyFrom(tier);
                            }
                        }
                        if (!publicTtl.TiersSize()) {
                            return;
                        }
                        ttl = &publicTtl;
                    }
                }
                Ydb::StatusIds::StatusCode code;
                TString error;
                if (!FillTtlSettings(*out.mutable_ttl_settings(), *ttl, code, error)) {
                    ythrow yexception() << "invalid TTL settings: " << error;
                }
            }
        }
    }
}

void FillColumnDescription(Ydb::Table::DescribeTableResult& out,
        NKikimrMiniKQL::TType& splitKeyType, const NKikimrSchemeOp::TTableDescription& in) {
    FillColumnDescriptionImpl(out, splitKeyType, in);
}

void FillColumnDescription(Ydb::Table::DescribeSystemViewResult& out, const NKikimrSchemeOp::TTableDescription& in) {
    NKikimrMiniKQL::TType splitKeyType;
    FillColumnDescriptionImpl(out, splitKeyType, in);
}

void FillColumnDescription(Ydb::Table::CreateTableRequest& out,
        NKikimrMiniKQL::TType& splitKeyType, const NKikimrSchemeOp::TTableDescription& in) {
    FillColumnDescriptionImpl(out, splitKeyType, in);
}

template <typename TYdbProto>
void FillMultiColumnStatisticsDescriptionImpl(TYdbProto& out,
        const google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TMultiColumnStatisticsDescription>& in);

template <typename TYdbProto>
void FillColumnDescriptionImpl(TYdbProto& out, const NKikimrSchemeOp::TColumnTableDescription& in) {
    auto& schema = in.GetSchema();

    for (const auto& column : schema.GetColumns()) {
        auto newColumn = out.add_columns();
        AddColumn(newColumn, column);

        if (column.HasColumnFamilyName()) {
            newColumn->set_family(column.GetColumnFamilyName());
        }

        const auto& compression = column.GetSerializer().GetArrowCompression();
        if (compression.HasCodec()) {
            auto* newCompression = newColumn->mutable_compression();
            switch (compression.GetCodec()) {
                case NKikimrSchemeOp::ColumnCodecPlain:
                    newCompression->set_algorithm(Ydb::Table::ColumnCompression::ALGORITHM_OFF);
                    break;
                case NKikimrSchemeOp::ColumnCodecLZ4:
                    newCompression->set_algorithm(Ydb::Table::ColumnCompression::ALGORITHM_LZ4);
                    break;
                case NKikimrSchemeOp::ColumnCodecZSTD:
                    newCompression->set_algorithm(Ydb::Table::ColumnCompression::ALGORITHM_ZSTD);
                    break;
                default:
                    ythrow yexception() << "Unsupported column compression codec: " << static_cast<int>(compression.GetCodec());
            }
            if (compression.HasLevel()) {
                newCompression->set_compression_level(compression.GetLevel());
            }
        }

        if (column.HasDefaultValue() && column.GetDefaultValue().HasScalar()) {
            NOlap::TColumnDefaultScalarValue scalar;
            if (scalar.DeserializeFromProto(column.GetDefaultValue()).IsSuccess()) {
                NScheme::TTypeInfo typeInfo;
                if (column.GetTypeId()) {
                    typeInfo = NScheme::TypeInfoModFromProtoColumnType(column.GetTypeId(),
                        column.HasTypeInfo() ? &column.GetTypeInfo() : nullptr).TypeInfo;
                } else {
                    NYql::NProto::TypeIds protoType;
                    if (NYql::NProto::TypeIds_Parse(column.GetType(), &protoType)) {
                        typeInfo = NScheme::TTypeInfo(static_cast<NScheme::TTypeId>(protoType));
                    }
                }
                const auto arrowType = NArrow::GetArrowType(typeInfo);
                if (arrowType.ok()) {
                    scalar.AlignToColumnType(*arrowType);
                }
                auto typed = scalar.SerializeToTypedValue(typeInfo);
                if (typed.IsSuccess()) {
                    *newColumn->mutable_from_literal() = typed.DetachResult();
                }
            }
        }

        if (column.HasDataAccessorConstructor()) {
            switch (column.GetDataAccessorConstructor().Implementation_case()) {
                case NKikimrArrowAccessorProto::TConstructor::ImplementationCase::kDictionary:
                    newColumn->add_encoding()->mutable_dictionary();
                    break;
                case NKikimrArrowAccessorProto::TConstructor::ImplementationCase::kPlain:
                    newColumn->add_encoding()->mutable_off();
                    break;
                case NKikimrArrowAccessorProto::TConstructor::ImplementationCase::IMPLEMENTATION_NOT_SET:
                    newColumn->add_encoding();
                    break;
                default:
                    break;
            }
        }
    }

    for (auto& name : schema.GetKeyColumnNames()) {
        out.add_primary_key(name);
    }

    if (in.HasSharding() && in.GetSharding().HasHashSharding()) {
        auto * partitioning = out.mutable_partitioning_settings();
        for (auto& column : in.GetSharding().GetHashSharding().GetColumns()) {
            partitioning->add_partition_by(column);
        }
    }

    if (in.HasTtlSettings()) {
        if (in.GetTtlSettings().HasEnabled()) {
            Ydb::StatusIds::StatusCode status;
            TString error;
            if (!FillTtlSettings(*out.mutable_ttl_settings(), in.GetTtlSettings().GetEnabled(), status, error)) {
                ythrow yexception() << "invalid TTL settings: " << error;
            }
        }
    }

    FillMultiColumnStatisticsDescriptionImpl(out, in.GetMultiColumnStatistics());

    out.set_store_type(Ydb::Table::StoreType::STORE_TYPE_COLUMN);
}

namespace {

template <bool kSetDescribeIndexStatus, typename TOut>
void FillColumnTableIndexesFromOlapColumnSchema(
    TOut& out, const NKikimrSchemeOp::TColumnTableDescription& in)
{
    const auto& schema = in.GetSchema();
    THashMap<ui32, TString> idToName;
    idToName.reserve(schema.ColumnsSize());
    for (const auto& col : schema.GetColumns()) {
        if (col.HasId() && col.HasName()) {
            idToName[col.GetId()] = col.GetName();
        }
    }

    for (const auto& olapIndex : schema.GetIndexes()) {
        if (!olapIndex.HasName()) {
            continue;
        }

        switch (olapIndex.GetImplementationCase()) {
            case NKikimrSchemeOp::TOlapIndexDescription::kBloomFilter: {
                const auto& bloom = olapIndex.GetBloomFilter();
                if (bloom.GetColumnIds().empty()) {
                    continue;
                }

                bool ok = true;
                for (auto&& colId : bloom.GetColumnIds()) {
                    if (!idToName.contains(colId)) {
                        ok = false;
                        break;
                    }
                }

                if (!ok) {
                    continue;
                }

                auto* ydbIndex = out.add_indexes();
                if constexpr (kSetDescribeIndexStatus) {
                    ydbIndex->set_status(Ydb::Table::TableIndexDescription::STATUS_READY);
                }
                ydbIndex->set_name(olapIndex.GetName());
                for (auto&& colId : bloom.GetColumnIds()) {
                    ydbIndex->add_index_columns(idToName.at(colId));
                }

                if (bloom.HasFalsePositiveProbability()) {
                    ydbIndex->mutable_local_bloom_filter_index()->set_false_positive_probability(
                        bloom.GetFalsePositiveProbability());
                } else {
                    ydbIndex->mutable_local_bloom_filter_index();
                }

                break;
            }
            case NKikimrSchemeOp::TOlapIndexDescription::kBloomNGrammFilter: {
                const auto& ngram = olapIndex.GetBloomNGrammFilter();
                if (!ngram.HasColumnId()) {
                    continue;
                }

                const auto it = idToName.find(ngram.GetColumnId());
                if (it == idToName.end()) {
                    continue;
                }

                auto* ydbIndex = out.add_indexes();
                if constexpr (kSetDescribeIndexStatus) {
                    ydbIndex->set_status(Ydb::Table::TableIndexDescription::STATUS_READY);
                }
                ydbIndex->set_name(olapIndex.GetName());
                ydbIndex->add_index_columns(it->second);

                auto* settings = ydbIndex->mutable_local_bloom_ngram_filter_index();
                if (ngram.HasNGrammSize()) {
                    settings->set_ngram_size(ngram.GetNGrammSize());
                }

                if (ngram.HasHashesCount()) {
                    settings->set_hashes_count(ngram.GetHashesCount());
                }

                if (ngram.HasFilterSizeBytes()) {
                    settings->set_filter_size_bytes(ngram.GetFilterSizeBytes());
                }

                if (ngram.HasRecordsCount()) {
                    settings->set_records_count(ngram.GetRecordsCount());
                }

                if (ngram.HasCaseSensitive()) {
                    settings->set_case_sensitive(ngram.GetCaseSensitive());
                }

                if (ngram.HasFalsePositiveProbability()) {
                    settings->set_false_positive_probability(ngram.GetFalsePositiveProbability());
                }
                break;
            }
            case NKikimrSchemeOp::TOlapIndexDescription::kMinMaxIndex: {
                const auto& min_max = olapIndex.GetMinMaxIndex();
                if (!min_max.HasColumnId()) {
                    continue;
                }

                const auto it = idToName.find(min_max.GetColumnId());
                if (it == idToName.end()) {
                    continue;
                }

                auto* ydbIndex = out.add_indexes();
                if constexpr (kSetDescribeIndexStatus) {
                    ydbIndex->set_status(Ydb::Table::TableIndexDescription::STATUS_READY);
                }

                ydbIndex->set_name(olapIndex.GetName());
                ydbIndex->add_index_columns(it->second);
                ydbIndex->mutable_local_min_max_index();

                break;
            }
            default:
                break;
        }
    }
}

} // namespace

void FillColumnDescription(Ydb::Table::DescribeTableResult& out, const NKikimrSchemeOp::TColumnTableDescription& in) {
    FillColumnDescriptionImpl(out, in);

    FillColumnTableIndexesFromOlapColumnSchema<true>(out, in);
}

void FillColumnDescription(Ydb::Table::CreateTableRequest& out, const NKikimrSchemeOp::TColumnTableDescription& in) {
    FillColumnDescriptionImpl(out, in);
    FillColumnTableIndexesFromOlapColumnSchema<false>(out, in);
}

void FillColumnTableIndexDescription(Ydb::Table::CreateTableRequest& out, const NKikimrSchemeOp::TColumnTableDescription& in) {
    FillColumnTableIndexesFromOlapColumnSchema<false>(out, in);
}

bool ExtractColumnTypeInfo(NScheme::TTypeInfo& outTypeInfo, TString& outTypeMod,
    const Ydb::Type& inType, Ydb::StatusIds::StatusCode& status, TString& error)
{
    ui32 typeId = 0;
    auto itemType = inType.has_optional_type() ? inType.optional_type().item() : inType;
    switch (itemType.type_case()) {
        case Ydb::Type::kTypeId:
            typeId = (ui32)itemType.type_id();
            break;
        case Ydb::Type::kDecimalType: {
            ui32 precision = itemType.decimal_type().precision();
            ui32 scale = itemType.decimal_type().scale();
            if (!NKikimr::NScheme::TDecimalType::Validate(precision, scale, error)) {
                status = Ydb::StatusIds::BAD_REQUEST;
                return false;
            }
            outTypeInfo = NScheme::TTypeInfo(NScheme::TDecimalType(precision, scale));
            return true;
        }
        case Ydb::Type::kPgType: {
            const auto& pgType = itemType.pg_type();
            const auto& typeName = pgType.type_name();
            auto desc = NPg::TypeDescFromPgTypeName(typeName);
            if (!desc) {
                status = Ydb::StatusIds::BAD_REQUEST;
                error = TStringBuilder() << "Invalid PG type name: " << typeName;
                return false;
            }
            outTypeInfo = NScheme::TTypeInfo(desc);
            outTypeMod = pgType.type_modifier();
            return true;
        }

        default: {
            status = Ydb::StatusIds::BAD_REQUEST;
            error = "Only optional of data types are supported for table columns";
            return false;
        }
    }

    if (!NYql::NProto::TypeIds_IsValid((int)typeId)) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = TStringBuilder() << "Got invalid typeId: " << (int)typeId;
        return false;
    }

    outTypeInfo = NScheme::TTypeInfo(typeId);
    return true;
}

bool FillColumnDescription(NKikimrSchemeOp::TTableDescription& out,
    const google::protobuf::RepeatedPtrField<NKikimrKqp::TKqpColumnMetadataProto>& in,
    Ydb::StatusIds::StatusCode& status, TString& error)
{
    for (const auto& column : in) {
        auto& description = *out.AddColumns();
        description.SetName(column.GetName());
        description.SetType(column.GetType());
        description.SetNotNull(column.GetNotNull());
        if (column.GetNotNull() && !AppData()->FeatureFlags.GetEnableNotNullColumns()) {
            status = Ydb::StatusIds::UNSUPPORTED;
            error = "Not null columns feature is not supported yet";
            return false;
        }
        if (column.HasTypeInfo()) {
            description.MutableTypeInfo()->CopyFrom(column.GetTypeInfo());
        }
        if (!FillRowColumnFamilyAndDefault(column, description, status, error)) {
            return false;
        }
    }
    return true;
}

bool HasColumnExpressions(const google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta>& columns) {
    return AnyOf(columns, [](const auto& column) {
        return column.has_default_from_expression() || column.has_generated_from_expression();
    });
}

static bool FillRowColumnNullability(const Ydb::Table::ColumnMeta& column, NKikimrSchemeOp::TColumnDescription& out,
    Ydb::StatusIds::StatusCode& status, TString& error)
{
    const bool notOptional = !column.type().has_optional_type();
    const bool isPgType = column.type().has_pg_type();
    if (!column.has_not_null()) {
        if (!isPgType) {
            out.SetNotNull(notOptional);
        }
        return true;
    }

    if (!isPgType && notOptional != column.not_null()) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = "Not consistent column type and not_null option for column: " + column.name();
        return false;
    }
    out.SetNotNull(column.not_null());
    return true;
}

static bool FillRowColumn(const Ydb::Table::ColumnMeta& column, NKikimrSchemeOp::TColumnDescription& out,
    Ydb::StatusIds::StatusCode& status, TString& error)
{
    out.SetName(column.name());
    if (!FillRowColumnNullability(column, out, status, error)) {
        return false;
    }
    if (out.GetNotNull() && !AppData()->FeatureFlags.GetEnableNotNullColumns()) {
        status = Ydb::StatusIds::UNSUPPORTED;
        error = "Not null columns feature is not supported yet";
        return false;
    }

    NScheme::TTypeInfo typeInfo;
    TString typeMod;
    if (!ExtractColumnTypeInfo(typeInfo, typeMod, column.type(), status, error)) {
        return false;
    }
    out.SetType(NScheme::TypeName(typeInfo, typeMod));
    if (NScheme::NTypeIds::IsParametrizedType(typeInfo.GetTypeId())) {
        NScheme::ProtoFromTypeInfo(typeInfo, typeMod, *out.MutableTypeInfo());
    }

    return FillRowColumnFamilyAndDefault(column, out, status, error);
}

static bool FillRowColumns(NKikimrSchemeOp::TTableDescription& out,
    const google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta>& columns,
    Ydb::StatusIds::StatusCode& status, TString& error, ERowColumnConversion conversion)
{
    for (const auto& column : columns) {
        if (conversion == ERowColumnConversion::RejectExpressions && !CheckColumnExpressionSupport(column, status, error)) {
            return false;
        }
        if (!FillRowColumn(column, *out.AddColumns(), status, error)) {
            return false;
        }
    }
    return true;
}

bool FillColumnDescription(NKikimrSchemeOp::TTableDescription& out,
    const google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta>& in,
    Ydb::StatusIds::StatusCode& status, TString& error)
{
    return FillRowColumns(out, in, status, error, ERowColumnConversion::RejectExpressions);
}

bool FillColumnsForExpressionValidation(NKikimrSchemeOp::TTableDescription& out,
    const google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta>& in,
    Ydb::StatusIds::StatusCode& status, TString& error)
{
    return FillRowColumns(out, in, status, error, ERowColumnConversion::PrepareExpressions);
}

NKikimrSchemeOp::TOlapColumnDescription* GetAddColumn(NKikimrSchemeOp::TColumnTableDescription& out) {
    return out.MutableSchema()->AddColumns();
}

NKikimrSchemeOp::TOlapColumnDescription* GetAddColumn(NKikimrSchemeOp::TAlterColumnTable& out) {
    return out.MutableAlterSchema()->AddAddColumns();
}

namespace {

struct TColumnCompressionAlgorithm {
    ui32 PublicAlgorithm;
    TStringBuf InternalAlgorithm;
    NKikimrSchemeOp::EColumnCodec Codec;

    bool Matches(ui32 algorithm) const {
        return PublicAlgorithm == algorithm;
    }

    bool Matches(TStringBuf algorithm) const {
        return InternalAlgorithm == algorithm;
    }
};

template <typename TAlgorithm>
std::optional<NKikimrSchemeOp::EColumnCodec> GetColumnCompressionCodec(TAlgorithm algorithm) {
    static constexpr TColumnCompressionAlgorithm algorithms[] = {
        {Ydb::Table::ColumnCompression::ALGORITHM_OFF, "off", NKikimrSchemeOp::ColumnCodecPlain},
        {Ydb::Table::ColumnCompression::ALGORITHM_LZ4, "lz4", NKikimrSchemeOp::ColumnCodecLZ4},
        {Ydb::Table::ColumnCompression::ALGORITHM_ZSTD, "zstd", NKikimrSchemeOp::ColumnCodecZSTD},
    };
    for (const auto& entry : algorithms) {
        if (entry.Matches(algorithm)) {
            return entry.Codec;
        }
    }
    return std::nullopt;
}

template <class TColumnDesc, typename TAlgorithm>
bool FillColumnCompressionSettings(TColumnDesc* to, bool hasAlgorithm, TAlgorithm algorithm,
    std::optional<i64> level, Ydb::StatusIds::StatusCode& status, TString& error)
{
    auto* serializer = to->MutableSerializer();
    if (hasAlgorithm) {
        serializer->SetClassName("ARROW_SERIALIZER");
        auto* arrowCompression = serializer->MutableArrowCompression();
        const auto codec = GetColumnCompressionCodec(algorithm);
        if (!codec) {
            status = Ydb::StatusIds::BAD_REQUEST;
            error = TStringBuilder() << "Unsupported compression algorithm " << algorithm << " in compression settings";
            return false;
        }
        arrowCompression->SetCodec(*codec);
    }
    if (level) {
        if (!hasAlgorithm) {
            status = Ydb::StatusIds::BAD_REQUEST;
            error = "Compression level specified without an algorithm";
            return false;
        }
        serializer->MutableArrowCompression()->SetLevel(*level);
    }
    return true;
}

} // anonymous namespace

template <class TColumnDesc>
bool FillColumnCompression(
    const Ydb::Table::ColumnMeta& from, TColumnDesc* to, Ydb::StatusIds::StatusCode& status, TString& error) {

    if (!from.has_compression()) {
        return true;
    }
    const auto& compression = from.compression();
    return FillColumnCompressionSettings(to, compression.has_algorithm(), ui32(compression.algorithm()),
        compression.has_compression_level() ? std::optional<i64>(compression.compression_level()) : std::nullopt,
        status, error);
}

template <typename TColumnTable>
bool FillColumnDescriptionImpl(TColumnTable& out, const google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta>& in,
    Ydb::StatusIds::StatusCode& status, TString& error) {
    for (const auto& column : in) {
        if (!CheckColumnExpressionSupport(column, status, error)) {
            return false;
        }
        if (column.type().has_pg_type()) {
            status = Ydb::StatusIds::BAD_REQUEST;
            error = "Unsupported column type for column: " + column.name();
            return false;
        }

        auto* columnDesc = GetAddColumn(out);
        columnDesc->SetName(column.name());

        NScheme::TTypeInfo typeInfo;
        TString typeMod;
        if (!ExtractColumnTypeInfo(typeInfo, typeMod, column.type(), status, error)) {
            return false;
        }
        columnDesc->SetType(NScheme::TypeName(typeInfo, typeMod));

        // The same rule as for row tables: a non-optional type means NOT NULL unless not_null says otherwise.
        const bool notOptional = !column.type().has_optional_type();
        if (!column.has_not_null()) {
            columnDesc->SetNotNull(notOptional);
        } else {
            if (notOptional != column.not_null()) {
                status = Ydb::StatusIds::BAD_REQUEST;
                error = "Not consistent column type and not_null option for column: " + column.name();
                return false;
            }
            columnDesc->SetNotNull(column.not_null());
        }

        if (NScheme::NTypeIds::IsParametrizedType(typeInfo.GetTypeId())) {
            NScheme::ProtoFromTypeInfo(typeInfo, typeMod, *columnDesc->MutableTypeInfo());
        }

        if (column.has_compression()) {
            if (!FillColumnCompression(column, columnDesc, status, error)) {
                return false;
            }
        }

        if (!column.family().empty()) {
            columnDesc->SetColumnFamilyName(column.family());
        }

        if (column.has_from_literal() && !column.from_literal().value().has_null_flag_value()) {
            if (!AppData()->FeatureFlags.GetEnableCsDefaultValues()) {
                status = Ydb::StatusIds::BAD_REQUEST;
                error = TStringBuilder() << "Default values for column tables are disabled";
                return false;
            }
            NOlap::TColumnDefaultScalarValue scalar;
            auto conclusion = scalar.ParseFromTypedValue(column.from_literal(), typeInfo);
            if (conclusion.IsFail()) {
                status = Ydb::StatusIds::BAD_REQUEST;
                error = conclusion.GetErrorMessage();
                return false;
            }
            *columnDesc->MutableDefaultValue() = scalar.SerializeToProto();
        }

        if (column.has_from_sequence()) {
            status = Ydb::StatusIds::BAD_REQUEST;
            error = TStringBuilder() << "Default sequences are not supported in column tables";
            return false;
        }

        if (column.encoding_size() > 0) {
            if (column.encoding_size() != 1) {
                status = Ydb::StatusIds::UNSUPPORTED;
                error = TStringBuilder() << "Several encodings are not yet supported for column: " << column.name();
                return false;
            }

            switch (column.encoding(0).encoding_settings_case()) {
                case Ydb::Table::ColumnEncoding::EncodingSettingsCase::kOff:
                    columnDesc->MutableDataAccessorConstructor()->SetClassName(NArrow::NAccessor::TGlobalConst::PlainDataAccessorName);
                    columnDesc->MutableDataAccessorConstructor()->MutablePlain();
                    break;
                case Ydb::Table::ColumnEncoding::EncodingSettingsCase::kDictionary:
                    if (!AppData()->FeatureFlags.GetEnableCsDictionaryEncoding()) {
                        status = Ydb::StatusIds::UNSUPPORTED;
                        error = TStringBuilder() << "Dictionary encoding is not enabled for column: " << column.name();
                        return false;
                    }
                    columnDesc->MutableDataAccessorConstructor()->SetClassName(NArrow::NAccessor::TGlobalConst::DictionaryAccessorName);
                    columnDesc->MutableDataAccessorConstructor()->MutableDictionary();
                    break;
                case Ydb::Table::ColumnEncoding::EncodingSettingsCase::ENCODING_SETTINGS_NOT_SET:
                    columnDesc->MutableDataAccessorConstructor()->SetClassName(NArrow::NAccessor::TGlobalConst::UndefinedAccessorName);
                    break;
                default:
                    status = Ydb::StatusIds::UNSUPPORTED;
                    error = TStringBuilder() << "Unsupported encoding for column: " << column.name();
                    return false;

            }
        }
    }

    return true;
}

bool FillColumnDescription(NKikimrSchemeOp::TColumnTableDescription& out, const google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta>& in,
    Ydb::StatusIds::StatusCode& status, TString& error) {
    return FillColumnDescriptionImpl(out, in, status, error);
}

bool FillColumnDescription(NKikimrSchemeOp::TAlterColumnTable& out, const google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta>& in,
    Ydb::StatusIds::StatusCode& status, TString& error) {
    return FillColumnDescriptionImpl(out, in, status, error);
}

bool FillColumnFamily(
    const Ydb::Table::ColumnFamily& from, NKikimrSchemeOp::TFamilyDescription* to, Ydb::StatusIds::StatusCode& status, TString& error) {
    to->SetName(from.name());
    if (from.has_data()) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = TStringBuilder() << "Field `DATA` is not supported for OLAP tables in column family '" << from.name() << "'";
        return false;
    }
    switch (from.compression()) {
        case Ydb::Table::ColumnFamily::COMPRESSION_UNSPECIFIED:
            break;
        case Ydb::Table::ColumnFamily::COMPRESSION_NONE:
            to->SetColumnCodec(NKikimrSchemeOp::ColumnCodecPlain);
            break;
        case Ydb::Table::ColumnFamily::COMPRESSION_LZ4:
            to->SetColumnCodec(NKikimrSchemeOp::ColumnCodecLZ4);
            break;
        case Ydb::Table::ColumnFamily::COMPRESSION_ZSTD:
            to->SetColumnCodec(NKikimrSchemeOp::ColumnCodecZSTD);
            break;
        default:
            status = Ydb::StatusIds::BAD_REQUEST;
            error = TStringBuilder() << "Unsupported compression value " << (ui32)from.compression() << " in column family '" << from.name()
                                     << "'";
            return false;
    }
    if (from.has_compression_level()) {
        to->SetColumnCodecLevel(from.compression_level());
    }
    if (from.cache_mode() != Ydb::Table::ColumnFamily::CACHE_MODE_UNSPECIFIED) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = TStringBuilder() << "Field `CACHE_MODE` is not supported for OLAP tables in column family '" << from.name() << "'";
        return false;
    }
    return true;
}

template <typename TColumnDesc>
static bool FillAlterColumnDescription(const Ydb::Table::ColumnMeta& alter,
    TColumnDesc* alterColumn, Ydb::StatusIds::StatusCode& status, TString& error)
{
    if (!CheckColumnExpressionSupport(alter, status, error)) {
        return false;
    }
    if (alter.default_value_case() != Ydb::Table::ColumnMeta::DEFAULT_VALUE_NOT_SET) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = "Default values are not supported in column tables";
        return false;
    }

    alterColumn->SetName(alter.Getname());

    if (alter.has_not_null()) {
        alterColumn->SetNotNull(alter.not_null());
    }

    if (!alter.family().empty()) {
        alterColumn->SetColumnFamilyName(alter.family());
    }

    if (alter.has_compression()) {
        if (!FillColumnCompression(alter, alterColumn, status, error)) {
            return false;
        }
    }

    if (alter.encoding_size() > 0) {
        if (alter.encoding_size() != 1) {
            status = Ydb::StatusIds::UNSUPPORTED;
            error = TStringBuilder() << "Several encodings are not yet supported for column: " << alter.Getname();
            return false;
        }

        switch (alter.encoding(0).encoding_settings_case()) {
            case Ydb::Table::ColumnEncoding::EncodingSettingsCase::kOff:
                alterColumn->MutableDataAccessorConstructor()->SetClassName(NArrow::NAccessor::TGlobalConst::PlainDataAccessorName);
                alterColumn->MutableDataAccessorConstructor()->MutablePlain();
                break;
            case Ydb::Table::ColumnEncoding::EncodingSettingsCase::kDictionary:
                if (!AppData()->FeatureFlags.GetEnableCsDictionaryEncoding()) {
                    status = Ydb::StatusIds::UNSUPPORTED;
                    error = TStringBuilder() << "Dictionary encoding is not enabled for column: " << alter.Getname();
                    return false;
                }
                alterColumn->MutableDataAccessorConstructor()->SetClassName(NArrow::NAccessor::TGlobalConst::DictionaryAccessorName);
                alterColumn->MutableDataAccessorConstructor()->MutableDictionary();
                break;
            case Ydb::Table::ColumnEncoding::EncodingSettingsCase::ENCODING_SETTINGS_NOT_SET:
                alterColumn->MutableDataAccessorConstructor()->SetClassName(NArrow::NAccessor::TGlobalConst::UndefinedAccessorName);
                break;
            default:
                status = Ydb::StatusIds::UNSUPPORTED;
                error = TStringBuilder() << "Unsupported encoding for column: " << alter.Getname();
                return false;

        }
    }
    return true;
}

template <typename TColumnDesc>
static bool FillAlterColumnDescription(const NKikimrKqp::TKqpColumnMetadataProto& column,
    TColumnDesc* description, Ydb::StatusIds::StatusCode& status, TString& error)
{
    description->SetName(column.GetName());
    if (column.HasNotNull()) {
        description->SetNotNull(column.GetNotNull());
    }
    if (column.FamilySize() > 1) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = "Unsupported number of families";
        return false;
    }
    if (column.FamilySize() && !column.GetFamily(0).empty()) {
        description->SetColumnFamilyName(column.GetFamily(0));
    }
    if (column.HasCompression()) {
        const auto& compression = column.GetCompression();
        if (!FillColumnCompressionSettings(description, compression.HasAlgorithm(), TStringBuf(compression.GetAlgorithm()),
            compression.HasLevel() ? std::optional<i64>(compression.GetLevel()) : std::nullopt, status, error))
        {
            return false;
        }
    }
    using TColumn = NKikimrKqp::TKqpColumnMetadataProto;
    const auto typeInfo = NScheme::TypeInfoModFromProtoColumnType(
        column.GetTypeId(), column.HasTypeInfo() ? &column.GetTypeInfo() : nullptr).TypeInfo;
    switch (column.GetDefaultKind()) {
        case TColumn::DEFAULT_KIND_LITERAL: {
            if (!AppData()->FeatureFlags.GetEnableCsDefaultValues()) {
                status = Ydb::StatusIds::BAD_REQUEST;
                error = "Default values for column tables are disabled";
                return false;
            }
            NOlap::TColumnDefaultScalarValue scalar;
            auto conclusion = scalar.ParseFromTypedValue(column.GetDefaultFromLiteral(), typeInfo);
            if (conclusion.IsFail()) {
                status = Ydb::StatusIds::BAD_REQUEST;
                error = conclusion.GetErrorMessage();
                return false;
            }
            if constexpr (std::is_same_v<TColumnDesc, NKikimrSchemeOp::TOlapColumnDiff>) {
                *description->MutableDefaultScalar() = scalar.SerializeToProto();
            } else {
                *description->MutableDefaultValue() = scalar.SerializeToProto();
            }
            break;
        }
        case TColumn::DEFAULT_KIND_NULL:
            if constexpr (std::is_same_v<TColumnDesc, NKikimrSchemeOp::TOlapColumnDiff>) {
                if (!AppData()->FeatureFlags.GetEnableCsDefaultValues()) {
                    status = Ydb::StatusIds::BAD_REQUEST;
                    error = "Default values for column tables are disabled";
                    return false;
                }
                description->SetDropDefault(true);
            }
            break;
        case TColumn::DEFAULT_KIND_SEQUENCE:
            status = Ydb::StatusIds::BAD_REQUEST;
            error = "Default sequences are not supported in column tables";
            return false;
        case TColumn::DEFAULT_KIND_EXPRESSION:
            status = Ydb::StatusIds::BAD_REQUEST;
            error = "Generated columns are not supported in column tables";
            return false;
        case TColumn::DEFAULT_KIND_UNSPECIFIED:
            break;
    }
    if (column.EncodingSize()) {
        if (column.EncodingSize() != 1) {
            status = Ydb::StatusIds::UNSUPPORTED;
            error = TStringBuilder() << "Several encodings are not yet supported for column: " << column.GetName();
            return false;
        }
        auto& accessor = *description->MutableDataAccessorConstructor();
        switch (column.GetEncoding(0).GetImplementationCase()) {
            case NKikimrKqp::TEncoding::kPlain:
                accessor.SetClassName(NArrow::NAccessor::TGlobalConst::PlainDataAccessorName);
                accessor.MutablePlain();
                break;
            case NKikimrKqp::TEncoding::kDictionary:
                if (!AppData()->FeatureFlags.GetEnableCsDictionaryEncoding()) {
                    status = Ydb::StatusIds::UNSUPPORTED;
                    error = TStringBuilder() << "Dictionary encoding is not enabled for column: " << column.GetName();
                    return false;
                }
                accessor.SetClassName(NArrow::NAccessor::TGlobalConst::DictionaryAccessorName);
                accessor.MutableDictionary();
                break;
            case NKikimrKqp::TEncoding::IMPLEMENTATION_NOT_SET:
                accessor.SetClassName(NArrow::NAccessor::TGlobalConst::UndefinedAccessorName);
                break;
        }
    }
    return true;
}

bool FillColumnDescription(NKikimrSchemeOp::TAlterColumnTable& out,
    const google::protobuf::RepeatedPtrField<NKikimrKqp::TKqpColumnMetadataProto>& in,
    Ydb::StatusIds::StatusCode& status, TString& error)
{
    for (const auto& column : in) {
        if (column.GetTypeId() == NScheme::NTypeIds::Pg) {
            status = Ydb::StatusIds::BAD_REQUEST;
            error = "Unsupported column type for column: " + column.GetName();
            return false;
        }
        auto& description = *GetAddColumn(out);
        description.SetType(column.GetType());
        description.SetNotNull(column.GetNotNull());
        if (column.HasTypeInfo()) {
            description.MutableTypeInfo()->CopyFrom(column.GetTypeInfo());
        }
        if (!FillAlterColumnDescription(column, &description, status, error)) {
            return false;
        }
    }
    return true;
}

template <typename TRequest>
static bool BuildAlterColumnTableModifySchemeImpl(const TString& path, const TRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme, const NYql::TKikimrTableMetadataPtr& alteredTable, Ydb::StatusIds::StatusCode& status, TString& error)
{
    if (req->add_tiers_size() || req->alter_tiers_size()) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = "TIER is not supported for column tables";
        return false;
    }

    if (req->metrics_settings_action_case() != TRequest::METRICS_SETTINGS_ACTION_NOT_SET) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = "Metrics settings are not supported for column tables";
        return false;
    }

    const auto ops = GetAlterOperationKinds(req);

    if (ops.empty()) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = "Empty alter";
        return false;
    }

    if (ops.size() > 1) {
        status = Ydb::StatusIds::UNSUPPORTED;
        error = "Mixed alter is unsupported";
        return false;
    }

    const auto OpType = *ops.begin();

    std::pair<TString, TString> pathPair;
    if (!SplitPathIntoWorkingDirAndName(path, pathPair, error)) {
        status = Ydb::StatusIds::BAD_REQUEST;
        return false;
    }

    const auto& workingDir = pathPair.first;
    const auto& name = pathPair.second;
    modifyScheme->SetWorkingDir(workingDir);

    if (OpType == EAlterOperationKind::Common) {
        auto alterColumnTable = modifyScheme->MutableAlterColumnTable();
        alterColumnTable->SetName(name);
        modifyScheme->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpAlterColumnTable);

        for (const auto& drop : req->drop_columns()) {
            alterColumnTable->MutableAlterSchema()->AddDropColumns()->SetName(drop);
        }

        if (!FillColumnDescription(*alterColumnTable, req->add_columns(), status, error)) {
            return false;
        }

        for (const auto& alter : req->alter_columns()) {
            if (!FillAlterColumnDescription(alter, alterColumnTable->MutableAlterSchema()->AddAlterColumns(), status, error)) {
                return false;
            }
        }

        for (const auto& add : req->add_column_families()) {
            if (add.compression() == Ydb::Table::ColumnFamily::COMPRESSION_UNSPECIFIED) {
                status = Ydb::StatusIds::BAD_REQUEST;
                error = TStringBuilder() << "Compression value is not set for column family '" << add.name() << "'";
            }
            if (!FillColumnFamily(add, alterColumnTable->MutableAlterSchema()->AddAddColumnFamily(), status, error)) {
                return false;
            }
        }

        for (const auto& alter : req->alter_column_families()) {
            if (!FillColumnFamily(alter, alterColumnTable->MutableAlterSchema()->AddAlterColumnFamily(), status, error)) {
                return false;
            }
        }

        if (req->has_set_ttl_settings()) {
            if (!FillTtlSettings(*alterColumnTable->MutableAlterTtlSettings()->MutableEnabled(), req->Getset_ttl_settings(), status, error)) {
                return false;
            }
        } else if (req->has_drop_ttl_settings()) {
            alterColumnTable->MutableAlterTtlSettings()->MutableDisabled();
        }

        for (const auto& statistics : req->add_statistics()) {
            auto* statisticsDesc = alterColumnTable->AddUpsertMultiColumnStatistics();
            statisticsDesc->SetName(statistics.name());
            for (const auto& column : statistics.columns()) {
                statisticsDesc->AddColumnNames(column);
            }
            for (const auto type : statistics.types()) {
                switch (type) {
                    case Ydb::Table::TableMultiColumnStatistics::COUNT_MIN_SKETCH:
                        statisticsDesc->AddTypes(NKikimrSchemeOp::EMultiColumnStatisticsType::COUNT_MIN_SKETCH);
                        break;
                    case Ydb::Table::TableMultiColumnStatistics::EQ_HEIGHT_HISTOGRAM:
                        statisticsDesc->AddTypes(NKikimrSchemeOp::EMultiColumnStatisticsType::EQ_HEIGHT_HISTOGRAM);
                        break;
                    default:
                        status = Ydb::StatusIds::BAD_REQUEST;
                        error = "Unknown statistic type";
                        return false;
                }
            }
        }

        for (const auto& drop : req->drop_statistics()) {
            alterColumnTable->AddDropMultiColumnStatistics(drop);
        }
    } else if (OpType == EAlterOperationKind::AddIndex) {
        if (req->add_indexes_size() != 1) {
            status = Ydb::StatusIds::UNSUPPORTED;
            error = "Only one index can be added by one operation";
            return false;
        }

        const auto& index = req->add_indexes(0);
        if (index.name().empty()) {
            status = Ydb::StatusIds::BAD_REQUEST;
            error = "Index must have a name";
            return false;
        }

        if (index.type_case() == Ydb::Table::TableIndex::kLocalMinMaxIndex) {
            if (index.index_columns_size() != 1) {
                status = Ydb::StatusIds::BAD_REQUEST;
                error = NKikimr::NOlap::NIndexes::NMinMax::IncorrectIndexColumnsErrorMessage(index.index_columns());
                return false;
            }
            if (alteredTable->Columns.find(index.index_columns(0)) == alteredTable->Columns.end()) {
                status = Ydb::StatusIds::BAD_REQUEST;
                TVector<TString> tableColumnNames;
                for(auto& col: alteredTable->Columns) {
                    tableColumnNames.push_back(col.first);
                }
                error = NKikimr::NOlap::NIndexes::NMinMax::UnknownIndexColumnNameErrorMessage(index.index_columns(0), tableColumnNames);
                return false;
            }

        }

        if (index.type_case() == Ydb::Table::TableIndex::kLocalBloomFilterIndex || index.type_case() == Ydb::Table::TableIndex::kLocalBloomNgramFilterIndex) {
            if (index.index_columns_size() > 1) {
                status = Ydb::StatusIds::BAD_REQUEST;
                error = "Only one index column is supported for local bloom indexes";
                return false;
            }
        }

        if (!index.data_columns().empty()) {
            status = Ydb::StatusIds::BAD_REQUEST;
            if (index.type_case() == Ydb::Table::TableIndex::kLocalMinMaxIndex) {
                error = NKikimr::NOlap::NIndexes::NMinMax::IncorrectDataColumnsErrorMessage(index.data_columns());
            } else {
                error = "Data columns are not supported for local bloom indexes";
            }
            return false;
        }

        auto* alterColumnTable = modifyScheme->MutableAlterColumnTable();
        alterColumnTable->SetName(name);
        modifyScheme->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpAlterColumnTable);
        auto* upsert = alterColumnTable->MutableAlterSchema()->AddUpsertIndexes();
        upsert->SetName(index.name());

        switch (index.type_case()) {
            case Ydb::Table::TableIndex::kLocalBloomFilterIndex: {
                if (!AppData()->FeatureFlags.GetEnableLocalBloomFilterIndex()) {
                    status = Ydb::StatusIds::UNSUPPORTED;
                    error = "Local bloom filter index support is disabled";
                    return false;
                }

                upsert->SetClassName("BLOOM_FILTER");
                upsert->SetInheritPortionStorage(true);
                auto* bloom = upsert->MutableBloomFilter();
                const auto& bloomSettings = index.local_bloom_filter_index();
                if (bloomSettings.has_false_positive_probability()) {
                    bloom->SetFalsePositiveProbability(bloomSettings.false_positive_probability());
                } else if (index.index_columns_size() == 1) {
                    bloom->SetFalsePositiveProbability(NKikimr::NOlap::NIndexes::NDefaults::FalsePositiveProbability);
                }

                if (index.index_columns_size() == 1) {
                    bloom->AddColumnNames(index.index_columns(0));
                }

                break;
            }
            case Ydb::Table::TableIndex::kLocalBloomNgramFilterIndex: {
                if (!AppData()->FeatureFlags.GetEnableLocalBloomNgramFilterIndex()) {
                    status = Ydb::StatusIds::UNSUPPORTED;
                    error = "Local bloom ngram filter index support is disabled";
                    return false;
                }

                upsert->SetClassName("BLOOM_NGRAMM_FILTER");
                upsert->SetInheritPortionStorage(true);
                auto* ngram = upsert->MutableBloomNGrammFilter();
                const auto& ngramSettings = index.local_bloom_ngram_filter_index();
                if (ngramSettings.ngram_size()) {
                    ngram->SetNGrammSize(ngramSettings.ngram_size());
                }

                if (ngramSettings.has_case_sensitive()) {
                    ngram->SetCaseSensitive(ngramSettings.case_sensitive());
                }

                if (ngramSettings.has_false_positive_probability()) {
                    ngram->SetFalsePositiveProbability(ngramSettings.false_positive_probability());
                }

                if (index.index_columns_size() == 1) {
                    ngram->SetColumnName(index.index_columns(0));
                }

                break;
            }
            case Ydb::Table::TableIndex::TYPE_NOT_SET: {
                status = Ydb::StatusIds::BAD_REQUEST;
                error = TStringBuilder() << "Got empty index in modify scheme operation";
                return false;
            }
            case Ydb::Table::TableIndex::kLocalMinMaxIndex: {
                if (!AppData()->FeatureFlags.GetEnableLocalMinMaxIndex()) {
                    status = Ydb::StatusIds::UNSUPPORTED;
                    error = NKikimr::NOlap::NIndexes::NMinMax::FeatureFlagDisabledErrorMessage;
                    return false;
                }
                upsert->SetClassName(NOlap::NIndexes::NMinMax::kMinMaxClassName);
                upsert->MutableMinMaxIndex()->SetColumnName(index.index_columns(0));
                auto it = alteredTable->Columns.find(index.index_columns(0));
                NKikimr::NOlap::NIndexes::NMinMax::SetAppropriateStoregeIdAndInheritPortionStorageBasedOnType(*upsert, TypeName(it->second.TypeInfo.GetTypeId()));
                return true;
            }
            default:
                status = Ydb::StatusIds::BAD_REQUEST;
                const google::protobuf::Reflection* reflection = index.GetReflection();
                const google::protobuf::Descriptor* descriptor = index.GetDescriptor();
                error = TStringBuilder() << "Only local_bloom_filter_index, local_bloom_ngram_filter_index and local_min_max_index oneof variants are supported for column tables, got "
                        << reflection->GetOneofFieldDescriptor(index, descriptor->FindOneofByName("type"))->full_name();
                return false;
        }
    } else if (OpType == EAlterOperationKind::RenameIndex) {
        const auto& rename = req->rename_indexes(0);
        if (!ValidateRenameIndexRequest(rename, status, error)) {
            return false;
        }

        auto* alterColumnTable = modifyScheme->MutableAlterColumnTable();
        alterColumnTable->SetName(name);
        modifyScheme->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpAlterColumnTable);
        auto* renameIndex = alterColumnTable->MutableAlterSchema()->AddMoveIndex();
        renameIndex->SetSourceName(rename.source_name());
        renameIndex->SetDestinationName(rename.destination_name());
        renameIndex->SetReplaceDestination(rename.replace_destination());
    } else if (OpType == EAlterOperationKind::DropIndex) {
        if (req->drop_indexes_size() != 1) {
            status = Ydb::StatusIds::UNSUPPORTED;
            error = "Only one index can be removed by one operation";
            return false;
        }

        auto* alterColumnTable = modifyScheme->MutableAlterColumnTable();
        alterColumnTable->SetName(name);
        modifyScheme->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpAlterColumnTable);
        alterColumnTable->MutableAlterSchema()->AddDropIndexes(req->drop_indexes(0));
    } else if (OpType == EAlterOperationKind::SetColumnConstraint) {
        status = Ydb::StatusIds::UNSUPPORTED;
        error = "SET NOT NULL is not supported for column tables";
        return false;
    } else if (OpType == EAlterOperationKind::Compact) {
        status = Ydb::StatusIds::INTERNAL_ERROR;
        error = "Compact operation must be handled by PrepareAlterColumnTable, not BuildAlterColumnTableModifyScheme";
        return false;
    }

    return true;
}

bool BuildAlterColumnTableModifyScheme(const TString& path, const Ydb::Table::AlterTableRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme, const NYql::TKikimrTableMetadataPtr& alteredTable, Ydb::StatusIds::StatusCode& status, TString& error)
{
    return BuildAlterColumnTableModifySchemeImpl(path, req, modifyScheme, alteredTable, status, error);
}

bool BuildAlterColumnTableModifyScheme(const TString& path, const NKikimrKqp::TKqpAlterTableRequest* req,
    NKikimrSchemeOp::TModifyScheme* modifyScheme, const NYql::TKikimrTableMetadataPtr& alteredTable, Ydb::StatusIds::StatusCode& status, TString& error)
{
    return BuildAlterColumnTableModifySchemeImpl(path, req, modifyScheme, alteredTable, status, error);
}

template <typename TRequest>
static bool BuildAlterColumnTableModifySchemeImpl(
    const TRequest* req, NKikimrSchemeOp::TModifyScheme* modifyScheme, const NYql::TKikimrTableMetadataPtr& alteredTable,  Ydb::StatusIds::StatusCode& code, TString& error)
{
    return BuildAlterColumnTableModifyScheme(req->path(), req, modifyScheme, alteredTable, code, error);
}

bool BuildAlterColumnTableModifyScheme(
    const Ydb::Table::AlterTableRequest* req, NKikimrSchemeOp::TModifyScheme* modifyScheme, const NYql::TKikimrTableMetadataPtr& alteredTable,  Ydb::StatusIds::StatusCode& code, TString& error)
{
    return BuildAlterColumnTableModifySchemeImpl(req, modifyScheme, alteredTable, code, error);
}

bool BuildAlterColumnTableModifyScheme(
    const NKikimrKqp::TKqpAlterTableRequest* req, NKikimrSchemeOp::TModifyScheme* modifyScheme, const NYql::TKikimrTableMetadataPtr& alteredTable,  Ydb::StatusIds::StatusCode& code, TString& error)
{
    return BuildAlterColumnTableModifySchemeImpl(req, modifyScheme, alteredTable, code, error);
}

template <typename TYdbProto>
void FillTableBoundaryImpl(TYdbProto& out,
        const NKikimrSchemeOp::TTableDescription& in, const NKikimrMiniKQL::TType& splitKeyType) {

    for (const auto& boundary : in.GetSplitBoundary()) {
        if (boundary.HasSerializedKeyPrefix()) {
            throw NYql::TErrorException(NKikimrIssues::TIssuesIds::DEFAULT_ERROR)
                << "Unexpected serialized response from txProxy";
        } else if (boundary.HasKeyPrefix()) {
            Ydb::TypedValue* ydbValue = nullptr;

            if constexpr (std::is_same<TYdbProto, Ydb::Table::DescribeTableResult>::value) {
                ydbValue = out.add_shard_key_bounds();
            } else if constexpr (std::is_same<TYdbProto, Ydb::Table::CreateTableRequest>::value
                || std::is_same<TYdbProto, Ydb::Table::GlobalIndexSettings>::value
            ) {
                ydbValue = out.mutable_partition_at_keys()->add_split_points();
            } else {
                Y_ABORT("Unknown proto type");
            }

            ConvertMiniKQLTypeToYdbType(
                splitKeyType,
                *ydbValue->mutable_type());

            ConvertMiniKQLValueToYdbValue(
                splitKeyType,
                boundary.GetKeyPrefix(),
                *ydbValue->mutable_value());
        } else {
            throw NYql::TErrorException(NKikimrIssues::TIssuesIds::DEFAULT_ERROR)
                << "Got invalid boundary";
        }
    }
}

void FillTableBoundary(Ydb::Table::DescribeTableResult& out,
        const NKikimrSchemeOp::TTableDescription& in, const NKikimrMiniKQL::TType& splitKeyType) {
    FillTableBoundaryImpl<Ydb::Table::DescribeTableResult>(out, in, splitKeyType);
}

void FillTableBoundary(Ydb::Table::CreateTableRequest& out,
        const NKikimrSchemeOp::TTableDescription& in, const NKikimrMiniKQL::TType& splitKeyType) {
    FillTableBoundaryImpl<Ydb::Table::CreateTableRequest>(out, in, splitKeyType);
}

template <typename TYdbProto>
static void FillDefaultPartitioningSettings(TYdbProto& out) {
    // (!) We assume that all partitioning methods are disabled by default. But we don't know it for sure.
    out.set_partitioning_by_size(Ydb::FeatureFlag::DISABLED);
    out.set_partitioning_by_load(Ydb::FeatureFlag::DISABLED);
}

template <typename TYdbProto>
void FillPartitioningSettings(TYdbProto& out, const NKikimrSchemeOp::TPartitioningPolicy& policy) {
    if (policy.HasSizeToSplit()) {
        if (policy.GetSizeToSplit()) {
            out.set_partitioning_by_size(Ydb::FeatureFlag::ENABLED);
            out.set_partition_size_mb(policy.GetSizeToSplit() / (1 << 20));
        } else {
            out.set_partitioning_by_size(Ydb::FeatureFlag::DISABLED);
        }
    } else {
        // (!) We assume that partitioning by size is disabled by default. But we don't know it for sure.
        out.set_partitioning_by_size(Ydb::FeatureFlag::DISABLED);
    }

    if (policy.HasSplitByLoadSettings()) {
        bool enabled = policy.GetSplitByLoadSettings().GetEnabled();
        out.set_partitioning_by_load(enabled ? Ydb::FeatureFlag::ENABLED : Ydb::FeatureFlag::DISABLED);
    } else {
        // (!) We assume that partitioning by load is disabled by default. But we don't know it for sure.
        out.set_partitioning_by_load(Ydb::FeatureFlag::DISABLED);
    }

    if (policy.HasMinPartitionsCount() && policy.GetMinPartitionsCount()) {
        out.set_min_partitions_count(policy.GetMinPartitionsCount());
    }

    if (policy.HasMaxPartitionsCount() && policy.GetMaxPartitionsCount()) {
        out.set_max_partitions_count(policy.GetMaxPartitionsCount());
    }
}

template <typename TYdbProto>
void FillPartitioningSettingsImpl(TYdbProto& out,
        const NKikimrSchemeOp::TTableDescription& in) {

    auto& outPartSettings = *out.mutable_partitioning_settings();

    if (!in.HasPartitionConfig()) {
        FillDefaultPartitioningSettings(outPartSettings);
        return;
    }

    const auto& partConfig = in.GetPartitionConfig();
    if (!partConfig.HasPartitioningPolicy()) {
        FillDefaultPartitioningSettings(outPartSettings);
        return;
    }

    FillPartitioningSettings(outPartSettings, partConfig.GetPartitioningPolicy());
}

template <typename TYdbProto>
void FillPartitioningSettingsImpl(TYdbProto& out,
        const NKikimrSchemeOp::TColumnTableDescription& in) {

    auto& outPartSettings = *out.mutable_partitioning_settings();

    if (in.HasColumnShardCount()) {
        outPartSettings.set_min_partitions_count(in.GetColumnShardCount());
    }
}

void FillGlobalIndexSettings(Ydb::Table::GlobalIndexSettings& settings,
    const NKikimrSchemeOp::TTableDescription& indexImplTableDescription
) {
    if (indexImplTableDescription.SplitBoundarySize()) {
        NKikimrMiniKQL::TType splitKeyType;
        Ydb::Table::DescribeTableResult unused;
        FillColumnDescription(unused, splitKeyType, indexImplTableDescription);
        FillTableBoundaryImpl<Ydb::Table::GlobalIndexSettings>(
            settings,
            indexImplTableDescription,
            splitKeyType
        );
    }

    FillPartitioningSettingsImpl(settings, indexImplTableDescription);
    FillReadReplicasSettings(settings, indexImplTableDescription);
}

void FillLocalBloomFilterIndexSettings(Ydb::Table::LocalBloomFilterIndex& settings,
    const auto& description, bool physicalBloomOnly
) {
    // Persist the effective FPP in snapshots even if the destination has a different default.
    const double fpp = NTable::GetBloomFilterFpp(description);
    if (fpp != NTable::DefaultBloomFilterFpp || physicalBloomOnly) {
        settings.set_false_positive_probability(fpp);
    }
}

void FillLocalBloomNgramFilterIndexSettings(Ydb::Table::LocalBloomNgramFilterIndex& settings,
    const NKikimrSchemeOp::TIndexDescription& tableIndex
) {
    if (tableIndex.HasBloomNGrammFilterDescription()) {
        const auto& desc = tableIndex.GetBloomNGrammFilterDescription();
        if (desc.HasNGrammSize()) {
            settings.set_ngram_size(desc.GetNGrammSize());
        }
        if (desc.HasCaseSensitive()) {
            settings.set_case_sensitive(desc.GetCaseSensitive());
        }
        if (desc.HasFalsePositiveProbability()) {
            settings.set_false_positive_probability(desc.GetFalsePositiveProbability());
        }
    }
}

bool HasCompleteIndexImplTableDescriptions(const NKikimrSchemeOp::TIndexDescription& index, TString* error) {
    switch (index.GetType()) {
    case NKikimrSchemeOp::EIndexTypeLocalBloomFilter:
    case NKikimrSchemeOp::EIndexTypeLocalBloomNgramFilter:
    case NKikimrSchemeOp::EIndexTypeLocalMinMax:
    case NKikimrSchemeOp::EIndexTypeLocalCountMinSketch:
    case NKikimrSchemeOp::EIndexTypeInvalid:
        return true;
    default:
        break;
    }

    const TVector<TString> keys(index.GetKeyColumnNames().begin(), index.GetKeyColumnNames().end());
    const auto expected = NTableIndex::GetImplTables(index.GetType(), keys).size();
    if (static_cast<size_t>(index.IndexImplTableDescriptionsSize()) >= expected) {
        return true;
    }
    if (error) {
        *error = TStringBuilder() << "Incomplete description of index '" << index.GetName()
            << "': expected at least " << expected << " implementation table descriptions, got "
            << index.IndexImplTableDescriptionsSize();
    }
    return false;
}

static TString BloomIndexName(ui32 prefixLength) {
    return TStringBuilder() << "idx_bloom_" << prefixLength;
}

// Old snapshots mix named objects with physical filters. Recognize only the names
// generated for this prefix, optionally followed by a positive collision counter.
bool IsGeneratedBloomIndexName(TStringBuf name, ui32 prefixLength) {
    if (!name.SkipPrefix(BloomIndexName(prefixLength))) {
        return false;
    }
    if (name.empty()) {
        return true;
    }
    ui32 suffix;
    return name.SkipPrefix("_") && TryFromString(name, suffix) && suffix > 0 && name == ToString(suffix);
}

TString GenerateBloomIndexName(ui32 prefixLength, THashSet<TString>& usedNames) {
    const TString baseName = BloomIndexName(prefixLength);
    TString name = baseName;
    for (ui32 suffix = 1; !usedNames.insert(name).second; ++suffix) {
        name = TStringBuilder() << baseName << '_' << suffix;
    }
    return name;
}

template <typename TYdbProto>
void FillIndexDescriptionImpl(TYdbProto& out, const NKikimrSchemeOp::TTableDescription& in, bool physicalBloomOnly) {
    for (const auto& tableIndex : in.GetTableIndexes()) {
        if (physicalBloomOnly && tableIndex.GetType() == NKikimrSchemeOp::EIndexTypeLocalBloomFilter) {
            continue;
        }
        auto index = out.add_indexes();

        index->set_name(tableIndex.GetName());

        *index->mutable_index_columns() = {
            tableIndex.GetKeyColumnNames().begin(),
            tableIndex.GetKeyColumnNames().end()
        };

        *index->mutable_data_columns() = {
            tableIndex.GetDataColumnNames().begin(),
            tableIndex.GetDataColumnNames().end()
        };

        const auto fillSingleTableSettings = [&](auto* indexType) {
            if (tableIndex.IndexImplTableDescriptionsSize() > 0) {
                FillGlobalIndexSettings(*indexType->mutable_settings(), tableIndex.GetIndexImplTableDescriptions(0));
            }
        };
        switch (tableIndex.GetType()) {
        case NKikimrSchemeOp::EIndexTypeGlobal:
            fillSingleTableSettings(index->mutable_global_index());
            break;
        case NKikimrSchemeOp::EIndexTypeGlobalAsync:
            fillSingleTableSettings(index->mutable_global_async_index());
            break;
        case NKikimrSchemeOp::EIndexTypeGlobalUnique:
            fillSingleTableSettings(index->mutable_global_unique_index());
            break;
        case NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree:
        case NKikimrSchemeOp::EIndexTypeGlobalHnsw: {
            auto* vectorIndex = tableIndex.GetType() == NKikimrSchemeOp::EIndexTypeGlobalHnsw
                ? index->mutable_global_hnsw_index()
                : index->mutable_global_vector_kmeans_tree_index();
            *vectorIndex->mutable_vector_settings() = tableIndex.GetType() == NKikimrSchemeOp::EIndexTypeGlobalHnsw
                ? tableIndex.GetHnswIndexDescription().GetSettings()
                : tableIndex.GetVectorIndexKmeansTreeDescription().GetSettings();

            // The entries are positional. A missing table can shift every following entry.
            if (!HasCompleteIndexImplTableDescriptions(tableIndex)) {
                break;
            }
            FillGlobalIndexSettings(
                *vectorIndex->mutable_level_table_settings(),
                tableIndex.GetIndexImplTableDescriptions(NTableIndex::NKMeans::LevelTablePosition)
            );
            FillGlobalIndexSettings(
                *vectorIndex->mutable_posting_table_settings(),
                tableIndex.GetIndexImplTableDescriptions(NTableIndex::NKMeans::PostingTablePosition)
            );
            if (tableIndex.KeyColumnNamesSize() > 1) {
                FillGlobalIndexSettings(
                    *vectorIndex->mutable_prefix_table_settings(),
                    tableIndex.GetIndexImplTableDescriptions(NTableIndex::NKMeans::PrefixTablePosition)
                );
            }
            break;
        }
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact: {
            auto* fulltext = index->mutable_global_fulltext_plain_index();
            *fulltext->mutable_fulltext_settings() = tableIndex.GetFulltextIndexDescription().GetSettings();
            fillSingleTableSettings(fulltext);
            break;
        }
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance: {
            auto* fulltext = index->mutable_global_fulltext_relevance_index();
            *fulltext->mutable_fulltext_settings() = tableIndex.GetFulltextIndexDescription().GetSettings();
            if (!HasCompleteIndexImplTableDescriptions(tableIndex)) {
                break;
            }

            const bool compact = tableIndex.GetType() == NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance;
            if (!compact) {
                FillGlobalIndexSettings(
                    *fulltext->mutable_dict_table_settings(),
                    tableIndex.GetIndexImplTableDescriptions(NTableIndex::NFulltext::DictTablePosition)
                );
            }
            // Compact relevance has no dictionary, so the remaining tables start one slot earlier.
            const int offset = compact ? 1 : 0;
            FillGlobalIndexSettings(
                *fulltext->mutable_docs_table_settings(),
                tableIndex.GetIndexImplTableDescriptions(NTableIndex::NFulltext::DocsTablePosition - offset)
            );
            FillGlobalIndexSettings(
                *fulltext->mutable_stats_table_settings(),
                tableIndex.GetIndexImplTableDescriptions(NTableIndex::NFulltext::StatsTablePosition - offset)
            );
            FillGlobalIndexSettings(
                *fulltext->mutable_posting_table_settings(),
                tableIndex.GetIndexImplTableDescriptions(NTableIndex::NFulltext::PostingTablePosition - offset)
            );
            break;
        }
        case NKikimrSchemeOp::EIndexTypeGlobalJson:
        case NKikimrSchemeOp::EIndexTypeGlobalJsonCompact:
            fillSingleTableSettings(index->mutable_global_json_index());
            break;
        case NKikimrSchemeOp::EIndexTypeLocalBloomFilter:
            FillLocalBloomFilterIndexSettings(*index->mutable_local_bloom_filter_index(), tableIndex.GetBloomFilterDescription(), physicalBloomOnly);
            break;
        case NKikimrSchemeOp::EIndexTypeLocalBloomNgramFilter:
            FillLocalBloomNgramFilterIndexSettings(*index->mutable_local_bloom_ngram_filter_index(), tableIndex);
            break;
        case NKikimrSchemeOp::EIndexTypeLocalMinMax:
            index->mutable_local_min_max_index();
            break;
        case NKikimrSchemeOp::EIndexTypeLocalCountMinSketch:
            // count_min_sketch is a scheme object visible in the scheme tree, but is
            // intentionally not exposed through the public table index API, so no
            // specialized oneof is set here.
            break;
        case NKikimrSchemeOp::EIndexTypeInvalid:
            break;
        };

        if constexpr (std::is_same<TYdbProto, Ydb::Table::DescribeTableResult>::value) {
            if (tableIndex.GetState() == NKikimrSchemeOp::EIndexState::EIndexStateReady) {
                index->set_status(Ydb::Table::TableIndexDescription::STATUS_READY);
            } else {
                index->set_status(Ydb::Table::TableIndexDescription::STATUS_BUILDING);
            }
            index->set_size_bytes(tableIndex.GetDataSize());
        }
    }

    // Keep physical filter names stable when changefeeds are added or removed.
    if (in.GetPartitionConfig().ByKeyFilterPrefixesSize()) {
        const auto& pkCols = in.GetKeyColumnNames();
        THashSet<ui32> listedPrefixes;
        THashSet<TString> usedNames;
        for (const auto& index : out.indexes()) {
            usedNames.insert(index.name());
            if (index.has_local_bloom_filter_index()) {
                listedPrefixes.insert(index.index_columns_size());
            }
        }
        for (const auto& sequence : in.GetSequences()) {
            usedNames.insert(sequence.GetName());
        }

        for (auto&& filterPrefix : in.GetPartitionConfig().GetByKeyFilterPrefixes()) {
            const ui32 prefixLen = filterPrefix.GetPrefixLength();
            if (prefixLen == 0 || prefixLen > static_cast<ui32>(pkCols.size())) {
                continue;
            }
            if (!listedPrefixes.insert(prefixLen).second) {
                continue;
            }

            auto index = out.add_indexes();
            index->set_name(GenerateBloomIndexName(prefixLen, usedNames));
            for (ui32 i = 0; i < prefixLen; ++i) {
                index->add_index_columns(pkCols[i]);
            }

            FillLocalBloomFilterIndexSettings(*index->mutable_local_bloom_filter_index(), filterPrefix, physicalBloomOnly);

            if constexpr (std::is_same<TYdbProto, Ydb::Table::DescribeTableResult>::value) {
                index->set_status(Ydb::Table::TableIndexDescription::STATUS_READY);
            }
        }
    }
}

void FillIndexDescription(Ydb::Table::DescribeTableResult& out,
        const NKikimrSchemeOp::TTableDescription& in, bool physicalBloomOnly) {
    FillIndexDescriptionImpl(out, in, physicalBloomOnly);
}

void FillIndexDescription(Ydb::Table::CreateTableRequest& out,
        const NKikimrSchemeOp::TTableDescription& in, bool physicalBloomOnly) {
    FillIndexDescriptionImpl(out, in, physicalBloomOnly);
}

template <typename TYdbProto>
void FillMultiColumnStatisticsDescriptionImpl(TYdbProto& out,
        const google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TMultiColumnStatisticsDescription>& in) {
    for (const auto& statistics : in) {
        auto* outMultiColumnStatistics = out.add_statistics();
        outMultiColumnStatistics->set_name(statistics.GetName());
        for (const auto& column : statistics.GetColumnNames()) {
            outMultiColumnStatistics->add_columns(column);
        }
        for (const auto type : statistics.GetTypes()) {
            switch (type) {
                case NKikimrSchemeOp::EMultiColumnStatisticsType::COUNT_MIN_SKETCH:
                    outMultiColumnStatistics->add_types(Ydb::Table::TableMultiColumnStatistics::COUNT_MIN_SKETCH);
                    break;
                case NKikimrSchemeOp::EMultiColumnStatisticsType::EQ_HEIGHT_HISTOGRAM:
                    outMultiColumnStatistics->add_types(Ydb::Table::TableMultiColumnStatistics::EQ_HEIGHT_HISTOGRAM);
                    break;
                default:
                    break;
            }
        }
    }
}

void FillMultiColumnStatisticsDescription(Ydb::Table::DescribeTableResult& out,
        const NKikimrSchemeOp::TTableDescription& in) {
    FillMultiColumnStatisticsDescriptionImpl(out, in.GetMultiColumnStatistics());
}

void FillMultiColumnStatisticsDescription(Ydb::Table::CreateTableRequest& out,
        const NKikimrSchemeOp::TTableDescription& in) {
    FillMultiColumnStatisticsDescriptionImpl(out, in.GetMultiColumnStatistics());
}

void FillMultiColumnStatistics(NKikimrSchemeOp::TMultiColumnStatisticsDescription& out,
        const Ydb::Table::TableMultiColumnStatistics& in) {
    out.SetName(in.name());
    for (const auto& column : in.columns()) {
        out.AddColumnNames(column);
    }
    for (const auto type : in.types()) {
        switch (type) {
            case Ydb::Table::TableMultiColumnStatistics::COUNT_MIN_SKETCH:
                out.AddTypes(NKikimrSchemeOp::EMultiColumnStatisticsType::COUNT_MIN_SKETCH);
                break;
            case Ydb::Table::TableMultiColumnStatistics::EQ_HEIGHT_HISTOGRAM:
                out.AddTypes(NKikimrSchemeOp::EMultiColumnStatisticsType::EQ_HEIGHT_HISTOGRAM);
                break;
            default:
                out.AddTypes(NKikimrSchemeOp::EMultiColumnStatisticsType::MULTI_COLUMN_STATISTICS_UNSPECIFIED);
                break;
        }
    }
}

namespace {

// Mirrors NSchemeShard::NIndex::IsSingleIntegerPrimaryKey: a fulltext index over a table with such
// a primary key uses the key itself as the document id.
bool IsSingleIntegerPrimaryKey(const Ydb::Table::CreateTableRequest& in) {
    if (in.primary_key_size() != 1) {
        return false;
    }

    const auto& keyName = in.primary_key(0);
    for (const auto& column : in.columns()) {
        if (column.name() != keyName) {
            continue;
        }

        const auto& type = column.type().has_optional_type() ? column.type().optional_type().item() : column.type();
        if (!type.has_type_id()) {
            return false;
        }

        switch (type.type_id()) {
        case Ydb::Type::UINT64:
        case Ydb::Type::INT64:
        case Ydb::Type::UINT32:
        case Ydb::Type::INT32:
            return true;
        default:
            return false;
        }
    }

    return false;
}

} // anonymous

bool FillIndexDescription(NKikimrSchemeOp::TIndexedTableCreationConfig& out,
    const Ydb::Table::CreateTableRequest& in, bool enableCompactFulltext, Ydb::StatusIds::StatusCode& status, TString& error,
    EIndexDescriptionFilter filter) {

    auto returnError = [&status, &error](Ydb::StatusIds::StatusCode code, const TString& msg) -> bool {
        status = code;
        error = msg;
        return false;
    };

    // A fulltext index over a table whose primary key is not a single integer column keeps its doc
    // ids in the synthetic __ydb_row_id column. The mode is not a part of the SDK index description,
    // so it is restored from the primary key (the same rule the create path uses) when the schema is
    // re-created from a description (replication, restore) rather than from a user request.
    const bool rowIdMode = !IsSingleIntegerPrimaryKey(in);

    for (const auto& index : in.indexes()) {
        if ((filter == EIndexDescriptionFilter::SkipLocalBloom && index.has_local_bloom_filter_index())
                || (filter == EIndexDescriptionFilter::OnlyLocalBloom && !index.has_local_bloom_filter_index())) {
            continue;
        }
        auto indexDesc = out.MutableIndexDescription()->Add();

        if (index.name().empty()) {
            return returnError(Ydb::StatusIds::BAD_REQUEST, "Index must have a name");
        }

        if (!index.data_columns().empty() && !AppData()->FeatureFlags.GetEnableDataColumnForIndexTable()) {
            return returnError(Ydb::StatusIds::UNSUPPORTED, "Data column feature is not supported yet");
        }

        // common fields
        indexDesc->SetName(index.name());

        for (const auto& col : index.index_columns()) {
            indexDesc->AddKeyColumnNames(col);
        }

        for (const auto& col : index.data_columns()) {
            indexDesc->AddDataColumnNames(col);
        }

        // specific fields
        switch (index.type_case()) {
        case Ydb::Table::TableIndex::kGlobalIndex:
            indexDesc->SetType(NKikimrSchemeOp::EIndexType::EIndexTypeGlobal);
            break;

        case Ydb::Table::TableIndex::kGlobalAsyncIndex:
            indexDesc->SetType(NKikimrSchemeOp::EIndexType::EIndexTypeGlobalAsync);
            break;

        case Ydb::Table::TableIndex::kGlobalUniqueIndex:
            indexDesc->SetType(NKikimrSchemeOp::EIndexType::EIndexTypeGlobalUnique);
            break;

        case Ydb::Table::TableIndex::kGlobalVectorKmeansTreeIndex:
            indexDesc->SetType(NKikimrSchemeOp::EIndexType::EIndexTypeGlobalVectorKmeansTree);
            *indexDesc->MutableVectorIndexKmeansTreeDescription()->MutableSettings() = index.global_vector_kmeans_tree_index().vector_settings();
            break;

        case Ydb::Table::TableIndex::kGlobalHnswIndex:
            indexDesc->SetType(NKikimrSchemeOp::EIndexType::EIndexTypeGlobalHnsw);
            *indexDesc->MutableHnswIndexDescription()->MutableSettings() = index.global_hnsw_index().vector_settings();
            break;

        case Ydb::Table::TableIndex::kGlobalFulltextPlainIndex:
            indexDesc->SetType(enableCompactFulltext
                ? NKikimrSchemeOp::EIndexType::EIndexTypeGlobalFulltextCompact
                : NKikimrSchemeOp::EIndexType::EIndexTypeGlobalFulltextPlain);
            *indexDesc->MutableFulltextIndexDescription()->MutableSettings() = index.global_fulltext_plain_index().fulltext_settings();
            if (rowIdMode) {
                indexDesc->MutableFulltextIndexDescription()->SetUseRowIdAsDocId(true);
            }
            break;

        case Ydb::Table::TableIndex::kGlobalFulltextRelevanceIndex:
            indexDesc->SetType(enableCompactFulltext
                ? NKikimrSchemeOp::EIndexType::EIndexTypeGlobalFulltextCompactRelevance
                : NKikimrSchemeOp::EIndexType::EIndexTypeGlobalFulltextRelevance);
            *indexDesc->MutableFulltextIndexDescription()->MutableSettings() = index.global_fulltext_relevance_index().fulltext_settings();
            if (rowIdMode) {
                indexDesc->MutableFulltextIndexDescription()->SetUseRowIdAsDocId(true);
            }
            break;

        case Ydb::Table::TableIndex::kGlobalJsonIndex:
            indexDesc->SetType(enableCompactFulltext
                ? NKikimrSchemeOp::EIndexType::EIndexTypeGlobalJsonCompact
                : NKikimrSchemeOp::EIndexType::EIndexTypeGlobalJson);
            break;

        case Ydb::Table::TableIndex::kLocalBloomFilterIndex:
            // A local index has no impl tables: the datashard keeps the filter inside the table, so
            // only the settings are carried over a describe -> create round trip.
            indexDesc->SetType(NKikimrSchemeOp::EIndexType::EIndexTypeLocalBloomFilter);
            if (index.local_bloom_filter_index().has_false_positive_probability()) {
                indexDesc->MutableBloomFilterDescription()->SetFalsePositiveProbability(
                    index.local_bloom_filter_index().false_positive_probability());
            }
            break;

        case Ydb::Table::TableIndex::kLocalBloomNgramFilterIndex:
            return returnError(Ydb::StatusIds::UNSUPPORTED, "Local bloom_ngram_filter index is not supported in indexed table creation config");
        case Ydb::Table::TableIndex::kLocalMinMaxIndex:
            return returnError(Ydb::StatusIds::UNSUPPORTED, "Local min_max index is not supported in indexed table creation config");
        case Ydb::Table::TableIndex::TYPE_NOT_SET:
            // FIXME: python sdk can create a table with a secondary index without a type
            // so it's not possible to return an invalid index type error here for now
            break;
        }

        std::vector<NKikimrSchemeOp::TTableDescription> indexImplTableDescriptions;
        if (!FillIndexTablePartitioning(indexImplTableDescriptions, index, status, error)) {
            return false;
        }
        *indexDesc->MutableIndexImplTableDescriptions() = {indexImplTableDescriptions.begin(), indexImplTableDescriptions.end()};
    }

    return true;
}

template <typename TOutProto, typename TInProto>
void FillAttributesImpl(TOutProto& out, const TInProto& in) {
    if (!in.UserAttributesSize()) {
        return;
    }

    auto& outAttrs = *out.mutable_attributes();
    for (const auto& inAttr : in.GetUserAttributes()) {
        outAttrs[inAttr.GetKey()] = inAttr.GetValue();
    }
}
void FillChangefeedDescription(Ydb::Table::ChangefeedDescription& out,
    const NKikimrSchemeOp::TCdcStreamDescription& in) {

    out.set_name(in.GetName());
    out.set_virtual_timestamps(in.GetVirtualTimestamps());
    out.set_schema_changes(in.GetSchemaChanges());
    out.set_user_sids(in.GetUserSIDs());
    out.set_trace_ids(in.GetTraceIds());
    out.set_aws_region(in.GetAwsRegion());

    switch (in.GetCompression()) {
    case NKikimrSchemeOp::ECdcStreamCompressionZstd: {
        auto& zstd = *out.mutable_compression()->mutable_zstd();
        if (in.HasCompressionLevel()) {
            zstd.set_level(in.GetCompressionLevel());
        }
        break;
    }
    case NKikimrSchemeOp::ECdcStreamCompressionNone:
        break;
    default:
        break;
    }

    if (const auto value = in.GetResolvedTimestampsIntervalMs()) {
        out.mutable_resolved_timestamps_interval()->set_seconds(TDuration::MilliSeconds(value).Seconds());
    }

    switch (in.GetMode()) {
    case NKikimrSchemeOp::ECdcStreamMode::ECdcStreamModeKeysOnly:
    case NKikimrSchemeOp::ECdcStreamMode::ECdcStreamModeUpdate:
    case NKikimrSchemeOp::ECdcStreamMode::ECdcStreamModeNewImage:
    case NKikimrSchemeOp::ECdcStreamMode::ECdcStreamModeOldImage:
    case NKikimrSchemeOp::ECdcStreamMode::ECdcStreamModeNewAndOldImages:
        out.set_mode(static_cast<Ydb::Table::ChangefeedMode::Mode>(in.GetMode()));
        break;
    default:
        break;
    }

    switch (in.GetFormat()) {
    case NKikimrSchemeOp::ECdcStreamFormat::ECdcStreamFormatJson:
        out.set_format(Ydb::Table::ChangefeedFormat::FORMAT_JSON);
        break;
    case NKikimrSchemeOp::ECdcStreamFormat::ECdcStreamFormatDynamoDBStreamsJson:
        out.set_format(Ydb::Table::ChangefeedFormat::FORMAT_DYNAMODB_STREAMS_JSON);
        break;
    case NKikimrSchemeOp::ECdcStreamFormat::ECdcStreamFormatDebeziumJson:
        out.set_format(Ydb::Table::ChangefeedFormat::FORMAT_DEBEZIUM_JSON);
        break;
    default:
        break;
    }

    switch (in.GetState()) {
    case NKikimrSchemeOp::ECdcStreamState::ECdcStreamStateReady:
    case NKikimrSchemeOp::ECdcStreamState::ECdcStreamStateDisabled:
    case NKikimrSchemeOp::ECdcStreamState::ECdcStreamStateScan:
        out.set_state(static_cast<Ydb::Table::ChangefeedDescription::State>(in.GetState()));
        break;
    default:
        break;
    }

    if (in.HasScanProgress()) {
        auto& scanProgress = *out.mutable_initial_scan_progress();
        scanProgress.set_parts_total(in.GetScanProgress().GetShardsTotal());
        scanProgress.set_parts_completed(in.GetScanProgress().GetShardsCompleted());
    }

    FillAttributesImpl(out, in);

}
void FillChangefeedDescription(Ydb::Table::DescribeTableResult& out,
        const NKikimrSchemeOp::TTableDescription& in) {

    for (const auto& stream : in.GetCdcStreams()) {
        FillChangefeedDescription(*out.add_changefeeds(), stream);
    }
}

template <typename T>
bool FillChangefeedDescriptionCommon(NKikimrSchemeOp::TCdcStreamDescription& out,
        const T& in, Ydb::StatusIds::StatusCode& status, TString& error) {

    out.SetName(in.name());
    out.SetVirtualTimestamps(in.virtual_timestamps());
    out.SetSchemaChanges(in.schema_changes());
    out.SetAwsRegion(in.aws_region());
    out.SetUserSIDs(in.user_sids());
    out.SetTraceIds(in.trace_ids());

    if (in.has_compression()) {
        const auto& compression = in.compression();
        switch (compression.codec_case()) {
        case Ydb::Table::ChangefeedCompression::kNone:
            out.SetCompression(NKikimrSchemeOp::ECdcStreamCompressionNone);
            break;
        case Ydb::Table::ChangefeedCompression::kZstd: {
            out.SetCompression(NKikimrSchemeOp::ECdcStreamCompressionZstd);
            const auto& zstd = compression.zstd();
            if (zstd.has_level()) {
                if (zstd.level() < MinZstdCompressionLevel || zstd.level() > ZSTD_maxCLevel()) {
                    status = Ydb::StatusIds::BAD_REQUEST;
                    error = TStringBuilder()
                        << "Changefeed ZSTD compression level must be in range ["
                        << MinZstdCompressionLevel << ", " << ZSTD_maxCLevel() << "]";
                    return false;
                }
                out.SetCompressionLevel(zstd.level());
            }
            break;
        }
        case Ydb::Table::ChangefeedCompression::CODEC_NOT_SET:
            status = Ydb::StatusIds::BAD_REQUEST;
            error = "Invalid changefeed compression codec";
            return false;
        }
    }

    if (in.has_resolved_timestamps_interval()) {
        if (in.resolved_timestamps_interval().seconds() < 1) {
            status = Ydb::StatusIds::BAD_REQUEST;
            error = "Resolved timestamps interval must be at least 1 second";
            return false;
        }
        out.SetResolvedTimestampsIntervalMs(TDuration::Seconds(in.resolved_timestamps_interval().seconds()).MilliSeconds());
    }

    switch (in.mode()) {
    case Ydb::Table::ChangefeedMode::MODE_KEYS_ONLY:
    case Ydb::Table::ChangefeedMode::MODE_UPDATES:
    case Ydb::Table::ChangefeedMode::MODE_NEW_IMAGE:
    case Ydb::Table::ChangefeedMode::MODE_OLD_IMAGE:
    case Ydb::Table::ChangefeedMode::MODE_NEW_AND_OLD_IMAGES:
        out.SetMode(static_cast<NKikimrSchemeOp::ECdcStreamMode>(in.mode()));
        break;
    default:
        status = Ydb::StatusIds::BAD_REQUEST;
        error = "Invalid changefeed mode";
        return false;
    }

    switch (in.format()) {
    case Ydb::Table::ChangefeedFormat::FORMAT_JSON:
        out.SetFormat(NKikimrSchemeOp::ECdcStreamFormat::ECdcStreamFormatJson);
        break;
    case Ydb::Table::ChangefeedFormat::FORMAT_DYNAMODB_STREAMS_JSON:
        out.SetFormat(NKikimrSchemeOp::ECdcStreamFormat::ECdcStreamFormatDynamoDBStreamsJson);
        break;
    case Ydb::Table::ChangefeedFormat::FORMAT_DEBEZIUM_JSON:
        out.SetFormat(NKikimrSchemeOp::ECdcStreamFormat::ECdcStreamFormatDebeziumJson);
        break;
    default:
        status = Ydb::StatusIds::BAD_REQUEST;
        error = "Invalid changefeed format";
        return false;
    }

    for (const auto& [key, value] : in.attributes()) {
        auto& attr = *out.AddUserAttributes();
        attr.SetKey(key);
        attr.SetValue(value);
    }

    return true;
}

bool FillChangefeedDescription(NKikimrSchemeOp::TCdcStreamDescription& out,
        const Ydb::Table::Changefeed& in, Ydb::StatusIds::StatusCode& status, TString& error) {
    if (in.initial_scan()) {
        if (!AppData()->FeatureFlags.GetEnableChangefeedInitialScan()) {
            status = Ydb::StatusIds::UNSUPPORTED;
            error = "Changefeed initial scan is not supported yet";
            return false;
        }
        out.SetState(NKikimrSchemeOp::ECdcStreamState::ECdcStreamStateScan);
    }
    return FillChangefeedDescriptionCommon(out, in, status, error);
}

bool FillChangefeedDescription(NKikimrSchemeOp::TCdcStreamDescription& out,
        const Ydb::Table::ChangefeedDescription& in, Ydb::StatusIds::StatusCode& status, TString& error) {
    return FillChangefeedDescriptionCommon(out, in, status, error);
}

void FillTableStats(Ydb::Table::DescribeTableResult& out,
        const NKikimrSchemeOp::TPathDescription& in, bool withPartitionStatistic, const TMap<ui64, ui64>& nodeMap) {

    auto stats = out.mutable_table_stats();

    if (withPartitionStatistic) {
        for (const auto& tablePartitionStat : in.GetTablePartitionStats()) {
            auto partition = stats->add_partition_stats();
            partition->set_rows_estimate(tablePartitionStat.GetRowCount());
            partition->set_store_size(tablePartitionStat.GetDataSize() + tablePartitionStat.GetIndexSize());
        }
    }

    if (!nodeMap.empty()) {
        size_t id = 0;
        if ((size_t)stats->partition_stats_size() != in.TablePartitionsSize()) {
            ythrow yexception() << "malformed TPathDescription.";
        }

        for (const auto& part : in.GetTablePartitions()) {
            auto it = nodeMap.find(part.GetDatashardId());
            if (it == nodeMap.end()) {
                ythrow yexception() << "unknown datashardId to fill DescribeTableResult";
            }
            stats->mutable_partition_stats(id++)->set_leader_node_id(it->second);
        }
    }

    stats->set_rows_estimate(in.GetTableStats().GetRowCount());
    if (in.GetTable().HasPartitionCount()) {
        stats->set_partitions(in.GetTable().GetPartitionCount());
    } else {
        // Fallback for an older schemeshard. Semantically PartCount is the
        // number of LSM parts, but at the table level schemeshard repurposed
        // the aggregated value to hold the partition (shard) count, so it is
        // the only compatible source here.
        stats->set_partitions(in.GetTableStats().GetPartCount());
    }

    stats->set_store_size(in.GetTableStats().GetDataSize() + in.GetTableStats().GetIndexSize());
    for (const auto& index : in.GetTable().GetTableIndexes()) {
        stats->set_store_size(stats->store_size() + index.GetDataSize());
    }

    ui64 modificationTimeMs = in.GetTableStats().GetLastUpdateTime();
    if (modificationTimeMs) {
        auto modificationTime = MillisecToProtoTimeStamp(modificationTimeMs);
        stats->mutable_modification_time()->CopyFrom(modificationTime);
    }

    ui64 creationTimeMs = in.GetSelf().GetCreateStep();
    if (creationTimeMs) {
        auto creationTime = MillisecToProtoTimeStamp(creationTimeMs);
        stats->mutable_creation_time()->CopyFrom(creationTime);
    }
}

static bool IsDefaultFamily(const NKikimrSchemeOp::TFamilyDescription& family) {
    if (family.HasId() && family.GetId() == 0) {
        return true; // explicit id 0
    }
    if (!family.HasId() && !family.HasName()) {
        return true; // neither id nor name specified
    }
    return false;
}

template <typename TYdbProto>
void FillStorageSettingsImpl(TYdbProto& out,
        const NKikimrSchemeOp::TTableDescription& in) {

    if (!in.HasPartitionConfig()) {
        return;
    }

    const auto& partConfig = in.GetPartitionConfig();
    if (partConfig.ColumnFamiliesSize() == 0) {
        return;
    }

    for (size_t i = 0; i < partConfig.ColumnFamiliesSize(); ++i) {
        const auto& family = partConfig.GetColumnFamilies(i);
        if (IsDefaultFamily(family)) {
            // Default family also specifies some per-table storage settings
            auto* settings = out.mutable_storage_settings();
            settings->set_store_external_blobs(Ydb::FeatureFlag::DISABLED);

            if (family.HasStorageConfig()) {
                using StorageSettings = Ydb::Table::StorageSettings;

                if (family.GetStorageConfig().HasSysLog()) {
                    FillStoragePool(settings, &StorageSettings::mutable_tablet_commit_log0, family.GetStorageConfig().GetSysLog());
                }
                if (family.GetStorageConfig().HasLog()) {
                    FillStoragePool(settings, &StorageSettings::mutable_tablet_commit_log1, family.GetStorageConfig().GetLog());
                }
                if (family.GetStorageConfig().HasExternal()) {
                    FillStoragePool(settings, &StorageSettings::mutable_external, family.GetStorageConfig().GetExternal());
                }

                const ui32 externalThreshold = family.GetStorageConfig().GetExternalThreshold();
                if (externalThreshold != 0 && externalThreshold != Max<ui32>()) {
                    settings->set_store_external_blobs(Ydb::FeatureFlag::ENABLED);
                }

                if (const auto externalChannelsCount = family.GetStorageConfig().GetExternalChannelsCount(); externalChannelsCount > 1U) {
                    settings->set_external_data_channels_count(externalChannelsCount);
                }
            }

            // Check legacy settings for enabled external blobs
            switch (family.GetStorage()) {
                case NKikimrSchemeOp::ColumnStorage1:
                    // default or unset, no legacy external blobs
                    break;
                case NKikimrSchemeOp::ColumnStorage2:
                case NKikimrSchemeOp::ColumnStorage1Ext1:
                case NKikimrSchemeOp::ColumnStorage1Ext2:
                case NKikimrSchemeOp::ColumnStorage2Ext1:
                case NKikimrSchemeOp::ColumnStorage2Ext2:
                case NKikimrSchemeOp::ColumnStorage1Med2Ext2:
                case NKikimrSchemeOp::ColumnStorage2Med2Ext2:
                case NKikimrSchemeOp::ColumnStorageTest_1_2_1k:
                    settings->set_store_external_blobs(Ydb::FeatureFlag::ENABLED);
                    break;
            }

            break;
        }
    }
}

void FillStorageSettings(Ydb::Table::DescribeTableResult& out,
        const NKikimrSchemeOp::TTableDescription& in) {
    FillStorageSettingsImpl(out, in);
}

void FillStorageSettings(Ydb::Table::CreateTableRequest& out,
        const NKikimrSchemeOp::TTableDescription& in) {
    FillStorageSettingsImpl(out, in);
}

void FillColumnFamily(Ydb::Table::ColumnFamily& out, const NKikimrSchemeOp::TFamilyDescription& in, bool isColumnTable) {
    if (in.HasName() && !in.GetName().empty()) {
        out.set_name(in.GetName());
    } else if (IsDefaultFamily(in)) {
        out.set_name("default");
    } else if (in.HasId()) {
        out.set_name(TStringBuilder() << "<id: " << in.GetId() << ">");
    } else {
        out.set_name(in.GetName());
    }

    if (!isColumnTable && in.HasStorageConfig() && in.GetStorageConfig().HasData()) {
        FillStoragePool(&out, &Ydb::Table::ColumnFamily::mutable_data, in.GetStorageConfig().GetData());
    }

    if (in.HasColumnCodec()) {
        switch (in.GetColumnCodec()) {
            case NKikimrSchemeOp::ColumnCodecPlain:
                out.set_compression(Ydb::Table::ColumnFamily::COMPRESSION_NONE);
                break;
            case NKikimrSchemeOp::ColumnCodecLZ4:
                out.set_compression(Ydb::Table::ColumnFamily::COMPRESSION_LZ4);
                break;
            case NKikimrSchemeOp::ColumnCodecZSTD:
                out.set_compression(Ydb::Table::ColumnFamily::COMPRESSION_ZSTD);
                break;
        }
    } else if (in.GetCodec() == 1) {
        // Legacy setting, see datashard
        out.set_compression(Ydb::Table::ColumnFamily::COMPRESSION_LZ4);
    } else {
        out.set_compression(Ydb::Table::ColumnFamily::COMPRESSION_NONE);
    }

    if (in.HasColumnCodecLevel()) {
        out.set_compression_level(in.GetColumnCodecLevel());
    }

    // Check legacy settings for permanent in-memory cache
    if (in.GetInMemory() || in.GetColumnCache() == NKikimrSchemeOp::ColumnCacheEver) {
        out.set_keep_in_memory(Ydb::FeatureFlag::ENABLED);
    }

    if (!isColumnTable && in.HasColumnCacheMode()) {
        switch (in.GetColumnCacheMode()) {
            case NKikimrSchemeOp::ColumnCacheModeRegular:
                out.set_cache_mode(Ydb::Table::ColumnFamily::CACHE_MODE_REGULAR);
                break;
            case NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory:
                out.set_cache_mode(Ydb::Table::ColumnFamily::CACHE_MODE_IN_MEMORY);
                break;
        }
    }
}

template <typename TYdbProto>
void FillColumnFamiliesImpl(TYdbProto& out,
        const NKikimrSchemeOp::TTableDescription& in) {

    if (!in.HasPartitionConfig()) {
        return;
    }

    const auto& partConfig = in.GetPartitionConfig();
    if (partConfig.ColumnFamiliesSize() == 0) {
        return;
    }

    for (size_t i = 0; i < partConfig.ColumnFamiliesSize(); ++i) {
        const auto& family = partConfig.GetColumnFamilies(i);
        auto* r = out.add_column_families();

        FillColumnFamily(*r, family, false);
    }
}

void FillColumnFamilies(Ydb::Table::DescribeTableResult& out,
        const NKikimrSchemeOp::TTableDescription& in) {
    FillColumnFamiliesImpl(out, in);
}

void FillColumnFamilies(Ydb::Table::CreateTableRequest& out,
        const NKikimrSchemeOp::TTableDescription& in) {
    FillColumnFamiliesImpl(out, in);
}

template <typename TYdbProto>
void FillColumnFamiliesImpl(TYdbProto& out,
        const NKikimrSchemeOp::TColumnTableDescription& in) {
    const auto& schema = in.GetSchema();
    for (size_t i = 0; i < schema.ColumnFamiliesSize(); ++i) {
        const auto& family = schema.GetColumnFamilies(i);
        auto* r = out.add_column_families();

        FillColumnFamily(*r, family, true);
    }
}

void FillColumnFamilies(Ydb::Table::DescribeTableResult& out,
        const NKikimrSchemeOp::TColumnTableDescription& in) {
    FillColumnFamiliesImpl(out, in);
}

void FillColumnFamilies(Ydb::Table::CreateTableRequest& out,
        const NKikimrSchemeOp::TColumnTableDescription& in) {
    FillColumnFamiliesImpl(out, in);
}

void FillAttributes(Ydb::Table::DescribeTableResult& out,
        const NKikimrSchemeOp::TPathDescription& in) {
    FillAttributesImpl(out, in);
}

void FillAttributes(Ydb::Table::DescribeSystemViewResult& out,
        const NKikimrSchemeOp::TPathDescription& in) {
    FillAttributesImpl(out, in);
}

void FillAttributes(Ydb::Table::CreateTableRequest& out,
        const NKikimrSchemeOp::TPathDescription& in) {
    FillAttributesImpl(out, in);
}

void FillPartitioningSettings(Ydb::Table::DescribeTableResult& out,
        const NKikimrSchemeOp::TTableDescription& in) {
    FillPartitioningSettingsImpl(out, in);
}

void FillPartitioningSettings(Ydb::Table::CreateTableRequest& out,
        const NKikimrSchemeOp::TTableDescription& in) {
    FillPartitioningSettingsImpl(out, in);
}

void FillPartitioningSettings(Ydb::Table::CreateTableRequest& out,
        const NKikimrSchemeOp::TColumnTableDescription& in) {
    FillPartitioningSettingsImpl(out, in);
}

bool CopyExplicitPartitions(NKikimrSchemeOp::TTableDescription& out,
    const Ydb::Table::ExplicitPartitions& in, Ydb::StatusIds::StatusCode& status, TString& error) {

    try {
        for (auto &point : in.split_points()) {
            auto &dst = *out.AddSplitBoundary()->MutableKeyPrefix();
            ConvertYdbValueToMiniKQLValue(point.type(), point.value(), dst);
        }
    } catch (const std::exception &e) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = TString("cannot convert split points: ") + e.what();
        return false;
    }

    return true;
}

template <typename TYdbProto>
void FillKeyBloomFilterImpl(TYdbProto& out,
        const NKikimrSchemeOp::TTableDescription& in) {

    if (!in.HasPartitionConfig()) {
        return;
    }

    const auto& partConfig = in.GetPartitionConfig();
    if (!partConfig.HasEnableFilterByKey()) {
        return;
    }

    if (partConfig.GetEnableFilterByKey()) {
        out.set_key_bloom_filter(Ydb::FeatureFlag::ENABLED);
    } else {
        out.set_key_bloom_filter(Ydb::FeatureFlag::DISABLED);
    }
}

void FillKeyBloomFilter(Ydb::Table::DescribeTableResult& out,
        const NKikimrSchemeOp::TTableDescription& in) {
    FillKeyBloomFilterImpl(out, in);
}

void FillKeyBloomFilter(Ydb::Table::CreateTableRequest& out,
        const NKikimrSchemeOp::TTableDescription& in) {
    FillKeyBloomFilterImpl(out, in);
}

template <typename TYdbProto>
void FillReadReplicasSettingsImpl(TYdbProto& out,
        const NKikimrSchemeOp::TTableDescription& in) {

    if (!in.HasPartitionConfig()) {
        return;
    }

    const auto& partConfig = in.GetPartitionConfig();
    if (!partConfig.FollowerGroupsSize() && !partConfig.HasCrossDataCenterFollowerCount() && !partConfig.HasFollowerCount()) {
        return;
    }

    if (partConfig.FollowerGroupsSize()) {
        if (partConfig.FollowerGroupsSize() > 1) {
            // Not supported yet
            return;
        }
        const auto& followerGroup = partConfig.GetFollowerGroups(0);
        if (followerGroup.GetFollowerCountPerDataCenter()) {
            out.mutable_read_replicas_settings()->set_per_az_read_replicas_count(followerGroup.GetFollowerCount());
        } else {
            out.mutable_read_replicas_settings()->set_any_az_read_replicas_count(followerGroup.GetFollowerCount());
        }
    } else if (partConfig.HasCrossDataCenterFollowerCount()) {
        out.mutable_read_replicas_settings()->set_per_az_read_replicas_count(partConfig.GetCrossDataCenterFollowerCount());
    } else if (partConfig.HasFollowerCount()) {
        out.mutable_read_replicas_settings()->set_any_az_read_replicas_count(partConfig.GetFollowerCount());
    }
}

void FillReadReplicasSettings(Ydb::Table::DescribeTableResult& out,
        const NKikimrSchemeOp::TTableDescription& in) {
    FillReadReplicasSettingsImpl(out, in);
}

void FillReadReplicasSettings(Ydb::Table::CreateTableRequest& out,
        const NKikimrSchemeOp::TTableDescription& in) {
    FillReadReplicasSettingsImpl(out, in);
}

void FillReadReplicasSettings(Ydb::Table::GlobalIndexSettings& out,
    const NKikimrSchemeOp::TTableDescription& in) {
    FillReadReplicasSettingsImpl(out, in);
}

template <typename TYdbProto>
void FillMetricsSettingsImpl(TYdbProto& out,
        const NKikimrSchemeOp::TTableDescription& in) {
    if (!in.HasDetailedMetricsSettings() || !in.GetDetailedMetricsSettings().HasConfigured()) {
        return;
    }

    switch (in.GetDetailedMetricsSettings().GetConfigured().GetMetricsLevel()) {
    case NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelDisabled:
        out.mutable_metrics_settings()->set_metrics_level(Ydb::Table::MetricsSettings::METRICS_LEVEL_DATABASE);
        break;
    case NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelTable:
        out.mutable_metrics_settings()->set_metrics_level(Ydb::Table::MetricsSettings::METRICS_LEVEL_TABLE);
        break;
    case NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition:
        out.mutable_metrics_settings()->set_metrics_level(Ydb::Table::MetricsSettings::METRICS_LEVEL_PARTITION);
        break;
    default:
        break;
    }
}

void FillMetricsSettings(Ydb::Table::DescribeTableResult& out,
        const NKikimrSchemeOp::TTableDescription& in) {
    FillMetricsSettingsImpl(out, in);
}

void FillMetricsSettings(Ydb::Table::CreateTableRequest& out,
        const NKikimrSchemeOp::TTableDescription& in) {
    FillMetricsSettingsImpl(out, in);
}

THashSet<TStringBuf> GetSequenceBackedColumns(const NKikimrSchemeOp::TTableDescription& table) {
    THashSet<TStringBuf> columns;
    for (const auto& column : table.GetColumns()) {
        if (column.HasDefaultFromSequence()) {
            columns.insert(column.GetName());
        }
    }
    return columns;
}

TString CheckStoredGeneratedSequenceDependency(const NKikimrSchemeOp::TColumnDescription& column,
    const THashSet<TStringBuf>& sequenceColumns)
{
    const auto& expression = column.GetDefaultFromExpression();
    if (!column.HasDefaultFromExpression() || !expression.GetStored() || expression.GetWritable()) {
        return {};
    }
    for (const auto& dependency : expression.GetDependencyColumnNames()) {
        if (sequenceColumns.contains(dependency)) {
            return TStringBuilder() << "STORED generated column '" << column.GetName()
                << "' cannot depend on Serial column '" << dependency << "'";
        }
    }
    return {};
}

using TColumnExpression = NKikimrSchemeOp::TDefaultExpressionColumnDescription;
using TExpressionsByColumn = THashMap<TStringBuf, const TColumnExpression*>;

static bool MatchValidationResult(const NKikimrSchemeOp::TTableDescription& proposal,
    const NKikimrSchemeOp::TTableDescription& result, TExpressionsByColumn& matches, TString& error)
{
    for (const auto& column : proposal.GetColumns()) {
        if (column.HasDefaultFromExpression() && !matches.emplace(column.GetName(), nullptr).second) {
            error = "Duplicate expression column in proposal: " + column.GetName();
            return false;
        }
    }

    for (const auto& column : result.GetColumns()) {
        auto* match = matches.FindPtr(column.GetName());
        if (!match) {
            error = "Unexpected validated column: " + column.GetName();
            return false;
        }
        if (*match) {
            error = "Duplicate validated column: " + column.GetName();
            return false;
        }
        if (!column.HasDefaultFromExpression()) {
            error = "Missing validated expression for column: " + column.GetName();
            return false;
        }
        *match = &column.GetDefaultFromExpression();
    }
    return true;
}

static bool CopyMatchedDependencies(NKikimrSchemeOp::TTableDescription& table, const TExpressionsByColumn& matches, TString& error) {
    TVector<std::pair<NKikimrSchemeOp::TColumnDescription*, const TColumnExpression*>> updates;
    for (auto& column : *table.MutableColumns()) {
        if (!column.HasDefaultFromExpression()) {
            continue;
        }

        const auto* expression = matches.Value(column.GetName(), nullptr);
        if (!expression) {
            error = "Missing validated expression for column: " + column.GetName();
            return false;
        }
        updates.emplace_back(&column, expression);
    }

    // Match every expression before changing any dependency list.
    for (const auto& [column, expression] : updates) {
        column->MutableDefaultFromExpression()->MutableDependencyColumnNames()->CopyFrom(expression->GetDependencyColumnNames());
    }
    return true;
}

bool ApplyColumnExpressionValidationResult(NKikimrSchemeOp::TTableDescription& table,
    const NKikimrSchemeOp::TTableDescription& result, TString& error)
{
    TExpressionsByColumn matches;
    return MatchValidationResult(table, result, matches, error) && CopyMatchedDependencies(table, matches, error);
}

bool CopyValidatedExpressionDependencies(NKikimrSchemeOp::TTableDescription& table,
    const NKikimrSchemeOp::TTableDescription& validatedSchema, Ydb::StatusIds::StatusCode& status, TString& error)
{
    TExpressionsByColumn matches;
    for (const auto& column : validatedSchema.GetColumns()) {
        if (column.HasDefaultFromExpression()) {
            matches.emplace(column.GetName(), &column.GetDefaultFromExpression());
        }
    }

    if (CopyMatchedDependencies(table, matches, error)) {
        return true;
    }
    status = Ydb::StatusIds::BAD_REQUEST;
    return false;
}

bool FillTableDescription(NKikimrSchemeOp::TModifyScheme& out,
        const Ydb::Table::CreateTableRequest& in, const TTableProfiles& profiles,
        Ydb::StatusIds::StatusCode& status, TString& error, bool indexedTable,
        const NKikimrSchemeOp::TTableDescription* validatedColumnSchema)
{
    NKikimrSchemeOp::TTableDescription* tableDesc = nullptr;
    if (indexedTable) {
        tableDesc = out.MutableCreateIndexedTable()->MutableTableDescription();
    } else {
        tableDesc = out.MutableCreateTable();
    }

    if (validatedColumnSchema) {
        tableDesc->MutableColumns()->Clear();
        if (!FillColumnsForExpressionValidation(*tableDesc, in.columns(), status, error)
            || !CopyValidatedExpressionDependencies(*tableDesc, *validatedColumnSchema, status, error)) {
            return false;
        }
    } else if (!FillColumnDescription(*tableDesc, in.columns(), status, error)) {
        return false;
    }

    tableDesc->MutableKeyColumnNames()->CopyFrom(in.primary_key());

    // A restored table describes its sequences from the backup separately (FillDefaultValues in the
    // import flow), so nothing is derived here: the parameters must come from the backup verbatim.
    if (indexedTable && !tableDesc->GetIsRestore()) {
        // A column may default from a sequence (e.g. a serial column): the scheme description then
        // needs the sequence itself, otherwise the column would reference a non-existent object.
        // Parameters are copied from the request when present (a table described and serialized by
        // the SDK, which keeps them in the column) and derived from the column type otherwise.
        auto* indexed = out.MutableCreateIndexedTable();

        for (int i = 0; i < in.columns_size(); ++i) {
            const auto& column = in.columns(i);
            if (!column.has_from_sequence()) {
                continue;
            }

            const auto& fromSequence = column.from_sequence();
            auto* sequence = indexed->AddSequenceDescription();
            sequence->SetName(fromSequence.name());
            if (fromSequence.has_min_value()) {
                sequence->SetMinValue(fromSequence.min_value());
            }
            if (fromSequence.has_max_value()) {
                sequence->SetMaxValue(fromSequence.max_value());
            }
            if (fromSequence.has_start_value()) {
                sequence->SetStartValue(fromSequence.start_value());
            }
            if (fromSequence.has_cache()) {
                sequence->SetCache(fromSequence.cache());
            }
            if (fromSequence.has_increment()) {
                sequence->SetIncrement(fromSequence.increment());
            }
            if (fromSequence.has_cycle()) {
                sequence->SetCycle(fromSequence.cycle());
            }
            if (fromSequence.has_set_val()) {
                sequence->MutableSetVal()->SetNextValue(fromSequence.set_val().next_value());
                sequence->MutableSetVal()->SetNextUsed(fromSequence.set_val().next_used());
            }

            // The sequence has to produce values the column can store: prefer the type the request
            // carries (a restored table or a sequence provisioned for an index column) and fall
            // back to the column type.
            if (fromSequence.has_data_type() && fromSequence.data_type().has_type_id()) {
                const auto typeId = static_cast<NScheme::TTypeId>(fromSequence.data_type().type_id());
                sequence->SetDataType(NScheme::TypeName(NScheme::TTypeInfo(typeId)));
            } else if ((size_t)i < tableDesc->ColumnsSize()) {
                sequence->SetDataType(tableDesc->GetColumns((size_t)i).GetType());
            }
        }
    }

    if (!profiles.ApplyTableProfile(in.profile(), *tableDesc, status, error)) {
        return false;
    }

    if (!ApplyCreateTableTierSettings(in, tableDesc->MutablePartitionConfig(), &status, &error)) {
        return false;
    }

    TColumnFamilyManager families(tableDesc->MutablePartitionConfig());
    if (in.has_storage_settings() && !families.ApplyStorageSettings(in.storage_settings(), &status, &error)) {
        return false;
    }
    for (const auto& familySettings : in.column_families()) {
        if (!families.ApplyFamilySettings(familySettings, &status, &error)) {
            return false;
        }
    }

    for (auto [key, value] : in.attributes()) {
        auto& attr = *out.MutableAlterUserAttributes()->AddUserAttributes();
        attr.SetKey(key);
        attr.SetValue(value);
    }

    TList<TString> warnings;
    if (!FillCreateTableSettingsDesc(*tableDesc, in, status, error, warnings, false)) {
        return false;
    }

    for (const auto& stat : in.statistics()) {
        FillMultiColumnStatistics(*tableDesc->AddMultiColumnStatistics(), stat);
    }

    return true;
}

bool ApplyBloomFilterIndex(NKikimrSchemeOp::TTableDescription& table,
        NKikimrSchemeOp::TIndexCreationConfig& index, THashSet<ui32>& bloomPrefixes, TString& error) {
    if (index.DataColumnNamesSize() || !NTable::IsBloomFilterKeyPrefix(index.GetKeyColumnNames(), table.GetKeyColumnNames())) {
        error = "A row bloom filter must cover a primary key prefix and have no data columns";
        return false;
    }
    const ui32 length = index.KeyColumnNamesSize();
    if (!bloomPrefixes.insert(length).second) {
        error = "Duplicate Bloom filter prefix";
        return false;
    }
    const double fpp = NTable::GetBloomFilterFpp(index.GetBloomFilterDescription());
    if (!NTable::IsValidBloomFilterFpp(fpp)) {
        error = TStringBuilder() << "Invalid Bloom filter probability for index '" << index.GetName() << "'";
        return false;
    }

    // SQL can supply both representations. Reuse an existing prefix only if the settings agree.
    auto& config = *table.MutablePartitionConfig();
    bool found = false;
    for (const auto& prefix : config.GetByKeyFilterPrefixes()) {
        if (prefix.GetPrefixLength() == length) {
            if (NTable::GetBloomFilterFpp(prefix) != fpp) {
                error = TStringBuilder() << "Conflicting Bloom filter probabilities for prefix length " << length;
                return false;
            }
            found = true;
        }
    }
    if (IsIn(config.GetDropByKeyFilterPrefixLengths(), length)) {
        error = TStringBuilder() << "Cannot create and drop Bloom filter prefix of length " << length;
        return false;
    }
    if (!found) {
        auto* prefix = config.AddByKeyFilterPrefixes();
        prefix->SetPrefixLength(length);
        prefix->SetFalsePositiveProbability(fpp);
    }
    index.MutableBloomFilterDescription()->SetFalsePositiveProbability(fpp);
    return true;
}

void RestoreRowTableBloomFilterSettings(NKikimrSchemeOp::TTableDescription& out,
        const Ydb::Table::CreateTableRequest& in)
{
    TMap<ui32, std::optional<double>> prefixes;
    for (const auto& index : in.indexes()) {
        if (!index.has_local_bloom_filter_index()) {
            continue;
        }
        // Old Describe hid a physical prefix whenever a named Bloom index had the same
        // column count. Multiple entries of one length must therefore be named objects.
        const ui32 prefixLength = index.index_columns_size();
        const auto [it, inserted] = prefixes.try_emplace(prefixLength);
        if (!inserted) {
            it->second.reset();
            continue;
        }
        if (!index.data_columns().empty() || !NTable::IsBloomFilterKeyPrefix(index.index_columns(), in.primary_key())
                || !IsGeneratedBloomIndexName(index.name(), prefixLength)) {
            continue;
        }
        const auto& bloom = index.local_bloom_filter_index();
        const double fpp = bloom.has_false_positive_probability() ? bloom.false_positive_probability() : NTable::DefaultBloomFilterFpp;
        if (NTable::IsValidBloomFilterFpp(fpp)) {
            it->second = fpp;
        }
    }
    std::erase_if(prefixes, [](const auto& item) { return !item.second; });

    if (prefixes.empty()) {
        return;
    }

    auto& config = *out.MutablePartitionConfig();
    config.ClearByKeyFilterPrefixes();
    for (const auto& [length, fpp] : prefixes) {
        auto* prefix = config.AddByKeyFilterPrefixes();
        prefix->SetPrefixLength(length);
        prefix->SetFalsePositiveProbability(*fpp);
    }
}

bool FillColumnTableDescription(NKikimrSchemeOp::TModifyScheme& out,
        const Ydb::Table::CreateTableRequest& in, Ydb::StatusIds::StatusCode& status, TString& error,
        const TString& sourceDatabase, const TString& targetDatabase)
{
    if (in.tiers_size()) {
        status = Ydb::StatusIds::BAD_REQUEST;
        error = "TIER is not supported for column tables";
        return false;
    }

    NKikimrSchemeOp::TColumnTableDescription& tableDesc = *out.MutableCreateColumnTable();

    if (!FillColumnDescription(tableDesc, in.columns(), status, error)) {
        return false;
    }

    tableDesc.MutableSchema()->MutableKeyColumnNames()->CopyFrom(in.primary_key());

    // NOTICE: TTableProfiles aren't supported for column tables
    // NOTICE: ColumnFamilies aren't supported for column tables

    for (auto [key, value] : in.attributes()) {
        auto& attr = *out.MutableAlterUserAttributes()->AddUserAttributes();
        attr.SetKey(key);
        attr.SetValue(value);
    }

    if (!FillCreateTableSettingsDesc(tableDesc, in, status, error)) {
        return false;
    }

    if (sourceDatabase && tableDesc.GetTtlSettings().HasEnabled()) {
        // Each conversion starts from the original backup scheme, so retries cannot rewrite paths twice.
        for (auto& tier : *tableDesc.MutableTtlSettings()->MutableEnabled()->MutableTiers()) {
            if (tier.HasEvictToExternalStorage()) {
                auto* storage = tier.MutableEvictToExternalStorage();
                storage->SetStorage(NYdb::NDump::RewriteAbsolutePath(storage->GetStorage(), sourceDatabase, targetDatabase));
            }
        }
    }

    if (!FillColumnTableIndexesFromCreateRequest(tableDesc, in, status, error)) {
        return false;
    }

    for (const auto& stat : in.statistics()) {
        FillMultiColumnStatistics(*tableDesc.AddMultiColumnStatistics(), stat);
    }

    return true;
}

template <typename TYdbProto>
bool FillSequenceDescriptionImpl(TYdbProto& out, const NKikimrSchemeOp::TTableDescription& in, Ydb::StatusIds::StatusCode& status, TString& error) {
    THashMap<TString, NKikimrSchemeOp::TSequenceDescription> sequences;

    for (const auto& sequenceDescription : in.GetSequences()) {
        sequences[sequenceDescription.GetName()] = sequenceDescription;
    }

    for (auto& column : *out.mutable_columns()) {

        switch (column.default_value_case()) {
            case Ydb::Table::ColumnMeta::kFromSequence: {
                auto* fromSequence = column.mutable_from_sequence();

                const auto& sequenceDescription = sequences.at(fromSequence->name());

                if (sequenceDescription.HasMinValue()) {
                    fromSequence->set_min_value(sequenceDescription.GetMinValue());
                }
                if (sequenceDescription.HasMaxValue()) {
                    fromSequence->set_max_value(sequenceDescription.GetMaxValue());
                }
                if (sequenceDescription.HasStartValue()) {
                    fromSequence->set_start_value(sequenceDescription.GetStartValue());
                }
                if (sequenceDescription.HasCache()) {
                    fromSequence->set_cache(sequenceDescription.GetCache());
                }
                if (sequenceDescription.HasIncrement()) {
                    fromSequence->set_increment(sequenceDescription.GetIncrement());
                }
                if (sequenceDescription.HasCycle()) {
                    fromSequence->set_cycle(sequenceDescription.GetCycle());
                }
                if (sequenceDescription.HasSetVal()) {
                    auto* setVal = fromSequence->mutable_set_val();
                    setVal->set_next_used(sequenceDescription.GetSetVal().GetNextUsed());
                    setVal->set_next_value(sequenceDescription.GetSetVal().GetNextValue());
                }
                if (sequenceDescription.HasDataType()) {
                    auto* dataType = fromSequence->mutable_data_type();
                    auto typeDesc = NPg::TypeDescFromPgTypeName(sequenceDescription.GetDataType());
                    if (typeDesc) {
                        auto* pg = dataType->mutable_pg_type();
                        auto typeId = NPg::PgTypeIdFromTypeDesc(typeDesc);
                        switch (typeId) {
                            case INT2OID:
                            case INT4OID:
                            case INT8OID:
                                break;
                            default: {
                                TString sequenceType = NPg::PgTypeNameFromTypeDesc(typeDesc);
                                status = Ydb::StatusIds::BAD_REQUEST;
                                error = Sprintf(
                                    "Invalid type name %s for sequence: %s", sequenceType.c_str(), sequenceDescription.GetName().data()
                                );
                                return false;
                                break;
                            }
                        }
                        pg->set_type_name(NPg::PgTypeNameFromTypeDesc(typeDesc));
                        pg->set_type_modifier(NPg::TypeModFromPgTypeName(sequenceDescription.GetDataType()));
                        pg->set_oid(NPg::PgTypeIdFromTypeDesc(typeDesc));
                        pg->set_typlen(0);
                        pg->set_typmod(0);
                    } else {
                        NYql::NProto::TypeIds protoType;
                        if (!NYql::NProto::TypeIds_Parse(sequenceDescription.GetDataType(), &protoType)) {
                            status = Ydb::StatusIds::BAD_REQUEST;
                            error = Sprintf(
                                "Invalid type name %s for sequence: %s", sequenceDescription.GetDataType().data(), sequenceDescription.GetName().data()
                            );
                            return false;
                        }
                        switch (protoType) {
                            case NYql::NProto::TypeIds::Int16:
                            case NYql::NProto::TypeIds::Int32:
                            case NYql::NProto::TypeIds::Int64: {
                                NMiniKQL::ExportPrimitiveTypeToProto(protoType, *dataType);
                                break;
                            }
                            default: {
                                status = Ydb::StatusIds::BAD_REQUEST;
                                error = Sprintf(
                                    "Invalid type name %s for sequence: %s", sequenceDescription.GetDataType().data(), sequenceDescription.GetName().data()
                                );
                                return false;
                            }
                        }
                    }
                }
                break;
            }
            case Ydb::Table::ColumnMeta::kFromLiteral: {
                break;
            }
            default: break;
        }
    }
    return true;
}

bool FillSequenceDescription(Ydb::Table::DescribeTableResult& out, const NKikimrSchemeOp::TTableDescription& in, Ydb::StatusIds::StatusCode& status, TString& error) {
    return FillSequenceDescriptionImpl(out, in, status, error);
}

bool FillSequenceDescription(Ydb::Table::CreateTableRequest& out, const NKikimrSchemeOp::TTableDescription& in, Ydb::StatusIds::StatusCode& status, TString& error) {
    return FillSequenceDescriptionImpl(out, in, status, error);
}

bool FillSequenceDescription(NKikimrSchemeOp::TSequenceDescription& out, const Ydb::Table::SequenceDescription& in, Ydb::StatusIds::StatusCode& status, TString& error) {
    out.SetName(in.name());
    if (in.has_min_value()) {
        out.SetMinValue(in.min_value());
    }
    if (in.has_max_value()) {
        out.SetMaxValue(in.max_value());
    }
    if (in.has_start_value()) {
        out.SetStartValue(in.start_value());
    }
    if (in.has_cache()) {
        out.SetCache(in.cache());
    }
    if (in.has_increment()) {
        out.SetIncrement(in.increment());
    }
    if (in.has_cycle()) {
        out.SetCycle(in.cycle());
    }
    if (in.has_set_val()) {
        auto* setVal = out.MutableSetVal();
        setVal->SetNextUsed(in.set_val().next_used());
        setVal->SetNextValue(in.set_val().next_value());
    }
    if (in.has_data_type()) {
        NScheme::TTypeInfo typeInfo;
        TString typeMod;
        if (!ExtractColumnTypeInfo(typeInfo, typeMod, in.data_type(), status, error)) {
            return false;
        }

        switch (typeInfo.GetTypeId()) {
            case NScheme::NTypeIds::Int16:
            case NScheme::NTypeIds::Int32:
            case NScheme::NTypeIds::Int64: {
                out.SetDataType(NScheme::TypeName(typeInfo, typeMod));
                break;
            }
            case NScheme::NTypeIds::Pg: {
                switch (NPg::PgTypeIdFromTypeDesc(typeInfo.GetPgTypeDesc())) {
                    case INT2OID:
                    case INT4OID:
                    case INT8OID: {
                        out.SetDataType(NScheme::TypeName(typeInfo, typeMod));
                        break;
                    }
                    default: {
                        TString sequenceType = NPg::PgTypeNameFromTypeDesc(typeInfo.GetPgTypeDesc());
                        status = Ydb::StatusIds::BAD_REQUEST;
                        error = Sprintf(
                            "Invalid type name %s for sequence: %s", sequenceType.c_str(), out.GetName().data()
                        );
                        return false;
                    }
                }
                break;
            }
            default: {
                TString sequenceType = NScheme::TypeName(typeInfo.GetTypeId());
                status = Ydb::StatusIds::BAD_REQUEST;
                error = Sprintf(
                    "Invalid type name %s for sequence: %s", sequenceType.c_str(), out.GetName().data()
                );
                return false;
            }
        }
    }
    return true;
}

bool FillSysViewDescription(Ydb::Table::DescribeSystemViewResult& out, const NKikimrSchemeOp::TPathDescription& in,
    Ydb::StatusIds_StatusCode& status, TString& error)
{
    if (in.GetSelf().GetPathType() != NKikimrSchemeOp::EPathTypeSysView) {
        error = TStringBuilder() << "Unexpected path type: " << in.GetSelf().GetPathType();
        status = Ydb::StatusIds::SCHEME_ERROR;
        return false;
    }

    Ydb::Scheme::Entry* selfEntry = out.mutable_self();
    ConvertDirectoryEntry(in.GetSelf(), selfEntry, true);

    const auto sysViewType = in.GetSysViewDescription().GetType();
    out.set_sys_view_id(sysViewType);
    TString sysViewTypeName = NKikimrSysView::ESysViewType_IsValid(sysViewType)
        ? NKikimrSysView::ESysViewType_Name(static_cast<NKikimrSysView::ESysViewType>(sysViewType)).substr(1)
        : "UnknownType";
    NProtobufJson::ToSnakeCase(&sysViewTypeName);
    out.set_sys_view_name(std::move(sysViewTypeName));

    const auto& tableDescription = in.GetTable();
    try {
        FillColumnDescription(out, tableDescription);
    } catch (const std::exception& ex) {
        error = TStringBuilder() << "Unable to fill column description: " << ex.what();
        status = Ydb::StatusIds::INTERNAL_ERROR;
        return false;
    }

    out.mutable_primary_key()->CopyFrom(tableDescription.GetKeyColumnNames());
    FillAttributes(out, in);

    status = Ydb::StatusIds::SUCCESS;
    return true;
}

}  // namespace NKikimr
