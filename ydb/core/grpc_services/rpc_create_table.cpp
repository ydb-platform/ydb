#include "service_table.h"
#include <ydb/core/grpc_services/base/base.h>
#include "rpc_calls.h"
#include "rpc_table_expression_preparation.h"
#include "rpc_common/rpc_common.h"
#include "table_settings.h"

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <ydb/core/cms/console/configs_dispatcher.h>
#include <ydb/core/engine/mkql_proto.h>
#include <ydb/core/local_indexes/bloom/const.h>
#include <ydb/core/protos/console_config.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/min_max/misc/misc.h>
#include <ydb/core/ydb_convert/column_families.h>
#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/core/ydb_convert/table_profiles.h>
#include <ydb/core/ydb_convert/tiers.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::GRPC_PROXY

namespace NKikimr {
namespace NGRpcService {

using namespace NSchemeShard;
using namespace NActors;
using namespace NConsole;
using namespace Ydb;
using namespace Ydb::Table;

using TEvCreateTableRequest = TGrpcRequestOperationCall<Ydb::Table::CreateTableRequest,
    Ydb::Table::CreateTableResponse>;

template <bool WithExpressions>
class TCreateTableRPC : public TTableRpcBase<WithExpressions, TCreateTableRPC<WithExpressions>, TEvCreateTableRequest> {
    using TBase = TTableRpcBase<WithExpressions, TCreateTableRPC, TEvCreateTableRequest>;
    using TBase::Become;
    using TBase::CreateProposeTransaction;
    using TBase::GetProtoRequest;
    using TBase::Reply;
    using TBase::Request_;
    using TBase::WakeupTagGetConfig;

public:
    TCreateTableRPC(IRequestOpCtx* msg)
        : TBase(msg) {}

    void Bootstrap(const TActorContext &ctx) {
        TBase::Bootstrap(ctx);

        SendConfigRequest(ctx);
        ctx.Schedule(TDuration::Seconds(15), new TEvents::TEvWakeup(WakeupTagGetConfig));
        Become(&TCreateTableRPC::StateGetConfig);
    }

private:
    void StateGetConfig(TAutoPtr<IEventHandle>& ev) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvConfigsDispatcher::TEvGetConfigResponse, Handle);
            HFunc(TEvents::TEvUndelivered, Handle);
            HFunc(TEvents::TEvWakeup, HandleWakeup);
            default: TBase::StateFuncBase(ev);
        }
    }

    void StateWork(TAutoPtr<IEventHandle>& ev) {
        switch (ev->GetTypeRewrite()) {
            default: TBase::StateWork(ev);
        }
    }

    void Handle(TEvents::TEvUndelivered::TPtr &/*ev*/, const TActorContext &ctx)
    {
        YDB_LOG_CRIT_CTX(ctx, "TCreateTableRPC: cannot deliver config request to Configs Dispatcher (empty default profile is available only)");
        SendProposeRequest(ctx);
        Become(&TCreateTableRPC::StateWork);
    }

    void Handle(TEvConfigsDispatcher::TEvGetConfigResponse::TPtr &ev, const TActorContext &ctx) {
        auto &config = ev->Get()->Config->GetTableProfilesConfig();
        Profiles.Load(config);

        SendProposeRequest(ctx);
        Become(&TCreateTableRPC::StateWork);
    }

    void HandleWakeup(TEvents::TEvWakeup::TPtr &ev, const TActorContext &ctx) {
        switch (ev->Get()->Tag) {
            case WakeupTagGetConfig: {
                YDB_LOG_CRIT_CTX(ctx, "TCreateTableRPC: cannot get table profiles (timeout)");
                NYql::TIssues issues;
                issues.AddIssue(NYql::TIssue("Tables profiles config not available."));
                return Reply(StatusIds::UNAVAILABLE, issues, ctx);
            }
            default:
                TBase::HandleWakeup(ev, ctx);
        }
    }

    void SendConfigRequest(const TActorContext &ctx) {
        ui32 configKind = (ui32)NKikimrConsole::TConfigItem::TableProfilesConfigItem;
        ctx.Send(MakeConfigsDispatcherID(ctx.SelfID.NodeId()),
                 new TEvConfigsDispatcher::TEvGetConfigRequest(configKind),
                 IEventHandle::FlagTrackDelivery);
    }

    // Mutually exclusive settings
    void MEWarning(const TString& settingName) {
        Request_->RaiseIssue(
            NYql::TIssue(TStringBuilder() << "Table profile and " << settingName
                << " are set. They are mutually exclusive. Use either one of them.")
            .SetCode(NKikimrIssues::TIssuesIds::WARNING, NYql::TSeverityIds::S_WARNING)
        );
    }

    bool MakeCreateColumnTable(const Ydb::Table::CreateTableRequest& req, const TString& tableName,
                            NKikimrSchemeOp::TModifyScheme& schemaProto,
                            StatusIds::StatusCode& code, NYql::TIssues& issues) {
        if (req.tiers_size()) {
            code = StatusIds::BAD_REQUEST;
            issues.AddIssue(NYql::TIssue("TIER is not supported for column tables"));
            return false;
        }

        schemaProto.SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpCreateColumnTable);
        auto tableDesc = schemaProto.MutableCreateColumnTable();
        tableDesc->SetName(tableName);

        auto schema = tableDesc->MutableSchema();

        TString error;
        if (!FillColumnDescription(*tableDesc, req.columns(), code, error)) {
            issues.AddIssue(NYql::TIssue(error));
            return false;
        }

        schema->MutableKeyColumnNames()->CopyFrom(req.primary_key());

        auto& hashSharding = *tableDesc->MutableSharding()->MutableHashSharding();
        hashSharding.SetFunction(NKikimrSchemeOp::TColumnTableSharding::THashSharding::HASH_FUNCTION_MODULO_N);

        if (req.has_partitioning_settings()) {
            auto& partitioningSettings = req.partitioning_settings();
            hashSharding.MutableColumns()->CopyFrom(partitioningSettings.partition_by());
            if (partitioningSettings.min_partitions_count()) {
                tableDesc->SetColumnShardCount(partitioningSettings.min_partitions_count());
            }
        }

        if (req.has_ttl_settings()) {
            if (!FillTtlSettings(*tableDesc->MutableTtlSettings()->MutableEnabled(), req.ttl_settings(), code, error)) {
                issues.AddIssue(NYql::TIssue(error));
                return false;
            }
        }

        // Assign temporary IDs to columns so we can reference them in indexes.
        // Keep nextColId monotonic and collision-free even if explicit ids are non-monotonic.
        ui32 nextColId = 1;
        THashSet<ui32> usedColIds;
        THashMap<TString, ui32> colNameToId;
        for (auto& col : *schema->MutableColumns()) {
            if (col.HasId()) {
                if (!usedColIds.insert(col.GetId()).second) {
                    issues.AddIssue(NYql::TIssue(TStringBuilder() << "Duplicate column ID " << col.GetId() << " for column '" << col.GetName() << "'"));
                    code = StatusIds::BAD_REQUEST;
                    return false;
                }
                nextColId = Max(nextColId, col.GetId() + 1);
                continue;
            }

            while (usedColIds.contains(nextColId)) {
                ++nextColId;
            }

            col.SetId(nextColId);
            usedColIds.insert(nextColId);
            ++nextColId;
        }

        for (const auto& col : schema->GetColumns()) {
            colNameToId[col.GetName()] = col.GetId();
        }
        schema->SetNextColumnId(nextColId);

        // Validate index names: check for empty and duplicate names
        THashSet<TString> indexNames;
        for (const auto& index : req.indexes()) {
            if (index.name().empty()) {
                issues.AddIssue(NYql::TIssue("Index name cannot be empty"));
                code = StatusIds::BAD_REQUEST;
                return false;
            }
            if (!indexNames.insert(index.name()).second) {
                issues.AddIssue(NYql::TIssue(TStringBuilder() << "Duplicate index name: " << index.name()));
                code = StatusIds::BAD_REQUEST;
                return false;
            }
        }

        ui32 nextIndexId = 1;
        for (const auto& index : req.indexes()) {
            auto* olapIndex = schema->AddIndexes();
            olapIndex->SetId(nextIndexId++);
            olapIndex->SetName(index.name());
            switch (index.type_case()) {
                case Ydb::Table::TableIndex::kLocalBloomFilterIndex: {
                    if (!AppData()->FeatureFlags.GetEnableLocalBloomFilterIndex() ||
                        !AppData()->FeatureFlags.GetEnableLocalIndexAsSchemeObject()) {
                        issues.AddIssue(NYql::TIssue("Local bloom filter index is not enabled"));
                        code = StatusIds::BAD_REQUEST;
                        return false;
                    }
                    olapIndex->SetClassName("BLOOM_FILTER");
                    auto* bloom = olapIndex->MutableBloomFilter();
                    if (index.local_bloom_filter_index().has_false_positive_probability()) {
                        const double fpp = index.local_bloom_filter_index().false_positive_probability();
                        if (auto c = NKikimr::NLocalIndex::NBloom::TConstants::ValidateParams(fpp, NKikimr::NLocalIndex::NBloom::NDefaults::NGrammSize);
                            c.IsFail())
                        {
                            issues.AddIssue(NYql::TIssue(TStringBuilder() << "Invalid bloom filter index '" << index.name() << "' parameters: " << c.GetErrorMessage()));
                            code = StatusIds::BAD_REQUEST;
                            return false;
                        }
                        bloom->SetFalsePositiveProbability(fpp);
                    }
                    if (index.index_columns().size() != 1) {
                        issues.AddIssue(NYql::TIssue("Bloom filter index supports exactly one column"));
                        code = StatusIds::BAD_REQUEST;
                        return false;
                    }
                    {
                        auto it = colNameToId.find(index.index_columns(0));
                        if (it == colNameToId.end()) {
                            issues.AddIssue(NYql::TIssue(TStringBuilder() << "Unknown column '" << index.index_columns(0) << "' in index '" << index.name() << "'"));
                            code = StatusIds::BAD_REQUEST;
                            return false;
                        }
                        bloom->AddColumnIds(it->second);
                    }
                    break;
                }
                case Ydb::Table::TableIndex::kLocalBloomNgramFilterIndex: {
                    if (!AppData()->FeatureFlags.GetEnableLocalBloomNgramFilterIndex() ||
                        !AppData()->FeatureFlags.GetEnableLocalIndexAsSchemeObject()) {
                        issues.AddIssue(NYql::TIssue("Local bloom ngram filter index is not enabled"));
                        code = StatusIds::BAD_REQUEST;
                        return false;
                    }
                    olapIndex->SetClassName("BLOOM_NGRAMM_FILTER");
                    auto* ngram = olapIndex->MutableBloomNGrammFilter();
                    const auto& idxProto = index.local_bloom_ngram_filter_index();

                    using namespace NKikimr::NLocalIndex::NBloom;
                    TRequestSettings request;
                    if (idxProto.has_false_positive_probability()) {
                        request.FalsePositiveProbability = idxProto.false_positive_probability();
                    }
                    if (idxProto.ngram_size()) {
                        request.NGrammSize = idxProto.ngram_size();
                    }
                    if (idxProto.has_case_sensitive()) {
                        request.CaseSensitive = idxProto.case_sensitive();
                    }
                    if (auto c = TConstants::ValidateParams(
                            request.ResolvedFalsePositiveProbability(),
                            request.ResolvedNGrammSize());
                        c.IsFail())
                    {
                        issues.AddIssue(NYql::TIssue(TStringBuilder() << "Invalid bloom ngram filter index '" << index.name() << "' parameters: " << c.GetErrorMessage()));
                        code = StatusIds::BAD_REQUEST;
                        return false;
                    }
                    request.SerializeToProtoFilterRaw(*ngram);

                    if (index.index_columns().size() != 1) {
                        issues.AddIssue(NYql::TIssue("Bloom NGram filter index supports exactly one column"));
                        code = StatusIds::BAD_REQUEST;
                        return false;
                    }
                    {
                        auto it = colNameToId.find(index.index_columns(0));
                        if (it == colNameToId.end()) {
                            issues.AddIssue(NYql::TIssue(TStringBuilder() << "Unknown column '" << index.index_columns(0) << "' in index '" << index.name() << "'"));
                            code = StatusIds::BAD_REQUEST;
                            return false;
                        }
                        ngram->SetColumnId(it->second);
                    }
                    break;
                }
                case Ydb::Table::TableIndex::kLocalMinMaxIndex: {
                    if (!AppData()->FeatureFlags.GetEnableLocalMinMaxIndex()) {
                        YDB_LOG_ERROR(NKikimr::NOlap::NIndexes::NMinMax::FeatureFlagDisabledErrorMessage);
                        issues.AddIssue(NYql::TIssue(NKikimr::NOlap::NIndexes::NMinMax::FeatureFlagDisabledErrorMessage));
                        code = StatusIds::BAD_REQUEST;
                        return false;
                    }

                    if (!AppData()->FeatureFlags.GetEnableLocalIndexAsSchemeObject()) {
                        YDB_LOG_ERROR(NKikimr::NOlap::NIndexes::NMinMax::SchemeObjectFeatureFlagDisabledErrorMessage);
                        issues.AddIssue(NYql::TIssue(NKikimr::NOlap::NIndexes::NMinMax::SchemeObjectFeatureFlagDisabledErrorMessage));
                        code = StatusIds::BAD_REQUEST;
                        return false;
                    }

                    olapIndex->SetClassName(NKikimr::NOlap::NIndexes::NMinMax::kMinMaxClassName);
                    auto* min_max = olapIndex->MutableMinMaxIndex();
                    if (index.index_columns().size() != 1) {
                        YDB_LOG_ERROR(NKikimr::NOlap::NIndexes::NMinMax::IncorrectIndexColumnsErrorMessage(index.index_columns()));
                        issues.AddIssue(NYql::TIssue(NKikimr::NOlap::NIndexes::NMinMax::IncorrectIndexColumnsErrorMessage(index.index_columns())));
                        code = StatusIds::BAD_REQUEST;
                        return false;
                    }
                    const NKikimrSchemeOp::TOlapColumnDescription* columnDesc = nullptr;

                    for (auto& column: schema->GetColumns()) {
                        if (column.GetName() == index.index_columns(0)){
                            columnDesc = &column;
                            break;
                        }
                    }

                    if (!columnDesc) {
                        TVector<TString> tableColumnNames;
                        for (const auto& col: schema->GetColumns()) {
                            tableColumnNames.push_back(col.GetName());
                        }
                        YDB_LOG_ERROR(NKikimr::NOlap::NIndexes::NMinMax::UnknownIndexColumnNameErrorMessage(index.index_columns(0), tableColumnNames));
                        issues.AddIssue(NYql::TIssue(NKikimr::NOlap::NIndexes::NMinMax::UnknownIndexColumnNameErrorMessage(index.index_columns(0), tableColumnNames)));
                        code = StatusIds::BAD_REQUEST;
                        return false;
                    }

                    auto it = colNameToId.find(index.index_columns(0));
                    min_max->SetColumnId(it->second);
                    NKikimr::NOlap::NIndexes::NMinMax::SetAppropriateStoregeIdAndInheritPortionStorageBasedOnType(*olapIndex, columnDesc->GetType());
                    break;
                }
                case Ydb::Table::TableIndex::TYPE_NOT_SET:
                case Ydb::Table::TableIndex::kGlobalIndex:
                case Ydb::Table::TableIndex::kGlobalAsyncIndex:
                case Ydb::Table::TableIndex::kGlobalUniqueIndex:
                case Ydb::Table::TableIndex::kGlobalVectorKmeansTreeIndex:
                case Ydb::Table::TableIndex::kGlobalHnswIndex:
                case Ydb::Table::TableIndex::kGlobalFulltextPlainIndex:
                case Ydb::Table::TableIndex::kGlobalFulltextRelevanceIndex:
                case Ydb::Table::TableIndex::kGlobalJsonIndex:
                    issues.AddIssue(NYql::TIssue("This index is not supported for column tables"));
                    code = StatusIds::BAD_REQUEST;
                    return false;
            }
        }

        for (const auto& stat : req.statistics()) {
            FillMultiColumnStatistics(*tableDesc->AddMultiColumnStatistics(), stat);
        }

        return true;
    }

    void SendProposeRequest(const TActorContext &ctx) {
        const auto* req = GetProtoRequest();
        Ydb::Table::CreateTableRequest requestWithNormalizedPaths;
        if (req->has_ttl_settings() && req->ttl_settings().has_tiered_ttl()) {
            requestWithNormalizedPaths.CopyFrom(*req);
            NormalizeTtlStoragePaths(*requestWithNormalizedPaths.mutable_ttl_settings(), *Request_);
            req = &requestWithNormalizedPaths;
        }

        std::pair<TString, TString> pathPair;
        try {
            pathPair = SplitPath(Request_->GetDatabaseName(), Request_->NormalizePath(req->path()));
        } catch (const std::exception& ex) {
            Request_->RaiseIssue(NYql::ExceptionToIssue(ex));
            return Reply(StatusIds::BAD_REQUEST, ctx);
        }

        const auto& workingDir = pathPair.first;
        const auto& name = pathPair.second;
        if (!req->columnsSize()) {
            auto issue = NYql::TIssue("At least one column shoult be in table");
            Request_->RaiseIssue(issue);
            return Reply(StatusIds::BAD_REQUEST, ctx);
        }

        if (!req->primary_keySize()) {
            auto issue = NYql::TIssue("At least one primary key should be specified");
            Request_->RaiseIssue(issue);
            return Reply(StatusIds::BAD_REQUEST, ctx);
        }

        std::unique_ptr<TEvTxUserProxy::TEvProposeTransaction> proposeRequest = CreateProposeTransaction();
        NKikimrTxUserProxy::TEvProposeTransaction& record = proposeRequest->Record;
        NKikimrSchemeOp::TModifyScheme* modifyScheme = record.MutableTransaction()->MutableModifyScheme();
        modifyScheme->SetWorkingDir(workingDir);

        if (req->store_type() == Ydb::Table::StoreType::STORE_TYPE_COLUMN) {
            StatusIds::StatusCode code = StatusIds::SUCCESS;
            NYql::TIssues issues;
            if (MakeCreateColumnTable(*req, name, *modifyScheme, code, issues)) {
                ctx.Send(MakeTxProxyID(), proposeRequest.release());
            } else {
                Reply(code, issues, ctx);
            }
            return;
        }

        StatusIds::StatusCode code = StatusIds::SUCCESS;
        TString error;

        bool hasSerial = false;
        for (const auto& column : req->columns()) {
            switch (column.default_value_case()) {
                case Ydb::Table::ColumnMeta::kFromSequence: {
                    auto* seqDesc = modifyScheme->MutableCreateIndexedTable()->MutableSequenceDescription()->Add();
                    if (!FillSequenceDescription(*seqDesc, column.from_sequence(), code, error)) {
                        NYql::TIssues issues;
                        issues.AddIssue(NYql::TIssue(error));
                        return Reply(code, issues, ctx);
                    }
                    hasSerial = true;
                    break;
                }
                default: break;
            }
        }

        NKikimrSchemeOp::TTableDescription* tableDesc = nullptr;
        if (req->indexesSize() || hasSerial) {
            modifyScheme->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpCreateIndexedTable);
            tableDesc = modifyScheme->MutableCreateIndexedTable()->MutableTableDescription();
        } else {
            modifyScheme->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpCreateTable);
            tableDesc = modifyScheme->MutableCreateTable();
        }

        tableDesc->SetName(name);

        const bool filled = WithExpressions
            ? FillColumnsForExpressionValidation(*tableDesc, req->columns(), code, error)
            : FillColumnDescription(*tableDesc, req->columns(), code, error);
        if (!filled) {
            NYql::TIssues issues;
            issues.AddIssue(NYql::TIssue(error));
            return Reply(code, issues, ctx);
        }

        tableDesc->MutableKeyColumnNames()->CopyFrom(req->primary_key());

        if (!FillIndexDescription(*modifyScheme->MutableCreateIndexedTable(), *req, AppData()->FeatureFlags.GetEnableCompactFulltextIndex(), code, error)) {
            NYql::TIssues issues;
            issues.AddIssue(NYql::TIssue(error));
            return Reply(code, issues, ctx);
        }

        for (const auto& stat : req->statistics()) {
            FillMultiColumnStatistics(*tableDesc->AddMultiColumnStatistics(), stat);
        }

        bool tableProfileSet = false;
        if (req->has_profile()) {
            const auto& profile = req->profile();
            tableProfileSet = profile.preset_name() || profile.has_compaction_policy() || profile.has_execution_policy()
                || profile.has_partitioning_policy() || profile.has_storage_policy() || profile.has_replication_policy()
                || profile.has_caching_policy();
        }

        if (!Profiles.ApplyTableProfile(req->profile(), *tableDesc, code, error)) {
            NYql::TIssues issues;
            issues.AddIssue(NYql::TIssue(error));
            return Reply(code, issues, ctx);
        }

        if (!ApplyCreateTableTierSettings(*req, tableDesc->MutablePartitionConfig(), &code, &error)) {
            NYql::TIssues issues;
            issues.AddIssue(NYql::TIssue(error));
            return Reply(code, issues, ctx);
        }

        TColumnFamilyManager families(tableDesc->MutablePartitionConfig());

        // Apply storage settings to the default column family
        if (req->has_storage_settings()) {
            if (tableProfileSet) {
                MEWarning("StorageSettings");
            }
            if (!families.ApplyStorageSettings(req->storage_settings(), &code, &error)) {
                NYql::TIssues issues;
                issues.AddIssue(NYql::TIssue(error));
                return Reply(code, issues, ctx);
            }
        }

        if (tableProfileSet && req->column_familiesSize()) {
            MEWarning("ColumnFamilies");
        }
        for (const auto& familySettings : req->column_families()) {
            if (!families.ApplyFamilySettings(familySettings, &code, &error)) {
                NYql::TIssues issues;
                issues.AddIssue(NYql::TIssue(error));
                return Reply(code, issues, ctx);
            }
        }

        // Attributes
        for (auto [key, value] : req->attributes()) {
            auto& attr = *modifyScheme->MutableAlterUserAttributes()->AddUserAttributes();
            attr.SetKey(key);
            attr.SetValue(value);
        }

        TList<TString> warnings;
        if (!FillCreateTableSettingsDesc(*tableDesc, *req, Profiles, code, error, warnings)) {
            NYql::TIssues issues;
            issues.AddIssue(NYql::TIssue(error));
            return Reply(code, issues, ctx);
        }
        for (const auto& warning : warnings) {
            Request_->RaiseIssue(
                NYql::TIssue(warning)
                .SetCode(NKikimrIssues::TIssuesIds::WARNING, NYql::TSeverityIds::S_WARNING)
            );
        }

        if constexpr (WithExpressions) {
            this->PrepareTableExpressions(std::move(proposeRequest), ctx);
        } else {
            ctx.Send(MakeTxProxyID(), proposeRequest.release());
        }
    }

private:
    TTableProfiles Profiles;
};

template<>
IActor* TEvCreateTableRequest::CreateRpcActor(NKikimr::NGRpcService::IRequestOpCtx* msg) {
    const auto* req = GetProtoRequest(msg);
    if (req->store_type() != Ydb::Table::StoreType::STORE_TYPE_COLUMN && HasColumnExpressions(req->columns())) {
        return new TCreateTableRPC<true>(msg);
    }
    return new TCreateTableRPC<false>(msg);
}

void DoCreateTableRequest(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(TEvCreateTableRequest::CreateRpcActor(p.release()));
}

} // namespace NGRpcService
} // namespace NKikimr
