#include "kqp_metadata_loader.h"

#include "actors/kqp_ic_gateway_actors.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/external_sources/external_source_factory.h>
#include <ydb/core/kqp/federated_query/actors/kqp_federated_query_actors.h>
#include <ydb/core/kqp/gateway/utils/scheme_helpers.h>
#include <ydb/core/kqp/tracing/kqp_query_rendering.h>
#include <ydb/core/kqp/tracing/kqp_trace_flow.h>
#include <ydb/core/kqp/tracing/kqp_trace_future.h>
#include <ydb/core/statistics/events.h>
#include <ydb/core/statistics/service/service.h>
#include <ydb/core/sys_view/common/resolver.h>

#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <yql/essentials/utils/signals/utils.h>
#include <yql/essentials/providers/common/provider/yql_provider_names.h>

#include <ydb/library/yql/providers/common/token_accessor/client/factory.h>

#include <algorithm>
#include <memory>
#include <type_traits>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_GATEWAY

namespace NKikimr::NKqp {

namespace {

using TNavigate = NSchemeCache::TSchemeCacheNavigate;
using TTableMetadataResult = NYql::IKikimrGateway::TTableMetadataResult;
using TLoadTableMetadataSettings = NYql::IKikimrGateway::TLoadTableMetadataSettings;
using TGenericResult = NYql::IKikimrGateway::TGenericResult;
using namespace NYql::NCommon;
using namespace NThreading;
using TIssuesIds = NYql::TIssuesIds;


struct NavigateEntryResult {
    TNavigate::TEntry Entry;
    TString Path;
    std::optional<TString> QueryName;
};

NavigateEntryResult CreateNavigateEntry(const TString& path,
    const NYql::IKikimrGateway::TLoadTableMetadataSettings& settings, TKqpTempTablesState::TConstPtr tempTablesState = nullptr) {
    TNavigate::TEntry entry;
    TString currentPath = path;
    std::optional<TString> queryName = std::nullopt;
    if (tempTablesState) {
        auto tempTablesInfoIt = tempTablesState->FindInfo(currentPath, false);
        if (tempTablesInfoIt != tempTablesState->TempTables.end()) {
            queryName = currentPath;
            currentPath = GetTempTablePath(tempTablesState->Database, tempTablesState->TempDirName, tempTablesInfoIt->first);
        }
    }
    entry.Path = SplitPath(currentPath);
    entry.Operation = settings.AllowTopicsIo ? NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown : NSchemeCache::TSchemeCacheNavigate::EOp::OpTable;
    entry.SyncVersion = true;
    entry.ShowPrivatePath = settings.WithPrivateTables_;
    return {entry, currentPath, queryName};
}

NavigateEntryResult CreateNavigateEntry(const std::pair<TIndexId, TString>& pair,
        const NYql::IKikimrGateway::TLoadTableMetadataSettings& settings, TKqpTempTablesState::TConstPtr tempTablesState = nullptr) {
    Y_UNUSED(tempTablesState);

    TNavigate::TEntry entry;

    // TODO: Right now scheme cache use TTableId for index
    // scheme cache api should be changed to use TIndexId to navigate index
    entry.TableId = TTableId(pair.first.PathId.OwnerId, pair.first.PathId.LocalPathId, pair.first.SchemaVersion);

    entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByTableId;
    entry.Operation = NSchemeCache::TSchemeCacheNavigate::EOp::OpList;
    entry.SyncVersion = true;
    entry.ShowPrivatePath = settings.WithPrivateTables_;
    return {std::move(entry), pair.second, std::nullopt};
}

std::optional<NavigateEntryResult> CreateNavigateExternalEntry(const TString& path, bool externalDataSource) {
    TNavigate::TEntry entry;
    entry.Path = SplitPath(path);
    entry.Operation = NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown;
    if (externalDataSource) {
        entry.Kind = NSchemeCache::TSchemeCacheNavigate::EKind::KindExternalDataSource;
    }
    entry.SyncVersion = true;
    return {{entry, path, std::nullopt}};
}

std::optional<NavigateEntryResult> CreateNavigateExternalEntry(const std::pair<TIndexId, TString>& pair, bool externalDataSource) {
    Y_UNUSED(pair, externalDataSource);
    return {};
}

ui64 GetExpectedVersion(const std::pair<TIndexId, TString>& pathId) {
    return pathId.first.SchemaVersion;
}

ui64 GetExpectedVersion(const TString&) {
    return 0;
}

template<typename TRequest, typename TResponse, typename TResult, typename TTraceStatus>
TFuture<TResult> SendActorRequest(TActorSystem* actorSystem, const TActorId& actorId, TRequest* request,
    std::function<void(TPromise<TResult>, TResponse&&, const NWilson::TTraceId&)> callback,
    const NWilson::TTraceId& traceId, EMetadataTraceOperation operation, const TString& table,
    const char* purpose, TTraceStatus traceStatus,
    NWilson::TTraceId* emittedSpan = nullptr, const NWilson::TTraceId& followsFrom = {})
{
    auto promise = NewPromise<TResult>();
    auto span = MakeMetadataTraceSpan(traceId, actorSystem, operation, table, purpose);
    auto requestTraceId = span.GetTraceId();
    if (emittedSpan) {
        *emittedSpan = NWilson::TTraceId(requestTraceId);
    }
    LinkFollowsFrom(span, followsFrom);
    // Release the consumer only after recording completion, including when
    // the request finishes before its consumer attaches a callback.
    auto future = TraceFuture(promise.GetFuture(), std::move(span),
        [traceStatus = std::move(traceStatus)](NWilson::TSpan& span, const TResult* result) {
            EndQueryTraceSpan(span, result ? traceStatus(*result) : Ydb::StatusIds::GENERIC_ERROR);
        });
    IActor* requestHandler = new TActorRequestHandler<TRequest, TResponse, TResult>(
        actorId, request, promise,
        [callback = std::move(callback), parent = NWilson::TTraceId(requestTraceId)](TPromise<TResult> promise, TResponse&& response) {
            callback(std::move(promise), std::move(response), parent);
        }, std::move(requestTraceId));
    actorSystem->Register(requestHandler, TMailboxType::HTSwap, actorSystem->AppData<TAppData>()->UserPoolId);
    return future;
}


template<typename TIndexProto>
void IndexProtoToMetadata(const TIndexProto& indexes, NYql::TKikimrTableMetadataPtr tableMeta) {
    for (const NKikimrSchemeOp::TIndexDescription& index : indexes) {
        const auto indexState = index.GetState();

        // Recovered without metadata: unusable, can only be dropped
        if (indexState == NKikimrSchemeOp::EIndexState::EIndexStateInvalid) {
            tableMeta->InvalidIndexes.push_back(index.GetName());
            continue;
        }

        // Skip index if the state is NotReady - index just has been created but mark as not
        // ready to use.
        if (indexState == NKikimrSchemeOp::EIndexState::EIndexStateNotReady) {
            continue;
        }

        tableMeta->Indexes.emplace_back(NYql::TIndexDescription(index));
    }
}

// Convert multi-column statistics (stored inline in the row TTableDescription and in the
// column table schema, both as NKikimrSchemeOp::TMultiColumnStatisticsDescription) into
// NYql::TMultiColumnStatisticsDescription entries of the table metadata.
template<typename TMultiColumnStatisticsProto>
void MultiColumnStatisticsProtoToMetadata(const TMultiColumnStatisticsProto& statistics, NYql::TKikimrTableMetadataPtr tableMeta) {
    for (const NKikimrSchemeOp::TMultiColumnStatisticsDescription& stat : statistics) {
        tableMeta->MultiColumnStatistics.emplace_back(NYql::TMultiColumnStatisticsDescription(stat));
    }
}

// Convert OLAP (column table) local indexes, stored in the column table schema as
// NKikimrSchemeOp::TOlapIndexDescription, into NYql::TIndexDescription entries of the
// table metadata. This is what makes local CS indexes (bloom / bloom-ngram / min-max)
// visible in TKikimrTableMetadata::Indexes so that ALTER INDEX can find them.
void OlapIndexProtoToMetadata(
    const google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TOlapIndexDescription>& indexes,
    const std::map<ui32, TString, std::less<ui32>>& columnNameById,
    NYql::TKikimrTableMetadataPtr tableMeta)
{
    auto resolveColumns = [&](const auto& columnIds) {
        TVector<TString> names;
        for (const ui32 columnId : columnIds) {
            auto it = columnNameById.find(columnId);
            if (it != columnNameById.end()) {
                names.push_back(it->second);
            }
        }
        return names;
    };

    for (const auto& index : indexes) {
        NYql::TIndexDescription::EType type;
        NYql::TIndexDescription::TSpecializedIndexDescription specialized;
        TVector<TString> keyColumns;

        switch (index.GetImplementationCase()) {
            case NKikimrSchemeOp::TOlapIndexDescription::kBloomFilter: {
                type = NYql::TIndexDescription::EType::LocalBloomFilter;
                const auto& bloom = index.GetBloomFilter();
                NYql::TIndexDescription::TLocalBloomFilterDescription desc;
                if (bloom.HasFalsePositiveProbability()) {
                    desc.FalsePositiveProbability = bloom.GetFalsePositiveProbability();
                }
                specialized = desc;
                keyColumns = resolveColumns(bloom.GetColumnIds());
                break;
            }
            case NKikimrSchemeOp::TOlapIndexDescription::kBloomNGrammFilter: {
                type = NYql::TIndexDescription::EType::LocalBloomNgramFilter;
                const auto& ngram = index.GetBloomNGrammFilter();
                NYql::TIndexDescription::TLocalBloomNgramFilterDescription desc;
                if (ngram.HasNGrammSize()) {
                    desc.NgramSize = ngram.GetNGrammSize();
                }
                if (ngram.HasCaseSensitive()) {
                    desc.CaseSensitive = ngram.GetCaseSensitive();
                }
                if (ngram.HasFalsePositiveProbability()) {
                    desc.FalsePositiveProbability = ngram.GetFalsePositiveProbability();
                }
                specialized = desc;
                if (ngram.HasColumnId()) {
                    keyColumns = resolveColumns(std::initializer_list<ui32>{ngram.GetColumnId()});
                }
                break;
            }
            case NKikimrSchemeOp::TOlapIndexDescription::kMinMaxIndex: {
                type = NYql::TIndexDescription::EType::LocalMinMax;
                if (index.GetMinMaxIndex().HasColumnId()) {
                    keyColumns = resolveColumns(std::initializer_list<ui32>{index.GetMinMaxIndex().GetColumnId()});
                }
                break;
            }
            default:
                // CountMinSketch and other implementations are not represented in
                // TKikimrTableMetadata::Indexes; skip them.
                continue;
        }

        tableMeta->Indexes.emplace_back(NYql::TIndexDescription(
            index.GetName(),
            keyColumns,
            /* dataColumns */ TVector<TString>{},
            type,
            NYql::TIndexDescription::EIndexState::Ready,
            tableMeta->SchemaVersion,
            tableMeta->PathId.TableId(),
            tableMeta->PathId.OwnerId(),
            specialized));
    }
}

template<typename TIndexProto>
void CheckWritesAreDisabled(const TIndexProto& indexes, NYql::TKikimrTableMetadataPtr tableMeta) {
    TStringBuilder disableReason;
    for (const NKikimrSchemeOp::TIndexDescription& index : indexes) {
        if (index.GetType() == NKikimrSchemeOp::EIndexType::EIndexTypeGlobalUnique &&
            index.GetState() != NKikimrSchemeOp::EIndexState::EIndexStateReady) {
            if (disableReason) {
                disableReason << ", ";
            }
            disableReason << "Unique index " << index.GetName() << " is under construction";
        }
    }

    if (disableReason) {
        if (tableMeta->WritesToTableAreDisabled) {
            disableReason << ", " << tableMeta->DisableWritesReason;
        }
        tableMeta->WritesToTableAreDisabled = true;
        tableMeta->DisableWritesReason = disableReason;
    }
}

TString GetTypeName(const NScheme::TTypeInfoMod& typeInfoMod) {
    return NScheme::TypeName(typeInfoMod.TypeInfo, typeInfoMod.TypeMod);
}

TTableMetadataResult GetTableMetadataResult(const NSchemeCache::TSchemeCacheNavigate::TEntry& entry,
    const TString& cluster, const TString& tableName, std::optional<TString> queryName,
    bool enableOnlineAddUniqueIndex = false) {
    using EKind = NSchemeCache::TSchemeCacheNavigate::EKind;

    TTableMetadataResult result;
    result.SetSuccess();
    result.Metadata = new NYql::TKikimrTableMetadata(cluster, tableName);
    auto tableMeta = result.Metadata;
    tableMeta->DoesExist = true;
    tableMeta->PathId = NYql::TKikimrPathId(entry.TableId.PathId.OwnerId, entry.TableId.PathId.LocalPathId);
    tableMeta->SysView = entry.TableId.SysViewInfo;
    tableMeta->SchemaVersion = entry.TableId.SchemaVersion;

    if (!tableMeta->SysView.empty()) {
        if (entry.Kind == EKind::KindColumnTable) {
            // NOTE: OLAP sys views for stats are themselves represented by OLAP tables
            tableMeta->Kind = NYql::EKikimrTableKind::Olap;
        } else {
            tableMeta->Kind = NYql::EKikimrTableKind::SysView;
        }
    } else {
        switch (entry.Kind) {
            case EKind::KindTable:
                tableMeta->Kind = NYql::EKikimrTableKind::Datashard;
                tableMeta->TableType = NYql::ETableType::Table;
                tableMeta->StoreType = NYql::EStoreType::Row;
                break;

            case EKind::KindColumnTable:
                tableMeta->Kind = NYql::EKikimrTableKind::Olap;
                tableMeta->TableType = NYql::ETableType::Table;
                tableMeta->StoreType = NYql::EStoreType::Column;
                break;

            default:
                YQL_ENSURE(false, "Unexpected entry kind: " << (ui32)entry.Kind);
                break;
        }
    }

    tableMeta->IsIndexImplTable = (entry.TableKind != NSchemeCache::ETableKind::KindRegularTable);

    tableMeta->Attributes = entry.Attributes;

    if (queryName) {
        tableMeta->Temporary = true;
        tableMeta->QueryName = queryName;
    }

    THashMap<TString, NYql::TKikimrPathId> sequences;

    for (const auto& sequenceDesc : entry.Sequences) {
        sequences[sequenceDesc.GetName()] =
            NYql::TKikimrPathId(sequenceDesc.GetPathId().GetOwnerId(), sequenceDesc.GetPathId().GetLocalId());
    }

    std::map<ui32, TString, std::less<ui32>> keyColumns;
    std::map<ui32, TString, std::less<ui32>> columnOrder;
    for (auto& pair : entry.Columns) {
        const auto& columnDesc = pair.second;
        auto notNull = entry.NotNullColumns.contains(columnDesc.Name);
        const TString typeName = GetTypeName(NScheme::TTypeInfoMod{columnDesc.PType, columnDesc.PTypeMod});
        auto defaultKind = NKikimrKqp::TKqpColumnMetadataProto::DEFAULT_KIND_UNSPECIFIED;
        NYql::TKikimrPathId defaultFromSequencePathId = {};

        if (columnDesc.IsDefaultFromSequence()) {
            defaultKind = NKikimrKqp::TKqpColumnMetadataProto::DEFAULT_KIND_SEQUENCE;
            auto sequenceIt = sequences.find(columnDesc.DefaultFromSequence);
            YQL_ENSURE(sequenceIt != sequences.end());
            defaultFromSequencePathId = sequenceIt->second;
        } else if (columnDesc.IsDefaultFromLiteral()) {
            defaultKind = NKikimrKqp::TKqpColumnMetadataProto::DEFAULT_KIND_LITERAL;
        } else if (columnDesc.IsDefaultFromExpression()) {
            defaultKind = NKikimrKqp::TKqpColumnMetadataProto::DEFAULT_KIND_EXPRESSION;
        }

        auto emplaceResult = tableMeta->Columns.emplace(
            columnDesc.Name,
            NYql::TKikimrColumnMetadata(
                columnDesc.Name,
                columnDesc.Id,
                typeName,
                notNull,
                columnDesc.PType,
                columnDesc.PTypeMod,
                columnDesc.DefaultFromSequence,
                defaultFromSequencePathId,
                defaultKind,
                columnDesc.DefaultFromLiteral,
                columnDesc.IsBuildInProgress,
                columnDesc.SetNotNullInProgress
            )
        );
        if (columnDesc.IsDefaultFromExpression()) {
            auto& columnMeta = emplaceResult.first->second;
            columnMeta.DefaultExpression.ConstructInPlace();
            columnMeta.DefaultExpression->ExprText = columnDesc.DefaultExpression->ExprText;
            columnMeta.DefaultExpression->ExprTextVersion = columnDesc.DefaultExpression->ExprTextVersion;
            columnMeta.DefaultExpression->Stored = columnDesc.DefaultExpression->Stored;
            columnMeta.DefaultExpression->Writable = columnDesc.DefaultExpression->Writable;
            columnMeta.DefaultExpression->Dependencies.assign(
                columnDesc.DefaultExpression->Dependencies.begin(), columnDesc.DefaultExpression->Dependencies.end());
        }
        if (columnDesc.KeyOrder >= 0) {
            keyColumns[columnDesc.KeyOrder] = columnDesc.Name;
        }
        columnOrder[columnDesc.Id] = columnDesc.Name;
    }

    tableMeta->KeyColumnNames.reserve(keyColumns.size());
    for (const auto& pair : keyColumns) {
        tableMeta->KeyColumnNames.push_back(pair.second);
    }

    tableMeta->ColumnOrder.reserve(columnOrder.size());
    for (const auto& [_, column] : columnOrder) {
        tableMeta->ColumnOrder.push_back(column);
    }

    if (entry.ColumnTableInfo) {
        for (const auto& column: entry.ColumnTableInfo->Description.GetSharding().GetHashSharding().GetColumns()) {
            tableMeta->PartitionedByColumns.push_back(column);
        }

        // Local CS indexes live in the column table schema, not in entry.Indexes.
        const auto& description = entry.ColumnTableInfo->Description;
        if (description.HasSchema()) {
            OlapIndexProtoToMetadata(description.GetSchema().GetIndexes(), columnOrder, tableMeta);
        }
        MultiColumnStatisticsProtoToMetadata(description.GetMultiColumnStatistics(), tableMeta);
    }

    IndexProtoToMetadata(entry.Indexes, tableMeta);
    MultiColumnStatisticsProtoToMetadata(entry.MultiColumnStatistics, tableMeta);

    // The lost index may have been unique
    if (!tableMeta->InvalidIndexes.empty()) {
        tableMeta->WritesToTableAreDisabled = true;
        tableMeta->DisableWritesReason = TStringBuilder() << "Index " << JoinSeq(", ", tableMeta->InvalidIndexes)
            << " is invalid, drop it to enable writes";
    }

    // Check if we have unique indexes that are not built
    if (!enableOnlineAddUniqueIndex) {
        CheckWritesAreDisabled(entry.Indexes, tableMeta);
    }

    return result;
}

TTableMetadataResult GetExternalTableMetadataResult(const NSchemeCache::TSchemeCacheNavigate::TEntry& entry,
        const TString& cluster, const TString& tableName) {
    const auto& description = entry.ExternalTableInfo->Description;
    TTableMetadataResult result;
    result.SetSuccess();
    result.Metadata = new NYql::TKikimrTableMetadata(cluster, tableName);
    auto tableMeta = result.Metadata;
    tableMeta->DoesExist = true;
    tableMeta->PathId = NYql::TKikimrPathId(description.GetPathId().GetOwnerId(), description.GetPathId().GetLocalId());
    tableMeta->SchemaVersion = description.GetVersion();
    tableMeta->Kind = NYql::EKikimrTableKind::External;
    tableMeta->TableType = NYql::ETableType::ExternalTable;

    tableMeta->Attributes = entry.Attributes;

    TMap<ui32, TString> columnOrder;
    for (auto& columnDesc : description.GetColumns()) {
        const auto typeInfoMod = NScheme::TypeInfoModFromProtoColumnType(columnDesc.GetTypeId(),
            columnDesc.HasTypeInfo() ? &columnDesc.GetTypeInfo() : nullptr);
        const TString typeName = GetTypeName(typeInfoMod);

        tableMeta->Columns.emplace(
            columnDesc.GetName(),
            NYql::TKikimrColumnMetadata(
                columnDesc.GetName(), columnDesc.GetId(), typeName, columnDesc.GetNotNull(), typeInfoMod.TypeInfo, typeInfoMod.TypeMod,
                columnDesc.GetDefaultFromSequence()
            )
        );
        columnOrder[columnDesc.GetId()] = columnDesc.GetName();
    }

    // ColumnOrder must cover every column, the same way it does for tables and
    // system views: reads of external tables are normally rewritten into reads
    // of the underlying source before type annotation, but SHOW CREATE EXTERNAL
    // TABLE reads reach it and rely on the order being filled in.
    tableMeta->ColumnOrder.reserve(columnOrder.size());
    for (const auto& columnName : std::views::values(columnOrder)) {
        tableMeta->ColumnOrder.push_back(columnName);
    }

    tableMeta->ExternalSource = NYql::TExternalTable::CreateFromDescription(description);
    return result;
}

TTableMetadataResult GetExternalDataSourceMetadataResult(const NSchemeCache::TSchemeCacheNavigate::TEntry& entry,
        const TString& cluster, const TString& mainCluster, const TString& tableName) {
    const auto& description = entry.ExternalDataSourceInfo->Description;
    TTableMetadataResult result;
    result.SetSuccess();
    result.Metadata = new NYql::TKikimrTableMetadata(cluster, tableName);
    auto tableMeta = result.Metadata;
    tableMeta->DoesExist = true;
    tableMeta->PathId = NYql::TKikimrPathId(description.GetPathId().GetOwnerId(), description.GetPathId().GetLocalId());
    tableMeta->SchemaVersion = description.GetVersion();
    tableMeta->Kind = NYql::EKikimrTableKind::External;
    if (cluster == mainCluster) { // resolved external data source itself
        tableMeta->TableType = NYql::ETableType::Unknown;
    } else {
        tableMeta->TableType = NYql::ETableType::Table; // wanted to resolve table in external data source
    }

    tableMeta->Attributes = entry.Attributes;

    tableMeta->ExternalSource = NYql::TExternalDataSource::CreateFromDescription(description, tableName);
    return result;
}

TTableMetadataResult GetViewMetadataResult(
    const NSchemeCache::TSchemeCacheNavigate::TEntry& schemeEntry,
    const TString& cluster,
    const TString& viewName
) {
  const auto& description = schemeEntry.ViewInfo->Description;

  TTableMetadataResult builtResult;
  builtResult.SetSuccess();

  builtResult.Metadata = new NYql::TKikimrTableMetadata(cluster, viewName);
  auto metadata = builtResult.Metadata;
  metadata->DoesExist = true;
  metadata->PathId = NYql::TKikimrPathId(description.GetPathId().GetOwnerId(),
                                         description.GetPathId().GetLocalId());
  metadata->SchemaVersion = description.GetVersion();
  metadata->Kind = NYql::EKikimrTableKind::View;
  metadata->Attributes = schemeEntry.Attributes;
  metadata->ViewPersistedData = {description.GetQueryText(), description.GetCapturedContext()};

  return builtResult;
}

TTableMetadataResult GetSysViewMetadataResult(const NSchemeCache::TSchemeCacheNavigate::TEntry& entry,
                                              const TString& cluster, const TString& sysViewName) {
    TTableMetadataResult result;
    result.SetSuccess();
    result.Metadata = new NYql::TKikimrTableMetadata(cluster, sysViewName);

    auto tableMeta = result.Metadata;
    tableMeta->DoesExist = true;
    tableMeta->PathId = NYql::TKikimrPathId(entry.TableId.PathId.OwnerId, entry.TableId.PathId.LocalPathId);
    tableMeta->SysView = entry.TableId.SysViewInfo;
    tableMeta->SchemaVersion = entry.TableId.SchemaVersion;
    tableMeta->Kind = NYql::EKikimrTableKind::SysView;

    tableMeta->Attributes = entry.Attributes;

    std::map<ui32, TString, std::less<ui32>> keyColumns;
    std::map<ui32, TString, std::less<ui32>> columnOrder;
    for (const auto& [id, column] : entry.Columns) {
        const bool notNull = entry.NotNullColumns.contains(column.Name);
        const TString typeName = GetTypeName(NScheme::TTypeInfoMod{column.PType, column.PTypeMod});

        tableMeta->Columns.emplace(
            column.Name,
            NYql::TKikimrColumnMetadata(column.Name, column.Id, typeName, notNull, column.PType, column.PTypeMod,
                {}, {}, NKikimrKqp::TKqpColumnMetadataProto::DEFAULT_KIND_UNSPECIFIED, {}, false, column.SetNotNullInProgress)
        );

        if (column.KeyOrder >= 0) {
            keyColumns[column.KeyOrder] = column.Name;
        }

        columnOrder[column.Id] = column.Name;
    }

    tableMeta->KeyColumnNames.reserve(keyColumns.size());
    for (const auto& columnName : std::views::values(keyColumns)) {
        tableMeta->KeyColumnNames.push_back(columnName);
    }

    tableMeta->ColumnOrder.reserve(columnOrder.size());
    for (const auto& columnName : std::views::values(columnOrder)) {
        tableMeta->ColumnOrder.push_back(columnName);
    }

    YQL_ENSURE(entry.SysViewInfo);
    auto& sysViewInfo = tableMeta->SysViewInfo.ConstructInPlace();
    sysViewInfo.SetType(entry.SysViewInfo->Description.GetType());

    if (entry.SysViewInfo->Description.HasSourceObject()) {
        *sysViewInfo.MutableSourceObject() = entry.SysViewInfo->Description.GetSourceObject();
    }

    return result;
}

enum class EYdbDataSourceRouting {
    Unknown,
    Connector,
    Ydb,
};

EYdbDataSourceRouting GetYdbDataSourceRouting(const NYql::TExternalDataSource& externalSource,
    const std::optional<TKqpFederatedQuerySetup>& federatedQuerySetup)
{
    if (!federatedQuerySetup) {
        return EYdbDataSourceRouting::Unknown;
    }

    const TString databaseName = externalSource.GetDatabaseName();
    if (databaseName.empty()) {
        return EYdbDataSourceRouting::Unknown;
    }

    bool hasDatabaseNames = false;
    const auto checkConnector = [&](const auto& connector) {
        const auto& names = connector.GetDatabaseNames();
        hasDatabaseNames |= !names.empty();
        return std::find(names.begin(), names.end(), databaseName) != names.end();
    };
    const auto& gatewayConfig = federatedQuerySetup->GenericGatewayConfig;
    if (gatewayConfig.HasConnector() && checkConnector(gatewayConfig.GetConnector())) {
        return EYdbDataSourceRouting::Connector;
    }
    for (const auto& connector : gatewayConfig.GetConnectors()) {
        if (checkConnector(connector)) {
            return EYdbDataSourceRouting::Connector;
        }
    }
    return hasDatabaseNames ? EYdbDataSourceRouting::Ydb : EYdbDataSourceRouting::Unknown;
}

TTableMetadataResult GetTopicMetadataResult(const NSchemeCache::TSchemeCacheNavigate::TEntry& entry, const TString& cluster,
    const TString& database, const TString& topicName, const TIntrusiveConstPtr<NACLib::TUserToken>& userToken)
{
    auto metadata = MakeIntrusive<NYql::TKikimrTableMetadata>();
    metadata->DoesExist = true;
    metadata->Cluster = cluster;
    metadata->Name = topicName;

    Y_VALIDATE(entry.Self, "Unexpected scheme cache response");
    const auto& selfInfo = entry.Self->Info;
    metadata->PathId = NYql::TKikimrPathId(selfInfo.GetSchemeshardId(), selfInfo.GetPathId());
    metadata->SchemaVersion = selfInfo.GetPathVersion();
    metadata->Kind = NYql::EKikimrTableKind::External; // Local topics are handled through PQ provider, same as external topics
    metadata->TableType = NYql::ETableType::ExternalTable;

    const TString transientToken = userToken ? userToken->GetSerializedToken() : TString{};
    metadata->ExternalSource = NYql::TExternalDataSource::CreateForLocalTopic(cluster, database, transientToken);

    TTableMetadataResult result = {.Metadata = metadata};
    result.SetSuccess();
    return result;
}

TTableMetadataResult GetLoadTableMetadataResult(const NSchemeCache::TSchemeCacheNavigate::TEntry& entry,
    const TString& cluster, const TString& mainCluster, const TString& database, const TString& tableName,
    const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, std::optional<TString> queryName = std::nullopt,
    bool enableOnlineAddUniqueIndex = false)
{
    using TResult = NYql::IKikimrGateway::TTableMetadataResult;
    using EStatus = NSchemeCache::TSchemeCacheNavigate::EStatus;
    using EKind = NSchemeCache::TSchemeCacheNavigate::EKind;

    auto message = ToString(entry.Status);

    switch (entry.Status) {
        case EStatus::Ok:
            break;
        case EStatus::PathErrorUnknown:
        case EStatus::RootUnknown: {
            TTableMetadataResult result;
            result.SetSuccess();
            result.Metadata = new NYql::TKikimrTableMetadata(cluster, tableName);
            return result;
        }
        case EStatus::PathNotTable:
        case EStatus::TableCreationNotComplete:
            return ResultFromError<TResult>(YqlIssue({}, TIssuesIds::KIKIMR_SCHEME_ERROR, message));
        case EStatus::LookupError:
        case EStatus::RedirectLookupError:
            return ResultFromError<TResult>(YqlIssue({}, TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE, message));
        default:
            return ResultFromError<TResult>(ToString(entry.Status));
    }

    if (!IsIn({
        EKind::KindTable,
        EKind::KindColumnTable,
        EKind::KindExternalTable,
        EKind::KindExternalDataSource,
        EKind::KindView,
        EKind::KindSysView,
        EKind::KindTopic,
        EKind::KindCdcStream,
    }, entry.Kind)) {
        return ResultFromError<TResult>(YqlIssue({}, TIssuesIds::KIKIMR_SCHEME_ERROR, "Path is not a table or topic"));
    }

    TTableMetadataResult result;
    switch (entry.Kind) {
        case EKind::KindExternalTable:
            result = GetExternalTableMetadataResult(entry, cluster, tableName);
            break;
        case EKind::KindExternalDataSource:
            result = GetExternalDataSourceMetadataResult(entry, cluster, mainCluster, tableName);
            break;
        case EKind::KindView:
            result = GetViewMetadataResult(entry, cluster, tableName);
            break;
        case EKind::KindSysView:
            result = GetSysViewMetadataResult(entry, cluster, tableName);
            break;
        case EKind::KindTopic:
        case EKind::KindCdcStream:
            result = GetTopicMetadataResult(entry, cluster, database, tableName, userToken);
            break;
        default:
            result = GetTableMetadataResult(entry, cluster, tableName, queryName, enableOnlineAddUniqueIndex);
    }
    return result;
}

TString GetDebugString(const TString& id) {
    return TStringBuilder() << " Path: " << id;
}

TString GetDebugString(const std::pair<NKikimr::TIndexId, TString>& id) {
    return TStringBuilder() << " Path: " << id.second  << " TableId: " << id.first;
}

void UpdateMetadataIfSuccess(NYql::TKikimrTableMetadataPtr* implTable, TTableMetadataResult& value) {
    YQL_ENSURE(implTable);
    YQL_ENSURE(value.Success());
    while (*implTable) {
        YQL_ENSURE((*implTable)->Name < value.Metadata->Name);
        implTable = &(*implTable)->Next;
    }
    *implTable = std::move(value.Metadata);
}

NThreading::TFuture<TEvDescribeSecretsResponse::TDescription> LoadExternalDataSourceSecretValues(
    const NSchemeCache::TSchemeCacheNavigate::TEntry& entry,
    const TIntrusiveConstPtr<NACLib::TUserToken>& userToken,
    const TString& database,
    TActorSystem* actorSystem
) {
    const auto& authDescription = entry.ExternalDataSourceInfo->Description.GetAuth();
    return DescribeExternalDataSourceSecrets(authDescription, userToken, database, actorSystem);
}

// dynamic metadata from IExternalSource here is propagated into TKikimrTableMetadata, which will be returned as a result of LoadTableMetadata()
bool EnrichMetadata(NYql::TKikimrTableMetadata& tableMetadata, const NExternalSource::TMetadata& dynamicMetadata) {
    ui32 id = 0;
    for (const auto& column : dynamicMetadata.Schema.column()) {
        Ydb::Type::PrimitiveTypeId typeId {};
        if (column.type().has_type_id()) {
            typeId = column.type().type_id();
        } else if (column.type().has_optional_type()) {
            typeId = column.type().optional_type().item().type_id();
        } else {
            throw yexception() << "couldn't infer type for column '" << column.name() << "': " << column.type().ShortDebugString() <<
                ", make sure that the correct input format is specified";
        }
        const auto typeInfoMod = NScheme::TypeInfoModFromProtoColumnType(typeId, nullptr);
        auto typeName = GetTypeName(typeInfoMod);

        tableMetadata.Columns.emplace(
            column.name(),
            NYql::TKikimrColumnMetadata(
                column.name(), id, typeName, !column.type().has_optional_type(), typeInfoMod.TypeInfo, typeInfoMod.TypeMod
            )
        );
        ++id;
    }
    tableMetadata.Attributes = dynamicMetadata.Attributes;
    tableMetadata.ExternalDataSource().ApplyInferredMetadata(
        dynamicMetadata.Type, dynamicMetadata.DataSourcePath);
    return true;
}

} // anonymous namespace

TVector<NKikimrKqp::TKqpTableMetadataProto> TKqpTableMetadataLoader::GetCollectedSchemeData() {
    TVector<NKikimrKqp::TKqpTableMetadataProto> result(std::move(CollectedSchemeData));
    CollectedSchemeData = TVector<NKikimrKqp::TKqpTableMetadataProto>();
    return result;
}


void TKqpTableMetadataLoader::OnLoadedTableMetadata(TTableMetadataResult& loadTableMetadataResult) {
    if (!NeedCollectSchemeData) return;
    NKikimrKqp::TKqpTableMetadataProto proto;
    loadTableMetadataResult.Metadata->ToMessage(&proto);
    with_lock(Lock) {
        CollectedSchemeData.emplace_back(std::move(proto));
    }
}

NThreading::TFuture<NYql::IKikimrGateway::TTableMetadataResult> TKqpTableMetadataLoader::LoadSysViewRewrittenMetadata(
    const TString& cluster, const TString& table, const TString& sysViewName)
{
    TNavigate::TEntry entry;

    const auto sysViewType = NSysView::GetSystemViewRewrittenResolver().GetSystemViewType(sysViewName);
    auto schema = NSysView::GetSystemViewRewrittenResolver().GetSystemViewSchema(*sysViewType);

    entry.Kind = TNavigate::KindSysView;
    entry.Columns = std::move(schema->Columns);
    for (const auto& [id, column] : entry.Columns) {
        if (column.IsNotNullColumn) {
            entry.NotNullColumns.insert(column.Name);
        }
    }

    entry.TableId = TTableId(TSysTables::SysSchemeShard, 0);

    auto sysViewInfo = MakeIntrusive<TNavigate::TSysViewInfo>();
    sysViewInfo->Kind = TNavigate::KindSysView;
    sysViewInfo->Description.SetType(*sysViewType);

    entry.SysViewInfo = sysViewInfo;

    auto result = GetSysViewMetadataResult(entry, cluster, table);
    return MakeFuture(result);
}

NThreading::TFuture<TTableMetadataResult> TKqpTableMetadataLoader::LoadTableMetadata(const TString& cluster, const TString& table,
    const NYql::IKikimrGateway::TLoadTableMetadataSettings& settings, const TString& database,
    const TIntrusiveConstPtr<NACLib::TUserToken>& userToken)
{
    return LoadTableMetadataImpl(cluster, table, settings, database, userToken, "query_table", GetTraceParent());
}

NThreading::TFuture<TTableMetadataResult> TKqpTableMetadataLoader::LoadTableMetadataImpl(const TString& cluster, const TString& table,
    const NYql::IKikimrGateway::TLoadTableMetadataSettings& settings, const TString& database,
    const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, const char* purpose, const NWilson::TTraceId& traceParent)
{
    using TResult = TTableMetadataResult;

    auto ptr = weak_from_base();
    try {
        NThreading::TFuture<TTableMetadataResult> tableMetaFuture;

        NSysView::ISystemViewResolver::TSystemViewPath sysViewPath;
        if (settings.SysViewRewritten_ && NSysView::GetSystemViewRewrittenResolver().IsSystemViewPath(SplitPath(table), sysViewPath)) {
            tableMetaFuture = LoadSysViewRewrittenMetadata(cluster, table, sysViewPath.ViewName);
        } else {
            tableMetaFuture = LoadTableMetadataCache(cluster, table, settings, database, userToken, purpose, traceParent);
        }
        return tableMetaFuture.Apply([ptr, database, userToken, traceParent = NWilson::TTraceId(traceParent)](const TFuture<TTableMetadataResult>& future) mutable {
            try {
                auto result = future.GetValue();
                if (!result.Success()) {
                    return MakeFuture(result);
                }

                if (result.Metadata->Kind == NYql::EKikimrTableKind::External) {
                    return MakeFuture(result);
                }

                auto locked = ptr.lock();
                if (!locked) {
                    result.SetStatus(TIssuesIds::KIKIMR_INDEX_METADATA_LOAD_FAILED);
                    return MakeFuture(result);
                }

                if (result.Metadata->Indexes.empty()) {
                    locked->OnLoadedTableMetadata(result);
                    return MakeFuture(result);
                } else {
                    return locked->LoadIndexMetadata(result, database, userToken, traceParent);
                }
            }
            catch (yexception& e) {
                return MakeFuture(ResultFromException<TResult>(e));
            }
        });
    }
    catch (yexception& e) {
        return MakeFuture(ResultFromException<TResult>(e));
    }
}

NThreading::TFuture<TTableMetadataResult> TKqpTableMetadataLoader::LoadIndexMetadata(
    TTableMetadataResult& loadTableMetadataResult, const TString& database,
    const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, const NWilson::TTraceId& traceParent)
{
    auto tableMetadata = loadTableMetadataResult.Metadata;
    YQL_ENSURE(tableMetadata);

    const auto& cluster = tableMetadata->Cluster;
    const auto& tableName = tableMetadata->Name;
    const size_t indexesCount = tableMetadata->Indexes.size();

    TVector<NThreading::TFuture<TTableMetadataResult>> children;
    children.reserve(indexesCount);
    TVector<NWilson::TTraceId> dependencies;

    const ui64 tableOwnerId = tableMetadata->PathId.OwnerId();

    for (size_t i = 0; i < indexesCount; i++) {
        const auto& index = tableMetadata->Indexes[i];
        const auto implTablePaths = NSchemeHelpers::CreateIndexTablePath(tableName, index);
        for (const auto& implTablePath : implTablePaths) {
            NWilson::TSpan request(TComponentTracingLevels::TQueryProcessor::Detailed,
                NWilson::TTraceId(traceParent), "Resolve index metadata", NWilson::EFlags::NONE, ActorSystem);
            MarkSpawn(request);
            request.Attribute("db.collection.name", implTablePath);
            auto requestParent = request ? request.GetTraceId() : NWilson::TTraceId(traceParent);
            if (request) {
                dependencies.push_back(request.GetTraceId());
            }
            if (!index.SchemaVersion) {
                YDB_LOG_DEBUG_CTX(*ActorSystem, "Load index metadata without schema version check",
                    {"index", index.Name});
                children.push_back(
                    LoadTableMetadataImpl(cluster, implTablePath,
                        TLoadTableMetadataSettings().WithPrivateTables(true), database, userToken, "index_implementation", requestParent)
                );
            } else {
                YDB_LOG_DEBUG_CTX(*ActorSystem, "Load index metadata with schema version check",
                    {"index", index.Name},
                    {"pathId", index.LocalPathId},
                    {"ownerId", index.PathOwnerId},
                    {"schemaVersion", index.SchemaVersion},
                    {"tableOwnerId", tableOwnerId});
                auto ownerId = index.PathOwnerId ? index.PathOwnerId : tableOwnerId; //for compat with 20-2
                children.push_back(
                    LoadIndexMetadataByPathId(cluster,
                        NKikimr::TIndexId(ownerId, index.LocalPathId, index.SchemaVersion), implTablePath, database, userToken, requestParent)
                );

            }
            children.back() = TraceFuture(children.back(), std::move(request),
                [](NWilson::TSpan& span, const TTableMetadataResult* result) {
                    EndQueryTraceSpan(span, result && result->Success()
                        ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::GENERIC_ERROR);
                });
        }
    }

    auto ptr = weak_from_base();
    auto loadIndexMetadataChecker =
        [ptr, result{std::move(loadTableMetadataResult)}, children](const NThreading::TFuture<void>) mutable {
            bool loadOk = true;

            const auto indexesCount = result.Metadata->Indexes.size();
            result.Metadata->ImplTables.resize(indexesCount);
            auto it = children.begin();
            for (size_t i = 0; i < indexesCount; i++) {
                for (const auto& _ : result.Metadata->Indexes[i].GetImplTables()) {
                    YQL_ENSURE(it != children.end());
                    auto value = it++->ExtractValue();
                    // The index can disappear after loading the base table metadata.
                    if (value.Success() && !value.Metadata->DoesExist) {
                        value.AddIssue(YqlIssue({}, TIssuesIds::KIKIMR_SCHEME_MISMATCH,
                            TStringBuilder() << "Index implementation table disappeared during metadata loading: "
                                << value.Metadata->Name));
                        value.SetStatus(TIssuesIds::KIKIMR_SCHEME_MISMATCH);
                    }
                    result.AddIssues(value.Issues());
                    if (loadOk && (loadOk = value.Success())) {
                        UpdateMetadataIfSuccess(&result.Metadata->ImplTables[i], value);
                    }
                }
            }
            YQL_ENSURE(it == children.end());

            auto locked = ptr.lock();
            if (!loadOk || !locked) {
                result.Metadata->ImplTables.clear();
                result.SetStatus(TIssuesIds::KIKIMR_INDEX_METADATA_LOAD_FAILED);
            } else {
                locked->OnLoadedTableMetadata(result);
            }

            return MakeFuture(result);
    };

    auto ready = NThreading::WaitExceptionOrAll(children);
    if (!children.empty()) {
        NWilson::TSpan wait(TComponentTracingLevels::TQueryProcessor::Detailed,
            NWilson::TTraceId(traceParent), "Await index metadata", NWilson::EFlags::NONE, ActorSystem);
        for (const auto& dependency : dependencies) {
            LinkDependsOn(wait, dependency);
        }
        ready = TraceFuture(ready, std::move(wait), [](NWilson::TSpan& span, bool success) {
            EndQueryTraceSpan(span, success ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::GENERIC_ERROR);
        });
    }
    return ready.Apply(loadIndexMetadataChecker);
}

NThreading::TFuture<TTableMetadataResult> TKqpTableMetadataLoader::LoadIndexMetadataByPathId(
    const TString& cluster, const TIndexId& indexId, const TString& tableName, const TString& database,
    const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, const NWilson::TTraceId& traceParent)
{
    using TResult = TTableMetadataResult;

    try {
        auto ptr = weak_from_base();
        const auto settings = TLoadTableMetadataSettings().WithPrivateTables(true);
        auto tableMetaFuture = LoadTableMetadataCache(cluster, std::make_pair(indexId, tableName), settings, database, userToken, "index_implementation", traceParent);
        return tableMetaFuture.Apply([ptr, database, userToken, traceParent = NWilson::TTraceId(traceParent)](const TFuture<TTableMetadataResult>& future) mutable {
            try {
                auto result = future.GetValue();
                if (!result.Success()) {
                    return MakeFuture(result);
                }

                auto locked = ptr.lock();
                if (!locked) {
                    result.SetStatus(TIssuesIds::KIKIMR_INDEX_METADATA_LOAD_FAILED);
                    return MakeFuture(result);
                }

                if (result.Metadata->Indexes.empty()) {
                    return MakeFuture(result);
                } else {
                    return locked->LoadIndexMetadata(result, database, userToken, traceParent);
                }
            }
            catch (yexception& e) {
                return MakeFuture(ResultFromException<TResult>(e));
            }
        });
    }
    catch (yexception& e) {
        return MakeFuture(ResultFromException<TResult>(e));
    }
}

NSchemeCache::TSchemeCacheNavigate::TEntry& InferEntry(NKikimr::NSchemeCache::TSchemeCacheNavigate::TResultSet& resultSet) {
    using EStatus = NSchemeCache::TSchemeCacheNavigate::EStatus;
    using EKind = NSchemeCache::TSchemeCacheNavigate::EKind;

    if (resultSet.size() != 2 || resultSet[1].Status != EStatus::Ok) {
        return resultSet[0];
    }

    return IsIn({EKind::KindExternalDataSource, EKind::KindExternalTable}, resultSet[1].Kind)
        ? resultSet[1]
        : resultSet[0];
}

namespace {

TFuture<TTableMetadataResult> RequestTableStatistics(
        TActorSystem* actorSystem, const TTableMetadataResult& result, const TString& database, const TString& table, const char* purpose,
        const NWilson::TTraceId& traceParent, const NWilson::TTraceId& metadataDependency) {
    using TResult = TTableMetadataResult;
    if (!result.Success()) {
        return MakeFuture(result);
    }

    if (!result.Metadata->DoesExist) {
        return MakeFuture(result);
    }

    if (result.Metadata->Kind != NYql::EKikimrTableKind::Datashard &&
        result.Metadata->Kind != NYql::EKikimrTableKind::Olap) {
        return MakeFuture(result);
    }

    NKikimr::NStat::TRequest t;
    t.PathId = NKikimr::TPathId(result.Metadata->PathId.OwnerId(), result.Metadata->PathId.TableId());

    auto event = MakeHolder<NStat::TEvStatistics::TEvGetStatistics>();
    event->Database = database;
    event->StatType = NKikimr::NStat::EStatType::SIMPLE;
    event->StatRequests.push_back(t);

    auto statServiceId = NStat::MakeStatServiceID(actorSystem->NodeId);

    return SendActorRequest<NStat::TEvStatistics::TEvGetStatistics, NStat::TEvStatistics::TEvGetStatisticsResult, TResult>(
        actorSystem,
        statServiceId,
        event.Release(),
        [result](TPromise<TResult> promise, NStat::TEvStatistics::TEvGetStatisticsResult&& response, const NWilson::TTraceId&){
            result.Metadata->StatsLoaded = false;
            if (response.Success && !response.StatResponses.empty()) {
                const auto& resp = response.StatResponses.front();
                result.Metadata->RecordsCount = resp.Simple.RowCount;
                result.Metadata->DataSize = resp.Simple.BytesSize;
                result.Metadata->StatsLoaded = resp.Success;
            }
            promise.SetValue(result);
    }, traceParent, EMetadataTraceOperation::LoadStatistics, table, purpose,
    [](const TResult& result) {
        return result.Success() && result.Metadata && result.Metadata->DoesExist && result.Metadata->StatsLoaded
            ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::UNAVAILABLE;
    }, nullptr, metadataDependency);
}

} // namespace

// The type is TString or std::pair<TIndexId, TString>
template<typename TPath>
NThreading::TFuture<TTableMetadataResult> TKqpTableMetadataLoader::LoadTableMetadataCache(
    const TString& cluster, const TPath& id,
    TLoadTableMetadataSettings settings, const TString& database,
    const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, const char* purpose, const NWilson::TTraceId& traceParent)
{
    using TRequest = TEvTxProxySchemeCache::TEvNavigateKeySet;
    using TResponse = TEvTxProxySchemeCache::TEvNavigateKeySetResult;
    using TResult = TTableMetadataResult;
    using EStatus = NSchemeCache::TSchemeCacheNavigate::EStatus;
    using EKind = NSchemeCache::TSchemeCacheNavigate::EKind;

    // In the case of reading from an external data source,
    // we have a construction of the form: `/Root/external_data_source`.`/path_in_external_system` WITH (...)
    // In this syntax, information about path_in_external_system is already known and we only need information about external_data_source.
    // To do this, we go to the DefaultCluster and get information about external_data_source from scheme shard.
    // In case of external data source `cluster` = "/Root/external_data_source" and `id` = "/path_in_external_system"
    const bool resolveEntityInsideDataSource = (cluster != Cluster);
    TMaybe<TString> externalPath;
    TPath entityName = id;
    if constexpr (std::is_same_v<TPath, TString>) {
        if (resolveEntityInsideDataSource) {
            externalPath = entityName;
            entityName = cluster;
        }
    } else {
        Y_ENSURE(!resolveEntityInsideDataSource);
    }

    const auto externalEntryItem = CreateNavigateExternalEntry(entityName, resolveEntityInsideDataSource);
    Y_ABORT_UNLESS(!resolveEntityInsideDataSource || externalEntryItem, "External data source must be resolved using path only");
    auto resNavigate = resolveEntityInsideDataSource ? *externalEntryItem : CreateNavigateEntry(entityName,
        settings, TempTablesState);
    const auto entry = resNavigate.Entry;
    const auto queryName = resNavigate.QueryName;
    const auto externalEntry = resolveEntityInsideDataSource ? std::optional<NavigateEntryResult>{} : externalEntryItem;
    const ui64 expectedSchemaVersion = GetExpectedVersion(entityName);

    YDB_LOG_DEBUG_CTX(*ActorSystem, "Loading table metadata from cache",
        {"entityName", GetDebugString(entityName)});

    auto navigate = MakeHolder<TNavigate>();
    navigate->ResultSet.emplace_back(entry);
    if (externalEntry) {
        navigate->ResultSet.emplace_back(externalEntry->Entry);
    }
    const TString& table = resNavigate.Path;

    navigate->DatabaseName = database;
    if (userToken && !userToken->GetSerializedToken().empty()) {
        navigate->UserToken = userToken;
    }

    auto ev = MakeHolder<TRequest>(navigate.Release());

    const auto schemeCacheId = MakeSchemeCacheID();

    const bool enableOnlineAddUniqueIndex = Config && Config->FeatureFlags.GetEnableOnlineAddUniqueIndex();

    auto ptr = weak_from_base();
    NWilson::TTraceId metadataDependency;
    auto future = SendActorRequest<TRequest, TResponse, TResult>(
        ActorSystem,
        schemeCacheId,
        ev.Release(),
        [userToken, database, cluster, mainCluster = Cluster, table, settings,
            expectedSchemaVersion, ptr, queryName, externalPath, enableOnlineAddUniqueIndex, purpose]
            (TPromise<TResult> promise, TResponse&& response, const NWilson::TTraceId& traceParent) mutable
        {
            try {
                YQL_ENSURE(response.Request);
                auto& navigate = *response.Request;

                YQL_ENSURE(1 <= navigate.ResultSet.size() && navigate.ResultSet.size() <= 2);
                auto& entry = InferEntry(navigate.ResultSet);

                if (entry.Status != EStatus::Ok) {
                    promise.SetValue(GetLoadTableMetadataResult(entry, cluster, mainCluster, database, table, userToken,
                        std::nullopt, enableOnlineAddUniqueIndex));
                    return;
                }

                if (!IsIn({EKind::KindExternalDataSource,
                           EKind::KindExternalTable,
                           EKind::KindView}, entry.Kind) && expectedSchemaVersion && entry.TableId.SchemaVersion) {
                    if (entry.TableId.SchemaVersion != expectedSchemaVersion) {
                        const auto message = TStringBuilder()
                            << "schema version mismatch during metadata loading for: "
                            << CombinePath(entry.Path.begin(), entry.Path.end())
                            << " expected " << expectedSchemaVersion
                            << " got " << entry.TableId.SchemaVersion;

                        promise.SetValue(ResultFromError<TResult>(YqlIssue({},
                            TIssuesIds::KIKIMR_SCHEME_MISMATCH, message)));
                        return;
                    }
                }

                auto locked = ptr.lock();
                if (!locked) {
                    promise.SetValue(ResultFromError<TResult>(YqlIssue({}, TIssuesIds::KIKIMR_COMPILE_ERROR, "Table metadata loader destroyed")));
                    return;
                }

                const bool resolveEntityInsideDataSource = (cluster != locked->Cluster);
                // resolveEntityInsideDataSource => entry.Kind == EKind::KindExternalDataSource
                if (resolveEntityInsideDataSource && entry.Kind != EKind::KindExternalDataSource) {
                    const auto message = TStringBuilder()
                            << "\"" << CombinePath(entry.Path.begin(), entry.Path.end())
                            << "\" is expected to be external data source";

                    promise.SetValue(ResultFromError<TResult>(YqlIssue({}, TIssuesIds::KIKIMR_BAD_REQUEST, message)));
                    return;
                }

                switch (entry.Kind) {
                    case EKind::KindExternalDataSource: {
                        auto externalDataSourceMetadata = GetLoadTableMetadataResult(entry, cluster, mainCluster, database, table,
                            userToken, std::nullopt, enableOnlineAddUniqueIndex);
                        if (!externalDataSourceMetadata.Success() || !settings.RequestAuthInfo_) {
                            promise.SetValue(externalDataSourceMetadata);
                            return;
                        }
                        LoadExternalDataSourceSecretValues(entry, userToken, database, locked->ActorSystem)
                            .Subscribe([promise, externalDataSourceMetadata, settings, table, database, externalPath, ptr, federatedQuerySetup = locked->FederatedQuerySetup, resolveEntityInsideDataSource](const TFuture<TEvDescribeSecretsResponse::TDescription>& result) mutable
                        {
                            const auto& objectDescription = result.GetValue();
                            if (objectDescription.Status != Ydb::StatusIds::SUCCESS) {
                                externalDataSourceMetadata.AddIssues(objectDescription.Issues);
                                externalDataSourceMetadata.SetStatus(NYql::YqlStatusFromYdbStatus(objectDescription.Status));
                            } else {
                                try {
                                    externalDataSourceMetadata.Metadata->ExternalDataSource()
                                        .InitSecretValues(objectDescription.SecretValues);
                                } catch (const std::exception& exception) {
                                    externalDataSourceMetadata.AddIssues({NYql::TIssue(exception.what())});
                                    externalDataSourceMetadata.SetStatus(NYql::YqlStatusFromYdbStatus(Ydb::StatusIds::BAD_REQUEST));
                                }
                            }
                            if (!externalDataSourceMetadata.Success()) {
                                promise.SetValue(externalDataSourceMetadata);
                                return;
                            }

                            auto loadDynamicMetadata = [promise, settings, table, database, externalPath] (const TTableMetadataResult& externalDataSourceMetadata) mutable {
                                NExternalSource::IExternalSource::TPtr externalSource;
                                if (settings.ExternalSourceFactory) {
                                    const auto& databaseType = externalDataSourceMetadata.Metadata->ExternalDataSource().GetDatabaseType();
                                    if (!databaseType) {
                                        TTableMetadataResult wrapper;
                                        wrapper.SetException(yexception() << "couldn't get external source with type <unknown>, unknown source type");
                                        promise.SetValue(wrapper);
                                        return;
                                    }
                                    try {
                                        externalSource = settings.ExternalSourceFactory->GetOrCreate(*databaseType);
                                    } catch (const std::exception& exception) {
                                        TTableMetadataResult wrapper;
                                        wrapper.SetException(yexception() << "couldn't get external source with type " << ToString(*databaseType) << ", " <<  exception.what());
                                        promise.SetValue(wrapper);
                                        return;
                                    }
                                }

                                if (externalSource && externalSource->CanLoadDynamicMetadata()) {
                                    auto externalSourceMeta = std::make_shared<NExternalSource::TMetadata>(
                                        externalDataSourceMetadata.Metadata->ExternalDataSource().MakeExternalSourceMetadata());
                                    if (externalPath) {
                                        externalSourceMeta->TableLocation = *externalPath;
                                    }
                                    externalSourceMeta->Attributes = settings.ReadAttributes; // attributes, collected from AST
                                    externalSource->LoadDynamicMetadata(std::move(externalSourceMeta))
                                        .Subscribe([promise, externalDataSourceMetadata](const TFuture<std::shared_ptr<NExternalSource::TMetadata>>& result) mutable {
                                            TTableMetadataResult wrapper;
                                            try {
                                                const auto& dynamicMetadata = result.GetValue();
                                                if (!dynamicMetadata->Changed || EnrichMetadata(*externalDataSourceMetadata.Metadata, *dynamicMetadata)) {
                                                    wrapper.SetSuccess();
                                                    wrapper.Metadata = externalDataSourceMetadata.Metadata;
                                                } else {
                                                    wrapper.SetException(yexception() << "couldn't enrich metadata with dynamically loaded part");
                                                }
                                            } catch (const std::exception& exception) {
                                                wrapper.SetException(yexception() << "couldn't load table metadata: " << exception.what());
                                            }
                                            promise.SetValue(wrapper);
                                        });
                                } else if (externalSource && settings.ReadAttributes.contains("withinfer")) {
                                    // The user explicitly requested schema inference via `with_infer`,
                                    // but the external source cannot load dynamic metadata (typically
                                    // because the EnableExternalSourceSchemaInference feature flag is
                                    // disabled). Surface a clear error instead of silently proceeding
                                    // with the static metadata.
                                    TTableMetadataResult wrapper;
                                    wrapper.SetStatus(NYql::TIssuesIds::KIKIMR_BAD_REQUEST);
                                    wrapper.AddIssue(NYql::TIssue(TStringBuilder()
                                        << "Schema inference (with_infer) is not enabled for external source '"
                                        << ToStringDatabaseType(externalDataSourceMetadata.Metadata->ExternalDataSource().GetDatabaseType(), "<unknown>")
                                        << "'. Please contact your system administrator to enable the "
                                        << "EnableExternalSourceSchemaInference feature flag."));
                                    promise.SetValue(wrapper);
                                } else {
                                    promise.SetValue(externalDataSourceMetadata);
                                }
                            };

                            const auto& dataSource = externalDataSourceMetadata.Metadata->ExternalDataSource();
                            const auto routing = resolveEntityInsideDataSource && dataSource.IsYdb()
                                ? GetYdbDataSourceRouting(dataSource, federatedQuerySetup)
                                : EYdbDataSourceRouting::Unknown;
                            const bool needToDescribe = routing != EYdbDataSourceRouting::Connector &&
                                dataSource.IsYdb() && externalPath && !dataSource.GetDatabaseName().empty();
                            if (needToDescribe) {
                                const auto& source = externalDataSourceMetadata.Metadata->ExternalDataSource();
                                auto structuredTokenJson = source.ComposeStructuredTokenJson();
                                auto databaseName = source.GetDatabaseName();
                                bool useTls = source.IsTlsEnabled();

                                auto path = CanonizePath(databaseName + "/" + *externalPath);
                                auto locked = ptr.lock();
                                if (!locked) {
                                    promise.SetValue(ResultFromError<TResult>(YqlIssue({}, TIssuesIds::KIKIMR_COMPILE_ERROR, "Table metadata loader destroyed during external source metadata loading")));
                                    return;
                                }

                                GetSchemeEntryType(
                                    federatedQuerySetup,
                                    source.GetLocation(),
                                    databaseName,
                                    useTls,
                                    structuredTokenJson,
                                    path)
                                    .Subscribe([externalDataSourceMetadata, routing, f = loadDynamicMetadata, promise] (const NThreading::TFuture<TGetSchemeEntryResult>& result) mutable {
                                        TGetSchemeEntryResult value = result.GetValue();
                                        if (!value.EntryType) {
                                            NYql::TIssue rootIssue("Couldn't determine external YDB entity type");
                                            for (const auto& issue : value.Issues) {
                                                rootIssue.AddSubIssue(MakeIntrusive<NYql::TIssue>(issue));
                                            }

                                            TTableMetadataResult result;
                                            result.SetStatus(NYql::TIssuesIds::KIKIMR_BAD_REQUEST);
                                            result.AddIssues({rootIssue});
                                            promise.SetValue(result);
                                            return;
                                        }

                                        if (*value.EntryType == NYdb::NScheme::ESchemeEntryType::Topic) {
                                            externalDataSourceMetadata.Metadata->ExternalDataSource().InitObjectKind(NYql::TExternalDataSource::EKind::MessageStream);
                                        } else if (routing == EYdbDataSourceRouting::Ydb) {
                                            TTableMetadataResult result;
                                            result.SetStatus(NYql::TIssuesIds::KIKIMR_BAD_REQUEST);
                                            result.AddIssue(NYql::TIssue("External YDB entity is not a topic, and its database is not configured for connector table access"));
                                            promise.SetValue(result);
                                            return;
                                        } else {
                                            externalDataSourceMetadata.Metadata->ExternalDataSource().InitObjectKind(NYql::TExternalDataSource::EKind::Table);
                                        }
                                        f(externalDataSourceMetadata);
                                    });
                            } else if (externalDataSourceMetadata.Metadata->ExternalDataSource().GetDatabaseType() == NYql::EDatabaseType::YT && externalPath) {
                                auto locked = ptr.lock();
                                if (!locked) {
                                    promise.SetValue(ResultFromError<TResult>(YqlIssue({}, TIssuesIds::KIKIMR_COMPILE_ERROR, "Table metadata loader destroyed during external source metadata loading")));
                                    return;
                                }
                                const bool enableQyt = locked->Config && locked->Config->FeatureFlags.GetEnableQYT();
                                if (!enableQyt) {
                                    loadDynamicMetadata(externalDataSourceMetadata);
                                } else if (settings.ExternalSourceFactory && settings.ExternalSourceFactory->IsAvailableProvider(TString(NYql::YtProviderName))) {
                                    auto& source = externalDataSourceMetadata.Metadata->ExternalDataSource();
                                    GetYtEntityType(
                                        locked->FederatedQuerySetup,
                                        source.GetLocation(),
                                        source.ComposeStructuredTokenJson(),
                                        *externalPath)
                                        .Subscribe([externalDataSourceMetadata, f = loadDynamicMetadata, promise,
                                            enableQyt] (const NThreading::TFuture<TYtEntityTypeResult>& result) mutable {
                                            TYtEntityTypeResult value = result.GetValue();
                                            if (!value.Issues.Empty()) {
                                                NYql::TIssue rootIssue("Could not determine YT object type");
                                                for (const auto& issue : value.Issues) {
                                                    rootIssue.AddSubIssue(MakeIntrusive<NYql::TIssue>(issue));
                                                }
                                                TTableMetadataResult res;
                                                res.SetStatus(NYql::TIssuesIds::KIKIMR_BAD_REQUEST);
                                                res.AddIssues({rootIssue});
                                                promise.SetValue(res);
                                                return;
                                            }

                                            if (value.IsQueue && !enableQyt) {
                                                TTableMetadataResult res;
                                                res.SetStatus(NYql::TIssuesIds::KIKIMR_BAD_REQUEST);
                                                res.AddIssues({NYql::TIssue("YT message stream reads require EnableQYT")});
                                                promise.SetValue(res);
                                                return;
                                            }

                                            // Resolve the object kind without changing the YT connection type.
                                            auto& source = externalDataSourceMetadata.Metadata->ExternalDataSource();
                                            source.InitObjectKind(value.IsQueue ? NYql::TExternalDataSource::EKind::MessageStream
                                                : NYql::TExternalDataSource::EKind::Table);
                                            f(externalDataSourceMetadata);
                                        });
                                } else {
                                    TTableMetadataResult result;
                                    result.SetStatus(NYql::TIssuesIds::KIKIMR_BAD_REQUEST);
                                    result.AddIssues({NYql::TIssue({},
                                        "YT MessageStream provider is not available")});
                                    promise.SetValue(result);
                                    return;
                                }
                            } else {
                                loadDynamicMetadata(externalDataSourceMetadata);
                            }
                        });
                        break;
                    }
                    case EKind::KindExternalTable: {
                        YQL_ENSURE(entry.ExternalTableInfo, "expected external table info");
                        const auto& dataSourcePath = entry.ExternalTableInfo->Description.GetDataSourcePath();
                        auto externalTableMetadata = GetLoadTableMetadataResult(entry, cluster, mainCluster, database, table, userToken,
                            std::nullopt, enableOnlineAddUniqueIndex);
                        if (!externalTableMetadata.Success()) {
                            promise.SetValue(externalTableMetadata);
                            return;
                        }
                        settings.WithExternalDatasources_ = true;
                        locked->LoadTableMetadataCache(cluster, dataSourcePath, settings, database, userToken, "external_data_source", traceParent)
                            .Apply([promise, externalTableMetadata](const TFuture<TTableMetadataResult>& result) mutable
                        {
                            TTableMetadataResult enriched;
                            try {
                                auto externalDataSourceMetadata = result.GetValue();
                                if (!externalDataSourceMetadata.Success()) {
                                    enriched.AddIssues(externalDataSourceMetadata.Issues());
                                } else {
                                    enriched.Metadata = externalTableMetadata.Metadata;
                                    enriched.Metadata->ExternalTable().InitExternalDataSource(externalDataSourceMetadata.Metadata);
                                    enriched.SetSuccess();
                                }
                            } catch (const std::exception& exception) {
                                enriched.SetStatus(TIssuesIds::KIKIMR_INTERNAL_ERROR);
                                enriched.AddIssue(YqlIssue({}, TIssuesIds::KIKIMR_INTERNAL_ERROR, TStringBuilder()
                                    << "Internal error. " << exception.what()));
                            }
                            promise.SetValue(std::move(enriched));
                        });
                        break;
                    }
                    case EKind::KindIndex: {
                        Y_ENSURE(entry.ListNodeEntry, "expected children list");
                        for (const auto& child : entry.ListNodeEntry->Children) {
                            if (!table.EndsWith(child.Name)) {
                                continue;
                            }
                            TIndexId pathId = TIndexId(child.PathId, child.SchemaVersion);

                            locked->LoadTableMetadataCache(cluster, std::make_pair(pathId, table), settings, database, userToken, purpose, traceParent)
                                .Apply([promise](const TFuture<TTableMetadataResult>& result) mutable
                            {
                                promise.SetValue(result.GetValue());
                            });
                            break;
                        }
                        break;
                    }
                    default: {
                        promise.SetValue(GetLoadTableMetadataResult(entry, cluster, mainCluster, database, table, userToken, queryName, enableOnlineAddUniqueIndex));
                    }
                }
            } catch (const yexception& e) {
                promise.SetValue(ResultFromException<TResult>(e));
            }
        }, traceParent, EMetadataTraceOperation::LoadMetadata, table, purpose,
        [](const TResult& result) {
            return result.Success() && result.Metadata && result.Metadata->DoesExist
                ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::SCHEME_ERROR;
        }, &metadataDependency
    );

    if (StatisticsMode == EStatisticsMode::Deferred || !Config || !Config->FeatureFlags.GetEnableStatistics()) {
        return future;
    }

    TActorSystem* actorSystem = ActorSystem;

    return future.Apply([actorSystem, database, table, purpose, metadataDependency = NWilson::TTraceId(metadataDependency),
            traceParent = NWilson::TTraceId(traceParent),
            loader = shared_from_this()](const TFuture<TTableMetadataResult>& f) {
        // Keep the loader alive through the same request chain as before.
        Y_UNUSED(loader);
        return RequestTableStatistics(actorSystem, f.GetValue(), database, table, purpose, traceParent, metadataDependency);
    });
}

TFuture<TTableMetadataResult> TKqpTableMetadataLoader::LoadTableStatistics(
        const NYql::TKikimrTableMetadataPtr& table, const TString& database) {
    TTableMetadataResult result = {.Metadata = table};
    result.SetSuccess();
    if (!Config || !Config->FeatureFlags.GetEnableStatistics()) {
        return MakeFuture(result);
    }
    return RequestTableStatistics(ActorSystem, result, database, table->Name, table->IsIndexImplTable ? "index_implementation" : "query_table", GetTraceParent(), {});
}

}  // namespace NKikimr::NKqp
