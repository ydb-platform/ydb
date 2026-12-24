#include "kqp_table_resolver.h"

#include <ydb/core/kqp/tracing/kqp_query_rendering.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/cputime.h>
#include <ydb/core/base/path.h>
#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_EXECUTER

namespace NKikimr::NKqp {

using namespace NActors;
using namespace NYql;
using namespace NYql::NDq;

namespace {

class TKqpTableResolver : public TActorBootstrapped<TKqpTableResolver> {
public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::KQP_TABLE_RESOLVER;
    }

    TKqpTableResolver(const TActorId& owner, ui64 txId,
        const TIntrusiveConstPtr<NACLib::TUserToken>& userToken,
        TKqpTasksGraph& tasksGraph, bool skipUnresolvedNames, NWilson::TTraceId traceId)
        : Owner(owner)
        , TxId(txId)
        , UserToken(userToken)
        , SkipUnresolvedNames(skipUnresolvedNames)
        , TasksGraph(tasksGraph)
        , TraceId(std::move(traceId)) {}

    void Bootstrap() {
        ResolveKeys();
    }

private:

    STATEFN(ResolveNamesState) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleResolveNames);
            hFunc(TEvents::TEvPoison, HandleResolveNames);
            default: {
                YDB_LOG_CRIT("ResolveNamesState: unexpected event",
                    {"txId", TxId},
                    {"eventType", ev->GetTypeRewrite()});
                GotUnexpectedEvent = ev->GetTypeRewrite();
            }
        }
    }

    STATEFN(ResolveKeysState) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvResolveKeySetResult, HandleResolveKeys);
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleResolveKeys);
            hFunc(TEvents::TEvPoison, HandleResolveKeys);
            default: {
                YDB_LOG_CRIT("ResolveKeysState: unexpected event",
                    {"txId", TxId},
                    {"eventType", ev->GetTypeRewrite()});
                GotUnexpectedEvent = ev->GetTypeRewrite();
            }
        }
    }

    void HandleResolveNames(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        if (ShouldTerminate) {
            PassAway();
            return;
        }
        auto& results = ev->Get()->Request->ResultSet;
        if (results.size() != TableRequestPathes.size()) {
            ReplyErrorAndDie(Ydb::StatusIds::INTERNAL_ERROR, TIssue(TStringBuilder() << "navigation problems for tables"));
            return;
        }
        YDB_LOG_DEBUG("Navigated key",
            {"txId", TxId},
            {"sets", results.size()});
        for (auto& entry : results) {
            if (entry.Status != NSchemeCache::TSchemeCacheNavigate::EStatus::Ok) {
                ReplyErrorAndDie(Ydb::StatusIds::SCHEME_ERROR,
                    YqlIssue({}, NYql::TIssuesIds::KIKIMR_SCHEME_MISMATCH, TStringBuilder()
                        << "Failed to resolve table with tableId: " << entry.TableId << " status: " << entry.Status << '.'));
                return;
            }

            auto iterTableRequestPathes = TableRequestPathes.find(CanonizePath(entry.Path));
            if (iterTableRequestPathes == TableRequestPathes.end()) {
                ReplyErrorAndDie(Ydb::StatusIds::SCHEME_ERROR,
                    YqlIssue({}, NYql::TIssuesIds::KIKIMR_SCHEME_MISMATCH, TStringBuilder()
                        << "Incorrect table path in reply `" << CanonizePath(entry.Path) << "`."));
                return;
            }

            YDB_LOG_ENSURE(entry.RequestType == NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByPath);
            if (iterTableRequestPathes != TableRequestPathes.end()) {
                TVector<TStageId> stageIds(std::move(iterTableRequestPathes->second));
                const bool isOlap = (entry.Kind == NSchemeCache::TSchemeCacheNavigate::KindColumnTable);

                for (auto stageId : stageIds) {
                    auto& stageMeta = TasksGraph.GetStageInfo(stageId).Meta;
                    stageMeta.TableId = entry.TableId;
                    if (entry.Kind == NSchemeCache::TSchemeCacheNavigate::KindTable) {
                        stageMeta.TableKind = ETableKind::Datashard;
                    } else {
                        YDB_LOG_ENSURE(isOlap);
                        stageMeta.TableKind = ETableKind::Olap;
                    }

                    const auto& stage = stageMeta.GetStage(stageId);
                    const NKqpProto::TKqpInternalSink* intSinkPtr = nullptr;

                    if (stage.GetSinks().size() == 1) {
                        YDB_LOG_ENSURE(stage.OutputTransformsSize() == 0);
                        const auto& sink = stage.GetSinks(0);
                        YDB_LOG_ENSURE(sink.GetTypeCase() == NKqpProto::TKqpSink::kInternalSink);
                        intSinkPtr = &sink.GetInternalSink();
                    } else if (stage.OutputTransformsSize() == 1) {
                        YDB_LOG_ENSURE(stage.GetSinks().size() == 0);
                        const auto& transform = stage.GetOutputTransforms(0);
                        YDB_LOG_ENSURE(transform.GetTypeCase() == NKqpProto::TKqpOutputTransform::kInternalSink);
                        intSinkPtr = &transform.GetInternalSink();
                    } else {
                        YQL_ENSURE(false);
                    }

                    YDB_LOG_ENSURE(intSinkPtr->HasTableSinkSettings());
                    auto settings = intSinkPtr->GetTableSinkSettings();
                    YDB_LOG_ENSURE(settings.GetType() == NKikimrKqp::TKqpTableSinkSettings::MODE_FILL);
                    settings.MutableTable()->SetOwnerId(entry.TableId.PathId.OwnerId);
                    settings.MutableTable()->SetTableId(entry.TableId.PathId.LocalPathId);
                    settings.MutableTable()->SetSysView(entry.TableId.SysViewInfo);
                    settings.MutableTable()->SetVersion(entry.TableId.SchemaVersion);

                    settings.SetIsOlap(isOlap);

                    auto fillColumnProto = [] (const NKikimr::TSysTables::TTableColumnInfo& columnInfo, NKikimrKqp::TKqpColumnMetadataProto* columnProto ) {
                        columnProto->SetId(columnInfo.Id);
                        columnProto->SetName(columnInfo.Name);
                        columnProto->SetTypeId(columnInfo.PType.GetTypeId());

                        if (NScheme::NTypeIds::IsParametrizedType(columnInfo.PType.GetTypeId())) {
                            ProtoFromTypeInfo(columnInfo.PType, columnInfo.PTypeMod, *columnProto->MutableTypeInfo());
                        }
                    };

                    THashMap<TString, ui32> columnNameToIndex;
                    TMap<ui32, ui32> keyPositionToIndex;
                    TMap<ui32, ui32> columnIdToIndex;
                    TVector<NScheme::TTypeInfo> keyTypes;

                    // CTAS writes all columns
                    YDB_LOG_ENSURE(static_cast<size_t>(settings.GetInputColumns().size()) == entry.Columns.size());

                    for (const auto& [index, columnInfo] : entry.Columns) {
                        columnNameToIndex[columnInfo.Name] = index;
                        columnIdToIndex[columnInfo.Id] = index;
                        if (columnInfo.KeyOrder != -1) {
                            YDB_LOG_ENSURE(columnInfo.KeyOrder >= 0);
                            keyPositionToIndex[columnInfo.KeyOrder] = index;
                        }
                    }

                    keyTypes.reserve(keyPositionToIndex.size());
                    for (const auto& [_, index] : keyPositionToIndex) {
                        const auto columnInfo = entry.Columns.FindPtr(index);
                        YDB_LOG_ENSURE(columnInfo);

                        auto keyColumnProto = settings.AddKeyColumns();
                        fillColumnProto(*columnInfo, keyColumnProto);

                        keyTypes.push_back(columnInfo->PType);
                    }
                    YDB_LOG_ENSURE(!keyPositionToIndex.empty());

                    stageMeta.ShardKey = ExtractKey(
                        stageMeta.TableId,
                        keyTypes,
                        TKeyDesc::ERowOperation::Update); // CTAS is Update operation

                    for (const auto& columnName : settings.GetInputColumns()) {
                        const auto index = columnNameToIndex.FindPtr(columnName);
                        YDB_LOG_ENSURE(index);
                        const auto columnInfo = entry.Columns.FindPtr(*index);
                        YDB_LOG_ENSURE(columnInfo);

                        auto columnProto = settings.AddColumns();
                        fillColumnProto(*columnInfo, columnProto);
                    }

                    {
                        THashMap<TStringBuf, ui32> columnToOrder;
                        ui32 currentIndex = 0;
                        if (!isOlap) {
                            for (const auto& [_, index] : keyPositionToIndex) {
                                const auto columnInfo = entry.Columns.FindPtr(index);
                                YDB_LOG_ENSURE(columnInfo);
                                columnToOrder[columnInfo->Name] = currentIndex++;
                            }
                        }
                        for (const auto& [id, index] : columnIdToIndex) {
                            const auto columnInfo = entry.Columns.FindPtr(index);
                            YDB_LOG_ENSURE(columnInfo);
                            YDB_LOG_ENSURE(columnInfo->Id == id);
                            if (isOlap || columnInfo->KeyOrder == -1) {
                                columnToOrder[columnInfo->Name] = currentIndex++;
                            } else {
                                YDB_LOG_ENSURE(columnToOrder.contains(columnInfo->Name));
                            }
                        }

                        for (const auto& columnName : settings.GetInputColumns()) {
                            settings.AddWriteIndexes(columnToOrder.at(columnName));
                        }
                    }

                    YDB_LOG_ENSURE(settings.GetColumns().size() == settings.GetWriteIndexes().size());

                    stageMeta.ResolvedSinkSettings = std::move(settings);
                }
            }
        }

        EndQueryTraceSpan(MetadataSpan, Ydb::StatusIds::SUCCESS);
        ResolvingNamesFinished = true;
        ResolveKeys();
    }

    template <typename TStatus>
    TString FormatMissingTableError(const TTableId& tableId, TStatus status) const {
        TStringBuilder message;
        message << "Failed to resolve table";
        if (const auto* path = TablePathsById.FindPtr(tableId); path && !path->empty()) {
            message << " `" << *path << '`';
        }
        message << " by saved tableId " << tableId << ", status: " << status
                << ". The table may have been dropped or recreated, or its schema may have changed.";
        return message;
    }

    void HandleResolveKeys(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        YDB_LOG_ENSURE(ResolvingNamesFinished);
        if (ShouldTerminate) {
            PassAway();
            return;
        }
        auto& results = ev->Get()->Request->ResultSet;
        if (results.size() != TableRequestIds.size()) {
            ReplyErrorAndDie(Ydb::StatusIds::INTERNAL_ERROR, TIssue(TStringBuilder() << "navigation problems for tables"));
            return;
        }
        YDB_LOG_DEBUG("Navigated key",
            {"txId", TxId},
            {"sets", results.size()});
        for (auto& entry : results) {
            if (entry.Status != NSchemeCache::TSchemeCacheNavigate::EStatus::Ok) {
                TStringBuilder message;
                if (entry.Status == NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown) {
                    message << FormatMissingTableError(entry.TableId, entry.Status);
                } else {
                    message << "Failed to resolve table with tableId: " << entry.TableId << " status: " << entry.Status << '.';
                }
                ReplyErrorAndDie(Ydb::StatusIds::SCHEME_ERROR,
                    YqlIssue({}, NYql::TIssuesIds::KIKIMR_SCHEME_MISMATCH, message));
                return;
            }

            auto iterTableRequestIds = TableRequestIds.find(entry.TableId);
            if (iterTableRequestIds == TableRequestIds.end()) {
                ReplyErrorAndDie(Ydb::StatusIds::SCHEME_ERROR,
                    YqlIssue({}, NYql::TIssuesIds::KIKIMR_SCHEME_MISMATCH, TStringBuilder()
                        << "Incorrect tableId in reply " << entry.TableId << '.'));
                return;
            }

            TVector<TStageId> stageIds(std::move(iterTableRequestIds->second));
            TableRequestIds.erase(entry.TableId);

            for (auto stageId : stageIds) {
                TasksGraph.GetStageInfo(stageId).Meta.ColumnTableInfoPtr = entry.ColumnTableInfo;
            }
        }

        EndQueryTraceSpan(MetadataSpan, Ydb::StatusIds::SUCCESS);
        NavigationFinished = true;
        TryFinish();
    }

    void HandleResolveKeys(TEvTxProxySchemeCache::TEvResolveKeySetResult::TPtr &ev) {
        YDB_LOG_ENSURE(ResolvingNamesFinished);
        if (ShouldTerminate) {
            PassAway();
            return;
        }

        if (GotUnexpectedEvent) {
            ReplyErrorAndDie(Ydb::StatusIds::INTERNAL_ERROR, TIssue(TStringBuilder()
                << "Unexpected event: " << *GotUnexpectedEvent));
            return;
        }

        auto timer = std::make_unique<NCpuTime::TCpuTimer>(CpuTime);

        auto& results = ev->Get()->Request->ResultSet;
        YDB_LOG_DEBUG("Resolved key",
            {"txId", TxId},
            {"sets", results.size()});

        for (auto& entry : results) {
            if (entry.Status != NSchemeCache::TSchemeCacheRequest::EStatus::OkData) {
                YDB_LOG_ERROR("Error resolving keys",
                    {"txId", TxId},
                    {"entry", entry.ToString(*AppData()->TypeRegistry)});

                const auto& tableId = entry.KeyDescription->TableId;
                using EStatus = NSchemeCache::TSchemeCacheRequest::EStatus;
                TStringBuilder message;
                if (entry.Status == EStatus::PathErrorNotExist || entry.Status == EStatus::PathErrorUnknown) {
                    message << FormatMissingTableError(tableId, entry.Status);
                } else {
                    message << "Failed to resolve table ";
                    if (const auto* path = TablePathsById.FindPtr(tableId)) {
                        message << '`' << *path << '`';
                    } else {
                        message << "with unknown path, tableId: `" << tableId << '`';
                    }
                    message << " status: " << entry.Status << '.';
                }

                timer.reset();
                ReplyErrorAndDie(Ydb::StatusIds::SCHEME_ERROR,
                    YqlIssue({}, NYql::TIssuesIds::KIKIMR_SCHEME_MISMATCH, message));
                return;
            }

            for (auto& partition : entry.KeyDescription->GetPartitions()) {
                YDB_LOG_ENSURE(partition.Range);
            }

            YDB_LOG_DEBUG("Resolved",
                {"txId", TxId},
                {"key", entry.ToString(*AppData()->TypeRegistry)});

            auto& stageInfo = DecodeStageInfo(entry.UserData);

            if (stageInfo.Meta.TableId == entry.KeyDescription->TableId) {
                stageInfo.Meta.ShardKey = std::move(entry.KeyDescription);
                stageInfo.Meta.ShardKind = std::move(entry.Kind);
            } else {
                for (auto& indexMeta : stageInfo.Meta.IndexMetas) {
                    if (indexMeta.TableId == entry.KeyDescription->TableId) {
                        indexMeta.ShardKey = std::move(entry.KeyDescription);
                        break;
                    }
                }
            }
        }

        timer.reset();
        EndQueryTraceSpan(PartitioningSpan, Ydb::StatusIds::SUCCESS);
        ResolvingFinished = true;
        TryFinish();
    }

    void HandleResolveKeys(TEvents::TEvPoison::TPtr&) {
        ShouldTerminate = true;
    }

    void HandleResolveNames(TEvents::TEvPoison::TPtr&) {
        ShouldTerminate = true;
    }

private:
    void ResolveKeys() {
        auto requestNavigate = std::make_unique<NSchemeCache::TSchemeCacheNavigate>();
        auto request = MakeHolder<NSchemeCache::TSchemeCacheRequest>();
        const auto& databaseName = TasksGraph.GetMeta().Database;
        requestNavigate->DatabaseName = databaseName;
        request->DatabaseName = databaseName;
        request->ResultSet.reserve(TasksGraph.GetStagesInfo().size());
        if (UserToken && !UserToken->GetSerializedToken().empty()) {
            request->UserToken = UserToken;
        }

        bool needToResolveNames = false;
        if (!ResolvingNamesFinished) {
            for (const auto& [_, stageInfo] : TasksGraph.GetStagesInfo()) {
                if (!stageInfo.Meta.ShardOperations.empty()) {
                    const auto& tableInfo = stageInfo.Meta.TableConstInfo;
                    if (!tableInfo && !SkipUnresolvedNames) {
                        YDB_LOG_ENSURE(!stageInfo.Meta.TableId);
                        YDB_LOG_ENSURE(stageInfo.Meta.TablePath);
                        needToResolveNames = true;
                    }
                }
            }
            ResolvingNamesFinished = !needToResolveNames;
        }

        for (auto& pair : TasksGraph.GetStagesInfo()) {
            auto& stageInfo = pair.second;

            if (!stageInfo.Meta.ShardOperations.empty() || !stageInfo.Meta.AccessCheckOperations.empty()) {
                auto ops = stageInfo.Meta.ShardOperations;
                ops.insert(stageInfo.Meta.AccessCheckOperations.begin(), stageInfo.Meta.AccessCheckOperations.end());
                for (const auto& operation : ops) {
                    const auto& tableInfo = stageInfo.Meta.TableConstInfo;
                    if (tableInfo) {
                        if (ResolvingNamesFinished) {
                            YDB_LOG_ENSURE(stageInfo.Meta.TableId);
                            TablePathsById.emplace(stageInfo.Meta.TableId, tableInfo->Path);
                            stageInfo.Meta.TableKind = tableInfo->TableKind;

                            stageInfo.Meta.ShardKey = ExtractKey(stageInfo.Meta.TableId, stageInfo.Meta.TableConstInfo->KeyColumnTypes, operation);

                            if (stageInfo.Meta.TableConstInfo->SysViewInfo && !stageInfo.Meta.TableConstInfo->SysViewInfo->HasSourceObject()) {
                                continue;
                            }

                            if (stageInfo.Meta.TableKind == ETableKind::Olap) {
                                if (TableRequestIds.find(stageInfo.Meta.TableId) == TableRequestIds.end()) {
                                    auto& entry = requestNavigate->ResultSet.emplace_back();
                                    entry.TableId = stageInfo.Meta.TableId;
                                    entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByTableId;
                                    entry.Operation = NSchemeCache::TSchemeCacheNavigate::EOp::OpTable;
                                }

                                TableRequestIds[stageInfo.Meta.TableId].emplace_back(pair.first);
                            }

                            auto addRequest = [&](auto&& shardKey) {
                                auto& entry = request->ResultSet.emplace_back(std::move(shardKey));
                                entry.UserData = EncodeStageInfo(stageInfo);
                                switch (operation) {
                                    case TKeyDesc::ERowOperation::Read:
                                        entry.Access = NACLib::EAccessRights::SelectRow;
                                        break;
                                    case TKeyDesc::ERowOperation::Update:
                                        entry.Access = NACLib::EAccessRights::UpdateRow;
                                        break;
                                    case TKeyDesc::ERowOperation::Erase:
                                        entry.Access = NACLib::EAccessRights::EraseRow;
                                        break;
                                    default:
                                        YQL_ENSURE(false, "Unsupported row operation mode: " << (ui32)operation);
                                }
                            };

                            addRequest(std::move(stageInfo.Meta.ShardKey));
                            switch (operation) {
                                case TKeyDesc::ERowOperation::Update:
                                case TKeyDesc::ERowOperation::Erase:
                                    for (auto& indexMeta : stageInfo.Meta.IndexMetas) {
                                        indexMeta.ShardKey = ExtractKey(indexMeta.TableId, indexMeta.TableConstInfo->KeyColumnTypes, operation);
                                        addRequest(std::move(indexMeta.ShardKey));
                                    }
                                    break;
                                default:
                                    break;
                            }
                        }
                    } else if (!ResolvingNamesFinished) {
                        // CTAS
                        YDB_LOG_ENSURE(!stageInfo.Meta.TableId);
                        YDB_LOG_ENSURE(stageInfo.Meta.TablePath);
                        const auto splittedPath = SplitPath(stageInfo.Meta.TablePath);
                        const auto canonizedPath = CanonizePath(splittedPath);
                        if (TableRequestPathes.find(canonizedPath) == TableRequestPathes.end()) {
                            auto& entry = requestNavigate->ResultSet.emplace_back();
                            entry.Path = std::move(splittedPath);
                            entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByPath;
                            entry.Operation = NSchemeCache::TSchemeCacheNavigate::EOp::OpTable;
                        }

                        TableRequestPathes[canonizedPath].emplace_back(pair.first);
                        if (requestNavigate->DatabaseName.empty()) {
                            requestNavigate->DatabaseName = TasksGraph.GetMeta().Database;
                        }
                    } else if (!SkipUnresolvedNames) {
                        // CTAS
                        YDB_LOG_ENSURE(stageInfo.Meta.TableId);
                        YDB_LOG_ENSURE(stageInfo.Meta.TablePath);

                        TablePathsById.emplace(stageInfo.Meta.TableId, stageInfo.Meta.TablePath);

                        if (stageInfo.Meta.TableKind == ETableKind::Olap) {
                            if (TableRequestIds.find(stageInfo.Meta.TableId) == TableRequestIds.end()) {
                                auto& navEntry = requestNavigate->ResultSet.emplace_back();
                                navEntry.TableId = stageInfo.Meta.TableId;
                                navEntry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByTableId;
                                navEntry.Operation = NSchemeCache::TSchemeCacheNavigate::EOp::OpTable;
                            }
                            TableRequestIds[stageInfo.Meta.TableId].emplace_back(pair.first);
                        }

                        auto& entry = request->ResultSet.emplace_back(std::move(stageInfo.Meta.ShardKey));
                        entry.UserData = EncodeStageInfo(stageInfo);
                        YDB_LOG_ENSURE(operation == TKeyDesc::ERowOperation::Update); // CTAS is Update operation
                        entry.Access = NACLib::EAccessRights::UpdateRow;
                    }
                }
            }
        }

        if (!ResolvingNamesFinished) {
            MetadataSpan = MakeQueryPhaseTraceSpan(TComponentTracingLevels::TQueryProcessor::Detailed,
                NWilson::TTraceId(TraceId), {
                    .Name = "Metadata",
                    .Phase = "ResolveMetadata",
                    .ActorType = "TKqpTableResolver",
                    .Component = "KqpExecuter.Prepare",
                    .PeerActorType = "SchemeCache",
                }, NWilson::EFlags::AUTO_END);
            Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(requestNavigate.release()),
                0, 0, MetadataSpan.GetTraceId());
            Become(&TKqpTableResolver::ResolveNamesState);
            return;
        }

        if (requestNavigate->ResultSet.size()) {
            MetadataSpan = MakeQueryPhaseTraceSpan(TComponentTracingLevels::TQueryProcessor::Detailed,
                NWilson::TTraceId(TraceId), {
                    .Name = "Metadata",
                    .Phase = "ResolveMetadata",
                    .ActorType = "TKqpTableResolver",
                    .Component = "KqpExecuter.Prepare",
                    .PeerActorType = "SchemeCache",
                }, NWilson::EFlags::AUTO_END);
            Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(requestNavigate.release()),
                0, 0, MetadataSpan.GetTraceId());
        } else {
            NavigationFinished = true;
        }
        PartitioningSpan = MakeQueryPhaseTraceSpan(TComponentTracingLevels::TQueryProcessor::Detailed,
            NWilson::TTraceId(TraceId), {
                .Name = "Partitioning",
                .Phase = "ResolvePartitioning",
                .ActorType = "TKqpTableResolver",
                .Component = "KqpExecuter.Prepare",
                .PeerActorType = "SchemeCache",
            }, NWilson::EFlags::AUTO_END);
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvResolveKeySet(request),
            0, 0, PartitioningSpan.GetTraceId());
        Become(&TKqpTableResolver::ResolveKeysState);
    }

private:
    THolder<TKeyDesc> ExtractKey(const TTableId& table, const TVector<NScheme::TTypeInfo>& keyTypes, TKeyDesc::ERowOperation operation) {
        auto range = GetFullRange(keyTypes.size());
        return MakeHolder<TKeyDesc>(table, range.ToTableRange(), operation, keyTypes, TVector<TKeyDesc::TColumnOp>{});
    }

    static TSerializedTableRange GetFullRange(ui32 columnsCount) {
        TVector<TCell> fromValues(columnsCount);
        TVector<TCell> toValues;

        return TSerializedTableRange(fromValues, /* inclusiveFrom */ true, toValues, /* inclusiveTo */ false);
    }

    static uintptr_t EncodeStageInfo(TKqpTasksGraph::TStageInfoType& stageInfo) {
        return reinterpret_cast<uintptr_t>(&stageInfo);
    }

    static TKqpTasksGraph::TStageInfoType& DecodeStageInfo(uintptr_t userData) {
        return *reinterpret_cast<TKqpTasksGraph::TStageInfoType*>(userData);
    }

private:
    void UnexpectedEvent(const TString& state, ui32 eventType) {
        YDB_LOG_CRIT("TKqpTableResolver received unexpected event",
            {"txId", TxId},
            {"eventType", eventType},
            {"state", state},
            {"selfId", SelfId()});
        auto issue = NYql::YqlIssue({}, NYql::TIssuesIds::UNEXPECTED, "Internal error while executing transaction.");
        ReplyErrorAndDie(Ydb::StatusIds::INTERNAL_ERROR, std::move(issue));
    }

    void ReplyErrorAndDie(Ydb::StatusIds::StatusCode status, TIssue&& issue) {
        EndQueryTraceSpan(MetadataSpan, status);
        EndQueryTraceSpan(PartitioningSpan, status);
        auto replyEv = std::make_unique<TEvKqpExecuter::TEvTableResolveStatus>();
        replyEv->Status = status;
        replyEv->Issues.AddIssue(std::move(issue));
        replyEv->CpuTime = CpuTime;
        Send(Owner, replyEv.release());
        PassAway();
    }

    void TryFinish() {
        if (!NavigationFinished || !ResolvingFinished) {
            return;
        }
        auto replyEv = std::make_unique<TEvKqpExecuter::TEvTableResolveStatus>();
        replyEv->CpuTime = CpuTime;

        Send(Owner, replyEv.release());
        PassAway();
    }

private:
    NWilson::TSpan MetadataSpan;
    NWilson::TSpan PartitioningSpan;
    const TActorId Owner;
    const ui64 TxId;
    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    THashMap<TTableId, TVector<TStageId>> TableRequestIds;
    THashMap<TString, TVector<TStageId>> TableRequestPathes;
    THashMap<TTableId, TString> TablePathsById;
    const bool SkipUnresolvedNames;
    bool ResolvingNamesFinished = false;
    bool NavigationFinished = false;
    bool ResolvingFinished = false;

    // TODO: TableResolver should not populate TasksGraph as it's not related to its job (bad API).
    TKqpTasksGraph& TasksGraph;
    NWilson::TTraceId TraceId;

    bool ShouldTerminate = false;
    TMaybe<ui32> GotUnexpectedEvent;
    TDuration CpuTime;
};

} // anonymous namespace

NActors::IActor* CreateKqpTableResolver(const TActorId& owner, ui64 txId,
    const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, TKqpTasksGraph& tasksGraph, bool skipUnknownNames, NWilson::TTraceId traceId) {
    return new TKqpTableResolver(owner, txId, userToken, tasksGraph, skipUnknownNames, std::move(traceId));
}

} // namespace NKikimr::NKqp
