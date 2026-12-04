#include "yql_kikimr_provider_impl.h"

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_opt_utils.h>

#include <util/generic/algorithm.h>
#include <util/string/join.h>
#include <util/string/split.h>

#include <array>
#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/provider/yql_kikimr_expr_nodes.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/core/kqp/tracing/kqp_compile_trace.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/scheme/scheme_tabledefs.h>
#include <ydb/public/lib/scheme_types/scheme_type_id.h>

#include <yql/essentials/parser/pg_wrapper/interface/type_desc.h>
#include <yql/essentials/providers/common/proto/gateways_config.pb.h>
#include <yql/essentials/providers/common/provider/yql_provider.h>
#include <yql/essentials/providers/common/schema/expr/yql_expr_schema.h>
#include <yql/essentials/providers/common/transform/yql_visit.h>
#include <yql/essentials/providers/result/provider/yql_result_provider.h>
#include <yql/essentials/utils/parse_double.h>

namespace NYql {

using namespace NNodes;

namespace {

const TStringBuf CommitModeFlush = "flush";
const TStringBuf CommitModeRollback = "rollback";
const TStringBuf CommitModeScheme = "scheme";

struct TKikimrData {
    THashSet<TStringBuf> DataSourceNames;
    THashSet<TStringBuf> DataSinkNames;

    THashSet<TStringBuf> CommitModes;
    THashSet<TStringBuf> SupportedEffects;

    TYdbOperations SchemeOps;
    TYdbOperations DataOps;
    TYdbOperations ModifyOps;
    TYdbOperations ReadOps;

    TMap<TString, NKikimr::NUdf::EDataSlot> SystemColumns;

    TKikimrData() {
        DataSourceNames.insert(TKiReadTable::CallableName());
        DataSourceNames.insert(TKiReadTableScheme::CallableName());
        DataSourceNames.insert(TKiReadTableList::CallableName());
        DataSourceNames.insert(TKiChecksumTable::CallableName());

        DataSinkNames.insert(TKiAlterDatabase::CallableName());

        DataSinkNames.insert(TKiWriteTable::CallableName());
        DataSinkNames.insert(TKiUpdateTable::CallableName());
        DataSinkNames.insert(TKiDeleteTable::CallableName());
        DataSinkNames.insert(TKiCreateTable::CallableName());
        DataSinkNames.insert(TKiAlterTable::CallableName());
        DataSinkNames.insert(TKiDropTable::CallableName());
        DataSinkNames.insert(TKiTruncateTable::CallableName());
        DataSinkNames.insert(TKiCreateTopic::CallableName());
        DataSinkNames.insert(TKiAlterTopic::CallableName());
        DataSinkNames.insert(TKiDropTopic::CallableName());
        DataSinkNames.insert(TKiCreateReplication::CallableName());
        DataSinkNames.insert(TKiAlterReplication::CallableName());
        DataSinkNames.insert(TKiDropReplication::CallableName());
        DataSinkNames.insert(TKiCreateTransfer::CallableName());
        DataSinkNames.insert(TKiAlterTransfer::CallableName());
        DataSinkNames.insert(TKiDropTransfer::CallableName());
        DataSinkNames.insert(TKiCreateUser::CallableName());
        DataSinkNames.insert(TKiModifyPermissions::CallableName());
        DataSinkNames.insert(TKiAlterUser::CallableName());
        DataSinkNames.insert(TKiDropUser::CallableName());
        DataSinkNames.insert(TKiUpsertObject::CallableName());
        DataSinkNames.insert(TKiCreateObject::CallableName());
        DataSinkNames.insert(TKiAlterObject::CallableName());
        DataSinkNames.insert(TKiDropObject::CallableName());
        DataSinkNames.insert(TKiKillSession::CallableName());
        DataSinkNames.insert(TKiCreateGroup::CallableName());
        DataSinkNames.insert(TKiAlterGroup::CallableName());
        DataSinkNames.insert(TKiRenameGroup::CallableName());
        DataSinkNames.insert(TKiDropGroup::CallableName());
        DataSinkNames.insert(TKiDataQueryBlock::CallableName());
        DataSinkNames.insert(TKiDataQueryBlocks::CallableName());
        DataSinkNames.insert(TKiExecDataQuery::CallableName());
        DataSinkNames.insert(TKiEffects::CallableName());
        DataSinkNames.insert(TPgDropObject::CallableName());
        DataSinkNames.insert(TKiReturningList::CallableName());
        DataSinkNames.insert(TKiCreateSequence::CallableName());
        DataSinkNames.insert(TKiDropSequence::CallableName());
        DataSinkNames.insert(TKiAlterSequence::CallableName());
        DataSinkNames.insert(TKiAnalyzeTable::CallableName());
        DataSinkNames.insert(TKiCreateBackupCollection::CallableName());
        DataSinkNames.insert(TKiAlterBackupCollection::CallableName());
        DataSinkNames.insert(TKiDropBackupCollection::CallableName());
        DataSinkNames.insert(TKiBackup::CallableName());
        DataSinkNames.insert(TKiBackupIncremental::CallableName());
        DataSinkNames.insert(TKiRestore::CallableName());
        DataSinkNames.insert(TKiCreateSecret::CallableName());
        DataSinkNames.insert(TKiAlterSecret::CallableName());
        DataSinkNames.insert(TKiDropSecret::CallableName());

        CommitModes.insert(CommitModeFlush);
        CommitModes.insert(CommitModeRollback);
        CommitModes.insert(CommitModeScheme);

        SupportedEffects.insert(TKiWriteTable::CallableName());
        SupportedEffects.insert(TKiUpdateTable::CallableName());
        SupportedEffects.insert(TKiDeleteTable::CallableName());
        SupportedEffects.insert(TKiTruncateTable::CallableName());

        ModifyOps =
            TYdbOperation::Upsert |
            TYdbOperation::Replace |
            TYdbOperation::Update |
            TYdbOperation::UpdateOn |
            TYdbOperation::Delete |
            TYdbOperation::DeleteOn |
            TYdbOperation::InsertRevert |
            TYdbOperation::InsertAbort;

        ReadOps =
            TYdbOperation::Select |
            TYdbOperation::Update |
            TYdbOperation::Delete |
            TYdbOperation::InsertRevert |
            TYdbOperation::InsertAbort |
            TYdbOperation::UpdateOn; // TODO: KIKIMR-3206

        DataOps = ModifyOps | ReadOps;

        SchemeOps =
            TYdbOperation::AlterDatabase |
            TYdbOperation::CreateTable |
            TYdbOperation::DropTable |
            TYdbOperation::AlterTable |
            TYdbOperation::CreateTopic |
            TYdbOperation::AlterTopic |
            TYdbOperation::DropTopic |
            TYdbOperation::CreateReplication |
            TYdbOperation::AlterReplication |
            TYdbOperation::DropReplication |
            TYdbOperation::CreateTransfer |
            TYdbOperation::AlterTransfer |
            TYdbOperation::DropTransfer |
            TYdbOperation::CreateUser |
            TYdbOperation::AlterUser |
            TYdbOperation::DropUser |
            TYdbOperation::CreateGroup |
            TYdbOperation::AlterGroup |
            TYdbOperation::DropGroup |
            TYdbOperation::RenameGroup |
            TYdbOperation::ModifyPermission |
            TYdbOperation::CreateBackupCollection |
            TYdbOperation::AlterBackupCollection |
            TYdbOperation::DropBackupCollection |
            TYdbOperation::Backup |
            TYdbOperation::BackupIncremental |
            TYdbOperation::Restore |
            TYdbOperation::CreateSecret |
            TYdbOperation::AlterSecret |
            TYdbOperation::DropSecret |
            TYdbOperation::TruncateTable;

        SystemColumns = {
            {NKikimr::YqlPartitionColumnName, NKikimr::NUdf::EDataSlot::Uint64}
        };
    }
};

} // anonymous namespace

TKikimrQueryContext::TKikimrQueryContext(const NKikimr::NMiniKQL::IFunctionRegistry* functionRegistry,
    TIntrusivePtr<ITimeProvider> timeProvider, TIntrusivePtr<IRandomProvider> randomProvider)
    : QueryData(std::make_shared<NKikimr::NKqp::TQueryData>(functionRegistry, timeProvider, randomProvider))
{}

TKikimrQueryContext::~TKikimrQueryContext() = default;

void RecordFdwTableKey(TKikimrQueryContext& query, const TExprNode& key, TString path) {
    path = NKikimr::CanonizePath(path);
    if (NKikimr::NKqp::IsFdwTablePath(path)) {
        query.FdwTableKeys.emplace(key.UniqueId(), std::move(path));
    }
}

TExprNode::TPtr NormalizeFdwProgram(TKikimrQueryContext& query, const TKiDataQueryBlocks& blocks, TExprContext& ctx) {
    auto program = std::move(query.FdwPlanProgram);
    auto tableKeys = std::move(query.FdwTableKeys);
    if (!program || tableKeys.empty() || blocks.ArgCount() != 1) {
        return {};
    }
    const auto block = blocks.Arg(0);
    if (block.Results().Size() + block.Effects().ArgCount() != 1
        || (block.Effects().ArgCount() && !block.Effects().Arg(0).Maybe<TKiWriteTable>()
            && !block.Effects().Arg(0).Maybe<TKiUpdateTable>() && !block.Effects().Arg(0).Maybe<TKiDeleteTable>())) {
        return {};
    }

    // The provider already resolved each table operation and its table key. Use those
    // identities to replace only table tags, preserving VIEW, literals and PRAGMAs.
    THashMap<TString, size_t> slots;
    TVector<TString> paths;
    for (const auto& operation : block.Operations()) {
        if (!operation.Operation().Ref().IsAtom({"Select", "Upsert", "Update", "Delete", "InsertRevert",
                                                 "InsertAbort", "UpdateOn", "DeleteOn"})) {
            return {};
        }
        auto path = NKikimr::CanonizePath(operation.Table().StringValue());
        if (slots.emplace(path, paths.size()).second) {
            paths.push_back(std::move(path));
        }
    }

    TNodeOnNodeOwnedMap substitutions;
    bool supported = true;
    VisitExpr(program, [&](const TExprNode::TPtr& node) {
        if (const auto* resolved = tableKeys.FindPtr(node->UniqueId())) {
            const auto& path = *resolved;
            if (const auto* slot = slots.FindPtr(path)) {
                auto tableTag = ctx.NewCallable(node->Pos(), "FdwTableSlot", {
                    ctx.NewAtom(node->Pos(), NKikimr::ExtractParent(path)), ctx.NewAtom(node->Pos(), ToString(*slot))});
                substitutions[node.Get()] = ctx.ChangeChild(*node, 0, std::move(tableTag));
            }
            return false;
        }
        // External providers have their own schema dependencies.
        if (auto source = TMaybeNode<TCoDataSource>(node)) {
            supported &= source.Cast().Category().Ref().IsAtom({"kikimr", "config", "ydb"});
        } else if (auto sink = TMaybeNode<TCoDataSink>(node)) {
            supported &= sink.Cast().Category().Ref().IsAtom({"kikimr", "result"});
        } else if (node->IsCallable({"EvaluateExpr", "EvaluateAtom", "EvaluateType"})) {
            supported = false;
        }
        return supported;
    });
    if (!supported || substitutions.empty()) {
        return {};
    }
    query.FdwPlan->Paths = std::move(paths);
    return ctx.ReplaceNodes(std::move(program), substitutions);
}

void TKikimrQueryContext::Reset() {
    FdwPlan.reset();
    FdwPlanProgram.Reset();
    FdwTableKeys.clear();
    PrepareOnly = false;
    SuppressDdlChecks = false;
    StatsMode = EKikimrStatsMode::None;
    Type = EKikimrQueryType::Unspecified;
    IsolateEffects = false;
    Deadlines = {};
    Limits = {};

    PreparingQuery.reset();
    PreparedQuery.reset();
    QueryData->Clear();

    Results.clear();
    InProgress.clear();
    ExecutionOrder.clear();

    RlPath.Clear();
    RpcCtx.reset();
    TranslationSettings = NSQLTranslation::TTranslationSettings();
    CompileTrace.Reset();
}

namespace {

// tablePath is the key of the table in tables: temporary tables and FDW slots are already resolved.
template <typename TTables>
auto FindExistingTable(TTables& tables, const TString& cluster, const TString& tablePath, TPositionHandle pos, TExprContext& ctx)
{
    auto* desc = tables.FindPtr(std::make_pair(cluster, tablePath));
    if (!desc || (desc->GetTableType() == ETableType::Table && !desc->DoesExist())) {
        ctx.AddError(YqlIssue(ctx.GetPosition(pos), TIssuesIds::KIKIMR_SCHEME_ERROR, TStringBuilder()
            << "Cannot find table '" << NCommon::FullTableName(cluster, tablePath)
            << "' because it does not exist or you do not have access permissions."
            << " Please check correctness of table path and user permissions."));
        desc = nullptr;
    }
    return desc;
}

} // namespace

TKikimrTableDescription* TKikimrTablesData::EnsureTableExists(const TString& cluster, const TString& table,
    TPositionHandle pos, TExprContext& ctx)
{
    return FindExistingTable(Tables, cluster, TableKey(table), pos, ctx);
}

const TKikimrTableDescription* TKikimrTablesData::EnsureTableExists(const TString& cluster, const TString& table,
    TPositionHandle pos, TExprContext& ctx) const
{
    return FindExistingTable(Tables, cluster, TableKey(table), pos, ctx);
}

TKikimrTableDescription& TKikimrTablesData::GetOrAddTable(const TString& cluster, const TString& database,
        const TString& table, ETableType tableType, bool sysViewRewritten) {
    const TString tablePath = TableKey(table);

    if (!Tables.FindPtr(std::make_pair(cluster, tablePath))) {
        auto& desc = Tables[std::make_pair(cluster, tablePath)];

        TString error;
        std::pair<TString, TString> pathPair;
        if (NKikimr::TrySplitPathByDb(tablePath, database, pathPair, error)) {
            desc.RelativePath = pathPair.second;
        }
        desc.SetTableType(tableType);

        desc.SetSysViewRewritten(sysViewRewritten);

        return desc;
    }

    return Tables[std::make_pair(cluster, tablePath)];
}

TKikimrTableDescription& TKikimrTablesData::GetTable(const TString& cluster, const TString& table) {
    const TString tablePath = TableKey(table);

    auto desc = Tables.FindPtr(std::make_pair(cluster, tablePath));
    YQL_ENSURE(desc, "Unexpected empty metadata, cluster '" << cluster << "', table '" << table << "'");

    return *desc;
}

bool TKikimrTablesData::IsTableImmutable(const TStringBuf& cluster, const TStringBuf& path) {
    auto mainTableImpl = GetMainTableIfTableIsImplTableOfIndex(cluster, path);
    if (mainTableImpl) {
        for (const auto& index: mainTableImpl->Metadata->Indexes) {
            if (TIndexDescription::IsVectorIndex(index.Type)) {
                const auto levelTablePath = TStringBuilder() << mainTableImpl->Metadata->Name << "/" << index.Name << "/" << NKikimr::NTableIndex::NKMeans::LevelTable;
                if (path == levelTablePath) {
                    return true;
                }
                if (index.Type == TIndexDescription::EType::GlobalSyncHnsw) {
                    // HNSW postings and prefix groups are maintained by DML.
                    continue;
                }
                const auto postingTablePath = TStringBuilder() << mainTableImpl->Metadata->Name << "/" << index.Name << "/" << NKikimr::NTableIndex::NKMeans::PostingTable;
                const auto prefixTablePath = TStringBuilder() << mainTableImpl->Metadata->Name << "/" << index.Name << "/" << NKikimr::NTableIndex::NKMeans::PrefixTable;
                if (path == postingTablePath || path == prefixTablePath) {
                    return true;
                }
            }
        }
    }
    return false;
}

const TKikimrTableDescription& TKikimrTablesData::ExistingTable(const TStringBuf& cluster,
    const TStringBuf& table) const
{
    const TString tablePath = TableKey(table);

    auto desc = Tables.FindPtr(std::make_pair(TString(cluster), tablePath));
    YQL_ENSURE(desc);
    YQL_ENSURE(desc->DoesExist());

    return *desc;
}

TString TKikimrTablesData::TableKey(TStringBuf table) const {
    if (TempTablesState) {
        auto tempTableInfoIt = TempTablesState->FindInfo(table, true);
        if (tempTableInfoIt != TempTablesState->TempTables.end()) {
            return tempTableInfoIt->first;
        }
    }
    if (!FdwSlots.empty()) {
        // After BindFdwSlots the graph names real tables while the entries keep their slot keys.
        const auto canonical = NKikimr::CanonizePath(TString(table));
        for (const auto& [realPath, slotPath] : FdwSlots) {
            if (canonical == realPath) {
                return slotPath;
            }
            if (canonical.size() > realPath.size() && canonical[realPath.size()] == '/' && canonical.StartsWith(realPath)) {
                return slotPath + canonical.substr(realPath.size());
            }
        }
    }
    return TString(table);
}

TString TKikimrTablesData::ResolveFdwSlotPath(TStringBuf path) const {
    if (FdwPoolNames.empty()) {
        return TString(path);
    }
    auto parts = StringSplitter(path).Split('/').ToList<TStringBuf>();
    bool replaced = false;
    for (auto& part : parts) {
        const auto slot = NKikimr::NKqp::FdwSlotOfName(part);
        if (slot && *slot < FdwPoolNames.size()) {
            part = FdwPoolNames[*slot];
            replaced = true;
        }
    }
    return replaced ? JoinSeq("/", parts) : TString(path);
}

void TKikimrTablesData::RecordFdwSlot(const TString& slotPath, const TString& realPath) {
    FdwSlots[NKikimr::CanonizePath(realPath)] = slotPath;
}

void TKikimrTablesData::BindFdwSlots() {
    for (auto& [key, desc] : Tables) {
        if (desc.Metadata) {
            desc.Metadata->Name = ResolveFdwSlotPath(desc.Metadata->Name);
        }
    }
}

void TKikimrTablesData::AddIndexImplTableToMainTableMapping(const TString& mainTable, const TString& indexTable) {
    auto [it, success] = IndexTableToMainTable.emplace(indexTable, mainTable);
    if (!success) {
        YQL_ENSURE(it->second == mainTable);
    }
}

std::optional<TString> TKikimrTablesData::GetTempTablePath(const TStringBuf& table) const {
    if (!TempTablesState) {
        return std::nullopt;
    }

    auto tempTableInfoIt = TempTablesState->FindInfo(table, false);

    if (tempTableInfoIt != TempTablesState->TempTables.end()) {
        return NKikimr::NKqp::GetTempTablePath(TempTablesState->Database, TempTablesState->TempDirName, tempTableInfoIt->first);
    }
    return std::nullopt;
}

bool TKikimrTableDescription::Load(TExprContext& ctx, bool withSystemColumns) {
    ColumnTypes.clear();
    DefaultExpressionLambdas.clear();

    TVector<const TItemExprType*> items;
    for (auto pair : Metadata->Columns) {
        auto& column = pair.second;
        const TTypeAnnotationNode *type;
        switch (column.TypeInfo.GetTypeId()) {
        case NKikimr::NScheme::NTypeIds::Pg: {
            type = ctx.MakeType<TPgExprType>(NKikimr::NPg::PgTypeIdFromTypeDesc(column.TypeInfo.GetPgTypeDesc()));
            break;
        }
        case NKikimr::NScheme::NTypeIds::Decimal: {
            const NKikimr::NScheme::TDecimalType& decimal = column.TypeInfo.GetDecimalType();
            type = ctx.MakeType<TDataExprParamsType>(EDataSlot::Decimal, ToString(decimal.GetPrecision()), ToString(decimal.GetScale()));
            if (!column.NotNull)
                type = ctx.MakeType<TOptionalExprType>(type);
            break;
        }
        default: {
            type = ctx.MakeType<TDataExprType>(NKikimr::NUdf::GetDataSlot(column.Type));
            if (!column.NotNull)
                type = ctx.MakeType<TOptionalExprType>(type);
            break;
        }
        }


        items.push_back(ctx.MakeType<TItemExprType>(column.Name, type));

        auto insertResult = ColumnTypes.insert(std::make_pair(column.Name, type));
        YQL_ENSURE(insertResult.second);
    }

    if (withSystemColumns) {
        for (const auto& [name, type] : KikimrSystemColumns()) {
            const TOptionalExprType* optType = ctx.MakeType<TOptionalExprType>(ctx.MakeType<TDataExprType>(type));
            items.push_back(ctx.MakeType<TItemExprType>(name, optType));

            auto insertResult = ColumnTypes.insert(std::make_pair(name, optType));
            YQL_ENSURE(insertResult.second);
        }
    }

    SchemeNode = ctx.MakeType<TStructExprType>(items);
    return true;
}

TMaybe<ui32> TKikimrTableDescription::GetKeyColumnIndex(const TString& name) const {
    auto it = std::find(Metadata->KeyColumnNames.begin(), Metadata->KeyColumnNames.end(), name);
    return it == Metadata->KeyColumnNames.end()
        ? TMaybe<ui32>()
        : it - Metadata->KeyColumnNames.begin();
}

const TTypeAnnotationNode* TKikimrTableDescription::GetColumnType(const TString& name) const {
    auto* type = ColumnTypes.FindPtr(name);
    if (!type) {
        return nullptr;
    }

    return *type;
}

bool TKikimrTableDescription::DoesExist() const {
    return Metadata->DoesExist;
}

void TKikimrTableDescription::ToYson(NYson::TYsonWriter& writer) const {
    YQL_ENSURE(Metadata);

    auto& meta = *Metadata;

    writer.OnBeginMap();
    writer.OnKeyedItem(TStringBuf("Cluster"));
    writer.OnStringScalar(meta.Cluster);
    writer.OnKeyedItem(TStringBuf("Name"));
    writer.OnStringScalar(meta.Name);
    writer.OnKeyedItem(TStringBuf("Id"));
    writer.OnStringScalar(meta.PathId.ToString());

    writer.OnKeyedItem(TStringBuf("DoesExist"));
    writer.OnBooleanScalar(DoesExist());
    writer.OnKeyedItem(TStringBuf("IsSorted"));
    writer.OnBooleanScalar(true);
    writer.OnKeyedItem(TStringBuf("IsDynamic"));
    writer.OnBooleanScalar(true);
    writer.OnKeyedItem(TStringBuf("UniqueKeys"));
    writer.OnBooleanScalar(true);
    writer.OnKeyedItem(TStringBuf("CanWrite"));
    writer.OnBooleanScalar(true);
    writer.OnKeyedItem(TStringBuf("IsRealData"));
    writer.OnBooleanScalar(true);
    writer.OnKeyedItem(TStringBuf("YqlCompatibleSchema"));
    writer.OnBooleanScalar(true);

    writer.OnKeyedItem(TStringBuf("RecordsCount"));
    writer.OnInt64Scalar(meta.RecordsCount);
    writer.OnKeyedItem(TStringBuf("DataSize"));
    writer.OnInt64Scalar(meta.DataSize);
    writer.OnKeyedItem(TStringBuf("MemorySize"));
    writer.OnInt64Scalar(meta.MemorySize);
    writer.OnKeyedItem(TStringBuf("ChunkCount"));
    writer.OnInt64Scalar(meta.ShardsCount);

    writer.OnKeyedItem(TStringBuf("AccessTime"));
    writer.OnInt64Scalar(meta.LastAccessTime.Seconds());
    writer.OnKeyedItem(TStringBuf("ModifyTime"));
    writer.OnInt64Scalar(meta.LastUpdateTime.Seconds());

    writer.OnKeyedItem("Fields");
    writer.OnBeginList();
    {
        for (auto& item: SchemeNode->GetItems()) {
            writer.OnListItem();

            auto name = item->GetName();
            writer.OnBeginMap();

            writer.OnKeyedItem("Name");
            writer.OnStringScalar(name);

            writer.OnKeyedItem("Type");
            NCommon::WriteTypeToYson(writer, item->GetItemType());

            TMaybe<ui32> keyIndex = GetKeyColumnIndex(TString(name));

            writer.OnKeyedItem("ClusterSortOrder");
            writer.OnBeginList();
            if (keyIndex.Defined()) {
                writer.OnListItem();
                writer.OnInt64Scalar(*keyIndex);
            }
            writer.OnEndList();

            writer.OnKeyedItem("Ascending");
            writer.OnBeginList();
            if (keyIndex.Defined()) {
                writer.OnListItem();
                writer.OnBooleanScalar(true);
            }
            writer.OnEndList();

            writer.OnEndMap();
        }
    }
    writer.OnEndList();

    writer.OnKeyedItem("RowType");
    NCommon::WriteTypeToYson(writer, SchemeNode);

    writer.OnEndMap();
}

bool TKikimrKey::Extract(const TExprNode& key) {
    if (key.IsCallable("MrTableConcat")) {
        Ctx.AddError(TIssue(Ctx.GetPosition(key.Pos()), "CONCAT is not supported on Kikimr clusters."));
        return false;
    }

    if (!key.IsCallable("Key")) {
        Ctx.AddError(TIssue(Ctx.GetPosition(key.Pos()), "Expected key"));
        return false;
    }

    const auto& tagName = key.Child(0)->Child(0)->Content();
    if (tagName == "table") {
        KeyType = Type::Table;
        const TExprNode* nameNode = key.Child(0)->Child(1);

        if (nameNode->IsCallable("MrTableRange") || nameNode->IsCallable("MrTableRangeStrict")) {
            Ctx.AddError(TIssue(Ctx.GetPosition(key.Pos()), "RANGE is not supported on Kikimr clusters."));
            return false;
        }

        if (!nameNode->IsCallable("String")) {
            Ctx.AddError(TIssue(Ctx.GetPosition(key.Pos()), "Expected String as table key."));
            return false;
        }

        Target = nameNode->Child(0)->Content();
    } else if (tagName == "tablescheme") {
        KeyType = Type::TableScheme;
        Target = key.Child(0)->Child(1)->Child(0)->Content();
    } else if (tagName == "tablelist") {
        KeyType = Type::TableList;
        Target = key.Child(0)->Child(1)->Child(0)->Content();
    } else if (tagName == "role") {
        KeyType = Type::Role;
        Target = key.Child(0)->Child(1)->Child(0)->Content();
    } else if (tagName == "objectId") {
        KeyType = Type::Object;
        Target = key.Child(0)->Child(1)->Child(0)->Content();
        ObjectType = key.Child(1)->Child(1)->Child(0)->Content();
    } else if (tagName == "topic") {
        KeyType = Type::Topic;
        const TExprNode* nameNode = key.Child(0)->Child(1);
        if (!nameNode->IsCallable("String")) {
            Ctx.AddError(TIssue(Ctx.GetPosition(key.Pos()), "Expected String as topic key."));
            return false;
        }
        Target = nameNode->Child(0)->Content();
    } else if (tagName == "replication") {
        KeyType = Type::Replication;
        const TExprNode* nameNode = key.Child(0)->Child(1);
        if (!nameNode->IsCallable("String")) {
            Ctx.AddError(TIssue(Ctx.GetPosition(key.Pos()), "Expected String as replication key."));
            return false;
        }
        Target = nameNode->Child(0)->Content();
    } else if (tagName == "transfer") {
        KeyType = Type::Transfer;
        const TExprNode* nameNode = key.Child(0)->Child(1);
        if (!nameNode->IsCallable("String")) {
            Ctx.AddError(TIssue(Ctx.GetPosition(key.Pos()), "Expected String as transfer key."));
            return false;
        }
        Target = nameNode->Child(0)->Content();
    } else if(tagName == "permission") {
        KeyType = Type::Permission;
        Target = key.Child(0)->Child(1)->Child(0)->Content();
    } else if (tagName == "sequence") {
        KeyType = Type::Sequence;
        Target = key.Child(0)->Child(1)->Child(0)->Content();
    } else if (tagName == "pgObject") {
        KeyType = Type::PGObject;
        Target = key.Child(0)->Child(1)->Child(0)->Content();
        ObjectType = key.Child(0)->Child(2)->Child(0)->Content();
    } else if (tagName == "backupCollection" || tagName == "backup" || tagName == "restore") {
        KeyType = Type::BackupCollection;
        Target = key.Child(0)->Child(1)->Child(0)->Content();
        ExplicitPrefix = key.Child(0)->Child(2)->Child(0)->Content();
    } else if (tagName == "databasePath") {
        KeyType = Type::Database;
        Target = key.Child(0)->Child(1)->Child(0)->Content();
    } else if (tagName == "secret") {
        KeyType = Type::Secret;
        const TExprNode* nameNode = key.Child(0)->Child(1);
        if (!nameNode->IsCallable("String")) {
            Ctx.AddError(TIssue(Ctx.GetPosition(key.Pos()), "Expected String as secret key."));
            return false;
        }
        Target = nameNode->Child(0)->Content();
    } else {
        Ctx.AddError(TIssue(Ctx.GetPosition(key.Child(0)->Pos()), TString("Unexpected tag for kikimr key: ") + tagName));
        return false;
    }

    if (key.ChildrenSize() > 1 && KeyType != Type::Object) {
        for (ui32 i = 1; i < key.ChildrenSize(); ++i) {
            auto tag = key.Child(i)->Child(0);
            if (tag->Content() == TStringBuf("view")) {
                const TExprNode* viewNode = key.Child(i)->Child(1);
                if (viewNode->ChildrenSize() == 0 && viewNode->IsList()) {
                    View = {"", true};
                    continue;
                }
                if (!viewNode->IsCallable("String")) {
                    Ctx.AddError(TIssue(Ctx.GetPosition(viewNode->Pos()), "Expected String"));
                    return false;
                }

                if (viewNode->ChildrenSize() != 1 || !EnsureAtom(*viewNode->Child(0), Ctx)) {
                    Ctx.AddError(TIssue(Ctx.GetPosition(viewNode->Child(0)->Pos()), "Dynamic views names are not supported"));
                    return false;
                }
                if (viewNode->Child(0)->Content().empty()) {
                    Ctx.AddError(TIssue(Ctx.GetPosition(viewNode->Child(0)->Pos()), "Secondary index name must not be empty"));
                    return false;
                }

                if (View) {
                    Ctx.AddError(TIssue(Ctx.GetPosition(tag->Pos()), "Incosistent view tags"));
                    return false;
                }

                View = TViewDescription{TString(viewNode->Child(0)->Content())};
            } else if (tag->Content() == TStringBuf("primary_view")) {
                if (View) {
                    Ctx.AddError(TIssue(Ctx.GetPosition(tag->Pos()), "Incosistent view tags"));
                    return false;
                }

                View = TViewDescription{"", true};
            } else {
                Ctx.AddError(TIssue(Ctx.GetPosition(tag->Pos()), TStringBuilder() << "Unexpected tag for kikimr key child: " << tag->Content()));
                return false;
            }
        }
    }
    return true;
}

TCoAtomList BuildColumnsList(const TKikimrTableDescription& table, TPositionHandle pos,
    TExprContext& ctx, bool withSystemColumns, bool ignoreWriteOnlyColumns)
{
    TVector<TExprBase> columnsToSelect;
    for (const auto& pair : table.Metadata->Columns) {
        if (pair.second.IsBuildInProgress && ignoreWriteOnlyColumns) {
            continue;
        }

        auto atom = Build<TCoAtom>(ctx, pos)
            .Value(pair.second.Name)
            .Done();

        columnsToSelect.emplace_back(std::move(atom));
    }

    if (withSystemColumns) {
        for (const auto& pair : KikimrSystemColumns()) {
            auto atom = Build<TCoAtom>(ctx, pos)
                .Value(pair.first)
                .Done();

            columnsToSelect.emplace_back(std::move(atom));
        }
    }

    return Build<TCoAtomList>(ctx, pos)
        .Add(columnsToSelect)
        .Done();
}

TVector<NKqpProto::TKqpTableOp> TableOperationsToProto(const TCoNameValueTupleList& operations, TExprContext& ctx) {
    TVector<NKqpProto::TKqpTableOp> protoOps;
    for (const auto& op : operations) {
        auto table = TString(op.Name());
        auto tableOp = FromString<TYdbOperation>(TString(op.Value().Cast<TCoAtom>()));
        auto pos = ctx.GetPosition(op.Pos());

        NKqpProto::TKqpTableOp protoOp;
        protoOp.MutablePosition()->SetRow(pos.Row);
        protoOp.MutablePosition()->SetColumn(pos.Column);
        protoOp.SetTable(table);
        protoOp.SetOperation((ui32)tableOp);

        protoOps.push_back(protoOp);
    }

    return protoOps;
}

TVector<NKqpProto::TKqpTableOp> TableOperationsToProto(const TKiOperationList& operations, TExprContext& ctx) {
    TVector<NKqpProto::TKqpTableOp> protoOps;
    for (const auto& op : operations) {
        auto table = TString(op.Table());
        auto tableOp = FromString<TYdbOperation>(TString(op.Operation()));
        auto pos = ctx.GetPosition(op.Pos());

        NKqpProto::TKqpTableOp protoOp;
        protoOp.MutablePosition()->SetRow(pos.Row);
        protoOp.MutablePosition()->SetColumn(pos.Column);
        protoOp.SetTable(table);
        protoOp.SetOperation((ui32)tableOp);

        protoOps.push_back(protoOp);
    }

    return protoOps;
}

void FillLiteralProto(const NNodes::TCoPgConst& pgLiteral, Ydb::TypedValue& proto) {
    auto type = pgLiteral.Ref().GetTypeAnn();
    auto actualPgType = type->Cast<TPgExprType>();
    auto typeDesc = NKikimr::NPg::TypeDescFromPgTypeId(actualPgType->GetId());

    auto& protoType = *proto.mutable_type();
    auto& protoValue = *proto.mutable_value();

    protoType.mutable_pg_type()->set_type_name(NKikimr::NPg::PgTypeNameFromTypeDesc(typeDesc));
    protoType.mutable_pg_type()->set_oid(NKikimr::NPg::PgTypeIdFromTypeDesc(typeDesc));

    TString content = TString(pgLiteral.Value().Value());
    auto parseResult = NKikimr::NPg::PgNativeBinaryFromNativeText(content, typeDesc);

    protoValue.set_bytes_value(parseResult.Str.data(), parseResult.Str.size());
}

bool IsPgNullExprNode(const NNodes::TExprBase& maybeLiteral) {
    return maybeLiteral.Ptr()->IsCallable() &&
        maybeLiteral.Ptr()->Content() == "PgCast" && maybeLiteral.Ptr()->ChildrenSize() >= 1 &&
        maybeLiteral.Ptr()->Child(0)->IsCallable() && maybeLiteral.Ptr()->Child(0)->Content() == "Null";
}

bool IsYqlNullExprNode(const NNodes::TExprBase& literal) {
    return literal.Maybe<TCoNull>().IsValid() || literal.Maybe<TCoNothing>().IsValid();
}

bool IsLiteralDefaultValue(NNodes::TExprBase maybeLiteral) {
    while (auto maybeJust = maybeLiteral.Maybe<TCoJust>()) {
        maybeLiteral = maybeJust.Cast().Input();
    }
    return maybeLiteral.Maybe<TCoDataCtor>().IsValid()
        || maybeLiteral.Maybe<TCoPgConst>().IsValid()
        || IsPgNullExprNode(maybeLiteral);
}

std::optional<TString> FillLiteralProto(NNodes::TExprBase maybeLiteral, const TTypeAnnotationNode* valueType, Ydb::TypedValue& proto)
{
    if (auto maybeJust = maybeLiteral.Maybe<TCoJust>()) {
        maybeLiteral = maybeJust.Cast().Input();
    }

    if (maybeLiteral.Maybe<TCoNothing>()) {
        YQL_ENSURE(valueType);

        TString error;
        if (!SetColumnType(&RemoveOptionality(*valueType), false, *proto.mutable_type(), error)) {
            return error;
        }

        proto.mutable_value()->set_null_flag_value(NProtoBuf::NULL_VALUE);
        return std::nullopt;
    }

    if (auto literal = maybeLiteral.Maybe<TCoDataCtor>()) {
        FillLiteralProto(literal.Cast(), proto);
        return std::nullopt;
    }

    const bool isPgNull = IsPgNullExprNode(maybeLiteral);
    if (maybeLiteral.Maybe<TCoPgConst>() || isPgNull) {
        YQL_ENSURE(valueType);
        auto actualPgType = valueType->Cast<TPgExprType>();
        YQL_ENSURE(actualPgType);

        auto typeDesc = NKikimr::NPg::TypeDescFromPgTypeId(actualPgType->GetId());
        if (!typeDesc) {
            return TStringBuilder() << "Failed to parse default expr typename " << actualPgType->GetName();
        }

        if (isPgNull) {
            proto.mutable_value()->set_null_flag_value(NProtoBuf::NULL_VALUE);
        } else {
            YQL_ENSURE(maybeLiteral.Maybe<TCoPgConst>());
            auto pgConst = maybeLiteral.Cast<TCoPgConst>();
            TString content = TString(pgConst.Value().Value());
            auto parseResult = NKikimr::NPg::PgNativeBinaryFromNativeText(content, typeDesc);
            if (parseResult.Error) {
                return TStringBuilder() << "Failed to parse default expr for typename " << actualPgType->GetName()
                    << ", error reason: " << *parseResult.Error;
            }

            proto.mutable_value()->set_bytes_value(parseResult.Str);
        }

        auto* pg = proto.mutable_type()->mutable_pg_type();
        pg->set_type_name(NKikimr::NPg::PgTypeNameFromTypeDesc(typeDesc));
        pg->set_oid(NKikimr::NPg::PgTypeIdFromTypeDesc(typeDesc));
        return std::nullopt;
    }

    return TStringBuilder() << "Unsupported type of literal: " << maybeLiteral.Ptr()->Content();
}

void FillLiteralProto(const NNodes::TCoDataCtor& literal, Ydb::TypedValue& proto)
{
    auto type = literal.Ref().GetTypeAnn();

    YQL_ENSURE(type->GetKind() == ETypeAnnotationKind::Data, "unexpected type: " << type->GetKind());

    auto slot = type->Cast<TDataExprType>()->GetSlot();
    auto typeId = NKikimr::NUdf::GetDataTypeInfo(slot).TypeId;

    YQL_ENSURE(NKikimr::NScheme::NTypeIds::IsYqlType(typeId));

    auto& protoType = *proto.mutable_type();
    auto& protoValue = *proto.mutable_value();

    protoType.set_type_id((Ydb::Type::PrimitiveTypeId)typeId);

    auto value = literal.Literal().Value();

    switch (slot) {
        case EDataSlot::Bool:
            protoValue.set_bool_value(FromString<bool>(value));
            break;
        case EDataSlot::Uint8:
        case EDataSlot::Uint16:
        case EDataSlot::Uint32:
        case EDataSlot::Date:
        case EDataSlot::Datetime:
            protoValue.set_uint32_value(FromString<ui32>(value));
            break;
        case EDataSlot::Int8:
        case EDataSlot::Int16:
        case EDataSlot::Int32:
        case EDataSlot::Date32:
            protoValue.set_int32_value(FromString<i32>(value));
            break;
        case EDataSlot::Int64:
        case EDataSlot::Interval:
        case EDataSlot::Datetime64:
        case EDataSlot::Timestamp64:
        case EDataSlot::Interval64:
            protoValue.set_int64_value(FromString<i64>(value));
            break;
        case EDataSlot::Uint64:
        case EDataSlot::Timestamp:
            protoValue.set_uint64_value(FromString<ui64>(value));
            break;
        case EDataSlot::String:
            protoValue.set_bytes_value(value.data(), value.size());
            break;
        case EDataSlot::Utf8:
        case EDataSlot::Json:
        case EDataSlot::DyNumber:
        case EDataSlot::JsonDocument:
            protoValue.set_text_value(ToString(value));
            break;
        case EDataSlot::Double:
            protoValue.set_double_value(DoubleFromString(value));
            break;
        case EDataSlot::Float:
            protoValue.set_float_value(FloatFromString(value));
            break;
        case EDataSlot::Yson:
            protoValue.set_bytes_value(ToString(value));
            break;
        case EDataSlot::Decimal: {
            const auto paramsDataType = type->Cast<TDataExprParamsType>();
            auto precision = FromString<ui8>(paramsDataType->GetParamOne());
            auto scale = FromString<ui8>(paramsDataType->GetParamTwo());
            protoType.mutable_decimal_type()->set_precision(precision);
            protoType.mutable_decimal_type()->set_scale(scale);

            auto v = NDecimal::FromString(literal.Cast<TCoDecimal>().Literal().Value(), precision, scale);
            const auto p = reinterpret_cast<ui8*>(&v);
            protoValue.set_low_128(*reinterpret_cast<ui64*>(p));
            protoValue.set_high_128(*reinterpret_cast<ui64*>(p + 8));
            break;
        }
        case EDataSlot::Uuid: {
            const ui64* uuidData = reinterpret_cast<const ui64*>(value.data());
            protoValue.set_low_128(uuidData[0]);
            protoValue.set_high_128(uuidData[1]);
            break;
        }

        default:
            YQL_ENSURE(false, "Unexpected type slot " << slot);
    }
}

template<class OutputIterator>
void TableDescriptionToTableInfoImpl(const TKikimrTableDescription& desc, TYdbOperation op, OutputIterator back_inserter)
{
    YQL_ENSURE(desc.Metadata);

    auto info = NKqpProto::TKqpTableInfo();
    info.SetTableName(desc.Metadata->Name);
    info.MutableTableId()->SetOwnerId(desc.Metadata->PathId.OwnerId());
    info.MutableTableId()->SetTableId(desc.Metadata->PathId.TableId());
    info.SetSchemaVersion(desc.Metadata->SchemaVersion);

    if (desc.Metadata->Indexes) {
        info.SetHasIndexTables(true);
    }

    back_inserter = std::move(info);
    ++back_inserter;

    if (KikimrModifyOps() & op) {
        for (ui32 idxNo = 0; idxNo < desc.Metadata->Indexes.size(); ++idxNo) {
            const auto& idxDesc = desc.Metadata->Indexes[idxNo];
            if (!idxDesc.ItUsedForWrite()) {
                continue;
            }

            for (auto implTable = desc.Metadata->ImplTables[idxNo]; implTable; implTable = implTable->Next) {
                auto info = NKqpProto::TKqpTableInfo();
                info.SetTableName(implTable->Name);
                info.MutableTableId()->SetOwnerId(implTable->PathId.OwnerId());
                info.MutableTableId()->SetTableId(implTable->PathId.TableId());
                info.SetSchemaVersion(implTable->SchemaVersion);

                back_inserter = std::move(info);
                ++back_inserter;
            }
        }
    }
}

void TableDescriptionToTableInfo(const TKikimrTableDescription& desc, TYdbOperation op, NProtoBuf::RepeatedPtrField<NKqpProto::TKqpTableInfo>& infos) {
    TableDescriptionToTableInfoImpl(desc, op, google::protobuf::internal::RepeatedPtrFieldBackInsertIterator<NKqpProto::TKqpTableInfo>(&infos));
}

void TableDescriptionToTableInfo(const TKikimrTableDescription& desc, TYdbOperation op, TVector<NKqpProto::TKqpTableInfo>& infos) {
    TableDescriptionToTableInfoImpl(desc, op, std::back_inserter(infos));
}

const THashSet<TStringBuf>& KikimrDataSourceFunctions() {
    return Singleton<TKikimrData>()->DataSourceNames;
}

const THashSet<TStringBuf>& KikimrDataSinkFunctions() {
    return Singleton<TKikimrData>()->DataSinkNames;
}

const THashSet<TStringBuf>& KikimrSupportedEffects() {
    return Singleton<TKikimrData>()->SupportedEffects;
}

const THashSet<TStringBuf>& KikimrCommitModes() {
    return Singleton<TKikimrData>()->CommitModes;
}

const TStringBuf& KikimrCommitModeFlush() {
    return CommitModeFlush;
}

const TStringBuf& KikimrCommitModeRollback() {
    return CommitModeRollback;
}

const TStringBuf& KikimrCommitModeScheme() {
    return CommitModeScheme;
}

const TYdbOperations& KikimrSchemeOps() {
    return Singleton<TKikimrData>()->SchemeOps;
}

const TYdbOperations& KikimrDataOps() {
    return Singleton<TKikimrData>()->DataOps;
}

const TYdbOperations& KikimrModifyOps() {
    return Singleton<TKikimrData>()->ModifyOps;
}

const TYdbOperations& KikimrReadOps() {
    return Singleton<TKikimrData>()->ReadOps;
}

TKikimrSessionContext::TKikimrSessionContext(const NKikimr::NMiniKQL::IFunctionRegistry* functionRegistry,
    TIntrusivePtr<TKikimrConfiguration> config,
    TIntrusivePtr<ITimeProvider> timeProvider,
    TIntrusivePtr<IRandomProvider> randomProvider,
    const TIntrusiveConstPtr<NACLib::TUserToken>& userToken,
    TIntrusivePtr<TKikimrTransactionContextBase> txCtx,
    const TIntrusivePtr<NKikimr::NKqp::TUserRequestContext>& userRequestContext)
    : Configuration(config)
    , TablesData(MakeIntrusive<TKikimrTablesData>())
    , QueryCtx(MakeIntrusive<TKikimrQueryContext>(functionRegistry, timeProvider, randomProvider))
    , TxCtx(txCtx)
    , UserToken(userToken)
    , UserRequestContext(userRequestContext)
{}

TIntrusivePtr<TKikimrConfiguration> TKikimrSessionContext::ConfigPtr() {
    return Configuration;
}

TIntrusiveConstPtr<TKikimrConfiguration> TKikimrSessionContext::ConfigConstPtr() {
    return Configuration;
}

void TKikimrSessionContext::SetInternalTypeAnnTransformer(THolder<TVisitorTransformerBase>&& transformer) {
    InternalTypeAnnTransformer = std::move(transformer);
}

void TKikimrSessionContext::Reset(bool keepConfigChanges) {
    TablesData->Reset();
    QueryCtx->Reset();
    ClearTx();

    if (!keepConfigChanges) {
        Configuration->Restore();
    }
}

const TMap<TString, NKikimr::NUdf::EDataSlot>& KikimrSystemColumns() {
    return Singleton<TKikimrData>()->SystemColumns;
}

bool IsKikimrSystemColumn(const TStringBuf columnName) {
    return KikimrSystemColumns().FindPtr(columnName);
}

namespace {

struct TShowCreateSettingMapping {
    TStringBuf SettingName;
    TStringBuf PathType;
};

constexpr auto ShowCreateSettingsMap = std::to_array<TShowCreateSettingMapping>({
    {"showCreateTable", "Table"},
    {"showCreateView", "View"},
    {"showCreateExternalDataSource", "ExternalDataSource"},
    {"showCreateExternalTable", "ExternalTable"},
    {"showCreateStreamingQuery", "StreamingQuery"},
});

} // anonymous namespace

bool IsShowCreateSettingName(TStringBuf name) {
    for (const auto& entry : ShowCreateSettingsMap) {
        if (name == entry.SettingName) {
            return true;
        }
    }
    return false;
}

TStringBuf ShowCreateSettingToPathType(TStringBuf name) {
    for (const auto& entry : ShowCreateSettingsMap) {
        if (name == entry.SettingName) {
            return entry.PathType;
        }
    }
    return {};
}

TStringBuf GetShowCreateSetting(const TExprNode& settings) {
    for (const auto& entry : ShowCreateSettingsMap) {
        if (HasSetting(settings, entry.SettingName)) {
            return entry.SettingName;
        }
    }
    return {};
}

TExprNode::TPtr TryRewriteShowCreateAtIntent(const TExprNode& read, const TKikimrKey& key, bool sysViewRewritten,
    const TKikimrSessionContext& sessionCtx, TExprContext& ctx) {
    if (sysViewRewritten || read.ChildrenSize() <= TKiReadTable::idx_Settings ||
        !HasSetting(*read.Child(TKiReadTable::idx_Settings), "showCreateStreamingQuery")) {
        return {};
    }

    // Streaming queries have no table schema to load before the regular SHOW CREATE rewrite.
    const auto pos = read.Pos();
    const auto viewPath = NKikimr::CanonizePath(NKikimr::JoinPath({sessionCtx.GetDatabase(), ".sys/show_create"}));
    auto path = ctx.NewCallable(pos, "String", {ctx.NewAtom(pos, viewPath)});
    auto table = ctx.NewList(pos, {ctx.NewAtom(pos, "table"), path});
    auto args = read.ChildrenList();
    args.reserve(args.size() + 1);
    args[TKiReadBase::idx_TableKey] = ctx.NewCallable(pos, "Key", {table});
    args.push_back(ctx.NewList(pos, {ctx.NewAtom(pos, "sysViewRewritten"), ctx.NewAtom(pos, key.GetTablePath())}));
    return ctx.ChangeChildren(read, std::move(args));
}

bool ValidateTableHasIndex(TKikimrTableMetadataPtr metadata, TExprContext& ctx, const TPositionHandle& pos) {
    if (metadata->Indexes.empty()) {
        ctx.AddError(YqlIssue(ctx.GetPosition(pos), TIssuesIds::KIKIMR_SCHEME_ERROR, TStringBuilder()
                                  << "No global indexes for table " << metadata->Name));
        return false;
    }
    return true;
}
TKiDataQueryBlockSettings TKiDataQueryBlockSettings::Parse(const NNodes::TKiDataQueryBlock& node) {
    TKiDataQueryBlockSettings settings;

    for (const auto& tuple : node.Settings()) {
        auto name = tuple.Name().Value();
        if (name == HasUncommittedChangesReadSettingName) {
            settings.HasUncommittedChangesRead = true;
        }
    }

    return settings;
}

NNodes::TCoNameValueTupleList TKiDataQueryBlockSettings::BuildNode(TExprContext& ctx, TPositionHandle pos) const {
    TVector<TCoNameValueTuple> settings;

    if (HasUncommittedChangesRead) {
        settings.push_back(Build<TCoNameValueTuple>(ctx, pos)
            .Name().Build(HasUncommittedChangesReadSettingName)
            .Done());
    }

    return Build<TCoNameValueTupleList>(ctx, pos)
        .Add(settings)
        .Done();
}

TKiExecDataQuerySettings TKiExecDataQuerySettings::Parse(TKiExecDataQuery exec) {
    TKiExecDataQuerySettings settings;

    for (const auto& setting : exec.Settings()) {
        if (setting.Name() == "mode") {
            YQL_ENSURE(setting.Value().Maybe<TCoAtom>());
            settings.Mode = setting.Value().Cast<TCoAtom>();
        } else {
            settings.Other.push_back(setting);
        }
    }

    return settings;
}

TCoNameValueTupleList TKiExecDataQuerySettings::BuildNode(TExprContext& ctx, TPositionHandle pos) const {
    TVector<TCoNameValueTuple> settings(Other);

    if (Mode) {
        settings.push_back(Build<TCoNameValueTuple>(ctx, pos)
            .Name().Build("mode")
            .Value<TCoAtom>().Build(*Mode)
            .Done());
    }

    return Build<TCoNameValueTupleList>(ctx, pos)
        .Add(settings)
        .Done();
}

} // namespace NYql

namespace NSQLTranslation {

void Serialize(const TTranslationSettings& settings, NYql::NProto::TTranslationSettings& serializedSettings) {
    serializedSettings.SetPathPrefix(settings.PathPrefix);
    serializedSettings.SetSyntaxVersion(settings.SyntaxVersion);
    serializedSettings.SetAnsiLexer(settings.AnsiLexer);
    serializedSettings.SetPgParser(settings.PgParser);

    auto* pragmas = serializedSettings.MutablePragmas();
    pragmas->Clear();
    pragmas->Add(settings.Flags.begin(), settings.Flags.end());
}

void Deserialize(const NYql::NProto::TTranslationSettings& serializedSettings, TTranslationSettings& settings) {
    #define DeserializeSetting(settingName) \
        if (serializedSettings.Has##settingName()) { \
            settings.settingName = serializedSettings.Get##settingName(); \
        }

        DeserializeSetting(PathPrefix);
        if (serializedSettings.HasSyntaxVersion()) {
            // Syntax v0 settings may be persisted in old view definitions.
            settings.SyntaxVersion = serializedSettings.GetSyntaxVersion() == 0
                ? 1
                : serializedSettings.GetSyntaxVersion();
        }
        DeserializeSetting(AnsiLexer);
        DeserializeSetting(PgParser);

    #undef DeserializeSetting

    // overwrite existing pragmas
    settings.Flags.clear();
    settings.Flags.insert(serializedSettings.GetPragmas().begin(), serializedSettings.GetPragmas().end());
}

} // namespace NSQLTranslation
