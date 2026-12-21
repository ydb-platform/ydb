#include "yql_kikimr_provider_impl.h"
#include "yql_kikimr_gateway.h"

#include <ydb/core/base/table_index.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/gateway/utils/scheme_helpers.h>
#include <ydb/library/yql/providers/dq/common/yql_dq_settings.h>

#include <yql/essentials/core/dq_integration/yql_dq_integration.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/providers/common/provider/yql_provider.h>
#include <yql/essentials/providers/pg/expr_nodes/yql_pg_expr_nodes.h>
#include <yql/essentials/providers/result/expr_nodes/yql_res_expr_nodes.h>
#include <yql/essentials/utils/log/log.h>

#include <algorithm>

namespace NYql {

namespace {

using namespace NNodes;
using namespace NCommon;

TKiOperation BuildTableOpNode(const TCoAtom& cluster, const TStringBuf& table, TYdbOperation op, TPositionHandle pos,
    TExprContext& ctx)
{
    return Build<TKiOperation>(ctx, pos)
        .Cluster().Build(cluster)
        .Table().Build(table)
        .Operation<TCoAtom>().Build(ToString(op))
        .Done();
}

TKiOperation BuildYdbOpNode(const TCoAtom& cluster, TYdbOperation op, TPositionHandle pos, TExprContext& ctx) {
    return Build<TKiOperation>(ctx, pos)
        .Cluster().Build(cluster)
        .Table().Build("")
        .Operation<TCoAtom>().Build(ToString(op))
        .Done();
}

TCoAtomList GetResultColumns(const TResWriteBase& resWrite, TExprContext& ctx) {
    TExprNode::TListType columns;
    auto columnsSetting = GetSetting(resWrite.Settings().Ref(), "columns");
    if (columnsSetting) {
        YQL_ENSURE(TMaybeNode<TCoNameValueTuple>(columnsSetting));
        TCoNameValueTuple tuple(columnsSetting);
        YQL_ENSURE(tuple.Value().Maybe<TCoAtomList>());
        auto list = tuple.Value().Cast<TCoAtomList>();
        for (const auto& column : list) {
            columns.push_back(column.Ptr());
        }
    }

    return Build<TCoAtomList>(ctx, resWrite.Pos())
        .Add(columns)
        .Done();
}

ui64 GetResultRowsLimit(const TResWriteBase& resWrite) {
    auto takeSetting = GetSetting(resWrite.Settings().Ref(), "take");
    if (takeSetting) {
        YQL_ENSURE(TMaybeNode<TCoNameValueTuple>(takeSetting));
        TCoNameValueTuple tuple(takeSetting);
        YQL_ENSURE(tuple.Value().Maybe<TCoAtom>());

        ui64 rowsLimit;
        if (TryFromString<ui64>(tuple.Value().Cast<TCoAtom>().Value(), rowsLimit)) {
            return rowsLimit;
        }
    }

    return 0;
}

bool GetResultDiscard(const TResWriteBase& resWrite) {
    auto discardSetting = GetSetting(resWrite.Settings().Ref(), "discard");
    if (discardSetting) {
        return true;
    }
    return false;
}

enum class TPrimitiveYdbOperation : ui32 {
    Read = 1 << 0,
    Write = 1 << 1
};

Y_DECLARE_FLAGS(TPrimitiveYdbOperations, TPrimitiveYdbOperation);
Y_DECLARE_OPERATORS_FOR_FLAGS(TPrimitiveYdbOperations);

struct TKiExploreTxResults {
    struct TKiQueryBlock {
        TVector<TExprBase> Results;
        TVector<TExprBase> Effects;
        THashMap<TString, TPrimitiveYdbOperations> TablePrimitiveOps; // needed to split query into blocks
        TVector<TKiOperation> TableOperations;
        bool HasUncommittedChangesRead = false;
    };

    bool ConcurrentResults = true;
    bool IsolateEffects = false;
    const TKikimrTablesData* BoundTables = nullptr;
    TString Cluster;

    THashSet<const TExprNode*> Ops;
    TVector<TExprBase> Sync;
    TVector<TKiQueryBlock> QueryBlocks;
    bool HasExecute;
    bool HasErrors;
    bool HasKillSession = false;

    THashSet<const TExprNode*> GetSyncSet() const {
        THashSet<const TExprNode*> syncSet;
        for (auto node : Sync) {
            syncSet.insert(node.Raw());
        }

        return syncSet;
    }

    void GetTableOperations(bool& hasScheme, bool& hasData) {
        hasScheme = false;
        hasData = false;
        for (auto& queryBlock : QueryBlocks) {
            // Unsafe truncate is a data effect with no TableOperations entry.
            for (const auto& effect : queryBlock.Effects) {
                hasData = hasData || effect.Maybe<TKiTruncateTable>();
            }
            for (auto& node : queryBlock.TableOperations) {
                auto op = FromString<TYdbOperation>(TString(node.Operation()));
                hasScheme = hasScheme || (op & KikimrSchemeOps());
                hasData = hasData || (op & KikimrDataOps());
            }
        }
    }

    void AddTableOperation(TKiOperation&& op) {
        if (QueryBlocks.empty()) {
            AddQueryBlock();
        }

        auto& curBlock = QueryBlocks.back();
        curBlock.TableOperations.emplace_back(std::move(op));
    }

    void AddReadOpToQueryBlock(const TKikimrKey& key, const TCoAtomList& readColumns, TKikimrTableMetadataPtr tableMeta) {
        YQL_ENSURE(tableMeta, "Empty table metadata");

        bool uncommittedChangesRead = false;
        auto view = key.GetView();
        if (view && view->Name) {
            const auto& indexName = view->Name;

            auto indexIt = std::find_if(tableMeta->Indexes.begin(), tableMeta->Indexes.end(), [&indexName](const auto& index){
                return index.Name == indexName;
            });
            YQL_ENSURE(indexIt != tableMeta->Indexes.end(), "Index not found");

            const auto indexTablePaths = NKikimr::NKqp::NSchemeHelpers::CreateIndexTablePath(tableMeta->Name, *indexIt);

            THashSet<TString> indexColumns;
            indexColumns.reserve(indexIt->KeyColumns.size() + indexIt->DataColumns.size());
            for (const auto& keyColumn : indexIt->KeyColumns) {
                indexColumns.insert(keyColumn);
            }

            for (const auto& column : indexIt->DataColumns) {
                indexColumns.insert(column);
            }

            bool needMainTableRead = false;
            for (const auto& col : readColumns) {
                if (!indexColumns.contains(col.StringValue())) {
                    needMainTableRead = true;
                    break;
                }
            }

            uncommittedChangesRead = needMainTableRead && HasWriteOps(tableMeta->Name);
            for (auto& indexTablePath : indexTablePaths) {
                if (uncommittedChangesRead) {
                    break;
                }
                uncommittedChangesRead = HasWriteOps(indexTablePath);
            }
        } else {
            uncommittedChangesRead = HasWriteOps(tableMeta->Name);
        }

        if (uncommittedChangesRead || IsolateEffects) {
            AddQueryBlock();
        }
        if (uncommittedChangesRead) {
            SetBlockHasUncommittedChangesRead();
        }
    }

    void AddWriteOpToQueryBlock(const TExprBase& effect, const TString& name, const TVector<TIndexDescription>& indexes,
        bool needMainTableRead, bool isUpdate, const THashSet<std::string_view>& updateColumns, bool canCreateIndexPrefix = true) {
        THashMap<TString, TPrimitiveYdbOperations> ops;
        if (needMainTableRead || isUpdate) {
            ops[name] |= TPrimitiveYdbOperation::Read;
        }
        ops[name] |= TPrimitiveYdbOperation::Write;

        for (const auto& index : indexes) {
            if (!index.ItUsedForWrite()) {
                continue;
            }

            ops[name] |= TPrimitiveYdbOperation::Read;

            const auto indexTables = NKikimr::NKqp::NSchemeHelpers::CreateIndexTablePath(name, index);
            TString indexTable;
            TString dictTable;
            TString dataTable;
            if (TIndexDescription::IsVectorIndex(index.Type)) {
                YQL_ENSURE(indexTables.size() >= 2, "K-means tree index should have at least 2 tables");
                dataTable = indexTable = indexTables[1];
                YQL_ENSURE(indexTable.EndsWith(NKikimr::NTableIndex::NKMeans::PostingTable));
            } else if (index.Type == TIndexDescription::EType::GlobalFulltextPlain ||
                index.Type == TIndexDescription::EType::GlobalFulltextCompact) {
                YQL_ENSURE(indexTables.size() == 1, "Global fulltext plain index should have 1 table");
                dataTable = indexTable = indexTables[0];
                YQL_ENSURE(indexTable.EndsWith(NKikimr::NTableIndex::ImplTable));
            } else if (index.Type == TIndexDescription::EType::GlobalFulltextRelevance) {
                YQL_ENSURE(indexTables.size() == 4, "Global fulltext relevance index should have 4 tables");
                indexTable = indexTables[3];
                YQL_ENSURE(indexTable.EndsWith(NKikimr::NTableIndex::ImplTable));
                dictTable = indexTables[0];
                YQL_ENSURE(dictTable.EndsWith(NKikimr::NTableIndex::NFulltext::DictTable));
                dataTable = indexTables[1];
                YQL_ENSURE(dataTable.EndsWith(NKikimr::NTableIndex::NFulltext::DocsTable));
            } else if (index.Type == TIndexDescription::EType::GlobalFulltextCompactRelevance) {
                YQL_ENSURE(indexTables.size() == 3, "Global fulltext compact relevance index should have 3 tables");
                indexTable = indexTables[2];
                YQL_ENSURE(indexTable.EndsWith(NKikimr::NTableIndex::ImplTable));
                dataTable = indexTables[0];
                YQL_ENSURE(dataTable.EndsWith(NKikimr::NTableIndex::NFulltext::DocsTable));
            } else {
                YQL_ENSURE(indexTables.size() == 1, "Only index with one impl table is supported");
                dataTable = indexTable = indexTables[0];
            }

            if (!isUpdate) {
                ops[indexTable] = TPrimitiveYdbOperation::Write;
                if (!dictTable.empty()) {
                    ops[dictTable] |= TPrimitiveYdbOperation::Read|TPrimitiveYdbOperation::Write;
                }
            } else {
                for (const auto& column : index.KeyColumns) {
                    if (updateColumns.contains(column)) {
                        // delete old index values and upsert rows into index table
                        ops[indexTable] = TPrimitiveYdbOperation::Write;
                        if (!dictTable.empty()) {
                            ops[dictTable] |= TPrimitiveYdbOperation::Read|TPrimitiveYdbOperation::Write;
                        }
                        break;
                    }
                }
                for (const auto& column : index.DataColumns) {
                    if (updateColumns.contains(column)) {
                        // upsert rows into index table
                        ops[dataTable] = TPrimitiveYdbOperation::Write;
                        break;
                    }
                }
            }
            if (index.Type == TIndexDescription::EType::GlobalSyncHnsw && indexTables.size() == 3 && ops.contains(indexTable)) {
                auto& prefixOps = ops[indexTables[2]];
                prefixOps |= TPrimitiveYdbOperation::Read;
                if (canCreateIndexPrefix) {
                    prefixOps |= TPrimitiveYdbOperation::Write;
                }
            }
        }

        AddEffect(effect, ops);
    }

    void AddEffect(const TExprBase& effect, const THashMap<TString, TPrimitiveYdbOperations>& ops) {
        bool uncommittedChangesRead = false;
        for (const auto& [table, op] : ops) {
            auto readOp = op & TPrimitiveYdbOperation::Read;
            if (readOp && HasWriteOps(table)) {
                uncommittedChangesRead = true;
                break;
            }
        }

        if (QueryBlocks.empty() || uncommittedChangesRead || IsolateEffects) {
            AddQueryBlock();
        }

        auto& curBlock = QueryBlocks.back();
        curBlock.Effects.push_back(effect);
        curBlock.HasUncommittedChangesRead = uncommittedChangesRead;

        for (const auto& [table, op] : ops) {
            auto& currentOps = curBlock.TablePrimitiveOps[BoundTables ? BoundTables->DependencyKey(Cluster, table) : table];
            currentOps |= op;
        }
    }

    void PrepareForResult() {
        if (QueryBlocks.empty()) {
            AddQueryBlock();
        }

        if (!ConcurrentResults && QueryBlocks.back().Results.size() > 0) {
            AddQueryBlock();
        }
    }

    void AddResult(const TExprBase& result) {
        PrepareForResult();

        auto& curBlock = QueryBlocks.back();
        curBlock.Results.push_back(result);
    }

    bool HasWriteOps(const TString& table) const {
        if (QueryBlocks.empty()) {
            return false;
        }

        const auto& ops = QueryBlocks.back().TablePrimitiveOps;
        const auto* current = BoundTables ? ops.FindPtr(BoundTables->DependencyKey(Cluster, table)) : ops.FindPtr(table);
        return current && (*current & TPrimitiveYdbOperation::Write);
    }

    void AddQueryBlock() {
        QueryBlocks.emplace_back();
    }

    void SetBlockHasUncommittedChangesRead() {
        YQL_ENSURE(!QueryBlocks.empty());
        auto& curBlock = QueryBlocks.back();
        curBlock.HasUncommittedChangesRead = true;
    }

    TKiExploreTxResults()
        : HasExecute(false)
        , HasErrors(false) {}
};

bool IsDqRead(const TExprBase& node, TExprContext& ctx, TTypeAnnotationContext& types, bool estimateReadSize, bool* hasErrors = nullptr) {
    if (node.Ref().ChildrenSize() <= 1) {
        return false;
    }

    TExprBase providerArg(node.Ref().Child(1));
    if (auto maybeDataSource = providerArg.Maybe<TCoDataSource>()) {
        TStringBuf dataSourceCategory = maybeDataSource.Cast().Category();
        if (dataSourceCategory == NYql::PgProviderName) {
            // All pg reads should be replaced on TPgTableContent
            return false;
        }

        auto dataSourceProviderIt = types.DataSourceMap.find(dataSourceCategory);
        if (dataSourceProviderIt != types.DataSourceMap.end()) {
            if (auto* dqIntegration = dataSourceProviderIt->second->GetDqIntegration()) {
                if (!dqIntegration->CanRead(*node.Ptr(), ctx)) {
                    if (!node.Ref().IsCallable(ConfigureName) && hasErrors) {
                        *hasErrors = true;
                    }
                    return false;
                }
                if (!estimateReadSize || dqIntegration->EstimateReadSize(
                        TDqSettings::TDefault::DataSizePerJob,
                        TDqSettings::TDefault::MaxTasksPerStage,
                        {node.Raw()},
                        ctx)) {
                    return true;
                }
            }
        }
    }
    return false;
}

bool IsPgRead(const TExprBase& node, TTypeAnnotationContext& types) {
    if (auto maybePgRead = node.Maybe<TPgTableContent>()) {
        auto dataSourceProviderIt = types.DataSourceMap.find(NYql::PgProviderName);
        if (dataSourceProviderIt != types.DataSourceMap.end()) {
            return true;
        }
    }
    return false;
}

bool IsDqWrite(const TExprBase& node, TExprContext& ctx, TTypeAnnotationContext& types) {
    if (node.Ref().ChildrenSize() <= 1) {
        return false;
    }

    TExprBase providerArg(node.Ref().Child(1));
    if (auto maybeDataSink = providerArg.Maybe<TCoDataSink>()) {
        TStringBuf dataSinkCategory = maybeDataSink.Cast().Category();
        auto dataSinkProviderIt = types.DataSinkMap.find(dataSinkCategory);
        if (dataSinkProviderIt != types.DataSinkMap.end()) {
            if (auto* dqIntegration = dataSinkProviderIt->second->GetDqIntegration()) {
                if (auto canWrite = dqIntegration->CanWrite(*node.Ptr(), ctx)) {
                    YQL_ENSURE(*canWrite, "Errors handling write");
                    return true;
                }
            }
        }
    }
    return false;
}

bool ExploreNode(TExprBase node, TExprContext& ctx, const TKiDataSink& dataSink, TKiExploreTxResults& txRes,
    TIntrusivePtr<TKikimrTablesData> tablesData, TTypeAnnotationContext& types) {

    if (txRes.Ops.cend() != txRes.Ops.find(node.Raw())) {
        return true;
    }

    if (node.Maybe<TCoWorld>()) {
        txRes.Ops.insert(node.Raw());
        return true;
    }

    if (node.Maybe<TCoLeft>()) {
        txRes.Ops.insert(node.Raw());
        return true;
    }

    auto checkDataSource = [dataSink] (const TKiDataSource& ds) {
        return dataSink.Cluster().Raw() == ds.Cluster().Raw();
    };

    auto checkDataSink = [dataSink] (const TKiDataSink& ds) {
        return dataSink.Raw() == ds.Raw();
    };

    auto cluster = dataSink.Cluster();

    if (auto maybeRead = node.Maybe<TKiReadTable>()) {
        auto read = maybeRead.Cast();
        if (!checkDataSource(read.DataSource())) {
            return false;
        }

        TKikimrKey key(ctx);
        YQL_ENSURE(key.Extract(read.TableKey().Ref()));
        YQL_ENSURE(key.GetKeyType() == TKikimrKey::Type::Table);
        auto table = key.GetTablePath();
        txRes.Ops.insert(node.Raw());

        YQL_ENSURE(tablesData);
        const auto& tableData = tablesData->ExistingTable(cluster, table);
        YQL_ENSURE(tableData.Metadata);
        auto readColumns = read.GetSelectColumns(ctx, tableData);
        txRes.AddReadOpToQueryBlock(key, readColumns, tableData.Metadata);
        txRes.AddTableOperation(BuildTableOpNode(cluster, table, TYdbOperation::Select, read.Pos(), ctx));
        return true;
    }

    if (IsDqRead(node, ctx, types, true, &txRes.HasErrors)) {
        txRes.Ops.insert(node.Raw());
        return true;
    }

    if (IsPgRead(node, types)) {
        txRes.Ops.insert(node.Raw());
        return true;
    }

    if (auto maybeWrite = node.Maybe<TKiWriteTable>()) {
        auto write = maybeWrite.Cast();
        if (!checkDataSink(write.DataSink())) {
            return false;
        }

        auto table = write.Table().Value();
        txRes.Ops.insert(node.Raw());
        auto tableOp = GetTableOp(write);

        YQL_ENSURE(tablesData);

        if (!write.ReturningColumns().Empty()) {
            txRes.PrepareForResult();
        }

        if (tableOp == TYdbOperation::UpdateOn) {
            auto inputColumnsSetting = GetSetting(write.Settings().Ref(), "input_columns");
            YQL_ENSURE(inputColumnsSetting);
            auto inputColumns = TCoNameValueTuple(inputColumnsSetting).Value().Cast<TCoAtomList>();
            THashSet<std::string_view> updateColumns;
            for (const auto& column : inputColumns) {
                updateColumns.emplace(column);
            }

            const auto& tableData = tablesData->ExistingTable(cluster, table);
            YQL_ENSURE(tableData.Metadata);
            txRes.AddWriteOpToQueryBlock(node, tableData.Metadata->Name, tableData.Metadata->Indexes, true, true, updateColumns);
        } else if (tableOp == TYdbOperation::FillTable) {
            // FillTable is used for CTAS.
            txRes.AddWriteOpToQueryBlock(node, TString(table), {}, tableOp & KikimrReadOps(), false, {});
        } else {
            const auto& tableData = tablesData->ExistingTable(cluster, table);
            YQL_ENSURE(tableData.Metadata);

            const bool hasReturning = !write.ReturningColumns().Empty();
            bool needMainTableRead = bool(tableOp & KikimrReadOps())
                || (hasReturning && tableOp != TYdbOperation::Replace && tableOp != TYdbOperation::Upsert);
            if (hasReturning && tableOp == TYdbOperation::Upsert) {
                auto inputColumnsSetting = GetSetting(write.Settings().Ref(), "input_columns");
                YQL_ENSURE(inputColumnsSetting);
                auto inputColumns = TCoNameValueTuple(inputColumnsSetting).Value().Cast<TCoAtomList>();
                THashSet<TStringBuf> inputColumnsSet;
                for (const auto& col : inputColumns) {
                    inputColumnsSet.insert(col.Value());
                }
                for (const auto& returnCol : write.ReturningColumns().Cast<TCoAtomList>()) {
                    if (!inputColumnsSet.contains(returnCol.Value())) {
                        needMainTableRead = true;
                        break;
                    }
                }
            }
            // With EnableIndexStreamWrite=false, an UPSERT can look up omitted defaults even without RETURNING.
            // If the flag were always true, this check could move into the hasReturning block above because
            // AddWriteOpToQueryBlock already accounts for reads needed by index writes.
            if (tableOp == TYdbOperation::Upsert && !needMainTableRead) {
                auto setting = GetSetting(write.Settings().Ref(), "generate_columns_if_insert");
                YQL_ENSURE(setting);
                const auto insertOnlyColumns = TCoNameValueTuple(setting).Value().Cast<TCoAtomList>();
                needMainTableRead = NeedsLegacyUpsertDefaultLookup(*tableData.Metadata, insertOnlyColumns, hasReturning);
            }

            txRes.AddWriteOpToQueryBlock(node, tableData.Metadata->Name, tableData.Metadata->Indexes, needMainTableRead, false, {},
                tableOp != TYdbOperation::DeleteOn);
        }

        if (!write.ReturningColumns().Empty()) {
            txRes.AddResult(
                Build<TResWrite>(ctx, write.Pos())
                .World(write.World())
                .DataSink<TResultDataSink>().Build()
                .Key<TCoKey>().Build()
                .Data<TKiReturningList>()
                    .Update(node)
                    .Columns(write.ReturningColumns())
                    .Build()
                .Settings()
                    .Add().Name().Value("columns").Build().Value(write.ReturningColumns()).Build()
                .Build()
                .Done());
        }

        txRes.AddTableOperation(BuildTableOpNode(cluster, table, tableOp, write.Pos(), ctx));
        return true;
    }

    if (IsDqWrite(node, ctx, types)) {
        txRes.Ops.insert(node.Raw());
        txRes.AddEffect(node, THashMap<TString, TPrimitiveYdbOperations>{});
        return true;
    }

    if (auto maybeUpdate = node.Maybe<TKiUpdateTable>()) {
        auto update = maybeUpdate.Cast();
        if (!checkDataSink(update.DataSink())) {
            return false;
        }

        auto table = update.Table().Value();
        txRes.Ops.insert(node.Raw());
        const auto tableOp = TYdbOperation::Update;

        YQL_ENSURE(tablesData);
        const auto& tableData = tablesData->ExistingTable(cluster, table);
        YQL_ENSURE(tableData.Metadata);

        THashSet<std::string_view> updateColumns;
        const auto& updateStructType = update.Update().Ref().GetTypeAnn()->Cast<TStructExprType>();
        for (const auto& item : updateStructType->GetItems()) {
            updateColumns.emplace(item->GetName());
        }

        if (!update.ReturningColumns().Empty()) {
            txRes.PrepareForResult();
        }

        txRes.AddWriteOpToQueryBlock(node, tableData.Metadata->Name, tableData.Metadata->Indexes, true, true, updateColumns);
        if (!update.ReturningColumns().Empty()) {
            txRes.AddResult(
                Build<TResWrite>(ctx, update.Pos())
                .World(update.World())
                .DataSink<TResultDataSink>().Build()
                .Key<TCoKey>().Build()
                .Data<TKiReturningList>()
                    .Update(node)
                    .Columns(update.ReturningColumns())
                    .Build()
                .Settings()
                    .Add().Name().Value("columns").Build().Value(update.ReturningColumns()).Build()
                .Build()
                .Done());
        }

        txRes.AddTableOperation(BuildTableOpNode(cluster, table, tableOp, update.Pos(), ctx));
        return true;
    }

    if (auto maybeDelete = node.Maybe<TKiDeleteTable>()) {
        auto del = maybeDelete.Cast();
        if (!checkDataSink(del.DataSink())) {
            return false;
        }

        auto table = del.Table().Value();
        txRes.Ops.insert(node.Raw());
        const auto tableOp = TYdbOperation::Delete;

        YQL_ENSURE(tablesData);
        const auto& tableData = tablesData->ExistingTable(cluster, table);
        YQL_ENSURE(tableData.Metadata);
        if (!del.ReturningColumns().Empty()) {
            txRes.PrepareForResult();
        }

        const bool needMainTableRead = bool(tableOp & KikimrReadOps())
            || !del.ReturningColumns().Empty(); // For RETURNING row existence must be checked.

        txRes.AddWriteOpToQueryBlock(node, tableData.Metadata->Name, tableData.Metadata->Indexes, needMainTableRead, false, {},
            /*canCreateIndexPrefix=*/false);
        if (!del.ReturningColumns().Empty()) {
            txRes.AddResult(
                Build<TResWrite>(ctx, del.Pos())
                .World(del.World())
                .DataSink<TResultDataSink>().Build()
                .Key<TCoKey>().Build()
                .Data<TKiReturningList>()
                    .Update(node)
                    .Columns(del.ReturningColumns())
                    .Build()
                .Settings()
                    .Add().Name().Value("columns").Build().Value(del.ReturningColumns()).Build()
                .Build()
                .Done());
        }

        txRes.AddTableOperation(BuildTableOpNode(cluster, table, tableOp, del.Pos(), ctx));
        return true;
    }

    if (auto maybeCreate = node.Maybe<TKiCreateTable>()) {
        auto create = maybeCreate.Cast();
        if (!checkDataSink(create.DataSink())) {
            return false;
        }

        auto table = create.Table().Value();
        txRes.Ops.insert(node.Raw());
        txRes.AddTableOperation(BuildTableOpNode(cluster, table, TYdbOperation::CreateTable, create.Pos(), ctx));
        return true;
    }

    if (auto maybeDrop = node.Maybe<TKiDropTable>()) {
        auto drop = maybeDrop.Cast();
        if (!checkDataSink(drop.DataSink())) {
            return false;
        }

        auto table = drop.Table().Value();
        txRes.Ops.insert(node.Raw());
        txRes.AddTableOperation(BuildTableOpNode(cluster, table, TYdbOperation::DropTable, drop.Pos(), ctx));
        return true;
    }

    if (auto maybeAlter = node.Maybe<TKiAlterTable>()) {
        auto alter = maybeAlter.Cast();
        if (!checkDataSink(alter.DataSink())) {
            return false;
        }

        auto table = alter.Table().Value();
        txRes.Ops.insert(node.Raw());
        txRes.AddTableOperation(BuildTableOpNode(cluster, table, TYdbOperation::AlterTable, alter.Pos(), ctx));
        return true;
    }

    if (auto maybeCreateUser = node.Maybe<TKiCreateUser>()) {
        auto createUser = maybeCreateUser.Cast();
        if (!checkDataSink(createUser.DataSink())) {
            return false;
        }

        txRes.Ops.insert(node.Raw());
        txRes.AddTableOperation(BuildYdbOpNode(cluster, TYdbOperation::CreateUser, createUser.Pos(), ctx));
        return true;
    }

    if (auto maybeAlterUser = node.Maybe<TKiAlterUser>()) {
        auto alterUser = maybeAlterUser.Cast();
        if (!checkDataSink(alterUser.DataSink())) {
            return false;
        }

        txRes.Ops.insert(node.Raw());
        txRes.AddTableOperation(BuildYdbOpNode(cluster, TYdbOperation::AlterUser, alterUser.Pos(), ctx));
        return true;
    }

    if (auto maybeDropUser = node.Maybe<TKiDropUser>()) {
        auto dropUser = maybeDropUser.Cast();
        if (!checkDataSink(dropUser.DataSink())) {
            return false;
        }

        txRes.Ops.insert(node.Raw());
        txRes.AddTableOperation(BuildYdbOpNode(cluster, TYdbOperation::DropUser, dropUser.Pos(), ctx));
        return true;
    }

    if (auto maybeCreateGroup = node.Maybe<TKiCreateGroup>()) {
        auto createGroup = maybeCreateGroup.Cast();
        if (!checkDataSink(createGroup.DataSink())) {
            return false;
        }

        txRes.Ops.insert(node.Raw());
        txRes.AddTableOperation(BuildYdbOpNode(cluster, TYdbOperation::CreateGroup, createGroup.Pos(), ctx));
        return true;
    }

    if (auto maybeAlterGroup = node.Maybe<TKiAlterGroup>()) {
        auto alterGroup = maybeAlterGroup.Cast();
        if (!checkDataSink(alterGroup.DataSink())) {
            return false;
        }

        txRes.Ops.insert(node.Raw());
        txRes.AddTableOperation(BuildYdbOpNode(cluster, TYdbOperation::AlterGroup, alterGroup.Pos(), ctx));
        return true;
    }

    if (auto maybeRenameGroup = node.Maybe<TKiRenameGroup>()) {
        auto renameGroup = maybeRenameGroup.Cast();
        if (!checkDataSink(renameGroup.DataSink())) {
            return false;
        }

        txRes.Ops.insert(node.Raw());
        txRes.AddTableOperation(BuildYdbOpNode(cluster, TYdbOperation::RenameGroup, renameGroup.Pos(), ctx));
        return true;
    }

    if (auto maybeDropGroup = node.Maybe<TKiDropGroup>()) {
        auto dropGroup = maybeDropGroup.Cast();
        if (!checkDataSink(dropGroup.DataSink())) {
            return false;
        }

        txRes.Ops.insert(node.Raw());
        txRes.AddTableOperation(BuildYdbOpNode(cluster, TYdbOperation::DropGroup, dropGroup.Pos(), ctx));
        return true;
    }

    if (auto maybeKillSession = node.Maybe<TKiKillSession>()) {
        if (!checkDataSink(maybeKillSession.Cast().DataSink())) {
            return false;
        }

        txRes.Ops.insert(node.Raw());
        txRes.HasKillSession = true;
        return true;
    }

    if (auto maybeExecQuery = node.Maybe<TKiExecDataQuery>()) {
        auto execQuery = maybeExecQuery.Cast();
        if (!checkDataSink(execQuery.DataSink())) {
            return false;
        }

        txRes.HasExecute = true;
        return true;
    }

    if (auto maybeAlterDatabase = node.Maybe<TKiAlterDatabase>()) {
        auto alterDatabase = maybeAlterDatabase.Cast();
        if (!checkDataSink(alterDatabase.DataSink())) {
            return false;
        }

        txRes.Ops.insert(node.Raw());
        txRes.AddTableOperation(BuildYdbOpNode(cluster, TYdbOperation::AlterDatabase, alterDatabase.Pos(), ctx));
        return true;
    }

    if (auto maybeTruncateTable = node.Maybe<TKiTruncateTable>()) {
        auto truncateTable = maybeTruncateTable.Cast();
        if (!checkDataSink(truncateTable.DataSink())) {
            return false;
        }

        txRes.Ops.insert(node.Raw());

        // The settings themselves are validated in HandleTruncateTable; here the two forms only
        // need telling apart, because only the plain one is a scheme operation.
        bool unsafe = false;
        for (const auto& setting : truncateTable.Settings()) {
            if (setting.Name().Value() == "UNSAFE") {
                unsafe = setting.Value().Cast<TCoBool>().Literal().Value() == "true";
            }
        }

        if (!unsafe) {
            txRes.AddTableOperation(BuildYdbOpNode(cluster, TYdbOperation::TruncateTable, truncateTable.Pos(), ctx));
            return true;
        }

        // The unsafe form is a data plane operation and must keep its place in statement order.
        // Reads record no table operations, so nothing else would ever start a new block here and
        // a truncate between two SELECTs would sink into the block they share. Give it a block of
        // its own, and start another one so whatever follows lands after it.
        // No TKiOperation is recorded: BuildYdbOpNode leaves the table name empty, and every
        // consumer of the operation list resolves that name against the table metadata.
        txRes.AddQueryBlock();
        txRes.QueryBlocks.back().Effects.emplace_back(truncateTable);
        txRes.AddQueryBlock();
        return true;
    }

    if (node.Maybe<TCoCommit>()) {
        return true;
    }

    if (node.Maybe<TCoSync>()) {
        txRes.Ops.insert(node.Raw());
        return true;
    }

    if (node.Maybe<TResWrite>() ||
        node.Maybe<TResPull>())
    {
        txRes.Ops.insert(node.Raw());
        txRes.AddResult(node);
        return true;
    }

    if (node.Ref().IsCallable(ConfigureName)) {
        return true;
    }

    if (node.Maybe<TCoCons>()) {
        txRes.Ops.insert(node.Raw());
        return true;
    }

    return false;
}

bool IsKikimrPureNode(const TExprNode::TPtr& node) {
    if (node->IsCallable("TypeOf")) {
        return true;
    }

    if (TMaybeNode<TCoDataSource>(node) ||
        TMaybeNode<TCoDataSink>(node))
    {
        return true;
    }

    if (!node->GetTypeAnn()->IsComposable()) {
        return false;
    }

    return true;
}

bool ExploreTx(TExprBase root, TExprContext& ctx, const TKiDataSink& dataSink, TKiExploreTxResults& txRes,
    TIntrusivePtr<TKikimrTablesData> tablesData, TTypeAnnotationContext& types)
{
    const auto preFunc = [&dataSink, &txRes](const TExprNode::TPtr& node) {
        if (const auto maybeCommit = TExprBase(node).Maybe<TCoCommit>()) {
            const auto commit = maybeCommit.Cast();
            if (commit.DataSink().Maybe<TKiDataSink>() && commit.DataSink().Cast<TKiDataSink>().Raw() == dataSink.Raw()) {
                txRes.Sync.push_back(commit);
                return false;
            }
            return true;
        }

        if (node->IsCallable(ConfigureName)) {
            txRes.Sync.push_back(TExprBase(node));
            return false;
        }

        return true;
    };

    bool hasErrors = false;
    const auto postFunc = [&hasErrors, &ctx, &dataSink, &txRes, tablesData, &types](const TExprNode::TPtr& node) {
        if (hasErrors) {
            return false;
        }

        if (!ExploreNode(TExprBase(node), ctx, dataSink, txRes, tablesData, types) && !IsKikimrPureNode(node)) {
            hasErrors = true;
            return false;
        }

        return true;
    };

    VisitExpr(root.Ptr(), preFunc, postFunc);

    return !hasErrors;
}

TExprNode::TPtr MakeSchemeTx(TCoCommit commit, TExprContext& ctx) {
    auto settings = NCommon::ParseCommitSettings(commit, ctx);

    if (settings.Mode) {
        return commit.Ptr();
    }

    return Build<TCoCommit>(ctx, commit.Pos())
        .World(commit.World())
        .DataSink(commit.DataSink())
        .Settings()
            .Add()
                .Name().Build("mode")
                .Value<TCoAtom>().Build(KikimrCommitModeScheme())
                .Build()
            .Build()
        .Done()
        .Ptr();
}

TVector<TKiDataQueryBlock> MakeKiDataQueryBlocks(TExprBase node, const TKiExploreTxResults& txExplore, TExprContext& ctx, TTypeAnnotationContext& types) {
    TVector<TKiDataQueryBlock> queryBlocks;
    queryBlocks.reserve(txExplore.QueryBlocks.size());

    for (const auto& block : txExplore.QueryBlocks) {
        TKiDataQueryBlockSettings settings;
        settings.HasUncommittedChangesRead = block.HasUncommittedChangesRead;

        TExprNode::TListType queryResults;
        for (auto& result : block.Results) {
            auto resWrite = result.Cast<TResWriteBase>();

            auto kiResult = Build<TKiResult>(ctx, node.Pos())
                .Value(resWrite.Data())
                .Columns(GetResultColumns(resWrite, ctx))
                .RowsLimit().Build(GetResultRowsLimit(resWrite))
                .Discard().Build(GetResultDiscard(resWrite))
                .Done();

            queryResults.push_back(kiResult.Ptr());
        }
        queryBlocks.emplace_back(Build<TKiDataQueryBlock>(ctx, node.Pos())
            .Results()
                .Add(queryResults)
                .Build()
            .Effects()
                .Add(block.Effects)
                .Build()
            .Operations()
                .Add(block.TableOperations)
                .Build()
            .Settings(settings.BuildNode(ctx, node.Pos()))
            .Done());
    }

    auto txSyncSet = txExplore.GetSyncSet();
    auto world = Build<TCoWorld>(ctx, node.Pos()).Done();

    for (auto& queryBlock : queryBlocks) {
        TExprNode::TPtr optResult;
        TOptimizeExprSettings optSettings(nullptr);
        optSettings.VisitChanges = true;
        auto status = OptimizeExpr(queryBlock.Ptr(), optResult,
            [world, &txSyncSet, &types](const TExprNode::TPtr& input, TExprContext& ctx) {
                auto node = TExprBase(input);

                if (txSyncSet.contains(node.Raw())) {
                    return world.Ptr();
                }

                if (node.Maybe<TKiReadTable>() ||
                    node.Maybe<TKiWriteTable>() ||
                    node.Maybe<TKiUpdateTable>() ||
                    node.Maybe<TKiDeleteTable>() ||
                    node.Maybe<TKiTruncateTable>() ||
                    IsDqRead(node, ctx, types, false) ||
                    IsDqWrite(node, ctx, types))
                {
                    return ctx.ChangeChild(node.Ref(), 0, world.Ptr());
                }

                return node.Ptr();
            }, ctx, optSettings);

        YQL_ENSURE(status == IGraphTransformer::TStatus::Ok);
        YQL_ENSURE(TMaybeNode<TKiDataQueryBlock>(optResult));
        queryBlock = TMaybeNode<TKiDataQueryBlock>(optResult).Cast();
    }

    return queryBlocks;
}

TStringBuf GetShowCreateType(const TExprNode& settings) {
    return GetShowCreateSetting(settings);
}

} // anonymous namespace

TExprNode::TPtr KiBuildQuery(TExprBase node, TExprContext& ctx, TStringBuf database, TIntrusivePtr<TKikimrTablesData> tablesData,
    TTypeAnnotationContext& types, bool concurrentResults, bool isolateEffects) {
    if (!node.Maybe<TCoCommit>().DataSink().Maybe<TKiDataSink>()) {
        return node.Ptr();
    }

    auto commit = node.Cast<TCoCommit>();
    auto settings = NCommon::ParseCommitSettings(commit, ctx);
    auto kiDataSink = commit.DataSink().Cast<TKiDataSink>();

    TNodeOnNodeOwnedMap showCreateReadReplacements;
    VisitExpr(node.Ptr(), [&showCreateReadReplacements](const TExprNode::TPtr& input) -> bool {
        TExprBase currentNode(input);
        if (auto maybeReadTable = currentNode.Maybe<TKiReadTable>()) {
            auto readTable = maybeReadTable.Cast();
            for (auto setting : readTable.Settings()) {
                if (IsShowCreateSettingName(setting.Name().Value())) {
                    showCreateReadReplacements[input.Get()] = nullptr;
                }
            }
        }
        return true;
    });

    if (!showCreateReadReplacements.empty()) {
        for (auto& [input, _] : showCreateReadReplacements) {
            TKiReadTable content(input);

            TExprNode::TPtr path = ctx.NewCallable(
                node.Pos(),
                "String",
                { ctx.NewAtom(node.Pos(), NKikimr::CanonizePath(NKikimr::JoinPath({TString(database), ".sys/show_create"}))) }
            );
            auto table = ctx.NewList(node.Pos(), {ctx.NewAtom(node.Pos(), "table"), path});
            auto newKey = ctx.NewCallable(node.Pos(), "Key", {table});

            TKikimrKey key(ctx);
            YQL_ENSURE(key.Extract(content.TableKey().Ref()));

            auto type = GetShowCreateType(content.Settings().Ref());
            YQL_ENSURE(!type.empty());

            const auto rewritten = GetSetting(content.Ref(), "sysViewRewritten");
            auto sysViewRewrittenValue = Build<TCoNameValueTuple>(ctx, node.Pos())
                .Name()
                    .Build("sysViewRewritten")
                .Value<TCoAtom>()
                    .Value(rewritten ? TString(rewritten->Tail().Content()) : key.GetTablePath())
                    .Build()
                .Done();

            auto showCreateTypeValue = Build<TCoNameValueTuple>(ctx, node.Pos())
                .Name()
                    .Build(type)
                .Done();

            auto showCreateRead = Build<TCoRead>(ctx, node.Pos())
                .World<TCoWorld>().Build()
                .DataSource<TCoDataSource>()
                    .Category(ctx.NewAtom(node.Pos(), KikimrProviderName))
                    .FreeArgs()
                        .Add(ctx.NewAtom(node.Pos(), "db"))
                    .Build()
                .Build()
                .FreeArgs()
                    .Add(newKey)
                    .Add(ctx.NewCallable(node.Pos(), "Void", {}))
                    .Add(ctx.NewList(node.Pos(), {}))
                    .Add(sysViewRewrittenValue)
                    .Add(showCreateTypeValue)
                .Build()
            .Done().Ptr();

            showCreateReadReplacements[input] = showCreateRead;
        }
        auto res = ctx.ReplaceNodes(std::move(node.Ptr()), showCreateReadReplacements);

        TExprBase resNode(res);

        TNodeOnNodeOwnedMap showCreateRightReplacements;
        VisitExpr(resNode.Ptr(), [&showCreateRightReplacements](const TExprNode::TPtr& input) -> bool {
            TExprBase currentNode(input);
            if (auto rightMaybe = currentNode.Maybe<TCoRight>()) {
                auto right = rightMaybe.Cast();
                if (auto maybeRead = right.Input().Maybe<TCoRead>()) {
                    auto read = maybeRead.Cast();
                    bool isSysViewRewritten = false;
                    bool isShowCreate = false;
                    for (auto arg : read.FreeArgs()) {
                        if (auto tuple = arg.Maybe<TCoNameValueTuple>()) {
                            auto name = tuple.Cast().Name().Value();
                            if (name == "sysViewRewritten") {
                                isSysViewRewritten = true;
                            } else if (IsShowCreateSettingName(name)) {
                                isShowCreate = true;
                            }
                        }
                    }
                    if (isShowCreate && isSysViewRewritten) {
                        showCreateRightReplacements[input.Get()] = nullptr;
                    }
                }
            }
            return true;
        });

        for (auto& [input, _] : showCreateRightReplacements) {
            TCoRight right(input);
            TCoRead read(right.Input().Ptr());

            TString path;
            TString pathType;
            for (auto arg : read.FreeArgs()) {
                if (auto tuple = arg.Maybe<TCoNameValueTuple>()) {
                    auto name = tuple.Cast().Name().Value();
                    if (name == "sysViewRewritten") {
                        path = tuple.Cast().Value().Cast().Cast<TCoAtom>().StringValue();
                    }
                    if (auto pt = ShowCreateSettingToPathType(name); !pt.empty()) {
                        pathType = TString(pt);
                    }
                }
            }
            YQL_ENSURE(!path.empty(), "Unexpected empty path for SHOW CREATE " << pathType.to_upper());

            auto tempTablePath = tablesData->GetTempTablePath(path);
            if (tempTablePath && pathType != "StreamingQuery") {
                path = tempTablePath.value();
            }

            auto showCreateArg = Build<TCoArgument>(ctx, resNode.Pos())
                .Name("_show_create_arg")
                .Done();

            TCoAtom columnPathAtom(ctx.NewAtom(resNode.Pos(), "Path"));
            auto columnPathArg = Build<TCoArgument>(ctx, resNode.Pos())
                .Name("_column_path_arg")
                .Done();
            auto columnPath = Build<TCoMember>(ctx, resNode.Pos())
                    .Struct(showCreateArg)
                    .Name(columnPathAtom)
                    .Done().Ptr();

            auto pathCondition = Build<TCoCmpEqual>(ctx, resNode.Pos())
                .Left(columnPath)
                .Right<TCoString>()
                    .Literal().Build(path)
                .Build()
                .Done();

            TCoAtom columnPathTypeAtom(ctx.NewAtom(resNode.Pos(), "PathType"));
            auto columnPathType = Build<TCoMember>(ctx, resNode.Pos())
                    .Struct(showCreateArg)
                    .Name(columnPathTypeAtom)
                    .Done().Ptr();

            auto pathTypeCondition = Build<TCoCmpEqual>(ctx, resNode.Pos())
                .Left(columnPathType)
                .Right<TCoString>()
                    .Literal().Build(pathType)
                .Build()
                .Done();

            auto lambda = Build<TCoLambda>(ctx, resNode.Pos())
                .Args({showCreateArg})
                .Body<TCoCoalesce>()
                    .Predicate<TCoAnd>()
                        .Add(pathCondition)
                        .Add(pathTypeCondition)
                        .Build()
                    .Value<TCoBool>()
                        .Literal().Build("false")
                        .Build()
                    .Build()
                .Done().Ptr();

            auto readData = Build<TCoRight>(ctx, resNode.Pos())
                .Input(right.Input().Ptr())
            .Done().Ptr();

            auto filterData = Build<TCoFilter>(ctx, resNode.Pos())
                .Input(readData)
                .Lambda(lambda)
            .Done().Ptr();

            showCreateRightReplacements[input] = filterData;
        }

        ctx.Step
            .Repeat(TExprStep::RewriteIO)
            .Repeat(TExprStep::ExprEval)
            .Repeat(TExprStep::DiscoveryIO)
            .Repeat(TExprStep::Epochs)
            .Repeat(TExprStep::Intents)
            .Repeat(TExprStep::LoadTablesMetadata)
            .Repeat(TExprStep::RewriteIO);

        return ctx.ReplaceNodes(std::move(resNode.Ptr()), showCreateRightReplacements);
    }

    TKiExploreTxResults txExplore;
    txExplore.ConcurrentResults = concurrentResults;
    txExplore.IsolateEffects = isolateEffects;
    if (tablesData && tablesData->HasTableArguments()) {
        txExplore.BoundTables = tablesData.Get();
        txExplore.Cluster = kiDataSink.Cluster().StringValue();
    }
    if (!ExploreTx(commit.World(), ctx, kiDataSink, txExplore, tablesData, types) || txExplore.HasErrors) {
        if (txExplore.HasErrors) {
            ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), "ExploreTx failed"));
        }
        return txExplore.HasErrors ? nullptr : node.Ptr();
    }

    if (txExplore.HasKillSession) {
        bool hasData = txExplore.HasExecute;
        for (const auto& block : txExplore.QueryBlocks) {
            // Constant SELECTs have results but no table operations.
            hasData |= !block.Results.empty() || !block.Effects.empty();
        }
        if (hasData) {
            ctx.AddError(YqlIssue(ctx.GetPosition(commit.Pos()), TIssuesIds::KIKIMR_MIXED_SCHEME_DATA_TX,
                "KILL SESSION cannot be combined with data queries in a single compiled query. "
                "Use separate queries."));
            return nullptr;
        }
        return MakeSchemeTx(commit, ctx);
    }

    if (txExplore.HasExecute) {
        return node.Ptr();
    }

    bool hasScheme;
    bool hasData;
    txExplore.GetTableOperations(hasScheme, hasData);

    if (hasData && hasScheme) {
        TString message = TStringBuilder() << "Queries with mixed data and scheme operations "
            << "are not supported. Use separate queries for different types of operations.";

        ctx.AddError(YqlIssue(ctx.GetPosition(commit.Pos()), TIssuesIds::KIKIMR_MIXED_SCHEME_DATA_TX, message));
        return nullptr;
    }

    if (hasScheme) {
        return MakeSchemeTx(commit, ctx);
    }

    // An unsafe truncate deliberately does not go through MakeSchemeTx: it is a data plane
    // operation and must be able to sit between data statements of one query. It rides along as a
    // block of its own and becomes its own physical transaction further down the pipeline.
    auto dataQueryBlocks = MakeKiDataQueryBlocks(commit.World(), txExplore, ctx, types);

    TKiExecDataQuerySettings execSettings;
    if (settings.Mode) {
        auto value = settings.Mode.Cast().Value();
        if (!value.empty()) {
            execSettings.Mode = value;
        }
    }

    auto execQuery = Build<TKiExecDataQuery>(ctx, node.Pos())
        .World<TCoSync>()
            .Add<TCoWorld>().Build()
            .Add(txExplore.Sync)
            .Build()
        .DataSink(commit.DataSink().Cast<TKiDataSink>())
        .QueryBlocks()
            .Add(dataQueryBlocks)
            .Build()
        .Settings(execSettings.BuildNode(ctx, node.Pos()))
        .Ast<TCoVoid>().Build()
        .Done();

    TExprBase execWorld = Build<TCoLeft>(ctx, node.Pos())
        .Input(execQuery)
        .Done();


    bool hasResults = false;
    for (const auto& block : txExplore.QueryBlocks) {
        hasResults = hasResults || !block.Results.empty();
    }

    if (hasResults) {
        auto execRight = Build<TCoRight>(ctx, node.Pos())
            .Input(execQuery)
            .Done()
            .Ptr();

        int resultIndex = 0;
        for (auto& block : txExplore.QueryBlocks) {
            for (size_t i = 0; i < block.Results.size(); ++i) {
                auto result = block.Results[i].Cast<TResWriteBase>();

                auto extractValue = Build<TCoNth>(ctx, node.Pos())
                    .Tuple(execRight)
                    .Index().Build(resultIndex)
                    .Done()
                    .Ptr();

                auto newResult = ctx.ChangeChild(
                    *ctx.ChangeChild(
                        result.Ref(),
                        TResWriteBase::idx_World,
                        execWorld.Ptr()
                    ),
                    TResWriteBase::idx_Data,
                    std::move(extractValue)
                );

                execWorld = Build<TCoCommit>(ctx, node.Pos())
                    .World(newResult)
                    .DataSink<TResultDataSink>()
                        .Build()
                    .Done();

                ++resultIndex;
            }
        }
    }

    auto ret = Build<TCoCommit>(ctx, node.Pos())
        .World(execWorld)
        .DataSink(commit.DataSink())
        .Settings(settings.BuildNode(ctx))
        .Done()
        .Ptr();

    YQL_CLOG(INFO, ProviderKikimr) << "KiBuildQuery";
    return ret;
}

TExprNode::TPtr KiBuildResult(TExprBase node, const TString& cluster, TExprContext& ctx) {
    if (auto maybeCommit = node.Maybe<TCoCommit>()) {
        auto world = maybeCommit.Cast().World();
        if (!world.Maybe<TResFill>()) {
            return node.Ptr();
        } else {
            node = world;
        }
    } else {
        return node.Ptr();
    }

    TKiExecDataQuerySettings execSettings;
    execSettings.Mode = KikimrCommitModeFlush(); /*because it is a pure query*/

    auto resFill = node.Cast<TResFill>();

    if (resFill.DelegatedSource().Value() != KikimrProviderName) {
        return node.Ptr();
    }

    if (resFill.Data().Maybe<TCoNth>().Tuple().Maybe<TCoRight>().Input().Maybe<TKiExecDataQuery>()) {
        return node.Ptr();
    }

    auto queryBlock = Build<TKiDataQueryBlock>(ctx, node.Pos())
        .Results()
            .Add()
                .Value(resFill.Data())
                .Columns(GetResultColumns(resFill, ctx))
                .RowsLimit().Build(GetResultRowsLimit(resFill))
                .Discard().Build(GetResultDiscard(resFill))
                .Build()
            .Build()
        .Effects()
            .Build()
        .Operations()
            .Build()
        .Settings()
            .Build()
        .Done();

    auto exec = Build<TKiExecDataQuery>(ctx, node.Pos())
        .World(resFill.World())
        .DataSink<TKiDataSink>()
            .Category().Build(KikimrProviderName)
            .Cluster().Build(cluster)
            .Build()
        .QueryBlocks()
            .Add({queryBlock})
            .Build()
        .Settings(execSettings.BuildNode(ctx, node.Pos()))
        .Ast<TCoVoid>().Build()
        .Done();

    auto data = Build<TCoNth>(ctx, node.Pos())
        .Tuple<TCoRight>()
            .Input(exec)
            .Build()
        .Index().Build(0)
        .Done();

    auto world = Build<TCoLeft>(ctx, node.Pos())
        .Input(exec)
        .Done();

    auto newResFill = ctx.ChangeChild(*ctx.ChangeChild(resFill.Ref(), 0, world.Ptr()), 3, data.Ptr());
    auto resCommit = Build<TCoCommit>(ctx, node.Pos())
        .World(newResFill)
        .DataSink<TResultDataSink>()
            .Build()
        .Done();

    return Build<TCoCommit>(ctx, node.Pos())
        .World(resCommit)
        .DataSink<TKiDataSink>()
            .Category().Build(KikimrProviderName)
            .Cluster().Build(cluster)
            .Build()
        .Settings(execSettings.BuildNode(ctx, node.Pos()))
        .Done().Ptr();
}

bool NeedsLegacyUpsertDefaultLookup(const TKikimrTableMetadata& table, const TCoAtomList& insertOnlyColumns, bool hasReturning) {
    if (insertOnlyColumns.Empty() || table.IsOlap()) {
        return false;
    }
    // Insert-only columns are omitted from the UPSERT. Their values are filled in only when the UPSERT inserts a row.
    // The legacy plan reads their stored values on a key conflict. For a DataShard UPSERT without RETURNING
    // or index writes, one writable expression default lets the shard handle all insert-only columns locally.
    return table.Kind != EKikimrTableKind::Datashard || hasReturning
        || std::ranges::any_of(table.Indexes, &TIndexDescription::ItUsedForWrite)
        || std::none_of(insertOnlyColumns.begin(), insertOnlyColumns.end(), [&](const TCoAtom& name) {
            const auto& column = table.Columns.at(name.Value());
            return column.IsDefaultFromExpression() && column.DefaultExpression->Writable;
        });
}

TYdbOperation GetTableOp(const TKiWriteTable& write) {
    auto mode = write.Mode().Value();
    if (mode == "upsert") {
        return TYdbOperation::Upsert;
    } else if (mode == "replace") {
        return TYdbOperation::Replace;
    } else if (mode == "insert_revert") {
        return TYdbOperation::InsertRevert;
    } else if (mode == "insert_abort" || mode == "append") {
        return TYdbOperation::InsertAbort;
    } else if (mode == "delete_on") {
        return TYdbOperation::DeleteOn;
    } else if (mode == "update_on") {
        return TYdbOperation::UpdateOn;
    } else if (mode == "fill_table") {
        return TYdbOperation::FillTable;
    }

    YQL_ENSURE(false, "Unexpected TKiWriteTable mode: " << mode);
}

} // namespace NYql
