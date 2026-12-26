#include "read_attributes_utils.h"
#include "rewrite_io_utils.h"
#include "yql_kikimr_provider_impl.h"

#include <ydb/core/base/table_index.h>
#include <ydb/core/external_sources/external_source_factory.h>
#include <ydb/core/fq/libs/result_formatter/result_formatter.h>
#include <ydb/core/kqp/expr_nodes/kqp_expr_nodes.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/host/kqp_translate.h>
#include <ydb/core/kqp/tracing/kqp_compile_trace.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/core/protos/kqp_lookup_source.pb.h>
#include <ydb/library/table_digest/aggregate.h>
#include <ydb/library/yql/dq/comp_nodes/dq_native_aggregation.h>
#include <ydb/library/yql/dq/expr_nodes/dq_expr_nodes.h>
#include <ydb/library/yql/providers/dq/expr_nodes/dqs_expr_nodes.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/value/value.h>

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/providers/common/config/transformer/yql_configuration_transformer.h>
#include <yql/essentials/providers/common/dq/yql_dq_integration_impl.h>
#include <yql/essentials/providers/common/provider/yql_data_provider_impl.h>
#include <yql/essentials/providers/common/transform/yql_lazy_init.h>
#include <yql/essentials/providers/common/provider/yql_provider.h>
#include <yql/essentials/providers/common/provider/yql_provider_names.h>
#include <yql/essentials/providers/common/schema/expr/yql_expr_schema.h>

#include <library/cpp/resource/resource.h>

#include <util/generic/is_in.h>
#include <util/generic/scope.h>

#include <algorithm>

namespace NYql {

bool ValidateExternalTablePgCompatibility(const TKikimrTableMetadata& metadata, bool disablePgCompatibility, TExprContext& ctx, TPositionHandle pos) {
    if (disablePgCompatibility) {
        for (const auto& [name, column] : metadata.Columns) {
            if (column.TypeInfo.GetTypeId() == NKikimr::NScheme::NTypeIds::Pg) {
                ctx.AddError(YqlIssue(ctx.GetPosition(pos), TIssuesIds::KIKIMR_UNSUPPORTED,
                    TStringBuilder() << "PostgreSQL compatibility is disabled for external table '" << metadata.Name
                        << "' because its schema contains PostgreSQL column '" << name << "' of type '" << column.Type
                        << "' (DisablePgCompatibility feature flag is on)"));
                return false;
            }
        }
    }
    return true;
}

TExprNode::TPtr BuildExternalTableSettings(TPositionHandle pos, TExprContext& ctx, const TMap<TString, NYql::TKikimrColumnMetadata>& columns, const NKikimr::NExternalSource::IExternalSource::TPtr& source, const TString& content) {
    TExprNode::TListType items;
    items.emplace_back(BuildSchemaFromMetadata(pos, ctx, columns));

    for (const auto& [key, values]: source->GetParameters(content)) {
        TExprNode::TListType children = {ctx.NewAtom(pos, NormalizeName(key))};
        children.reserve(values.size() + 1);
        for (const TString& value : values) {
            children.emplace_back(ctx.NewAtom(pos, value));
        }

        items.emplace_back(ctx.NewList(pos, std::move(children)));
    }

    return ctx.NewList(pos, std::move(items));
}


namespace {

using namespace NKikimr;
using namespace NNodes;

bool IsShowCreate(const TExprNode& read) {
    if (read.ChildrenSize() <= TKiReadTable::idx_Settings) {
        return false;
    }
    return !GetShowCreateSetting(*read.Child(TKiReadTable::idx_Settings)).empty();
}

TExprNode::TPtr BuildChecksum(const TExprNode::TPtr& input, TStringBuf algorithm, const TExprNode::TPtr& prefixes,
                             TTypeAnnotationContext& types, TExprContext& ctx) {
    const auto pos = input->Pos();
    const TString library = "/lib/ydb/digest.sql";
    auto modules = types.Modules->CreateMutableChild();
    if (!modules->AddFromMemory(library, NResource::Find(library), ctx, /*syntaxVersion=*/1, /*packageVersion=*/0)
        || !modules->Link(ctx)) {
        return nullptr;
    }

    const auto* exports = modules->GetModule(library);
    YQL_ENSURE(exports);
    const auto* symbol = exports->Symbols().FindPtr("$DigestFactory");
    YQL_ENSURE(symbol);
    TNodeOnNodeOwnedMap clones;
    auto factory = ctx.DeepCopy(**symbol, exports->ExprCtx(), clones, /*internStrings=*/true, /*copyTypes=*/false);

    auto row = ctx.NewArgument(pos, "row");
    auto value = ctx.NewCallable(pos, "RemoveSystemMembers", {row});
    if (prefixes->ChildrenSize()) {
        value = ctx.NewCallable(pos, "RemovePrefixMembers", {value, prefixes});
        const TStringBuf rowId = NTableIndex::NFulltext::RowIdColumn;
        if (std::ranges::any_of(prefixes->Children(), [rowId](const auto& prefix) {
            return rowId.StartsWith(prefix->Content());
        }))
        {
            // Preserve only the exact row ID, which may be absent from the input schema
            auto rowIdField = ctx.NewCallable(
                pos, "FilterMembers", { row, ctx.NewList(pos, { ctx.NewAtom(pos, rowId) }) });
            auto emptyPrefix = ctx.NewAtom(pos, "");
            value = ctx.NewCallable(
                pos, "FlattenMembers",
                {
                    ctx.NewList(pos, { emptyPrefix, value }),
                    ctx.NewList(pos, { emptyPrefix, rowIdField }),
                });
        }
    }
    auto extractor = ctx.NewLambda(pos, ctx.NewArguments(pos, {row}),
                                   ctx.NewCallable(pos, "PersistableRepr", {value}));
    factory = ctx.NewCallable(pos, "Apply", {factory, ctx.NewCallable(pos, "String", {ctx.NewAtom(pos, algorithm)})});
    auto itemType = ctx.NewCallable(pos, "ListItemType", {ctx.NewCallable(pos, "TypeOf", {input})});
    auto traits = ctx.NewCallable(pos, "Apply", {factory, itemType, extractor});
    auto handler = ctx.NewList(pos, {ctx.NewAtom(pos, "digest"), traits});
    auto aggregate = ctx.NewCallable(pos, "Aggregate", {
        input, ctx.NewList(pos, {}), ctx.NewList(pos, {handler}), ctx.NewList(pos, {})
    });

    auto result = ctx.NewArgument(pos, "row");
    auto project = ctx.NewLambda(pos, ctx.NewArguments(pos, {result}),
                                 ctx.NewCallable(pos, "Member", {result, ctx.NewAtom(pos, "digest")}));
    ctx.Step.Repeat(TExprStep::ExpandApplyForLambdas);
    return ctx.NewCallable(pos, "Map", {aggregate, project});
}

TExprNode::TPtr RewriteChecksumTable(
    const TExprNode::TPtr& input, TKikimrSessionContext& session, TTypeAnnotationContext& types, TExprContext& ctx) {
    if (!EnsureArgsCount(*input, 4, ctx) || !EnsureTuple(*input->Child(3), ctx)) {
        return nullptr;
    }
    const auto pos = input->Pos();
    auto settings = input->ChildPtr(3);
    TStringBuf algorithm = "CityHash64";
    if (const auto option = GetSetting(*settings, "algorithm")) {
        if (!EnsureTupleSize(*option, 2, ctx) || !EnsureAtom(*option->Child(1), ctx)) {
            return nullptr;
        }
        algorithm = option->Child(1)->Content();
    }
    if (!NDigest::TryParseAlgorithm(algorithm)) {
        ctx.AddError(TIssue(ctx.GetPosition(pos), TStringBuilder()
            << "Unsupported CHECKSUM TABLE algorithm: " << algorithm));
        return nullptr;
    }

    const auto publishOption = GetSetting(*settings, "publishtochangefeeds");
    if (publishOption) {
        // Publication adds a scheme transaction directly, without calling the DDL gateway.
        if (session.Tables().GetBindings()) {
            ctx.AddError(TIssue(ctx.GetPosition(pos), "Checksum publication is not supported with PRAGMA ydb.TableBindings"));
            return nullptr;
        }
        if (!EnsureTupleSize(*publishOption, 2, ctx) || !EnsureTupleMinSize(*publishOption->Child(1), 1, ctx)) {
            return nullptr;
        }
        for (const auto& name : publishOption->Child(1)->Children()) {
            if (!EnsureAtom(*name, ctx)) {
                return nullptr;
            }
        }
        settings = RemoveSetting(*settings, "publishtochangefeeds", ctx);
        if (!session.Query().PreparingQuery) {
            ctx.AddError(TIssue(ctx.GetPosition(pos), "Checksum publication requires a prepared execution plan"));
            return nullptr;
        }
        auto& physical = *session.Query().PreparingQuery->MutablePhysicalQuery();
        if (physical.TransactionsSize()) {
            ctx.AddError(TIssue(ctx.GetPosition(pos), "Checksum publication must be a standalone statement"));
            return nullptr;
        }
        TKikimrKey key(ctx);
        if (!key.Extract(*input->Child(2))) {
            return nullptr;
        }
        const auto path = key.GetTablePath();
        auto* tx = physical.AddTransactions();
        tx->SetType(NKqpProto::TKqpPhyTx::TYPE_SCHEME);
        auto* publication = tx->MutableSchemeOperation()->MutablePublishChecksum();
        publication->SetTable(session.Tables().GetTempTablePath(path).value_or(path));
        publication->SetAlgorithm(TString(algorithm));
        for (const auto& name : publishOption->Child(1)->Children()) {
            publication->AddChangefeeds(TString(name->Content()));
        }
    }

    auto prefixes = ctx.NewList(pos, {});
    if (const auto option = GetSetting(*settings, "systemcolumnprefixes")) {
        if (!EnsureTupleSize(*option, 2, ctx) || !EnsureTuple(*option->Child(1), ctx)) {
            return nullptr;
        }
        prefixes = option->ChildPtr(1);
        for (const auto& prefix : prefixes->Children()) {
            if (!EnsureAtom(*prefix, ctx)) {
                return nullptr;
            }
        }
    }
    settings = RemoveSetting(*RemoveSetting(*settings, "algorithm", ctx), "systemcolumnprefixes", ctx);
    auto read = ctx.NewCallable(pos, "Read!", {
        input->ChildPtr(0), input->ChildPtr(1), input->ChildPtr(2), ctx.NewCallable(pos, "Void", {}), settings
    });
    auto checksum = BuildChecksum(ctx.NewCallable(pos, "Right!", {read}), algorithm, prefixes, types, ctx);
    if (!checksum) {
        return nullptr;
    }
    ctx.Step.Repeat(TExprStep::DiscoveryIO)
            .Repeat(TExprStep::Epochs)
            .Repeat(TExprStep::Intents)
            .Repeat(TExprStep::LoadTablesMetadata)
            .Repeat(TExprStep::RewriteIO);
    return ctx.NewCallable(pos, "Cons!", {ctx.NewCallable(pos, "Left!", {read}), checksum});
}

class TKiSourceIntentDeterminationTransformer: public TKiSourceVisitorTransformer {
public:
    TKiSourceIntentDeterminationTransformer(TIntrusivePtr<TKikimrSessionContext> sessionCtx, TTypeAnnotationContext& types)
        : SessionCtx(sessionCtx)
        , Types(types)
    {}

    TStatus DoTransform(TExprNode::TPtr input, TExprNode::TPtr& output, TExprContext& ctx) override {
        if (input->IsCallable(TKiChecksumTable::CallableName())) {
            output = RewriteChecksumTable(input, *SessionCtx, Types, ctx);
            return output ? TStatus::Repeat : TStatus::Error;
        }
        // SHOW CREATE becomes a system view read before the gateway sees it.
        if (SessionCtx->Tables().GetBindings() && (input->IsCallable(ReadName) || input->IsCallable(TKiReadTable::CallableName()))
            && IsShowCreate(*input))
        {
            ctx.AddError(TIssue(ctx.GetPosition(input->Pos()), "SHOW CREATE is not supported with PRAGMA ydb.TableBindings"));
            return TStatus::Error;
        }
        return TKiSourceVisitorTransformer::DoTransform(input, output, ctx);
    }

private:
    TStatus HandleKiRead(TKiReadBase node, TExprContext& ctx) override {
        bool sysViewRewritten = false;
        TExprBase currentNode(node);
        if (auto maybeReadTable = currentNode.Maybe<TKiReadTable>()) {
            auto readTable = maybeReadTable.Cast();
            for (auto setting : readTable.Settings().Ref().ChildrenList()) {
                auto maybeTuple = TMaybeNode<TCoNameValueTuple>(setting);
                if (maybeTuple && maybeTuple.Cast().Name().Value() == "sysViewRewritten"sv) {
                    sysViewRewritten = true;
                }
            }
        }

        auto cluster = node.DataSource().Cluster();
        TKikimrKey key(ctx);
        if (!key.Extract(node.TableKey().Ref())) {
            return TStatus::Error;
        }

        return HandleKey(cluster, key, sysViewRewritten);
    }

    TStatus HandleRead(TExprBase node, TExprNode::TPtr& output, TExprContext& ctx) override {
        bool sysViewRewritten = false;
        if (auto maybeRead = node.Maybe<TCoRead>()) {
            auto read = maybeRead.Cast();
            for (auto arg : read.FreeArgs()) {
                if (auto maybeTuple = arg.Maybe<TCoNameValueTuple>()) {
                    auto tuple = maybeTuple.Cast();
                    if (tuple.Ref().Child(0)->Content() == "sysViewRewritten") {
                        sysViewRewritten = true;
                    }
                }
            }
        }

        auto cluster = node.Ref().Child(1)->Child(1)->Content();
        TKikimrKey key(ctx);
        if (!key.Extract(*node.Ref().Child(2))) {
            return TStatus::Error;
        }

        if (auto rewritten = TryRewriteShowCreateAtIntent(node.Ref(), key, sysViewRewritten, *SessionCtx, ctx)) {
            output = std::move(rewritten);
            return TStatus::Repeat;
        }

        return HandleKey(cluster, key, sysViewRewritten);
    }

    TStatus HandleLength(TExprBase node, TExprContext& ctx) override {
        Y_UNUSED(node);
        Y_UNUSED(ctx);
        return TStatus::Ok;
    }

    TStatus HandleConfigure(TExprBase node, TExprContext& ctx) override {
        Y_UNUSED(node);
        Y_UNUSED(ctx);
        return TStatus::Ok;
    }

private:
    TStatus HandleKey(const TStringBuf& cluster, const TKikimrKey& key, bool sysViewRewritten = false) {
        switch (key.GetKeyType()) {
            case TKikimrKey::Type::Database:
                return TStatus::Ok;

            case TKikimrKey::Type::Table:
            case TKikimrKey::Type::TableScheme: {
                auto& table = SessionCtx->Tables().GetOrAddTable(TString(cluster), SessionCtx->GetDatabase(),
                    key.GetTablePath(), ETableType::Table, sysViewRewritten);

                if (key.GetKeyType() == TKikimrKey::Type::TableScheme) {
                    table.RequireStats();
                }

                return TStatus::Ok;
            }

            case TKikimrKey::Type::TableList:
                return TStatus::Ok;

            case TKikimrKey::Type::Role:
                return TStatus::Ok;

            case TKikimrKey::Type::Object:
                return TStatus::Ok;
            case TKikimrKey::Type::Topic:
                return TStatus::Ok;
            case TKikimrKey::Type::Permission:
                return TStatus::Ok;
            case TKikimrKey::Type::PGObject:
                return TStatus::Ok;
            case TKikimrKey::Type::Replication:
                return TStatus::Ok;
            case TKikimrKey::Type::Transfer:
                return TStatus::Ok;
            case TKikimrKey::Type::BackupCollection:
                return TStatus::Ok;
            case TKikimrKey::Type::Sequence:
                return TStatus::Ok;
            case TKikimrKey::Type::Secret:
                return TStatus::Ok;
        }

        return TStatus::Error;
    }

private:
    TIntrusivePtr<TKikimrSessionContext> SessionCtx;
    TTypeAnnotationContext& Types;
};

class TKiSourceLoadTableMetadataTransformer : public TGraphTransformerBase {
public:
    TKiSourceLoadTableMetadataTransformer(
        TIntrusivePtr<IKikimrGateway> gateway,
        TIntrusivePtr<TKikimrSessionContext> sessionCtx,
        TTypeAnnotationContext& types,
        const NExternalSource::IExternalSourceFactory::TPtr& externalSourceFactory,
        bool isInternalCall)
        : Gateway(gateway)
        , SessionCtx(sessionCtx)
        , Types(types)
        , ExternalSourceFactory(externalSourceFactory)
        , IsInternalCall(isInternalCall)
    {}

    TStatus DoTransform(TExprNode::TPtr input, TExprNode::TPtr& output, TExprContext& ctx) final {
        output = input;

        if (ctx.Step.IsDone(TExprStep::LoadTablesMetadata)) {
            return TStatus::Ok;
        }

        if (Types.DataSinkMap.contains(TString(FunctionProviderName))) {
            VisitExpr(input, [&](const TExprNode::TPtr& node) {
                if (auto function = TMaybeNode<TDqSqlExternalFunction>(node)) {
                    for (const auto& setting : function.Cast().Settings().Ref().Children()) {
                        if (setting->Head().Content() == "connection") {
                            const TString path(setting->Tail().Tail().Content());
                            auto& table =
                                SessionCtx->Tables().GetOrAddTable(SessionCtx->GetCluster(), SessionCtx->GetDatabase(), path, ETableType::Table);
                            table.DisableAuthInfo();
                        }
                    }
                }
                return true;
            });
        }

        size_t tablesCount = SessionCtx->Tables().GetTables().size();
        TVector<NThreading::TFuture<void>> futures;
        futures.reserve(tablesCount);
        std::optional<THashMap<std::pair<TString, TString>, THashMap<TString, TString>>> readAttributes;
        const bool isShowCreate = ContainsShowCreateSetting(*input);
        auto* trace = SessionCtx->QueryPtr()->CompileTrace.Get();
        NKikimr::NKqp::TCompileTraceDependencies dependencies(trace, "Await table metadata");
        TVector<std::shared_ptr<IKikimrGateway::TTableMetadataResult>> dependencyResults;

        for (auto& it : SessionCtx->Tables().GetTables()) {
            const TString& clusterName = it.first.first;
            const TString& tableName = it.first.second;
            TKikimrTableDescription& table = SessionCtx->Tables().GetTable(clusterName, tableName);

            if (table.Metadata || table.GetTableType() != ETableType::Table) {
                continue;
            }

            const THashMap<TString, TString>* readAttrs = nullptr;
            if (!table.Metadata && clusterName != NKqp::DefaultKikimrPublicClusterName) {
                if (!readAttributes) {
                    readAttributes = GatherReadAttributes(*input, ctx);
                }
                readAttrs = readAttributes->FindPtr(std::make_pair(clusterName, tableName));
            }

            auto emplaceResult = LoadResults.emplace(std::make_pair(clusterName, tableName),
                std::make_shared<IKikimrGateway::TTableMetadataResult>());

            YQL_ENSURE(emplaceResult.second);
            auto queryType = SessionCtx->Query().Type;
            auto& result = emplaceResult.first->second;

            // A table's future can include multiple concurrent gateway requests.
            auto dependency = dependencies.Start("Resolve table metadata");
            dependency.Attribute("db.collection.name", tableName);
            if (trace) {
                dependencyResults.push_back(result);
            }
            // Low verbosity keeps requests under the enclosing compiler phase.
            auto future = [&] {
                if (trace) {
                    trace->Push(dependency);
                }
                Y_DEFER {
                    if (trace) {
                        trace->Pop(dependency);
                    }
                };
                TMaybe<TString> boundPath;
                if (const auto* bindings = SessionCtx->Tables().GetBindings()) {
                    boundPath = bindings->Resolve(tableName);
                }
                return Gateway->LoadTableMetadata(clusterName, boundPath.GetOrElse(tableName),
                    IKikimrGateway::TLoadTableMetadataSettings()
                                .WithTableStats(table.GetNeedsStats())
                                .WithPrivateTables(IsInternalCall)
                                .WithExternalDatasources(SessionCtx->Config().FeatureFlags.GetEnableExternalDataSources())
                                .WithAuthInfo(isShowCreate ? false : table.GetNeedAuthInfo())
                                .WithExternalSourceFactory(ExternalSourceFactory)
                                .WithReadAttributes(readAttrs ? std::move(*readAttrs) : THashMap<TString, TString>{})
                                .WithSysViewRewritten(table.GetSysViewRewritten())
                                .WithTopicsIo(SessionCtx->Config().FeatureFlags.GetEnableTopicsSqlIoOperations())
                );
            }();
            future = NKikimr::NKqp::TraceCompileDependency(std::move(future), std::move(dependency),
                [](const IKikimrGateway::TTableMetadataResult& value) { return value.Success(); });

            futures.push_back(future.Apply([result, queryType]
                (const NThreading::TFuture<IKikimrGateway::TTableMetadataResult>& future) {
                    YQL_ENSURE(!future.HasException());
                    const auto& value = future.GetValue();
                    switch (queryType) {
                        case EKikimrQueryType::Unspecified: {
                            if (value.Metadata) {
                                if (!value.Metadata->Indexes.empty()) {
                                    result->AddIssue(TIssue({}, TStringBuilder()
                                        << "Using index tables unsupported for legacy or unspecified request type"));
                                    result->SetStatus(TIssuesIds::KIKIMR_INDEX_METADATA_LOAD_FAILED);
                                    return;
                                }
                            }
                        }
                        break;
                    default:
                        break;
                    }
                    *result = value;
                }));
        }

        if (futures.empty()) {
            return TStatus::Ok;
        }

        AsyncFuture = dependencies.Await(
            NThreading::WaitExceptionOrAll(futures),
            [results = std::move(dependencyResults)] {
                // A missing table is a successful load, e.g. for CREATE TABLE:
                // whether the query needs the table is checked later.
                return std::ranges::all_of(results, [](const auto& result) {
                    return result->Success();
                });
            });
        return TStatus::Async;
    }

    NThreading::TFuture<void> DoGetAsyncFuture(const TExprNode& input) final {
        Y_UNUSED(input);
        return AsyncFuture;
    }

    // Returns true if any read node in the AST carries a SHOW CREATE setting.
    // Only the read's Settings tuple is inspected (via IsShowCreate), so
    // unrelated string literals that happen to spell a setting name (e.g. in a
    // WHERE clause) cannot trigger a false positive. Runs against raw `Read!`
    // callables since DoApplyAsyncChanges executes before RewriteIO turns them
    // into TKiReadTable.
    bool ContainsShowCreateSetting(const TExprNode& input) {
        bool found = false;
        VisitExpr(input, [&](const TExprNode& node) -> bool {
            if (found) {
                return false;
            }
            if (node.IsCallable(ReadName) && IsShowCreate(node)) {
                found = true;
                return false;
            }
            return true;
        });
        return found;
    }

    bool AddCluster(const std::pair<TString, TString>& table, IKikimrGateway::TTableMetadataResult& res, TExprNode::TPtr input, TExprContext& ctx, bool isShowCreate, bool needAuthInfo) {
        auto& metadata = *res.Metadata;
        if (metadata.Kind != EKikimrTableKind::External) {
            return true;
        }

        // Schema-only operations must work without resolved secrets.
        if (isShowCreate || !needAuthInfo) {
            return true;
        }

        if (!ExternalSourceFactory) {
            ctx.AddError(NYql::TIssue(ctx.GetPosition(input->Pos()), TStringBuilder()
                << "Unsupported. Failed to load metadata for table: " << NCommon::FullTableName(table.first, table.second)
                << " (external source factory is doesn't set), please contact internal support"));
            return false;
        }

        try {
            const auto& dataSource = metadata.GetResolvedExternalDataSource();
            const TString providerName = dataSource.GetProviderName(ExternalSourceFactory);
            auto it = Types.DataSourceMap.find(providerName);
            if (it == Types.DataSourceMap.end()) {
                ctx.AddError(NYql::TIssue(ctx.GetPosition(input->Pos()), TStringBuilder()
                    << "Unsupported. Failed to load metadata for table: " << NCommon::FullTableName(table.first, table.second)
                    << " data source " << providerName << " doesn't exist, please contact internal support"));
                return false;
            }

            auto properties = dataSource.BuildConnectorProperties();
            it->second->AddCluster(dataSource.GetDataSourcePath(), properties);
        } catch (const std::exception& exception) {
            ctx.AddError(NYql::TIssue(ctx.GetPosition(input->Pos()), TStringBuilder()
                << "Failed to add external source cluster for table: " << NCommon::FullTableName(table.first, table.second)
                << ": " << exception.what()));
            return false;
        }

        return true;
    }

    TStatus DoApplyAsyncChanges(TExprNode::TPtr input, TExprNode::TPtr& output, TExprContext& ctx) final {
        output = input;
        YQL_ENSURE(AsyncFuture.HasValue());
        if (auto* trace = SessionCtx->QueryPtr()->CompileTrace.Get()) {
            trace->ResumeWaits();
        }

        auto gatheredAttributes = GatherReadAttributes(*input, ctx);
        const bool isShowCreate = ContainsShowCreateSetting(*input);
        for (auto& it : LoadResults) {
            const auto& table = it.first;
            IKikimrGateway::TTableMetadataResult& res = *it.second;

            if (res.Success()) {
                res.ReportIssues(ctx.IssueManager);
                TString cluster = it.first.first;
                TString tablePath = table.second;
                YQL_ENSURE(res.Metadata);
                const bool bound = SessionCtx->Tables().IsBoundPath(tablePath);
                if (res.Metadata->Temporary) {
                    if (bound) {
                        ctx.AddError(TIssue(ctx.GetPosition(input->Pos()), "Cannot bind a session temporary table"));
                        return TStatus::Error;
                    }
                    tablePath = *res.Metadata->QueryName;
                }
                TKikimrTableDescription* tableDesc = &SessionCtx->Tables().GetTable(cluster, tablePath);
                tableDesc->Metadata = bound
                    ? SessionCtx->Tables().RegisterTableArgument(tablePath, res.Metadata)
                    : res.Metadata;

                bool sysColumnsEnabled = SessionCtx->Config().SystemColumnsEnabled();
                YQL_ENSURE(tableDesc->Metadata->Indexes.size() == tableDesc->Metadata->ImplTables.size());
                for (auto implTable : tableDesc->Metadata->ImplTables) {
                    // Local indexes (e.g. column-store bloom / bloom-ngram / min-max) have
                    // no impl table, so their slot is null. Skip them.
                    if (!implTable) {
                        continue;
                    }
                    do {
                        auto nextImplTable = implTable->Next;
                        auto& desc = SessionCtx->Tables().GetOrAddTable(implTable->Cluster, SessionCtx->GetDatabase(), implTable->Name);
                        SessionCtx->Tables().AddIndexImplTableToMainTableMapping(tablePath, implTable->Name);
                        desc.Metadata = std::move(implTable);
                        desc.Load(ctx, sysColumnsEnabled);
                        implTable = std::move(nextImplTable);
                    } while (implTable);
                }

                if (!tableDesc->Load(ctx, sysColumnsEnabled)) {
                    LoadResults.clear();
                    return TStatus::Error;
                }

                if (tableDesc->Metadata->Kind == EKikimrTableKind::External) {
                    auto currentAttributes = gatheredAttributes.FindPtr(std::make_pair(cluster, tablePath));
                    if (currentAttributes && !currentAttributes->empty()) {
                        ReplaceReadAttributes(*input, *currentAttributes, cluster, tablePath, tableDesc->Metadata, ctx);
                    }
                }

                if (!AddCluster(table, res, input, ctx, isShowCreate, tableDesc->GetNeedAuthInfo())) {
                    LoadResults.clear();
                    return TStatus::Error;
                }

                if (const auto& preparingQuery = SessionCtx->Query().PreparingQuery;
                        preparingQuery
                        && res.Metadata->Kind == EKikimrTableKind::View
                ) {
                    // Transactions compare view versions by physical path across bound and direct reads.
                    const auto& viewMetadata = *res.Metadata;
                    auto* viewInfo = preparingQuery->MutablePhysicalQuery()->MutableViewInfos()->Add();
                    viewInfo->SetTableName(viewMetadata.Name);
                    auto* pathId = viewInfo->MutableTableId();
                    pathId->SetOwnerId(viewMetadata.PathId.OwnerId());
                    pathId->SetTableId(viewMetadata.PathId.TableId());
                    viewInfo->SetSchemaVersion(viewMetadata.SchemaVersion);
                }
            } else {
                TIssueScopeGuard issueScope(ctx.IssueManager, [input, &table, &ctx]() {
                    return MakeIntrusive<TIssue>(TIssue(ctx.GetPosition(input->Pos()), TStringBuilder()
                        << "Failed to load metadata for table: "
                        << NCommon::FullTableName(table.first, table.second)));
                });

                res.ReportIssues(ctx.IssueManager);
                LoadResults.clear();
                return TStatus::Error;
            }
        }
        output = input;

        LoadResults.clear();
        return TStatus::Ok;
    }

    void Rewind() final {
        LoadResults.clear();
        AsyncFuture = {};
    }

private:
    TIntrusivePtr<IKikimrGateway> Gateway;
    TIntrusivePtr<TKikimrSessionContext> SessionCtx;
    TTypeAnnotationContext& Types;
    NExternalSource::IExternalSourceFactory::TPtr ExternalSourceFactory;
    const bool IsInternalCall;

    THashMap<std::pair<TString, TString>, std::shared_ptr<IKikimrGateway::TTableMetadataResult>> LoadResults;
    NThreading::TFuture<void> AsyncFuture;
};

class TKikimrConfigurationTransformer : public NCommon::TProviderConfigurationTransformer {
public:
    TKikimrConfigurationTransformer(TIntrusivePtr<TKikimrSessionContext> sessionCtx,
        const TTypeAnnotationContext& types)
        : TProviderConfigurationTransformer(sessionCtx->ConfigPtr(), types, TString(KikimrProviderName))
        , SessionCtx(sessionCtx) {}

protected:
    const THashSet<TStringBuf> AllowedScriptingPragmas = {
        "scanquery"
    };

    bool HandleAttr(TPositionHandle pos, const TString& cluster, const TString& name, const TMaybe<TString>& value,
        TExprContext& ctx) final
    {
        YQL_ENSURE(SessionCtx->Query().Type != EKikimrQueryType::Unspecified);

        if (name == "dqhashaggregationdescriptorversion") {
            // A bound on the shared registration would also reject KQP settings during initialization
            NCommon::TDispatcher<TKikimrSettings> pragma;
            pragma.AddSetting("DqHashAggregationDescriptorVersion", &TKikimrSettings::DqHashAggregationDescriptorVersion)
                .Upper(NMiniKQL::DqNativeAggregationVersion);
            return pragma.Dispatch(SessionCtx->Config(), cluster, name, value, NCommon::ISettingDispatcher::EStage::STATIC,
                NCommon::GetErrorCallback(pos, ctx), {});
        }

        auto normalizedValue = value;
        if (name == "DisableBlockExecution" && !normalizedValue) {
            normalizedValue = "true";
        }

        // Pragma names arrive here normalized (lowercase, no underscores).
        const bool tableBindings = name == "tablebindings";
        if (tableBindings) {
            if (!SessionCtx->Config().FeatureFlags.GetEnableFdwTempTableCache()) {
                ctx.AddError(YqlIssue(ctx.GetPosition(pos), TIssuesIds::KIKIMR_PRAGMA_NOT_SUPPORTED,
                    "Table bindings are disabled"));
                return false;
            }
            // Legacy scripts recompile query blocks without the original pragmas.
            const auto type = SessionCtx->Query().Type;
            if (type == EKikimrQueryType::YqlScript || type == EKikimrQueryType::YqlScriptStreaming) {
                ctx.AddError(YqlIssue(ctx.GetPosition(pos), TIssuesIds::KIKIMR_PRAGMA_NOT_SUPPORTED,
                    "PRAGMA ydb.TableBindings is not supported in YQL scripts"));
                return false;
            }
        }

        if (!GetDispatcher()->Dispatch(cluster, name, normalizedValue, NCommon::ISettingDispatcher::EStage::STATIC, NCommon::GetErrorCallback(pos, ctx))) {
            return false;
        }

        if (tableBindings) {
            // One declaration per request: a second one would silently replace the first.
            if (const auto& bindings = SessionCtx->Config().TableBindings.Get()) {
                if (!SessionCtx->Tables().SetBindings(*bindings, ctx.GetPosition(pos))) {
                    ctx.AddError(YqlIssue(ctx.GetPosition(pos), TIssuesIds::KIKIMR_PRAGMA_NOT_SUPPORTED,
                        "Table bindings are declared twice"));
                    return false;
                }
            }
        }

        if (name == "kqpdisablepessimisticlocks" && !SessionCtx->Query().IsolateEffects) {
            ctx.AddError(YqlIssue(ctx.GetPosition(pos), TIssuesIds::KIKIMR_PRAGMA_NOT_SUPPORTED, TStringBuilder()
                << "Pragma kikimr.KqpDisablePessimisticLocks is only supported for ReadCommittedRW isolation level"));
            return false;
        }

        if (GetDispatcher()->IsRuntime(name)) {
            bool pragmaAllowed = false;

            switch (SessionCtx->Query().Type) {
                case EKikimrQueryType::YqlInternal:
                    pragmaAllowed = true;
                    break;

                case EKikimrQueryType::YqlScript:
                case EKikimrQueryType::YqlScriptStreaming:
                    pragmaAllowed = AllowedScriptingPragmas.contains(name);
                    break;

                default:
                    break;
            }

            if (!pragmaAllowed) {
                ctx.AddError(YqlIssue(ctx.GetPosition(pos), TIssuesIds::KIKIMR_PRAGMA_NOT_SUPPORTED, TStringBuilder()
                    << "Pragma can't be set for YDB query in current execution mode: " << name));
                return false;
            }
        }

        return true;
    }

    bool HandleAuth(TPositionHandle pos, const TString& cluster, const TString& alias, TExprContext& ctx) final {
        YQL_ENSURE(SessionCtx->Query().Type != EKikimrQueryType::Unspecified);

        if (SessionCtx->Query().Type != EKikimrQueryType::YqlInternal) {
            ctx.AddError(YqlIssue(ctx.GetPosition(pos), TIssuesIds::KIKIMR_PRAGMA_NOT_SUPPORTED, TStringBuilder()
                << "Pragma auth not supported inside Kikimr query."));
            return false;
        }

        return TProviderConfigurationTransformer::HandleAuth(pos, cluster, alias, ctx);
    }

private:
    TIntrusivePtr<TKikimrSessionContext> SessionCtx;
};

class TKikimrDqIntegration : public NYql::TDqIntegrationBase {
public:
    explicit TKikimrDqIntegration(TIntrusivePtr<TKikimrSessionContext> sessionCtx)
    : SessionCtx(std::move(sessionCtx))
    {
    }

private:

    void FillLookupSourceSettings(const TExprNode& node, ::google::protobuf::Any& protoSettings, TString& sourceType) override {
        YQL_ENSURE(SessionCtx->Config().FeatureFlags.GetEnableDqSourceStreamLookupJoinLocalLookups(), "streamlookup() JOIN local table lookups are disabled. Please contact your system administrator to enable it");
        const TDqLookupSourceWrap wrap(&node);
        const auto settings = wrap.Settings().Cast<TCoAtomList>();
        const auto& path = settings.Item(0).StringValue();

        NKqpProto::TDqSourceKikimrLookupSource source;
        source.SetPath(path);
        source.SetDatabase(SessionCtx->GetDatabase());

        // preserve source description for read actor
        protoSettings.PackFrom(source);
        sourceType = KikimrProviderName;
    }

    TIntrusivePtr<TKikimrSessionContext> SessionCtx;
};

class TKikimrDataSource : public TDataProviderBase {
public:
    TKikimrDataSource(
        const NKikimr::NMiniKQL::IFunctionRegistry& functionRegistry,
        TTypeAnnotationContext& types,
        TIntrusivePtr<IKikimrGateway> gateway,
        TIntrusivePtr<TKikimrSessionContext> sessionCtx,
        const NExternalSource::IExternalSourceFactory::TPtr& externalSourceFactory,
        bool isInternalCall,
        TGUCSettings::TPtr gucSettings)
        : FunctionRegistry(functionRegistry)
        , Types(types)
        , Gateway(gateway)
        , SessionCtx(sessionCtx)
        , ExternalSourceFactory(externalSourceFactory)
        , GUCSettings(gucSettings)
        , ConfigurationTransformer([sessionCtx, &types] {
            return THolder<IGraphTransformer>(new TKikimrConfigurationTransformer(sessionCtx, types));
        })
        , IntentDeterminationTransformer([sessionCtx, &types] {
            return THolder<IGraphTransformer>(CreateSqlPathAliasesTransformer(sessionCtx,
                new TKiSourceIntentDeterminationTransformer(sessionCtx, types)).Release());
        })
        , LoadTableMetadataTransformer([gateway, sessionCtx, &types, externalSourceFactory, isInternalCall] {
            return THolder<IGraphTransformer>(CreateKiSourceLoadTableMetadataTransformer(gateway, sessionCtx, types, externalSourceFactory, isInternalCall).Release());
        })
        , TypeAnnotationTransformer([sessionCtx, &types] {
            return THolder<IGraphTransformer>(CreateKiSourceTypeAnnotationTransformer(sessionCtx, types).Release());
        })
        , CallableExecutionTransformer([gateway, sessionCtx, &types] {
            return THolder<IGraphTransformer>(CreateKiSourceCallableExecutionTransformer(gateway, sessionCtx, types).Release());
        })
        , ConstraintsTransformer([sessionCtx] {
            return THolder<IGraphTransformer>(CreateKiSourceConstraintsTransformer(sessionCtx).Release());
        })
    {
        if (!sessionCtx->Config().GetEnableCompilerOptimizations()) {
            ConfigurationTransformer.Get();
            IntentDeterminationTransformer.Get();
            LoadTableMetadataTransformer.Get();
            TypeAnnotationTransformer.Get();
            CallableExecutionTransformer.Get();
            ConstraintsTransformer.Get();
        }
        Y_UNUSED(FunctionRegistry);
        Y_UNUSED(Types);

        YQL_ENSURE(gateway);
        YQL_ENSURE(sessionCtx);
    }

    ~TKikimrDataSource() {}

    TStringBuf GetName() const override {
        return KikimrProviderName;
    }

    bool Initialize(TExprContext& ctx) override {
        KikimrDqIntegration = MakeHolder<TKikimrDqIntegration>(SessionCtx);

        TString defaultToken;
        if (auto credential = Types.Credentials->FindCredential(TString("default_") + KikimrProviderName)) {
            if (credential->Category != KikimrProviderName) {
                ctx.AddError(TIssue({}, TStringBuilder()
                    << "Mismatch default credential category, expected: " << KikimrProviderName
                    << ", but found: " << credential->Category));
                return false;
            }

            defaultToken = credential->Content;
        }

        if (defaultToken.empty()) {
            if (!Types.Credentials->GetUserCredentials().OauthToken.empty()) {
                defaultToken = Types.Credentials->GetUserCredentials().OauthToken;
            }
        }

        for (auto& cluster : Gateway->GetClusters()) {
            auto token = defaultToken;

            if (auto credential = Types.Credentials->FindCredential(TString("default_") + cluster)) {
                if (credential->Category != KikimrProviderName) {
                    ctx.AddError(TIssue({}, TStringBuilder()
                        << "Mismatch credential category, for cluster " << cluster
                        << " expected: " << KikimrProviderName
                        << ", but found: " << credential->Category));
                    return false;
                }

                token = credential->Content;
            }

            TIntrusiveConstPtr<NACLib::TUserToken> tokenPtr = new NACLib::TUserToken(token);
            if (!token.empty()) {
                Gateway->SetToken(cluster, tokenPtr);
            }
        }

        return true;
    }

    IGraphTransformer& GetConfigurationTransformer() override {
        return *ConfigurationTransformer;
    }

    IGraphTransformer& GetIntentDeterminationTransformer() override {
        return *IntentDeterminationTransformer;
    }

    IGraphTransformer& GetLoadTableMetadataTransformer() override {
        return *LoadTableMetadataTransformer;
    }

    IGraphTransformer& GetTypeAnnotationTransformer(bool instantOnly) override {
        Y_UNUSED(instantOnly);
        return *TypeAnnotationTransformer;
    }

    IGraphTransformer& GetConstraintTransformer(bool instantOnly, bool subGraph) override {
        Y_UNUSED(instantOnly, subGraph);
        return *ConstraintsTransformer;
    }

    IGraphTransformer& GetCallableExecutionTransformer() override {
        return *CallableExecutionTransformer;
    }

    bool ValidateParameters(TExprNode& node, TExprContext& ctx, TMaybe<TString>& cluster) override {
        if (node.IsCallable(TCoDataSource::CallableName())) {
            if (node.Child(0)->Content() == YdbProviderName) {
                node.ChildRef(0) = ctx.RenameNode(*node.Child(0), KikimrProviderName);
            }

            if (node.Child(0)->Content() == KikimrProviderName) {
                if (node.Child(1)->Content().empty()) {
                    ctx.AddError(TIssue(ctx.GetPosition(node.Child(1)->Pos()), "Empty cluster name"));
                    return false;
                }

                cluster = TString(node.Child(1)->Content());
                return true;
            }
        }

        ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), "Invalid Kikimr DataSource parameters."));
        return false;
    }

    bool CanParse(const TExprNode& node) override {
        if (node.IsCallable(ReadName)) {
            return node.Child(1)->Child(0)->Content() == KikimrProviderName;
        }

        if (node.IsCallable(TKiReadTable::CallableName()) ||
            node.IsCallable(TKiReadTableScheme::CallableName()) ||
            node.IsCallable(TKiReadTableList::CallableName()) ||
            node.IsCallable(TKiChecksumTable::CallableName()))
        {
            return TKiDataSource(node.ChildPtr(1)).Category() == KikimrProviderName;
        }

        if (
            IsIn({EKikimrQueryType::Query, EKikimrQueryType::Script}, SessionCtx->Query().Type)
            &&
            (
                node.IsCallable(TDqSourceWrap::CallableName()) ||
                node.IsCallable(TDqSourceWideWrap::CallableName()) ||
                node.IsCallable(TDqSourceWideBlockWrap::CallableName()) ||
                node.IsCallable(TDqReadWrap::CallableName()) ||
                node.IsCallable(TDqReadWideWrap::CallableName()) ||
                node.IsCallable(TDqReadBlockWideWrap::CallableName()) ||
                node.IsCallable(TDqSource::CallableName()) ||
                node.IsCallable(TDqLookupSourceWrap::CallableName())
            )
        )
        {
            return true;
        }

        YQL_ENSURE(!KikimrDataSourceFunctions().contains(node.Content()));
        return false;
    }

    bool IsPersistent(const TExprNode& node) override {
        if (node.IsCallable(ReadName)) {
            return node.Child(1)->Child(0)->Content() == KikimrProviderName;
        }

        if (node.IsCallable(TKiReadTable::CallableName())) {
            return TKiDataSource(node.ChildPtr(1)).Category() == KikimrProviderName;
        }

        return false;
    }

    bool CanPullResult(const TExprNode& node, TSyncMap& syncList, bool& canRef) override {
        Y_UNUSED(syncList);
        canRef = false;

        if (node.IsCallable(TCoRight::CallableName())) {
            const auto input = node.Child(0);
            if (input->IsCallable(TKiReadTableList::CallableName())) {
                return true;
            }

            if (input->IsCallable(TKiReadTableScheme::CallableName())) {
                return true;
            }
        }

        if (auto maybeRight = TMaybeNode<TCoNth>(&node).Tuple().Maybe<TCoRight>()) {
            if (maybeRight.Input().Maybe<TKiExecDataQuery>()) {
                return true;
            }
        }

        return false;
    }

    bool CanExecute(const TExprNode& node) override {
        if (node.IsCallable(TKiReadTableScheme::CallableName()) || node.IsCallable(TKiReadTableList::CallableName())) {
            return true;
        }

        if (auto configure = TMaybeNode<TCoConfigure>(&node)) {
            if (configure.DataSource().Maybe<TKiDataSource>()) {
                return true;
            }
        }

        return false;
    }

    TExprNode::TPtr RewriteIO(const TExprNode::TPtr& node, TExprContext& ctx) override {
        auto read = node->Child(0);
        if (!read->IsCallable(ReadName)) {
            ythrow yexception() << "Expected Read!";
        }

        TKiDataSource source(read->ChildPtr(1));
        TKikimrKey key(ctx);
        if (!key.Extract(*read->Child(2))) {
            return nullptr;
        }

        TString newName;
        switch (key.GetKeyType()) {
            case TKikimrKey::Type::Table:
                newName = TKiReadTable::CallableName();
                break;
            case TKikimrKey::Type::TableScheme:
                newName = TKiReadTableScheme::CallableName();
                break;
            case TKikimrKey::Type::TableList:
                newName = TKiReadTableList::CallableName();
                break;
            default:
                YQL_ENSURE(false, "Unsupported Kikimr KeyType.");
        }

        const TString cluster = source.Cluster().StringValue();
        const TString tablePath = key.GetTablePath();
        auto& tableDesc = SessionCtx->Tables().GetTable(cluster, tablePath);
        if (key.GetKeyType() == TKikimrKey::Type::Table) {
            YQL_ENSURE(tableDesc.Metadata);
            if (tableDesc.Metadata->Kind != EKikimrTableKind::Datashard &&
                read->ChildrenSize() > TKiReadTable::idx_Settings)
            {
                const auto& settings = *read->Child(TKiReadTable::idx_Settings);
                if (HasSetting(settings, "samplingrate") || HasSetting(settings, "samplingseed") ||
                    HasSetting(settings, "samplingmemtablestride"))
                {
                    ctx.AddError(TIssue(node->Pos(ctx), "Sampling is supported only for row tables"));
                    return nullptr;
                }
            }
            if (tableDesc.Metadata->Kind == EKikimrTableKind::External) {
                // SHOW CREATE EXTERNAL DATA SOURCE / EXTERNAL TABLE reads never touch
                // the external source itself — they are rewritten downstream into
                // reads of .sys/show_create.
                if (IsShowCreate(*read)) {
                    auto newRead = ctx.RenameNode(*read, newName);
                    auto retChildren = node->ChildrenList();
                    retChildren[0] = newRead;
                    return ctx.ChangeChildren(*node, std::move(retChildren));
                }
                if (tableDesc.Metadata->IsExternalDataSource() && tableDesc.Metadata->TableType == NYql::ETableType::Unknown) {
                    ctx.AddError(TIssue(node->Pos(ctx),
                                        TStringBuilder() << "Attempt to read from external data source \"" << tablePath << "\" without table. Please specify table to read from"));
                    return nullptr;
                }
                if (tableDesc.Metadata->IsExternalDataSource()) {
                    YQL_ENSURE(ExternalSourceFactory);
                    const auto& dataSource = tableDesc.Metadata->ExternalDataSource();
                    const TString providerName = dataSource.GetProviderName(ExternalSourceFactory);
                    ctx.Step.Repeat(TExprStep::DiscoveryIO)
                            .Repeat(TExprStep::Epochs)
                            .Repeat(TExprStep::Intents)
                            .Repeat(TExprStep::LoadTablesMetadata)
                            .Repeat(TExprStep::RewriteIO);
                    auto readArgs = read->ChildrenList();
                    readArgs[1] = Build<TCoDataSource>(ctx, node->Pos())
                                    .Category(ctx.NewAtom(node->Pos(), providerName))
                                    .FreeArgs()
                                        .Add(readArgs[1]->ChildrenList()[1])
                                    .Build()
                                    .Done().Ptr();
                    if (dataSource.IsMessageStream() && dataSource.GetDatabaseType() == EDatabaseType::YT) {
                        auto sourceArgs = readArgs[1]->ChildrenList();
                        sourceArgs.push_back(ctx.NewAtom(node->Pos(), "message_stream"));
                        readArgs[1] = ctx.ChangeChildren(*readArgs[1], std::move(sourceArgs));
                    }
                    readArgs[2] = ctx.NewCallable(node->Pos(), "MrTableConcat", { readArgs[2] });
                    auto newRead = ctx.ChangeChildren(*read, std::move(readArgs));
                    auto retChildren = node->ChildrenList();
                    retChildren[0] = newRead;
                    return ctx.ChangeChildren(*node, std::move(retChildren));
                } else if (tableDesc.Metadata->IsExternalTable()) {
                    YQL_ENSURE(ExternalSourceFactory);
                    const auto& databaseType = tableDesc.Metadata->GetExternalSourceDatabaseType();
                    if (!databaseType) {
                        ctx.AddError(TIssue(node->Pos(ctx), TStringBuilder()
                            << "Unknown source type for external table \"" << tablePath << "\""));
                        return nullptr;
                    }
                    if (!ValidateExternalTablePgCompatibility(*tableDesc.Metadata,
                            SessionCtx->Config().FeatureFlags.GetDisablePgCompatibility(), ctx, read->Child(2)->Pos())) {
                        return nullptr;
                    }
                    const auto& source = ExternalSourceFactory->GetOrCreate(*databaseType);
                    ctx.Step.Repeat(TExprStep::DiscoveryIO)
                            .Repeat(TExprStep::Epochs)
                            .Repeat(TExprStep::Intents)
                            .Repeat(TExprStep::LoadTablesMetadata)
                            .Repeat(TExprStep::RewriteIO);
                    TExprNode::TPtr path = ctx.NewCallable(node->Pos(), "String", { ctx.NewAtom(node->Pos(), tableDesc.Metadata->ExternalTable().GetLocation()) });
                    auto table = ctx.NewList(node->Pos(), {ctx.NewAtom(node->Pos(), "table"), path});
                    auto newKey = ctx.NewCallable(node->Pos(), "Key", {table});
                    auto newRead = Build<TCoRead>(ctx, node->Pos())
                                            .World(read->Child(0))
                                            .DataSource(
                                                Build<TCoDataSource>(ctx, node->Pos())
                                                    .Category(ctx.NewAtom(node->Pos(), source->GetName()))
                                                    .FreeArgs()
                                                        .Add(ctx.NewAtom(node->Pos(), tableDesc.Metadata->ExternalTable().GetDataSourcePath()))
                                                        .Add(ctx.NewAtom(node->Pos(), tableDesc.Metadata->Name))
                                                    .Build()
                                                .Done().Ptr()
                                            )
                                            .FreeArgs()
                                                .Add(ctx.NewCallable(node->Pos(), "MrTableConcat", {newKey}))
                                                .Add(ctx.NewCallable(node->Pos(), "Void", {}))
                                                .Add(BuildExternalTableSettings(node->Pos(), ctx, tableDesc.Metadata->Columns, source, tableDesc.Metadata->ExternalTable().GetContent()))
                                            .Build()
                                            .Done().Ptr();
                    auto retChildren = node->ChildrenList();
                    retChildren[0] = newRead;
                    return ctx.ChangeChildren(*node, std::move(retChildren));
                }
            } else if (tableDesc.Metadata->Kind == EKikimrTableKind::View && !IsShowCreate(*read)) {

                ctx.Step
                    .Repeat(TExprStep::ExpandApplyForLambdas)
                    .Repeat(TExprStep::ExprEval)
                    .Repeat(TExprStep::DiscoveryIO)
                    .Repeat(TExprStep::Epochs)
                    .Repeat(TExprStep::Intents)
                    .Repeat(TExprStep::LoadTablesMetadata)
                    .Repeat(TExprStep::RewriteIO);

                const auto& viewData = tableDesc.Metadata->ViewPersistedData;

                NKqp::TKqpTranslationSettingsBuilder settingsBuilder(
                    SessionCtx->Query().Type,
                    cluster,
                    viewData.QueryText,
                    SessionCtx->Config().GetYqlBindingsMode(),
                    GUCSettings
                );
                settingsBuilder.SetFromConfig(SessionCtx->Config());
                return RewriteReadFromView(node, ctx, settingsBuilder, Types.Modules, viewData);
            }
        }

        auto newRead = ctx.RenameNode(*read, newName);

        if (auto maybeRead = TMaybeNode<TKiReadTable>(newRead)) {
            auto read = maybeRead.Cast();
        }

        auto retChildren = node->ChildrenList();
        retChildren[0] = newRead;
        auto ret = ctx.ChangeChildren(*node, std::move(retChildren));
        return ret;
    }

    TExprNode::TPtr OptimizePull(const TExprNode::TPtr& source, const TFillSettings& fillSettings, TExprContext& ctx,
        IOptimizationContext& optCtx) override
    {
        auto queryType = SessionCtx->Query().Type;
        if (queryType == EKikimrQueryType::Scan || queryType == EKikimrQueryType::Query) {
            return source;
        }

        if (auto execQuery = TMaybeNode<TCoNth>(source).Tuple().Maybe<TCoRight>().Input().Maybe<TKiExecDataQuery>()) {
            auto nth = TCoNth(source);
            ui32 index = ::FromString<ui32>(nth.Index());

            if (nth.Ref().GetTypeAnn()->GetKind() != ETypeAnnotationKind::List) {
                return source;
            }

            auto exec = execQuery.Cast();
            auto queryBlocks = exec.QueryBlocks();

            ui32 blockId = 0;
            ui32 startBlockIndex = 0;
            while (blockId < queryBlocks.ArgCount() && startBlockIndex + queryBlocks.Arg(blockId).Results().Size() <= index) {
                startBlockIndex += queryBlocks.Arg(blockId).Results().Size();
                ++blockId;
            }
            auto results = queryBlocks.Arg(blockId).Results();

            auto result = results.Item(index - startBlockIndex);
            ui64 rowsLimit = ::FromString<ui64>(result.RowsLimit());
            if (!rowsLimit) {
                if (!fillSettings.RowsLimitPerWrite) {
                    return source;
                }

                // NOTE: RowsLimitPerWrite in OptimizePull already incremented by one, see result provider
                // implementation for details
                rowsLimit = *fillSettings.RowsLimitPerWrite - 1;
            }

            auto newResult = Build<TKiResult>(ctx, result.Pos())
                .Value<TCoTake>()
                    .Input(result.Value())
                    .Count<TCoUint64>()
                        .Literal().Build(ToString(rowsLimit + 1))
                        .Build()
                    .Build()
                .Columns(result.Columns())
                .RowsLimit().Build(ToString(rowsLimit))
                .Discard(result.Discard())
                .Done();

            auto newResults = ctx.ChangeChild(results.Ref(), index - startBlockIndex, newResult.Ptr());
            auto newQueryBlock = ctx.ChangeChild(queryBlocks.Arg(blockId).Ref(), 0, std::move(newResults));
            auto newQueryBlocks = ctx.ChangeChild(queryBlocks.Ref(), blockId, std::move(newQueryBlock));

            auto newExec = Build<TKiExecDataQuery>(ctx, exec.Pos())
                .World(exec.World())
                .DataSink(exec.DataSink())
                .QueryBlocks(newQueryBlocks)
                .Settings(exec.Settings())
                .Ast(exec.Ast())
                .Done();

            auto ret = Build<TCoNth>(ctx, nth.Pos())
                .Tuple<TCoRight>()
                    .Input(newExec)
                    .Build()
                .Index(nth.Index())
                .Done();

            optCtx.RemapNode(exec.Ref(), newExec.Ptr());
        }

        return source;
    }

    bool GetDependencies(const TExprNode& node, TExprNode::TListType& children, bool compact) override {
        Y_UNUSED(compact);
        if (CanExecute(node)) {
            children.push_back(node.ChildPtr(0));
            return true;
        }

        return false;
    }

    TString GetProviderPath(const TExprNode& node) override {
        Y_UNUSED(node);

        return TString(KikimrProviderName);
    }

    NYql::IDqIntegration *GetDqIntegration() override {
        return KikimrDqIntegration.Get();
    }

private:
    const NKikimr::NMiniKQL::IFunctionRegistry& FunctionRegistry;
    TTypeAnnotationContext& Types;
    TIntrusivePtr<IKikimrGateway> Gateway;
    TIntrusivePtr<TKikimrSessionContext> SessionCtx;
    NExternalSource::IExternalSourceFactory::TPtr ExternalSourceFactory;
    TGUCSettings::TPtr GUCSettings;

    TLazyInitHolder<IGraphTransformer> ConfigurationTransformer;
    TLazyInitHolder<IGraphTransformer> IntentDeterminationTransformer;
    TLazyInitHolder<IGraphTransformer> LoadTableMetadataTransformer;
    TLazyInitHolder<IGraphTransformer> TypeAnnotationTransformer;
    TLazyInitHolder<IGraphTransformer> CallableExecutionTransformer;
    const TLazyInitHolder<IGraphTransformer> ConstraintsTransformer;
    THolder<IDqIntegration> KikimrDqIntegration;
};

} // anonymous namespace

IGraphTransformer::TStatus TKiSourceVisitorTransformer::DoTransform(TExprNode::TPtr input,
    TExprNode::TPtr& output, TExprContext& ctx)
{
    YQL_ENSURE(input->Type() == TExprNode::Callable);
    output = input;

    if (auto node = TMaybeNode<TKiReadBase>(input)) {
        return HandleKiRead(node.Cast(), ctx);
    }

    if (input->IsCallable(ReadName)) {
        return HandleRead(TExprBase(input), output, ctx);
    }

    if (input->IsCallable(ConfigureName)) {
        return HandleConfigure(TExprBase(input), ctx);
    }

    ctx.AddError(TIssue(ctx.GetPosition(input->Pos()), TStringBuilder() << "(Kikimr DataSource) Unsupported function: "
        << input->Content()));
    return TStatus::Error;
}

TIntrusivePtr<IDataProvider> CreateKikimrDataSource(
    const NKikimr::NMiniKQL::IFunctionRegistry& functionRegistry,
    TTypeAnnotationContext& types,
    TIntrusivePtr<IKikimrGateway> gateway,
    TIntrusivePtr<TKikimrSessionContext> sessionCtx,
    const NExternalSource::IExternalSourceFactory::TPtr& externalSourceFactory,
    bool isInternalCall,
    TGUCSettings::TPtr gucSettings)
{
    return new TKikimrDataSource(functionRegistry, types, gateway, sessionCtx, externalSourceFactory, isInternalCall, gucSettings);
}

TAutoPtr<IGraphTransformer> CreateKiSourceLoadTableMetadataTransformer(TIntrusivePtr<IKikimrGateway> gateway,
    TIntrusivePtr<TKikimrSessionContext> sessionCtx,
    TTypeAnnotationContext& types,
    const NExternalSource::IExternalSourceFactory::TPtr& externalSourceFactory,
    bool isInternalCall)
{
    return new TKiSourceLoadTableMetadataTransformer(gateway, sessionCtx, types, externalSourceFactory, isInternalCall);
}

} // namespace NYql
