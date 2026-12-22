#include "yql_kikimr_provider_impl.h"

#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/core/kqp/sql/translator.h>
#include <ydb/library/yql/dq/type_ann/dq_type_ann.h>
#include <ydb/services/metadata/optimization/abstract.h>

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/issue/yql_issue.h>
#include <yql/essentials/providers/common/provider/yql_data_provider_impl.h>
#include <yql/essentials/providers/common/transform/yql_lazy_init.h>
#include <yql/essentials/providers/common/provider/yql_provider.h>
#include <yql/essentials/providers/common/proto/gateways_config.pb.h>
#include <yql/essentials/providers/common/transform/yql_visit.h>
#include <yql/essentials/utils/log/log.h>

namespace NYql {

namespace {

using namespace NKikimr;
using namespace NNodes;

bool HasUpdateIntersection(const NCommon::TWriteTableSettings& settings) {
    THashSet<TStringBuf> columnNames;
    auto equalStmts = settings.Update.Cast().Ptr()->Child(1);

    for (const auto& stmt : equalStmts->Children()) {
        auto columnName = stmt->Child(0)->Content();
        columnNames.insert(columnName);
    }

    bool hasIntersection = false;
    for (const auto& stmt : equalStmts->Children()) {
        VisitExpr(stmt->Child(1), [&columnNames, &hasIntersection] (const TExprNode::TPtr& node) {
            if (node->Content() == "Member"
                && node->ChildrenSize() > 1
                && columnNames.contains(node->Child(1)->Content())) {
                hasIntersection = true;
                return false;
            }
            return true;
        });
    }

    return hasIntersection;
}

class TKiSinkIntentDeterminationTransformer: public TKiSinkVisitorTransformer {
public:
    TKiSinkIntentDeterminationTransformer(TIntrusivePtr<TKikimrSessionContext> sessionCtx)
        : SessionCtx(sessionCtx) {}

private:
    TStatus HandleWriteTable(TKiWriteTable node, TExprContext& ctx) override {
        Y_UNUSED(ctx);

        auto cluster = node.DataSink().Cluster();
        auto table = node.Table();

        SessionCtx->Tables().GetOrAddTable(TString(cluster), SessionCtx->GetDatabase(), TString(table));
        return TStatus::Ok;
    }

    TStatus HandleUpdateTable(TKiUpdateTable node, TExprContext& ctx) override {
        Y_UNUSED(ctx);

        auto cluster = node.DataSink().Cluster();
        auto table = node.Table();

        SessionCtx->Tables().GetOrAddTable(TString(cluster), SessionCtx->GetDatabase(), TString(table));
        return TStatus::Ok;
    }

    TStatus HandleDeleteTable(TKiDeleteTable node, TExprContext& ctx) override {
        Y_UNUSED(ctx);

        auto cluster = node.DataSink().Cluster();
        auto table = node.Table();

        SessionCtx->Tables().GetOrAddTable(TString(cluster), SessionCtx->GetDatabase(), TString(table));
        return TStatus::Ok;
    }

    TStatus HandleCreateTable(TKiCreateTable node, TExprContext& ctx) override {
        Y_UNUSED(ctx);

        auto cluster = node.DataSink().Cluster();
        auto table = node.Table();

        SessionCtx->Tables().GetOrAddTable(TString(cluster), SessionCtx->GetDatabase(), TString(table));
        return TStatus::Ok;
    }

    TStatus HandleAlterTable(TKiAlterTable node, TExprContext& ctx) override {
        Y_UNUSED(ctx);

        auto cluster = node.DataSink().Cluster();
        auto table = node.Table();

        SessionCtx->Tables().GetOrAddTable(TString(cluster), SessionCtx->GetDatabase(), TString(table));
        return TStatus::Ok;
    }

    TStatus HandleDropTable(TKiDropTable node, TExprContext& ctx) override {
        Y_UNUSED(ctx);

        auto cluster = node.DataSink().Cluster();
        auto table = node.Table();

        SessionCtx->Tables().GetOrAddTable(TString(cluster), SessionCtx->GetDatabase(), TString(table));
        return TStatus::Ok;
    }

    TStatus HandleAnalyze(TKiAnalyzeTable node, TExprContext& ctx) override {
        Y_UNUSED(ctx);

        auto cluster = node.DataSink().Cluster();
        auto table = node.Table();

        SessionCtx->Tables().GetOrAddTable(TString(cluster), SessionCtx->GetDatabase(), TString(table));
        return TStatus::Ok;
    }

    TStatus HandleAlterDatabase(TKiAlterDatabase node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleCreateTopic(TKiCreateTopic node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleAlterTopic(TKiAlterTopic node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleDropTopic(TKiDropTopic node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleCreateReplication(TKiCreateReplication node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleAlterReplication(TKiAlterReplication node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleDropReplication(TKiDropReplication node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleCreateTransfer(TKiCreateTransfer node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleAlterTransfer(TKiAlterTransfer node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleDropTransfer(TKiDropTransfer node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleCreateSequence(NNodes::TKiCreateSequence node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleDropSequence(NNodes::TKiDropSequence node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleAlterSequence(NNodes::TKiAlterSequence node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleTruncateTable(NNodes::TKiTruncateTable node, TExprContext&) override {
        SessionCtx->Tables().GetOrAddTable(TString(node.DataSink().Cluster()), SessionCtx->GetDatabase(),
            TString(node.TablePath().Value()));
        return TStatus::Ok;
    }

    TStatus HandleModifyPermissions(TKiModifyPermissions node, TExprContext& ctx) override {
        Y_UNUSED(ctx, node);
        return TStatus::Ok;
    }

    TStatus HandleCreateBackupCollection(TKiCreateBackupCollection node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleAlterBackupCollection(TKiAlterBackupCollection node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleDropBackupCollection(TKiDropBackupCollection node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleBackup(TKiBackup node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleBackupIncremental(TKiBackupIncremental node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleRestore(TKiRestore node, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        Y_UNUSED(node);
        return TStatus::Ok;
    }

    TStatus HandleCreateUser(TKiCreateUser node, TExprContext& ctx) override {
        Y_UNUSED(ctx, node);
        return TStatus::Ok;
    }

    TStatus HandleAlterUser(TKiAlterUser node, TExprContext& ctx) override {
        Y_UNUSED(ctx, node);
        return TStatus::Ok;
    }

    TStatus HandleDropUser(TKiDropUser node, TExprContext& ctx) override {
        Y_UNUSED(ctx, node);
        return TStatus::Ok;
    }

    TStatus HandleUpsertObject(TKiUpsertObject node, TExprContext& ctx) override {
        Y_UNUSED(ctx, node);
        return TStatus::Ok;
    }

    TStatus HandleCreateObject(TKiCreateObject node, TExprContext& ctx) override {
        Y_UNUSED(node);
        Y_UNUSED(ctx);
        return TStatus::Ok;
    }

    TStatus HandleAlterObject(TKiAlterObject node, TExprContext& ctx) override {
        Y_UNUSED(node);
        Y_UNUSED(ctx);
        return TStatus::Ok;
    }

    TStatus HandleDropObject(TKiDropObject node, TExprContext& ctx) override {
        Y_UNUSED(node);
        Y_UNUSED(ctx);
        return TStatus::Ok;
    }

    TStatus HandleKillSession(TKiKillSession node, TExprContext& ctx) override {
        Y_UNUSED(node, ctx);
        return TStatus::Ok;
    }

    TStatus HandleCreateGroup(TKiCreateGroup node, TExprContext& ctx) override {
        Y_UNUSED(ctx, node);
        return TStatus::Ok;
    }

    TStatus HandleAlterGroup(TKiAlterGroup node, TExprContext& ctx) override {
        Y_UNUSED(ctx, node);
        return TStatus::Ok;
    }

    TStatus HandleRenameGroup(TKiRenameGroup node, TExprContext& ctx) override {
        Y_UNUSED(ctx, node);
        return TStatus::Ok;
    }

    TStatus HandleDropGroup(TKiDropGroup node, TExprContext& ctx) override {
        Y_UNUSED(ctx, node);
        return TStatus::Ok;
    }

    TStatus HandlePgDropObject(TPgDropObject node, TExprContext& ctx) override {
        Y_UNUSED(ctx, node);
        return TStatus::Ok;
    }

    TStatus HandleCreateSecret(TKiCreateSecret node, TExprContext& ctx) override {
        Y_UNUSED(ctx, node);
        return TStatus::Ok;
    }

    TStatus HandleAlterSecret(TKiAlterSecret node, TExprContext& ctx) override {
        Y_UNUSED(ctx, node);
        return TStatus::Ok;
    }

    TStatus HandleDropSecret(TKiDropSecret node, TExprContext& ctx) override {
        Y_UNUSED(ctx, node);
        return TStatus::Ok;
    }

    static void HandleDropTable(TIntrusivePtr<TKikimrSessionContext>& ctx, const NCommon::TWriteTableSettings& settings,
        const TKikimrKey& key, const TStringBuf& cluster)
    {
        auto tableType = settings.TableType.IsValid()
            ? GetTableTypeFromString(settings.TableType.Cast())
            : ETableType::Table; // v0, pg support
        ctx->Tables().GetOrAddTable(TString(cluster), ctx->GetDatabase(), key.GetTablePath(), tableType).DisableAuthInfo();
    }

    TStatus HandleWrite(TExprBase node, TExprContext& ctx) override {
        auto cluster = node.Ref().Child(1)->Child(1)->Content();
        TKikimrKey key(ctx);
        if (!key.Extract(*node.Ref().Child(2))) {
            return TStatus::Error;
        }

        switch (key.GetKeyType()) {
            case TKikimrKey::Type::Table: {
                NCommon::TWriteTableSettings settings = NCommon::ParseWriteTableSettings(
                    TExprList(node.Ref().ChildPtr(4)), ctx);
                if (!settings.Mode) {
                    ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), TStringBuilder()
                        << "Mode option is required for Kikimr table writes."));
                    return TStatus::Error;
                }
                auto mode = settings.Mode.Cast();

                if (mode == "drop" || mode == "drop_if_exists") {
                    HandleDropTable(SessionCtx, settings, key, cluster);
                    return TStatus::Ok;
                } else if (
                    mode == "upsert" ||
                    mode == "replace" ||
                    mode == "insert_revert" ||
                    mode == "insert_abort" ||
                    mode == "delete_on" ||
                    mode == "update_on" ||
                    mode == "fill_table" ||
                    mode == "upsert_increment")
                {
                    SessionCtx->Tables().GetOrAddTable(TString(cluster), SessionCtx->GetDatabase(), key.GetTablePath());
                    return TStatus::Ok;
                } else if (mode == "insert_ignore") {
                    ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), TStringBuilder()
                        << "INSERT OR IGNORE is not yet supported for Kikimr."));
                    return TStatus::Error;
                } else if (mode == "update") {
                    if (settings.IsBatch) {
                        if (SessionCtx->Tables().GetTables().size() != 0) {
                            ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), "Batch update is not supported for multiple tables."));
                            return TStatus::Error;
                        }

                        if (HasUpdateIntersection(settings)) {
                            ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), "Batch update is only supported for idempotent updates."));
                            return TStatus::Error;
                        }
                    }

                    if (!settings.PgFilter) {
                        if (!settings.Filter) {
                            ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), "Filter option is required for table update."));
                            return TStatus::Error;
                        }
                        if (!settings.Update) {
                            ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), "Update option is required for table update."));
                            return TStatus::Error;
                        }
                    }
                    SessionCtx->Tables().GetOrAddTable(TString(cluster), SessionCtx->GetDatabase(), key.GetTablePath());
                    return TStatus::Ok;
                } else if (mode == "delete") {
                    if (settings.IsBatch) {
                        if (SessionCtx->Tables().GetTables().size() != 0) {
                            ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), "Batch delete is not supported for multiple tables."));
                            return TStatus::Error;
                        }
                    }

                    if (!settings.Filter && !settings.PgFilter) {
                        ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), "Filter option is required for table delete."));
                        return TStatus::Error;
                    }
                    SessionCtx->Tables().GetOrAddTable(TString(cluster), SessionCtx->GetDatabase(), key.GetTablePath());
                    return TStatus::Ok;
                } else if (mode == "analyze") {
                    SessionCtx->Tables().GetOrAddTable(TString(cluster), SessionCtx->GetDatabase(), key.GetTablePath());
                    return TStatus::Ok;
                } else {
                    ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), TStringBuilder()
                        << "Unsupported Kikimr table write mode: " << settings.Mode.Cast().Value()));
                    return TStatus::Error;
                }
            }

            case TKikimrKey::Type::TableScheme: {
                NCommon::TWriteTableSettings settings = NCommon::ParseWriteTableSettings(
                    TExprList(node.Ref().ChildPtr(4)), ctx);
                if (!settings.Mode) {
                    ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), TStringBuilder()
                        << "Mode option is required for Kikimr scheme writes."));
                    return TStatus::Error;
                }

                auto mode = settings.Mode.Cast();

                auto tableType = settings.TableType.IsValid()
                    ? GetTableTypeFromString(settings.TableType.Cast())
                    : ETableType::Table; // v0 support

                if (mode == "create" || mode == "create_if_not_exists" || mode == "create_or_replace") {
                    if (!settings.Columns) {
                        ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), TStringBuilder()
                            << "No columns provided for create mode."));
                        return TStatus::Error;
                    }

                    SessionCtx->Tables().GetOrAddTable(TString(cluster), SessionCtx->GetDatabase(), key.GetTablePath(), tableType);
                    return TStatus::Ok;
                } else if (mode == "alter") {
                    if (!settings.AlterActions) {
                        ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), TStringBuilder()
                            << "No actions provided for alter mode."));
                        return TStatus::Error;
                    }

                    SessionCtx->Tables().GetOrAddTable(TString(cluster), SessionCtx->GetDatabase(), key.GetTablePath(), tableType);
                    return TStatus::Ok;
                } else if (mode == "drop" || mode == "drop_if_exists") {
                    HandleDropTable(SessionCtx, settings, key, cluster);
                    return TStatus::Ok;
                } else if (mode == "truncateTable") {
                    SessionCtx->Tables().GetOrAddTable(TString(cluster), SessionCtx->GetDatabase(), key.GetTablePath(), tableType);
                    return TStatus::Ok;
                }

                ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), TStringBuilder()
                    << "Unsupported Kikimr scheme write mode: " << settings.Mode.Cast().Value()));
                return TStatus::Error;
            }

            case TKikimrKey::Type::TableList:
                break;
            case TKikimrKey::Type::Database:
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

        ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), "Invalid table key type."));
        return TStatus::Error;
    }

    TStatus HandleCommit(TCoCommit node, TExprContext& ctx) override {
        Y_UNUSED(node);
        Y_UNUSED(ctx);

        return TStatus::Ok;
    }

    TStatus HandleDataQueryBlock(TKiDataQueryBlock node, TExprContext& ctx) override {
        Y_UNUSED(ctx);

        for (const auto& op : node.Operations()) {
            SessionCtx->Tables().GetOrAddTable(TString(op.Cluster()), SessionCtx->GetDatabase(), TString(op.Table()));
        }

        return TStatus::Ok;
    }

    TStatus HandleDataQueryBlocks(TKiDataQueryBlocks node, TExprContext& ctx) override {
        Y_UNUSED(node);
        Y_UNUSED(ctx);

        return TStatus::Ok;
    }

    TStatus HandleExecDataQuery(TKiExecDataQuery node, TExprContext& ctx) override {
        Y_UNUSED(node);
        Y_UNUSED(ctx);

        return TStatus::Ok;
    }

    TStatus HandleEffects(TKiEffects node, TExprContext& ctx) override {
        Y_UNUSED(node);
        Y_UNUSED(ctx);

        return TStatus::Ok;
    }

    TStatus HandleReturningList(TKiReturningList node, TExprContext& ctx) override {
        Y_UNUSED(node);
        Y_UNUSED(ctx);

        return TStatus::Ok;
    }

private:
    TIntrusivePtr<TKikimrSessionContext> SessionCtx;
};

class TKikimrDataSink : public TDataProviderBase {
public:
    TKikimrDataSink(
        const NKikimr::NMiniKQL::IFunctionRegistry& functionRegistry,
        TTypeAnnotationContext& types,
        TIntrusivePtr<IKikimrGateway> gateway,
        TIntrusivePtr<TKikimrSessionContext> sessionCtx,
        const NExternalSource::IExternalSourceFactory::TPtr& externalSourceFactory,
        TIntrusivePtr<IKikimrQueryExecutor> queryExecutor)
        : FunctionRegistry(functionRegistry)
        , Types(types)
        , Gateway(gateway)
        , SessionCtx(sessionCtx)
        , ExternalSourceFactory(externalSourceFactory)
        , IntentDeterminationTransformer([sessionCtx] {
            return THolder<IGraphTransformer>(CreateKiSinkIntentDeterminationTransformer(sessionCtx).Release());
        })
        , TypeAnnotationTransformer([gateway, sessionCtx, &types] {
            return THolder<IGraphTransformer>(CreateKiSinkTypeAnnotationTransformer(gateway, sessionCtx, types).Release());
        })
        , LogicalOptProposalTransformer([sessionCtx, &types] {
            return THolder<IGraphTransformer>(CreateKiLogicalOptProposalTransformer(sessionCtx, types).Release());
        })
        , PhysicalOptProposalTransformer([sessionCtx] {
            return THolder<IGraphTransformer>(CreateKiPhysicalOptProposalTransformer(sessionCtx).Release());
        })
        , CallableExecutionTransformer([gateway, sessionCtx, queryExecutor] {
            return THolder<IGraphTransformer>(CreateKiSinkCallableExecutionTransformer(gateway, sessionCtx, queryExecutor).Release());
        })
        , DqTypeAnnTransformer([] {
            return NDq::CreateDqTypeAnnotationTransformer();
        })
        , ConstraintsTransformer([sessionCtx] {
            return THolder<IGraphTransformer>(CreateKiSinkConstraintsTransformer(sessionCtx).Release());
        })
    {
        if (!sessionCtx->Config().GetEnableCompilerOptimizations()) {
            IntentDeterminationTransformer.Get();
            TypeAnnotationTransformer.Get();
            LogicalOptProposalTransformer.Get();
            PhysicalOptProposalTransformer.Get();
            CallableExecutionTransformer.Get();
            DqTypeAnnTransformer.Get();
            ConstraintsTransformer.Get();
        }
        Y_UNUSED(FunctionRegistry);
        Y_UNUSED(Types);

        Y_DEBUG_ABORT_UNLESS(gateway);
        Y_DEBUG_ABORT_UNLESS(sessionCtx);
        Y_DEBUG_ABORT_UNLESS(queryExecutor);
    }

    ~TKikimrDataSink() {}

    TStringBuf GetName() const override {
        return KikimrProviderName;
    }

    TExprNode::TPtr GetClusterInfo(const TString& cluster, TExprContext& ctx) override {
        Y_UNUSED(cluster);
        Y_UNUSED(ctx);
        return {};
    }

    IGraphTransformer& GetIntentDeterminationTransformer() override {
        return *IntentDeterminationTransformer;
    }

    IGraphTransformer& GetLogicalOptProposalTransformer() override {
        return *LogicalOptProposalTransformer;
    }

    IGraphTransformer& GetPhysicalOptProposalTransformer() override {
        return *PhysicalOptProposalTransformer;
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
        if (node.IsCallable(TCoDataSink::CallableName())) {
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

        ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), "Invalid Kikimr DataSink parameters."));
        return false;
    }

    bool CanParse(const TExprNode& node) override {
        if (node.IsCallable(WriteName)) {
            return node.Child(1)->Child(0)->Content() == KikimrProviderName;
        }

        if (KikimrDataSinkFunctions().contains(node.Content())) {
            return true;
        }

        if (const auto* extendedTypeAnn = SessionCtx->GetInternalTypeAnnTransformer()) {
            if (extendedTypeAnn->CanParse(node) || DqTypeAnnTransformer->CanParse(node)) {
                return true;
            }
        }

        return false;
    }

    bool CanExecute(const TExprNode& node) override {
        if (node.IsCallable(TKiAlterDatabase::CallableName())) {
            return true;
        }

        if (node.IsCallable(TKiTruncateTable::CallableName())) {
            return true;
        }

        if (node.IsCallable(TKiExecDataQuery::CallableName())) {
            return true;
        }

        if (node.IsCallable(TKiCreateTable::CallableName())
            || node.IsCallable(TKiDropTable::CallableName())
            || node.IsCallable(TKiAlterTable::CallableName())) {
            return true;
        }

        if (node.IsCallable(TKiCreateTopic::CallableName())
            || node.IsCallable(TKiAlterTopic::CallableName())
            || node.IsCallable(TKiDropTopic::CallableName())
        ) {
            return true;
        }

        if (node.IsCallable(TKiCreateReplication::CallableName())
            || node.IsCallable(TKiAlterReplication::CallableName())
            || node.IsCallable(TKiDropReplication::CallableName())
        ) {
            return true;
        }

        if (node.IsCallable(TKiCreateTransfer::CallableName())
            || node.IsCallable(TKiAlterTransfer::CallableName())
            || node.IsCallable(TKiDropTransfer::CallableName())
        ) {
            return true;
        }

        if (node.IsCallable(TKiCreateSequence::CallableName())
            || node.IsCallable(TKiDropSequence::CallableName())
            || node.IsCallable(TKiAlterSequence::CallableName())) {
            return true;
        }

        if (node.IsCallable(TKiCreateUser::CallableName())
            || node.IsCallable(TKiAlterUser::CallableName())
            || node.IsCallable(TKiDropUser::CallableName())
            || node.IsCallable(TKiCreateGroup::CallableName())
            || node.IsCallable(TKiAlterGroup::CallableName())
            || node.IsCallable(TKiRenameGroup::CallableName())
            || node.IsCallable(TKiDropGroup::CallableName())
            || node.IsCallable(TKiUpsertObject::CallableName())
            || node.IsCallable(TKiCreateObject::CallableName())
            || node.IsCallable(TKiAlterObject::CallableName())
            || node.IsCallable(TKiDropObject::CallableName())
            || node.IsCallable(TKiKillSession::CallableName()))
        {
            return true;
        }

        if (node.IsCallable(TKiModifyPermissions::CallableName())) {
            return true;
        }

        if(node.IsCallable(TPgDropObject::CallableName())) {
            return true;
        }

        if (node.IsCallable(TKiAnalyzeTable::CallableName())) {
            return true;
        }

        if (auto maybeRight = TMaybeNode<TCoNth>(&node).Tuple().Maybe<TCoRight>()) {
            if (maybeRight.Input().Maybe<TKiExecDataQuery>()) {
                return true;
            }
        }

        if (node.IsCallable(TKiCreateBackupCollection::CallableName())
            || node.IsCallable(TKiAlterBackupCollection::CallableName())
            || node.IsCallable(TKiDropBackupCollection::CallableName()))
        {
            return true;
        }

        if (node.IsCallable(TKiBackup::CallableName())
            || node.IsCallable(TKiBackupIncremental::CallableName())
            || node.IsCallable(TKiRestore::CallableName())
        ) {
            return true;
        }

        if (node.IsCallable(TKiCreateSecret::CallableName())
            || node.IsCallable(TKiAlterSecret::CallableName())
            || node.IsCallable(TKiDropSecret::CallableName())
        ) {
            return true;
        }

        return false;
    }

    bool CollectDiagnostics(NYson::TYsonWriter& writer) override {
        Y_UNUSED(writer);
        return false;
    }

    bool IsEvaluatedDefaultNode(TExprNode::TPtr input) {
        auto node = TExprBase(input);

        if (node.Maybe<TCoNothing>()) {
            return true;
        }

        if (input->IsCallable()
            && input->Content() == "PgCast"
            && input->ChildrenSize() >= 1
            && TExprBase(input->Child(0)).Maybe<TCoNull>())
        {
            return true;
        }

        if (node.Maybe<TCoAtom>()) {
            return true;
        }

        if (node.Maybe<TCoNull>()) {
            return true;
        }

        if (auto maybeJust = node.Maybe<TCoJust>()) {
            return IsEvaluatedDefaultNode(maybeJust.Cast().Input().Ptr());
        }

        if (node.Maybe<TCoPgConst>()) {
            return true;
        }

        if (node.Maybe<TCoDataCtor>()) {
            return true;
        }

        if (node.Maybe<TCoDataType>()) {
            return true;
        }

        if (node.Maybe<TCoPgType>()) {
            return true;
        }

        return false;
    }

    bool CanEvaluateDefaultValue(TExprNode::TPtr input) {
        if (IsEvaluatedDefaultNode(input)) {
            return true;
        }

        static const THashSet<TString> allowedNodes = {
            "Concat", "Just", "Optional", "SafeCast", "AsList",
            "+", "-", "*", "/", "%", "PgCast"};

        if (input->IsCallable("PgCast") && input->Child(0)->IsCallable("PgConst")) {
            return true;
        }

        if (input->IsCallable(allowedNodes)) {
            for (size_t i = 0; i < input->ChildrenSize(); i++) {
                auto callableInput = input->Child(i);
                if (!CanEvaluateDefaultValue(callableInput)) {
                    return false;
                }
            }
            return true;
        }

        return false;
    }

    bool EvaluateDefaultValuesIfNeeded(TExprContext& ctx, TExprList columns, bool createTable = false) {
        bool exprEvalNeeded = false;
        for (auto item : columns) {
            auto column = item.Cast<TExprList>();
            if (column.Size() <= 2) {
                continue;
            }
            auto constraints = column.Item(2).Cast<TCoNameValueTuple>().Value().Cast<TCoNameValueTupleList>();
            for (const auto& constraint : constraints) {
                if (constraint.Name().Value() != "default") {
                    continue;
                }

                auto& value = constraint.Ptr()->ChildRef(TCoNameValueTuple::idx_Value);
                if (FindNode(value, [](const TExprNode::TPtr& node) {
                    return node->IsCallable(NKqp::DefaultTableRowCallable);
                })) {
                    // The column compiler will validate and compile the original SQL.
                    constraint.Ptr()->ChildRef(0) = ctx.NewAtom(constraint.Pos(), "defaultForRow");
                    value = ctx.NewAtom(value->Pos(), "");
                    continue;
                }
                if (IsEvaluatedDefaultNode(value)) {
                    continue;
                }
                const bool evaluate = CanEvaluateDefaultValue(value);
                if (createTable) {
                    // The initial DDL type annotation can fail before the per-column compiler runs.
                    // WithIssue adds context to that diagnostic and disappears during type annotation.
                    const auto pos = value->Pos();
                    const auto& location = ctx.GetPosition(pos);
                    value = ctx.NewCallable(pos, "WithIssue", {value, ctx.NewAtom(pos, location.File),
                        ctx.NewAtom(pos, ToString(location.Row)), ctx.NewAtom(pos, ToString(location.Column)),
                        ctx.NewAtom(pos, TStringBuilder() << "DEFAULT expression of column " << column.Item(0).Ref().Content())});
                }
                if (evaluate) {
                    value = ctx.NewCallable(value->Pos(), "EvaluateExpr", {value});
                    exprEvalNeeded = true;
                }
            }
        }
        return exprEvalNeeded;
    }

    static TExprNode::TPtr MakeKiDropTable(const TExprNode::TPtr& node, const NCommon::TWriteTableSettings& settings,
        const TKikimrKey& key, TExprContext& ctx)
    {
        YQL_ENSURE(!settings.Columns);
        auto tableType = settings.TableType.IsValid()
            ? settings.TableType.Cast()
            : Build<TCoAtom>(ctx, node->Pos()).Value("table").Done(); // v0, pg support
        bool missingOk = (settings.Mode.Cast().Value() == "drop_if_exists");

        return Build<TKiDropTable>(ctx, node->Pos())
            .World(node->Child(0))
            .DataSink(node->Child(1))
            .Table().Build(key.GetTablePath())
            .Settings(settings.Other)
            .TableType(tableType)
            .MissingOk<TCoAtom>()
                .Value(missingOk)
            .Build()
            .Done()
            .Ptr();
    }

    static TExprNode::TPtr MakePgDropObject(const TExprNode::TPtr& node, const NCommon::TPgObjectSettings& settings,
                                           const TKikimrKey& key, TExprContext& ctx)
    {
        bool missingOk = (settings.IfExists.Cast().Value() == "true");

        return Build<TPgDropObject>(ctx, node->Pos())
                .World(node->Child(0))
                .DataSink(node->Child(1))
                .ObjectId().Build(key.GetPGObjectId())
                .TypeId().Build(key.GetPGObjectType())
                .MissingOk<TCoAtom>()
                    .Value(missingOk)
                .Build()
                .Done()
                .Ptr();
    }

    static TExprNode::TPtr MakeCreateSequence(const TExprNode::TPtr& node,
            const NCommon::TWriteSequenceSettings& settings, const TKikimrKey& key, TExprContext& ctx)
    {
        YQL_ENSURE(settings.Mode);
        if (node->Child(3)->Content() != "Void") {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Creating sequence with data is not supported."));
            return nullptr;
        }

        auto valueType = settings.ValueType.IsValid()
            ? settings.ValueType.Cast()
            : Build<TCoAtom>(ctx, node->Pos()).Value("int8").Done();

        auto temporary = settings.Temporary.IsValid()
            ? settings.Temporary.Cast()
            : Build<TCoAtom>(ctx, node->Pos()).Value("false").Done();

        if (temporary.Value() == "true") {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Creating temporary sequence data is not supported."));
            return nullptr;
        }

        auto existringOk = (settings.Mode.Cast().Value() == "create_if_not_exists");

        return Build<TKiCreateSequence>(ctx, node->Pos())
            .World(node->Child(0))
            .DataSink(node->Child(1))
            .Sequence().Build(key.GetPGObjectId())
            .ValueType(valueType)
            .Temporary(temporary)
            .ExistingOk<TCoAtom>()
                .Value(existringOk)
                .Build()
            .SequenceSettings(settings.SequenceSettings.Cast())
            .Settings(settings.Other)
            .Done()
            .Ptr();
    }

    static TExprNode::TPtr MakeDropSequence(const TExprNode::TPtr& node,
            const NCommon::TWriteSequenceSettings& settings, const TKikimrKey& key, TExprContext& ctx)
    {
        bool missingOk = (settings.Mode.Cast().Value() == "drop_if_exists");

        return Build<TKiDropSequence>(ctx, node->Pos())
            .World(node->Child(0))
            .DataSink(node->Child(1))
            .Sequence().Build(key.GetPGObjectId())
            .Settings(settings.Other)
            .MissingOk<TCoAtom>()
                .Value(missingOk)
            .Build()
            .Done()
            .Ptr();
    }

    static TExprNode::TPtr MakeAlterSequence(const TExprNode::TPtr& node,
            const NCommon::TWriteSequenceSettings& settings, const TKikimrKey& key, TExprContext& ctx)
    {
        YQL_ENSURE(settings.Mode);
        bool missingOk = (settings.Mode.Cast().Value() == "alter_if_exists");

        if (node->Child(3)->Content() != "Void") {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Alter sequence with data is not supported."));
            return nullptr;
        }

        auto valueType = settings.ValueType.IsValid()
            ? settings.ValueType.Cast()
            : Build<TCoAtom>(ctx, node->Pos()).Value("Null").Done();

        TString sequence;

        if (key.GetKeyType() == TKikimrKey::Type::Sequence) {
            sequence = key.GetSequencePath();
        } else if (key.GetKeyType() == TKikimrKey::Type::PGObject) {
            sequence = key.GetPGObjectId();
        } else {
            YQL_ENSURE(false, "Invalid key type for sequence");
        }


        return Build<TKiAlterSequence>(ctx, node->Pos())
            .World(node->Child(0))
            .DataSink(node->Child(1))
            .Sequence().Build(sequence)
            .ValueType(valueType)
            .SequenceSettings(settings.SequenceSettings.Cast())
            .Settings(settings.Other)
            .MissingOk<TCoAtom>()
                .Value(missingOk)
            .Build()
            .Done()
            .Ptr();
    }

    bool RewriteIOExternal(const TKikimrKey& key, const TExprNode::TPtr& node, const TCoAtom& mode, TExprContext& ctx, TExprNode::TPtr& resultNode) {
        TKiDataSink dataSink(node->ChildPtr(1));
        auto& tableDesc = SessionCtx->Tables().GetTable(TString{dataSink.Cluster()}, key.GetTablePath());
        if (!tableDesc.Metadata || tableDesc.Metadata->Kind != EKikimrTableKind::External) {
            return true;
        }

        auto& metadata = *tableDesc.Metadata;
        if (!metadata.IsExternalDataSource() && !metadata.IsExternalTable()) {
            YQL_CVLOG(NLog::ELevel::ERROR, NLog::EComponent::ProviderKikimr) << "Skip RewriteIO for external entity: unknown entity type";
            return true;
        }

        NCommon::TWriteTableSettings writeSettings = NCommon::ParseWriteTableSettings(TExprList(node->Child(4)), ctx);
        if (writeSettings.ReturningList.IsValid() && writeSettings.ReturningList.Cast().Size() > 0) {
            ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::KIKIMR_BAD_REQUEST,
                TStringBuilder() << "RETURNING is not supported for external data sources."));
            return false;
        }

        if (mode != "insert_abort") {
            if (mode == "drop" || mode == "drop_if_exists") {
                TString dropHint;
                if (metadata.IsExternalDataSource()) {
                    dropHint = "DROP EXTERNAL DATA SOURCE";
                } else if (metadata.IsExternalTable()) {
                    dropHint = "DROP EXTERNAL TABLE";
                }
                ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder() << "Cannot drop external entity by using DROP TABLE" << (dropHint ?  ". Please use " : "") << dropHint));
            } else {
                ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder() << "Write mode '" << static_cast<TStringBuf>(mode) << "' is not supported for external entities"));
            }
            return false;
        }

        if (metadata.IsExternalDataSource() && tableDesc.Metadata->TableType == NYql::ETableType::Unknown) {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder() << "Attempt to write to external data source \"" << key.GetTablePath() << "\" without table. Please specify table to write to"));
            return false;
        }

        const bool isExternalTable = metadata.IsExternalTable();
        if (isExternalTable && !ValidateExternalTablePgCompatibility(metadata,
                SessionCtx->Config().FeatureFlags.GetDisablePgCompatibility(), ctx, node->Child(2)->Pos())) {
            return false;
        }
        if (!ExternalWritePaths.insert(NCommon::FullTableName(dataSink.Cluster(), key.GetTablePath())).second) {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder()
                << "Multiple writes into same topic or external object is not supported. "
                << "Found multiple write operations for " << (isExternalTable ? "external table" : "object") << ": " << NCommon::FullTableName(dataSink.Cluster(), key.GetTablePath())));
            return false;
        }

        ctx.Step.Repeat(TExprStep::DiscoveryIO)
                .Repeat(TExprStep::Epochs)
                .Repeat(TExprStep::Intents)
                .Repeat(TExprStep::LoadTablesMetadata)
                .Repeat(TExprStep::RewriteIO);

        YQL_ENSURE(ExternalSourceFactory);
        if (metadata.IsExternalDataSource()) {
            const auto& dataSource = metadata.ExternalDataSource();
            const TString providerName = dataSource.GetProviderName(ExternalSourceFactory);
            auto writeArgs = node->ChildrenList();
            writeArgs[1] = Build<TCoDataSink>(ctx, node->Pos())
                            .Category(ctx.NewAtom(node->Pos(), providerName))
                            .FreeArgs()
                                .Add(writeArgs[1]->ChildrenList()[1])
                            .Build()
                            .Done().Ptr();
            resultNode = ctx.ChangeChildren(*node, std::move(writeArgs));
            return true;
        }

        const auto& externalTable = metadata.ExternalTable();
        const auto& databaseType = metadata.GetExternalSourceDatabaseType();
        if (!databaseType) {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder()
                << "Unknown source type for external table \"" << key.GetTablePath() << "\""));
            return false;
        }
        const auto& externalSourceInfo = ExternalSourceFactory->GetOrCreate(*databaseType);
        TExprNode::TPtr path = ctx.NewCallable(node->Pos(), "String", { ctx.NewAtom(node->Pos(), externalTable.GetLocation()) });
        auto table = ctx.NewList(node->Pos(), {ctx.NewAtom(node->Pos(), "table"), path});
        auto keyNode = ctx.NewCallable(node->Pos(), "Key", {table});
        resultNode = Build<TCoWrite>(ctx, node->Pos())
            .World(node->Child(0))
            .DataSink()
                .Category(ctx.NewAtom(node->Pos(), externalSourceInfo->GetName()))
                .FreeArgs()
                    .Add(ctx.NewAtom(node->Pos(), externalTable.GetDataSourcePath()))
                    .Build()
                .Build()
            .FreeArgs()
                .Add(keyNode)
                .Add(node->Child(3))
                .Add(BuildExternalTableSettings(node->Pos(), ctx, tableDesc.Metadata->Columns, externalSourceInfo, externalTable.GetContent()))
            .Build()
            .Done().Ptr();
        return true;
    }

    bool CheckIOSinkTable(const TKikimrKey& key, const TExprNode::TPtr& node, const TCoAtom& mode, TExprContext& ctx) {
        TKiDataSink dataSink(node->ChildPtr(1));
        auto& tableDesc = SessionCtx->Tables().GetTable(TString{dataSink.Cluster()}, key.GetTablePath());
        if (!tableDesc.Metadata) {
            return false;
        }

        if (tableDesc.Metadata->Kind == EKikimrTableKind::Olap
                && mode != "replace"
                && mode != "drop"
                && mode != "drop_if_exists"
                && mode != "insert_abort"
                && mode != "update"
                && mode != "upsert"
                && mode != "delete"
                && mode != "update_on"
                && mode != "delete_on"
                && mode != "analyze"
                && mode != "fill_table") {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder() << "Write mode '" << static_cast<TStringBuf>(mode) << "' is not supported for olap tables."));
            return true;
        }

        return false;
    }

    TExprNode::TPtr RewriteIO(const TExprNode::TPtr& node, TExprContext& ctx) override {
        YQL_ENSURE(node->IsCallable(WriteName), "Expected Write!, got: " << node->Content());

        TKikimrKey key(ctx);
        YQL_ENSURE(key.Extract(*node->Child(2)), "Failed to extract ydb key.");

        switch (key.GetKeyType()) {
            case TKikimrKey::Type::Database: {
                NCommon::TDatabaseSettings settings = NCommon::ParseDatabaseSettings(TExprList(node->Child(4)), ctx);
                YQL_ENSURE(settings.Mode);
                auto mode = settings.Mode.Cast();

                if (mode == "alterDatabase") {
                    return Build<TKiAlterDatabase>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .DatabasePath().Build(key.GetDatabasePath())
                        .Settings(settings.Other)
                        .Done()
                        .Ptr();
                }

                break;
            }
            case TKikimrKey::Type::Table: {
                NCommon::TWriteTableSettings settings = NCommon::ParseWriteTableSettings(TExprList(node->Child(4)), ctx);
                YQL_ENSURE(settings.Mode);
                auto mode = settings.Mode.Cast();

                TExprNode::TPtr resultNode;
                if (!RewriteIOExternal(key, node, mode, ctx, resultNode)) {
                    return nullptr;
                }

                if (resultNode) {
                    return resultNode;
                }

                if (CheckIOSinkTable(key, node, mode, ctx)) {
                    return nullptr;
                }

                if (!settings.ReturningList.IsValid()) {
                    settings.ReturningList = Build<TExprList>(ctx, node->Pos()).Done();
                }

                auto returningColumns = Build<TCoAtomList>(ctx, node->Pos()).Done();

                auto fillStar = [&]() {
                    bool sysColumnsEnabled = SessionCtx->Config().SystemColumnsEnabled();

                    auto dataSinkNode = node->Child(1);
                    TKiDataSink dataSink(dataSinkNode);
                    auto table = SessionCtx->Tables().EnsureTableExists(
                        TString(dataSink.Cluster()),
                        key.GetTablePath(), node->Pos(), ctx);

                    if (table) {
                        returningColumns = BuildColumnsList(*table, node->Pos(), ctx, sysColumnsEnabled, true /*ignoreWriteOnlyColumns*/);
                        return true;
                    } else {
                        return false;
                    }
                };

                TVector<TExprBase> columnsToReturn;
                for (const auto item : settings.ReturningList.Cast()) {
                    if (item.Maybe<TCoPgResultItem>()) {
                        auto pgResultNode = item.Cast<TCoPgResultItem>();
                        const auto value = pgResultNode.ExpandedColumns().Cast<TCoAtom>().Value();
                        if (value.empty()) {
                            if (!fillStar()) {
                                return nullptr;
                            }
                            break;
                        } else {
                            auto atom = Build<TCoAtom>(ctx, node->Pos())
                                .Value(value)
                                .Done();
                            columnsToReturn.emplace_back(std::move(atom));
                        }
                    } else if (auto returningItem = item.Maybe<TCoReturningListItem>()) {
                        columnsToReturn.push_back(returningItem.Cast().ColumnRef());
                    } else if (auto returningStar = item.Maybe<TCoReturningStar>()) {
                        if (!fillStar()) {
                            return nullptr;
                        }
                        break;
                    }
                }

                if (!columnsToReturn.empty()) {
                    returningColumns = Build<TCoAtomList>(ctx, node->Pos())
                        .Add(columnsToReturn)
                        .Done();
                }

                if (mode == "drop" || mode == "drop_if_exists") {
                    return MakeKiDropTable(node, settings, key, ctx);
                } else if (mode == "update") {
                    if (settings.Filter) {
                        YQL_ENSURE(settings.Update);
                        return Build<TKiUpdateTable>(ctx, node->Pos())
                            .World(node->Child(0))
                            .DataSink(node->Child(1))
                            .Table().Build(key.GetTablePath())
                            .Filter(settings.Filter.Cast())
                            .Update(settings.Update.Cast())
                            .ReturningColumns(returningColumns)
                            .IsBatch(
                                settings.IsBatch
                                ? ctx.NewAtom(node->Pos(), "true")
                                : ctx.NewAtom(node->Pos(), "false")
                            )
                            .Done()
                            .Ptr();
                    } else {
                        YQL_ENSURE(settings.PgFilter);
                        return Build<TKiWriteTable>(ctx, node->Pos())
                            .World(node->Child(0))
                            .DataSink(node->Child(1))
                            .Table().Build(key.GetTablePath())
                            .Input(settings.PgFilter.Cast())
                            .Mode()
                                .Value("update_on")
                            .Build()
                            .Settings(settings.Other)
                            .ReturningColumns(returningColumns)
                            .Done()
                            .Ptr();
                    }
                } else if (mode == "delete") {
                    YQL_ENSURE(settings.Filter || settings.PgFilter);
                    if (settings.Filter) {
                        return Build<TKiDeleteTable>(ctx, node->Pos())
                            .World(node->Child(0))
                            .DataSink(node->Child(1))
                            .Table().Build(key.GetTablePath())
                            .Filter(settings.Filter.Cast())
                            .ReturningColumns(returningColumns)
                            .IsBatch(
                                settings.IsBatch
                                ? ctx.NewAtom(node->Pos(), "true")
                                : ctx.NewAtom(node->Pos(), "false")
                            )
                            .Done()
                            .Ptr();
                    } else {
                        return Build<TKiWriteTable>(ctx, node->Pos())
                            .World(node->Child(0))
                            .DataSink(node->Child(1))
                            .Table().Build(key.GetTablePath())
                            .Input(settings.PgFilter.Cast())
                            .Mode()
                                .Value("delete_on")
                            .Build()
                            .Settings(settings.Other)
                            .ReturningColumns(returningColumns)
                            .Done()
                            .Ptr();
                    }
                } else if (mode == "analyze") {
                    auto columns = Build<TCoAtomList>(ctx, node->Pos());
                    TMaybeNode<TExprBase> sampleRate;
                    for (const auto& setting : settings.Other) {
                        if (setting.Name().Value() == "sampleRate") {
                            sampleRate = setting.Value();
                        }
                    }

                    for (const auto& column: settings.Columns.Cast().Ptr()->Children()) {
                        columns.Add(column);
                    }

                    return Build<TKiAnalyzeTable>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .Table().Build(key.GetTablePath())
                        .Columns(columns.Done())
                        .SampleRate(sampleRate)
                        .Done()
                        .Ptr();
                } else {
                    return Build<TKiWriteTable>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .Table().Build(key.GetTablePath())
                        .Input(node->Child(3))
                        .Mode(mode)
                        .Settings(settings.Other)
                        .ReturningColumns(returningColumns)
                        .Done()
                        .Ptr();
                }
            }

            case TKikimrKey::Type::TableScheme: {
                NCommon::TWriteTableSettings settings = NCommon::ParseWriteTableSettings(TExprList(node->Child(4)), ctx);
                YQL_ENSURE(settings.Mode);
                auto tableType = settings.TableType.IsValid()
                    ? settings.TableType.Cast()
                    : Build<TCoAtom>(ctx, node->Pos()).Value("table").Done(); // v0 support
                auto mode = settings.Mode.Cast();
                if (mode == "create" || mode == "create_if_not_exists" || mode == "create_or_replace") {
                    if (node->Child(3)->Content() != "Void") {
                        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Creating table with data is not supported."));
                        return nullptr;
                    }
                    YQL_ENSURE(settings.Columns);
                    if (settings.Columns.Cast().Empty()) {
                        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Creating table without columns is not supported."));
                        return nullptr;
                    }
                    for (const auto& column : settings.Columns.Cast()) {
                        if (column.Ptr()->ChildrenSize() < 2) {
                            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Creating table with columns without type is not supported."));
                            return nullptr;
                        }
                    }

                    const bool isExternalTable = settings.TableType && settings.TableType.Cast() == "externalTable";
                    if (!isExternalTable && !settings.PrimaryKey) {
                        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Primary key is required for ydb tables."));
                        return nullptr;
                    }

                    if (!settings.PrimaryKey.IsValid()) {
                        settings.PrimaryKey = Build<TCoAtomList>(ctx, node->Pos()).Done();
                    }

                    if (!settings.PartitionBy.IsValid()) {
                        settings.PartitionBy = Build<TCoAtomList>(ctx, node->Pos()).Done();
                    }

                    auto temporary = settings.Temporary.IsValid()
                        ? settings.Temporary.Cast()
                        : Build<TCoAtom>(ctx, node->Pos()).Value("false").Done();

                    const bool isCreateTableAs = std::any_of(
                        settings.Other.Ptr()->Children().begin(),
                        settings.Other.Ptr()->Children().end(),
                        [&](const TExprNode::TPtr& child) {
                            NYql::NNodes::TExprBase expr(child);
                            if (auto maybeTuple = expr.Maybe<TCoNameValueTuple>()) {
                                const auto tuple = maybeTuple.Cast();
                                const auto name = tuple.Name().Value();
                                return name == "ctas";
                            }
                            return false;
                        });

                    if (temporary.Value() == "true" && !SessionCtx->Config().GetEnableTempTablesForUser() && !isCreateTableAs) {
                        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Creating temporary table is not supported."));
                        return nullptr;
                    }

                    auto replaceIfExists = (settings.Mode.Cast().Value() == "create_or_replace");
                    auto existringOk = (settings.Mode.Cast().Value() == "create_if_not_exists");

                    auto createTable = Build<TKiCreateTable>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .Table().Build(key.GetTablePath())
                        .Temporary(temporary)
                        .Columns(settings.Columns.Cast())
                        .PrimaryKey(settings.PrimaryKey.Cast())
                        .Settings(settings.Other)
                        .Indexes(settings.Indexes.Cast())
                        .Statistics(settings.Statistics.Cast())
                        .Changefeeds(settings.Changefeeds.Cast())
                        .PartitionBy(settings.PartitionBy.Cast())
                        .ColumnFamilies(settings.ColumnFamilies.Cast())
                        .TableSettings(settings.TableSettings.Cast())
                        .TableType(tableType)
                        .ReplaceIfExists<TCoAtom>()
                            .Value(replaceIfExists)
                            .Build()
                        .ExistingOk<TCoAtom>()
                            .Value(existringOk)
                            .Build()
                        .Done();

                    bool exprEvalNeeded = EvaluateDefaultValuesIfNeeded(ctx, createTable.Cast<TKiCreateTable>().Columns(), /*createTable=*/true);
                    if (exprEvalNeeded) {
                        ctx.Step.Repeat(TExprStep::ExprEval);
                    }

                    return createTable.Ptr();

                } else if (mode == "alter") {
                    for (auto setting : settings.Other) {
                        if (setting.Name().Value() == "intent") {
                            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Old AST format for AlterTable"));
                            return nullptr;
                        }
                    }

                    YQL_ENSURE(settings.AlterActions);
                    YQL_ENSURE(!settings.AlterActions.Cast().Empty());
                    auto alterTable = Build<TKiAlterTable>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .Table().Build(key.GetTablePath())
                        .Actions(settings.AlterActions.Cast())
                        .TableType(tableType)
                        .Done();

                    bool exprEvalNeeded = false;
                    for (const auto& action : alterTable.Actions()) {
                        auto name = action.Name().Value();
                        if (name == "addColumns") {
                            exprEvalNeeded |= EvaluateDefaultValuesIfNeeded(ctx, action.Value().Cast<TExprList>());
                        }
                    }

                    if (exprEvalNeeded) {
                        ctx.Step.Repeat(TExprStep::ExprEval);
                    }

                    return alterTable.Ptr();

                } else if (mode == "drop" || mode == "drop_if_exists") {
                    return MakeKiDropTable(node, settings, key, ctx);
                } else if (mode == "truncateTable") {
                    auto truncateTable = Build<TKiTruncateTable>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .TablePath().Build(key.GetTablePath())
                        .Settings(settings.Other)
                        .Done();

                    return truncateTable.Ptr();
                } else {
                    YQL_ENSURE(false, "unknown TableScheme mode \"" << TString(mode) << "\"");
                }
            }

            case TKikimrKey::Type::TableList:
                break;

            case TKikimrKey::Type::Topic: {
                NCommon::TWriteTopicSettings settings = NCommon::ParseWriteTopicSettings(TExprList(node->Child(4)), ctx);
                YQL_ENSURE(settings.Mode);
                auto mode = settings.Mode.Cast();

                if (mode == "create" || mode == "create_if_not_exists") {
                    bool existingOk = mode == "create_if_not_exists";
                    return Build<TKiCreateTopic>(ctx, node->Pos())
                            .World(node->Child(0))
                            .DataSink(node->Child(1))
                            .Topic().Build(key.GetTopicPath())
                            .TopicSettings(settings.TopicSettings.Cast())
                            .Consumers(settings.Consumers.Cast())
                            .Settings(settings.Other)
                            .ExistingOk<TCoAtom>().Value(existingOk).Build()
                            .Done()
                            .Ptr();
                } else if (mode == "alter" || mode == "alter_if_exists") {
                    bool missingOk = mode == "alter_if_exists";
                    return Build<TKiAlterTopic>(ctx, node->Pos())
                            .World(node->Child(0))
                            .DataSink(node->Child(1))
                            .Topic().Build(key.GetTopicPath())
                            .TopicSettings(settings.TopicSettings.Cast())
                            .AddConsumers(settings.AddConsumers.Cast())
                            .AlterConsumers(settings.AlterConsumers.Cast())
                            .DropConsumers(settings.DropConsumers.Cast())
                            .Settings(settings.Other)
                            .MissingOk<TCoAtom>().Value(missingOk).Build()
                            .Done()
                            .Ptr();
                } else if (mode == "drop" || mode == "drop_if_exists") {
                    bool missingOk = (mode == "drop_if_exists");
                        return Build<TKiDropTopic>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .Topic().Build(key.GetTopicPath())
                        .Settings(settings.Other)
                        .MissingOk<TCoAtom>().Value(missingOk).Build()
                        .Done()
                        .Ptr();
                } else {
                    ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Unknown operation type for topic"));
                    return nullptr;
                }
                break;
            }
            case TKikimrKey::Type::Sequence: {
                NCommon::TWriteSequenceSettings settings = NCommon::ParseSequenceSettings(TExprList(node->Child(4)), ctx);

                YQL_ENSURE(settings.Mode);
                auto mode = settings.Mode.Cast();

                if (mode == "alter" || mode == "alter_if_exists") {
                    return MakeAlterSequence(node, settings, key, ctx);
                } else {
                    ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Unknown operation type for sequence"));
                    return nullptr;
                }

                break;
            }
            case TKikimrKey::Type::Object:
            {
                const auto& typeId = key.GetObjectType();
                NMetadata::IClassBehaviour::TPtr cBehaviour(NMetadata::IClassBehaviour::TFactory::Construct(typeId));
                YQL_ENSURE(cBehaviour, "Unsupported object type: \"" << typeId << "\"");

                NCommon::TWriteObjectSettings settings = NCommon::ParseWriteObjectSettings(TExprList(node->Child(4)), ctx);
                YQL_ENSURE(settings.Mode);
                auto mode = settings.Mode.Cast();

                TExprNode::TPtr ast;
                if (const auto optimizationManager = cBehaviour->ConstructOptimizationManager()) {
                    ast = optimizationManager->ExtractWorldFeatures(settings.Features, ctx);
                    if (!ast) {
                        return nullptr;
                    }
                } else {
                    ast = ctx.NewWorld(node->Pos());
                }

                if (mode == "upsertObject") {
                    return Build<TKiUpsertObject>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .ObjectId().Build(key.GetObjectId())
                        .TypeId().Build(key.GetObjectType())
                        .Features(settings.Features)
                        .Done()
                        .Ptr();
                } else if (mode == "createObject" || mode == "createObjectIfNotExists" || mode == "createObjectOrReplace") {
                    return Build<TKiCreateObject>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .ObjectId().Build(key.GetObjectId())
                        .TypeId().Build(typeId)
                        .Features(settings.Features)
                        .ReplaceIfExists<TCoAtom>()
                            .Value(mode == "createObjectOrReplace")
                            .Build()
                        .ExistingOk<TCoAtom>()
                            .Value(mode == "createObjectIfNotExists")
                            .Build()
                        .Ast(ast)
                        .Done()
                        .Ptr();
                } else if (mode == "alterObject" || mode == "alterObjectIfExists") {
                    return Build<TKiAlterObject>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .ObjectId().Build(key.GetObjectId())
                        .TypeId().Build(typeId)
                        .Features(settings.Features)
                        .ResetFeatures(settings.ResetFeatures)
                        .MissingOk<TCoAtom>()
                            .Value(mode == "alterObjectIfExists")
                            .Build()
                        .Ast(ast)
                        .Done()
                        .Ptr();
                } else if (mode == "dropObject" || mode == "dropObjectIfExists") {
                    return Build<TKiDropObject>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .ObjectId().Build(key.GetObjectId())
                        .TypeId().Build(key.GetObjectType())
                        .Features(settings.Features)
                        .MissingOk<TCoAtom>()
                            .Value(mode == "dropObjectIfExists")
                        .Build()
                        .Done()
                        .Ptr();
                } else {
                    YQL_ENSURE(false, "unknown Object operation mode \"" << TString(mode) << "\"");
                }
                break;
            }

            case TKikimrKey::Type::Role: {
                NCommon::TWriteRoleSettings settings = NCommon::ParseWriteRoleSettings(TExprList(node->Child(4)), ctx);
                YQL_ENSURE(settings.Mode);
                auto mode = settings.Mode.Cast();

                if (mode == "createUser") {
                    return Build<TKiCreateUser>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .UserName().Build(key.GetRoleName())
                        .Settings(settings.Other)
                        .Done()
                        .Ptr();
                } else if (mode == "alterUser") {
                    return Build<TKiAlterUser>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .UserName().Build(key.GetRoleName())
                        .Settings(settings.Other)
                        .Done()
                        .Ptr();
                } else if (mode == "dropUser" || mode == "dropUserIfExists") {
                    return Build<TKiDropUser>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .UserName().Build(key.GetRoleName())
                        .Settings(settings.Other)
                        .MissingOk<TCoAtom>()
                            .Value(mode == "dropUserIfExists")
                        .Build()
                        .Done()
                        .Ptr();
                } else if (mode == "createGroup") {
                    return Build<TKiCreateGroup>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .GroupName().Build(key.GetRoleName())
                        .Roles(settings.Roles.Cast())
                        .Done()
                        .Ptr();
                } else if (mode == "addUsersToGroup" || mode == "dropUsersFromGroup") {
                    return Build<TKiAlterGroup>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .GroupName().Build(key.GetRoleName())
                        .Action().Build(mode)
                        .Roles(settings.Roles.Cast())
                        .Done()
                        .Ptr();
                } else if (mode == "renameGroup") {
                    return Build<TKiRenameGroup>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .GroupName().Build(key.GetRoleName())
                        .NewName(settings.NewName.Cast())
                        .Done()
                        .Ptr();
                } else if (mode == "dropGroup" || mode == "dropGroupIfExists") {
                    return Build<TKiDropGroup>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .GroupName().Build(key.GetRoleName())
                        .Settings(settings.Other)
                        .MissingOk<TCoAtom>()
                            .Value(mode == "dropGroupIfExists")
                        .Build()
                        .Done()
                        .Ptr();
                } else {
                    YQL_ENSURE(false, "unknown Role mode \"" << TString(mode) << "\"");
                }
                break;
            }

            case TKikimrKey::Type::Permission: {
                NCommon::TWritePermissionSettings settings = NCommon::ParseWritePermissionsSettings(TExprList(node->Child(4)), ctx);
                const auto& mode = key.GetPermissionAction();

                if (mode == "grant" || mode == "revoke") {
                    return Build<TKiModifyPermissions>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .Action().Build(mode)
                        .Permissions(settings.Permissions.Cast())
                        .Paths(settings.Paths.Cast())
                        .Roles(settings.RoleNames.Cast())
                        .Done()
                        .Ptr();
                } else {
                    YQL_ENSURE(false, "unknown Permission action \"" << TString(mode) << "\"");
                }
                break;
            }

            case TKikimrKey::Type::PGObject: {
                NCommon::TPgObjectSettings settings = NCommon::ParsePgObjectSettings(TExprList(node->Child(4)), ctx);

                YQL_ENSURE(settings.Mode);
                auto mode = settings.Mode.Cast();

                if (mode == "dropIndex") {
                    return MakePgDropObject(node, settings, key, ctx);
                } else if (key.GetPGObjectType() == "pgSequence") {
                    NCommon::TWriteSequenceSettings settings =
                        NCommon::ParseSequenceSettings(TExprList(node->Child(4)), ctx);
                    if (mode == "create" || mode == "create_if_not_exists") {
                        return MakeCreateSequence(node, settings, key, ctx);
                    } else if (mode == "drop" || mode == "drop_if_exists") {
                        return MakeDropSequence(node, settings, key, ctx);
                    } else if (mode == "alter" || mode == "alter_if_exists") {
                        return MakeAlterSequence(node, settings, key, ctx);
                    } else {
                        YQL_ENSURE(false, "unknown Sequence mode \"" << TString(mode) << "\"");
                    }
                } else {
                    YQL_ENSURE(false, "unknown PGObject with type: \"" << key.GetPGObjectType() << "\"");
                }
                break;
            }

            case TKikimrKey::Type::Replication: {
                auto settings = NCommon::ParseWriteReplicationSettings(TExprList(node->Child(4)), ctx);
                YQL_ENSURE(settings.Mode);
                auto mode = settings.Mode.Cast();

                if (mode == "create") {
                    return Build<TKiCreateReplication>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .Replication().Build(key.GetReplicationPath())
                        .Targets(settings.Targets.Cast())
                        .ReplicationSettings(settings.ReplicationSettings.Cast())
                        .Settings(settings.Other)
                        .Done()
                        .Ptr();
                } else if (mode == "alter") {
                    return Build<TKiAlterReplication>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .Replication().Build(key.GetReplicationPath())
                        .ReplicationSettings(settings.ReplicationSettings.Cast())
                        .Settings(settings.Other)
                        .Done()
                        .Ptr();
                } else if (mode == "drop" || mode == "dropCascade" || mode == "dropForce" || mode == "dropCascadeForce") {
                    return Build<TKiDropReplication>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .Replication().Build(key.GetReplicationPath())
                        .Cascade<TCoAtom>()
                            .Value(mode == "dropCascade" || mode == "dropCascadeForce")
                            .Build()
                        .SourceCleanup<TCoAtom>()
                            .Value(mode == "dropForce" || mode == "dropCascadeForce" ? "abandon" : "drop")
                            .Build()
                        .Done()
                        .Ptr();
                } else {
                    ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Unknown operation type for replication"));
                    return nullptr;
                }
                break;
            }

            case TKikimrKey::Type::Transfer: {
                auto settings = NCommon::ParseWriteTransferSettings(TExprList(node->Child(4)), ctx);
                YQL_ENSURE(settings.Mode);
                auto mode = settings.Mode.Cast();

                if (mode == "create") {
                    return Build<TKiCreateTransfer>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .Transfer().Build(key.GetTransferPath())
                        .Source(settings.Source.Cast())
                        .Target(settings.Target.Cast())
                        .TransformLambda(settings.TransformLambda.Cast())
                        .TransferSettings(settings.TransferSettings.Cast())
                        .Settings(settings.Other)
                        .Done()
                        .Ptr();
                } else if (mode == "alter") {
                    return Build<TKiAlterTransfer>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .Transfer().Build(key.GetTransferPath())
                        .TransformLambda(settings.TransformLambda.Cast())
                        .TransferSettings(settings.TransferSettings.Cast())
                        .Settings(settings.Other)
                        .Done()
                        .Ptr();
                } else if (mode == "drop" || mode == "dropCascade") {
                    return Build<TKiDropTransfer>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .Transfer().Build(key.GetTransferPath())
                        .Cascade<TCoAtom>()
                            .Value(mode == "dropCascade")
                            .Build()
                        .Done()
                        .Ptr();
                } else {
                    ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Unknown operation type for transfer"));
                    return nullptr;
                }
                break;
            }

            case TKikimrKey::Type::BackupCollection: {
                auto settings = ParseWriteBackupCollectionSettings(TExprList(node->Child(4)), ctx);
                YQL_ENSURE(settings.Mode);
                auto mode = settings.Mode.Cast();

                if (mode == "create") {
                    return Build<TKiCreateBackupCollection>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .BackupCollection().Build(key.GetBackupCollectionPath().Name)
                        .Prefix().Build(key.GetBackupCollectionPath().Prefix)
                        .Entries(settings.Entries.Cast())
                        .BackupCollectionSettings(settings.BackupCollectionSettings.Cast())
                        .Settings(settings.Other)
                        .Done()
                        .Ptr();
                } else if (mode == "alter") {
                    return Build<TKiAlterBackupCollection>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .BackupCollection().Build(key.GetBackupCollectionPath().Name)
                        .Prefix().Build(key.GetBackupCollectionPath().Prefix)
                        .BackupCollectionSettings(settings.BackupCollectionSettings.Cast())
                        .Settings(settings.Other)
                        .Done()
                        .Ptr();
                } else if (mode == "drop") {
                    return Build<TKiDropBackupCollection>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .BackupCollection().Build(key.GetBackupCollectionPath().Name)
                        .Prefix().Build(key.GetBackupCollectionPath().Prefix)
                        .Cascade<TCoAtom>()
                            .Value(false) // TODO(innokentii): handle cascade drop
                            .Build()
                        .Done()
                        .Ptr();
                } else if (mode == "backup") {
                    return Build<TKiBackup>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .BackupCollection().Build(key.GetBackupCollectionPath().Name)
                        .Prefix().Build(key.GetBackupCollectionPath().Prefix)
                        .Done()
                        .Ptr();
                } else if (mode == "backupIncremental") {
                    return Build<TKiBackupIncremental>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .BackupCollection().Build(key.GetBackupCollectionPath().Name)
                        .Prefix().Build(key.GetBackupCollectionPath().Prefix)
                        .Done()
                        .Ptr();
                } else if (mode == "restore") {
                    return Build<TKiRestore>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .BackupCollection().Build(key.GetBackupCollectionPath().Name)
                        .Prefix().Build(key.GetBackupCollectionPath().Prefix)
                        .Done()
                        .Ptr();
                } else {
                    ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder() << "Unknown operation type for backup collection: " << TString(mode)));
                    return nullptr;
                }
                break;
            }
            case TKikimrKey::Type::Secret: {
                TWriteSecretSettings settings = ParseSecretSettings(TExprList(node->Child(4)), ctx);
                if (settings.HasError) {
                    return nullptr; // Error has been already reported in parsing
                }
                auto mode = settings.Mode.Cast();
                if (mode == "create" || mode == "create_if_not_exists" || mode == "create_or_replace") {
                    const auto emptyAtom = Build<TCoAtom>(ctx, node->Pos()).Value("").Done();
                    const auto falseAtom = Build<TCoAtom>(ctx, node->Pos()).Value("0").Done();
                    const auto trueAtom = Build<TCoAtom>(ctx, node->Pos()).Value("1").Done();
                    return Build<TKiCreateSecret>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .Secret().Build(key.GetSecretPath())
                        .Value(settings.Value.IsValid() ? settings.Value.Cast() : emptyAtom)
                        .InheritPermissions(settings.InheritPermissions.IsValid() ? settings.InheritPermissions.Cast() : emptyAtom)
                        .ValueParamName(settings.ValueParamName.IsValid() ? settings.ValueParamName.Cast() : emptyAtom)
                        .ReplaceIfExists(mode == "create_or_replace" ? trueAtom : falseAtom)
                        .ExistingOk(mode == "create_if_not_exists" ? trueAtom : falseAtom)
                        .Done()
                        .Ptr();
                } else if (mode == "alter" || mode == "alter_if_exists") {
                    const auto emptyAtom = Build<TCoAtom>(ctx, node->Pos()).Value("").Done();
                    const auto falseAtom = Build<TCoAtom>(ctx, node->Pos()).Value("0").Done();
                    const auto trueAtom = Build<TCoAtom>(ctx, node->Pos()).Value("1").Done();
                    return Build<TKiAlterSecret>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .Secret().Build(key.GetSecretPath())
                        .Value(settings.Value.IsValid() ? settings.Value.Cast() : emptyAtom)
                        .ValueParamName(settings.ValueParamName.IsValid() ? settings.ValueParamName.Cast() : emptyAtom)
                        .MissingOk(mode == "alter_if_exists" ? trueAtom : falseAtom)
                        .Done()
                        .Ptr();
                } else if (mode == "drop" || mode == "drop_if_exists") {
                    const auto falseAtom = Build<TCoAtom>(ctx, node->Pos()).Value("0").Done();
                    const auto trueAtom = Build<TCoAtom>(ctx, node->Pos()).Value("1").Done();
                    return Build<TKiDropSecret>(ctx, node->Pos())
                        .World(node->Child(0))
                        .DataSink(node->Child(1))
                        .Secret().Build(key.GetSecretPath())
                        .MissingOk(mode == "drop_if_exists" ? trueAtom : falseAtom)
                        .Done()
                        .Ptr();
                } else {
                    ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder() << "Unknown operation type for secret: " << TString(mode)));
                    return nullptr;
                }
                break;
            }
        }

        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Failed to rewrite IO."));
        return nullptr;
    }

    bool GetDependencies(const TExprNode& node, TExprNode::TListType& children, bool compact) override {
        Y_UNUSED(compact);
        if (CanExecute(node)) {
            children.push_back(node.ChildPtr(0));
            return true;
        }

        return false;
    }

    TString GetProviderPath(const TExprNode&) override {
        return TString(KikimrProviderName);
    }

private:
    const NKikimr::NMiniKQL::IFunctionRegistry& FunctionRegistry;
    const TTypeAnnotationContext& Types;
    TIntrusivePtr<IKikimrGateway> Gateway;
    TIntrusivePtr<TKikimrSessionContext> SessionCtx;
    NExternalSource::IExternalSourceFactory::TPtr ExternalSourceFactory;

    // Query-planning state: counts write operations per external entity path
    // within a single query compilation (multiple writes into the same
    // external object are not supported).
    THashSet<TString> ExternalWritePaths;

    TLazyInitHolder<IGraphTransformer> IntentDeterminationTransformer;
    TLazyInitHolder<IGraphTransformer> TypeAnnotationTransformer;
    TLazyInitHolder<IGraphTransformer> LogicalOptProposalTransformer;
    TLazyInitHolder<IGraphTransformer> PhysicalOptProposalTransformer;
    TLazyInitHolder<IGraphTransformer> CallableExecutionTransformer;
    const TLazyInitHolder<TVisitorTransformerBase> DqTypeAnnTransformer;
    const TLazyInitHolder<IGraphTransformer> ConstraintsTransformer;
};

} // anonymous namespace

TWriteBackupCollectionSettings ParseWriteBackupCollectionSettings(TExprList node, TExprContext& ctx) {
    TMaybeNode<TCoAtom> mode;
    TVector<TKiBackupCollectionEntry> entries;
    TVector<TCoNameValueTuple> settings;
    TVector<TCoNameValueTuple> other;

    for (auto child : node) {
        if (auto maybeTuple = child.Maybe<TCoNameValueTuple>()) {
            auto tuple = maybeTuple.Cast();
            auto name = tuple.Name().Value();

            if (name == "mode") {
                YQL_ENSURE(tuple.Value().Maybe<TCoAtom>());
                mode = tuple.Value().Cast<TCoAtom>();
            } else if (name == "entries") {
                YQL_ENSURE(tuple.Value().Maybe<TExprList>());
                for (const auto& entry : tuple.Value().Cast<TExprList>()) {
                    auto builtEntry = Build<TKiBackupCollectionEntry>(ctx, node.Pos());

                    YQL_ENSURE(entry.Maybe<TCoNameValueTupleList>());
                    for (const auto& item : entry.Cast<TCoNameValueTupleList>()) {
                        auto itemName = item.Name().Value();
                        if (itemName == "type") {
                            builtEntry.Type(item.Value().Cast<TCoAtom>());
                        } else if (itemName == "path") {
                            builtEntry.Path(item.Value().Cast<TCoAtom>());
                        } else {
                            YQL_ENSURE(false, "unknown entry item");
                        }
                    }

                    entries.push_back(builtEntry.Done());
                }
            } else if (name == "settings") {
                YQL_ENSURE(tuple.Value().Maybe<TCoNameValueTupleList>());
                for (const auto& item : tuple.Value().Cast<TCoNameValueTupleList>()) {
                    settings.push_back(item);
                }
            } else {
                other.push_back(tuple);
            }
        }
    }

    const auto& builtEntries = Build<TKiBackupCollectionEntryList>(ctx, node.Pos())
        .Add(entries)
        .Done();

    const auto& builtSettings = Build<TCoNameValueTupleList>(ctx, node.Pos())
        .Add(settings)
        .Done();

    const auto& builtOther = Build<TCoNameValueTupleList>(ctx, node.Pos())
        .Add(other)
        .Done();

    TWriteBackupCollectionSettings ret(builtOther);
    ret.Mode = mode;
    ret.Entries = builtEntries;
    ret.BackupCollectionSettings = builtSettings;

    return ret;
}

TWriteSecretSettings ParseSecretSettings(NNodes::TExprList node, TExprContext& ctx) {
    TMaybeNode<TCoAtom> mode;
    TMaybeNode<TCoAtom> value;
    TMaybeNode<TCoAtom> valueParamName;
    TMaybeNode<TCoAtom> inheritPermissions;

    for (auto child : node) {
        if (auto maybeTuple = child.Maybe<TCoNameValueTuple>()) {
            auto tuple = maybeTuple.Cast();
            auto name = tuple.Name().Value();
            if (name == "mode") {
                YQL_ENSURE(tuple.Value().Maybe<TCoAtom>());
                mode = tuple.Value().Cast<TCoAtom>();
            } else if (name == "value") {
                if (tuple.Value().Maybe<TCoAtom>()) {
                    value = tuple.Value().Cast<TCoAtom>();
                } else {
                    ctx.AddError(YqlIssue(ctx.GetPosition(tuple.Pos()), TIssuesIds::KIKIMR_BAD_REQUEST,
                        "Only literal string is supported for 'value' option in secret"));
                    return TWriteSecretSettings::CreateWithError();
                }
            } else if (name == "value_expr") {
                auto expr = tuple.Value();
                if (expr.Maybe<TCoParameter>()) {
                    valueParamName = Build<TCoAtom>(ctx, tuple.Pos()).Value(expr.Cast<TCoParameter>().Name().StringValue()).Done();
                } else if (expr.Maybe<TCoDataCtor>()) {
                    value = expr.Cast<TCoDataCtor>().Literal().Cast<TCoAtom>();
                } else {
                    ctx.AddError(YqlIssue(ctx.GetPosition(tuple.Pos()), TIssuesIds::KIKIMR_BAD_REQUEST,
                        "Only string or single string parameter is supported as secret value"));
                    return TWriteSecretSettings::CreateWithError();
                }
            } else if (name == "inherit_permissions") {
                YQL_ENSURE(tuple.Value().Maybe<TCoAtom>());
                inheritPermissions = tuple.Value().Cast<TCoAtom>();
            }
        }
    }

    YQL_ENSURE(mode);
    auto modeStr = mode.Cast().Value();
    if (modeStr == "create" || modeStr == "create_if_not_exists" || modeStr == "create_or_replace" || modeStr == "alter" || modeStr == "alter_if_exists") {
        if (!value && !valueParamName) {
            ctx.AddError(YqlIssue(ctx.GetPosition(node.Pos()), TIssuesIds::KIKIMR_BAD_REQUEST,
                "Secret value is required: provide a literal or a single string parameter"));
            return TWriteSecretSettings::CreateWithError();
        }
        if (value && valueParamName) {
            ctx.AddError(YqlIssue(ctx.GetPosition(node.Pos()), TIssuesIds::UNEXPECTED,
                "Both literal value and parameter name are set for secret"));
            return TWriteSecretSettings::CreateWithError();
        }
    }

    return TWriteSecretSettings(std::move(mode), std::move(value), std::move(valueParamName), std::move(inheritPermissions));
}

IGraphTransformer::TStatus TKiSinkVisitorTransformer::DoTransform(TExprNode::TPtr input, TExprNode::TPtr& output,
    TExprContext& ctx)
{
    YQL_ENSURE(input->Type() == TExprNode::Callable);
    output = input;

    auto callable = TCallable(input);

    if (auto node = callable.Maybe<TKiAlterDatabase>()) {
        return HandleAlterDatabase(node.Cast(), ctx);
    }

    if (auto node = callable.Maybe<TKiWriteTable>()) {
        return HandleWriteTable(node.Cast(), ctx);
    }

    if (auto node = callable.Maybe<TKiUpdateTable>()) {
        return HandleUpdateTable(node.Cast(), ctx);
    }

    if (auto node = callable.Maybe<TKiDeleteTable>()) {
        return HandleDeleteTable(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiCreateTable>(input)) {
        return HandleCreateTable(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiAlterTable>(input)) {
        return HandleAlterTable(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiDropTable>(input)) {
        return HandleDropTable(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiCreateTopic>(input)) {
        return HandleCreateTopic(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiAlterTopic>(input)) {
        return HandleAlterTopic(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiDropTopic>(input)) {
        return HandleDropTopic(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiCreateReplication>(input)) {
        return HandleCreateReplication(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiAlterReplication>(input)) {
        return HandleAlterReplication(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiDropReplication>(input)) {
        return HandleDropReplication(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiCreateTransfer>(input)) {
        return HandleCreateTransfer(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiAlterTransfer>(input)) {
        return HandleAlterTransfer(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiDropTransfer>(input)) {
        return HandleDropTransfer(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiUpsertObject>(input)) {
        return HandleUpsertObject(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiCreateObject>(input)) {
        return HandleCreateObject(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiAlterObject>(input)) {
        return HandleAlterObject(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiDropObject>(input)) {
        return HandleDropObject(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiKillSession>(input)) {
        return HandleKillSession(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiModifyPermissions>(input)) {
        return HandleModifyPermissions(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiCreateUser>(input)) {
        return HandleCreateUser(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiAlterUser>(input)) {
        return HandleAlterUser(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiDropUser>(input)) {
        return HandleDropUser(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiCreateGroup>(input)) {
        return HandleCreateGroup(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiAlterGroup>(input)) {
        return HandleAlterGroup(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiRenameGroup>(input)) {
        return HandleRenameGroup(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiDropGroup>(input)) {
        return HandleDropGroup(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TPgDropObject>(input)) {
        return HandlePgDropObject(node.Cast(), ctx);
    }

    if (input->IsCallable(WriteName)) {
        return HandleWrite(TExprBase(input), ctx);
    }

    if (auto node = callable.Maybe<TCoCommit>()) {
        return HandleCommit(node.Cast(), ctx);
    }

    if (auto node = callable.Maybe<TKiDataQueryBlock>()) {
        return HandleDataQueryBlock(node.Cast(), ctx);
    }

    if (auto node = callable.Maybe<TKiDataQueryBlocks>()) {
        return HandleDataQueryBlocks(node.Cast(), ctx);
    }

    if (auto node = callable.Maybe<TKiExecDataQuery>()) {
        return HandleExecDataQuery(node.Cast(), ctx);
    }

    if (auto node = callable.Maybe<TKiEffects>()) {
        return HandleEffects(node.Cast(), ctx);
    }

    if (auto node = callable.Maybe<TKiReturningList>()) {
        return HandleReturningList(node.Cast(), ctx);
    }

    if (auto node = callable.Maybe<TKiCreateSequence>()) {
        return HandleCreateSequence(node.Cast(), ctx);
    }

    if (auto node = callable.Maybe<TKiDropSequence>()) {
        return HandleDropSequence(node.Cast(), ctx);
    }

    if (auto node = callable.Maybe<TKiAlterSequence>()) {
        return HandleAlterSequence(node.Cast(), ctx);
    }

    if (auto node = callable.Maybe<TKiTruncateTable>()) {
        return HandleTruncateTable(node.Cast(), ctx);
    }

    if (auto node = callable.Maybe<TKiAnalyzeTable>()) {
        return HandleAnalyze(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiCreateBackupCollection>(input)) {
        return HandleCreateBackupCollection(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiAlterBackupCollection>(input)) {
        return HandleAlterBackupCollection(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiDropBackupCollection>(input)) {
        return HandleDropBackupCollection(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiBackup>(input)) {
        return HandleBackup(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiBackupIncremental>(input)) {
        return HandleBackupIncremental(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiRestore>(input)) {
        return HandleRestore(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiCreateSecret>(input)) {
        return HandleCreateSecret(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiAlterSecret>(input)) {
        return HandleAlterSecret(node.Cast(), ctx);
    }

    if (auto node = TMaybeNode<TKiDropSecret>(input)) {
        return HandleDropSecret(node.Cast(), ctx);
    }

    ctx.AddError(TIssue(ctx.GetPosition(input->Pos()), TStringBuilder() << "(Kikimr DataSink) Unsupported function: "
        << callable.CallableName()));
    return TStatus::Error;
}

TIntrusivePtr<IDataProvider> CreateKikimrDataSink(
    const NKikimr::NMiniKQL::IFunctionRegistry& functionRegistry,
    TTypeAnnotationContext& types,
    TIntrusivePtr<IKikimrGateway> gateway,
    TIntrusivePtr<TKikimrSessionContext> sessionCtx,
    const NExternalSource::IExternalSourceFactory::TPtr& externalSourceFactory,
    TIntrusivePtr<IKikimrQueryExecutor> queryExecutor)
{
    return new TKikimrDataSink(functionRegistry, types, gateway, sessionCtx, externalSourceFactory, queryExecutor);
}

TAutoPtr<IGraphTransformer> CreateKiSinkIntentDeterminationTransformer(
    TIntrusivePtr<TKikimrSessionContext> sessionCtx)
{
    return CreateSqlPathAliasesTransformer(sessionCtx, new TKiSinkIntentDeterminationTransformer(sessionCtx));
}

} // namespace NYql
