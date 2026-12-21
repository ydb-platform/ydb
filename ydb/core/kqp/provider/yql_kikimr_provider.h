#pragma once

#include <ydb/core/kqp/common/simple/generic_plan.h>
#include <ydb/core/kqp/common/simple/table_bindings.h>

#include "yql_kikimr_gateway.h"

#include <ydb/core/kqp/common/simple/temp_tables.h>
#include <ydb/core/protos/kqp.pb.h>
#include <ydb/library/actors/core/actorid.h>

#include <yql/essentials/ast/yql_pos_handle.h>
#include <yql/essentials/core/issue/yql_issue.h>
#include <yql/essentials/sql/settings/translation_settings.h>

#include <util/datetime/base.h>
#include <util/generic/flags.h>
#include <util/generic/hash.h>
#include <util/generic/maybe.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/string/builder.h>

#include <memory>
#include <optional>

class ITimeProvider;
class IRandomProvider;

namespace NYson {

class TYsonWriter;

} // namespace NYson

namespace NKqpProto {

class TKqpTableInfo;

} // namespace NKqpProto

namespace NKikimr {

namespace NScheme {
class TTypeInfo;
}

namespace NGRpcService {

class IRequestCtxMtSafe;

} // namespace NGRpcService

namespace NKqp {

struct TUserRequestContext;
class TQueryData;
class TCompileTrace;
class TGenericPlanner;

} // namespace NKqp

namespace NMiniKQL {

class IFunctionRegistry;

} // namespace NMiniKQL

namespace NExternalSource {

struct IExternalSourceFactory;

} // namespace NExternalSource

} // namespace NKikimr

namespace NYql {

struct TKikimrConfiguration;
class TVisitorTransformerBase;
struct TExprContext;
class TStructExprType;
class TTypeAnnotationNode;
class IDataProvider;
struct TTypeAnnotationContext;
class TExprNode;
class IModuleResolver;
struct TColumnExpressionSql;

namespace NProto {

class TTranslationSettings;

} // namespace NProto

// Ordinary types use the supplied metadata name (including an empty name) or resolve by type ID when the name is omitted.
const TTypeAnnotationNode* MakeKikimrColumnType(const NKikimr::NScheme::TTypeInfo& typeInfo,
    bool notNull, TExprContext& ctx, std::optional<TStringBuf> ordinaryTypeName = std::nullopt);

const TStringBuf KikimrMkqlProtoFormat = "mkql_proto";

class IKikimrRemoteGateway;

struct TKikimrQueryDeadlines {
    TInstant CancelAt;
    TInstant TimeoutAt;
};

enum class EKikimrStatsMode {
    None = 0,
    Basic = 1,
    Full = 2,
    Profile = 3,
};

class IKikimrQueryExecutor : public TThrRefBase {
public:
    using TQueryResult = IKikimrGateway::TQueryResult;
    using TAsyncQueryResult = IKikimrAsyncResult<TQueryResult>;

    struct TExecuteSettings {
        bool CommitTx = false;
        bool RollbackTx = false;
        TKikimrQueryDeadlines Deadlines;
        TKikimrQueryLimits Limits;
        bool RawResults = false; // TODO: deprecate
        TMaybe<bool> UseScanQuery;
        EKikimrStatsMode StatsMode = EKikimrStatsMode::None;
        TMaybe<bool> DocumentApiRestricted;
        TMaybe<NKikimrKqp::TRlPath> RlPath;
    };

    virtual ~IKikimrQueryExecutor() {}

    virtual TIntrusivePtr<TAsyncQueryResult> ExecuteDataQuery(const TString& cluster,
        const TIntrusivePtr<TExprNode>& query, TExprContext& ctx, const TExecuteSettings& settings) = 0;

    virtual TIntrusivePtr<TAsyncQueryResult> ExplainDataQuery(const TString& cluster,
        const TIntrusivePtr<TExprNode>& query, TExprContext& ctx) = 0;
};

enum class EKikimrQueryType {
    Unspecified = 0,
    Dml,
    Ddl,
    YqlScript,
    YqlInternal,
    Scan,
    YqlScriptStreaming,
    Query, // ExecuteQuery
    Script, // ExecuteScript
};

TColumnExpressionSql MakeColumnExpressionSql(EKikimrQueryType queryType, const TString& cluster,
    const TKikimrConfiguration& config, TExprContext& ctx, const std::shared_ptr<IModuleResolver>& modules);

struct TKikimrQueryContext : TThrRefBase {
    TKikimrQueryContext(const NKikimr::NMiniKQL::IFunctionRegistry* functionRegistry,
        TIntrusivePtr<ITimeProvider> timeProvider, TIntrusivePtr<IRandomProvider> randomProvider);

    TKikimrQueryContext(const TKikimrQueryContext&) = delete;
    TKikimrQueryContext& operator=(const TKikimrQueryContext&) = delete;

    std::shared_ptr<NKikimr::NKqp::TGenericPlanner> GenericPlanner;
    bool PrepareOnly = false;

    /*
     * Defuse DDL-prohibiting checks when PrepareOnly = true. Used in scripting query explain.
     */
    bool SuppressDdlChecks = false;

    EKikimrStatsMode StatsMode = EKikimrStatsMode::None;
    EKikimrQueryType Type = EKikimrQueryType::Unspecified;
    TKikimrQueryDeadlines Deadlines;
    TKikimrQueryLimits Limits;

    // Operations on document API tables are performed in restricted mode by default,
    // full mode can be enabled explicitly.
    bool DocumentApiRestricted = true;
    bool IsInternalCall = false;
    bool ConcurrentResults = true;
    bool IsolateEffects = false;
    i32 RuntimeParameterSizeLimit = 0;
    bool RuntimeParameterSizeLimitSatisfied = false;

    std::unique_ptr<NKikimrKqp::TPreparedQuery> PreparingQuery;
    std::shared_ptr<const NKikimrKqp::TPreparedQuery> PreparedQuery;
    std::shared_ptr<NKikimr::NKqp::TQueryData> QueryData;

    THashMap<ui64, IKikimrQueryExecutor::TQueryResult> Results;
    THashMap<ui64, TIntrusivePtr<IKikimrQueryExecutor::TAsyncQueryResult>> InProgress;
    TVector<ui64> ExecutionOrder;

    NActors::TActorId ReplyTarget;
    TMaybe<NKikimrKqp::TRlPath> RlPath;
    // All rpc calls should be made via Session actor.
    // we do not want add extra life time for query context here
    std::shared_ptr<NKikimr::NGRpcService::IRequestCtxMtSafe> RpcCtx;

    NSQLTranslation::TTranslationSettings TranslationSettings;

    // Spans of the query compilation, if it is traced.
    TIntrusivePtr<NKikimr::NKqp::TCompileTrace> CompileTrace;

    ~TKikimrQueryContext();

    void Reset();
};

class TKikimrTableDescription {
public:
    TKikimrTableDescription() {}

    TKikimrTableDescription(const TKikimrTableDescription&) = delete;
    TKikimrTableDescription& operator=(const TKikimrTableDescription&) = delete;

    TKikimrTableMetadataPtr Metadata = nullptr;
    const TStructExprType* SchemeNode = nullptr;
    TMaybe<TString> RelativePath;

    // These lambdas belong to the current query's expression context.
    THashMap<TString, TExprNode::TPtr> DefaultExpressionLambdas;

    bool Load(TExprContext& ctx, bool withVirtualColumns = false);
    void ToYson(NYson::TYsonWriter& writer) const;

    TMaybe<ui32> GetKeyColumnIndex(const TString& name) const;
    const TTypeAnnotationNode* GetColumnType(const TString& name) const;

    const THashMap<TString, const TTypeAnnotationNode*> GetColumnTypesMap() const { return ColumnTypes; }

    bool DoesExist() const;

    void RequireStats() { NeedsStats = true; }
    bool GetNeedsStats() const { return NeedsStats; }
    void DisableAuthInfo() { NeedAuthInfo = false; }
    bool GetNeedAuthInfo() const { return NeedAuthInfo; }
    ETableType GetTableType() const { return TableType; }
    void SetTableType(ETableType tableType) { TableType = tableType; }

    void SetSysViewRewritten(bool flag) { SysViewRewritten = flag; }
    bool GetSysViewRewritten() const { return SysViewRewritten; }

private:
    THashMap<TString, const TTypeAnnotationNode*> ColumnTypes;
    bool NeedsStats = false;
    bool NeedAuthInfo = true;
    ETableType TableType;
    bool SysViewRewritten = false;
};

class TKikimrTablesData : public TThrRefBase {
public:
    TKikimrTablesData() {}
    TKikimrTablesData(const TKikimrTablesData&) = delete;
    TKikimrTablesData& operator=(const TKikimrTablesData&) = delete;

    TKikimrTableDescription& GetOrAddTable(const TString& cluster, const TString& database, const TString& table,
        ETableType tableType = ETableType::Table, bool sysViewRewritten = false);
    TKikimrTableDescription& GetTable(const TString& cluster, const TString& table);

    TKikimrTableDescription* EnsureTableExists(const TString& cluster, const TString& table, TPositionHandle pos, TExprContext& ctx);
    const TKikimrTableDescription* EnsureTableExists(const TString& cluster, const TString& table,
        TPositionHandle pos, TExprContext& ctx) const;

    const TKikimrTableDescription& ExistingTable(const TStringBuf& cluster, const TStringBuf& table) const;

    const THashMap<std::pair<TString, TString>, TKikimrTableDescription>& GetTables() const {
        return Tables;
    }

    void AddIndexImplTableToMainTableMapping(const TString& mainTable, const TString& indexTable);

    const TKikimrTableDescription* GetMainTableIfTableIsImplTableOfIndex(const TStringBuf& cluster, const TStringBuf& id) {
        const auto* slot = HasTableSlots() ? FindTableSlot(cluster, id) : nullptr;
        auto it = IndexTableToMainTable.find(slot ? TStringBuf(*slot) : id);
        if (it == IndexTableToMainTable.end()) {
            return nullptr;
        }
        return &ExistingTable(cluster, it->second);
    }

    bool IsTableImmutable(const TStringBuf& cluster, const TStringBuf& path);

    std::optional<TString> GetTempTablePath(const TStringBuf& table) const;

    void Reset() {
        Tables.clear();
        ResetBindings();
        TableSlots.clear();
    }

    void ResetBindings() {
        Bindings.reset();
        BindingsDeclaredAt.Clear();
    }

    void SetTempTables(NKikimr::NKqp::TKqpTempTablesState::TConstPtr tempTablesState) {
        TempTablesState = std::move(tempTablesState);
    }

    // Bound tables are compiled under their logical names (TTableBindings). The loader fetches the
    // physical table and stores it under the logical name, BindTableSlots renames the metadata back
    // before the physical build, and lookups by physical path keep finding the logical entries.
    // The configuration transformer may visit the same pragma again; a second declaration is another position.
    bool SetBindings(NKikimr::NKqp::TTableBindings::TPtr bindings, const TPosition& declaredAt) {
        if (BindingsDeclaredAt && (BindingsDeclaredAt->first != declaredAt.Row || BindingsDeclaredAt->second != declaredAt.Column)) {
            return false;
        }
        BindingsDeclaredAt = std::make_pair(declaredAt.Row, declaredAt.Column);
        Bindings = std::move(bindings);
        return true;
    }
    const NKikimr::NKqp::TTableBindings* GetBindings() const {
        return Bindings.get();
    }
    bool HasTableSlots() const {
        return !TableSlots.empty();
    }
    // True for a logical name or a path under it.
    bool IsBoundPath(TStringBuf path) const {
        return Bindings && Bindings->IsBound(path);
    }
    // Physical path of a logical name or of a table under it; any other path unchanged.
    TString ResolveTableSlotPath(TStringBuf path) const;
    TKikimrTableMetadataPtr RegisterTableSlot(const TString& cluster, const TString& slotPath, const TKikimrTableMetadata& loaded);
    // Query block dependencies follow storage identity, even when two slots refer to the same table.
    TString DependencyKey(const TString& cluster, const TString& table) const;
    bool IsSlotTable(const TString& cluster, TStringBuf path) const;
    void BindTableSlots();

private:
    const TString* FindTableSlot(TStringBuf cluster, TStringBuf table) const;
    const TString* FindTableAlias(TStringBuf cluster, TStringBuf table) const;
    const TString& TableKey(const TString& cluster, const TString& table) const {
        const auto* alias = FindTableAlias(cluster, table);
        return alias ? *alias : table;
    }

    THashMap<std::pair<TString, TString>, TKikimrTableDescription> Tables;
    NKikimr::NKqp::TKqpTempTablesState::TConstPtr TempTablesState;
    NKikimr::NKqp::TTableBindings::TPtr Bindings;
    TMaybe<std::pair<ui32, ui32>> BindingsDeclaredAt; // row, column of the pragma
    // Every logical name has its own entry in Tables. After binding, any alias of a physical
    // table can supply its metadata. An explicit reference by physical path takes precedence.
    THashMap<std::pair<TString, TString>, TString> TableSlots;

    THashMap<TString, TString> IndexTableToMainTable;
};

enum class TYdbOperation : ui64 {
    CreateTable            = 1ull << 0,
    DropTable              = 1ull << 1,
    AlterTable             = 1ull << 2,
    Select                 = 1ull << 3,
    Upsert                 = 1ull << 4,
    Replace                = 1ull << 5,
    Update                 = 1ull << 6,
    Delete                 = 1ull << 7,
    InsertRevert           = 1ull << 8,
    InsertAbort            = 1ull << 9,
    ReservedInsertIgnore   = 1ull << 10,
    UpdateOn               = 1ull << 11,
    DeleteOn               = 1ull << 12,
    CreateUser             = 1ull << 13,
    AlterUser              = 1ull << 14,
    DropUser               = 1ull << 15,
    CreateGroup            = 1ull << 16,
    AlterGroup             = 1ull << 17,
    DropGroup              = 1ull << 18,
    CreateTopic            = 1ull << 19,
    AlterTopic             = 1ull << 20,
    DropTopic              = 1ull << 21,
    ModifyPermission       = 1ull << 22,
    RenameGroup            = 1ull << 23,
    CreateReplication      = 1ull << 24,
    AlterReplication       = 1ull << 25,
    DropReplication        = 1ull << 26,
    Analyze                = 1ull << 27,
    CreateBackupCollection = 1ull << 28,
    AlterBackupCollection  = 1ull << 29,
    DropBackupCollection   = 1ull << 30,
    Backup                 = 1ull << 31,
    BackupIncremental      = 1ull << 32,
    Restore                = 1ull << 33,
    CreateTransfer         = 1ull << 34,
    AlterTransfer          = 1ull << 35,
    DropTransfer           = 1ull << 36,
    AlterDatabase          = 1ull << 37,
    FillTable              = 1ull << 38,
    CreateSecret           = 1ull << 39,
    AlterSecret            = 1ull << 40,
    DropSecret             = 1ull << 41,
    TruncateTable          = 1ull << 42,
};

Y_DECLARE_FLAGS(TYdbOperations, TYdbOperation);
Y_DECLARE_OPERATORS_FOR_FLAGS(TYdbOperations);

const TYdbOperations& KikimrSchemeOps();
const TYdbOperations& KikimrDataOps();
const TYdbOperations& KikimrModifyOps();
const TYdbOperations& KikimrReadOps();

class TKikimrTransactionContextBase : public TThrRefBase {
public:
    explicit TKikimrTransactionContextBase()
    {}

    bool HasStarted() const {
        return EffectiveIsolationLevel.Defined();
    }

    bool IsInvalidated() const {
        return Invalidated;
    }

    bool IsClosed() const {
        return Closed;
    }

    virtual void Finish() {
        Closed = true;
    }

    virtual void Invalidate() {
        if (HasStarted()) {
            Invalidated = true;
        }
    }

    void Reset() {
        TableOperations.clear();
        TableByIdMap.clear();
        EffectiveIsolationLevel.Clear();
        Invalidated = false;
        Readonly = false;
        Closed = false;
    }

    void SetTempTables(NKikimr::NKqp::TKqpTempTablesState::TConstPtr tempTablesState) {
        TempTablesState = std::move(tempTablesState);
    }

    template<class IterableKqpTableOps, class IterableKqpTableInfos>
    std::pair<bool, TIssues> ApplyTableOperations(const IterableKqpTableOps& operations,
        const IterableKqpTableInfos& tableInfos, EKikimrQueryType queryType)
    {
        TIssues issues;
        if (IsClosed()) {
            TString message = TStringBuilder() << "Cannot perform operations on closed transaction.";
            issues.AddIssue(YqlIssue({}, TIssuesIds::KIKIMR_BAD_OPERATION, message));
            return {false, issues};
        }

        bool hasScheme = false;
        bool hasData = false;
        for (auto& [_, operation] : TableOperations) {
            hasScheme = hasScheme || (operation & KikimrSchemeOps());
            hasData = hasData || (operation & KikimrDataOps());
        }

        THashMap<TStringBuf, const NKqpProto::TKqpTableInfo*> tableInfoMap;
        tableInfoMap.reserve(tableInfos.size());
        if (TableByIdMap.empty()) {
            TableByIdMap.reserve(tableInfos.size());
        }
        if (TableOperations.empty()) {
            TableOperations.reserve(operations.size());
        }

        for (const auto& info : tableInfos) {
            tableInfoMap.emplace(info.GetTableName(), &info);
            TKikimrPathId pathId(info.GetTableId().GetOwnerId(), info.GetTableId().GetTableId());
            TableByIdMap.emplace(pathId, info.GetTableName());
        }

        for (const auto& op : operations) {
            const auto newOp = TYdbOperation(op.GetOperation());

            auto table = op.GetTable();
            if (TempTablesState) {
                auto tempTableInfoIt = TempTablesState->FindInfo(table, false);
                if (tempTableInfoIt != TempTablesState->TempTables.end()) {
                    table = NKikimr::NKqp::GetTempTablePath(TempTablesState->Database, TempTablesState->TempDirName, tempTableInfoIt->first);
                }
            }

            const auto info = tableInfoMap.FindPtr(table);
            if (!info) {
                TString message = TStringBuilder()
                    << "Unable to find table info for table '" << table << "'";
                const TPosition pos(op.GetPosition().GetColumn(), op.GetPosition().GetRow());
                issues.AddIssue(YqlIssue(pos, TIssuesIds::KIKIMR_SCHEME_ERROR, message));
                return {false, issues};
            }

            if (queryType == EKikimrQueryType::Dml && (newOp & KikimrSchemeOps())) {
                TString message = TStringBuilder() << "Operation '" << newOp
                    << "' can't be performed in data query";
                const TPosition pos(op.GetPosition().GetColumn(), op.GetPosition().GetRow());
                issues.AddIssue(YqlIssue(pos, TIssuesIds::KIKIMR_BAD_OPERATION, message));
                return {false, issues};
            }

            if (IsIn({EKikimrQueryType::Query, EKikimrQueryType::Script}, queryType) && (newOp & KikimrSchemeOps())) {
                if (EffectiveIsolationLevel) {
                    TString message = TStringBuilder() << "Scheme operations can't be performed inside transaction, "
                        << "operation: " << newOp;
                    const TPosition pos(op.GetPosition().GetColumn(), op.GetPosition().GetRow());
                    issues.AddIssue(YqlIssue(pos, TIssuesIds::KIKIMR_BAD_OPERATION, message));
                    return {false, issues};
                }
            }

            if (queryType == EKikimrQueryType::Ddl && (newOp & KikimrDataOps())) {
                TString message = TStringBuilder() << "Operation '" << newOp
                    << "' can't be performed in scheme query";
                const TPosition pos(op.GetPosition().GetColumn(), op.GetPosition().GetRow());
                issues.AddIssue(YqlIssue(pos, TIssuesIds::KIKIMR_BAD_OPERATION, message));
                return {false, issues};
            }

            if (queryType == EKikimrQueryType::Scan && (newOp & KikimrModifyOps())) {
                TString message = TStringBuilder() << "Operation '" << newOp
                    << "' can't be performed in scan query";
                const TPosition pos(op.GetPosition().GetColumn(), op.GetPosition().GetRow());
                issues.AddIssue(YqlIssue(pos, TIssuesIds::KIKIMR_BAD_OPERATION, message));
                return {false, issues};
            }

            if (hasData && (newOp & KikimrSchemeOps()) ||
                hasScheme && (newOp & KikimrDataOps()))
            {
                TString message = "Cannot mix scheme and data operations inside transaction.";

                if (IsIn({EKikimrQueryType::YqlScript, EKikimrQueryType::YqlScriptStreaming}, queryType)) {
                    message = TStringBuilder() << message
                        << " Use COMMIT statement to indicate end of transaction between scheme and data operations.";
                }
                const TPosition pos(op.GetPosition().GetColumn(), op.GetPosition().GetRow());
                issues.AddIssue(YqlIssue(pos, TIssuesIds::KIKIMR_MIXED_SCHEME_DATA_TX, message));
                return {false, issues};
            }

            if (Readonly && (newOp & KikimrModifyOps())) {
                TString message = TStringBuilder() << "Operation '" << newOp
                    << "' can't be performed in read only transaction";
                const TPosition pos(op.GetPosition().GetColumn(), op.GetPosition().GetRow());
                issues.AddIssue(YqlIssue(pos, TIssuesIds::KIKIMR_BAD_OPERATION, message));
                return {false, issues};
            }

            auto& currentOps = TableOperations[table];
            currentOps |= newOp;
        }

        return {true, issues};
    }

    virtual ~TKikimrTransactionContextBase() = default;

public:
    THashMap<TString, TYdbOperations> TableOperations;
    THashMap<TKikimrPathId, TString> TableByIdMap;
    TMaybe<NKqpProto::EIsolationLevel> EffectiveIsolationLevel;
    NKikimr::NKqp::TKqpTempTablesState::TConstPtr TempTablesState;
    bool Readonly = false;
    bool Invalidated = false;
    bool Closed = false;
};

class TKikimrSessionContext : public TThrRefBase {
public:
    TKikimrSessionContext(const NKikimr::NMiniKQL::IFunctionRegistry* functionRegistry,
        TIntrusivePtr<TKikimrConfiguration> config,
        TIntrusivePtr<ITimeProvider> timeProvider,
        TIntrusivePtr<IRandomProvider> randomProvider,
        const TIntrusiveConstPtr<NACLib::TUserToken>& userToken,
        TIntrusivePtr<TKikimrTransactionContextBase> txCtx = nullptr,
        const TIntrusivePtr<NKikimr::NKqp::TUserRequestContext>& userRequestContext = nullptr);

    TKikimrSessionContext(const TKikimrSessionContext&) = delete;
    TKikimrSessionContext& operator=(const TKikimrSessionContext&) = delete;

    TKikimrConfiguration& Config() { return *Configuration; }
    TKikimrTablesData& Tables() { return *TablesData; }
    TKikimrQueryContext& Query() { return *QueryCtx; }
    TKikimrTransactionContextBase& Tx() { Y_ABORT_UNLESS(HasTx()); return *TxCtx; }

    TIntrusivePtr<TKikimrConfiguration> ConfigPtr();
    TIntrusiveConstPtr<TKikimrConfiguration> ConfigConstPtr();

    TIntrusivePtr<TKikimrTablesData> TablesPtr() { return TablesData; }
    TIntrusivePtr<TKikimrQueryContext> QueryPtr() { return QueryCtx; }
    TIntrusivePtr<TKikimrTransactionContextBase> TxPtr() { return TxCtx; }


    bool HasTx() const { return !!TxCtx; }
    void ClearTx() { TxCtx.Reset(); }
    void SetTx(TIntrusivePtr<TKikimrTransactionContextBase>& txCtx) {
        TxCtx.Reset(txCtx);
        TxCtx->SetTempTables(TempTablesState);
    }

    TString GetUserName() const {
        return UserName;
    }

    void SetUserName(const TString& userName) {
        UserName = userName;
    }

    TString GetCluster() const {
        return Cluster;
    }

    TString GetDatabase() const {
        return Database;
    }

    TString GetDatabaseId() const {
        return DatabaseId;
    }

    void SetCluster(const TString& cluster) {
        Cluster = cluster;
    }

    void SetDatabase(const TString& database) {
        Database = database;
    }

    void SetDatabaseId(const TString& databaseId) {
        DatabaseId = databaseId;
    }

    NKikimr::NKqp::TKqpTempTablesState::TConstPtr GetTempTablesState() const {
        return TempTablesState;
    }

    void Reset(bool keepConfigChanges);

    void SetTempTables(NKikimr::NKqp::TKqpTempTablesState::TConstPtr tempTablesState) {
        TablesData->SetTempTables(tempTablesState);
        if (TxCtx) {
            TxCtx->SetTempTables(tempTablesState);
        }
        TempTablesState = std::move(tempTablesState);
    }

    const TIntrusiveConstPtr<NACLib::TUserToken>& GetUserToken() const {
        return UserToken;
    }

    const TIntrusivePtr<NKikimr::NKqp::TUserRequestContext>& GetUserRequestContext() const {
        return UserRequestContext;
    }

    void SetInternalTypeAnnTransformer(THolder<TVisitorTransformerBase>&& transformer);

    TVisitorTransformerBase* GetInternalTypeAnnTransformer() const {
        return InternalTypeAnnTransformer.Get();
    }

private:
    TString UserName;
    TString Cluster;
    TString Database;
    TString DatabaseId;
    TIntrusivePtr<TKikimrConfiguration> Configuration;
    TIntrusivePtr<TKikimrTablesData> TablesData;
    TIntrusivePtr<TKikimrQueryContext> QueryCtx;
    TIntrusivePtr<TKikimrTransactionContextBase> TxCtx;
    NKikimr::NKqp::TKqpTempTablesState::TConstPtr TempTablesState;
    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    TIntrusivePtr<NKikimr::NKqp::TUserRequestContext> UserRequestContext;
    THolder<TVisitorTransformerBase> InternalTypeAnnTransformer;
};

// Compile generated expressions in the current query context before native
// lowering, using the same validation and coercions as provider annotation.
IGraphTransformer::TStatus CompileTableGeneratedColumnExpressions(TKikimrTableDescription& table,
    const TString& cluster, TKikimrSessionContext& sessionCtx, TTypeAnnotationContext& typeCtx, TExprContext& ctx);

TIntrusivePtr<IDataProvider> CreateKikimrDataSource(
    const NKikimr::NMiniKQL::IFunctionRegistry& functionRegistry,
    TTypeAnnotationContext& types,
    TIntrusivePtr<IKikimrGateway> gateway,
    TIntrusivePtr<TKikimrSessionContext> sessionCtx,
    const TIntrusivePtr<NKikimr::NExternalSource::IExternalSourceFactory>& sourceFactory,
    bool isInternalCall,
    TGUCSettings::TPtr gucSettings);

TIntrusivePtr<IDataProvider> CreateKikimrDataSink(
    const NKikimr::NMiniKQL::IFunctionRegistry& functionRegistry,
    TTypeAnnotationContext& types,
    TIntrusivePtr<IKikimrGateway> gateway,
    TIntrusivePtr<TKikimrSessionContext> sessionCtx,
    const TIntrusivePtr<NKikimr::NExternalSource::IExternalSourceFactory>& sourceFactory,
    TIntrusivePtr<IKikimrQueryExecutor> queryExecutor);

} // namespace NYql

namespace NSQLTranslation {

void Serialize(const TTranslationSettings& settings, NYql::NProto::TTranslationSettings& serializedSettings);
void Deserialize(const NYql::NProto::TTranslationSettings& serializedSettings, TTranslationSettings& settings);

} // namespace NSQLTranslation
