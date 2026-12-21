#include "kqp_generic_plan_lookup.h"

#include <ydb/core/base/path.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/host/kqp_table_parameters.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider.h>
#include <ydb/core/kqp/sql/translator.h>
#include <ydb/core/protos/kqp.pb.h>
#include <ydb/core/protos/kqp_physical.pb.h>

#include <yql/essentials/utils/log/log.h>

#include <library/cpp/threading/future/wait/wait.h>

#include <util/stream/str.h>
#include <util/ysaveload.h>

#include <new>
#include <optional>

namespace NKikimr::NKqp {
namespace {

using namespace NYql;

using TTableArguments = TTableParameters::TArguments;

bool DescribeTable(const TKikimrTableMetadata& meta, TStringOutput& out) {
    if (!meta.DoesExist || meta.Kind != EKikimrTableKind::Datashard || meta.TableType != ETableType::Table
        || meta.StoreType != EStoreType::Row || meta.Temporary || !meta.SysView.empty()
        || !meta.Attributes.empty() || meta.WritesToTableAreDisabled) {
        return false;
    }
    ::SaveMany(&out, meta.KeyColumnNames, meta.ColumnOrder, meta.TableSettings.PartitionBy, meta.PartitionedByColumns);
    ::Save(&out, meta.Columns.size());
    for (const auto& [name, column] : meta.Columns) {
        if (column.IsBuildInProgress || column.SetNotNullInProgress || column.DefaultExpression) {
            return false;
        }
        NKikimrKqp::TKqpColumnMetadataProto proto;
        column.ToMessage(&proto);
        ::SaveMany(&out, name, column.TypeMod, TString(proto.SerializeAsString()));
    }
    return true;
}

// The schema of a bound table with its index tables. An index table gets the slot of its table
// followed by the same tail as its physical path.
bool DescribeBinding(const TString& logical, const TKikimrTableMetadataPtr& metadata, TStringOutput& out,
        TTableArguments& arguments, THashSet<TKikimrPathId>& identities) {
    const auto& root = *metadata;
    if (root.IsIndexImplTable || root.ImplTables.size() != root.Indexes.size()) {
        return false;
    }
    ::Save(&out, logical);
    if (!DescribeTable(root, out) || !identities.insert(root.PathId).second) {
        return false;
    }
    arguments.emplace(logical, metadata);
    ::Save(&out, root.Indexes.size());
    const auto rootPath = CanonizePath(root.Name);
    for (size_t i = 0; i < root.Indexes.size(); ++i) {
        const auto& index = root.Indexes[i];
        const auto& impl = root.ImplTables[i];
        using EType = TIndexDescription::EType;
        if ((index.Type != EType::GlobalSync && index.Type != EType::GlobalAsync && index.Type != EType::GlobalSyncUnique)
            || index.State != TIndexDescription::EIndexState::Ready || !impl || impl->Next) {
            return false;
        }
        NKikimrKqp::TIndexDescriptionProto proto;
        index.ToMessage(&proto);
        proto.ClearPathOwnerId();
        proto.ClearLocalPathId();
        proto.ClearSchemaVersion();
        ::Save(&out, TString(proto.SerializeAsString()));
        const auto slot = TTableBindings::IndexSlot(logical, rootPath, CanonizePath(impl->Name));
        if (!slot || !DescribeTable(*impl, out) || !identities.insert(impl->PathId).second) {
            return false;
        }
        arguments.emplace(*slot, impl);
    }
    return true;
}

bool AppendSize(const TKikimrTableMetadata& meta, TVector<TGenericPlanTableStats>& sizes) {
    if (!meta.StatsLoaded || !meta.MultiColumnStatistics.empty()) {
        return false;
    }
    sizes.push_back({meta.RecordsCount, meta.DataSize});
    return true;
}

// The schema of the bound tables in the order of their logical names: the table part of a plan key.
bool DescribeBindings(const TTableBindings& bindings, const TTableArguments& loaded, TString& signature,
        TTableArguments& arguments, THashSet<TKikimrPathId>& identities, TVector<TGenericPlanTableStats>* sizes = nullptr) {
    TStringOutput out(signature);
    for (const auto& [logical, _] : bindings.Entries()) {
        const auto meta = loaded.Value(logical, nullptr);
        if (!meta || !DescribeBinding(logical, meta, out, arguments, identities)) {
            return false;
        }
        if (sizes) {
            if (!AppendSize(*meta, *sizes)) {
                return false;
            }
            for (const auto& impl : meta->ImplTables) {
                if (!AppendSize(*impl, *sizes)) {
                    return false;
                }
            }
        }
    }
    return true;
}

TGenericPlanKey MakeKey(const TGenericPlanSettings& settings, const TString& logicalText, const TString& signature) {
    TString data;
    TStringOutput out(data);
    ::SaveMany(&out, logicalText, signature);
    return TGenericPlanKey(settings.QueryContext, settings.DisablePgCompatibility, settings.ConfigGeneration, std::move(data));
}

} // namespace

// Loads the bound tables, looks the plan up by their schema, checks the fixed tables of the plan and
// binds it. Any miss or mismatch compiles the query instead; a stale plan leaves the cache first.
std::shared_ptr<TGenericPlanLookup> TGenericPlanLookup::TryCreate(std::shared_ptr<const TGenericPlanSettings> settings, TStringBuf sql) {
    const auto pragma = SplitTableBindings(sql);
    if (!pragma || pragma->Rest.size() + settings->QueryContext.size() > TGenericPlan::MaxBytes) {
        return {};
    }
    TString error;
    auto bindings = TTableBindings::Parse(pragma->Value, error);
    if (!bindings) {
        return {}; // The regular SQL translator reports invalid bindings.
    }
    return std::make_shared<TGenericPlanLookup>(std::move(settings), std::move(bindings), pragma->Rest);
}

class TGenericPlanLookup::TReuse : public TAsyncQueryResult {
public:
    TReuse(std::shared_ptr<TGenericPlanLookup> lookup, TTableLoader loader, TString sql, TCompileTrace::TPtr trace,
            TPrepare prepare)
        : Lookup(std::move(lookup))
        , Loader(std::move(loader))
        , Sql(std::move(sql))
        , Trace(std::move(trace))
        , Prepare(std::move(prepare))
    {}

    bool HasResult() const override {
        return Prepared ? Prepared->HasResult() : Done;
    }

    TQueryResult GetResult() override {
        return Prepared ? Prepared->GetResult() : std::move(Result);
    }

    NThreading::TFuture<bool> Continue() override {
        if (Prepared) {
            return Prepared->Continue();
        }
        try {
            if (auto next = Step()) {
                return *next;
            }
        } catch (const std::bad_alloc&) {
            throw;
        } catch (const std::exception& e) {
            YQL_CLOG(DEBUG, ProviderKqp) << "Generic plan reuse failed: " << e.what();
        }
        Prepared = Prepare();
        return Prepared->Continue();
    }

private:
    template <class TFutures>
    static NThreading::TFuture<bool> NotFinished(const TFutures& futures) {
        return NThreading::WaitAll(futures).Apply([](const NThreading::TFuture<void>&) { return false; });
    }

    // The next wait, or nothing to compile the query.
    std::optional<NThreading::TFuture<bool>> Step() {
        const auto& settings = *Lookup->Settings;
        switch (State) {
            case EState::Start: {
                for (const auto& [_, physical] : Lookup->Bindings->Entries()) {
                    BoundLoads.push_back(Loader.Schema(physical));
                }
                State = EState::Bound;
                return NotFinished(BoundLoads);
            }
            case EState::Bound: {
                TTableArguments loaded;
                auto it = BoundLoads.begin();
                for (const auto& [logical, _] : Lookup->Bindings->Entries()) {
                    const auto& result = (it++)->GetValue();
                    if (!result.Success() || !result.Metadata) {
                        return std::nullopt;
                    }
                    loaded.emplace(logical, result.Metadata);
                }
                TString signature;
                if (!DescribeBindings(*Lookup->Bindings, loaded, signature, Arguments, BoundIds)) {
                    return std::nullopt;
                }
                Key.emplace(MakeKey(settings, Lookup->LogicalText, signature));
                {
                    TCompileTraceScope scope(Trace.Get(), TCompileTraceLevels::Step, "Lookup generic plan");
                    Candidate = settings.Lookup(*Key, Sizes);
                }
                // An empty future elects this compilation to build the plan.
                if (!Candidate.Initialized()) {
                    return std::nullopt;
                }
                State = EState::Lookup;
                return Candidate.Apply([](const TGenericPlanFuture&) { return false; });
            }
            case EState::Lookup: {
                auto plan = Candidate.GetValue();
                // A build of another schema or size class can finish with a plan of its own.
                if (!plan || !(plan->Key == *Key) || !TGenericPlanTableStats::MayMatch(Sizes, plan->Sizes)) {
                    return std::nullopt;
                }
                if (!plan->FixedTables.empty()) {
                    for (const auto& table : plan->FixedTables) {
                        if (BoundIds.contains(TKikimrPathId(table.OwnerId, table.TableId))) {
                            // This binding can introduce a read-after-write dependency. Keep the plan for other bindings.
                            return std::nullopt;
                        }
                    }
                }
                Plan = std::move(plan);
                // Only the captured plan knows whether statistics influenced optimization.
                // Load them by PathId in parallel with checking the fixed tables.
                for (const auto& table : Plan->FixedTables) {
                    Checks.push_back(Loader.Schema(table.Path));
                }
                if (!Plan->Sizes.empty() && Sizes.empty()) {
                    for (const auto& table : BoundLoads) {
                        // Match the root and index order used by DescribeBindings.
                        const auto& meta = table.GetValue().Metadata;
                        Checks.push_back(Loader.Statistics(meta));
                        for (const auto& impl : meta->ImplTables) {
                            Checks.push_back(Loader.Statistics(impl));
                        }
                    }
                }
                State = EState::Validate;
                if (!Checks.empty()) {
                    return NotFinished(Checks);
                }
                [[fallthrough]];
            }
            case EState::Validate: {
                for (size_t i = 0; i < Plan->FixedTables.size(); ++i) {
                    const auto& result = Checks[i].GetValue();
                    if (!result.Success() || !result.Metadata) {
                        // A failed lookup says nothing about the validity of the cached plan.
                        return std::nullopt;
                    }
                    const auto& table = Plan->FixedTables[i];
                    if (!result.Metadata->DoesExist
                        || result.Metadata->PathId.OwnerId() != table.OwnerId || result.Metadata->PathId.TableId() != table.TableId
                        || result.Metadata->SchemaVersion != table.SchemaVersion) {
                        settings.Reject(*Plan);
                        return std::nullopt;
                    }
                }
                for (size_t i = Plan->FixedTables.size(); i < Checks.size(); ++i) {
                    const auto& result = Checks[i].GetValue();
                    if (!result.Success() || !result.Metadata || !AppendSize(*result.Metadata, Sizes)) {
                        return std::nullopt;
                    }
                }
                if (!TGenericPlanTableStats::Compatible(Sizes, Plan->Sizes)) {
                    // Join or start a build for this size class. Never retry a failed statistics request.
                    Checks.clear();
                    Candidate = settings.Lookup(*Key, Sizes);
                    if (!Candidate.Initialized()) {
                        return std::nullopt;
                    }
                    State = EState::Lookup;
                    return Candidate.Apply([](const TGenericPlanFuture&) { return false; });
                }
                if (!Plan->PreparedQuery || !Plan->TableParameters) {
                    settings.Reject(*Plan);
                    return std::nullopt;
                }
                auto prepared = std::make_unique<NKikimrKqp::TPreparedQuery>(*Plan->PreparedQuery);
                if (!Plan->TableParameters->Bind(*prepared->MutablePhysicalQuery(), *Lookup->Bindings, Arguments)) {
                    settings.Reject(*Plan);
                    return std::nullopt;
                }
                prepared->SetText(std::move(Sql));
                Result.PreparingQuery = std::move(prepared);
                Result.SetSuccess();
                Lookup->Result.Reused = std::move(Plan);
                Done = true;
                return NThreading::MakeFuture(true);
            }
        }
        return std::nullopt;
    }

    enum class EState {
        Start,
        Bound,
        Lookup,
        Validate,
    };

    const std::shared_ptr<TGenericPlanLookup> Lookup;
    const TTableLoader Loader;
    TString Sql;
    const TCompileTrace::TPtr Trace;
    const TPrepare Prepare;
    EState State = EState::Start;
    TVector<NThreading::TFuture<TMetadata>> BoundLoads;
    TVector<NThreading::TFuture<TMetadata>> Checks;
    TTableArguments Arguments;
    THashSet<TKikimrPathId> BoundIds;
    TVector<TGenericPlanTableStats> Sizes;
    std::optional<TGenericPlanKey> Key;
    TGenericPlanFuture Candidate;
    TGenericPlanPtr Plan;
    TQueryResult Result;
    bool Done = false;
    TIntrusivePtr<TAsyncQueryResult> Prepared;
};

TIntrusivePtr<TGenericPlanLookup::TAsyncQueryResult> TGenericPlanLookup::ReuseOrPrepare(std::shared_ptr<TGenericPlanLookup> lookup,
        TTableLoader loader, const TString& sql, TCompileTrace::TPtr trace,
        TPrepare prepare) {
    return MakeIntrusive<TReuse>(std::move(lookup), std::move(loader), sql, std::move(trace), std::move(prepare));
}

void TGenericPlanLookup::StorePlan(const NKikimrKqp::TPreparedQuery& query, const TKikimrTablesData& tables,
        const TTableParameters& parameters, bool allowCache,
        const TMaybe<TString>& commandTagName, bool compareStatistics) {
    // The full proto includes diagnostics stripped below. Only count bytes that survive binding.
    size_t minBytes = LogicalText.size() + Settings->QueryContext.size();
    for (const auto& tx : query.GetPhysicalQuery().GetTransactions()) {
        for (const auto& stage : tx.GetStages()) {
            minBytes += stage.GetProgram().GetRaw().size();
            if (minBytes > TGenericPlan::MaxBytes) {
                return;
            }
        }
    }
    TTableArguments arguments;
    THashSet<TKikimrPathId> boundIds;
    TString signature;
    TVector<TGenericPlanTableStats> sizes;
    if (!DescribeBindings(*Bindings, tables.GetTableArguments(), signature, arguments, boundIds, compareStatistics ? &sizes : nullptr)
        || minBytes + signature.size() > TGenericPlan::MaxBytes) {
        return;
    }

    TVector<TGenericPlanFixedTable> fixed;
    THashSet<TString> fixedPaths;
    for (const auto& [key, desc] : tables.GetTables()) {
        const auto& meta = desc.Metadata;
        if (!meta) {
            continue;
        }
        if (boundIds.contains(meta->PathId)) {
            // Rebinding must not change read-after-write dependencies with a fixed table.
            if (!tables.IsBoundPath(key.second)) {
                return;
            }
            continue;
        }
        if (meta->IsIndexImplTable) {
            continue; // an index change moves the schema version of its table
        }
        if (!meta->DoesExist || meta->Temporary || !meta->SysView.empty()
            || (meta->Kind != EKikimrTableKind::Datashard && meta->Kind != EKikimrTableKind::Olap)) {
            return;
        }
        auto path = CanonizePath(meta->Name);
        if (fixedPaths.insert(path).second) {
            fixed.push_back({std::move(path), meta->PathId.OwnerId(), meta->PathId.TableId(), meta->SchemaVersion});
        }
    }

    auto stored = std::make_shared<NKikimrKqp::TPreparedQuery>(query);
    stored->ClearText();
    auto& physical = *stored->MutablePhysicalQuery();
    // Diagnostics name the tables of this request; a hit leaves them empty.
    physical.ClearQueryAst();
    physical.ClearQueryDiagnostics();
    for (auto& tx : *physical.MutableTransactions()) {
        for (auto& stage : *tx.MutableStages()) {
            stage.ClearProgramAst();
        }
    }
    if (!parameters.PrepareTemplate(physical, arguments)) {
        return;
    }
    const size_t templateBytes = stored->SpaceUsedLong() + parameters.ByteSize();
    if (templateBytes > TGenericPlan::MaxBytes) {
        return;
    }
    const auto bytes = stored->SerializeAsString();
    for (const auto& [_, table] : arguments) {
        // A literal or an opaque operand must not leak the first execution's path.
        if (bytes.Contains(table->Name)) {
            return;
        }
    }
    auto plan = std::make_unique<TGenericPlan>(TGenericPlan{
        .Key = MakeKey(*Settings, LogicalText, signature),
        .Sizes = std::move(sizes),
        .PreparedQuery = std::move(stored),
        .TableParameters = std::make_shared<const TTableParameters>(parameters),
        .TemplateBytes = templateBytes,
        .FixedTables = std::move(fixed),
        .AllowCache = allowCache,
        .CommandTagName = commandTagName,
    });
    if (plan->ByteSize() <= TGenericPlan::MaxBytes) {
        Result.Captured = std::move(plan);
    }
}

} // namespace NKikimr::NKqp
