#pragma once
#include "result.h"
#include <ydb/core/kqp/common/simple/generic_plan.h>
#include <ydb/core/kqp/common/compile_cache/types.h>

#include <library/cpp/lwtrace/shuttle.h>
#include <ydb/library/actors/core/event_local.h>
#include <ydb/library/aclib/aclib.h>
#include <yql/essentials/ast/yql_expr.h>
#include <ydb/core/kqp/common/simple/temp_tables.h>
#include <ydb/core/kqp/common/simple/kqp_event_ids.h>
#include <ydb/core/kqp/common/simple/query_id.h>
#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/protos/kqp_physical.pb.h>

#include <optional>

namespace NKikimr::NKqp::NPrivateEvents {

struct TEvCompileRequest: public TEventLocal<TEvCompileRequest, TKqpEvents::EvCompileRequest> {
    TEvCompileRequest(const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, const TString& clientAddress, const TMaybe<TString>& uid,
        TMaybe<TKqpQueryId>&& query, bool keepInCache, bool isQueryActionPrepare, TInstant deadline,
        TKqpDbCountersPtr dbCounters, const TGUCSettings::TPtr& gUCSettings, const TMaybe<TString>& applicationName,
        std::shared_ptr<std::atomic<bool>> intrestedInResult, const TIntrusivePtr<TUserRequestContext>& userRequestContext, NLWTrace::TOrbit orbit = {},
        TKqpTempTablesState::TConstPtr tempTablesState = nullptr, bool collectDiagnostics = false,
        bool split = false, std::shared_ptr<NYql::TExprContext> splitCtx = nullptr, NYql::TExprNode::TPtr splitExpr = nullptr,
        bool isWarmupCompilation = false, bool usePessimisticLocks = false, std::optional<bool> disablePgCompatibility = std::nullopt)
        : UserToken(userToken)
        , ClientAddress(clientAddress)
        , Uid(uid)
        , Query(std::move(query))
        , KeepInCache(keepInCache)
        , IsQueryActionPrepare(isQueryActionPrepare)
        , Deadline(deadline)
        , DbCounters(dbCounters)
        , GUCSettings(gUCSettings)
        , ApplicationName(applicationName)
        , UserRequestContext(userRequestContext)
        , Orbit(std::move(orbit))
        , TempTablesState(std::move(tempTablesState))
        , IntrestedInResult(std::move(intrestedInResult))
        , CollectDiagnostics(collectDiagnostics)
        , Split(split)
        , SplitCtx(std::move(splitCtx))
        , SplitExpr(std::move(splitExpr))
        , IsWarmupCompilation(isWarmupCompilation)
        , UsePessimisticLocks(usePessimisticLocks)
        , DisablePgCompatibility(disablePgCompatibility)
    {
        Y_ENSURE(Uid.Defined() != Query.Defined());
    }

    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    TString ClientAddress;
    TMaybe<TString> Uid;
    TMaybe<TKqpQueryId> Query;
    bool KeepInCache = false;
    bool IsQueryActionPrepare = false;
    // it is allowed for local event to use absolute time (TInstant) instead of time interval (TDuration)
    TInstant Deadline;
    TKqpDbCountersPtr DbCounters;
    TMaybe<bool> DocumentApiRestricted;
    TGUCSettings::TPtr GUCSettings;
    TMaybe<TString> ApplicationName;

    TIntrusivePtr<TUserRequestContext> UserRequestContext;
    NLWTrace::TOrbit Orbit;

    TKqpTempTablesState::TConstPtr TempTablesState;
    std::shared_ptr<std::atomic<bool>> IntrestedInResult;

    bool CollectDiagnostics = false;

    bool Split = false;

    std::shared_ptr<NYql::TExprContext> SplitCtx = nullptr;
    NYql::TExprNode::TPtr SplitExpr = nullptr;

    bool IsWarmupCompilation = false;
    bool UsePessimisticLocks = false;
    std::optional<bool> DisablePgCompatibility;
};

struct TEvRecompileRequest: public TEventLocal<TEvRecompileRequest, TKqpEvents::EvRecompileRequest> {
    TEvRecompileRequest(const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, const TString& clientAddress, const TString& uid,
        TMaybe<TKqpQueryId> query, bool isQueryActionPrepare, TInstant deadline,
        TKqpDbCountersPtr dbCounters, const TGUCSettings::TPtr& gUCSettings, const TMaybe<TString>& applicationName,
        std::shared_ptr<std::atomic<bool>> intrestedInResult, const TIntrusivePtr<TUserRequestContext>& userRequestContext,
        NLWTrace::TOrbit orbit = {}, TKqpTempTablesState::TConstPtr tempTablesState = nullptr,
        bool split = false, std::shared_ptr<NYql::TExprContext> splitCtx = nullptr, NYql::TExprNode::TPtr splitExpr = nullptr,
        bool usePessimisticLocks = false, bool collectDiagnostics = false, std::optional<bool> disablePgCompatibility = std::nullopt)
        : UserToken(userToken)
        , ClientAddress(clientAddress)
        , Uid(uid)
        , Query(std::move(query))
        , IsQueryActionPrepare(isQueryActionPrepare)
        , Deadline(deadline)
        , DbCounters(dbCounters)
        , GUCSettings(gUCSettings)
        , ApplicationName(applicationName)
        , UserRequestContext(userRequestContext)
        , Orbit(std::move(orbit))
        , TempTablesState(std::move(tempTablesState))
        , IntrestedInResult(std::move(intrestedInResult))
        , Split(split)
        , SplitCtx(std::move(splitCtx))
        , SplitExpr(std::move(splitExpr))
        , UsePessimisticLocks(usePessimisticLocks)
        , CollectDiagnostics(collectDiagnostics)
        , DisablePgCompatibility(disablePgCompatibility)
    {
    }

    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    TString ClientAddress;
    TString Uid;
    TMaybe<TKqpQueryId> Query;
    bool IsQueryActionPrepare = false;
    TQueryCacheEntryToken StaleEntry; // Entry rejected by the session's schema check.

    TInstant Deadline;
    TKqpDbCountersPtr DbCounters;
    TGUCSettings::TPtr GUCSettings;
    TMaybe<TString> ApplicationName;

    TIntrusivePtr<TUserRequestContext> UserRequestContext;
    NLWTrace::TOrbit Orbit;

    TKqpTempTablesState::TConstPtr TempTablesState;
    std::shared_ptr<std::atomic<bool>> IntrestedInResult;

    bool Split = false;

    std::shared_ptr<NYql::TExprContext> SplitCtx = nullptr;
    NYql::TExprNode::TPtr SplitExpr = nullptr;
    bool UsePessimisticLocks = false;
    bool CollectDiagnostics = false;
    std::optional<bool> DisablePgCompatibility;
};

struct TEvCompileResponse: public TEventLocal<TEvCompileResponse, TKqpEvents::EvCompileResponse> {
    TEvCompileResponse(const TKqpCompileResult::TConstPtr& compileResult, NLWTrace::TOrbit orbit = {})
        : CompileResult(compileResult)
        , PublishedEntry(compileResult)
        , Orbit(std::move(orbit)) {
    }

    TKqpCompileResult::TConstPtr CompileResult;
    // Serialized pre-CBO operator IR sent from the compile actor to the compile service.
    std::optional<TString> PreCboSnapshot;
    TKqpStatsCompile Stats;
    std::shared_ptr<const TGenericPlan> CapturedGenericPlan;
    // The query declared table bindings, so its plan names the tables of this request.
    bool TableBindings = false;
    // A joined PREPARE can receive metadata loaded before its request arrived.
    bool CheckTableVersions = false;
    TQueryCacheEntryToken PublishedEntry;
    TOptimizerCacheOutput CacheOutput; // compile actor to compile service only
    std::optional<TString> ReplayMessage;

    NLWTrace::TOrbit Orbit;
};

struct TEvSplitResponse: public TEventLocal<TEvSplitResponse, TKqpEvents::EvSplitResponse> {
    TEvSplitResponse(
            Ydb::StatusIds::StatusCode status,
            const NYql::TIssues& issues,
            const TKqpQueryId& query,
            TVector<NYql::TExprNode::TPtr> exprs,
            NYql::TExprNode::TPtr world,
            std::shared_ptr<NYql::TExprContext> ctx)
        : Status(status)
        , Issues(issues)
        , Query(query)
        , Ctx(std::move(ctx))
        , Exprs(std::move(exprs))
        , World(std::move(world)) {}

    Ydb::StatusIds::StatusCode Status;
    NYql::TIssues Issues;

    TKqpQueryId Query;
    std::shared_ptr<NYql::TExprContext> Ctx;
    TVector<NYql::TExprNode::TPtr> Exprs;
    NYql::TExprNode::TPtr World;
};

struct TEvCompileInvalidateRequest: public TEventLocal<TEvCompileInvalidateRequest,
    TKqpEvents::EvCompileInvalidateRequest> {
    TEvCompileInvalidateRequest(const TString& uid, TQueryCacheEntryToken entry, TKqpDbCountersPtr dbCounters)
        : Uid(uid)
        , PublishedEntry(std::move(entry))
        , DbCounters(dbCounters) {}

    TString Uid;
    TQueryCacheEntryToken PublishedEntry;
    std::weak_ptr<const TGenericPlan> GenericPlan;
    TKqpDbCountersPtr DbCounters;
};

} // namespace NKikimr::NKqp
