#include "schemeshard_import_scheme_query_executor.h"

#include "schemeshard_import_helpers.h"
#include "schemeshard_private.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/kqp/common/column_expression_validation/client.h>
#include <ydb/core/kqp/common/compilation/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/query_data/kqp_prepared_query.h>
#include <ydb/core/util/backoff.h>
#include <ydb/core/ydb_convert/table_description.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <library/cpp/time_provider/time_provider.h>

#include <util/string/builder.h>

#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::IMPORT

using namespace NKikimr::NKqp;

namespace NKikimr::NSchemeShard {

class TSchemeQueryExecutor: public TActorBootstrapped<TSchemeQueryExecutor> {

    std::unique_ptr<NPrivateEvents::TEvCompileRequest> BuildCompileRequest() {
        UserToken.Reset(MakeIntrusive<NACLib::TUserToken>(""));

        TKqpQuerySettings querySettings(NKikimrKqp::EQueryType::QUERY_TYPE_SQL_GENERIC_QUERY);
        querySettings.IsInternalCall = true;

        GUCSettings = std::make_shared<TGUCSettings>();

        TKqpQueryId query(
            TString(DefaultKikimrPublicClusterName), // cluster
            Database, // database
            "", // database id
            UserToken->GetUserSID(), // user sid
            SchemeQuery, // query text
            querySettings, // query settings
            nullptr, // query parameter types
            *GUCSettings // GUC settings
        );

        // TO DO: get default query timeout from the app config
        auto deadline = TAppData::TimeProvider->Now() + TDuration::Minutes(1);
        IsInterestedInResult = std::make_shared<std::atomic<bool>>(true);
        UserRequestContext.Reset(MakeIntrusive<TUserRequestContext>());

        return std::make_unique<NPrivateEvents::TEvCompileRequest>(
            UserToken, // user token
            "", // client address
            Nothing(), // query uid in query cache
            query, // TKqpQueryId
            false, // keep in query cache
            true, // is query action prepare?
            deadline, // deadline
            nullptr, // db counters are supplied by the compile service
            GUCSettings, // GUC settings
            Nothing(), // application name
            IsInterestedInResult, // is still interested in result?
            UserRequestContext // user request context
        );
    }

    void PrepareSchemeQuery() {
        if (!Send(MakeKqpCompileServiceID(SelfId().NodeId()), BuildCompileRequest().release())) {
            return Finish(Ydb::StatusIds::INTERNAL_ERROR, "cannot send query request");
        }
        Become(&TThis::StateExecute);
    }

    void HandleCompileResponse(const NPrivateEvents::TEvCompileResponse::TPtr& ev) {
        const auto* result = ev->Get()->CompileResult.get();
        if (!result) {
            return Finish(Ydb::StatusIds::GENERIC_ERROR, "empty compile response");
        }

        YDB_LOG_DEBUG("TSchemeQueryExecutor HandleCompileResponse",
            {"self", SelfId()},
            {"status", result->Status},
        );

        if (result->Status != Ydb::StatusIds::SUCCESS) {
            return Finish(result->Status, result->Issues.ToOneLineString());
        }
        if (!result->PreparedQuery) {
            return Finish(Ydb::StatusIds::GENERIC_ERROR, "no prepared query");
        }
        const auto& transactions = result->PreparedQuery->GetPhysicalQuery().GetTransactions();
        if (transactions.empty()) {
            return Finish(Ydb::StatusIds::GENERIC_ERROR, "empty transactions");
        }
        if (!transactions[0].HasSchemeOperation()) {
            return Finish(Ydb::StatusIds::GENERIC_ERROR, "no scheme operations");
        }

        if (transactions[0].GetSchemeOperation().HasCreateView()) {
            const auto& createView = transactions[0].GetSchemeOperation().GetCreateView();
            return Finish(result->Status, createView);
        } else if (transactions[0].GetSchemeOperation().HasCreateReplication()) {
            const auto& createReplication = transactions[0].GetSchemeOperation().GetCreateReplication();
            return Finish(result->Status, createReplication);
        } else if (transactions[0].GetSchemeOperation().HasCreateTransfer()) {
            const auto& createTransfer = transactions[0].GetSchemeOperation().GetCreateTransfer();
            return Finish(result->Status, createTransfer);
        } else if (transactions[0].GetSchemeOperation().HasCreateExternalDataSource()) {
            const auto& createExternalDataSource = transactions[0].GetSchemeOperation().GetCreateExternalDataSource();
            return Finish(result->Status, createExternalDataSource);
        } else if (transactions[0].GetSchemeOperation().HasCreateExternalTable()) {
            const auto& createExternalTable = transactions[0].GetSchemeOperation().GetCreateExternalTable();
            return Finish(result->Status, createExternalTable);
        }

        return Finish(Ydb::StatusIds::GENERIC_ERROR, "no supported create operation");
    }

    void Finish(Ydb::StatusIds::StatusCode status, std::variant<TString, NKikimrSchemeOp::TModifyScheme> result) {
        YDB_LOG_INFO("TSchemeQueryExecutor Reply",
            {"self", SelfId()},
            {"status", status},
        );

        std::visit([&]<typename T>(T& value) {
            if constexpr (std::is_same_v<T, TString>) {
                YDB_LOG_DEBUG("TSchemeQueryExecutor Reply",
                    {"self", SelfId()},
                    {"status", status},
                    {"error", value},
                );
            } else if constexpr (std::is_same_v<T, NKikimrSchemeOp::TModifyScheme>) {
                YDB_LOG_DEBUG("TSchemeQueryExecutor Reply",
                    {"self", SelfId()},
                    {"status", status},
                    {"preparedQuery", value.ShortDebugString().Quote()},
                );
            }
            Send(ReplyTo, new TEvPrivate::TEvImportSchemeQueryResult(ImportId, ItemIdx, status, std::move(value)));
        }, result);

        PassAway();
    }

public:

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::IMPORT_SCHEME_QUERY_EXECUTOR;
    }

    TSchemeQueryExecutor(
        TActorId replyTo,
        ui64 importId,
        ui32 itemIdx,
        const TString& schemeQuery,
        const TString& database
    )
        : ReplyTo(replyTo)
        , ImportId(importId)
        , ItemIdx(itemIdx)
        , SchemeQuery(schemeQuery)
        , Database(database)
    {
    }

    void Bootstrap() {
        PrepareSchemeQuery();
    }

    STATEFN(StateBase) {
        switch (ev->GetTypeRewrite()) {
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    STATEFN(StateExecute) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NPrivateEvents::TEvCompileResponse, HandleCompileResponse);
        default:
            return StateBase(ev);
        }
    }

private:

    TActorId ReplyTo;
    ui64 ImportId;
    ui32 ItemIdx;
    TString SchemeQuery;
    TString Database;

    // The following pointer-type event arguments are necessary for constructing the compile request.
    // These pointers must remain valid until the compilation response is received.
    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    TGUCSettings::TPtr GUCSettings;
    std::shared_ptr<std::atomic<bool>> IsInterestedInResult;
    TIntrusivePtr<TUserRequestContext> UserRequestContext;

}; // TSchemeQueryExecutor

IActor* CreateSchemeQueryExecutor(NActors::TActorId replyTo, ui64 importId, ui32 itemIdx, const TString& schemeQuery, const TString& database) {
    return new TSchemeQueryExecutor(replyTo, importId, itemIdx, schemeQuery, database);
}

namespace {

class TImportColumnExpressionValidator : public TActorBootstrapped<TImportColumnExpressionValidator> {
    using TValidationClient = NKqp::TColumnExpressionValidationClient;

    struct TEvAttemptTimeout : TEventLocal<TEvAttemptTimeout, EventSpaceBegin(TEvents::ES_PRIVATE)> {
        explicit TEvAttemptTimeout(ui64 cookie)
            : Cookie(cookie)
        {}

        const ui64 Cookie;
    };

    static constexpr auto ValidationTimeout = TDuration::Minutes(3);
    static constexpr auto AttemptTimeout = TDuration::Minutes(1);

public:
    TImportColumnExpressionValidator(TActorId replyTo, ui64 importId, ui32 itemIdx, TString database,
        NKikimrSchemeOp::TTableDescription schema, TMonotonic startedAt)
        : ReplyTo(replyTo)
        , ImportId(importId)
        , ItemIdx(itemIdx)
        , Database(std::move(database))
        , Schema(std::move(schema))
        , Deadline(startedAt + ValidationTimeout)
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
        StartAttempt();
    }

    void PassAway() override {
        Validation.Stop(TActivationContext::AsActorContext());
        TActorBootstrapped<TThis>::PassAway();
    }

private:
    void StartAttempt() {
        if (Validation.IsActive()) {
            return;
        }
        const auto& ctx = TActivationContext::AsActorContext();
        const auto now = ctx.Monotonic();
        if (now >= Deadline) {
            return Finish(Ydb::StatusIds::TIMEOUT, "Column expression validation ran out of time");
        }

        AttemptDeadline = Min(Deadline, now + AttemptTimeout);
        const auto cookie = ++AttemptCookie;
        Schedule(AttemptDeadline, new TEvAttemptTimeout(cookie));

        using EMode = TValidationClient::ERouteMode;
        const auto mode = std::exchange(ForceBoardLookupOnRetry, false) ? EMode::BoardOnly : EMode::PreferLocal;
        // KQP uses a wall deadline. Monotonic time bounds the budget on this node.
        HandleStep(ctx, Validation.Begin(ctx, {Database, ctx.Now() + (AttemptDeadline - now), cookie, mode}, Schema));
    }

    void HandleAttemptTimeout(TEvAttemptTimeout::TPtr& ev) {
        const auto& ctx = TActivationContext::AsActorContext();
        HandleStep(ctx, Validation.OnTimeout(ctx, ev->Get()->Cookie));
    }

    void HandleStep(const TActorContext& ctx, TValidationClient::TStep step) {
        if (std::holds_alternative<TValidationClient::TReadyToSend>(step)) {
            step = ctx.Monotonic() < AttemptDeadline
                ? Validation.Dispatch(ctx)
                : Validation.OnTimeout(ctx, AttemptCookie);
        }

        if (auto* failure = std::get_if<TValidationClient::TFailure>(&step)) {
            if (failure->Kind == TValidationClient::EFailure::MissingResult) {
                return Finish(Ydb::StatusIds::INTERNAL_ERROR, "KQP returned no column expression validation result");
            }
            const auto error = failure->Kind == TValidationClient::EFailure::EmptyBoard
                ? TString("No KQP node found for import database") : failure->GetErrorMessage();
            if (!NKqp::IsRetryableColumnExpressionValidationStatus(failure->Status)) {
                return Finish(failure->Status, error);
            }
            return Retry(ctx, error, failure->IsLocalKqpUnavailable());
        }

        if (auto* success = std::get_if<TValidationClient::TSuccess>(&step)) {
            if (ctx.Monotonic() >= AttemptDeadline) {
                return Retry(ctx, "No validation result before the deadline");
            }
            TString error;
            if (!ApplyColumnExpressionValidationResult(Schema, success->Columns, error)) {
                return Finish(Ydb::StatusIds::INTERNAL_ERROR,
                    TStringBuilder() << "KQP returned an invalid column expression validation result: " << error);
            }
            Finish(Ydb::StatusIds::SUCCESS, {}, std::move(success->Columns));
        }
    }

    void Retry(const TActorContext& ctx, TStringBuf error, bool forceBoardLookup = false) {
        const auto retryAt = ctx.Monotonic() + Backoff.Next();
        if (retryAt >= Deadline) {
            return Finish(Ydb::StatusIds::TIMEOUT, TStringBuilder() << "Column expression validation ran out of time: " << error);
        }
        ForceBoardLookupOnRetry = forceBoardLookup;
        Schedule(retryAt, new TEvents::TEvWakeup());
    }

    STATEFN(StateWork) {
        const auto& ctx = TActivationContext::AsActorContext();
        auto step = Validation.Handle(ctx, *ev);
        if (!std::holds_alternative<TValidationClient::TNotHandled>(step)) {
            return HandleStep(ctx, std::move(step));
        }

        switch (ev->GetTypeRewrite()) {
            hFunc(TEvAttemptTimeout, HandleAttemptTimeout);
            sFunc(TEvents::TEvWakeup, StartAttempt);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    void Finish(Ydb::StatusIds::StatusCode status, TString error, NKikimrSchemeOp::TTableDescription columns = {}) {
        Send(ReplyTo, new TEvPrivate::TEvImportColumnExpressionValidationResult(
            ImportId, ItemIdx, Deadline, status, std::move(error), std::move(columns)));
        PassAway();
    }

    const TActorId ReplyTo;
    const ui64 ImportId;
    const ui32 ItemIdx;
    const TString Database;
    NKikimrSchemeOp::TTableDescription Schema;
    const TMonotonic Deadline;
    TValidationClient Validation;
    TMonotonic AttemptDeadline;
    TBackoff Backoff{TDuration::Seconds(3), TDuration::Seconds(15)};
    ui64 AttemptCookie = 0;
    bool ForceBoardLookupOnRetry = false;
};

} // namespace

IActor* CreateImportColumnExpressionValidator(TActorId replyTo, ui64 importId, ui32 itemIdx, TString database,
    NKikimrSchemeOp::TTableDescription schema, TMonotonic startedAt)
{
    return new TImportColumnExpressionValidator(replyTo, importId, itemIdx, std::move(database), std::move(schema), startedAt);
}

} // NKikimr::NSchemeShard

#undef YDB_LOG_THIS_FILE_COMPONENT
