#include "client.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/discovery/discovery.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/library/actors/core/event_pb.h>
#include <ydb/library/yql/public/ydb_issue/ydb_issue_message.h>

#include <util/random/random.h>

#include <iterator>

namespace NKikimr::NKqp {
namespace {

using namespace NActors;
using namespace NPrivateEvents;
using Ydb::StatusIds;

} // namespace

bool TColumnExpressionValidationClient::TFailure::IsLocalKqpUnavailable() const {
    return Route && Route->IsLocal && Status == StatusIds::UNAVAILABLE && (Kind == EFailure::Undelivered || Kind == EFailure::KqpError);
}

TString TColumnExpressionValidationClient::TFailure::GetErrorMessage() const {
    return Kind == EFailure::KqpError ? Issues.ToOneLineString() : Message;
}

TColumnExpressionValidationClient::TStep TColumnExpressionValidationClient::Begin(const TActorContext& ctx,
    TAttemptOptions options, const NKikimrSchemeOp::TTableDescription& schema, const THashSet<TString>* targets)
{
    Y_ENSURE(!IsActive());
    Y_ENSURE(options.Cookie > Cookie);
    Cookie = options.Cookie;
    Deadline = options.Deadline;
    if (ctx.Now() >= Deadline) {
        return Expire(ctx);
    }

    const auto& database = options.LogicalDatabase;
    if (database.empty() || CanonizePath(database) != database) {
        return Fail(ctx, EFailure::InvalidDatabase, StatusIds::BAD_REQUEST, "Column expression validation requires a canonical database path");
    }

    Request = MakeHolder<TEvValidateColumnExpressionsRequest>(schema, Deadline, targets);
    Request->Record.SetLogicalDatabase(database);

    const auto node = ctx.SelfID.NodeId();
    const auto& tenant = AppData(ctx)->TenantName;
    const bool preferLocal = options.Mode == ERouteMode::PreferLocal;
    if (preferLocal && (CanonizePath(tenant) == database || (tenant.empty() && SplitPath(database).size() == 1))) {
        return SetRoute(ctx, ERouteOrigin::DirectLocal, node, database);
    }

    const auto localService = preferLocal ? MakeKqpCompileServiceID(node) : TActorId{};
    Discoverer = ctx.Register(CreateDiscoverer(MakeKqpResourceExchangeBoardPath, database, ctx.SelfID, localService));
    State = EState::Discovering;
    return TPending{};
}

TColumnExpressionValidationClient::TReadyToSend TColumnExpressionValidationClient::SetRoute(const TActorContext& ctx,
    ERouteOrigin origin, ui32 node, const TString& computeDatabase)
{
    Route = TRoute{origin, node, node == ctx.SelfID.NodeId()};
    Request->Record.SetExpectedComputeDatabase(computeDatabase);
    State = EState::Ready;
    return {};
}

TColumnExpressionValidationClient::TStep TColumnExpressionValidationClient::Dispatch(const TActorContext& ctx) {
    if (State != EState::Ready) {
        return TPending{};
    }
    if (ctx.Now() >= Deadline) {
        return Expire(ctx);
    }
    if (!Route->IsLocal && Request->Record.ByteSizeLong() > EventMaxByteSize) {
        return Fail(ctx, EFailure::RequestTooLarge, StatusIds::BAD_REQUEST,
            "Column expression validation request exceeds the interconnect size limit");
    }

    const auto recipient = Route->IsLocal ? MakeKqpCompileServiceID(Route->NodeId) : MakeKqpColumnExpressionValidationID(Route->NodeId);
    State = EState::InFlight;
    ctx.Send(recipient, Request.Release(), IEventHandle::FlagTrackDelivery, Cookie);
    return TPending{};
}

bool TColumnExpressionValidationClient::MatchesReply(const IEventHandle& event) const {
    // Replies can come from the physical actor behind the target service ID.
    return State == EState::InFlight && event.Cookie == Cookie && event.Sender.NodeId() == Route->NodeId;
}

TColumnExpressionValidationClient::TStep TColumnExpressionValidationClient::Handle(const TActorContext& ctx, IEventHandle& event) {
    const auto eventType = event.GetTypeRewrite();
    switch (eventType) {
        case TEvDiscovery::TEvDiscoveryData::EventType:
        case TEvDiscovery::TEvError::EventType: {
            if (State != EState::Discovering || event.Sender != Discoverer) {
                return TPending{};
            }
            // The discoverer terminates after sending its reply.
            Discoverer = {};

            if (eventType == TEvDiscovery::TEvError::EventType) {
                const auto& error = *event.Get<TEvDiscovery::TEvError>();
                return Fail(ctx, EFailure::DiscoveryError, NDiscovery::ErrorToStatusCode(error.Status), error.Error);
            }

            const auto& data = *event.Get<TEvDiscovery::TEvDiscoveryData>();
            if (data.LocalNodeId) {
                return SetRoute(ctx, ERouteOrigin::DiscoveredLocal, data.LocalNodeId, data.Database);
            }
            if (data.InfoEntries.empty()) {
                return Fail(ctx, EFailure::EmptyBoard, StatusIds::UNAVAILABLE,
                    "No KQP node found for column expression validation");
            }
            const auto candidate = std::next(data.InfoEntries.begin(), RandomNumber(data.InfoEntries.size()));
            return SetRoute(ctx, ERouteOrigin::Board, candidate->first.NodeId(), data.Database);
        }
        case TEvents::TEvUndelivered::EventType:
            if (event.Get<TEvents::TEvUndelivered>()->SourceType != TEvValidateColumnExpressionsRequest::EventType) {
                return TNotHandled{};
            }
            if (!MatchesReply(event)) {
                return TPending{};
            }
            return Fail(ctx, EFailure::Undelivered, StatusIds::UNAVAILABLE, "Cannot deliver column expression validation request");
        case TEvValidateColumnExpressionsResponse::EventType:
            if (!MatchesReply(event)) {
                return TPending{};
            }
            return HandleValidationResponse(ctx, event.Get<TEvValidateColumnExpressionsResponse>()->Record);
        default:
            return TNotHandled{};
    }
}

TColumnExpressionValidationClient::TStep TColumnExpressionValidationClient::HandleValidationResponse(const TActorContext& ctx,
    NKikimrKqp::TEvValidateColumnExpressionsResponse& response)
{
    if (response.GetStatus() != StatusIds::SUCCESS) {
        auto failure = Fail(ctx, EFailure::KqpError, response.GetStatus(), {});
        NYql::IssuesFromMessage(response.GetIssues(), failure.Issues);
        return failure;
    }

    if (ctx.Now() >= Deadline) {
        return Fail(ctx, EFailure::LateSuccess, StatusIds::UNAVAILABLE, "No validation result before the deadline");
    }
    if (!response.HasResult()) {
        return Fail(ctx, EFailure::MissingResult, StatusIds::UNAVAILABLE, "No validation result before the deadline");
    }

    TSuccess result{Cookie, *Route, std::move(*response.MutableResult())};
    Stop(ctx);
    return result;
}

TColumnExpressionValidationClient::TStep TColumnExpressionValidationClient::OnTimeout(const TActorContext& ctx, ui64 cookie) {
    if (!IsActive() || cookie != Cookie) {
        return TPending{};
    }
    // The owner timer tracks elapsed time even if the wall clock was adjusted.
    return Expire(ctx);
}

TColumnExpressionValidationClient::TFailure TColumnExpressionValidationClient::Expire(const TActorContext& ctx) {
    return Fail(ctx, EFailure::Expired, StatusIds::TIMEOUT, "KQP column expression validation timed out");
}

TColumnExpressionValidationClient::TFailure TColumnExpressionValidationClient::Fail(const TActorContext& ctx,
    EFailure kind, StatusIds::StatusCode status, TString message)
{
    TFailure result{Cookie, Route, kind, status, ctx.Now() >= Deadline, std::move(message), {}};
    Stop(ctx);
    return result;
}

void TColumnExpressionValidationClient::Stop(const TActorContext& ctx) {
    if (Discoverer) {
        ctx.Send(Discoverer, new TEvents::TEvPoisonPill());
        Discoverer = {};
    }
    Request.Reset();
    Route.reset();
    State = EState::Idle;
}

bool TColumnExpressionValidationClient::IsActive() const {
    return State != EState::Idle;
}

} // namespace NKikimr::NKqp
