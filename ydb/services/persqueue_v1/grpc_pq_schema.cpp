#include "grpc_pq_schema.h"

#include "actors/schema_actors.h"
#include "actors/commit_offset_actor.h"
#include "actors/read_session_actor.h"
#include "actors/reset_offset_actor.h"

#include <ydb/services/persqueue_v1/actors/schema/pqv1/actors.h>
#include <ydb/services/persqueue_v1/actors/schema/topic/actors.h>
#include <ydb/core/grpc_services/rpc_calls_topic.h>

#include <ydb/core/persqueue/public/cluster_tracker/cluster_tracker.h>

#include <algorithm>
#include <shared_mutex>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::PQ_READ_PROXY

using namespace NActors;
using namespace NKikimrClient;

using grpc::Status;

namespace NKikimr {
namespace NGRpcService {

void EnsureReq(const IRequestOpCtx* ctx) {
    if (Y_UNLIKELY(!ctx))
        throw yexception() << "no req ctx after cast";
}

void DoDropTopicRequest(std::unique_ptr<IRequestOpCtx> ctx, const NKikimr::NGRpcService::IFacilityProvider& f) {
    auto p = dynamic_cast<TEvDropTopicRequest*>(ctx.release());

    EnsureReq(p);

    YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "New drop topic request");
    f.RegisterActor(NKikimr::NGRpcProxy::V1::NTopic::CreateDropTopicActor(p));
}

void DoCreateTopicRequest(std::unique_ptr<IRequestOpCtx> ctx, const NKikimr::NGRpcService::IFacilityProvider& f)
{
    auto p = dynamic_cast<TEvCreateTopicRequest*>(ctx.release());

    EnsureReq(p);

    YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "New create topic request");
    f.RegisterActor(NKikimr::NGRpcProxy::V1::NTopic::CreateCreateTopicActor(p));
}

void DoAlterTopicRequest(std::unique_ptr<IRequestOpCtx> ctx, const IFacilityProvider& f) {
    auto* p = ctx.release();
    Y_VERIFY_DEBUG(dynamic_cast<const Ydb::Topic::AlterTopicRequest*>(p->GetRequest()));

    YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "New alter topic request");
    f.RegisterActor(NKikimr::NGRpcProxy::V1::NTopic::CreateAlterTopicActor(p));
}

void DoDescribeTopicRequest(std::unique_ptr<IRequestOpCtx> ctx, const NKikimr::NGRpcService::IFacilityProvider& f) {
    auto* p = ctx.release();
    Y_VERIFY_DEBUG(dynamic_cast<const Ydb::Topic::DescribeTopicRequest*>(p->GetRequest()));

    YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "New Describe topic request");
    f.RegisterActor(NKikimr::NGRpcProxy::V1::NTopic::CreateDescribeTopicActor(p));
}

void DoDescribeConsumerRequest(std::unique_ptr<IRequestOpCtx> ctx, const NKikimr::NGRpcService::IFacilityProvider& f) {
    auto* p = ctx.release();
    Y_VERIFY_DEBUG(dynamic_cast<const Ydb::Topic::DescribeConsumerRequest*>(p->GetRequest()));

    YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "New Describe consumer request");
    f.RegisterActor(NKikimr::NGRpcProxy::V1::NTopic::CreateDescribeConsumerActor(p));
}

void DoDescribePartitionRequest(std::unique_ptr<IRequestOpCtx> ctx, const NKikimr::NGRpcService::IFacilityProvider& f) {
    auto p = dynamic_cast<TEvDescribePartitionRequest*>(ctx.release());

    EnsureReq(p);

    YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "New Describe partition request");
    f.RegisterActor(NKikimr::NGRpcProxy::V1::NTopic::CreateDescribePartitionActor(p));
}

void DoCommitOffsetRequest(std::unique_ptr<IRequestOpCtx> ctx, const NKikimr::NGRpcService::IFacilityProvider&) {
    std::unique_ptr<TEvCommitOffsetRequest> p;
    p.reset(dynamic_cast<TEvCommitOffsetRequest*>(ctx.release()));

    EnsureReq(p.get());

    YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "New Commit Offset request");
    TActivationContext::Send(NKikimr::NGRpcProxy::V1::GetPQReadServiceActorID(), std::move(p));
}

void DoResetOffsetRequest(std::unique_ptr<IRequestOpCtx> ctx, const NKikimr::NGRpcService::IFacilityProvider& f) {
    auto p = dynamic_cast<TEvResetOffsetRequest*>(ctx.release());

    EnsureReq(p);

    YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "New Reset Offset request");
    f.RegisterActor(NKikimr::NGRpcProxy::V1::CreateResetOffsetActor(p));
}

void DoPQDropTopicRequest(std::unique_ptr<IRequestOpCtx> ctx, const NKikimr::NGRpcService::IFacilityProvider& f) {
    auto p = dynamic_cast<TEvPQDropTopicRequest*>(ctx.release());

    EnsureReq(p);

    YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "New Drop topic request");
    f.RegisterActor(NGRpcProxy::V1::NPQv1::CreateDropTopicActor(p));
}

void DoPQCreateTopicRequest(std::unique_ptr<IRequestOpCtx> ctx, const IFacilityProvider& f)
{
    auto p = dynamic_cast<TEvPQCreateTopicRequest*>(ctx.release());

    EnsureReq(p);

    YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "New Create topic request");
    f.RegisterActor(NGRpcProxy::V1::NPQv1::CreateCreateTopicActor(p));
}

void DoPQAlterTopicRequest(std::unique_ptr<IRequestOpCtx> ctx, const IFacilityProvider& f)
{
    auto p = dynamic_cast<TEvPQAlterTopicRequest*>(ctx.release());

    EnsureReq(p);

    YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "New Alter topic request");
    f.RegisterActor(NGRpcProxy::V1::NPQv1::CreateAlterTopicActor(p));
}

void DoPQDescribeTopicRequest(std::unique_ptr<IRequestOpCtx> ctx, const IFacilityProvider& f) {
    auto p = dynamic_cast<TEvPQDescribeTopicRequest*>(ctx.release());

    EnsureReq(p);

    YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "New Describe topic request");
    f.RegisterActor(new NGRpcProxy::V1::TPQDescribeTopicActor(p));
}

void DoPQAddReadRuleRequest(std::unique_ptr<IRequestOpCtx> ctx, const IFacilityProvider& f) {
    auto p = dynamic_cast<TEvPQAddReadRuleRequest*>(ctx.release());

    EnsureReq(p);

    YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "New Add read rules request");
    f.RegisterActor(NGRpcProxy::V1::NPQv1::CreateAddConsumerActor(p));
}

void DoPQRemoveReadRuleRequest(std::unique_ptr<IRequestOpCtx> ctx, const IFacilityProvider& f) {
    auto p = dynamic_cast<TEvPQRemoveReadRuleRequest*>(ctx.release());

    EnsureReq(p);

    YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "New Remove read rules request");
    f.RegisterActor(NGRpcProxy::V1::NPQv1::CreateRemoveConsumerActor(p));
}

template<>
IActor* TEvDescribeTopicRequest::CreateRpcActor(NKikimr::NGRpcService::IRequestOpCtx* msg) {
    return NGRpcProxy::V1::NTopic::CreateDescribeTopicActor(msg);
}

template<>
IActor* TEvDescribeConsumerRequest::CreateRpcActor(NKikimr::NGRpcService::IRequestOpCtx* msg) {
    return NGRpcProxy::V1::NTopic::CreateDescribeConsumerActor(msg);
}

template<>
IActor* TEvDescribePartitionRequest::CreateRpcActor(NKikimr::NGRpcService::IRequestOpCtx* msg) {
    return NGRpcProxy::V1::NTopic::CreateDescribePartitionActor(msg);
}

template<>
IActor* TEvCommitOffsetRequest::CreateRpcActor(NKikimr::NGRpcService::IRequestOpCtx* msg) {
    return new NGRpcProxy::V1::TCommitOffsetActor(msg);
}

}
}
