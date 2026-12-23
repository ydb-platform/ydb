#include "kqp_helper.h"

#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/services/metadata/service.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/library/actors/core/log.h>

namespace NKafka {

TKqpTxHelper::TKqpTxHelper(TString database)
    : DataBase(database)
{}

void TKqpTxHelper::SendCreateSessionRequest(const TActorContext& ctx, ui64 cookie) {
    auto ev = MakeCreateSessionRequest();
    ctx.Send(MakeKqpProxyID(ctx.SelfID.NodeId()), ev.Release(), 0, cookie);
}

void TKqpTxHelper::BeginTransaction(ui64 cookie, const TActorContext& ctx) {
    auto begin = MakeHolder<TEvKqp::TEvQueryRequest>();

    begin->Record.SetUserToken(NACLib::TSystemUsers::Metadata().SerializeAsString());
    begin->Record.MutableRequest()->SetIsInternalCall(true);
    begin->Record.MutableRequest()->SetAction(NKikimrKqp::QUERY_ACTION_BEGIN_TX);
    begin->Record.MutableRequest()->MutableTxControl()->mutable_begin_tx()->mutable_serializable_read_write();
    begin->Record.MutableRequest()->SetSessionId(KqpSessionId);
    begin->Record.MutableRequest()->SetDatabase(DataBase);

    ctx.Send(MakeKqpProxyID(ctx.SelfID.NodeId()), begin.Release(), 0, cookie);
}

bool TKqpTxHelper::HandleCreateSessionResponse(TEvKqp::TEvCreateSessionResponse::TPtr& ev, const TActorContext&) {
    const auto& record = ev->Get()->Record;

    if (record.GetYdbStatus() != Ydb::StatusIds::SUCCESS) {
        return false;
    }

    KqpSessionId = record.GetResponse().GetSessionId();
    YDB_LOG_ENSURE(!KqpSessionId.empty(),
        {"reason", "KqpSessionId is empty"},
        {"database", DataBase});

    return true;
}

void TKqpTxHelper::CloseKqpSession(const TActorContext& ctx) {
    if (KqpSessionId) {
        auto ev = MakeCloseSessionRequest();
        ctx.Send(MakeKqpProxyID(ctx.SelfID.NodeId()), ev.Release(), 0, 0);
        KqpSessionId = "";
    }
}

THolder<TEvKqp::TEvCreateSessionRequest> TKqpTxHelper::MakeCreateSessionRequest() {
    auto ev = MakeHolder<TEvKqp::TEvCreateSessionRequest>();
    ev->Record.SetUserSID(NACLib::TSystemUsers::Metadata().GetUserSID());
    ev->Record.MutableRequest()->SetDatabase(DataBase);
    return ev;
}

THolder<TEvKqp::TEvCloseSessionRequest> TKqpTxHelper::MakeCloseSessionRequest() {
    auto ev = MakeHolder<TEvKqp::TEvCloseSessionRequest>();
    ev->Record.MutableRequest()->SetSessionId(KqpSessionId);
    return ev;
}

void TKqpTxHelper::SendRequest(THolder<TEvKqp::TEvQueryRequest> request, ui64 cookie, const TActorContext& ctx) {
    request->Record.SetUserToken(NACLib::TSystemUsers::Metadata().SerializeAsString());
    ctx.Send(MakeKqpProxyID(ctx.SelfID.NodeId()), request.Release(), 0, cookie);
}

void TKqpTxHelper::SendYqlRequest(const TString& yqlRequest, NYdb::TParams sqlParams, ui64 cookie, const TActorContext& ctx, bool commit) {
    auto ev = MakeHolder<TEvKqp::TEvQueryRequest>();

    ev->Record.SetUserToken(NACLib::TSystemUsers::Metadata().SerializeAsString());
    ev->Record.MutableRequest()->SetIsInternalCall(true);
    ev->Record.MutableRequest()->SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
    ev->Record.MutableRequest()->SetType(NKikimrKqp::QUERY_TYPE_SQL_DML);
    ev->Record.MutableRequest()->SetQuery(yqlRequest);
    ev->Record.MutableRequest()->SetDatabase(DataBase);
    ev->Record.MutableRequest()->SetSessionId(KqpSessionId);
    ev->Record.MutableRequest()->MutableTxControl()->set_commit_tx(commit);
    if (!TxId.empty()) {
        ev->Record.MutableRequest()->MutableTxControl()->set_tx_id(TxId);
    } else {
        ev->Record.MutableRequest()->MutableTxControl()->mutable_begin_tx()->mutable_serializable_read_write();
    }
    ev->Record.MutableRequest()->SetUsePublicResponseDataFormat(true);
    ev->Record.MutableRequest()->MutableQueryCachePolicy()->set_keep_in_cache(true);

    ev->Record.MutableRequest()->MutableYdbParameters()->swap(*(NYdb::TProtoAccessor::GetProtoMapPtr(sqlParams)));

    ctx.Send(MakeKqpProxyID(ctx.SelfID.NodeId()), ev.Release(), 0, cookie);
}

void TKqpTxHelper::CommitTx(ui64 cookie, const TActorContext& ctx) {
    auto commit = MakeHolder<TEvKqp::TEvQueryRequest>();

    commit->Record.SetUserToken(NACLib::TSystemUsers::Metadata().SerializeAsString());
    commit->Record.MutableRequest()->SetIsInternalCall(true);
    commit->Record.MutableRequest()->SetAction(NKikimrKqp::QUERY_ACTION_COMMIT_TX);
    commit->Record.MutableRequest()->MutableTxControl()->set_tx_id(TxId);
    commit->Record.MutableRequest()->MutableTxControl()->set_commit_tx(true);
    commit->Record.MutableRequest()->SetSessionId(KqpSessionId);
    commit->Record.MutableRequest()->SetDatabase(DataBase);

    ctx.Send(MakeKqpProxyID(ctx.SelfID.NodeId()), commit.Release(), 0, cookie);
}

void TKqpTxHelper::SendInitTableRequest(const TActorContext& ctx, std::shared_ptr<NKikimr::NMetadata::IClassBehaviour> prepareManager) {
    ctx.Send(
        NKikimr::NMetadata::NProvider::MakeServiceId(ctx.SelfID.NodeId()),
        new NKikimr::NMetadata::NProvider::TEvPrepareManager(prepareManager)
    );
}

void TKqpTxHelper::SetTxId(const TString& txId) {
    TxId = txId;
}

void TKqpTxHelper::ResetTxId() {
    TxId = "";
}

}  // namespace NKikimr::NGRpcProxy::V1
