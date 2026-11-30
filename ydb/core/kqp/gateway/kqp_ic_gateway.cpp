#include "kqp_gateway.h"
#include "actors/kqp_ic_gateway_actors.h"
#include "actors/analyze_actor.h"
#include "actors/database_read_only.h"
#include "actors/scheme.h"
#include "kqp_metadata_loader.h"
#include "local_rpc/helper.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/library/ydb_issue/issue_helpers.h>
#include <ydb/core/cms/console/events/configs_dispatcher.h>
#include <ydb/core/engine/mkql_proto.h>
#include <ydb/core/kqp/common/kqp.h>
#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/core/kqp/gateway/utils/scheme_helpers.h>
#include <ydb/core/kqp/rm_service/kqp_snapshot_manager.h>
#include <ydb/core/persqueue/public/schema/schema.h>
#include <ydb/core/protos/external_sources.pb.h>
#include <ydb/core/protos/console_config.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/ydb_convert/column_families.h>
#include <ydb/core/ydb_convert/table_profiles.h>
#include <ydb/core/ydb_convert/ydb_convert.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/library/ydb_issue/issue_helpers.h>
#include <ydb/public/lib/base/msgbus_status.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/params/params.h>
#include <ydb/services/metadata/abstract/kqp_common.h>
#include <ydb/services/persqueue_v1/rpc_calls.h>
#include <yql/essentials/providers/common/codec/yql_codec.h>

#include <yql/essentials/public/issue/yql_issue_message.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <util/string/split.h>
#include <util/string/vector.h>

#include <ydb/core/protos/auth.pb.h>

#include <functional>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_GATEWAY

namespace NKikimr {
namespace NKqp {

using NYql::TIssue;
using TIssuesIds = NYql::TIssuesIds;
using namespace NThreading;
using namespace NYql::NCommon;
using namespace NSchemeShard;
using namespace NKikimrSchemeOp;

constexpr const IKqpGateway::TKqpSnapshot IKqpGateway::TKqpSnapshot::InvalidSnapshot = TKqpSnapshot();

#define STATIC_ASSERT_STATE_EQUAL(name) \
    static_assert(static_cast<ui32>(NYql::TIndexDescription::EIndexState::name) \
        == NKikimrSchemeOp::EIndexState::EIndexState##name, \
        "index state missmatch, flag: ## name");

STATIC_ASSERT_STATE_EQUAL(Invalid)
STATIC_ASSERT_STATE_EQUAL(Ready)
STATIC_ASSERT_STATE_EQUAL(NotReady)
STATIC_ASSERT_STATE_EQUAL(WriteOnly)

#undef STATIC_ASSERT_STATE_EQUAL

namespace {

template <class TResult>
static NThreading::TFuture<TResult> NotImplemented() {
    TResult result;
    result.AddIssue(TIssue({}, "Not implemented in interconnect gateway."));
    return NThreading::MakeFuture(result);
}

struct TAppConfigResult : public IKqpGateway::TGenericResult {
    std::shared_ptr<const NKikimrConfig::TAppConfig> Config;
};

bool ContainOnlyLiteralStages(NKikimr::NKqp::IKqpGateway::TExecPhysicalRequest& request) {
    for (const auto& tx : request.Transactions) {
        if (tx.Body->GetType() != NKqpProto::TKqpPhyTx::TYPE_COMPUTE) {
            return false;
        }

        for (const auto& stage : tx.Body->GetStages()) {
            if (stage.InputsSize() != 0) {
                return false;
            }
        }
    }

    return true;
}

void PrepareLiteralRequest(IKqpGateway::TExecPhysicalRequest& literalRequest, ui32 langVer, NKqpProto::TKqpPhyQuery& phyQuery, const TString& program, const NKikimrMiniKQL::TType& resultType) {
    literalRequest.NeedTxId = false;
    literalRequest.MaxAffectedShards = 0;
    literalRequest.TotalReadSizeLimitBytes = 0;
    literalRequest.MkqlMemoryLimit = 100_MB;

    auto& transaction = *phyQuery.AddTransactions();
    transaction.SetType(NKqpProto::TKqpPhyTx::TYPE_COMPUTE);

    auto& stage = *transaction.AddStages();
    auto& stageProgram = *stage.MutableProgram();
    stageProgram.SetRuntimeVersion(NYql::NDqProto::RUNTIME_VERSION_YQL_1_0);
    stageProgram.SetRaw(program);
    YQL_ENSURE(langVer > 0);
    stageProgram.SetLangVer(langVer);
    stage.SetOutputsCount(1);

    auto& taskResult = *transaction.AddResults();
    *taskResult.MutableItemType() = resultType;
    auto& taskConnection = *taskResult.MutableConnection();
    taskConnection.SetStageIndex(0);
}

void FillLiteralResult(const IKqpGateway::TExecPhysicalResult& result, IKqpGateway::TExecuteLiteralResult& literalResult) {
    if (result.Success()) {
        literalResult.SetSuccess();
        if (result.ExpectBinaryResults) {
            literalResult.BinaryResult = result.BinaryResults[0];
        } else {
            YQL_ENSURE(result.Results.size() == 1);
            literalResult.Result = result.Results[0];
        }
    } else {
        literalResult.SetStatus(result.Status());
        literalResult.AddIssues(result.Issues());
    }
}

void FillPhysicalResult(std::unique_ptr<TEvKqpExecuter::TEvTxResponse>& ev, IKqpGateway::TExecPhysicalResult& result, TQueryData::TPtr params, ui32 txIndex) {
    auto& response = *ev->Record.MutableResponse();
    if (response.GetStatus() == Ydb::StatusIds::SUCCESS) {
        result.SetSuccess();
        result.ExecuterResult.Swap(response.MutableResult());
        {
            auto g = params->TypeEnv().BindAllocator();

            auto& txResults = ev->GetTxResults();
            result.Results.reserve(txResults.size());
            for(auto& tx : txResults) {
                if (result.ExpectBinaryResults) {
                    auto [type, uv] = tx.GetUV(params->TypeEnv(), params->HolderFactory());
                    TStringStream out;
                    NYson::TYsonWriter writer2((IOutputStream*)&out);
                    writer2.OnBeginMap();
                    writer2.OnKeyedItem("Data");
                    writer2.OnRaw(WriteYsonValue(uv, type));
                    writer2.OnEndMap();
                    result.BinaryResults.push_back(out.Str());
                } else {
                    result.Results.emplace_back(tx.GetMkql());
                }
            }
            params->AddTxHolders(std::move(ev->GetTxHolders()));

            if (!txResults.empty()) {
                params->AddTxResults(txIndex, std::move(txResults));
            }
        }
    } else {
        for (auto& issue : response.GetIssues()) {
            result.AddIssue(NYql::IssueFromMessage(issue));
        }
    }
}

template<typename TRequest, typename TResponse, typename TResult>
class TProxyRequestHandler: public TRequestHandlerBase<
    TProxyRequestHandler<TRequest, TResponse, TResult>,
    TRequest,
    TResponse,
    TResult>
{
public:
    using TBase = typename TProxyRequestHandler::TBase;
    using TCallbackFunc = typename TBase::TCallbackFunc;

    TProxyRequestHandler(TRequest* request, TPromise<TResult> promise, TCallbackFunc callback, NWilson::TTraceId traceId)
        : TBase(request, promise, callback, std::move(traceId)) {}

    void Bootstrap(const TActorContext& ctx) {
        TActorId txproxy = MakeTxProxyID();
        ctx.Send(txproxy, this->Request.Release(), 0, 0, std::move(this->TraceId));

        this->Become(&TProxyRequestHandler::AwaitState);
    }

    using TBase::Handle;
    using TBase::HandleResponse;

    STFUNC(AwaitState) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TResponse, HandleResponse);
            HFunc(TEvTabletPipe::TEvClientConnected, Handle);
            HFunc(TEvTabletPipe::TEvClientDestroyed, Handle);

        default:
            TBase::HandleUnexpectedEvent("TProxyRequestHandler", ev->GetTypeRewrite());
        }
    }
};

template<typename TRequest, typename TResponse, typename TResult>
class TKqpRequestHandler: public TRequestHandlerBase<
    TKqpRequestHandler<TRequest, TResponse, TResult>,
    TRequest,
    TResponse,
    TResult>
{
public:
    using TBase = typename TKqpRequestHandler::TBase;
    using TCallbackFunc = typename TBase::TCallbackFunc;

    TKqpRequestHandler(TRequest* request, TPromise<TResult> promise, TCallbackFunc callback, NWilson::TTraceId traceId)
        : TBase(request, promise, callback, std::move(traceId)) {}

    void Bootstrap(const TActorContext& ctx) {
        TActorId kqpProxy = MakeKqpProxyID(ctx.SelfID.NodeId());
        ctx.Send(kqpProxy, this->Request.Release(), 0, 0, std::move(this->TraceId));
        this->Become(&TKqpRequestHandler::AwaitState);
    }

    using TBase::Handle;
    using TBase::HandleResponse;

    STFUNC(AwaitState) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TResponse, HandleResponse);

        default:
            TBase::HandleUnexpectedEvent("TKqpRequestHandler", ev->GetTypeRewrite());
        }
    }
};

class TKqpScanQueryRequestHandler : public TRequestHandlerBase<
    TKqpScanQueryRequestHandler,
    NKqp::TEvKqp::TEvQueryRequest,
    NKqp::TEvKqp::TEvQueryResponse,
    IKqpGateway::TQueryResult>
{
public:
    const ui32 ResultSetBytesLimit = 48 * 1024 * 1024; // 48 MB

    using TRequest = NKqp::TEvKqp::TEvQueryRequest;
    using TResponse = NKqp::TEvKqp::TEvQueryResponse;
    using TResult = IKqpGateway::TQueryResult;

    using TBase = TKqpScanQueryRequestHandler::TBase;

    TKqpScanQueryRequestHandler(TRequest* request, ui64 rowsLimit, TPromise<TResult> promise, TCallbackFunc callback, NWilson::TTraceId traceId)
        : TBase(request, promise, callback, std::move(traceId))
        , RowsLimit(rowsLimit) {}

    void Bootstrap(const TActorContext& ctx) {
        ActorIdToProto(SelfId(), this->Request->Record.MutableRequestActorId());

        TActorId kqpProxy = MakeKqpProxyID(ctx.SelfID.NodeId());
        ctx.Send(kqpProxy, this->Request.Release(), 0, 0, std::move(this->TraceId));

        this->Become(&TKqpScanQueryRequestHandler::AwaitState);
    }

    void Handle(NKqp::TEvKqpExecuter::TEvStreamData::TPtr& ev, const TActorContext& ctx) {
        ExecuterActorId = ev->Sender;
        auto& record = ev->Get()->Record;

        if (!HasMeta) {
            for (auto& column : record.GetResultSet().columns()) {
                ResultSet.add_columns()->CopyFrom(column);
            }

            HasMeta = true;
        }

        bool truncated = false;
        for (auto& row : record.GetResultSet().rows()) {
            truncated = truncated || (RowsLimit && (ui64)ResultSet.rows_size() >= RowsLimit);
            truncated = truncated || (ResultSet.ByteSizeLong() >= ResultSetBytesLimit);
            if (truncated) {
                break;
            }

            ResultSet.add_rows()->CopyFrom(row);
        }

        if (truncated) {
            ResultSet.set_truncated(true);
        }

        auto resp = MakeHolder<NKqp::TEvKqpExecuter::TEvStreamDataAck>(ev->Get()->Record.GetSeqNo(), ev->Get()->Record.GetChannelId());
        resp->Record.SetEnough(truncated);
        resp->Record.SetFreeSpace(ResultSetBytesLimit);
        ctx.Send(ev->Sender, resp.Release());
    }

    void Handle(NKqp::TEvKqp::TEvAbortExecution::TPtr& ev, const TActorContext& ctx) {
        const TString msg = ev->Get()->GetIssues().ToOneLineString();
        YDB_LOG_DEBUG_CTX(ctx, "Received abort execution event for scan",
            {"selfId", SelfId()},
            {"query", msg});

        TBase::HandleError(msg, ctx);
    }

    using TBase::HandleResponse;

    void HandleResponse(typename TResponse::TPtr &ev, const TActorContext &ctx) {
        auto& response = *ev->Get()->Record.MutableResponse();

        response.AddYdbResults()->CopyFrom(ResultSet);
        TBase::HandleResponse(ev, ctx);
    }

    STFUNC(AwaitState) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NKqp::TEvKqp::TEvAbortExecution, Handle);
            HFunc(NKqp::TEvKqpExecuter::TEvStreamData, Handle);
            HFunc(TResponse, HandleResponse);

        default:
            TBase::HandleUnexpectedEvent("TKqpScanQueryRequestHandler", ev->GetTypeRewrite());
        }
    }

private:
    ui64 RowsLimit = 0;
    TActorId ExecuterActorId;
    bool HasMeta = false;
    Ydb::ResultSet ResultSet;
};

// Handles data query request for StreamExecuteYqlScript
template<typename TRequest, typename TResponse, typename TResult>
class TKqpStreamRequestHandler : public TRequestHandlerBase<
    TKqpStreamRequestHandler<TRequest, TResponse, TResult>,
    TRequest,
    TResponse,
    TResult>
{
public:
    using TBase = typename TKqpStreamRequestHandler::TBase;
    using TCallbackFunc = typename TBase::TCallbackFunc;

    TKqpStreamRequestHandler(TRequest* request, const TActorId& target, TPromise<TResult> promise,
            TCallbackFunc callback, NWilson::TTraceId traceId)
        : TBase(request, promise, callback, std::move(traceId))
        , TargetActorId(target) {}

    void Bootstrap(const TActorContext& ctx) {
        TActorId kqpProxy = MakeKqpProxyID(ctx.SelfID.NodeId());
        ctx.Send(kqpProxy, this->Request.Release(), 0, 0, std::move(this->TraceId));

        this->Become(&TKqpStreamRequestHandler::AwaitState);
    }

    using TBase::Promise;
    using TBase::Callback;

    virtual void HandleResponse(typename TResponse::TPtr &ev, const TActorContext &ctx) {
        auto& record = ev->Get()->Record;
        if (record.GetYdbStatus() == Ydb::StatusIds::SUCCESS) {
            if (record.MutableResponse()->GetYdbResults().size()) {
                // Send result sets to RPC actor TStreamExecuteYqlScriptRPC
                auto evStreamPart = MakeHolder<NKqp::TEvKqp::TEvDataQueryStreamPart>();
                ActorIdToProto(this->SelfId(), evStreamPart->Record.MutableGatewayActorId());

                for (int i = 0; i < record.MutableResponse()->MutableYdbResults()->size(); ++i) {
                    // Workaround to avoid errors on Pull execution stage which would expect some results
                    evStreamPart->Record.AddResults();
                }

                evStreamPart->Record.MutableResults()->Swap(record.MutableResponse()->MutableYdbResults());
                this->Send(TargetActorId, evStreamPart.Release());
                // Save response without data to send it later
                ResponseHandle = ev.Release();
            } else {
                // Response has no result sets. Forward to main pipeline
                Callback(std::move(Promise), std::move(*ev->Get()));
                this->Die(ctx);
            }
        } else {
            // Forward error to main pipeline
            Callback(std::move(Promise), std::move(*ev->Get()));
            this->Die(ctx);
        }
    }

    void Handle(NKqp::TEvKqp::TEvDataQueryStreamPartAck::TPtr& ev, const TActorContext& ctx) {
        Y_UNUSED(ev);
        Callback(std::move(Promise), std::move(*ResponseHandle->Get()));
        this->Die(ctx);
    }

    void Handle(NKqp::TEvKqp::TEvAbortExecution::TPtr& ev, const TActorContext& ctx) {
        const TString msg = ev->Get()->GetIssues().ToOneLineString();
        YDB_LOG_DEBUG_CTX(ctx, "Received abort execution event for data query",
            {"selfId", this->SelfId()},
            {"query", msg});

        TBase::HandleError(msg, ctx);
    }

    using TBase::Handle;
    using TBase::HandleResponse;

    STFUNC(AwaitState) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TResponse, HandleResponse);
            HFunc(NKqp::TEvKqp::TEvDataQueryStreamPartAck, Handle);
            HFunc(NKqp::TEvKqp::TEvAbortExecution, Handle);

        default:
            TBase::HandleUnexpectedEvent("TKqpStreamRequestHandler", ev->GetTypeRewrite());
        }
    }

private:
    TActorId TargetActorId;
    typename TResponse::TPtr ResponseHandle;
};

// Handles scan query and generic query request for StreamExecuteYqlScript
class TKqpForwardStreamRequestHandler : public TRequestHandlerBase<
    TKqpForwardStreamRequestHandler,
    NKqp::TEvKqp::TEvQueryRequest,
    NKqp::TEvKqp::TEvQueryResponse,
    IKqpGateway::TQueryResult>
{
public:
    using TRequest = NKqp::TEvKqp::TEvQueryRequest;
    using TResponse = NKqp::TEvKqp::TEvQueryResponse;
    using TResult = IKqpGateway::TQueryResult;

    using TBase = TKqpForwardStreamRequestHandler::TBase;

    TKqpForwardStreamRequestHandler(TRequest* request, const TActorId& target, TPromise<TResult> promise,
            TCallbackFunc callback, NWilson::TTraceId traceId)
        : TBase(request, promise, callback, std::move(traceId))
        , TargetActorId(target) {}

    void Bootstrap(const TActorContext& ctx) {
        ActorIdToProto(SelfId(), this->Request->Record.MutableRequestActorId());

        TActorId kqpProxy = MakeKqpProxyID(ctx.SelfID.NodeId());
        ctx.Send(kqpProxy, this->Request.Release(), 0, 0, std::move(this->TraceId));

        this->Become(&TKqpForwardStreamRequestHandler::AwaitState);
    }

    void Handle(NKqp::TEvKqpExecuter::TEvStreamData::TPtr& ev, const TActorContext& ctx) {
        Y_UNUSED(ctx);
        ExecuterActorId = ev->Sender;
        TlsActivationContext->Send(ev->Forward(TargetActorId));
    }

    void Handle(NKqp::TEvKqpExecuter::TEvStreamDataAck::TPtr& ev, const TActorContext& ctx) {
        Y_UNUSED(ctx);
        TlsActivationContext->Send(ev->Forward(ExecuterActorId));
    }

    void Handle(NKqp::TEvKqp::TEvAbortExecution::TPtr& ev, const TActorContext& ctx) {
        const TString msg = ev->Get()->GetIssues().ToOneLineString();
        YDB_LOG_DEBUG_CTX(ctx, "Received abort execution event",
            {"selfId", SelfId()},
            {"query", msg});

        TBase::HandleError(msg, ctx);
    }

    using TBase::HandleResponse;

    void HandleResponse(typename TResponse::TPtr &ev, const TActorContext &ctx) {
        auto& response = *ev->Get()->Record.MutableResponse();

        Ydb::ResultSet resultSet;
        response.AddYdbResults()->CopyFrom(resultSet);
        TBase::HandleResponse(ev, ctx);
    }

    STFUNC(AwaitState) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NKqp::TEvKqp::TEvAbortExecution, Handle);
            HFunc(NKqp::TEvKqpExecuter::TEvStreamData, Handle);
            HFunc(TResponse, HandleResponse);

        default:
            TBase::HandleUnexpectedEvent("TKqpForwardStreamRequestHandler", ev->GetTypeRewrite());
        }
    }

private:
    TActorId ExecuterActorId;
    TActorId TargetActorId;
};

class TKqpGenericQueryRequestHandler: public TRequestHandlerBase<
    TKqpGenericQueryRequestHandler,
    TEvKqp::TEvQueryRequest,
    TEvKqp::TEvQueryResponse,
    IKqpGateway::TQueryResult>
{
    struct TResultSetDescription {
        Ydb::ResultSet ResultSet;
        ui64 RowCount = 0;
        ui64 ByteCount = 0;
        bool Initialized = false;
    };

public:
    using TRequest = TEvKqp::TEvQueryRequest;
    using TResponse = TEvKqp::TEvQueryResponse;
    using TResult = IKqpGateway::TQueryResult;

    using TBase = TKqpGenericQueryRequestHandler::TBase;
    using TCallbackFunc = TBase::TCallbackFunc;

    TKqpGenericQueryRequestHandler(TRequest* request, ui64 rowsLimit, ui64 sizeLimit, TPromise<TResult> promise, TCallbackFunc callback, NWilson::TTraceId traceId)
        : TBase(request, promise, callback, std::move(traceId))
        , RowsLimit(rowsLimit)
        , SizeLimit(sizeLimit)
    {}

    void Bootstrap() {
        ActorIdToProto(SelfId(), Request->Record.MutableRequestActorId());
        Send(MakeKqpProxyID(SelfId().NodeId()), Request.Release(), 0, 0, std::move(TraceId));
        Become(&TKqpGenericQueryRequestHandler::AwaitState);
    }

    void Handle(TEvKqpExecuter::TEvStreamData::TPtr& ev) {
        auto& record = ev->Get()->Record;

        const ui32 resultSetId = record.GetQueryResultIndex();
        if (resultSetId >= ResultSets.size()) {
            ResultSets.resize(resultSetId + 1);
        }

        if (!ResultSets[resultSetId].Initialized) {
            ResultSets[resultSetId].Initialized = true;
            for (auto& column : *record.MutableResultSet()->mutable_columns()) {
                ResultSets[resultSetId].ResultSet.add_columns()->CopyFrom(std::move(column));
            }
        }

        if (!ResultSets[resultSetId].ResultSet.truncated()) {
            for (auto& row : *record.MutableResultSet()->mutable_rows()) {
                if (RowsLimit && ResultSets[resultSetId].RowCount + 1 > RowsLimit) {
                    ResultSets[resultSetId].ResultSet.set_truncated(true);
                    break;
                }

                auto serializedSize = row.ByteSizeLong();
                if (SizeLimit && ResultSets[resultSetId].ByteCount + serializedSize > SizeLimit) {
                    ResultSets[resultSetId].ResultSet.set_truncated(true);
                    break;
                }

                ResultSets[resultSetId].RowCount++;
                ResultSets[resultSetId].ByteCount += serializedSize;
                *ResultSets[resultSetId].ResultSet.add_rows() = std::move(row);
            }
        }

        auto response = MakeHolder<NKqp::TEvKqpExecuter::TEvStreamDataAck>(ev->Get()->Record.GetSeqNo(), ev->Get()->Record.GetChannelId());
        response->Record.SetFreeSpace(SizeLimit && SizeLimit < std::numeric_limits<i64>::max() ? SizeLimit : std::numeric_limits<i64>::max());
        Send(ev->Sender, response.Release());
    }

    using TBase::HandleResponse;

    void HandleResponse(TResponse::TPtr &ev, const TActorContext &ctx) {
        auto& response = *ev->Get()->Record.MutableResponse();

        for (auto& resultSet : ResultSets) {
            response.AddYdbResults()->Swap(&resultSet.ResultSet);
        }

        TBase::HandleResponse(ev, ctx);
    }

    STFUNC(AwaitState) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvKqpExecuter::TEvStreamData, Handle);
            HFunc(TEvKqp::TEvQueryResponse, HandleResponse);

        default:
            TBase::HandleUnexpectedEvent("TKqpGenericQueryRequestHandler", ev->GetTypeRewrite());
        }
    }

private:
    std::vector<TResultSetDescription> ResultSets;
    const ui64 RowsLimit;
    const ui64 SizeLimit;
};

class TKqpSchemeExecuterRequestHandler: public TActorBootstrapped<TKqpSchemeExecuterRequestHandler> {
public:
    using TResult = IKqpGateway::TGenericResult;

    TKqpSchemeExecuterRequestHandler(TKqpPhyTxHolder::TConstPtr phyTx, NKikimrKqp::EQueryType queryType, const TMaybe<TString>& requestType, const TString& database,
        const TString& databaseId, TIntrusiveConstPtr<NACLib::TUserToken> userToken, TString clientAddress, TPromise<TResult> promise, NWilson::TTraceId traceId)
        : PhyTx(std::move(phyTx))
        , QueryType(queryType)
        , Database(database)
        , DatabaseId(databaseId)
        , UserToken(std::move(userToken))
        , ClientAddress(std::move(clientAddress))
        , Promise(promise)
        , RequestType(requestType)
        , TraceId(std::move(traceId))
    {}

    void Bootstrap() {
        auto ctx = MakeIntrusive<TUserRequestContext>();
        ctx->DatabaseId = DatabaseId;
        IActor* actor = CreateKqpSchemeExecuter(PhyTx, QueryType, nullptr, SelfId(), RequestType, Database, UserToken, ClientAddress, false /* temporary */, false /* createTmpDir */, false /* isCreateTableAs */, TString() /* tempDirName */, ctx,
            false, nullptr, TActorId(), std::move(TraceId));
        Register(actor);
        Become(&TThis::WaitState);
    }

    STATEFN(WaitState) {
        switch(ev->GetTypeRewrite()) {
            hFunc(TEvKqpExecuter::TEvTxResponse, Handle);
        }
    }

    void Handle(TEvKqpExecuter::TEvTxResponse::TPtr& ev) {
        auto* response = ev->Get()->Record.MutableResponse();

        TResult result;
        if (response->GetStatus() == Ydb::StatusIds::SUCCESS) {
            result.SetSuccess();
        } else {
            for (auto& issue : response->GetIssues()) {
                result.AddIssue(NYql::IssueFromMessage(issue));
            }
        }

        Promise.SetValue(result);
        this->PassAway();
    }

private:
    TKqpPhyTxHolder::TConstPtr PhyTx;
    const NKikimrKqp::EQueryType QueryType;
    const TString Database;
    const TString DatabaseId;
    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    const TString ClientAddress;
    TPromise<TResult> Promise;
    const TMaybe<TString> RequestType;
    NWilson::TTraceId TraceId;
};

class TKqpExecLiteralRequestHandler: public TActorBootstrapped<TKqpExecLiteralRequestHandler> {
public:
    using TResult = IKqpGateway::TExecPhysicalResult;

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::KQP_EXEC_PHYSICAL_REQUEST_HANDLER;
    }

    TKqpExecLiteralRequestHandler(IKqpGateway::TExecPhysicalRequest&& request,
        TKqpRequestCounters::TPtr counters, TPromise<TResult> promise, TQueryData::TPtr params, ui32 txIndex)
        : Request(std::move(request))
        , TxIndex(txIndex)
        , Parameters(params)
        , Counters(counters)
        , Promise(promise)
    {}

    void Bootstrap() {
        auto result = ::NKikimr::NKqp::ExecuteLiteral(std::move(Request), Counters, SelfId(), MakeIntrusive<TUserRequestContext>());
        ProcessPureExecution(result);
        Become(&TThis::DieState);
        Send(SelfId(), new TEvents::TEvPoisonPill());
    }

private:

    STATEFN(DieState) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        }
    }

    void ProcessPureExecution(std::unique_ptr<TEvKqpExecuter::TEvTxResponse>& ev) {
        TResult result;
        FillPhysicalResult(ev, result, Parameters, TxIndex);
        Promise.SetValue(std::move(result));
        this->PassAway();
    }

private:
    IKqpGateway::TExecPhysicalRequest Request;
    const ui32 TxIndex;
    TQueryData::TPtr Parameters;
    TKqpRequestCounters::TPtr Counters;
    TPromise<TResult> Promise;
};

template<typename TResult>
TFuture<TResult> InvalidCluster(const TString& cluster) {
    return MakeFuture(ResultFromError<TResult>("Invalid cluster: " + cluster));
}

void KqpResponseToQueryResult(const NKikimrKqp::TEvQueryResponse& response, IKqpGateway::TQueryResult& queryResult) {
    auto& queryResponse = response.GetResponse();

    if (response.GetYdbStatus() == Ydb::StatusIds::SUCCESS) {
        queryResult.SetSuccess();
    }

    for (auto& issue : queryResponse.GetQueryIssues()) {
        queryResult.AddIssue(NYql::IssueFromMessage(issue));
    }

    for (auto& result : queryResponse.GetYdbResults()) {
        auto arenaResult = queryResult.ProtobufArenaPtr->Allocate<Ydb::ResultSet>();
        arenaResult->CopyFrom(result);
        queryResult.Results.push_back(arenaResult);
    }

    queryResult.QueryAst = queryResponse.GetQueryAst();
    queryResult.QueryPlan = queryResponse.GetQueryPlan();
    queryResult.QueryStats = queryResponse.GetQueryStats();
}

namespace {
    struct TSendRoleWrapper : public TThrRefBase {
        using TMethod = std::function<void(TString&&, NYql::TAlterGroupSettings::EAction, std::vector<TString>&&)>;
        TMethod SendNextRole;
    };

    struct TModifyPermissionsWrapper : public TThrRefBase {
        using TMethod = std::function<void(NYql::TModifyPermissionsSettings::EAction action, THashSet<TString>&& permissions, THashSet<TString>&& roles, TVector<TString>&& paths)>;
        TMethod ModifyPermissionsForPaths;
    };
}

class TKikimrIcGateway : public IKqpGateway {
public:
    TKikimrIcGateway(const TString& cluster, NKikimrKqp::EQueryType queryType, const TString& database, const TString& databaseId, std::shared_ptr<IKqpTableMetadataLoader>&& metadataLoader,
        TActorSystem* actorSystem, ui32 nodeId, TKqpRequestCounters::TPtr counters, const NKikimrConfig::TQueryServiceConfig& queryServiceConfig, NWilson::TTraceId traceId,
        std::function<NWilson::TTraceId()> traceParentProvider)
        : Cluster(cluster)
        , QueryType(queryType)
        , Database(database)
        , DatabaseId(databaseId)
        , ActorSystem(actorSystem)
        , NodeId(nodeId)
        , Counters(counters)
        , MetadataLoader(std::move(metadataLoader))
        , QueryServiceConfig(queryServiceConfig)
        , WilsonTraceId(std::move(traceId))
        , TraceParentProvider(std::move(traceParentProvider)) {}

    bool HasCluster(const TString& cluster) override {
        return cluster == Cluster;
    }

    TVector<TString> GetClusters() override {
        return {Cluster};
    }

    TString GetDefaultCluster() override {
        return Cluster;
    }

    TString GetDatabase() override {
        return Database;
    }

    TString GetDatabaseId() override {
        return DatabaseId;
    }

    TMaybe<TString> GetSetting(const TString& cluster, const TString& name) override {
        Y_UNUSED(cluster);
        Y_UNUSED(name);
        return {};
    }

    void SetToken(const TString& cluster, const TIntrusiveConstPtr<NACLib::TUserToken>& token) override {
        YQL_ENSURE(cluster == Cluster);
        UserToken = token;
    }

    void SetClientAddress(const TString& clientAddress) override {
        ClientAddress = clientAddress;
    }

    TVector<NKikimrKqp::TKqpTableMetadataProto> GetCollectedSchemeData() override {
        return MetadataLoader->GetCollectedSchemeData();
    }

    TString GetTokenCompat() const {
        return UserToken ? UserToken->GetSerializedToken() : TString();
    }

    TFuture<TListPathResult> ListPath(const TString& cluster, const TString &path) override {
        using TRequest = TEvTxUserProxy::TEvNavigate;

        try {
            if (!CheckCluster(cluster)) {
                return InvalidCluster<TListPathResult>(cluster);
            }

            auto ev = MakeHolder<TRequest>();
            ev->Record.SetDatabaseName(Database);
            if (UserToken) {
                ev->Record.SetUserToken(UserToken->GetSerializedToken());
            }
            auto& describePath = *ev->Record.MutableDescribePath();
            describePath.SetPath(CanonizePath(path));

            return SendProxyRequest<TRequest, TDescribeSchemeResponse, TListPathResult>(ev.Release(),
                [path] (TPromise<TListPathResult> promise, TDescribeSchemeResponse&& response) {
                    try {
                        promise.SetValue(GetListPathResult(
                            response.GetRecord().GetPathDescription(), path));
                    }
                    catch (yexception& e) {
                        promise.SetValue(ResultFromException<TListPathResult>(e));
                    }
                });
        }
        catch (yexception& e) {
            return MakeFuture(ResultFromException<TListPathResult>(e));
        }
    }

    static ui64 GetExpectedVersion(const std::pair<TIndexId, TString>& pathId) {
        return pathId.first.SchemaVersion;
    }

    static ui64 GetExpectedVersion(const TString&) {
        return 0;
    }

    TFuture<TTableMetadataResult> LoadTableMetadata(const TString& cluster, const TString& table,
        TLoadTableMetadataSettings settings) override {
        try {
            if (!settings.WithExternalDatasources_ && !CheckCluster(cluster)) {
                return InvalidCluster<TTableMetadataResult>(cluster);
            }

            return MetadataLoader->LoadTableMetadata(cluster, table, settings, Database, UserToken);
        } catch (yexception& e) {
            return MakeFuture(ResultFromException<TTableMetadataResult>(e));
        }
    }

    TFuture<TKqpTableProfilesResult> GetTableProfiles() override {
        using TConfigRequest = NConsole::TEvConfigsDispatcher::TEvGetConfigRequest;
        using TConfigResponse = NConsole::TEvConfigsDispatcher::TEvGetConfigResponse;

        ui32 configKind = (ui32)NKikimrConsole::TConfigItem::TableProfilesConfigItem;
        auto ev = MakeHolder<TConfigRequest>(configKind);

        auto profilesPromise = NewPromise<TKqpTableProfilesResult>();

        auto configsDispatcherId = NConsole::MakeConfigsDispatcherID(NodeId);
        auto configFuture = SendActorRequest<TConfigRequest, TConfigResponse, TAppConfigResult>(
            configsDispatcherId,
            ev.Release(),
            [](TPromise<TAppConfigResult> promise, TConfigResponse&& response) mutable {
                TAppConfigResult result;
                result.SetSuccess();
                result.Config = response.Config;
                promise.SetValue(result);
            });

        configFuture.Subscribe([profilesPromise](const TFuture<TAppConfigResult>& future) mutable {
            auto configResult = future.GetValue();
            if (!configResult.Success()) {
                profilesPromise.SetValue(ResultFromIssues<TKqpTableProfilesResult>(configResult.Status(),
                    configResult.Issues()));
                return;
            }

            TKqpTableProfilesResult result;
            result.SetSuccess();
            result.Profiles.Load(configResult.Config->GetTableProfilesConfig());

            profilesPromise.SetValue(std::move(result));
        });

        return profilesPromise.GetFuture();
    }

    TFuture<TGenericResult> CreateTable(NYql::TKikimrTableMetadataPtr metadata, bool createDir, bool existingOk, bool replaceIfExists) override {
        Y_UNUSED(metadata);
        Y_UNUSED(createDir);
        Y_UNUSED(existingOk);
        Y_UNUSED(replaceIfExists);
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> ModifyScheme(NKikimrSchemeOp::TModifyScheme&& modifyScheme) override {
        using TRequest = TEvTxUserProxy::TEvProposeTransaction;

        auto ev = MakeHolder<TRequest>();
        ev->Record.SetDatabaseName(Database);
        if (UserToken) {
            ev->Record.SetUserToken(UserToken->GetSerializedToken());
        }
        ev->Record.MutableTransaction()->MutableModifyScheme()->Swap(&modifyScheme);

        auto tablePromise = NewPromise<TGenericResult>();
        SendSchemeRequest(ev.Release()).Apply(
            [tablePromise](const TFuture<TGenericResult>& future) mutable {
                tablePromise.SetValue(future.GetValue());
            });

        return tablePromise.GetFuture();
    }

    TFuture<TGenericResult> AlterDatabase(const TString& cluster, const NYql::TAlterDatabaseSettings& settings) override {
        if (cluster != Cluster) {
            return InvalidCluster<TGenericResult>(cluster);
        }
        if (!settings.DataReadOnly.has_value()) {
            return NotImplemented<TGenericResult>();
        }
        if (NYql::TIssue issue; !NSchemeHelpers::Validate(settings, issue)) {
            TGenericResult result;
            result.SetStatus(NYql::TIssuesIds::KIKIMR_BAD_REQUEST);
            result.AddIssue(issue);
            return MakeFuture(result);
        }
        auto promise = NewPromise<TGenericResult>();
        RegisterActor(CreateDatabaseReadOnlyActor(Database, settings.DatabasePath, *settings.DataReadOnly,
            GetTokenCompat(), promise));
        return promise.GetFuture();
    }

    TFuture<TGenericResult> TruncateTable(const TString&, const NYql::TTruncateTableSettings&) override {
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> CreateColumnTable(NYql::TKikimrTableMetadataPtr metadata,
            bool createDir, bool existingOk) override {
        Y_UNUSED(metadata);
        Y_UNUSED(createDir);
        Y_UNUSED(existingOk);
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> AlterTable(const TString&, NKikimrKqp::TKqpAlterTableRequest&&, const TMaybe<TString>&, ui64, NKikimrIndexBuilder::TIndexBuildSettings&&) override
    {
        try {
            YQL_ENSURE(false, "gateway doesn't implement alter");
        } catch (yexception& e) {
            return MakeFuture(ResultFromException<TGenericResult>(e));
        }
    }

    TFuture<TGenericResult> RenameTable(const TString& src, const TString& dst, const TString& cluster) override {
        using TRequest = TEvTxUserProxy::TEvProposeTransaction;

        try {
            if (!CheckCluster(cluster)) {
                return InvalidCluster<TGenericResult>(cluster);
            }

            auto ev = MakeHolder<TRequest>();
            ev->Record.SetDatabaseName(Database);
            if (UserToken) {
                ev->Record.SetUserToken(UserToken->GetSerializedToken());
            }
            auto& schemeTx = *ev->Record.MutableTransaction()->MutableModifyScheme();
            schemeTx.SetOperationType(NKikimrSchemeOp::ESchemeOpMoveTable);
            auto& op = *schemeTx.MutableMoveTable();
            op.SetSrcPath(src);
            op.SetDstPath(dst);

            auto movePromise = NewPromise<TGenericResult>();

            SendSchemeRequest(ev.Release()).Apply(
                [movePromise](const TFuture<TGenericResult>& future) mutable {
                        movePromise.SetValue(future.GetValue());
                });

            return movePromise.GetFuture();

        }
        catch (yexception& e) {
            return MakeFuture(ResultFromException<TGenericResult>(e));
        }
    }

    TFuture<TGenericResult> DropTable(const TString& cluster, const NYql::TDropTableSettings& settings) override {
        try {
            if (!CheckCluster(cluster)) {
                return InvalidCluster<TGenericResult>(cluster);
            }

            Ydb::Table::DropTableRequest dropTable;
            dropTable.set_path(settings.Table);

            // FIXME: should be defined in grpc_services/rpc_calls.h, but cause cyclic dependency
            using namespace NGRpcService;
            using TEvDropTableRequest = TGrpcRequestOperationCall<Ydb::Table::DropTableRequest,
                Ydb::Table::DropTableResponse>;

            return SendLocalRpcRequestNoResult<TEvDropTableRequest>(std::move(dropTable), Database, GetTokenCompat());
        }
        catch (yexception& e) {
            return MakeFuture(ResultFromException<TGenericResult>(e));
        }
    }

    TFuture<TGenericResult> CreateSequence(const TString& cluster,
            const NYql::TCreateSequenceSettings& settings, bool existingOk) override {
        Y_UNUSED(cluster);
        Y_UNUSED(settings);
        Y_UNUSED(existingOk);
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> DropSequence(const TString& cluster,
            const NYql::TDropSequenceSettings& settings, bool missingOk) override {
        Y_UNUSED(cluster);
        Y_UNUSED(settings);
        Y_UNUSED(missingOk);
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> AlterSequence(const TString& cluster,
            const NYql::TAlterSequenceSettings& settings, bool missingOk) override {
        Y_UNUSED(cluster);
        Y_UNUSED(settings);
        Y_UNUSED(missingOk);
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> CreateTopic(const TString& cluster, Ydb::Topic::CreateTopicRequest&& request, bool existingOk) override {
        if (existingOk) {
            return MakeFuture(ResultFromError<TGenericResult>("IF NOT EXISTS statement is not supported for CREATE TOPIC in yql script"));
        }

        try {
            if (!CheckCluster(cluster)) {
                return InvalidCluster<TGenericResult>(cluster);
            }

            using namespace NGRpcService;
            return SendLocalRpcRequestNoResult<TEvRpcCreateTopicRequest>(std::move(request), Database, GetTokenCompat());
        }
        catch (yexception& e) {
            return MakeFuture(ResultFromException<TGenericResult>(e));
        }
        Y_UNUSED(existingOk);
    }

    TFuture<NKikimr::NPQ::NSchema::TSchemaResponse> CreateTopicPrepared(NYql::TCreateTopicSettings&& settings) override {
        auto schemaTxPromise = NewPromise<NPQ::NSchema::TSchemaResponse>();
        auto schemaTxFuture = schemaTxPromise.GetFuture();

        IActor* requestHandler = NPQ::NSchema::CreateCreateTopicActor(std::move(schemaTxPromise), {
            .Database = Database,
            .Request = std::move(settings.Request),
            .UserToken = GetTokenCompat().empty() ? nullptr : UserToken,
            .IfNotExists = settings.ExistingOk,
            .PrepareOnly = true
        });
        RegisterActor(requestHandler);
        return schemaTxFuture;
    }

    TFuture<NKikimr::NPQ::NSchema::TSchemaResponse> AlterTopicPrepared(NYql::TAlterTopicSettings&& settings) override {
        auto schemaTxPromise = NewPromise<NPQ::NSchema::TSchemaResponse>();
        auto schemaTxFuture = schemaTxPromise.GetFuture();

        IActor* requestHandler = NPQ::NSchema::CreateAlterTopicActor(std::move(schemaTxPromise), {
            .Database = Database,
            .Request = std::move(settings.Request),
            .UserToken = GetTokenCompat().empty() ? nullptr : UserToken,
            .IfExists = settings.MissingOk,
            .PrepareOnly = true
        });
        RegisterActor(requestHandler);
        return schemaTxFuture;
    }

    TFuture<TGenericResult> AlterTopic(const TString& cluster, Ydb::Topic::AlterTopicRequest&& request, bool missingOk) override {
        if (missingOk) {
            return MakeFuture(ResultFromError<TGenericResult>("IF EXISTS statement is not supported for ALTER TOPIC in yql script"));
        }

        try {
            if (!CheckCluster(cluster)) {
                return InvalidCluster<TGenericResult>(cluster);
            }

            using namespace NGRpcService;
            return SendLocalRpcRequestNoResult<TEvRpcAlterTopicRequest>(std::move(request), Database, GetTokenCompat());
        }
        catch (yexception& e) {
            return MakeFuture(ResultFromException<TGenericResult>(e));
        }
    }

    TFuture<TGenericResult> DropTopic(const TString& cluster, const TString& topic, bool missingOk) override {
        if (missingOk) {
            return MakeFuture(ResultFromError<TGenericResult>("IF EXISTS statement is not supported for DROP TOPIC in yql script"));
        }

        try {
            if (!CheckCluster(cluster)) {
                return InvalidCluster<TGenericResult>(cluster);
            }

            Ydb::Topic::DropTopicRequest dropTopic;
            dropTopic.set_path(topic);

            using namespace NGRpcService;
            return SendLocalRpcRequestNoResult<TEvRpcDropTopicRequest>(std::move(dropTopic), Database, GetTokenCompat());
        }
        catch (yexception& e) {
            return MakeFuture(ResultFromException<TGenericResult>(e));
        }

    }

    TFuture<TGenericResult> CreateReplication(const TString&, const NYql::TCreateReplicationSettings&) override {
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> AlterReplication(const TString&, const NYql::TAlterReplicationSettings&) override {
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> DropReplication(const TString&, const NYql::TDropReplicationSettings&) override {
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> CreateTransfer(const TString&, const NYql::TCreateTransferSettings&) override {
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> AlterTransfer(const TString&, const NYql::TAlterTransferSettings&) override {
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> DropTransfer(const TString&, const NYql::TDropTransferSettings&) override {
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> AlterColumnTable(const TString& cluster, NKikimrKqp::TKqpAlterTableRequest&& req) override {
        Y_UNUSED(cluster);
        Y_UNUSED(req);
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> CreateTableStore(const TString& cluster,
                                             const NYql::TCreateTableStoreSettings& settings,
                                             bool existingOk) override {
        Y_UNUSED(cluster);
        Y_UNUSED(settings);
        Y_UNUSED(existingOk);
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> AlterTableStore(const TString& cluster,
                                            const NYql::TAlterTableStoreSettings& settings) override {
        Y_UNUSED(cluster);
        Y_UNUSED(settings);
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> DropTableStore(const TString& cluster,
                                           const NYql::TDropTableStoreSettings& settings, bool missingOk) override {
        Y_UNUSED(cluster);
        Y_UNUSED(settings);
        Y_UNUSED(missingOk);
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> CreateExternalTable(const TString& cluster,
                                                const NYql::TCreateExternalTableSettings& settings,
                                                bool createDir, bool existingOk, bool replaceIfExists) override {
        using TRequest = TEvTxUserProxy::TEvProposeTransaction;

        try {
            if (!CheckCluster(cluster)) {
                return InvalidCluster<TGenericResult>(cluster);
            }

            std::pair<TString, TString> pathPair;
            {
                TString error;
                if (!GetPathPair(settings.ExternalTable, pathPair, error, createDir)) {
                    return MakeFuture(ResultFromError<TGenericResult>(error));
                }
            }

            auto ev = MakeHolder<TRequest>();
            ev->Record.SetDatabaseName(Database);
            if (UserToken) {
                ev->Record.SetUserToken(UserToken->GetSerializedToken());
            }
            auto& schemeTx = *ev->Record.MutableTransaction()->MutableModifyScheme();
            schemeTx.SetWorkingDir(pathPair.first);
            schemeTx.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateExternalTable);
            schemeTx.SetFailedOnAlreadyExists(!existingOk);
            schemeTx.SetReplaceIfExists(replaceIfExists);

            NKikimrSchemeOp::TExternalTableDescription& externalTableDesc = *schemeTx.MutableCreateExternalTable();
            NSchemeHelpers::FillCreateExternalTableColumnDesc(externalTableDesc, pathPair.second, settings);
            return SendSchemeRequest(ev.Release(), true);
        }
        catch (yexception& e) {
            return MakeFuture(ResultFromException<TGenericResult>(e));
        }
    }

    TFuture<TGenericResult> AlterExternalTable(const TString& cluster,
                                               const NYql::TAlterExternalTableSettings& settings) override {
        Y_UNUSED(cluster, settings);
        return MakeErrorFuture<TGenericResult>(std::make_exception_ptr(yexception() << "The alter is not supported for the external table"));
    }

    TFuture<TGenericResult> DropExternalTable(const TString& cluster,
                                              const NYql::TDropExternalTableSettings& settings,
                                              bool missingOk) override {
        using TRequest = TEvTxUserProxy::TEvProposeTransaction;

        try {
            if (!CheckCluster(cluster)) {
                return InvalidCluster<TGenericResult>(cluster);
            }

            std::pair<TString, TString> pathPair;
            {
                TString error;
                if (!GetPathPair(settings.ExternalTable, pathPair, error, false)) {
                    return MakeFuture(ResultFromError<TGenericResult>(error));
                }
            }

            auto ev = MakeHolder<TRequest>();
            ev->Record.SetDatabaseName(Database);
            if (UserToken) {
                ev->Record.SetUserToken(UserToken->GetSerializedToken());
            }

            auto& schemeTx = *ev->Record.MutableTransaction()->MutableModifyScheme();
            schemeTx.SetWorkingDir(pathPair.first);
            schemeTx.SetOperationType(NKikimrSchemeOp::ESchemeOpDropExternalTable);
            schemeTx.SetSuccessOnNotExist(missingOk);

            NKikimrSchemeOp::TDrop& drop = *schemeTx.MutableDrop();
            drop.SetName(pathPair.second);
            return SendSchemeRequest(ev.Release());
        }
        catch (yexception& e) {
            return MakeFuture(ResultFromException<TGenericResult>(e));
        }
    }

    TFuture<TGenericResult> ModifyPermissions(const TString& cluster, const NYql::TModifyPermissionsSettings& settings) override {
        using TRequest = TEvTxUserProxy::TEvProposeTransaction;

        try {
            if (!CheckCluster(cluster)) {
                return InvalidCluster<TGenericResult>(cluster);
            }

            if (settings.Permissions.empty() && !settings.IsPermissionsClear) {
                return MakeFuture(ResultFromError<TGenericResult>("No permissions names for modify permissions"));
            }

            if (settings.Paths.empty()) {
                return MakeFuture(ResultFromError<TGenericResult>("No paths for modify permissions"));
            }

            if (settings.Roles.empty()) {
                return MakeFuture(ResultFromError<TGenericResult>("No roles for modify permissions"));
            }

            TVector<TPromise<TGenericResult>> promises;
            promises.reserve(settings.Paths.size());
            TVector<TFuture<TGenericResult>> futures;
            futures.reserve(settings.Paths.size());

            NACLib::TDiffACL acl;
            switch (settings.Action) {
                case NYql::TModifyPermissionsSettings::EAction::Grant: {
                    for (const auto& sid : settings.Roles) {
                        for (const auto& permission : settings.Permissions) {
                            TACLAttrs aclAttrs = ConvertYdbPermissionNameToACLAttrs(permission);
                            acl.AddAccess(NACLib::EAccessType::Allow, aclAttrs.AccessMask, sid, aclAttrs.InheritanceType);
                        }
                    }
                }
                break;
                case NYql::TModifyPermissionsSettings::EAction::Revoke: {
                    if (settings.IsPermissionsClear) {
                        for (const auto& sid : settings.Roles) {
                            acl.ClearAccessForSid(sid);
                        }
                    } else {
                        for (const auto& sid : settings.Roles) {
                            for (const auto& permission : settings.Permissions) {
                                RevokeYdbPermission(permission, sid, acl);
                            }
                        }
                    }
                }
                break;
                default: {
                    return MakeFuture(ResultFromError<TGenericResult>("Unknown permission action"));
                }
            }

            const auto serializedDiffAcl = acl.SerializeAsString();

            for (const auto& currentPath : settings.Paths) {
                promises.push_back(NewPromise<TGenericResult>());
                futures.push_back(promises.back().GetFuture());

                auto ev = MakeHolder<TRequest>();
                auto& record = ev->Record;
                record.SetDatabaseName(Database);
                if (UserToken) {
                    record.SetUserToken(UserToken->GetSerializedToken());
                }

                auto [dirname, basename] = NSchemeHelpers::SplitPathByDirAndBaseNames(currentPath);
                if (!IsStartWithSlash(currentPath)) {
                    dirname = JoinPath({Database, dirname});
                }

                NKikimrSchemeOp::TModifyScheme* modifyScheme = record.MutableTransaction()->MutableModifyScheme();
                modifyScheme->SetOperationType(NKikimrSchemeOp::ESchemeOpModifyACL);
                modifyScheme->SetWorkingDir(dirname);
                modifyScheme->MutableModifyACL()->SetName(basename);

                modifyScheme->MutableModifyACL()->SetDiffACL(serializedDiffAcl);
                SendSchemeRequest(ev.Release()).Apply([promise = promises.back(), path = currentPath](const TFuture<TGenericResult>& future) mutable {
                    auto result = future.GetValue();
                    if (!result.Success()) {
                        result.AddIssue(NYql::TIssue("Error for the path: " + path));
                    }
                    promise.SetValue(result);
                });
            }

            return WaitAll(futures).Apply([futures](const TFuture<void>& f){
                Y_UNUSED(f);
                TGenericResult result;
                result.SetSuccess();
                bool isSuccess = true;
                for (const auto& future : futures) {
                    TGenericResult receivedResult = future.GetValue();
                    if (!receivedResult.Success()) {
                        isSuccess = false;
                        result.AddIssues(receivedResult.Issues());
                    }
                }
                if (!isSuccess) {
                    result.SetStatus(TIssuesIds::DEFAULT_ERROR);
                }
                return result;
            });
        }
        catch (yexception& e) {
            return MakeFuture(ResultFromException<TGenericResult>(e));
        }
    }

    TFuture<TGenericResult> CreateBackupCollection(const TString&, const NYql::TCreateBackupCollectionSettings&) override {
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> AlterBackupCollection(const TString&, const NYql::TAlterBackupCollectionSettings&) override {
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> DropBackupCollection(const TString&, const NYql::TDropBackupCollectionSettings&) override {
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> Backup(const TString&, const NYql::TBackupSettings&) override {
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> BackupIncremental(const TString&, const NYql::TBackupSettings&) override {
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> Restore(const TString&, const NYql::TBackupSettings&) override {
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> CreateUser(const TString& cluster, const NYql::TCreateUserSettings& settings) override {
        using TRequest = TEvTxUserProxy::TEvProposeTransaction;

        try {
            if (!CheckCluster(cluster)) {
                return InvalidCluster<TGenericResult>(cluster);
            }

            TString database = NSchemeHelpers::SelectDatabaseForAlterLoginOperations(AppData(ActorSystem), Database);
            if (database.empty()) {
                return MakeFuture(ResultFromError<TGenericResult>("Couldn't get domain name"));
            }

            auto createUserPromise = NewPromise<TGenericResult>();

            auto ev = MakeHolder<TRequest>();
            ev->Record.SetDatabaseName(database);
            if (UserToken) {
                ev->Record.SetUserToken(UserToken->GetSerializedToken());
            }
            auto& schemeTx = *ev->Record.MutableTransaction()->MutableModifyScheme();
            schemeTx.SetWorkingDir(database);
            schemeTx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterLogin);
            auto& createUser = *schemeTx.MutableAlterLogin()->MutableCreateUser();

            createUser.SetUser(settings.UserName);
            createUser.SetPassword(settings.Password);
            createUser.SetHashedPassword(settings.HashedPassword);

            createUser.SetCanLogin(settings.CanLogin);

            SendSchemeRequest(ev.Release()).Apply(
                [createUserPromise](const TFuture<TGenericResult>& future) mutable {
                    createUserPromise.SetValue(future.GetValue());
                }
            );

            return createUserPromise.GetFuture();
        }
        catch (yexception& e) {
            return MakeFuture(ResultFromException<TGenericResult>(e));
        }
    }

    TFuture<TGenericResult> AlterUser(const TString& cluster, const NYql::TAlterUserSettings& settings) override {
        using TRequest = TEvTxUserProxy::TEvProposeTransaction;

        try {
            if (!CheckCluster(cluster)) {
                return InvalidCluster<TGenericResult>(cluster);
            }

            TString database = NSchemeHelpers::SelectDatabaseForAlterLoginOperations(AppData(ActorSystem), Database);
            if (database.empty()) {
                return MakeFuture(ResultFromError<TGenericResult>("Couldn't get domain name"));
            }

            auto alterUserPromise = NewPromise<TGenericResult>();

            auto ev = MakeHolder<TRequest>();
            ev->Record.SetDatabaseName(database);
            if (UserToken) {
                ev->Record.SetUserToken(UserToken->GetSerializedToken());
            }
            auto& schemeTx = *ev->Record.MutableTransaction()->MutableModifyScheme();
            schemeTx.SetWorkingDir(database);
            schemeTx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterLogin);
            auto& alterUser = *schemeTx.MutableAlterLogin()->MutableModifyUser();

            alterUser.SetUser(settings.UserName);

            if (settings.Password.has_value()) {
                alterUser.SetPassword(settings.Password.value());
            }

            if (settings.HashedPassword.has_value()) {
                alterUser.SetHashedPassword(settings.HashedPassword.value());
            }

            if (settings.CanLogin.has_value()) {
                alterUser.SetCanLogin(settings.CanLogin.value());
            }

            SendSchemeRequest(ev.Release()).Apply(
                [alterUserPromise](const TFuture<TGenericResult>& future) mutable {
                    alterUserPromise.SetValue(future.GetValue());
                }
            );

            return alterUserPromise.GetFuture();
        }
        catch (yexception& e) {
            return MakeFuture(ResultFromException<TGenericResult>(e));
        }
    }

    TFuture<TGenericResult> DropUser(const TString& cluster, const NYql::TDropUserSettings& settings) override {
        using TRequest = TEvTxUserProxy::TEvProposeTransaction;

        try {
            if (!CheckCluster(cluster)) {
                return InvalidCluster<TGenericResult>(cluster);
            }

            TString database = NSchemeHelpers::SelectDatabaseForAlterLoginOperations(AppData(ActorSystem), Database);
            if (database.empty()) {
                return MakeFuture(ResultFromError<TGenericResult>("Couldn't get domain name"));
            }

            auto dropUserPromise = NewPromise<TGenericResult>();

            auto ev = MakeHolder<TRequest>();
            ev->Record.SetDatabaseName(database);
            if (UserToken) {
                ev->Record.SetUserToken(UserToken->GetSerializedToken());
            }
            auto& schemeTx = *ev->Record.MutableTransaction()->MutableModifyScheme();
            schemeTx.SetWorkingDir(database);
            schemeTx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterLogin);
            auto& dropUser = *schemeTx.MutableAlterLogin()->MutableRemoveUser();

            dropUser.SetUser(settings.UserName);
            dropUser.SetMissingOk(settings.MissingOk);

            SendSchemeRequest(ev.Release()).Apply(
                [dropUserPromise](const TFuture<TGenericResult>& future) mutable {
                    dropUserPromise.SetValue(future.GetValue());
                }
            );

            return dropUserPromise.GetFuture();
        }
        catch (yexception& e) {
            return MakeFuture(ResultFromException<TGenericResult>(e));
        }
    }

    TFuture<TGenericResult> Analyze(const TString& cluster, const NYql::TAnalyzeSettings& settings) override {
        try {
            if (!CheckCluster(cluster)) {
                return InvalidCluster<TGenericResult>(cluster);
            }

            auto analyzePromise = NewPromise<TGenericResult>();
            IActor* analyzeActor = new TAnalyzeActor(Database, settings.TablePath, settings.Columns, analyzePromise, settings.SampleRate);
            RegisterActor(analyzeActor);

            return analyzePromise.GetFuture();
        } catch (yexception& e) {
            return MakeFuture(ResultFromException<TGenericResult>(e));
        }
    }

    template <class TSettings>
    class IObjectModifier {
    public:
        using TYqlConclusionStatus = TConclusionSpecialStatus<TIssuesIds::EIssueCode, TIssuesIds::SUCCESS, TIssuesIds::DEFAULT_ERROR>;
    private:
        TKikimrIcGateway& Owner;
    protected:
        virtual TFuture<TYqlConclusionStatus> DoExecute(
            NMetadata::IClassBehaviour::TPtr manager, const TSettings& settings,
            const NMetadata::NModifications::IOperationsManager::TExternalModificationContext& context) = 0;
        ui32 GetNodeId() const {
            return Owner.NodeId;
        }
        TIntrusiveConstPtr<NACLib::TUserToken> GetUserToken() const {
            return Owner.UserToken;
        }
    public:
        IObjectModifier(TKikimrIcGateway& owner)
            : Owner(owner)
        {

        }
        TFuture<TGenericResult> Execute(const TString& cluster, const TSettings& settings) {
            try {
                if (!Owner.CheckCluster(cluster)) {
                    return InvalidCluster<TGenericResult>(cluster);
                }
                const auto appData = AppData(Owner.ActorSystem);
                if (!(appData && appData->DomainsInfo && appData->DomainsInfo->Domain)) {
                    return MakeFuture(ResultFromError<TGenericResult>("Couldn't get domain name"));
                }
                NMetadata::IClassBehaviour::TPtr cBehaviour(NMetadata::IClassBehaviour::TFactory::Construct(settings.GetTypeId()));
                if (!cBehaviour) {
                    return MakeFuture(ResultFromError<TGenericResult>("incorrect object type"));
                }
                if (!cBehaviour->GetOperationsManager()) {
                    return MakeFuture(ResultFromError<TGenericResult>("type has not manager for operations"));
                }
                NMetadata::NModifications::IOperationsManager::TExternalModificationContext context;
                if (GetUserToken()) {
                    context.SetUserToken(*GetUserToken());
                }
                context.SetDatabase(Owner.Database);
                context.SetDatabaseId(Owner.DatabaseId);
                context.SetActorSystem(Owner.ActorSystem);
                return DoExecute(cBehaviour, settings, context).Apply([](const NThreading::TFuture<TYqlConclusionStatus>& f) {
                    if (f.HasValue() && !f.HasException() && f.GetValue().Ok()) {
                        TGenericResult result;
                        result.SetSuccess();
                        return NThreading::MakeFuture<TGenericResult>(result);
                    } else if (f.HasValue()) {
                        TGenericResult result;
                        result.SetStatus(f.GetValue().GetStatus());
                        auto issue = NYql::TIssue{f.GetValue().GetErrorMessage()};
                        issue.SetCode(f.GetValue().GetStatus(), NYql::TSeverityIds::S_ERROR);
                        result.AddIssue(issue);
                        return NThreading::MakeFuture<TGenericResult>(result);
                    } else {
                        TGenericResult result;
                        result.AddIssue(NYql::TIssue("Haven't reply"));
                        return NThreading::MakeFuture<TGenericResult>(result);
                    }
                });
            } catch (yexception& e) {
                return MakeFuture(ResultFromException<TGenericResult>(e));
            }
        }
    };

    class TObjectUpsert: public IObjectModifier<NYql::TUpsertObjectSettings> {
    private:
        using TBase = IObjectModifier<NYql::TUpsertObjectSettings>;
    protected:
        virtual TFuture<TYqlConclusionStatus> DoExecute(
            NMetadata::IClassBehaviour::TPtr manager, const NYql::TUpsertObjectSettings& settings,
            const NMetadata::NModifications::IOperationsManager::TExternalModificationContext& context) override
        {
            return manager->GetOperationsManager()->UpsertObject(settings, TBase::GetNodeId(), manager, context);
        }
    public:
        using TBase::TBase;
    };

    class TObjectCreate: public IObjectModifier<NYql::TCreateObjectSettings> {
    private:
        using TBase = IObjectModifier<NYql::TCreateObjectSettings>;
    protected:
        virtual TFuture<TYqlConclusionStatus> DoExecute(
            NMetadata::IClassBehaviour::TPtr manager, const NYql::TCreateObjectSettings& settings,
            const NMetadata::NModifications::IOperationsManager::TExternalModificationContext& context) override {
            return manager->GetOperationsManager()->CreateObject(settings, TBase::GetNodeId(), manager, context);
        }
    public:
        using TBase::TBase;
    };

    class TObjectAlter: public IObjectModifier<NYql::TAlterObjectSettings> {
    private:
        using TBase = IObjectModifier<NYql::TAlterObjectSettings>;
    protected:
        virtual TFuture<TYqlConclusionStatus> DoExecute(
            NMetadata::IClassBehaviour::TPtr manager, const NYql::TAlterObjectSettings& settings,
            const NMetadata::NModifications::IOperationsManager::TExternalModificationContext& context) override {
            return manager->GetOperationsManager()->AlterObject(settings, TBase::GetNodeId(), manager, context);
        }
    public:
        using TBase::TBase;
    };

    class TObjectDrop: public IObjectModifier<NYql::TDropObjectSettings> {
    private:
        using TBase = IObjectModifier<NYql::TDropObjectSettings>;
    protected:
        virtual TFuture<TYqlConclusionStatus> DoExecute(
            NMetadata::IClassBehaviour::TPtr manager, const NYql::TDropObjectSettings& settings,
            const NMetadata::NModifications::IOperationsManager::TExternalModificationContext& context) override {
            return manager->GetOperationsManager()->DropObject(settings, TBase::GetNodeId(), manager, context);
        }
    public:
        using TBase::TBase;
    };

    TFuture<TGenericResult> UpsertObject(const TString& cluster, const NYql::TUpsertObjectSettings& settings) override {
        return TObjectUpsert(*this).Execute(cluster, settings);
    }

    TFuture<TGenericResult> CreateObject(const TString& cluster, const NYql::TCreateObjectSettings& settings) override {
        return TObjectCreate(*this).Execute(cluster, settings);
    }

    TFuture<TGenericResult> AlterObject(const TString& cluster, const NYql::TAlterObjectSettings& settings) override {
        return TObjectAlter(*this).Execute(cluster, settings);
    }

    TFuture<TGenericResult> DropObject(const TString& cluster, const NYql::TDropObjectSettings& settings) override {
        return TObjectDrop(*this).Execute(cluster, settings);
    }

    TFuture<TGenericResult> KillSession(const TString&, const TString&, bool) override {
        return MakeFuture(ResultFromError<TGenericResult>(
            "KILL SESSION is supported only through Query Service"));
    }

    TFuture<TGenericResult> CreateGroup(const TString& cluster, const NYql::TCreateGroupSettings& settings) override {
        using TRequest = TEvTxUserProxy::TEvProposeTransaction;

        try {
            if (!CheckCluster(cluster)) {
                return InvalidCluster<TGenericResult>(cluster);
            }

            TString database = NSchemeHelpers::SelectDatabaseForAlterLoginOperations(AppData(ActorSystem), Database);
            if (database.empty()) {
                return MakeFuture(ResultFromError<TGenericResult>("Couldn't get domain name"));
            }

            auto createGroupPromise = NewPromise<TGenericResult>();

            auto ev = MakeHolder<TRequest>();
            ev->Record.SetDatabaseName(database);
            if (UserToken) {
                ev->Record.SetUserToken(UserToken->GetSerializedToken());
            }
            auto& schemeTx = *ev->Record.MutableTransaction()->MutableModifyScheme();
            schemeTx.SetWorkingDir(database);
            schemeTx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterLogin);
            auto& createGroup = *schemeTx.MutableAlterLogin()->MutableCreateGroup();

            createGroup.SetGroup(settings.GroupName);

            SendSchemeRequest(ev.Release()).Apply(
                [createGroupPromise](const TFuture<TGenericResult>& future) mutable {
                    createGroupPromise.SetValue(future.GetValue());
                }
            );

            return createGroupPromise.GetFuture();
        }
        catch (yexception& e) {
            return MakeFuture(ResultFromException<TGenericResult>(e));
        }
    }

    TFuture<TGenericResult> AlterGroup(const TString& cluster, NYql::TAlterGroupSettings& settings) override {
        using TRequest = TEvTxUserProxy::TEvProposeTransaction;

        try {
            if (!CheckCluster(cluster)) {
                return InvalidCluster<TGenericResult>(cluster);
            }

            TString database = NSchemeHelpers::SelectDatabaseForAlterLoginOperations(AppData(ActorSystem), Database);
            if (database.empty()) {
                return MakeFuture(ResultFromError<TGenericResult>("Couldn't get domain name"));
            }

            if (!settings.Roles.size()) {
                return MakeFuture(ResultFromError<TGenericResult>("No roles given for AlterGroup request"));
            }

            TPromise<TGenericResult> alterGroupPromise = NewPromise<TGenericResult>();

            auto sendRoleWrapper = MakeIntrusive<TSendRoleWrapper>();

            sendRoleWrapper->SendNextRole = [alterGroupPromise, sendRoleWrapper, this, database = std::move(database)]
                (TString&& groupName, NYql::TAlterGroupSettings::EAction action, std::vector<TString>&& rolesToSend)
                mutable
            {
                auto ev = MakeHolder<TRequest>();
                ev->Record.SetDatabaseName(database);
                if (UserToken) {
                    ev->Record.SetUserToken(UserToken->GetSerializedToken());
                }
                auto& schemeTx = *ev->Record.MutableTransaction()->MutableModifyScheme();
                schemeTx.SetWorkingDir(database);
                schemeTx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterLogin);
                switch (action) {
                case NYql::TAlterGroupSettings::EAction::AddRoles:
                {
                    auto& alterGroup = *schemeTx.MutableAlterLogin()->MutableAddGroupMembership();
                    alterGroup.SetGroup(groupName);
                    alterGroup.SetMember(*rolesToSend.begin());
                    break;
                }
                case NYql::TAlterGroupSettings::EAction::RemoveRoles:
                {
                    auto& alterGroup = *schemeTx.MutableAlterLogin()->MutableRemoveGroupMembership();
                    alterGroup.SetGroup(groupName);
                    alterGroup.SetMember(*rolesToSend.begin());
                    break;
                }
                default:
                    break;
                }

                std::vector<TString> restOfRoles(
                    std::make_move_iterator(rolesToSend.begin() + 1),
                    std::make_move_iterator(rolesToSend.end())
                );

                SendSchemeRequest(ev.Release()).Apply(
                    [alterGroupPromise, &sendRoleWrapper, groupName = std::move(groupName), action, restOfRoles = std::move(restOfRoles)]
                        (const TFuture<TGenericResult>& future) mutable
                    {
                        auto result = future.GetValue();
                        if (!result.Success()) {
                            alterGroupPromise.SetValue(result);
                            sendRoleWrapper.Reset();
                            return;
                        }
                        if (restOfRoles.size()) {
                            try {
                                sendRoleWrapper->SendNextRole(std::move(groupName), action, std::move(restOfRoles));
                            }
                            catch (yexception& e) {
                                sendRoleWrapper.Reset();
                                return alterGroupPromise.SetValue(ResultFromException<TGenericResult>(e));
                            }
                        } else {
                            sendRoleWrapper.Reset();
                            alterGroupPromise.SetValue(result);
                        }
                    }
                );
            };

            sendRoleWrapper->SendNextRole(std::move(settings.GroupName), settings.Action, std::move(settings.Roles));

            return alterGroupPromise.GetFuture();
        }
        catch (yexception& e) {
            return MakeFuture(ResultFromException<TGenericResult>(e));
        }
    }

    TFuture<TGenericResult> RenameGroup(const TString& cluster, NYql::TRenameGroupSettings& settings) override {
        using TRequest = TEvTxUserProxy::TEvProposeTransaction;

        try {
            if (!CheckCluster(cluster)) {
                return InvalidCluster<TGenericResult>(cluster);
            }

            TString database = NSchemeHelpers::SelectDatabaseForAlterLoginOperations(AppData(ActorSystem), Database);
            if (database.empty()) {
                return MakeFuture(ResultFromError<TGenericResult>("Couldn't get domain name"));
            }

            TPromise<TGenericResult> renameGroupPromise = NewPromise<TGenericResult>();

            auto ev = MakeHolder<TRequest>();
            ev->Record.SetDatabaseName(database);
            if (UserToken) {
                ev->Record.SetUserToken(UserToken->GetSerializedToken());
            }
            auto& schemeTx = *ev->Record.MutableTransaction()->MutableModifyScheme();
            schemeTx.SetWorkingDir(database);
            schemeTx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterLogin);
            auto& renameGroup = *schemeTx.MutableAlterLogin()->MutableRenameGroup();

            renameGroup.SetGroup(settings.GroupName);
            renameGroup.SetNewName(settings.NewName);

            SendSchemeRequest(ev.Release()).Apply(
                [renameGroupPromise](const TFuture<TGenericResult>& future) mutable {
                    renameGroupPromise.SetValue(future.GetValue());
                }
            );

            return renameGroupPromise.GetFuture();
        }
        catch (yexception& e) {
            return MakeFuture(ResultFromException<TGenericResult>(e));
        }
    }

    TFuture<TGenericResult> CreateSecret(const TString&, const NYql::TSecretSettings&) override {
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> AlterSecret(const TString&, const NYql::TSecretSettings&) override {
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> DropSecret(const TString&, const NYql::TSecretSettings&) override {
        return NotImplemented<TGenericResult>();
    }

    TFuture<TGenericResult> DropGroup(const TString& cluster, const NYql::TDropGroupSettings& settings) override {
        using TRequest = TEvTxUserProxy::TEvProposeTransaction;

        try {
            if (!CheckCluster(cluster)) {
                return InvalidCluster<TGenericResult>(cluster);
            }

            TString database = NSchemeHelpers::SelectDatabaseForAlterLoginOperations(AppData(ActorSystem), Database);
            if (database.empty()) {
                return MakeFuture(ResultFromError<TGenericResult>("Couldn't get domain name"));
            }

            auto dropGroupPromise = NewPromise<TGenericResult>();

            auto ev = MakeHolder<TRequest>();
            ev->Record.SetDatabaseName(database);
            if (UserToken) {
                ev->Record.SetUserToken(UserToken->GetSerializedToken());
            }
            auto& schemeTx = *ev->Record.MutableTransaction()->MutableModifyScheme();
            schemeTx.SetWorkingDir(database);
            schemeTx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterLogin);
            auto& dropGroup = *schemeTx.MutableAlterLogin()->MutableRemoveGroup();

            dropGroup.SetGroup(settings.GroupName);
            dropGroup.SetMissingOk(settings.MissingOk);

            SendSchemeRequest(ev.Release()).Apply(
                [dropGroupPromise](const TFuture<TGenericResult>& future) mutable {
                    dropGroupPromise.SetValue(future.GetValue());
                }
            );

            return dropGroupPromise.GetFuture();
        }
        catch (yexception& e) {
            return MakeFuture(ResultFromException<TGenericResult>(e));
        }
    }

    TExecuteLiteralResult ExecuteLiteralInstant(const TString& program, ui32 langVer, const NKikimrMiniKQL::TType& resultType, NKikimr::NKqp::TTxAllocatorState::TPtr txAlloc) override {
        auto preparedQuery = std::make_unique<NKikimrKqp::TPreparedQuery>();
        auto& phyQuery = *preparedQuery->MutablePhysicalQuery();
        NKikimr::NKqp::IKqpGateway::TExecPhysicalRequest request(txAlloc);
        PrepareLiteralRequest(request, langVer, phyQuery, program, resultType);
        request.TraceId = GetTraceParent();

        NKikimr::NKqp::TPreparedQueryHolder queryHolder(preparedQuery.release(), txAlloc->HolderFactory.GetFunctionRegistry());
        NKikimr::NKqp::TQueryData::TPtr params = std::make_shared<NKikimr::NKqp::TQueryData>(txAlloc);
        request.Transactions.emplace_back(queryHolder.GetPhyTx(0), params);

        YQL_ENSURE(!request.Transactions.empty());
        YQL_ENSURE(!request.NeedTxId);
        YQL_ENSURE(ContainOnlyLiteralStages(request));

        auto ev = ::NKikimr::NKqp::ExecuteLiteral(std::move(request), Counters, TActorId{}, MakeIntrusive<TUserRequestContext>());
        TExecPhysicalResult result;
        result.ExpectBinaryResults = true;
        FillPhysicalResult(ev, result, params, 0);

        TExecuteLiteralResult literalResult;
        FillLiteralResult(result, literalResult);
        return literalResult;
    }

    TFuture<TExecPhysicalResult> ExecuteLiteral(TExecPhysicalRequest&& request, TQueryData::TPtr params, ui32 txIndex) override {
        YQL_ENSURE(!request.Transactions.empty());
        YQL_ENSURE(!request.NeedTxId);
        YQL_ENSURE(ContainOnlyLiteralStages(request));
        if (!request.TraceId) {
            request.TraceId = GetTraceParent();
        }
        auto promise = NewPromise<TExecPhysicalResult>();
        IActor* requestHandler = new TKqpExecLiteralRequestHandler(std::move(request), Counters, promise, params, txIndex);
        RegisterActor(requestHandler);
        return promise.GetFuture();
    }

    TFuture<TQueryResult> ExecScanQueryAst(const TString& cluster, const TString& query,
        TQueryData::TPtr params, const TAstQuerySettings& settings, ui64 rowsLimit) override
    {
        YQL_ENSURE(cluster == Cluster);

        using TRequest = NKqp::TEvKqp::TEvQueryRequest;
        using TResponse = NKqp::TEvKqp::TEvQueryResponse;

        auto ev = MakeHolder<TRequest>();
        if (UserToken) {
            ev->Record.SetUserToken(UserToken->GetSerializedToken());
        }

        ev->Record.MutableRequest()->SetDatabase(Database);
        ev->Record.MutableRequest()->SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
        ev->Record.MutableRequest()->SetType(NKikimrKqp::QUERY_TYPE_AST_SCAN);
        ev->Record.MutableRequest()->SetQuery(query);
        ev->Record.MutableRequest()->SetKeepSession(false);
        ev->Record.MutableRequest()->SetIsInternalCall(settings.IsInternalCall);
        ev->Record.MutableRequest()->SetCollectStats(settings.CollectStats);

        FillParameters(params, ev->Record.MutableRequest()->MutableYdbParameters());

        return SendKqpScanQueryRequest(ev.Release(), rowsLimit,
            [] (TPromise<TQueryResult> promise, TResponse&& responseEv) {
                TQueryResult queryResult;
                KqpResponseToQueryResult(responseEv.Record, queryResult);
                promise.SetValue(std::move(queryResult));
            });
    }

    TFuture<TQueryResult> StreamExecDataQueryAst(const TString& cluster, const TString& query,
        TQueryData::TPtr params, const TAstQuerySettings& settings,
        const Ydb::Table::TransactionSettings& txSettings, const NActors::TActorId& target,
        const TMaybe<TString>& traceId) override
    {
        YQL_ENSURE(cluster == Cluster);

        using TRequest = NKqp::TEvKqp::TEvQueryRequest;
        using TResponse = NKqp::TEvKqp::TEvQueryResponse;

        auto ev = MakeHolder<TRequest>();
        if (UserToken) {
            ev->Record.SetUserToken(UserToken->GetSerializedToken());
        }

        if (traceId) {
            ev->Record.SetTraceId(*traceId);
        }

        ev->Record.MutableRequest()->SetDatabase(Database);
        ev->Record.MutableRequest()->SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
        ev->Record.MutableRequest()->SetType(NKikimrKqp::QUERY_TYPE_AST_DML);
        ev->Record.MutableRequest()->SetQuery(query);
        ev->Record.MutableRequest()->SetKeepSession(false);
        ev->Record.MutableRequest()->SetIsInternalCall(settings.IsInternalCall);
        ev->Record.MutableRequest()->SetCollectStats(settings.CollectStats);

        FillParameters(std::move(params), ev->Record.MutableRequest()->MutableYdbParameters());

        auto& txControl = *ev->Record.MutableRequest()->MutableTxControl();
        txControl.mutable_begin_tx()->CopyFrom(txSettings);
        txControl.set_commit_tx(true);

        return SendKqpStreamRequest<TRequest, TResponse, TQueryResult>(ev.Release(), target,
            [](TPromise<TQueryResult> promise, TResponse&& responseEv) {
            TQueryResult queryResult;
            KqpResponseToQueryResult(responseEv.Record, queryResult);
            promise.SetValue(std::move(queryResult));
        });
    }

    TFuture<TQueryResult> StreamExecScanQueryAst(const TString& cluster, const TString& query,
        TQueryData::TPtr params, const TAstQuerySettings& settings, const NActors::TActorId& target,
        std::shared_ptr<NGRpcService::IRequestCtxMtSafe> ctx) override
    {
        YQL_ENSURE(cluster == Cluster);
        YQL_ENSURE(ctx);

        using TResponse = NKqp::TEvKqp::TEvQueryResponse;

        auto q = query;
        auto ev = MakeHolder<NKqp::TEvKqp::TEvQueryRequest>(
            NKikimrKqp::QUERY_ACTION_EXECUTE,
            NKikimrKqp::QUERY_TYPE_AST_SCAN,
            target,
            ctx,
            TString(), //sessionId
            std::move(q),
            TString(), //queryId
            nullptr, //tx_control
            nullptr,
            settings.CollectStats,
            nullptr, // query_cache_policy
            nullptr
        );

        ev->Record.MutableRequest()->SetIsInternalCall(settings.IsInternalCall);

        // TODO: Rewrite CollectParameters at kqp_host
        FillParameters(std::move(params), ev->Record.MutableRequest()->MutableYdbParameters());

        return SendKqpQueryStreamRequest(ev.Release(), target,
            [](TPromise<TQueryResult> promise, TResponse&& responseEv) {
            TQueryResult queryResult;
            KqpResponseToQueryResult(responseEv.Record, queryResult);
            promise.SetValue(std::move(queryResult));
        });
    }

    TFuture<TQueryResult> ExplainScanQueryAst(const TString& cluster, const TString& query) override
    {
        YQL_ENSURE(cluster == Cluster);

        using TRequest = NKqp::TEvKqp::TEvQueryRequest;
        using TResponse = NKqp::TEvKqp::TEvQueryResponse;

        auto ev = MakeHolder<TRequest>();
        if (UserToken) {
            ev->Record.SetUserToken(UserToken->GetSerializedToken());
        }

        ev->Record.MutableRequest()->SetDatabase(Database);
        ev->Record.MutableRequest()->SetAction(NKikimrKqp::QUERY_ACTION_EXPLAIN);
        ev->Record.MutableRequest()->SetType(NKikimrKqp::QUERY_TYPE_AST_SCAN);
        ev->Record.MutableRequest()->SetQuery(query);
        ev->Record.MutableRequest()->SetKeepSession(false);

        return SendKqpScanQueryRequest(ev.Release(), 100,
            [] (TPromise<TQueryResult> promise, TResponse&& responseEv) {
                TQueryResult queryResult;
                KqpResponseToQueryResult(responseEv.Record, queryResult);
                promise.SetValue(std::move(queryResult));
            });
    }

    TFuture<TQueryResult> ExecDataQueryAst(const TString& cluster, const TString& query, TQueryData::TPtr params,
        const TAstQuerySettings& settings, const Ydb::Table::TransactionSettings& txSettings,
        const TMaybe<TString>& traceId) override
    {
        YQL_ENSURE(cluster == Cluster);

        using TRequest = NKqp::TEvKqp::TEvQueryRequest;
        using TResponse = NKqp::TEvKqp::TEvQueryResponse;

        auto ev = MakeHolder<TRequest>();
        if (UserToken) {
            ev->Record.SetUserToken(UserToken->GetSerializedToken());
        }

        if (traceId) {
            ev->Record.SetTraceId(*traceId);
        }

        ev->Record.MutableRequest()->SetDatabase(Database);
        ev->Record.MutableRequest()->SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
        ev->Record.MutableRequest()->SetType(NKikimrKqp::QUERY_TYPE_AST_DML);
        ev->Record.MutableRequest()->SetQuery(query);
        ev->Record.MutableRequest()->SetKeepSession(false);
        ev->Record.MutableRequest()->SetIsInternalCall(settings.IsInternalCall);
        ev->Record.MutableRequest()->SetCollectStats(settings.CollectStats);

        FillParameters(std::move(params), ev->Record.MutableRequest()->MutableYdbParameters());

        auto& txControl = *ev->Record.MutableRequest()->MutableTxControl();
        txControl.mutable_begin_tx()->CopyFrom(txSettings);
        txControl.set_commit_tx(true);

        return SendKqpRequest<TRequest, TResponse, TQueryResult>(ev.Release(),
            [] (TPromise<TQueryResult> promise, TResponse&& responseEv) {
                TQueryResult queryResult;
                KqpResponseToQueryResult(responseEv.Record, queryResult);
                promise.SetValue(std::move(queryResult));
            });
    }

    TFuture<TQueryResult> ExplainDataQueryAst(const TString& cluster, const TString& query) override {
        YQL_ENSURE(cluster == Cluster);

        using TRequest = NKqp::TEvKqp::TEvQueryRequest;
        using TResponse = NKqp::TEvKqp::TEvQueryResponse;

        auto ev = MakeHolder<TRequest>();
        if (UserToken) {
            ev->Record.SetUserToken(UserToken->GetSerializedToken());
        }

        ev->Record.MutableRequest()->SetDatabase(Database);
        ev->Record.MutableRequest()->SetAction(NKikimrKqp::QUERY_ACTION_EXPLAIN);
        ev->Record.MutableRequest()->SetType(NKikimrKqp::QUERY_TYPE_AST_DML);
        ev->Record.MutableRequest()->SetQuery(query);
        ev->Record.MutableRequest()->SetKeepSession(false);

        return SendKqpRequest<TRequest, TResponse, TQueryResult>(ev.Release(),
            [] (TPromise<TQueryResult> promise, TResponse&& responseEv) {
                auto& response = responseEv.Record;
                auto& queryResponse = response.GetResponse();

                TQueryResult queryResult;

                if (response.GetYdbStatus() == Ydb::StatusIds::SUCCESS) {
                    queryResult.SetSuccess();
                }

                for (auto& issue : queryResponse.GetQueryIssues()) {
                    queryResult.AddIssue(NYql::IssueFromMessage(issue));
                }

                queryResult.QueryAst = queryResponse.GetQueryAst();
                queryResult.QueryPlan = queryResponse.GetQueryPlan();

                promise.SetValue(std::move(queryResult));
            });
    }

    TFuture<TQueryResult> ExecGenericQuery(const TString& cluster, const TString& query, TQueryData::TPtr params,
        const TAstQuerySettings& settings, const Ydb::Table::TransactionSettings& txSettings,
        const TMaybe<TString>& traceId) override
    {
        YQL_ENSURE(cluster == Cluster);

        auto ev = MakeHolder<TEvKqp::TEvQueryRequest>();

        if (traceId) {
            ev->Record.SetTraceId(*traceId);
        }

        auto& request = *ev->Record.MutableRequest();
        request.SetIsInternalCall(settings.IsInternalCall);
        request.SetCollectStats(settings.CollectStats);

        FillParameters(std::move(params), request.MutableYdbParameters());

        auto& txControl = *request.MutableTxControl();
        txControl.mutable_begin_tx()->CopyFrom(txSettings);
        txControl.set_commit_tx(true);

        return RunGenericQuery(query, NKikimrKqp::QUERY_ACTION_EXECUTE, std::move(ev));
    }

    TFuture<TQueryResult> ExplainGenericQuery(const TString& cluster, const TString& query) override {
        YQL_ENSURE(cluster == Cluster);

        return RunGenericQuery(query, NKikimrKqp::QUERY_ACTION_EXPLAIN, MakeHolder<TEvKqp::TEvQueryRequest>());
    }

    TFuture<TQueryResult> StreamExecGenericQuery(const TString& cluster, const TString& query,
        TQueryData::TPtr params, const TAstQuerySettings& settings,
        const Ydb::Table::TransactionSettings& txSettings, const NActors::TActorId& target,
        const TMaybe<TString>& traceId) override
    {
        YQL_ENSURE(cluster == Cluster);

        using TRequest = NKqp::TEvKqp::TEvQueryRequest;
        using TResponse = NKqp::TEvKqp::TEvQueryResponse;

        auto ev = MakeHolder<TRequest>();
        if (UserToken) {
            ev->Record.SetUserToken(UserToken->GetSerializedToken());
        }

        if (traceId) {
            ev->Record.SetTraceId(*traceId);
        }

        ev->Record.MutableRequest()->SetDatabase(Database);
        ev->Record.MutableRequest()->SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
        ev->Record.MutableRequest()->SetType(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY);
        ev->Record.MutableRequest()->SetQuery(query);
        ev->Record.MutableRequest()->SetKeepSession(false);
        ev->Record.MutableRequest()->SetIsInternalCall(settings.IsInternalCall);
        ev->Record.MutableRequest()->SetCollectStats(settings.CollectStats);

        FillParameters(std::move(params), ev->Record.MutableRequest()->MutableYdbParameters());

        auto& txControl = *ev->Record.MutableRequest()->MutableTxControl();
        txControl.mutable_begin_tx()->CopyFrom(txSettings);
        txControl.set_commit_tx(true);

        return SendKqpQueryStreamRequest(ev.Release(), target,
            [](TPromise<TQueryResult> promise, TResponse&& responseEv) {
            TQueryResult queryResult;
            KqpResponseToQueryResult(responseEv.Record, queryResult);
            promise.SetValue(std::move(queryResult));
        });
    }

private:
    using TDescribeSchemeResponse = TEvSchemeShard::TEvDescribeSchemeResult;
    using TTransactionResponse = TEvTxUserProxy::TEvProposeTransactionStatus;

private:
    TActorId RegisterActor(IActor* actor) {
        return ActorSystem->Register(actor, TMailboxType::HTSwap, ActorSystem->AppData<TAppData>()->UserPoolId);
    }

    template<typename TRequest, typename TResponse, typename TResult>
    TFuture<TResult> SendProxyRequest(TRequest* request,
        typename TProxyRequestHandler<TRequest, TResponse, TResult>::TCallbackFunc callback)
    {
        auto promise = NewPromise<TResult>();
        IActor* requestHandler = new TProxyRequestHandler<TRequest, TResponse, TResult>(request,
            promise, callback, GetTraceParent());
        RegisterActor(requestHandler);

        return promise.GetFuture();
    }

    template<typename TRequest, typename TResponse, typename TResult>
    TFuture<TResult> SendKqpRequest(TRequest* request,
        typename TKqpRequestHandler<TRequest, TResponse, TResult>::TCallbackFunc callback)
    {
        auto promise = NewPromise<TResult>();
        IActor* requestHandler = new TKqpRequestHandler<TRequest, TResponse, TResult>(request,
            promise, callback, GetTraceParent());
        RegisterActor(requestHandler);

        return promise.GetFuture();
    }

    TFuture<TQueryResult> SendKqpScanQueryRequest(NKqp::TEvKqp::TEvQueryRequest* request, ui64 rowsLimit,
        TKqpScanQueryRequestHandler::TCallbackFunc callback)
    {
        auto promise = NewPromise<TQueryResult>();
        IActor* requestHandler = new TKqpScanQueryRequestHandler(request, rowsLimit, promise, callback, GetTraceParent());
        RegisterActor(requestHandler);

        return promise.GetFuture();
    }

    template<typename TRequest, typename TResponse, typename TResult>
    TFuture<TResult> SendKqpStreamRequest(TRequest* request, const NActors::TActorId& target,
        typename TKqpStreamRequestHandler<TRequest, TResponse, TResult>::TCallbackFunc callback)
    {
        auto promise = NewPromise<TResult>();
        IActor* requestHandler = new TKqpStreamRequestHandler<TRequest, TResponse, TResult>(request,
            target, promise, callback, GetTraceParent());
        RegisterActor(requestHandler);

        return promise.GetFuture();
    }

    TFuture<TQueryResult> SendKqpQueryStreamRequest(NKqp::TEvKqp::TEvQueryRequest* request,
        const NActors::TActorId& target, TKqpForwardStreamRequestHandler::TCallbackFunc callback)
    {
        auto promise = NewPromise<TQueryResult>();
        IActor* requestHandler = new TKqpForwardStreamRequestHandler(request, target, promise, callback, GetTraceParent());
        RegisterActor(requestHandler);

        return promise.GetFuture();
    }

    TFuture<TQueryResult> SendKqpGenericQueryRequest(TEvKqp::TEvQueryRequest* request, ui64 rowsLimit, ui64 sizeLimit,
        TKqpGenericQueryRequestHandler::TCallbackFunc callback)
    {
        auto promise = NewPromise<TQueryResult>();
        IActor* requestHandler = new TKqpGenericQueryRequestHandler(request, rowsLimit, sizeLimit,
            promise, callback, GetTraceParent());
        RegisterActor(requestHandler);

        return promise.GetFuture();
    }

    template<typename TRequest, typename TResponse, typename TResult>
    TFuture<TResult> SendActorRequest(const TActorId& actorId, TRequest* request,
        typename TActorRequestHandler<TRequest, TResponse, TResult>::TCallbackFunc callback)
    {
        auto promise = NewPromise<TResult>();
        IActor* requestHandler = new TActorRequestHandler<TRequest, TResponse, TResult>(actorId, request,
            promise, callback, GetTraceParent());
        RegisterActor(requestHandler);

        return promise.GetFuture();
    }

    TFuture<TGenericResult> SendSchemeRequest(TEvTxUserProxy::TEvProposeTransaction* request, bool failedOnAlreadyExists = false)
    {
        const auto& modifyScheme = request->Record.GetTransaction().GetModifyScheme();
        bool actualFailedOnAlreadyExists = failedOnAlreadyExists;
        bool successOnNotExist = false;
        if (modifyScheme.HasFailedOnAlreadyExists()) {
            actualFailedOnAlreadyExists = modifyScheme.GetFailedOnAlreadyExists();
        }
        if (modifyScheme.HasSuccessOnNotExist()) {
            successOnNotExist = modifyScheme.GetSuccessOnNotExist();
        }
        auto promise = NewPromise<TGenericResult>();
        IActor* requestHandler = new TSchemeOpRequestHandler(request, promise, actualFailedOnAlreadyExists, successOnNotExist,
            GetTraceParent());
        RegisterActor(requestHandler);

        return promise.GetFuture();
    }

    TFuture<TGenericResult> SendSchemeExecuterRequest(const TString&, const TMaybe<TString>& requestType, const std::shared_ptr<const NKikimr::NKqp::TKqpPhyTxHolder>& phyTx) override {
        auto promise = NewPromise<TGenericResult>();
        IActor* requestHandler = new TKqpSchemeExecuterRequestHandler(phyTx, QueryType, requestType, Database, DatabaseId, UserToken, ClientAddress, promise,
            GetTraceParent());
        RegisterActor(requestHandler);
        return promise.GetFuture();
    }

    template<typename TRpc>
    TFuture<TGenericResult> SendLocalRpcRequestNoResult(typename TRpc::TRequest&& proto, const TString& databse, const TString& token, const TMaybe<TString>& requestType = {}) {
        return NRpcService::DoLocalRpc<TRpc>(std::move(proto), databse, token, requestType, ActorSystem,
            false, GetTraceParent()).Apply([](NThreading::TFuture<typename TRpc::TResponse> future) {

            return NThreading::MakeFuture(GenericResultFromSyncOperation(future.GetValue().operation()));
        });
    }

    TFuture<TQueryResult> RunGenericQuery(const TString& query, NKikimrKqp::EQueryAction action, THolder<TEvKqp::TEvQueryRequest> ev) {
        if (UserToken) {
            ev->Record.SetUserToken(UserToken->GetSerializedToken());
        }

        auto& request = *ev->Record.MutableRequest();
        request.SetDatabase(Database);
        request.SetAction(action);
        request.SetType(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY);
        request.SetQuery(query);
        request.SetKeepSession(false);

        return SendKqpGenericQueryRequest(ev.Release(), QueryServiceConfig.GetScriptResultRowsLimit(), QueryServiceConfig.GetScriptResultSizeLimit(),
            [] (TPromise<TQueryResult> promise, TEvKqp::TEvQueryResponse&& responseEv) {
                TQueryResult queryResult;
                KqpResponseToQueryResult(responseEv.Record, queryResult);
                promise.SetValue(std::move(queryResult));
            });
    }

    bool CheckCluster(const TString& cluster) {
        return cluster == Cluster;
    }

    bool GetPathPair(const TString& tableName, std::pair<TString, TString>& pathPair,
        TString& error, bool createDir)
    {
        return NSchemeHelpers::SplitTablePath(tableName, Database, pathPair, error, createDir);
    }

private:
    static TListPathResult GetListPathResult(const TPathDescription& pathDesc, const TString& path) {
        if (pathDesc.GetSelf().GetPathType() != EPathTypeDir) {
            return ResultFromError<TListPathResult>(TString("Directory not found: ") + path);
        }

        TListPathResult result;
        result.SetSuccess();

        result.Path = path;
        for (auto entry : pathDesc.GetChildren()) {
            result.Items.push_back(NYql::TKikimrListPathItem(
                entry.GetName(),
                entry.GetPathType() == EPathTypeDir));
        }

        return result;
    }

    static void FillParameters(TQueryData::TPtr params, ::google::protobuf::Map<TBasicString<char>, Ydb::TypedValue>* output) {
        if (!params) {
            return;
        }

        auto& paramsMap = params->GetParamsProtobuf();
        output->insert(paramsMap.begin(), paramsMap.end());
    }

private:
    TString Cluster;
    const NKikimrKqp::EQueryType QueryType;
    TString Database;
    TString DatabaseId;
    TActorSystem* ActorSystem;
    ui32 NodeId;
    TKqpRequestCounters::TPtr Counters;
    TAlignedPagePoolCounters AllocCounters;
    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    TString ClientAddress;
    std::shared_ptr<IKqpTableMetadataLoader> MetadataLoader;
    NKikimrConfig::TQueryServiceConfig QueryServiceConfig;
    NWilson::TTraceId WilsonTraceId;
    // Resolve once before dispatch; request handlers retain the returned ID.
    std::function<NWilson::TTraceId()> TraceParentProvider;

    NWilson::TTraceId GetTraceParent() const {
        return TraceParentProvider ? TraceParentProvider() : NWilson::TTraceId(WilsonTraceId);
    }
};

} // namespace

TIntrusivePtr<IKqpGateway> CreateKikimrIcGateway(const TString& cluster, NKikimrKqp::EQueryType queryType, const TString& database, const TString& databaseId,
    std::shared_ptr<NYql::IKikimrGateway::IKqpTableMetadataLoader>&& metadataLoader, TActorSystem* actorSystem,
    ui32 nodeId, TKqpRequestCounters::TPtr counters, const NKikimrConfig::TQueryServiceConfig& queryServiceConfig,
    NWilson::TTraceId traceId, std::function<NWilson::TTraceId()> traceParentProvider)
{
    return MakeIntrusive<TKikimrIcGateway>(cluster, queryType, database, databaseId, std::move(metadataLoader), actorSystem, nodeId,
        counters, queryServiceConfig, std::move(traceId), std::move(traceParentProvider));
}

} // namespace NKqp
} // namespace NKikimr
