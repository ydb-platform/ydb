#include "kafka_transactions_coordinator.h"
#include "actors/kafka_transaction_actor.h"
#include "actors/txn_actor_response_builder.h"
#include <ydb/core/kqp/common/simple/services.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KAFKA_PROXY

namespace NKafka {
    // Handles new transactional_id+producer_id+producer_epoch:
    // 1. validates that producer is not a zombie (in case of parallel init_producer_requests)
    // 2. saves transactional_id+producer_id+producer_epoch for validation of future transactional requests
    void TTransactionsCoordinator::Handle(TEvKafka::TEvSaveTxnProducerRequest::TPtr& ev, const TActorContext& ctx){
        TEvKafka::TEvSaveTxnProducerRequest* request = ev->Get();

        auto it = ProducersByTransactionalId.find(request->TransactionalId);
        if (it != ProducersByTransactionalId.end()) {
            TProducerInstanceId& currentProducerId = it->second.Id;
            const TProducerInstanceId& newProducerId = request->ProducerInstanceId;

            if (NewProducerStateIsOutdated(currentProducerId, newProducerId)) {
                TString message = GetProducerIsOutdatedError(request->TransactionalId, currentProducerId, newProducerId);
                ctx.Send(ev->Sender, new TEvKafka::TEvSaveTxnProducerResponse(TEvKafka::TEvSaveTxnProducerResponse::EStatus::PRODUCER_FENCED, message));
                return;
            }

            it->second = {newProducerId, request->TxnTimeoutMs};
            DeleteTransactionActor(request->TransactionalId);
        } else {
            ProducersByTransactionalId.emplace(request->TransactionalId, TProducerInstance{request->ProducerInstanceId, request->TxnTimeoutMs});
        }

        ctx.Send(ev->Sender, new TEvKafka::TEvSaveTxnProducerResponse(TEvKafka::TEvSaveTxnProducerResponse::EStatus::OK, ""));
    };

    void TTransactionsCoordinator::Handle(TEvKafka::TEvAddPartitionsToTxnRequest::TPtr& ev, const TActorContext& ctx){
        HandleTransactionalRequest<TAddPartitionsToTxnResponseData>(ev, ctx);
    };

    void TTransactionsCoordinator::Handle(TEvKafka::TEvAddOffsetsToTxnRequest::TPtr& ev, const TActorContext& ctx){
        HandleTransactionalRequest<TAddOffsetsToTxnResponseData>(ev, ctx);
    };

    void TTransactionsCoordinator::Handle(TEvKafka::TEvTxnOffsetCommitRequest::TPtr& ev, const TActorContext& ctx) {
        if (!NKikimr::AppData(ctx)->FeatureFlags.GetEnableClientModifications()) {
            auto response = NKafkaTransactions::BuildResponse<TTxnOffsetCommitResponseData>(ev->Get()->Request, EKafkaErrors::POLICY_VIOLATION);
            Send(ev->Get()->ConnectionId, new TEvKafka::TEvResponse(ev->Get()->CorrelationId, response, EKafkaErrors::POLICY_VIOLATION));
            return;
        }
        const auto* request = ev->Get();
        const TTransactionalRequest details(*request->Request->TransactionalId,
            TProducerInstanceId(request->Request->ProducerId, request->Request->ProducerEpoch),
            request->CorrelationId, request->ConnectionId);
        if (auto error = GetTxnRequestError(details)) {
            SendProducerFencedResponse<TTxnOffsetCommitResponseData>(request->Request, *error, details);
            return;
        }
        const auto cookie = ++NextReadOnlyCheck;
        TVector<TString> topics;
        for (const auto& topic : request->Request->Topics) {
            topics.emplace_back(topic.Name.value_or(""));
        }
        ctx.Register(NKikimr::NPQ::NDescriber::CreateDatabaseReadOnlyChecker(
            request->DatabasePath, ctx.SelfID, cookie, std::move(topics)));
        ReadOnlyChecks.emplace(cookie, std::move(ev));
    };

    void TTransactionsCoordinator::Handle(NKikimr::NPQ::NDescriber::TEvDatabaseReadOnlyCheckResult::TPtr& ev,
        const TActorContext& ctx)
    {
        auto pending = ReadOnlyChecks.find(ev->Cookie);
        if (pending == ReadOnlyChecks.end()) {
            return;
        }
        auto request = std::move(pending->second);
        ReadOnlyChecks.erase(pending);
        if (ev->Get()->Status != Ydb::StatusIds::SUCCESS || ev->Get()->ReadOnly
            || !NKikimr::AppData(ctx)->FeatureFlags.GetEnableClientModifications())
        {
            const auto error = ev->Get()->Status != Ydb::StatusIds::SUCCESS
                ? EKafkaErrors::COORDINATOR_NOT_AVAILABLE : EKafkaErrors::POLICY_VIOLATION;
            auto response = NKafkaTransactions::BuildResponse<TTxnOffsetCommitResponseData>(request->Get()->Request, error);
            Send(request->Get()->ConnectionId, new TEvKafka::TEvResponse(request->Get()->CorrelationId, response, error));
            return;
        }
        HandleTransactionalRequest<TTxnOffsetCommitResponseData>(request, ctx);
    }

    void TTransactionsCoordinator::Handle(TEvKafka::TEvEndTxnRequest::TPtr& ev, const TActorContext& ctx) {
        HandleTransactionalRequest<TEndTxnResponseData>(ev, ctx);
    };

    void TTransactionsCoordinator::Handle(NMetadata::NProvider::TEvManagerPrepared::TPtr&, const TActorContext&) {
        TablesInited++;
        if (TablesInited == TABLES_COUNT) {
            YDB_LOG_DEBUG("All tables are prepared",
                {LogPrefix()});
        }
    };

    void TTransactionsCoordinator::Handle(TEvKafka::TEvTransactionActorDied::TPtr& ev, const TActorContext&) {
        auto it = ProducersByTransactionalId.find(ev->Get()->TransactionalId);
        const TProducerInstanceId& deadActorProducerState = ev->Get()->ProducerState;

        if (it == ProducersByTransactionalId.end() || it->second.Id != deadActorProducerState) {
            // new actor was already registered, we can just ignore this event
            YDB_LOG_DEBUG("Received TEvTransactionActorDied for transactionalId but producer has already been reinitialized with new epoch or deleted. Ignoring this event",
                {LogPrefix()},
                {"transactionalId", ev->Get()->TransactionalId});
        } else {
            YDB_LOG_DEBUG("Received TEvTransactionActorDied for transactionalId and producerId and producerEpoch Erasing info about this actor",
                {LogPrefix()},
                {"transactionalId", ev->Get()->TransactionalId},
                {"producerStateId", ev->Get()->ProducerState.Id},
                {"producerStateEpoch", ev->Get()->ProducerState.Epoch});
            // erase info about actor to prevent future zombie requests from this producer
            TxnActorByTransactionalId.erase(ev->Get()->TransactionalId);
        }
    };

    void TTransactionsCoordinator::Handle(TEvents::TEvPoison::TPtr&, const TActorContext& ctx) {
        YDB_LOG_DEBUG("Got poison pill, killing all transaction actors",
            {LogPrefix()});
        for (auto& [transactionalId, txnActorId]: TxnActorByTransactionalId) {
            ctx.Send(txnActorId, new TEvents::TEvPoison());
            YDB_LOG_DEBUG("Sent poison pill to transaction actor for transactionalId",
                {LogPrefix()},
                {"transactionalId", transactionalId});
        }
        PassAway();
    };

    void TTransactionsCoordinator::PassAway() {
        YDB_LOG_DEBUG("Killing myself",
            {LogPrefix()});
        TBase::PassAway();
    };

    // Validates producer's id and epoch
    // If valid: proxies requests to the relevant TTransactionActor
    // If outdated or not initialized: returns PRODUCER_FENCED error
    template<class ErrorResponseType, class EventType>
    void TTransactionsCoordinator::HandleTransactionalRequest(TAutoPtr<TEventHandle<EventType>>& evHandle, const TActorContext& ctx) {
        EventType* ev = evHandle->Get();
        YDB_LOG_DEBUG("Received message for transactionalId and ApiKey",
            {LogPrefix()},
            {"transactionalId", *ev->Request->TransactionalId},
            {"apiKey", ev->Request->ApiKey()});

        // create helper struct to simplify methods interaction
        auto txnRequest = TTransactionalRequest(
            *ev->Request->TransactionalId,
            TProducerInstanceId(ev->Request->ProducerId, ev->Request->ProducerEpoch),
            ev->CorrelationId,
            ev->ConnectionId
        );
        if (auto error = GetTxnRequestError(txnRequest)) {
            SendProducerFencedResponse<ErrorResponseType>(ev->Request, error->data(), txnRequest);
        } else {
            ForwardToTransactionActor(evHandle, ctx);
        }
    };

    template<class ErrorResponseType, class RequestType>
    void TTransactionsCoordinator::SendProducerFencedResponse(TMessagePtr<RequestType> kafkaRequest, const TString& error, const TTransactionalRequest& txnRequestDetails) {
        YDB_LOG_WARN(error,
            {LogPrefix()});
        std::shared_ptr<ErrorResponseType> response = NKafkaTransactions::BuildResponse<ErrorResponseType>(kafkaRequest, EKafkaErrors::PRODUCER_FENCED);
        Send(txnRequestDetails.ConnectionId, new TEvKafka::TEvResponse(txnRequestDetails.CorrelationId, response, EKafkaErrors::PRODUCER_FENCED));
    };

    template<class EventType>
    void TTransactionsCoordinator::ForwardToTransactionActor(TAutoPtr<TEventHandle<EventType>>& evHandle, const TActorContext& ctx) {
        EventType* ev = evHandle->Get();

        TActorId txnActorId;
        if (TxnActorByTransactionalId.contains(*ev->Request->TransactionalId)) {
            txnActorId = TxnActorByTransactionalId.at(*ev->Request->TransactionalId);
        } else {
            auto& producerInstance = ProducersByTransactionalId.at(*ev->Request->TransactionalId);
            txnActorId = ctx.Register(new TTransactionActor(*ev->Request->TransactionalId, {ev->Request->ProducerId, ev->Request->ProducerEpoch}, ev->DatabasePath,
                                      producerInstance.TxnTimeoutMs, ev->ResourceDatabasePath ? ev->ResourceDatabasePath : ev->DatabasePath));
            TxnActorByTransactionalId[*ev->Request->TransactionalId] = txnActorId;
            YDB_LOG_DEBUG("Registered TTransactionActor with id for transactionalId and ApiKey",
                {LogPrefix()},
                {"txnActorId", txnActorId},
                {"transactionalId", *ev->Request->TransactionalId},
                {"apiKey", ev->Request->ApiKey()});
        }
        YDB_LOG_DEBUG("Forwarded message to TTransactionActor with id for transactionalId and ApiKey",
            {LogPrefix()},
            {"txnActorId", txnActorId},
            {"transactionalId", *ev->Request->TransactionalId},
            {"apiKey", ev->Request->ApiKey()});
        TAutoPtr<IEventHandle> tmpPtr = evHandle.Release();
        ctx.Forward(tmpPtr, txnActorId);
    };

    void TTransactionsCoordinator::DeleteTransactionActor(const TString& transactionalId) {
        auto it = TxnActorByTransactionalId.find(transactionalId);
        if (it != TxnActorByTransactionalId.end()) {
            Send(it->second, new TEvents::TEvPoison());
            TxnActorByTransactionalId.erase(it);
        }
        // we ignore case when there is no actor, cause it means that no actor was ever created for this transactionalId
    }

    bool TTransactionsCoordinator::NewProducerStateIsOutdated(const TProducerInstanceId& currentProducerState, const TProducerInstanceId& newProducerState) {
        return currentProducerState > newProducerState;
    };

    TMaybe<TString> TTransactionsCoordinator::GetTxnRequestError(const TTransactionalRequest& request) {
        auto it = ProducersByTransactionalId.find(request.TransactionalId);

        if (it == ProducersByTransactionalId.end()) {
            return TStringBuilder() << "Producer with transactional id " << request.TransactionalId << " was not yet initailized.";
        } else if (NewProducerStateIsOutdated(it->second.Id, request.ProducerState)) {
            return GetProducerIsOutdatedError(request.TransactionalId, it->second.Id, request.ProducerState);
        } else {
            return {};
        }
    };

    TString TTransactionsCoordinator::GetProducerIsOutdatedError(const TString& transactionalId, const TProducerInstanceId& currentProducerState, const TProducerInstanceId& newProducerState) {
        return TStringBuilder() << "Producer with transactional id " << transactionalId <<
                    "is outdated. Current producer id is " << currentProducerState.Id <<
                    " and producer epoch is " << currentProducerState.Epoch << ". Requested producer id is " << newProducerState.Id <<
                    " and producer epoch is " << newProducerState.Epoch << ".";
    };
} // namespace NKafka
