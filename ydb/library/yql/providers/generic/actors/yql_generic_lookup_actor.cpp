#include "yql_generic_credentials_provider.h"
#include "yql_generic_lookup_actor.h"

#include <ydb/core/formats/arrow/serializer/abstract.h>

#include <ydb/library/actors/async/async.h>
#include <ydb/library/actors/async/sleep.h>
#include <ydb/library/actors/async/wait_for_event.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/mkql_proto/mkql_proto.h>
#include <ydb/library/yql/dq/runtime/dq_arrow_helpers.h>
#include <ydb/library/yql/providers/generic/connector/libcpp/error.h>
#include <ydb/library/yql/providers/generic/connector/libcpp/utils.h>
#include <ydb/library/yql/providers/generic/proto/source.pb.h>

#include <library/cpp/retry/retry_policy.h>
#include <util/generic/scope.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/mkql_node_builder.h>
#include <yql/essentials/providers/common/provider/yql_provider_names.h>
#include <yql/essentials/public/udf/arrow/util.h>
#include <yql/essentials/utils/log/log.h>
#include <yql/essentials/utils/yql_panic.h>

#include <variant>

namespace NYql::NDq {

using namespace NActors;

namespace {
constexpr ui32 RequestRetriesLimit = 10;   // TODO lookup parameters or PRAGMA?
constexpr TDuration RequestTimeout = TDuration::Minutes(3);   // TODO lookup parameters or PRAGMA?

const NKikimr::NMiniKQL::TStructType* MergeStructTypes(
    const NKikimr::NMiniKQL::TTypeEnvironment& env, const NKikimr::NMiniKQL::TStructType* t1, const NKikimr::NMiniKQL::TStructType* t2) {
    Y_ABORT_UNLESS(t1);
    Y_ABORT_UNLESS(t2);
    NKikimr::NMiniKQL::TStructTypeBuilder resultTypeBuilder{ env };
    for (ui32 i = 0; i != t1->GetMembersCount(); ++i) {
        resultTypeBuilder.Add(t1->GetMemberName(i), t1->GetMemberType(i));
    }
    for (ui32 i = 0; i != t2->GetMembersCount(); ++i) {
        resultTypeBuilder.Add(t2->GetMemberName(i), t2->GetMemberType(i));
    }
    return resultTypeBuilder.Build();
}

using ILookupRetryPolicy = IRetryPolicy<const NYdbGrpc::TGrpcStatus&>;

}   // namespace

class TGenericLookupActor: public IDqAsyncLookupSource, public TActorWithExceptionHandler<TActorBootstrapped<TGenericLookupActor>> {
    struct TLookupAttempt {
        std::weak_ptr<TUnboxedValueMap> Request;
        size_t FullscanLimit;
        size_t ResultRows = 0;
    };

    using TAttemptResult = std::variant<size_t, NYdbGrpc::TGrpcStatus, NConnector::NApi::TError>;

public:
    TGenericLookupActor(NConnector::IClient::TPtr connectorClient, TGenericCredentialsProvider::TPtr credentialsFactory,
        NActors::TActorId&& parentId, ::NMonitoring::TDynamicCounterPtr taskCounters, std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc,
        std::shared_ptr<IDqAsyncLookupSource::TKeyTypeHelper> keyTypeHelper, Generic::TLookupSource&& lookupSource,
        const NKikimr::NMiniKQL::TStructType* keyType, const NKikimr::NMiniKQL::TStructType* payloadType,
        const NKikimr::NMiniKQL::TTypeEnvironment& typeEnv, const NKikimr::NMiniKQL::THolderFactory& holderFactory,
        const size_t maxKeysInRequest, bool isMultiMatches = false)
        : Connector(connectorClient)
        , CredentialsProvider(std::move(credentialsFactory))
        , ParentId(std::move(parentId))
        , Alloc(alloc)
        , KeyTypeHelper(keyTypeHelper)
        , LookupSource(std::move(lookupSource))
        , KeyType(keyType)
        , PayloadType(payloadType)
        , SelectResultType(MergeStructTypes(typeEnv, keyType, payloadType))
        , HolderFactory(holderFactory)
        , ColumnDestinations(CreateColumnDestination())
        , MaxKeysInRequest(std::min(maxKeysInRequest, size_t{ 100 }))
        , IsMultiMatches(isMultiMatches)
        , RetryPolicy(ILookupRetryPolicy::GetExponentialBackoffPolicy(
              /* retryClassFunction */
              [](const NYdbGrpc::TGrpcStatus& status) {
                  if (NConnector::GrpcStatusNeedsRetry(status)) {
                      return ERetryErrorClass::ShortRetry;
                  }
                  if (status.GRpcStatusCode == grpc::DEADLINE_EXCEEDED) {
                      return ERetryErrorClass::ShortRetry;   // TODO LongRetry?
                  }
                  return ERetryErrorClass::NoRetry;
              }, /* minDelay */ TDuration::MilliSeconds(1), /* minLongRetryDelay */ TDuration::MilliSeconds(500),
              /* maxDelay */ TDuration::Seconds(1), /* maxRetries */ RequestRetriesLimit, /* maxTime */ TDuration::Minutes(5),
              /* scaleFactor */ 2))
    {
        InitMonCounters(taskCounters);
    }

    ~TGenericLookupActor() {
        auto guard = Guard(*Alloc);
        KeyTypeHelper.reset();
    }

private:
    void InitMonCounters(const ::NMonitoring::TDynamicCounterPtr& taskCounters) {
        if (!taskCounters) {
            return;
        }
        auto component = taskCounters->GetSubgroup("component", "LookupSrc");
        Count = component->GetCounter("Reqs", true);
        Fullscans = component->GetCounter("Fullscans", true);
        Keys = component->GetCounter("Keys", true);
        ResultChunks = component->GetCounter("Chunks", true);
        ResultRows = component->GetCounter("Rows", true);
        ResultBytes = component->GetCounter("Bytes", true);
        AnswerTime = component->GetCounter("AnswerMs", true);
        CpuTime = component->GetCounter("CpuUs", true);
        InFlight = component->GetCounter("InFlight");
    }

public:
    void Bootstrap() {
        const auto& dsi = LookupSource.data_source_instance();
        YQL_CLOG(INFO, ProviderGeneric) << "New generic proivider lookup source actor(ActorId=" << SelfId() << ") for"
                                        << " kind=" << NYql::EGenericDataSourceKind_Name(dsi.kind())
                                        << ", endpoint=" << dsi.endpoint().ShortDebugString() << ", database=" << dsi.database()
                                        << ", use_tls=" << ToString(dsi.use_tls())
                                        << ", protocol=" << NYql::EGenericProtocol_Name(dsi.protocol()) << ", table=" << LookupSource.table();
        Become(&TGenericLookupActor::StateFunc);
    }

    static constexpr char ActorName[] = "GENERIC_PROVIDER_LOOKUP_ACTOR";

private:   // IDqAsyncLookupSource
    size_t GetMaxSupportedKeysInRequest() const override {
        return MaxKeysInRequest;
    }

    size_t GetMaxSupportedFullscanRequest() const override {
        return MaxSupportedFullscanRequest;
    }

    void AsyncLookup(std::weak_ptr<TUnboxedValueMap> request) override {
        Lookup(std::move(request), 0);
    }

private:
    STRICT_STFUNC(StateFunc,
        hFunc(TEvLookupRequest, Handle)
        sFunc(TEvents::TEvPoison, PassAway)
        IgnoreFunc(TEvents::TEvWakeup)
    )

    void Handle(TEvLookupRequest::TPtr ev) {
        Lookup(std::move(ev->Get()->Request), ev->Get()->FullscanLimit);
    }

    bool OnUnhandledException(const std::exception& e) override {
        NConnector::NApi::TError error;
        error.set_status(Ydb::StatusIds::INTERNAL_ERROR);
        error.set_message(TStringBuilder() << "Internal error. Got unexpected exception: " << e.what());
        SendError(error);
        return true;
    }

    void SendError(const NConnector::NApi::TError& error) {
        YQL_CLOG(ERROR, ProviderGeneric) << "ActorId=" << SelfId() << " Got error from Connector: " << error.Getmessage();
        Send(ParentId, NActors::NewEvent<IDqComputeActorAsyncInput::TEvAsyncInputError>(
                           /*inputId=*/-1, /* will be filled by LookupTransform actor */
                           NConnector::ErrorToIssues(error), NConnector::ErrorToDqStatus(error)));
    }

    static TDuration GetCpuTimeDelta(ui64 startCycleCount) {
        return TDuration::Seconds(NHPTimer::GetSeconds(GetCycleCountFast() - startCycleCount));
    }

    // Wait on a mailbox event so PassAway can cancel the wait even if the connector is still busy.
    template <class T>
    NActors::async<T> AwaitResult(NThreading::TFuture<T> future) {
        const auto cookie = AllocateWaitCookie();
        future.Subscribe([system = TActivationContext::ActorSystem(), self = SelfId(), cookie](const auto&) {
            system->Send(self, NActors::NewEvent<TEvents::TEvWakeup>(), 0, cookie);
        });
        co_await ActorWaitForEvent<TEvents::TEvWakeup>(cookie);
        co_return future.ExtractValue();
    }

    void Lookup(std::weak_ptr<TUnboxedValueMap> weakRequest, size_t fullscanLimit) {
        {
            auto guard = Guard(*Alloc);
            auto request = weakRequest.lock();
            if (!request) {
                co_return;
            }
            Y_ABORT_IF((request->empty() == (fullscanLimit == 0)) || request->size() > MaxKeysInRequest);
            if (Count) {
                Count->Inc();
                InFlight->Inc();
                Keys->Add(request->size());
                if (fullscanLimit > 0) {
                    Fullscans->Inc();
                }
            }
        }
        Y_DEFER {
            if (InFlight) {
                InFlight->Dec();
            }
        };

        const auto sentTime = TInstant::Now();
        auto retryState = RetryPolicy->CreateRetryState();
        while (!weakRequest.expired()) {
            auto result = co_await RunAttempt({weakRequest, fullscanLimit});
            if (weakRequest.expired()) {
                co_return;
            }
            if (auto* rows = std::get_if<size_t>(&result)) {
                if (AnswerTime) {
                    AnswerTime->Add((TInstant::Now() - sentTime).MilliSeconds());
                }
                Send(ParentId, NActors::NewEvent<TEvLookupResult>(std::move(weakRequest), *rows, fullscanLimit));
                co_return;
            }
            if (auto* error = std::get_if<NConnector::NApi::TError>(&result)) {
                SendError(*error);
                co_return;
            }

            const auto& status = std::get<NYdbGrpc::TGrpcStatus>(result);
            const auto delay = retryState->GetNextRetryDelay(status);
            if (!delay) {
                SendError(NConnector::ErrorFromGRPCStatus(status));
                co_return;
            }
            YQL_CLOG(WARN, ProviderGeneric) << "ActorId=" << SelfId() << " Got retryable GRPC error from Connector: "
                                            << status.ToDebugString() << ", retry scheduled in " << *delay;
            {
                auto guard = Guard(*Alloc);
                auto request = weakRequest.lock();
                if (!request) {
                    co_return;
                }
                // A keyed retry requests every key again. A key missing on retry must have no payload.
                if (fullscanLimit > 0) {
                    request->erase(request->begin(), request->end());
                } else {
                    for (auto& [_, value] : *request) {
                        value = NUdf::TUnboxedValue();
                    }
                }
            }
            co_await AsyncSleepFor(*delay);
        }
    }

    NActors::async<TAttemptResult> RunAttempt(TLookupAttempt state) {
        NConnector::NApi::TReadSplitsRequest readRequest;
        {
            TGenericCredentials credentials;
            try {
                credentials = co_await AwaitResult(CredentialsProvider->AsyncCredentials());
            } catch (const std::exception& e) {
                co_return NYdbGrpc::TGrpcStatus(grpc::UNAVAILABLE, e.what());
            }

            const auto startCycleCount = GetCycleCountFast();
            NConnector::NApi::TListSplitsRequest splitRequest;
            FillSelect(*splitRequest.add_selects(), state, std::move(credentials));
            splitRequest.Setmax_split_count(1);
            auto listFuture = Connector->ListSplits(splitRequest, RequestTimeout);
            if (CpuTime) {
                CpuTime->Add(GetCpuTimeDelta(startCycleCount).MicroSeconds());
            }
            auto list = co_await AwaitResult(std::move(listFuture));
            if (!list.Status.Ok()) {
                co_return std::move(list.Status);
            }
            Y_ENSURE(list.Iterator);
            auto split = co_await AwaitResult(list.Iterator->ReadNext());
            if (!split.Status.Ok()) {
                co_return std::move(split.Status);
            }
            Y_ENSURE(split.Response && split.Response->splits_size() == 1, "Expected one split");
            *readRequest.add_splits() = std::move(*split.Response->mutable_splits(0));
        }

        *readRequest.mutable_data_source_instance() = LookupSource.data_source_instance();
        readRequest.Setformat(NConnector::NApi::TReadSplitsRequest::ARROW_IPC_STREAMING);
        readRequest.set_filtering(state.FullscanLimit > 0 ? NConnector::NApi::TReadSplitsRequest::FILTERING_OPTIONAL
                                                        : NConnector::NApi::TReadSplitsRequest::FILTERING_MANDATORY);
        NConnector::TIteratorResult<NConnector::IReadSplitsStreamIterator> stream;
        try {
            *readRequest.mutable_data_source_instance()->mutable_credentials() = co_await AwaitResult(CredentialsProvider->AsyncCredentials());
            stream = co_await AwaitResult(Connector->ReadSplits(readRequest, RequestTimeout));
        } catch (const std::exception& e) {
            co_return NYdbGrpc::TGrpcStatus(grpc::UNAVAILABLE, e.what());
        }
        if (!stream.Status.Ok()) {
            co_return std::move(stream.Status);
        }
        Y_ENSURE(stream.Iterator);
        while (!state.Request.expired() && (state.FullscanLimit == 0 || state.ResultRows < state.FullscanLimit)) {
            auto chunk = co_await AwaitResult(stream.Iterator->ReadNext());
            if (!chunk.Status.Ok()) {
                if (NConnector::GrpcStatusEndOfStream(chunk.Status)) {
                    break;
                }
                co_return std::move(chunk.Status);
            }
            Y_ENSURE(chunk.Response);
            if (!NConnector::IsSuccess(*chunk.Response)) {
                co_return chunk.Response->Geterror();
            }
            ProcessReceivedData(*chunk.Response, state);
        }
        co_return state.ResultRows;
    }

    void ProcessReceivedData(const NConnector::NApi::TReadSplitsResponse& resp, TLookupAttempt& state) {
        auto startCycleCount = GetCycleCountFast();
        Y_ENSURE(resp.payload_case() == NConnector::NApi::TReadSplitsResponse::PayloadCase::kArrowIpcStreaming);
        if (ResultChunks) {
            ResultChunks->Inc();
            if (resp.has_stats()) {
                ResultRows->Add(resp.stats().rows());
                ResultBytes->Add(resp.stats().bytes());
            }
        }
        auto guard = Guard(*Alloc);
        auto request = state.Request.lock();
        if (!request) {
            YQL_CLOG(DEBUG, ProviderGeneric) << "ActorId=" << SelfId() << " ProcessReceivedData: parent MIA";
            return;
        }
        NKikimr::NArrow::NSerialization::TSerializerContainer deser =
            NKikimr::NArrow::NSerialization::TSerializerContainer::GetDefaultSerializer();   // todo move to class' member
        Y_ENSURE(!resp.arrow_ipc_streaming().empty());
        const auto& data = deser->Deserialize(resp.arrow_ipc_streaming());
        Y_ENSURE(data.ok(), data.status().ToString());
        const auto& value = data.ValueOrDie();
        Y_ENSURE(
            static_cast<ui32>(value->num_columns()) == ColumnDestinations.size(), value->num_columns() << " == " << ColumnDestinations.size());
        std::vector<NKikimr::NMiniKQL::TUnboxedValueVector> columns(ColumnDestinations.size());
        for (size_t i = 0; i != columns.size(); ++i) {
            Y_ENSURE(
                value->column_name(i) ==
                (ColumnDestinations[i].first == EColumnDestination::Key ? KeyType : PayloadType)->GetMemberName(ColumnDestinations[i].second));
            columns[i] = NArrow::ExtractUnboxedValues(value->column(i), SelectResultType->GetMemberType(i), HolderFactory);
        }

        auto height = columns[0].size();
        Y_DEBUG_ABORT_UNLESS(state.FullscanLimit == 0 || state.FullscanLimit > state.ResultRows);
        if (state.FullscanLimit > 0 && height > state.FullscanLimit - state.ResultRows) {
            YQL_CLOG(WARN, ProviderGeneric) << "ActorId=" << SelfId() << " YQ-5124 Workaround for unimplemented LIMIT invoked " << height
                                            << " > " << state.FullscanLimit << " - " << state.ResultRows;
            height = state.FullscanLimit - state.ResultRows;
        }
        state.ResultRows += height;
        for (size_t i = 0; i != height; ++i) {
            NUdf::TUnboxedValue* keyItems;
            NUdf::TUnboxedValue key = HolderFactory.CreateDirectArrayHolder(KeyType->GetMembersCount(), keyItems);
            NUdf::TUnboxedValue* outputItems;
            NUdf::TUnboxedValue output = HolderFactory.CreateDirectArrayHolder(PayloadType->GetMembersCount(), outputItems);
            for (size_t j = 0; j != columns.size(); ++j) {
                (ColumnDestinations[j].first == EColumnDestination::Key ? keyItems : outputItems)[ColumnDestinations[j].second] = columns[j][i];
            }

            NUdf::TUnboxedValue* v;
            if (state.FullscanLimit > 0) {
                auto [it, _] = request->emplace(key, NUdf::TUnboxedValue{});
                v = &(it->second);
            } else if (auto it = request->find(key); it != request->end()) {
                v = &(it->second);
            } else {
                continue;
            }
            if (IsMultiMatches) {
                *v = HolderFactory.CreateDirectListHolder(
                    (*v ? *NKikimr::NMiniKQL::GetDefaultListRepresentation(*v) : NKikimr::NMiniKQL::TDefaultListRepresentation{})
                        .Append(std::move(output)));
            } else {
                *v = std::move(output);   // duplicates will be overwritten
            }
        }
        if (CpuTime) {
            CpuTime->Add(GetCpuTimeDelta(startCycleCount).MicroSeconds());
        }
    }

private:
    enum class EColumnDestination {
        Key,
        Output
    };

    std::vector<std::pair<EColumnDestination, size_t>> CreateColumnDestination() {
        THashMap<TStringBuf, size_t> keyColumns;
        for (ui32 i = 0; i != KeyType->GetMembersCount(); ++i) {
            keyColumns[KeyType->GetMemberName(i)] = i;
        }
        THashMap<TStringBuf, size_t> outputColumns;
        for (ui32 i = 0; i != PayloadType->GetMembersCount(); ++i) {
            outputColumns[PayloadType->GetMemberName(i)] = i;
        }

        std::vector<std::pair<EColumnDestination, size_t>> result(SelectResultType->GetMembersCount());
        for (size_t i = 0; i != result.size(); ++i) {
            if (const auto* p = keyColumns.FindPtr(SelectResultType->GetMemberName(i))) {
                result[i] = { EColumnDestination::Key, *p };
            } else if (const auto* p = outputColumns.FindPtr(SelectResultType->GetMemberName(i))) {
                result[i] = { EColumnDestination::Output, *p };
            } else {
                Y_ABORT();
            }
        }
        return result;
    }

    void AddClause(NConnector::NApi::TPredicate::TDisjunction& disjunction, ui32 columnsCount, const NUdf::TUnboxedValue& keys) {
        NConnector::NApi::TPredicate::TConjunction& conjunction = *disjunction.mutable_operands()->Add()->mutable_conjunction();
        for (ui32 c = 0; c != columnsCount; ++c) {
            NConnector::NApi::TPredicate::TComparison& eq = *conjunction.mutable_operands()->Add()->mutable_comparison();
            eq.set_operation(NConnector::NApi::TPredicate::TComparison::EOperation::TPredicate_TComparison_EOperation_EQ);
            eq.mutable_left_value()->set_column(TString(KeyType->GetMemberName(c)));
            auto rightTypedValue = eq.mutable_right_value()->mutable_typed_value();
            ExportTypeToProto(KeyType->GetMemberType(c), *rightTypedValue->mutable_type());
            ExportValueToProto(KeyType->GetMemberType(c), keys.GetElement(c), *rightTypedValue->mutable_value());
        }
    }

    void FillSelect(NConnector::NApi::TSelect& select, const TLookupAttempt& state, TGenericCredentials&& credentials) {
        auto guard = Guard(*Alloc);
        auto request = state.Request.lock();
        Y_ENSURE(request, "Actor destroyed");

        auto dsi = LookupSource.data_source_instance();
        *dsi.mutable_credentials() = std::move(credentials);
        *select.mutable_data_source_instance() = std::move(dsi);

        for (ui32 i = 0; i != SelectResultType->GetMembersCount(); ++i) {
            auto c = select.mutable_what()->add_items()->mutable_column();
            c->Setname((TString(SelectResultType->GetMemberName(i))));
            ExportTypeToProto(SelectResultType->GetMemberType(i), *c->mutable_type());
        }

        select.mutable_from()->Settable(LookupSource.table());

        if (state.FullscanLimit > 0) {
            auto& limit = *select.mutable_limit();
            limit.set_limit(state.FullscanLimit);
            limit.set_offset(0);
            return;
        }

        NConnector::NApi::TPredicate::TDisjunction disjunction;
        for (const auto& [keys, _] : *request) {
            AddClause(disjunction, KeyType->GetMembersCount(), keys);
        }
        auto& keys = request->begin()->first;   // request is never empty
        // Pad query with dummy clauses to improve caching
        for (ui32 nRequests = request->size(); !IsPowerOf2(nRequests) && nRequests < MaxKeysInRequest; ++nRequests) {
            AddClause(disjunction, KeyType->GetMembersCount(), keys);
        }
        *select.mutable_where()->mutable_filter_typed()->mutable_disjunction() = disjunction;
    }

private:
    NConnector::IClient::TPtr Connector;
    TGenericCredentialsProvider::TPtr CredentialsProvider;
    const NActors::TActorId ParentId;
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;
    std::shared_ptr<TKeyTypeHelper> KeyTypeHelper;
    const Generic::TLookupSource LookupSource;
    const NKikimr::NMiniKQL::TStructType* const KeyType;
    const NKikimr::NMiniKQL::TStructType* const PayloadType;
    const NKikimr::NMiniKQL::TStructType* const SelectResultType;   // columns from KeyType + PayloadType
    const NKikimr::NMiniKQL::THolderFactory& HolderFactory;
    const std::vector<std::pair<EColumnDestination, size_t>> ColumnDestinations;
    const size_t MaxKeysInRequest;
    const bool IsMultiMatches;
    ILookupRetryPolicy::TPtr RetryPolicy;
    ::NMonitoring::TDynamicCounters::TCounterPtr Count;
    ::NMonitoring::TDynamicCounters::TCounterPtr Fullscans;
    ::NMonitoring::TDynamicCounters::TCounterPtr Keys;
    ::NMonitoring::TDynamicCounters::TCounterPtr ResultRows;
    ::NMonitoring::TDynamicCounters::TCounterPtr ResultBytes;
    ::NMonitoring::TDynamicCounters::TCounterPtr ResultChunks;
    ::NMonitoring::TDynamicCounters::TCounterPtr AnswerTime;
    ::NMonitoring::TDynamicCounters::TCounterPtr CpuTime;
    ::NMonitoring::TDynamicCounters::TCounterPtr InFlight;
    static constexpr size_t MaxSupportedFullscanRequest = 5000;   // todo: consider making tweakable
};

std::pair<NYql::NDq::IDqAsyncLookupSource*, NActors::IActor*> CreateGenericLookupActor(NConnector::IClient::TPtr connectorClient,
    IStructuredTokenCredentialsFactory::TPtr credentialsFactory, NActors::TActorId parentId, ::NMonitoring::TDynamicCounterPtr taskCounters,
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc, std::shared_ptr<IDqAsyncLookupSource::TKeyTypeHelper> keyTypeHelper,
    Generic::TLookupSource&& lookupSource, const NKikimr::NMiniKQL::TStructType* keyType, const NKikimr::NMiniKQL::TStructType* payloadType,
    const NKikimr::NMiniKQL::TTypeEnvironment& typeEnv, const NKikimr::NMiniKQL::THolderFactory& holderFactory, const size_t maxKeysInRequest,
    const THashMap<TString, TString>& secureParams, const bool isMultiMatches)
{
    auto genericCredentials =
        NYql::NDq::CreateGenericCredentialsProvider(secureParams.Value(lookupSource.GetTokenName(), TString()), credentialsFactory);
    auto guard = Guard(*alloc);
    const auto actor = new TGenericLookupActor(connectorClient, std::move(genericCredentials), std::move(parentId), taskCounters, alloc,
        keyTypeHelper, std::move(lookupSource), keyType, payloadType, typeEnv, holderFactory, maxKeysInRequest, isMultiMatches);
    return { actor, actor };
}

}   // namespace NYql::NDq
