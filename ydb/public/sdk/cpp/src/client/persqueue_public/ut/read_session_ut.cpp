#include <ydb/public/sdk/cpp/src/client/persqueue_public/ut/ut_utils/ut_utils.h>

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/logger/log.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/adapters/executor/executor.h>
#include <ydb/public/sdk/cpp/src/client/persqueue_public/persqueue.h>
#include <ydb/public/sdk/cpp/src/client/persqueue_public/impl/read_session.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/reader_metrics.h>
#include <ydb/public/sdk/cpp/src/library/kafka/kafka_messages_int.h>
#include <ydb/public/sdk/cpp/src/library/kafka/kafka_records.h>

#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>
#include <ydb/public/sdk/cpp/tests/integration/topic/utils/managed_executor.h>

#include <library/cpp/streams/zstd/zstd.h>
#include <library/cpp/testing/gmock_in_unittest/gmock.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/threading/future/core/future.h>

#include <util/stream/zlib.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

using namespace NYdb;
using namespace NYdb::NPersQueue;
using IExecutor = NYdb::IExecutor;
using namespace ::testing; // Google mock.

#define UNIT_ASSERT_EVENT_TYPE(event, type)                 \
    UNIT_ASSERT_C(                                          \
                  std::holds_alternative<type>(event),      \
                  "Real event got: " << DebugString(event)) \
    /**/

#define UNIT_ASSERT_NOT_EVENT_TYPE(event, type)             \
    UNIT_ASSERT_C(                                          \
                  !std::holds_alternative<type>(event),     \
                  "Real event got: " << DebugString(event)) \
    /**/

TString Compress(const TString& sourceData, Ydb::PersQueue::V1::Codec codec = Ydb::PersQueue::V1::CODEC_GZIP) {
    if (codec == Ydb::PersQueue::V1::CODEC_RAW || codec == Ydb::PersQueue::V1::CODEC_UNSPECIFIED) {
        return sourceData;
    }

    TString compressed;
    TStringOutput out(compressed);
    THolder<IOutputStream> coder;
    switch (codec) {
    case Ydb::PersQueue::V1::CODEC_GZIP:
        coder = MakeHolder<TZLibCompress>(&out, ZLib::GZip);
        break;
    case Ydb::PersQueue::V1::CODEC_LZOP:
        throw yexception() << "LZO codec is disabled";
        break;
    case Ydb::PersQueue::V1::CODEC_ZSTD:
        coder = MakeHolder<TZstdCompress>(&out);
        break;
    default:
        UNIT_ASSERT(false);
    }
    coder->Write(sourceData);
    coder->Finish();
    return compressed;
}

template <class TRequest, class TResponse>
struct TMockProcessorFactory : public ISessionConnectionProcessorFactory<TRequest, TResponse> {
    using IFactory = ISessionConnectionProcessorFactory<TRequest, TResponse>;

    virtual ~TMockProcessorFactory() {
        Wait();
    }

    void CreateProcessor( // ISessionConnectionProcessorFactory method.
        typename IFactory::TConnectedCallback callback,
        const TRpcRequestSettings& requestSettings,
        NYdbGrpc::IQueueClientContextPtr connectContext,
        TDuration connectTimeout,
        NYdbGrpc::IQueueClientContextPtr connectTimeoutContext,
        typename IFactory::TConnectTimeoutCallback connectTimeoutCallback,
        TDuration connectDelay,
        NYdbGrpc::IQueueClientContextPtr connectDelayOperationContext) override
    {
        UNIT_ASSERT_C(!ConnectedCallback, "Only one connect at a time is expected");
        UNIT_ASSERT_C(!ConnectTimeoutCallback, "Only one connect at a time is expected");
        ConnectedCallback = callback;
        ConnectTimeoutCallback = connectTimeoutCallback;

        Y_UNUSED(requestSettings);
        UNIT_ASSERT(connectContext);
        UNIT_ASSERT(connectTimeout);
        UNIT_ASSERT(connectTimeoutContext);
        UNIT_ASSERT(connectTimeoutCallback);
        UNIT_ASSERT(!connectDelay || connectDelayOperationContext);

        Contexts = {connectContext, connectTimeoutContext, connectDelayOperationContext};
        ConnectDelay = connectDelay;
        OnCreateProcessor(++CreateCallsCount);
    }

    MOCK_METHOD(void, ValidateConnectTimeout, (TDuration), ());

    // Handler is called in CreateProcessor() method after parameter validation.
    MOCK_METHOD(void, OnCreateProcessor, (size_t callNumber)); // 1-based

    // Actions to use in OnCreateProcessor handler:
    void CreateProcessor(typename IFactory::IProcessor::TPtr processor, bool sync = false) { // Success.
        UNIT_ASSERT(ConnectedCallback);
        auto cb = std::move(ConnectedCallback);
        ConnectedCallback = nullptr;
        ConnectTimeoutCallback = nullptr;
        if (sync) {
            return cb(TPlainStatus(), std::move(processor));
        }
        with_lock (Lock) {
            CallbackFutures.push(std::async(std::launch::async, std::move(cb), TPlainStatus(), processor));
        }
    }

    void FailCreation(EStatus status = EStatus::INTERNAL_ERROR, const TString& message = {}, bool sync = false) { // Fail.
        UNIT_ASSERT(ConnectedCallback);
        auto cb = std::move(ConnectedCallback);
        ConnectedCallback = nullptr;
        ConnectTimeoutCallback = nullptr;
        if (sync) {
            return cb(TPlainStatus(status, message), {});
        }
        with_lock (Lock) {
            CallbackFutures.push(std::async(std::launch::async, std::move(cb), TPlainStatus(status, message), nullptr));
        }
    }

    void Timeout() { // Timeout.
        UNIT_ASSERT(ConnectTimeoutCallback);
        auto cb = std::move(ConnectTimeoutCallback);
        ConnectedCallback = nullptr;
        ConnectTimeoutCallback = nullptr;
        with_lock (Lock) {
            CallbackFutures.push(std::async(std::launch::async, std::move(cb), true));
        }
    }

    void CreateAndThenTimeout(typename IFactory::IProcessor::TPtr processor) {
        UNIT_ASSERT(ConnectedCallback);
        UNIT_ASSERT(ConnectTimeoutCallback);
        auto cb2 = [cbt = std::move(ConnectTimeoutCallback), cb = std::move(ConnectedCallback), processor]() mutable {
            cb(TPlainStatus(), std::move(processor));
            cbt(true);
        };
        ConnectedCallback = nullptr;
        ConnectTimeoutCallback = nullptr;
        with_lock (Lock) {
            CallbackFutures.push(std::async(std::launch::async, std::move(cb2)));
        }
    }

    void FailAndThenTimeout(EStatus status = EStatus::INTERNAL_ERROR, const TString& message = {}) {
        UNIT_ASSERT(ConnectedCallback);
        UNIT_ASSERT(ConnectTimeoutCallback);
        auto cb2 = [cbt = std::move(ConnectTimeoutCallback), cb = std::move(ConnectedCallback), status, message]() mutable {
            cb(TPlainStatus(status, message), nullptr);
            cbt(true);
        };
        ConnectedCallback = nullptr;
        ConnectTimeoutCallback = nullptr;
        with_lock (Lock) {
            CallbackFutures.push(std::async(std::launch::async, std::move(cb2)));
        }
    }

    void TimeoutAndThenCreate(typename IFactory::IProcessor::TPtr processor) {
        UNIT_ASSERT(ConnectedCallback);
        UNIT_ASSERT(ConnectTimeoutCallback);
        auto cb2 = [cbt = std::move(ConnectTimeoutCallback), cb = std::move(ConnectedCallback), processor]() mutable {
            cbt(true);
            cb(TPlainStatus(), std::move(processor));
        };
        ConnectedCallback = nullptr;
        ConnectTimeoutCallback = nullptr;
        with_lock (Lock) {
            CallbackFutures.push(std::async(std::launch::async, std::move(cb2)));
        }
    }

    void Wait() {
        std::queue<std::future<void>> futuresQueue;
        with_lock (Lock) {
            CallbackFutures.swap(futuresQueue);
        }
        while (!futuresQueue.empty()) {
            futuresQueue.front().wait();
            futuresQueue.pop();
        }
    }

    void Validate() {
        UNIT_ASSERT(CallbackFutures.empty());
        ConnectedCallback = nullptr;
        ConnectTimeoutCallback = nullptr;
    }

    std::atomic<size_t> CreateCallsCount = 0;
    std::array<std::weak_ptr<NYdbGrpc::IQueueClientContext>, 3> Contexts;
    TDuration ConnectDelay;

private:
    TAdaptiveLock Lock;
    typename IFactory::TConnectedCallback ConnectedCallback;
    typename IFactory::TConnectTimeoutCallback ConnectTimeoutCallback;
    std::queue<std::future<void>> CallbackFutures;
};

// A stream whose responses the test hands to the pending read, on the test's thread. Records what the
// client writes.
template <class TRequest, class TResponse>
class TManualReadProcessor : public TMockProcessorFactory<TRequest, TResponse>::IProcessor {
    using TReadCallback = typename NYdbGrpc::IStreamRequestReadProcessor<TResponse>::TReadCallback;
    using TWriteCallback = typename NYdbGrpc::IStreamRequestReadWriteProcessor<TRequest, TResponse>::TWriteCallback;

public:
    void Read(TResponse* dst, TReadCallback callback) override {
        UNIT_ASSERT(!Callback);
        Dst = dst;
        Callback = std::move(callback);
    }

    void Respond(TResponse response, NYdbGrpc::TGrpcStatus status = {}) {
        UNIT_ASSERT(Callback);
        *Dst = std::move(response);
        std::exchange(Callback, {})(std::move(status));
    }

    void Cancel() override {
        Callback = {};
    }

    void ReadInitialMetadata(std::unordered_multimap<std::string, std::string>*, TReadCallback) override {
        UNIT_FAIL("Unexpected metadata read");
    }

    void Finish(TReadCallback) override {
        UNIT_FAIL("Unexpected finish");
    }

    void AddFinishedCallback(TReadCallback) override {
        UNIT_FAIL("Unexpected finished callback");
    }

    void Write(TRequest&& request, TWriteCallback callback) override {
        UNIT_ASSERT(!callback);
        Requests.push_back(std::move(request));
    }

    std::vector<TRequest> Requests;

private:
    TResponse* Dst = nullptr;
    TReadCallback Callback;
};

struct TMockReadSessionProcessor : public TMockProcessorFactory<Ydb::PersQueue::V1::MigrationStreamingReadClientMessage, Ydb::PersQueue::V1::MigrationStreamingReadServerMessage>::IProcessor {
    // Request to read.
    struct TClientReadInfo {
        TReadCallback Callback;
        Ydb::PersQueue::V1::MigrationStreamingReadServerMessage* Dst;

        operator bool() const {
            return Dst != nullptr;
        }
    };

    // Response from server.
    struct TServerReadInfo {
        NYdbGrpc::TGrpcStatus Status;
        Ydb::PersQueue::V1::MigrationStreamingReadServerMessage Response;

        TServerReadInfo& Failure(grpc::StatusCode status = grpc::StatusCode::UNAVAILABLE, const TString& message = {}, bool internal = false) {
            Status.GRpcStatusCode = status;
            Status.InternalError = internal;
            Status.Msg = message;
            return *this;
        }

        TServerReadInfo& InitResponse(const TString& sessionId) {
            Response.mutable_init_response()->set_session_id(sessionId);
            return *this;
        }

        TServerReadInfo& CreatePartitionStream(const TString& topic = "TestTopic", const TString& cluster = "TestCluster", const ui64 partition = 1, const ui64 assignId = 1, ui64 readOffset = 0, ui64 endOffset = 0) {
            auto* req = Response.mutable_assigned();
            req->mutable_topic()->set_path(topic);
            req->set_cluster(cluster);
            req->set_partition(partition);
            req->set_assign_id(assignId);
            req->set_read_offset(readOffset);
            req->set_end_offset(endOffset);
            return *this;
        }

        TServerReadInfo& ReleasePartitionStream(const TString& topic = "TestTopic", const TString& cluster = "TestCluster", const ui64 partition = 1, const ui64 assignId = 1, ui64 commitOffset = 0, bool forceful = false) {
            auto* req = Response.mutable_release();
            req->mutable_topic()->set_path(topic);
            req->set_cluster(cluster);
            req->set_partition(partition);
            req->set_assign_id(assignId);
            req->set_commit_offset(commitOffset);
            req->set_forceful_release(forceful);
            return *this;
        }

        TServerReadInfo& ForcefulReleasePartitionStream(const TString& topic = "TestTopic", const TString& cluster = "TestCluster", const ui64 partition = 1, const ui64 assignId = 1, ui64 commitOffset = 0) {
            return ReleasePartitionStream(topic, cluster, partition, assignId, commitOffset, true);
        }

        // Data helpers.
        TServerReadInfo& PartitionData(const ui64 cookie, const TString& topic = "TestTopic", const TString& cluster = "TestCluster", const ui64 partition = 1, const ui64 assignId = 1) {
            auto* req = Response.mutable_data_batch()->add_partition_data();
            req->mutable_topic()->set_path(topic);
            req->set_cluster(cluster);
            req->set_partition(partition);
            auto* cookieMsg = req->mutable_cookie();
            cookieMsg->set_assign_id(assignId);
            cookieMsg->set_partition_cookie(cookie);
            return *this;
        }

        TServerReadInfo& Batch(const TString& sourceId, TInstant writeTimestamp = TInstant::MilliSeconds(42), const TString& ip = "::1", const std::vector<std::pair<TString, TString>>& extraFields = {}) {
            const int lastPartitionData = Response.data_batch().partition_data_size();
            UNIT_ASSERT(lastPartitionData > 0);
            auto* partitionData = Response.mutable_data_batch()->mutable_partition_data(lastPartitionData - 1);
            auto* req = partitionData->add_batches();
            req->set_source_id(sourceId);
            req->set_write_timestamp_ms(writeTimestamp.MilliSeconds());
            req->set_ip(ip);
            for (auto&& [k, v] : extraFields) {
                auto* kv = req->add_extra_fields();
                kv->set_key(k);
                kv->set_value(v);
            }
            return *this;
        }

        TServerReadInfo& Message(ui64 offset, const TString& data, Ydb::PersQueue::V1::Codec codec, ui64 seqNo = 1, TInstant createTimestamp = TInstant::MilliSeconds(42)) {
            const int lastPartitionData = Response.data_batch().partition_data_size();
            UNIT_ASSERT(lastPartitionData > 0);
            auto* partitionData = Response.mutable_data_batch()->mutable_partition_data(lastPartitionData - 1);
            const int lastBatch = partitionData->batches_size();
            UNIT_ASSERT(lastBatch > 0);
            auto* batch = partitionData->mutable_batches(lastBatch - 1);
            auto* req = batch->add_message_data();
            req->set_offset(offset);
            req->set_seq_no(seqNo);
            req->set_create_timestamp_ms(createTimestamp.MilliSeconds());
            req->set_data(data);
            req->set_codec(codec);
            return *this;
        }

        TServerReadInfo& CompressMessage(ui64 offset, const TString& sourceData, Ydb::PersQueue::V1::Codec codec = Ydb::PersQueue::V1::CODEC_GZIP, ui64 seqNo = 1, TInstant createTimestamp = TInstant::MilliSeconds(42)) {
            return Message(offset, Compress(sourceData, codec), codec, seqNo, createTimestamp);
        }

        TServerReadInfo& BrokenCompressMessage(ui64 offset, const TString& sourceData, Ydb::PersQueue::V1::Codec codec = Ydb::PersQueue::V1::CODEC_GZIP, ui64 seqNo = 1, TInstant createTimestamp = TInstant::MilliSeconds(42)) {
            return Message(offset, "broken_header_" + Compress(sourceData, codec), codec, seqNo, createTimestamp);
        }


        TServerReadInfo& PartitionStreamStatus(ui64 committedOffset, ui64 endOffset, TInstant writeWatermark, const TString& topic = "TestTopic", const TString& cluster = "TestCluster", const ui64 partition = 1, const ui64 assignId = 1) {
            auto* req = Response.mutable_partition_status();
            req->mutable_topic()->set_path(topic);
            req->set_cluster(cluster);
            req->set_partition(partition);
            req->set_assign_id(assignId);
            req->set_committed_offset(committedOffset);
            req->set_end_offset(endOffset);
            req->set_write_watermark_ms(writeWatermark.MilliSeconds());
            return *this;
        }

        TServerReadInfo& CommitAcknowledgement(ui64 cookie, ui64 assignId = 1) {
            auto* req = Response.mutable_committed();
            auto* cookieInfo = req->add_cookies();
            cookieInfo->set_partition_cookie(cookie);
            cookieInfo->set_assign_id(assignId);
            return *this;
        }
    };

    ~TMockReadSessionProcessor() {
        Wait();
    }

    void Cancel() override {
    }

    void ReadInitialMetadata(std::unordered_multimap<std::string, std::string>* metadata, TReadCallback callback) override {
        Y_UNUSED(metadata);
        Y_UNUSED(callback);
        UNIT_ASSERT_C(false, "This method is not expected to be called");
    }

    void Finish(TReadCallback callback) override {
        Y_UNUSED(callback);
        UNIT_ASSERT_C(false, "This method is not expected to be called");
    }

    void AddFinishedCallback(TReadCallback callback) override {
        Y_UNUSED(callback);
        UNIT_ASSERT_C(false, "This method is not expected to be called");
    }

    void Read(Ydb::PersQueue::V1::MigrationStreamingReadServerMessage* response, TReadCallback callback) override {
        with_lock (Lock) {
            UNIT_ASSERT(!ActiveRead);
            ActiveRead.Callback = std::move(callback);
            ActiveRead.Dst = response;
            if (!ReadResponses.empty()) {
                StartProcessReadImpl();
            }
        }
    }

    void Write(Ydb::PersQueue::V1::MigrationStreamingReadClientMessage&& request, TWriteCallback callback) override {
        UNIT_ASSERT(!callback); // Read session doesn't set callbacks.
        switch (request.request_case()) {
        case Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::kInitRequest:
            OnInitRequest(request.init_request());
            break;
        case Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::kRead:
            OnReadRequest(request.read());
            break;
        case Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::kStartRead:
            OnStartReadRequest(request.start_read());
            break;
        case Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::kCommit:
            OnCommitRequest(request.commit());
            break;
        case Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::kReleased:
            OnReleasedRequest(request.released());
            break;
        case Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::kStatus:
            OnStatusRequest(request.status());
            break;
        case Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::REQUEST_NOT_SET:
            UNIT_ASSERT_C(false, "Invalid request");
            break;
        }
    }

    MOCK_METHOD(void, OnInitRequest, (const Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::InitRequest&), ());
    MOCK_METHOD(void, OnReadRequest, (const Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::Read&), ());
    MOCK_METHOD(void, OnStartReadRequest, (const Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::StartRead&), ());
    MOCK_METHOD(void, OnCommitRequest, (const Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::Commit&), ());
    MOCK_METHOD(void, OnReleasedRequest, (const Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::Released&), ());
    MOCK_METHOD(void, OnStatusRequest, (const Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::Status&), ());

    void Wait() {
        std::queue<std::future<void>> callbackFutures;
        with_lock (Lock) {
            CallbackFutures.swap(callbackFutures);
        }

        while (!callbackFutures.empty()) {
            callbackFutures.front().wait();
            callbackFutures.pop();
        }
    }

    void Validate() {
        with_lock (Lock) {
            UNIT_ASSERT(ReadResponses.empty());
            UNIT_ASSERT(CallbackFutures.empty());

            ActiveRead = TClientReadInfo{};
        }
    }


    void ProcessRead() {
        NYdbGrpc::TGrpcStatus status;
        TReadCallback callback;
        with_lock (Lock) {
            *ActiveRead.Dst = ReadResponses.front().Response;
            ActiveRead.Dst = nullptr;
            status = std::move(ReadResponses.front().Status);
            ReadResponses.pop();
            callback = std::move(ActiveRead.Callback);
        }
        callback(std::move(status));
    }

    void StartProcessReadImpl() {
        CallbackFutures.push(std::async(std::launch::async, &TMockReadSessionProcessor::ProcessRead, this));
    }

    void AddServerResponse(TServerReadInfo result) {
        bool hasActiveRead = false;
        with_lock (Lock) {
            ReadResponses.emplace(std::move(result));
            if (ActiveRead) {
                hasActiveRead = true;
            }
        }
        if (hasActiveRead) {
            ProcessRead();
        }
    }


    TAdaptiveLock Lock;
    TClientReadInfo ActiveRead;
    std::queue<TServerReadInfo> ReadResponses;
    std::queue<std::future<void>> CallbackFutures;
};

// Class for testing read session impl
// with mocks.
class TReadSessionImplTestSetup {
public:
    // Types
    using IReadSessionConnectionProcessorFactory = ISessionConnectionProcessorFactory<Ydb::PersQueue::V1::MigrationStreamingReadClientMessage, Ydb::PersQueue::V1::MigrationStreamingReadServerMessage>;
    using TMockProcessorFactory = ::TMockProcessorFactory<Ydb::PersQueue::V1::MigrationStreamingReadClientMessage, Ydb::PersQueue::V1::MigrationStreamingReadServerMessage>;


    struct TFakeContext : public NYdbGrpc::IQueueClientContext {
        IQueueClientContextPtr CreateContext() override {
            return std::make_shared<TFakeContext>();
        }

        grpc::CompletionQueue* CompletionQueue() override {
            UNIT_ASSERT_C(false, "This method is not expected to be called");
            return nullptr;
        }

        bool IsCancelled() const override {
            UNIT_ASSERT_C(false, "This method is not expected to be called");
            return false;
        }

        bool Cancel() override {
            return false;
        }

        void SubscribeCancel(std::function<void()>) override {
            UNIT_ASSERT_C(false, "This method is not expected to be called");
        }
    };

    // Methods
    TReadSessionImplTestSetup();
    ~TReadSessionImplTestSetup() noexcept(false); // Performs extra validation and UNIT_ASSERTs

    TSingleClusterReadSessionImpl* GetSession();

    std::shared_ptr<TReadSessionEventsQueue> GetEventsQueue();
    ::IExecutor::TPtr GetDefaultExecutor();

    void SuccessfulInit(bool flag = true);
    TPartitionStream::TPtr CreatePartitionStream(const TString& topic = "TestTopic", const TString& cluster = "TestCluster", ui64 partition = 1, ui64 assignId = 1);

    // Assertions.
    void AssertNoEvents();

public:
    // Members
    TReadSessionSettings Settings;
    TString ClusterName = "cluster";
    TLog Log = CreateLogBackend("cerr");
    std::shared_ptr<TReadSessionEventsQueue> EventsQueue;
    std::shared_ptr<TFakeContext> FakeContext = std::make_shared<TFakeContext>();
    std::shared_ptr<TMockProcessorFactory> MockProcessorFactory = std::make_shared<TMockProcessorFactory>();
    TIntrusivePtr<TMockReadSessionProcessor> MockProcessor = MakeIntrusive<TMockReadSessionProcessor>();
    ui64 PartitionIdStart = 1;
    ui64 PartitionIdStep = 1;
    typename TSingleClusterReadSessionImpl::TPtr Session;
    std::shared_ptr<TCallbackContext<TSingleClusterReadSessionImpl>> CbContext;
    std::shared_ptr<TThreadPool> ThreadPool;
    ::IExecutor::TPtr DefaultExecutor;
};

class TReorderingExecutor : public ::IExecutor {
public:
    TReorderingExecutor(size_t cycleCount = 2, ::IExecutor::TPtr executor = CreateThreadPoolExecutor(1))
        : CycleCount(cycleCount)
        , Executor(std::move(executor))
    {
    }

    bool IsAsync() const override {
        return Executor->IsAsync();
    }

    void Post(TFunction&& f) override {
        with_lock (Lock) {
            Cerr << "Post function" << Endl;
            ++TasksAdded;
            if (Functions.empty()) {
                Functions.reserve(CycleCount);
            }
            Functions.emplace_back(std::move(f));
            if (Functions.size() == CycleCount) {
                Executor->Post([functions = std::move(Functions)]() {
                    for (auto i = functions.rbegin(), end = functions.rend(); i != end; ++i) {
                        (*i)();
                    }
                });
                Functions.clear();
            }
        }
    }

    void DoStart() override {
        Executor->Start();
    }

    void Stop() override {
        Executor->Stop();
    }

    size_t GetTasksAdded() {
        with_lock (Lock) {
            return TasksAdded;
        }
    }

private:
    TAdaptiveLock Lock;
    size_t CycleCount;
    size_t TasksAdded = 0;
    ::IExecutor::TPtr Executor;
    std::vector<TFunction> Functions;
};

extern TLogFormatter NYdb::GetPrefixLogFormatter(const std::string& prefix); // Defined in ydb.cpp.

TReadSessionImplTestSetup::TReadSessionImplTestSetup() {
    Settings
        .AppendTopics({"TestTopic"})
        .ConsumerName("TestConsumer")
        .RetryPolicy(NYdb::NPersQueue::IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(10)))
        .Counters(MakeIntrusive<NYdb::NPersQueue::TReaderCounters>(MakeIntrusive<::NMonitoring::TDynamicCounters>()));

    Log.SetFormatter(GetPrefixLogFormatter(""));
}

TReadSessionImplTestSetup::~TReadSessionImplTestSetup() noexcept(false) {
    if (!std::uncaught_exceptions()) { // Exiting from test successfully. Check additional expectations.
        MockProcessorFactory->Wait();
        MockProcessor->Wait();

        MockProcessorFactory->Validate();
        MockProcessor->Validate();
    }

    CbContext->Cancel();
    Session = nullptr;

    ThreadPool->Stop();
}

::IExecutor::TPtr TReadSessionImplTestSetup::GetDefaultExecutor() {
    if (!DefaultExecutor) {
        ThreadPool = std::make_shared<TThreadPool>();
        ThreadPool->Start(1);
        DefaultExecutor = NAdapters::CreateExternalThreadPoolExecutorAdapter(ThreadPool);
    }
    return DefaultExecutor;
}

TSingleClusterReadSessionImpl* TReadSessionImplTestSetup::GetSession() {
    if (!Session) {
        if (!Settings.DecompressionExecutor_) {
            Settings.DecompressionExecutor(GetDefaultExecutor());
        }
        if (!Settings.EventHandlers_.HandlersExecutor_) {
            Settings.EventHandlers_.HandlersExecutor(GetDefaultExecutor());
        }
        CbContext = MakeWithCallbackContext<TSingleClusterReadSessionImpl>(
            Settings,
            "db",
            "sessionid",
            ClusterName,
            Log,
            MockProcessorFactory,
            GetEventsQueue(),
            FakeContext,
            PartitionIdStart,
            PartitionIdStep);
        Session = CbContext->TryGet();
    }
    return Session.get();
}

std::shared_ptr<TReadSessionEventsQueue> TReadSessionImplTestSetup::GetEventsQueue() {
    if (!EventsQueue) {
        EventsQueue = std::make_shared<TReadSessionEventsQueue>(Settings);
    }
    return EventsQueue;
}

void TReadSessionImplTestSetup::SuccessfulInit(bool hasInitRequest) {
    EXPECT_CALL(*MockProcessorFactory, OnCreateProcessor(1))
        .WillOnce([&](){ MockProcessorFactory->CreateProcessor(MockProcessor); });
    if (hasInitRequest)
        EXPECT_CALL(*MockProcessor, OnInitRequest(_));
    MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo().InitResponse("123-session-id-321"));
    GetSession()->Start();
    MockProcessorFactory->Wait();
    MockProcessor->Wait();
}

TPartitionStream::TPtr TReadSessionImplTestSetup::CreatePartitionStream(const TString& topic, const TString& cluster, ui64 partition, ui64 assignId) {
    MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo().CreatePartitionStream(topic, cluster, partition, assignId)); // Callback will be called.
    std::optional<TReadSessionEvent::TEvent> event = EventsQueue->GetEvent(true);
    UNIT_ASSERT(event);
    UNIT_ASSERT_EVENT_TYPE(*event, TReadSessionEvent::TCreatePartitionStreamEvent);
    auto& createEvent = std::get<TReadSessionEvent::TCreatePartitionStreamEvent>(*event);
    auto stream = createEvent.GetPartitionStream();
    UNIT_ASSERT(stream);
    createEvent.Confirm();
    return stream;
}

void TReadSessionImplTestSetup::AssertNoEvents() {
    std::optional<TReadSessionEvent::TEvent> event = GetEventsQueue()->GetEvent(false);
    UNIT_ASSERT(!event);
}

using NYdb::NPersQueue::NTests::TPersQueueYdbSdkTestSetup;
Y_UNIT_TEST_SUITE(PersQueueSdkReadSessionTest) {
    void ReadSessionImpl(bool close, bool commit, bool explicitlySpecifiedPartitions = false) {
        NYdb::NPersQueue::NTests::TPersQueueYdbSdkTestSetup setup("ReadSession");
        setup.WriteToTopic({"message1", "message2"});
        auto settings = setup.GetReadSessionSettings();
        if (explicitlySpecifiedPartitions) {
            settings.Topics_[0].AppendPartitionGroupIds(1);
        }
        std::shared_ptr<IReadSession> session = setup.GetPersQueueClient().CreateReadSession(settings);

        TDeferredCommit dc;
        // Event 1: create partition stream.
        {
            std::optional<TReadSessionEvent::TEvent> event = session->GetEvent(true);
            UNIT_ASSERT(event);
            UNIT_ASSERT_EVENT_TYPE(*event, TReadSessionEvent::TCreatePartitionStreamEvent);
            std::get<TReadSessionEvent::TCreatePartitionStreamEvent>(*event).Confirm();
            Cerr << "create event " << DebugString(*event) << Endl;
        }
        // Event 2: data.
        {
            std::optional<TReadSessionEvent::TEvent> event = session->GetEvent(true);
            UNIT_ASSERT(event);
            UNIT_ASSERT_EVENT_TYPE(*event, TReadSessionEvent::TDataReceivedEvent);
            TReadSessionEvent::TDataReceivedEvent& dataEvent = std::get<TReadSessionEvent::TDataReceivedEvent>(*event);
            UNIT_ASSERT_VALUES_EQUAL(dataEvent.GetMessages().size(), 2);
            for (auto& msg : dataEvent.GetMessages()) {
                UNIT_ASSERT(msg.GetData() == "message1" || msg.GetData() == "message2");
            }
            Cerr << "data event " << DebugString(*event) << Endl;
            if (commit) {
                dc.Add(dataEvent);
            }
        }
        setup.WriteToTopic({"message3"});
        // Event 3: data.
        {
            std::optional<TReadSessionEvent::TEvent> event = session->GetEvent(true);
            UNIT_ASSERT(event);
            UNIT_ASSERT_EVENT_TYPE(*event, TReadSessionEvent::TDataReceivedEvent);
            TReadSessionEvent::TDataReceivedEvent& dataEvent = std::get<TReadSessionEvent::TDataReceivedEvent>(*event);
            UNIT_ASSERT_VALUES_EQUAL(dataEvent.GetMessages().size(), 1);
            for (auto& msg : dataEvent.GetMessages()) {
                UNIT_ASSERT(msg.GetData() == "message3");
            }
            Cerr << "data event " << DebugString(*event) << Endl;

            dataEvent.Commit(); // Commit right now!
        }

        dc.Commit();

        if (close) {
            session->Close(TDuration::Seconds(30));
        }

        // Event 4: commit ack.
        if (commit) {  // (commit && close) branch check is broken with current TReadSession::Close quick fix
            std::optional<TReadSessionEvent::TEvent> event = session->GetEvent(!close); // Event is expected to be already in queue if closed.
            UNIT_ASSERT(event);
            Cerr << "commit ack or close event " << DebugString(*event) << Endl;
            UNIT_ASSERT(std::holds_alternative<TReadSessionEvent::TCommitAcknowledgementEvent>(*event) || std::holds_alternative<TSessionClosedEvent>(*event));
        }

        if (close && !commit) {
            std::optional<TReadSessionEvent::TEvent> event = session->GetEvent(false);
            UNIT_ASSERT(event);
            Cerr << "close event " << DebugString(*event) << Endl;
            UNIT_ASSERT(std::holds_alternative<TSessionClosedEvent>(*event));
            UNIT_ASSERT_STRING_CONTAINS(DebugString(*event), "Session was gracefully closed");
        }
    }

    Y_UNIT_TEST(ReadSessionWithAbort) {
        ReadSessionImpl(false, true);
    }

    Y_UNIT_TEST(ReadSessionWithClose) {
        ReadSessionImpl(true, true);
    }

    Y_UNIT_TEST(ReadSessionWithCloseNotCommitted) {
        ReadSessionImpl(true, false);
    }

    Y_UNIT_TEST(ReadSessionWithExplicitlySpecifiedPartitions) {
        ReadSessionImpl(true, true, true);
    }

    Y_UNIT_TEST(SettingsValidation) {
        TPersQueueYdbSdkTestSetup setup("SettingsValidation");
        const auto goodSettings = setup.GetReadSessionSettings();

#define ASSERT_BAD_VALIDATION                                           \
        std::shared_ptr<IReadSession> session =                         \
            setup.GetPersQueueClient().CreateReadSession(settings);     \
        session->WaitEvent().Wait();                                    \
        std::optional<TReadSessionEvent::TEvent> event =                       \
            session->GetEvent(true);                                    \
        UNIT_ASSERT(event);                                             \
        Cerr << DebugString(*event) << Endl;                            \
        UNIT_ASSERT_EVENT_TYPE(*event, TSessionClosedEvent);            \
        /**/

        // No topics to read.
        {
            auto settings = goodSettings;
            settings.Topics_.clear();
            ASSERT_BAD_VALIDATION;
        }

        // No consumer name.
        {
            auto settings = goodSettings;
            settings.ConsumerName("");
            ASSERT_BAD_VALIDATION;
        }

        // Small max memory usage.
        {
            auto settings = goodSettings;
            settings.MaxMemoryUsageBytes(100);
            ASSERT_BAD_VALIDATION;
        }
    }

    Y_UNIT_TEST(ClosesAfterFailedConnectionToCds) {
        TPersQueueYdbSdkTestSetup setup("ClosesAfterFailedConnectionToCds");
        setup.ShutdownGRpc();

        TReadSessionSettings settings = setup.GetReadSessionSettings();
        // Set policy with max retries == 3.
        settings.RetryPolicy(NYdb::NPersQueue::IRetryPolicy::GetExponentialBackoffPolicy(TDuration::MilliSeconds(10), TDuration::MilliSeconds(10), TDuration::MilliSeconds(100), 3));
        std::shared_ptr<IReadSession> session = setup.GetPersQueueClient().CreateReadSession(settings);
        std::optional<TReadSessionEvent::TEvent> event = session->GetEvent(true);
        UNIT_ASSERT(event);
        Cerr << DebugString(*event) << Endl;
        UNIT_ASSERT_EVENT_TYPE(*event, TSessionClosedEvent);
    }

    Y_UNIT_TEST(SpecifyClustersExplicitly) {
        TPersQueueYdbSdkTestSetup setup("SpecifyClustersExplicitly");

        auto settings = setup.GetReadSessionSettings();
        settings.ReadOriginal({setup.GetLocalCluster()});

        // Success.
        {
            std::shared_ptr<IReadSession> session = setup.GetPersQueueClient().CreateReadSession(settings);
            std::optional<TReadSessionEvent::TEvent> event = session->GetEvent(true);
            UNIT_ASSERT(event);
            Cerr << DebugString(*event) << Endl;
            UNIT_ASSERT_NOT_EVENT_TYPE(*event, TSessionClosedEvent);
        }

        // Failure: one cluster endpoint is invalid.
        {
            settings.AppendClusters("unknown_cluster");
            std::shared_ptr<IReadSession> session = setup.GetPersQueueClient().CreateReadSession(settings);
            std::optional<TReadSessionEvent::TEvent> event = session->GetEvent(true);
            UNIT_ASSERT(event);
            Cerr << DebugString(*event) << Endl;
            UNIT_ASSERT_EVENT_TYPE(*event, TSessionClosedEvent);
        }

        // Failure: no valid cluster endpoints.
        {
            settings.ReadOriginal({"unknown_cluster"});
            std::shared_ptr<IReadSession> session = setup.GetPersQueueClient().CreateReadSession(settings);
            std::optional<TReadSessionEvent::TEvent> event = session->GetEvent(true);
            UNIT_ASSERT(event);
            Cerr << DebugString(*event) << Endl;
            UNIT_ASSERT_EVENT_TYPE(*event, TSessionClosedEvent);
        }
    }

    Y_UNIT_TEST(StopResumeReadingData) {
        NYdb::NPersQueue::NTests::TPersQueueYdbSdkTestSetup setup("ReadSession");
        setup.WriteToTopic({"message1"});
        std::shared_ptr<IReadSession> session = setup.GetPersQueueClient().CreateReadSession(setup.GetReadSessionSettings());

        // Event 1: create partition stream.
        {
            std::optional<TReadSessionEvent::TEvent> event = session->GetEvent(true);
            UNIT_ASSERT(event);
            UNIT_ASSERT_EVENT_TYPE(*event, TReadSessionEvent::TCreatePartitionStreamEvent);
            std::get<TReadSessionEvent::TCreatePartitionStreamEvent>(*event).Confirm();
            Cerr << DebugString(*event) << Endl;
        }

        // Event 2: receive data.
        auto GetDataEvent = [&](const TString& content) -> std::optional<TReadSessionEvent::TEvent> {
            std::optional<TReadSessionEvent::TEvent> event = session->GetEvent(true);
            UNIT_ASSERT(event);
            UNIT_ASSERT_EVENT_TYPE(*event, TReadSessionEvent::TDataReceivedEvent);
            TReadSessionEvent::TDataReceivedEvent& dataEvent = std::get<TReadSessionEvent::TDataReceivedEvent>(*event);
            UNIT_ASSERT_VALUES_EQUAL(dataEvent.GetMessages().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(dataEvent.GetMessages()[0].GetData(), content);
            Cerr << DebugString(*event) << Endl;
            return event;
        };

        std::optional<TReadSessionEvent::TEvent> dataEvents[2];

        dataEvents[0] = GetDataEvent("message1");

        // Stop reading data.
        session->StopReadingData();

        // Write data.
        setup.WriteToTopic({"message2"});

        // Already requested read.
        dataEvents[1] = GetDataEvent("message2");

        // Write data.
        setup.WriteToTopic({"message3"});

        // Commit and check that other events will come.
        for (int i = 0; i < 2; ++i) {
            std::get<TReadSessionEvent::TDataReceivedEvent>(*dataEvents[i]).Commit();
            std::optional<TReadSessionEvent::TEvent> event = session->GetEvent(true);
            UNIT_ASSERT(event);
            Y_ASSERT(std::holds_alternative<TReadSessionEvent::TCommitAcknowledgementEvent>(*event));
            Cerr << DebugString(*event) << Endl;
        }

        auto eventFuture = session->WaitEvent();
        UNIT_ASSERT_C(!eventFuture.Wait(TDuration::Seconds(1)), DebugString(*session->GetEvent(false)));

        // Resume reading data.
        session->ResumeReadingData();

        // And now we can read.
        auto dataEvent3 = GetDataEvent("message3");

        session->Close(TDuration::Seconds(3));
    }
}

template <typename TClient, typename TReadSettings>
void CheckClosedReadSessions(const TReadSettings& baseSettings) {
    for (const auto& [terminalError, timeout] : {std::pair{false, TDuration::Zero()},
                                               std::pair{true, TDuration::Zero()},
                                               std::pair{true, TDuration::Seconds(5)}}) {
        TDriver driver(TDriverConfig().SetEndpoint("localhost:1").SetDatabase("/Root").SetNetworkThreadsNum(2));
        auto client = std::make_unique<TClient>(driver);
        auto settings = baseSettings;
        auto closed = NThreading::NewPromise<EStatus>();
        if (terminalError) {
            settings.RetryPolicy(NTopic::IRetryPolicy::GetNoRetryPolicy()).ClientTimeout(TDuration::MilliSeconds(100));
            settings.EventHandlers_.SessionClosedHandler([closed](const NTopic::TSessionClosedEvent& event) mutable {
                closed.SetValue(event.GetStatus());
            });
        }
        auto session = client->CreateReadSession(settings);
        if (terminalError) {
            UNIT_ASSERT(closed.GetFuture().Wait(TDuration::Seconds(10)));
            UNIT_ASSERT(closed.GetFuture().GetValueSync() != EStatus::SUCCESS);
        }
        session->Close(timeout);
        session->Close(timeout);
        auto stopped = std::async(std::launch::async, [&driver] { driver.Stop(true); });
        const bool ready = stopped.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
        session.reset();
        client.reset();
        stopped.get();
        UNIT_ASSERT_C(ready, "Closed session blocks driver.Stop(true): terminal=" << terminalError << ", timeout=" << timeout);
    }
}

namespace NYdb::inline Dev::NTopic::NTests {

const std::string ReceivedMessagesMetric = "ydb.topic.reader.received.messages";
const std::string DeliveredMessagesMetric = "ydb.topic.reader.delivered.messages";
const std::string PartitionSessionCountMetric = "ydb.topic.reader.partition_session.count";
const std::string CommitOffsetLagMaxMetric = "ydb.topic.reader.commit_offset.lag.max";
const std::string LocalBufferMessagesMetric = "ydb.topic.reader.local_buffer.messages";
const std::string LocalBufferMessageAgeMaxMetric = "ydb.topic.reader.local_buffer.message_age.max";
const std::string CreditBalanceBytesMetric = "ydb.topic.reader.credit_balance_bytes";
const std::string ProcessingDurationMetric = "ydb.topic.reader.message.processing.duration";
const NMetrics::TLabels MockedTopicLabels{{"topic", "TestTopic"}};

// A Topic read session on a mocked stream, connected and initialized on the test's thread. It sets by
// hand every setting that TReadSession and the Topic client install before they build the session,
// has reader metrics on an exporter of its own, and keeps handler tasks until RunHandlers().
class TMockedTopicReader {
    // Answers IsCancelled(), which Reconnect asks before it records a session error.
    struct TContext : ::TReadSessionImplTestSetup::TFakeContext {
        explicit TContext(bool cancelled)
            : Cancelled(cancelled)
        {}

        IQueueClientContextPtr CreateContext() override {
            return std::make_shared<TContext>(Cancelled);
        }

        bool IsCancelled() const override {
            return Cancelled;
        }

        const bool Cancelled;
    };

    using TFactory = ::TMockProcessorFactory<Ydb::Topic::StreamReadMessage::FromClient, Ydb::Topic::StreamReadMessage::FromServer>;
    using TProcessor = ::TManualReadProcessor<Ydb::Topic::StreamReadMessage::FromClient, Ydb::Topic::StreamReadMessage::FromServer>;

public:
    // `adjust` changes the settings before the session is built from them. `metrics`: false builds the session
    // without reader metrics. `connect`: false fails the first connect.
    // `cancelled`: every client context reports that it is cancelled, as when the driver stops.
    explicit TMockedTopicReader(std::function<void(TReadSessionEvent::TDataReceivedEvent&)> dataHandler = {},
        std::function<void(TReadSessionSettings&)> adjust = {}, bool metrics = true, bool connect = true,
        bool cancelled = false)
    {
        Settings
            .RetryPolicy(IRetryPolicy::GetNoRetryPolicy())
            .Counters(MakeIntrusive<TReaderCounters>(MakeIntrusive<::NMonitoring::TDynamicCounters>()))
            .DecompressionExecutor(CreateSyncExecutor())
            .ConsumerName("TestConsumer")
            .AppendTopics(TTopicReadSettings("TestTopic"));
        Settings.EventHandlers_.HandlersExecutor(Executor);
        if (dataHandler) {
            Settings.EventHandlers_.DataReceivedHandler(std::move(dataHandler));
        }
        if (adjust) {
            adjust(Settings);
        }
        Events = std::make_shared<TReadSessionEventsQueue<false>>(Settings);
        Exporter->Start();
        Metrics = metrics ? TReaderMetrics::Create(Exporter,
            std::shared_ptr<NMetrics::IMetricRegistry>(Registry.get(), [released = RegistryReleased](NMetrics::IMetricRegistry*) mutable {
                released.SetValue(std::this_thread::get_id());
            }),
            {}) : nullptr;
        Context = MakeWithCallbackContext<TSingleClusterReadSessionImpl<false>>(
            Settings, "db", "session", "", TLog{}, Factory, Events,
            std::make_shared<TContext>(cancelled), 1, 1,
            TSingleClusterReadSessionImpl<false>::TScheduleCallbackFunc{}, nullptr, Metrics);

        EXPECT_CALL(*Factory, OnCreateProcessor(1)).WillOnce([this, connect] {
            if (connect) {
                Factory->CreateProcessor(Processor, true);
            } else {
                Factory->FailCreation(EStatus::UNAVAILABLE, {}, true);
            }
        });
        Context->TryGet()->Start();
        if (connect) {
            Ydb::Topic::StreamReadMessage::FromServer response;
            response.mutable_init_response()->set_session_id("session");
            Respond(std::move(response));
        }
    }

    ~TMockedTopicReader() {
        Destroy();
        StopExport();
    }

    // A read response for partition session 1 with RAW batches of the given sizes, at offsets from 0.
    static Ydb::Topic::StreamReadMessage::FromServer MakeReadResponse(const std::vector<int>& batchSizes) {
        Ydb::Topic::StreamReadMessage::FromServer response;
        auto* data = response.mutable_read_response()->add_partition_data();
        data->set_partition_session_id(1);
        int offset = 0;
        for (const int size : batchSizes) {
            auto* batch = data->add_batches();
            batch->set_codec(Ydb::Topic::CODEC_RAW);
            for (int i = 0; i < size; ++i) {
                auto* message = batch->add_message_data();
                message->set_offset(offset++);
                message->set_data("message");
            }
        }
        return response;
    }

    void Respond(Ydb::Topic::StreamReadMessage::FromServer response) {
        response.set_status(Ydb::StatusIds::SUCCESS);
        Processor->Respond(std::move(response));
    }

    // Starts the partition session and confirms its start event, with `confirmCommitOffset` when given.
    TPartitionSession::TPtr StartPartition(i64 id, const std::string& path, i64 committedOffset,
        std::optional<uint64_t> confirmCommitOffset = std::nullopt)
    {
        Ydb::Topic::StreamReadMessage::FromServer response;
        auto* start = response.mutable_start_partition_session_request();
        start->mutable_partition_session()->set_partition_session_id(id);
        start->mutable_partition_session()->set_path(path);
        start->set_committed_offset(committedOffset);
        Respond(std::move(response));
        auto event = Events->GetEvent(false);
        UNIT_ASSERT(event);
        auto& started = std::get<TReadSessionEvent::TStartPartitionSessionEvent>(*event);
        started.Confirm(std::nullopt, confirmCommitOffset);
        return started.GetPartitionSession();
    }

    void RunHandlers() {
        Executor->RunAllTasks();
    }

    // Cancels the session's context and drops the session and the test's reference to the metrics.
    void Destroy() {
        Context->Cancel();
        Metrics.reset();
    }

    // When it returns, every value recorded before is in the registry and nothing changes any more.
    void StopExport() {
        Exporter->Stop();
    }

    // The thread on which the metrics let go of the registry; fails when that does not happen within 30 s.
    std::thread::id WaitRegistryReleased() const {
        UNIT_ASSERT(RegistryReleased.GetFuture().Wait(TDuration::Seconds(30)));
        return RegistryReleased.GetFuture().GetValue();
    }

    TReadSessionSettings Settings;
    const std::shared_ptr<TManagedExecutor> Executor = CreateSyncManagedExecutor();
    const std::shared_ptr<NYdb::NTests::TFakeObservableGaugeRegistry> Registry = std::make_shared<NYdb::NTests::TFakeObservableGaugeRegistry>();
    const NThreading::TPromise<std::thread::id> RegistryReleased = NThreading::NewPromise<std::thread::id>();
    const std::shared_ptr<NObservability::TMetricExporter> Exporter = std::make_shared<NObservability::TMetricExporter>(
        NObservability::TMetricExporter::TScope{}, std::chrono::milliseconds(1));
    const std::shared_ptr<TFactory> Factory = std::make_shared<TFactory>();
    const TIntrusivePtr<TProcessor> Processor = MakeIntrusive<TProcessor>();
    std::shared_ptr<TReadSessionEventsQueue<false>> Events;
    std::shared_ptr<TReaderMetrics> Metrics;
    std::shared_ptr<TCallbackContext<TSingleClusterReadSessionImpl<false>>> Context;
};

// True once the registry got `value` for the local buffer of the reader and the age gauge is registered.
bool WaitBuffered(TMockedTopicReader& reader, double value) {
    return reader.Registry->WaitUntil([&] {
        const auto gauge = reader.Registry->GetGauge(LocalBufferMessagesMetric, {});
        return gauge && gauge->Get() == value && reader.Registry->HasGauge(LocalBufferMessageAgeMaxMetric, {});
    });
}

// The handler finds the messages of its event released when it starts: a DataReceivedHandler, or a CommonHandler that
// also gets the start of the partition session.
void CheckHandlerReleasesTheBufferWhenItStarts(bool common) {
    bool releasedAtStart = false;
    TMockedTopicReader* self = nullptr;
    const std::function<void(TReadSessionEvent::TDataReceivedEvent&)> onData = [&](TReadSessionEvent::TDataReceivedEvent&) {
        releasedAtStart = WaitBuffered(*self, 0);
    };
    TMockedTopicReader reader(common ? nullptr : onData, [&](TReadSessionSettings& settings) {
        if (common) {
            settings.EventHandlers_.CommonHandler([&](TReadSessionEvent::TEvent& event) {
                if (auto* data = std::get_if<TReadSessionEvent::TDataReceivedEvent>(&event)) {
                    onData(*data);
                } else {
                    std::get<TReadSessionEvent::TStartPartitionSessionEvent>(event).Confirm();
                }
            });
        }
    });
    self = &reader;
    if (common) {
        Ydb::Topic::StreamReadMessage::FromServer start;
        start.mutable_start_partition_session_request()->mutable_partition_session()->set_partition_session_id(1);
        start.mutable_start_partition_session_request()->mutable_partition_session()->set_path("TestTopic");
        reader.Respond(std::move(start));
    } else {
        reader.StartPartition(1, "TestTopic", 0);
    }
    reader.Respond(TMockedTopicReader::MakeReadResponse({1000}));
    UNIT_ASSERT(WaitBuffered(reader, 1000));
    // The handler action waits in the executor: its messages and their age are still buffered.
    UNIT_ASSERT(reader.Registry->Observe(LocalBufferMessageAgeMaxMetric, {}) > 0.0);
    reader.RunHandlers();
    UNIT_ASSERT(releasedAtStart);
}

// A read response for partition session 1 with one payload per codec and an explicit logical message count.
Ydb::Topic::StreamReadMessage::FromServer MakeBlobsResponse(
    const std::vector<std::tuple<Ydb::Topic::Codec, i64, i64, std::string>>& blobs)
{
    Ydb::Topic::StreamReadMessage::FromServer response;
    auto* data = response.mutable_read_response()->add_partition_data();
    data->set_partition_session_id(1);
    for (const auto& [codec, offset, count, bytes] : blobs) {
        auto* batch = data->add_batches();
        batch->set_codec(codec);
        if (codec == Ydb::Topic::CODEC_BATCH_KAFKA) {
            auto* encodedBatch = batch->add_encoded_batch();
            encodedBatch->mutable_offsets()->set_start(offset);
            encodedBatch->mutable_offsets()->set_end(offset + count);
            encodedBatch->set_messages_count(count);
            encodedBatch->set_data(bytes);
        } else {
            auto* message = batch->add_message_data();
            message->set_offset(offset);
            message->set_data(bytes);
        }
    }
    return response;
}

// A Kafka record batch of `records` one-byte records.
std::string KafkaBatch(int records) {
    NKafka::TKafkaRecordBatch batch;
    batch.LastOffsetDelta = records - 1;
    for (int i = 0; i < records; ++i) {
        NKafka::TKafkaRecord record;
        record.OffsetDelta = i;
        record.SetValue("x");
        record.Length = record.Size(2) - NKafka::NPrivate::SizeOfVarint<NKafka::TKafkaRecord::LengthMeta::Type>(0);
        batch.Records.push_back(std::move(record));
    }
    const TString bytes = NKafka::WriteKafkaRecordBatch(batch);
    return std::string(bytes.data(), bytes.size());
}

// A Kafka `batch` that the reader counts as `records` messages and fails to decompress, followed by a RAW message:
// only the message that carries the error and the RAW message stay buffered, and the error event takes one of them.
void CheckCorruptKafkaBatchLeavesOnlyTheFollowingRawMessageBuffered(const std::string& batch, int records) {
    const auto decompression = CreateSyncManagedExecutor();
    TMockedTopicReader reader({}, [&](TReadSessionSettings& settings) { settings.DecompressionExecutor(decompression); });
    reader.StartPartition(1, "TestTopic", 0);
    reader.Respond(MakeBlobsResponse({
        {Ydb::Topic::CODEC_BATCH_KAFKA, 0, records, batch}, {Ydb::Topic::CODEC_RAW, records, 1, "message"},
    }));
    UNIT_ASSERT(WaitBuffered(reader, records + 1));
    decompression->RunAllTasks();
    UNIT_ASSERT(WaitBuffered(reader, 2));

    const auto error = reader.Events->GetEvent(false, 1);
    UNIT_ASSERT(error);
    const auto& messages = std::get<TReadSessionEvent::TDataReceivedEvent>(*error).GetMessages();
    UNIT_ASSERT_VALUES_EQUAL(messages.size(), 1u);
    UNIT_ASSERT(messages.front().HasException());
    UNIT_ASSERT(WaitBuffered(reader, 1));
    UNIT_ASSERT(reader.Registry->Observe(LocalBufferMessageAgeMaxMetric, {}) > 0.0);
    UNIT_ASSERT(reader.Events->GetEvent(false));
    UNIT_ASSERT(WaitBuffered(reader, 0));
}

// An empty encoded batch can be delivered on its own, but it must not commit an offset.
void CheckEmptyKafkaBatchCommit(bool commitMessage) {
    TMockedTopicReader reader({}, [](TReadSessionSettings& settings) { settings.Decompress(false); });
    reader.StartPartition(1, "TestTopic", 0);
    reader.Respond(MakeBlobsResponse({{Ydb::Topic::CODEC_BATCH_KAFKA, 0, 0, KafkaBatch(0)}}));

    auto emptyEvent = reader.Events->GetEvent(false);
    UNIT_ASSERT(emptyEvent);
    auto& emptyData = std::get<TReadSessionEvent::TDataReceivedEvent>(*emptyEvent);
    auto& emptyMessages = emptyData.GetCompressedMessages();
    UNIT_ASSERT_VALUES_EQUAL(emptyMessages.size(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(emptyMessages.front().GetOffset(), 0u);
    UNIT_ASSERT_VALUES_EQUAL(emptyMessages.front().GetLogicalMessageCount(), 0u);
    if (commitMessage) {
        emptyMessages.front().Commit();
    } else {
        emptyData.Commit();
    }

    const auto& requests = reader.Processor->Requests;
    const auto countCommits = [&] {
        return std::count_if(requests.begin(), requests.end(), [](const auto& request) {
            return request.has_commit_offset_request();
        });
    };
    TDeferredCommit deferredCommit;
    deferredCommit.Add(emptyData);
    deferredCommit.Commit();
    UNIT_ASSERT_VALUES_EQUAL(countCommits(), 0);

    TOffsetsCollector offsets;
    offsets.CollectOffsets(*emptyEvent);
    UNIT_ASSERT(offsets.GetOffsets().empty());

    reader.Respond(MakeBlobsResponse({{Ydb::Topic::CODEC_RAW, 0, 1, "message"}}));
    auto rawEvent = reader.Events->GetEvent(false);
    UNIT_ASSERT(rawEvent);
    auto& rawData = std::get<TReadSessionEvent::TDataReceivedEvent>(*rawEvent);
    auto& rawMessages = rawData.GetCompressedMessages();
    UNIT_ASSERT_VALUES_EQUAL(rawMessages.size(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(rawMessages.front().GetOffset(), 0u);
    UNIT_ASSERT_VALUES_EQUAL(rawMessages.front().GetData(), "message");
    if (commitMessage) {
        rawMessages.front().Commit();
    } else {
        rawData.Commit();
    }

    UNIT_ASSERT_VALUES_EQUAL(countCommits(), 1);
    UNIT_ASSERT(requests.back().has_commit_offset_request());
    const auto& commit = requests.back().commit_offset_request();
    UNIT_ASSERT_VALUES_EQUAL(commit.commit_offsets_size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(commit.commit_offsets(0).partition_session_id(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(commit.commit_offsets(0).offsets_size(), 1);
    const auto& range = commit.commit_offsets(0).offsets(0);
    UNIT_ASSERT_VALUES_EQUAL(range.start(), 0u);
    UNIT_ASSERT_VALUES_EQUAL(range.end(), 1u);

    Ydb::Topic::StreamReadMessage::FromServer response;
    auto* acknowledged = response.mutable_commit_offset_response()->add_partitions_committed_offsets();
    acknowledged->set_partition_session_id(1);
    acknowledged->set_committed_offset(1);
    reader.Respond(std::move(response));
    auto ackEvent = reader.Events->GetEvent(false);
    UNIT_ASSERT(ackEvent);
    UNIT_ASSERT_VALUES_EQUAL(std::get<TReadSessionEvent::TCommitOffsetAcknowledgementEvent>(*ackEvent).GetCommittedOffset(), 1u);
}

// One response holds a compressed Kafka batch of 10 records and a RAW message, and each goes to a handler of its own.
// Whichever handler runs first releases the weight of its own blob.
void CheckCompressedBlobsLeaveTheBufferByTheirOwnWeight(bool rawFirst) {
    TMockedTopicReader reader([](TReadSessionEvent::TDataReceivedEvent&) {}, [](TReadSessionSettings& settings) {
        settings.Decompress(false);
        settings.EventHandlers_.MaxMessagesBytes(1);
    });
    reader.StartPartition(1, "TestTopic", 0);
    reader.Respond(MakeBlobsResponse({{Ydb::Topic::CODEC_BATCH_KAFKA, 0, 10, KafkaBatch(10)}, {Ydb::Topic::CODEC_RAW, 10, 1, "message"}}));
    UNIT_ASSERT(WaitBuffered(reader, 11));
    UNIT_ASSERT_VALUES_EQUAL(reader.Executor->GetFuncsCount(), 2u);
    const std::size_t first = rawFirst ? 1 : 0;
    reader.Executor->StartFuncs({first});
    UNIT_ASSERT(WaitBuffered(reader, rawFirst ? 10 : 1));
    reader.Executor->StartFuncs({1 - first});
    UNIT_ASSERT(WaitBuffered(reader, 0));
}

// One response holds two messages of partition 1 and two of partition 2. Without metrics for partition 1, as when
// building its topic ran out of memory, only partition 2 is counted.
void CheckGetEventsReleasesEveryResponseOfTheCall(bool firstHasMetrics) {
    TMockedTopicReader reader;
    const auto first = reader.StartPartition(1, "TestTopic", 0);
    if (!firstHasMetrics) {
        static_cast<TPartitionStreamImpl<false>&>(*first).SetMetricsTopic(nullptr);
    }
    reader.StartPartition(2, "TestTopic", 0);
    auto response = TMockedTopicReader::MakeReadResponse({2});
    auto data = response.read_response().partition_data(0);
    data.set_partition_session_id(2);
    *response.mutable_read_response()->add_partition_data() = std::move(data);
    reader.Respond(std::move(response));
    UNIT_ASSERT(WaitBuffered(reader, firstHasMetrics ? 4 : 2));
    // A byte budget of 21 takes both 7-byte messages of partition 1 and one of partition 2, whose response stays alive.
    UNIT_ASSERT_VALUES_EQUAL(reader.Events->GetEvents(false, std::nullopt, 21).size(), 2u);
    UNIT_ASSERT(WaitBuffered(reader, 1));
}

class TDirectReadSessionImplTestSetup {
    using TDirectProcessor = ::TManualReadProcessor<TDirectReadClientMessage, TDirectReadServerMessage>;
    using TDirectFactory = ::TMockProcessorFactory<TDirectReadClientMessage, TDirectReadServerMessage>;

    // IsDirectRead() also needs PQ_EXPERIMENTAL_DIRECT_READ, so the test creates the manager itself.
    static TDirectReadSessionManager& StartDirectRead(TMockedTopicReader& reader, std::shared_ptr<TDirectFactory> factory) {
        auto parent = reader.Context->TryGet();
        return parent->DirectReadSessionManager.emplace(parent->ReadSessionId, parent->Settings,
            std::make_shared<TDirectReadSessionControlCallbacks>(reader.Context), parent->ClientContext->CreateContext(),
            std::move(factory), TLog{}, reader.Metrics);
    }

    static NMetrics::TLabels ErrorLabels(const char* decision, const char* status, const char* type) {
        return {{"retry_decision", decision}, {"status_code", status}, {"error.type", type}};
    }

    struct TImmediateRetry : IRetryPolicy::IRetryState {
        TMaybe<TDuration> GetNextRetryDelay(EStatus status) override {
            return status == EStatus::TRANSPORT_UNAVAILABLE ? TMaybe<TDuration>(TDuration::Zero()) : Nothing();
        }
    };

    // Partition session 1 of the reader read directly from node 0: direct read 1 is delivered, 2 waits in Responses.
    struct TDirectReadFixture {
        explicit TDirectReadFixture(TMockedTopicReader& reader)
            : Parent(reader.Context->TryGet())
            , Manager(StartDirectRead(reader, Factory))
            , Callbacks(std::make_shared<TDirectReadSessionControlCallbacks>(reader.Context))
            , Stream(MakeIntrusive<TPartitionStreamImpl<false>>(ui64{1}, "topic", "", 0, 1, 0, std::nullopt, reader.Context))
        {
            Stream->SetLastDirectReadId(3);
            Parent->PartitionStreams[1] = Stream;
            EXPECT_CALL(*Factory, OnCreateProcessor(1));
            Manager.StartPartitionSession({.PartitionSessionId = 1, .Location = {0, 1}});
            Callbacks->OnDirectReadDone(Responses);
            Ydb::Topic::StreamDirectReadMessage::DirectReadResponse response;
            response.set_partition_session_id(1);
            response.mutable_partition_data()->set_partition_session_id(1);
            response.set_direct_read_id(1);
            Responses->Enqueue(TDirectReadResponse{response, {}});
            Callbacks->OnDirectReadDone(Responses);
            response.set_direct_read_id(2);
            Responses->Enqueue(TDirectReadResponse{std::move(response), {}});
        }

        // The reader is closed with `status`, and direct read 2 is not delivered.
        void CheckClosed(EStatus status) {
            UNIT_ASSERT(!Parent->DirectReadSessionManager);
            Callbacks->OnDirectReadDone(Responses);
            UNIT_ASSERT_VALUES_EQUAL(Stream->GetNextDirectReadId(), 2);
            auto event = Parent->GetEventsQueue()->GetEvent(false);
            UNIT_ASSERT(event);
            UNIT_ASSERT_VALUES_EQUAL(std::get<TSessionClosedEvent>(*event).GetStatus(), status);
        }

        const std::shared_ptr<TSingleClusterReadSessionImpl<false>> Parent;
        const std::shared_ptr<TDirectFactory> Factory = std::make_shared<TDirectFactory>();
        TDirectReadSessionManager& Manager;
        const std::shared_ptr<TDirectReadSessionControlCallbacks> Callbacks;
        const TIntrusivePtr<TPartitionStreamImpl<false>> Stream;
        const std::shared_ptr<TLockFreeQueue<TDirectReadResponse>> Responses =
            std::make_shared<TLockFreeQueue<TDirectReadResponse>>();
    };

public:
    enum class EFailure { Connect, Read, Start, Reconnect, UnknownStartStatus };

    static void CheckDirectReadCredit() {
        TMockedTopicReader reader;
        reader.StartPartition(1, "TestTopic", 0);
        const auto credit = [&]() -> std::optional<double> {
            const auto gauge = reader.Registry->GetGauge(CreditBalanceBytesMetric, {});
            return gauge ? std::optional(gauge->Get()) : std::nullopt;
        };
        // The read request sent after the init response granted the whole budget.
        UNIT_ASSERT(reader.Registry->WaitUntil([&] { return credit() > 0; }));
        const auto granted = *credit();
        // An accepted empty response would grant its bytes again in a new read request.
        reader.Context->TryGet()->StopReadingData();

        auto callbacks = std::make_shared<TDirectReadSessionControlCallbacks>(reader.Context);
        TDirectReadSession session(0, "", reader.Settings, callbacks, nullptr, nullptr, TLog{}, nullptr);
        session.PartitionSessions.try_emplace(1, TDirectReadPartitionSession{
            .PartitionSessionId = 1, .PartitionId = 0, .Location = {0, 1}});
        const auto receiveEmpty = [&](i64 id, i64 bytes) {
            Ydb::Topic::StreamDirectReadMessage::DirectReadResponse response;
            response.set_partition_session_id(1);
            response.mutable_partition_data()->set_partition_session_id(1);
            response.set_direct_read_id(id);
            response.set_bytes_size(bytes);
            TDeferredActions<false> deferred;
            {
                std::lock_guard guard(session.Lock);
                session.OnReadDoneImpl(std::move(response), deferred);
            }
            callbacks->OnDirectReadDone(session.IncomingMessagesForControlSession);
        };
        receiveEmpty(1, 20);
        UNIT_ASSERT(reader.Registry->WaitUntil([&] { return credit() == granted - 20; }));
        receiveEmpty(1, 20);
        receiveEmpty(2, 30);
        UNIT_ASSERT(reader.Registry->WaitUntil([&] { return credit() == granted - 50; }));
    }

    static void CheckBufferAcrossGracefulStopAndReconnect() {
        TMockedTopicReader reader;
        reader.StartPartition(1, "TestTopic", 0);
        reader.Respond(TMockedTopicReader::MakeReadResponse({3}));
        // The age reads the oldest receipt at once, so a release by the steps below would show here without a pass.
        const auto stillBuffered = [&] {
            return reader.Registry->Observe(LocalBufferMessageAgeMaxMetric, {}) > 0.0;
        };
        UNIT_ASSERT(WaitBuffered(reader, 3));

        const auto parent = reader.Context->TryGet();
        const auto stream = parent->PartitionStreams[1];
        {
            TDeferredActions<false> deferred;
            with_lock (parent->Lock) {
                parent->StopPartitionSessionImpl(stream, true, deferred);
            }
        }
        UNIT_ASSERT(stillBuffered());

        {
            TDeferredActions<false> deferred;
            with_lock (parent->Lock) {
                parent->DestroyAllPartitionStreamsImpl(deferred);
            }
        }
        UNIT_ASSERT(stillBuffered());

        // A byte budget of 1 takes one of the three messages, so the response stays alive with the other two.
        const auto event = reader.Events->GetEvent(false, 1);
        UNIT_ASSERT(event);
        UNIT_ASSERT_EVENT_TYPE(*event, TReadSessionEvent::TDataReceivedEvent);
        UNIT_ASSERT(WaitBuffered(reader, 2));
    }

    static void CheckReceivedBytes(bool direct) {
        TMockedTopicReader reader;
        if (direct) {
            auto factory = std::make_shared<TDirectFactory>();
            auto& manager = StartDirectRead(reader, factory);
            EXPECT_CALL(*factory, OnCreateProcessor(1));
            manager.StartPartitionSession({.PartitionSessionId = 1, .Location = {0, 1}});
            auto processor = MakeIntrusive<TDirectProcessor>();
            factory->CreateProcessor(processor, true);
            TDirectReadServerMessage init;
            init.mutable_init_response();
            processor->Respond(std::move(init));
            for (auto bytes : {123, 77}) {
                TDirectReadServerMessage response;
                auto* data = response.mutable_direct_read_response();
                data->set_partition_session_id(42);
                data->mutable_partition_data()->set_partition_session_id(42);
                data->set_bytes_size(bytes);
                processor->Respond(std::move(response));
            }
        } else {
            for (auto bytes : {123, 77}) {
                TServerMessage<false> response;
                response.mutable_read_response()->set_bytes_size(bytes);
                reader.Processor->Respond(std::move(response));
            }
        }
        reader.StopExport();
        auto counter = reader.Registry->GetCounter("ydb.topic.reader.received.bytes");
        UNIT_ASSERT(counter);
        UNIT_ASSERT_VALUES_EQUAL(counter->Get(), 200);
    }

    // Without reader metrics: the Direct Read error hook runs on a null metric state.
    static void CheckTerminalCallback(EFailure failure) {
        TMockedTopicReader reader({}, {}, false);
        TDirectReadFixture direct(reader);
        auto& factory = direct.Factory;
        auto& manager = direct.Manager;
        auto context = manager.NodeSessions.at(0);
        auto session = context->TryGet();
        if (failure == EFailure::Connect) {
            factory->FailCreation(EStatus::UNAVAILABLE, {}, true);
        } else {
            factory->Validate();
            TDeferredActions<false> deferred;
            if (auto borrowed = context->LockShared()) {
                if (failure == EFailure::Reconnect) {
                    borrowed->RetryState = std::make_unique<TImmediateRetry>();
                    EXPECT_CALL(*factory, OnCreateProcessor(2)).WillOnce([&] {
                        factory->FailCreation(EStatus::UNAVAILABLE, {}, !factory->ConnectDelay);
                    });
                }
                if (failure == EFailure::Read || failure == EFailure::Reconnect) {
                    borrowed->State = TDirectReadSession::EState::WORKING;
                    borrowed->OnReadDone(NYdbGrpc::TGrpcStatus(grpc::StatusCode::UNAVAILABLE, "Read failed"), borrowed->ConnectionGeneration, deferred);
                } else {
                    TDirectReadPartitionSession partition{.Location = {0, 1}, .State = TDirectReadPartitionSession::EState::STARTING};
                    with_lock (borrowed->Lock) {
                        borrowed->DelayStartRequestImpl(partition, TPlainStatus(EStatus::UNAVAILABLE, "Start failed"), deferred);
                    }
                }
            }
            if (failure != EFailure::Reconnect) {
                manager.StartPartitionSession({.PartitionSessionId = 2, .Location = {0, 1}});
                UNIT_ASSERT(!direct.Parent->Aborting);
                UNIT_ASSERT(session->PartitionSessions.size() == 1 && manager.Locations.size() == 1);
            }
        }
        factory->Wait();
        factory->Validate();
        direct.CheckClosed(failure == EFailure::Read ? EStatus::TRANSPORT_UNAVAILABLE : EStatus::UNAVAILABLE);
    }

    static void CheckTerminalCallbackErrors(EFailure failure) {
        TMockedTopicReader reader;
        TDirectReadFixture direct(reader);
        auto& factory = direct.Factory;
        auto& manager = direct.Manager;
        constexpr int UnknownStatus = 400001;
        if (failure == EFailure::Connect) {
            factory->FailCreation(EStatus::UNAVAILABLE, {}, true);
        } else {
            auto processor = MakeIntrusive<TDirectProcessor>();
            factory->CreateProcessor(processor, true);
            TDirectReadServerMessage init;
            init.mutable_init_response();
            processor->Respond(std::move(init));
            if (failure == EFailure::Reconnect) {
                manager.NodeSessions.at(0)->TryGet()->RetryState = std::make_unique<TImmediateRetry>();
                EXPECT_CALL(*factory, OnCreateProcessor(2));
            }
            if (failure == EFailure::Read || failure == EFailure::Reconnect) {
                processor->Respond({}, NYdbGrpc::TGrpcStatus(grpc::StatusCode::UNAVAILABLE, "Read failed"));
            } else {
                UNIT_ASSERT(processor->Requests.back().has_start_direct_read_partition_session_request());
                TDirectReadServerMessage failedStart;
                failedStart.set_status(failure == EFailure::UnknownStartStatus
                    ? static_cast<Ydb::StatusIds::StatusCode>(UnknownStatus) : Ydb::StatusIds::UNAVAILABLE);
                auto* reply = failedStart.mutable_start_direct_read_partition_session_response();
                reply->set_partition_session_id(1);
                reply->set_generation(1);
                processor->Respond(std::move(failedStart));
            }
            if (failure == EFailure::Reconnect) {
                factory->FailCreation(EStatus::UNAVAILABLE, {}, true);
            }
        }
        const bool transport = failure == EFailure::Read;
        const bool unknown = failure == EFailure::UnknownStartStatus;
        const std::string metric = "ydb.topic.reader.session.errors";
        const auto stopLabels = ErrorLabels("stop",
            transport ? "TRANSPORT_UNAVAILABLE" : unknown ? "unknown" : "UNAVAILABLE",
            transport ? "transport_error" : "ydb_error");
        const auto retryLabels = ErrorLabels("retry", "TRANSPORT_UNAVAILABLE", "transport_error");

        direct.CheckClosed(transport ? EStatus::TRANSPORT_UNAVAILABLE : unknown ? static_cast<EStatus>(UnknownStatus) : EStatus::UNAVAILABLE);
        reader.StopExport();
        const auto stop = reader.Registry->GetCounter(metric, stopLabels);
        const auto retry = reader.Registry->GetCounter(metric, retryLabels);
        UNIT_ASSERT_VALUES_EQUAL(stop ? stop->Get() : 0, 1);
        UNIT_ASSERT_VALUES_EQUAL(retry ? retry->Get() : 0, failure == EFailure::Reconnect ? 1 : 0);
    }

    // A Direct Read stream fails while the reader aborts: that error is not a session error.
    static void CheckReadErrorAfterAbort() {
        TMockedTopicReader reader;
        TDirectReadFixture direct(reader);
        auto session = direct.Manager.NodeSessions.at(0)->TryGet();
        direct.Parent->Abort();
        // The failed read passed its CLOSED check before the abort closed the stream.
        session->State = TDirectReadSession::EState::WORKING;
        TDeferredActions<false> deferred;
        session->OnReadDone(NYdbGrpc::TGrpcStatus(grpc::StatusCode::UNAVAILABLE, "Read failed"), session->ConnectionGeneration, deferred);
        reader.StopExport();
        UNIT_ASSERT(!reader.Registry->GetCounter("ydb.topic.reader.session.errors",
            ErrorLabels("stop", "TRANSPORT_UNAVAILABLE", "transport_error")));
    }

    // `cancelled`: the connect fails because the driver stops, which is not a session error.
    // `direct`: the reader connects, and the connect of its Direct Read stream fails instead.
    static void CheckFailedFirstConnect(bool cancelled, bool direct = false) {
        TMockedTopicReader reader({}, {}, true, direct, cancelled);
        if (direct) {
            TDirectReadFixture(reader).Factory->FailCreation(EStatus::UNAVAILABLE, {}, true);
        }
        reader.StopExport();

        auto stop = reader.Registry->GetCounter("ydb.topic.reader.session.errors",
            ErrorLabels("stop", "UNAVAILABLE", "ydb_error"));
        UNIT_ASSERT_VALUES_EQUAL(stop ? stop->Get() : 0, cancelled ? 0 : 1);
    }

    // What a subsession enqueues for the control session when it receives one response.
    static TDirectReadResponse ReceiveResponse(std::shared_ptr<TReaderMetrics> metrics) {
        TDirectReadSession session(0, "", TReadSessionSettings(), std::make_shared<IDirectReadSessionControlCallbacks>(),
            nullptr, nullptr, TLog{}, std::move(metrics));
        session.PartitionSessions.emplace(1, TDirectReadPartitionSession{
            .PartitionSessionId = 1, .PartitionId = 0, .Location = {0, 1}});
        Ydb::Topic::StreamDirectReadMessage::DirectReadResponse response;
        response.set_partition_session_id(1);
        response.mutable_partition_data()->set_partition_session_id(1);
        response.set_direct_read_id(1);
        TDeferredActions<false> deferred;
        with_lock (session.Lock) {
            session.OnReadDoneImpl(std::move(response), deferred);
        }
        TDirectReadResponse item;
        UNIT_ASSERT(session.IncomingMessagesForControlSession->Dequeue(&item));
        return item;
    }
};
} // namespace NYdb::NTopic::NTests

Y_UNIT_TEST_SUITE(ReadSessionImplTest) {
    Y_UNIT_TEST(DirectReadCreditDebitsAcceptedEmptyResponsesButNotReplay) {
        NTopic::NTests::TDirectReadSessionImplTestSetup::CheckDirectReadCredit();
    }

    Y_UNIT_TEST(BufferKeepsQueuedDataAcrossGracefulStopAndReconnect) {
        NTopic::NTests::TDirectReadSessionImplTestSetup::CheckBufferAcrossGracefulStopAndReconnect();
    }

    Y_UNIT_TEST(TopicClosedReadSessionDoesNotBlockDriverStop) {
        CheckClosedReadSessions<NTopic::TTopicClient>(NTopic::TReadSessionSettings()
            .ConsumerName("c").AppendTopics(NTopic::TTopicReadSettings("/Root/topic")));
    }

    Y_UNIT_TEST(PersQueueClosedReadSessionDoesNotBlockDriverStop) {
        CheckClosedReadSessions<NYdb::NPersQueue::TPersQueueClient>(NYdb::NPersQueue::TReadSessionSettings()
            .DisableClusterDiscovery(true).ConsumerName("c").AppendTopics(NYdb::NPersQueue::TTopicReadSettings("/Root/topic")));
    }

    Y_UNIT_TEST(ReconnectAfterAbort) {
        NTopic::TSingleClusterReadSessionImpl<false> topic(NTopic::TReadSessionSettings{}, "", "", "", TLog{}, nullptr, nullptr, nullptr, 1, 1);
        NTopic::TSingleClusterReadSessionImpl<true> pq(NYdb::NPersQueue::TReadSessionSettings{}, "", "", "", TLog{}, nullptr, nullptr, nullptr, 1, 1);
        topic.Abort();
        pq.Abort();
        UNIT_ASSERT(!topic.Reconnect(TPlainStatus{}));
        UNIT_ASSERT(!pq.Reconnect(TPlainStatus{}));
    }

    Y_UNIT_TEST(ConfirmPublishesRequestedCommitOffsetLag) {
        using namespace NTopic::NTests;
        TMockedTopicReader reader;
        reader.StartPartition(1, "TestTopic", 10, 15);
        const auto& requests = reader.Processor->Requests;
        const auto confirmed = std::find_if(requests.begin(), requests.end(),
            [](const auto& request) { return request.has_start_partition_session_response(); });
        UNIT_ASSERT(confirmed != requests.end());
        UNIT_ASSERT_VALUES_EQUAL(confirmed->start_partition_session_response().commit_offset(), 15);
        UNIT_ASSERT(reader.Registry->WaitUntil([&] { return reader.Registry->HasGauge(CommitOffsetLagMaxMetric, MockedTopicLabels); }));
        UNIT_ASSERT(reader.Registry->Observe(CommitOffsetLagMaxMetric, MockedTopicLabels) == 5.0);

        Ydb::Topic::StreamReadMessage::FromServer response;
        auto* committed = response.mutable_commit_offset_response()->add_partitions_committed_offsets();
        committed->set_partition_session_id(1);
        committed->set_committed_offset(15);
        reader.Respond(std::move(response));
        UNIT_ASSERT(reader.Registry->Observe(CommitOffsetLagMaxMetric, MockedTopicLabels) == 0.0);
    }

    Y_UNIT_TEST(ReplacedPartitionSessionIsCountedOnce) {
        using namespace NTopic::NTests;
        TMockedTopicReader reader;
        reader.StartPartition(1, "TestTopic", 10, 15);
        UNIT_ASSERT(reader.Registry->WaitUntil([&] {
            return reader.Registry->HasGauge(PartitionSessionCountMetric, MockedTopicLabels)
                && reader.Registry->HasGauge(CommitOffsetLagMaxMetric, MockedTopicLabels);
        }));
        UNIT_ASSERT(reader.Registry->Observe(CommitOffsetLagMaxMetric, MockedTopicLabels) == 5.0);

        // The server starts partition session 1 again without stopping it.
        Ydb::Topic::StreamReadMessage::FromServer response;
        auto* start = response.mutable_start_partition_session_request();
        start->mutable_partition_session()->set_partition_session_id(1);
        start->mutable_partition_session()->set_path("TestTopic");
        start->set_committed_offset(20);
        reader.Respond(std::move(response));
        UNIT_ASSERT(reader.Registry->Observe(PartitionSessionCountMetric, MockedTopicLabels) == 1.0);
        UNIT_ASSERT(reader.Registry->Observe(CommitOffsetLagMaxMetric, MockedTopicLabels) == 0.0);

        response.Clear();
        auto* stop = response.mutable_stop_partition_session_request();
        stop->set_partition_session_id(1);
        stop->set_graceful(false);
        reader.Respond(std::move(response));
        UNIT_ASSERT(!reader.Registry->Observe(PartitionSessionCountMetric, MockedTopicLabels));
        UNIT_ASSERT(!reader.Registry->Observe(CommitOffsetLagMaxMetric, MockedTopicLabels));
    }

    Y_UNIT_TEST(ReceivedMessagesComeFromThePartitionData) {
        using namespace NTopic::NTests;
        TMockedTopicReader reader;
        reader.StartPartition(1, "TestTopic", 0);
        reader.Respond(TMockedTopicReader::MakeReadResponse({2, 3}));
        reader.StopExport();

        const auto received = reader.Registry->GetCounter(ReceivedMessagesMetric, MockedTopicLabels);
        UNIT_ASSERT(received);
        UNIT_ASSERT_VALUES_EQUAL(received->Get(), 5);
    }

    Y_UNIT_TEST(DeliveredFromAHandlerThatRunsAfterTheSessionIsGone) {
        using namespace NTopic::NTests;
        TMockedTopicReader reader([](NTopic::TReadSessionEvent::TDataReceivedEvent&) {});
        reader.StartPartition(1, "TestTopic", 0);
        reader.Respond(TMockedTopicReader::MakeReadResponse({3}));
        reader.Destroy();
        reader.RunHandlers();

        UNIT_ASSERT(reader.Registry->WaitCounter(DeliveredMessagesMetric, MockedTopicLabels, 3));
        UNIT_ASSERT(reader.WaitRegistryReleased() != std::this_thread::get_id());
        reader.StopExport();

        const auto received = reader.Registry->GetCounter(ReceivedMessagesMetric, MockedTopicLabels);
        UNIT_ASSERT(received);
        UNIT_ASSERT_VALUES_EQUAL(received->Get(), 3);
    }

    Y_UNIT_TEST(HandlerReleasesTheBufferWhenItStarts) {
        NTopic::NTests::CheckHandlerReleasesTheBufferWhenItStarts(false);
    }

    Y_UNIT_TEST(CommonHandlerReleasesTheBufferWhenItStarts) {
        NTopic::NTests::CheckHandlerReleasesTheBufferWhenItStarts(true);
    }

    Y_UNIT_TEST(GetEventsReleasesEveryResponseOfTheCall) {
        NTopic::NTests::CheckGetEventsReleasesEveryResponseOfTheCall(true);
    }

    Y_UNIT_TEST(GetEventsReleasesTheBufferWhenTheFirstStreamHasNoMetrics) {
        NTopic::NTests::CheckGetEventsReleasesEveryResponseOfTheCall(false);
    }

    Y_UNIT_TEST(CompressedKafkaBatchLeavesTheBufferByItsRecordCount) {
        using namespace NTopic::NTests;
        TMockedTopicReader reader({}, [](NTopic::TReadSessionSettings& settings) { settings.Decompress(false); });
        reader.StartPartition(1, "TestTopic", 0);
        reader.Respond(MakeBlobsResponse({{Ydb::Topic::CODEC_BATCH_KAFKA, 0, 10, KafkaBatch(10)}, {Ydb::Topic::CODEC_RAW, 10, 1, "message"}}));
        UNIT_ASSERT(WaitBuffered(reader, 11));

        // A byte budget of 1 takes the Kafka blob alone.
        const auto event = reader.Events->GetEvent(false, 1);
        UNIT_ASSERT(event);
        UNIT_ASSERT_VALUES_EQUAL(std::get<NTopic::TReadSessionEvent::TDataReceivedEvent>(*event).GetCompressedMessages().size(), 1u);
        UNIT_ASSERT(WaitBuffered(reader, 1));
    }

    Y_UNIT_TEST(CorruptKafkaBatchLeavesOnlyTheFollowingRawMessageBuffered) {
        using namespace NTopic::NTests;
        // The batch is truncated despite the one record advertised by the response's envelope.
        auto corrupt = KafkaBatch(10).substr(0, 65);
        CheckCorruptKafkaBatchLeavesOnlyTheFollowingRawMessageBuffered(corrupt, 1);
        // Also cover a response advertising ten records with a valid batch length and truncated bodies.
        corrupt[8] = corrupt[9] = corrupt[10] = 0;
        corrupt[11] = 65 - 12; // BatchLength
        CheckCorruptKafkaBatchLeavesOnlyTheFollowingRawMessageBuffered(corrupt, 10);
    }

    Y_UNIT_TEST(LegacyKafkaBatchLeavesOnlyTheFollowingRawMessageBuffered) {
        // The envelope advertises two records. Its legacy payload uses magic 1, which the batch codec rejects.
        const unsigned char legacy[] = {
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x2A, 0x00, 0x00, 0x00, 0x22, 0x54, 0x45, 0x73, 0x90,
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0xEF, 0x00, 0x00, 0x00, 0x05, 0x6B, 0x65,
            0x79, 0x2D, 0x30, 0x00, 0x00, 0x00, 0x07, 0x76, 0x61, 0x6C, 0x75, 0x65, 0x2D, 0x30, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x2B, 0x00, 0x00, 0x00, 0x22, 0x5B, 0xD2, 0x93, 0xD6, 0x01, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0xF2, 0x00, 0x00, 0x00, 0x05, 0x6B, 0x65, 0x79, 0x2D,
            0x31, 0x00, 0x00, 0x00, 0x07, 0x76, 0x61, 0x6C, 0x75, 0x65, 0x2D, 0x31,
        };
        NTopic::NTests::CheckCorruptKafkaBatchLeavesOnlyTheFollowingRawMessageBuffered(
            std::string(std::begin(legacy), std::end(legacy)), 2);
    }

    Y_UNIT_TEST(ZeroRecordKafkaBatchKeepsTheFollowingRawMessageBuffered) {
        // The envelope advertises zero records, so the error message does not replace a buffered record.
        auto batch = NTopic::NTests::KafkaBatch(0);
        batch[16] = 3; // Magic
        NTopic::NTests::CheckCorruptKafkaBatchLeavesOnlyTheFollowingRawMessageBuffered(batch, 0);
    }

    Y_UNIT_TEST(CompressedKafkaBatchOfNoRecordsKeepsTheFollowingRawMessageBuffered) {
        using namespace NTopic::NTests;
        TMockedTopicReader reader({}, [](NTopic::TReadSessionSettings& settings) { settings.Decompress(false); });
        reader.StartPartition(1, "TestTopic", 0);
        reader.Respond(MakeBlobsResponse({
            {Ydb::Topic::CODEC_BATCH_KAFKA, 0, 0, KafkaBatch(0)}, {Ydb::Topic::CODEC_RAW, 0, 1, "message"},
        }));
        UNIT_ASSERT(WaitBuffered(reader, 1));
        // A byte budget of 1 takes the Kafka blob alone. The age reads the oldest receipt at once, so a release of the
        // RAW message would show here without a pass.
        UNIT_ASSERT(reader.Events->GetEvent(false, 1));
        UNIT_ASSERT(reader.Registry->Observe(LocalBufferMessageAgeMaxMetric, {}) > 0.0);
        UNIT_ASSERT(reader.Events->GetEvent(false));
        UNIT_ASSERT(WaitBuffered(reader, 0));
    }

    Y_UNIT_TEST(StandaloneEmptyKafkaBatchEventCommitDoesNotAdvanceOffset) {
        NTopic::NTests::CheckEmptyKafkaBatchCommit(false);
    }

    Y_UNIT_TEST(StandaloneEmptyKafkaBatchMessageCommitDoesNotAdvanceOffset) {
        NTopic::NTests::CheckEmptyKafkaBatchCommit(true);
    }

    Y_UNIT_TEST(CompressedBlobsLeaveTheBufferByTheirOwnWeightInEitherOrder) {
        NTopic::NTests::CheckCompressedBlobsLeaveTheBufferByTheirOwnWeight(false);
        NTopic::NTests::CheckCompressedBlobsLeaveTheBufferByTheirOwnWeight(true);
    }

    Y_UNIT_TEST(KafkaRecordsSkippedAsCommittedLeaveTheBufferWithTheEvent) {
        using namespace NTopic::NTests;
        TMockedTopicReader reader;
        reader.StartPartition(1, "TestTopic", 5);
        reader.Respond(MakeBlobsResponse({{Ydb::Topic::CODEC_BATCH_KAFKA, 0, 10, KafkaBatch(10)}, {Ydb::Topic::CODEC_RAW, 10, 1, "message"}}));
        UNIT_ASSERT(WaitBuffered(reader, 11));
        // A byte budget of 1 takes the Kafka blob alone, so the response stays alive with the RAW message.
        const auto event = reader.Events->GetEvent(false, 1);
        UNIT_ASSERT(event);
        UNIT_ASSERT_VALUES_EQUAL(std::get<NTopic::TReadSessionEvent::TDataReceivedEvent>(*event).GetMessages().size(), 5u);
        UNIT_ASSERT(WaitBuffered(reader, 1));
    }

    Y_UNIT_TEST(DirectReadBufferAgeStartsAtTheEnqueueTime) {
        using namespace NTopic::NTests;
        TMockedTopicReader reader;
        reader.StartPartition(1, "TestTopic", 0);
        Ydb::Topic::StreamDirectReadMessage::DirectReadResponse response;
        response.set_partition_session_id(1);
        response.set_direct_read_id(1);
        auto* data = response.mutable_partition_data();
        data->set_partition_session_id(1);
        auto* batch = data->add_batches();
        batch->set_codec(Ydb::Topic::CODEC_RAW);
        batch->add_message_data()->set_data("message");
        auto responses = std::make_shared<TLockFreeQueue<NTopic::TDirectReadResponse>>();
        responses->Enqueue(NTopic::TDirectReadResponse{std::move(response), std::chrono::steady_clock::now() - std::chrono::hours(1)});
        NTopic::TDirectReadSessionControlCallbacks(reader.Context).OnDirectReadDone(responses);
        UNIT_ASSERT(WaitBuffered(reader, 1));
        UNIT_ASSERT(reader.Registry->Observe(LocalBufferMessageAgeMaxMetric, {}) >= 3600.0);
    }

    Y_UNIT_TEST(AbortSessionReleasesContexts) {
        TReadSessionImplTestSetup setup;
        auto session = setup.GetSession();
        std::weak_ptr<NYdbGrpc::IQueueClientContext> root = setup.FakeContext;
        setup.FakeContext.reset();
        EXPECT_CALL(*setup.MockProcessorFactory, OnCreateProcessor(1));
        UNIT_ASSERT(session->Reconnect(TPlainStatus(EStatus::UNAVAILABLE, "Retry")));
        for (const auto& context : setup.MockProcessorFactory->Contexts) {
            UNIT_ASSERT(!context.expired());
        }
        setup.MockProcessorFactory->Validate();
        session->AbortSession(EStatus::ABORTED, "Terminal error");
        UNIT_ASSERT(root.expired());
        for (const auto& context : setup.MockProcessorFactory->Contexts) {
            UNIT_ASSERT(context.expired());
        }
        UNIT_ASSERT(!session->Reconnect(TPlainStatus{}));
    }

    Y_UNIT_TEST(DirectTerminalCallbacksCanCloseReader) {
        using TSetup = NTopic::NTests::TDirectReadSessionImplTestSetup;
        for (auto failure : {TSetup::EFailure::Connect, TSetup::EFailure::Read, TSetup::EFailure::Start, TSetup::EFailure::Reconnect}) {
            TSetup::CheckTerminalCallback(failure);
        }
    }

    Y_UNIT_TEST(DirectReadReceiptTimeIsTheEnqueueTime) {
        using namespace NTopic::NTests;
        TMockedTopicReader reader;
        reader.StartPartition(1, "TestTopic", 0);
        Ydb::Topic::StreamDirectReadMessage::DirectReadResponse response;
        response.set_partition_session_id(1);
        response.set_direct_read_id(1);
        auto* data = response.mutable_partition_data();
        data->set_partition_session_id(1);
        auto* batch = data->add_batches();
        batch->set_codec(Ydb::Topic::CODEC_GZIP);
        batch->add_message_data()->set_data(Compress("message"));
        auto responses = std::make_shared<TLockFreeQueue<NTopic::TDirectReadResponse>>();
        responses->Enqueue(NTopic::TDirectReadResponse{std::move(response), std::chrono::steady_clock::now() - std::chrono::hours(1)});
        NTopic::TDirectReadSessionControlCallbacks(reader.Context).OnDirectReadDone(responses);
        reader.StopExport();

        auto labels = MockedTopicLabels;
        labels.insert({{"codec", "gzip"}, {"outcome", "ok"}});
        const auto processing = reader.Registry->GetHistogram(ProcessingDurationMetric, labels);
        UNIT_ASSERT(processing);
        const auto values = processing->GetValues();
        UNIT_ASSERT_VALUES_EQUAL(values.size(), 1u);
        UNIT_ASSERT(values.front() >= 3600);
        const auto& requests = reader.Processor->Requests;
        UNIT_ASSERT_VALUES_EQUAL(std::count_if(requests.begin(), requests.end(), [](const auto& request) {
            return request.has_direct_read_ack();
        }), 1);
    }

    Y_UNIT_TEST(CodecLookupErrorIsCounted) {
        using namespace NTopic::NTests;
        TMockedTopicReader reader;
        reader.StartPartition(1, "TestTopic", 0);
        auto response = TMockedTopicReader::MakeReadResponse({1, 1});
        // No codec is registered for CODEC_CUSTOM, so its lookup fails before any codec call.
        response.mutable_read_response()->mutable_partition_data(0)->mutable_batches(1)->set_codec(Ydb::Topic::CODEC_CUSTOM);
        reader.Respond(std::move(response));
        reader.StopExport();

        auto labels = MockedTopicLabels;
        labels.insert({{"codec", "custom"}, {"outcome", "error"}, {"error.type", "codec_lookup_error"}});
        const auto processing = reader.Registry->GetHistogram(ProcessingDurationMetric, labels);
        UNIT_ASSERT(processing);
        UNIT_ASSERT_VALUES_EQUAL(processing->Count(), 1u);
        UNIT_ASSERT(!reader.Registry->GetHistogram("ydb.topic.reader.compression.duration", labels));
    }

    Y_UNIT_TEST(DirectTerminalCallbacksCountSessionErrors) {
        using TSetup = NTopic::NTests::TDirectReadSessionImplTestSetup;
        for (auto failure : {TSetup::EFailure::Connect, TSetup::EFailure::Read, TSetup::EFailure::Start,
                TSetup::EFailure::Reconnect, TSetup::EFailure::UnknownStartStatus}) {
            TSetup::CheckTerminalCallbackErrors(failure);
        }
    }

    Y_UNIT_TEST(DirectReadErrorAfterAbortRecordsNoSessionError) {
        NTopic::NTests::TDirectReadSessionImplTestSetup::CheckReadErrorAfterAbort();
    }

    Y_UNIT_TEST(FailedFirstConnectRecordsStopError) {
        NTopic::NTests::TDirectReadSessionImplTestSetup::CheckFailedFirstConnect(false);
    }

    Y_UNIT_TEST(CancelledFirstConnectRecordsNoSessionError) {
        NTopic::NTests::TDirectReadSessionImplTestSetup::CheckFailedFirstConnect(true);
    }

    Y_UNIT_TEST(CancelledDirectReadConnectRecordsNoSessionError) {
        NTopic::NTests::TDirectReadSessionImplTestSetup::CheckFailedFirstConnect(true, true);
    }

    Y_UNIT_TEST(CountsExactReaderBytesFromControlAndDirectStreams) {
        using TSetup = NTopic::NTests::TDirectReadSessionImplTestSetup;
        TSetup::CheckReceivedBytes(false);
        TSetup::CheckReceivedBytes(true);
    }

    Y_UNIT_TEST(SubsessionStampsOnlyWithMetrics) {
        using TSetup = NTopic::NTests::TDirectReadSessionImplTestSetup;
        auto exporter = std::make_shared<NObservability::TMetricExporter>();
        exporter->Start();
        const auto before = std::chrono::steady_clock::now();
        const auto stamped = TSetup::ReceiveResponse(
            NTopic::TReaderMetrics::Create(exporter, std::make_shared<NYdb::NTests::TFakeMetricRegistry>(), {}));
        const auto unstamped = TSetup::ReceiveResponse(nullptr);
        exporter->Stop();

        UNIT_ASSERT(stamped.ReceivedAt >= before);
        UNIT_ASSERT(unstamped.ReceivedAt == std::chrono::steady_clock::time_point{});
    }

    void SuccessfulInitImpl(bool thenTimeout) {
        TReadSessionImplTestSetup setup;
        setup.Settings
            .MaxTimeLag(TDuration::Seconds(32))
            .StartingMessageTimestamp(TInstant::Seconds(42));

        setup.Settings.Topics_[0]
            .StartingMessageTimestamp(TInstant::Seconds(146))
            .AppendPartitionGroupIds(100)
            .AppendPartitionGroupIds(101);

        EXPECT_CALL(*setup.MockProcessorFactory, OnCreateProcessor(_))
            .WillOnce([&](){
                if (thenTimeout) {
                    setup.MockProcessorFactory->CreateAndThenTimeout(setup.MockProcessor);
                } else {
                    setup.MockProcessorFactory->CreateProcessor(setup.MockProcessor);
                }
            });
        EXPECT_CALL(*setup.MockProcessor, OnInitRequest(_))
            .WillOnce([](const Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::InitRequest& req) {
                UNIT_ASSERT_STRINGS_EQUAL(req.consumer(), "TestConsumer");
                UNIT_ASSERT_VALUES_EQUAL(req.max_lag_duration_ms(), 32000);
                UNIT_ASSERT_VALUES_EQUAL(req.start_from_written_at_ms(), 42000);
                UNIT_ASSERT_VALUES_EQUAL(req.topics_read_settings_size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(req.topics_read_settings(0).topic(), "TestTopic");
                UNIT_ASSERT_VALUES_EQUAL(req.topics_read_settings(0).start_from_written_at_ms(), 146000);
                UNIT_ASSERT_VALUES_EQUAL(req.topics_read_settings(0).partition_group_ids_size(), 2);
                UNIT_ASSERT_VALUES_EQUAL(req.topics_read_settings(0).partition_group_ids(0), 100);
                UNIT_ASSERT_VALUES_EQUAL(req.topics_read_settings(0).partition_group_ids(1), 101);
            });
        setup.GetSession()->Start();
        setup.MockProcessorFactory->Wait();

        EXPECT_CALL(*setup.MockProcessor, OnReadRequest(_));
        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo().InitResponse("session id"));

        setup.AssertNoEvents();
    }

    Y_UNIT_TEST(SuccessfulInit) {
        SuccessfulInitImpl(false);
    }

    Y_UNIT_TEST(SuccessfulInitAndThenTimeoutCallback) {
        SuccessfulInitImpl(true);
    }

    void ReconnectOnTmpErrorImpl(bool timeout, bool thenSecondCallback) {
        TReadSessionImplTestSetup setup;
        EXPECT_CALL(*setup.MockProcessorFactory, OnCreateProcessor(_))
            .WillOnce([&](){
                if (timeout) {
                    if (thenSecondCallback) {
                        setup.MockProcessorFactory->TimeoutAndThenCreate(nullptr);
                    } else {
                        setup.MockProcessorFactory->Timeout();
                    }
                } else {
                    if (thenSecondCallback) {
                        setup.MockProcessorFactory->FailAndThenTimeout();
                    } else {
                        setup.MockProcessorFactory->FailCreation();
                    }
                }
            })
            .WillOnce([&](){ setup.MockProcessorFactory->CreateProcessor(setup.MockProcessor); });
        EXPECT_CALL(*setup.MockProcessor, OnInitRequest(_));
        setup.GetSession()->Start();
        setup.MockProcessorFactory->Wait();

        EXPECT_CALL(*setup.MockProcessor, OnReadRequest(_));
        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo().InitResponse("session id"));

        setup.AssertNoEvents();
    }

    Y_UNIT_TEST(ReconnectOnTmpError) {
        ReconnectOnTmpErrorImpl(false, false);
    }

    Y_UNIT_TEST(ReconnectOnTmpErrorAndThenTimeout) {
        ReconnectOnTmpErrorImpl(false, true);
    }

    Y_UNIT_TEST(ReconnectOnTimeout) {
        ReconnectOnTmpErrorImpl(true, false);
    }

    Y_UNIT_TEST(ReconnectOnTimeoutAndThenCreate) {
        ReconnectOnTmpErrorImpl(true, true);
    }

    void StopsRetryAfterFailedAttemptImpl(bool timeout) {
        TReadSessionImplTestSetup setup;
        setup.Settings.RetryPolicy(NYdb::NPersQueue::IRetryPolicy::GetNoRetryPolicy());
        EXPECT_CALL(*setup.MockProcessorFactory, OnCreateProcessor(_))
            .WillOnce([&]() {
                if (timeout)
                    setup.MockProcessorFactory->Timeout();
                else
                    setup.MockProcessorFactory->FailCreation();
            });

        //EXPECT_CALL(*setup.MockErrorHandler, AbortSession(_));

        setup.GetSession()->Start();
        setup.MockProcessorFactory->Wait();
        UNIT_ASSERT(setup.GetEventsQueue()->IsClosed());
    }


    Y_UNIT_TEST(StopsRetryAfterFailedAttempt) {
        StopsRetryAfterFailedAttemptImpl(false);
    }

    Y_UNIT_TEST(StopsRetryAfterTimeout) {
        StopsRetryAfterFailedAttemptImpl(true);
    }

    Y_UNIT_TEST(UsesOnRetryStateDuringRetries) {
        class TTestRetryState : public NYdb::NPersQueue::IRetryPolicy::IRetryState {
            TDuration Delay;

            TMaybe<TDuration> GetNextRetryDelay(NYdb::EStatus) override {
                Delay += TDuration::Seconds(1);
                return Delay;
            }
        };

        class TTestRetryPolicy : public NYdb::NPersQueue::IRetryPolicy {
            IRetryState::TPtr CreateRetryState() const override {
                return IRetryState::TPtr(new TTestRetryState());
            }
        };

        std::shared_ptr<NYdb::NPersQueue::IRetryPolicy::IRetryState> state(new TTestRetryState());
        TReadSessionImplTestSetup setup;
        ON_CALL(*setup.MockProcessorFactory, ValidateConnectTimeout(_))
            .WillByDefault([state](TDuration timeout) mutable {
                    UNIT_ASSERT_VALUES_EQUAL(timeout, *state->GetNextRetryDelay(NYdb::EStatus::INTERNAL_ERROR));
            });
        auto failCreation = [&]() {
            setup.MockProcessorFactory->FailCreation();
        };
        EXPECT_CALL(*setup.MockProcessorFactory, OnCreateProcessor(_))
            .WillOnce(failCreation)
            .WillOnce(failCreation)
            .WillOnce(failCreation)
            .WillOnce([](){}); // No action. The end of test.

        setup.GetSession()->Start();
        while (setup.MockProcessorFactory->CreateCallsCount < 4) {
            Sleep(TDuration::MilliSeconds(10));
        }
        setup.MockProcessorFactory->Wait();

        setup.AssertNoEvents();
    }

    Y_UNIT_TEST(ReconnectsAfterFailure) {
        TReadSessionImplTestSetup setup;
        setup.SuccessfulInit();

        auto secondProcessor = MakeIntrusive<TMockReadSessionProcessor>();
        EXPECT_CALL(*setup.MockProcessorFactory, OnCreateProcessor(2))
            .WillOnce([&](){ setup.MockProcessorFactory->CreateProcessor(secondProcessor); });

        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo().Failure()); // Callback will be called.

        setup.Session->Abort();

        setup.AssertNoEvents();

        setup.MockProcessor->Wait();
        secondProcessor->Wait();
        secondProcessor->Validate();

    }

    Y_UNIT_TEST(CreatePartitionStream) {
        TReadSessionImplTestSetup setup;
        setup.SuccessfulInit();

        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo().CreatePartitionStream()); // Callback will be called.
        {
            std::vector<TReadSessionEvent::TEvent> events = setup.EventsQueue->GetEvents(true);
            UNIT_ASSERT_VALUES_EQUAL(events.size(), 1);
            UNIT_ASSERT_EVENT_TYPE(events[0], TReadSessionEvent::TCreatePartitionStreamEvent);
            auto& event = std::get<TReadSessionEvent::TCreatePartitionStreamEvent>(events[0]);
            auto stream = event.GetPartitionStream();
            UNIT_ASSERT(stream);

            EXPECT_CALL(*setup.MockProcessor, OnStartReadRequest(_))
                .WillOnce([](const Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::StartRead& req) {
                    UNIT_ASSERT_STRINGS_EQUAL(req.topic().path(), "TestTopic");
                    UNIT_ASSERT_STRINGS_EQUAL(req.cluster(), "TestCluster");
                    UNIT_ASSERT_VALUES_EQUAL(req.partition(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(req.assign_id(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(req.read_offset(), 13);
                    UNIT_ASSERT_VALUES_EQUAL(req.commit_offset(), 31);
                });

            event.Confirm(13, 31);
        }
    }

    void DestroyPartitionStreamImpl(bool forceful) {
        TReadSessionImplTestSetup setup;
        setup.SuccessfulInit();

        Y_UNUSED(forceful);
        TPartitionStream::TPtr stream = setup.CreatePartitionStream();

        // Send release by server.
        {
            TMockReadSessionProcessor::TServerReadInfo resp;
            if (forceful) {
                resp.ForcefulReleasePartitionStream();
            } else {
                resp.ReleasePartitionStream();
            }
            setup.MockProcessor->AddServerResponse(resp); // Callback will be called.
        }

        // Check destroy event.
        if (!forceful) {
            std::optional<TReadSessionEvent::TEvent> event = setup.EventsQueue->GetEvent(true);
            UNIT_ASSERT(event);
            UNIT_ASSERT_EVENT_TYPE(*event, TReadSessionEvent::TDestroyPartitionStreamEvent);
            auto& destroyEvent = std::get<TReadSessionEvent::TDestroyPartitionStreamEvent>(*event);
            UNIT_ASSERT_EQUAL(destroyEvent.GetPartitionStream(), stream);

            EXPECT_CALL(*setup.MockProcessor, OnReleasedRequest(_))
                .WillOnce([](const Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::Released& req) {
                    UNIT_ASSERT_STRINGS_EQUAL(req.topic().path(), "TestTopic");
                    UNIT_ASSERT_STRINGS_EQUAL(req.cluster(), "TestCluster");
                    UNIT_ASSERT_VALUES_EQUAL(req.partition(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(req.assign_id(), 1);
                });

            destroyEvent.Confirm();
        }

        // Check closed event.
        {
            std::optional<TReadSessionEvent::TEvent> event = setup.EventsQueue->GetEvent(true);
            UNIT_ASSERT(event);
            UNIT_ASSERT_EVENT_TYPE(*event, TReadSessionEvent::TPartitionStreamClosedEvent);
            auto& closedEvent = std::get<TReadSessionEvent::TPartitionStreamClosedEvent>(*event);
            UNIT_ASSERT_EQUAL(closedEvent.GetPartitionStream(), stream);

            if (forceful) {
                UNIT_ASSERT_EQUAL_C(closedEvent.GetReason(), TReadSessionEvent::TPartitionStreamClosedEvent::EReason::Lost, DebugString(*event));
            } else {
                UNIT_ASSERT_EQUAL_C(closedEvent.GetReason(), TReadSessionEvent::TPartitionStreamClosedEvent::EReason::DestroyConfirmedByUser, DebugString(*event));
            }
        }
    }

    Y_UNIT_TEST(ForcefulDestroyPartitionStream) {
        DestroyPartitionStreamImpl(true);
    }

    Y_UNIT_TEST(DestroyPartitionStreamRequest) {
        DestroyPartitionStreamImpl(false);
    }

    Y_UNIT_TEST(ProperlyOrdersDecompressedData) {
        TReadSessionImplTestSetup setup;
        setup.Settings.DecompressionExecutor(std::make_shared<TReorderingExecutor>());
        setup.SuccessfulInit();
        TPartitionStream::TPtr stream = setup.CreatePartitionStream();
        for (ui64 i = 1; i <= 2; ++i) {
            setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                                   .PartitionData(i)
                                                   .Batch("src_id")
                                                   .CompressMessage(i, TStringBuilder() << "message" << i)); // Callback will be called.
        }

        for (ui64 i = 1; i <= 2; ) {
            std::optional<TReadSessionEvent::TEvent> event = setup.EventsQueue->GetEvent(true);
            UNIT_ASSERT(event);
            UNIT_ASSERT_EVENT_TYPE(*event, TReadSessionEvent::TDataReceivedEvent);
            auto& dataEvent = std::get<TReadSessionEvent::TDataReceivedEvent>(*event);
            for (ui32 j = 0; j < dataEvent.GetMessages().size(); ++j, ++i) {
                UNIT_ASSERT_VALUES_EQUAL(dataEvent.GetMessages()[j].GetData(), TStringBuilder() << "message" << i);
            }
        }

        setup.AssertNoEvents();
    }

    Y_UNIT_TEST(BrokenCompressedData) {
        TReadSessionImplTestSetup setup;
        setup.Settings.DecompressionExecutor(std::make_shared<TReorderingExecutor>(1));
        setup.SuccessfulInit();
        TPartitionStream::TPtr stream = setup.CreatePartitionStream();
        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                                   .PartitionData(1)
                                                   .Batch("src_id")
                                                   .BrokenCompressMessage(1, "message")
                                                   .CompressMessage(2, "message2")
                                                   .CompressMessage(3, "message3"));

        // Exception was passed during decompression.
        {
            std::optional<TReadSessionEvent::TEvent> event = setup.EventsQueue->GetEvent(true);
            UNIT_ASSERT(event);
            UNIT_ASSERT_EVENT_TYPE(*event, TReadSessionEvent::TDataReceivedEvent);
            auto& dataEvent = std::get<TReadSessionEvent::TDataReceivedEvent>(*event);
            Cerr << dataEvent.DebugString() << "\n";
            UNIT_ASSERT_VALUES_EQUAL(dataEvent.GetMessages().size(), 3);
            UNIT_ASSERT_EXCEPTION(dataEvent.GetMessages()[0].GetData(), TZLibDecompressorError);
            UNIT_ASSERT_VALUES_EQUAL(dataEvent.GetMessages()[1].GetData(), "message2");
            UNIT_ASSERT_VALUES_EQUAL(dataEvent.GetMessages()[2].GetData(), "message3");
        }

        setup.AssertNoEvents();
    }

    void DecompressImpl(Ydb::PersQueue::V1::Codec codec, const TString& data = "msg", ::IExecutor::TPtr executor = nullptr) {
        TReadSessionImplTestSetup setup;
        if (executor) {
            setup.Settings.DecompressionExecutor(executor);
        }
        setup.SuccessfulInit(false);
        TPartitionStream::TPtr stream = setup.CreatePartitionStream();

        EXPECT_CALL(*setup.MockProcessor, OnReadRequest(_));
        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                               .PartitionData(1)
                                               .Batch("src_id")
                                               .CompressMessage(1, data, codec));

        std::optional<TReadSessionEvent::TEvent> event = setup.EventsQueue->GetEvent(true);
        UNIT_ASSERT(event);
        UNIT_ASSERT_EVENT_TYPE(*event, TReadSessionEvent::TDataReceivedEvent);
        auto& dataEvent = std::get<TReadSessionEvent::TDataReceivedEvent>(*event);
        UNIT_ASSERT_VALUES_EQUAL(dataEvent.GetMessages().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(dataEvent.GetMessages()[0].GetData(), data);

        setup.AssertNoEvents();
    }

    Y_UNIT_TEST(DecompressRaw) {
        DecompressImpl(Ydb::PersQueue::V1::CODEC_RAW);
        DecompressImpl(Ydb::PersQueue::V1::CODEC_UNSPECIFIED); // The same.
    }

    Y_UNIT_TEST(DecompressGzip) {
        DecompressImpl(Ydb::PersQueue::V1::CODEC_GZIP);
    }

    Y_UNIT_TEST(DecompressZstd) {
        DecompressImpl(Ydb::PersQueue::V1::CODEC_ZSTD);
    }

    Y_UNIT_TEST(DecompressRawEmptyMessage) {
        DecompressImpl(Ydb::PersQueue::V1::CODEC_RAW, "");
        DecompressImpl(Ydb::PersQueue::V1::CODEC_UNSPECIFIED, ""); // The same.
    }

    Y_UNIT_TEST(DecompressGzipEmptyMessage) {
        DecompressImpl(Ydb::PersQueue::V1::CODEC_GZIP, "");
    }

    Y_UNIT_TEST(DecompressZstdEmptyMessage) {
        DecompressImpl(Ydb::PersQueue::V1::CODEC_ZSTD, "");
    }

    Y_UNIT_TEST(DecompressWithSynchronousExecutor) {
        DecompressImpl(Ydb::PersQueue::V1::CODEC_ZSTD, "msg", CreateSyncExecutor());
    }

    TString GenerateMessageData(size_t size) {
        TString result;
        result.reserve(size);
        unsigned char ch = static_cast<unsigned char>(size);
        while (size--) {
            result.append(static_cast<char>(ch));
            do {
                ch = ch * 7 + 23;
            } while (ch == 0);
        }
        return result;
    }

    void PacksBatchesImpl(size_t serverBatchesCount, size_t messagesInServerBatchCount, size_t messageSize, size_t batchLimit, size_t batches, size_t messagesInBatch, size_t expectedTasks = 0, size_t reorderedCycleSize = 0, size_t memoryLimit = 0) {
        if (!expectedTasks) {
            expectedTasks = serverBatchesCount;
        }
        if (!reorderedCycleSize) {
            reorderedCycleSize = expectedTasks;
        }
        TReadSessionImplTestSetup setup;
        if (memoryLimit) {
            setup.Settings.MaxMemoryUsageBytes(memoryLimit);
        }
        auto executor = std::make_shared<TReorderingExecutor>(reorderedCycleSize);
        setup.Settings.DecompressionExecutor(executor);
        setup.SuccessfulInit();
        TPartitionStream::TPtr stream = setup.CreatePartitionStream();

        const TString messageData = GenerateMessageData(messageSize);
        const TString compressedMessageData = Compress(messageData);
        Cerr << "Message data size: " << messageData.size() << Endl;
        Cerr << "Compressed message data size: " << compressedMessageData.size() << Endl;
        ui64 offset = 1;
        ui64 seqNo = 42;
        THashSet<ui64> committedCookies;
        THashSet<ui64> committedOffsets;
        EXPECT_CALL(*setup.MockProcessor, OnCommitRequest(_))
            .WillRepeatedly([&committedCookies, &committedOffsets](const Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::Commit& req) {
                for (const auto& commit : req.cookies()) {
                    committedCookies.insert(commit.partition_cookie());
                }
                for (const auto& range : req.offset_ranges()) {
                    Cerr << "GOT RANGE " << range.start_offset() << " " << range.end_offset() << "\n";
                    for (ui64 i = range.start_offset(); i < range.end_offset(); ++i) {
                        committedOffsets.insert(i);
                    }
                }
            });

        for (ui64 i = 1; i <= serverBatchesCount; ++i) {
            TMockReadSessionProcessor::TServerReadInfo resp;
            resp.PartitionData(i).Batch("src_id", TInstant::Seconds(123), "127.0.0.1", { { "k", "v" }, { "k1", "v1" }});
            for (size_t j = 0; j < messagesInServerBatchCount; ++j) {
                resp.Message(offset++, compressedMessageData, Ydb::PersQueue::V1::CODEC_GZIP, seqNo++);
                if (j == messagesInServerBatchCount / 2) { // This may lead to empty batch. Client is expected to behave well with empty batch in protobuf.
                    resp.Batch("src_id_2", TInstant::Seconds(321), "1.0.0.127", { { "v", "k" }, { "v1", "k1" }});
                }
            }
            setup.MockProcessor->AddServerResponse(resp);
        }

        ui64 prevOffset = 0;
        ui64 prevSeqNo = 41;
        for (size_t i = 0; i < batches; ++i) {
            Cerr << "Getting new event" << Endl;
            std::optional<TReadSessionEvent::TEvent> event = setup.EventsQueue->GetEvent(true, batchLimit);
            UNIT_ASSERT(event);
            UNIT_ASSERT_EVENT_TYPE(*event, TReadSessionEvent::TDataReceivedEvent);
            Cerr << DebugString(*event) << Endl;
            auto& dataEvent = std::get<TReadSessionEvent::TDataReceivedEvent>(*event);
            UNIT_ASSERT_VALUES_EQUAL(dataEvent.GetMessages().size(), messagesInBatch);
            for (const auto& message : dataEvent.GetMessages()) {
                auto meta = message.GetMeta();
                UNIT_ASSERT_VALUES_EQUAL(message.GetData(), messageData);
                UNIT_ASSERT_VALUES_EQUAL(message.GetOffset(), prevOffset + 1);
                UNIT_ASSERT_VALUES_EQUAL(message.GetSeqNo(), prevSeqNo + 1);
                ++prevOffset;
                ++prevSeqNo;
                UNIT_ASSERT_VALUES_EQUAL(message.GetCreateTime(), TInstant::MilliSeconds(42));
                if (message.GetMessageGroupId() == "src_id") {
                    UNIT_ASSERT_VALUES_EQUAL(message.GetWriteTime(), TInstant::Seconds(123));
                    UNIT_ASSERT_VALUES_EQUAL(message.GetIp(), "127.0.0.1");
                    UNIT_ASSERT_VALUES_EQUAL(meta->Fields.at("k"), "v");
                    UNIT_ASSERT_VALUES_EQUAL(meta->Fields.at("k1"), "v1");
                } else if (message.GetMessageGroupId() == "src_id_2") {
                    UNIT_ASSERT_VALUES_EQUAL(message.GetWriteTime(), TInstant::Seconds(321));
                    UNIT_ASSERT_VALUES_EQUAL(message.GetIp(), "1.0.0.127");
                    UNIT_ASSERT_VALUES_EQUAL(meta->Fields.at("v"), "k");
                    UNIT_ASSERT_VALUES_EQUAL(meta->Fields.at("v1"), "k1");
                } else {
                    UNIT_ASSERT_C(false, message.GetMessageGroupId());
                }
            }
            dataEvent.Commit();
        }
        if (committedOffsets.empty()) {
            UNIT_ASSERT_VALUES_EQUAL(committedCookies.size(), serverBatchesCount);
            for (ui64 i = 1; i <= serverBatchesCount; ++i) {
                UNIT_ASSERT(committedCookies.contains(i));
            }
        } else {
            UNIT_ASSERT_VALUES_EQUAL(committedOffsets.size(), batches * messagesInBatch + 1);
            for (ui64 i = 0; i <= batches * messagesInBatch; ++i) {
                UNIT_ASSERT(committedOffsets.contains(i));
            }

        }
        UNIT_ASSERT_VALUES_EQUAL(executor->GetTasksAdded(), expectedTasks);

        setup.AssertNoEvents();
    }

    Y_UNIT_TEST(PacksBatches_BatchABitBiggerThanLimit) {
        const size_t serverBatchesCount = 2;
        const size_t messagesInServerBatchCount = 4;
        const size_t messageSize = 11;
        const size_t batchLimit = 20;
        const size_t batches = 4;
        const size_t messagesInBatch = 2;
        PacksBatchesImpl(serverBatchesCount, messagesInServerBatchCount, messageSize, batchLimit, batches, messagesInBatch);
    }

    Y_UNIT_TEST(PacksBatches_ExactlyTwoMessagesInBatch) {
        const size_t serverBatchesCount = 2;
        const size_t messagesInServerBatchCount = 4;
        const size_t messageSize = 10; // Exactly two messages in batch.
        const size_t batchLimit = 20;
        const size_t batches = 4;
        const size_t messagesInBatch = 2;
        PacksBatchesImpl(serverBatchesCount, messagesInServerBatchCount, messageSize, batchLimit, batches, messagesInBatch);
    }

    Y_UNIT_TEST(PacksBatches_BatchesEqualToServerBatches) {
        const size_t serverBatchesCount = 2;
        const size_t messagesInServerBatchCount = 4;
        const size_t messageSize = 10;
        const size_t batchLimit = 40; // As in server messages.
        const size_t batches = 2;
        const size_t messagesInBatch = 4;
        PacksBatchesImpl(serverBatchesCount, messagesInServerBatchCount, messageSize, batchLimit, batches, messagesInBatch);
    }

    Y_UNIT_TEST(PacksBatches_OneMessageInEveryBatch) {
        const size_t serverBatchesCount = 2;
        const size_t messagesInServerBatchCount = 4;
        const size_t messageSize = 100;
        const size_t batchLimit = 90; // One message in every batch.
        const size_t batches = 8;
        const size_t messagesInBatch = 1;
        PacksBatchesImpl(serverBatchesCount, messagesInServerBatchCount, messageSize, batchLimit, batches, messagesInBatch);
    }

    Y_UNIT_TEST(PacksBatches_BigBatchDecompressWithTwoBatchTasks) {
        const size_t serverBatchesCount = 1;
        const size_t messagesInServerBatchCount = 200; // Many messages in order to fit in two 512 KB-tasks packs.
        const size_t messageSize = 1000000;
        const size_t batchLimit = std::numeric_limits<size_t>::max();
        const size_t batches = 1;
        const size_t messagesInBatch = messagesInServerBatchCount;
        const size_t expectedDecompressionTasksCount = 2;
        PacksBatchesImpl(serverBatchesCount, messagesInServerBatchCount, messageSize, batchLimit, batches, messagesInBatch, expectedDecompressionTasksCount);
    }

    Y_UNIT_TEST(PacksBatches_DecompressesOneMessagePerTime) {
        const size_t serverBatchesCount = 1;
        const size_t messagesInServerBatchCount = 10; // Many messages in order to fit in two 512 KB-tasks packs.
        const size_t messageSize = 1000000;
        const size_t batchLimit = std::numeric_limits<size_t>::max();
        const size_t batches = 1;
        const size_t messagesInBatch = 10;
        const size_t expectedDecompressionTasksCount = 1;
        const size_t reorderedCycleSize = 1;
        const size_t memoryLimit = 10;
        PacksBatchesImpl(serverBatchesCount, messagesInServerBatchCount, messageSize, batchLimit, batches, messagesInBatch, expectedDecompressionTasksCount, reorderedCycleSize, memoryLimit);
    }

    Y_UNIT_TEST(UnpackBigBatchWithTwoPartitions) {
        TReadSessionImplTestSetup setup;

        setup.Settings.MaxMemoryUsageBytes(5000);
        setup.SuccessfulInit();
        TPartitionStream::TPtr stream1 = setup.CreatePartitionStream("TestTopic", "TestCluster", 1, 1);
        TPartitionStream::TPtr stream2 = setup.CreatePartitionStream("TestTopic", "TestCluster", 2, 2);


        const TString messageData = GenerateMessageData(100);
        const TString compressedMessageData = Compress(messageData);
        ui64 offset = 1;
        ui64 seqNo = 42;

        for (ui64 partition = 1; partition <= 2; ++partition) {
            TMockReadSessionProcessor::TServerReadInfo resp;
            resp.PartitionData(partition, "TestTopic", "TestCluster", partition, partition)
                .Batch("src_id", TInstant::Seconds(123), "127.0.0.1", { { "k", "v" }, { "k1", "v1" }});

            for (size_t i = 0; i < 50; ++i) {
                if (i == 22) {
                    resp.Batch("src_id2", TInstant::Seconds(123), "127.0.0.1", { { "k", "v" }, { "k1", "v1" }});
                }
                resp.Message(offset++, compressedMessageData, Ydb::PersQueue::V1::CODEC_GZIP, seqNo++);
            }
            setup.MockProcessor->AddServerResponse(resp);
        }

        {
            std::vector<TReadSessionEvent::TEvent> events = setup.EventsQueue->GetEvents(true);
            UNIT_ASSERT_VALUES_EQUAL(events.size(), 1);
            UNIT_ASSERT_EVENT_TYPE(events[0], TReadSessionEvent::TDataReceivedEvent);
            TReadSessionEvent::TDataReceivedEvent& dataEvent = std::get<TReadSessionEvent::TDataReceivedEvent>(events[0]);
            UNIT_ASSERT_VALUES_EQUAL(dataEvent.GetMessages().size(), 50);
            UNIT_ASSERT_EQUAL(dataEvent.GetPartitionStream(), stream1);
        }

        {
            std::vector<TReadSessionEvent::TEvent> events = setup.EventsQueue->GetEvents(true);
            UNIT_ASSERT_VALUES_EQUAL(events.size(), 1);
            UNIT_ASSERT_EVENT_TYPE(events[0], TReadSessionEvent::TDataReceivedEvent);
            TReadSessionEvent::TDataReceivedEvent& dataEvent = std::get<TReadSessionEvent::TDataReceivedEvent>(events[0]);
            UNIT_ASSERT_VALUES_EQUAL(dataEvent.GetMessages().size(), 50);
            UNIT_ASSERT_EQUAL(dataEvent.GetPartitionStream(), stream2);
        }

        setup.AssertNoEvents();
    }

    Y_UNIT_TEST(PartitionStreamStatus) {
        TReadSessionImplTestSetup setup;
        setup.SuccessfulInit();
        TPartitionStream::TPtr stream = setup.CreatePartitionStream();
        EXPECT_CALL(*setup.MockProcessor, OnStatusRequest(_))
            .WillOnce([](const Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::Status& req) {
                UNIT_ASSERT_VALUES_EQUAL(req.topic().path(), "TestTopic");
                UNIT_ASSERT_VALUES_EQUAL(req.cluster(), "TestCluster");
                UNIT_ASSERT_VALUES_EQUAL(req.partition(), 1);
                UNIT_ASSERT_VALUES_EQUAL(req.assign_id(), 1);
            });
        // Another assign id.
        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                               .PartitionStreamStatus(11, 34, TInstant::Seconds(4), "TestTopic", "TestCluster", 1 /*partition*/, 13/*assign id to ignore*/));

        // Proper assign id.
        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo().PartitionStreamStatus(30, 42, TInstant::Seconds(20)));

        stream->RequestStatus();

        std::optional<TReadSessionEvent::TEvent> event = setup.EventsQueue->GetEvent(true);
        UNIT_ASSERT(event);
        UNIT_ASSERT_EVENT_TYPE(*event, TReadSessionEvent::TPartitionStreamStatusEvent);
        auto& statusEvent = std::get<TReadSessionEvent::TPartitionStreamStatusEvent>(*event);
        UNIT_ASSERT_VALUES_EQUAL(statusEvent.GetCommittedOffset(), 30);
        UNIT_ASSERT_VALUES_EQUAL(statusEvent.GetEndOffset(), 42);
        UNIT_ASSERT_VALUES_EQUAL(statusEvent.GetWriteWatermark(), TInstant::MilliSeconds(20000));

        setup.AssertNoEvents();
    }

    Y_UNIT_TEST(HoleBetweenOffsets) {
        TReadSessionImplTestSetup setup;
        setup.Settings.DecompressionExecutor(std::make_shared<TReorderingExecutor>(2ull));
        setup.SuccessfulInit();
        TPartitionStream::TPtr stream = setup.CreatePartitionStream();
        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                               .PartitionData(1)
                                               .Batch("src_id")
                                               .CompressMessage(1, "message1")
                                               .CompressMessage(2, "message2"));

        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                               .PartitionData(2)
                                               .Batch("src_id")
                                               .CompressMessage(10, "message3")
                                               .CompressMessage(11, "message4"));

        bool has1 = false;
        bool has2 = false;
        EXPECT_CALL(*setup.MockProcessor, OnCommitRequest(_))
            .WillRepeatedly([&](const Ydb::PersQueue::V1::MigrationStreamingReadClientMessage::Commit& req) {
                Cerr << "Got commit req " << req << "\n";
                for (const auto& commit : req.cookies()) {
                    if (commit.partition_cookie() == 1) {
                        has1 = true;
                    } else if (commit.partition_cookie() == 2) {
                        has2 = true;
                    } else {
                        UNIT_ASSERT(false);
                    }
                }
                for (const auto& range : req.offset_ranges()) {
                    Cerr << "RANGE " << range.start_offset() << " " << range.end_offset() << "\n";
                    if (range.start_offset() == 3 && range.end_offset() == 12) has1 = true;
                    else if (range.start_offset() == 0 && range.end_offset() == 3) has2 = true;
                    else UNIT_ASSERT(false);
                }
            });

        for (int i = 0; i < 2; ) {
            std::optional<TReadSessionEvent::TEvent> event = setup.EventsQueue->GetEvent(true);
            UNIT_ASSERT(event);
            UNIT_ASSERT_EVENT_TYPE(*event, TReadSessionEvent::TDataReceivedEvent);
            TReadSessionEvent::TDataReceivedEvent& dataEvent = std::get<TReadSessionEvent::TDataReceivedEvent>(*event);
            Cerr << "got data event: " << dataEvent.DebugString() << "\n";
            dataEvent.Commit();

            i += dataEvent.GetMessagesCount();
        }

        UNIT_ASSERT(has1);
        UNIT_ASSERT(has2);

        setup.AssertNoEvents();
    }

    Y_UNIT_TEST(CommitOffsetTwiceIsError) {
        TReadSessionImplTestSetup setup;
        setup.SuccessfulInit();
        TPartitionStream::TPtr stream = setup.CreatePartitionStream();
        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                               .PartitionData(1)
                                               .Batch("src_id")
                                               .CompressMessage(1, "message1"));

        std::optional<TReadSessionEvent::TEvent> event = setup.EventsQueue->GetEvent(true);
        UNIT_ASSERT(event);
        UNIT_ASSERT_EVENT_TYPE(*event, TReadSessionEvent::TDataReceivedEvent);
        TReadSessionEvent::TDataReceivedEvent& dataEvent = std::get<TReadSessionEvent::TDataReceivedEvent>(*event);

        // First time.
        dataEvent.GetMessages()[0].Commit();

        UNIT_ASSERT_EXCEPTION(dataEvent.GetMessages()[0].Commit(), NYdb::TContractViolation);
    }

    Y_UNIT_TEST(DataReceivedCallbackReal) {
        NYdb::NPersQueue::NTests::TPersQueueYdbSdkTestSetup setup("ReadSession");
        auto settings = setup.GetReadSessionSettings();

        auto calledPromise = NThreading::NewPromise<void>();
        int time = 0;

        settings.EventHandlers_.SimpleDataHandlers([&](TReadSessionEvent::TDataReceivedEvent& event) {
            for (auto& message: event.GetMessages()) {
                ++time;
                Cerr << "GOT MESSAGE: " << message.DebugString(true) << "\n";
                UNIT_ASSERT_VALUES_EQUAL(message.GetData(), TStringBuilder() << "message" << time);
                if (time == 3) {
                    calledPromise.SetValue();
                }
            }
            UNIT_ASSERT(time <= 3);
        }, true);

        std::shared_ptr<IReadSession> session = setup.GetPersQueueClient().CreateReadSession(settings);

        UNIT_ASSERT(!calledPromise.GetFuture().Wait(TDuration::Seconds(5)));

        setup.WriteToTopic({"message1"}, false);
        setup.WriteToTopic({"message2"}, false);
        Sleep(TDuration::Seconds(1));
        setup.WriteToTopic({"message3"}, false);

        calledPromise.GetFuture().Wait();
        Sleep(TDuration::Seconds(10));
    }

    Y_UNIT_TEST(DataReceivedCallback) {
        TReadSessionImplTestSetup setup;
        setup.Settings.DecompressionExecutor(std::make_shared<TReorderingExecutor>(2ull));
        auto calledPromise = NThreading::NewPromise<void>();
        int time = 0;
        setup.Settings.EventHandlers_.DataReceivedHandler([&](TReadSessionEvent::TDataReceivedEvent& event) {
            for (ui32 i = 0; i < event.GetMessages().size(); ++i) {
                ++time;
                UNIT_ASSERT_VALUES_EQUAL(event.GetMessages()[i].GetData(), TStringBuilder() << "message" << time);

                if (time == 2) {
                    calledPromise.SetValue();
                }
            }
        });
        setup.SuccessfulInit();
        TPartitionStream::TPtr stream = setup.CreatePartitionStream();
        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                               .PartitionData(1)
                                               .Batch("src_id")
                                               .CompressMessage(1, "message1"));
        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                               .PartitionData(2)
                                               .Batch("src_id")
                                               .CompressMessage(2, "message2"));

        //
        // when the PartitionStreamClosed arrives the raw messages are deleted
        // we give time to process the messages
        //
        Sleep(TDuration::Seconds(2));

        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                               .ForcefulReleasePartitionStream());
        std::optional<TReadSessionEvent::TEvent> event = setup.EventsQueue->GetEvent(true);
        UNIT_ASSERT(event);
        UNIT_ASSERT_EVENT_TYPE(*event, TReadSessionEvent::TPartitionStreamClosedEvent);
        calledPromise.GetFuture().Wait();
    }

    Y_UNIT_TEST(PartitionStreamCallbacks) {
        TReadSessionImplTestSetup setup;
        bool createCalled = false;
        setup.Settings.EventHandlers_.CreatePartitionStreamHandler([&](TReadSessionEvent::TCreatePartitionStreamEvent&) {
            createCalled = true;
        });
        auto destroyCalledPromise = NThreading::NewPromise<TReadSessionEvent::TDestroyPartitionStreamEvent>();
        auto destroyCalled = destroyCalledPromise.GetFuture();
        setup.Settings.EventHandlers_.DestroyPartitionStreamHandler([destroyCalledPromise = std::move(destroyCalledPromise)](TReadSessionEvent::TDestroyPartitionStreamEvent& event) mutable {
            destroyCalledPromise.SetValue(std::move(event));
        });
        auto closedCalledPromise = NThreading::NewPromise<void>();
        auto closedCalled = closedCalledPromise.GetFuture();
        setup.Settings.EventHandlers_.PartitionStreamClosedHandler([&](TReadSessionEvent::TPartitionStreamClosedEvent&) {
            closedCalledPromise.SetValue();
        });

        setup.SuccessfulInit();
        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                               .CreatePartitionStream());
        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                               .PartitionData(1)
                                               .Batch("src_id")
                                               .CompressMessage(1, "message1"));

        std::optional<TReadSessionEvent::TEvent> event = setup.EventsQueue->GetEvent(true);
        UNIT_ASSERT(event);
        UNIT_ASSERT_EVENT_TYPE(*event, TReadSessionEvent::TDataReceivedEvent);

        UNIT_ASSERT(createCalled);
        UNIT_ASSERT(!destroyCalled.HasValue());
        UNIT_ASSERT(!closedCalled.HasValue());

        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                               .ReleasePartitionStream());
        destroyCalled.Wait();
        UNIT_ASSERT(!closedCalled.HasValue());

        destroyCalled.ExtractValue().Confirm();
        closedCalled.Wait();
    }

    Y_UNIT_TEST(CommonHandler) {
        bool createCalled = false;
        bool dataCalled = false;
        auto callPromise = NThreading::NewPromise<void>();
        TReadSessionImplTestSetup setup;
        setup.Settings.EventHandlers_.CommonHandler([&](TReadSessionEvent::TEvent& event) {
            if (std::holds_alternative<TReadSessionEvent::TCreatePartitionStreamEvent>(event)) {
                UNIT_ASSERT(!createCalled);
                createCalled = true;
            } else if (std::holds_alternative<TReadSessionEvent::TDataReceivedEvent>(event)) {
                UNIT_ASSERT(!dataCalled);
                dataCalled = true;
            } else {
                UNIT_ASSERT(false);
            }
            if (createCalled && dataCalled) {
                UNIT_ASSERT_C(!callPromise.HasValue(), "Event: " << DebugString(event));
                callPromise.SetValue();
            }
        });
        setup.SuccessfulInit();
        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                               .CreatePartitionStream());
        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                               .PartitionData(1)
                                               .Batch("src_id")
                                               .CompressMessage(1, "message1"));

        callPromise.GetFuture().Wait();
    }

    void SimpleDataHandlersImpl(bool withCommit, bool withGracefulRelease) {
        TReadSessionImplTestSetup setup;
        auto dataReceived = std::make_shared<NThreading::TPromise<void>>(NThreading::NewPromise<void>());
        auto dataReceivedFuture = dataReceived->GetFuture();
        std::shared_ptr<TMaybe<TReadSessionEvent::TDataReceivedEvent>> dataReceivedEvent = std::make_shared<TMaybe<TReadSessionEvent::TDataReceivedEvent>>();
        setup.Settings.EventHandlers_.SimpleDataHandlers([dataReceivedEvent,dataReceived](TReadSessionEvent::TDataReceivedEvent& event) mutable {
            *dataReceivedEvent = std::move(event);
            dataReceived->SetValue();
        }, withCommit, withGracefulRelease);
        setup.SuccessfulInit();

        auto commitCalled = std::make_shared<NThreading::TPromise<void>>(NThreading::NewPromise<void>());
        auto commitCalledFuture = commitCalled->GetFuture();

        if (withCommit) {
            EXPECT_CALL(*setup.MockProcessor, OnCommitRequest(_))
                .WillOnce([commitCalled](){ commitCalled->SetValue(); });
        }

        auto destroyCalled = std::make_shared<NThreading::TPromise<void>>(NThreading::NewPromise<void>());
        auto destroyCalledFuture = destroyCalled->GetFuture();
        EXPECT_CALL(*setup.MockProcessor, OnReleasedRequest(_))
            .WillOnce([destroyCalled](){ destroyCalled->SetValue(); });

        EXPECT_CALL(*setup.MockProcessor, OnStartReadRequest(_));
        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                               .CreatePartitionStream());

        UNIT_ASSERT(!dataReceivedFuture.Wait(TDuration::MilliSeconds(100)));

        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                               .PartitionData(1)
                                               .Batch("src_id")
                                               .CompressMessage(1, "msg")
                                               .Batch("src_id")
                                               .CompressMessage(2, "msg"));

        dataReceivedFuture.Wait();
        UNIT_ASSERT(*dataReceivedEvent);

        UNIT_ASSERT_VALUES_EQUAL((*dataReceivedEvent)->GetMessages().size(), 2);

        if (withCommit) {
            commitCalledFuture.Wait();
        } else {
            UNIT_ASSERT(!commitCalledFuture.Wait(TDuration::MilliSeconds(100)));
        }

        setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                               .ReleasePartitionStream());

        if (!withCommit && withGracefulRelease) {
            UNIT_ASSERT(!destroyCalledFuture.Wait(TDuration::MilliSeconds(100)));

            (*dataReceivedEvent)->Commit();
            UNIT_ASSERT(!destroyCalledFuture.Wait(TDuration::MilliSeconds(100)));
        }

        if (withCommit) {
            commitCalledFuture.Wait();
        }
        if (withCommit || withGracefulRelease) {
            setup.MockProcessor->AddServerResponse(TMockReadSessionProcessor::TServerReadInfo()
                                                   .CommitAcknowledgement(1));
        }

        destroyCalledFuture.Wait();

        // Guarantee that all callbacks are finished.
        setup.Session->Abort();
    }

    Y_UNIT_TEST(SimpleDataHandlers) {
        SimpleDataHandlersImpl(false, false);
    }

    Y_UNIT_TEST(SimpleDataHandlersWithCommit) {
        SimpleDataHandlersImpl(true, false);
    }

    Y_UNIT_TEST(SimpleDataHandlersWithGracefulRelease) {
        SimpleDataHandlersImpl(false, true);
    }

    Y_UNIT_TEST(SimpleDataHandlersWithGracefulReleaseWithCommit) {
        SimpleDataHandlersImpl(true, true);
    }

    Y_UNIT_TEST(LOGBROKER_7702) {
        using namespace NYdb::NPersQueue;

        using TServiceEvent =
            typename NTopic::TAReadSessionEvent<true>::TPartitionStreamStatusEvent;

#define UNIT_ASSERT_CONTROL_EVENT() \
        { \
            using TExpectedEvent = typename NTopic::TAReadSessionEvent<true>::TPartitionStreamStatusEvent; \
\
            size_t maxByteSize = std::numeric_limits<size_t>::max();\
            NTopic::TUserRetrievedEventsInfoAccumulator<true> accumulator; \
\
            auto event = sessionQueue.GetEventImpl(maxByteSize, accumulator); \
\
            UNIT_ASSERT(event);\
            UNIT_ASSERT(std::holds_alternative<TExpectedEvent>(event->GetEvent()));\
        }

#define UNIT_ASSERT_DATA_EVENT(count) \
        { \
            using TExpectedEvent = typename NTopic::TAReadSessionEvent<true>::TDataReceivedEvent; \
\
            size_t maxByteSize = std::numeric_limits<size_t>::max(); \
            NTopic::TUserRetrievedEventsInfoAccumulator<true> accumulator; \
\
            auto event = sessionQueue.GetEventImpl(maxByteSize, accumulator); \
\
            UNIT_ASSERT(event);\
            UNIT_ASSERT(std::holds_alternative<TExpectedEvent>(event->GetEvent())); \
            UNIT_ASSERT_VALUES_EQUAL(std::get<TExpectedEvent>(event->GetEvent()).GetMessagesCount(), count); \
        }

        NTopic::TAReadSessionSettings<true> settings;
        std::shared_ptr<TSingleClusterReadSessionImpl> session;
        auto cbCtx = std::make_shared<TCallbackContext<TSingleClusterReadSessionImpl>>(session);
        TReadSessionEventsQueue sessionQueue{settings};

        auto stream = MakeIntrusive<TPartitionStreamImpl>(1ull,
                                                                "",
                                                                "",
                                                                1ull,
                                                                1ull,
                                                                1ull,
                                                                0ull,
                                                                cbCtx);

        NTopic::TPartitionData<true> message;
        Ydb::PersQueue::V1::MigrationStreamingReadServerMessage_DataBatch_Batch* batch =
            message.mutable_batches()->Add();
        Ydb::PersQueue::V1::MigrationStreamingReadServerMessage_DataBatch_MessageData* messageData =
            batch->mutable_message_data()->Add();
        *messageData->mutable_data() = "*";

        auto data = std::make_shared<NTopic::TDataDecompressionInfo<true>>(std::move(message),
                                                                   cbCtx,
                                                                   false,
                                                                   0);

        std::atomic<NTopic::EDecompressionTaskState> state = NTopic::EDecompressionTaskState::Ready;

        stream->InsertDataEvent(0, 0, data, state);
        stream->InsertEvent(TServiceEvent{stream, 0, 0, 0, {}});
        stream->InsertDataEvent(0, 0, data, state);
        stream->InsertDataEvent(0, 0, data, state);
        stream->InsertEvent(TServiceEvent{stream, 0, 0, 0, {}});
        stream->InsertEvent(TServiceEvent{stream, 0, 0, 0, {}});
        stream->InsertDataEvent(0, 0, data, state);

        TDeferredActions actions;

        TPartitionStreamImpl::SignalReadyEvents(stream,
                                                &sessionQueue,
                                                actions);

        UNIT_ASSERT_DATA_EVENT(1);
        UNIT_ASSERT_CONTROL_EVENT();
        UNIT_ASSERT_DATA_EVENT(2);
        UNIT_ASSERT_CONTROL_EVENT();
        UNIT_ASSERT_CONTROL_EVENT();
        UNIT_ASSERT_DATA_EVENT(1);

#undef UNIT_ASSERT_CONTROL_EVENT
#undef UNIT_ASSERT_DATA_EVENT

        cbCtx->Cancel();
    }
}
