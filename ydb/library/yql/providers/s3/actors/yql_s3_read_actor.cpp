#include "yql_arrow_column_converters.h"
#include "yql_arrow_push_down.h"
#include "yql_s3_actor_stats.h"
#include "yql_s3_actors_util.h"
#include "yql_s3_decompressor_actor.h"
#include "yql_s3_raw_read_actor.h"
#include "yql_s3_read_actor.h"
#include "yql_s3_source_queue.h"

#include <ydb/core/util/exceptions.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/actor_coroutine.h>
#include <ydb/library/actors/core/event_local.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/util/datetime.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/library/yql/dq/actors/common/retry_queue.h>
#include <ydb/library/yql/providers/common/http_gateway/yql_http_default_retry_policy.h>
#include <ydb/library/yql/providers/s3/common/source_context.h>
#include <ydb/library/yql/providers/s3/common/util.h>
#include <ydb/library/yql/providers/s3/compressors/factory.h>
#include <ydb/library/yql/providers/s3/credentials/credentials.h>
#include <ydb/library/yql/providers/s3/events/events.h>
#include <ydb/library/yql/providers/s3/object_listers/yql_s3_list.h>
#include <ydb/library/yql/providers/s3/proto/file_queue.pb.h>
#include <ydb/library/yql/providers/s3/proto/range.pb.h>
#include <ydb/library/yql/providers/s3/range_helpers/path_list_reader.h>
#include <ydb/library/yql/providers/s3/serializations/serialization_interval.h>

#include <util/generic/scope.h>
#include <util/generic/size_literals.h>
#include <util/stream/format.h>
#include <util/system/fstat.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/minikql/comp_nodes/mkql_factories.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_impl.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_program_builder.h>
#include <yql/essentials/minikql/mkql_string_util.h>
#include <yql/essentials/minikql/mkql_terminator.h>
#include <yql/essentials/parser/pg_wrapper/interface/arrow.h>
#include <yql/essentials/providers/common/schema/mkql/yql_mkql_schema.h>
#include <yql/essentials/public/issue/yql_issue_message.h>
#include <yql/essentials/public/udf/arrow/block_builder.h>
#include <yql/essentials/public/udf/arrow/block_reader.h>
#include <yql/essentials/public/udf/arrow/util.h>
#include <yql/essentials/utils/yql_panic.h>

#include <algorithm>
#include <atomic>
#include <map>
#include <queue>

#undef THROW
#include <library/cpp/string_utils/quote/quote.h>
#include <library/cpp/xml/document/xml-document.h>
#include <util/system/platform.h>
#if defined(_linux_) || defined(_darwin_)

#include <arrow/api.h>
#include <arrow/compute/cast.h>
#include <arrow/io/api.h>
#include <arrow/status.h>
#include <arrow/util/future.h>
#include <google/protobuf/text_format.h>
#include <library/cpp/protobuf/util/pb_io.h>
#include <parquet/arrow/reader.h>
#include <parquet/file_reader.h>

#undef NO_SANITIZE_THREAD

#include <ydb/library/yql/udfs/common/clickhouse/client/src/Core/Block.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/Core/ColumnsWithTypeAndName.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/DataTypes/DataTypeArray.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/DataTypes/DataTypeDate.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/DataTypes/DataTypeDateTime64.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/DataTypes/DataTypeEnum.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/DataTypes/DataTypeFactory.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/DataTypes/DataTypeInterval.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/DataTypes/DataTypeNothing.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/DataTypes/DataTypeNullable.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/DataTypes/DataTypeString.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/DataTypes/DataTypeTuple.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/DataTypes/DataTypeUUID.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/DataTypes/DataTypesDecimal.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/DataTypes/DataTypesNumber.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/Formats/FormatFactory.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/IO/ReadBuffer.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/IO/ReadBufferFromFile.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/Processors/Formats/Impl/ArrowBufferedStreams.h>
#include <ydb/library/yql/udfs/common/clickhouse/client/src/Processors/Formats/InputStreamFromInputFormat.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPUTE

#endif

#define THROW_ARROW_NOT_OK(code, status)                                                               \
    do {                                                                                               \
        if (::arrow::Status _s = (status); !_s.ok()) ythrow TCodeLineException(code) << _s.ToString(); \
    } while (false)

namespace NYql::NDq {

using namespace ::NActors;
using namespace ::NYql::NS3Details;
using namespace ::NKikimr;

using ::NYql::NS3Lister::ES3PatternType;
using ::NYql::NS3Lister::ES3PatternVariant;

namespace {

struct TS3ReadAbort: public yexception {
    using yexception::yexception;
};

struct TS3ReadError: public yexception {
    using yexception::yexception;
};

void ThrowParquetNotOk(arrow::Status status) {
    if (!status.ok()) {
        throw parquet::ParquetException(status.ToString());
    }
}

using namespace NKikimr::NMiniKQL;

ui64 SubtractSaturating(ui64 lhs, ui64 rhs) {
    return (lhs > rhs) ? lhs - rhs : 0;
}

struct TReadSpec {
    using TPtr = std::shared_ptr<TReadSpec>;

    bool Arrow = false;
    ui64 ParallelRowGroupCount = 0;
    bool RowGroupReordering = true;
    ui64 ParallelDownloadCount = 0;
    std::unordered_map<TStringBuf, TType*, THash<TStringBuf>> RowSpec;
    NDB::ColumnsWithTypeAndName CHColumns;
    std::shared_ptr<arrow::Schema> ArrowSchema;
    NDB::FormatSettings Settings;
    // It's very important to keep here std::string instead of TString
    // because of the cast from TString to std::string is using the MutRef (it isn't thread-safe).
    // This behaviour can be found in the getInputFormat call
    std::string Format;
    TString Compression;
    ui64 SizeLimit = 0;
    ui32 BlockLengthPosition = 0;
    std::vector<ui32> ColumnReorder;
    NYql::NConnector::NApi::TPredicate Predicate;
};

struct TRetryStuff {
    // After registration, the reader coroutine owns this state. Retries must execute in its
    // mailbox too: AsyncDecoding gives the parent and the coroutine different mailboxes.
    using TPtr = std::shared_ptr<TRetryStuff>;

    TRetryStuff(IHTTPGateway::TPtr gateway, TString url, const IHTTPGateway::THeaders& headers, std::size_t sizeLimit, const TTxId& txId,
        const TString& requestId, const IHTTPGateway::TRetryPolicy::TPtr& retryPolicy)
        : Gateway(std::move(gateway))
        , Url(NS3Util::UrlEscapeRet(url))
        , Headers(headers)
        , Offset(0U)
        , SizeLimit(sizeLimit)
        , TxId(txId)
        , RequestId(requestId)
        , RetryPolicy(retryPolicy)
        , Cancelled(false)
    {
    }

    const IHTTPGateway::TPtr Gateway;
    const TString Url;
    const IHTTPGateway::THeaders Headers;
    std::size_t Offset, SizeLimit;
    const TTxId TxId;
    const TString RequestId;
    IHTTPGateway::TRetryPolicy::IRetryState::TPtr RetryState;
    IHTTPGateway::TRetryPolicy::TPtr RetryPolicy;
    IHTTPGateway::TCancelHook CancelHook;
    TMaybe<TDuration> NextRetryDelay;
    std::atomic_bool Cancelled;

    const IHTTPGateway::TRetryPolicy::IRetryState::TPtr& GetRetryState() {
        if (!RetryState) {
            RetryState = RetryPolicy->CreateRetryState();
        }
        return RetryState;
    }

    void Cancel() {
        Cancelled.store(true);
        if (const auto cancelHook = std::move(CancelHook)) {
            CancelHook = {};
            cancelHook(TIssue("Request cancelled."));
        }
    }

    bool IsCancelled() {
        return Cancelled.load();
    }
};

void OnDownloadStart(TActorSystem* actorSystem, const TActorId& self, const TActorId& parent, CURLcode curlResponseCode, long httpResponseCode) {
    actorSystem->Send(
        IEventHandle::Create(self, parent, NActors::NewEvent<TEvS3Provider::TEvDownloadStart>(curlResponseCode, httpResponseCode)));
}

void OnNewData(TActorSystem* actorSystem, const TActorId& self, const TActorId& parent, IHTTPGateway::TCountedContent&& data) {
    actorSystem->Send(IEventHandle::Create(self, parent, NActors::NewEvent<TEvS3Provider::TEvDownloadData>(std::move(data))));
}

void OnDownloadFinished(
    TActorSystem* actorSystem, const TActorId& self, const TActorId& parent, size_t pathIndex, CURLcode curlResponseCode, TIssues issues) {
    actorSystem->Send(
        IEventHandle::Create(self, parent, NActors::NewEvent<TEvS3Provider::TEvDownloadFinish>(pathIndex, curlResponseCode, std::move(issues))));
}

void DownloadStart(const TRetryStuff::TPtr& retryStuff, TActorSystem* actorSystem, const TActorId& self, const TActorId& parent,
    size_t pathIndex, const ::NMonitoring::TDynamicCounters::TCounterPtr& inflightCounter, IHttpRequestContext::TPtr context = nullptr) {
    if (retryStuff->IsCancelled()) {
        // A retry scheduled before the coroutine was cancelled (LIMIT reached, poison): nobody would read or cancel it.
        return;
    }
    retryStuff->CancelHook = retryStuff->Gateway->Download(retryStuff->Url, retryStuff->Headers, retryStuff->Offset, retryStuff->SizeLimit,
        std::bind(&OnDownloadStart, actorSystem, self, parent, std::placeholders::_1, std::placeholders::_2),
        std::bind(&OnNewData, actorSystem, self, parent, std::placeholders::_1),
        std::bind(&OnDownloadFinished, actorSystem, self, parent, pathIndex, std::placeholders::_1, std::placeholders::_2), inflightCounter,
        std::move(context));
}

struct TParquetFileInfo {
    ui64 RowCount = 0;
    ui64 CompressedSize = 0;
    ui64 UncompressedSize = 0;
};

class TS3ReadCoroImpl: public TActorCoroImpl, public TSourceErrorHandler {
    friend class TS3StreamReadActor;

    static constexpr ui64 MAX_ERROR_TEXT_SIZE = 256_KB;

public:
    class THttpRandomAccessFile: public arrow::io::RandomAccessFile {
    public:
        THttpRandomAccessFile(TS3ReadCoroImpl* coro, size_t fileSize)
            : Coro(coro)
            , FileSize(fileSize)
        {
        }

        // has no meaning and use
        arrow::Result<int64_t> GetSize() override {
            return FileSize;
        }

        arrow::Result<int64_t> Tell() const override {
            return InnerPos;
        }

        arrow::Status Seek(int64_t position) override {
            InnerPos = position;
            return {};
        }

        arrow::Status Close() override {
            return {};
        }

        bool closed() const override {
            return false;
        }

        // must not be used currently
        arrow::Result<int64_t> Read(int64_t, void*) override {
            Y_ABORT_UNLESS(0);
            return arrow::Result<int64_t>();
        }

        arrow::Result<std::shared_ptr<arrow::Buffer>> Read(int64_t) override {
            Y_ABORT_UNLESS(0);
            return arrow::Result<std::shared_ptr<arrow::Buffer>>();
        }

        // useful ones
        arrow::Future<std::shared_ptr<arrow::Buffer>> ReadAsync(const arrow::io::IOContext&, int64_t position, int64_t nbytes) override {
            return arrow::Future<std::shared_ptr<arrow::Buffer>>::MakeFinished(ReadAt(position, nbytes));
        }

        arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAt(int64_t position, int64_t nbytes) override {
            return Coro->ReadAt(position, nbytes);
        }

        arrow::Status WillNeed(const std::vector<arrow::io::ReadRange>& readRanges) override {
            return Coro->WillNeed(readRanges);
        }

    private:
        TS3ReadCoroImpl* const Coro;
        const size_t FileSize;
        int64_t InnerPos = 0;
    };

    class TRandomAccessFileTrafficCounter: public arrow::io::RandomAccessFile {
    public:
        TRandomAccessFileTrafficCounter(TS3ReadCoroImpl* coro, std::shared_ptr<arrow::io::RandomAccessFile> impl)
            : Coro(coro)
            , Impl(impl)
        {
        }

        arrow::Result<int64_t> GetSize() override {
            return Impl->GetSize();
        }

        virtual arrow::Result<int64_t> Tell() const override {
            return Impl->Tell();
        }

        virtual arrow::Status Seek(int64_t position) override {
            return Impl->Seek(position);
        }

        virtual arrow::Status Close() override {
            return Impl->Close();
        }

        virtual bool closed() const override {
            return Impl->closed();
        }

        arrow::Result<int64_t> Read(int64_t nbytes, void* buffer) override {
            auto result = Impl->Read(nbytes, buffer);
            Coro->IngressBytes += nbytes;
            return result;
        }

        arrow::Result<std::shared_ptr<arrow::Buffer>> Read(int64_t nbytes) override {
            auto result = Impl->Read(nbytes);
            Coro->IngressBytes += nbytes;
            return result;
        }

        arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAt(int64_t position, int64_t nbytes) override {
            auto result = Impl->ReadAt(position, nbytes);
            Coro->IngressBytes += nbytes;
            return result;
        }

        arrow::Future<std::shared_ptr<arrow::Buffer>> ReadAsync(const arrow::io::IOContext& ctx, int64_t position, int64_t nbytes) override {
            auto result = Impl->ReadAsync(ctx, position, nbytes);
            Coro->IngressBytes += nbytes;
            return result;
        }

        arrow::Status WillNeed(const std::vector<arrow::io::ReadRange>& ranges) override {
            return Impl->WillNeed(ranges);
        }

    private:
        TS3ReadCoroImpl* const Coro;
        std::shared_ptr<arrow::io::RandomAccessFile> Impl;
    };

    class TCoroReadBuffer: public NDB::ReadBuffer {
    public:
        explicit TCoroReadBuffer(TS3ReadCoroImpl* coro)
            : NDB::ReadBuffer(nullptr, 0)
            , Coro(coro)
        {
        }

    private:
        bool nextImpl() final {
            while (true) {
                if (Coro->InputBuffer) {
                    RawDataBuffer.swap(Coro->InputBuffer);
                    Coro->InputBuffer.clear();
                    auto rawData = const_cast<char*>(RawDataBuffer.data());
                    working_buffer = NDB::BufferBase::Buffer(rawData, rawData + RawDataBuffer.size());
                    return true;
                }
                if (Coro->InputFinished && Coro->DeferredDataParts.empty()) {
                    break;
                }
                Coro->CpuTime += Coro->GetCpuTimeDelta();
                Coro->ActorStats->SetState(IS3ActorStats::EState::WaitingHttp);
                Coro->ProcessOneEvent();
                Coro->ActorStats->SetState(IS3ActorStats::EState::Processing);
                Coro->StartCycleCount = GetCycleCountFast();
            }
            return false;
        }

        TS3ReadCoroImpl* const Coro;
        TString RawDataBuffer;
    };

    class TCoroDecompressorBuffer: public NDB::ReadBuffer {
    public:
        explicit TCoroDecompressorBuffer(TS3ReadCoroImpl* coro)
            : NDB::ReadBuffer(nullptr, 0)
            , Coro(coro)
        {
        }

    private:
        bool nextImpl() final {
            while (true) {
                auto decompressed = Coro->ExtractDecompressedDataPart();
                if (decompressed) {
                    RawDataBuffer.swap(decompressed);
                    auto rawData = const_cast<char*>(RawDataBuffer.data());
                    working_buffer = NDB::BufferBase::Buffer(rawData, rawData + RawDataBuffer.size());
                    return true;
                } else if (Coro->InputBuffer) {
                    Coro->Send(
                        Coro->DecompressorActorId, NActors::NewEvent<TEvS3Provider::TEvDecompressDataRequest>(std::move(Coro->InputBuffer)));
                    Coro->InputBuffer.clear();
                    if (Coro->InputFinished && Coro->DeferredDataParts.empty()) {
                        Coro->FinishDecompressor();
                    }
                }
                if (Coro->DecompressedInputFinished && Coro->DeferredDecompressedDataParts.empty()) {
                    break;
                }
                Coro->CpuTime += Coro->GetCpuTimeDelta();
                Coro->ProcessOneEvent();
                Coro->StartCycleCount = GetCycleCountFast();
            }
            return false;
        }

        TS3ReadCoroImpl* const Coro;
        TString RawDataBuffer;
    };

    void StartUnit() {
        if (!Work || Working) {
            return;
        }
        bool throttled = false;
        Y_DEFER {
            // Cancellation can unwind this wait before Working becomes true.
            // StopExecution also cancels pending admission, unlike StopUnit.
            if (throttled) {
                Work->StopExecution();
                ActorStats->OnStop(TMonotonic::Now());
            }
        };
        for (;;) {
            const auto now = TMonotonic::Now();
            const auto delay = Work->TryStartExecution(now);
            throttled = delay.has_value();
            if (!delay) {
                ActorStats->OnAllowed(now);
                ActorStats->SetState(IS3ActorStats::EState::Processing);
                break;
            }

            ActorStats->OnRejected(now);
            ActorStats->SetState(IS3ActorStats::EState::WaitingCpu);
            // A delivered event means the scheduler woke us up.
            const auto resumeEv =
                WaitForSpecificEvent<NActors::TEvents::TEvWakeup>(&TS3ReadCoroImpl::ProcessEventWhileAcquiringSlot, now + *delay);
            Work->NotifyResumed(/* byScheduler = */ static_cast<bool>(resumeEv));
        }
        Working = true;
    }

    void StopUnit() {
        if (!Work || !Working) {
            return;
        }
        Work->StopExecution();
        ActorStats->OnStop(TMonotonic::Now());
        Working = false;
    }

    bool IsPaused() const {
        return DownstreamPaused || UpstreamPaused;
    }

    void SetDownstreamPause(bool paused) {
        if (DownstreamPaused == paused) {
            return;
        }
        DownstreamPaused = paused;
        ReconcileWorking();
    }

    void SetUpstreamPause(bool paused) {
        if (UpstreamPaused == paused) {
            return;
        }
        UpstreamPaused = paused;
        ReconcileWorking();
    }

    void ReconcileWorking() {
        if (IsPaused()) {
            StopUnit();
        } else {
            StartUnit();
        }
    }

    void RunClickHouseParserOverHttp() {
        YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ RunClickHouseParserOverHttp",
            {"TS3ReadCoroImpl", SelfActorId},
            {"CA", ComputeActorId},
            {"txId", TxId},
            {"path", Path},
            {"offset", RetryStuff->Offset},
            {"delay", RetryStuff->NextRetryDelay},
            {"requestId", RetryStuff->RequestId});

        std::unique_ptr<NDB::ReadBuffer> coroBuffer = AsyncDecompressing
                                                          ? std::unique_ptr<NDB::ReadBuffer>(std::make_unique<TCoroDecompressorBuffer>(this))
                                                          : std::unique_ptr<NDB::ReadBuffer>(std::make_unique<TCoroReadBuffer>(this));
        std::unique_ptr<NDB::ReadBuffer> decompressorBuffer;
        NDB::ReadBuffer* buffer = coroBuffer.get();

        // lz4 decompressor reads signature in ctor, w/o actual data it will be deadlocked
        IHttpRequestContext::TPtr context;
        if (Work) {
            const auto scope = Work->GetWorkScope();
            YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ S3 Download",
                {"TS3ReadCoroImpl", SelfActorId},
                {"CA", ComputeActorId},
                {"txId", TxId},
                {"path", Path},
                {"offset", RetryStuff->Offset},
                {"delay", RetryStuff->NextRetryDelay},
                {"requestId", RetryStuff->RequestId},
                {"db", scope.Namespace},
                {"pool", scope.Name});
            context = MakeIntrusive<TDefaultHttpRequestContext>(scope);
        }
        DownloadStart(RetryStuff, GetActorSystem(), SelfActorId, ParentActorId, PathIndex, HttpInflightSize, std::move(context));

        if (ReadSpec->Compression && !AsyncDecompressing) {
            decompressorBuffer = MakeDecompressor(*buffer, ReadSpec->Compression);
            YQL_ENSURE(decompressorBuffer, "Unsupported " << ReadSpec->Compression << " compression.");
            buffer = decompressorBuffer.get();
        }

        auto stream = std::make_unique<NDB::InputStreamFromInputFormat>(NDB::FormatFactory::instance().getInputFormat(
            ReadSpec->Format, *buffer, NDB::Block(ReadSpec->CHColumns), nullptr, ReadActorFactoryCfg.RowsInBatch, ReadSpec->Settings));

        while (true) {
            bool isCancelled = false;
            {
                StartUnit();
                // Stop-only, no pause toggle — StopUnit does not yield, so this
                // Y_DEFER is safe during exception unwind (e.g. stream->read()
                // throwing on malformed input).
                Y_DEFER {
                    StopUnit();
                };

                NDB::Block batch = stream->read();
                if (!batch) {
                    break;
                }

                if (SourceContext->Add(batch.bytes(), SelfActorId)) {
                    SetDownstreamPause(true);
                }
                isCancelled = StopIfConsumedEnough(batch.rows());
                Send(ParentActorId, NActors::NewEvent<TEvS3Provider::TEvNextBlock>(batch, PathIndex, TakeIngressDelta(), TakeCpuTimeDelta(),
                                        ReadSpec->Compression ? TakeIngressDecompressedDelta(buffer->count()) : 0ULL));
            }

            if (IsPaused()) {
                CpuTime += GetCpuTimeDelta();
                ActorStats->SetState(IS3ActorStats::EState::WaitingConsumer);
                auto ev = WaitForSpecificEvent<TEvS3Provider::TEvContinue>(&TS3ReadCoroImpl::ProcessUnexpectedEvent);
                ActorStats->SetState(IS3ActorStats::EState::Processing);
                HandleEvent(*ev);
                StartCycleCount = GetCycleCountFast();
            }

            if (isCancelled) {
                YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ RunClickHouseParserOverHttp - STOPPED ON SATURATION",
                    {"TS3ReadCoroImpl", SelfActorId},
                    {"CA", ComputeActorId},
                    {"txId", TxId},
                    {"path", Path},
                    {"offset", RetryStuff->Offset},
                    {"delay", RetryStuff->NextRetryDelay},
                    {"requestId", RetryStuff->RequestId});
                break;
            }
        }

        YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ RunClickHouseParserOverHttp - FINISHED",
            {"TS3ReadCoroImpl", SelfActorId},
            {"CA", ComputeActorId},
            {"txId", TxId},
            {"path", Path},
            {"offset", RetryStuff->Offset},
            {"delay", RetryStuff->NextRetryDelay},
            {"requestId", RetryStuff->RequestId});
    }

    void RunClickHouseParserOverFile() {
        YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ RunClickHouseParserOverFile",
            {"TS3ReadCoroImpl", SelfActorId},
            {"CA", ComputeActorId},
            {"txId", TxId},
            {"path", Path},
            {"offset", RetryStuff->Offset},
            {"delay", RetryStuff->NextRetryDelay},
            {"requestId", RetryStuff->RequestId});
        YQL_ENSURE(!AsyncDecompressing, "Async decompression is not supported for file input");

        TString fileName = Url.substr(7) + Path;

        std::unique_ptr<NDB::ReadBuffer> coroBuffer = std::unique_ptr<NDB::ReadBuffer>(std::make_unique<NDB::ReadBufferFromFile>(fileName));
        std::unique_ptr<NDB::ReadBuffer> decompressorBuffer;
        NDB::ReadBuffer* buffer = coroBuffer.get();

        if (ReadSpec->Compression) {
            decompressorBuffer = MakeDecompressor(*buffer, ReadSpec->Compression);
            YQL_ENSURE(decompressorBuffer, "Unsupported " << ReadSpec->Compression << " compression.");
            buffer = decompressorBuffer.get();
        }

        auto stream = std::make_unique<NDB::InputStreamFromInputFormat>(NDB::FormatFactory::instance().getInputFormat(
            ReadSpec->Format, *buffer, NDB::Block(ReadSpec->CHColumns), nullptr, ReadActorFactoryCfg.RowsInBatch, ReadSpec->Settings));

        while (NDB::Block batch = stream->read()) {
            if (SourceContext->Add(batch.bytes(), SelfActorId)) {
                SetDownstreamPause(true);
            }
            const bool isCancelled = StopIfConsumedEnough(batch.rows());
            Send(ParentActorId, NActors::NewEvent<TEvS3Provider::TEvNextBlock>(batch, PathIndex, TakeIngressDelta(), TakeCpuTimeDelta(),
                                    ReadSpec->Compression ? TakeIngressDecompressedDelta(buffer->count()) : 0ULL));
            if (IsPaused()) {
                CpuTime += GetCpuTimeDelta();
                ActorStats->SetState(IS3ActorStats::EState::WaitingConsumer);
                auto ev = WaitForSpecificEvent<TEvS3Provider::TEvContinue>(&TS3ReadCoroImpl::ProcessUnexpectedEvent);
                ActorStats->SetState(IS3ActorStats::EState::Processing);
                HandleEvent(*ev);
                StartCycleCount = GetCycleCountFast();
            }
            if (isCancelled) {
                YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ RunClickHouseParserOverFile STOPPED ON SATURATION",
                    {"TS3ReadCoroImpl", SelfActorId},
                    {"CA", ComputeActorId},
                    {"txId", TxId},
                    {"path", Path},
                    {"offset", RetryStuff->Offset},
                    {"delay", RetryStuff->NextRetryDelay},
                    {"requestId", RetryStuff->RequestId});
                break;
            }
        }
        IngressBytes += GetFileLength(fileName);

        YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ RunClickHouseParserOverFile FINISHED",
            {"TS3ReadCoroImpl", SelfActorId},
            {"CA", ComputeActorId},
            {"txId", TxId},
            {"path", Path},
            {"offset", RetryStuff->Offset},
            {"delay", RetryStuff->NextRetryDelay},
            {"requestId", RetryStuff->RequestId});
    }

    struct TReadCache {
        ui64 Cookie = 0;
        TString Data;
        std::optional<ui64> RowGroupIndex;
        bool Ready = false;
    };

    struct TReadRangeCompare {
        bool operator()(const TEvS3Provider::TReadRange& lhs, const TEvS3Provider::TReadRange& rhs) const {
            return (lhs.Offset < rhs.Offset) || (lhs.Offset == rhs.Offset && lhs.Length < rhs.Length);
        }
    };

    ui64 RangeCookie = 0;
    std::map<TEvS3Provider::TReadRange, TReadCache, TReadRangeCompare> RangeCache;
    std::map<ui64, ui64> ReadInflightSize;
    std::optional<ui64> CurrentRowGroupIndex;
    std::map<ui64, ui64> RowGroupRangeInflight;
    std::priority_queue<ui64, std::vector<ui64>, std::greater<ui64>> ReadyRowGroups;
    std::map<ui64, ui64> RowGroupReaderIndex;

    static void OnResult(
        TActorSystem* actorSystem, TActorId selfId, TEvS3Provider::TReadRange range, ui64 cookie, IHTTPGateway::TResult&& result) {
        if (result.Issues) {
            actorSystem->Send(IEventHandle::Create(
                selfId, TActorId{}, NActors::NewEvent<TEvS3Provider::TEvReadResult2>(range, std::move(result.Issues)), 0, cookie));
        } else if (const auto httpCode = result.Content.HttpResponseCode; httpCode < 200 || httpCode >= 300) {
            const TString response = result.Content.Extract();
            TString s3ErrorCode;
            TString message;
            if (!ParseS3ErrorResponse(response, s3ErrorCode, message)) {
                message = response;
            }
            SubstGlobal(message, '\r', ' ');
            actorSystem->Send(IEventHandle::Create(selfId, TActorId{},
                NActors::NewEvent<TEvS3Provider::TEvReadResult2>(range, BuildIssues(httpCode, s3ErrorCode, message)), 0, cookie));
        } else {
            actorSystem->Send(IEventHandle::Create(
                selfId, TActorId{}, NActors::NewEvent<TEvS3Provider::TEvReadResult2>(range, std::move(result.Content)), 0, cookie));
        }
    }

    ui64 DecreaseRowGroupInflight(ui64 rowGroupIndex) {
        auto inflight = RowGroupRangeInflight[rowGroupIndex];
        if (inflight > 1) {
            RowGroupRangeInflight[rowGroupIndex] = --inflight;
        } else {
            inflight = 0;
            RowGroupRangeInflight.erase(rowGroupIndex);
        }
        return inflight;
    }

    TReadCache& GetOrCreate(TEvS3Provider::TReadRange range) {
        auto it = RangeCache.find(range);
        if (it != RangeCache.end()) {
            return it->second;
        }
        IHttpRequestContext::TPtr context;
        if (Work) {
            const auto scope = Work->GetWorkScope();
            YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ S3 GetOrCreate",
                {"TS3ReadCoroImpl", SelfActorId},
                {"CA", ComputeActorId},
                {"txId", TxId},
                {"path", Path},
                {"offset", RetryStuff->Offset},
                {"delay", RetryStuff->NextRetryDelay},
                {"requestId", RetryStuff->RequestId},
                {"db", scope.Namespace},
                {"pool", scope.Name});
            context = MakeIntrusive<TDefaultHttpRequestContext>(scope);
        }
        RetryStuff->Gateway->Download(RetryStuff->Url, RetryStuff->Headers, range.Offset, range.Length,
            std::bind(&OnResult, GetActorSystem(), SelfActorId, range, ++RangeCookie, std::placeholders::_1), {}, RetryStuff->RetryPolicy,
            std::move(context));
        YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ Download STARTED",
            {"TS3ReadCoroImpl", SelfActorId},
            {"CA", ComputeActorId},
            {"txId", TxId},
            {"path", Path},
            {"offset", RetryStuff->Offset},
            {"delay", RetryStuff->NextRetryDelay},
            {"requestId", RetryStuff->RequestId},
            {"#_range.Offset", range.Offset},
            {"#_range.Length", range.Length},
            {"cookie", RangeCookie});
        auto& result = RangeCache[range];
        if (result.Cookie) {
            // may overwrite old range in case of desync?
            if (result.RowGroupIndex) {
                YDB_LOG_WARN_CTX(GetActorContext(), "RETRY{ RangeInfo DISCARDED rowGroup",
                    {"TS3ReadCoroImpl", SelfActorId},
                    {"CA", ComputeActorId},
                    {"txId", TxId},
                    {"path", Path},
                    {"offset", RetryStuff->Offset},
                    {"delay", RetryStuff->NextRetryDelay},
                    {"requestId", RetryStuff->RequestId},
                    {"#_range.Offset", range.Offset},
                    {"#_range.Length", range.Length},
                    {"cookie", RangeCookie},
                    {"#_*result.RowGroupIndex", *result.RowGroupIndex});
                DecreaseRowGroupInflight(*result.RowGroupIndex);
            }
        }
        result.RowGroupIndex = CurrentRowGroupIndex;
        result.Cookie = RangeCookie;
        if (CurrentRowGroupIndex) {
            RowGroupRangeInflight[*CurrentRowGroupIndex]++;
        }
        return result;
    }

    arrow::Status WillNeed(const std::vector<arrow::io::ReadRange>& readRanges) {
        if (readRanges.empty()) {   // select count(*) case
            if (CurrentRowGroupIndex) {
                ReadyRowGroups.push(*CurrentRowGroupIndex);
            }
        } else {
            for (auto& range : readRanges) {
                GetOrCreate(TEvS3Provider::TReadRange{ .Offset = range.offset, .Length = range.length });
            }
        }
        return {};
    }

    void HandleEvent(TEvS3Provider::TEvReadResult2::THandle& event) {
        if (event.Get()->Failure) {
            ythrow TCodeLineException(NYql::NDqProto::StatusIds::INTERNAL_ERROR) << event.Get()->Issues.ToOneLineString();
        }
        auto readyRange = event.Get()->ReadRange;
        YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ Download FINISHED",
            {"TS3ReadCoroImpl", SelfActorId},
            {"CA", ComputeActorId},
            {"txId", TxId},
            {"path", Path},
            {"offset", RetryStuff->Offset},
            {"delay", RetryStuff->NextRetryDelay},
            {"requestId", RetryStuff->RequestId},
            {"#_readyRange.Offset", readyRange.Offset},
            {"#_readyRange.Length", readyRange.Length},
            {"cookie", event.Cookie});
        IngressBytes += readyRange.Length;

        auto it = RangeCache.find(readyRange);

        if (it == RangeCache.end()) {
            YDB_LOG_WARN_CTX(GetActorContext(), "RETRY{ Download completed for unknown/discarded range",
                {"TS3ReadCoroImpl", SelfActorId},
                {"CA", ComputeActorId},
                {"txId", TxId},
                {"path", Path},
                {"offset", RetryStuff->Offset},
                {"delay", RetryStuff->NextRetryDelay},
                {"requestId", RetryStuff->RequestId},
                {"#_readyRange.Offset", readyRange.Offset},
                {"#_readyRange.Length", readyRange.Length});
            return;
        }

        if (it->second.Cookie != event.Cookie) {
            YDB_LOG_WARN_CTX(GetActorContext(), "RETRY{ Mismatched cookie for range received expected",
                {"TS3ReadCoroImpl", SelfActorId},
                {"CA", ComputeActorId},
                {"txId", TxId},
                {"path", Path},
                {"offset", RetryStuff->Offset},
                {"delay", RetryStuff->NextRetryDelay},
                {"requestId", RetryStuff->RequestId},
                {"#_readyRange.Offset", readyRange.Offset},
                {"#_readyRange.Length", readyRange.Length},
                {"#_event.Cookie", event.Cookie},
                {"#_it->second.Cookie", it->second.Cookie});
            return;
        }

        it->second.Data = event.Get()->Result.Extract();
        ui64 size = it->second.Data.size();
        it->second.Ready = true;
        if (it->second.RowGroupIndex) {
            if (!DecreaseRowGroupInflight(*it->second.RowGroupIndex)) {
                YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ RowGroup is READY",
                    {"TS3ReadCoroImpl", SelfActorId},
                    {"CA", ComputeActorId},
                    {"txId", TxId},
                    {"path", Path},
                    {"offset", RetryStuff->Offset},
                    {"delay", RetryStuff->NextRetryDelay},
                    {"requestId", RetryStuff->RequestId},
                    {"#_*it->second.RowGroupIndex", *it->second.RowGroupIndex});
                ReadyRowGroups.push(*it->second.RowGroupIndex);
            }
            ReadInflightSize[*it->second.RowGroupIndex] += size;
            if (RawInflightSize) {
                RawInflightSize->Add(size);
            }
        }
    }

    arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAt(int64_t position, int64_t nbytes) {
        YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ ReadAt STARTED",
            {"TS3ReadCoroImpl", SelfActorId},
            {"CA", ComputeActorId},
            {"txId", TxId},
            {"path", Path},
            {"offset", RetryStuff->Offset},
            {"delay", RetryStuff->NextRetryDelay},
            {"requestId", RetryStuff->RequestId},
            {"position", position},
            {"nbytes", nbytes});
        TEvS3Provider::TReadRange range{ .Offset = position, .Length = nbytes };
        auto& cache = GetOrCreate(range);

        CpuTime += GetCpuTimeDelta();

        SetUpstreamPause(true);

        while (!cache.Ready) {
            ActorStats->SetState(IS3ActorStats::EState::WaitingHttp);
            auto ev = WaitForSpecificEvent<TEvS3Provider::TEvReadResult2>(&TS3ReadCoroImpl::ProcessUnexpectedEvent);
            HandleEvent(*ev);
        }
        ActorStats->SetState(IS3ActorStats::EState::Processing);

        SetUpstreamPause(false);

        StartCycleCount = GetCycleCountFast();

        TString data = cache.Data;
        RangeCache.erase(range);

        YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ ReadAt FINISHED",
            {"TS3ReadCoroImpl", SelfActorId},
            {"CA", ComputeActorId},
            {"txId", TxId},
            {"path", Path},
            {"offset", RetryStuff->Offset},
            {"delay", RetryStuff->NextRetryDelay},
            {"requestId", RetryStuff->RequestId},
            {"position", position},
            {"nbytes", nbytes},
            {"#_data.size", data.size()});

        return arrow::Buffer::FromString(data);
    }

    struct TRowGroupDecodeContext {
        const std::vector<int>& ColumnIndices;
        std::vector<TColumnConverter>& ColumnConverters;
        const TMissingColumns& MissingColumns;
    };

    struct TRowGroupDecodeResult {
        ui64 DecodedBytes = 0;
        ui64 NumRows = 0;
    };

    void WaitIfPaused() {
        if (IsPaused()) {
            CpuTime += GetCpuTimeDelta();
            ActorStats->SetState(IS3ActorStats::EState::WaitingConsumer);
            auto ev = WaitForSpecificEvent<TEvS3Provider::TEvContinue>(&TS3ReadCoroImpl::ProcessUnexpectedEvent);
            ActorStats->SetState(IS3ActorStats::EState::Processing);
            HandleEvent(*ev);
            StartCycleCount = GetCycleCountFast();
        }
    }

    void SendBatch(const std::shared_ptr<arrow::RecordBatch>& batch, const TRowGroupDecodeContext& context, TRowGroupDecodeResult& result) {
        auto convertedBatch = ConvertArrowColumns(batch, context.ColumnConverters, context.MissingColumns);
        auto size = NUdf::GetSizeOfArrowBatchInBytes(*convertedBatch);
        result.DecodedBytes += size;
        result.NumRows += convertedBatch->num_rows();
        if (SourceContext->Add(size, SelfActorId, DownstreamPaused)) {
            SetDownstreamPause(true);
        }
        Send(ParentActorId,
            NActors::NewEvent<TEvS3Provider::TEvNextRecordBatch>(convertedBatch, PathIndex, TakeIngressDelta(), TakeCpuTimeDelta()));
    }

    ui64 ChooseBatchRows(const parquet::RowGroupMetaData& rowGroupMetadata, const std::vector<int>& columnIndices) const {
        const i64 numRows = rowGroupMetadata.num_rows();
        if (numRows <= 0) {
            return 1;
        }
        ui64 uncompressedSize = 0;
        for (const auto columnIndex : columnIndices) {
            const i64 chunkSize = rowGroupMetadata.ColumnChunk(columnIndex)->total_uncompressed_size();
            if (chunkSize < 0) {
                throw parquet::ParquetException(
                    "Invalid parquet metadata: negative total_uncompressed_size ", chunkSize, " of column ", columnIndex);
            }
            const ui64 unsignedChunkSize = static_cast<ui64>(chunkSize);
            if (unsignedChunkSize > Max<ui64>() - uncompressedSize) {
                throw parquet::ParquetException("Invalid parquet metadata: total_uncompressed_size sum overflow", " at column ", columnIndex);
            }
            uncompressedSize += unsignedChunkSize;
        }
        const ui64 bytesPerRow = std::max<ui64>(1, uncompressedSize / static_cast<ui64>(numRows));
        return std::clamp<ui64>(ReadActorFactoryCfg.BatchDecodeTargetBytes / bytesPerRow, 1, static_cast<ui64>(numRows));
    }

    TRowGroupDecodeResult DecodeRowGroupWhole(parquet::arrow::FileReader& reader, int rowGroup, const TRowGroupDecodeContext& context) {
        TRowGroupDecodeResult result;
        std::shared_ptr<arrow::Table> table;
        {
            StartUnit();
            Y_DEFER {
                StopUnit();
            };
            ThrowParquetNotOk(reader.DecodeRowGroups({ rowGroup }, context.ColumnIndices, &table));
        }
        arrow::TableBatchReader batchReader(*table);
        std::shared_ptr<arrow::RecordBatch> batch;
        arrow::Status status;
        while (status = batchReader.ReadNext(&batch), status.ok() && batch) {
            StartUnit();
            Y_DEFER {
                StopUnit();
            };
            SendBatch(batch, context, result);
        }
        ThrowParquetNotOk(status);
        return result;
    }

    TRowGroupDecodeResult DecodeRowGroupBatched(parquet::arrow::FileReader& reader, int rowGroup, const TRowGroupDecodeContext& context) {
        TRowGroupDecodeResult result;
        const auto rowGroupMetadata = reader.parquet_reader()->metadata()->RowGroup(rowGroup);
        if (rowGroupMetadata->num_rows() == 0) {
            return result;
        }
        reader.set_batch_size(static_cast<i64>(ChooseBatchRows(*rowGroupMetadata, context.ColumnIndices)));
        std::unique_ptr<arrow::RecordBatchReader> batchReader;
        ThrowParquetNotOk(reader.GetRecordBatchReader({ rowGroup }, context.ColumnIndices, &batchReader));
        while (true) {
            WaitIfPaused();
            StartUnit();
            Y_DEFER {
                StopUnit();
            };
            std::shared_ptr<arrow::RecordBatch> batch;
            ThrowParquetNotOk(batchReader->ReadNext(&batch));
            if (!batch) {
                break;
            }
            SendBatch(batch, context, result);
        }
        return result;
    }

    void RunCoroBlockArrowParserOverHttp() {
        YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ RunCoroBlockArrowParserOverHttp",
            {"TS3ReadCoroImpl", SelfActorId},
            {"CA", ComputeActorId},
            {"txId", TxId},
            {"path", Path},
            {"offset", RetryStuff->Offset},
            {"delay", RetryStuff->NextRetryDelay},
            {"requestId", RetryStuff->RequestId});

        ui64 readerCount = 1;

        std::vector<std::unique_ptr<parquet::arrow::FileReader>> readers;

        parquet::arrow::FileReaderBuilder builder;
        builder.memory_pool(arrow::default_memory_pool());
        parquet::ArrowReaderProperties properties;
        properties.set_cache_options(arrow::io::CacheOptions::LazyDefaults());
        properties.set_pre_buffer(true);
        builder.properties(properties);

        // init the 1st reader, get meta/rg count
        readers.resize(1);
        ThrowParquetNotOk(builder.Open(std::make_shared<THttpRandomAccessFile>(this, RetryStuff->SizeLimit)));
        ThrowParquetNotOk(builder.Build(&readers[0]));
        auto fileMetadata = readers[0]->parquet_reader()->metadata();

        bool hasPredicate = ReadSpec->Predicate.payload_case() != NYql::NConnector::NApi::TPredicate::PayloadCase::PAYLOAD_NOT_SET;
        auto matchedRowGroups = hasPredicate ? MatchedRowGroups(fileMetadata, ReadSpec->Predicate) : TVector<ui64>();
        ui64 numGroups = hasPredicate ? matchedRowGroups.size() : readers[0]->num_row_groups();

        if (numGroups) {
            std::shared_ptr<arrow::Schema> schema;
            ThrowParquetNotOk(readers[0]->GetSchema(&schema));
            std::vector<int> columnIndices;
            std::vector<TColumnConverter> columnConverters;
            TMissingColumns missingColumns;

            BuildColumnConverters(
                ReadSpec->ArrowSchema, schema, columnIndices, columnConverters, missingColumns, ReadSpec->RowSpec, ReadSpec->Settings);

            // no columns to read (select count(*) or all requested columns are absent in file) - single reader is enough
            if (!columnIndices.empty()) {
                // Footer sizes are signed, user-controlled metadata. Validate them even
                // when an explicit reader count bypasses the heuristic.
                ui64 compressedSize = 0;
                for (int i = 0; i < fileMetadata->num_row_groups(); i++) {
                    auto rowGroup = fileMetadata->RowGroup(i);
                    for (const auto columnIndex : columnIndices) {
                        const i64 chunkSize = rowGroup->ColumnChunk(columnIndex)->total_compressed_size();
                        if (chunkSize < 0) {
                            throw parquet::ParquetException("Invalid parquet metadata: negative total_compressed_size ", chunkSize,
                                " of column ", columnIndex, " in row group ", i);
                        }
                        const ui64 unsignedChunkSize = static_cast<ui64>(chunkSize);
                        if (unsignedChunkSize > Max<ui64>() - compressedSize) {
                            throw parquet::ParquetException(
                                "Invalid parquet metadata: total_compressed_size sum overflow", " at column ", columnIndex, " in row group ", i);
                        }
                        compressedSize += unsignedChunkSize;
                    }
                }
                if (ReadSpec->ParallelRowGroupCount) {
                    readerCount = ReadSpec->ParallelRowGroupCount;
                } else {
                    // we want to read in parallel as much as 1/2 of fair share bytes
                    // (it's compressed size, after decoding it will grow)
                    // count = (fair_share / 2) / (compressed_size / num_group)
                    // min is 1, also for empty or implausibly large compressed sizes
                    // max is 5 (should be also tuned probably)
                    if (compressedSize && compressedSize <= Max<ui64>() / 2) {
                        const auto desiredReaderCount =
                            (static_cast<unsigned __int128>(SourceContext->FairShare()) * numGroups) / (compressedSize * 2);
                        if (desiredReaderCount) {
                            readerCount = static_cast<ui64>(std::min<unsigned __int128>(desiredReaderCount, 5));
                        }
                    }
                }
                if (readerCount > numGroups) {
                    readerCount = numGroups;
                }
            }

            if (readerCount > 1) {
                // init other readers if any
                readers.resize(readerCount);
                for (ui64 i = 1; i < readerCount; i++) {
                    ThrowParquetNotOk(builder.Open(std::make_shared<THttpRandomAccessFile>(this, RetryStuff->SizeLimit),
                        parquet::default_reader_properties(), fileMetadata));
                    ThrowParquetNotOk(builder.Build(&readers[i]));
                }
            }

            for (ui64 i = 0; i < readerCount; i++) {
                if (!columnIndices.empty()) {
                    CurrentRowGroupIndex = i;
                    ThrowParquetNotOk(readers[i]->WillNeedRowGroups(
                        { hasPredicate ? static_cast<int>(matchedRowGroups[i]) : static_cast<int>(i) }, columnIndices));
                    SourceContext->IncChunkCount();
                }
                RowGroupReaderIndex[i] = i;
            }

            const TRowGroupDecodeContext decodeContext{
                .ColumnIndices = columnIndices,
                .ColumnConverters = columnConverters,
                .MissingColumns = missingColumns,
            };
            ui64 nextGroup = readerCount;
            ui64 readyGroupCount = 0;

            while (readyGroupCount < numGroups) {
                WaitIfPaused();

                ui64 readyGroupIndex;
                if (!columnIndices.empty()) {
                    CpuTime += GetCpuTimeDelta();

                    // if reordering is not allowed wait for row groups sequentially
                    while (ReadyRowGroups.empty() || (!ReadSpec->RowGroupReordering && ReadyRowGroups.top() > readyGroupCount)) {
                        ActorStats->SetState(IS3ActorStats::EState::WaitingHttp);
                        ProcessOneEvent();
                    }
                    ActorStats->SetState(IS3ActorStats::EState::Processing);

                    StartCycleCount = GetCycleCountFast();

                    readyGroupIndex = ReadyRowGroups.top();
                    ReadyRowGroups.pop();
                } else {
                    // no columns to read (select count(*) or all requested columns are absent in file) - no download, just fetch meta info instantly
                    readyGroupIndex = readyGroupCount;
                }
                SourceContext->DecChunkCount();
                auto readyReaderIndex = RowGroupReaderIndex[readyGroupIndex];
                RowGroupReaderIndex.erase(readyGroupIndex);

                YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ Decode RowGroup of from reader",
                    {"TS3ReadCoroImpl", SelfActorId},
                    {"CA", ComputeActorId},
                    {"txId", TxId},
                    {"path", Path},
                    {"offset", RetryStuff->Offset},
                    {"delay", RetryStuff->NextRetryDelay},
                    {"requestId", RetryStuff->RequestId},
                    {"readyGroupIndex", readyGroupIndex},
                    {"numGroups", numGroups},
                    {"readyReaderIndex", readyReaderIndex});
                const int rowGroup = hasPredicate ? static_cast<int>(matchedRowGroups[readyGroupIndex]) : static_cast<int>(readyGroupIndex);
                const auto result = ReadActorFactoryCfg.BatchedRowGroupDecode
                                        ? DecodeRowGroupBatched(*readers[readyReaderIndex], rowGroup, decodeContext)
                                        : DecodeRowGroupWhole(*readers[readyReaderIndex], rowGroup, decodeContext);
                readyGroupCount++;

                auto downloadedBytes = ReadInflightSize[readyGroupIndex];
                ReadInflightSize.erase(readyGroupIndex);

                bool isCancelled = false;
                if (StopIfConsumedEnough(result.NumRows)) {
                    isCancelled = true;
                }
                SourceContext->UpdateProgress(downloadedBytes, result.DecodedBytes, result.NumRows);
                if (RawInflightSize) {
                    RawInflightSize->Sub(downloadedBytes);
                }
                if (nextGroup < numGroups) {
                    if (!columnIndices.empty()) {
                        CurrentRowGroupIndex = nextGroup;
                        ThrowParquetNotOk(readers[readyReaderIndex]->WillNeedRowGroups(
                            { hasPredicate ? static_cast<int>(matchedRowGroups[nextGroup]) : static_cast<int>(nextGroup) }, columnIndices));
                        SourceContext->IncChunkCount();
                    }
                    RowGroupReaderIndex[nextGroup] = readyReaderIndex;
                    nextGroup++;
                } else {
                    readers[readyReaderIndex].reset();
                }
                if (isCancelled) {
                    YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ RunCoroBlockArrowParserOverHttp - STOPPED ON SATURATION, downloaded bytes",
                        {"TS3ReadCoroImpl", SelfActorId},
                        {"CA", ComputeActorId},
                        {"txId", TxId},
                        {"path", Path},
                        {"offset", RetryStuff->Offset},
                        {"delay", RetryStuff->NextRetryDelay},
                        {"requestId", RetryStuff->RequestId},
                        {"#_SourceContext->GetDownloadedBytes", SourceContext->GetDownloadedBytes()});
                    break;
                }
            }
        }

        YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ RunCoroBlockArrowParserOverHttp - FINISHED",
            {"TS3ReadCoroImpl", SelfActorId},
            {"CA", ComputeActorId},
            {"txId", TxId},
            {"path", Path},
            {"offset", RetryStuff->Offset},
            {"delay", RetryStuff->NextRetryDelay},
            {"requestId", RetryStuff->RequestId});
    }

    void RunCoroBlockArrowParserOverFile() {
        YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ RunCoroBlockArrowParserOverFile",
            {"TS3ReadCoroImpl", SelfActorId},
            {"CA", ComputeActorId},
            {"txId", TxId},
            {"path", Path},
            {"offset", RetryStuff->Offset},
            {"delay", RetryStuff->NextRetryDelay},
            {"requestId", RetryStuff->RequestId});

        std::shared_ptr<arrow::io::RandomAccessFile> arrowFile = std::make_shared<TRandomAccessFileTrafficCounter>(
            this, arrow::io::ReadableFile::Open((Url + Path).substr(7), arrow::default_memory_pool()).ValueOrDie());
        std::unique_ptr<parquet::arrow::FileReader> fileReader;
        parquet::arrow::FileReaderBuilder builder;
        builder.memory_pool(arrow::default_memory_pool());
        parquet::ArrowReaderProperties properties;
        properties.set_cache_options(arrow::io::CacheOptions::LazyDefaults());
        properties.set_pre_buffer(true);
        builder.properties(properties);
        ThrowParquetNotOk(builder.Open(arrowFile));
        ThrowParquetNotOk(builder.Build(&fileReader));

        std::shared_ptr<arrow::Schema> schema;
        ThrowParquetNotOk(fileReader->GetSchema(&schema));
        std::vector<int> columnIndices;
        std::vector<TColumnConverter> columnConverters;
        TMissingColumns missingColumns;

        BuildColumnConverters(
            ReadSpec->ArrowSchema, schema, columnIndices, columnConverters, missingColumns, ReadSpec->RowSpec, ReadSpec->Settings);

        for (int group = 0; group < fileReader->num_row_groups(); group++) {
            if (IsPaused()) {
                CpuTime += GetCpuTimeDelta();
                YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ RunCoroBlockArrowParserOverFile - PAUSED",
                    {"TS3ReadCoroImpl", SelfActorId},
                    {"CA", ComputeActorId},
                    {"txId", TxId},
                    {"path", Path},
                    {"offset", RetryStuff->Offset},
                    {"delay", RetryStuff->NextRetryDelay},
                    {"requestId", RetryStuff->RequestId},
                    {"#_SourceContext->GetValue", SourceContext->GetValue()});
                ActorStats->SetState(IS3ActorStats::EState::WaitingConsumer);
                auto ev = WaitForSpecificEvent<TEvS3Provider::TEvContinue>(&TS3ReadCoroImpl::ProcessUnexpectedEvent);
                ActorStats->SetState(IS3ActorStats::EState::Processing);
                HandleEvent(*ev);
                YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ RunCoroBlockArrowParserOverFile - CONTINUE",
                    {"TS3ReadCoroImpl", SelfActorId},
                    {"CA", ComputeActorId},
                    {"txId", TxId},
                    {"path", Path},
                    {"offset", RetryStuff->Offset},
                    {"delay", RetryStuff->NextRetryDelay},
                    {"requestId", RetryStuff->RequestId},
                    {"#_SourceContext->GetValue", SourceContext->GetValue()});
                StartCycleCount = GetCycleCountFast();
            }

            std::shared_ptr<arrow::Table> table;
            ui64 ingressBytes = IngressBytes;
            ThrowParquetNotOk(fileReader->ReadRowGroup(group, columnIndices, &table));
            ui64 downloadedBytes = IngressBytes - ingressBytes;
            auto reader = std::make_unique<arrow::TableBatchReader>(*table);

            ui64 decodedBytes = 0;
            std::shared_ptr<arrow::RecordBatch> batch;
            ::arrow::Status status;
            bool isCancelled = false;
            ui64 numRows = 0;
            while (status = reader->ReadNext(&batch), status.ok() && batch) {
                auto convertedBatch = ConvertArrowColumns(batch, columnConverters, missingColumns);
                auto size = NUdf::GetSizeOfArrowBatchInBytes(*convertedBatch);
                decodedBytes += size;
                if (SourceContext->Add(size, SelfActorId, DownstreamPaused)) {
                    SetDownstreamPause(true);
                }
                Send(ParentActorId,
                    NActors::NewEvent<TEvS3Provider::TEvNextRecordBatch>(convertedBatch, PathIndex, TakeIngressDelta(), TakeCpuTimeDelta()));
                numRows += batch->num_rows();
            }
            if (StopIfConsumedEnough(numRows)) {
                isCancelled = true;
            }
            ThrowParquetNotOk(status);
            SourceContext->UpdateProgress(downloadedBytes, decodedBytes, table->num_rows());
            if (isCancelled) {
                YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ RunCoroBlockArrowParserOverFile - STOPPED ON SATURATION",
                    {"TS3ReadCoroImpl", SelfActorId},
                    {"CA", ComputeActorId},
                    {"txId", TxId},
                    {"path", Path},
                    {"offset", RetryStuff->Offset},
                    {"delay", RetryStuff->NextRetryDelay},
                    {"requestId", RetryStuff->RequestId});
                break;
            }
        }

        YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ RunCoroBlockArrowParserOverFile - FINISHED",
            {"TS3ReadCoroImpl", SelfActorId},
            {"CA", ComputeActorId},
            {"txId", TxId},
            {"path", Path},
            {"offset", RetryStuff->Offset},
            {"delay", RetryStuff->NextRetryDelay},
            {"requestId", RetryStuff->RequestId});
    }

    STRICT_STFUNC(StateFunc,
        hFunc(TEvS3Provider::TEvRetryEventFunc, HandleRetry);
        hFunc(TEvS3Provider::TEvDownloadStart, Handle);
        hFunc(TEvS3Provider::TEvDownloadData, Handle);
        hFunc(TEvS3Provider::TEvDownloadFinish, Handle);
        hFunc(TEvS3Provider::TEvDecompressDataResult, Handle);
        hFunc(TEvS3Provider::TEvDecompressDataFinish, Handle);
        hFunc(TEvS3Provider::TEvContinue, Handle);
        hFunc(TEvS3Provider::TEvReadResult2, Handle);
        hFunc(TEvents::TEvPoison, Handle);
        sFunc(TEvents::TEvWakeup, HandleWakeup);
    )

    // CPU scheduler (TQuery::ResumeTasks) may send multiple TEvWakeups while we
    // are throttled — one per peer's StopExecution. StartUnit's WaitForSpecificEvent
    // consumes only the first; extras leak into the general event flow and reach
    // StateFunc via WaitForEvent in ProcessOneEvent. Ignore them here; StartUnit
    // re-checks TryStartExecution on every wakeup anyway.
    void HandleWakeup() {
    }

    void ProcessOneEvent() {
        if (!IsPaused()) {
            if (!DeferredDecompressedDataParts.empty()) {
                return;
            }

            if (!DeferredDataParts.empty()) {
                ExtractDataPart(*DeferredDataParts.front(), /* deferred */ true);
                DeferredDataParts.pop();
                if (DeferredQueueSize) {
                    DeferredQueueSize->Dec();
                }
                return;
            }
        }

        SetUpstreamPause(true);

        TAutoPtr<IEventHandle> ev(WaitForEvent().Release());
        StateFunc(ev);

        SetUpstreamPause(false);
    }

    void ExtractDataPart(TEvS3Provider::TEvDownloadData& event, bool deferred = false) {
        InputBuffer = event.Result.Extract();
        IngressBytes += InputBuffer.size();
        RetryStuff->Offset += InputBuffer.size();
        RetryStuff->SizeLimit -= InputBuffer.size();
        LastOffset = RetryStuff->Offset;
        LastData = InputBuffer;
        YDB_LOG_TRACE_CTX(GetActorContext(), "RETRY{ TEvDownloadData",
            {"TS3ReadCoroImpl", SelfActorId},
            {"CA", ComputeActorId},
            {"txId", TxId},
            {"path", Path},
            {"offset", RetryStuff->Offset},
            {"delay", RetryStuff->NextRetryDelay},
            {"requestId", RetryStuff->RequestId},
            {"#_num_0", (deferred ? "deferred" : "instant")},
            {"size", InputBuffer.size()});
        Send(ComputeActorId, NActors::NewEvent<IDqComputeActorAsyncInput::TEvNewAsyncInputDataArrived>(InputIndex));
    }

    TString ExtractDecompressedDataPart() {
        if (!DeferredDecompressedDataParts.empty()) {
            auto result = std::move(DeferredDecompressedDataParts.front());
            DeferredDecompressedDataParts.pop();
            if (result->Exception) {
                std::rethrow_exception(result->Exception);
            }
            return result->Data;
        }
        return {};
    }

    void HandleRetry(TEvS3Provider::TEvRetryEventFunc::TPtr& retry) {
        // A gateway-wide failure may finish the new request without a start callback.
        ResetDownloadAttempt();
        retry->Get()->Functor();
    }

    void ResetDownloadAttempt() {
        // A new attempt starts: the error state of the previous (retried) attempt must not leak into it.
        // Its issues have already been reported as retriable.
        HttpResponseCode = 0;
        CurlResponseCode = CURLE_OK;
        RetryStuff->NextRetryDelay = {};
        ErrorText.clear();
        ServerReturnedError = false;
        Issues.Clear();
        FatalCode = NYql::NDqProto::StatusIds::EXTERNAL_ERROR;
    }

    void Handle(TEvS3Provider::TEvDownloadStart::TPtr& ev) {
        ResetDownloadAttempt();
        HttpResponseCode = ev->Get()->HttpResponseCode;
        CurlResponseCode = ev->Get()->CurlResponseCode;
        YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ TEvDownloadStart, Http",
            {"TS3ReadCoroImpl", SelfActorId},
            {"CA", ComputeActorId},
            {"txId", TxId},
            {"path", Path},
            {"offset", RetryStuff->Offset},
            {"delay", RetryStuff->NextRetryDelay},
            {"requestId", RetryStuff->RequestId},
            {"code", HttpResponseCode});
    }

    void Handle(TEvS3Provider::TEvDownloadData::TPtr& ev) {
        if (HttpDataRps) {
            HttpDataRps->Inc();
        }
        if (200L == HttpResponseCode || 206L == HttpResponseCode) {
            if (IsPaused() || !DeferredDataParts.empty() || !InputBuffer.empty()) {
                DeferredDataParts.push(std::move(ev->Release()));
                if (DeferredQueueSize) {
                    DeferredQueueSize->Inc();
                }
            } else {
                ExtractDataPart(*ev->Get(), false);
            }
        } else if (HttpResponseCode && !RetryStuff->IsCancelled() && !RetryStuff->NextRetryDelay) {
            ServerReturnedError = true;
            if (ErrorText.size() < MAX_ERROR_TEXT_SIZE) {
                ErrorText.append(ev->Get()->Result.Extract());
                if (ErrorText.size() > MAX_ERROR_TEXT_SIZE) {
                    ErrorText.resize(MAX_ERROR_TEXT_SIZE);
                    ErrorText.append(TruncatedSuffix);
                }
            }
            YDB_LOG_WARN_CTX(GetActorContext(), "RETRY{ TEvDownloadData",
                {"TS3ReadCoroImpl", SelfActorId},
                {"CA", ComputeActorId},
                {"txId", TxId},
                {"path", Path},
                {"offset", RetryStuff->Offset},
                {"delay", RetryStuff->NextRetryDelay},
                {"requestId", RetryStuff->RequestId},
                {"ERROR", ErrorText},
                {"lastOffset", LastOffset},
                {"lastData", GetLastDataAsText()});
        }
    }

    void Handle(TEvS3Provider::TEvDecompressDataResult::TPtr& ev) {
        CpuTime += ev->Get()->CpuTime;
        DeferredDecompressedDataParts.push(std::move(ev->Release()));
    }

    void Handle(TEvS3Provider::TEvDecompressDataFinish::TPtr& ev) {
        CpuTime += ev->Get()->CpuTime;
        DecompressedInputFinished = true;
    }

    void Handle(TEvS3Provider::TEvDownloadFinish::TPtr& ev) {
        if (CurlResponseCode == CURLE_OK) {
            CurlResponseCode = ev->Get()->CurlResponseCode;
        }

        Issues.Clear();
        if (!ErrorText.empty()) {
            TString errorCode;
            TString message;
            if (!ParseS3ErrorResponse(ErrorText, errorCode, message)) {
                message = ErrorText;
            }
            Issues.AddIssues(BuildIssues(HttpResponseCode, errorCode, message));
            FatalCode = StatusFromS3ErrorCode(errorCode);
        }

        if (ev->Get()->Issues) {
            Issues.AddIssues(ev->Get()->Issues);
        }

        if (HttpResponseCode >= 300) {
            ServerReturnedError = true;
            Issues.AddIssue(TIssue{ TStringBuilder() << "HTTP error code: " << HttpResponseCode });
        }

        if (Issues) {
            RetryStuff->NextRetryDelay = RetryStuff->GetRetryState()->GetNextRetryDelay(CurlResponseCode, HttpResponseCode);
            YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ TEvDownloadFinish with Issues (try",
                {"TS3ReadCoroImpl", SelfActorId},
                {"CA", ComputeActorId},
                {"txId", TxId},
                {"path", Path},
                {"offset", RetryStuff->Offset},
                {"delay", RetryStuff->NextRetryDelay},
                {"requestId", RetryStuff->RequestId},
                {"#_retry)", Issues.ToOneLineString()});
            if (RetryStuff->NextRetryDelay) {
                // inplace retry: report problem to TransientIssues and repeat
                OnRetriableError(Issues);
            } else {
                // can't retry here: fail download
                RetryStuff->RetryState = nullptr;
                InputFinished = true;
                FinishDecompressor();
                YDB_LOG_WARN_CTX(GetActorContext(), "RETRY{",
                    {"TS3ReadCoroImpl", SelfActorId},
                    {"CA", ComputeActorId},
                    {"txId", TxId},
                    {"path", Path},
                    {"offset", RetryStuff->Offset},
                    {"delay", RetryStuff->NextRetryDelay},
                    {"requestId", RetryStuff->RequestId},
                    {"readError", Issues.ToOneLineString()},
                    {"lastOffset", LastOffset},
                    {"lastData", GetLastDataAsText()});
                throw TS3ReadError();   // Don't pass control to data parsing, because it may validate eof and show wrong issues about incorrect data format
            }
        }

        if (!RetryStuff->IsCancelled() && RetryStuff->NextRetryDelay && RetryStuff->SizeLimit > 0ULL) {
            IHttpRequestContext::TPtr retryContext;
            if (Work) {
                retryContext = MakeIntrusive<TDefaultHttpRequestContext>(Work->GetWorkScope());
            }
            // Serialize installing the new cancel hook with cancellation in the reader's mailbox.
            // Through the activation context, like TActorCoroImpl::Schedule: the coroutine runs on the actor thread.
            TActivationContext::Schedule(*RetryStuff->NextRetryDelay,
                IEventHandle::Create(SelfActorId, SelfActorId,
                    NActors::NewEvent<TEvS3Provider::TEvRetryEventFunc>(std::bind(&DownloadStart, RetryStuff, GetActorSystem(), SelfActorId,
                        ParentActorId, PathIndex, HttpInflightSize, std::move(retryContext)))));
            if (!InputBuffer.empty()) {
                RetryStuff->Offset -= InputBuffer.size();
                RetryStuff->SizeLimit += InputBuffer.size();
            }
            InputBuffer.clear();
            if (DeferredDataParts.size()) {
                if (DeferredQueueSize) {
                    DeferredQueueSize->Sub(DeferredDataParts.size());
                }
                std::queue<THolder<TEvS3Provider::TEvDownloadData>> tmp;
                DeferredDataParts.swap(tmp);
            }
        } else {
            YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ TEvDownloadFinish",
                {"TS3ReadCoroImpl", SelfActorId},
                {"CA", ComputeActorId},
                {"txId", TxId},
                {"path", Path},
                {"offset", RetryStuff->Offset},
                {"delay", RetryStuff->NextRetryDelay},
                {"requestId", RetryStuff->RequestId},
                {"lastOffset", LastOffset},
                {"error", ServerReturnedError});
            InputFinished = true;
            if (ServerReturnedError) {
                FinishDecompressor();
                throw TS3ReadError();   // Don't pass control to data parsing, because it may validate eof and show wrong issues about incorrect data format
            }
            if (DeferredDataParts.empty()) {
                FinishDecompressor();
            }
        }
    }

    void HandleEvent(TEvS3Provider::TEvContinue::THandle&) {
        YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ TEvContinue",
            {"TS3ReadCoroImpl", SelfActorId},
            {"CA", ComputeActorId},
            {"txId", TxId},
            {"path", Path},
            {"offset", RetryStuff->Offset},
            {"delay", RetryStuff->NextRetryDelay},
            {"requestId", RetryStuff->RequestId});
        SetDownstreamPause(false);
    }

    void Handle(TEvS3Provider::TEvContinue::TPtr& ev) {
        HandleEvent(*ev);
    }

    void Handle(TEvS3Provider::TEvReadResult2::TPtr& ev) {
        HandleEvent(*ev);
    }

    void Handle(TEvents::TEvPoison::TPtr&) {
        YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ TEvPoison",
            {"TS3ReadCoroImpl", SelfActorId},
            {"CA", ComputeActorId},
            {"txId", TxId},
            {"path", Path},
            {"offset", RetryStuff->Offset},
            {"delay", RetryStuff->NextRetryDelay},
            {"requestId", RetryStuff->RequestId});
        RetryStuff->Cancel();
        FinishDecompressor();
        throw TS3ReadAbort();
    }

    void FinishDecompressor() {
        if (AsyncDecompressing) {
            Send(DecompressorActorId, new TEvents::TEvPoison());
        }
    }

private:
    static constexpr std::string_view TruncatedSuffix = "... [truncated]"sv;

public:
    TS3ReadCoroImpl(ui64 inputIndex, const TTxId& txId, const TActorId& computeActorId, const TRetryStuff::TPtr& retryStuff,
        const TReadSpec::TPtr& readSpec, size_t pathIndex, const TString& path, const TString& url, std::optional<ui64> maxRows,
        const TS3ReadActorFactoryConfig& readActorFactoryCfg, TSourceContext::TPtr queueBufferCounter,
        const ::NMonitoring::TDynamicCounters::TCounterPtr& deferredQueueSize,
        const ::NMonitoring::TDynamicCounters::TCounterPtr& httpInflightSize, const ::NMonitoring::TDynamicCounters::TCounterPtr& httpDataRps,
        const ::NMonitoring::TDynamicCounters::TCounterPtr& rawInflightSize, bool asyncDecompressing, IDqSchedulableWorkFactoryPtr workFactory,
        ::NMonitoring::TDynamicCounterPtr cpuCounters)
        : TActorCoroImpl(256_KB)
        , TSourceErrorHandler(inputIndex)
        , ReadActorFactoryCfg(readActorFactoryCfg)
        , TxId(txId)
        , RetryStuff(retryStuff)
        , ReadSpec(readSpec)
        , ComputeActorId(computeActorId)
        , PathIndex(pathIndex)
        , Path(path)
        , Url(url)
        , RowsRemained(maxRows)
        , SourceContext(queueBufferCounter)
        , DeferredQueueSize(deferredQueueSize)
        , HttpInflightSize(httpInflightSize)
        , HttpDataRps(httpDataRps)
        , RawInflightSize(rawInflightSize)
        , AsyncDecompressing(asyncDecompressing)
        , WorkFactory(std::move(workFactory))
        , Work(WorkFactory ? WorkFactory->CreateSchedulableWork() : nullptr)
        , ActorStats(std::make_shared<TS3ActorStats>(cpuCounters, Work.get()))
    {
    }

    std::shared_ptr<const IS3ActorStats> GetActorStats() const {
        return ActorStats;
    }

    ~TS3ReadCoroImpl() override {
        if (DeferredDataParts.size() && DeferredQueueSize) {
            DeferredQueueSize->Sub(DeferredDataParts.size());
        }
        auto rawInflightSize = 0;
        for (auto it : ReadInflightSize) {
            rawInflightSize += it.second;
        }
        if (rawInflightSize && RawInflightSize) {
            RawInflightSize->Sub(rawInflightSize);
        }
        ReadInflightSize.clear();
    }

private:
    ui64 TakeIngressDelta() {
        auto currentIngressBytes = IngressBytes;
        IngressBytes = 0;
        return currentIngressBytes;
    }

    ui64 TakeIngressDecompressedDelta(ui64 current) {
        ui64 delta = current - TotalIngressDecompressedBytes;
        TotalIngressDecompressedBytes = current;
        return delta;
    }

    TDuration TakeCpuTimeDelta() {
        auto currentCpuTime = CpuTime;
        CpuTime = TDuration::Zero();
        return currentCpuTime;
    }

    TDuration GetCpuTimeDelta() {
        return TDuration::Seconds(NHPTimer::GetSeconds(GetCycleCountFast() - StartCycleCount));
    }

    bool StopIfConsumedEnough(ui64 consumedRows) {
        if (!RowsRemained) {
            return false;
        }

        *RowsRemained = SubtractSaturating(*RowsRemained, consumedRows);
        if (*RowsRemained > 0) {
            return false;
        }

        RetryStuff->Cancel();
        return true;
    }

    void Run() final {
        Y_DEFER {
            // Metadata reads can acquire quota before any row-group decode scope.
            // Release it on empty/filtered files and errors as well as normal EOF.
            StopUnit();
            ActorStats->OnExit(TMonotonic::Now());
        };
        ActorStats->SetState(IS3ActorStats::EState::Processing);
        YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ Run start",
            {"TS3ReadCoroImpl", SelfActorId},
            {"CA", ComputeActorId},
            {"txId", TxId},
            {"path", Path},
            {"offset", RetryStuff->Offset},
            {"delay", RetryStuff->NextRetryDelay},
            {"requestId", RetryStuff->RequestId},
            {"workFactory", (WorkFactory ? "set" : "null")},
            {"work", (Work ? "set" : "null")});
        if (Work) {
            Work->RegisterForResume(SelfActorId);
        }
        if (AsyncDecompressing) {
            DecompressorActorId = Register(CreateS3DecompressorActor(SelfActorId, ReadSpec->Compression, WorkFactory));
        }

        FatalCode = NYql::NDqProto::StatusIds::EXTERNAL_ERROR;

        StartCycleCount = GetCycleCountFast();

        try {
            if (ReadSpec->Arrow) {
                if (ReadSpec->Compression) {
                    Issues.AddIssue(TIssue("Blocks optimisations are incompatible with external compression"));
                    FatalCode = NYql::NDqProto::StatusIds::BAD_REQUEST;
                } else {
                    try {
                        if (Url.StartsWith("file://")) {
                            RunCoroBlockArrowParserOverFile();
                        } else {
                            RunCoroBlockArrowParserOverHttp();
                        }
                    } catch (const parquet::ParquetException& ex) {
                        Issues.AddIssue(TIssue(ex.what()));
                        FatalCode = NYql::NDqProto::StatusIds::BAD_REQUEST;
                        RetryStuff->Cancel();
                    }
                }
            } else {
                try {
                    if (Url.StartsWith("file://")) {
                        RunClickHouseParserOverFile();
                    } else {
                        RunClickHouseParserOverHttp();
                    }
                } catch (const TS3ReadError&) {
                    // Just to avoid parser error after transport failure
                    YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ S3 read ERROR",
                        {"TS3ReadCoroImpl", SelfActorId},
                        {"CA", ComputeActorId},
                        {"txId", TxId},
                        {"path", Path},
                        {"offset", RetryStuff->Offset},
                        {"delay", RetryStuff->NextRetryDelay},
                        {"requestId", RetryStuff->RequestId});
                } catch (const NDB::Exception& ex) {
                    Issues.AddIssue(TIssue(ex.message()));
                    FatalCode = NYql::NDqProto::StatusIds::BAD_REQUEST;
                    RetryStuff->Cancel();
                } catch (const TCodeLineException& ex) {
                    YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{",
                        {"TS3ReadCoroImpl", SelfActorId},
                        {"CA", ComputeActorId},
                        {"txId", TxId},
                        {"path", Path},
                        {"offset", RetryStuff->Offset},
                        {"delay", RetryStuff->NextRetryDelay},
                        {"requestId", RetryStuff->RequestId},
                        {"#_ex.what", ex.what()});
                    Issues.AddIssue(ex.GetRawMessage());
                    FatalCode = static_cast<NYql::NDqProto::StatusIds::StatusCode>(ex.Code);
                    RetryStuff->Cancel();
                }
            }
        } catch (const TS3ReadAbort&) {
            // Poison handler actually
            YDB_LOG_DEBUG_CTX(GetActorContext(), "RETRY{ S3 read ABORT",
                {"TS3ReadCoroImpl", SelfActorId},
                {"CA", ComputeActorId},
                {"txId", TxId},
                {"path", Path},
                {"offset", RetryStuff->Offset},
                {"delay", RetryStuff->NextRetryDelay},
                {"requestId", RetryStuff->RequestId});
            // The owner stops us (LIMIT reached or it passes away): issues of an attempt that was
            // waiting for its retry were already reported as retriable and are not a failure.
            Issues.Clear();
        } catch (const TDtorException&) {
            // Stop any activity instantly
            RetryStuff->Cancel();
            return;
        } catch (const TCodeLineException& err) {
            YDB_LOG_ERROR_CTX(GetActorContext(), "RETRY{",
                {"TS3ReadCoroImpl", SelfActorId},
                {"CA", ComputeActorId},
                {"txId", TxId},
                {"path", Path},
                {"offset", RetryStuff->Offset},
                {"delay", RetryStuff->NextRetryDelay},
                {"requestId", RetryStuff->RequestId},
                {"#_err.what", err.what()});
            Issues.AddIssue(err.GetRawMessage());
            FatalCode = static_cast<NYql::NDqProto::StatusIds::StatusCode>(err.Code);
            RetryStuff->Cancel();
        } catch (const std::exception& err) {
            Issues.AddIssue(err.what());
            FatalCode = NYql::NDqProto::StatusIds::INTERNAL_ERROR;
            RetryStuff->Cancel();
        } catch (...) {
            Issues.AddIssue("Got unknown exception, please contact internal support");
            FatalCode = NYql::NDqProto::StatusIds::INTERNAL_ERROR;
            RetryStuff->Cancel();
        }

        CpuTime += GetCpuTimeDelta();

        // Every exit (parse error, LIMIT saturation, ...) stops the async decompressor:
        // it would otherwise wait for more input forever. Harmless if it has already finished.
        FinishDecompressor();

        auto issues = NS3Util::AddParentIssue(TStringBuilder{} << "Error while reading file " << Path, std::move(Issues));
        if (issues) {
            OnFatalError(std::move(issues), FatalCode);
        } else {
            Send(ParentActorId,
                NActors::NewEvent<TEvS3Provider::TEvFileFinished>(PathIndex, TakeIngressDelta(), TakeCpuTimeDelta(), RetryStuff->SizeLimit));
        }
    }

    void SendError(std::unique_ptr<IDqComputeActorAsyncInput::TEvAsyncInputError> ev) final {
        Send(ComputeActorId, ev.release());
    }

    void ProcessUnexpectedEvent(TAutoPtr<IEventHandle> ev) {
        return StateFunc(ev);
    }

    // Process events while waiting for a slot to start a unit of work.
    // The event processing MUST NOT re-enter StartUnit / ReconcileWorking —
    // that would double-acquire the slot.
    void ProcessEventWhileAcquiringSlot(TAutoPtr<IEventHandle> ev) {
        if (ev->GetTypeRewrite() == TEvS3Provider::TEvContinue::EventType) {
            // CA is ready to process data
            DownstreamPaused = false;
            return;
        }
        StateFunc(ev);
    }

    TString GetLastDataAsText() {
        if (LastData.empty()) {
            return "[]";
        }

        auto begin = const_cast<char*>(LastData.data());
        auto end = begin + LastData.size();

        TStringBuilder result;

        result << "[";

        if (LastData.size() > 32) {
            begin += LastData.size() - 32;
            result << "...";
        }

        while (begin < end) {
            char c = *begin++;
            if (c >= 32 && c <= 126) {
                result << c;
            } else {
                result << "\\" << Hex(static_cast<ui8>(c));
            }
        }

        result << "]";

        return result;
    }

private:
    const TS3ReadActorFactoryConfig ReadActorFactoryCfg;
    const TTxId TxId;
    const TRetryStuff::TPtr RetryStuff;
    const TReadSpec::TPtr ReadSpec;
    const TActorId ComputeActorId;
    const size_t PathIndex;
    const TString Path;
    const TString Url;

    bool InputFinished = false;
    bool DecompressedInputFinished = false;
    long HttpResponseCode = 0L;
    CURLcode CurlResponseCode = CURLE_OK;
    bool ServerReturnedError = false;
    TString ErrorText;
    TIssues Issues;
    NYql::NDqProto::StatusIds::StatusCode FatalCode;

    TActorId DecompressorActorId;
    std::size_t LastOffset = 0;
    TString LastData;
    ui64 IngressBytes = 0;
    ui64 TotalIngressDecompressedBytes = 0;
    TDuration CpuTime;
    ui64 StartCycleCount = 0;
    TString InputBuffer;
    std::optional<ui64> RowsRemained;
    bool DownstreamPaused = false;   // CA input queue full — stop producing
    bool UpstreamPaused = false;   // waiting on HTTP data / HDRF admission — stop consuming
    std::queue<THolder<TEvS3Provider::TEvDownloadData>> DeferredDataParts;
    std::queue<THolder<TEvS3Provider::TEvDecompressDataResult>> DeferredDecompressedDataParts;
    TSourceContext::TPtr SourceContext;
    const ::NMonitoring::TDynamicCounters::TCounterPtr DeferredQueueSize;
    const ::NMonitoring::TDynamicCounters::TCounterPtr HttpInflightSize;
    const ::NMonitoring::TDynamicCounters::TCounterPtr HttpDataRps;
    const ::NMonitoring::TDynamicCounters::TCounterPtr RawInflightSize;
    const bool AsyncDecompressing;
    const IDqSchedulableWorkFactoryPtr WorkFactory;
    std::unique_ptr<IDqSchedulableWork> Work;
    const std::shared_ptr<TS3ActorStats> ActorStats;
    bool Working = false;   // holds HDRF slot — allowed to consume CPU
};

class TS3ReadCoroActor: public TActorCoro {
    static constexpr char ActorName[] = "S3_READ";

public:
    explicit TS3ReadCoroActor(THolder<TS3ReadCoroImpl> impl)
        : TActorCoro(std::move(impl), TStringBuf(ActorName))
    {
    }

private:
    void Registered(TActorSystem* actorSystem, const TActorId& parent) override {
        TActorCoro::Registered(actorSystem, parent);   // Calls TActorCoro::OnRegister and sends bootstrap event to ourself.
    }
};

class TS3StreamReadActor: public TActorBootstrapped<TS3StreamReadActor>, public IDqComputeActorAsyncInput, public TSourceErrorHandler {
public:
    TS3StreamReadActor(ui64 inputIndex, TCollectStatsLevel statsLevel, const TTxId& txId, IHTTPGateway::TPtr gateway,
        const THolderFactory& holderFactory, std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc, const TString& url,
        const TS3Credentials& credentials, const TString& pattern, ES3PatternVariant patternVariant, TPathList&& paths, bool addPathIndex,
        const TReadSpec::TPtr& readSpec, const TActorId& computeActorId, const IHTTPGateway::TRetryPolicy::TPtr& retryPolicy,
        const TS3ReadActorFactoryConfig& readActorFactoryCfg, ::NMonitoring::TDynamicCounterPtr counters,
        ::NMonitoring::TDynamicCounterPtr taskCounters, ui64 fileSizeLimit, ui64 readLimit, std::optional<ui64> rowsLimitHint,
        IMemoryQuotaManager::TPtr memoryQuotaManager, bool useRuntimeListing, TActorId fileQueueActor, ui64 fileQueueBatchSizeLimit,
        ui64 fileQueueBatchObjectCountLimit, ui64 fileQueueConsumersCountDelta, bool asyncDecoding, bool asyncDecompressing,
        bool allowLocalFiles, IDqSchedulableWorkFactoryPtr workFactory, ::NMonitoring::TDynamicCounterPtr cpuCounters)
        : TSourceErrorHandler(inputIndex)
        , ReadActorFactoryCfg(readActorFactoryCfg)
        , Gateway(std::move(gateway))
        , HolderFactory(holderFactory)
        , Alloc(std::move(alloc))
        , TxId(txId)
        , ComputeActorId(computeActorId)
        , RetryPolicy(retryPolicy)
        , Url(url)
        , Credentials(credentials)
        , Pattern(pattern)
        , PatternVariant(patternVariant)
        , Paths(std::move(paths))
        , AddPathIndex(addPathIndex)
        , RowsRemained(rowsLimitHint)
        , ReadSpec(readSpec)
        , Counters(std::move(counters))
        , TaskCounters(std::move(taskCounters))
        , CpuCounters(std::move(cpuCounters))
        , FileQueueActor(fileQueueActor)
        , FileSizeLimit(fileSizeLimit)
        , ReadLimit(readLimit)
        , MemoryQuotaManager(memoryQuotaManager)
        , UseRuntimeListing(useRuntimeListing)
        , FileQueueBatchSizeLimit(fileQueueBatchSizeLimit)
        , FileQueueBatchObjectCountLimit(fileQueueBatchObjectCountLimit)
        , FileQueueConsumersCountDelta(fileQueueConsumersCountDelta)
        , AsyncDecoding(asyncDecoding)
        , AsyncDecompressing(asyncDecompressing)
        , AllowLocalFiles(allowLocalFiles)
        , WorkFactory(std::move(workFactory))
    {
        if (Counters) {
            QueueDataSize = Counters->GetCounter("QueueDataSize");
            QueueDataLimit = Counters->GetCounter("QueueDataLimit");
            QueueBlockCount = Counters->GetCounter("QueueBlockCount");
            DownloadCount = Counters->GetCounter("DownloadCount");
            DownloadPaused = Counters->GetCounter("DownloadPaused");
            QueueDataLimit->Add(ReadActorFactoryCfg.DataInflight);
            DecodedChunkSizeHist = Counters->GetHistogram("ChunkSizeBytes",
                NMonitoring::ExplicitHistogram(
                    { 100, 1000, 10'000, 30'000, 100'000, 300'000, 1'000'000, 3'000'000, 10'000'000, 30'000'000, 100'000'000 }));
        }
        if (TaskCounters) {
            TaskQueueDataSize = TaskCounters->GetCounter("QueueDataSize");
            TaskQueueDataLimit = TaskCounters->GetCounter("QueueDataLimit");
            TaskDownloadCount = TaskCounters->GetCounter("DownloadCount");
            TaskChunkDownloadCount = TaskCounters->GetCounter("ChunkDownloadCount");
            TaskDownloadPaused = TaskCounters->GetCounter("DownloadPaused");
            DeferredQueueSize = TaskCounters->GetCounter("DeferredQueueSize");
            HttpInflightSize = TaskCounters->GetCounter("HttpInflightSize");
            HttpInflightLimit = TaskCounters->GetCounter("HttpInflightLimit");
            HttpDataRps = TaskCounters->GetCounter("HttpDataRps", true);
            TaskQueueDataLimit->Add(ReadActorFactoryCfg.DataInflight);
            RawInflightSize = TaskCounters->GetCounter("RawInflightSize");
        }
        IngressStats.Level = statsLevel;
    }

    ~TS3StreamReadActor() {
        if (Alloc) {
            TGuard<NKikimr::NMiniKQL::TScopedAlloc> allocGuard(*Alloc);
            ClearMkqlData();
        }
    }

    void Bootstrap() {
        YDB_LOG_DEBUG("TS3StreamReadActor Bootstrap",
            {"#_this->SelfId", this->SelfId()},
            {"txId", TxId},
            {"workFactory", (WorkFactory ? "set" : "null")});

        // Arrow blocks are currently not limited by mem quoter, so we use rough buffer quotation
        // After exact mem control implementation, this allocation should be deleted
        if (!MemoryQuotaManager->AllocateQuota(ReadActorFactoryCfg.DataInflight, /* isOptional = */ false)) {
            TIssues issues;
            issues.AddIssue(
                TIssue{ TStringBuilder() << "OutOfMemory - can't allocate " << ReadActorFactoryCfg.DataInflight << "b read buffer" });
            OnFatalError(std::move(issues), NYql::NDqProto::StatusIds::OVERLOADED);
            return;
        }

        SourceContext = std::make_shared<TSourceContext>(SelfId(), ReadActorFactoryCfg.DataInflight, TActivationContext::ActorSystem(),
            QueueDataSize, TaskQueueDataSize, DownloadCount, DownloadPaused, TaskDownloadCount, TaskDownloadPaused, TaskChunkDownloadCount,
            DecodedChunkSizeHist, HttpInflightSize, HttpDataRps, DeferredQueueSize);

        if (!UseRuntimeListing) {
            FileQueueActor = RegisterWithSameMailbox(CreateS3FileQueueActor(TxId, std::move(Paths), ReadActorFactoryCfg.MaxInflight * 2,
                FileSizeLimit, ReadLimit, false, 1, FileQueueBatchSizeLimit, FileQueueBatchObjectCountLimit, Gateway, RetryPolicy, Url,
                Credentials, Pattern, PatternVariant, ES3PatternType::Wildcard, AllowLocalFiles, WorkFactory));
        }
        FileQueueEvents.Init(TxId, SelfId(), SelfId(), /* eventQueueId */ 0, /* keepAlive */ false, /* useConnect */ true, /* ordered */ false);
        FileQueueEvents.OnNewRecipientId(FileQueueActor);
        if (UseRuntimeListing && FileQueueConsumersCountDelta > 0) {
            FileQueueEvents.Send(new TEvS3Provider::TEvUpdateConsumersCount(FileQueueConsumersCountDelta));
        }
        SendPathBatchRequest();

        Become(&TS3StreamReadActor::StateFunc);
        Bootstrapped = true;
    }

    bool TryRegisterCoro() {
        TrySendPathBatchRequest();
        if (PathBatchQueue.empty()) {
            // no path is pending
            return false;
        }
        if (IsCurrentBatchEmpty) {
            // waiting for batch to finish
            return false;
        }
        if (SourceContext->IsFull()) {
            // too large data inflight
            return false;
        }

        auto splitCount = SourceContext->GetSplitCount();

        if (splitCount >= ReadActorFactoryCfg.MaxInflight) {
            // hard limit
            return false;
        }
        if (ReadSpec->ParallelDownloadCount && splitCount >= ReadSpec->ParallelDownloadCount) {
            // explicit limit
            return false;
        }
        if (splitCount && DownloadSize * SourceContext->Ratio() > ReadActorFactoryCfg.DataInflight * 2) {
            // dynamic limit
            return false;
        }
        RegisterCoro();
        return true;
    }

    void RegisterCoro() {
        SourceContext->IncSplitCount();
        const auto& object = ReadPathFromCache();
        DownloadSize += object.GetSize();
        const TString requestId = CreateGuidAsString();
        auto pathIndex = object.GetPathIndex();
        if (TaskCounters) {
            HttpInflightLimit->Add(Gateway->GetBuffersSizePerStream());
        }
        YDB_LOG_DEBUG("TS3StreamReadActor RegisterCoro with path with pathIndex",
            {"#_this->SelfId", this->SelfId()},
            {"txId", TxId},
            {"#_object.GetPath", object.GetPath()},
            {"pathIndex", pathIndex});

        TActorId actorId;
        const auto& authInfo = Credentials.GetAuthInfo();
        auto stuff = std::make_shared<TRetryStuff>(Gateway, Url + object.GetPath(),
            IHTTPGateway::MakeYcHeaders(requestId, authInfo.GetToken(), {}, authInfo.GetAwsUserPwd(), authInfo.GetAwsSigV4()), object.GetSize(),
            TxId, requestId, RetryPolicy);
        auto impl = MakeHolder<TS3ReadCoroImpl>(InputIndex, TxId, ComputeActorId, std::move(stuff), ReadSpec, pathIndex, object.GetPath(), Url,
            RowsRemained, ReadActorFactoryCfg, SourceContext, DeferredQueueSize, HttpInflightSize, HttpDataRps, RawInflightSize,
            AsyncDecompressing, WorkFactory, CpuCounters);
        auto stats = impl->GetActorStats();
        if (AsyncDecoding) {
            actorId = Register(new TS3ReadCoroActor(std::move(impl)));
        } else {
            actorId = RegisterWithSameMailbox(new TS3ReadCoroActor(std::move(impl)));
        }

        CoroActors.emplace(actorId, std::move(stats));
    }

    NS3::FileQueue::TObjectPath ReadPathFromCache() {
        Y_ENSURE(!PathBatchQueue.empty());
        auto& currentBatch = PathBatchQueue.front();
        Y_ENSURE(!currentBatch.empty());
        auto object = currentBatch.back();
        currentBatch.pop_back();
        if (currentBatch.empty()) {
            PathBatchQueue.pop_front();
            IsCurrentBatchEmpty = true;
        }
        TrySendPathBatchRequest();
        return object;
    }

    void TrySendPathBatchRequest() {
        if (PathBatchQueue.size() < 2 && !IsFileQueueEmpty && !IsWaitingFileQueueResponse) {
            SendPathBatchRequest();
        }
    }

    void SendPathBatchRequest() {
        FileQueueEvents.Send(new TEvS3Provider::TEvGetNextBatch());
        IsWaitingFileQueueResponse = true;
    }

    static constexpr char ActorName[] = "S3_STREAM_READ_ACTOR";

private:
    class TBoxedBlock: public TComputationValue<TBoxedBlock> {
    public:
        TBoxedBlock(TMemoryUsageInfo* memInfo, NDB::Block& block)
            : TComputationValue(memInfo)
        {
            Block.swap(block);
        }

    private:
        NUdf::TStringRef GetResourceTag() const final {
            return NUdf::TStringRef::Of("ClickHouseClient.Block");
        }

        void* GetResource() final {
            return &Block;
        }

        NDB::Block Block;
    };

    class TReadyBlock {
    public:
        TReadyBlock(TEvS3Provider::TEvNextBlock::TPtr& event)
            : PathInd(event->Get()->PathIndex)
        {
            const auto& block = event->Get()->Block;
            YQL_ENSURE(block);
            Block.swap(*block);
        }

        TReadyBlock(TEvS3Provider::TEvNextRecordBatch::TPtr& event)
            : Batch(event->Get()->Batch)
            , PathInd(event->Get()->PathIndex)
        {
        }

        NDB::Block Block;
        std::shared_ptr<arrow::RecordBatch> Batch;
        size_t PathInd;
    };

    void SaveState(const NDqProto::TCheckpoint&, TSourceState&) final {
    }

    void LoadState(const TSourceState&) final {
    }

    void CommitState(const NDqProto::TCheckpoint&) final {
    }

    ui64 GetInputIndex() const final {
        return InputIndex;
    }

    const TDqAsyncStats& GetIngressStats() const final {
        return IngressStats;
    }

    TDuration GetCpuTime() override {
        return CpuTime;
    }

    TString GetDebugInfo() const override {
        TStringBuilder out;
        out << "    S3 stream reader, TxId: " << TxId << '\n'
            << "    Bootstrapped: " << Bootstrapped << " CpuSchedulingEnabled: " << bool(WorkFactory) << " AsyncDecoding: " << AsyncDecoding
            << " AsyncDecompressing: " << AsyncDecompressing << '\n'
            << "    ListedFiles: " << ListedFiles << " CompletedFiles: " << CompletedFiles << " ReadyBlocks: " << Blocks.size() << '\n'
            << "    FileQueueActor: " << FileQueueActor << " RuntimeListing: " << UseRuntimeListing << '\n'
            << "    WaitingFileQueueResponse: " << IsWaitingFileQueueResponse << " FileQueueEmpty: " << IsFileQueueEmpty
            << " FileQueueFinishConfirmed: " << IsConfirmedFileQueueFinish << " PendingFileQueueEvents: " << FileQueueEvents.HasPendingEvents()
            << '\n'
            << "    QueuedPathBatches: " << PathBatchQueue.size() << " CurrentBatchEmpty: " << IsCurrentBatchEmpty << '\n';
        size_t readers = 0, waitingCpu = 0, cpuHolders = 0, finished = 0;
        for (const auto& [actorId, stats] : CoroActors) {
            const auto snapshot = stats->GetSnapshot();
            out << "      ActorId: " << actorId << " State: " << snapshot.State << " StateFor: " << (TMonotonic::Now() - snapshot.StateSince)
                << " CpuHeld: " << snapshot.CpuHeld << '\n';
            if (snapshot.State == IS3ActorStats::EState::Finished) {
                ++finished;
            } else {
                ++readers;
            }
            if (snapshot.State == IS3ActorStats::EState::WaitingCpu) {
                ++waitingCpu;
            }
            if (snapshot.CpuHeld) {
                ++cpuHolders;
            }
        }
        out << "    Readers: " << readers << " Waiting CPU: " << waitingCpu << " CPU holders: " << cpuHolders << " Finished: " << finished
            << '\n';
        return out;
    }

    ui64 GetBlockSize(const TReadyBlock& block) const {
        return ReadSpec->Arrow ? NUdf::GetSizeOfArrowBatchInBytes(*block.Batch) : block.Block.bytes();
    }

    i64 GetAsyncInputData(TUnboxedValueBatch& output, TMaybe<TInstant>&, bool& finished, i64 free) final {
        i64 total = 0LL;
        if (!Blocks.empty()) {
            do {
                const i64 s = GetBlockSize(Blocks.front());

                NUdf::TUnboxedValue value;
                if (ReadSpec->Arrow) {
                    const auto& batch = *Blocks.front().Batch;
                    NUdf::TUnboxedValue* structItems = nullptr;
                    auto structObj = ArrowRowContainerCache.NewArray(HolderFactory, 1 + batch.num_columns(), structItems);
                    for (int i = 0; i < batch.num_columns(); ++i) {
                        structItems[ReadSpec->ColumnReorder[i]] =
                            HolderFactory.CreateArrowBlock(arrow::Datum(batch.column_data(i)), NYql::DefaultDatumValidationMode);
                    }

                    structItems[ReadSpec->BlockLengthPosition] = HolderFactory.CreateArrowBlock(
                        arrow::Datum(std::make_shared<arrow::UInt64Scalar>(batch.num_rows())), NYql::DefaultDatumValidationMode);
                    value = structObj;
                } else {
                    value = HolderFactory.Create<TBoxedBlock>(Blocks.front().Block);
                }

                if (AddPathIndex) {
                    NUdf::TUnboxedValue* tupleItems = nullptr;
                    auto tuple = ContainerCache.NewArray(HolderFactory, 2, tupleItems);
                    *tupleItems++ = value;
                    *tupleItems++ = NUdf::TUnboxedValuePod(Blocks.front().PathInd);
                    value = tuple;
                }

                free -= s;
                total += s;
                output.emplace_back(std::move(value));
                Blocks.pop_front();
                SourceContext->Sub(s);
                if (Counters) {
                    QueueBlockCount->Dec();
                }
                TryRegisterCoro();
            } while (!Blocks.empty() && free > 0LL && GetBlockSize(Blocks.front()) <= size_t(free));
        }

        finished = (ConsumedEnoughRows() || LastFileWasProcessed()) && !IsWaitingFileQueueResponse;
        if (finished) {
            ContainerCache.Clear();
            ArrowTupleContainerCache.Clear();
            ArrowRowContainerCache.Clear();
        } else if (!total) {
            IngressStats.TryPause();
        }
        return total;
    }

    // IActor & IDqComputeActorAsyncInput
    void PassAway() override {   // Is called from Compute Actor
        if (Bootstrapped) {
            YDB_LOG_DEBUG("TS3StreamReadActor PassAway",
                {"#_this->SelfId", this->SelfId()},
                {"txId", TxId});
            if (Counters) {
                QueueBlockCount->Sub(Blocks.size());
                QueueDataLimit->Sub(ReadActorFactoryCfg.DataInflight);
            }
            if (TaskCounters) {
                TaskQueueDataLimit->Sub(ReadActorFactoryCfg.DataInflight);
                HttpInflightLimit->Sub(Gateway->GetBuffersSizePerStream() * CoroActors.size());
            }
            SourceContext.reset();

            for (const auto& [actorId, stats] : CoroActors) {
                Send(actorId, new TEvents::TEvPoison());
            }
            YDB_LOG_TRACE("TS3StreamReadActor PassAway FileQueue",
                {"#_this->SelfId", this->SelfId()},
                {"txId", TxId},
                {"hasPendingEvents", FileQueueEvents.HasPendingEvents()});
            FileQueueEvents.Unsubscribe();
            if (!UseRuntimeListing && FileQueueActor) {
                // The local file queue is our child: it does not die with us on its own.
                Send(FileQueueActor, new TEvents::TEvPoison());
            }

            ClearMkqlData();

            MemoryQuotaManager->FreeQuota(ReadActorFactoryCfg.DataInflight);
        } else {
            YDB_LOG_WARN("TS3StreamReadActor PassAway w/o Bootstrap",
                {"#_this->SelfId", this->SelfId()},
                {"txId", TxId});
        }

        MemoryQuotaManager.reset();
        TActorBootstrapped<TS3StreamReadActor>::PassAway();
    }

    STRICT_STFUNC_EXC(StateFunc,
        hFunc(TEvS3Provider::TEvNextBlock, HandleNextBlock);
        hFunc(TEvS3Provider::TEvNextRecordBatch, HandleNextRecordBatch);
        hFunc(TEvS3Provider::TEvFileFinished, HandleFileFinished);
        hFunc(TEvS3Provider::TEvAck, Handle);
        hFunc(TEvS3Provider::TEvObjectPathBatch, HandleObjectPathBatch);
        hFunc(TEvS3Provider::TEvObjectPathReadError, HandleObjectPathReadError);
        hFunc(NYql::NDq::TEvRetryQueuePrivate::TEvRetry, Handle);
        hFunc(TEvInterconnect::TEvNodeDisconnected, Handle);
        hFunc(TEvInterconnect::TEvNodeConnected, Handle);
        hFunc(TEvents::TEvUndelivered, Handle);
        hFunc(IDqComputeActorAsyncInput::TEvAsyncInputError, Handle);
        , catch (const std::exception& e) {
            TIssues issues{TIssue{TStringBuilder() << "An unknown exception has occurred: '" << e.what() << "'"}};
            OnFatalError(std::move(issues), NYql::NDqProto::StatusIds::INTERNAL_ERROR);
        }
    )

    void HandleObjectPathBatch(TEvS3Provider::TEvObjectPathBatch::TPtr& objectPathBatch) {
        if (!FileQueueEvents.OnEventReceived(objectPathBatch)) {
            return;
        }

        Y_ENSURE(IsWaitingFileQueueResponse);
        IsWaitingFileQueueResponse = false;
        auto& objectBatch = objectPathBatch->Get()->Record;
        ListedFiles += objectBatch.GetObjectPaths().size();
        IsFileQueueEmpty = objectBatch.GetNoMoreFiles();
        if (IsFileQueueEmpty && !IsConfirmedFileQueueFinish) {
            YDB_LOG_TRACE("TS3StreamReadActor Sending finish confirmation to FileQueue",
                {"#_this->SelfId", this->SelfId()},
                {"txId", TxId});
            SendPathBatchRequest();
            IsConfirmedFileQueueFinish = true;
        }
        if (!objectBatch.GetObjectPaths().empty()) {
            PathBatchQueue.emplace_back(std::make_move_iterator(objectBatch.MutableObjectPaths()->begin()),
                std::make_move_iterator(objectBatch.MutableObjectPaths()->end()));
        }
        YDB_LOG_DEBUG("TS3StreamReadActor HandleObjectPathBatch of size",
            {"#_this->SelfId", this->SelfId()},
            {"txId", TxId},
            {"#_objectBatch.GetObjectPaths().size", objectBatch.GetObjectPaths().size()});
        while (TryRegisterCoro()) {
        }

        if (LastFileWasProcessed()) {
            Send(ComputeActorId, NActors::NewEvent<TEvNewAsyncInputDataArrived>(InputIndex));
        }
    }

    void HandleObjectPathReadError(TEvS3Provider::TEvObjectPathReadError::TPtr& result) {
        if (!FileQueueEvents.OnEventReceived(result)) {
            return;
        }

        IsFileQueueEmpty = true;
        if (!IsConfirmedFileQueueFinish) {
            YDB_LOG_TRACE("TS3StreamReadActor Sending finish confirmation to FileQueue",
                {"#_this->SelfId", this->SelfId()},
                {"txId", TxId});
            SendPathBatchRequest();
            IsConfirmedFileQueueFinish = true;
        }
        TIssues issues;
        IssuesFromMessage(result->Get()->Record.GetIssues(), issues);
        YDB_LOG_WARN("TS3StreamReadActor Error while object listing, details",
            {"#_this->SelfId", this->SelfId()},
            {"txId", TxId},
            {"TEvObjectPathReadError", issues.ToOneLineString()});
        issues = NS3Util::AddParentIssue(TStringBuilder{} << "Error while object listing", std::move(issues));
        OnFatalError(std::move(issues), result->Get()->Record.GetFatalCode());
    }

    void HandleNextBlock(TEvS3Provider::TEvNextBlock::TPtr& next) {
        YQL_ENSURE(!ReadSpec->Arrow);
        const auto& block = next->Get()->Block;
        YQL_ENSURE(block);
        auto rows = block->rows();
        IngressStats.Bytes += next->Get()->IngressDelta;
        IngressStats.DecompressedBytes += next->Get()->IngressDecompressedDelta;
        IngressStats.Rows += rows;
        IngressStats.Chunks++;
        IngressStats.Resume();
        CpuTime += next->Get()->CpuTimeDelta;
        if (Counters) {
            QueueBlockCount->Inc();
        }
        StopLoadsIfEnough(rows);
        Blocks.emplace_back(next);
        Send(ComputeActorId, NActors::NewEvent<IDqComputeActorAsyncInput::TEvNewAsyncInputDataArrived>(InputIndex));
    }

    void HandleNextRecordBatch(TEvS3Provider::TEvNextRecordBatch::TPtr& next) {
        YQL_ENSURE(ReadSpec->Arrow);
        auto rows = next->Get()->Batch->num_rows();
        IngressStats.Bytes += next->Get()->IngressDelta;
        IngressStats.Rows += rows;
        IngressStats.Chunks++;
        IngressStats.Resume();
        CpuTime += next->Get()->CpuTimeDelta;
        if (Counters) {
            QueueBlockCount->Inc();
        }
        StopLoadsIfEnough(rows);
        Blocks.emplace_back(next);
        Send(ComputeActorId, NActors::NewEvent<IDqComputeActorAsyncInput::TEvNewAsyncInputDataArrived>(InputIndex));
    }

    void HandleFileFinished(TEvS3Provider::TEvFileFinished::TPtr& ev) {
        CoroActors.erase(ev->Sender);
        if (IsCurrentBatchEmpty && CoroActors.size() == 0) {
            IsCurrentBatchEmpty = false;
        }
        if (ev->Get()->IngressDelta) {
            IngressStats.Bytes += ev->Get()->IngressDelta;
            IngressStats.Chunks++;
            IngressStats.Resume();
        }
        CpuTime += ev->Get()->CpuTimeDelta;
        auto size = ev->Get()->SplitSize;
        if (DownloadSize < size) {
            DownloadSize = 0;
        } else {
            DownloadSize -= size;
        }

        if (TaskCounters) {
            HttpInflightLimit->Sub(Gateway->GetBuffersSizePerStream());
        }
        SourceContext->DecSplitCount();
        CompletedFiles++;
        IngressStats.Splits++;
        if (!PathBatchQueue.empty()) {
            TryRegisterCoro();
        } else {
            /*
            If an empty range is being downloaded on the last file,
            then we need to pass the information to Compute Actor that
            the download of all data is finished in this place
            */
            if (LastFileWasProcessed()) {
                Send(ComputeActorId, NActors::NewEvent<IDqComputeActorAsyncInput::TEvNewAsyncInputDataArrived>(InputIndex));
            }
        }
    }

    void Handle(TEvS3Provider::TEvAck::TPtr& ev) {
        FileQueueEvents.OnEventReceived(ev);
    }

    void Handle(const NYql::NDq::TEvRetryQueuePrivate::TEvRetry::TPtr&) {
        FileQueueEvents.Retry();
    }

    void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr& ev) {
        YDB_LOG_TRACE("TS3StreamReadActor Handle disconnected FileQueue",
            {"#_this->SelfId", this->SelfId()},
            {"txId", TxId},
            {"#_ev->Get()->NodeId", ev->Get()->NodeId});
        FileQueueEvents.HandleNodeDisconnected(ev->Get()->NodeId);
    }

    void Handle(TEvInterconnect::TEvNodeConnected::TPtr& ev) {
        YDB_LOG_TRACE("TS3StreamReadActor Handle connected FileQueue",
            {"#_this->SelfId", this->SelfId()},
            {"txId", TxId},
            {"#_ev->Get()->NodeId", ev->Get()->NodeId});
        FileQueueEvents.HandleNodeConnected(ev->Get()->NodeId);
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        YDB_LOG_TRACE("TS3StreamReadActor Handle undelivered FileQueue",
            {"#_this->SelfId", this->SelfId()},
            {"txId", TxId});
        if (FileQueueEvents.HandleUndelivered(ev) != NYql::NDq::TRetryEventsQueue::ESessionState::SessionClosed) {
            return;
        }
        FileQueueEvents.Unsubscribe();
        if (!(IsFileQueueEmpty && IsConfirmedFileQueueFinish && !IsWaitingFileQueueResponse)) {
            TIssues issues{ TIssue{ TStringBuilder() << "FileQueue was lost" } };
            OnFatalError(std::move(issues), NYql::NDqProto::StatusIds::UNAVAILABLE);
        }
    }

    void Handle(IDqComputeActorAsyncInput::TEvAsyncInputError::TPtr& ev) {
        Send(ev->Forward(ComputeActorId));
    }

    bool LastFileWasProcessed() const {
        return Blocks.empty() && (ListedFiles == CompletedFiles) && IsFileQueueEmpty;
    }

    void StopLoadsIfEnough(ui64 consumedRows) {
        if (!RowsRemained) {
            return;
        }

        *RowsRemained = SubtractSaturating(*RowsRemained, consumedRows);
        if (*RowsRemained == 0) {
            YDB_LOG_TRACE("TS3StreamReadActor StopLoadsIfEnough(consumedRows sends poison",
                {"#_this->SelfId", this->SelfId()},
                {"txId", TxId},
                {"consumedRows", consumedRows});
            for (const auto& [actorId, stats] : CoroActors) {
                Send(actorId, new TEvents::TEvPoison());
            }
        }
    }

    bool ConsumedEnoughRows() const noexcept {
        return RowsRemained && *RowsRemained == 0;
    }

    void SendError(std::unique_ptr<IDqComputeActorAsyncInput::TEvAsyncInputError> ev) final {
        Send(ComputeActorId, ev.release());
    }

    // Should be called with bound MKQL alloc
    void ClearMkqlData() {
        ContainerCache.Clear();
        ArrowTupleContainerCache.Clear();
        ArrowRowContainerCache.Clear();
    }

    const TS3ReadActorFactoryConfig ReadActorFactoryCfg;
    const IHTTPGateway::TPtr Gateway;
    const THolderFactory& HolderFactory;
    const std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;
    TPlainContainerCache ContainerCache;
    TPlainContainerCache ArrowTupleContainerCache;
    TPlainContainerCache ArrowRowContainerCache;

    TDqAsyncStats IngressStats;
    const TTxId TxId;
    const TActorId ComputeActorId;
    const IHTTPGateway::TRetryPolicy::TPtr RetryPolicy;

    const TString Url;
    const TS3Credentials Credentials;
    const TString Pattern;
    const ES3PatternVariant PatternVariant;
    TPathList Paths;
    const bool AddPathIndex;
    size_t ListedFiles = 0;
    size_t CompletedFiles = 0;
    std::optional<ui64> RowsRemained;
    const TReadSpec::TPtr ReadSpec;
    std::deque<TReadyBlock> Blocks;
    TDuration CpuTime;
    mutable TInstant LastMemoryReport = TInstant::Now();
    TSourceContext::TPtr SourceContext;
    ::NMonitoring::TDynamicCounters::TCounterPtr QueueDataSize;
    ::NMonitoring::TDynamicCounters::TCounterPtr QueueDataLimit;
    ::NMonitoring::TDynamicCounters::TCounterPtr QueueBlockCount;
    ::NMonitoring::TDynamicCounters::TCounterPtr DownloadCount;
    ::NMonitoring::TDynamicCounters::TCounterPtr DownloadPaused;
    ::NMonitoring::TDynamicCounters::TCounterPtr DeferredQueueSize;
    ::NMonitoring::TDynamicCounters::TCounterPtr TaskDownloadCount;
    ::NMonitoring::TDynamicCounters::TCounterPtr TaskDownloadPaused;
    ::NMonitoring::TDynamicCounters::TCounterPtr TaskChunkDownloadCount;
    ::NMonitoring::TDynamicCounters::TCounterPtr TaskQueueDataSize;
    ::NMonitoring::TDynamicCounters::TCounterPtr TaskQueueDataLimit;
    ::NMonitoring::TDynamicCounters::TCounterPtr HttpInflightSize;
    ::NMonitoring::TDynamicCounters::TCounterPtr HttpInflightLimit;
    ::NMonitoring::TDynamicCounters::TCounterPtr HttpDataRps;
    ::NMonitoring::TDynamicCounters::TCounterPtr RawInflightSize;
    ::NMonitoring::THistogramPtr DecodedChunkSizeHist;
    ::NMonitoring::TDynamicCounterPtr Counters;
    ::NMonitoring::TDynamicCounterPtr TaskCounters;
    const ::NMonitoring::TDynamicCounterPtr CpuCounters;
    ui64 DownloadSize = 0;
    std::map<TActorId, std::shared_ptr<const IS3ActorStats>> CoroActors;
    TActorId FileQueueActor;
    const ui64 FileSizeLimit;
    const ui64 ReadLimit;
    bool Bootstrapped = false;
    IMemoryQuotaManager::TPtr MemoryQuotaManager;
    bool UseRuntimeListing;
    ui64 FileQueueBatchSizeLimit;
    ui64 FileQueueBatchObjectCountLimit;
    ui64 FileQueueConsumersCountDelta;
    const bool AsyncDecoding;
    const bool AsyncDecompressing;
    const bool AllowLocalFiles;
    const IDqSchedulableWorkFactoryPtr WorkFactory;
    bool IsCurrentBatchEmpty = false;
    bool IsFileQueueEmpty = false;
    bool IsWaitingFileQueueResponse = false;
    bool IsConfirmedFileQueueFinish = false;
    TRetryEventsQueue FileQueueEvents;
    TDeque<TVector<NS3::FileQueue::TObjectPath>> PathBatchQueue;
};

using namespace NKikimr::NMiniKQL;

// the same func exists in clickhouse client udf :(
NDB::DataTypePtr PgMetaToClickHouse(const TPgType* type) {
    auto typeId = type->GetTypeId();
    TTypeInfoHelper typeInfoHelper;
    auto* pgDescription = typeInfoHelper.FindPgTypeDescription(typeId);
    Y_ENSURE(pgDescription);
    const auto typeName = pgDescription->Name;
    using NUdf::TStringRef;
    if (typeName == TStringRef("bool")) {
        return std::make_shared<NDB::DataTypeUInt8>();
    }

    if (typeName == TStringRef("int4")) {
        return std::make_shared<NDB::DataTypeInt32>();
    }

    if (typeName == TStringRef("int8")) {
        return std::make_shared<NDB::DataTypeInt64>();
    }

    if (typeName == TStringRef("float4")) {
        return std::make_shared<NDB::DataTypeFloat32>();
    }

    if (typeName == TStringRef("float8")) {
        return std::make_shared<NDB::DataTypeFloat64>();
    }
    return std::make_shared<NDB::DataTypeString>();
}

NDB::DataTypePtr PgMetaToNullableClickHouse(const TPgType* type) {
    return makeNullable(PgMetaToClickHouse(type));
}

NDB::DataTypePtr MetaToClickHouse(const TType* type, NSerialization::TSerializationInterval::EUnit unit) {
    switch (type->GetKind()) {
        case TType::EKind::EmptyList:
            return std::make_shared<NDB::DataTypeArray>(std::make_shared<NDB::DataTypeNothing>());
        case TType::EKind::Optional:
            return makeNullable(MetaToClickHouse(static_cast<const TOptionalType*>(type)->GetItemType(), unit));
        case TType::EKind::List:
            return std::make_shared<NDB::DataTypeArray>(MetaToClickHouse(static_cast<const TListType*>(type)->GetItemType(), unit));
        case TType::EKind::Tuple: {
            const auto tupleType = static_cast<const TTupleType*>(type);
            NDB::DataTypes elems;
            elems.reserve(tupleType->GetElementsCount());
            for (auto i = 0U; i < tupleType->GetElementsCount(); ++i) {
                elems.emplace_back(MetaToClickHouse(tupleType->GetElementType(i), unit));
            }
            return std::make_shared<NDB::DataTypeTuple>(elems);
        }
        case TType::EKind::Pg:
            return PgMetaToNullableClickHouse(AS_TYPE(TPgType, type));
        case TType::EKind::Data: {
            const auto dataType = static_cast<const TDataType*>(type);
            switch (const auto slot = *dataType->GetDataSlot()) {
                case NUdf::EDataSlot::Int8:
                    return std::make_shared<NDB::DataTypeInt8>();
                case NUdf::EDataSlot::Bool:
                case NUdf::EDataSlot::Uint8:
                    return std::make_shared<NDB::DataTypeUInt8>();
                case NUdf::EDataSlot::Int16:
                    return std::make_shared<NDB::DataTypeInt16>();
                case NUdf::EDataSlot::Uint16:
                    return std::make_shared<NDB::DataTypeUInt16>();
                case NUdf::EDataSlot::Int32:
                    return std::make_shared<NDB::DataTypeInt32>();
                case NUdf::EDataSlot::Uint32:
                    return std::make_shared<NDB::DataTypeUInt32>();
                case NUdf::EDataSlot::Int64:
                    return std::make_shared<NDB::DataTypeInt64>();
                case NUdf::EDataSlot::Uint64:
                    return std::make_shared<NDB::DataTypeUInt64>();
                case NUdf::EDataSlot::Float:
                    return std::make_shared<NDB::DataTypeFloat32>();
                case NUdf::EDataSlot::Double:
                    return std::make_shared<NDB::DataTypeFloat64>();
                case NUdf::EDataSlot::String:
                case NUdf::EDataSlot::Utf8:
                case NUdf::EDataSlot::Json:
                    return std::make_shared<NDB::DataTypeString>();
                case NUdf::EDataSlot::Date:
                case NUdf::EDataSlot::TzDate:
                    return std::make_shared<NDB::DataTypeDate>();
                case NUdf::EDataSlot::Datetime:
                case NUdf::EDataSlot::TzDatetime:
                    return std::make_shared<NDB::DataTypeDateTime>("UTC");
                case NUdf::EDataSlot::Timestamp:
                case NUdf::EDataSlot::TzTimestamp:
                    return std::make_shared<NDB::DataTypeDateTime64>(6, "UTC");
                case NUdf::EDataSlot::Uuid:
                    return std::make_shared<NDB::DataTypeUUID>();
                case NUdf::EDataSlot::Interval:
                    return NSerialization::GetInterval(unit);
                case NUdf::EDataSlot::Decimal: {
                    const auto decimalType = static_cast<const TDataDecimalType*>(type);
                    auto [precision, scale] = decimalType->GetParams();
                    return std::make_shared<const NDB::DataTypeDecimal<NDB::Decimal128>>(precision, scale);
                }
                default:
                    ythrow TCodeLineException(NYql::NDqProto::StatusIds::INTERNAL_ERROR)
                        << "Unsupported data slot in MetaToClickHouse: " << slot;
            }
        }
        default:
            ythrow TCodeLineException(NYql::NDqProto::StatusIds::INTERNAL_ERROR)
                << "Unsupported type kind in MetaToClickHouse: " << type->GetKindAsStr();
    }
    return nullptr;
}

NDB::FormatSettings::DateTimeFormat ToDateTimeFormat(const TString& formatName) {
    static TMap<TString, NDB::FormatSettings::DateTimeFormat> formats{ { "POSIX", NDB::FormatSettings::DateTimeFormat::POSIX },
        { "ISO", NDB::FormatSettings::DateTimeFormat::ISO } };
    if (auto it = formats.find(formatName); it != formats.end()) {
        return it->second;
    }
    return NDB::FormatSettings::DateTimeFormat::Unspecified;
}

NDB::FormatSettings::TimestampFormat ToTimestampFormat(const TString& formatName) {
    static TMap<TString, NDB::FormatSettings::TimestampFormat> formats{ { "POSIX", NDB::FormatSettings::TimestampFormat::POSIX },
        { "ISO", NDB::FormatSettings::TimestampFormat::ISO },
        { "UNIX_TIME_MILLISECONDS", NDB::FormatSettings::TimestampFormat::UnixTimeMilliseconds },
        { "UNIX_TIME_SECONDS", NDB::FormatSettings::TimestampFormat::UnixTimeSeconds },
        { "UNIX_TIME_MICROSECONDS", NDB::FormatSettings::TimestampFormat::UnixTimeMicroSeconds } };
    if (auto it = formats.find(formatName); it != formats.end()) {
        return it->second;
    }
    return NDB::FormatSettings::TimestampFormat::Unspecified;
}

}   // anonymous namespace

std::pair<NYql::NDq::IDqComputeActorAsyncInput*, IActor*> CreateS3ReadActor(const TTypeEnvironment& typeEnv, const THolderFactory& holderFactory,
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc, IHTTPGateway::TPtr gateway, NS3::TSource&& params, ui64 inputIndex,
    TCollectStatsLevel statsLevel, const TTxId& txId, const THashMap<TString, TString>& secureParams,
    const THashMap<TString, TString>& taskParams, const TVector<TString>& readRanges, const TActorId& computeActorId,
    IStructuredTokenCredentialsFactory::TPtr credentialsFactory, const IHTTPGateway::TRetryPolicy::TPtr& retryPolicy,
    const TS3ReadActorFactoryConfig& cfg, ::NMonitoring::TDynamicCounterPtr counters, ::NMonitoring::TDynamicCounterPtr taskCounters,
    IMemoryQuotaManager::TPtr memoryQuotaManager, bool allowLocalFiles, IDqSchedulableWorkFactoryPtr workFactory,
    ::NMonitoring::TDynamicCounterPtr cpuCounters)
{
    const IFunctionRegistry& functionRegistry = *holderFactory.GetFunctionRegistry();

    TPathList paths;
    ReadPathsList(taskParams, readRanges, paths);

    const auto token = secureParams.Value(params.GetToken(), TString{});
    const TS3Credentials credentials(credentialsFactory, token);

    const auto& settings = params.GetSettings();
    TString pathPattern = "*";
    ES3PatternVariant pathPatternVariant = ES3PatternVariant::FilePattern;
    const bool hasDirectories = std::find_if(paths.begin(), paths.end(), [](const TPath& a) {
        return a.IsDirectory;
    }) != paths.end();
    if (hasDirectories) {
        auto pathPatternValue = settings.find("pathpattern");
        if (pathPatternValue == settings.cend()) {
            ythrow TCodeLineException(NYql::NDqProto::StatusIds::INTERNAL_ERROR) << "'pathpattern' must be configured for directory listing";
        }
        pathPattern = pathPatternValue->second;

        auto pathPatternVariantValue = settings.find("pathpatternvariant");
        if (pathPatternVariantValue == settings.cend()) {
            ythrow TCodeLineException(NYql::NDqProto::StatusIds::INTERNAL_ERROR)
                << "'pathpatternvariant' must be configured for directory listing";
        }
        if (!TryFromString(pathPatternVariantValue->second, pathPatternVariant)) {
            ythrow TCodeLineException(NYql::NDqProto::StatusIds::INTERNAL_ERROR)
                << "Unknown 'pathpatternvariant': " << pathPatternVariantValue->second;
        }
    }
    ui64 fileSizeLimit = cfg.FileSizeLimit;
    if (params.HasFormat()) {
        if (auto it = cfg.FormatSizeLimits.find(params.GetFormat()); it != cfg.FormatSizeLimits.end()) {
            fileSizeLimit = it->second;
        }
    }

    bool addPathIndex = false;
    if (auto it = settings.find("addPathIndex"); it != settings.cend()) {
        addPathIndex = FromString<bool>(it->second);
    }

    NYql::NSerialization::TSerializationInterval::EUnit intervalUnit = NYql::NSerialization::TSerializationInterval::EUnit::MICROSECONDS;
    if (auto it = settings.find("data.interval.unit"); it != settings.cend()) {
        intervalUnit = NYql::NSerialization::TSerializationInterval::ToUnit(it->second);
    }

    std::optional<ui64> rowsLimitHint;
    if (params.GetRowsLimitHint() != 0) {
        rowsLimitHint = params.GetRowsLimitHint();
    }

    TActorId fileQueueActor;
    if (auto it = settings.find("fileQueueActor"); it != settings.cend()) {
        NActorsProto::TActorId protoId;
        TMemoryInput inputStream(it->second);
        ParseFromTextFormat(inputStream, protoId);
        fileQueueActor = ActorIdFromProto(protoId);
    }

    ui64 fileQueueBatchSizeLimit = 0;
    if (auto it = settings.find("fileQueueBatchSizeLimit"); it != settings.cend()) {
        fileQueueBatchSizeLimit = FromString<ui64>(it->second);
    }

    ui64 fileQueueBatchObjectCountLimit = 0;
    if (auto it = settings.find("fileQueueBatchObjectCountLimit"); it != settings.cend()) {
        fileQueueBatchObjectCountLimit = FromString<ui64>(it->second);
    }

    ui64 fileQueueConsumersCountDelta = 0;
    if (readRanges.size() > 1) {
        fileQueueConsumersCountDelta = readRanges.size() - 1;
    }

    if (params.HasFormat() && params.HasRowType()) {
        const auto pb = std::make_unique<TProgramBuilder>(typeEnv, functionRegistry);
        const TStringBuf outputTypeYson(params.GetRowType());
        TStringStream error;
        const auto outputItemType = NCommon::ParseTypeFromYson(outputTypeYson, *pb, error);
        YQL_ENSURE(outputItemType, "Failed to parse output type: " << outputTypeYson << ", reason: " << error.Str());
        YQL_ENSURE(outputItemType->IsStruct(), "Row type is not struct");
        const auto structType = static_cast<TStructType*>(outputItemType);

        const auto readSpec = std::make_shared<TReadSpec>();
        readSpec->Arrow = params.GetFormat() == "parquet";
        readSpec->ParallelRowGroupCount = params.GetParallelRowGroupCount();
        readSpec->RowGroupReordering = params.GetRowGroupReordering();
        readSpec->ParallelDownloadCount = params.GetParallelDownloadCount();
        readSpec->Predicate = params.GetPredicate();

        if (rowsLimitHint && *rowsLimitHint <= 1000) {
            readSpec->ParallelRowGroupCount = 1;
            readSpec->ParallelDownloadCount = 1;
        }
        if (readSpec->Arrow) {
            fileSizeLimit = cfg.BlockFileSizeLimit;
            arrow::SchemaBuilder builder;
            auto extraStructType = static_cast<TStructType*>(pb->NewStructType(
                structType, BlockLengthColumnName, pb->NewBlockType(pb->NewDataType(NUdf::EDataSlot::Uint64), TBlockType::EShape::Scalar)));

            for (ui32 i = 0U; i < extraStructType->GetMembersCount(); ++i) {
                TStringBuf memberName = extraStructType->GetMemberName(i);
                if (memberName == BlockLengthColumnName) {
                    readSpec->BlockLengthPosition = i;
                    continue;
                }

                auto memberType = extraStructType->GetMemberType(i);
                std::shared_ptr<arrow::DataType> dataType;

                YQL_ENSURE(ConvertArrowType(memberType, dataType), "Unsupported arrow type");
                THROW_ARROW_NOT_OK(NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                    builder.AddField(std::make_shared<arrow::Field>(std::string(memberName), dataType, memberType->IsOptional())));
                readSpec->ColumnReorder.push_back(i);
                readSpec->RowSpec.emplace(memberName, memberType);
            }

            auto res = builder.Finish();
            THROW_ARROW_NOT_OK(NYql::NDqProto::StatusIds::INTERNAL_ERROR, res.status());
            readSpec->ArrowSchema = std::move(res).ValueOrDie();
        } else {
            readSpec->CHColumns.resize(structType->GetMembersCount());
            for (ui32 i = 0U; i < structType->GetMembersCount(); ++i) {
                auto& column = readSpec->CHColumns[i];
                column.type = MetaToClickHouse(structType->GetMemberType(i), intervalUnit);
                column.name = structType->GetMemberName(i);
            }
        }

        const TString format = params.GetFormat();
        // csv format (no file header) is handled by csv_with_names parser with a virtual header from SCHEMA.
        readSpec->Format = (format == "csv") ? "csv_with_names" : format;

        if (readSpec->Format == "csv_with_names") {
            readSpec->Settings.csv.empty_as_default = true;
        }

        if (const auto it = settings.find("compression"); settings.cend() != it) {
            readSpec->Compression = it->second;
        }

        if (const auto it = settings.find("csvdelimiter"); settings.cend() != it && !it->second.empty()) {
            readSpec->Settings.csv.delimiter = it->second[0];
        }

        if (format == "csv") {
            const auto& columnNames = params.GetUserSchemaColumns();
            readSpec->Settings.csv.file_column_names.assign(columnNames.begin(), columnNames.end());
        }

        if (const auto it = settings.find("data.datetime.formatname"); settings.cend() != it) {
            readSpec->Settings.date_time_format_name = ToDateTimeFormat(it->second);
        }

        if (const auto it = settings.find("data.datetime.format"); settings.cend() != it) {
            readSpec->Settings.date_time_format = it->second;
        }

        if (const auto it = settings.find("data.timestamp.formatname"); settings.cend() != it) {
            readSpec->Settings.timestamp_format_name = ToTimestampFormat(it->second);
        }

        if (const auto it = settings.find("data.timestamp.format"); settings.cend() != it) {
            readSpec->Settings.timestamp_format = it->second;
        }

        if (const auto it = settings.find("data.date.format"); settings.cend() != it) {
            readSpec->Settings.date_format = it->second;
        }

        if (readSpec->Settings.date_time_format_name == NDB::FormatSettings::DateTimeFormat::Unspecified &&
            readSpec->Settings.date_time_format.empty()) {
            readSpec->Settings.date_time_format_name = NDB::FormatSettings::DateTimeFormat::POSIX;
        }

        if (readSpec->Settings.timestamp_format_name == NDB::FormatSettings::TimestampFormat::Unspecified &&
            readSpec->Settings.timestamp_format.empty()) {
            readSpec->Settings.timestamp_format_name = NDB::FormatSettings::TimestampFormat::POSIX;
        }

#define SUPPORTED_FLAGS(xx) xx(skip_unknown_fields, true) xx(import_nested_json, true) xx(with_names_use_header, true) xx(null_as_default, true)

#define SET_FLAG(flag, def)                                          \
    if (const auto it = settings.find(#flag); settings.cend() != it) \
        readSpec->Settings.flag = FromString<bool>(it->second);      \
    else                                                             \
        readSpec->Settings.flag = def;

        SUPPORTED_FLAGS(SET_FLAG)

#undef SET_FLAG
#undef SUPPORTED_FLAGS

        // format=csv (no header row): SCHEMA supplies names via file_column_names. If with_names_use_header
        // stays true, CSVRowInputFormat reads the first data line as header; values like "aa" are then
        // treated as column names and NOT NULL columns from SCHEMA are reported missing.
        if (format == "csv" && !readSpec->Settings.csv.file_column_names.empty()) {
            readSpec->Settings.with_names_use_header = false;
        }

        ui64 sizeLimit = std::numeric_limits<ui64>::max();
        if (const auto it = settings.find("sizeLimit"); settings.cend() != it) {
            sizeLimit = FromString<ui64>(it->second);
        }

        const auto actor = new TS3StreamReadActor(inputIndex, statsLevel, txId, std::move(gateway), holderFactory, std::move(alloc),
            params.GetUrl(), credentials, pathPattern, pathPatternVariant, std::move(paths), addPathIndex, readSpec, computeActorId, retryPolicy,
            cfg, counters, taskCounters, fileSizeLimit, sizeLimit, rowsLimitHint, memoryQuotaManager, params.GetUseRuntimeListing(),
            fileQueueActor, fileQueueBatchSizeLimit, fileQueueBatchObjectCountLimit, fileQueueConsumersCountDelta, params.GetAsyncDecoding(),
            params.GetAsyncDecompressing(), allowLocalFiles, std::move(workFactory), std::move(cpuCounters));

        return { actor, actor };
    }

    ui64 sizeLimit = std::numeric_limits<ui64>::max();
    if (const auto it = settings.find("sizeLimit"); settings.cend() != it) {
        sizeLimit = FromString<ui64>(it->second);
    }

    return CreateRawReadActor(inputIndex, statsLevel, txId, std::move(gateway), holderFactory, std::move(alloc), params.GetUrl(), credentials,
        pathPattern, pathPatternVariant, std::move(paths), addPathIndex, computeActorId, sizeLimit, retryPolicy, cfg, counters, taskCounters,
        fileSizeLimit, rowsLimitHint, params.GetUseRuntimeListing(), fileQueueActor, fileQueueBatchSizeLimit, fileQueueBatchObjectCountLimit,
        fileQueueConsumersCountDelta, allowLocalFiles);
}

}   // namespace NYql::NDq
