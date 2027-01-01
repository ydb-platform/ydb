#pragma once

#include <yt/yql/providers/yt/codec/yt_codec.h>
#include <yql/essentials/minikql/mkql_stats_registry.h>
#include <yql/essentials/public/udf/udf_value_builder.h>

#include <yt/cpp/mapreduce/interface/raw_io_interface/io.h>
#include <yt/cpp/mapreduce/common/helpers.h>
#include <yt/cpp/mapreduce/interface/client.h>
#include <yt/cpp/mapreduce/interface/serialize.h>
#include <yt/cpp/mapreduce/interface/config.h>
#include <yt/cpp/mapreduce/interface/common.h>

#include <yt/yt/library/auth/auth.h>
#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/rpc_proxy/client_impl.h>
#include <yt/yt/client/api/rpc_proxy/config.h>
#include <yt/yt/client/api/rpc_proxy/connection.h>
#include <yt/yt/client/api/rpc_proxy/row_stream.h>

#include <yt/yt/core/actions/callback.h>
#include <yt/yt/core/actions/cancelable_context.h>

#include <yt/yt/core/misc/backoff_strategy.h>

#include <arrow/memory_pool.h>

#include <atomic>
#include <mutex>
#include <memory>
#include <optional>

#include <util/generic/maybe.h>
#include <util/generic/string.h>

namespace NYql::NDqs {

extern NKikimr::NMiniKQL::TStatKey RPCReaderAwaitingStallTime;

class TPayloadRPCReader : public NYT::TRawTableReader {
public:
    TPayloadRPCReader(NYT::TSharedRef&& payload) : Payload_(std::move(payload)), PayloadStream_(Payload_.Begin(), Payload_.Size()) {}

    bool Retry(const TMaybe<ui32>&, const TMaybe<ui64>&, const std::exception_ptr&) override {
        return false;
    }

    void ResetRetries() override {

    }

    bool HasRangeIndices() const override {
        return true;
    };

    size_t DoRead(void* buf, size_t len) override {
        if (!PayloadStream_.Exhausted()) {
            return PayloadStream_.Read(buf, len);
        }
        return 0;
    };

    virtual ~TPayloadRPCReader() override {
    }
private:
    NYT::TSharedRef Payload_;
    TMemoryInput PayloadStream_;
};

class TRpcAttempt
{
public:
    // Called after the last Read completes, before EOF or backoff.
    void Cancel();

private:
    friend class TRpcReaderContext;

    // Only the active stage accesses the handles. Stop cancels through the parent context.
    const NYT::TCancelableContextPtr Context_ = NYT::New<NYT::TCancelableContext>();
    NYT::NApi::NRpcProxy::TApiServiceProxy::TReqReadTablePtr Request_;
    NYT::TFuture<void> Invoke_;
    size_t InputIndex_ = 0;
    int AttemptNumber_ = 0;
    bool Terminal_ = false;

    NYT::TError WithStage(const NYT::TError& error, const char* stage) const;
    static NYT::TFuture<NYT::TSharedRef> ReadPayload(const std::shared_ptr<TRpcAttempt>& rpc, bool first);
};

enum class ERpcPhase {
    First,
    Processing,
    Finalizing,
};

struct TRpcInput
{
    NYT::TRichYPath Path;
    // Access under the reader queue mutex while running. After Stop only Cancel touches it.
    std::shared_ptr<TRpcAttempt> Attempt;
    ERpcPhase Phase = ERpcPhase::First;
    TString Format;
    int AttemptCount = 0;
    std::optional<NYT::TBackoffStrategy> BackoffStrategy;
};

struct TRpcBlock
{
    NYT::TSharedRef Payload;
    NYT::NApi::NRpcProxy::NProto::ERowsetFormat Format = NYT::NApi::NRpcProxy::NProto::RF_FORMAT;
};

class TRpcReaderSettings : public TNonCopyable
{
public:
    using TReadRequestPtr = NYT::NApi::NRpcProxy::TApiServiceProxy::TReqReadTablePtr;

    NYT::NApi::IConnectionPtr Connection;
    NYT::TIntrusivePtr<NYT::NApi::NRpcProxy::TClient> Client;
    const TMkqlIOSpecs* Specs = nullptr;
    arrow::MemoryPool* Pool = nullptr;
    const NUdf::IPgBuilder* PgBuilder = nullptr;

    TVector<size_t> OriginalIndexes;
    std::unordered_map<std::string, ui32> ColumnNameMapping;

    TRpcReaderSettings(NYT::NApi::NRpcProxy::TApiServiceProxy proxy,
        NYT::NApi::NRpcProxy::TConnectionConfigPtr config, bool isArrow, bool unordered,
        TDuration readTimeout, const NYT::TNode& samplingSpec);

    void RecordReadPayload(size_t bytes);
    void ReportReadStats(NKikimr::NMiniKQL::IStatsRegistry* stats);
    void SetColumns(const TVector<TString>& columnNames) {
        for (ui32 i = 0; i < columnNames.size(); ++i) {
            ColumnNameMapping[columnNames[i]] = i;
        }
    }

protected:
    const bool UseLocalJobProxy_;
    const TDuration ReadTimeout_;
    const TString SamplingConfig_;
    const NYT::NApi::NRpcProxy::TConnectionConfigPtr Config_;

    TReadRequestPtr CreateReadTableRequest(const NYT::TRichYPath& path, const TString& format) const;

private:
    const NYT::NApi::NRpcProxy::TApiServiceProxy Proxy_;
    const bool IsArrow_;
    const bool Unordered_;
    // Arrow input callbacks run concurrently; the stats registry is updated by the consumer.
    std::atomic<ui64> PayloadBytes_;
    std::atomic<ui64> PayloadBlocks_;
};

class TSettingsHolder : public TRpcReaderSettings
{
public:
    TVector<TReadRequestPtr> Requests;

    using TRpcReaderSettings::TRpcReaderSettings;

    void SetInputs(const TVector<std::pair<NYT::TRichYPath, NYT::TFormat>>& tables);
};

class TRpcReaderContext : public TRpcReaderSettings
{
public:
    TVector<TRpcInput> Inputs;

    using TRpcReaderSettings::TRpcReaderSettings;

    void SetInputs(const TVector<std::pair<NYT::TRichYPath, NYT::TFormat>>& tables);
    TReadRequestPtr CreateRequest(size_t idx) const;
    std::shared_ptr<TRpcAttempt> Start(size_t idx);
    NYT::TFuture<NYT::TSharedRef> Read(const std::shared_ptr<TRpcAttempt>& attempt);
    // Caller checks attempt identity, phase (replay or resume), and Stop separately.
    bool CanRetry(size_t idx, const NYT::TError& error) const;
    TDuration NextRetryDelay(size_t idx, const NYT::TError& error, double jitterSample);
    NYT::TFuture<void> Backoff(const std::shared_ptr<TRpcAttempt>& attempt, const NYT::TError& error);
    bool Stop(std::exception_ptr error = {}, const NYT::TClosure& onInvokeGateContention = {});
    // Call outside the reader queue mutex, after Stop.
    void Cancel();
    bool IsStopped() const;
    void CheckError() const;

private:
    std::mutex InvokeGate_;
    std::atomic<bool> Stopped_ = false;
    std::exception_ptr Error_;
    const NYT::TCancelableContextPtr Context_ = NYT::New<NYT::TCancelableContext>();
};

std::unique_ptr<TSettingsHolder> CreateInputStreams(bool isArrow, const TString& token, const TString& clusterUrl, ui64 timeout, bool unordered, const TVector<std::pair<NYT::TRichYPath, NYT::TFormat>>& tables, const NYT::TNode& samplingSpec);
NYT::TFuture<NYT::NConcurrency::IAsyncZeroCopyInputStreamPtr> CreateInputStream(NYT::NApi::NRpcProxy::TApiServiceProxy::TReqReadTablePtr request);
std::unique_ptr<TRpcReaderContext> CreateRetryingInputStreams(bool isArrow, const TString& token, const TString& clusterUrl, ui64 timeout, bool unordered, const TVector<std::pair<NYT::TRichYPath, NYT::TFormat>>& tables, const NYT::TNode& samplingSpec);
TRpcBlock ParseRpcBlock(const NYT::TSharedRef& block, bool arrow);

};
