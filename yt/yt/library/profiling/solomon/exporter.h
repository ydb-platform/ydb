#pragma once

#include "config.h"
#include "public.h"
#include "registry.h"
#include "remote.h"

#include <yt/yt/core/actions/public.h>

#include <yt/yt/core/concurrency/async_rw_lock.h>
#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/http/public.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/ytree/ypath_detail.h>

#include <yt/yt/library/profiling/producer.h>
#include <yt/yt/library/profiling/sensor.h>

#include <library/cpp/monlib/encode/format.h>

namespace NYT::NProfiling {

////////////////////////////////////////////////////////////////////////////////

//! Arguments of a Solomon fetch, see #ParseSolomonFetchArgs.
struct TSolomonFetchArgs
{
    //! Set together; if unset, the last collected step is read.
    std::optional<TInstant> Now;
    std::optional<TDuration> Period;

    std::optional<TDuration> Grid;

    //! Enables Solomon-specific conversions, e.g. of counters to rates.
    bool IsSolomonPull = true;
};

//! Parses the "now" and "period" query parameters and the "X-Solomon-GridSec" header.
TSolomonFetchArgs ParseSolomonFetchArgs(TStringBuf rawQuery, std::optional<TStringBuf> gridHeader);

////////////////////////////////////////////////////////////////////////////////

class TSolomonExporter
    : public TRefCounted
{
public:
    explicit TSolomonExporter(
        TSolomonExporterConfigPtr config,
        TSolomonRegistryPtr registry = nullptr);

    void Register(TStringBuf prefix, const NYT::NHttp::IServerPtr& server);
    void Register(TStringBuf prefix, const NYT::NHttp::IRequestPathMatcherPtr& handlers);

    //! Attempts to read registered sensors in JSON format.
    //! Returns null if exporter is not ready.
    std::optional<std::string> ReadJson(const TReadOptions& options = {}, std::optional<std::string> shard = {});

    std::optional<std::string> ReadSpack(const TReadOptions& options = {}, std::optional<std::string> shard = {});

    bool ReadSensors(
        ::NMonitoring::IMetricEncoderPtr encoder,
        const TReadOptions& options,
        std::optional<std::string> shard);

    //! Reads sensors as the HTTP shard handler does, for serving Solomon fetches from another HTTP server.
    //! Unlike #ReadSensors, does not begin or end the stream, so the caller can add its own metrics.
    //! May wait for read_delay until the requested steps are collected; throws if they are not.
    void ReadSensorsForFetch(
        const TSolomonFetchArgs& args,
        ::NMonitoring::IMetricConsumer* consumer,
        const std::optional<std::string>& shard = {});

    void AttachRemoteProcess(TCallback<TFuture<TSharedRef>()> dumpSensors);

    TSharedRef DumpSensors();
    TSharedRef DumpSensors(TTagSet customTagSet);

    // There must be at most 1 running exporter per registry.
    void Start();
    void Stop();

    void Reconfigure(const TSolomonExporterDynamicConfigPtr& dynamicConfig);
    void DoReconfigure(TSolomonExporterDynamicConfigPtr dynamicConfig);

    NYTree::IYPathServicePtr GetSensorService();

    const TSolomonRegistryPtr& GetRegistry() const;

private:
    const TSolomonExporterConfigPtr Config_;
    const TSolomonRegistryPtr Registry_;
    const NConcurrency::TActionQueuePtr ControlQueue_;
    const NConcurrency::IThreadPoolPtr OffloadThreadPool_;
    const NConcurrency::IThreadPoolPtr EncodingOffloadThreadPool_;

    TSolomonExporterMetricsAllowDenyRules MetricsAllowDenyRules_;
    TFuture<void> CollectorFuture_;
    std::atomic<bool> Stopped_ = false;

    NConcurrency::TAsyncReaderWriterLock Lock_;
    std::vector<std::pair<i64, TInstant>> Window_;

    TInstant StartTime_ = TInstant::Now();

    TSpinLock StatusLock_;
    std::optional<TInstant> LastFetch_;
    THashMap<std::string, std::optional<TInstant>> LastShardFetch_;

    struct TCacheKey
    {
        std::optional<std::string> Shard;
        ::NMonitoring::EFormat Format;
        ::NMonitoring::ECompression Compression;

        TInstant Now;
        TDuration Period;
        std::optional<TDuration> Grid;

        bool operator==(const TCacheKey& other) const = default;

        operator size_t () const;
    };

    TSpinLock CacheLock_;
    THashMap<TCacheKey, TFuture<TSharedRef>> ResponseCache_;

    TEventTimer CollectionStartDelay_;
    TCounter WindowErrors_;
    TCounter ReadDelays_;
    TCounter ResponseCacheHit_, ResponseCacheMiss_;

    struct TRemoteProcess final
    {
        TRemoteProcess(TCallback<TFuture<TSharedRef>()> dumpSensors, TSolomonRegistry* registry)
            : DumpSensors(dumpSensors)
            , Registry(registry)
        { }

        TCallback<TFuture<TSharedRef>()> DumpSensors;
        TRemoteRegistry Registry;
    };

    using TRemoteProcessPtr = TIntrusivePtr<TRemoteProcess>;

    TSpinLock RemoteProcessLock_;
    THashSet<TRemoteProcessPtr> RemoteProcessList_;

    void DoCollect();
    void TransferSensors();

    void HandleIndex(TStringBuf prefix, const NHttp::IRequestPtr& req, const NHttp::IResponseWriterPtr& rsp);
    void HandleStatus(const NHttp::IRequestPtr& req, const NHttp::IResponseWriterPtr& rsp);

    void HandleDebugSensors(const NHttp::IRequestPtr& req, const NHttp::IResponseWriterPtr& rsp);
    void HandleDebugTags(const NHttp::IRequestPtr& req, const NHttp::IResponseWriterPtr& rsp);

    void HandleShard(
        const std::optional<std::string>& name,
        const NHttp::IRequestPtr& req,
        const NHttp::IResponseWriterPtr& rsp);

    void DoHandleShard(
        const std::optional<std::string>& name,
        const NHttp::IRequestPtr& req,
        const NHttp::IResponseWriterPtr& rsp);

    void ValidateFetchArgs(const TSolomonFetchArgs& args, TDuration gridStep);

    //! Requires #Lock_ to be held by #guard, which is reacquired while waiting for the requested steps.
    void DoReadSensorsForFetch(
        const TSolomonFetchArgs& args,
        TDuration gridStep,
        const std::optional<std::string>& shard,
        ::NMonitoring::IMetricConsumer* consumer,
        TIntrusivePtr<NConcurrency::TAsyncLockReaderGuard>* guard,
        const NLogging::TLogger& Logger);

    void ValidatePeriodAndGrid(std::optional<TDuration> period, std::optional<TDuration> readGridStep, TDuration gridStep);

    TErrorOr<TReadWindow> SelectReadWindow(TInstant now, TDuration period, std::optional<TDuration> readGridStep, TDuration gridStep);

    void CleanResponseCache();

    bool FilterDefaultGrid(TStringBuf sensorName);

    static void ValidateSummaryPolicy(ESummaryPolicy policy);

    // For locking.
    friend class TSensorService;
};

DEFINE_REFCOUNTED_TYPE(TSolomonExporter)
YT_DEFINE_TYPEID(TSolomonExporter)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NProfiling
