#pragma once

#include "public.h"

#include <yt/yt/library/query/base/query_common.h>

#include <yt/yt/core/ypath/public.h>

#include <yt/yt/core/rpc/public.h>

#include <yt/yt/core/actions/future.h>

namespace NYT::NQueryClient {

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EJoinSubqueryMode,
    (Lookup)
    (PrefixScan)
    (FullScan)
    (PredicateGuidedScan)
);

EJoinSubqueryMode GetJoinSubqueryMode(const TJoinClause& joinClause, const NLogging::TLogger& Logger = {});

////////////////////////////////////////////////////////////////////////////////

using TGetPrefetchJoinDataSource = std::function<std::optional<TDataSource>()>;

using TExecutePlan = std::function<TFuture<TQueryStatistics>(
    TPlanFragment fragment,
    IUnversionedRowsetWriterPtr writer)>;

////////////////////////////////////////////////////////////////////////////////

struct IJoinRowsProducer
    : public virtual TRefCounted
{
    virtual ISchemafulUnversionedReaderPtr FetchJoinedRows(
        std::vector<TRow> joinKeys,
        TRowBufferPtr buffer) = 0;

    virtual std::vector<TFuture<TQueryStatistics>> GetStatisticsFutures() const = 0;
};

DEFINE_REFCOUNTED_TYPE(IJoinRowsProducer)

////////////////////////////////////////////////////////////////////////////////

struct IJoinProfiler
    : public virtual TRefCounted
{
    virtual IJoinRowsProducerPtr Profile() = 0;

    virtual std::vector<TFuture<TQueryStatistics>> GetStatisticsFutures() const = 0;
};

DEFINE_REFCOUNTED_TYPE(IJoinProfiler)

////////////////////////////////////////////////////////////////////////////////

IJoinProfilerPtr CreateJoinSubqueryProfiler(
    TConstJoinClausePtr joinClause,
    TExecutePlan executePlan,
    TGetPrefetchJoinDataSource getPrefetchJoinDataSource,
    IMemoryChunkProviderPtr memoryChunkProvider,
    bool useOrderByInJoinSubqueries,
    bool allowHeavyRangeInferenceInJoins,
    std::optional<i64> cacheSize,
    NLogging::TLogger logger);

////////////////////////////////////////////////////////////////////////////////

IJoinProfilerPtr CreateJoinRowsetProfiler(
    TSharedRange<TRow> rowset,
    int foreignKeyPrefix,
    int joinKeySize,
    NLogging::TLogger logger);

////////////////////////////////////////////////////////////////////////////////

class TJoinProfilerRegistry
    : public TRefCounted
{
public:
    TJoinProfilerRegistry(
        TExecutePlan executePlan,
        IMemoryChunkProviderPtr memoryChunkProvider,
        NLogging::TLogger logger);

    IJoinProfilerPtr GetJoinProfilerOrThrow(size_t index) const;
    void InsertJoinProfilerOrThrow(size_t index, IJoinProfilerPtr profiler);

    // TODO(dtorilov): Consider exposing a generic lookup-join API here.
    IJoinRowsProducerPtr CreateHierarchicalJoinRowsProducer(
        TConstHierarchicalJoinClausePtr hierarchicalJoinClause);

    TFuture<std::vector<TErrorOr<TQueryStatistics>>> GetStatistics() const;

private:
    THashMap<size_t, IJoinProfilerPtr> Profilers_;
    std::vector<IJoinRowsProducerPtr> CreatedProducers_;
    TExecutePlan ExecutePlan_;
    IMemoryChunkProviderPtr MemoryChunkProvider_;
    NLogging::TLogger Logger_;
};

DEFINE_REFCOUNTED_TYPE(TJoinProfilerRegistry)

////////////////////////////////////////////////////////////////////////////////

std::vector<TQueryStatistics> WaitForStatistics(
    TFuture<std::vector<TErrorOr<TQueryStatistics>>> statisticsFuture);

////////////////////////////////////////////////////////////////////////////////

TJoinProfilerRegistryPtr CreateNullJoinProfilerRegistry();

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueryClient
