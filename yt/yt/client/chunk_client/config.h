#pragma once

#include "public.h"

#include <yt/yt/client/misc/config.h>

#include <yt/yt/core/ytree/yson_struct.h>

namespace NYT::NChunkClient {

////////////////////////////////////////////////////////////////////////////////

struct TFetchChunkSpecConfig
    : public virtual NYTree::TYsonStruct
{
    int MaxChunksPerFetch;
    int MaxChunksPerLocateRequest;

    REGISTER_YSON_STRUCT(TFetchChunkSpecConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TFetchChunkSpecConfig)

////////////////////////////////////////////////////////////////////////////////

struct TFetcherConfig
    : public virtual NYTree::TYsonStruct
{
    TDuration NodeRpcTimeout;

    //! If node throttled fetch request, it becomes banned for this period of time.
    TDuration NodeBanDuration;

    //! Time to sleep before next fetching round if no requests were performed.
    TDuration BackoffTime;

    int MaxChunksPerNodeFetch;

    //! Timeout when waiting for all replicas to appear in the given node directory.
    TDuration NodeDirectorySynchronizationTimeout;

    REGISTER_YSON_STRUCT(TFetcherConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TFetcherConfig)

////////////////////////////////////////////////////////////////////////////////

struct TBlockReordererConfig
    : public virtual NYTree::TYsonStruct
{
    bool EnableBlockReordering;

    //! Instead of grouping blocks by column groups, shuffle them.
    //! Used only for testing purposes.
    bool ShuffleBlocks;

    REGISTER_YSON_STRUCT(TBlockReordererConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBlockReordererConfig)

////////////////////////////////////////////////////////////////////////////////

struct TChunkSliceFetcherConfig
    : public TFetcherConfig
{
    int MaxSlicesPerFetch;

    REGISTER_YSON_STRUCT(TChunkSliceFetcherConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TChunkSliceFetcherConfig)

////////////////////////////////////////////////////////////////////////////////

struct TEncodingWriterConfig
    : public virtual TWorkloadConfig
    , public virtual TBlockReordererConfig
{
    i64 EncodeWindowSize;
    double DefaultCompressionRatio;
    bool VerifyCompression;
    bool ComputeChecksum;
    int CompressionConcurrency;

    REGISTER_YSON_STRUCT(TEncodingWriterConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TEncodingWriterConfig)

////////////////////////////////////////////////////////////////////////////////

struct TRemoteReaderConfigBase
    : public virtual NYTree::TYsonStruct
{
    //! Factors to calculate peer load as linear combination of disk queue and net queue.
    double NetQueueSizeFactor;
    double DiskQueueSizeFactor;
    double CachedBlockCountFactor;
    double CachedBlockSizeFactor;

    //! Will locate new replicas from master
    //! if node was suspicious for at least the period (unless null).
    std::optional<TDuration> SuspiciousNodeGracePeriod;

    //! Will open and read with DirectIO (unless already opened w/o DirectIO or disabled via location config).
    bool UseDirectIO;

    REGISTER_YSON_STRUCT(TRemoteReaderConfigBase);

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

struct TReplicationReaderConfig
    : public virtual TRemoteReaderConfigBase
{
    //! Timeout for a block request.
    TDuration BlockRpcTimeout;

    //! Delay before sending a hedged block request. If null then hedging is disabled.
    //! NB: Hedging policy may be overridden via hedging manager.
    std::optional<TDuration> BlockRpcHedgingDelay;

    //! Same as above but for a LookupRows rpc.
    std::optional<TDuration> LookupRpcHedgingDelay;

    //! Whether to cancel the primary block request when backup one is sent.
    bool CancelPrimaryBlockRpcRequestOnHedging;

    //! Same as above but for a LookupRows rpc.
    bool CancelPrimaryLookupRpcRequestOnHedging;

    //! Timeout for a lookup request.
    TDuration LookupRpcTimeout;

    //! Timeout for a meta request.
    TDuration MetaRpcTimeout;

    //! Delay before sending for a hedged meta request. If null then hedging is disabled.
    //! NB: Hedging policy may be overridden via hedging manager.
    std::optional<TDuration> MetaRpcHedgingDelay;

    //! Timeout for a queue size probing request.
    TDuration ProbeRpcTimeout;

    //! Maximum number of peers to poll for queue length each round.
    int ProbePeerCount;

    //! Maximum number of attempts to fetch new seeds.
    int RetryCount;

    //! Fail read session immediately if master reports no seeds for chunk.
    bool FailOnNoSeeds;

    //! Time to wait before making another pass with same seeds.
    //! Increases exponentially with every pass, from MinPassBackoffTime to MaxPassBackoffTime.
    TDuration MinBackoffTime;
    TDuration MaxBackoffTime;
    double BackoffTimeMultiplier;

    //! Maximum number of passes with same seeds.
    int PassCount;

    //! Enable fetching blocks from peers suggested by seeds.
    bool FetchFromPeers;

    //! Enable fetching node descriptors from seeds.
    bool FetchNodeDescriptors;

    //! Timeout after which a node forgets about the peer.
    //! Only makes sense if the reader is equipped with peer descriptor.
    TDuration PeerExpirationTimeout;

    //! If |true| then fetched blocks are cached by the node.
    bool PopulateCache;

    //! If |true| then local data center replicas are unconditionally preferred to remote replicas.
    bool PreferLocalDataCenter;

    //! If |true| then local rack replicas are unconditionally preferred to remote replicas.
    bool PreferLocalRack;

    //! If |true| then local host replicas are unconditionally preferred to any other replicas.
    bool PreferLocalHost;

    //! If peer ban counter exceeds #MaxBanCount, peer is banned forever.
    int MaxBanCount;

    //! If |true|, then workload descriptors are annotated with the read session start time
    //! and are thus scheduled in FIFO order.
    bool EnableWorkloadFifoScheduling;

    //! Total retry timeout, helps when we are doing too many passes.
    TDuration RetryTimeout;

    //! Total session timeout (for ReadBlocks and GetMeta calls).
    TDuration SessionTimeout;

    //! Maximum number of passes within single retry for lookup request.
    int LookupRequestPassCount;

    //! Maximum number of retries for lookup request.
    int LookupRequestRetryCount;

    //! If |true| block cache will be accessed via asynchronous interface, if |false|
    //! synchronous interface will be used.
    bool UseAsyncBlockCache;

    //! If |true| replication reader will try to fetch blocks from local block cache.
    bool UseBlockCache;

    //! Is used to increase interval between Locates
    //! that are called for discarding seeds that are suspicious.
    TDuration ProlongedDiscardSeedsDelay;

    //! If |true| GetMeta() will be performed via provided ChunkMetaCache.
    //! If ChunkMetaCache is nullptr or partition tag is specified, this option has no effect.
    bool EnableChunkMetaCache;

    //! If |true| reader will retain a set of peers that will be banned for every session.
    bool BanPeersPermanently;

    //! If |true| network throttlers will be applied even in case of requests to local host.
    bool EnableLocalThrottling;

    //! For testing purposes.
    //! Unless null, reader will simulate failure of accessing chunk meta cache with such probability.
    std::optional<double> ChunkMetaCacheFailureProbability;

    //! For testing purposes.
    //! If true, reader will throw when node descriptor lookup fails for a replica node id.
    bool FailOnUnresolvedNodeId;

    //! Use chunk prober to reduce the number of probing requests.
    bool UseChunkProber;

    //! Use request batcher to reduce the number of get blocks requests.
    bool UseReadBlocksBatcher;

    std::optional<i64> BlockSetSubrequestThreshold;

    //! Each pair corresponds to a number of peers and a timeout which signify that probing will be stopped
    //! beforehand if this timeout is reached and this number of peers have responded.
    std::vector<std::pair<int, TDuration>> PartialPeerProbingTimeouts;

    //! If set, reported to data nodes via the io_fair_share_weight request field.
    //! Not reported when an attached job I/O meter has reporting disabled.
    std::optional<double> IoFairShareWeight;

    REGISTER_YSON_STRUCT(TReplicationReaderConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TReplicationReaderConfig)

////////////////////////////////////////////////////////////////////////////////

struct TBlockFetcherConfig
    : public virtual NYTree::TYsonStruct
{
    //! Prefetch window size (in bytes).
    i64 WindowSize;

    //! Maximum amount of data to be transferred via a single RPC request.
    i64 GroupSize;

    //! If |True| block fetcher will try to fetch block from local uncompressed block cache.
    bool UseUncompressedBlockCache;

    //! If |True| block fetcher will try to fetch multiple blocks using less data node requests.
    bool GroupOutOfOrderBlocks;

    REGISTER_YSON_STRUCT(TBlockFetcherConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBlockFetcherConfig)

////////////////////////////////////////////////////////////////////////////////

struct TErasureReaderConfig
    : public virtual TReplicationReaderConfig
    , public virtual TBlockFetcherConfig
{
    bool EnableAutoRepair;
    //! Retain failed and slow parts across attempts of an adaptive repair operation while they remain repairable.
    bool EnableSessionFailureHistory;
    double ReplicationReaderSpeedLimitPerSec;
    TDuration SlowReaderExpirationTimeout;
    TDuration ReplicationReaderTimeout;
    TDuration ReplicationReaderFailureTimeout;

    REGISTER_YSON_STRUCT(TErasureReaderConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TErasureReaderConfig)

////////////////////////////////////////////////////////////////////////////////

struct TMultiChunkReaderConfig
    : public virtual TErasureReaderConfig
    , public virtual TBlockFetcherConfig
    , public virtual TFetchChunkSpecConfig
    , public virtual TWorkloadConfig
{
    i64 MaxBufferSize;
    int MaxParallelReaders;

    REGISTER_YSON_STRUCT(TMultiChunkReaderConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMultiChunkReaderConfig)

////////////////////////////////////////////////////////////////////////////////

struct TReplicationWriterConfig
    : public virtual TWorkloadConfig
    , public virtual TBlockReordererConfig
{
    //! Maximum window size (in bytes).
    i64 SendWindowSize;

    //! Maximum group size (in bytes).
    i64 GroupSize;

    //! RPC requests timeout.
    /*!
     *  This timeout is especially useful for |PutBlocks| calls to ensure that
     *  uploading is not stalled.
     */
    TDuration NodeRpcTimeout;

    TDuration ProbePutBlocksTimeout;

    NRpc::TRetryingChannelConfigPtr NodeChannel;

    bool RetryOnTransportTimeout;

    //! Retries of transport timeouts for RPCs that are safe to replay; used if #RetryOnTransportTimeout is set.
    NRpc::TRetryingChannelConfigPtr TransportTimeoutNodeChannel;

    int UploadReplicationFactor;

    int MinUploadReplicationFactor;

    std::optional<int> DirectUploadNodeCount;

    bool PreferLocalHost;

    bool BanFailedNodes;

    //! Interval between consecutive pings to Data Nodes.
    TDuration NodePingPeriod;

    //! If |true| then written blocks are cached by the node.
    bool PopulateCache;

    //! If |true| then the chunk is fsynced to disk upon closing.
    bool SyncOnClose;

    //! Will write with DirectIO (unless disabled via location config).
    bool UseDirectIO;

    //! If |true| then the chunk is finished as soon as MinUploadReplicationFactor chunks are written.
    bool EnableEarlyFinish;

    TDuration AllocateWriteTargetsBackoffTime;

    int AllocateWriteTargetsRetryCount;

    std::optional<TDuration> TestingDelay;

    //! If |true| network throttlers will be applied even in case of requests to local host.
    bool EnableLocalThrottling;

    //! Enable write protocol with probe put blocks.
    //! Acquiring resources for putting blocks before invoking PutBlocks.
    bool UseProbePutBlocks;

    //! If |false| all replicas receive blocks directly via PutBlocks.
    bool UseSendBlocks;

    //! If |true| data node will preallocate disk space before writing.
    bool PreallocateDiskSpace;

    //! If set, reported to data nodes via the io_fair_share_weight request field.
    //! Not reported when an attached job I/O meter has reporting disabled.
    std::optional<double> IoFairShareWeight;

    int GetDirectUploadNodeCount();

    REGISTER_YSON_STRUCT(TReplicationWriterConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TReplicationWriterConfig)

////////////////////////////////////////////////////////////////////////////////

struct TErasureWriterConfig
    : public virtual TBlockReordererConfig
{
    i64 WriterWindowSize;
    i64 WriterGroupSize;

    // TODO(gritukan): Drop.
    std::optional<i64> ErasureStripeSize;
    i64 ErasureWindowSize;
    bool ErasureStoreOriginalBlockChecksums;

    i64 DesiredSegmentPartSize;

    bool EnableErasureTargetNodeReallocation;

    bool EnableStripedErasure;

    bool UseEffectiveErasureCodecs;

    REGISTER_YSON_STRUCT(TErasureWriterConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TErasureWriterConfig)

////////////////////////////////////////////////////////////////////////////////

struct TMultiChunkWriterConfig
    : public TReplicationWriterConfig
    , public TErasureWriterConfig
{
    i64 DesiredChunkSize;
    i64 DesiredChunkWeight;
    i64 MaxMetaSize;

    // For testing purposes only.
    std::optional<TDuration> TestingDelayBeforeChunkClose;

    REGISTER_YSON_STRUCT(TMultiChunkWriterConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMultiChunkWriterConfig)

////////////////////////////////////////////////////////////////////////////////

struct TMemoryTrackedWriterOptions
    : public NYTree::TYsonStruct
{
    IMemoryUsageTrackerPtr MemoryUsageTracker;
};

////////////////////////////////////////////////////////////////////////////////

struct TEncodingWriterOptions
    : public virtual TMemoryTrackedWriterOptions
{
    NCompression::ECodec CompressionCodec;
    bool ChunksEden;
    bool SetChunkCreationTime;

    REGISTER_YSON_STRUCT(TEncodingWriterOptions);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TEncodingWriterOptions)

////////////////////////////////////////////////////////////////////////////////

struct TChunkFragmentReaderConfig
    : public virtual TRemoteReaderConfigBase
{
    //! Expiration timeout of corresponding sync expiring cache.
    TDuration PeerInfoExpirationTimeout;

    //! Minimal delay between sequential chunk replica locations.
    TDuration SeedsExpirationTimeout;

    //! Delay between background cache updates.
    TDuration PeriodicUpdateDelay;

    //! RPC timeouts of ProbeChunkSet and GetChunkFragmentSet.
    TDuration ProbeChunkSetRpcTimeout;
    TDuration GetChunkFragmentSetRpcTimeout;

    //! Delay before sending a hedged request. If null then hedging is disabled.
    //! NB: This option may be overridden via hedging manager.
    std::optional<TDuration> FragmentReadHedgingDelay;

    //! Limit on retry count.
    int RetryCountLimit;
    //! Time between retries.
    TDuration RetryBackoffTime;
    //! Maximum time to serve fragments read request.
    TDuration ReadTimeLimit;

    //! Chunk that was not accessed for the time by user
    //! will stop being accessed within periodic updates and then will be evicted via expiring cache logic.
    TDuration ChunkInfoCacheExpirationTimeout;

    //! Upper bound on length of simultaneously requested fragments within a reading session.
    i64 MaxInflightFragmentLength;

    //! Upper bound on count of simultaneously requested fragments within a reading session.
    i64 MaxInflightFragmentCount;

    //! If |true| will request full blocks and cache them for future access.
    bool PrefetchWholeBlocks;

    //! If |true| instead of accessing fragments from disk will access whole blocks and cache them for future access.
    //! NB: Currently supported only for journal hunk chunks.
    bool ReadAndCacheWholeBlocks;
    //! Used in case the option above is |true|. Will precache this number of blocks following the requested one.
    //! NB: Currently supported only for journal hunk chunks.
    int BlockCountToPrecache;

    REGISTER_YSON_STRUCT(TChunkFragmentReaderConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TChunkFragmentReaderConfig)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkClient
