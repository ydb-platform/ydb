#pragma once

#include "control_plane.h"
#include "read_session.h"
#include "write_session.h"
#include "producer.h"

namespace NYdb::inline Dev::NTopic {

struct TTopicClientSettings : public TCommonClientSettingsBase<TTopicClientSettings> {
    using TSelf = TTopicClientSettings;

    //! Default executor for compression tasks.
    FLUENT_SETTING_DEFAULT(IExecutor::TPtr, DefaultCompressionExecutor, CreateThreadPoolExecutor(2));

    //! Default executor for callbacks.
    FLUENT_SETTING_DEFAULT(IExecutor::TPtr, DefaultHandlersExecutor, CreateThreadPoolExecutor(1));
};

// Topic client.
class TTopicClient {
public:
    class TImpl;

    TTopicClient(const TDriver& driver, const TTopicClientSettings& settings = TTopicClientSettings());

    void ProvideCodec(ECodec codecId, std::unique_ptr<ICodec>&& codecImpl);

    // Create a new topic.
    TAsyncStatus CreateTopic(const std::string& path, const TCreateTopicSettings& settings = {});

    // Update a topic.
    TAsyncStatus AlterTopic(const std::string& path, const TAlterTopicSettings& settings = {});

    // Delete a topic.
    TAsyncStatus DropTopic(const std::string& path, const TDropTopicSettings& settings = {});

    // Describe a topic.
    TAsyncDescribeTopicResult DescribeTopic(const std::string& path, const TDescribeTopicSettings& settings = {});

    // Describe a topic consumer.
    TAsyncDescribeConsumerResult DescribeConsumer(const std::string& path, const std::string& consumer, const TDescribeConsumerSettings& settings = {});

    // Describe a topic partition
    TAsyncDescribePartitionResult DescribePartition(const std::string& path, int64_t partitionId, const TDescribePartitionSettings& settings = {});

    //! Create read session.
    std::shared_ptr<IReadSession> CreateReadSession(const TReadSessionSettings& settings);

    //! Create write session.
    std::shared_ptr<ISimpleBlockingWriteSession> CreateSimpleBlockingWriteSession(const TWriteSessionSettings& settings);

    //! Create producer. Experimental feature. DO NOT USE IN PRODUCTION.
    std::shared_ptr<IProducer> CreateProducer(const TProducerSettings& settings);

    //! Create typed producer.
    template<typename T>
    std::shared_ptr<TTypedProducer<T>> CreateTypedProducer(const TProducerSettings& settings) {
        return std::make_shared<TTypedProducer<T>>(CreateProducer(settings));
    }

    //! Create write session.
    std::shared_ptr<IWriteSession> CreateWriteSession(const TWriteSessionSettings& settings);

    //! Wait up to timeout for SDK export attempts for Writer updates already queued by this client.
    //! Call after closing Writers and before flushing or shutting down the metric provider. The SDK
    //! retries failed registrations while this client is alive, including after a Writer closes.
    //! Client destruction allows a bounded best-effort drain. The metric provider controls collection
    //! and delivery.
    //! A throwing backend update may have applied some or all of that call; the SDK skips replay
    //! of that call and continues sending updates it has yet to attempt. A true result means the
    //! export attempts finished. False means work was still pending at the deadline. Zero timeout
    //! and calls from this client's Writer export callbacks check without waiting. Concurrent
    //! submissions can be coalesced with the updates being flushed. A closed Producer can still have
    //! an unresolved partition recovery attempt. If its recovery worker is destroyed before the next
    //! attempt starts, the resulting stop is queued at destruction and can arrive after an earlier flush.
    //!
    //! Compression tasks can queue new metrics after a Writer closes, including after a successful
    //! Producer close following a split. To wait for those tasks, retain the SDK compression pool:
    //! \code
    //! auto pool = CreateThreadPoolExecutor(2);
    //! TTopicClientSettings settings;
    //! settings.DefaultCompressionExecutor(pool);
    //! TTopicClient client(driver, settings);
    //! \endcode
    //! Stop submitting writes, close every Writer, Producer and Reader that uses the pool, and
    //! release their last handles. Wait for those owners to be destroyed before stopping the pool.
    //! Then, from outside the pool, call pool->Stop() and FlushWriterMetrics in that order.
    //! For other executors, wait for their posted tasks to finish after releasing the owners.
    //! Flush or shut down the provider after the final SDK flush succeeds.
    [[nodiscard]] bool FlushWriterMetrics(TDuration timeout) const;

    // Commit offset
    TAsyncStatus CommitOffset(const std::string& path, uint64_t partitionId, const std::string& consumerName, uint64_t offset,
        const TCommitOffsetSettings& settings = {});

    // Reset committed offsets for a consumer on all topic partitions
    // (including inactive). Not atomic across partitions; drops any active
    // read session for this consumer.
    TAsyncStatus ResetOffset(const std::string& path, const std::string& consumerName,
        const TResetOffsetSettings& settings);

protected:
    void OverrideCodec(ECodec codecId, std::unique_ptr<ICodec>&& codecImpl);

private:
    std::shared_ptr<TImpl> Impl_;
};

} // namespace NYdb::NTopic
