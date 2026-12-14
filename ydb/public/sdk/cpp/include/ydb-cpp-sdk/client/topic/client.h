#pragma once

#include "control_plane.h"
#include "read_session.h"
#include "write_session.h"
#include "producer.h"

namespace NYdb::inline Dev::NTopic {

//! Configures the executors shared by sessions created by the topic client.
struct TTopicClientSettings : public TCommonClientSettingsBase<TTopicClientSettings> {
    using TSelf = TTopicClientSettings;

    //! @fn TSelf& DefaultCompressionExecutor(const IExecutor::TPtr& value)
    //! Default executor for compression tasks.
    //! Read sessions use it for decompression. The default pool has two threads.
    FLUENT_SETTING_DEFAULT(IExecutor::TPtr, DefaultCompressionExecutor, CreateThreadPoolExecutor(2));

    //! @fn TSelf& DefaultHandlersExecutor(const IExecutor::TPtr& value)
    //! Default executor for callbacks.
    //! The default pool has one thread.
    FLUENT_SETTING_DEFAULT(IExecutor::TPtr, DefaultHandlersExecutor, CreateThreadPoolExecutor(1));
};

//! Manages topics and consumers and creates sessions for reading and writing messages.
class TTopicClient {
public:
    class TImpl;

    //! Constructs a topic client using the supplied driver and settings.
    TTopicClient(const TDriver& driver, const TTopicClientSettings& settings = TTopicClientSettings());

    //! Legacy declaration for codec registration. Register custom codecs through TCodecMap::Set().
    void ProvideCodec(ECodec codecId, std::unique_ptr<ICodec>&& codecImpl);

    //! Creates a topic at path with the specified partitioning, retention, and initial consumers.
    TAsyncStatus CreateTopic(const std::string& path, const TCreateTopicSettings& settings = {});

    //! Applies the specified changes to an existing topic or its consumers.
    TAsyncStatus AlterTopic(const std::string& path, const TAlterTopicSettings& settings = {});

    //! Deletes the topic at path, including its messages and consumer offsets.
    TAsyncStatus DropTopic(const std::string& path, const TDropTopicSettings& settings = {});

    //! Returns the topic configuration, its consumers and partitions, and any requested statistics or locations.
    TAsyncDescribeTopicResult DescribeTopic(const std::string& path, const TDescribeTopicSettings& settings = {});

    //! Returns the named consumer's configuration and any requested consumer or partition statistics.
    TAsyncDescribeConsumerResult DescribeConsumer(const std::string& path, const std::string& consumer, const TDescribeConsumerSettings& settings = {});

    //! Returns metadata for the partition identified by partitionId and any requested statistics or location.
    TAsyncDescribePartitionResult DescribePartition(const std::string& path, int64_t partitionId, const TDescribePartitionSettings& settings = {});

    //! Starts a read session for the topics and consumer specified in settings.
    //! Read events can be retrieved from the session or delivered to configured handlers.
    std::shared_ptr<IReadSession> CreateReadSession(const TReadSessionSettings& settings);

    //! Creates a write session whose Write() call can block while it waits for buffer capacity.
    //! Use Close() to wait for the server to acknowledge buffered writes.
    std::shared_ptr<ISimpleBlockingWriteSession> CreateSimpleBlockingWriteSession(const TWriteSessionSettings& settings);

    //! Creates a producer that can route messages to different partitions of a topic.
    //! @warning Experimental API for non-production use.
    std::shared_ptr<IProducer> CreateProducer(const TProducerSettings& settings);

    //! Creates a producer for values of type T that can be converted to TWriteMessage.
    //! @warning Experimental API for non-production use.
    template<typename T>
    std::shared_ptr<TTypedProducer<T>> CreateTypedProducer(const TProducerSettings& settings) {
        return std::make_shared<TTypedProducer<T>>(CreateProducer(settings));
    }

    //! Starts an asynchronous write session. Write() takes a continuation token from a ready-to-accept event.
    //! The session reports write acknowledgements through events.
    std::shared_ptr<IWriteSession> CreateWriteSession(const TWriteSessionSettings& settings);

    //! Commits a consumer's offset for the specified partition through a unary request.
    //! For a split or merged partition, the commit can also change offsets on related partitions.
    //! @param path Topic path.
    //! @param partitionId ID of the topic partition.
    //! @param consumerName Name of the consumer.
    //! @param offset Next offset to read. Messages with smaller offsets are treated as processed.
    //! @param settings Request settings, including an optional read session ID.
    TAsyncStatus CommitOffset(const std::string& path, uint64_t partitionId, const std::string& consumerName, uint64_t offset,
        const TCommitOffsetSettings& settings = {});

    //! Resets the consumer's committed offset on each partition, including inactive partitions.
    //! Each partition is updated independently and drops the consumer's active read session on that partition.
    //! Success means all targeted partitions reported success. An error can leave some offsets reset.
    //! Select a position in settings before calling.
    TAsyncStatus ResetOffset(const std::string& path, const std::string& consumerName,
        const TResetOffsetSettings& settings);

protected:
    void OverrideCodec(ECodec codecId, std::unique_ptr<ICodec>&& codecImpl);

private:
    std::shared_ptr<TImpl> Impl_;
};

} // namespace NYdb::NTopic
