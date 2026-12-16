#pragma once

#include "write_session.h"

#include <cstdint>
#include <memory>
#include <utility>

namespace NYdb::inline Dev::NTopic {

//! Configures partition routing, write buffering, and the per-partition sessions of a producer.
//! Set Path() and ProducerIdPrefix() before creating a producer. Leave MessageGroupId() unset.
struct TProducerSettings : public TWriteSessionSettings {
    using TSelf = TProducerSettings;

    //! Determines how message keys map to partitions when the message specifies no partition.
    enum class EPartitionChooserStrategy {
        Bound,     //!< Routes a hashed key using partition key bounds. Multi-partition topics must have key bounds.
        KafkaHash, //!< Routes keys using Kafka-compatible hashing. Use for fixed multi-partition topics without key bounds.
    };

    TProducerSettings() = default;
    TProducerSettings(const TProducerSettings&) = default;
    TProducerSettings(TProducerSettings&&) = default;

    TProducerSettings& operator=(const TProducerSettings&) = default;
    TProducerSettings& operator=(TProducerSettings&&) = default;

    //! @fn TSelf& SubSessionIdleTimeout(const TDuration& value)
    //! Sets how long an idle per-partition write session may stay open.
    FLUENT_SETTING_DEFAULT(TDuration, SubSessionIdleTimeout, TDuration::Seconds(30));

    //! @fn TSelf& PartitionChooserStrategy(const EPartitionChooserStrategy& value)
    //! Selects the strategy for routing messages by key. KafkaHash requires automatic partitioning to be disabled.
    FLUENT_SETTING_DEFAULT(EPartitionChooserStrategy, PartitionChooserStrategy, EPartitionChooserStrategy::Bound);

    //! @fn TSelf& PartitioningKeyHasher(const std::function<std::string(const std::string_view key)>& value)
    //! Sets the hash function used by the Bound partition chooser.
    FLUENT_SETTING_DEFAULT(std::function<std::string(const std::string_view key)>, PartitioningKeyHasher, DefaultPartitioningKeyHasher);

    //! Default partitioning key hasher.
    //! Uses MurmurHash.
    //! Returns the 64-bit hash as an eight-byte binary string ordered most significant byte first.
    static std::string DefaultPartitioningKeyHasher(const std::string_view key);

    //! @fn TSelf& ProducerIdPrefix(const std::string& value)
    //! Sets the required, non-empty producer identity prefix.
    //! Each partition writer uses the prefix followed by an underscore and the partition ID.
    //! The prefix also serves as the routing key for messages without a key or explicit partition.
    FLUENT_SETTING(std::string, ProducerIdPrefix);

    //! @fn TSelf& MaxBlockTimeout(const TDuration& value)
    //! Maximum block timeout for write. If set, write will block for up to MaxBlockTimeout when the buffer is overloaded.
    //! If not set, Write will block until the message is written to the buffer.
    //! Zero makes a single enqueue attempt.
    FLUENT_SETTING_DEFAULT(TDuration, MaxBlockTimeout, TDuration::Max());

    //! Run client wakeups on an internal SDK thread.
    //! If disabled, wakeups are executed inline by the calling thread.
    FLUENT_SETTING_DEFAULT(bool, AsyncExecutionMode, false);

private:
    using TWriteSessionSettings::ProducerId;
};

//! Outcome of attempting to queue a message for writing.
enum class EWriteStatus {
    Queued = 0, //!< The producer accepted the message into its buffer.
    Timeout = 1, //!< Buffer capacity was unavailable within the configured wait time.
    Error = 2, //!< The producer rejected the write, for example because it had closed.
};

//! Outcome of waiting for buffered writes to finish.
enum class EFlushStatus {
    Success = 0, //!< The flush completed successfully.
    ProducerClosed = 1, //!< The producer closed with an error before completing the flush.
};

//! Result of submitting a message. Use Flush() or an acknowledgement handler to observe persistence.
struct TWriteResult {
    //! Status of write operation.
    EWriteStatus Status;
    //! Error message.
    //! Value is empty if the write was successful.
    std::optional<std::string> ErrorMessage = std::nullopt;
    //! Description why session was closed.
    //! Value is std::nullopt if the session is not closed.
    std::optional<TCloseDescription> ClosedDescription;

    //! Returns whether the producer accepted the message into its buffer.
    bool IsQueued() const {
        return Status == EWriteStatus::Queued;
    }

    //! Returns whether waiting for buffer capacity timed out.
    bool IsTimeout() const {
        return Status == EWriteStatus::Timeout;
    }

    //! Returns whether the producer rejected the write with an error.
    bool IsError() const {
        return Status == EWriteStatus::Error;
    }
};

//! Result of a producer flush, including the last reported sequence number.
struct TFlushResult {
    //! Status of flush operation.
    EFlushStatus Status;
    //! Last written sequence number.
    std::uint64_t LastWrittenSeqNo;
    //! Description why session was closed.
    //! Value is std::nullopt if the session is not closed.
    std::optional<TCloseDescription> ClosedDescription;

    //! Returns whether the flush completed successfully.
    bool IsSuccess() const {
        return Status == EFlushStatus::Success;
    }

    //! Returns whether the producer closed with an error before completing the flush.
    bool IsClosed() const {
        return Status == EFlushStatus::ProducerClosed;
    }
};

//! Statistics of write operations.
struct TWriteStats {
    //! Last written sequence number. If messages do not have sequence numbers, returns std::nullopt.
    std::optional<std::uint64_t> LastWrittenSeqNo;
    //! Number of messages written.
    std::uint64_t MessagesWritten;
};

//! Writes to a topic through per-partition write sessions managed by the SDK.
//! Use a TWriteMessage constructor that takes a partition ID to select the partition explicitly.
//! Otherwise the producer routes by the message key or by TProducerSettings::ProducerIdPrefix() if no key was supplied.
class IProducer {
public:
    //! Queues a message for its selected partition. May wait for buffer capacity up to MaxBlockTimeout.
    //! Check the returned status before treating the message as accepted.
    //! For transactional writes, keep the transaction alive and wait for a successful Flush() before committing.
    [[nodiscard]] virtual TWriteResult Write(TWriteMessage&& message) = 0;

    //! Returns a future for writes queued before this call to receive server acknowledgements.
    [[nodiscard]] virtual NThreading::TFuture<TFlushResult> Flush() = 0;

    //! Closes the producer and waits up to closeTimeout for buffered writes and shutdown.
    //! Check the result to determine whether the producer drained successfully.
    [[nodiscard]] virtual TCloseResult Close(TDuration closeTimeout = TDuration::Max()) = 0;

    //! Get statistics of write operations.
    //! Returns statistics of write operations.
    virtual TWriteStats GetWriteStats() = 0;

    virtual ~IProducer() = default;
};

//! Producer wrapper that converts each value of type T into a TWriteMessage before writing.
template<typename T>
class TTypedProducer {
public:
    //! Shares ownership of the underlying producer.
    explicit TTypedProducer(std::shared_ptr<IProducer> impl)
        : Impl_(impl)
    {}

    //! Write single message. T converts to TWriteMessage, then IProducer::Write is called.
    [[nodiscard]] TWriteResult Write(T&& message) {
        return Impl_->Write(TWriteMessage(std::forward<T>(message)));
    }

    //! Waits asynchronously for previously queued writes through the underlying producer.
    [[nodiscard]] NThreading::TFuture<TFlushResult> Flush() {
        return Impl_->Flush();
    }

    //! Closes the underlying producer within the supplied timeout.
    [[nodiscard]] TCloseResult Close(TDuration closeTimeout = TDuration::Max()) {
        return Impl_->Close(closeTimeout);
    }

    //! Returns the underlying producer's write statistics.
    TWriteStats GetWriteStats() {
        return Impl_->GetWriteStats();
    }

private:
    std::shared_ptr<IProducer> Impl_;
};

} // namespace NYdb::inline Dev::NTopic
