#pragma once

#include "codecs.h"
#include "counters.h"
#include "deferred_publication_limits.h"
#include "executor.h"
#include "retry_policy.h"
#include "write_events.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/tx/tx.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/fluent_settings_helpers.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/request_settings.h>

#include <util/generic/size_literals.h>

#include <memory>
#include <optional>
#include <string>

namespace NYdb::inline Dev::NTopic {

//! Result of close operation.
//! If close was successful, returns Success. This status means that all messages in buffer were persistently written to the server.
//! If close was not successful because of timeout, returns Timeout.
//! If close was not successful because of error, returns Error.
enum class ECloseStatus {
    Success = 0,
    Timeout = 1,
    Error = 2,
    AlreadyClosed = 3,
};

//! Description why session was closed.
struct TCloseDescription : public TSessionClosedEvent {};

//! Result of close operation.
struct TCloseResult {
    //! Status of close operation.
    ECloseStatus Status;
    //! Description why session was closed.
    std::optional<TCloseDescription> ClosedDescription;

    bool IsSuccess() const {
        return Status == ECloseStatus::Success;
    }

    bool IsTimeout() const {
        return Status == ECloseStatus::Timeout;
    }

    bool IsError() const {
        return Status == ECloseStatus::Error;
    }

    bool IsAlreadyClosed() const {
        return Status == ECloseStatus::AlreadyClosed;
    }
};

//! Settings for write session.
struct TWriteSessionSettings : public TRequestSettings<TWriteSessionSettings> {
    using TSelf = TWriteSessionSettings;

    TWriteSessionSettings() = default;
    TWriteSessionSettings(const TWriteSessionSettings&) = default;
    TWriteSessionSettings(TWriteSessionSettings&&) = default;
    TWriteSessionSettings(const std::string& path, const std::string& producerId, const std::string& messageGroupId) {
        Path(path);
        ProducerId(producerId);
        MessageGroupId(messageGroupId);
    }

    TWriteSessionSettings& operator=(const TWriteSessionSettings&) = default;
    TWriteSessionSettings& operator=(TWriteSessionSettings&&) = default;

    //! Path of topic to write.
    FLUENT_SETTING(std::string, Path);

    //! Name of this writer in metrics. Empty (the default) disables writer metrics; with a driver metric
    //! registry, a non-empty name enables them and must be unique among the named writers (write sessions and
    //! producers) of that registry that are not closed. A write session whose name is taken closes with
    //! BAD_REQUEST and exports nothing; CreateProducer with a taken name throws TContractViolation. The name is
    //! free again when the write session or producer is closed or destroyed.
    //! A producer counts its partition-inactive retries and its terminal stop in session errors, not the
    //! retries of its internal sessions. Federated write sessions export no writer metrics.
    //! A producer's message acknowledgement time ends when the producer completes the message in write order.
    //! Producers export no message processing or compression durations.
    FLUENT_SETTING(std::string, WriterName);

    //! ProducerId (aka SourceId) to use.
    FLUENT_SETTING(std::string, ProducerId);

    //! MessageGroupId to use.
    FLUENT_SETTING(std::string, MessageGroupId);

    //! Explicitly enables or disables deduplication for this write session.
    //! If ProducerId option is defined deduplication will always be enabled.
    //! If ProducerId option is empty, but deduplication is enable, a random ProducerId is generated.
    FLUENT_SETTING_OPTIONAL(bool, DeduplicationEnabled);

    //! Write to an exact partition. Generally server assigns partition automatically by message_group_id.
    //! Using this option is not recommended unless you know for sure why you need it.
    FLUENT_SETTING_OPTIONAL(uint32_t, PartitionId);

    //! Direct write to the partition host.
    //! If both PartitionId and DirectWriteToPartition are set, write session goes directly to the partition host.
    //! If DirectWriteToPartition set without PartitionId, the write session is established in three stages:
    //! 1. Get a partition ID.
    //! 2. Find out the location of the partition by its ID.
    //! 3. Connect directly to the partition host.
    FLUENT_SETTING_DEFAULT(bool, DirectWriteToPartition, true);

    //! codec and level to use for data compression prior to write.
    FLUENT_SETTING_DEFAULT(ECodec, Codec, ECodec::GZIP);
    //! @fn TSelf& CompressionLevel(const int32_t& value)
    //! Sets the compression level passed to the selected codec.
    FLUENT_SETTING_DEFAULT(int32_t, CompressionLevel, 4);

    //! Inner compression for batch payloads when Codec is a batch codec.
    //! Also used as the message codec when a block contains a single message.
    //! Allowed values: not set (no inner compression), GZIP, ZSTD.
    FLUENT_SETTING_OPTIONAL(ECodec, BatchInnerCodec);

    //! Writer will not accept new messages if memory usage exceeds this limit.
    //! Memory usage consists of raw data pending compression and compressed messages being sent.
    FLUENT_SETTING_DEFAULT(uint64_t, MaxMemoryUsage, 20_MB);

    //! Maximum messages accepted by writer but not written (with confirmation from server).
    //! Writer will not accept new messages after reaching the limit.
    FLUENT_SETTING_DEFAULT(uint32_t, MaxInflightCount, 100000);

    //! Retry policy enables automatic retries for non-fatal errors.
    //! IRetryPolicy::GetDefaultPolicy() if null (not set).
    FLUENT_SETTING(IRetryPolicy::TPtr, RetryPolicy);

    //! User metadata that may be attached to write session.
    TWriteSessionSettings& AppendSessionMeta(const std::string& key, const std::string& value) {
        Meta_.Fields[key] = value;
        return *this;
    };

    TWriteSessionMeta Meta_;

    //! @fn TSelf& BatchFlushInterval(const TDuration& value)
    //! Sets how long the writer can accumulate messages before flushing a batch. Zero flushes immediately.
    FLUENT_SETTING_DEFAULT(TDuration, BatchFlushInterval, TDuration::Seconds(1));
    //! @fn TSelf& BatchFlushSizeBytes(const std::optional<uint64_t>& value)
    //! Flushes an accumulated batch when it reaches this size in bytes. Zero flushes immediately.
    FLUENT_SETTING_OPTIONAL(uint64_t, BatchFlushSizeBytes);

    //! Max number of logical messages packed into a single write block.
    //! Values greater than 1 require a batch codec and are sent as a single batch block.
    FLUENT_SETTING_DEFAULT(uint32_t, BatchFlushMessageCount, 1);

    //! @fn TSelf& ConnectTimeout(const TDuration& value)
    //! Sets the timeout for establishing the write stream. Defaults to 30 seconds.
    FLUENT_SETTING_DEFAULT(TDuration, ConnectTimeout, TDuration::Seconds(30));

    //! @fn TSelf& Counters(const std::optional<TWriterCounters::TPtr>& value)
    //! Supplies counters to record write-session activity.
    FLUENT_SETTING_OPTIONAL(TWriterCounters::TPtr, Counters);

    //! Executor for compression tasks and sending messages.
    //! If not set, default executor will be used.
    FLUENT_SETTING(IExecutor::TPtr, CompressionExecutor);

    struct TEventHandlers {
        using TSelf = TEventHandlers;
        using TWriteAckHandler = std::function<void(TWriteSessionEvent::TAcksEvent&)>;
        using TReadyToAcceptHandler = std::function<void(TWriteSessionEvent::TReadyToAcceptEvent&)>;

        //! Function to handle Acks events.
        //! If this handler is set, write ack events will be handled by handler,
        //! otherwise sent to TWriteSession::GetEvent().
        FLUENT_SETTING(TWriteAckHandler, AcksHandler);

        //! Function to handle ReadyToAccept event.
        //! If this handler is set, write these events will be handled by handler,
        //! otherwise sent to TWriteSession::GetEvent().
        //! NOTE: DO NOT USE THIS HANDLER IN IProducer INTERFACE.
        FLUENT_SETTING(TReadyToAcceptHandler, ReadyToAcceptHandler);

        //! Function to handle close session events.
        //! If this handler is set, close session events will be handled by handler
        //! and then sent to TWriteSession::GetEvent().
        FLUENT_SETTING(TSessionClosedHandler, SessionClosedHandler);

        //! Function to handle all event types.
        //! If event with current type has no handler for this type of event,
        //! this handler (if specified) will be used.
        //! If this handler is not specified, event can be received with TWriteSession::GetEvent() method.
        std::function<void(TWriteSessionEvent::TEvent&)> CommonHandler_;
        TSelf& CommonHandler(std::function<void(TWriteSessionEvent::TEvent&)>&& handler) {
            CommonHandler_ = std::move(handler);
            return static_cast<TSelf&>(*this);
        }

        //! @fn TSelf& HandlersExecutor(const IExecutor::TPtr& value)
        //! Executor for handlers.
        //! Uses the topic client's default handler executor when unset for an asynchronous write session.
        FLUENT_SETTING(IExecutor::TPtr, HandlersExecutor);

        //! @deprecated Use ReadyToAcceptHandler().
        [[deprecated("Typo in name. Use ReadyToAcceptHandler instead.")]]
        TSelf& ReadyToAcceptHander(const TReadyToAcceptHandler& value) {
            return ReadyToAcceptHandler(value);
        }
    };

    //! Event handlers.
    FLUENT_SETTING(TEventHandlers, EventHandlers);

    //! Enables validation of SeqNo. If enabled, then writer will check writing with seqNo and without it and throws exception.
    FLUENT_SETTING_DEFAULT(bool, ValidateSeqNo, true);

    //! Controls producer ID tracking for transactional writes.
    TWriteSessionSettings& SetTrackProducerIdInTx(bool value);
};

template<class T>
concept Serializable =
    requires(const T& t) {
        { Serialize(t) } -> std::convertible_to<std::string>;
    };

class TDeferredPublicationAckState;

//! Deferred publication for StreamWrite and deferred-publish control RPCs.
//! Each handle owns ack-tracking state (shared on copy, transferred on move).
//! Publish/Cancel wait for acks only when this handle's state recorded writes.
//! Move leaves the source with IntPublicationId=0, no ExtPublicationId, and no ack state;
//! a fresh empty ack state is created lazily on the first TAccess::AckState call.
//! Copies of a moved-from handle do not share that lazily created state with each other.
//! On Write, ExtPublicationId is optional and informational (omit / "" / any string); only the
//! MaxExtPublicationIdLength cap applies. BeginPublication still requires a non-empty ext id.
struct TDeferredPublication {
    //! SDK-internal hatch to private AckState_. Not part of the public contract:
    //! keeps AckState_ hidden from users while write-session / Publish / Cancel can reach it
    //! without a public getter (and without friending every call site).
    //! Creates an empty ack state if the handle has none (e.g. after move).
    struct TAccess;

    static constexpr size_t MaxExtPublicationIdLength = MaxDeferredPublishExtIdLength;

    //! Server-assigned publication identifier used by write and publication requests.
    uint64_t IntPublicationId = 0;
    //! Optional application-supplied label for this publication.
    std::optional<std::string> ExtPublicationId;

    TDeferredPublication();

    explicit TDeferredPublication(uint64_t intPublicationId);

    TDeferredPublication(uint64_t intPublicationId, std::string extPublicationId);

    TDeferredPublication(const TDeferredPublication& other);

    TDeferredPublication(TDeferredPublication&& other) noexcept;

    TDeferredPublication& operator=(const TDeferredPublication& other);

    TDeferredPublication& operator=(TDeferredPublication&& other) noexcept;

    bool operator==(const TDeferredPublication& other) const {
        return IntPublicationId == other.IntPublicationId
            && ExtPublicationId == other.ExtPublicationId;
    }

    bool operator!=(const TDeferredPublication& other) const {
        return !(*this == other);
    }

private:
    // mutable: TAccess::AckState may lazy-create through a const handle (Publish/Cancel).
    mutable std::shared_ptr<TDeferredPublicationAckState> AckState_;
};

//! Contains the message to write and all the options.
struct TWriteMessage {
    using TSelf = TWriteMessage;
    using TMessageMeta = std::vector<std::pair<std::string, std::string>>;
private:
    //! This field is used to store serialized data.
    std::optional<std::string> DataHolder;

public:
    TWriteMessage() = delete;
    //! Constructs a message from a payload view. Keep the payload alive until the write call returns.
    TWriteMessage(std::string_view data)
        : Data(data)
    {}

    //! Constructs a message with a producer routing key and a borrowed payload.
    TWriteMessage(const std::string& key, std::string_view data)
        : Data(data)
        , Key(key)
    {}

    //! Constructs a message for an explicit producer partition with a borrowed payload.
    TWriteMessage(uint32_t partition, std::string_view data)
        : Data(data)
        , Partition(partition)
    {}

    TWriteMessage(const TWriteMessage& other)
        : DataHolder(other.DataHolder)
        , Data(other.DataHolder ? std::string_view(*DataHolder) : other.Data)
        , Codec(other.Codec)
        , OriginalSize(other.OriginalSize)
        , SeqNo_(other.SeqNo_)
        , CreateTimestamp_(other.CreateTimestamp_)
        , MessageMeta_(other.MessageMeta_)
        , Tx_(other.Tx_)
        , DeferredPublication_(other.DeferredPublication_)
        , Key(other.Key)
        , Partition(other.Partition)
    {}

    TWriteMessage(TWriteMessage&& other) noexcept
        : DataHolder(std::move(other.DataHolder))
        , Data(DataHolder ? std::string_view(*DataHolder) : other.Data)
        , Codec(std::move(other.Codec))
        , OriginalSize(other.OriginalSize)
        , SeqNo_(std::move(other.SeqNo_))
        , CreateTimestamp_(std::move(other.CreateTimestamp_))
        , MessageMeta_(std::move(other.MessageMeta_))
        , Tx_(std::move(other.Tx_))
        , DeferredPublication_(std::move(other.DeferredPublication_))
        , Key(std::move(other.Key))
        , Partition(std::move(other.Partition))
    {}

    TWriteMessage& operator=(const TWriteMessage& other) {
        if (this == &other) {
            return *this;
        }

        DataHolder = other.DataHolder;
        Data = DataHolder ? std::string_view(*DataHolder) : other.Data;
        Codec = other.Codec;
        OriginalSize = other.OriginalSize;
        SeqNo_ = other.SeqNo_;
        CreateTimestamp_ = other.CreateTimestamp_;
        MessageMeta_ = other.MessageMeta_;
        Key = other.Key;
        Partition = other.Partition;
        Tx_ = other.Tx_;
        DeferredPublication_ = other.DeferredPublication_;

        return *this;
    }

    TWriteMessage& operator=(TWriteMessage&& other) noexcept {
        if (this == &other) {
            return *this;
        }

        DataHolder = std::move(other.DataHolder);
        Data = DataHolder ? std::string_view(*DataHolder) : other.Data;
        Codec = std::move(other.Codec);
        OriginalSize = other.OriginalSize;
        SeqNo_ = std::move(other.SeqNo_);
        CreateTimestamp_ = std::move(other.CreateTimestamp_);
        MessageMeta_ = std::move(other.MessageMeta_);
        Key = std::move(other.Key);
        Partition = std::move(other.Partition);
        Tx_ = std::move(other.Tx_);
        DeferredPublication_ = std::move(other.DeferredPublication_);

        return *this;
    }

    template<Serializable T>
    //! Serializes a value using Serialize() and owns the resulting payload.
    TWriteMessage(const T& data)
        : DataHolder(Serialize(data))
        , Data(*DataHolder)
    {}

    //! A message that is already compressed by a single-message codec. Codec from WriteSessionSettings does not apply to this message.
    //! Compression will not be performed in SDK for such messages.
    static TWriteMessage CompressedMessage(const std::string_view& data, ECodec codec, uint32_t originalSize) {
        TWriteMessage result{data};
        result.Codec = codec;
        result.OriginalSize = originalSize;
        return result;
    }

    //! Returns whether the message already carries encoded data and a codec ID.
    bool Compressed() const {
        return Codec.has_value();
    }
    //! Message body.
    std::string_view Data;

    //! Codec and original size for compressed message.
    //! Do not specify or change these options directly, use CompressedMessage()
    //! method to create an object for compressed message.
    std::optional<ECodec> Codec;
    uint32_t OriginalSize = 0;

    //! Message SeqNo, optional. If not provided SDK core will calculate SeqNo automatically.
    //! NOTICE: Either all messages within one write session must have SeqNo provided or none of them.
    FLUENT_SETTING_OPTIONAL(uint64_t, SeqNo);

    //! Message creation timestamp. If not provided, Now() will be used.
    FLUENT_SETTING_OPTIONAL(TInstant, CreateTimestamp);

    //! Message metadata. Limited to 4096 characters overall (all keys and values combined).
    FLUENT_SETTING(TMessageMeta, MessageMeta);

    //! @fn TSelf& Tx(const std::optional<std::reference_wrapper<TTransactionBase>>& value)
    //! Associates the write with a transaction. The message becomes visible when the transaction commits.
    //! When writing through IProducer, keep the transaction alive and wait for a successful IProducer::Flush() before committing.
    FLUENT_SETTING_OPTIONAL(std::reference_wrapper<TTransactionBase>, Tx);

    //! Deferred publication identity. Incompatible with Tx.
    FLUENT_SETTING_OPTIONAL(TDeferredPublication, DeferredPublication);

    //! Returns the transaction supplied through Tx(), if any.
    TTransactionBase* GetTxPtr() const
    {
        return Tx_ ? &Tx_->get() : nullptr;
    }

    //! Returns the message key used for producer routing, if supplied.
    const std::optional<std::string>& GetKey() const {
        return Key;
    }

    //! Returns the explicit producer partition, if supplied.
    const std::optional<uint32_t>& GetPartition() const {
        return Partition;
    }

private:
    std::optional<std::string> Key;
    std::optional<uint32_t> Partition;
};

//! Simple write session. Does not need event handlers. Does not provide Events, ContinuationTokens, write Acks.
class ISimpleBlockingWriteSession {
public:
    //! Write single message. Blocks for up to blockTimeout if inflight is full or memoryUsage is exceeded;
    //! return - true if write succeeded, false if message was not enqueued for write within blockTimeout.
    //! no Ack is provided.
    virtual bool Write(TWriteMessage&& message,
                       TTransactionBase* tx = nullptr,
                       const TDuration& blockTimeout = TDuration::Max()) = 0;


    //! Enqueues a message with the basic payload, sequence number, and creation timestamp options.
    //! @deprecated Use Write() with a TWriteMessage.
    virtual bool Write(std::string_view data, std::optional<uint64_t> seqNo = std::nullopt, std::optional<TInstant> createTimestamp = std::nullopt,
                       const TDuration& blockTimeout = TDuration::Max()) = 0;

    //! Blocks till SeqNo is discovered from server. Returns 0 in case of failure on init.
    virtual uint64_t GetInitSeqNo() = 0;

    //! Complete all active writes, wait for ack from server and close.
    //! closeTimeout - max time to wait. Empty Maybe means infinity.
    //! return - true if all writes were completed and acked. false if timeout was reached and some writes were aborted.

    virtual bool Close(TDuration closeTimeout = TDuration::Max()) = 0;

    //! Returns true if write session is alive and active. False if session was closed.
    virtual bool IsAlive() const = 0;

    //! Returns the counters collected for this write session.
    virtual TWriterCounters::TPtr GetCounters() = 0;

    //! Close immediately and destroy, don't wait for anything.
    virtual ~ISimpleBlockingWriteSession() = default;
};

//! Generic write session with all capabilities.
class IWriteSession {
public:
    //! Future that is set when next event is available.
    virtual NThreading::TFuture<void> WaitEvent() = 0;

    //! Wait and return next event. Use WaitEvent() for non-blocking wait.
    virtual std::optional<TWriteSessionEvent::TEvent> GetEvent(bool block = false) = 0;

    //! Get several events in one call.
    //! If blocking = false, instantly returns up to maxEventsCount available events.
    //! If blocking = true, blocks till maxEventsCount events are available.
    //! If maxEventsCount is unset, write session decides the count to return itself.
    virtual std::vector<TWriteSessionEvent::TEvent> GetEvents(bool block = false, std::optional<size_t> maxEventsCount = std::nullopt) = 0;

    //! Future that is set when initial SeqNo is available.
    virtual NThreading::TFuture<uint64_t> GetInitSeqNo() = 0;

    //! Write single message.
    //! continuationToken - a token earlier provided to client with ReadyToAccept event.
    virtual void Write(TContinuationToken&& continuationToken, TWriteMessage&& message,
                       TTransactionBase* tx = nullptr) = 0;

    //! Write single message. Old method with only basic message options.
    virtual void Write(TContinuationToken&& continuationToken, std::string_view data, std::optional<uint64_t> seqNo = std::nullopt,
                       std::optional<TInstant> createTimestamp = std::nullopt) = 0;

    //! Write single message that is already coded by codec.
    //! continuationToken - a token earlier provided to client with ReadyToAccept event.
    virtual void WriteEncoded(TContinuationToken&& continuationToken, TWriteMessage&& params,
                              TTransactionBase* tx = nullptr) = 0;

    //! Write single message that is already compressed by codec. Old method with only basic message options.
    virtual void WriteEncoded(TContinuationToken&& continuationToken, std::string_view data, ECodec codec, uint32_t originalSize,
                              std::optional<uint64_t> seqNo = std::nullopt, std::optional<TInstant> createTimestamp = std::nullopt) = 0;

    //! Wait asynchronously until all writes accepted before this call are acknowledged.
    [[nodiscard]] virtual NThreading::TFuture<bool> Flush() {
        return NThreading::MakeFuture(false);
    }

    //! Wait for all writes to complete (no more that closeTimeout()), then close.
    //! Return true if all writes were completed and acked, false if timeout was reached and some writes were aborted.
    virtual bool Close(TDuration closeTimeout = TDuration::Max()) = 0;

    //! Writer counters with different stats (see TWriterCounters).
    virtual TWriterCounters::TPtr GetCounters() = 0;

    //! Close() with timeout = 0 and destroy everything instantly.
    virtual ~IWriteSession() = default;
};

} // namespace NYdb::NTopic
