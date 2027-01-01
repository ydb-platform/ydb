#pragma once

#include "mlp.h"
#include "mlp_common.h"

#include <library/cpp/containers/absl/flat_hash_set.h>
#include <library/cpp/containers/absl/flat_hash_map.h>

#include <library/cpp/iterator/iterate_keys.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/pqdata_mlp.pb.h>

#include <library/cpp/time_provider/time_provider.h>

#include <util/generic/intrlist.h>

#include <deque>
#include <map>


namespace NKikimr::NPQ::NMLP {

    class TOrderedMessageGroupIdHash: public TIntrusiveListItem<TOrderedMessageGroupIdHash> {
        ui32 GroupIdHash;

    public:

        /* implicit */ TOrderedMessageGroupIdHash(ui32 groupIdHash);

        explicit operator ui32() const;

        TOrderedMessageGroupIdHash(const TOrderedMessageGroupIdHash& other) = delete;
        TOrderedMessageGroupIdHash(TOrderedMessageGroupIdHash&& other);
        TOrderedMessageGroupIdHash& operator=(const TOrderedMessageGroupIdHash& other) = delete;
        TOrderedMessageGroupIdHash& operator=(TOrderedMessageGroupIdHash&& other) = delete;

        bool operator==(const TOrderedMessageGroupIdHash& other) const;

        template <typename H>
        friend H AbslHashValue(H h, const TOrderedMessageGroupIdHash& c) {
            return H::combine(std::move(h), c.GroupIdHash);
        }
    };


class TStorage {
    static constexpr size_t MAX_MESSAGES = 120000;
    static constexpr size_t MIN_MESSAGES = 100;
    static constexpr size_t MAX_PROCESSING_COUNT = 1023;
    static constexpr TDuration VACUUM_INTERVAL = TDuration::Seconds(1);

    struct TParentPartitionExternalLockInfo;

public:
    // The maximum number of messages per flight. If a larger number is required, then you need
    // to increase the number of partitions in the topic.
    const size_t MaxMessages;
    // The minimum number of messages in flight. We try to maintain this number of messages so
    // that we can respond without delay.
    const size_t MinMessages;

    const size_t MaxFastMessages;
    const size_t MaxSlowMessages;

    // The maximum supported time delta. If it has reached this value, then it is necessary
    // to shift the BaseDeadline. Allows you to store deadlines for up to 18 hours.
    static constexpr size_t MaxDeadlineDelta = Max<ui16>();
    static constexpr TDuration MaxDeadline = TDuration::Hours(12);

public:
    enum class EMessageStatus : int {
        // The message is waiting to be processed.
        Unprocessed = 0,
        // The message is locked because it is currently being processed.
        Locked = 1,
        // Message processing completed successfully.
        Committed = 2,
        // The message needs to be moved to the DLQ queue.
        DLQ = 3,
        // The message is delayed and will be processed after the delay expires.
        Delayed = 4,
    };

    struct TMessageData {
        ui32 Status: 3 = static_cast<ui32>(EMessageStatus::Unprocessed);
        ui32 Reserve: 3 = 0;
        // It stores how many times the message was submitted to work.
        // If the value is large, then the message has been processed several times,
        // but it has never been processed successfully.
        ui32 ProcessingCount: 10 = 0;
        // For locked messages, the time after which the message should be returned to the queue by timeout.
        ui32 DeadlineDelta: 16 = 0;
        ui32 HasMessageGroupId: 1 = false;
        // Hash of the message group. For consumers who keep the order of messages, it is guaranteed that
        // messages within the same group are processed sequentially in the order in which they were recorded
        // in the topic.
        ui32 MessageGroupIdHash: 31 = 0;
        ui32 WriteTimestampDelta: 26 = 0;
        ui32 Reserve2: 6 = 0;
        ui32 LockingTimestampMilliSecondsDelta: 26 = 0;
        ui32 LockingTimestampSign: 1 = 0;
        ui32 Reserve3: 5 = 0;

        EMessageStatus GetStatus() const {
            return static_cast<EMessageStatus>(Status);
        }

        void SetStatus(EMessageStatus status) {
            Status = static_cast<ui32>(status);
        }
    };
    static_assert(sizeof(TMessageData) == sizeof(ui32) * 4);

    class TMessage: public TMessageData {
    public:
        explicit TMessage(const TMessageData& data)
            : TMessageData(data)
            , NextMessageGroupIdOffset_(LastMessageGroupIdOffsetSentinel)
            , PrevMessageGroupIdOffset_(LastMessageGroupIdOffsetSentinel)
        {
        }

        TMaybe<ui64> NextMessageGroupIdOffset() const {
            if (!HasMessageGroupId) {
                return Nothing();
            }
            if (NextMessageGroupIdOffset_ == LastMessageGroupIdOffsetSentinel) {
                return Nothing();
            }
            return NextMessageGroupIdOffset_;
        }

        void SetNextMessageGroupIdOffset(ui64 offset) {
            Y_ASSERT(NextMessageGroupIdOffset_ == LastMessageGroupIdOffsetSentinel && "attempt to overwrite next link");
            NextMessageGroupIdOffset_ = offset;
        }

        TMaybe<ui64> PrevMessageGroupIdOffset() const {
            if (!HasMessageGroupId || PrevMessageGroupIdOffset_ == LastMessageGroupIdOffsetSentinel) {
                return Nothing();
            }
            return PrevMessageGroupIdOffset_;
        }

        void RelinkNextMessageGroupIdOffset(TMaybe<ui64> offset) {
            NextMessageGroupIdOffset_ = offset.GetOrElse(LastMessageGroupIdOffsetSentinel);
        }

        void RelinkPrevMessageGroupIdOffset(TMaybe<ui64> offset) {
            PrevMessageGroupIdOffset_ = offset.GetOrElse(LastMessageGroupIdOffsetSentinel);
        }

    private:
        ui64 NextMessageGroupIdOffset_; // not serialized
        ui64 PrevMessageGroupIdOffset_; // not serialized, STD only
        static constexpr ui64 LastMessageGroupIdOffsetSentinel = Max<ui64>();
    };

    struct TMessageWrapper {
        bool SlowZone;
        ui64 Offset;
        EMessageStatus Status;
        ui32 ProcessingCount;
        TInstant ProcessingDeadline;
        TInstant WriteTimestamp;
        TInstant LockingTimestamp;
        std::optional<ui32> MessageGroupIdHash;
        bool MessageGroupIsLocked;
    };

    using TSlowMessagesMap = std::map<ui64, TMessage>; // offset -> TMessage

    struct TMessageIterator {
        TMessageIterator(const TStorage& storage, TSlowMessagesMap::const_iterator it, ui64 offset);

        TMessageIterator& operator++();
        TMessageWrapper operator*() const;
        bool operator==(const TMessageIterator& other) const;

    private:
        const TStorage& Storage;
        TSlowMessagesMap::const_iterator Iterator;
        ui64 Offset;
    };

    friend struct TMessageIterator;

    struct TReceiveAttempt {
        std::vector<ui64> Offsets;
        TInstant Expiry;
    };

    struct TBatch {
        friend class TStorage;

        TBatch(TStorage* storage);

        bool SerializeTo(NKikimrPQ::TMLPStorageWAL&);

        bool Empty() const;

        size_t AddedMessageCount() const;
        size_t ChangedMessageCount() const;
        size_t DLQMessageCount() const;
        bool GetPurged() const;

    protected:
        void AddNewMessage(ui64 offset);
        void AddChange(ui64 offset);
        void AddToDLQ(ui64 offset, ui64 seqNo);
        void MoveToSlow(ui64 offset);
        void DeleteFromSlow(ui64 offset);
        void SetPurged();
        void SetUpdateExternalLockedMessageGroupsId(ui32 parentPartitionId);
        void AddReceiveAttemptUpsert(const TString& receiveAttemptId, const TReceiveAttempt& attempt);
        void AddReceiveAttemptDelete(const TString& receiveAttemptId);

        void Compacted(size_t count);
        void MoveBaseTime(TInstant baseDeadline, TInstant baseWriteTimestamp);

    private:
        TStorage* Storage;

        std::vector<ui64> ChangedMessages;
        std::optional<ui64> FirstNewMessage;
        size_t NewMessageCount = 0;
        std::vector<TDLQMessage> AddedToDLQ;
        std::vector<ui64> MovedToSlowZone;
        std::vector<ui64> DeletedFromSlowZone;
        size_t CompactedMessages = 0;
        bool Purged = false;
        absl::flat_hash_set<ui32> UpdateExternalLockedMessageGroupsId;

        THashMap<TString, TReceiveAttempt> ReceiveAttemptUpserts;
        THashSet<TString> ReceiveAttemptDeletes;

        std::optional<TInstant> BaseDeadline;
        std::optional<TInstant> BaseWriteTimestamp;
    };

    struct TStorageSettings {
        size_t MinMessages = MIN_MESSAGES;
        size_t MaxMessages = MAX_MESSAGES;
        bool KeepMessageOrder = false;
        std::vector<ui32> ParentPartitionId; // length=0 for root, length=1 for split, length=2 for merge
    };

    explicit TStorage(TIntrusivePtr<ITimeProvider> timeProvider, const TStorageSettings& settings);

    void SetMaxMessageProcessingCount(ui32 MaxMessageProcessingCount);
    void SetRetentionPeriod(std::optional<TDuration> retentionPeriod);
    void SetReceiveAttemptIdPeriod(TDuration receiveAttemptIdPeriod);
    void SetDeadLetterPolicy(std::optional<NKikimrPQ::TPQTabletConfig::EDeadLetterPolicy> deadLetterPolicy);

    ui64 GetFirstOffset() const;
    size_t GetMessageCount() const;
    // The number of messages that can be returned to readers. Locked, delayed and expired by retention
    // messages are not ready.
    // * With KeepMessageOrder, an available group counts as one message, since only its head can be returned.
    //   Messages that are not fetched yet are not counted: they often belong to the groups that are already locked.
    // * Otherwise the number of inflight messages follows the number of reads, so messages that are not fetched yet
    //   are counted too. Their delays are unknown and are estimated by the inflight messages.
    ui64 GetReadyMessageCount(ui64 partitionEndOffset) const;
    ui64 GetLastOffset() const;
    ui64 GetFirstUncommittedOffset() const;
    ui64 GetFirstUnlockedOffset() const;
    TInstant GetBaseDeadline() const;
    TInstant GetBaseWriteTimestamp() const;
    TInstant GetMessageDeadline(ui64 message);
    std::pair<const TMessage*, bool> GetMessage(ui64 message);
    bool DLQEmpty() const;
    std::deque<TDLQMessage> GetDLQMessages();
    const absl::flat_hash_set<ui32>& GetLockedMessageGroupsId() const;
    auto GetMessageGroupsIdFromSelf() const;
    void IterateMessageGroupsIdExclusiveFromParent(const std::function<void(ui32)>& callback) const;
    size_t GetLockedMessageGroupsIdSize() const; // from current partition only
    size_t GetEstimatedLockedMessageGroupsIdSizeFromSelfAndParents() const;
    void InitMetrics();
    // Cursors and inflight metrics are not maintained while a snapshot and its WAL are applied.
    // Call once after that load, before the consumer starts working.
    void FinishInitialization();
    bool HasRetentionExpiredMessages() const;
    bool GetKeepMessageOrder() const;
    bool HasUnlockedMessageGroupsId() const;
    NKikimrPQ::EReadWithKeepOrder ReadWithKeepOrder() const;

    struct TPosition {
        std::optional<std::map<ui64, TMessage>::iterator> SlowPosition;
        ui64 FastPosition = 0;
    };
    // Return the next message for client processing.
    // deadline - time for processing visibility
    // fromOffset indicates from which offset it is necessary to continue searching for the next free message.
    //            it is an optimization for the case when the method is called several times in a row.
    // When no inflight message belongs to a group, the oldest available offset is returned.
    // Otherwise a group that has waited longest is chosen
    std::optional<TReadMessage> Next(TInstant deadline, TPosition& position);
    struct TReadResult {
        std::deque<TReadMessage> Messages;
        // A receive-attempt replay named a message behind the head of its ordered group.
        bool Rejected = false;
    };
    // Read up to maxCount messages. When receiveAttemptId is set, repeated reads with the same
    // attempt id within ReceiveAttemptIdPeriod replay the same message set (SQS FIFO semantics).
    TReadResult Read(
        TInstant now,
        TInstant visibilityDeadline,
        TPosition& position,
        size_t maxCount,
        const TString& receiveAttemptId
    );
    EOperationResult Commit(ui64 message);
    EOperationResult Unlock(ui64 message);
    // For SQS compatibility
    // https://docs.amazonaws.cn/en_us/AWSSimpleQueueService/latest/APIReference/API_ChangeMessageVisibility.html
    EOperationResult ChangeMessageDeadline(ui64 message, TInstant deadline);
    bool Purge(ui64 endOffset);
    bool AddMessage(ui64 offset, bool hasMessagegroup, ui32 messageGroupIdHash, TInstant writeTimestamp, TDuration delay = TDuration::Zero(), ui64 logicalMessageCount = 1);
    bool MarkDLQMoved(TDLQMessage message);
    bool WakeUpDLQ();
    struct TUpdateExternalLockedMessageGroupsResult {
        bool Applied : 1 = false;
        bool Invalid : 1 = false;
        bool VersionChanged : 1 = false;
        bool ModeChanged : 1 = false;
        bool SetChanged : 1 = false;
    };
    TUpdateExternalLockedMessageGroupsResult UpdateExternalLockedMessageGroupsId(const NKikimrPQ::TExternalLockedMessageGroupsId&);

    size_t ProccessDeadlines();
    size_t Compact();
    void MoveBaseDeadline();

    TBatch ExtractBatch();
    bool IsBatchEmpty() const;

    bool Initialize(const NKikimrPQ::TMLPStorageSnapshot& snapshot);
    bool SerializeTo(NKikimrPQ::TMLPStorageSnapshot& snapshot);
    bool ApplyWAL(const NKikimrPQ::TMLPStorageWAL&);
    void SerializeFullExternalLockedMessageGroupsIdTo(NKikimrPQ::TExternalLockedMessageGroupsId& msg, const TParentPartitionExternalLockInfo& info) const;

    const TMetrics& GetMetrics() const;
    // Estimate of the memory held by the storage. O(1).
    ui64 GetMemoryUsage() const;

    TString DebugString() const;

    TMessageIterator begin() const;
    TMessageIterator end() const;

private:
    // offsetDelte, TMessage
    std::pair<const TMessage*, bool> GetMessageInt(ui64 offset) const;
    std::pair<TMessage*, bool> GetMessageInt(ui64 offset);
    std::pair<TMessage*, bool> GetMessageInt(ui64 offset, EMessageStatus expectedStatus);
    ui64 NormalizeDeadline(TInstant deadline);

    ui64 DoLock(ui64 offset, TMessage& message, TInstant deadline);
    EOperationResult DoCommit(ui64 offset, size_t& totalMetrics);
    EOperationResult DoUnlock(ui64 offset);
    void DoUnlock(ui64 offset, TMessage& message);
    bool DoUndelay(ui64 offset);
    TUpdateExternalLockedMessageGroupsResult DoUpdateExternalLockedMessageGroupsId(const NKikimrPQ::TExternalLockedMessageGroupsId&, bool loadState);
    bool CanReadMessageGroupIdHash(ui32 messageGroupIdHash) const;
    bool CanReadMessageGroupIdHashFromParentPartition(const ui32 messageGroupIdHash) const;


    void UpdateFirstUncommittedOffset();

    TInstant GetMessageLockingTime(const TMessage& message) const;
    void SetMessageLockingTime(TMessage& message, const TInstant& lockingTime, const TInstant& baseDeadline) const;
    void UpdateMessageLockingDurationMetrics(const TMessage& message);
    void MoveBaseDeadline(TInstant newBaseDeadline, TInstant newBaseWriteTimestamp);

    void RemoveMessage(ui64 offset, const TMessage& message);
    TSlowMessagesMap::iterator RemoveMessageFromSlowZone(TSlowMessagesMap::iterator it);
    void RemoveMessageFromSlowZone(ui64 offset);
    void RemoveFirstMessageFromFastZone();
    void MoveFirstMessageFromFastZoneToSlowZone();
    void UpdateMessageMetrics(const TMessage& message);

    std::optional<ui32> GetRetentionDeadlineDelta() const;

    void UpdateMessageGroupForNewMessage(ui64 offset, TMessage& message);
    void UpdateMessageGroupForRemovedMessage(ui64 offset, const TMessage& message);
    void UpdateMessageGroupOnMessageStatusChange(ui64 offset, const TMessage& message, EMessageStatus newStatus);
    void UpdateMessageGroupToNextMessage(ui64 offset, const TMessage& message);
    void UpdateMessageGroupsParentLocks(const absl::flat_hash_set<ui32>& currLocked, const absl::flat_hash_set<ui32>& prevLocked, bool modeChanged);
    void BuildAndLinkMessageGroups();

    template <class Fn>
    void IterateAllMessagesInOrder(Fn&& fn);

    TReadMessage ConvertToReadMessage(ui64 offset, const TMessage& message) const;
    bool IsMessageGroupLocked(const TMessage& message) const;
    bool IsBehindHeadOfOrderedGroup(ui64 offset, const TMessage& message) const;
    // Messages that could be returned to readers if they were not expired by retention.
    ui64 GetExpiredReadyMessageCount() const;

    std::optional<TReadMessage> ReadForReplay(ui64 offset, TInstant deadline);
    void MarkReceiveAttemptOffsetInvalid(ui64 offset);
    void CleanupReceiveAttempts(TInstant now);
    void ClearReceiveAttempts();
    void RecordReceiveAttemptUpsert(const TString& receiveAttemptId, const TReceiveAttempt& attempt);
    void RecordReceiveAttemptDelete(const TString& receiveAttemptId);
    const TReceiveAttempt& SetReceiveAttempt(const TString& receiveAttemptId, TReceiveAttempt&& attempt);
    void EraseReceiveAttempt(const TString& receiveAttemptId);

    // Modify it by SetReceiveAttempt and EraseReceiveAttempt: they maintain ReceiveAttemptsBytes_
    THashMap<TString, TReceiveAttempt> ReceiveAttempts_;
    ui64 ReceiveAttemptsBytes_ = 0; // ids and offsets of ReceiveAttempts_
    absl::flat_hash_set<ui64> InvalidatedReceiveAttemptOffsets_;
    // The window during which a repeated read with the same receive-request-attempt-id replays
    // the same messages (SQS FIFO semantics). Overridden from consumer config on actor init.
    TDuration ReceiveAttemptIdPeriod = TDuration::MilliSeconds(NKikimrPQ::TPQTabletConfig::TConsumer().GetReadRequestAttemptIdPeriodMs());

    struct TNextMessageResult {
        TMessage* Message; // nullable
        ui64 Offset;
        TIntrusiveList<TOrderedMessageGroupIdHash>::iterator OrderIterator;
    };

    struct TTryGetMessageResult {
        TMessage* Message; // not null
        bool TryNextInGroup;
        bool Usable;
    };

    TTryGetMessageResult TryGetMessage(ui64 offset, const std::optional<ui32> retentionDeadlineDelta, const char* caseDescription);
    TNextMessageResult SearchForEligibleMessage(const std::optional<ui32> retentionDeadlineDelta);

private:
    const TIntrusivePtr<ITimeProvider> TimeProvider;

    bool KeepMessageOrder = false;
    ui32 MaxMessageProcessingCount = 1000;
    std::optional<TDuration> RetentionPeriod = TDuration::Days(365);
    std::optional<NKikimrPQ::TPQTabletConfig::EDeadLetterPolicy> DeadLetterPolicy;

    // Offset of the first message loaded for processing. All messages with a smaller offset
    // have either already been committed or deleted from the partition.
    ui64 FirstOffset = 0;
    ui64 FirstUncommittedOffset = 0;
    ui64 FirstUnlockedOffset = 0;
    // Incremented on each fairness Next. IntHash of this value chooses which class is tried first.
    ui32 FairnessClassTurn = 0;

    TInstant BaseDeadline;
    TInstant BaseWriteTimestamp;
    TInstant NextVacuumRun;

    std::deque<TMessage> Messages;
    TSlowMessagesMap SlowMessages;

    struct TLockedGroup {
        bool LockedSelf : 1 = false;
        bool LockedParent : 1 = false;
        bool Delayed : 1 = false;
        bool WaitDLQ : 1 = false;

        bool IsAccessible() const {
            return !IsLocked() && !Delayed && !WaitDLQ;
        }

        bool IsLocked() const {
            return LockedSelf || LockedParent;
        }

        void FillFromStatus(EMessageStatus status) {
            LockedSelf = status == EMessageStatus::Locked;
            Delayed = status == EMessageStatus::Delayed;
            WaitDLQ = status == EMessageStatus::DLQ;
        }
    };
    struct TSingleMessageGroupIdInfo {
        ui32 Size = 0;
        ui32 UnprocessedCount = 0; // Messages in the group whose status is Unprocessed. STD keeps the group eligible for Next while this is > 0.
        TLockedGroup Locked;
        ui64 FirstOffset; // exclude DLQ
        ui64 LastOffset;
    };

    void PushBackToMessageGroupList(ui64 offset, TMessage& message, TSingleMessageGroupIdInfo& group, bool firstMessageInGroup);
    void UnlinkFromMessageGroupList(ui64 offset, const TMessage& message, TSingleMessageGroupIdInfo& group);
    // STD: move the prefix through the message just returned to the tail, so the next search starts at its successor.
    void RotateStdMessageGroupPastReturned(ui64 offset, TMessage& returned);

    class TMessageGroups {
    public:
        bool UnlockedMessageGroupsIdContains(const ui32 messageGroupIdHash) const;
        size_t UnlockedMessageGroupsIdSize() const;
        bool UnlockedMessageGroupsIdErase(const ui32 messageGroupIdHash);
        void UpdateLockedMaps(const TLockedGroup& locked, ui32 messageGroupIdHash);
        void SetUnlockedEligibility(ui32 messageGroupIdHash, bool eligible);
        const TIntrusiveList<TOrderedMessageGroupIdHash>& GetUnlockedMessageGroupsIdViewOrder() const;
        TIntrusiveList<TOrderedMessageGroupIdHash>& GetUnlockedMessageGroupsIdViewOrder();
        // Move groups from the front to the back of the fairness order.
        void RotateGroupsOrder(TIntrusiveList<TOrderedMessageGroupIdHash>::iterator cutAfter);
        void Clear();
        ui64 GetMemoryUsage() const;
        ~TMessageGroups();

    public:
        absl::flat_hash_map<ui32, TSingleMessageGroupIdInfo> Groups;
        absl::flat_hash_set<ui32> LockedMessageGroupsId; // without parents
        absl::flat_hash_set<ui64> UnorderedOffsets; // Groupless

    private:
        absl::flat_hash_set<TOrderedMessageGroupIdHash> UnlockedMessageGroupsId; // without parents
        TIntrusiveList<TOrderedMessageGroupIdHash> UnlockedMessageGroupsIdViewOrder;
    };

    TMessageGroups MessageGroups;

    std::deque<TDLQMessage> DLQQueue;
    // offset->seqNo
    absl::flat_hash_map<ui64, ui64> DLQMessages;

    struct TParentPartitionExternalLockInfo {
        ui32 PartitionId = 0;
        NKikimrPQ::EReadWithKeepOrder ReadWithKeepOrder = NKikimrPQ::EReadWithKeepOrder::READ_WITH_KEEP_ORDER_BLOCK_ALL;
        absl::flat_hash_set<ui32> LockedMessageGroupsIdSet;

        ui64 TabletGeneration = 0;
        ui64 ConsumerGeneration = 0;
        ui64 ConsumerStep = 0;
    };
    std::vector<TParentPartitionExternalLockInfo> ParentPartitionExternalLockInfo;

    TBatch Batch;
    TMetrics Metrics;
};

inline auto TStorage::GetMessageGroupsIdFromSelf() const {
    return IterateKeys(MessageGroups.Groups);
}

template <class Fn>
inline void TStorage::IterateAllMessagesInOrder(Fn&& fn) {
    for (auto& [offset, m] : SlowMessages) {
        fn(offset, m);
    }
    for (size_t i = 0; i < Messages.size(); ++i) {
        fn(FirstOffset + i, Messages[i]);
    }
}

ui64 GetMessageCountInQueue(const TStorage& storage, ui64 partitionEndOffset);

}
