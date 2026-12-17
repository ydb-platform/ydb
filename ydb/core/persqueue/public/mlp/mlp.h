#pragma once

#include <ydb/core/persqueue/events/events.h>
#include <ydb/core/persqueue/public/describer/describer.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/library/actors/core/actorsystem_fwd.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>

#include <util/string/builder.h>

namespace NACLib {

class TUserToken;

} // namespace NACLib

namespace NKikimr::NPQ::NMLP {

enum class EOperationResult : ui8 {
    Success = 0,
    NotFound = 1,
    NotInFlight = 2,
    Failed = 3,
};

enum class EEv : ui32 {
    EvReadResponse = InternalEventSpaceBegin(NPQ::NEvents::EServices::MLP),
    EvWriteResponse,
    EvChangeResponse,
    EvPurgeResponse,
    EvDescribeResponse,
    EvEnd
};

struct TMessageId {
    ui32 PartitionId;
    ui64 Offset;
};

// Topic part of an SQS MessageId. Fields and the id algorithm are private so callers only pass the value.
class TTopicIdentity {
public:
    TTopicIdentity() = default;

    static TTopicIdentity FromDirEntry(const NKikimrSchemeOp::TDirEntry& entry) {
        return TTopicIdentity(entry.GetSchemeshardId(), entry.GetPathId());
    }

    TString UniqueId() const {
        return TStringBuilder() << SchemeshardId << "-" << PathId;
    }

private:
    TTopicIdentity(ui64 schemeshardId, ui64 pathId)
        : SchemeshardId(schemeshardId)
        , PathId(pathId)
    {
    }

    ui64 SchemeshardId = 0; // scheme owner of the topic
    ui64 PathId = 0; // LocalPathId of the topic
};

struct TEvWriteResponse : public NActors::TEventLocal<TEvWriteResponse, static_cast<ui32>(EEv::EvWriteResponse)> {

    // Not SUCCESS when the topic write mode rejected the whole request before any tablet call.
    // Then Messages is empty: UNAVAILABLE is retryable, BAD_REQUEST is not.
    Ydb::StatusIds::StatusCode Status = Ydb::StatusIds::SUCCESS;
    TString ErrorDescription;

    NDescriber::EStatus DescribeStatus;
    ui64 BalancerTabletId = 0;
    TTopicIdentity TopicIdentity;

    struct TMessage {
        size_t Index;
        Ydb::StatusIds::StatusCode Status;
        // if message was written successfully, it will be set
        std::optional<TMessageId> MessageId;
    };
    std::vector<TMessage> Messages;
};

struct TEvReadResponse : public NActors::TEventLocal<TEvReadResponse, static_cast<ui32>(EEv::EvReadResponse)> {

    TEvReadResponse(Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS, TString&& errorDescription = {})
        : Status(status)
        , ErrorDescription(std::move(errorDescription))
    {
    }

    Ydb::StatusIds::StatusCode Status;
    TString ErrorDescription;
    ui64 BalancerTabletId = 0;
    TTopicIdentity TopicIdentity;

    struct TMessage {
        TMessageId MessageId;
        Ydb::Topic::Codec Codec;
        TString Data;
        TInstant SentTimestamp;
        TString MessageGroupId;
        TString MessageDeduplicationId;
        std::optional<ui32> ApproximateReceiveCount;
        std::optional<TInstant> ApproximateFirstReceiveTimestamp;
        std::unordered_multimap<TString, TString> Attributes;
    };
    std::vector<TMessage> Messages;
    TDuration WaitDuration; // How long the request waited in the partition for messages to appear
};


struct TEvChangeResponse : public NActors::TEventLocal<TEvChangeResponse, static_cast<ui32>(EEv::EvChangeResponse)> {

    TEvChangeResponse(Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS, TString&& errorDescription = {})
        : Status(status)
        , ErrorDescription(std::move(errorDescription))
    {
    }

    Ydb::StatusIds::StatusCode Status;
    TString ErrorDescription;
    ui64 BalancerTabletId = 0;

    struct TResult {
        TMessageId MessageId;
        EOperationResult Status = EOperationResult::Failed;
    };
    std::vector<TResult> Messages;
};

struct TEvPurgeResponse : public NActors::TEventLocal<TEvPurgeResponse, static_cast<ui32>(EEv::EvPurgeResponse)> {

    TEvPurgeResponse(Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS, TString&& errorDescription = {})
        : Status(status)
        , ErrorDescription(std::move(errorDescription))
    {
    }

    Ydb::StatusIds::StatusCode Status;
    TString ErrorDescription;
};

struct TEvDescribeResponse : public NActors::TEventLocal<TEvDescribeResponse, static_cast<ui32>(EEv::EvDescribeResponse)> {
    TEvDescribeResponse(Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS, TString&& errorDescription = {})
        : Status(status)
        , ErrorDescription(std::move(errorDescription))
    {
    }

    Ydb::StatusIds::StatusCode Status;
    TString ErrorDescription;

    TInstant TopicCreated;
    ui64 ApproximateMessageCount;
    ui64 ApproximateDelayedMessageCount;
    ui64 ApproximateLockedMessageCount;
};


struct TWriterSettings {
    TString DatabasePath;
    TString TopicName;

    struct TMessage {
        size_t Index;
        TString MessageBody;
        std::optional<TString> MessageGroupId;
        std::optional<TString> MessageDeduplicationId;
        std::unordered_multimap<TString, TString> Attributes;
        TDuration Delay;
    };
    std::vector<TMessage> Messages;

    bool ShouldBeCharged = false;

    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
};

IActor* CreateWriter(const NActors::TActorId& parentId, TWriterSettings&& settings);

struct TReaderSettings {
    TString DatabasePath;
    TString TopicName;
    TString Consumer;
    std::optional<TDuration> WaitTime;
    std::optional<TDuration> ProcessingTimeout;
    ui32 MaxNumberOfMessage = 1;
    std::vector<TString> SkipMessageGroups; // TODO remove after SQS migration was finished

    // SQS FIFO receive-request-attempt-id replay. When set, repeated reads with the same
    // attempt id within the configured period return the same messages.
    TString ReceiveAttemptId;

    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
};

// Return TEvReadResponse
IActor* CreateReader(const NActors::TActorId& parentId, TReaderSettings&& settings);


struct TCommitterSettings {
    TString DatabasePath;
    TString TopicName;
    TString Consumer;
    std::vector<TMessageId> Messages;

    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
};

// Return TEvChangeResponse
IActor* CreateCommitter(const NActors::TActorId& parentId, TCommitterSettings&& settings);

struct TUnlockerSettings {
    TString DatabasePath;
    TString TopicName;
    TString Consumer;
    std::vector<TMessageId> Messages;

    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
};

// Return TEvChangeResponse
IActor* CreateUnlocker(const NActors::TActorId& parentId, TUnlockerSettings&& settings);

struct TMessageDeadlineChangerSettings {
    TString DatabasePath;
    TString TopicName;
    TString Consumer;
    std::vector<TMessageId> Messages;
    std::vector<TInstant> Deadlines;

    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
};

// Return TEvChangeResponse
IActor* CreateMessageDeadlineChanger(const NActors::TActorId& parentId, TMessageDeadlineChangerSettings&& settings);

struct TPurgerSettings {
    TString DatabasePath;
    TString TopicName;
    TString Consumer;

    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
};

// Return TEvPurgeResponse
IActor* CreatePurger(const NActors::TActorId& parentId, TPurgerSettings&& settings);

// Return TEvDescribeResponse
struct TDescribeSettings {
    TString DatabasePath;
    TString TopicName;
    TString Consumer;

    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
};

// Return TEvDescribeResponse
IActor* CreateDescriber(const NActors::TActorId& parentId, TDescribeSettings&& settings);

} // namespace NKikimr::NPQ::NMLP
