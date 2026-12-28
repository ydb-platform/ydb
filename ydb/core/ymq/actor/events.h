#pragma once
#include <ydb/core/ymq/actor/cfg/defs.h>

#include <ydb/core/base/defs.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/protos/msgbus.pb.h>

#include <ydb/library/http_proxy/error/error.h>

#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/persqueue/events/internal/protos/events.pb.h>
#include <ydb/core/ymq/base/action.h>
#include <ydb/core/ymq/base/counters.h>
#include <ydb/core/ymq/base/processed_request_attributes.h>
#include <ydb/core/ymq/base/query_id.h>
#include <ydb/core/ymq/base/queue_path.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/params/params.h>
#include <ydb/core/ymq/proto/events.pb.h>
#include <ydb/core/ymq/proto/records.pb.h>
#include <ydb/core/protos/http_config.pb.h>

#include <ydb/library/actors/core/event_pb.h>
#include <ydb/library/actors/core/event_local.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/generic/hash.h>
#include <util/generic/maybe.h>
#include <util/generic/ptr.h>

#include <map>
#include <memory>
#include <optional>
#include <set>

namespace NKikimr::NSQS {

enum class EQueueState {
    Creating = 0,
    Active   = 1,
    Deleting = 2,
};

struct TSqsEvents {
    enum EEv {
        /// Request for queue configuration
        EvGetConfiguration = EventSpaceBegin(TKikimrEvents::ES_SQS),
        EvConfiguration,
        EvExecute, // not used
        /// Notification about completed transaction
        EvExecuted,
        /// Request to select the requested number of visible messages
        EvLockRequest, // not used
        EvLockResponse, // not used
        /// Notification about queue creation
        EvQueueCreated,
        /// Notification about queue deletion
        EvQueueDeleted,
        /// Notification about catalogs creation for a new user
        EvUserCreated,
        EvUserDeleted,
        /// Clear the queue
        EvPurgeQueue,
        /// Go to the next request from a packet
        EvNextRequest, // not used
        /// Request from a proxy to sqs service
        EvSqsRequest,
        /// Response from sqs service to the proxy
        EvSqsResponse,
        EvProxySqsRequest, // not used
        EvProxySqsResponse, // not used
        /// Update queue attributes cache
        EvClearQueueAttributesCache,
        /// Incrementing of atomic counter
        EvAtomicCounterIncrementResult,

        EvGetLeaderNodeForQueueRequest, // not used
        EvGetLeaderNodeForQueueResponse, // not used

        EvQueueLeaderDecRef, // not used

        EvGetQueueId,
        EvQueueId,

        // Cloud specific
        EvGetQueueFolderIdAndCustomName,
        EvQueueFolderIdAndCustomName,
        EvCountQueues,
        EvCountQueuesResponse,

        // Send/Receive/Delete requests. Not used
        EvSendMessageBatch,
        EvSendMessageBatchResponse,

        EvReceiveMessageBatch,
        EvReceiveMessageBatchResponse,

        EvDeleteMessageBatch,
        EvDeleteMessageBatchResponse,

        EvChangeMessageVisibilityBatch,
        EvChangeMessageVisibilityBatchResponse,

        EvGetRuntimeQueueAttributes,
        EvGetRuntimeQueueAttributesResponse,

        EvInflyIsPurgingNotification,
        EvQueuePurgedNotification,

        EvMigrationDone,

        EvReportProcessedRequestAttributes,

        EvInsertQueueCounters,

        EvUserSettingsChanged,

        EvReadQueuesList,
        EvQueuesList,

        EvDeadLetterQueueNotification,

        EvSchemeTraversalResult,

        EvGarbageCleaningResult,

        EvGarbageSearchResult,

        EvCleanupQueryComplete,

        EvNodeTrackerSubscribeRequest, // not used
        EvNodeTrackerUnsubscribeRequest, // not used
        EvNodeTrackerSubscriptionStatus, // not used

        EvForceReloadState,
        EvReloadStateRequest,
        EvReloadStateResponse,
        EvLeaderStarted, // not used

        EvActionCounterChanged, // not used
        EvLocalCounterChanged, // not used

        EvPeriodicCreateTopic, // not used
        EvDeferredTopicCreationResult, // not used
        /// Notification about completed YQL query
        EvYqlExecuted,
        /// Request for quota that is shared between the nodes, the answer is TEvQuota::TEvClearance
        EvQueueQuotaRequest,

        EvEnd,
    };

    using TExecutedCallback = std::function<void (const NKikimrTxUserProxy::TEvProposeTransactionStatus&)>;
    using TYqlExecutedCallback = std::function<void (const NKqp::TEvKqp::TEvQueryResponse&)>;

    struct TQueueAttributes {
        bool ContentBasedDeduplication = false;
        TDuration DelaySeconds = TDuration::Zero();
        bool FifoQueue = false;
        size_t MaximumMessageSize = 0;
        TDuration MessageRetentionPeriod = TDuration::Zero();
        TDuration ReceiveMessageWaitTime = TDuration::Zero();
        TDuration VisibilityTimeout = TDuration::Zero();

        // has operator<<
    };

    struct TEvGetConfiguration : public NActors::TEventLocal<TEvGetConfiguration, EvGetConfiguration> {
        TString  RequestId;
        TString  UserName;
        TString  QueueName;
        TString  FolderId;
        bool EnableThrottling = true;
        ui64 Flags = 0;

        enum EFlags {
            NeedQueueAttributes = 1,
            NeedQueueTags = 2,
            BypassCache = 4, // read attributes and tags from the database: they could be changed through another node
        };

        TEvGetConfiguration() = default;
        TEvGetConfiguration(const TEvGetConfiguration& other) = default;
        TEvGetConfiguration(TString requestId, const TString& user, const TString& name, ui64 flags = 0)
            : RequestId(std::move(requestId))
            , UserName(user)
            , QueueName(name)
            , Flags(flags)
        { }
        TEvGetConfiguration(
                TString requestId,
                const TString& user,
                const TString& name,
                const TString& folderId,
                bool enableThrottling,
                ui64 flags = 0
        )   : RequestId(std::move(requestId))
            , UserName(user)
            , QueueName(name)
            , FolderId(folderId)
            , EnableThrottling(enableThrottling)
            , Flags(flags)
        { }

        bool AreQueueAttributesNeeded() const {
            return Flags & NeedQueueAttributes;
        }

        bool AreQueueTagsNeeded() const {
            return Flags & NeedQueueTags;
        }

        bool IsCacheBypassed() const {
            return Flags & BypassCache;
        }
    };

    struct TQuoterResourcesForActions : public TAtomicRefCount<TQuoterResourcesForActions> {
        virtual ~TQuoterResourcesForActions() = default;

        struct TResourceDescription {
            ui64 QuoterId;
            ui64 ResourceId;
        };

        THashMap<EAction, TResourceDescription> ActionsResources;
        TResourceDescription OtherActions;
        TResourceDescription CreateQueueAction; // Separate action for create queue. Quota is requested only when actor knows that there is no such queue. SQS-620
    };

    struct TEvConfiguration : public NActors::TEventLocal<TEvConfiguration, EvConfiguration> {
        // Success status
        bool Fail = false;

        // Existence
        bool UserExists = false;
        bool QueueExists = false;

        // Event processing was throttled
        bool Throttled = false;

        // Queue info
        TString QueueName;
        TString FolderId;
        ui32 TablesFormat = 0;
        ui64 QueueVersion = 0;
        ui64 Shards = 1;
        bool Fifo = false;
        TMaybe<TQueueAttributes> QueueAttributes;
        std::shared_ptr<const NJson::TJsonMap> QueueTags;
        TIntrusivePtr<TQuoterResourcesForActions> QuoterResources;
        bool TopicCreated = false;

        // Counters
        TIntrusivePtr<::NMonitoring::TDynamicCounters> SqsCoreCounters; // Raw counters interface. Is is not prefered to use them
        TIntrusivePtr<TUserCounters> UserCounters;
        TIntrusivePtr<TQueueCounters> QueueCounters;

        // Common info
        TString RootUrl;
        TActorId SchemeCache;
        TActorId QueueQuoter; // is set if quoting is on
    };

    struct TEvQueueQuotaRequest : public NActors::TEventLocal<TEvQueueQuotaRequest, EvQueueQuotaRequest> {
        TString Database;
        TString TopicPath;
        NKikimrPQ::EYmqQuotaResource Resource = NKikimrPQ::YMQ_QUOTA_RESOURCE_UNSPECIFIED;
        ui32 Rate = 0; // requests per second
        TDuration Timeout = TDuration::Max();
    };

    struct TEvClearQueueAttributesCache : public NActors::TEventLocal<TEvClearQueueAttributesCache, EvClearQueueAttributesCache> {
        TEvClearQueueAttributesCache(TString userName, TString queueName)
            : UserName(std::move(userName))
            , QueueName(std::move(queueName))
        {
        }

        TString UserName;
        TString QueueName;
    };

    struct TEvExecuted : public NActors::TEventPB<TEvExecuted, NKikimrTxUserProxy::TEvProposeTransactionStatus, EvExecuted> {
        using TEventBase = NActors::TEventPB<TEvExecuted, NKikimrTxUserProxy::TEvProposeTransactionStatus, EvExecuted>;
        using TRecord = ProtoRecordType;

        TExecutedCallback Cb;
        ui64 Shard;

        TEvExecuted()
            : Shard(0)
        { }

        TEvExecuted(const TRecord& rec, TExecutedCallback cb, ui64 shard)
            : TEventBase(rec)
            , Cb(cb)
            , Shard(shard)
        { }

        void Call() {
            if (Cb) {
                Cb(Record);
            }
        }

    };

    struct TEvYqlExecuted : public NActors::TEventLocal<TEvYqlExecuted, EvYqlExecuted> {
        NKikimrKqp::TEvQueryResponse Record;
        TYqlExecutedCallback Cb;
        ui64 Shard = 0;

        TEvYqlExecuted() = default;

        TEvYqlExecuted(NKikimrKqp::TEvQueryResponse rec, TYqlExecutedCallback cb, ui64 shard = 0)
            : Record(std::move(rec))
            , Cb(std::move(cb))
            , Shard(shard)
        {
        }

        void Call() {
            NKqp::TEvKqp::TEvQueryResponse ev;
            ev.Record = Record;
            if (Cb) {
                Cb(ev);
            }
        }

        bool IsOk() const {
            return Record.GetYdbStatus() == Ydb::StatusIds::SUCCESS;
        }
    };

    struct TEvUserCreated : public NActors::TEventLocal<TEvUserCreated, EvUserCreated> {
        bool    Success;

        TEvUserCreated(bool success)
            : Success(success)
        {
        }
    };

    struct TEvUserDeleted : public NActors::TEventLocal<TEvUserDeleted, EvUserDeleted> {
        bool    Success;
        TString Error;

        TEvUserDeleted(bool success, const TString& error = TString())
            : Success(success)
            , Error(error)
        {
        }
    };

    struct TEvQueueCreated : public NActors::TEventLocal<TEvQueueCreated, EvQueueCreated> {
        TString      QueueId;
        TString      ExistingQueueResourceId;
        TString      Error;
        EQueueState  State;
        bool         AlreadyExists;
        bool         Success;
        const TErrorClass* ErrorClass = nullptr;
    };

    struct TEvQueueDeleted : public NActors::TEventLocal<TEvQueueDeleted, EvQueueDeleted> {
        TQueuePath QueuePath;
        TString    Message;
        bool       Success;

        TEvQueueDeleted(const TQueuePath& path, bool success, const TString& message = TString())
            : QueuePath(path)
            , Message(message)
            , Success(success)
        {
        }

        TEvQueueDeleted(const TEvQueueDeleted& other)
            : QueuePath(other.QueuePath)
            , Message(other.Message)
            , Success(other.Success)
        {
        }
    };

    struct TEvAtomicCounterIncrementResult : public NActors::TEventLocal<TEvAtomicCounterIncrementResult, EvAtomicCounterIncrementResult> {
        bool Success;
        TString Error;
        ui64 NewValue;

        TEvAtomicCounterIncrementResult(bool success, const TString& error = TString(), ui64 newValue = 0)
            : Success(success)
            , Error(error)
            , NewValue(newValue)
        {
        }

        TEvAtomicCounterIncrementResult(const TEvAtomicCounterIncrementResult& other) = default;
    };

    // Request from a node of an old version that proxies the requests of a queue to one node.
    // Batch actions also use the response.
    struct TEvSqsRequest : public NActors::TEventPB<TEvSqsRequest, NKikimrClient::TSqsRequest, EvSqsRequest> {
        using TEventBase = NActors::TEventPB<TEvSqsRequest, NKikimrClient::TSqsRequest, EvSqsRequest>;
        using TEventBase::TEventBase;
    };

    // Response to TEvSqsRequest
    struct TEvSqsResponse : public NActors::TEventPB<TEvSqsResponse, NKikimrClient::TSqsResponse, EvSqsResponse> {
        using TEventBase = NActors::TEventPB<TEvSqsResponse, NKikimrClient::TSqsResponse, EvSqsResponse>;
        using TEventBase::TEventBase;
    };

    struct TEvGetQueueId : public NActors::TEventLocal<TEvGetQueueId, EvGetQueueId> {
        TString RequestId;
        TString UserName;
        TString CustomQueueName; // custom name in case of Yandex.Cloud mode and queue name in case of Yandex
        TString FolderId; // empty in case of Yandex mode

        TEvGetQueueId(TString requestId, TString userName, TString customQueueName, TString folderId)
            : RequestId(std::move(requestId))
            , UserName(std::move(userName))
            , CustomQueueName(std::move(customQueueName))
            , FolderId(std::move(folderId))
        {
        }
    };

    struct TEvQueueId : public NActors::TEventLocal<TEvQueueId, EvQueueId> {
        bool Exists = false;
        bool Failed = false;
        // Event processing was throttled
        bool Throttled = false;
        TString QueueId; // resource id in case of Yandex.Cloud mode and queue name in case of Yandex
        ui64 Version = 0; // last queue version registered in service actor
        ui64 ShardsCount = 0; // number of queue shards
        ui32 TablesFormat = 0;

        TEvQueueId(const bool failed = false, const bool throttled = false)
            : Failed(failed)
            , Throttled(throttled)
        {
        }

        explicit TEvQueueId(const TString& queueId, const ui64 version, const ui64 shardsCount, const ui32 tablesFormat)
            : Exists(true)
            , QueueId(queueId)
            , Version(version)
            , ShardsCount(shardsCount)
            , TablesFormat(tablesFormat)
        {
        }
    };

    struct TEvGetQueueFolderIdAndCustomName : public NActors::TEventLocal<TEvGetQueueFolderIdAndCustomName, EvGetQueueFolderIdAndCustomName> {
        TString RequestId;
        TString UserName;
        TString QueueName;

        TEvGetQueueFolderIdAndCustomName(TString requestId, TString userName, TString queueName)
            : RequestId(std::move(requestId))
            , UserName(std::move(userName))
            , QueueName(std::move(queueName))
        {
        }
    };

    struct TEvQueueFolderIdAndCustomName : public NActors::TEventLocal<TEvQueueFolderIdAndCustomName, EvQueueFolderIdAndCustomName> {
        bool Exists = false;
        bool Failed = false;
        // Event processing was throttled
        bool Throttled = false;

        TString QueueFolderId;
        TString QueueCustomName;

        TEvQueueFolderIdAndCustomName(bool failed = false, bool throttled = false)
            : Failed(failed)
            , Throttled(throttled)
        {
        }

        explicit TEvQueueFolderIdAndCustomName(TString queueFolderId, TString queueCustomName)
            : Exists(true)
            , QueueFolderId(std::move(queueFolderId))
            , QueueCustomName(std::move(queueCustomName))
        {
        }
    };

    struct TEvCountQueues : public NActors::TEventLocal<TEvCountQueues, EvCountQueues> {
        TString RequestId;
        TString UserName;
        TString FolderId;

        TEvCountQueues(TString requestId, TString userName, TString folderId)
            : RequestId(std::move(requestId))
            , UserName(std::move(userName))
            , FolderId(std::move(folderId))
        {
        }
    };

    struct TEvCountQueuesResponse : public NActors::TEventLocal<TEvCountQueuesResponse, EvCountQueuesResponse> {
        bool Failed = false;
        bool Exists = false;
        ui64 Count = 0;

        explicit TEvCountQueuesResponse(bool failed, bool exists = false, ui64 count = 0)
            : Failed(failed)
            , Exists(exists)
            , Count(count)
        {
        }
    };

    struct TEvReportProcessedRequestAttributes : public NActors::TEventLocal<TEvReportProcessedRequestAttributes, EvReportProcessedRequestAttributes> {
        TProcessedRequestAttributes Data;
    };

    struct TEvInsertQueueCounters : public NActors::TEventLocal<TEvInsertQueueCounters, EvInsertQueueCounters> {
        TEvInsertQueueCounters(const TString& user, const TString& queue, ui64 version)
            : User(user)
            , Queue(queue)
            , Version(version)
        {
        }

        TString User;
        TString Queue;
        ui64 Version;
    };

    struct TEvUserSettingsChanged : public NActors::TEventLocal<TEvUserSettingsChanged, EvUserSettingsChanged> {
        TEvUserSettingsChanged(const TString& userName, std::shared_ptr<const std::map<TString, TString>> settings,
                std::shared_ptr<const std::set<TString>> diff)
            : UserName(userName)
            , Settings(std::move(settings))
            , Diff(std::move(diff))
        {
        }

        TString UserName;
        std::shared_ptr<const std::map<TString, TString>> Settings;
        std::shared_ptr<const std::set<TString>> Diff;
    };

    struct TEvReadQueuesList : public NActors::TEventLocal<TEvReadQueuesList, EvReadQueuesList> {
    };

    struct TEvQueuesList : public NActors::TEventLocal<TEvQueuesList, EvQueuesList> {
        struct TQueueRecord {
            TString UserName;
            TString QueueName;
            TString CustomName;
            TString FolderId;
            ui32 TablesFormat = 0;
            TString DlqName;
            ui64 Version = 0;
            ui64 ShardsCount = 0;
            TInstant CreatedTimestamp;
            bool IsFifo = false;
            bool TopicCreated = false;

            bool operator<(const TQueueRecord& r) const {
                return std::tie(UserName, QueueName) < std::tie(r.UserName, r.QueueName);
            }
        };

        bool Success = true;
        std::vector<TQueueRecord> SortedQueues;

        explicit TEvQueuesList(bool success = true)
            : Success(success)
        {
        }
    };

    using TSchemePath = TVector<TString>;
    using TSchemeCacheNavigate = NSchemeCache::TSchemeCacheNavigate;

    struct TSchemeNode {
        TSchemePath Path;
        TSchemeCacheNavigate::EKind Kind = TSchemeCacheNavigate::EKind::KindUnknown;
        TInstant CreationTs = TInstant::Zero();

        THashMap<TString, TSchemeNode> Children;
    };

    struct TEvSchemeTraversalResult : public NActors::TEventLocal<TEvSchemeTraversalResult, EvSchemeTraversalResult> {
        explicit TEvSchemeTraversalResult(bool success = true)
            : Success(success)
        {
        }

        bool Success = true;
        THolder<TSchemeNode> RootHolder;
    };

    struct TEvGarbageCleaningResult : public NActors::TEventLocal<TEvGarbageCleaningResult, EvGarbageCleaningResult> {
        explicit TEvGarbageCleaningResult(bool success = true) {
            Record.Success = success;
        }

        struct TCleaningResult {
            bool Success = true;

            TString Account;
            TString HintPath;
            TVector<TString> RemovedNodes;

            TInstant StartedAt;
            TDuration Duration;
        };

        TCleaningResult Record;
    };

    struct TEvGarbageSearchResult : public NActors::TEventLocal<TEvGarbageSearchResult, EvGarbageSearchResult> {
        explicit TEvGarbageSearchResult(bool success = true)
            : Success(success)
        {
        }

        struct TGarbageHint {
            enum class EReason {
                Unknown,
                UnusedVersion,
                UnregisteredQueue
            };

            TString Account;
            TSchemeNode SchemeNode;
            EReason Reason = EReason::Unknown;
        };

        bool Success = true;
        THashMap<TString, TGarbageHint> GarbageHints;
    };
};

} // namespace NKikimr::NSQS
