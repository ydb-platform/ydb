#include "queries.h"
#include <ydb/core/ymq/base/constants.h>
#include <ydb/core/ymq/queues/common/db_queries_defs.h>

#include <ydb/core/ymq/actor/cfg/cfg.h>

#include <util/string/builder.h>

#include <ydb/core/ymq/actor/cloud_events/cloud_events.h>

namespace NKikimr::NSQS {
namespace {

const char* const SetQueueAttributesQuery = R"__(
    (
        (let queueIdNumber              (Parameter 'QUEUE_ID_NUMBER (DataType 'Uint64)))
        (let queueIdNumberHash          (Parameter 'QUEUE_ID_NUMBER_HASH (DataType 'Uint64)))
        (let shard                      (Parameter 'SHARD  (DataType ')__" SHARD_TYPE_PARAM R"__()))
        (let queueIdNumberAndShardHash  (Parameter 'QUEUE_ID_NUMBER_AND_SHARD_HASH (DataType 'Uint64)))

        (let queueIdNumber      (Parameter 'QUEUE_ID_NUMBER (DataType 'Uint64)))
        (let queueIdNumberHash  (Parameter 'QUEUE_ID_NUMBER_HASH (DataType 'Uint64)))
        (let delay           (Parameter 'DELAY             (OptionalType (DataType 'Uint64))))
        (let retention       (Parameter 'RETENTION         (OptionalType (DataType 'Uint64))))
        (let visibility      (Parameter 'VISIBILITY        (OptionalType (DataType 'Uint64))))
        (let wait            (Parameter 'WAIT              (OptionalType (DataType 'Uint64))))
        (let maxMessageSize  (Parameter 'MAX_MESSAGE_SIZE  (OptionalType (DataType 'Uint64))))
        (let maxReceiveCount (Parameter 'MAX_RECEIVE_COUNT (OptionalType (DataType 'Uint64))))
        (let dlqArn          (Parameter 'DLQ_TARGET_ARN    (OptionalType (DataType 'Utf8String))))
        (let dlqName         (Parameter 'DLQ_TARGET_NAME   (OptionalType (DataType 'Utf8String))))
        (let userName        (Parameter 'USER_NAME         (DataType 'Utf8String)))

        (let attrsTable ')__" QUEUE_TABLES_FOLDER_PARAM R"__(/Attributes)

        (let attrsRow '(
            )__" ATTRS_KEYS_PARAM R"__())
        (let attrsSelect '(
            'DelaySeconds
            'MessageRetentionPeriod
            'ReceiveMessageWaitTime
            'VisibilityTimeout
            'MaximumMessageSize
            'DlqName
            'DlqArn
            'MaxReceiveCount))
        (let attrsRead (SelectRow attrsTable attrsRow attrsSelect))

        (let attrsUpdate '(
            '('DelaySeconds (Coalesce delay (Member attrsRead 'DelaySeconds)))
            '('MessageRetentionPeriod (Coalesce retention (Member attrsRead 'MessageRetentionPeriod)))
            '('ReceiveMessageWaitTime (Coalesce wait (Member attrsRead 'ReceiveMessageWaitTime)))
            '('VisibilityTimeout (Coalesce visibility (Member attrsRead 'VisibilityTimeout)))
            '('MaxReceiveCount (Coalesce maxReceiveCount (Member attrsRead 'MaxReceiveCount)))
            '('DlqName (Coalesce dlqName (Member attrsRead 'DlqName)))
            '('DlqArn (Coalesce dlqArn (Member attrsRead 'DlqArn)))
            '('MaximumMessageSize (Coalesce maxMessageSize (Member attrsRead 'MaximumMessageSize)))))

        (let queuesTable ')__" ROOT_PARAM R"__(/.Queues)
        (let queuesRow '(
            '('Account   userName)
            '('QueueName (Utf8String '")__" QUEUE_NAME_PARAM R"__("))))

        (let queuesRowSelect '(
            'DlqName))

        (let queuesRowRead (SelectRow queuesTable queuesRow queuesRowSelect))

        (let queuesRowUpdate '(
            '('DlqName (Coalesce dlqName (Member queuesRowRead 'DlqName)))))

        (return (AsList
            (UpdateRow attrsTable attrsRow attrsUpdate)
            (UpdateRow queuesTable queuesRow queuesRowUpdate)))
    )
)__";

const char* const InternalGetQueueAttributesQuery = R"__(
    (
        (let queueIdNumber      (Parameter 'QUEUE_ID_NUMBER (DataType 'Uint64)))
        (let queueIdNumberHash  (Parameter 'QUEUE_ID_NUMBER_HASH (DataType 'Uint64)))
        (let name     (Parameter 'NAME (DataType 'Utf8)))
        (let userName (Parameter 'USER_NAME (DataType 'Utf8)))

        (let attrsTable ')__" QUEUE_TABLES_FOLDER_PARAM R"__(/Attributes)

        (let attrsRow '(
            )__" ATTRS_KEYS_PARAM R"__())
        (let attrsSelect '(
            'ContentBasedDeduplication
            'DelaySeconds
            'FifoQueue
            'MaximumMessageSize
            'MessageRetentionPeriod
            'ReceiveMessageWaitTime
            'MaxReceiveCount
            'DlqName
            'DlqArn
            'VisibilityTimeout
            'ShowDetailedCountersDeadline))

        (let attrsRead (SelectRow attrsTable attrsRow attrsSelect))

        (let queuesTable ')__" ROOT_PARAM R"__(/.Queues)
        (let queuesRow '(
            '('Account userName)
            '('QueueName (Utf8String '")__" QUEUE_NAME_PARAM R"__("))))
        (let queuesRowSelect '('QueueName 'Tags 'CreatedTimestamp))
        (let queuesRowRead (SelectRow queuesTable queuesRow queuesRowSelect))

        (let tags
            (If (Not (Exists attrsRead))
                (Utf8 '"{}")
                (block '(
                    (let str (Coalesce (Member queuesRowRead 'Tags) (Utf8 '"{}")))
                    (return (If (Equal (Utf8 '"") str)
                                (Utf8 '"{}")
                                str))))))

        (return (AsList
            (SetResult 'queueExists (Exists attrsRead))
            (SetResult 'attrs attrsRead)
            (SetResult 'createdTimestamp (Member queuesRowRead 'CreatedTimestamp))
            (SetResult 'tags tags)))
    )
)__";

TString GenerateTagQueueQuery() {
    bool isCloudEventsEnabled = Cfg().HasCloudEventsConfig() && Cfg().GetCloudEventsConfig().GetEnableCloudEvents();
    TString result = R"__(
        (
            (let name     (Parameter 'NAME (DataType 'Utf8)))
            (let userName (Parameter 'USER_NAME (DataType 'Utf8)))
            (let tags     (Parameter 'TAGS (DataType 'Utf8)))
            (let oldTags  (Parameter 'OLD_TAGS (DataType 'Utf8)))

            (let queuesTable ')__" ROOT_PARAM R"__(/.Queues)

            (let queuesRow '(
                '('Account userName)
                '('QueueName (Utf8 '")__" QUEUE_NAME_PARAM R"__("))))

            (let queuesSelect '(
                'CustomQueueName
                'Tags))

            (let queuesRead (SelectRow queuesTable queuesRow queuesSelect))
    )__";

    if (isCloudEventsEnabled) {
        result += R"__(
                (let cloudEventsCreatedAt               (Parameter 'CLOUD_EVENT_NOW (DataType 'Uint64)))
                (let cloudEventsId                      (Parameter 'CLOUD_EVENT_ID (DataType 'Uint64)))
                (let cloudEventsQueueName               (Coalesce (Member queuesRead 'CustomQueueName) (Utf8 '"{}")))
                (let cloudEventsType                    (Parameter 'CLOUD_EVENT_TYPE (DataType 'Utf8)))
                (let cloudEventsCloudId                 (Parameter 'CLOUD_EVENT_CLOUD_ID (DataType 'Utf8)))
                (let cloudEventsFolderId                (Parameter 'CLOUD_EVENT_FOLDER_ID (DataType 'Utf8)))
                (let cloudEventsResourceId              (Parameter 'NAME (DataType 'Utf8)))
                (let cloudEventsUserSID                 (Parameter 'CLOUD_EVENT_USER_SID (DataType 'Utf8)))
                (let cloudEventsMaskedToken             (Parameter 'CLOUD_EVENT_USER_MASKED_TOKEN (DataType 'Utf8)))
                (let cloudEventsAuthType                (Parameter 'CLOUD_EVENT_AUTHTYPE (DataType 'Utf8)))
                (let cloudEventsPeerName                (Parameter 'CLOUD_EVENT_PEERNAME (DataType 'Utf8)))
                (let cloudEventsRequestId               (Parameter 'CLOUD_EVENT_REQUEST_ID (DataType 'Utf8)))
                (let cloudEventsQueueTags               (Parameter 'TAGS (DataType 'Utf8)))
        )__";

        result += TStringBuilder() << "(let cloudEventsTable '/" << ROOT_PARAM << "/" << NCloudEvents::TProcessor::EventTableName << ")";

        result += R"__(
                (let cloudEventsRow '(
                    '('CreatedAt cloudEventsCreatedAt)
                    '('Id cloudEventsId)))

                (let cloudEventsUpdate '(
                    '('QueueName cloudEventsQueueName)
                    '('Type cloudEventsType)
                    '('CloudId cloudEventsCloudId)
                    '('FolderId cloudEventsFolderId)
                    '('ResourceId cloudEventsResourceId)
                    '('UserSID cloudEventsUserSID)
                    '('MaskedToken cloudEventsMaskedToken)
                    '('AuthType cloudEventsAuthType)
                    '('PeerName cloudEventsPeerName)
                    '('RequestId cloudEventsRequestId)
                    '('Labels cloudEventsQueueTags)))
        )__";
    }

    result += R"__(
            (let curTags
                (block '(
                    (let str (Coalesce (Member queuesRead 'Tags) (Utf8 '"{}")))
                    (return (If (Equal (Utf8 '"") str)
                                (Utf8 '"{}")
                                str)))))

            (let queuesRowUpdate '(
                '('Tags tags)))

            (return
                (If (Equal oldTags curTags)
                    (AsList
                        (UpdateRow queuesTable queuesRow queuesRowUpdate)
    )__";

    if (isCloudEventsEnabled) {
        result += R"__(
                            (UpdateRow cloudEventsTable cloudEventsRow cloudEventsUpdate)
        )__";
    }

    result += R"__(
                        (SetResult 'updated (Bool 'true))
                    )

                    (AsList
                        (SetResult 'updated (Bool 'false))
                    )
                )
            )
        )
    )__";

    return result;
}

const char* const ListQueuesQuery = R"__(
    (
        (let folderId (Parameter 'FOLDERID  (DataType 'Utf8String)))
        (let userName (Parameter 'USER_NAME (DataType 'Utf8String)))

        (let queuesTable ')__" ROOT_PARAM R"__(/.Queues)

        (let skipFolderIdFilter (Equal folderId (Utf8String '"")))

        (let queuesRange '(
            '('Account userName userName)
            '('QueueName (Utf8String '"") (Void))))
        (let queueSelect '('QueueName 'QueueId 'QueueState 'FifoQueue 'CreatedTimestamp 'CustomQueueName 'FolderId 'MasterTabletId 'Version 'Shards 'TablesFormat))
        (let queues (Member (SelectRange queuesTable queuesRange queueSelect '()) 'List))

        (let filtered (Filter queues (lambda '(item) (block '(
            (return (Coalesce
                (And
                    (Or
                        (Equal (Member item 'QueueState) (Uint64 '1))
                        (Equal (Member item 'QueueState) (Uint64 '3)))
                    (Or
                        (Equal (Member item 'FolderId) folderId)
                        skipFolderIdFilter))
                (Bool 'false)))
        )))))

        (return (AsList
            (SetResult 'queues filtered)))
    )
)__";

const char* const ListDeadLetterSourceQueuesQuery = R"__(
     (
        (let folderId (Parameter 'FOLDERID  (DataType 'Utf8String)))
        (let userName (Parameter 'USER_NAME (DataType 'Utf8String)))

        (let queuesTable ')__" ROOT_PARAM R"__(/.Queues)

        (let queuesRow '(
            '('Account userName)
            '('QueueName (Utf8String '")__" QUEUE_NAME_PARAM R"__("))))

        (let queuesRowSelect '(
            'QueueName
            'CustomQueueName))

        (let queuesRowRead (SelectRow queuesTable queuesRow queuesRowSelect))

        (let skipFolderIdFilter (Equal folderId (Utf8String '"")))

        (let dlqName
            (If skipFolderIdFilter (Member queuesRowRead 'QueueName) (Coalesce (Member queuesRowRead 'CustomQueueName) (Utf8String '""))))

        (let queuesRange '(
            '('Account userName userName)
            '('QueueName (Utf8String '"") (Void))))
        (let queueSelect '('QueueName 'QueueState 'FolderId 'DlqName 'CustomQueueName))
        (let queues (Member (SelectRange queuesTable queuesRange queueSelect '()) 'List))

        (let filtered (Filter queues (lambda '(item) (block '(
            (return (Coalesce
                (And
                    (And
                        (Or
                            (Equal (Member item 'QueueState) (Uint64 '1))
                            (Equal (Member item 'QueueState) (Uint64 '3)))
                        (Or
                            (Equal (Member item 'FolderId) folderId)
                            skipFolderIdFilter))
                     (Equal (Member item 'DlqName) dlqName))
                (Bool 'false)))
        )))))

        (return (AsList
            (SetResult 'queues filtered)))
    )
)__";

const char* const GetUserSettingsQuery = R"__(
    (
        (let fromUser  (Parameter 'FROM_USER  (DataType 'Utf8String)))
        (let fromName  (Parameter 'FROM_NAME  (DataType 'Utf8String)))
        (let batchSize (Parameter 'BATCH_SIZE (DataType 'Uint64)))

        (let settingsTable ')__" ROOT_PARAM R"__(/.Settings)

        (let range '(
            '('Account fromUser (Void))
            '('Name fromName (Void))))
        (let settingsSelect '(
            'Account
            'Name
            'Value))
        (let settingsResult (SelectRange settingsTable range settingsSelect '('('"ItemsLimit" batchSize))))
        (let settings (Member settingsResult 'List))
        (let truncated (Coalesce (Member settingsResult 'Truncated) (Bool 'false)))

        (return (Extend
            (AsList (SetResult 'settings settings))
            (AsList (SetResult 'truncated truncated))
        ))
    )
)__";

const char* const GetQueuesListQuery = R"__(
    (
        (let fromUser  (Parameter 'FROM_USER  (DataType 'Utf8String)))
        (let fromQueue (Parameter 'FROM_QUEUE (DataType 'Utf8String)))
        (let batchSize (Parameter 'BATCH_SIZE (DataType 'Uint64)))

        (let queuesTable ')__" ROOT_PARAM R"__(/.Queues)

        (let range '(
            '('Account fromUser (Void))
            '('QueueName fromQueue (Void))))
        (let queuesSelect '(
            'Account
            'QueueName
            'QueueState
            'FifoQueue
            'TopicCreated
            'CreatedTimestamp
            'CustomQueueName
            'DlqName
            'FolderId
            'MasterTabletId
            'Version
            'Shards
            'TablesFormat))
        (let queuesResult (SelectRange queuesTable range queuesSelect '('('"ItemsLimit" batchSize))))
        (let queues (Member queuesResult 'List))
        (let truncated (Coalesce (Member queuesResult 'Truncated) (Bool 'false)))

        (return (Extend
            (AsList (SetResult 'queues queues))
            (AsList (SetResult 'truncated truncated))
        ))
    )
)__";


} // namespace

const char* GetStdQueryById(size_t id) {
    switch (id) {
        case LIST_QUEUES_ID:
            return ListQueuesQuery;
        case SET_QUEUE_ATTRIBUTES_ID:
            return SetQueueAttributesQuery;
        case INTERNAL_GET_QUEUE_ATTRIBUTES_ID:
            return InternalGetQueueAttributesQuery;
        case LIST_DEAD_LETTER_SOURCE_QUEUES_ID:
            return ListDeadLetterSourceQueuesQuery;
        case GET_USER_SETTINGS_ID:
            return GetUserSettingsQuery;
        case GET_QUEUES_LIST_ID:
            return GetQueuesListQuery;
        case TAG_QUEUE_ID: {
            const static TString s = GenerateTagQueueQuery();
            return s.c_str();
        }
    }

    return nullptr;
}

} // namespace NKikimr::NSQS
