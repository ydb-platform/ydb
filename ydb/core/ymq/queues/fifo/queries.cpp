#include "queries.h"
#include <ydb/core/ymq/base/constants.h>
#include <ydb/core/ymq/queues/common/db_queries_defs.h>

#include <ydb/core/ymq/actor/cfg/cfg.h>

#include <ydb/core/ymq/actor/cloud_events/cloud_events.h>

namespace NKikimr::NSQS {
namespace {

const char* const SetQueueAttributesQuery = R"__(
--!syntax_v1
DECLARE $QUEUE_ID_NUMBER AS Uint64;
DECLARE $QUEUE_ID_NUMBER_HASH AS Uint64;
DECLARE $DELAY AS Uint64?;
DECLARE $RETENTION AS Uint64?;
DECLARE $VISIBILITY AS Uint64?;
DECLARE $WAIT AS Uint64?;
DECLARE $MAX_MESSAGE_SIZE AS Uint64?;
DECLARE $CONTENT_BASED_DEDUPLICATION AS Bool?;
DECLARE $MAX_RECEIVE_COUNT AS Uint64?;
DECLARE $DLQ_TARGET_ARN AS Utf8?;
DECLARE $DLQ_TARGET_NAME AS Utf8?;
DECLARE $USER_NAME AS Utf8;

UPDATE `%2$s/Attributes`
SET
    DelaySeconds = COALESCE($DELAY, DelaySeconds),
    MessageRetentionPeriod = COALESCE($RETENTION, MessageRetentionPeriod),
    ReceiveMessageWaitTime = COALESCE($WAIT, ReceiveMessageWaitTime),
    VisibilityTimeout = COALESCE($VISIBILITY, VisibilityTimeout),
    MaximumMessageSize = COALESCE($MAX_MESSAGE_SIZE, MaximumMessageSize),
    MaxReceiveCount = COALESCE($MAX_RECEIVE_COUNT, MaxReceiveCount),
    DlqName = COALESCE($DLQ_TARGET_NAME, DlqName),
    DlqArn = COALESCE($DLQ_TARGET_ARN, DlqArn),
    ContentBasedDeduplication = COALESCE($CONTENT_BASED_DEDUPLICATION, ContentBasedDeduplication)
WHERE )__" ATTRS_KEYS_PARAM R"__(;

UPDATE `%1$s/.Queues`
SET DlqName = COALESCE($DLQ_TARGET_NAME, DlqName)
WHERE Account = $USER_NAME
  AND QueueName = CAST("%3$s" AS Utf8);
)__";

const char* const InternalGetQueueAttributesQuery = R"__(
--!syntax_v1
DECLARE $QUEUE_ID_NUMBER AS Uint64;
DECLARE $QUEUE_ID_NUMBER_HASH AS Uint64;
DECLARE $NAME AS Utf8;
DECLARE $USER_NAME AS Utf8;

SELECT
    ContentBasedDeduplication,
    DelaySeconds,
    FifoQueue,
    MaximumMessageSize,
    MessageRetentionPeriod,
    ReceiveMessageWaitTime,
    MaxReceiveCount,
    DlqName,
    DlqArn,
    VisibilityTimeout,
    ShowDetailedCountersDeadline
FROM `%2$s/Attributes`
WHERE )__" ATTRS_KEYS_PARAM R"__(;

SELECT
    CreatedTimestamp,
    TopicCreated,
    CASE
        WHEN Tags IS NULL OR Tags = CAST("" AS Utf8) THEN CAST("{}" AS Utf8)
        ELSE Tags
    END AS Tags
FROM `%1$s/.Queues`
WHERE Account = $USER_NAME
  AND QueueName = $NAME;
)__";

TString GenerateTagQueueQuery() {
    bool isCloudEventsEnabled = Cfg().HasCloudEventsConfig() && Cfg().GetCloudEventsConfig().GetEnableCloudEvents();
    TString result = R"__(
--!syntax_v1
DECLARE $NAME AS Utf8;
DECLARE $USER_NAME AS Utf8;
DECLARE $TAGS AS Utf8;
DECLARE $OLD_TAGS AS Utf8;
)__";

    if (isCloudEventsEnabled) {
        result += R"__(
DECLARE $CLOUD_EVENT_NOW AS Uint64;
DECLARE $CLOUD_EVENT_ID AS Uint64;
DECLARE $CLOUD_EVENT_TYPE AS Utf8;
DECLARE $CLOUD_EVENT_CLOUD_ID AS Utf8;
DECLARE $CLOUD_EVENT_FOLDER_ID AS Utf8;
DECLARE $CLOUD_EVENT_USER_SID AS Utf8;
DECLARE $CLOUD_EVENT_USER_MASKED_TOKEN AS Utf8;
DECLARE $CLOUD_EVENT_AUTHTYPE AS Utf8;
DECLARE $CLOUD_EVENT_PEERNAME AS Utf8;
DECLARE $CLOUD_EVENT_REQUEST_ID AS Utf8;
)__";
    }

    result += R"__(
$current = (
    SELECT
        CASE
            WHEN Tags IS NULL OR Tags = CAST("" AS Utf8) THEN CAST("{}" AS Utf8)
            ELSE Tags
        END AS Tags,
        COALESCE(CustomQueueName, CAST("{}" AS Utf8)) AS CustomQueueName
    FROM `%1$s/.Queues`
    WHERE Account = $USER_NAME
      AND QueueName = $NAME
);

$updated = COALESCE((SELECT Tags FROM $current), CAST("{}" AS Utf8)) = $OLD_TAGS;

UPDATE `%1$s/.Queues`
SET Tags = $TAGS
WHERE Account = $USER_NAME
  AND QueueName = $NAME
  AND $updated;
)__";

    if (isCloudEventsEnabled) {
        result += TStringBuilder() << R"__(
UPSERT INTO `%1$s/)__" << NCloudEvents::TProcessor::EventTableName << R"__(`
SELECT
    $CLOUD_EVENT_NOW AS CreatedAt,
    $CLOUD_EVENT_ID AS Id,
    (SELECT CustomQueueName FROM $current) AS QueueName,
    $CLOUD_EVENT_TYPE AS Type,
    $CLOUD_EVENT_CLOUD_ID AS CloudId,
    $CLOUD_EVENT_FOLDER_ID AS FolderId,
    $NAME AS ResourceId,
    $CLOUD_EVENT_USER_SID AS UserSID,
    $CLOUD_EVENT_USER_MASKED_TOKEN AS MaskedToken,
    $CLOUD_EVENT_AUTHTYPE AS AuthType,
    $CLOUD_EVENT_PEERNAME AS PeerName,
    $CLOUD_EVENT_REQUEST_ID AS RequestId,
    $TAGS AS Labels
FROM $current
WHERE $updated;
)__";
    }

    result += R"__(
SELECT $updated AS updated;
)__";

    return result;
}

const char* const ListQueuesQuery = R"__(
--!syntax_v1
DECLARE $FOLDERID AS Utf8;
DECLARE $USER_NAME AS Utf8;
DECLARE $FROM_QUEUE AS Utf8;

SELECT
    QueueName,
    QueueId,
    QueueState,
    FifoQueue,
    CreatedTimestamp,
    CustomQueueName,
    FolderId,
    MasterTabletId,
    Version,
    Shards,
    TablesFormat
FROM `%1$s/.Queues`
WHERE Account = $USER_NAME
  AND QueueName > $FROM_QUEUE
  AND (QueueState = 1 OR QueueState = 3)
  AND ($FOLDERID = CAST("" AS Utf8) OR FolderId = $FOLDERID)
ORDER BY QueueName;
)__";

const char* const ListDeadLetterSourceQueuesQuery = R"__(
--!syntax_v1
DECLARE $FOLDERID AS Utf8;
DECLARE $USER_NAME AS Utf8;
DECLARE $FROM_QUEUE AS Utf8;

$dlq = (
    SELECT QueueName, CustomQueueName
    FROM `%1$s/.Queues`
    WHERE Account = $USER_NAME
      AND QueueName = CAST("%3$s" AS Utf8)
);

$dlqName = IF(
    $FOLDERID = CAST("" AS Utf8),
    (SELECT QueueName FROM $dlq),
    (SELECT CustomQueueName FROM $dlq)
);

SELECT
    QueueName,
    CustomQueueName
FROM `%1$s/.Queues`
WHERE Account = $USER_NAME
  AND QueueName > $FROM_QUEUE
  AND (QueueState = 1 OR QueueState = 3)
  AND ($FOLDERID = CAST("" AS Utf8) OR FolderId = $FOLDERID)
  AND $dlqName IS NOT NULL
  AND $dlqName != CAST("" AS Utf8)
  AND DlqName = $dlqName
ORDER BY QueueName;
)__";

} // namespace

const char* GetFifoQueryById(size_t id) {
    switch (id) {
        case LIST_QUEUES_ID:
            return ListQueuesQuery;
        case SET_QUEUE_ATTRIBUTES_ID:
            return SetQueueAttributesQuery;
        case INTERNAL_GET_QUEUE_ATTRIBUTES_ID:
            return InternalGetQueueAttributesQuery;
        case LIST_DEAD_LETTER_SOURCE_QUEUES_ID:
            return ListDeadLetterSourceQueuesQuery;
        case TAG_QUEUE_ID: {
            const static TString s = GenerateTagQueueQuery();
            return s.c_str();
        }
    }

    return nullptr;
}

} // namespace NKikimr::NSQS
