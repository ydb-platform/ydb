#include "queries.h"

#include "db_queries_defs.h"

namespace NKikimr::NSQS {

extern const char* const GetQueueParamsQuery = R"__(
--!syntax_v1
DECLARE $NAME AS Utf8;
DECLARE $USER_NAME AS Utf8;

SELECT
    QueueId,
    QueueState,
    FifoQueue,
    TopicCreated,
    Shards,
    Version,
    Partitions,
    TablesFormat
FROM `%1$s/.Queues`
WHERE Account = $USER_NAME
  AND QueueName = $NAME;
)__";

extern const char* const MatchQueueAttributesQuery = R"__(
--!syntax_v1
DECLARE $QUEUE_ID_NUMBER AS Uint64;
DECLARE $QUEUE_ID_NUMBER_HASH AS Uint64;
DECLARE $NAME AS Utf8;
DECLARE $FIFO AS Bool;
DECLARE $SHARDS AS Uint64;
DECLARE $PARTITIONS AS Uint64;
DECLARE $EXPECTED_VERSION AS Uint64;
DECLARE $MAX_SIZE AS Uint64;
DECLARE $DELAY AS Uint64;
DECLARE $VISIBILITY AS Uint64;
DECLARE $RETENTION AS Uint64;
DECLARE $DLQ_TARGET_NAME AS Utf8;
DECLARE $MAX_RECEIVE_COUNT AS Uint64;
DECLARE $USER_NAME AS Utf8;
DECLARE $TAGS AS Utf8;

$queue = (
    SELECT
        QueueState,
        QueueId,
        FifoQueue,
        Shards,
        Partitions,
        DlqName,
        Version,
        Tags
    FROM `%1$s/.Queues`
    WHERE Account = $USER_NAME
      AND QueueName = $NAME
);

$attrs = (
    SELECT
        DelaySeconds,
        MaximumMessageSize,
        MessageRetentionPeriod,
        MaxReceiveCount,
        VisibilityTimeout
    FROM `%2$s/Attributes`
    WHERE )__" ATTRS_KEYS_PARAM R"__(
);

$queueExists = COALESCE(
    (SELECT QueueState FROM $queue) IN (1, 3),
    false
);
$currentVersion = COALESCE((SELECT Version FROM $queue), 0UL);
$sameVersion = $currentVersion = $EXPECTED_VERSION;
$sameParams = COALESCE(
    (SELECT Shards FROM $queue) = $SHARDS
    AND COALESCE((SELECT Tags FROM $queue), CAST("{}" AS Utf8)) = $TAGS
    AND (SELECT Partitions FROM $queue) = $PARTITIONS
    AND (SELECT FifoQueue FROM $queue) = $FIFO
    AND COALESCE((SELECT DlqName FROM $queue), CAST("" AS Utf8)) = $DLQ_TARGET_NAME,
    false
);
$sameAttributes = COALESCE(
    (SELECT DelaySeconds FROM $attrs) = $DELAY
    AND (SELECT MaximumMessageSize FROM $attrs) = $MAX_SIZE
    AND (SELECT MessageRetentionPeriod FROM $attrs) = $RETENTION
    AND (SELECT VisibilityTimeout FROM $attrs) = $VISIBILITY
    AND COALESCE((SELECT MaxReceiveCount FROM $attrs), 0UL) = $MAX_RECEIVE_COUNT,
    false
);

SELECT
    $queueExists AS exists,
    $sameVersion AS sameVersion,
    COALESCE((SELECT QueueId FROM $queue), "") AS id,
    ($queueExists AND $sameVersion AND $sameAttributes AND $sameParams) AS isSame;
)__";

} // namespace NKikimr::NSQS
