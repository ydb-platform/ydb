#pragma once

#include <util/system/defaults.h>

namespace NKikimr::NSQS {

enum EQueryId {
    LIST_QUEUES_ID,
    SET_QUEUE_ATTRIBUTES_ID,
    INTERNAL_GET_QUEUE_ATTRIBUTES_ID,
    LIST_DEAD_LETTER_SOURCE_QUEUES_ID,
    GET_USER_SETTINGS_ID,
    GET_QUEUES_LIST_ID,
    TAG_QUEUE_ID,

    QUERY_VECTOR_SIZE,
};

} // namespace NKikimr::NSQS
