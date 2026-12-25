#pragma once

#include "topic_reader.h"

namespace NKikimr::NReplication::NService {

inline IActor* CreateRemoteTopicReader(const TActorId& ydbProxy, const TEvYdbProxy::TTopicReaderSettings& opts) {
    return CreateRemoteTopicReader(std::make_shared<const TActorId>(ydbProxy), opts);
}

}
