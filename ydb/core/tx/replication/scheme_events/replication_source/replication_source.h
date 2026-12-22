#pragma once

#include "topic_writer.h"

#include <ydb/core/tx/replication/scheme_events/clients/scheme_cache.h>
#include <ydb/core/tx/replication/scheme_events/clients/schemeshard.h>

#include <memory>

namespace NKikimr::NReplication::NSchemeEvents {

struct TReplicationSourceClients {
    std::shared_ptr<const ISchemeCacheClient> SchemeCache;
    std::shared_ptr<const ISchemeShardClient> SchemeShard;
    std::shared_ptr<const ITopicWriter> TopicWriter;
};

NActors::IActor* CreateReplicationSource(TReplicationSourceClients clients);

}
