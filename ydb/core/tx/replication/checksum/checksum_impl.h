#pragma once

#include "checksum.h"

#include <ydb/core/tx/scheme_cache/scheme_cache.h>

namespace NKikimrTxUserProxy {
    class TTransaction;
}

namespace NKikimr::NReplication::NChecksum {

TMaybe<TChecksumSchema> GetChecksumSchema(const NSchemeCache::TSchemeCacheNavigate::TEntry& entry);
IActor* ProposeChecksum(const TActorId& parent, const TSettings& settings, TInstant deadline, NKikimrTxUserProxy::TTransaction proposal);

}
