#pragma once

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/mon.h>

namespace NKikimr::NColumnShard {

class TColumnShard;

// Handles page=portions&action=download. Sends the HTTP response itself.
bool TryHandlePortionDownload(TColumnShard& shard, const NActors::NMon::TEvRemoteHttpInfo::TPtr& ev, const NActors::TActorContext& ctx);

}   // namespace NKikimr::NColumnShard
