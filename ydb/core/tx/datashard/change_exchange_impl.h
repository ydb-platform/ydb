#pragma once

#include "defs.h"
#include "change_exchange_helpers.h"

namespace NKikimr {
namespace NDataShard {

IActor* CreateAsyncIndexChangeSender(const TDataShardId& dataShard, const TTableId& userTableId, const TPathId& indexPathId);
<<<<<<< HEAD
IActor* CreateCdcStreamChangeSender(const TDataShardId& dataShard, const TPathId& streamPathId);
=======
IActor* CreateCdcStreamChangeSender(const TDataShardId& dataShard, const TPathId& streamPathId, const TUserTable::TCdcStream& stream, const TSerializedTableRange& shardKeyRange);
>>>>>>> ac04c749cf9 (feat datashard : route key range CDC records by the table key (#60831))
IActor* CreateIncrRestoreChangeSender(const TActorId& changeServerActor, const TDataShardId& dataShard, const TTableId& userTableId, const TPathId& restoreTargetPathId);

} // NDataShard
} // NKikimr
