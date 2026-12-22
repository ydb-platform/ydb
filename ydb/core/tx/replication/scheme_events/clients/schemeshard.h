#pragma once

#include "call_result.h"

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/library/actors/async/async.h>

namespace NKikimr::NReplication::NSchemeEvents {

class ISchemeShardClient {
public:
    using TReadTxEventsResult = TCallResult<NKikimrScheme::TEvTxEventsBatch>;
    using TFindPathResult = TCallResult<bool>;

    virtual ~ISchemeShardClient() = default;

    virtual NActors::async<TReadTxEventsResult> ReadTxEvents(ui64 confirmedSeqNo, ui64 maxBatchSize) const = 0;
    virtual NActors::async<TFindPathResult> FindPath(TPathId pathId) const = 0;
};

class TSchemeShardClient final : public ISchemeShardClient {
public:
    explicit TSchemeShardClient(ui64 tabletId);

    NActors::async<TReadTxEventsResult> ReadTxEvents(ui64 confirmedSeqNo, ui64 maxBatchSize) const override;
    NActors::async<TFindPathResult> FindPath(TPathId pathId) const override;

private:
    const ui64 TabletId;
};

}
