#pragma once
#include <ydb/core/protos/kqp.pb.h>

namespace NKikimr::NKqp {

enum class ETableReadType {
    Other = 0,
    Scan = 1,
    FullScan = 2,
};

bool IsSqlQuery(const NKikimrKqp::EQueryType& queryType);

// The compiled plan uses typed sink settings. Persisted script graphs keep the
// legacy representation so they can also be restored by older nodes.
// TODO(#60562): Retire the encoder first, then the decoder once legacy graphs are gone.
void DecodeLegacyInternalSinks(NKqpProto::TKqpPhyQuery& query);
void EncodeLegacyInternalSinks(NKikimrKqp::TQueryPhysicalGraph& graph);

} // namespace NKikimr::NKqp
