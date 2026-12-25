#include "reset_subdomain_space_reasons.h"

#include <ydb/core/tx/columnshard/columnshard_schema.h>

namespace NKikimr::NOlap {

TConclusion<std::vector<INormalizerTask::TPtr>> TResetSubDomainSpaceReasonsNormalizer::DoInit(
    const TNormalizationController& /*controller*/, NTabletFlatExecutor::TTransactionContext& txc) {
    using NColumnShard::Schema;
    // Older versions update only SubDomainOutOfSpace. Keep that block until SchemeShard confirms the causes.
    if (!GetIsDryRun()) {
        NIceDb::TNiceDb db(txc.DB);
        Schema::SaveSpecialValue(db, Schema::EValueIds::SubDomainDiskQuotaExceeded, false);
        Schema::SaveSpecialValue(db, Schema::EValueIds::SubDomainStorageSpaceExhausted, false);
    }
    return std::vector<INormalizerTask::TPtr>();
}

}   // namespace NKikimr::NOlap
