#include "reset_subdomain_space_reasons.h"

#include <ydb/core/tx/columnshard/columnshard_schema.h>

namespace NKikimr::NOlap {

namespace {

class TResetSubDomainSpaceReasons: public INormalizerChanges {
public:
    bool ApplyOnExecute(NTabletFlatExecutor::TTransactionContext& txc, const TNormalizationController&) const override {
        using NColumnShard::Schema;
        // Older versions update only SubDomainOutOfSpace. Keep that block until SchemeShard confirms the causes.
        NIceDb::TNiceDb db(txc.DB);
        Schema::SaveSpecialValue(db, Schema::EValueIds::SubDomainDiskQuotaExceeded, false);
        Schema::SaveSpecialValue(db, Schema::EValueIds::SubDomainStorageSpaceExhausted, false);
        return true;
    }

    ui64 GetSize() const override {
        return 2;
    }
};

}   // namespace

TConclusion<std::vector<INormalizerTask::TPtr>> TResetSubDomainSpaceReasonsNormalizer::DoInit(
    const TNormalizationController&, NTabletFlatExecutor::TTransactionContext&) {
    return std::vector<INormalizerTask::TPtr>{ std::make_shared<TTrivialNormalizerTask>(std::make_shared<TResetSubDomainSpaceReasons>()) };
}

}   // namespace NKikimr::NOlap
