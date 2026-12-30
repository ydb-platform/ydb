#include "reset_subdomain_space_reasons.h"

#include <ydb/core/tx/columnshard/columnshard_schema.h>

namespace NKikimr::NOlap {

namespace {

class TResetSubDomainSpaceReasons: public INormalizerChanges {
public:
    bool ApplyOnExecute(NTabletFlatExecutor::TTransactionContext& txc, const TNormalizationController&) const override {
        using NColumnShard::Schema;
        // Older versions update only SubDomainOutOfSpace, so the storage flag may be stale.
        NIceDb::TNiceDb db(txc.DB);
        Schema::SaveSpecialValue(db, Schema::EValueIds::SubDomainStorageSpaceExhausted, false);
        return true;
    }

    ui64 GetSize() const override {
        return 1;
    }
};

}   // namespace

TConclusion<std::vector<INormalizerTask::TPtr>> TResetSubDomainSpaceReasonsNormalizer::DoInit(
    const TNormalizationController&, NTabletFlatExecutor::TTransactionContext&) {
    return std::vector<INormalizerTask::TPtr>{ std::make_shared<TTrivialNormalizerTask>(std::make_shared<TResetSubDomainSpaceReasons>()) };
}

}   // namespace NKikimr::NOlap
