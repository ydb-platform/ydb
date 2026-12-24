#pragma once

#include "normalizer.h"

#include <ydb/core/tx/columnshard/defs.h>
#include <ydb/core/tx/columnshard/normalizer/abstract/abstract.h>

namespace NKikimr::NColumnShard {
class TTablesManager;
}

namespace NKikimr::NOlap::NNormalizer::NCleanSubColumnsPortions {

class TCleanSubColumnsPortionsNormalizer: public TPortionsRemovalNormalizer {
public:
    static TString GetClassNameStatic() {
        return "CleanSubColumnsPortions";
    }

private:
    static inline TFactory::TRegistrator<TCleanSubColumnsPortionsNormalizer> Registrator =
        TFactory::TRegistrator<TCleanSubColumnsPortionsNormalizer>(GetClassNameStatic());

public:
    class TNormalizerResult;

public:
    virtual std::optional<ENormalizerSequentialId> DoGetEnumSequentialId() const override {
        return {};
    }

    virtual TString GetClassName() const override {
        return GetClassNameStatic();
    }

    using TPortionsRemovalNormalizer::TPortionsRemovalNormalizer;

    virtual INormalizerTask::TPtr BuildTask(
        std::vector<TPortionDataAccessor>&& portions, std::shared_ptr<THashMap<ui64, ISnapshotSchema::TPtr>> schemas) const override;
};

}   // namespace NKikimr::NOlap::NNormalizer::NCleanSubColumnsPortions
