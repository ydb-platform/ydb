#pragma once
#include "abstract.h"

#include <ydb/core/tx/columnshard/common/path_id.h>

namespace NKikimr::NOlap::NTxInteractions {

class TEvReadFinishedWriter: public ITxEventWriter {
private:
    YDB_READONLY_DEF(TInternalPathId, PathId);
    TTxConflicts Conflicts;

    TTxConflicts GetConflicts(ui64, const TInteractionsContext&) const override {
        return Conflicts;
    }

    virtual std::shared_ptr<ITxEvent> DoBuildEvent() override {
        return nullptr;
    }

public:
    TEvReadFinishedWriter(const TInternalPathId pathId, const TTxConflicts& conflicts)
        : PathId(pathId)
        , Conflicts(conflicts)
    {
        YDB_LOG_VERIFY(PathId);
    }
};

}   // namespace NKikimr::NOlap::NTxInteractions
