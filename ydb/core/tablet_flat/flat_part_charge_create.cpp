#include "flat_part_charge_create.h"
#include "flat_part_charge_btree_index.h"
#include "flat_part_charge_flat_index.h"

namespace NKikimr::NTable {

THolder<ICharge> CreateCharge(IPages *env, const TPart &part, TTagsRef tags, bool includeHistory, ui64 flags) {
    if (part.IndexPages.HasBTree()) {
        return MakeHolder<TChargeBTreeIndex>(env, part, tags, includeHistory, flags);
    } else {
        return MakeHolder<TChargeFlatIndex>(env, part, tags, includeHistory, flags);
    }
}

}
