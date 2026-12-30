#include "const.h"

namespace NKikimr::NOlap::NIndexes {

bool IsSupportedBloomColumnType(const NScheme::TTypeId typeId) {
    return NScheme::NTypeIds::IsYqlType(typeId) && typeId != NScheme::NTypeIds::Json && typeId != NScheme::NTypeIds::Yson;
}

}   // namespace NKikimr::NOlap::NIndexes
