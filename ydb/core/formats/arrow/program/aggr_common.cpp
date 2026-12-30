#include "aggr_common.h"

#include <ydb/library/actors/core/log.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NSSA::NAggregation {

EAggregate TAggregationsHelper::GetSecondaryAggregationId(const EAggregate aggr) {
    switch (aggr) {
        case EAggregate::Unspecified:
<<<<<<< HEAD
            AFL_VERIFY(false);
=======
            YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        case EAggregate::Min:
        case EAggregate::Max:
        case EAggregate::Sum:
        case EAggregate::Some:
            return aggr;
        case EAggregate::NumRows:
        case EAggregate::Count:
            return EAggregate::Sum;
    }
}

}   // namespace NKikimr::NArrow::NSSA::NAggregation
