#pragma once

#include <ydb/core/local_indexes/bloom/probability.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/helper/index_defaults.h>

#include <ydb/library/conclusion/status.h>
#include <ydb/public/lib/scheme_types/scheme_type_id.h>

#include <cmath>
#include <optional>

namespace NKikimr::NOlap::NIndexes {

bool IsSupportedBloomColumnType(NScheme::TTypeId typeId);

struct TRequestSettings {
    std::optional<double> FalsePositiveProbability;

    template <class TBloomFilterProto>
    static TRequestSettings FromProtoFilter(const TBloomFilterProto& bFilter) {
        TRequestSettings result;
        result.FalsePositiveProbability =
            bFilter.HasFalsePositiveProbability() ? std::optional<double>(bFilter.GetFalsePositiveProbability()) : std::nullopt;
        return result;
    }

    template <class TBloomFilterProto>
    void SerializeToProtoFilter(TBloomFilterProto& bFilter) const {
        if (FalsePositiveProbability) {
            bFilter.SetFalsePositiveProbability(*FalsePositiveProbability);
        }
    }

    double ResolvedFalsePositiveProbability() const {
        return FalsePositiveProbability.value_or(NDefaults::FalsePositiveProbability);
    }

    ui32 ResolvedHashesCount() const {
        return std::max<ui32>(1, static_cast<ui32>(-std::log(ResolvedFalsePositiveProbability()) / std::log(2.0)));
    }
};

inline TConclusionStatus ValidateRequest(const TRequestSettings& request) {
    const double fpp = request.ResolvedFalsePositiveProbability();
    if (!NLocalIndex::NBloom::IsValidFalsePositiveProbability(fpp)) {
        return TConclusionStatus::Fail("false_positive_probability have to be in bloom filter features as double field in interval (0, 1)");
    }

    return TConclusionStatus::Success();
}

}   // namespace NKikimr::NOlap::NIndexes
