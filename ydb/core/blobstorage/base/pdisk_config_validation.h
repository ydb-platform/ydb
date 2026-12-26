#pragma once

#include "pdisk_scheduler_config.h"

#include <util/generic/string.h>
#include <util/string/builder.h>

#include <optional>

namespace NKikimr {

inline std::optional<TString> ValidatePDiskSlotConfig(
        const NKikimrBlobStorage::TPDiskConfig& config,
        TStringBuf context) {
    const bool hasExpectedSlotCount = config.HasExpectedSlotCount() && config.GetExpectedSlotCount();
    const bool hasSlotSizeInUnits = config.HasSlotSizeInUnits() && config.GetSlotSizeInUnits();
    const bool hasExpectedSlotSize = config.HasExpectedSlotSize() && config.GetExpectedSlotSize();
    const bool hasMaxSlots = config.HasMaxSlots() && config.GetMaxSlots();

    if (hasExpectedSlotSize && (hasExpectedSlotCount || hasSlotSizeInUnits)) {
        return TStringBuilder() << context
            << " ExpectedSlotSize is mutually exclusive with ExpectedSlotCount and SlotSizeInUnits"
            << " in PDiskConfig";
    }

    if (hasExpectedSlotSize && !hasMaxSlots) {
        return TStringBuilder() << context
            << " ExpectedSlotSize requires MaxSlots"
            << " in PDiskConfig";
    }

    if (hasMaxSlots && !hasExpectedSlotSize) {
        return TStringBuilder() << context
            << " MaxSlots requires ExpectedSlotSize"
            << " in PDiskConfig";
    }

    return {};
}

inline std::optional<TString> ValidatePDiskSchedulerConfig(
        const NKikimrBlobStorage::TPDiskConfig& config,
        TStringBuf context) {
    if (auto error = TPDiskSchedulerConfig{}.Apply(&config)) {
        return TStringBuilder() << context << " " << *error << " in PDiskConfig";
    }
    return {};
}

inline std::optional<TString> ValidatePDiskConfig(
        const NKikimrBlobStorage::TPDiskConfig& config,
        TStringBuf context) {
    if (auto error = ValidatePDiskSlotConfig(config, context)) {
        return error;
    }
    return ValidatePDiskSchedulerConfig(config, context);
}

} // namespace NKikimr
