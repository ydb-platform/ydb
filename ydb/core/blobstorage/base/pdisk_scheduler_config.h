#pragma once

#include "vdisk_priorities.h"

#include <ydb/core/protos/blobstorage_pdisk_config.pb.h>

#include <util/generic/ylimits.h>
#include <util/stream/str.h>
#include <util/string/builder.h>

#include <optional>
#include <utility>

namespace NKikimr {

struct TPDiskSchedulerConfig {
    ui64 BytesSchedulerWeight = BytesSchedulerWeightDefault;
    ui64 LogWeight = LogWeightDefault;
    ui64 FreshWeight = FreshWeightDefault;
    ui64 CompWeight = CompWeightDefault;
    ui64 SyncLogWeight = SyncLogWeightDefault;
    ui64 HugeWeight = HugeWeightDefault;
    ui64 FastReadWeight = FastReadWeightDefault;
    ui64 OtherReadWeight = OtherReadWeightDefault;
    ui64 LoadWeight = LoadWeightDefault;
    ui64 LowReadWeight = LowWeightDefault;

    size_t MaxChunkReadsPerCycle = 16;
    double MaxChunkReadsDurationPerCycleMs = 0.25;
    size_t MaxChunkWritesPerCycle = 8;
    double MaxChunkWritesDurationPerCycleMs = 1;

    TString ToString(bool isMultiline) const {
        const char *x = isMultiline ? "\n " : "";
        TStringStream str;
        str << "{TPDiskSchedulerConfig" << x;
        str << " BytesSchedulerWeight# " << BytesSchedulerWeight << x;
        str << " LogWeight# " << LogWeight << x;
        str << " FreshWeight# " << FreshWeight << x;
        str << " CompWeight# " << CompWeight << x;
        str << " SyncLogWeight# " << SyncLogWeight << x;
        str << " HugeWeight# " << HugeWeight << x;
        str << " FastReadWeight# " << FastReadWeight << x;
        str << " OtherReadWeight# " << OtherReadWeight << x;
        str << " LoadWeight# " << LoadWeight << x;
        str << " LowReadWeight# " << LowReadWeight << x;
        str << " MaxChunkReadsPerCycle# " << MaxChunkReadsPerCycle << x;
        str << " MaxChunkReadsDurationPerCycleMs# " << MaxChunkReadsDurationPerCycleMs << x;
        str << " MaxChunkWritesPerCycle# " << MaxChunkWritesPerCycle << x;
        str << " MaxChunkWritesDurationPerCycleMs# " << MaxChunkWritesDurationPerCycleMs << x;
        str << "}";
        return str.Str();
    }

    std::optional<TString> Validate() const {
        const std::pair<TStringBuf, ui64> weights[] = {
            {"BytesSchedulerWeight", BytesSchedulerWeight},
            {"LogWeight", LogWeight},
            {"FreshWeight", FreshWeight},
            {"CompWeight", CompWeight},
            {"FastReadWeight", FastReadWeight},
            {"OtherReadWeight", OtherReadWeight},
            {"LoadWeight", LoadWeight},
            {"HugeWeight", HugeWeight},
            {"SyncLogWeight", SyncLogWeight},
            {"LowReadWeight", LowReadWeight},
        };
        for (const auto& [name, weight] : weights) {
            if (!weight) {
                return TStringBuilder() << name << " must be positive";
            }
        }

        if (LogWeight > Max<ui64>() - FreshWeight || LogWeight + FreshWeight > Max<ui64>() - CompWeight) {
            return "LogWeight + FreshWeight + CompWeight overflows";
        }
        // Gates can be registered after a runtime weight change. Reserve room in
        // Forseti's total for every possible ui8 owner.
        constexpr ui64 maxOwnerWeight = Max<ui64>() / (Max<ui8>() + 1);
        const ui64 bytesTotal = LogWeight + FreshWeight + CompWeight;
        // GateHugeAsync and GateHugeUser each contribute HugeWeight * bytesTotal.
        const unsigned __int128 scale = static_cast<unsigned __int128>(BytesSchedulerWeight)
            + FastReadWeight + OtherReadWeight + LoadWeight + HugeWeight + HugeWeight + SyncLogWeight;
        if (LowReadWeight > maxOwnerWeight || scale > (maxOwnerWeight - LowReadWeight) / bytesTotal) {
            return TStringBuilder() << "Scheduler weight overflow, combined gate weight per owner exceeds " << maxOwnerWeight;
        }
        return {};
    }

    std::optional<TString> Apply(const NKikimrBlobStorage::TPDiskConfig *cfg) {
        auto next = *this;
        if (cfg->HasBytesSchedulerWeight()) {
            next.BytesSchedulerWeight = cfg->GetBytesSchedulerWeight();
        }
        if (cfg->HasLogWeight()) {
            next.LogWeight = cfg->GetLogWeight();
        }
        if (cfg->HasFreshWeight()) {
            next.FreshWeight = cfg->GetFreshWeight();
        }
        if (cfg->HasCompWeight()) {
            next.CompWeight = cfg->GetCompWeight();
        }
        if (cfg->HasSyncLogWeight()) {
            next.SyncLogWeight = cfg->GetSyncLogWeight();
        }
        if (cfg->HasHugeWeight()) {
            next.HugeWeight = cfg->GetHugeWeight();
        }
        if (cfg->HasFastReadWeight()) {
            next.FastReadWeight = cfg->GetFastReadWeight();
        }
        if (cfg->HasOtherReadWeight()) {
            next.OtherReadWeight = cfg->GetOtherReadWeight();
        }
        if (cfg->HasLoadWeight()) {
            next.LoadWeight = cfg->GetLoadWeight();
        }
        if (cfg->HasLowReadWeight()) {
            next.LowReadWeight = cfg->GetLowReadWeight();
        }
        if (auto error = next.Validate()) {
            return error;
        }
        *this = next;
        return {};
    }
};

} // namespace NKikimr
