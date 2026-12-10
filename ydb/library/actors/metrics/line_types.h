#pragma once

#include <util/datetime/base.h>
#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/system/hp_timer.h>

#include <cstring>
#include <optional>
#include <span>
#include <type_traits>

namespace NActors {

    namespace NInMemoryMetricsPrivate {
        // Bound each maintenance stage so the manager can yield to other work.
        inline constexpr ui32 MaintenanceBatchSize = 64;
    }


    struct TLabel {
        TString Name;
        TString Value;

        bool operator==(const TLabel& rhs) const noexcept;
    };

    struct TMetricPoolConfig {
        TString Name;
        TVector<TString> Prefixes;
        ui64 MemoryBytes = 0;
        ui32 ChunkSizeBytes = 4096;
        ui32 MaxLines = 0;
        // An empty path selects heap storage. Use a private tmpfs path for shmem.
        TString SharedMemoryPath;
    };

    struct TInMemoryMetricsConfig {
        ui64 MemoryBytes = 0;
        ui32 ChunkSizeBytes = 4096;
        // At capacity, a closed line and its retained history may be evicted.
        ui32 MaxLines = 0;
        // Ready chunks per line, excluding its current chunk (managed backend).
        ui32 ReserveChunks = 1;
        // Bound queued registration/snapshot/label requests before actor dispatch.
        ui32 MaxPendingRequests = 1024;
        // Target free physical chunks; refill below half this level. Zero disables.
        ui32 FreeChunkReservePercent = 5;
        TVector<TLabel> CommonLabels;
        TVector<TString> AllowedMetricPrefixes;
        TVector<TMetricPoolConfig> Pools;
    };

    struct TLineKey {
        TString Name;
        // Line identity is order-independent by labels.
        // Labels stored in TLineKey must be canonically sorted by (Name, Value).
        TVector<TLabel> Labels;

        bool operator==(const TLineKey& rhs) const noexcept;
    };

    struct TLineKeyHash {
        size_t operator()(const TLineKey& key) const noexcept;
    };

    struct TChunkView {
        ui32 ChunkId = 0;
        TInstant FirstTs;
        TInstant LastTs;
    };

    struct TInMemoryMetricsStats {
        ui64 MemoryUsedBytes = 0;
        ui64 CommittedBytes = 0;
        ui64 FreeChunks = 0;
        ui64 UsedChunks = 0;
        ui64 SealedChunks = 0;
        ui64 WritableChunks = 0;
        ui64 RetiringChunks = 0;
        ui64 Lines = 0;
        ui64 ClosedLines = 0;
        ui64 ReuseWatermark = 0;
        ui64 AppendFailuresTotal = 0;
    };

    namespace NInMemoryMetricsPrivate {
        template<class TValue>
        ui64 EncodeLineValue(const TValue& value) noexcept {
            static_assert(std::is_trivially_copyable_v<TValue>);
            static_assert(sizeof(TValue) <= sizeof(ui64));

            ui64 encoded = 0;
            std::memcpy(&encoded, &value, sizeof(TValue));
            return encoded;
        }

        template<class TValue>
        TValue DecodeLineValue(ui64 value) noexcept {
            static_assert(std::is_trivially_copyable_v<TValue>);
            static_assert(sizeof(TValue) <= sizeof(ui64));

            TValue decoded{};
            std::memcpy(&decoded, &value, sizeof(TValue));
            return decoded;
        }
    } // namespace NInMemoryMetricsPrivate

    TLineKey MakeLineKey(TStringBuf name, std::span<const TLabel> labels);
    TVector<TLabel> NormalizeCommonLabels(std::span<const TLabel> labels);

} // namespace NActors
