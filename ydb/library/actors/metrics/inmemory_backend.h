#pragma once

#include "line_read.h"
#include "line_types.h"
#include "line_write.h"
#include "line_storage.h"

#include <functional>
#include <memory>

namespace NActors {
    template<class TFrontend>
    class TLine;

    struct TUncompressedLineStorage;
    template<class TValue, class TStoragePolicy>
    struct TRawLineFrontend;
    template<class TValue, class TStoragePolicy>
    struct TOnChangeLineFrontend;

    struct TMetricPoolUsage {
        TString Name;
        ui32 ChunkSize;
        ui32 TotalChunks;
        ui32 FreeChunks;
        ui32 MaxLines;
    };

    class TInMemoryMetricsBackend {
    public:
        explicit TInMemoryMetricsBackend(TInMemoryMetricsConfig config, std::function<void()> notify = {});

        // Manager actor only (or one test owner thread). Begin before draining
        // commands, then ProcessMaintenance. There is no synchronous writer mode.
        void BeginMaintenance() noexcept;
        void ProcessMaintenance();
        void RegisterLine(const std::shared_ptr<TLineWriterState>& state, TLineKey key, const TLineMeta& meta);
        TInMemorySnapshot CaptureSnapshot() const;
        // Missing lines produce an empty snapshot; unrelated chunks are not pinned.
        TInMemorySnapshot CaptureSnapshot(ui32 lineId) const;
        TInMemorySnapshot CaptureSnapshot(TStringBuf name, std::span<const TLabel> labels) const;

        // Producer-safe signalling; does not access actor-owned metadata.
        void RequestMaintenance() noexcept;
        void StopManagement() noexcept;
        ~TInMemoryMetricsBackend();

        // Owner-only registration convenience, never called by client threads.
        template<class TFrontend = TRawLineFrontend<ui64, TUncompressedLineStorage>>
        TLine<TFrontend> CreateLine(TStringBuf name, std::span<const TLabel> labels, const typename TFrontend::TConfig& config = {});

        void SetCommonLabels(std::span<const TLabel> labels);
        TVector<TLabel> GetCommonLabels() const;
        TInMemoryMetricsStats GetStats() const;
        TVector<TMetricPoolUsage> GetPoolUsage() const;
        void UpdateSelfMetrics();
        // Common labels and line views are borrowing objects and are valid only during cb().
        void ReadSnapshot(const TReadSnapshotCallback& cb) const;

        ui64 GetReuseWatermark() const noexcept;
        const TInMemoryMetricsConfig& GetConfig() const noexcept;

        void CloseLine(TLineWriterState* state) noexcept;
        bool AccessChunkMemory(
            TLineWriterState* state,
            void* opaque,
            TAccessChunkMemoryFn accessChunkMemory) noexcept;
        NHPTimer::STime CurrentTimestampTs() const noexcept;
        std::optional<ui64> GetLastMaterializedValue(const TLineWriterState* state) const noexcept;
        ui32 GetLineId(const TLineWriterState* state) const noexcept;
        void MarkMaterialized(TLineWriterState* state, ui64 value) noexcept;

    private:
        class TImpl;
        TInMemorySnapshot CaptureSnapshot(TLineReader* line, bool allLines) const;

        std::shared_ptr<TLineWriterState> CreateLineWithMeta(TStringBuf name, std::span<const TLabel> labels, const TLineMeta& meta);
        void CloseLineNow(TLineWriterState* state) noexcept;
        void RequestLineMaintenance(TLineWriterState* state) noexcept;
        void DrainLineRequests();
        void Refill(TMetricPool& pool);
        void RecoverPool(TMetricPool& pool);
        void BindRecoveredLines(const TLineReader& line);
        TChunk* TryStealOldestChunk(TMetricPool& pool);
        bool RetireOldestChunk(TMetricPool& pool);
        void DrainSealedChunks(TMetricPool& pool);
        void ReplenishFreeReserve(TMetricPool& pool);
        void PublishSealedChunk(TChunk* chunk);
        void RetireChunk(TChunk* chunk);
        void ReturnChunkToFree(TChunk* chunk);
        void DrainClosedLines(size_t budget);
        bool TryDropClosedLine(TMetricPool& pool);
        void DropClosedLine(TLineReader* line);
        void MaybeDropClosedLine(TLineReader* line);
        bool IsMetricAllowed(TStringBuf name) const noexcept;

    private:
        std::unique_ptr<TImpl> Impl;
    };

} // namespace NActors

#include "line.h"

namespace NActors {
    template<class TFrontend>
    TLine<TFrontend> TInMemoryMetricsBackend::CreateLine(TStringBuf name, std::span<const TLabel> labels, const typename TFrontend::TConfig& config) {
        return TLine<TFrontend>(CreateLineWithMeta(name, labels, TFrontend::MakeMeta(config)));
    }
}
