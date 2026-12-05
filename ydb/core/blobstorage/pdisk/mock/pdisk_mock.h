#pragma once

#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>
#include <ydb/core/util/interval_set.h>
#include <ydb/library/actors/core/actor.h>
#include <util/generic/ptr.h>

#include <memory>
#include <optional>

namespace NKikimr {

    enum EPDiskMockEvents {
        EvBecomeError = TEvBlobStorage::EvEnd + 1,
        EvBecomeNormal,
        EvReplaceData,
    };

    class TPDiskMockState : public TThrRefBase {
        struct TImpl;
        std::unique_ptr<TImpl> Impl;
        friend class TPDiskMockActor;

    public:
        enum class ESpaceColorPolicy {
            None = 0,
            SharedQuota,
        };

    public:
        using TPtr = TIntrusivePtr<TPDiskMockState>;
        using TMetadata = std::optional<TRcBuf>;

    public:
        // With sectorFormat (the default) the mock lays data chunks out as a real encrypted PDisk does: the append
        // block is the sector payload (sector size minus footer and canary), chunks have nonces, and owners get a
        // format context to send PreformattedSectors writes and RawSectors reads. Without it data chunks are plain:
        // the append block is the whole sector and there is no format context.
        TPDiskMockState(ui32 nodeId, ui32 pdiskId, ui64 pdiskGuid, ui64 size, ui32 chunkSize = 128 << 20,
                bool isDiskReadOnly = false, NPDisk::EDeviceType deviceType = NPDisk::EDeviceType::DEVICE_TYPE_NVME,
                ESpaceColorPolicy spaceColorPolicy = ESpaceColorPolicy::None,
                std::shared_ptr<TMetadata> metadata = {}, bool sectorFormat = true);
        TPDiskMockState(std::unique_ptr<TImpl>&& impl);
        ~TPDiskMockState();

        void SetCorruptedArea(ui32 chunkIdx, ui32 begin, ui32 end, bool enabled);
        bool HasCorruptedArea(ui32 chunkIdx, ui32 begin, ui32 end);
        std::set<ui32> GetChunks();
        TMaybe<NPDisk::TOwnerRound> GetOwnerRound(const TVDiskID& vDiskId) const;
        ui32 GetChunkSize() const;
        TIntervalSet<i64> GetWrittenAreas(ui32 chunkIdx) const;
        void TrimQuery();
        void SetStatusFlags(NKikimrBlobStorage::TPDiskSpaceColor::E spaceColor);
        void SetStatusFlags(NPDisk::TStatusFlags flags);
        void SetAllocationReserves(ui64 system, ui64 maintenance);
        TString& GetStateErrorReason();
        ui32 GetNumActiveSlots() const;

        bool TryMoveDriveFrom(const TPDiskMockState& source);
        TPtr Snapshot(); // create a copy of PDisk whole state

        void SetReadOnly(const TVDiskID& vDiskId, bool isReadOnly);
        void SetReportVDiskMetrics(bool reportVDiskMetrics);

        bool IsDiskReadOnly() const;

        // How many PreformattedSectors writes and RawSectors reads the mock has served.
        ui64 GetPreformattedSectorWrites() const;
        ui64 GetRawSectorReads() const;
    };

    struct TEvMoveDrive : TEventLocal<TEvMoveDrive, EvReplaceData> {
        const TPDiskMockState::TPtr State;

        explicit TEvMoveDrive(TPDiskMockState::TPtr state)
            : State(std::move(state))
        {}
    };

    IActor *CreatePDiskMockActor(TPDiskMockState::TPtr state);

} // NKikimr
