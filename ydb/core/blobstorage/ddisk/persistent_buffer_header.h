#pragma once

#include "ddisk.h"
#include "persistent_buffer.h"

namespace NKikimr::NDDisk {

#pragma pack(push, 1)

    static_assert(DataAlignment >= 4096);

    struct TPersistentBufferHeader {
        static constexpr ui8 PersistentBufferHeaderSignature[16] = {249, 173, 163, 160, 196, 193, 69, 133, 83, 38, 34, 104, 170, 146, 237, 156};

        enum EFlags : ui64 {
            NONE = 0,
            IS_BARRIER = 1,
            IS_ERASE = 2,
            IS_ERASE_COMPACT = 4,
            CHECKSUMS_DISABLED = 8,
        };

        ui8 Signature[16];
        ui64 Checksum;
        ui64 Version;
        ui64 Flags;
        ui64 RecordLsn;
        ui32 RecordIdx;

        ui64 PersistentBufferUniqueId;
        ui32 NodeId;
        ui32 PDiskId;
        ui32 SlotId;
        ui32 BatchSize;
        // Number of bytes at the start of this sector (starting from Signature) that are actually
        // meaningful and therefore covered by Checksum.
        ui32 HeaderDataSize;
        ui64 HeaderUniqueId;
        ui32 Reserved[10];
    };

    static_assert(sizeof(TPersistentBufferHeader) == 128);

    struct TPersistentBufferBarrierRecord {
        ui64 TabletId;
        ui32 Generation;
        ui64 Lsn;
        // Direct block group number this barrier applies to. Fits in a single byte (0-255);
        // defaults to 0 so on-disk records written before this field existed (and callers that
        // never pass a direct block group) keep using persistent buffer namespace 0, matching the
        // pre-existing "one namespace per tablet" behavior.
        ui8 DirectBlockGroupIndex = 0;
    };

    struct TPersistentBufferBarriers {
        static constexpr ui32 MaxBarriersPerHeader = (DataAlignment - sizeof(TPersistentBufferHeader)) / sizeof(TPersistentBufferBarrierRecord);
        // A format constant, not a setting. Restore accepts a barrier header that has no checksum only
        // when fewer than this many indexes below its RecordIdx have no barrier header on disk. The table
        // is dense when written, so intact headers pass at any index, while a damaged RecordIdx makes
        // restore create fewer than this many empty entries of 4 KiB. Whether a header is accepted never
        // depends on the configuration. A header whose RecordIdx is at or above this bound is always
        // written with a checksum.
        static constexpr ui32 MaxHeadersWithoutChecksum = 4096;

        TPersistentBufferHeader Header;
        TPersistentBufferBarrierRecord Barriers[MaxBarriersPerHeader];
    };

    static_assert(sizeof(TPersistentBufferBarriers) <= DataAlignment);

    struct TPersistentBufferFastErases {
        // Direct block group number this fast-erase record applies to (accounted for in
        // ErasesBufferSize below). See TPersistentBufferId for rationale; defaults to 0 to preserve
        // the pre-existing single-namespace-per-tablet behavior.
        static constexpr ui32 ErasesBufferSize = DataAlignment - sizeof(TPersistentBufferHeader) - sizeof(ui64) - sizeof(ui32) - sizeof(ui8);
        // Heuristic based on ErasesBufferSize, means that it's better to fallback on zeroing erases
        // If lsns count exeed this number - barrier was not moved for a long time and fast erases is not efficient in this case.
        // It is better to fall back to zeroing erases a little bit earlier,
        // than continue every erase call Compact method to check erase sector overfill.
        static constexpr ui32 ErasesBufferLsnCount = ErasesBufferSize - 32;

        TPersistentBufferHeader Header;
        ui64 TabletId;
        ui32 Generation;
        ui8 DirectBlockGroupIndex = 0;
        ui8 CompactLsns[ErasesBufferSize];
    };

    static_assert(sizeof(TPersistentBufferFastErases) <= DataAlignment);

    struct TPersistentBufferLsnRecordHeader {
        // Max lsn record data size is 128 sectors
        static constexpr ui32 MaxSectorsPerBufferRecord = 128;
        static constexpr ui32 MaxSectorsPerPackBufferRecord = 8;

        enum EFlags : ui32 {
            NONE = 0,
            // When set, a ui64 payload checksum (sender-computed, unsalted XXH3-64 per MinSectorSize
            // block - see CalculatePayloadChecksums) immediately follows this record's
            // TPersistentBufferSectorInfo[] location array, one entry per data sector, same order.
            // Opt-in per record: only present when the write that produced it carried sender-supplied
            // checksums (TEvWritePersistentBuffer.Checksums). Legacy/internal records without checksums
            // have this flag clear (the field was always zero-initialized via the full-sector memset
            // that precedes header assembly, so old on-disk records are unaffected by this rename).
            HAS_PAYLOAD_CHECKSUMS = 1,
        };

        ui64 TabletId;
        ui32 Generation;
        ui32 Flags;
        ui64 VChunkIndex;
        ui32 OffsetInBytes;
        ui32 Size;
        ui64 Lsn;
        // Direct block group number this record applies to. See TPersistentBufferId for rationale;
        // defaults to 0 to preserve the pre-existing single-namespace-per-tablet behavior.
        ui8 DirectBlockGroupIndex = 0;
    };

    static_assert(sizeof(TPersistentBufferLsnRecordHeader) <= DataAlignment);
    // Worst case: a single record spanning MaxSectorsPerBufferRecord sectors, all carrying a
    // persisted payload checksum.
    static_assert(DataAlignment >= sizeof(TPersistentBufferHeader) + sizeof(TPersistentBufferLsnRecordHeader)
        + TPersistentBufferLsnRecordHeader::MaxSectorsPerBufferRecord * (sizeof(TPersistentBufferSectorInfo) + sizeof(ui64))
    );
#pragma pack(pop)

    // Size, in bytes, of one LSN record's metadata block within the shared 4 KiB batch header sector:
    // TPersistentBufferLsnRecordHeader + its TPersistentBufferSectorInfo[] location array, plus an
    // optional trailing ui64 PayloadChecksums[] (one entry per data sector) when the record carries
    // sender-supplied checksums. Used to lay out the header sector (SlicePersistentBuffer /
    // ProcessPersistentBufferBatchWrite), to decide whether one more record still fits in an
    // already-open batch (ProcessPersistentBufferBatchWriteData) and to validate a header sector on
    // restore (IsPersistentBufferBatchLayoutValid) - MaxLsnsPerPack only bounds the pre-allocated
    // data-sector budget and is deliberately not tightened for checksums, since checksums add
    // header-sector bytes, not data sectors.
    inline ui32 LsnRecordMetadataSize(ui32 dataSectorsCnt, bool hasPayloadChecksums) {
        return sizeof(TPersistentBufferLsnRecordHeader)
            + dataSectorsCnt * sizeof(TPersistentBufferSectorInfo)
            + (hasPayloadChecksums ? dataSectorsCnt * sizeof(ui64) : 0);
    }

    // Checks that the record headers, sector location arrays and optional payload checksums that a
    // batch header sector claims (BatchSize records) lie inside the sector, that every record
    // spans a whole number of sectors, between 1 and MaxSectorsPerBufferRecord, and that the records
    // end exactly at HeaderDataSize. Both writers store there the end of the last record's metadata, so
    // a walk that ends elsewhere was steered by a damaged BatchSize, Size, Flags or HeaderDataSize.
    // The sector content is read from disk and, when checksums are disabled, nothing else protects it,
    // so restore must call this before walking the records.
    inline bool IsPersistentBufferBatchLayoutValid(const TPersistentBufferHeader& header, ui32 sectorSize) {
        // Keeps `sectorSize - pos` below from underflowing; a real sector is always larger than the header.
        if (sectorSize < sizeof(TPersistentBufferHeader)) {
            return false;
        }
        const ui8* sector = reinterpret_cast<const ui8*>(&header);
        size_t pos = sizeof(TPersistentBufferHeader);
        for (ui32 batchIdx = 0; batchIdx < header.BatchSize; ++batchIdx) {
            if (sizeof(TPersistentBufferLsnRecordHeader) > sectorSize - pos) {
                return false;
            }
            const auto* record = reinterpret_cast<const TPersistentBufferLsnRecordHeader*>(sector + pos);
            const ui32 sectorsCnt = record->Size / sectorSize;
            // A written record is a whole, nonzero number of data sectors (the write handler rejects
            // other selectors), and a read reassembles exactly Size bytes from them.
            if (sectorsCnt == 0 || record->Size % sectorSize != 0
                    || sectorsCnt > TPersistentBufferLsnRecordHeader::MaxSectorsPerBufferRecord) {
                return false;
            }
            const size_t recordBytes = LsnRecordMetadataSize(sectorsCnt,
                (record->Flags & TPersistentBufferLsnRecordHeader::HAS_PAYLOAD_CHECKSUMS) != 0);
            if (recordBytes > sectorSize - pos) {
                return false;
            }
            pos += recordBytes;
        }
        return pos == header.HeaderDataSize;
    }
}
