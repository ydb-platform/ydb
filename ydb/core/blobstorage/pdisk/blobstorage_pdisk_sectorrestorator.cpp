#include "blobstorage_pdisk_crypto.h"
#include "blobstorage_pdisk_internal_interface.h"
#include "blobstorage_pdisk_sectorrestorator.h"

namespace NKikimr {
namespace NPDisk {

TSectorRestorator::TSectorRestorator(const bool isTrippleCopy, const ui32 erasureDataParts,
        const bool isErasureEncode, const TDiskFormat &format,
        const TPDiskCtx *pCtx, TPDiskMon *mon,
        TBufferPool *bufferPool, TLogoBlobID blobId)
    : IsTrippleCopy(isTrippleCopy)
    , ErasureDataParts(erasureDataParts)
    , LastGoodIdx((ui32)-1)
    , LastBadIdx((ui32)-1)
    , GoodSectorFlags(0)
    , GoodSectorCount(0)
    , RestoredSectorFlags(0)
    , Format(format)
    , PCtx(pCtx)
    , IsErasureEncode(isErasureEncode)
    , Mon(mon)
    , BufferPool(bufferPool)
    , BlobId(blobId)
{}

TSectorRestorator::TSectorRestorator(const bool isTrippleCopy, const ui32 erasureDataParts,
        const bool isErasureEncode, const TDiskFormat &format, TLogoBlobID blobId)
    : TSectorRestorator(isTrippleCopy, erasureDataParts, isErasureEncode, format, nullptr, nullptr,
            nullptr, blobId)
{}

void TSectorRestorator::Restore(ui8 *source, const ui64 offset, const ui64 magic, const ui64 lastNonce,
        TOwner owner, TPDiskHashCalculator *sharedHasher) {
    ui32 sectorCount = IsErasureEncode ? (IsTrippleCopy ? ReplicationFactor : (ErasureDataParts + 1)) : 1;
    ui64 maxNonce = 0;
    TPDiskHashCalculator localHasher;
    TPDiskHashCalculator &hasher = sharedHasher ? *sharedHasher : localHasher;
    for (ui32 i = 0; i < sectorCount; ++i) {
        TDataSectorFooter *sectorFooter = (TDataSectorFooter*)
            (source + (i + 1) * Format.SectorSize - sizeof(TDataSectorFooter));
        TParitySectorFooter *paritySectorFooter = (TParitySectorFooter*)
            (source + (i + 1) * Format.SectorSize - sizeof(TParitySectorFooter));

        ui64 sectorOffset = offset + (IsTrippleCopy ? 0 : (ui64)i * (ui64)Format.SectorSize);
        ui8 *sectorData = source + i * Format.SectorSize;
        bool isCrcOk = hasher.CheckSectorHash(sectorOffset, magic, sectorData, Format.SectorSize, sectorFooter->Hash, BlobId);
        if (!isCrcOk) {
            if (PCtx) {
                YDB_LOG_P_LOG(PRI_INFO, "Bad hash",
                    {"marker", "BPD01"},
                    {"ownerId", owner},
                    {"isErasureEncode", IsErasureEncode},
                    {"erasureDataParts", ErasureDataParts},
                    {"sector", i},
                    {"readHash", sectorFooter->Hash},
                    {"calculatedOldHash", hasher.OldHashSector(sectorOffset, magic, sectorData, Format.SectorSize)},
                    {"calculatedT1ha0NoAvxHash", hasher.T1ha0HashSector<TT1ha0NoAvxHasher>(sectorOffset, magic, sectorData, Format.SectorSize)},
                    {"sectorOffset", sectorOffset},
                    {"chunkIdx", sectorOffset / (ui64)Format.ChunkSize},
                    {"sectorIdx", (sectorOffset % (ui64)Format.ChunkSize) / (ui64)Format.SectorSize});
            }
            LastBadIdx = i;
        } else if (IsTrippleCopy) {
            ui64 nonce = sectorFooter->Nonce;
            // One with the greatest Nonce is the correct sector
            if (nonce > maxNonce) {
                maxNonce = nonce;
                LastGoodIdx = i;
                GoodSectorFlags = (1u << i);
                GoodSectorCount = 1;
            } else if (nonce == maxNonce) {
                LastGoodIdx = i;
                GoodSectorFlags |= (1 << i);
                ++GoodSectorCount;
            }
        } else {
            ui64 sectorFooterNonce = i < ErasureDataParts ? sectorFooter->Nonce : paritySectorFooter->Nonce;
            if (sectorFooterNonce <= lastNonce || sectorFooterNonce <= maxNonce) {
                if (PCtx) {
                    YDB_LOG_P_LOG(PRI_WARN, "Sector nonce reordering",
                        {"marker", "BPD01"},
                        {"ownerId", owner},
                        {"isErasureEncode", IsErasureEncode},
                        {"erasureDataParts", ErasureDataParts},
                        {"sector", i},
                        {"readNonce", sectorFooterNonce},
                        {"lastNonce", lastNonce},
                        {"maxNonce", maxNonce},
                        {"sectorOffset", sectorOffset});
                }
                // Consider decreasing nonces to be a sign of write reordering, restore sectors
                LastBadIdx = i;
            } else {
                maxNonce = sectorFooterNonce;
                LastGoodIdx = i;
                GoodSectorFlags |= (1 << i);
                ++GoodSectorCount;
            }

        }
    }

    if (IsErasureEncode) {
        if (!IsTrippleCopy && GoodSectorCount == ErasureDataParts) {
            if (PCtx) {
                YDB_LOG_P_LOG(PRI_WARN, "Restoring a sector",
                    {"marker", "BPD01"},
                    {"ownerId", owner},
                    {"erasureDataParts", ErasureDataParts},
                    {"lastBadIdx", LastBadIdx},
                    {"sectorOffset", offset + (ui64)LastBadIdx * (ui64)Format.SectorSize});
            }
            for (ui32 i = 0; i < Format.SectorSize / sizeof(ui64) - 1; ++i) {
                ui64 restored = 0;
                for (ui32 a = 0; a < LastBadIdx; ++a) {
                    restored ^= ((ui64*)(source + a * Format.SectorSize))[i];
                }
                for (ui32 a = LastBadIdx + 1; a <= ErasureDataParts ; ++a) {
                    restored ^= ((ui64*)(source + a * Format.SectorSize))[i];
                }
                ((ui64*)(source + LastBadIdx * Format.SectorSize))[i] = restored;
            }
            ui8 *sectorData = source + LastBadIdx * Format.SectorSize;
            ui64 sectorOffset = offset + (ui64(LastBadIdx) * ui64(Format.SectorSize));
            if (LastBadIdx == ErasureDataParts) {
                // restoring parity sector
                TParitySectorFooter *sectorFooter = (TParitySectorFooter*)
                    (sectorData + Format.SectorSize - sizeof(TParitySectorFooter));
                TDataSectorFooter *goodDataFooter = (TDataSectorFooter*)
                    (source + (ErasureDataParts) * Format.SectorSize - sizeof(TDataSectorFooter));
                sectorFooter->Nonce = goodDataFooter->Nonce + 1;
                sectorFooter->Hash = hasher.HashSector(sectorOffset, magic, sectorData, Format.SectorSize, BlobId);
            } else {
                // restoring data sector
                TDataSectorFooter *sectorFooter = (TDataSectorFooter*)
                    (sectorData + Format.SectorSize - sizeof(TDataSectorFooter));
                sectorFooter->SetVersionAndEncryption(sectorFooter->IsEncrypted());
                sectorFooter->Hash = hasher.HashSector(sectorOffset, magic, sectorData, Format.SectorSize, BlobId);
                // Increment here because we don't want to count initialy not written parts
                *Mon->DeviceErasureSectorRestorations += 1;
            }
            GoodSectorFlags |= (1 << LastBadIdx);
            ++GoodSectorCount;
            RestoredSectorFlags |= (1 << LastBadIdx);
            WriteSector(sectorData, sectorOffset);
        } else if (IsTrippleCopy && GoodSectorCount > 0 && GoodSectorCount < ReplicationFactor) {
            ui32 lastGoodSector = 0;
            for (i32 i = ReplicationFactor - 1; i >= 0; --i) {
                if (GoodSectorFlags & (1 << i)) {
                    lastGoodSector = i;
                    break;
                }
            }
            ui32 mask = (1 << lastGoodSector) - 1;
            if ((GoodSectorFlags & mask) != mask) {
                *Mon->DeviceErasureSectorRestorations += 1;
            }
            for (ui32 i = 0; i < ReplicationFactor; ++i) {
                if (!(GoodSectorFlags & (1 << i))) {
                    ui8 *badSector = source + i * Format.SectorSize;
                    ui64 sectorOffset = offset + (ui64)(i * Format.SectorSize);
                    ui8 *goodSector = source + LastGoodIdx * Format.SectorSize;
                    if (PCtx) {
                        YDB_LOG_P_LOG(PRI_WARN, "Restoring trippleCopy sector",
                            {"marker", "BPD01"},
                            {"sector", i},
                            {"ownerId", owner},
                            {"goodSectorCount", GoodSectorCount},
                            {"replicationFactor", ReplicationFactor},
                            {"sectorOffset", sectorOffset});
                    }
                    // Y_ABORT("RESTORE");
                    memcpy(badSector, goodSector, size_t(Format.SectorSize));
                    GoodSectorFlags |= (1 << i);
                    ++GoodSectorCount;
                    RestoredSectorFlags |= (1 << i);
                    WriteSector(badSector, sectorOffset);
                }
            }
        }
    }
}

void TSectorRestorator::WriteSector(ui8 *sectorData, ui64 writeOffset) {
    if (PCtx && PCtx->ActorSystem && BufferPool) {
        TBuffer *buffer = BufferPool->Pop();
        Y_VERIFY_S(Format.SectorSize <= buffer->Size(), PCtx->PDiskLogPrefix);
        memcpy(buffer->Data(), sectorData, (size_t)Format.SectorSize);
        REQUEST_VALGRIND_CHECK_MEM_IS_DEFINED(buffer->Data(), Format.SectorSize);
        PCtx->ActorSystem->Send(PCtx->PDiskActor, NActors::NewEvent<TEvLogSectorRestore>(buffer->Data(), Format.SectorSize, writeOffset, buffer));
    }
}

} // NPDisk
} // NKikimr
