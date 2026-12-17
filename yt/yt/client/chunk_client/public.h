#pragma once

#include <yt/yt/client/object_client/public.h>

#include <yt/yt/core/misc/public.h>

#include <library/cpp/yt/containers/non_empty.h>

#include <library/cpp/yt/compact_containers/compact_flat_map.h>
#include <library/cpp/yt/compact_containers/compact_map.h>
#include <library/cpp/yt/compact_containers/compact_vector.h>

#include <span>

namespace NYT::NChunkClient {

////////////////////////////////////////////////////////////////////////////////

namespace NProto {

class TChunkInfo;
class TChunkReplicaSpec;
class TChunkSpec;
class TChunkMeta;
class TBlocksExt;
class TMiscExt;

class TConfirmChunkReplicaInfo;

class TDataStatistics;

class TLegacyReadRange;

class TMediumDirectory;

} // namespace NProto

YT_DEFINE_ERROR_ENUM(
    ((AllTargetNodesFailed)                  (700))
    ((SendBlocksFailed)                      (701))
    ((NoSuchSession)                         (702))
    ((SessionAlreadyExists)                  (703))
    ((ChunkAlreadyExists)                    (704))
    ((WindowError)                           (705))
    ((BlockContentMismatch)                  (706))
    ((NoSuchBlock)                           (707))
    ((NoSuchChunk)                           (708))
    ((NoLocationAvailable)                   (710))
    ((IOError)                               (711))
    ((MasterCommunicationFailed)             (712))
    ((NoSuchChunkTree)                       (713))
    ((NoSuchChunkList)                       (717))
    ((MasterNotConnected)                    (714))
    ((ChunkUnavailable)                      (716))
    ((WriteThrottlingActive)                 (718))
    ((NoSuchMedium)                          (719))
    ((OptimisticLockFailure)                 (720))
    ((InvalidBlockChecksum)                  (721))
    ((MalformedReadRequest)                  (722))
    ((MissingExtension)                      (724))
    ((ReaderThrottlingFailed)                (725))
    ((ReaderTimeout)                         (726))
    ((NoSuchChunkView)                       (727))
    ((IncorrectChunkFileChecksum)            (728))
    ((BrokenChunkFileMeta)                   (729))
    ((IncorrectLayerFileSize)                (730))
    ((NoSpaceLeftOnDevice)                   (731))
    ((ConcurrentChunkUpdate)                 (732))
    ((InvalidInputChunk)                     (733))
    ((UnsupportedChunkFeature)               (734))
    ((IncompatibleChunkMetas)                (735))
    ((AutoRepairFailed)                      (736))
    ((ChunkBlockFetchFailed)                 (737))
    ((ChunkMetaFetchFailed)                  (738))
    ((RowsLookupFailed)                      (739))
    ((BlockChecksumMismatch)                 (740))
    ((NoChunkSeedsKnown)                     (741))
    ((NoChunkSeedsGiven)                     (742))
    ((ChunkIsLost)                           (743))
    ((ChunkReadSessionSlow)                  (744))
    ((NodeProbeFailed)                       (745))
    ((UnrecoverableRepairError)              (747))
    ((MissingJournalChunkRecord)             (748))
    ((LocationDiskFailed)                    (749))
    ((LocationCrashed)                       (750))
    ((LocationDiskWaitingReplacement)        (751))
    ((ChunkMetaCacheFetchFailed)             (752))
    ((LocationMediumIsMisconfigured)         (753))
    ((LocationDisabled)                      (755))
    ((DiskFailed)                            (756))
    ((DiskWaitingReplacement)                (757))
    ((LockFileIsFound)                       (758))
    ((DiskHealthCheckFailed)                 (759))
    ((TooManyChunksToFetch)                  (760))
    ((TotalMemoryLimitExceeded)              (761))
    ((ForbiddenErasureCodec)                 (762))
    ((ReadMetaTimeout)                       (763))
    ((ReaderRetryCountLimitExceeded)         (764))
    ((NotEnoughAvailableNodes)               (765))
);

DEFINE_ENUM_WITH_UNDERLYING_TYPE(EUpdateMode, i8,
    ((None)                     (0))
    ((Append)                   (1))
    ((Overwrite)                (2))
);

using TChunkId = NObjectClient::TObjectId;
extern const TChunkId NullChunkId;

using TChunkViewId = NObjectClient::TObjectId;
extern const TChunkViewId NullChunkViewId;

using TChunkListId = NObjectClient::TObjectId;
extern const TChunkListId NullChunkListId;

using TChunkTreeId = NObjectClient::TObjectId;
extern const TChunkTreeId NullChunkTreeId;

using TChunkLocationUuid = TGuid;
constexpr auto EmptyChunkLocationUuid = TChunkLocationUuid(0, 0);
constexpr auto InvalidChunkLocationUuid = TChunkLocationUuid(-1, -1);

constexpr int MinReplicationFactor = 1;
constexpr int MaxReplicationFactor = 20;
constexpr int DefaultReplicationFactor = 3;
constexpr int DefaultIntermediateDataReplicationFactor = 2;

//! A typical upper bound for the number of media an individual table (or chunk) might have.
//! Used for initializing compact containers.
constexpr int TypicalMediumCount = 4;
//! Returns the maximum allowed number of real media objects on a cluster.
constexpr int GetMaxMediumCount();

//! Returns all sentinel medium indexes, including |GenericMediumIndex|, |AllMediaIndex|,
//! and slots reserved for future sentinels.
constexpr std::span<const int> GetSentinelMediumIndexes();
//! Returns true if |mediumIndex| is valid, including sentinels.
constexpr bool IsValidMediumIndex(int mediumIndex);

//! Returns true if |mediumIndex| is valid for a master medium object, excluding sentinels.
bool IsValidRealMediumIndex(int mediumIndex);

//! Returns true if T can represent the upper bound on real medium indexes.
template <class T>
constexpr bool MediumIndexFitsInto();

//! Returns true if every valid medium index, including sentinels, fits into |bitCount| bits.
constexpr bool MediumIndexFitsIntoBits(int bitCount);

template <typename T>
using TMediumMap = THashMap<int, T>;

template <typename T>
using TCompactMediumMap = TCompactMap<int, T, TypicalMediumCount>;

//! Used as an expected upper bound in TCompactVector.
/*
 *  Maximum regular number of replicas is 16 (for LRC codec).
 *  Additional +8 enables some flexibility during balancing.
 */
constexpr int TypicalReplicaCount = 24;
constexpr int SlimTypicalReplicaCount = 3;
constexpr int GenericChunkReplicaIndex = 16;  // no specific replica; the default one for non-erasure chunks

//! Valid indexes are in range |[0, ChunkReplicaIndexBound)|.
constexpr int ChunkReplicaIndexBound = 32;

constexpr int GenericMediumIndex      = 126; // internal sentinel meaning "no specific medium"
constexpr int AllMediaIndex           = 127; // passed to various APIs to indicate that any medium is OK
constexpr int DefaultStoreMediumIndex =   0;
constexpr int DefaultSlotsMediumIndex =   0;

class TChunkReplicaWithMedium;
using TChunkReplicaWithMediumList = TCompactVector<TChunkReplicaWithMedium, TypicalReplicaCount>;
using TChunkReplicaWithMediumSlimList = TCompactVector<TChunkReplicaWithMedium, SlimTypicalReplicaCount>;

class TChunkReplicaWithLocation;
using TChunkReplicaWithLocationList = TCompactVector<TChunkReplicaWithLocation, TypicalReplicaCount>;

struct TWrittenChunkReplicasInfo;

class TChunkReplica;
using TChunkReplicaList = TCompactVector<TChunkReplica, TypicalReplicaCount>;
using TChunkReplicaSlimList = TCompactVector<TChunkReplica, SlimTypicalReplicaCount>;

using TPartitionTags = TNonEmpty<TCompactVector<int, 1>>;

extern const std::string DefaultStoreAccountName;
extern const std::string DefaultStoreMediumName;
extern const std::string DefaultCacheMediumName;
extern const std::string DefaultSlotsMediumName;

DECLARE_REFCOUNTED_STRUCT(IReaderBase)

DECLARE_REFCOUNTED_STRUCT(TFetchChunkSpecConfig)
DECLARE_REFCOUNTED_STRUCT(TFetcherConfig)
DECLARE_REFCOUNTED_STRUCT(TChunkSliceFetcherConfig)
DECLARE_REFCOUNTED_STRUCT(TEncodingWriterConfig)
DECLARE_REFCOUNTED_STRUCT(TErasureReaderConfig)
DECLARE_REFCOUNTED_STRUCT(TMultiChunkReaderConfig)
DECLARE_REFCOUNTED_STRUCT(TBlockFetcherConfig)
DECLARE_REFCOUNTED_STRUCT(TReplicationReaderConfig)
DECLARE_REFCOUNTED_STRUCT(TReplicationWriterConfig)
DECLARE_REFCOUNTED_STRUCT(TErasureWriterConfig)
DECLARE_REFCOUNTED_STRUCT(TMultiChunkWriterConfig)
DECLARE_REFCOUNTED_STRUCT(TEncodingWriterOptions)
DECLARE_REFCOUNTED_STRUCT(TBlockReordererConfig)
DECLARE_REFCOUNTED_STRUCT(TChunkFragmentReaderConfig)

struct TCodecDuration;
class TCodecStatistics;
struct TTimingStatistics;

class TLegacyReadLimit;
class TLegacyReadRange;
class TReadLimit;
class TReadRange;

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EChunkAvailabilityPolicy,
    ((DataPartsAvailable)           (0))
    ((AllPartsAvailable)            (1))
    ((Repairable)                   (2))
);

// Keep in sync with SerializeChunkFormatAsTableChunkFormat.
DEFINE_ENUM_WITH_UNDERLYING_TYPE(EChunkFormat, i8,
    // Sentinels.
    ((Unknown)                             (-1))

    // File chunks.
    ((FileDefault)                          (1))

    // Table chunks.
    ((TableUnversionedSchemaful)            (3))
    ((TableUnversionedSchemalessHorizontal) (4))
    ((TableUnversionedColumnar)             (6))
    ((TableVersionedSimple)                 (2))
    ((TableVersionedColumnar)               (5))
    ((TableVersionedIndexed)                (8))
    ((TableVersionedSlim)                   (9))

    // Journal chunks.
    ((JournalDefault)                       (0))
    ((JournalDistributed)                  (11))

    // Hunk chunks.
    ((HunkDefault)                          (7))
    ((HunkJournal)                         (10))
);

DEFINE_ENUM_WITH_UNDERLYING_TYPE(EChunkReplicaState, i8,
    ((Generic)               (0))
    ((Active)                (1))
    ((Unsealed)              (2))
    ((Sealed)                (3))
);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkClient

#define PUBLIC_INL_H_
#include "public-inl.h"
#undef PUBLIC_INL_H_
