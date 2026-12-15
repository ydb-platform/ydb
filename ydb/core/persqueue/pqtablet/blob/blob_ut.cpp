#include "blob_int.h"
#include "blob.h"
#include "header.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/system/unaligned_mem.h>

namespace NKikimr::NPQ {

namespace {

constexpr ui32 TEST_LEGACY_MAX_HEADER_SIZE = 32;

void SetTestMaxHeaderSize(bool enableExtendedBatchHeader) {
    NKikimrConfig::TFeatureFlags featureFlags;
    featureFlags.SetEnableTopicWriteOffsetDeltaInKeys(enableExtendedBatchHeader);
    InitMaxHeaderSize(featureFlags);
}

class TTestMaxHeaderSizeGuard {
public:
    explicit TTestMaxHeaderSizeGuard(bool enableExtendedBatchHeader)
        : PreviousMaxHeaderSize(GetMaxHeaderSize())
    {
        SetTestMaxHeaderSize(enableExtendedBatchHeader);
    }

    ~TTestMaxHeaderSizeGuard() {
        SetTestMaxHeaderSize(PreviousMaxHeaderSize == 64);
    }

private:
    const ui32 PreviousMaxHeaderSize;
};

TClientBlob MakeSimpleBlob(
    TString sourceId, ui64 seqNo, TString data,
    ui32 logicalMessageCount = 1, bool isBatch = false,
    ui32 uncompressedSize = 0,
    TString partitionKey = "", TString explicitHashKey = "")
{
    auto ts = TInstant::Seconds(100 + seqNo);
    return TClientBlob(
        std::move(sourceId), seqNo, std::move(data), TMaybe<TPartData>(),
        ts, ts + TDuration::Seconds(1), uncompressedSize,
        std::move(partitionKey), std::move(explicitHashKey),
        logicalMessageCount, isBatch);
}

} // namespace

Y_UNIT_TEST_SUITE(BlobTest) {
    Y_UNIT_TEST(Flags_HasPartData) {
        TMessageFlags flags;

        flags.F.HasPartData = 1;
        UNIT_ASSERT_VALUES_EQUAL(flags.V, 1);
    }

    Y_UNIT_TEST(Flags_HasWriteTimestamp) {
        TMessageFlags flags;

        flags.F.HasWriteTimestamp = 1;
        UNIT_ASSERT_VALUES_EQUAL(flags.V, 2);
    }

    Y_UNIT_TEST(Flags_HasCreateTimestamp) {
        TMessageFlags flags;

        flags.F.HasCreateTimestamp = 1;
        UNIT_ASSERT_VALUES_EQUAL(flags.V, 4);
    }

    Y_UNIT_TEST(Flags_HasUncompressedSize) {
        TMessageFlags flags;

        flags.F.HasUncompressedSize = 1;
        UNIT_ASSERT_VALUES_EQUAL(flags.V, 8);
    }

    Y_UNIT_TEST(Flags_HasKinesisData) {
        TMessageFlags flags;

        flags.F.HasKinesisData = 1;
        UNIT_ASSERT_VALUES_EQUAL(flags.V, 16);
    }
}

Y_UNIT_TEST_SUITE(BatchMemory) {
    Y_UNIT_TEST(UnpackFreesPackedData) {
        TBatch batch(0, 0);
        auto ts = TInstant::Seconds(100);
        for (ui32 i = 0; i < 10; ++i) {
            TString data(1_KB, 'a' + i);
            batch.AddBlob(TClientBlob(
                TString("src"), i + 1, std::move(data), TMaybe<TPartData>(),
                ts, ts, 0, "", ""
            ));
        }

        UNIT_ASSERT(!batch.Packed);
        UNIT_ASSERT(!batch.Header.HasClientBlobCount());
        UNIT_ASSERT(batch.GetUnpackedSize() > 0);

        batch.Pack();
        UNIT_ASSERT(batch.Packed);
        UNIT_ASSERT(!batch.Header.HasClientBlobCount());
        UNIT_ASSERT(batch.PackedData.Size() > 0);
        UNIT_ASSERT(batch.PackedData.Capacity() > 0);

        batch.Unpack();
        UNIT_ASSERT(!batch.Packed);
        UNIT_ASSERT_VALUES_EQUAL(batch.PackedData.Size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(batch.PackedData.Capacity(), 0);
        UNIT_ASSERT(!batch.Blobs.empty());
    }

    Y_UNIT_TEST(LegacyMaxHeaderSizePackInvariant) {
        TTestMaxHeaderSizeGuard maxHeaderSizeGuard(false);

        TBatch batch(Max<ui64>(), 0);
        auto ts = TInstant::Seconds(100);
        batch.AddBlob(TClientBlob(
            TString("src"), 1, TString(8_KB, 'a'), TMaybe<TPartData>(),
            ts, ts, 0, "", ""
        ));

        batch.Pack();
        UNIT_ASSERT_LE(batch.GetPackedSize(), batch.GetUnpackedSize() + TEST_LEGACY_MAX_HEADER_SIZE);

        batch.Unpack();
        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetCount(), 1u);
        UNIT_ASSERT(!batch.Header.HasClientBlobCount());
        UNIT_ASSERT(!batch.Header.HasOffsetDelta());
    }

    Y_UNIT_TEST(LegacyMaxHeaderSizePackInvariantWithKinesis) {
        TTestMaxHeaderSizeGuard maxHeaderSizeGuard(false);

        TBatch batch(Max<ui64>(), 0);
        auto ts = TInstant::Seconds(100);
        batch.AddBlob(TClientBlob(
            TString("src"), 1, TString(8_KB, 'a'), TMaybe<TPartData>(),
            ts, ts, 0, TString("partition-key"), TString("explicit-hash-key")
        ));

        batch.Pack();
        UNIT_ASSERT_LE(batch.GetPackedSize(), batch.GetUnpackedSize() + TEST_LEGACY_MAX_HEADER_SIZE);
        UNIT_ASSERT(batch.Header.HasHasKinesis());
        UNIT_ASSERT(batch.Header.GetHasKinesis());

        batch.Unpack();
        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetCount(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs[0].PartitionKey, "partition-key");
        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs[0].ExplicitHashKey, "explicit-hash-key");
        UNIT_ASSERT(!batch.Header.HasClientBlobCount());
        UNIT_ASSERT(!batch.Header.HasOffsetDelta());
    }

    Y_UNIT_TEST(BatchSizePackUnpack) {
        TBatch batch(100, 0);
        auto ts = TInstant::Seconds(100);
        batch.AddBlob(TClientBlob(
            TString("src"), 1, TString("data"), TMaybe<TPartData>(),
            ts, ts, 0, "", "", 5
        ));
        UNIT_ASSERT_VALUES_EQUAL(batch.GetCount(), 5u);
        UNIT_ASSERT_VALUES_EQUAL(batch.Header.GetClientBlobCount(), 1u);

        batch.Pack();
        batch.Unpack();

        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs[0].LogicalMessageCount, 5u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetCount(), 5u);
        UNIT_ASSERT_VALUES_EQUAL(batch.Header.GetClientBlobCount(), 1u);
    }

    Y_UNIT_TEST(BatchSizePackUnpackWithoutUncompressedSize) {
        TBatch batch(100, 0);
        auto ts = TInstant::Seconds(100);
        batch.AddBlob(TClientBlob(
            TString("src"), 1, TString(8_KB, 'a'), TMaybe<TPartData>(),
            ts, ts, 0, "", "", 5
        ));

        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs[0].UncompressedSize, 0u);

        batch.Pack();
        batch.Unpack();

        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs[0].UncompressedSize, 0u);
        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs[0].LogicalMessageCount, 5u);
    }


    Y_UNIT_TEST(MessageMetadataPackUnpack) {
        TBatch batch(100, 0);
        auto ts = TInstant::Seconds(100);
        batch.AddBlob(TClientBlob(
            TString("src"), 1, TString("data"), TMaybe<TPartData>(),
            ts, ts, 0, "", "", 5
        ));

        batch.Pack();
        batch.Unpack();

        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs[0].LogicalMessageCount, 5u);
    }

    Y_UNIT_TEST(BatchHeaderOffsetDeltaRoundtrip) {
        TBatch batch(100, 0);
        const auto ts = TInstant::Seconds(100);
        batch.AddBlob(TClientBlob(
            TString("src"), 1, TString("data"), TMaybe<TPartData>(),
            ts, ts, 0, "", "", 5
        ));
        batch.SetOffsetDelta(42);

        UNIT_ASSERT(batch.HasOffsetDelta());
        UNIT_ASSERT_VALUES_EQUAL(batch.GetOffsetDelta(), 42u);

        batch.Pack();
        TString serialized;
        batch.SerializeTo(serialized);

        const auto header = ExtractHeader(serialized.data(), serialized.size());
        UNIT_ASSERT(header.HasOffsetDelta());
        UNIT_ASSERT_VALUES_EQUAL(header.GetOffsetDelta(), 42u);

        batch.Unpack();
        UNIT_ASSERT(batch.HasOffsetDelta());
        UNIT_ASSERT_VALUES_EQUAL(batch.GetOffsetDelta(), 42u);
        UNIT_ASSERT(!batch.Header.HasClientBlobCount() || batch.Header.GetClientBlobCount() == 1u);
    }

    Y_UNIT_TEST(BatchFindPosWithBatchSize) {
        TBatch batch(0, 0);
        const auto ts = TInstant::Seconds(100);

        auto makeBlob = [&](ui64 seqNo, ui32 logicalMessageCount = 1) {
            return TClientBlob(
                TString("src"), seqNo, TString("data"), TMaybe<TPartData>(),
                ts, ts, 0, "", "", logicalMessageCount);
        };

        batch.AddBlob(makeBlob(1, 5));
        batch.AddBlob(makeBlob(2, 3));
        batch.AddBlob(makeBlob(3, 1));

        UNIT_ASSERT_VALUES_EQUAL(batch.GetCount(), 9u);
        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs.size(), 3u);

        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(0, 0).BlobIdx, 0u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(5, 0).BlobIdx, 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(8, 0).BlobIdx, 2u);

        // Offset inside a batched slot is not a valid message boundary.
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(3, 0).BlobIdx, 0u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(9, 0).BlobIdx, Max<ui32>());
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(0, 1).BlobIdx, Max<ui32>());
    }

    Y_UNIT_TEST(BatchFindPosWithBatchSizeNonZeroStart) {
        TBatch batch(10, 0);
        const auto ts = TInstant::Seconds(100);

        batch.AddBlob(TClientBlob(
            TString("src"), 1, TString("data"), TMaybe<TPartData>(),
            ts, ts, 0, "", "", 5));

        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(9, 0).BlobIdx, Max<ui32>());
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(10, 0).BlobIdx, 0u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(15, 0).BlobIdx, Max<ui32>());
    }

    Y_UNIT_TEST(BatchFindPosMultipart) {
        TBatch batch(0, 0);
        const auto ts = TInstant::Seconds(100);
        constexpr ui32 totalSize = 100;

        batch.AddBlob(TClientBlob(
            TString("src"), 1, TString("p0"), TPartData{0, 3, totalSize},
            ts, ts, totalSize, "", ""));
        batch.AddBlob(TClientBlob(
            TString("src"), 1, TString("p1"), TPartData{1, 3, totalSize},
            ts, ts, totalSize, "", ""));
        batch.AddBlob(TClientBlob(
            TString("src"), 1, TString("p2"), TPartData{2, 3, totalSize},
            ts, ts, totalSize, "", ""));
        batch.AddBlob(TClientBlob(
            TString("src"), 2, TString("next"), TMaybe<TPartData>(),
            ts, ts, 0, "", ""));

        UNIT_ASSERT_VALUES_EQUAL(batch.GetCount(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(0, 0).BlobIdx, 0u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(0, 1).BlobIdx, 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(0, 2).BlobIdx, 2u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(1, 0).BlobIdx, 3u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(0, 3).BlobIdx, Max<ui32>());
    }

    Y_UNIT_TEST(BatchFindPosWithBatchSizeAndMultipart) {
        TBatch batch(100, 0);
        const auto ts = TInstant::Seconds(100);
        constexpr ui32 totalSize = 100;

        batch.AddBlob(TClientBlob(
            TString("src"), 1, TString("batch"), TMaybe<TPartData>(),
            ts, ts, 0, "", "", 5));
        batch.AddBlob(TClientBlob(
            TString("src"), 6, TString("p0"), TPartData{0, 2, totalSize},
            ts, ts, totalSize, "", "", 3));
        batch.AddBlob(TClientBlob(
            TString("src"), 6, TString("p1"), TPartData{1, 2, totalSize},
            ts, ts, totalSize, "", "", 3));
        batch.AddBlob(TClientBlob(
            TString("src"), 7, TString("next"), TMaybe<TPartData>(),
            ts, ts, 0, "", "", 3));

        for (bool unpacked : {false, true}) {
            if (unpacked) {
                batch.Pack();
                batch.Unpack();
            }
            UNIT_ASSERT(batch.HasOffsetDelta());
            UNIT_ASSERT_VALUES_EQUAL(batch.GetCount(), 11u);
            UNIT_ASSERT_VALUES_EQUAL(batch.Blobs.size(), 4u);
            UNIT_ASSERT_VALUES_EQUAL(batch.Blobs[1].OffsetFromBatchStart, 5u);
            UNIT_ASSERT_VALUES_EQUAL(batch.Blobs[2].OffsetFromBatchStart, 5u);
            UNIT_ASSERT_VALUES_EQUAL(batch.Blobs[3].OffsetFromBatchStart, 8u);
            UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(100, 0).BlobIdx, 0u);
            UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(104, 0).BlobIdx, 0u);
            UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(105, 0).BlobIdx, 1u);
            UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(105, 1).BlobIdx, 2u);
            UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(107, 0).BlobIdx, 1u);
            const auto part = batch.FindPos(107, 1);
            UNIT_ASSERT_VALUES_EQUAL(part.BlobIdx, 2u);
            UNIT_ASSERT_VALUES_EQUAL(part.Offset, 105u);
            UNIT_ASSERT_VALUES_EQUAL(part.PartNo, 1u);
            UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(108, 0).BlobIdx, 3u);
            UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(110, 0).BlobIdx, 3u);
            UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(105, 2).BlobIdx, Max<ui32>());
            UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(111, 0).BlobIdx, Max<ui32>());
        }
    }

    Y_UNIT_TEST(BatchFindPosSurvivesPackUnpack) {
        TBatch batch(0, 0);
        const auto ts = TInstant::Seconds(100);

        batch.AddBlob(TClientBlob(
            TString("src"), 1, TString("a"), TMaybe<TPartData>(),
            ts, ts, 0, "", "", 5));

        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(0, 0).BlobIdx, 0u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(1, 0).BlobIdx, 0u);

        batch.Pack();
        batch.Unpack();

        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs[0].LogicalMessageCount, 5u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(0, 0).BlobIdx, 0u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(1, 0).BlobIdx, 0u);
    }

    Y_UNIT_TEST(CompressedUnpackToPreservesOffsetsInOriginalOrder) {
        TBatch batch(10, 0);
        batch.AddBlob(MakeSimpleBlob("sidA", 1, "data-a1"));
        batch.AddBlob(MakeSimpleBlob("sidB", 1, "data-b1"));
        batch.AddBlob(MakeSimpleBlob("sidA", 2, "data-a2"));
        batch.AddBlob(MakeSimpleBlob("sidC", 5, "data-c1", 3, true, 100, "pk", "hk"));
        batch.AddBlob(MakeSimpleBlob("sidB", 2, "data-b2", 2));
        batch.Pack();
        UNIT_ASSERT_VALUES_EQUAL(batch.Header.GetFormat(), static_cast<ui32>(NKikimrPQ::TBatchHeader::ECompressed));

        TVector<TClientBlob> blobs;
        batch.UnpackTo(&blobs);
        UNIT_ASSERT(batch.Packed);
        UNIT_ASSERT(batch.Blobs.empty());
        const TVector<ui64> offsets{0, 1, 2, 3, 6};
        UNIT_ASSERT_VALUES_EQUAL(blobs.size(), offsets.size());
        for (size_t i = 0; i < offsets.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(blobs[i].OffsetFromBatchStart, offsets[i]);
        }
    }

    Y_UNIT_TEST(UnpackPreservesOffsetsBeyondUi32) {
        TBatch batch(0, 0);
        batch.AddBlob(MakeSimpleBlob("src", 1, "first", MAX_LOGICAL_MESSAGE_COUNT));
        batch.AddBlob(MakeSimpleBlob("src", 2, "second", MAX_LOGICAL_MESSAGE_COUNT));
        batch.AddBlob(MakeSimpleBlob("src", 3, "third", 3));
        batch.AddBlob(MakeSimpleBlob("src", 4, "last"));
        batch.Pack();
        batch.Unpack();

        const ui64 lastOffset = (1ull << 32) + 1;
        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs.size(), 4u);
        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs.back().OffsetFromBatchStart, lastOffset);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(lastOffset, 0).BlobIdx, 3u);
    }

    Y_UNIT_TEST(FindPosWithOrdinaryMessagesAndOffsetDelta) {
        TBatch batch(100, 0);
        batch.SetOffsetDelta(0);
        batch.AddBlob(MakeSimpleBlob("src", 1, "first"));
        batch.AddBlob(MakeSimpleBlob("src", 2, "second"));
        batch.Pack();
        batch.Unpack();

        UNIT_ASSERT_VALUES_EQUAL(batch.GetOffsetDelta(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(101, 0).BlobIdx, 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(101, 1).BlobIdx, Max<ui32>());
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(102, 0).BlobIdx, Max<ui32>());
    }
}

bool operator ==(const TClientBlob &lhs, const TClientBlob &rhs) {
    TPartData defaultPartData{0, 0, 0};

    return lhs.SourceId == rhs.SourceId &&
        lhs.SeqNo == rhs.SeqNo &&
        lhs.Data == rhs.Data &&
        lhs.GetPartNo() == rhs.GetPartNo() &&
        lhs.GetTotalParts() == rhs.GetTotalParts() &&
        lhs.GetTotalSize() == rhs.GetTotalSize() &&
        lhs.WriteTimestamp == rhs.WriteTimestamp &&
        lhs.CreateTimestamp == rhs.CreateTimestamp &&
        lhs.UncompressedSize == rhs.UncompressedSize &&
        lhs.PartitionKey == rhs.PartitionKey &&
        lhs.ExplicitHashKey == rhs.ExplicitHashKey &&
        lhs.LogicalMessageCount == rhs.LogicalMessageCount;
}

namespace {

void AssertClientBlobsEqual(const TVector<TClientBlob>& expected, const TVector<TClientBlob>& actual) {
    UNIT_ASSERT_VALUES_EQUAL(expected.size(), actual.size());
    for (size_t i = 0; i < expected.size(); ++i) {
        UNIT_ASSERT(expected[i] == actual[i]);
    }
}

TClientBlob MakeSimpleBlob(
    TString sourceId, ui64 seqNo, TString data,
    ui32 logicalMessageCount = 1, bool isBatch = false,
    ui32 uncompressedSize = 0,
    TString partitionKey = "", TString explicitHashKey = "")
{
    auto ts = TInstant::Seconds(100 + seqNo);
    return TClientBlob(
        std::move(sourceId), seqNo, std::move(data), TMaybe<TPartData>(),
        ts, ts + TDuration::Seconds(1), uncompressedSize,
        std::move(partitionKey), std::move(explicitHashKey),
        logicalMessageCount, isBatch);
}

} // namespace

Y_UNIT_TEST_SUITE(ClientBlobSerialization) {

    TClientBlob MakeClientBlob(ui64 size, ui64 seqNo, ui64 totalParts,
                               ui16 partNo, ui64 totalSize, ui64 partKeySize,
                               ui64 explisitHashKeySize, TString sourceId) {
        Cerr << "payloadSize " << size << " totalSize " << totalSize << " partsCount " << totalParts
             << " partKeySize " << partKeySize << " hashSize " << explisitHashKeySize << " partNo " << partNo << "\n===\n";

        TString data = NUnitTest::RandomString(size);
        TMaybe<TPartData> partData;
        auto ts = TInstant::Now().Seconds();
        if (totalParts) {
          partData = TPartData{static_cast<ui16>(partNo),
                               static_cast<ui16>(totalParts),
                               static_cast<ui32>(totalSize)};
        }
        return TClientBlob{std::move(sourceId),
                           seqNo,
                           std::move(data),
                           partData,
                           TInstant::Seconds(ts),
                           TInstant::Seconds(ts + 5),
                           size ? size * 2 : 0,
                           partKeySize ? NUnitTest::RandomString(partKeySize) : TString(),
                           explisitHashKeySize
                               ? NUnitTest::RandomString(explisitHashKeySize)
                               : TString()};
    }

    Y_UNIT_TEST(EmptyPayload) {
        TBuffer buffer;
        buffer.Reserve(8_MB);

        auto blob = MakeClientBlob(0, 1, 100, 1, 100, 0, 0, "SomeSrcId");

        buffer.Clear();
        Serialize(blob, buffer);

        TClientBlob deserialized = DeserializeClientBlob(buffer.data(), buffer.size());
        UNIT_ASSERT(blob == deserialized);
    }


    Y_UNIT_TEST(MessageMetadataStoresCountInUpperBits) {
        TBuffer buffer;
        buffer.Reserve(8_MB);

        auto ts = TInstant::Seconds(100);
        TClientBlob blob(
            TString("src"), 42, TString("payload"), TMaybe<TPartData>(),
            ts, ts, 0, "", "", 7);

        Serialize(blob, buffer);

        const char* data = buffer.data();
        data += sizeof(ui32); // total size
        data += sizeof(ui64); // seqNo
        data += sizeof(ui8);  // flags
        const ui32 messageMetadata = ReadUnaligned<ui32>(data);

        UNIT_ASSERT_VALUES_EQUAL(messageMetadata, 7u << MESSAGE_METADATA_RESERVED_BITS);
    }

    Y_UNIT_TEST(SerializeAndDeserializeMessageMetadata) {
        TBuffer buffer;
        buffer.Reserve(8_MB);

        auto ts = TInstant::Seconds(100);
        TClientBlob blob(
            TString("src"), 42, TString("payload"), TMaybe<TPartData>(),
            ts, ts, 0, "", "", 7);

        Serialize(blob, buffer);
        TClientBlob deserialized = DeserializeClientBlob(buffer.data(), buffer.size());

        UNIT_ASSERT(blob == deserialized);
        UNIT_ASSERT_VALUES_EQUAL(deserialized.LogicalMessageCount, 7u);
    }

    Y_UNIT_TEST(SerializeAndDeserializeAllScenarios) {
        TVector<ui64> payloadSizes = {10, 0, 100, 512_KB};
        TVector<ui64> partsCount = {0, 1, 10, 40};
        TVector<ui64> totalSizes = {1, 0, 100, 512_KB, 1_MB, 10_MB};
        TVector<ui64> partKeySizes = {0, 100, 256};
        TVector<ui64> hashSizes = {1, 0, 100, 255};
        TVector<ui16> partNos = {0, 1, 10};
        TVector<TString> sourceIds = {"", "someSrcId"};

        ui64 seqNo = 1;
        TBuffer buffer;
        buffer.Reserve(8_MB);

        for (ui64 payloadSize : payloadSizes) {
            for (ui64 totalSize : totalSizes) {
                if (payloadSize > totalSize) {
                    continue;
                }
                for (ui64 partsCount : partsCount) {
                    if (partsCount < 2 && payloadSize < totalSize) {
                        continue;
                    }
                    for (ui16 partNo : partNos) {
                        if (partNo >= partsCount) {
                            continue;
                        }
                        for (ui64 partKeySize : partKeySizes) {
                            for (ui64 hashSize : hashSizes) {
                                if (hashSize && !partKeySize) {
                                    continue;
                                }
                                for (const auto& srcId : sourceIds) {

                                    auto blob = MakeClientBlob(payloadSize, seqNo++, partsCount, partNo, totalSize,
                                                            partKeySize, hashSize, srcId);

                                    buffer.Clear();
                                    Serialize(blob, buffer);

                                    TClientBlob deserialized = DeserializeClientBlob(buffer.data(), buffer.size());
                                    UNIT_ASSERT(blob == deserialized);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(CompressedPackPreservesExplicitHashWithoutPartitionKey) {
        // Unlike Serialize(), compressed batch packing emits Kinesis columns when
        // ExplicitHashKey is set even if PartitionKey is empty.
        TBatch batch(0, 0);
        TVector<TClientBlob> expected;
        auto ts = TInstant::Seconds(100);
        for (ui32 i = 0; i < 50; ++i) {
            TClientBlob blob(
                TString("sid"), i + 1, TString(10, 'a'), Nothing(),
                ts, ts, 0, "", TString("hash-only"), 1, false);
            expected.push_back(blob);
            batch.AddBlob(blob);
        }
        batch.Pack();
        UNIT_ASSERT(batch.Header.GetFormat() == NKikimrPQ::TBatchHeader::ECompressed);
        UNIT_ASSERT(batch.Header.GetHasKinesis());
        batch.Unpack();
        AssertClientBlobsEqual(expected, batch.Blobs);
    }

    // Moved from ydb/core/persqueue/ut/internals_ut.cpp
    Y_UNIT_TEST(TestBatchPacking) {
        TBatch batch;
        for (ui32 i = 0; i < 100; ++i) {
            TString value(10, 'a');
            batch.AddBlob(TClientBlob(
                "sourceId1", i + 1, std::move(value), TMaybe<TPartData>(),
                TInstant::MilliSeconds(1), TInstant::MilliSeconds(1), 0, "", ""
            ));
        }
        batch.Pack();
        TBuffer b = batch.PackedData;
        UNIT_ASSERT(batch.Header.GetFormat() == NKikimrPQ::TBatchHeader::ECompressed);
        batch.Unpack();
        batch.Pack();
        UNIT_ASSERT(batch.PackedData == b);
        TString str;
        batch.SerializeTo(str);
        auto header = ExtractHeader(str.c_str(), str.size());
        TBatch batch2(header, str.c_str() + header.ByteSize() + sizeof(ui16));
        batch2.Unpack();
        UNIT_ASSERT_VALUES_EQUAL(batch2.Blobs.size(), 100u);

        TBatch batch3;
        TString value;
        value.reserve(64_KB);
        ui32 rnd = 0x12345678;
        for (ui32 i = 0; i < 64_KB; ++i) {
            rnd ^= rnd << 13;
            rnd ^= rnd >> 17;
            rnd ^= rnd << 5;
            value.push_back(static_cast<char>(rnd));
        }
        const TString expectedValue = value;
        batch3.AddBlob(TClientBlob(
            "sourceId", 999'999'999'999'999ll, std::move(value), TPartData{33, 66, 4'000'000'000u},
            TInstant::MilliSeconds(999'999'999'999ll), TInstant::MilliSeconds(1000), 0, "", ""
        ));
        batch3.Pack();
        batch3.Unpack();
        UNIT_ASSERT_VALUES_EQUAL(batch3.Blobs.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch3.Blobs[0].SourceId, "sourceId");
        UNIT_ASSERT_VALUES_EQUAL(batch3.Blobs[0].SeqNo, 999'999'999'999'999ull);
        UNIT_ASSERT(batch3.Blobs[0].PartData.Defined());
        UNIT_ASSERT_VALUES_EQUAL(batch3.Blobs[0].PartData->PartNo, 33u);
        UNIT_ASSERT_VALUES_EQUAL(batch3.Blobs[0].PartData->TotalParts, 66u);
        UNIT_ASSERT_VALUES_EQUAL(batch3.Blobs[0].PartData->TotalSize, 4'000'000'000u);
        UNIT_ASSERT_VALUES_EQUAL(batch3.Blobs[0].Data, expectedValue);
    }

    Y_UNIT_TEST(CompressedMultiSourceIdRoundtrip) {
        TBatch batch(10, 0);
        TVector<TClientBlob> expected;
        expected.push_back(MakeSimpleBlob("sidA", 1, "data-a1"));
        expected.push_back(MakeSimpleBlob("sidB", 1, "data-b1"));
        expected.push_back(MakeSimpleBlob("sidA", 2, "data-a2"));
        expected.push_back(MakeSimpleBlob("sidC", 5, "data-c1", 3, true, 100, "pk", "hk"));
        expected.push_back(MakeSimpleBlob("sidB", 2, "data-b2", 2));

        for (const auto& b : expected) {
            batch.AddBlob(b);
        }

        batch.Pack();
        UNIT_ASSERT(batch.Packed);
        UNIT_ASSERT(batch.Header.GetFormat() == NKikimrPQ::TBatchHeader::ECompressed);
        UNIT_ASSERT(batch.Header.GetHasKinesis());

        TBuffer packedSnapshot = batch.PackedData;
        batch.Unpack();
        AssertClientBlobsEqual(expected, batch.Blobs);

        batch.Pack();
        UNIT_ASSERT(batch.PackedData == packedSnapshot);
    }

    Y_UNIT_TEST(CompressedMultipartWithBatchInfo) {
        TBatch batch(0, 0);
        const auto ts = TInstant::Seconds(50);
        constexpr ui32 totalSize = 300;

        TVector<TClientBlob> expected;
        expected.push_back(TClientBlob(
            TString("src"), 1, TString("p0"), TPartData{0, 2, totalSize},
            ts, ts, totalSize, TString("pk"), TString("hk"), 1, false));
        expected.push_back(TClientBlob(
            TString("src"), 1, TString("p1"), TPartData{1, 2, totalSize},
            ts, ts, totalSize, TString("pk"), TString("hk"), 1, false));
        expected.push_back(TClientBlob(
            TString("src"), 2, TString("batch"), TMaybe<TPartData>(),
            ts, ts, 0, "", "", 4, true));

        for (const auto& b : expected) {
            batch.AddBlob(b);
        }

        UNIT_ASSERT_VALUES_EQUAL(batch.GetCount(), 5u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetInternalPartsCount(), 1u);

        batch.Pack();
        batch.Unpack();
        AssertClientBlobsEqual(expected, batch.Blobs);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetInternalPartsCount(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(0, 0).BlobIdx, 0u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(0, 1).BlobIdx, 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(1, 0).BlobIdx, 2u);
    }

    Y_UNIT_TEST(UnpackToDoesNotMutateBatch) {
        TBatch batch(0, 0);
        batch.AddBlob(MakeSimpleBlob("src", 1, "data", 2));
        batch.Pack();

        UNIT_ASSERT(batch.Packed);
        UNIT_ASSERT(batch.Blobs.empty());

        TVector<TClientBlob> result;
        batch.UnpackTo(&result);
        UNIT_ASSERT(batch.Packed);
        UNIT_ASSERT(batch.Blobs.empty());
        UNIT_ASSERT_VALUES_EQUAL(result.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(result[0].LogicalMessageCount, 2u);
        UNIT_ASSERT_VALUES_EQUAL(result[0].Data, "data");
    }

    Y_UNIT_TEST(UncompressedFallbackRoundtrip) {
        // Columnar packing has fixed per-chunk overhead; for a tiny batch it exceeds
        // raw serialization, so Pack() falls back to EUncompressed.
        TBatch batch(0, 0);
        TVector<TClientBlob> expected;
        expected.push_back(MakeSimpleBlob("src", 1, "x", 1, true, 0, "pk", "hk"));
        batch.AddBlob(expected.back());

        batch.Pack();
        UNIT_ASSERT(batch.Packed);
        UNIT_ASSERT(batch.Header.GetFormat() == NKikimrPQ::TBatchHeader::EUncompressed);

        batch.Unpack();
        AssertClientBlobsEqual(expected, batch.Blobs);
        UNIT_ASSERT(batch.Blobs[0].IsBatch);
    }

    Y_UNIT_TEST(SerializeToHeaderInvariants) {
        TBatch batch(42, 0);
        batch.AddBlob(MakeSimpleBlob("src", 1, "data", 5, true));
        batch.Pack();

        TString serialized;
        batch.SerializeTo(serialized);

        const auto header = ExtractHeader(serialized.data(), serialized.size());
        UNIT_ASSERT_VALUES_EQUAL(header.GetOffset(), 42u);
        UNIT_ASSERT_VALUES_EQUAL(header.GetCount(), 5u);
        UNIT_ASSERT(header.HasOffsetDelta());
        UNIT_ASSERT_VALUES_EQUAL(header.GetOffsetDelta(), 5u);
        UNIT_ASSERT_VALUES_EQUAL(
            sizeof(ui16) + header.ByteSize() + header.GetPayloadSize(),
            serialized.size());
        UNIT_ASSERT(static_cast<ui32>(header.ByteSize()) <= GetMaxHeaderSize());
    }

    Y_UNIT_TEST(ClearOffsetDeltaUsesNonDeltaFindPos) {
        TBatch batch(0, 0);
        batch.AddBlob(MakeSimpleBlob("src", 1, "a", 5));
        batch.AddBlob(MakeSimpleBlob("src", 2, "b"));
        UNIT_ASSERT(batch.HasOffsetDelta());

        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(0, 0).BlobIdx, 0u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(5, 0).BlobIdx, 1u);

        batch.ClearOffsetDelta();
        UNIT_ASSERT(!batch.HasOffsetDelta());
        // Without OffsetDelta, FindPos treats each blob as one offset slot —
        // offset 1 is the second blob, not an interior LMC slot.
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(0, 0).BlobIdx, 0u);
        UNIT_ASSERT_VALUES_EQUAL(batch.FindPos(1, 0).BlobIdx, 1u);
    }

    Y_UNIT_TEST(FindPosReturnsOffsetAndPartNo) {
        TBatch batch(10, 0);
        const auto ts = TInstant::Seconds(1);
        batch.AddBlob(TClientBlob(
            TString("src"), 1, TString("p0"), TPartData{0, 2, 100},
            ts, ts, 100, "", ""));
        batch.AddBlob(TClientBlob(
            TString("src"), 1, TString("p1"), TPartData{1, 2, 100},
            ts, ts, 100, "", ""));

        auto pos = batch.FindPos(10, 0);
        UNIT_ASSERT_VALUES_EQUAL(pos.BlobIdx, 0u);
        UNIT_ASSERT_VALUES_EQUAL(pos.Offset, 10u);
        UNIT_ASSERT_VALUES_EQUAL(pos.PartNo, 0u);

        pos = batch.FindPos(10, 1);
        UNIT_ASSERT_VALUES_EQUAL(pos.BlobIdx, 1u);
        UNIT_ASSERT_VALUES_EQUAL(pos.Offset, 10u);
        UNIT_ASSERT_VALUES_EQUAL(pos.PartNo, 1u);
    }

    Y_UNIT_TEST(FromBlobsPreservesOrderAndCount) {
        std::deque<TClientBlob> blobs;
        blobs.push_back(MakeSimpleBlob("a", 1, "x", 2));
        blobs.push_back(MakeSimpleBlob("b", 1, "y"));

        auto batch = TBatch::FromBlobs(100, std::move(blobs));
        UNIT_ASSERT_VALUES_EQUAL(batch.GetOffset(), 100u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetCount(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs[0].SourceId, "a");
        UNIT_ASSERT_VALUES_EQUAL(batch.Blobs[1].SourceId, "b");
    }

    Y_UNIT_TEST(IsGreaterThanAndEmpty) {
        TBatch empty;
        UNIT_ASSERT(empty.Empty());

        TBatch batch(10, 2);
        UNIT_ASSERT(batch.Empty());
        UNIT_ASSERT(batch.IsGreaterThan(9, 0));
        UNIT_ASSERT(batch.IsGreaterThan(10, 1));
        UNIT_ASSERT(!batch.IsGreaterThan(10, 2));
        UNIT_ASSERT(!batch.IsGreaterThan(11, 0));
    }

    Y_UNIT_TEST(SingleMessageDoesNotSetOffsetDelta) {
        TBatch batch(0, 0);
        batch.AddBlob(MakeSimpleBlob("src", 1, "data"));
        UNIT_ASSERT(!batch.HasOffsetDelta());
        UNIT_ASSERT_VALUES_EQUAL(batch.GetCount(), 1u);
        UNIT_ASSERT(!batch.Header.HasClientBlobCount());
    }
}

Y_UNIT_TEST_SUITE(BlobIterator) {
    TString AppendPackedBatch(TString& blob, TBatch& batch) {
        batch.Pack();
        batch.SerializeTo(blob);
        return blob;
    }

    Y_UNIT_TEST(MultiBatchRoundtrip) {
        TString blob;
        ui32 totalCount = 0;
        ui16 totalInternal = 0;

        {
            TBatch batch(100, 0);
            batch.AddBlob(MakeSimpleBlob("a", 1, "d1"));
            batch.AddBlob(MakeSimpleBlob("b", 1, "d2", 3, true));
            totalCount += batch.GetCount();
            totalInternal += batch.GetInternalPartsCount();
            AppendPackedBatch(blob, batch);
        }
        {
            TBatch batch(100 + totalCount, 0);
            const auto ts = TInstant::Seconds(1);
            batch.AddBlob(TClientBlob(
                TString("c"), 1, TString("p0"), TPartData{0, 2, 20},
                ts, ts, 20, "", ""));
            batch.AddBlob(TClientBlob(
                TString("c"), 1, TString("p1"), TPartData{1, 2, 20},
                ts, ts, 20, "", ""));
            totalCount += batch.GetCount();
            totalInternal += batch.GetInternalPartsCount();
            AppendPackedBatch(blob, batch);
        }

        auto key = TKey::ForBody(
            TKeyPrefix::TypeData, TPartitionId(0), 100, 0, totalCount, totalInternal);

        TClientBlob::CheckBlob(key, blob);

        auto batches = GetUnpackedBatches(key, blob);
        UNIT_ASSERT_VALUES_EQUAL(batches.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(batches[0].GetOffset(), 100u);
        UNIT_ASSERT_VALUES_EQUAL(batches[0].Blobs.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(batches[0].Blobs[0].Data, "d1");
        UNIT_ASSERT_VALUES_EQUAL(batches[0].Blobs[1].LogicalMessageCount, 3u);
        UNIT_ASSERT(batches[0].Blobs[1].IsBatch);
        UNIT_ASSERT_VALUES_EQUAL(batches[1].Blobs.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(batches[1].Blobs[0].GetPartNo(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(batches[1].Blobs[1].GetPartNo(), 1u);
    }

    Y_UNIT_TEST(IteratorWalksAllBatches) {
        TString blob;
        TBatch batch1(0, 0);
        batch1.AddBlob(MakeSimpleBlob("s", 1, "one"));
        AppendPackedBatch(blob, batch1);

        TBatch batch2(1, 0);
        batch2.AddBlob(MakeSimpleBlob("s", 2, "two"));
        AppendPackedBatch(blob, batch2);

        auto key = TKey::ForBody(TKeyPrefix::TypeData, TPartitionId(7), 0, 0, 2, 0);

        ui32 seen = 0;
        for (TBlobIterator it(key, blob); it.IsValid(); it.Next()) {
            auto batch = it.GetBatch();
            UNIT_ASSERT(batch.Packed);
            batch.Unpack();
            UNIT_ASSERT_VALUES_EQUAL(batch.Blobs.size(), 1u);
            ++seen;
        }
        UNIT_ASSERT_VALUES_EQUAL(seen, 2u);
    }

    Y_UNIT_TEST(SingleBatchWithNonZeroPartNo) {
        TString blob;
        const auto ts = TInstant::Seconds(1);
        TBatch batch(50, 1);
        batch.AddBlob(TClientBlob(
            TString("src"), 1, TString("mid"), TPartData{1, 3, 90},
            ts, ts, 90, "", ""));
        batch.AddBlob(TClientBlob(
            TString("src"), 1, TString("last"), TPartData{2, 3, 90},
            ts, ts, 90, "", ""));
        AppendPackedBatch(blob, batch);

        auto key = TKey::ForBody(
            TKeyPrefix::TypeData, TPartitionId(0), 50, 1,
            batch.GetCount(), batch.GetInternalPartsCount());

        auto batches = GetUnpackedBatches(key, blob);
        UNIT_ASSERT_VALUES_EQUAL(batches.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batches[0].GetPartNo(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batches[0].Blobs.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(batches[0].GetCount(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batches[0].GetInternalPartsCount(), 1u);
    }
}

Y_UNIT_TEST_SUITE(Head) {
    Y_UNIT_TEST(EmptyHead) {
        THead head;
        UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetNextOffset(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetInternalPartsCount(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(0, 0), Max<ui32>());
        UNIT_ASSERT(head.GetBatches().empty());
    }

    Y_UNIT_TEST(MultiBatchFindPosAndCount) {
        THead head;
        head.Offset = 100;

        TBatch batch0(100, 0);
        batch0.AddBlob(MakeSimpleBlob("a", 1, "d1"));
        batch0.AddBlob(MakeSimpleBlob("a", 2, "d2"));
        head.AddBatch(batch0);

        TBatch batch1(102, 0);
        batch1.AddBlob(MakeSimpleBlob("b", 1, "d3", 5));
        head.AddBatch(batch1);

        UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 7u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetNextOffset(), 107u);
        UNIT_ASSERT(head.GetOffsetDelta() >= 7u);
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(99, 0), Max<ui32>());
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(100, 0), 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(101, 0), 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(102, 0), 1u);
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(106, 0), 1u);
    }

    Y_UNIT_TEST(FindPosRewindsMultipartClientBatch) {
        const TTestMaxHeaderSizeGuard guard(true);
        const auto ts = TInstant::Seconds(1);
        constexpr ui64 offset = 100;
        constexpr ui16 totalParts = 3;

        for (ui32 logicalMessageCount : {1u, 5u}) {
            for (ui32 bytesPerPart : {4u, static_cast<ui32>(512_KB)}) {
                for (bool packed : {false, true}) {
                    THead head;
                    head.Offset = offset - 2;
                    head.AddBatch(TBatch(offset - 2, 0));
                    head.AddBlob(MakeSimpleBlob("src", 1, "before-a"));
                    head.AddBlob(MakeSimpleBlob("src", 2, "before-b"));
                    for (ui16 partNo = 0; partNo < totalParts; ++partNo) {
                        if (partNo > 0) {
                            head.AddBatch(TBatch(offset, partNo));
                        }
                        head.AddBlob(TClientBlob(
                            TString("src"), 3, TString(bytesPerPart, 'x'),
                            TPartData{partNo, totalParts, bytesPerPart * totalParts},
                            ts, ts, bytesPerPart * totalParts, "", "",
                            logicalMessageCount, logicalMessageCount > 1));
                    }
                    head.AddBlob(MakeSimpleBlob("src", 4, "after"));
                    if (packed) {
                        for (ui32 i = 0; i < totalParts; ++i) {
                            head.MutableBatch(i).Pack();
                        }
                    }

                    UNIT_ASSERT_VALUES_EQUAL(head.FindPos(offset - 3, 0), Max<ui32>());
                    UNIT_ASSERT_VALUES_EQUAL(head.FindPos(offset - 1, 0), 0u);
                    for (ui16 partNo = 0; partNo < totalParts; ++partNo) {
                        // Both the container's start and an interior logical offset
                        // must select the storage batch holding the requested part.
                        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(offset, partNo), partNo);
                        UNIT_ASSERT_VALUES_EQUAL(
                            head.FindPos(offset + logicalMessageCount - 1, partNo), partNo);
                    }
                    // The next message is in the last storage batch: do not rewind.
                    UNIT_ASSERT_VALUES_EQUAL(head.FindPos(offset + logicalMessageCount, 0), 2u);
                    for (ui32 i = 0; i < totalParts; ++i) {
                        UNIT_ASSERT_VALUES_EQUAL(head.GetBatch(i).Packed, packed);
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(FindPosKeepsLegacyBatchesAndGaps) {
        THead head;
        head.Offset = 100;
        TBatch legacy(100, 0);
        legacy.AddBlob(MakeSimpleBlob("src", 1, "legacy"));
        legacy.ClearOffsetDelta();
        legacy.Pack();
        head.AddBatch(legacy);

        TBatch batch(110, 0);
        batch.AddBlob(MakeSimpleBlob("src", 2, "client batch", 5, true));
        batch.Pack();
        head.AddBatch(batch);

        UNIT_ASSERT(!head.GetBatch(0).HasOffsetDelta());
        UNIT_ASSERT(head.GetBatch(1).HasOffsetDelta());
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(99, 0), Max<ui32>());
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(100, 0), 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(105, 0), 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(110, 0), 1u);
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(113, 0), 1u);
    }

    Y_UNIT_TEST(AddBlobUpdatesInternalParts) {
        THead head;
        head.Offset = 0;
        head.AddBatch(TBatch(0, 0));

        const auto ts = TInstant::Seconds(1);
        head.AddBlob(TClientBlob(
            TString("src"), 1, TString("p0"), TPartData{0, 2, 10},
            ts, ts, 10, "", ""));
        UNIT_ASSERT_VALUES_EQUAL(head.GetInternalPartsCount(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 0u);

        head.AddBlob(TClientBlob(
            TString("src"), 1, TString("p1"), TPartData{1, 2, 10},
            ts, ts, 10, "", ""));
        // Non-last parts remain counted as internal even after the message completes.
        UNIT_ASSERT_VALUES_EQUAL(head.GetInternalPartsCount(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetLastBatch().Blobs.size(), 2u);
    }

    Y_UNIT_TEST(ExtractFirstBatch) {
        THead head;
        head.Offset = 10;

        TBatch batch0(10, 0);
        batch0.AddBlob(MakeSimpleBlob("a", 1, "x", 2));
        head.AddBatch(batch0);

        TBatch batch1(12, 0);
        batch1.AddBlob(MakeSimpleBlob("b", 1, "y"));
        head.AddBatch(batch1);

        UNIT_ASSERT_VALUES_EQUAL(head.GetBatches().size(), 2u);
        auto extracted = head.ExtractFirstBatch();
        UNIT_ASSERT_VALUES_EQUAL(extracted.GetOffset(), 10u);
        UNIT_ASSERT_VALUES_EQUAL(extracted.GetCount(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetBatches().size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetLastBatch().GetOffset(), 12u);
        // GetCount still uses head.Offset == first batch offset invariant.
        head.Offset = 12;
        UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 1u);
    }

    Y_UNIT_TEST(ClearResetsState) {
        THead head;
        head.Offset = 5;
        head.PartNo = 1;
        head.PackedSize = 100;
        head.AddBatch(TBatch(5, 1));
        head.AddBlob(MakeSimpleBlob("a", 1, "d"));

        head.Clear();
        UNIT_ASSERT_VALUES_EQUAL(head.Offset, 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.PartNo, 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.PackedSize, 0u);
        UNIT_ASSERT(head.GetBatches().empty());
        UNIT_ASSERT_VALUES_EQUAL(head.GetInternalPartsCount(), 0u);
    }

    Y_UNIT_TEST(MutableBatchPackUnpack) {
        THead head;
        head.Offset = 0;
        head.AddBatch(TBatch(0, 0));
        head.AddBlob(MakeSimpleBlob("src", 1, "payload", 3, true));

        head.MutableLastBatch().Pack();
        UNIT_ASSERT(head.GetLastBatch().Packed);
        UNIT_ASSERT(head.GetLastBatch().Header.GetFormat() == NKikimrPQ::TBatchHeader::ECompressed);

        head.MutableLastBatch().Unpack();
        UNIT_ASSERT(!head.GetLastBatch().Packed);
        UNIT_ASSERT_VALUES_EQUAL(head.GetLastBatch().Blobs[0].LogicalMessageCount, 3u);
        UNIT_ASSERT(head.GetLastBatch().Blobs[0].IsBatch);
    }

    Y_UNIT_TEST(OffsetDeltaWithoutBatchingSurvivesPack) {
        THead head;
        head.Offset = 100;
        head.AddBatch(TBatch(100, 0));
        head.AddBlob(MakeSimpleBlob("src", 1, "ordinary message"));

        UNIT_ASSERT(!head.GetLastBatch().HasOffsetDelta());
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 1u);
        head.MutableLastBatch().Pack();
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 1u);
        head.MutableLastBatch().Unpack();
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 1u);
    }

    Y_UNIT_TEST(OffsetDeltaWithoutBatchingIncludesLastPackedBatch) {
        THead head;
        head.Offset = 100;
        // These are internal storage batches; every client message occupies one offset.
        for (ui64 offset : {100u, 105u}) {
            head.AddBatch(TBatch(offset, 0));
            for (ui64 i = 0; i < 5; ++i) {
                head.AddBlob(MakeSimpleBlob("src", offset + i, "ordinary message"));
            }
            UNIT_ASSERT(!head.GetLastBatch().HasOffsetDelta());
            head.MutableLastBatch().Pack();
        }

        UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 10u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 10u);
    }

    void CheckOrdinaryMultipartOffsetDelta(bool includeFirstPart) {
        THead head;
        head.Offset = 100;
        head.PartNo = includeFirstPart ? 0 : 1;
        const auto ts = TInstant::Seconds(1);
        if (includeFirstPart) {
            head.AddBatch(TBatch(100, 0));
            head.AddBlob(TClientBlob(
                TString("src"), 1, TString(512_KB, 'x'), TPartData{0, 2, 1_MB},
                ts, ts, 1_MB, "", ""));
            head.MutableLastBatch().Pack();
        }

        // An internal batch may end with an intermediate part; offset delta still
        // includes that message once the head ends on its last part.
        head.AddBatch(TBatch(100, 1));
        head.AddBlob(TClientBlob(
            TString("src"), 1, TString(512_KB, 'x'), TPartData{1, 2, 1_MB},
            ts, ts, 1_MB, "", ""));

        UNIT_ASSERT(!head.GetLastBatch().HasOffsetDelta());
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 1u);
        head.MutableLastBatch().Pack();
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 1u);
        head.MutableLastBatch().Unpack();
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 1u);
    }

    Y_UNIT_TEST(OffsetDeltaWithoutBatchingMultipartAcrossBatchesSurvivesPack) {
        CheckOrdinaryMultipartOffsetDelta(true);
    }

    Y_UNIT_TEST(OffsetDeltaWithoutBatchingLastPartSurvivesPack) {
        CheckOrdinaryMultipartOffsetDelta(false);
    }

    Y_UNIT_TEST(GetOffsetDeltaIncludesIncompleteTrailingPart) {
        THead head;
        head.Offset = 100;
        head.AddBatch(TBatch(100, 0));
        const auto ts = TInstant::Seconds(1);
        head.AddBlob(TClientBlob(
            TString("src"), 1, TString(512_KB, 'x'), TPartData{0, 2, 1_MB},
            ts, ts, 1_MB, "", ""));

        UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 1u);

        head.AddBlob(TClientBlob(
            TString("src"), 1, TString(512_KB, 'y'), TPartData{1, 2, 1_MB},
            ts, ts, 1_MB, "", ""));
        UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 1u);
    }

    Y_UNIT_TEST(AddPackedBatchPreservesTrailingOffsetDelta) {
        const TTestMaxHeaderSizeGuard guard(true);
        const auto ts = TInstant::Seconds(1);
        for (ui32 logicalMessageCount : {1u, 5u}) {
            THead head;
            head.Offset = 100;
            head.AddBatch(TBatch(100, 0));
            head.AddBlob(MakeSimpleBlob("src", 1, "first message"));

            TBatch first(101, 0);
            first.SetOffsetDelta(0); // Explicitly use the extended header, independently of the default flag.
            first.AddBlob(MakeSimpleBlob("src", 2, "second message"));
            first.AddBlob(TClientBlob(
                TString("src"), 3, TString(512_KB, 'x'), TPartData{0, 2, 1_MB},
                ts, ts, 1_MB, "", "", logicalMessageCount, logicalMessageCount > 1));
            first.Pack();
            UNIT_ASSERT(first.Blobs.empty());

            head.AddBatch(first);
            UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(head.TrailingOffsetDelta, logicalMessageCount);
            UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 2u + logicalMessageCount);

            TBatch last(102, 1);
            last.SetOffsetDelta(0);
            last.AddBlob(TClientBlob(
                TString("src"), 3, TString(512_KB, 'y'), TPartData{1, 2, 1_MB},
                ts, ts, 1_MB, "", "", logicalMessageCount, logicalMessageCount > 1));
            last.Pack();

            head.AddBatch(last);
            UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 2u + logicalMessageCount);
            UNIT_ASSERT_VALUES_EQUAL(head.TrailingOffsetDelta, 0u);
            UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 2u + logicalMessageCount);
        }
    }

    Y_UNIT_TEST(AddPackedBatchWithCompleteMultipartMessage) {
        const TTestMaxHeaderSizeGuard guard(true);
        const auto ts = TInstant::Seconds(1);
        for (ui32 logicalMessageCount : {1u, 5u}) {
            TBatch batch(100, 0);
            batch.SetOffsetDelta(0);
            for (ui16 partNo : {0, 1}) {
                batch.AddBlob(TClientBlob(
                    TString("src"), 1, TString(512_KB, 'x'), TPartData{partNo, 2, 1_MB},
                    ts, ts, 1_MB, "", "", logicalMessageCount, logicalMessageCount > 1));
            }
            batch.Pack();

            THead head;
            head.Offset = 100;
            head.AddBatch(batch);
            UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), logicalMessageCount);
            UNIT_ASSERT_VALUES_EQUAL(head.TrailingOffsetDelta, 0u);
            UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), logicalMessageCount);
        }
    }

    Y_UNIT_TEST(GetOffsetDeltaWithLMC) {
        THead head;
        head.Offset = 100;
        TBatch batch(100, 0);
        batch.AddBlob(MakeSimpleBlob("a", 1, "x", 5));
        head.AddBatch(batch);

        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 5u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 5u);
    }
}

Y_UNIT_TEST_SUITE(PartitionedBlob) {
    // Moved from ydb/core/persqueue/ut/internals_ut.cpp
    Y_UNIT_TEST(TestPartitionedBlobSimpleTest) {
        THead head;
        THead newHead;

        TPartitionedBlob blob(TPartitionId(0), 0, "sourceId", 1, 1, 10, head, newHead, false, false, 8_MB);
        TClientBlob clientBlob("sourceId", 1, "valuevalue", TMaybe<TPartData>(), TInstant::MilliSeconds(1), TInstant::MilliSeconds(1), 0, "123", "123");
        UNIT_ASSERT(blob.IsInited());
        TString error;
        UNIT_ASSERT(blob.IsNextPart("sourceId", 1, 0, &error));

        blob.Add(std::move(clientBlob));
        UNIT_ASSERT(blob.IsComplete());
        UNIT_ASSERT(blob.GetFormedBlobs().empty());
        UNIT_ASSERT(blob.GetClientBlobs().size() == 1);
    }

    void TestPartitionedBlobCompaction(bool headCompacted, ui32 parts, ui32 partSize, ui32 leftInHead)
    {
        TVector<TClientBlob> all;

        THead head;
        head.Offset = 100;
        head.AddBatch(TBatch(head.Offset, 0));
        for (ui32 i = 0; i < 50; ++i) {
            TString value(100_KB, 'a');
            head.AddBlob(TClientBlob(
                "sourceId" + TString(1,'a' + rand() % 26), i + 1, std::move(value), TMaybe<TPartData>(),
                TInstant::MilliSeconds(i + 1),  TInstant::MilliSeconds(i + 1), 1, "", ""
            ));
            if (!headCompacted)
                all.push_back(head.GetLastBatch().Blobs.back());
        }
        head.MutableLastBatch().Pack();
        UNIT_ASSERT(head.GetLastBatch().Header.GetFormat() == NKikimrPQ::TBatchHeader::ECompressed);
        head.MutableLastBatch().Unpack();
        head.MutableLastBatch().Pack();
        TString str;
        head.GetLastBatch().SerializeTo(str);
        auto header = ExtractHeader(str.c_str(), str.size());
        TBatch batch(header, str.c_str() + header.ByteSize() + sizeof(ui16));
        batch.Unpack();

        head.PackedSize = head.GetLastBatch().GetPackedSize();
        UNIT_ASSERT(head.GetLastBatch().GetUnpackedSize() + GetMaxHeaderSize() >= head.GetLastBatch().GetPackedSize());
        THead newHead;
        newHead.Offset = head.GetNextOffset();
        newHead.AddBatch(TBatch(newHead.Offset, 0));
        for (ui32 i = 0; i < 10; ++i) {
            TString value(100_KB, 'a');
            newHead.AddBlob(TClientBlob(
                "sourceId2", i + 1, std::move(value), TMaybe<TPartData>(),
                TInstant::MilliSeconds(i + 1000), TInstant::MilliSeconds(i + 1000), 1, "", ""
            ));
            all.push_back(newHead.GetLastBatch().Blobs.back()); //newHead always glued
        }
        newHead.PackedSize = newHead.GetLastBatch().GetUnpackedSize();
        TString value2(partSize, 'b');
        ui32 maxBlobSize = 8 << 20;
        TPartitionedBlob blob(TPartitionId(0), newHead.GetNextOffset(), "sourceId3", 1, parts, parts * value2.size(), head, newHead, headCompacted, false, maxBlobSize);

        TVector<TPartitionedBlob::TFormedBlobInfo> formed;

        TString error;
        for (ui32 i = 0; i < parts; ++i) {
            UNIT_ASSERT(!blob.IsComplete());
            UNIT_ASSERT(blob.IsNextPart("sourceId3", 1, i, &error));
            TMaybe<TPartData> partData = TPartData(i, parts, value2.size());
            TString v = value2;
            TClientBlob clientBlob(
                "soruceId3", 1, std::move(v), std::move(partData),
                TInstant::MilliSeconds(1), TInstant::MilliSeconds(1), 1, "", ""
            );
            all.push_back(clientBlob);
            auto res = blob.Add(std::move(clientBlob));
            if (res && !res->Value.empty())
                formed.emplace_back(*res);
        }
        UNIT_ASSERT(blob.IsComplete());
        UNIT_ASSERT(formed.size() == blob.GetFormedBlobs().size());
        for (ui32 i = 0; i < formed.size(); ++i) {
            UNIT_ASSERT(formed[i].Key == blob.GetFormedBlobs()[i].OldKey);
            UNIT_ASSERT(formed[i].Value.size() == blob.GetFormedBlobs()[i].Size);
            UNIT_ASSERT(formed[i].Value.size() <= 8_MB);
            UNIT_ASSERT(formed[i].Value.size() > 6_MB);
        }
        TVector<TClientBlob> real;
        ui32 nextOffset = headCompacted ? newHead.Offset : head.Offset;
        for (auto& p : formed) {
            const char* data = p.Value.c_str();
            const char* end = data + p.Value.size();
            ui64 offset = p.Key.GetOffset();
            UNIT_ASSERT(offset == nextOffset);
            while(data < end) {
                auto header = ExtractHeader(data, end - data);
                UNIT_ASSERT(header.GetOffset() == nextOffset);
                nextOffset += header.GetCount();
                data += header.ByteSize() + sizeof(ui16);
                TBatch batch(header, data);
                data += header.GetPayloadSize();
                batch.Unpack();
                for (auto& b: batch.Blobs) {
                    real.push_back(b);
                }
            }
        }
        ui32 s = 0;
        ui32 c = 0;

        if (formed.empty()) { //nothing compacted - newHead must be here

            if (!headCompacted) {
                for (ui32 pp = 0; pp < head.GetBatches().size(); ++pp) {
                    head.MutableBatch(pp).Unpack();
                    for (const auto& b : head.GetBatch(pp).Blobs)
                        real.push_back(b);
                }
            }

            for (ui32 pp = 0; pp < newHead.GetBatches().size(); ++pp) {
                newHead.MutableBatch(pp).Unpack();
                for (const auto& b : newHead.GetBatch(pp).Blobs)
                    real.push_back(b);
            }
        }

        for (const auto& p : blob.GetClientBlobs()) {
            real.push_back(p);
            c++;
            s += p.GetSerializedSize();
        }

        UNIT_ASSERT(c == leftInHead);
        UNIT_ASSERT(s + GetMaxHeaderSize() <= maxBlobSize);
        UNIT_ASSERT(real.size() == all.size());
        for (ui32 i = 0; i < all.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(all[i].SourceId, real[i].SourceId);
            UNIT_ASSERT_VALUES_EQUAL(all[i].SeqNo, real[i].SeqNo);
            UNIT_ASSERT_VALUES_EQUAL(all[i].Data, real[i].Data);
            UNIT_ASSERT_VALUES_EQUAL(all[i].PartData.Defined(), real[i].PartData.Defined());
            if (all[i].PartData.Defined()) {
                UNIT_ASSERT_VALUES_EQUAL(all[i].PartData->PartNo, real[i].PartData->PartNo);
                UNIT_ASSERT_VALUES_EQUAL(all[i].PartData->TotalParts, real[i].PartData->TotalParts);
                UNIT_ASSERT_VALUES_EQUAL(all[i].PartData->TotalSize, real[i].PartData->TotalSize);
            }
        }
    }

    Y_UNIT_TEST(TestPartitionedBigTest) {
        TestPartitionedBlobCompaction(true, 100, 400_KB, 3);
        TestPartitionedBlobCompaction(false, 100, 512_KB - 9 - sizeof(ui64) - sizeof(ui16) - 100, 16);
        TestPartitionedBlobCompaction(false, 101, 512_KB - 9 - sizeof(ui64) - sizeof(ui16) - 100, 1);
        TestPartitionedBlobCompaction(false, 1, 512_KB - 9 - sizeof(ui64) - sizeof(ui16) - 100, 1);
        TestPartitionedBlobCompaction(true, 1, 512_KB - 9 - sizeof(ui64) - sizeof(ui16) - 100, 1);
        TestPartitionedBlobCompaction(true, 101, 512_KB - 9 - sizeof(ui64) - sizeof(ui16) - 100, 7);
    }

    Y_UNIT_TEST(IsNextPartRejectsMismatch) {
        THead head;
        THead newHead;
        TPartitionedBlob blob(
            TPartitionId(0), 0, "sourceId", 5, 3, 100, head, newHead, false, false, 8_MB);

        TString error;
        UNIT_ASSERT(!blob.IsNextPart("other", 5, 0, &error));
        UNIT_ASSERT(error.find("waited sourceId") != TString::npos);

        error.clear();
        UNIT_ASSERT(!blob.IsNextPart("sourceId", 6, 0, &error));
        UNIT_ASSERT(error.find("seqNo") != TString::npos);

        error.clear();
        UNIT_ASSERT(!blob.IsNextPart("sourceId", 5, 1, &error));
        UNIT_ASSERT(error.find("partNo") != TString::npos);

        error.clear();
        UNIT_ASSERT(blob.IsNextPart("sourceId", 5, 0, &error));
    }

    Y_UNIT_TEST(AddKeyRenamePath) {
        THead head;
        THead newHead;
        newHead.Offset = 100;

        TPartitionedBlob blob(
            TPartitionId(3), 100, "src", 1, 1, 10, head, newHead, true, false, 8_MB, 0, false);

        auto oldKey = TKey::ForBody(
            TKeyPrefix::TypeData, TPartitionId(3), 50, 0, 5, 0);
        auto ts = TInstant::Seconds(42);
        auto res = blob.Add(oldKey, 12345, ts, false);
        UNIT_ASSERT(!res.has_value());
        UNIT_ASSERT(blob.HasFormedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(blob.GetFormedBlobs().size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(blob.GetFormedBlobs()[0].OldKey.ToString(), oldKey.ToString());
        UNIT_ASSERT_VALUES_EQUAL(blob.GetFormedBlobs()[0].NewKey.GetOffset(), 100u);
        UNIT_ASSERT_VALUES_EQUAL(blob.GetFormedBlobs()[0].Size, 12345u);
        UNIT_ASSERT_VALUES_EQUAL(blob.GetFormedBlobs()[0].CreationUnixTime, ts);
    }

    Y_UNIT_TEST(GetOffsetDeltaCountsPendingBlobs) {
        THead head;
        THead newHead;
        newHead.Offset = 0;

        TPartitionedBlob blob(
            TPartitionId(0), 0, "src", 1, 2, 20, head, newHead, true, false, 8_MB);

        blob.Add(MakeSimpleBlob("src", 1, "p0")); // treated as complete part count via LogicalMessageCount
        // After first of two parts: not complete yet; offset delta from pending blobs with PartNo==0 / no PartData
        UNIT_ASSERT_VALUES_EQUAL(blob.GetOffsetDelta(), 1u);
    }
}

Y_UNIT_TEST_SUITE(Head) {
    Y_UNIT_TEST(EmptyHead) {
        THead head;
        UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetNextOffset(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetInternalPartsCount(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(0, 0), Max<ui32>());
        UNIT_ASSERT(head.GetBatches().empty());
    }

    Y_UNIT_TEST(MultiBatchFindPosAndCount) {
        THead head;
        head.Offset = 100;

        TBatch batch0(100, 0);
        batch0.AddBlob(MakeSimpleBlob("a", 1, "d1"));
        batch0.AddBlob(MakeSimpleBlob("a", 2, "d2"));
        head.AddBatch(batch0);

        TBatch batch1(102, 0);
        batch1.AddBlob(MakeSimpleBlob("b", 1, "d3", 5));
        head.AddBatch(batch1);

        UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 7u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetNextOffset(), 107u);
        UNIT_ASSERT(head.GetOffsetDelta() >= 7u);
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(99, 0), Max<ui32>());
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(100, 0), 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(101, 0), 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(102, 0), 1u);
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(106, 0), 1u);
    }

    Y_UNIT_TEST(FindPosRewindsMultipartClientBatch) {
        const TTestMaxHeaderSizeGuard guard(true);
        const auto ts = TInstant::Seconds(1);
        constexpr ui64 offset = 100;
        constexpr ui16 totalParts = 3;

        for (ui32 logicalMessageCount : {1u, 5u}) {
            for (ui32 bytesPerPart : {4u, static_cast<ui32>(512_KB)}) {
                for (bool packed : {false, true}) {
                    THead head;
                    head.Offset = offset - 2;
                    head.AddBatch(TBatch(offset - 2, 0));
                    head.AddBlob(MakeSimpleBlob("src", 1, "before-a"));
                    head.AddBlob(MakeSimpleBlob("src", 2, "before-b"));
                    for (ui16 partNo = 0; partNo < totalParts; ++partNo) {
                        if (partNo > 0) {
                            head.AddBatch(TBatch(offset, partNo));
                        }
                        head.AddBlob(TClientBlob(
                            TString("src"), 3, TString(bytesPerPart, 'x'),
                            TPartData{partNo, totalParts, bytesPerPart * totalParts},
                            ts, ts, bytesPerPart * totalParts, "", "",
                            logicalMessageCount, logicalMessageCount > 1));
                    }
                    head.AddBlob(MakeSimpleBlob("src", 4, "after"));
                    if (packed) {
                        for (ui32 i = 0; i < totalParts; ++i) {
                            head.MutableBatch(i).Pack();
                        }
                    }

                    UNIT_ASSERT_VALUES_EQUAL(head.FindPos(offset - 3, 0), Max<ui32>());
                    UNIT_ASSERT_VALUES_EQUAL(head.FindPos(offset - 1, 0), 0u);
                    for (ui16 partNo = 0; partNo < totalParts; ++partNo) {
                        // Both the container's start and an interior logical offset
                        // must select the storage batch holding the requested part.
                        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(offset, partNo), partNo);
                        UNIT_ASSERT_VALUES_EQUAL(
                            head.FindPos(offset + logicalMessageCount - 1, partNo), partNo);
                    }
                    // The next message is in the last storage batch: do not rewind.
                    UNIT_ASSERT_VALUES_EQUAL(head.FindPos(offset + logicalMessageCount, 0), 2u);
                    for (ui32 i = 0; i < totalParts; ++i) {
                        UNIT_ASSERT_VALUES_EQUAL(head.GetBatch(i).Packed, packed);
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(FindPosKeepsLegacyBatchesAndGaps) {
        THead head;
        head.Offset = 100;
        TBatch legacy(100, 0);
        legacy.AddBlob(MakeSimpleBlob("src", 1, "legacy"));
        legacy.ClearOffsetDelta();
        legacy.Pack();
        head.AddBatch(legacy);

        TBatch batch(110, 0);
        batch.AddBlob(MakeSimpleBlob("src", 2, "client batch", 5, true));
        batch.Pack();
        head.AddBatch(batch);

        UNIT_ASSERT(!head.GetBatch(0).HasOffsetDelta());
        UNIT_ASSERT(head.GetBatch(1).HasOffsetDelta());
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(99, 0), Max<ui32>());
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(100, 0), 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(105, 0), 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(110, 0), 1u);
        UNIT_ASSERT_VALUES_EQUAL(head.FindPos(113, 0), 1u);
    }

    Y_UNIT_TEST(AddBlobUpdatesInternalParts) {
        THead head;
        head.Offset = 0;
        head.AddBatch(TBatch(0, 0));

        const auto ts = TInstant::Seconds(1);
        head.AddBlob(TClientBlob(
            TString("src"), 1, TString("p0"), TPartData{0, 2, 10},
            ts, ts, 10, "", ""));
        UNIT_ASSERT_VALUES_EQUAL(head.GetInternalPartsCount(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 0u);

        head.AddBlob(TClientBlob(
            TString("src"), 1, TString("p1"), TPartData{1, 2, 10},
            ts, ts, 10, "", ""));
        // Non-last parts remain counted as internal even after the message completes.
        UNIT_ASSERT_VALUES_EQUAL(head.GetInternalPartsCount(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetLastBatch().Blobs.size(), 2u);
    }

    Y_UNIT_TEST(ExtractFirstBatch) {
        THead head;
        head.Offset = 10;

        TBatch batch0(10, 0);
        batch0.AddBlob(MakeSimpleBlob("a", 1, "x", 2));
        head.AddBatch(batch0);

        TBatch batch1(12, 0);
        batch1.AddBlob(MakeSimpleBlob("b", 1, "y"));
        head.AddBatch(batch1);

        UNIT_ASSERT_VALUES_EQUAL(head.GetBatches().size(), 2u);
        auto extracted = head.ExtractFirstBatch();
        UNIT_ASSERT_VALUES_EQUAL(extracted.GetOffset(), 10u);
        UNIT_ASSERT_VALUES_EQUAL(extracted.GetCount(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetBatches().size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetLastBatch().GetOffset(), 12u);
        // GetCount still uses head.Offset == first batch offset invariant.
        head.Offset = 12;
        UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 1u);
    }

    Y_UNIT_TEST(ClearResetsState) {
        THead head;
        head.Offset = 5;
        head.PartNo = 1;
        head.PackedSize = 100;
        head.AddBatch(TBatch(5, 1));
        head.AddBlob(MakeSimpleBlob("a", 1, "d"));

        head.Clear();
        UNIT_ASSERT_VALUES_EQUAL(head.Offset, 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.PartNo, 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.PackedSize, 0u);
        UNIT_ASSERT(head.GetBatches().empty());
        UNIT_ASSERT_VALUES_EQUAL(head.GetInternalPartsCount(), 0u);
    }

    Y_UNIT_TEST(MutableBatchPackUnpack) {
        THead head;
        head.Offset = 0;
        head.AddBatch(TBatch(0, 0));
        head.AddBlob(MakeSimpleBlob("src", 1, "payload", 3, true));

        head.MutableLastBatch().Pack();
        UNIT_ASSERT(head.GetLastBatch().Packed);
        UNIT_ASSERT(head.GetLastBatch().Header.GetFormat() == NKikimrPQ::TBatchHeader::ECompressed);

        head.MutableLastBatch().Unpack();
        UNIT_ASSERT(!head.GetLastBatch().Packed);
        UNIT_ASSERT_VALUES_EQUAL(head.GetLastBatch().Blobs[0].LogicalMessageCount, 3u);
        UNIT_ASSERT(head.GetLastBatch().Blobs[0].IsBatch);
    }

    Y_UNIT_TEST(OffsetDeltaWithoutBatchingSurvivesPack) {
        THead head;
        head.Offset = 100;
        head.AddBatch(TBatch(100, 0));
        head.AddBlob(MakeSimpleBlob("src", 1, "ordinary message"));

        UNIT_ASSERT(!head.GetLastBatch().HasOffsetDelta());
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 1u);
        head.MutableLastBatch().Pack();
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 1u);
        head.MutableLastBatch().Unpack();
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 1u);
    }

    Y_UNIT_TEST(OffsetDeltaWithoutBatchingIncludesLastPackedBatch) {
        THead head;
        head.Offset = 100;
        // These are internal storage batches; every client message occupies one offset.
        for (ui64 offset : {100u, 105u}) {
            head.AddBatch(TBatch(offset, 0));
            for (ui64 i = 0; i < 5; ++i) {
                head.AddBlob(MakeSimpleBlob("src", offset + i, "ordinary message"));
            }
            UNIT_ASSERT(!head.GetLastBatch().HasOffsetDelta());
            head.MutableLastBatch().Pack();
        }

        UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 10u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 10u);
    }

    void CheckOrdinaryMultipartOffsetDelta(bool includeFirstPart) {
        THead head;
        head.Offset = 100;
        head.PartNo = includeFirstPart ? 0 : 1;
        const auto ts = TInstant::Seconds(1);
        if (includeFirstPart) {
            head.AddBatch(TBatch(100, 0));
            head.AddBlob(TClientBlob(
                TString("src"), 1, TString(512_KB, 'x'), TPartData{0, 2, 1_MB},
                ts, ts, 1_MB, "", ""));
            head.MutableLastBatch().Pack();
        }

        // An internal batch may end with an intermediate part; offset delta still
        // includes that message once the head ends on its last part.
        head.AddBatch(TBatch(100, 1));
        head.AddBlob(TClientBlob(
            TString("src"), 1, TString(512_KB, 'x'), TPartData{1, 2, 1_MB},
            ts, ts, 1_MB, "", ""));

        UNIT_ASSERT(!head.GetLastBatch().HasOffsetDelta());
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 1u);
        head.MutableLastBatch().Pack();
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 1u);
        head.MutableLastBatch().Unpack();
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 1u);
    }

    Y_UNIT_TEST(OffsetDeltaWithoutBatchingMultipartAcrossBatchesSurvivesPack) {
        CheckOrdinaryMultipartOffsetDelta(true);
    }

    Y_UNIT_TEST(OffsetDeltaWithoutBatchingLastPartSurvivesPack) {
        CheckOrdinaryMultipartOffsetDelta(false);
    }

    Y_UNIT_TEST(GetOffsetDeltaIncludesIncompleteTrailingPart) {
        THead head;
        head.Offset = 100;
        head.AddBatch(TBatch(100, 0));
        const auto ts = TInstant::Seconds(1);
        head.AddBlob(TClientBlob(
            TString("src"), 1, TString(512_KB, 'x'), TPartData{0, 2, 1_MB},
            ts, ts, 1_MB, "", ""));

        UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 1u);

        head.AddBlob(TClientBlob(
            TString("src"), 1, TString(512_KB, 'y'), TPartData{1, 2, 1_MB},
            ts, ts, 1_MB, "", ""));
        UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 1u);
    }

    Y_UNIT_TEST(AddPackedBatchPreservesTrailingOffsetDelta) {
        const TTestMaxHeaderSizeGuard guard(true);
        const auto ts = TInstant::Seconds(1);
        for (ui32 logicalMessageCount : {1u, 5u}) {
            THead head;
            head.Offset = 100;
            head.AddBatch(TBatch(100, 0));
            head.AddBlob(MakeSimpleBlob("src", 1, "first message"));

            TBatch first(101, 0);
            first.SetOffsetDelta(0); // Explicitly use the extended header, independently of the default flag.
            first.AddBlob(MakeSimpleBlob("src", 2, "second message"));
            first.AddBlob(TClientBlob(
                TString("src"), 3, TString(512_KB, 'x'), TPartData{0, 2, 1_MB},
                ts, ts, 1_MB, "", "", logicalMessageCount, logicalMessageCount > 1));
            first.Pack();
            UNIT_ASSERT(first.Blobs.empty());

            head.AddBatch(first);
            UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(head.TrailingOffsetDelta, logicalMessageCount);
            UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 2u + logicalMessageCount);

            TBatch last(102, 1);
            last.SetOffsetDelta(0);
            last.AddBlob(TClientBlob(
                TString("src"), 3, TString(512_KB, 'y'), TPartData{1, 2, 1_MB},
                ts, ts, 1_MB, "", "", logicalMessageCount, logicalMessageCount > 1));
            last.Pack();

            head.AddBatch(last);
            UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 2u + logicalMessageCount);
            UNIT_ASSERT_VALUES_EQUAL(head.TrailingOffsetDelta, 0u);
            UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 2u + logicalMessageCount);
        }
    }

    Y_UNIT_TEST(AddPackedBatchWithCompleteMultipartMessage) {
        const TTestMaxHeaderSizeGuard guard(true);
        const auto ts = TInstant::Seconds(1);
        for (ui32 logicalMessageCount : {1u, 5u}) {
            TBatch batch(100, 0);
            batch.SetOffsetDelta(0);
            for (ui16 partNo : {0, 1}) {
                batch.AddBlob(TClientBlob(
                    TString("src"), 1, TString(512_KB, 'x'), TPartData{partNo, 2, 1_MB},
                    ts, ts, 1_MB, "", "", logicalMessageCount, logicalMessageCount > 1));
            }
            batch.Pack();

            THead head;
            head.Offset = 100;
            head.AddBatch(batch);
            UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), logicalMessageCount);
            UNIT_ASSERT_VALUES_EQUAL(head.TrailingOffsetDelta, 0u);
            UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), logicalMessageCount);
        }
    }

    Y_UNIT_TEST(GetOffsetDeltaWithLMC) {
        THead head;
        head.Offset = 100;
        TBatch batch(100, 0);
        batch.AddBlob(MakeSimpleBlob("a", 1, "x", 5));
        head.AddBatch(batch);

        UNIT_ASSERT_VALUES_EQUAL(head.GetOffsetDelta(), 5u);
        UNIT_ASSERT_VALUES_EQUAL(head.GetCount(), 5u);
    }
}

Y_UNIT_TEST_SUITE(PartitionedBlob) {
    // Moved from ydb/core/persqueue/ut/internals_ut.cpp
    Y_UNIT_TEST(TestPartitionedBlobSimpleTest) {
        THead head;
        THead newHead;

        TPartitionedBlob blob(TPartitionId(0), 0, "sourceId", 1, 1, 10, head, newHead, false, false, 8_MB);
        TClientBlob clientBlob("sourceId", 1, "valuevalue", TMaybe<TPartData>(), TInstant::MilliSeconds(1), TInstant::MilliSeconds(1), 0, "123", "123");
        UNIT_ASSERT(blob.IsInited());
        TString error;
        UNIT_ASSERT(blob.IsNextPart("sourceId", 1, 0, &error));

        blob.Add(std::move(clientBlob));
        UNIT_ASSERT(blob.IsComplete());
        UNIT_ASSERT(blob.GetFormedBlobs().empty());
        UNIT_ASSERT(blob.GetClientBlobs().size() == 1);
    }

    void TestPartitionedBlobCompaction(bool headCompacted, ui32 parts, ui32 partSize, ui32 leftInHead)
    {
        TVector<TClientBlob> all;

        THead head;
        head.Offset = 100;
        head.AddBatch(TBatch(head.Offset, 0));
        for (ui32 i = 0; i < 50; ++i) {
            TString value(100_KB, 'a');
            head.AddBlob(TClientBlob(
                "sourceId" + TString(1,'a' + rand() % 26), i + 1, std::move(value), TMaybe<TPartData>(),
                TInstant::MilliSeconds(i + 1),  TInstant::MilliSeconds(i + 1), 1, "", ""
            ));
            if (!headCompacted)
                all.push_back(head.GetLastBatch().Blobs.back());
        }
        head.MutableLastBatch().Pack();
        UNIT_ASSERT(head.GetLastBatch().Header.GetFormat() == NKikimrPQ::TBatchHeader::ECompressed);
        head.MutableLastBatch().Unpack();
        head.MutableLastBatch().Pack();
        TString str;
        head.GetLastBatch().SerializeTo(str);
        auto header = ExtractHeader(str.c_str(), str.size());
        TBatch batch(header, str.c_str() + header.ByteSize() + sizeof(ui16));
        batch.Unpack();

        head.PackedSize = head.GetLastBatch().GetPackedSize();
        UNIT_ASSERT(head.GetLastBatch().GetUnpackedSize() + GetMaxHeaderSize() >= head.GetLastBatch().GetPackedSize());
        THead newHead;
        newHead.Offset = head.GetNextOffset();
        newHead.AddBatch(TBatch(newHead.Offset, 0));
        for (ui32 i = 0; i < 10; ++i) {
            TString value(100_KB, 'a');
            newHead.AddBlob(TClientBlob(
                "sourceId2", i + 1, std::move(value), TMaybe<TPartData>(),
                TInstant::MilliSeconds(i + 1000), TInstant::MilliSeconds(i + 1000), 1, "", ""
            ));
            all.push_back(newHead.GetLastBatch().Blobs.back()); //newHead always glued
        }
        newHead.PackedSize = newHead.GetLastBatch().GetUnpackedSize();
        TString value2(partSize, 'b');
        ui32 maxBlobSize = 8 << 20;
        TPartitionedBlob blob(TPartitionId(0), newHead.GetNextOffset(), "sourceId3", 1, parts, parts * value2.size(), head, newHead, headCompacted, false, maxBlobSize);

        TVector<TPartitionedBlob::TFormedBlobInfo> formed;

        TString error;
        for (ui32 i = 0; i < parts; ++i) {
            UNIT_ASSERT(!blob.IsComplete());
            UNIT_ASSERT(blob.IsNextPart("sourceId3", 1, i, &error));
            TMaybe<TPartData> partData = TPartData(i, parts, value2.size());
            TString v = value2;
            TClientBlob clientBlob(
                "soruceId3", 1, std::move(v), std::move(partData),
                TInstant::MilliSeconds(1), TInstant::MilliSeconds(1), 1, "", ""
            );
            all.push_back(clientBlob);
            auto res = blob.Add(std::move(clientBlob));
            if (res && !res->Value.empty())
                formed.emplace_back(*res);
        }
        UNIT_ASSERT(blob.IsComplete());
        UNIT_ASSERT(formed.size() == blob.GetFormedBlobs().size());
        for (ui32 i = 0; i < formed.size(); ++i) {
            UNIT_ASSERT(formed[i].Key == blob.GetFormedBlobs()[i].OldKey);
            UNIT_ASSERT(formed[i].Value.size() == blob.GetFormedBlobs()[i].Size);
            UNIT_ASSERT(formed[i].Value.size() <= 8_MB);
            UNIT_ASSERT(formed[i].Value.size() > 6_MB);
        }
        TVector<TClientBlob> real;
        ui32 nextOffset = headCompacted ? newHead.Offset : head.Offset;
        for (auto& p : formed) {
            const char* data = p.Value.c_str();
            const char* end = data + p.Value.size();
            ui64 offset = p.Key.GetOffset();
            UNIT_ASSERT(offset == nextOffset);
            while(data < end) {
                auto header = ExtractHeader(data, end - data);
                UNIT_ASSERT(header.GetOffset() == nextOffset);
                nextOffset += header.GetCount();
                data += header.ByteSize() + sizeof(ui16);
                TBatch batch(header, data);
                data += header.GetPayloadSize();
                batch.Unpack();
                for (auto& b: batch.Blobs) {
                    real.push_back(b);
                }
            }
        }
        ui32 s = 0;
        ui32 c = 0;

        if (formed.empty()) { //nothing compacted - newHead must be here

            if (!headCompacted) {
                for (ui32 pp = 0; pp < head.GetBatches().size(); ++pp) {
                    head.MutableBatch(pp).Unpack();
                    for (const auto& b : head.GetBatch(pp).Blobs)
                        real.push_back(b);
                }
            }

            for (ui32 pp = 0; pp < newHead.GetBatches().size(); ++pp) {
                newHead.MutableBatch(pp).Unpack();
                for (const auto& b : newHead.GetBatch(pp).Blobs)
                    real.push_back(b);
            }
        }

        for (const auto& p : blob.GetClientBlobs()) {
            real.push_back(p);
            c++;
            s += p.GetSerializedSize();
        }

        UNIT_ASSERT(c == leftInHead);
        UNIT_ASSERT(s + GetMaxHeaderSize() <= maxBlobSize);
        UNIT_ASSERT(real.size() == all.size());
        for (ui32 i = 0; i < all.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(all[i].SourceId, real[i].SourceId);
            UNIT_ASSERT_VALUES_EQUAL(all[i].SeqNo, real[i].SeqNo);
            UNIT_ASSERT_VALUES_EQUAL(all[i].Data, real[i].Data);
            UNIT_ASSERT_VALUES_EQUAL(all[i].PartData.Defined(), real[i].PartData.Defined());
            if (all[i].PartData.Defined()) {
                UNIT_ASSERT_VALUES_EQUAL(all[i].PartData->PartNo, real[i].PartData->PartNo);
                UNIT_ASSERT_VALUES_EQUAL(all[i].PartData->TotalParts, real[i].PartData->TotalParts);
                UNIT_ASSERT_VALUES_EQUAL(all[i].PartData->TotalSize, real[i].PartData->TotalSize);
            }
        }
    }

    Y_UNIT_TEST(TestPartitionedBigTest) {
        TestPartitionedBlobCompaction(true, 100, 400_KB, 3);
        TestPartitionedBlobCompaction(false, 100, 512_KB - 9 - sizeof(ui64) - sizeof(ui16) - 100, 16);
        TestPartitionedBlobCompaction(false, 101, 512_KB - 9 - sizeof(ui64) - sizeof(ui16) - 100, 1);
        TestPartitionedBlobCompaction(false, 1, 512_KB - 9 - sizeof(ui64) - sizeof(ui16) - 100, 1);
        TestPartitionedBlobCompaction(true, 1, 512_KB - 9 - sizeof(ui64) - sizeof(ui16) - 100, 1);
        TestPartitionedBlobCompaction(true, 101, 512_KB - 9 - sizeof(ui64) - sizeof(ui16) - 100, 7);
    }

    Y_UNIT_TEST(IsNextPartRejectsMismatch) {
        THead head;
        THead newHead;
        TPartitionedBlob blob(
            TPartitionId(0), 0, "sourceId", 5, 3, 100, head, newHead, false, false, 8_MB);

        TString error;
        UNIT_ASSERT(!blob.IsNextPart("other", 5, 0, &error));
        UNIT_ASSERT(error.find("waited sourceId") != TString::npos);

        error.clear();
        UNIT_ASSERT(!blob.IsNextPart("sourceId", 6, 0, &error));
        UNIT_ASSERT(error.find("seqNo") != TString::npos);

        error.clear();
        UNIT_ASSERT(!blob.IsNextPart("sourceId", 5, 1, &error));
        UNIT_ASSERT(error.find("partNo") != TString::npos);

        error.clear();
        UNIT_ASSERT(blob.IsNextPart("sourceId", 5, 0, &error));
    }

    Y_UNIT_TEST(AddKeyRenamePath) {
        THead head;
        THead newHead;
        newHead.Offset = 100;

        TPartitionedBlob blob(
            TPartitionId(3), 100, "src", 1, 1, 10, head, newHead, true, false, 8_MB, 0, false);

        auto oldKey = TKey::ForBody(
            TKeyPrefix::TypeData, TPartitionId(3), 50, 0, 5, 0);
        auto ts = TInstant::Seconds(42);
        auto res = blob.Add(oldKey, 12345, ts, false);
        UNIT_ASSERT(!res.has_value());
        UNIT_ASSERT(blob.HasFormedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(blob.GetFormedBlobs().size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(blob.GetFormedBlobs()[0].OldKey.ToString(), oldKey.ToString());
        UNIT_ASSERT_VALUES_EQUAL(blob.GetFormedBlobs()[0].NewKey.GetOffset(), 100u);
        UNIT_ASSERT_VALUES_EQUAL(blob.GetFormedBlobs()[0].Size, 12345u);
        UNIT_ASSERT_VALUES_EQUAL(blob.GetFormedBlobs()[0].CreationUnixTime, ts);
    }

    Y_UNIT_TEST(GetOffsetDeltaCountsPendingBlobs) {
        THead head;
        THead newHead;
        newHead.Offset = 0;

        TPartitionedBlob blob(
            TPartitionId(0), 0, "src", 1, 2, 20, head, newHead, true, false, 8_MB);

        blob.Add(MakeSimpleBlob("src", 1, "p0")); // treated as complete part count via LogicalMessageCount
        // After first of two parts: not complete yet; offset delta from pending blobs with PartNo==0 / no PartData
        UNIT_ASSERT_VALUES_EQUAL(blob.GetOffsetDelta(), 1u);
    }
}

Y_UNIT_TEST_SUITE(BatchUnpackMalformed) {
    TBatch MakePackedBatch(ui32 blobCount) {
        TBatch batch(0, 0);
        for (ui32 i = 0; i < blobCount; ++i) {
            auto ts = TInstant::Seconds(101 + i);
            batch.AddBlob(TClientBlob(
                TString("src"), i + 1, TString(1 + i, 'a' + i), TMaybe<TPartData>(),
                ts, ts + TDuration::Seconds(1), 0, "", ""
            ));
        }
        batch.Pack();
        return batch;
    }

    size_t SkipChunks(const TBuffer& data, ui32 count) {
        size_t pos = 0;
        for (ui32 i = 0; i < count; ++i) {
            pos += sizeof(ui32) + ReadUnaligned<ui32>(data.Data() + pos);
        }
        return pos;
    }

    // YDBBUGS-1116: a corrupted trailing cumulative-offset word of a VarLen
    // chunk used to produce a wild offsets pointer and a SEGV inside
    // TVarLenDecoder::TChunkIterator::Next.
    Y_UNIT_TEST(UnpackThrowsOnCorruptedVarLenDataSize) {
        auto batch = MakePackedBatch(5);

        // Chunks: [order][SourceId][SeqNo][Data]...
        // The last word of the SourceId chunk is its trailing data size.
        const size_t sourceIdChunkPos = SkipChunks(batch.PackedData, 1);
        const ui32 sourceIdChunkSize = ReadUnaligned<ui32>(batch.PackedData.Data() + sourceIdChunkPos);
        WriteUnaligned<ui32>(
            batch.PackedData.Data() + sourceIdChunkPos + sizeof(ui32) + sourceIdChunkSize - sizeof(ui32),
            Max<ui32>() - 3);

        TVector<TClientBlob> result;
        UNIT_ASSERT_EXCEPTION(batch.UnpackTo(&result), yexception);
    }

    // YDBBUGS-1116: non-monotonic cumulative offsets used to underflow the
    // value size in TVarLenDecoder::TChunkIterator::Next.
    Y_UNIT_TEST(UnpackThrowsOnCorruptedDataChunkOffsets) {
        auto batch = MakePackedBatch(4);
        const ui32 blobCount = 4;

        // Chunks: [order][SourceId][SeqNo][Data]...
        // The Data chunk ends with blobCount cumulative offsets.
        const size_t dataChunkPos = SkipChunks(batch.PackedData, 3);
        const ui32 dataChunkSize = ReadUnaligned<ui32>(batch.PackedData.Data() + dataChunkPos);
        const size_t offsetsPos = dataChunkPos + sizeof(ui32) + dataChunkSize - blobCount * sizeof(ui32);
        // Decrease the third cumulative offset: offsets become non-monotonic.
        WriteUnaligned<ui32>(batch.PackedData.Data() + offsetsPos + 2 * sizeof(ui32), 0);

        TVector<TClientBlob> result;
        UNIT_ASSERT_EXCEPTION(batch.UnpackTo(&result), yexception);
    }

    // YDBBUGS-1116: a header claiming more client blobs than the chunks
    // encode used to read all chunk iterators past their ends.
    Y_UNIT_TEST(UnpackThrowsOnHeaderBlobCountMismatch) {
        auto batch = MakePackedBatch(3);

        batch.Header.SetClientBlobCount(1'000'000);

        TVector<TClientBlob> result;
        UNIT_ASSERT_EXCEPTION(batch.UnpackTo(&result), yexception);
    }
}

}
