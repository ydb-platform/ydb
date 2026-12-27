#include <ydb/core/persqueue/pqtablet/batching/batch_cutter.h>
#include <ydb/core/persqueue/public/write_meta/write_meta.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/public/sdk/cpp/src/library/kafka/kafka_messages_int.h>
#include <ydb/public/sdk/cpp/src/library/kafka/kafka_records.h>
#include <ydb/public/api/protos/draft/persqueue_common.pb.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/streams/zstd/zstd.h>

#include <util/generic/string.h>
#include <util/generic/ylimits.h>
#include <util/stream/mem.h>
#include <util/stream/zlib.h>
#include <util/string/cast.h>

namespace NKikimr::NPQ::NBatching {
namespace {

using TReadResult = NKikimrClient::TCmdReadResult::TResult;

NPersQueueCommon::ECodec KafkaBatchCodec() {
    return static_cast<NPersQueueCommon::ECodec>(static_cast<int>(Ydb::Topic::CODEC_BATCH_KAFKA) - 1);
}

NKafka::TKafkaRecord MakeKafkaRecord(
    i64 timestampDelta,
    i64 offsetDelta,
    TStringBuf key,
    TStringBuf value)
{
    NKafka::TKafkaRecord record;
    record.TimestampDelta = timestampDelta;
    record.OffsetDelta = offsetDelta;
    record.SetKey(TString{key});
    record.SetValue(TString{value});
    record.Length = record.Size(2)
        - NKafka::NPrivate::SizeOfVarint<NKafka::TKafkaRecord::LengthMeta::Type>(0);
    return record;
}

NKafka::TKafkaRecord MakeKafkaRecordWithoutKey(
    i64 timestampDelta,
    i64 offsetDelta,
    TStringBuf value)
{
    NKafka::TKafkaRecord record;
    record.TimestampDelta = timestampDelta;
    record.OffsetDelta = offsetDelta;
    record.SetValue(TString{value});
    record.Length = record.Size(2)
        - NKafka::NPrivate::SizeOfVarint<NKafka::TKafkaRecord::LengthMeta::Type>(0);
    return record;
}

TString MakeKafkaBatchPayload(NKafka::ECompressionType compression = NKafka::ECompressionType::NONE) {
    NKafka::TKafkaRecordBatch batch;
    batch.BaseOffset = 100;
    batch.Magic = 2;
    batch.Attributes = static_cast<NKafka::TKafkaRecordBatch::AttributesMeta::Type>(compression);
    batch.LastOffsetDelta = 1;
    batch.BaseTimestamp = 1000;
    batch.MaxTimestamp = 1007;
    batch.ProducerId = 42;
    batch.ProducerEpoch = 3;
    batch.BaseSequence = 10;
    batch.Records.push_back(MakeKafkaRecord(5, 0, "k0", "value0"));
    batch.Records.push_back(MakeKafkaRecord(7, 1, "k1", "value1"));
    auto& firstRecord = batch.Records.front();
    firstRecord.AddHeader("custom", "first");
    firstRecord.AddHeader("custom", "duplicate");
    firstRecord.Length = firstRecord.Size(2)
        - NKafka::NPrivate::SizeOfVarint<NKafka::TKafkaRecord::LengthMeta::Type>(firstRecord.Length);
    batch.BatchLength = batch.Size(2)
        - sizeof(NKafka::TKafkaRecordBatch::BaseOffsetMeta::Type)
        - sizeof(NKafka::TKafkaRecordBatch::BatchLengthMeta::Type);
    return NKafka::WriteKafkaRecordBatch(batch);
}

TString MakeKafkaBatchPayloadWithNullKey() {
    NKafka::TKafkaRecordBatch batch;
    batch.BaseOffset = 100;
    batch.Magic = 2;
    batch.LastOffsetDelta = 1;
    batch.BaseTimestamp = 1000;
    batch.MaxTimestamp = 1007;
    batch.ProducerId = 42;
    batch.ProducerEpoch = 3;
    batch.BaseSequence = 10;
    batch.Records.push_back(MakeKafkaRecordWithoutKey(5, 0, "value0"));
    batch.Records.push_back(MakeKafkaRecord(7, 1, "k1", "value1"));
    batch.BatchLength = batch.Size(2)
        - sizeof(NKafka::TKafkaRecordBatch::BaseOffsetMeta::Type)
        - sizeof(NKafka::TKafkaRecordBatch::BatchLengthMeta::Type);
    return NKafka::WriteKafkaRecordBatch(batch);
}

NKafka::TKafkaRecord MakeKafkaRecordWithoutValue(
    i64 timestampDelta,
    i64 offsetDelta,
    TStringBuf key)
{
    NKafka::TKafkaRecord record;
    record.TimestampDelta = timestampDelta;
    record.OffsetDelta = offsetDelta;
    record.SetKey(TString{key});
    record.Length = record.Size(2)
        - NKafka::NPrivate::SizeOfVarint<NKafka::TKafkaRecord::LengthMeta::Type>(0);
    return record;
}

TString MakeEmptyKafkaBatchPayload() {
    NKafka::TKafkaRecordBatch batch;
    batch.BaseOffset = 100;
    batch.Magic = 2;
    batch.LastOffsetDelta = 0;
    batch.BaseTimestamp = 1000;
    batch.MaxTimestamp = 1000;
    batch.ProducerId = 42;
    batch.ProducerEpoch = 3;
    batch.BaseSequence = 10;
    batch.BatchLength = batch.Size(2)
        - sizeof(NKafka::TKafkaRecordBatch::BaseOffsetMeta::Type)
        - sizeof(NKafka::TKafkaRecordBatch::BatchLengthMeta::Type);
    return NKafka::WriteKafkaRecordBatch(batch);
}

TString MakeKafkaBatchPayloadWithNullValue() {
    NKafka::TKafkaRecordBatch batch;
    batch.BaseOffset = 100;
    batch.Magic = 2;
    batch.LastOffsetDelta = 1;
    batch.BaseTimestamp = 1000;
    batch.MaxTimestamp = 1007;
    batch.ProducerId = 42;
    batch.ProducerEpoch = 3;
    batch.BaseSequence = 10;
    batch.Records.push_back(MakeKafkaRecordWithoutValue(5, 0, "k0"));
    batch.Records.push_back(MakeKafkaRecord(7, 1, "k1", "value1"));
    batch.BatchLength = batch.Size(2)
        - sizeof(NKafka::TKafkaRecordBatch::BaseOffsetMeta::Type)
        - sizeof(NKafka::TKafkaRecordBatch::BatchLengthMeta::Type);
    return NKafka::WriteKafkaRecordBatch(batch);
}

TString MakeKafkaBatchPayloadWithOffsetDeltas(i64 delta0, i64 delta1) {
    NKafka::TKafkaRecordBatch batch;
    batch.BaseOffset = 100;
    batch.Magic = 2;
    batch.LastOffsetDelta = delta1;
    batch.BaseTimestamp = 1000;
    batch.MaxTimestamp = 1007;
    batch.ProducerId = 42;
    batch.ProducerEpoch = 3;
    batch.BaseSequence = 10;
    batch.Records.push_back(MakeKafkaRecord(5, delta0, "k0", "value0"));
    batch.Records.push_back(MakeKafkaRecord(7, delta1, "k1", "value1"));
    batch.BatchLength = batch.Size(2)
        - sizeof(NKafka::TKafkaRecordBatch::BaseOffsetMeta::Type)
        - sizeof(NKafka::TKafkaRecordBatch::BatchLengthMeta::Type);
    return NKafka::WriteKafkaRecordBatch(batch);
}

TString MakeKafkaBatchPayloadWithTimestamps(i64 baseTimestamp, i64 delta0, i64 delta1) {
    NKafka::TKafkaRecordBatch batch;
    batch.BaseOffset = 100;
    batch.Magic = 2;
    batch.LastOffsetDelta = 1;
    batch.BaseTimestamp = baseTimestamp;
    batch.MaxTimestamp = baseTimestamp + (delta0 > delta1 ? delta0 : delta1);
    batch.ProducerId = 42;
    batch.ProducerEpoch = 3;
    batch.BaseSequence = 10;
    batch.Records.push_back(MakeKafkaRecord(delta0, 0, "k0", "value0"));
    batch.Records.push_back(MakeKafkaRecord(delta1, 1, "k1", "value1"));
    batch.BatchLength = batch.Size(2)
        - sizeof(NKafka::TKafkaRecordBatch::BaseOffsetMeta::Type)
        - sizeof(NKafka::TKafkaRecordBatch::BatchLengthMeta::Type);
    return NKafka::WriteKafkaRecordBatch(batch);
}

TString SerializeDataChunk(NKikimrPQClient::TDataChunk chunk) {
    TString serialized;
    Y_ENSURE(chunk.SerializeToString(&serialized));
    return serialized;
}

TReadResult MakeKafkaBatchReadResult(
    TString payload,
    NPersQueueCommon::ECodec codec = KafkaBatchCodec(),
    ui64 uncompressedSize = 0,
    NKikimrPQClient::TDataChunk::EChunkType chunkType = NKikimrPQClient::TDataChunk::REGULAR,
    ui64 seqNo = 100)
{
    NKikimrPQClient::TDataChunk chunk;
    chunk.SetChunkType(chunkType);
    chunk.SetCodec(codec);
    chunk.SetData(std::move(payload));
    chunk.SetSeqNo(seqNo);

    TReadResult readResult;
    readResult.SetOffset(10);
    readResult.SetSeqNo(seqNo);
    readResult.SetLogicalMessageCount(2);
    readResult.SetIsBatch(true);
    readResult.SetData(SerializeDataChunk(std::move(chunk)));
    readResult.SetWriteTimestampMS(777);
    if (uncompressedSize > 0) {
        readResult.SetUncompressedSize(uncompressedSize);
    }
    return readResult;
}

TString DecompressPayload(TStringBuf data, NPersQueueCommon::ECodec codec) {
    if (codec == NPersQueueCommon::RAW) {
        return TString(data);
    }

    TMemoryInput input(data.data(), data.size());
    switch (codec) {
        case NPersQueueCommon::GZIP: {
            TZLibDecompress gzip(&input, ZLib::GZip);
            return gzip.ReadAll();
        }
        case NPersQueueCommon::ZSTD: {
            TZstdDecompress zstd(&input);
            return zstd.ReadAll();
        }
        default:
            ythrow yexception() << "unsupported message codec: " << static_cast<int>(codec);
    }
}

void AssertKafkaBatchCut(
    const std::expected<TVector<TReadResult>, TString>& cut,
    NPersQueueCommon::ECodec expectedCodec = NPersQueueCommon::RAW)
{
    UNIT_ASSERT_C(cut.has_value(), cut.error());
    UNIT_ASSERT_VALUES_EQUAL(cut->size(), 2u);

    UNIT_ASSERT_VALUES_EQUAL((*cut)[0].GetOffset(), 10u);
    UNIT_ASSERT_VALUES_EQUAL((*cut)[1].GetOffset(), 11u);
    UNIT_ASSERT_VALUES_EQUAL((*cut)[0].GetSeqNo(), 10u);
    UNIT_ASSERT_VALUES_EQUAL((*cut)[1].GetSeqNo(), 11u);
    UNIT_ASSERT_VALUES_EQUAL((*cut)[0].GetLogicalMessageCount(), 1u);
    UNIT_ASSERT_VALUES_EQUAL((*cut)[1].GetLogicalMessageCount(), 1u);
    UNIT_ASSERT(!(*cut)[0].HasUncompressedSize());
    UNIT_ASSERT(!(*cut)[1].HasUncompressedSize());

    UNIT_ASSERT_VALUES_EQUAL((*cut)[0].GetPartitionKey(), "k0");
    UNIT_ASSERT_VALUES_EQUAL((*cut)[1].GetPartitionKey(), "k1");
    UNIT_ASSERT_VALUES_EQUAL((*cut)[0].GetWriteTimestampMS(), 777);
    UNIT_ASSERT_VALUES_EQUAL((*cut)[1].GetWriteTimestampMS(), 777);
    UNIT_ASSERT_VALUES_EQUAL((*cut)[0].GetCreateTimestampMS(), 1005);
    UNIT_ASSERT_VALUES_EQUAL((*cut)[1].GetCreateTimestampMS(), 1007);

    const auto chunk0 = NKikimr::GetDeserializedData((*cut)[0].GetData());
    const auto chunk1 = NKikimr::GetDeserializedData((*cut)[1].GetData());
    UNIT_ASSERT_VALUES_EQUAL(chunk0.GetCodec(), expectedCodec);
    UNIT_ASSERT_VALUES_EQUAL(chunk1.GetCodec(), expectedCodec);
    UNIT_ASSERT_VALUES_EQUAL(chunk0.GetSeqNo(), 10u);
    UNIT_ASSERT_VALUES_EQUAL(chunk1.GetSeqNo(), 11u);
    UNIT_ASSERT_VALUES_EQUAL(DecompressPayload(chunk0.GetData(), expectedCodec), "value0");
    UNIT_ASSERT_VALUES_EQUAL(DecompressPayload(chunk1.GetData(), expectedCodec), "value1");
    UNIT_ASSERT_VALUES_EQUAL(chunk0.MessageMetaSize(), 3u);
    UNIT_ASSERT_VALUES_EQUAL(chunk0.GetMessageMeta(0).key(), "custom");
    UNIT_ASSERT_VALUES_EQUAL(chunk0.GetMessageMeta(0).value(), "first");
    UNIT_ASSERT_VALUES_EQUAL(chunk0.GetMessageMeta(1).key(), "custom");
    UNIT_ASSERT_VALUES_EQUAL(chunk0.GetMessageMeta(1).value(), "duplicate");
    UNIT_ASSERT_VALUES_EQUAL(chunk0.GetMessageMeta(2).key(), "__key");
    UNIT_ASSERT_VALUES_EQUAL(chunk0.GetMessageMeta(2).value(), "k0");
    UNIT_ASSERT_VALUES_EQUAL(chunk1.MessageMetaSize(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(chunk1.GetMessageMeta(0).key(), "__key");
    UNIT_ASSERT_VALUES_EQUAL(chunk1.GetMessageMeta(0).value(), "k1");
}

void AssertCutFailed(const std::expected<TVector<TReadResult>, TString>& cut) {
    UNIT_ASSERT_C(!cut.has_value(), "expected a cut error");
    UNIT_ASSERT(!cut.error().empty());
}

void AssertKeysFailed(const std::expected<THashMap<TString, ui64>, TString>& keys) {
    UNIT_ASSERT_C(!keys.has_value(), "expected a keys error");
    UNIT_ASSERT(!keys.error().empty());
}

} // namespace

Y_UNIT_TEST_SUITE(TBatchCutterTest) {
    Y_UNIT_TEST(BatchCutterDataMovesChunkAndKeepsReadResultReference) {
        const auto readResult = MakeKafkaBatchReadResult(MakeKafkaBatchPayload());
        auto chunk = NKikimr::GetDeserializedData(readResult.GetData());
        const TString payload = chunk.GetData();
        UNIT_ASSERT(!payload.empty());

        TBatchCutterData data(readResult, std::move(chunk));
        UNIT_ASSERT_VALUES_EQUAL(data.DataChunk.GetData(), payload);
        UNIT_ASSERT(chunk.GetData().empty());
        UNIT_ASSERT_EQUAL(&data.ReadResult, &readResult);
    }

    Y_UNIT_TEST(CutUncompressedKafkaBatchInDataChunk) {
        const auto readResult = MakeKafkaBatchReadResult(MakeKafkaBatchPayload());
        AssertKafkaBatchCut(TKafkaBatchCutter().Cut(TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10));
    }

    Y_UNIT_TEST(CutGzipCompressedKafkaBatchInDataChunk) {
        const auto readResult = MakeKafkaBatchReadResult(
            MakeKafkaBatchPayload(NKafka::ECompressionType::GZIP));
        AssertKafkaBatchCut(TKafkaBatchCutter().Cut(TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10), NPersQueueCommon::GZIP);
    }

    Y_UNIT_TEST(CutPreservesYdbRecordSequenceNumbers) {
        auto batch = NKafka::ReadKafkaRecordBatch(MakeKafkaBatchPayload());
        const TVector<ui64> seqNos = {4294967297ull, 4294967305ull};
        for (size_t i = 0; i < batch.Records.size(); ++i) {
            auto& record = batch.Records[i];
            record.AddHeader(TString{NKafka::YDB_SEQ_NO_HEADER}, ToString(seqNos[i]));
            record.AddHeader("after", "value");
            record.Length = record.Size(2)
                - NKafka::NPrivate::SizeOfVarint<NKafka::TKafkaRecord::LengthMeta::Type>(record.Length);
        }
        const auto readResult = MakeKafkaBatchReadResult(NKafka::WriteKafkaRecordBatch(batch));
        const auto cut = TKafkaBatchCutter().Cut(
            TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10);
        UNIT_ASSERT_C(cut.has_value(), cut.error());
        UNIT_ASSERT_VALUES_EQUAL(cut->size(), seqNos.size());
        for (size_t i = 0; i < cut->size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL((*cut)[i].GetSeqNo(), seqNos[i]);
            const auto chunk = NKikimr::GetDeserializedData((*cut)[i].GetData());
            UNIT_ASSERT_VALUES_EQUAL(chunk.GetSeqNo(), seqNos[i]);
            for (const auto& meta : chunk.GetMessageMeta()) {
                UNIT_ASSERT(meta.key() != NKafka::YDB_SEQ_NO_HEADER);
            }
        }
    }

    Y_UNIT_TEST(CutFailsOnNonRawDataChunkCodec) {
        const auto readResult = MakeKafkaBatchReadResult(MakeKafkaBatchPayload(), NPersQueueCommon::GZIP);
        AssertCutFailed(TKafkaBatchCutter().Cut(
            TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10));
    }

    Y_UNIT_TEST(CutIgnoresOuterUncompressedSize) {
        const auto readResult = MakeKafkaBatchReadResult(MakeKafkaBatchPayload(), KafkaBatchCodec(), 123);
        AssertKafkaBatchCut(TKafkaBatchCutter().Cut(TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10));
    }

    Y_UNIT_TEST(CutRecordsDoNotKeepOriginalBatchPayload) {
        const auto readResult = MakeKafkaBatchReadResult(MakeKafkaBatchPayload());
        const auto originalData = readResult.GetData();
        const auto cut = TKafkaBatchCutter().Cut(
            TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10);

        UNIT_ASSERT_VALUES_EQUAL(readResult.GetData(), originalData);
        UNIT_ASSERT_C(cut.has_value(), cut.error());
        UNIT_ASSERT_VALUES_EQUAL(cut->size(), 2u);
        for (const auto& item : *cut) {
            UNIT_ASSERT(item.GetData().size() < originalData.size());
            UNIT_ASSERT(item.GetData() != originalData);
            UNIT_ASSERT(!item.GetIsBatch());
        }
    }

    Y_UNIT_TEST(CutSkipsRecordsBeforeReadStartOffset) {
        const auto readResult = MakeKafkaBatchReadResult(MakeKafkaBatchPayload());
        const auto cut = TKafkaBatchCutter().Cut(TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 11);
        UNIT_ASSERT_C(cut.has_value(), cut.error());
        UNIT_ASSERT_VALUES_EQUAL(cut->size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL((*cut)[0].GetOffset(), 11u);
    }

    Y_UNIT_TEST(GetKeysReturnsKafkaRecordKeysWithLogicalOffsets) {
        const auto readResult = MakeKafkaBatchReadResult(MakeKafkaBatchPayload());
        const auto keys = TKafkaBatchCutter().GetKeys(TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10);

        UNIT_ASSERT_C(keys.has_value(), keys.error());
        UNIT_ASSERT_VALUES_EQUAL(keys->size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(keys->at("k0"), 10u);
        UNIT_ASSERT_VALUES_EQUAL(keys->at("k1"), 11u);
    }

    Y_UNIT_TEST(GetKeysSkipsRecordsBeforeReadStartOffset) {
        const auto readResult = MakeKafkaBatchReadResult(MakeKafkaBatchPayload());
        const auto keys = TKafkaBatchCutter().GetKeys(TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 11);

        UNIT_ASSERT_C(keys.has_value(), keys.error());
        UNIT_ASSERT_VALUES_EQUAL(keys->size(), 1u);
        UNIT_ASSERT(!keys->contains("k0"));
        UNIT_ASSERT_VALUES_EQUAL(keys->at("k1"), 11u);
    }

    Y_UNIT_TEST(GetKeysSkipsRecordsWithoutKey) {
        const auto readResult = MakeKafkaBatchReadResult(MakeKafkaBatchPayloadWithNullKey());
        const auto keys = TKafkaBatchCutter().GetKeys(TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10);

        UNIT_ASSERT_C(keys.has_value(), keys.error());
        UNIT_ASSERT_VALUES_EQUAL(keys->size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(keys->at("k1"), 11u);
    }

    Y_UNIT_TEST(NonRegularChunkIsNotCut) {
        NKikimrPQClient::TDataChunk chunk;
        chunk.SetChunkType(NKikimrPQClient::TDataChunk::GROW);
        chunk.SetCodec(KafkaBatchCodec());
        chunk.SetData(MakeKafkaBatchPayload());

        TReadResult readResult;
        NKikimrPQClient::TDataChunk dataChunk = chunk;
        readResult.SetData(SerializeDataChunk(std::move(chunk)));

        const auto cut = TKafkaBatchCutter().Cut(TBatchCutterData(readResult, std::move(dataChunk)), 10);
        UNIT_ASSERT_C(cut.has_value(), cut.error());
        UNIT_ASSERT_VALUES_EQUAL(cut->size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL((*cut)[0].GetData(), readResult.GetData());
    }

    Y_UNIT_TEST(CutZstdCompressedKafkaBatchInDataChunk) {
        const auto readResult = MakeKafkaBatchReadResult(
            MakeKafkaBatchPayload(NKafka::ECompressionType::ZSTD));
        AssertKafkaBatchCut(
            TKafkaBatchCutter().Cut(TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10),
            NPersQueueCommon::ZSTD);
    }

    Y_UNIT_TEST(CutEmptyKafkaBatchReturnsOriginalResult) {
        const auto readResult = MakeKafkaBatchReadResult(MakeEmptyKafkaBatchPayload());
        const auto cut = TKafkaBatchCutter().Cut(
            TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10);
        UNIT_ASSERT_C(cut.has_value(), cut.error());
        UNIT_ASSERT_VALUES_EQUAL(cut->size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL((*cut)[0].GetData(), readResult.GetData());
        UNIT_ASSERT_VALUES_EQUAL((*cut)[0].GetOffset(), readResult.GetOffset());
    }

    Y_UNIT_TEST(CutClearsDataForNullRecordValue) {
        const auto readResult = MakeKafkaBatchReadResult(MakeKafkaBatchPayloadWithNullValue());
        const auto cut = TKafkaBatchCutter().Cut(
            TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10);
        UNIT_ASSERT_C(cut.has_value(), cut.error());
        UNIT_ASSERT_VALUES_EQUAL(cut->size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL((*cut)[0].GetPartitionKey(), "k0");
        const auto chunk0 = NKikimr::GetDeserializedData((*cut)[0].GetData());
        UNIT_ASSERT(!chunk0.HasData() || chunk0.GetData().empty());
        const auto chunk1 = NKikimr::GetDeserializedData((*cut)[1].GetData());
        UNIT_ASSERT_VALUES_EQUAL(chunk1.GetData(), "value1");
    }

    Y_UNIT_TEST(CutKafkaBatchWithWrappingTimestamps) {
        for (const auto compression : {NKafka::ECompressionType::NONE, NKafka::ECompressionType::GZIP, NKafka::ECompressionType::ZSTD}) {
            for (const auto baseTimestamp : {Min<i64>(), Max<i64>()}) {
                auto batch = NKafka::ReadKafkaRecordBatch(MakeKafkaBatchPayload(compression));
                batch.BaseTimestamp = baseTimestamp;
                batch.MaxTimestamp = Max<i64>();
                batch.Records[0].TimestampDelta = baseTimestamp == Min<i64>() ? -1 : 1;
                batch.Records[1].TimestampDelta = 0;
                const auto readResult = MakeKafkaBatchReadResult(NKafka::WriteKafkaRecordBatch(batch));
                const auto cut = TKafkaBatchCutter().Cut(
                    TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10);

                UNIT_ASSERT_C(cut.has_value(), cut.error());
                UNIT_ASSERT_VALUES_EQUAL(cut->size(), 2);
                const size_t positiveTimestampIndex = baseTimestamp == Min<i64>() ? 0 : 1;
                UNIT_ASSERT_VALUES_EQUAL((*cut)[positiveTimestampIndex].GetCreateTimestampMS(), Max<i64>());
                UNIT_ASSERT(!(*cut)[1 - positiveTimestampIndex].HasCreateTimestampMS());
                UNIT_ASSERT_VALUES_EQUAL((*cut)[0].GetOffset(), 10);
                UNIT_ASSERT_VALUES_EQUAL((*cut)[1].GetOffset(), 11);
            }
        }
    }

    Y_UNIT_TEST(CutSkipsNonPositiveCreateTimestamp) {
        const auto readResult = MakeKafkaBatchReadResult(MakeKafkaBatchPayloadWithTimestamps(0, 0, -1));
        const auto cut = TKafkaBatchCutter().Cut(
            TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10);
        UNIT_ASSERT_C(cut.has_value(), cut.error());
        UNIT_ASSERT_VALUES_EQUAL(cut->size(), 2u);
        UNIT_ASSERT(!(*cut)[0].HasCreateTimestampMS());
        UNIT_ASSERT(!(*cut)[1].HasCreateTimestampMS());
    }

    Y_UNIT_TEST(CutFailsOnMissingDataChunkCodec) {
        NKikimrPQClient::TDataChunk chunk;
        chunk.SetChunkType(NKikimrPQClient::TDataChunk::REGULAR);
        chunk.SetData(MakeKafkaBatchPayload());

        TReadResult readResult;
        readResult.SetOffset(10);
        readResult.SetData(SerializeDataChunk(chunk));

        AssertCutFailed(TKafkaBatchCutter().Cut(TBatchCutterData(readResult, std::move(chunk)), 10));
    }

    Y_UNIT_TEST(CutFailsOnCorruptKafkaPayload) {
        const auto readResult = MakeKafkaBatchReadResult("not-a-kafka-batch");
        AssertCutFailed(TKafkaBatchCutter().Cut(
            TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10));
    }

    Y_UNIT_TEST(CutFailsOnNegativeOffsetDelta) {
        const auto readResult = MakeKafkaBatchReadResult(MakeKafkaBatchPayloadWithOffsetDeltas(-1, 1));
        AssertCutFailed(TKafkaBatchCutter().Cut(
            TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10));
    }

    Y_UNIT_TEST(CutFailsOnOffsetOverflow) {
        auto readResult = MakeKafkaBatchReadResult(MakeKafkaBatchPayload());
        readResult.SetOffset(Max<ui64>());
        AssertCutFailed(TKafkaBatchCutter().Cut(
            TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10));
    }

    Y_UNIT_TEST(GetKeysFailsOnCorruptKafkaPayload) {
        const auto readResult = MakeKafkaBatchReadResult("not-a-kafka-batch");
        AssertKeysFailed(TKafkaBatchCutter().GetKeys(
            TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10));
    }

    Y_UNIT_TEST(GetKeysFailsOnNegativeOffsetDelta) {
        const auto readResult = MakeKafkaBatchReadResult(MakeKafkaBatchPayloadWithOffsetDeltas(-1, 1));
        AssertKeysFailed(TKafkaBatchCutter().GetKeys(
            TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10));
    }

    Y_UNIT_TEST(GetKeysFailsOnOffsetOverflow) {
        auto readResult = MakeKafkaBatchReadResult(MakeKafkaBatchPayload());
        readResult.SetOffset(Max<ui64>());
        AssertKeysFailed(TKafkaBatchCutter().GetKeys(
            TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10));
    }

    Y_UNIT_TEST(GetKeysIgnoresNonRegularChunk) {
        NKikimrPQClient::TDataChunk chunk;
        chunk.SetChunkType(NKikimrPQClient::TDataChunk::GROW);
        chunk.SetCodec(KafkaBatchCodec());
        chunk.SetData(MakeKafkaBatchPayload());

        TReadResult readResult;
        readResult.SetOffset(10);
        readResult.SetData(SerializeDataChunk(chunk));

        const auto keys = TKafkaBatchCutter().GetKeys(TBatchCutterData(readResult, std::move(chunk)), 10);
        UNIT_ASSERT_C(keys.has_value(), keys.error());
        UNIT_ASSERT(keys->empty());
    }

    Y_UNIT_TEST(GetKeysFailsOnNonRawDataChunkCodec) {
        const auto readResult = MakeKafkaBatchReadResult(MakeKafkaBatchPayload(), NPersQueueCommon::GZIP);
        AssertKeysFailed(TKafkaBatchCutter().GetKeys(
            TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10));
    }

    Y_UNIT_TEST(GetKeysFailsOnMissingDataChunkCodec) {
        NKikimrPQClient::TDataChunk chunk;
        chunk.SetChunkType(NKikimrPQClient::TDataChunk::REGULAR);
        chunk.SetData(MakeKafkaBatchPayload());

        TReadResult readResult;
        readResult.SetOffset(10);

        AssertKeysFailed(TKafkaBatchCutter().GetKeys(TBatchCutterData(readResult, std::move(chunk)), 10));
    }

    Y_UNIT_TEST(GetKeysOnEmptyKafkaBatchIsEmpty) {
        const auto readResult = MakeKafkaBatchReadResult(MakeEmptyKafkaBatchPayload());
        const auto keys = TKafkaBatchCutter().GetKeys(
            TBatchCutterData(readResult, NKikimr::GetDeserializedData(readResult.GetData())), 10);
        UNIT_ASSERT_C(keys.has_value(), keys.error());
        UNIT_ASSERT(keys->empty());
    }
}

} // namespace NKikimr::NPQ::NBatching
