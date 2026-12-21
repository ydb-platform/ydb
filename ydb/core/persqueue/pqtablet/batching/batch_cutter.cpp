#include "batch_cutter.h"

#include <ydb/core/persqueue/public/codecs/kafka.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/public/sdk/cpp/src/library/kafka/kafka_records.h>
#include <ydb/core/persqueue/public/write_meta/write_meta.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/public/api/protos/draft/persqueue_common.pb.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>

#include <library/cpp/streams/zstd/zstd.h>

#include <util/generic/yexception.h>
#include <util/stream/mem.h>
#include <util/stream/output.h>
#include <util/stream/zlib.h>

namespace NKikimr::NPQ::NBatching {
namespace {

NPersQueueCommon::ECodec ToDataChunkCodec(NKafka::ECompressionType compressionType) {
    switch (compressionType) {
        case NKafka::ECompressionType::GZIP:
            return NPersQueueCommon::GZIP;
        case NKafka::ECompressionType::ZSTD:
            return NPersQueueCommon::ZSTD;
        default:
            return NPersQueueCommon::RAW;
    }
}

TString CompressPayload(TStringBuf data, NPersQueueCommon::ECodec codec) {
    if (codec == NPersQueueCommon::RAW) {
        return TString(data);
    }

    TString result;
    TStringOutput output(result);
    switch (codec) {
        case NPersQueueCommon::GZIP: {
            TZLibCompress gzip(&output, ZLib::GZip);
            gzip.Write(data.data(), data.size());
            gzip.Finish();
            output.Finish();
            return result;
        }
        case NPersQueueCommon::ZSTD: {
            TZstdCompress zstd(&output);
            zstd.Write(data.data(), data.size());
            zstd.Finish();
            output.Finish();
            return result;
        }
        default:
            ythrow yexception() << "unsupported message codec: " << static_cast<int>(codec);
    }
}

} // namespace

TVector<TReadResult> TKafkaBatchCutter::Cut(const TBatchCutterData& data, const ui64 readStartOffset) const {
    const auto& dataChunk = data.DataChunk;
    if (dataChunk.GetChunkType() != NKikimrPQClient::TDataChunk::REGULAR) {
        return {data.ReadResult};
    }

    Y_ENSURE(dataChunk.HasCodec() && dataChunk.GetCodec() == KafkaBatchCodec());

    const auto batch = NKafka::ReadKafkaRecordBatch(dataChunk.GetData());
    if (batch.Records.empty()) {
        return {data.ReadResult};
    }

    const auto codec = ToDataChunkCodec(batch.CompressionType());

    TVector<TReadResult> result;
    result.reserve(batch.Records.size());

    const ui64 baseOffset = data.ReadResult.GetOffset();
    for (size_t i = 0; i < batch.Records.size(); ++i) {
        const auto offset = baseOffset + batch.Records[i].OffsetDelta;
        if (offset < readStartOffset) {
            continue;
        }

        const auto& record = batch.Records[i];
        const ui64 seqNo = NKafka::GetRecordSeqNo(batch, i, record);
        TReadResult item = data.ReadResult;
        item.SetOffset(offset);
        item.SetSeqNo(seqNo);
        item.SetLogicalMessageCount(1);
        item.SetIsBatch(false);
        item.ClearUncompressedSize();

        NKikimrPQClient::TDataChunk itemChunk = dataChunk;
        itemChunk.SetSeqNo(seqNo);
        itemChunk.SetCodec(codec);
<<<<<<< HEAD
        if (record.Value) {
            itemChunk.SetData(CompressPayload(TStringBuf(record.Value->data(), record.Value->size()), codec));
        } else {
            itemChunk.ClearData();
=======

        const ui64 baseOffset = data.ReadResult.GetOffset();
        for (size_t i = 0; i < batch.Records.size(); ++i) {
            auto offset = TryRecordOffset(baseOffset, batch.Records[i].OffsetDelta, data.ReadResult.GetOffset());
            if (!offset) {
                return std::unexpected(std::move(offset).error());
            }
            if (*offset < readStartOffset) {
                continue;
            }

            const auto& record = batch.Records[i];
            const auto ydbSeqNo = NKafka::GetYdbRecordSeqNo(record);
            const ui64 seqNo = ydbSeqNo.value_or(NKafka::GetRecordSeqNo(batch, i, record));

            TReadResult item(itemTemplate);
            item.SetOffset(*offset);
            item.SetSeqNo(seqNo);

            itemChunk.SetSeqNo(seqNo);
            if (record.Value) {
                itemChunk.SetData(CompressPayload(TStringBuf(record.Value->data(), record.Value->size()), codec));
            } else {
                itemChunk.ClearData();
            }
            itemChunk.ClearMessageMeta();
            for (const auto& header : record.Headers) {
                if (NKafka::IsYdbSeqNoHeader(header)) {
                    continue;
                }
                auto* meta = itemChunk.AddMessageMeta();
                if (header.Key) {
                    meta->set_key(header.Key->data(), header.Key->size());
                }
                if (header.Value) {
                    meta->set_value(header.Value->data(), header.Value->size());
                }
            }
            if (record.Key) {
                auto* meta = itemChunk.AddMessageMeta();
                meta->set_key(MESSAGE_ATTRIBUTE_KEY);
                meta->set_value(record.Key->data(), record.Key->size());
            }
            TString serializedChunk;
            Y_PROTOBUF_SUPPRESS_NODISCARD itemChunk.SerializeToString(&serializedChunk);
            item.SetData(std::move(serializedChunk));

            if (record.Key) {
                item.SetPartitionKey(TString(record.Key->data(), record.Key->size()));
            }
            const i64 timestamp = NKafka::GetRecordTimestamp(batch.BaseTimestamp, record.TimestampDelta);
            if (timestamp > 0) {
                item.SetCreateTimestampMS(timestamp);
            }
            result.push_back(std::move(item));
>>>>>>> f4afded291a (LOGBROKER-10406 Add new batching api (#61504))
        }
        TString serializedChunk;
        Y_ENSURE(itemChunk.SerializeToString(&serializedChunk));
        item.SetData(std::move(serializedChunk));

        if (record.Key) {
            item.SetPartitionKey(TString(record.Key->data(), record.Key->size()));
        }
        const i64 timestamp = batch.BaseTimestamp + record.TimestampDelta;
        if (timestamp > 0) {
            item.SetCreateTimestampMS(timestamp);
        }
        result.push_back(std::move(item));
    }

    return result;
}

THashMap<TString, ui64> TKafkaBatchCutter::GetKeys(const TBatchCutterData& data, const ui64 readStartOffset) const {
    THashMap<TString, ui64> result;

    const auto& dataChunk = data.DataChunk;
    if (dataChunk.GetChunkType() != NKikimrPQClient::TDataChunk::REGULAR) {
        return result;
    }

    Y_ENSURE(dataChunk.HasCodec() && dataChunk.GetCodec() == KafkaBatchCodec());

    const auto batch = NKafka::ReadKafkaRecordBatch(dataChunk.GetData());
    const ui64 baseOffset = data.ReadResult.GetOffset();
    for (const auto& record : batch.Records) {
        const auto offset = baseOffset + record.OffsetDelta;
        if (offset < readStartOffset) {
            continue;
        }

        if (!record.Key) {
            continue;
        }

        TString key;
        key.assign(record.Key->data(), record.Key->size());
        result[key] = offset;
    }

    return result;
}

} // namespace NKikimr::NPQ::NBatching
