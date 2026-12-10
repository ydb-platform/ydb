#include "native.h"
#include "parsing.h"
#include "stream.h"

#include <ydb/core/protos/config.pb.h>
#include <ydb/core/base/appdata_fwd.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/formats/arrow/validation/validation.h>
#include <ydb/library/services/services.pb.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/buffer.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/io/memory.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/ipc/dictionary.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/ipc/message.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/ipc/reader.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/ipc/writer.h>
#include <ydb/library/conclusion/verify/verify.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/util/key_value_metadata.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/util/string.h>
#include <contrib/libs/apache/arrow/cpp/src/generated/Message.fbs.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::ARROW_HELPER

namespace NKikimr::NArrow::NSerialization {

TString TNativeSerializer::TryGetReadCodec(TStringBuf data) {
    auto buffer = std::make_shared<arrow::Buffer>(reinterpret_cast<const ui8*>(data.data()), data.size());
    arrow::io::BufferReader reader(buffer);
    auto message = arrow::ipc::ReadMessage(&reader);
    if (!message.ok() || !*message || (*message)->type() != arrow::ipc::MessageType::RECORD_BATCH || !(*message)->Verify()) {
        return {};
    }

    namespace NFlatbuf = org::apache::arrow::flatbuf;
    const auto* batch = static_cast<const NFlatbuf::RecordBatch*>((*message)->header());
    if (!batch) {
        return {};
    }
    const auto* compression = batch->compression();
    if (!compression) {
        if ((*message)->metadata_version() == arrow::ipc::MetadataVersion::V4) {
            const auto& metadata = (*message)->custom_metadata();
            if (metadata) {
                const int index = metadata->FindKey("ARROW:experimental_compression");
                if (index >= 0) {
                    const auto codec = arrow::util::Codec::GetCompressionType(arrow::internal::AsciiToLower(metadata->value(index)));
                    return codec.ok() ? TString(arrow::internal::AsciiToUpper(arrow::util::Codec::GetCodecAsString(*codec))) : TString{};
                }
            }
        }
        return "UNCOMPRESSED";
    }
    if (compression->method() != NFlatbuf::BodyCompressionMethod::BUFFER) {
        return {};
    }
    switch (compression->codec()) {
        case NFlatbuf::CompressionType::LZ4_FRAME:
            return "LZ4";
        case NFlatbuf::CompressionType::ZSTD:
            return "ZSTD";
        default:
            return {};
    }
}

arrow::ipc::IpcOptions TNativeSerializer::BuildDefaultOptions() {
    arrow::ipc::IpcWriteOptions options;
    options.use_threads = false;
    if (HasAppData()) {
        if (AppData()->ColumnShardConfig.HasDefaultCompression()) {
            arrow::Compression::type codec = CompressionFromProto(AppData()->ColumnShardConfig.GetDefaultCompression()).value();
            if (AppData()->ColumnShardConfig.HasDefaultCompressionLevel()) {
                options.codec = NArrow::TStatusValidator::GetValidOrThrow(
                    arrow::util::Codec::Create(codec, AppData()->ColumnShardConfig.GetDefaultCompressionLevel()));
            } else {
                options.codec = NArrow::TStatusValidator::GetValidOrThrow(arrow::util::Codec::Create(codec));
            }
        } else {
            options.codec = GetDefaultCodec();
        }
    } else {
        options.codec = GetDefaultCodec();
    }
    return options;
}

arrow::Result<std::shared_ptr<arrow::RecordBatch>> TNativeSerializer::DoDeserialize(const TString& data) const {
    arrow::ipc::DictionaryMemo dictMemo;
    auto options = arrow::ipc::IpcReadOptions::Defaults();
    options.use_threads = false;
    options.memory_pool = Options.memory_pool;

    std::shared_ptr<arrow::Buffer> buffer(std::make_shared<TBufferOverString>(data));
    arrow::io::BufferReader readerStream(buffer);
    auto reader = TStatusValidator::GetValidOrThrow(arrow::ipc::RecordBatchStreamReader::Open(&readerStream, options));

    std::shared_ptr<arrow::RecordBatch> batch;
    auto readResult = reader->ReadNext(&batch);
    if (!readResult.ok()) {
        return readResult;
    }
    if (!batch) {
        return arrow::Status(arrow::StatusCode::SerializationError, "null batch");
    }
    auto validation = batch->Validate();
    if (!validation.ok()) {
        return arrow::Status(arrow::StatusCode::SerializationError, "validation error: " + validation.ToString());
    }
    return batch;
}

TString TNativeSerializer::DoSerializeFull(const std::shared_ptr<arrow::RecordBatch>& batch) const {
    TString result;
    {
        arrow::io::MockOutputStream mock;
        auto writer = TStatusValidator::GetValidOrThrow(arrow::ipc::MakeStreamWriter(&mock, batch->schema(), Options));
        TStatusValidator::ValidateOrThrow(writer->WriteRecordBatch(*batch));
        result.reserve(mock.GetExtentBytesWritten());
    }
    {
        TStringOutputStream stream(&result);
        auto writer = TStatusValidator::GetValidOrThrow(arrow::ipc::MakeStreamWriter(&stream, batch->schema(), Options));
        TStatusValidator::ValidateOrThrow(writer->WriteRecordBatch(*batch));
        TStatusValidator::ValidateOrThrow(writer->Close());
        YDB_ABORT_UNLESS_OR_THROW(stream.GetPosition() == result.size());
    }
    return result;
}

arrow::Result<std::shared_ptr<arrow::RecordBatch>> TNativeSerializer::DoDeserialize(
    const TString& data, const std::shared_ptr<arrow::Schema>& schema) const {
    arrow::ipc::DictionaryMemo dictMemo;
    auto options = arrow::ipc::IpcReadOptions::Defaults();
    options.use_threads = false;
    options.memory_pool = Options.memory_pool;

    std::shared_ptr<arrow::Buffer> buffer(std::make_shared<TBufferOverString>(data));
    arrow::io::BufferReader reader(buffer);
    YDB_LOG_TRACE("",
        {"event", "parsing"},
        {"size", data.size()},
        {"columns", schema->num_fields()});
    auto batchResult = arrow::ipc::ReadRecordBatch(schema, &dictMemo, options, &reader);
    if (!batchResult.ok()) {
        return batchResult;
    }
    std::shared_ptr<arrow::RecordBatch> batch = *batchResult;
    if (!batch) {
        return arrow::Status(arrow::StatusCode::SerializationError, "empty batch");
    }
    auto validation = batch->Validate();
    if (!validation.ok()) {
        return arrow::Status(arrow::StatusCode::SerializationError, "batch is not valid: " + validation.ToString());
    }
    return batch;
}

TString TNativeSerializer::DoSerializePayload(const std::shared_ptr<arrow::RecordBatch>& batch) const {
    arrow::ipc::IpcPayload payload;
    // Build payload. Compression if set up performed here.
    TStatusValidator::ValidateOrThrow(arrow::ipc::GetRecordBatchPayload(*batch, Options, &payload));
#ifndef NDEBUG
    TStatusValidator::ValidateOrThrow(batch->ValidateFull());
#endif

    int32_t metadata_length = 0;
    arrow::io::MockOutputStream mock;
    // Process prepared payload through mock stream. Fast and efficient.
    TStatusValidator::ValidateOrThrow(arrow::ipc::WriteIpcPayload(payload, Options, &mock, &metadata_length));

    TString str;
    str.resize(mock.GetExtentBytesWritten());

    TFixedStringOutputStream out(&str);
    // Write prepared payload into the resultant string. No extra allocation will be made.
    TStatusValidator::ValidateOrThrow(arrow::ipc::WriteIpcPayload(payload, Options, &out, &metadata_length));
    YDB_ABORT_UNLESS_OR_THROW(out.GetPosition() == str.size());
#ifndef NDEBUG
    TStatusValidator::GetValidOrThrow(Deserialize(str, batch->schema()));
#endif
    YDB_LOG_DEBUG("",
        {"event", "serialize"},
        {"size", str.size()},
        {"columns", batch->schema()->num_fields()});
    return str;
}

NKikimr::TConclusion<std::shared_ptr<arrow::util::Codec>> TNativeSerializer::BuildCodec(
    const arrow::Compression::type& cType, const std::optional<ui32> level) const {
    auto codec = NArrow::TStatusValidator::GetValidOrThrow(arrow::util::Codec::Create(cType));
    if (!codec) {
        return std::shared_ptr<arrow::util::Codec>();
    }
    const int levelDef = level.value_or(codec->default_compression_level());
    const int levelMin = codec->minimum_compression_level();
    const int levelMax = codec->maximum_compression_level();
    if (levelDef < levelMin || levelMax < levelDef) {
        return TConclusionStatus::Fail(TStringBuilder() << "incorrect level for codec `" << arrow::util::Codec::GetCodecAsString(cType)
                                                        << "`. have to be: [" << levelMin << ":" << levelMax << "]");
    }
    std::shared_ptr<arrow::util::Codec> codecPtr = std::move(NArrow::TStatusValidator::GetValidOrThrow(arrow::util::Codec::Create(cType, levelDef)));
    return codecPtr;
}

NKikimr::TConclusionStatus TNativeSerializer::DoDeserializeFromRequest(NYql::TFeaturesExtractor& features) {
    std::optional<arrow::Compression::type> codec;
    std::optional<int> level;
    {
        auto fValue = features.Extract("COMPRESSION.TYPE");
        if (!fValue) {
            return TConclusionStatus::Fail("not defined COMPRESSION.TYPE as arrow::Compression");
        }
        codec = NArrow::CompressionFromString(*fValue);
        if (!codec || (*codec != arrow::Compression::UNCOMPRESSED && *codec != arrow::Compression::LZ4_FRAME &&
                       *codec != arrow::Compression::ZSTD)) {
            return TConclusionStatus::Fail(TStringBuilder() << "Unsupported COMPRESSION.TYPE '" << *fValue
                << "' for ARROW_SERIALIZER. Supported values are uncompressed, lz4, and zstd");
        }
    }
    {
        auto fValue = features.Extract("COMPRESSION.LEVEL");
        if (fValue) {
            ui32 levelLocal;
            if (!TryFromString<ui32>(*fValue, levelLocal)) {
                return TConclusionStatus::Fail("cannot parse COMPRESSION.LEVEL as ui32");
            }
            level = levelLocal;
        }
    }
    auto codecPtrStatus = BuildCodec(*codec, level);
    if (!codecPtrStatus) {
        return codecPtrStatus.GetError();
    }
    Options.codec = *codecPtrStatus;
    return TConclusionStatus::Success();
}

NKikimr::TConclusionStatus TNativeSerializer::DoDeserializeFromProto(const NKikimrSchemeOp::TOlapColumn::TSerializer& proto) {
    if (!proto.HasArrowCompression()) {
        return TConclusionStatus::Fail("no arrow serializer data in proto");
    }
    auto compression = proto.GetArrowCompression();
    if (!compression.HasCodec()) {
        Options = GetDefaultOptions();
        return TConclusionStatus::Success();
    }
    std::optional<arrow::Compression::type> codec = NArrow::CompressionFromProto(compression.GetCodec());
    if (!codec) {
        return TConclusionStatus::Fail("cannot parse codec type from proto");
    }
    std::optional<int> level;
    if (compression.HasLevel()) {
        level = compression.GetLevel();
    }

    Options.use_threads = false;
    auto result = BuildCodec(*codec, level);
    if (!result) {
        return result.GetError();
    }
    Options.codec = *result;
    return TConclusionStatus::Success();
}

void TNativeSerializer::DoSerializeToProto(NKikimrSchemeOp::TOlapColumn::TSerializer& proto) const {
    if (Options.codec) {
        proto.MutableArrowCompression()->SetCodec(NArrow::CompressionToProto(Options.codec->compression_type()));
        if (arrow::util::Codec::SupportsCompressionLevel(Options.codec->compression_type())) {
            proto.MutableArrowCompression()->SetLevel(Options.codec->compression_level());
        }
    } else {
        proto.MutableArrowCompression()->SetCodec(NArrow::CompressionToProto(arrow::Compression::UNCOMPRESSED));
    }
}

}   // namespace NKikimr::NArrow::NSerialization
