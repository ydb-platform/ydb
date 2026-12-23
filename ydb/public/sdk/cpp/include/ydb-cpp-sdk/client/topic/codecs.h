#pragma once

#include <util/stream/mem.h>
#include <util/stream/str.h>
#include <util/stream/output.h>
#include <util/system/spinlock.h>
#include <util/generic/yexception.h>

#include <util/generic/buffer.h>
#include <util/datetime/base.h>
#include <util/system/types.h>

#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <unordered_map>
#include <memory>

namespace NYdb::inline Dev::NTopic {

//! Wire codec identifiers used by topic messages and topic configuration.
enum class ECodec : uint32_t {
    RAW = 1,
    GZIP = 2,
    LZOP = 3,
    ZSTD = 4,
    KAFKA_BATCH = 20000,
    CUSTOM = 10000,
};

inline constexpr uint32_t MinBatchCodecId = 20000;
inline constexpr uint32_t MaxBatchCodecId = 29999;

inline constexpr bool IsBatchCodec(ECodec codec) {
    const auto codecId = static_cast<uint32_t>(codec);
    return codecId >= MinBatchCodecId && codecId <= MaxBatchCodecId;
}

//! Returns the legacy one-byte ID for RAW, GZIP, LZOP, or ZSTD.
inline const std::string& GetCodecId(const ECodec codec) {
    static std::unordered_map<ECodec, std::string> idByCodec{
        {ECodec::RAW, std::string(1, '\0')},
        {ECodec::GZIP, "\1"},
        {ECodec::LZOP, "\2"},
        {ECodec::ZSTD, "\3"}
    };
    Y_ABORT_UNLESS(idByCodec.contains(codec));
    return idByCodec[codec];
}

//! Inputs and output buffers for encoding a write block.
struct TWriteBlockCompression {
    ECodec Codec = ECodec::RAW;
    std::vector<std::string_view>& Payloads;
    const std::vector<TInstant>& CreatedAt;
    const std::vector<std::optional<std::string>>& MessageKeys;
    TBuffer& Data;
    ui32& CodecID;
    bool& Compressed;
    i64 BaseSequence = 0;
    std::optional<ECodec> BatchInnerCodec;
    int CompressionLevel = 0;
    //! Application metadata for each payload, in payload order.
    std::span<const std::vector<std::pair<std::string, std::string>>> MessageMetadata = {};
    //! Original Topic sequence numbers, in payload order.
    std::span<const uint64_t> MessageSeqNos = {};
};

//! Per-record metadata extracted from codec payload (e.g. Kafka record batch).
//! When not set, read path uses metadata from outer message_data.
struct TDecompressedMessageMeta {
    i32 OffsetDelta;
    i64 SequenceDelta;
    i64 TimestampDelta;
};

//! Decoded payload and optional metadata extracted from an encoded record batch.
struct TDecompressedMessage {
    std::string Data;
    std::optional<TDecompressedMessageMeta> Meta;
    std::vector<std::pair<std::string, std::string>> MessageMeta = {};
};

//! Decoded records and optional base metadata from an encoded batch.
struct TDecompressionResult {
    std::vector<TDecompressedMessage> Messages;
    //! Populated when codec expands one blob into many messages (Kafka batch).
    std::optional<i64> BatchBaseOffset;
    std::optional<i64> BatchBaseSequence;
    std::optional<i64> BatchBaseTimestampMs;
};

//! Interface for encoding and decoding topic message payloads.
class ICodec {
public:
    virtual ~ICodec() = default;
    //! Decodes a payload into one message body.
    virtual std::string Decompress(const std::string& data) const = 0;
    //! Decodes a payload into one or more messages with optional per-record metadata.
    virtual TDecompressionResult DecompressData(const std::string& data) const;
    //! Returns a stream that writes encoded bytes into result using the supplied compression quality.
    virtual std::unique_ptr<IOutputStream> CreateCoder(TBuffer& result, int quality) const = 0;
    //! Encodes a write block and updates its wire codec ID and compression state.
    virtual void CompressWriteBlock(TWriteBlockCompression& ctx) const;
};

class TGzipCodec final : public ICodec {
    std::string Decompress(const std::string& data) const override;

    std::unique_ptr<IOutputStream> CreateCoder(TBuffer& result, int quality) const override;
};

class TZstdCodec final : public ICodec {
    std::string Decompress(const std::string& data) const override;

    std::unique_ptr<IOutputStream> CreateCoder(TBuffer& result, int quality) const override;
};

class TUnsupportedCodec final : public ICodec {
    std::string Decompress(const std::string&) const override;

    std::unique_ptr<IOutputStream> CreateCoder(TBuffer&, int) const override;
};

class TKafkaBatchCodec final : public ICodec {
public:
    std::string Decompress(const std::string& data) const override;

    TDecompressionResult DecompressData(const std::string& data) const override;

    std::unique_ptr<IOutputStream> CreateCoder(TBuffer&, int) const override;

    void CompressWriteBlock(TWriteBlockCompression& ctx) const override;
};

//! Process-wide registry of SDK topic payload codecs.
class TCodecMap {
public:
    static TCodecMap& GetTheCodecMap() {
        static TCodecMap instance;
        return instance;
    }

    //! Registers a codec implementation for the supplied wire ID. Configure codecs before sessions use them.
    void Set(uint32_t codecId, std::unique_ptr<ICodec>&& codecImpl) {
        with_lock(Lock) {
            Codecs[codecId] = std::move(codecImpl);
        }
    }

    //! Returns a borrowed codec pointer. Throws if the wire ID is unregistered.
    const ICodec* GetOrThrow(uint32_t codecId) const {
        with_lock(Lock) {
            if (!Codecs.contains(codecId)) {
                throw yexception() << "codec with id " << uint32_t(codecId) << " not provided";
            }
            return Codecs.at(codecId).get();
        }
    }

    std::vector<uint32_t> GetRegisteredCodecIds() const {
        with_lock(Lock) {
            std::vector<uint32_t> codecs;
            codecs.reserve(Codecs.size());
            for (const auto& [codecId, _] : Codecs) {
                codecs.push_back(codecId);
            }
            return codecs;
        }
    }


    TCodecMap(const TCodecMap&) = delete;
    TCodecMap(TCodecMap&&) = delete;
    TCodecMap& operator=(const TCodecMap&) = delete;
    TCodecMap& operator=(TCodecMap&&) = delete;

private:
    TCodecMap() = default;

private:
    std::unordered_map<uint32_t, std::unique_ptr<ICodec>> Codecs;
    TAdaptiveLock Lock;
};

//! Moves out the first decoded payload. Throws if there are no decoded messages.
inline std::string TakeFirstDecompressedMessage(TDecompressionResult&& result) {
    if (result.Messages.empty()) {
        throw yexception() << "empty decompression result";
    }
    return std::move(result.Messages.front().Data);
}

} // namespace NYdb::NTopic
