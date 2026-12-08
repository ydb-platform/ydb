#pragma once

#include "kafka.h"

#include <chrono>
#include <optional>
#include <utility>
#include <vector>

namespace NKafka {

enum ETimestampType {
    CREATE_TIME = 0,
    LOG_APPEND_TIME = 1
};

class TKafkaHeader: public TMessage  {
public:
    struct MessageMeta {
        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions FlexibleVersions = VersionsAlways;
    };

    TKafkaHeader();
    ~TKafkaHeader() = default;

    struct KeyMeta {
        using Type = TKafkaBytes;
        using TypeDesc = NPrivate::TKafkaBytesDesc;

        static constexpr const char* Name = "key";
        static constexpr const char* About = "";
        static const Type Default; // = {""};
        static constexpr NPrivate::ESizeFormat SizeFormat = NPrivate::ESizeFormat::Varint;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsAlways;
        static constexpr TKafkaVersions FlexibleVersions = VersionsAlways;
    };
    KeyMeta::Type Key;

    struct ValueMeta {
        using Type = TKafkaBytes;
        using TypeDesc = NPrivate::TKafkaBytesDesc;

        static constexpr const char* Name = "value";
        static constexpr const char* About = "";
        static constexpr NPrivate::ESizeFormat SizeFormat = NPrivate::ESizeFormat::Varint;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsAlways;
    };
    ValueMeta::Type Value;

    TString CodecKeyStr;
    TString CodecValueStr;

    i32 Size(TKafkaVersion version) const override;
    void Read(TKafkaReadable& readable, TKafkaVersion version) override;
    void Write(TKafkaWritable& writable, TKafkaVersion version) const override;

    bool operator==(const TKafkaHeader& other) const = default;
};

class TKafkaRecord: public TMessage {
public:
    struct MessageMeta {
        static constexpr TKafkaVersions PresentVersions = TKafkaVersions(2, 2);
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };

    TKafkaRecord();
    TKafkaRecord(const TKafkaRecord& other);
    TKafkaRecord(TKafkaRecord&& other) noexcept;
    TKafkaRecord& operator=(const TKafkaRecord& other);
    TKafkaRecord& operator=(TKafkaRecord&& other) noexcept;
    ~TKafkaRecord() = default;

    void SetKey(TString key);
    void SetValue(TString value);
    void AddHeader(TString key, TString value);
    void OwnPayload();

    struct LengthMeta {
        using Type = TKafkaInt32;
        using TypeDesc = NPrivate::TKafkaVarintDesc;

        static constexpr const char* Name = "length";
        static constexpr const char* About = "";
        static constexpr Type Default = 0;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsAlways;
    };
    LengthMeta::Type Length;

    struct AttributesMeta {
        using Type = TKafkaInt8;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "attributes";
        static constexpr const char* About = "";
        static constexpr Type Default = 0;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsAlways;
    };
    AttributesMeta::Type Attributes;

    struct TimestampDeltaMeta {
        using Type = TKafkaInt64;
        using TypeDesc = NPrivate::TKafkaVarintDesc;

        static constexpr const char* Name = "timestampDelta";
        static constexpr const char* About = "";
        static constexpr Type Default = 0;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsAlways;
    };
    TimestampDeltaMeta::Type TimestampDelta;

    struct OffsetDeltaMeta {
        using Type = TKafkaInt64;
        using TypeDesc = NPrivate::TKafkaVarintDesc;

        static constexpr const char* Name = "offsetDelta";
        static constexpr const char* About = "";
        static constexpr Type Default = 0;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsAlways;
    };
    OffsetDeltaMeta::Type OffsetDelta;

    struct KeyMeta {
        using Type = TKafkaBytes;
        using TypeDesc = NPrivate::TKafkaBytesDesc;

        static constexpr const char* Name = "key";
        static constexpr const char* About = "";
        static const Type Default; // = {""};
        static constexpr NPrivate::ESizeFormat SizeFormat = NPrivate::ESizeFormat::Varint;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsAlways;
        static constexpr TKafkaVersions FlexibleVersions = VersionsAlways;
    };
    KeyMeta::Type Key;

    struct ValueMeta {
        using Type = TKafkaBytes;
        using TypeDesc = NPrivate::TKafkaBytesDesc;

        static constexpr const char* Name = "value";
        static constexpr const char* About = "";
        static constexpr NPrivate::ESizeFormat SizeFormat = NPrivate::ESizeFormat::Varint;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsAlways;
        static constexpr TKafkaVersions FlexibleVersions = VersionsAlways;
    };
    ValueMeta::Type Value;

    struct HeadersMeta {
        using ItemType = TKafkaHeader;
        using ItemTypeDesc = NPrivate::TKafkaStructDesc;
        using Type = std::vector<TKafkaHeader>;
        using TypeDesc = NPrivate::TKafkaArrayDesc;

        static constexpr const char* Name = "headers";
        static constexpr const char* About = "";
        static constexpr NPrivate::ESizeFormat SizeFormat = NPrivate::ESizeFormat::Varint;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsAlways;
        static constexpr TKafkaVersions FlexibleVersions = VersionsAlways;
    };
    HeadersMeta::Type Headers;

    i32 Size(TKafkaVersion version) const override;
    void Read(TKafkaReadable& readable, TKafkaVersion version) override;
    void Write(TKafkaWritable& writable, TKafkaVersion version) const override;

    bool operator==(const TKafkaRecord& other) const;

private:
    struct TStorage {
        struct THeaderData {
            std::optional<TString> Key;
            std::optional<TString> Value;
        };

        std::optional<TString> Key;
        std::optional<TString> Value;
        std::vector<THeaderData> Headers;
    };

    TStorage Storage_;

    void RebindStorage();
};

namespace NPrivate {

void ReadLegacyRecordBatch(
    TKafkaReadable& readable,
    TKafkaVersion magic,
    size_t length,
    TKafkaRecordBatch& batch);

} // namespace NPrivate

class IKafkaBatchCompressionObserver {
public:
    virtual ~IKafkaBatchCompressionObserver() = default;
    virtual void OnCompressionFinished(std::chrono::steady_clock::duration elapsed, bool succeeded) noexcept = 0;
};

class TKafkaRecordBatch: public TMessage {
public:
    struct MessageMeta {
        static constexpr TKafkaVersions PresentVersions = TKafkaVersions(2, 2);
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };

    TKafkaRecordBatch();
    ~TKafkaRecordBatch() = default;

    struct BaseOffsetMeta {
        using Type = TKafkaInt64;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "baseOffset";
        static constexpr const char* About = "";
        static constexpr Type Default = 0;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };
    BaseOffsetMeta::Type BaseOffset;

    struct BatchLengthMeta {
        using Type = TKafkaInt32;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "batchLength";
        static constexpr const char* About = "";
        static constexpr Type Default = 0;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };
    BatchLengthMeta::Type BatchLength;

    struct PartitionLeaderEpochMeta {
        using Type = TKafkaInt32;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "partitionLeaderEpoch";
        static constexpr const char* About = "";
        static constexpr Type Default = -1;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };
    PartitionLeaderEpochMeta::Type PartitionLeaderEpoch;

    struct MagicMeta {
        using Type = TKafkaInt8;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "magic";
        static constexpr const char* About = "current magic value is 2";
        static constexpr Type Default = 2;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };
    MagicMeta::Type Magic;

    struct CrcMeta {
        using Type = TKafkaInt32;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "crc";
        static constexpr const char* About = "The CRC covers the data from the attributes to the end of the batch (i.e. all the bytes that follow the CRC)";
        static constexpr Type Default = 0;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };
    CrcMeta::Type Crc;

    struct AttributesMeta {
        using Type = TKafkaInt16;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "attributes";
        static constexpr const char* About = "";
        static constexpr Type Default = 0;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };
    AttributesMeta::Type Attributes;

    struct LastOffsetDeltaMeta {
        using Type = TKafkaInt32;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "lastOffsetDelta";
        static constexpr const char* About = "";
        static constexpr Type Default = 0;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };
    LastOffsetDeltaMeta::Type LastOffsetDelta;

    struct BaseTimestampMeta {
        using Type = TKafkaInt64;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "baseTimestamp";
        static constexpr const char* About = "";
        static constexpr Type Default = -1;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };
    BaseTimestampMeta::Type BaseTimestamp;

    struct MaxTimestampMeta {
        using Type = TKafkaInt64;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "maxTimestamp";
        static constexpr const char* About = "";
        static constexpr Type Default = -1;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };
    MaxTimestampMeta::Type MaxTimestamp;

    struct ProducerIdMeta {
        using Type = TKafkaInt64;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "producerId";
        static constexpr const char* About = "";
        static constexpr Type Default = -1;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };
    ProducerIdMeta::Type ProducerId;

    struct ProducerEpochMeta {
        using Type = TKafkaInt16;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "producerEpoch";
        static constexpr const char* About = "";
        static constexpr Type Default = -1;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };
    ProducerEpochMeta::Type ProducerEpoch;

    struct BaseSequenceMeta {
        using Type = TKafkaInt32;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "baseSequence";
        static constexpr const char* About = "";
        static constexpr Type Default = -1;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };
    BaseSequenceMeta::Type BaseSequence;

    struct RecordsMeta {
        using ItemType = TKafkaRecord;
        using ItemTypeDesc = NPrivate::TKafkaStructDesc;
        using Type = std::vector<TKafkaRecord>;
        using TypeDesc = NPrivate::TKafkaArrayDesc;

        static constexpr const char* Name = "records";
        static constexpr const char* About = "";

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };
    RecordsMeta::Type Records;

    i32 Size(TKafkaVersion version) const override;
    void Read(TKafkaReadable& readable, TKafkaVersion version) override;
    void Write(TKafkaWritable& writable, TKafkaVersion version) const override;

    i32 SizeWithCompressionObserver(TKafkaVersion version, IKafkaBatchCompressionObserver* observer) const;
    void WriteWithCompressionObserver(TKafkaWritable& writable, TKafkaVersion version,
        IKafkaBatchCompressionObserver* observer) const;

    bool operator==(const TKafkaRecordBatch& other) const = default;

    ECompressionType CompressionType() const;
    ETimestampType TimestampType();
    bool Transactional();
    bool ControlBatch();
    bool HasDeleteHorizonMs();

    void Compress(TKafkaVersion version = MessageMeta::PresentVersions.Max);
    void Decompress(TKafkaVersion version = MessageMeta::PresentVersions.Max);
};


struct TKafkaBatchHeader: public TMessage {
    using MessageMeta = TKafkaRecordBatch::MessageMeta;
    using BaseOffsetMeta = TKafkaRecordBatch::BaseOffsetMeta;
    using BatchLengthMeta = TKafkaRecordBatch::BatchLengthMeta;
    using PartitionLeaderEpochMeta = TKafkaRecordBatch::PartitionLeaderEpochMeta;
    using MagicMeta = TKafkaRecordBatch::MagicMeta;
    using CrcMeta = TKafkaRecordBatch::CrcMeta;
    using AttributesMeta = TKafkaRecordBatch::AttributesMeta;
    using LastOffsetDeltaMeta = TKafkaRecordBatch::LastOffsetDeltaMeta;
    using BaseTimestampMeta = TKafkaRecordBatch::BaseTimestampMeta;
    using MaxTimestampMeta = TKafkaRecordBatch::MaxTimestampMeta;
    using ProducerIdMeta = TKafkaRecordBatch::ProducerIdMeta;
    using ProducerEpochMeta = TKafkaRecordBatch::ProducerEpochMeta;
    using BaseSequenceMeta = TKafkaRecordBatch::BaseSequenceMeta;

    struct RecordsCountMeta {
        using Type = TKafkaInt32;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "recordsCount";
        static constexpr const char* About = "";
        static constexpr Type Default = 0;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };

    TKafkaBatchHeader();
    ~TKafkaBatchHeader() = default;

    BaseOffsetMeta::Type BaseOffset;
    BatchLengthMeta::Type BatchLength;
    PartitionLeaderEpochMeta::Type PartitionLeaderEpoch;
    MagicMeta::Type Magic;
    CrcMeta::Type Crc;
    AttributesMeta::Type Attributes;
    LastOffsetDeltaMeta::Type LastOffsetDelta;
    BaseTimestampMeta::Type BaseTimestamp;
    MaxTimestampMeta::Type MaxTimestamp;
    ProducerIdMeta::Type ProducerId;
    ProducerEpochMeta::Type ProducerEpoch;
    BaseSequenceMeta::Type BaseSequence;
    RecordsCountMeta::Type RecordsCount;

    i32 Size(TKafkaVersion version) const override;
    void Read(TKafkaReadable& readable, TKafkaVersion version) override;
    void Write(TKafkaWritable& writable, TKafkaVersion version) const override;

    bool operator==(const TKafkaBatchHeader& other) const = default;
};

class TKafkaRecordV0: public TMessage {
public:
    struct MessageMeta {
        static constexpr TKafkaVersions PresentVersions = TKafkaVersions(0, 1);
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };

    TKafkaRecordV0();
    ~TKafkaRecordV0() = default;

    struct MessageSizeMeta {
        using Type = TKafkaInt32;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "messageSize";
        static constexpr const char* About = "";
        static constexpr Type Default = 0;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsAlways;
    };
    MessageSizeMeta::Type MessageSize;

    struct CrcMeta {
        using Type = TKafkaInt32;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "CRC";
        static constexpr const char* About = "";
        static constexpr Type Default = 0;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsAlways;
    };
    CrcMeta::Type Crc;

    struct MagicMeta {
        using Type = TKafkaInt8;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "magic";
        static constexpr const char* About = "";
        static constexpr Type Default = 0;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsAlways;
    };
    MagicMeta::Type Magic;

    struct AttributesMeta {
        using Type = TKafkaInt8;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "attributes";
        static constexpr const char* About = "";
        static constexpr Type Default = 0;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsAlways;
    };
    AttributesMeta::Type Attributes;

    struct TimestampMeta {
        using Type = TKafkaInt64;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "timestamp";
        static constexpr const char* About = "";
        static constexpr Type Default = 0;

        static constexpr TKafkaVersions PresentVersions = TKafkaVersions(1, Max<TKafkaVersion>());
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsAlways;
    };
    TimestampMeta::Type Timestamp;

    struct KeyMeta {
        using Type = TKafkaBytes;
        using TypeDesc = NPrivate::TKafkaBytesDesc;

        static constexpr const char* Name = "key";
        static constexpr const char* About = "";
        static const Type Default; // = {""};

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsAlways;
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };
    KeyMeta::Type Key;

    struct ValueMeta {
        using Type = TKafkaBytes;
        using TypeDesc = NPrivate::TKafkaBytesDesc;

        static constexpr const char* Name = "value";
        static constexpr const char* About = "";

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };
    ValueMeta::Type Value;

    i32 Size(TKafkaVersion version) const override;
    void Read(TKafkaReadable& readable, TKafkaVersion version) override;
    void Write(TKafkaWritable& writable, TKafkaVersion version) const override;

    bool operator==(const TKafkaRecordV0& other) const = default;

    ECompressionType CompressionType() const;
};

class TKafkaRecordBatchV0: public TMessage {
public:
    struct MessageMeta {
        static constexpr TKafkaVersions PresentVersions = TKafkaVersions(0, 1);
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };

    TKafkaRecordBatchV0();
    ~TKafkaRecordBatchV0() = default;

    struct OffsetMeta {
        using Type = TKafkaInt64;
        using TypeDesc = NPrivate::TKafkaIntDesc;

        static constexpr const char* Name = "offset";
        static constexpr const char* About = "";
        static constexpr Type Default = 0;

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };
    OffsetMeta::Type Offset;

    struct RecordMeta {
        using Type = TKafkaRecordV0;
        using TypeDesc = NPrivate::TKafkaStructDesc;

        static constexpr const char* Name = "records";
        static constexpr const char* About = "";

        static constexpr TKafkaVersions PresentVersions = VersionsAlways;
        static constexpr TKafkaVersions TaggedVersions = VersionsNever;
        static constexpr TKafkaVersions NullableVersions = VersionsNever;
        static constexpr TKafkaVersions FlexibleVersions = VersionsNever;
    };
    RecordMeta::Type Record;

    i32 Size(TKafkaVersion version) const override;
    void Read(TKafkaReadable& readable, TKafkaVersion version) override;
    void Write(TKafkaWritable& writable, TKafkaVersion version) const override;

    bool operator==(const TKafkaRecordBatchV0& other) const = default;
};

std::optional<TKafkaBatchHeader> ReadKafkaBatchHeader(
    TStringBuf data,
    TKafkaVersion version = 2);

TKafkaBatchHeader ReadLegacyRecordBatchHeader(
    TKafkaReadable& readable,
    TKafkaVersion magic,
    size_t length);

TKafkaRecordBatch ReadKafkaRecordBatch(
    TStringBuf data,
    TKafkaVersion version = 2);
TKafkaRecordBatch ReadRecordBatch(TStringBuf data);
bool SetKafkaBatchBaseOffset(TString& data, ui64 baseOffset);
TString WriteKafkaRecordBatch(const TKafkaRecordBatch& batch, TKafkaVersion version = 2);
TString WriteKafkaRecordBatchWithCompressionObserver(const TKafkaRecordBatch& batch, TKafkaVersion version,
    IKafkaBatchCompressionObserver* observer);

std::pair<EKafkaErrors, ui64> GetBatchBaseSeqNo(const TKafkaBatchHeader& header);
std::pair<EKafkaErrors, ui64> GetBatchMaxSeqNo(const TKafkaBatchHeader& header, ui64 baseSeqNo);
// Reconstruct a record timestamp with Kafka's wrapping 64-bit arithmetic.
i64 GetRecordTimestamp(i64 baseTimestamp, i64 timestampDelta);
ui64 GetRecordSeqNo(const TKafkaRecordBatch& batch, size_t recordIndex, const TKafkaRecord& record);

} // namespace NKafka
