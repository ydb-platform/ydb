#include <ydb/core/formats/arrow/accessor/sub_columns/payload.h>

#include <google/protobuf/unknown_field_set.h>
#include <library/cpp/testing/unittest/registar.h>

#include <limits>

namespace NKikimr::NArrow::NAccessor::NSubColumns::NV2 {
namespace {

TString AddSizePrefix(TStringBuf bytes) {
    TString result(4, '\0');
    const ui32 size = bytes.size();
    for (ui32 i = 0; i < 4; ++i) {
        result[i] = static_cast<char>(size >> (8 * i));
    }
    result.append(bytes.data(), bytes.size());
    return result;
}

template <class TProto>
TString MakePrefix(const TProto& proto) {
    return AddSizePrefix(proto.SerializeAsString());
}

NKikimrArrowAccessorProto::TSubColumnPayloadHeader MakeKeyHeader() {
    NKikimrArrowAccessorProto::TSubColumnPayloadHeader proto;
    proto.SetValueType(0);
    proto.SetRecordsCount(3);
    proto.SetRawBytes(7);
    proto.MutablePlain();
    return proto;
}

}

Y_UNIT_TEST_SUITE(TSubColumnsV2PayloadHeaders) {
    Y_UNIT_TEST(KeyHeaderReadsPrefixWithoutBody) {
        auto proto = MakeKeyHeader();
        proto.GetReflection()->MutableUnknownFields(&proto)->AddLengthDelimited(100, TString(300, 'x'));
        const auto prefix = MakePrefix(proto);
        UNIT_ASSERT(prefix.size() > 255);
        TString unaligned("x");
        unaligned += prefix;
        auto parsed = TSubColumnPayloadHeader::ReadHeader(TStringBuf(unaligned.data() + 1, prefix.size()), prefix.size() + 17, 10);
        UNIT_ASSERT_C(parsed.IsSuccess(), parsed.GetErrorMessage());
        const auto header = parsed.DetachResult();
        UNIT_ASSERT_VALUES_EQUAL(header.GetBodyRange().Offset, prefix.size());
        UNIT_ASSERT_VALUES_EQUAL(header.GetBodyRange().Size, 17);
        UNIT_ASSERT_VALUES_EQUAL(header.GetProto().SerializeAsString(), proto.SerializeAsString());
        UNIT_ASSERT(TSubColumnPayloadHeader::ReadHeader(prefix + TString(30, 'x'), prefix.size() + 17, 10).IsSuccess());

        for (const ui32 type : { 0, 1, 2, 3 }) {
            for (const ui32 encoding : { 0, 1, 2 }) {
                proto = MakeKeyHeader();
                proto.SetValueType(type);
                if (encoding == 1) {
                    proto.MutableSparsed();
                } else if (encoding == 2) {
                    proto.MutableDictionary()->SetDictionaryBlobSize(11);
                    proto.MutableDictionary()->SetPositionsBlobSize(6);
                }
                const auto bytes = MakePrefix(proto);
                UNIT_ASSERT(TSubColumnPayloadHeader::ReadHeader(bytes, bytes.size() + 17, 10).IsSuccess());
                if (encoding != 1 && (type == 0 || type == 3)) {
                    proto.SetDenseEncodingVersion(1);
                    const auto dense = MakePrefix(proto);
                    UNIT_ASSERT(TSubColumnPayloadHeader::ReadHeader(dense, dense.size() + 17, 10).IsSuccess());
                }
            }
        }
        proto.SetRecordsCount(0);
        proto.SetRawBytes(0);
        const auto empty = MakePrefix(proto);
        UNIT_ASSERT(TSubColumnPayloadHeader::ReadHeader(empty, empty.size() + 17, 0).IsSuccess());
    }

    Y_UNIT_TEST(KeyHeaderRejectsInvalidLengthsAndEncoding) {
        const auto valid = MakeKeyHeader();
        const auto prefix = MakePrefix(valid);
        for (size_t size = 0; size < prefix.size(); ++size) {
            UNIT_ASSERT(!TSubColumnPayloadHeader::ReadHeader(TStringBuf(prefix.data(), size), prefix.size() + 17, 10).IsSuccess());
        }
        UNIT_ASSERT(!TSubColumnPayloadHeader::ReadHeader(prefix, 3, 10).IsSuccess());
        UNIT_ASSERT(!TSubColumnPayloadHeader::ReadHeader(prefix, prefix.size() - 1, 10).IsSuccess());
        UNIT_ASSERT(!TSubColumnPayloadHeader::ReadHeader(TString("\xff\xff\xff\xff", 4), 100, 10).IsSuccess());
        const auto malformed = AddSizePrefix(TStringBuf("\x80", 1));
        UNIT_ASSERT(!TSubColumnPayloadHeader::ReadHeader(malformed, malformed.size() + 17, 10).IsSuccess());
        const auto fails = [&](const auto& proto, ui32 bodySize = 17) {
            const auto bytes = MakePrefix(proto);
            UNIT_ASSERT(!TSubColumnPayloadHeader::ReadHeader(bytes, bytes.size() + bodySize, 10).IsSuccess());
        };
        fails(valid, 0);
        auto proto = valid;
        proto.SetFormatVersion(2);
        fails(proto);
        proto = valid;
        proto.SetValueType(4);
        fails(proto);
        proto = valid;
        proto.SetDenseEncodingVersion(2);
        fails(proto);
        proto = valid;
        proto.SetRecordsCount(11);
        fails(proto);
        proto.Clear();
        proto.SetValueType(0);
        proto.SetRecordsCount(3);
        fails(proto);
        proto.GetReflection()->MutableUnknownFields(&proto)->AddLengthDelimited(13, TString());
        fails(proto);
        for (const ui32 type : { 1, 2 }) {
            proto = valid;
            proto.SetValueType(type);
            proto.SetDenseEncodingVersion(1);
            fails(proto);
            proto.MutableDictionary()->SetDictionaryBlobSize(11);
            proto.MutableDictionary()->SetPositionsBlobSize(6);
            fails(proto);
        }
        proto = valid;
        proto.SetDenseEncodingVersion(1);
        proto.MutableSparsed();
        fails(proto);
        proto = valid;
        proto.MutableDictionary()->SetDictionaryBlobSize(10);
        proto.MutableDictionary()->SetPositionsBlobSize(8);
        fails(proto);
        proto.MutableDictionary()->SetDictionaryBlobSize(0);
        proto.MutableDictionary()->SetPositionsBlobSize(17);
        fails(proto);
        proto.MutableDictionary()->SetDictionaryBlobSize(std::numeric_limits<ui32>::max());
        proto.MutableDictionary()->SetPositionsBlobSize(2);
        fails(proto, 1);
        proto.SetDenseEncodingVersion(1);
        proto.MutableDictionary()->SetDictionaryBlobSize(3);
        proto.MutableDictionary()->SetPositionsBlobSize(14);
        fails(proto);
    }

    Y_UNIT_TEST(OthersHeaderChecksRangesAndPathStatistics) {
        NKikimrArrowAccessorProto::TOthersPayloadHeader valid;
        valid.SetRecordsCount(5);
        valid.SetRecordIndicesSize(11);
        valid.SetKeysSize(13);
        valid.SetValuesSize(17);
        valid.AddPathStats()->SetRecordsCount(2);
        valid.AddPathStats()->SetRecordsCount(3);
        const auto prefix = MakePrefix(valid);
        auto parsed = TOthersPayloadHeader::ReadHeader(prefix, prefix.size() + 41, 3, 2);
        UNIT_ASSERT_C(parsed.IsSuccess(), parsed.GetErrorMessage());
        const auto header = parsed.DetachResult();
        UNIT_ASSERT_VALUES_EQUAL(header.GetRecordIndicesRange().Offset, prefix.size());
        UNIT_ASSERT_VALUES_EQUAL(header.GetRecordIndicesRange().Size, 11);
        UNIT_ASSERT_VALUES_EQUAL(header.GetKeysRange().Offset, prefix.size() + 11);
        UNIT_ASSERT_VALUES_EQUAL(header.GetKeysRange().Size, 13);
        UNIT_ASSERT_VALUES_EQUAL(header.GetValuesRange().Offset, prefix.size() + 24);
        UNIT_ASSERT_VALUES_EQUAL(header.GetValuesRange().Size, 17);
        UNIT_ASSERT_VALUES_EQUAL(header.GetProto().SerializeAsString(), valid.SerializeAsString());
        UNIT_ASSERT(!TOthersPayloadHeader::ReadHeader(prefix, prefix.size() + 40, 3, 2).IsSuccess());
        UNIT_ASSERT(!TOthersPayloadHeader::ReadHeader(prefix, prefix.size() + 42, 3, 2).IsSuccess());
        UNIT_ASSERT(!TOthersPayloadHeader::ReadHeader(TStringBuf(prefix.data(), prefix.size() - 1), prefix.size() + 41, 3, 2).IsSuccess());
        UNIT_ASSERT(!TOthersPayloadHeader::ReadHeader(prefix, prefix.size() + 41, 3, 1).IsSuccess());
        UNIT_ASSERT(!TOthersPayloadHeader::ReadHeader(prefix, prefix.size() + 41, 2, 2).IsSuccess());
        const auto fails = [&](const auto& proto, ui32 bodySize = 41) {
            const auto bytes = MakePrefix(proto);
            UNIT_ASSERT(!TOthersPayloadHeader::ReadHeader(bytes, bytes.size() + bodySize, 3, 2).IsSuccess());
        };
        auto proto = valid;
        proto.SetFormatVersion(2);
        fails(proto);
        proto = valid;
        proto.SetRecordsCount(4);
        fails(proto);
        proto = valid;
        proto.SetRecordIndicesSize(0);
        fails(proto, 30);
        proto = valid;
        proto.SetRecordIndicesSize(std::numeric_limits<ui32>::max());
        proto.SetKeysSize(2);
        proto.SetValuesSize(1);
        fails(proto, 2);
    }
}

}
