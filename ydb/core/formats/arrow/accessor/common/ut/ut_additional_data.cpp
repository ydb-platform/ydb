#include <ydb/core/formats/arrow/accessor/common/additional_data.h>

#include <google/protobuf/unknown_field_set.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NArrow::NAccessor {
namespace {

std::shared_ptr<TSubColumnsAccessorData> RoundTripSubColumns(const NKikimrArrowAccessorProto::TSubColumnsAccessorData& proto) {
    NKikimrArrowAccessorProto::TAdditionalAccessorData original;
    *original.MutableSubColumnsAccessorData() = proto;
    NKikimrArrowAccessorProto::TAdditionalAccessorData stored;
    UNIT_ASSERT(stored.ParseFromString(original.SerializeAsString()));
    auto restored = std::dynamic_pointer_cast<TSubColumnsAccessorData>(BuildAdditionalAccessorData(stored));
    UNIT_ASSERT(restored);
    const auto serialized = restored->SerializeToProto();
    UNIT_ASSERT(serialized);
    UNIT_ASSERT(serialized->HasSubColumnsAccessorData());
    UNIT_ASSERT_VALUES_EQUAL(serialized->SerializeAsString(), original.SerializeAsString());
    return restored;
}

}

Y_UNIT_TEST_SUITE(TAdditionalAccessorDataTests) {
    Y_UNIT_TEST(SubColumnsPreserveLargeIdsAndPathOrder) {
        NKikimrArrowAccessorProto::TSubColumnsAccessorData proto;
        const ui64 dictionaryId = (ui64(1) << 40) + 1;
        const ui64 pathId = (ui64(1) << 48) + 1;
        proto.SetDictionaryId(dictionaryId);
        auto* first = proto.AddKeySubColumns();
        first->SetGlobalPathId(pathId + 7);
        first->SetSize(513);
        auto* second = proto.AddKeySubColumns();
        second->SetGlobalPathId(pathId + 3);
        second->SetSize(1025);
        proto.AddOtherSubColumns()->SetGlobalPathId(pathId + 9);
        proto.AddOtherSubColumns()->SetGlobalPathId(pathId + 5);

        const auto restored = RoundTripSubColumns(proto);
        const auto& result = restored->GetProto();
        UNIT_ASSERT_VALUES_EQUAL(result.GetDictionaryId(), dictionaryId);
        UNIT_ASSERT_VALUES_EQUAL(result.GetKeySubColumns().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(result.GetKeySubColumns(0).GetGlobalPathId(), pathId + 7);
        UNIT_ASSERT_VALUES_EQUAL(result.GetKeySubColumns(0).GetSize(), 513);
        UNIT_ASSERT_VALUES_EQUAL(result.GetKeySubColumns(1).GetGlobalPathId(), pathId + 3);
        UNIT_ASSERT_VALUES_EQUAL(result.GetKeySubColumns(1).GetSize(), 1025);
        UNIT_ASSERT_VALUES_EQUAL(result.GetOtherSubColumns().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(result.GetOtherSubColumns(0).GetGlobalPathId(), pathId + 9);
        UNIT_ASSERT_VALUES_EQUAL(result.GetOtherSubColumns(1).GetGlobalPathId(), pathId + 5);
    }

    Y_UNIT_TEST(SubColumnsPreserveEmptyMessageAndExplicitDefaults) {
        for (const bool explicitDefaults : { false, true }) {
            NKikimrArrowAccessorProto::TSubColumnsAccessorData proto;
            if (explicitDefaults) {
                proto.SetFormatVersion(1);
                proto.SetDictionaryId(0);
            }
            const auto restored = RoundTripSubColumns(proto);
            const auto& result = restored->GetProto();
            UNIT_ASSERT_VALUES_EQUAL(result.HasFormatVersion(), explicitDefaults);
            UNIT_ASSERT_VALUES_EQUAL(result.GetFormatVersion(), 1);
            UNIT_ASSERT_VALUES_EQUAL(result.HasDictionaryId(), explicitDefaults);
            UNIT_ASSERT_VALUES_EQUAL(result.GetDictionaryId(), 0);
            UNIT_ASSERT_VALUES_EQUAL(result.GetKeySubColumns().size(), 0);
            UNIT_ASSERT_VALUES_EQUAL(result.GetOtherSubColumns().size(), 0);
        }
    }

    Y_UNIT_TEST(SubColumnsPreserveUnknownMetadataAndPathFields) {
        NKikimrArrowAccessorProto::TSubColumnsAccessorData proto;
        proto.SetFormatVersion(7);
        proto.SetDictionaryId(1);
        proto.GetReflection()->MutableUnknownFields(&proto)->AddVarint(127, 1234567);
        auto* key = proto.AddKeySubColumns();
        key->SetGlobalPathId(2);
        key->GetReflection()->MutableUnknownFields(key)->AddLengthDelimited(63, TString("\0a\xff", 3));
        auto* other = proto.AddOtherSubColumns();
        other->SetGlobalPathId(3);
        other->GetReflection()->MutableUnknownFields(other)->AddFixed32(63, 0x12345678);

        const auto restored = RoundTripSubColumns(proto);
        UNIT_ASSERT_VALUES_EQUAL(restored->GetProto().SerializeAsString(), proto.SerializeAsString());
    }

    Y_UNIT_TEST(DictionaryMetadataKeepsExistingEncoding) {
        NKikimrArrowAccessorProto::TAdditionalAccessorData proto;
        proto.MutableDictionaryAccessorData()->SetDictionaryBlobSize(1025);
        proto.MutableDictionaryAccessorData()->SetPositionsBlobSize(513);
        const auto restored = std::dynamic_pointer_cast<TDictionaryAccessorData>(BuildAdditionalAccessorData(proto));
        UNIT_ASSERT(restored);
        UNIT_ASSERT_VALUES_EQUAL(restored->DictionaryBlobSize, 1025);
        UNIT_ASSERT_VALUES_EQUAL(restored->PositionsBlobSize, 513);
        const auto serialized = restored->SerializeToProto();
        UNIT_ASSERT(serialized);
        UNIT_ASSERT(serialized->HasDictionaryAccessorData());
        UNIT_ASSERT(!serialized->HasSubColumnsAccessorData());
        UNIT_ASSERT_VALUES_EQUAL(serialized->SerializeAsString(), proto.SerializeAsString());
    }

    Y_UNIT_TEST(MissingMetadataRemainsEmpty) {
        const auto restored = BuildAdditionalAccessorData({});
        UNIT_ASSERT(std::dynamic_pointer_cast<TEmptyAdditionalData>(restored));
        UNIT_ASSERT(!restored->SerializeToProto());
    }
}

}
