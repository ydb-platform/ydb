#include <ydb/core/formats/arrow/accessor/sub_columns/constructor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/request.h>

#include <library/cpp/testing/unittest/registar.h>

#include <limits>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

Y_UNIT_TEST_SUITE(TSubColumnsSettings) {
    Y_UNIT_TEST(FormatVersionRoundtrip) {
        for (const auto version : { std::optional<ui32>(), std::optional<ui32>(1), std::optional<ui32>(2) }) {
            TSettings settings;
            settings.SetDataExtractor(TDataAdapterContainer::GetDefault());
            settings.SetFormatVersion(version);
            UNIT_ASSERT(settings.IsFormatVersionSupported());
            UNIT_ASSERT_VALUES_EQUAL(settings.GetFormatVersionResolved(), version.value_or(1));

            const auto stored = settings.SerializeToProto();
            UNIT_ASSERT_VALUES_EQUAL(stored.HasFormatVersion(), version.has_value());
            UNIT_ASSERT_VALUES_EQUAL(stored.GetFormatVersion(), version.value_or(1));
            TSettings storedSettings;
            UNIT_ASSERT(storedSettings.DeserializeFromProto(stored));
            UNIT_ASSERT(storedSettings.GetFormatVersion() == version);

            const auto requested = settings.SerializeToRequestedProto();
            UNIT_ASSERT_VALUES_EQUAL(requested.HasFormatVersion(), version.has_value());
            UNIT_ASSERT_VALUES_EQUAL(requested.GetFormatVersion(), version.value_or(1));
            TSettings requestedSettings;
            UNIT_ASSERT(requestedSettings.DeserializeFromRequestedProto(requested));
            UNIT_ASSERT(requestedSettings.GetFormatVersion() == version);
        }
    }

    Y_UNIT_TEST(FormatVersionRequestToStoredConstructor) {
        for (const auto version : { std::optional<ui32>(), std::optional<ui32>(1), std::optional<ui32>(2) }) {
            THashMap<TString, TString> parameters = {
                { "DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME", TRequestedConstuctor::GetClassNameStatic() },
                { "DENSE_ENCODING_VERSION", "1" },
            };
            if (version) {
                parameters.emplace("FORMAT_VERSION", ToString(*version));
            }
            NYql::TFeaturesExtractor features(std::move(parameters), {});
            TRequestedConstructorContainer requested;
            const auto status = requested.DeserializeFromRequest(features);
            UNIT_ASSERT_C(status.IsSuccess(), status.GetErrorMessage());
            UNIT_ASSERT(features.IsFinished());

            TRequestedConstructorContainer restoredRequest;
            UNIT_ASSERT(restoredRequest.DeserializeFromProto(requested.SerializeToProto()));
            auto built = restoredRequest->BuildConstructor();
            UNIT_ASSERT_C(built.IsSuccess(), built.GetErrorMessage());
            const auto stored = built->SerializeToProto();
            const auto &settings = stored.GetSubColumns().GetSettings();
            UNIT_ASSERT_VALUES_EQUAL(settings.HasFormatVersion(), version.has_value());
            UNIT_ASSERT_VALUES_EQUAL(settings.GetFormatVersion(), version.value_or(1));
            UNIT_ASSERT_VALUES_EQUAL(settings.GetDenseEncodingVersion(), 1);

            TConstructorContainer restoredConstructor;
            UNIT_ASSERT(restoredConstructor.DeserializeFromProto(stored));
            UNIT_ASSERT_VALUES_EQUAL(
                restoredConstructor.SerializeToProto().GetSubColumns().GetSettings().GetFormatVersion(), version.value_or(1));
        }
    }

    Y_UNIT_TEST(FormatVersionChangesConstructorEquality) {
        TSettings settings;
        settings.SetDataExtractor(TDataAdapterContainer::GetDefault());
        settings.SetFormatVersion(1);
        const TConstructorContainer v1(std::make_shared<TConstructor>(settings));

        auto stored = settings.SerializeToProto();
        stored.SetFormatVersion(2);
        UNIT_ASSERT(settings.DeserializeFromProto(stored));
        const TConstructorContainer v2(std::make_shared<TConstructor>(settings));
        UNIT_ASSERT(!v1.IsEqualTo(v2));
        UNIT_ASSERT(!v2.IsEqualTo(v1));

        TConstructorContainer restored;
        UNIT_ASSERT(restored.DeserializeFromProto(v2.SerializeToProto()));
        UNIT_ASSERT(v2.IsEqualTo(restored));
        UNIT_ASSERT(restored.IsEqualTo(v2));
    }

    Y_UNIT_TEST(LocalDictionaryIdDoesNotAffectRuntimeSettings) {
        TSettings settings;
        settings.SetDataExtractor(TDataAdapterContainer::GetDefault());
        settings.SetFormatVersion(2);
        const TConstructorContainer constructor(std::make_shared<TConstructor>(settings));
        for (const ui64 dictionaryId : { ui64(1), (ui64(1) << 40) + 7 }) {
            auto stored = constructor.SerializeToProto();
            stored.MutableSubColumns()->MutableSettings()->SetDictionaryId(dictionaryId);
            TSettings restoredSettings;
            UNIT_ASSERT(restoredSettings.DeserializeFromProto(stored.GetSubColumns().GetSettings()));
            UNIT_ASSERT(!restoredSettings.SerializeToProto().HasDictionaryId());
            UNIT_ASSERT_VALUES_EQUAL(restoredSettings.SerializeToProto().SerializeAsString(), settings.SerializeToProto().SerializeAsString());

            TConstructorContainer restored;
            UNIT_ASSERT(restored.DeserializeFromProto(stored));
            UNIT_ASSERT(!restored.SerializeToProto().GetSubColumns().GetSettings().HasDictionaryId());
            UNIT_ASSERT(constructor.IsEqualTo(restored));
            UNIT_ASSERT(restored.IsEqualTo(constructor));
        }
    }

    Y_UNIT_TEST(RejectInvalidFormatVersionRequest) {
        for (const TString value : { "", "0", "3", "-1", "1.5", "2x", "abc", "4294967296" }) {
            TRequestedConstructorContainer requested;
            NYql::TFeaturesExtractor features(THashMap<TString, TString>{
                                                  { "DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME", TRequestedConstuctor::GetClassNameStatic() },
                                                  { "FORMAT_VERSION", value },
                                              },
                {});
            const auto status = requested.DeserializeFromRequest(features);
            UNIT_ASSERT_C(status.IsFail() || !features.IsFinished(), value);
            const TString error = status.IsFail() ? status.GetErrorMessage() : features.GetRemainedParamsString();
            UNIT_ASSERT_C(error.Contains("FORMAT_VERSION"), error);
        }
    }

    Y_UNIT_TEST(RejectInvalidFormatVersionProtobuf) {
        for (const ui32 version : { ui32(0), ui32(3), std::numeric_limits<ui32>::max() }) {
            NKikimrArrowAccessorProto::TRequestedConstructor requestedProto;
            requestedProto.SetClassName(TRequestedConstuctor::GetClassNameStatic());
            requestedProto.MutableSubColumns()->MutableSettings()->SetFormatVersion(version);
            TSettings requestedSettings;
            UNIT_ASSERT(!requestedSettings.DeserializeFromRequestedProto(requestedProto.GetSubColumns().GetSettings()));
            TRequestedConstructorContainer requested;
            UNIT_ASSERT(!requested.DeserializeFromProto(requestedProto));

            NKikimrArrowAccessorProto::TConstructor storedProto;
            storedProto.SetClassName(TConstructor::GetClassNameStatic());
            storedProto.MutableSubColumns()->MutableSettings()->SetFormatVersion(version);
            TSettings storedSettings;
            UNIT_ASSERT(!storedSettings.DeserializeFromProto(storedProto.GetSubColumns().GetSettings()));
            TConstructorContainer stored;
            UNIT_ASSERT(!stored.DeserializeFromProto(storedProto));
        }
    }

    Y_UNIT_TEST(AbsentFormatVersionResetsToDefault) {
        TSettings settings;
        settings.SetDataExtractor(TDataAdapterContainer::GetDefault());
        settings.SetFormatVersion(2);
        auto stored = settings.SerializeToProto();
        stored.ClearFormatVersion();
        UNIT_ASSERT(settings.DeserializeFromProto(stored));
        UNIT_ASSERT(!settings.GetFormatVersion());
        UNIT_ASSERT_VALUES_EQUAL(settings.GetFormatVersionResolved(), 1);
        UNIT_ASSERT(!settings.SerializeToProto().HasFormatVersion());

        settings.SetFormatVersion(2);
        auto requested = settings.SerializeToRequestedProto();
        requested.ClearFormatVersion();
        UNIT_ASSERT(settings.DeserializeFromRequestedProto(requested));
        UNIT_ASSERT(!settings.GetFormatVersion());
        UNIT_ASSERT_VALUES_EQUAL(settings.GetFormatVersionResolved(), 1);
        UNIT_ASSERT(!settings.SerializeToRequestedProto().HasFormatVersion());
    }
}

}
