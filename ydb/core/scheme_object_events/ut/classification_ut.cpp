#include <ydb/core/scheme_object_events/publisher/classification.h>
#include <ydb/core/scheme_object_events/publisher/dispatcher.h>

#include <ydb/core/protos/schemeshard/operations.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NSchemeObjectEvents {

Y_UNIT_TEST_SUITE(SchemeObjectEventsClassification) {

Y_UNIT_TEST(ShouldClassifyEverySchemeShardOperationExplicitly) {
    // given
    const auto* descriptor = NKikimrSchemeOp::EOperationType_descriptor();
    UNIT_ASSERT(descriptor != nullptr);
    UNIT_ASSERT_GT(descriptor->value_count(), 0);

    // when
    TVector<std::pair<TString, std::optional<EOperationHandling>>> results;
    results.reserve(descriptor->value_count());
    for (int index = 0; index < descriptor->value_count(); ++index) {
        const auto* valueDescriptor = descriptor->value(index);
        const auto operationType = static_cast<NKikimrSchemeOp::EOperationType>(valueDescriptor->number());
        results.emplace_back(valueDescriptor->name(), ClassifyOperation(operationType));
    }

    // then
    for (const auto& [operationName, classification] : results) {
        UNIT_ASSERT_C(
            classification.has_value(),
            "Unclassified SchemeShard operation: " << operationName);
    }
}

Y_UNIT_TEST(ShouldRegisterBuilderForEveryPublishedOperation) {
    // given
    const auto* descriptor = NKikimrSchemeOp::EOperationType_descriptor();
    const auto dispatcher = CreateDefaultPublishDispatcher();

    // when
    TVector<std::tuple<TString, bool, bool>> registrationChecks;
    registrationChecks.reserve(descriptor->value_count());
    for (int index = 0; index < descriptor->value_count(); ++index) {
        const auto* valueDescriptor = descriptor->value(index);
        const auto operationType = static_cast<NKikimrSchemeOp::EOperationType>(valueDescriptor->number());
        const auto classification = ClassifyOperation(operationType);
        UNIT_ASSERT(classification.has_value());
        registrationChecks.emplace_back(
            valueDescriptor->name(),
            dispatcher->HasBuilder(operationType),
            *classification == EOperationHandling::Published);
    }

    // then
    for (const auto& [operationName, hasBuilder, expectBuilder] : registrationChecks) {
        UNIT_ASSERT_VALUES_EQUAL_C(
            hasBuilder,
            expectBuilder,
            "Builder registration mismatch for " << operationName);
    }
}

}

}
