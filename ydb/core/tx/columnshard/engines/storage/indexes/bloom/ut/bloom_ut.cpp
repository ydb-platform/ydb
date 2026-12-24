#include <ydb/core/tx/columnshard/engines/storage/indexes/bits_storage/abstract.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/bloom/meta.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor/default.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap::NTest {

namespace {

constexpr ui32 ValueColumnId = 2;
constexpr ui32 BloomIndexId = 1002;

std::shared_ptr<NIndexes::TBloomIndexMeta> MakeBloomMeta(const double falsePositiveProbability, const ui32 columnId = ValueColumnId) {
    NIndexes::TRequestSettings request;
    request.FalsePositiveProbability = falsePositiveProbability;
    return std::make_shared<NIndexes::TBloomIndexMeta>(BloomIndexId, "bloom", IStoragesManager::DefaultStorageId, false, columnId, request,
        NIndexes::TReadDataExtractorContainer(std::make_shared<NIndexes::TDefaultDataExtractor>()),
        NIndexes::IBitsStorageConstructor::GetDefault());
}

}   // namespace

Y_UNIT_TEST_SUITE(TBloomReuseCompatibility) {
    Y_UNIT_TEST(HashCount) {
        const auto current = MakeBloomMeta(0.1);
        const auto sameHashes = MakeBloomMeta(0.09);
        const auto differentHashes = MakeBloomMeta(0.01);
        UNIT_ASSERT(current->CheckModificationCompatibility(sameHashes).Ok());
        UNIT_ASSERT(current->CheckModificationCompatibility(differentHashes).Ok());
        UNIT_ASSERT(current->CheckReuseCompatibility(sameHashes).Ok());
        UNIT_ASSERT(current->CheckReuseCompatibility(differentHashes).IsFail());
    }

    Y_UNIT_TEST(ModificationFailure) {
        const auto current = MakeBloomMeta(0.1);
        const auto differentColumn = MakeBloomMeta(0.1, ValueColumnId + 1);
        UNIT_ASSERT(current->CheckModificationCompatibility(differentColumn).IsFail());
        UNIT_ASSERT(current->CheckReuseCompatibility(differentColumn).IsFail());
    }
}

}   // namespace NKikimr::NOlap::NTest
