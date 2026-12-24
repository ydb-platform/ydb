#include <ydb/public/api/protos/ydb_import.pb.h>
#include <ydb/public/api/protos/ydb_operation.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/import/import.h>

#include <library/cpp/testing/unittest/registar.h>

#include <initializer_list>
#include <utility>

namespace NYdb::NImport {

    Y_UNIT_TEST_SUITE(ImportFromS3Response) {
        Y_UNIT_TEST(ParseSkipChecksumValidation) {
            for (const bool skipChecksumValidation : {false, true}) {
                Ydb::Import::ImportFromS3Metadata metadata;
                metadata.mutable_settings()->set_skip_checksum_validation(skipChecksumValidation);

                Ydb::Operations::Operation operation;
                UNIT_ASSERT(operation.mutable_metadata()->PackFrom(metadata));

                const TImportFromS3Response response(TStatus(EStatus::SUCCESS, {}), std::move(operation));
                const auto& parsedSkipChecksumValidation = response.Metadata().Settings.SkipChecksumValidation_;
                UNIT_ASSERT_VALUES_EQUAL(parsedSkipChecksumValidation.has_value(), skipChecksumValidation);
                UNIT_ASSERT_VALUES_EQUAL(parsedSkipChecksumValidation.value_or(false), skipChecksumValidation);
            }
        }
    } // Y_UNIT_TEST_SUITE(ImportFromS3Response)

} // namespace NYdb::NImport
