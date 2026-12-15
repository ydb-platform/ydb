#include <ydb/public/lib/ydb_cli/dump/files/files.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/strbuf.h>

namespace NYdb::NDump::NFiles {

Y_UNIT_TEST_SUITE(DumpFiles) {

Y_UNIT_TEST(SecretFileInfo) {
    const auto& file = Secret();
    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(file.FileName), "secret.pb");
    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(file.LogObjectType), "secret");
}

}

} // namespace NYdb::NDump::NFiles
