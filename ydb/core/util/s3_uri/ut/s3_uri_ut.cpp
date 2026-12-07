#include "s3_uri.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NS3 {

Y_UNIT_TEST_SUITE(S3UriTest) {
    Y_UNIT_TEST(PathStyle) {
        const auto uri = TS3Uri::ParseUri("http://localhost:9000/bucket").DetachResult();
        UNIT_ASSERT_VALUES_EQUAL(uri.GetBucket(), "bucket");
        UNIT_ASSERT_VALUES_EQUAL(uri.GetHost(), "localhost");
        UNIT_ASSERT(uri.GetPort());
        UNIT_ASSERT_VALUES_EQUAL(*uri.GetPort(), 9000);
        UNIT_ASSERT(uri.GetScheme());
        UNIT_ASSERT_EQUAL(*uri.GetScheme(), NKikimrSchemeOp::TS3Settings::HTTP);
        UNIT_ASSERT(!uri.GetFolder() || uri.GetFolder()->empty());

        NKikimrSchemeOp::TS3Settings settings;
        uri.FillSettings(settings);
        UNIT_ASSERT(!settings.GetUseVirtualAddressing());
    }

    Y_UNIT_TEST(VirtualHostedStyle) {
        const auto uri = TS3Uri::ParseUri("https://bucket.storage.example.net").DetachResult();
        UNIT_ASSERT_VALUES_EQUAL(uri.GetBucket(), "bucket");
        UNIT_ASSERT_VALUES_EQUAL(uri.GetHost(), "storage.example.net");
        UNIT_ASSERT_EQUAL(*uri.GetScheme(), NKikimrSchemeOp::TS3Settings::HTTPS);

        NKikimrSchemeOp::TS3Settings settings;
        uri.FillSettings(settings);
        UNIT_ASSERT(settings.GetUseVirtualAddressing());
    }

    Y_UNIT_TEST(Folder) {
        const auto uri = TS3Uri::ParseUri("http://s3.example.net/folder/sub/bucket").DetachResult();
        UNIT_ASSERT_VALUES_EQUAL(uri.GetBucket(), "bucket");
        UNIT_ASSERT(uri.GetFolder());
        UNIT_ASSERT_VALUES_EQUAL(*uri.GetFolder(), "folder/sub");
    }
}

} // namespace NKikimr::NS3
