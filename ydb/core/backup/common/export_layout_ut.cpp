#include "export_layout.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NBackup {

Y_UNIT_TEST_SUITE(ExportLayoutTest) {
    Y_UNIT_TEST(DirectorySharesPrefixWithItsChildren) {
        TVector<TExportObjectPrefix> objects{
            {"/app", "shop", true},
            {"/app/archive", "shop/archive", true},
            {"/app/orders", "shop/orders"},
        };
        TString error;
        UNIT_ASSERT_C(ValidateExportPrefixes(objects, {}, error), error);
        UNIT_ASSERT_VALUES_EQUAL(objects[0].Prefix, "shop");
        UNIT_ASSERT_VALUES_EQUAL(objects[1].Prefix, "shop/archive");
        UNIT_ASSERT_VALUES_EQUAL(objects[2].Prefix, "shop/orders");
    }

    Y_UNIT_TEST(RejectConflictsRegardlessOfOrder) {
        for (const bool reverse : {false, true}) {
            TVector<TExportObjectPrefix> objects{
                {"/app", "archive", true},
                {"/app/metadata.json", "archive/metadata.json", true},
            };
            if (reverse) {
                Reverse(objects.begin(), objects.end());
            }
            TString error;
            UNIT_ASSERT(!ValidateExportPrefixes(objects, {.WriteSchemaMapping = true}, error));
            UNIT_ASSERT_STRING_CONTAINS(error, "/app/metadata.json");
            UNIT_ASSERT_STRING_CONTAINS(error, "archive/metadata.json");
        }
    }

    Y_UNIT_TEST(RejectBackupMetadataCollisions) {
        for (const auto* prefix : {"metadata.json", "SchemaMapping", "SchemaMapping/root", ""}) {
            TString error;
            UNIT_ASSERT(!ValidateExportPrefixes({{"/app", prefix, true}}, {.WriteSchemaMapping = true}, error));
            UNIT_ASSERT_STRING_CONTAINS(error, "/app");
        }
    }

    Y_UNIT_TEST(ReserveOnlyFilesWrittenByUploader) {
        const auto available = [](const TString& prefix, const TExportLayout& layout) {
            TVector<TExportObjectPrefix> objects{
                {"/app", "archive", true},
                {"/other", prefix, false},
            };
            TString error;
            return ValidateExportPrefixes(objects, layout, error);
        };
        UNIT_ASSERT(available("archive/permissions.pb", {}));
        UNIT_ASSERT(!available("archive/permissions.pb", {.Permissions = true}));
        UNIT_ASSERT(available("archive/metadata.json", {.Encrypted = true}));
        UNIT_ASSERT(!available("archive/metadata.json.enc", {.Encrypted = true}));
        UNIT_ASSERT(!available("archive/permissions.pb.enc", {.Encrypted = true, .Permissions = true}));
        UNIT_ASSERT(!available("archive/metadata.json.sha256", {.Encrypted = true, .Checksums = true}));
        UNIT_ASSERT(available("archive/metadata.json.enc.sha256", {.Encrypted = true, .Checksums = true}));
        UNIT_ASSERT(available("export_complete.json", {.WriteSchemaMapping = true}));
        UNIT_ASSERT(!available("export_complete.json", {.WriteSchemaMapping = true, .IsS3 = true}));
    }

    Y_UNIT_TEST(TablesOwnTheirSubtrees) {
        TVector<TExportObjectPrefix> objects{
            {"/sales", "archive/orders", false},
            {"/invoices", "archive/orders/index", false},
        };
        TString error;
        UNIT_ASSERT(!ValidateExportPrefixes(objects, {.WriteSchemaMapping = true}, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "/sales");
        UNIT_ASSERT_STRING_CONTAINS(error, "/invoices");
    }

    Y_UNIT_TEST(S3BucketRootWithoutMapping) {
        const TExportLayout layout{.Permissions = true, .Checksums = true, .IsS3 = true};
        TString error;
        UNIT_ASSERT_C(ValidateExportPrefixes({{"/table", "/"}}, layout, error), error);
        UNIT_ASSERT_C(ValidateExportPrefixes({{"/app", "/", true}, {"/app/orders", "//orders"}}, layout, error), error);
        UNIT_ASSERT(!ValidateExportPrefixes({{"/app", "/", true}}, {.WriteSchemaMapping = true, .IsS3 = true}, error));
        UNIT_ASSERT(!ValidateExportPrefixes({{"/app", "", true}}, {}, error));

        for (const bool reverse : {false, true}) {
            for (const auto* key : {"//metadata.json", "permissions.pb", "metadata.json.sha256", "/"}) {
                TVector<TExportObjectPrefix> objects{{"/app", "/", true}, {"/other", key}};
                if (reverse) {
                    Reverse(objects.begin(), objects.end());
                }
                UNIT_ASSERT(!ValidateExportPrefixes(objects, layout, error));
                UNIT_ASSERT_STRING_CONTAINS(error, "/app");
                UNIT_ASSERT_STRING_CONTAINS(error, "/other");
            }
        }
    }

    Y_UNIT_TEST(S3CollapsesEmptyKeySegments) {
        TVector<TExportObjectPrefix> objects{
            {"/a", "data/items", false},
            {"/b", "data//items", false},
        };
        TString error;
        UNIT_ASSERT(!ValidateExportPrefixes(objects, {.IsS3 = true}, error));
    }
}

} // namespace NKikimr::NBackup
