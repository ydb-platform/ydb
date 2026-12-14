#include "export_layout.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NBackup {

Y_UNIT_TEST_SUITE(ExportLayoutTest) {
    Y_UNIT_TEST(DirectorySharesPrefixWithItsChildren) {
        TVector<TExportObjectPrefix> objects{
            {"/app", "shop", true, true},
            {"/app/archive", "shop/archive", true},
            {"/app/orders", "shop/orders"},
        };
        TString error;
        UNIT_ASSERT_C(ResolveExportPrefixes(objects, {}, error), error);
        UNIT_ASSERT_VALUES_EQUAL(objects[0].Prefix, "shop");
        UNIT_ASSERT_VALUES_EQUAL(objects[1].Prefix, "shop/archive");
        UNIT_ASSERT_VALUES_EQUAL(objects[2].Prefix, "shop/orders");
    }

    Y_UNIT_TEST(ExplicitDestinationsWinRegardlessOfInputOrder) {
        for (const bool reverse : {false, true}) {
            TVector<TExportObjectPrefix> objects{
                {"/app", "archive", true},
                {"/orders", "archive/metadata.json", false, true},
            };
            if (reverse) {
                Reverse(objects.begin(), objects.end());
            }
            TString error;
            UNIT_ASSERT_C(ResolveExportPrefixes(objects, {.WriteSchemaMapping = true}, error), error);
            UNIT_ASSERT_VALUES_EQUAL(objects[reverse ? 0 : 1].Prefix, "archive/metadata.json");
            UNIT_ASSERT_VALUES_EQUAL(objects[reverse ? 1 : 0].Prefix, ".ydb-objects/1");
        }
    }

    Y_UNIT_TEST(AutomaticPathsAreStableAndAvoidExistingPrefixes) {
        for (const bool reverse : {false, true}) {
            TVector<TExportObjectPrefix> objects{
                {"/a", "metadata.json", true},
                {"/b", "SchemaMapping"},
                {"/c", ".ydb-objects/1"},
            };
            if (reverse) {
                Reverse(objects.begin(), objects.end());
            }
            TString error;
            UNIT_ASSERT_C(ResolveExportPrefixes(objects, {.WriteSchemaMapping = true}, error), error);
            UNIT_ASSERT_VALUES_EQUAL(objects[reverse ? 2 : 0].Prefix, ".ydb-objects_/1");
            UNIT_ASSERT_VALUES_EQUAL(objects[1].Prefix, ".ydb-objects_/2");
            UNIT_ASSERT_VALUES_EQUAL(objects[reverse ? 0 : 2].Prefix, ".ydb-objects/1");
        }
    }

    Y_UNIT_TEST(InheritedPathCanMoveOnlyWithMapping) {
        for (const bool mapping : {false, true}) {
            for (const bool explicitChild : {false, true}) {
                TVector<TExportObjectPrefix> objects{
                    {"/app", "archive", true, true},
                    {"/app/metadata.json", "archive/metadata.json", true, explicitChild},
                };
                TString error;
                const bool ok = ResolveExportPrefixes(objects, {.WriteSchemaMapping = mapping}, error);
                UNIT_ASSERT_VALUES_EQUAL(ok, mapping && !explicitChild);
                if (ok) {
                    UNIT_ASSERT_VALUES_EQUAL(objects[1].Prefix, ".ydb-objects/1");
                } else {
                    UNIT_ASSERT_STRING_CONTAINS(error, "archive/metadata.json");
                }
            }
        }
    }

    Y_UNIT_TEST(ReserveOnlyFilesWrittenByUploader) {
        const auto available = [](const TString& prefix, const TExportLayout& layout) {
            TVector<TExportObjectPrefix> objects{
                {"/app", "archive", true, true},
                {"/other", prefix, false, true},
            };
            TString error;
            return ResolveExportPrefixes(objects, layout, error);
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
            {"/sales", "archive/orders", false, true},
            {"/invoices", "archive/orders/index", false, true},
        };
        TString error;
        UNIT_ASSERT(!ResolveExportPrefixes(objects, {.WriteSchemaMapping = true}, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "/sales");
        UNIT_ASSERT_STRING_CONTAINS(error, "/invoices");
    }

    Y_UNIT_TEST(S3CollapsesEmptyKeySegments) {
        TVector<TExportObjectPrefix> objects{
            {"/a", "data/items", false, true},
            {"/b", "data//items", false, true},
        };
        TString error;
        UNIT_ASSERT(!ResolveExportPrefixes(objects, {.IsS3 = true}, error));
    }

    Y_UNIT_TEST(SourceRootGetsItsOwnPrefix) {
        TVector<TExportObjectPrefix> objects{{"/app", "", true}};
        TString error;
        UNIT_ASSERT(!ResolveExportPrefixes(objects, {}, error));
        UNIT_ASSERT_C(ResolveExportPrefixes(objects, {.WriteSchemaMapping = true}, error), error);
        UNIT_ASSERT_VALUES_EQUAL(objects[0].Prefix, ".ydb-objects/1");
    }
}

} // namespace NKikimr::NBackup
