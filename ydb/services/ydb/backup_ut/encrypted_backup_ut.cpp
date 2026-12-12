#include "s3_backup_test_base.h"
#include <ydb/core/backup/common/checksum.h>
#include <ydb/core/backup/common/encryption.h>
#include <ydb/core/backup/common/metadata.h>
#include <ydb/core/wrappers/ut_helpers/fs_mock.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/streams/zstd/zstd.h>

#include <util/folder/tempdir.h>
#include <util/generic/algorithm.h>
#include <util/generic/scope.h>
#include <util/generic/size_literals.h>
#include <util/random/fast.h>
#include <util/stream/buffer.h>
#include <util/stream/str.h>

#include <contrib/libs/fmt/include/fmt/format.h>
#include <ydb/library/testlib/helpers.h>

using namespace NYdb;

template <bool encryptionEnabled>
class TBackupEncryptionParamsValidationTestFixture : public TS3BackupTestFixture {
public:
    TBackupEncryptionParamsValidationTestFixture() = default;

    void SetUp(NUnitTest::TTestContext& /* context */) override {
        using namespace fmt::literals;
        const bool isOlap = TStringBuf{Name_}.EndsWith("+IsOlap");
        Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableEncryptedExport(encryptionEnabled);

        auto res = YdbQueryClient().ExecuteQuery(fmt::format(R"sql(
            CREATE TABLE `/Root/ExportParamsValidation/dir1/Table1` (
                Key Uint32 NOT NULL,
                PRIMARY KEY (Key)
            ) WITH (
                STORE = {store}
                {partition_count}
            );
        )sql", "store"_a = isOlap ? "COLUMN" : "ROW"
        , "partition_count"_a = isOlap ? ", PARTITION_COUNT = 1" : ""), NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
    }

    void MakeFullExport(bool encrypted = false) {
        NExport::TExportToS3Settings settings = MakeExportSettings("", "Prefix");
        if (encrypted) {
            settings.SymmetricEncryption(NExport::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");
        }
        auto res = YdbExportClient().ExportToS3(settings).GetValueSync();
        WaitOpSuccess(res);
    }

    void TearDown(NUnitTest::TTestContext& /* context */) override {
    }
};

Y_UNIT_TEST_SUITE_F(EncryptedBackupParamsValidationTest, TBackupEncryptionParamsValidationTestFixture<true>)
{
    Y_UNIT_TEST_TWIN(BadSourcePath, IsOlap) {
        NExport::TExportToS3Settings settings = MakeExportSettings("", "");

        settings.SourcePath("unknown").DestinationPrefix("dest");
        auto res = YdbExportClient().ExportToS3(settings).GetValueSync();
        UNIT_ASSERT_C(!res.Status().IsSuccess(), "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(res.Status().GetStatus(), NYdb::EStatus::SCHEME_ERROR, res.Status().GetIssues().ToString());

        // Fix
        {
            NExport::TExportToS3Settings fixSettings = settings;
            fixSettings.SourcePath("/Root/");
            auto res = YdbExportClient().ExportToS3(fixSettings).GetValueSync();
            WaitOpSuccess(res);
        }
    }

    Y_UNIT_TEST_TWIN(NoDestination, IsOlap) {
        NExport::TExportToS3Settings settings = MakeExportSettings("", "");
        auto res = YdbExportClient().ExportToS3(settings).GetValueSync();
        UNIT_ASSERT_C(!res.Status().IsSuccess(), "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(res.Status().GetStatus(), NYdb::EStatus::BAD_REQUEST, res.Status().GetIssues().ToString());

        // Fix
        {
            NExport::TExportToS3Settings fixSettings = settings;
            fixSettings.DestinationPrefix("dest");
            auto res = YdbExportClient().ExportToS3(fixSettings).GetValueSync();
            WaitOpSuccess(res);
        }
    }

    Y_UNIT_TEST_TWIN(NoItemDestination, IsOlap) {
        NExport::TExportToS3Settings settings = MakeExportSettings("", "");
        settings.AppendItem({"/Root/ExportParamsValidation/dir1/Table1", ""});
        auto res = YdbExportClient().ExportToS3(settings).GetValueSync();
        UNIT_ASSERT_C(!res.Status().IsSuccess(), "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(res.Status().GetStatus(), NYdb::EStatus::BAD_REQUEST, res.Status().GetIssues().ToString());

        // Fix
        {
            NExport::TExportToS3Settings fixSettings = settings;
            fixSettings.Item_[0].Dst = "aaa";
            auto res = YdbExportClient().ExportToS3(fixSettings).GetValueSync();
            WaitOpSuccess(res);
        }

        // Fix 2
        {
            NExport::TExportToS3Settings fixSettings = settings;
            fixSettings.DestinationPrefix("aaa");
            auto res = YdbExportClient().ExportToS3(fixSettings).GetValueSync();
            WaitOpSuccess(res);
        }
    }

    Y_UNIT_TEST_TWIN(NoCommonDestination, IsOlap) {
        NExport::TExportToS3Settings settings = MakeExportSettings("", "");
        settings.AppendItem({"/Root/ExportParamsValidation/dir1/Table1", "dest"});
        settings.SymmetricEncryption(NExport::TExportToS3Settings::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");
        auto res = YdbExportClient().ExportToS3(settings).GetValueSync();
        UNIT_ASSERT_C(!res.Status().IsSuccess(), "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(res.Status().GetStatus(), NYdb::EStatus::BAD_REQUEST, res.Status().GetIssues().ToString());

        // Fix
        {
            NExport::TExportToS3Settings fixSettings = settings;
            fixSettings.DestinationPrefix("aaa");
            auto res = YdbExportClient().ExportToS3(fixSettings).GetValueSync();
            WaitOpSuccess(res);
        }
    }

    Y_UNIT_TEST_TWIN(IncorrectKeyLengthExport, IsOlap) {
        NExport::TExportToS3Settings settings = MakeExportSettings("", "");
        settings.DestinationPrefix("encrypted_export");
        settings.SymmetricEncryption(NExport::TExportToS3Settings::TEncryptionAlgorithm::CHACHA_20_POLY_1305, "123");
        auto res = YdbExportClient().ExportToS3(settings).GetValueSync();
        UNIT_ASSERT_C(!res.Status().IsSuccess(), "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(res.Status().GetStatus(), NYdb::EStatus::BAD_REQUEST, res.Status().GetIssues().ToString());

        // Fix
        {
            NExport::TExportToS3Settings fixSettings = settings;
            fixSettings.SymmetricEncryption(NExport::TExportToS3Settings::TEncryptionAlgorithm::CHACHA_20_POLY_1305, "Key is big enough to be 32 bytes");
            auto res = YdbExportClient().ExportToS3(fixSettings).GetValueSync();
            WaitOpSuccess(res);
        }
    }

    Y_UNIT_TEST_TWIN(NoSourcePrefix, IsOlap) {
        MakeFullExport();

        NImport::TImportFromS3Settings settings = MakeImportSettings("", "");
        // No items and no prefix

        auto res = YdbImportClient().ImportFromS3(settings).GetValueSync();
        UNIT_ASSERT_C(!res.Status().IsSuccess(), "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
        UNIT_ASSERT_EQUAL_C(res.Status().GetStatus(), NYdb::EStatus::BAD_REQUEST, res.Status().GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(res.Status().GetIssues().ToString(), "No source prefix specified. Don't know where to import from", res.Status().GetIssues().ToString());

        // Fix
        {
            NImport::TImportFromS3Settings fixSettings = settings;
            fixSettings.AppendItem({.Src = "Prefix/ExportParamsValidation/dir1/Table1", .Dst = "/Root/RestorePrefix/Table1"});
            auto res = YdbImportClient().ImportFromS3(fixSettings).GetValueSync();
            WaitOpSuccess(res);
        }

        // Fix 2
        {
            NImport::TImportFromS3Settings fixSettings = settings;
            fixSettings.SourcePrefix("Prefix").DestinationPath("/Root/RestorePrefix2");
            auto res = YdbImportClient().ImportFromS3(fixSettings).GetValueSync();
            WaitOpSuccess(res);
        }
    }

    Y_UNIT_TEST_TWIN(EmptyImportItem, IsOlap) {
        MakeFullExport();

        NImport::TImportFromS3Settings settings = MakeImportSettings("Prefix", "/Root/RestorePrefix");
        settings
            .AppendItem({.Src = "", .Dst = ""});

        auto res = YdbImportClient().ImportFromS3(settings).GetValueSync();
        UNIT_ASSERT_C(!res.Status().IsSuccess(), "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
        UNIT_ASSERT_EQUAL_C(res.Status().GetStatus(), NYdb::EStatus::BAD_REQUEST, res.Status().GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(res.Status().GetIssues().ToString(), "Empty import item was specified", res.Status().GetIssues().ToString());

        // Fix
        {
            NImport::TImportFromS3Settings fixSettings = settings;
            fixSettings.Item_[0].SrcPath = "ExportParamsValidation/dir1/Table1";
            fixSettings.Item_[0].Dst = "/Root/RestorePrefix/RestoredTable";
            auto res = YdbImportClient().ImportFromS3(fixSettings).GetValueSync();
            WaitOpSuccess(res);
        }
    }

    Y_UNIT_TEST_TWIN(IncorrectKeyImport, IsOlap) {
        MakeFullExport(true);

        NImport::TImportFromS3Settings settings = MakeImportSettings("Prefix", "Root//RestorePrefix/");
        settings
            .SymmetricKey("123");

        auto res = YdbImportClient().ImportFromS3(settings).GetValueSync();
        WaitOpStatus(res, NYdb::EStatus::CANCELLED);

        // Fix
        {
            NImport::TImportFromS3Settings fixSettings = settings;
            fixSettings
                .SymmetricKey("Cool random key!");
            auto res = YdbImportClient().ImportFromS3(fixSettings).GetValueSync();
            WaitOpSuccess(res);
        }
    }

    Y_UNIT_TEST_TWIN(EncryptionSettingsWithoutKeyImport, IsOlap) {
        MakeFullExport(true);

        NImport::TImportFromS3Settings settings = MakeImportSettings("Prefix", "Root//RestorePrefix/");
        settings
            .SymmetricKey("");

        auto res = YdbImportClient().ImportFromS3(settings).GetValueSync();
        UNIT_ASSERT_C(!res.Status().IsSuccess(), "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
        UNIT_ASSERT_EQUAL_C(res.Status().GetStatus(), NYdb::EStatus::BAD_REQUEST, res.Status().GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(res.Status().GetIssues().ToString(), "No encryption key specified", res.Status().GetIssues().ToString());

        // Fix
        {
            NImport::TImportFromS3Settings fixSettings = settings;
            fixSettings
                .SymmetricKey("Cool random key!");
            auto res = YdbImportClient().ImportFromS3(fixSettings).GetValueSync();
            WaitOpSuccess(res);
        }
    }

    Y_UNIT_TEST_TWIN(NoSourcePrefixEncrypted, IsOlap) {
        MakeFullExport(true);

        NImport::TImportFromS3Settings settings = MakeImportSettings("", "/Root/RestorePath");
        settings
            .SymmetricKey("Cool random key!");

        auto res = YdbImportClient().ImportFromS3(settings).GetValueSync();
        UNIT_ASSERT_C(!res.Status().IsSuccess(), "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
        UNIT_ASSERT_EQUAL_C(res.Status().GetStatus(), NYdb::EStatus::BAD_REQUEST, res.Status().GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(res.Status().GetIssues().ToString(), "No source prefix specified", res.Status().GetIssues().ToString());

        // Fix
        {
            NImport::TImportFromS3Settings fixSettings = settings;
            fixSettings.SourcePrefix("Prefix");
            auto res = YdbImportClient().ImportFromS3(fixSettings).GetValueSync();
            WaitOpSuccess(res);
        }
    }
}

Y_UNIT_TEST_SUITE_F(EncryptedBackupParamsValidationTestFeatureDisabled, TBackupEncryptionParamsValidationTestFixture<false>) {
    Y_UNIT_TEST_TWIN(EncryptionParamsSpecifiedExport, IsOlap) {
        NExport::TExportToS3Settings settings = MakeExportSettings("", "");
        settings
            .SymmetricEncryption(NExport::TExportToS3Settings::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");

        auto res = YdbExportClient().ExportToS3(settings).GetValueSync();
        UNIT_ASSERT_C(!res.Status().IsSuccess(), "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
        UNIT_ASSERT_EQUAL_C(res.Status().GetStatus(), NYdb::EStatus::BAD_REQUEST, res.Status().GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(res.Status().GetIssues().ToString(), "Export encryption is not supported in current configuration", res.Status().GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(CommonSourcePathSpecified, IsOlap) {
        NExport::TExportToS3Settings settings = MakeExportSettings("/Root/ExportParamsValidation", "");

        auto res = YdbExportClient().ExportToS3(settings).GetValueSync();
        UNIT_ASSERT_C(!res.Status().IsSuccess(), "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
        UNIT_ASSERT_EQUAL_C(res.Status().GetStatus(), NYdb::EStatus::BAD_REQUEST, res.Status().GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(res.Status().GetIssues().ToString(), "Source path is not supported in current configuration", res.Status().GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(CommonDestPrefixSpecified, IsOlap) {
        NExport::TExportToS3Settings settings = MakeExportSettings("", "Prefix");

        auto res = YdbExportClient().ExportToS3(settings).GetValueSync();
        UNIT_ASSERT_C(!res.Status().IsSuccess(), "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
        UNIT_ASSERT_EQUAL_C(res.Status().GetStatus(), NYdb::EStatus::BAD_REQUEST, res.Status().GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(res.Status().GetIssues().ToString(), "Destination prefix is not supported in current configuration", res.Status().GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(EncryptionParamsSpecifiedImport, IsOlap) {
        NImport::TImportFromS3Settings settings = MakeImportSettings("", "");
        settings
            .SymmetricKey("Cool random key!");

        auto res = YdbImportClient().ImportFromS3(settings).GetValueSync();
        UNIT_ASSERT_C(!res.Status().IsSuccess(), "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
        UNIT_ASSERT_EQUAL_C(res.Status().GetStatus(), NYdb::EStatus::BAD_REQUEST, res.Status().GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(res.Status().GetIssues().ToString(), "Export encryption is not supported in current configuration", res.Status().GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(CommonSourcePrefixSpecified, IsOlap) {
        NImport::TImportFromS3Settings settings = MakeImportSettings("Prefix", "");

        auto res = YdbImportClient().ImportFromS3(settings).GetValueSync();
        UNIT_ASSERT_C(!res.Status().IsSuccess(), "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
        UNIT_ASSERT_EQUAL_C(res.Status().GetStatus(), NYdb::EStatus::BAD_REQUEST, res.Status().GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(res.Status().GetIssues().ToString(), "Source prefix is not supported in current configuration", res.Status().GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(CommonDestPathSpecified, IsOlap) {
        NImport::TImportFromS3Settings settings = MakeImportSettings("", "/Root/DestPath");

        auto res = YdbImportClient().ImportFromS3(settings).GetValueSync();
        UNIT_ASSERT_C(!res.Status().IsSuccess(), "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
        UNIT_ASSERT_EQUAL_C(res.Status().GetStatus(), NYdb::EStatus::BAD_REQUEST, res.Status().GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(res.Status().GetIssues().ToString(), "Destination path is not supported in current configuration", res.Status().GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(SrcPrefixAndSrcPathSpecified, IsOlap) {
        NImport::TImportFromS3Settings settings = MakeImportSettings("", "");
        settings.AppendItem({.Src = "Prefix/Table1", .Dst = "/Root/Table", .SrcPath = "/src/path"});

        UNIT_ASSERT_EXCEPTION_CONTAINS(YdbImportClient().ImportFromS3(settings), NYdb::TContractViolation, "Invalid item: both source prefix and source path are set: \"Prefix/Table1\" and \"/src/path\"");
    }
}

class TBackupEncryptionTestFixture : public TS3BackupTestFixture {
    void SetUp(NUnitTest::TTestContext& /* context */) override {
        using namespace fmt::literals;
        const bool isOlap = TStringBuf{Name_}.EndsWith("+IsOlap");
        auto res = YdbQueryClient().ExecuteQuery(fmt::format(R"sql(
            CREATE TABLE `/Root/EncryptedExportAndImport/dir1/dir2/EncryptedExportAndImportTable` (
                Key Uint32 NOT NULL,
                Value Text,
                PRIMARY KEY (Key)
            ) WITH (
                STORE = {store}
                {partition_count}
            );
        )sql", "store"_a = isOlap ? "COLUMN" : "ROW"
        , "partition_count"_a = isOlap ? ", PARTITION_COUNT = 1" : ""), NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());

        InsertData();
    }

    void TearDown(NUnitTest::TTestContext& /* context */) override {
    }

protected:
    void InsertData(const TString& tableName = "/Root/EncryptedExportAndImport/dir1/dir2/EncryptedExportAndImportTable") {
        TStringBuilder sql;
        sql << "INSERT INTO `" << tableName << "` (Key, Value) VALUES (1, \"Encrypted hello world\");";
        auto res = YdbQueryClient().ExecuteQuery(sql, NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
    }

    void CheckRestoredData(const TString& tableName = "/Root/EncryptedExportAndImport/RestoredExport/dir2/EncryptedExportAndImportTable") {
        TStringBuilder sql;
        sql << "SELECT * FROM `" << tableName << "`";
        auto result = YdbQueryClient().ExecuteQuery(sql, NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetStatus() << ": " << result.GetIssues().ToString());

        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        auto resultSet = result.GetResultSetParser(0);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnsCount(), 2);
        UNIT_ASSERT(resultSet.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser("Key").GetUint32(), 1);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser("Value").GetOptionalUtf8(), "Encrypted hello world");
    }
};

Y_UNIT_TEST_SUITE_F(EncryptedExportTest, TBackupEncryptionTestFixture) {
    Y_UNIT_TEST_TWIN(EncryptedExportAndImport, IsOlap)
    {
        {
            NExport::TExportToS3Settings exportSettings = MakeExportSettings("/Root/EncryptedExportAndImport/dir1", "EncryptedExport");
            exportSettings
                .SymmetricEncryption(NExport::TExportToS3Settings::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");

            auto res = YdbExportClient().ExportToS3(exportSettings).GetValueSync();
            WaitOpSuccess(res);

            ValidateS3FileList({
                "/test_bucket/EncryptedExport/001/data_00.csv.enc",
                "/test_bucket/EncryptedExport/001/data_complete.json",
                "/test_bucket/EncryptedExport/001/data_00.csv.sha256",
                "/test_bucket/EncryptedExport/001/metadata.json.enc",
                "/test_bucket/EncryptedExport/001/metadata.json.sha256",
                "/test_bucket/EncryptedExport/001/scheme.pb.enc",
                "/test_bucket/EncryptedExport/001/scheme.pb.sha256",
                "/test_bucket/EncryptedExport/001/permissions.pb.enc",
                "/test_bucket/EncryptedExport/001/permissions.pb.sha256",
                "/test_bucket/EncryptedExport/SchemaMapping/mapping.json.enc",
                "/test_bucket/EncryptedExport/SchemaMapping/mapping.json.sha256",
                "/test_bucket/EncryptedExport/SchemaMapping/metadata.json.enc",
                "/test_bucket/EncryptedExport/SchemaMapping/metadata.json.sha256",
                "/test_bucket/EncryptedExport/export_complete.json",
                "/test_bucket/EncryptedExport/metadata.json",
                "/test_bucket/EncryptedExport/metadata.json.sha256",
            });
        }

        {
            NImport::TImportFromS3Settings importSettings = MakeImportSettings("EncryptedExport", "/Root/EncryptedExportAndImport/RestoredExport");
            importSettings
                .SymmetricKey("Cool random key!");

            auto res = YdbImportClient().ImportFromS3(importSettings).GetValueSync();
            WaitOpSuccess(res);

            CheckRestoredData();
        }
    }

    Y_UNIT_TEST(EncryptedExportAndImportWithLargeScheme) {
        auto& runtime = *Server().GetRuntime();
        // Descriptions contain large binary partition boundaries; keep them out of trace logs.
        for (const auto service : {NKikimrServices::TX_PROXY, NKikimrServices::EXPORT,
                                  NKikimrServices::IMPORT, NKikimrServices::FLAT_TX_SCHEMESHARD}) {
            runtime.SetLogPriority(service, NLog::EPriority::PRI_WARN);
        }

        constexpr ui32 boundaryCount = 13;
        const auto makeBoundary = [](ui32 index) {
            // Protobuf text escapes each '\1' as four characters, making scheme.pb exceed 50 MiB.
            std::string boundary(1_MB, '\1');
            boundary.front() = 'A' + index;
            return boundary;
        };
        NYdb::NTable::TExplicitPartitions partitions;
        for (ui32 i = 0; i < boundaryCount; ++i) {
            partitions.AppendSplitPoints(TValueBuilder()
                .BeginTuple().AddElement().OptionalString(makeBoundary(i)).EndTuple().Build());
        }

        auto mkdir = YdbSchemeClient().MakeDirectory("/Root/LargeSchemeSource").GetValueSync();
        UNIT_ASSERT_C(mkdir.IsSuccess(), mkdir.GetIssues().ToString());
        auto sessionResult = YdbTableClient().CreateSession().GetValueSync();
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();
        auto create = session.CreateTable("/Root/LargeSchemeSource/Table", NYdb::NTable::TTableBuilder()
            .AddNullableColumn("Key", EPrimitiveType::String)
            .AddNullableColumn("Value", EPrimitiveType::Uint32)
            .SetPrimaryKeyColumn("Key")
            .SetPartitionAtKeys(partitions)
            .SetPartitioningSettings(NYdb::NTable::TPartitioningSettingsBuilder()
                .SetPartitioningBySize(false)
                .SetPartitioningByLoad(false)
                .SetMinPartitionsCount(boundaryCount + 1)
                .SetMaxPartitionsCount(boundaryCount + 1)
                .Build())
            .Build()).GetValueSync();
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());

        auto insert = YdbQueryClient().ExecuteQuery(R"sql(
            INSERT INTO `/Root/LargeSchemeSource/Table` (Key, Value)
            VALUES ("A", 1u), ("G", 2u), ("Z", 3u);
        )sql", NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(insert.IsSuccess(), insert.GetIssues().ToString());

        const TString encryptionKey = "Cool random key!";
        auto exportSettings = MakeExportSettings("/Root/LargeSchemeSource", "LargeSchemeExport");
        exportSettings.SymmetricEncryption(NExport::TEncryptionAlgorithm::AES_128_GCM, encryptionKey);
        WaitOpSuccess(YdbExportClient().ExportToS3(exportSettings).GetValueSync());

        {
            const auto& files = S3Mock().GetData();
            const auto it = files.find("/test_bucket/LargeSchemeExport/001/scheme.pb.enc");
            UNIT_ASSERT_C(it != files.end(), "Encrypted table scheme was not exported");
            auto [scheme, iv] = NBackup::TEncryptedFileDeserializer::DecryptFullFile(
                NBackup::TEncryptionKey(encryptionKey), TBuffer(it->second.data(), it->second.size()));
            UNIT_ASSERT_GT(scheme.Size(), NBackup::MAX_BLOCK_SIZE);
        }

        auto importSettings = MakeImportSettings("LargeSchemeExport", "/Root/LargeSchemeRestored");
        importSettings.SymmetricKey(encryptionKey);
        WaitOpSuccess(YdbImportClient().ImportFromS3(importSettings).GetValueSync());

        auto describe = session.DescribeTable("/Root/LargeSchemeRestored/Table",
            NYdb::NTable::TDescribeTableSettings().WithKeyShardBoundary(true)).GetValueSync();
        UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
        const auto& table = describe.GetTableDescription();
        UNIT_ASSERT_VALUES_EQUAL(table.GetTableColumns().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(table.GetPrimaryKeyColumns(), std::vector<std::string>{"Key"});
        const auto& ranges = table.GetKeyRanges();
        UNIT_ASSERT_VALUES_EQUAL(ranges.size(), boundaryCount + 1);
        UNIT_ASSERT(!ranges.front().From());
        UNIT_ASSERT(!ranges.back().To());
        const auto checkBoundary = [&](const NYdb::NTable::TKeyBound& bound, ui32 index, bool inclusive) {
            UNIT_ASSERT_VALUES_EQUAL(bound.IsInclusive(), inclusive);
            TValueParser parser(bound.GetValue());
            parser.OpenTuple();
            UNIT_ASSERT(parser.TryNextElement());
            const auto value = parser.GetOptionalString();
            UNIT_ASSERT(value);
            UNIT_ASSERT_C(*value == makeBoundary(index), "Partition boundary " << index << " changed");
            UNIT_ASSERT(!parser.TryNextElement());
            parser.CloseTuple();
        };
        for (ui32 i = 0; i < boundaryCount; ++i) {
            UNIT_ASSERT(ranges[i].To());
            checkBoundary(*ranges[i].To(), i, false);
            UNIT_ASSERT(ranges[i + 1].From());
            checkBoundary(*ranges[i + 1].From(), i, true);
        }

        auto select = YdbQueryClient().ExecuteQuery(R"sql(
            SELECT Key, Value FROM `/Root/LargeSchemeRestored/Table` ORDER BY Key;
        )sql", NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(select.IsSuccess(), select.GetIssues().ToString());
        auto rows = select.GetResultSetParser(0);
        UNIT_ASSERT_VALUES_EQUAL(rows.RowsCount(), 3);
        ui32 expectedValue = 1;
        for (const auto* expectedKey : {"A", "G", "Z"}) {
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("Key").GetOptionalString(), expectedKey);
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("Value").GetOptionalUint32(), expectedValue++);
        }
    }

    Y_UNIT_TEST_QUAD(EncryptedExportAndImportWithLargeDataBatch, WithCompression, DirectPartImport) {
        auto& runtime = *Server().GetRuntime();
        for (const auto service : {NKikimrServices::TX_PROXY, NKikimrServices::EXPORT,
                                  NKikimrServices::IMPORT, NKikimrServices::FLAT_TX_SCHEMESHARD}) {
            runtime.SetLogPriority(service, NLog::EPriority::PRI_WARN);
        }
        runtime.GetAppData().FeatureFlags.SetEnableChecksumsExport(true);
        runtime.GetAppData().FeatureFlags.SetEnableDataShardDirectPartImport(DirectPartImport);
        // Without compression, the last row expands a 31 MiB batch past 50 MiB.
        // With zstd, use enough incompressible data to split the compressed frame itself.
        runtime.GetAppData().DataShardConfig.SetBackupBytesBatchSize(WithCompression ? 80_MB : 32_MB);
        const ui32 rowCount = WithCompression ? 80 : 32;
        const auto makeValue = [&](ui32 row) {
            if (!WithCompression) {
                return std::string(row == 31 ? 7_MB : 1_MB, row == 31 ? '\1' : 'a');
            }
            constexpr TStringBuf alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
            TFastRng64 rng(row + 1);
            std::string value(1_MB, '\0');
            for (char& ch : value) {
                ch = alphabet[rng.GenRand() % alphabet.size()];
            }
            return value;
        };

        auto mkdir = YdbSchemeClient().MakeDirectory("/Root/LargeBatchSource").GetValueSync();
        UNIT_ASSERT_C(mkdir.IsSuccess(), mkdir.GetIssues().ToString());
        auto sessionResult = YdbTableClient().CreateSession().GetValueSync();
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();
        auto create = session.CreateTable("/Root/LargeBatchSource/Table", NYdb::NTable::TTableBuilder()
            .AddNonNullableColumn("Key", EPrimitiveType::Uint32)
            .AddNullableColumn("Value", EPrimitiveType::String)
            .SetPrimaryKeyColumn("Key")
            .SetPartitioningSettings(NYdb::NTable::TPartitioningSettingsBuilder()
                .SetPartitioningBySize(false)
                .SetPartitioningByLoad(false)
                .SetMinPartitionsCount(1)
                .SetMaxPartitionsCount(1)
                .Build())
            .Build()).GetValueSync();
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
        for (ui32 row = 0; row < rowCount; ++row) {
            auto values = TValueBuilder().BeginList().AddListItem().BeginStruct()
                .AddMember("Key").Uint32(row)
                .AddMember("Value").String(makeValue(row))
                .EndStruct().EndList().Build();
            auto upsert = YdbTableClient().BulkUpsert("/Root/LargeBatchSource/Table", std::move(values)).GetValueSync();
            UNIT_ASSERT_C(upsert.IsSuccess(), upsert.GetIssues().ToString());
        }

        const TString key = "Cool random key!";
        auto exportSettings = MakeExportSettings("/Root/LargeBatchSource", "LargeBatchExport");
        exportSettings.SymmetricEncryption(NExport::TEncryptionAlgorithm::AES_128_GCM, key);
        if (WithCompression) {
            exportSettings.Compression("zstd");
        }
        WaitOpSuccess(YdbExportClient().ExportToS3(exportSettings).GetValueSync());

        {
            const TString dataKey = TStringBuilder() << "/test_bucket/LargeBatchExport/001/data_00.csv"
                << (WithCompression ? ".zst" : "") << ".enc";
            const auto file = S3Mock().GetData().find(dataKey);
            UNIT_ASSERT_C(file != S3Mock().GetData().end(), "Encrypted data file is missing");
            const auto& encrypted = file->second;
            UNIT_ASSERT_GT(encrypted.size(), NBackup::MAX_BLOCK_SIZE + 1_MB);
            NBackup::TEncryptedFileDeserializer deserializer{NBackup::TEncryptionKey(key)};
            TMaybe<TBuffer> firstBlock;
            for (size_t offset = 0; offset < encrypted.size() && !firstBlock;) {
                const size_t size = Min<size_t>(1_MB, encrypted.size() - offset);
                deserializer.AddData(TBuffer(encrypted.data() + offset, size), offset + size == encrypted.size());
                firstBlock = deserializer.GetNextBlock();
                offset += size;
            }
            UNIT_ASSERT(firstBlock);
            // Prove that export exercised AddData's split, rather than several small batches.
            UNIT_ASSERT_VALUES_EQUAL(firstBlock->Size(), NBackup::MAX_BLOCK_SIZE);
        }

        auto importSettings = MakeImportSettings("LargeBatchExport", "/Root/LargeBatchRestored");
        importSettings.SymmetricKey(key);
        WaitOpSuccess(YdbImportClient().ImportFromS3(importSettings).GetValueSync());

        auto readStatus = YdbTableClient().RetryOperationSync([&](NYdb::NTable::TSession readSession) -> TStatus {
            auto reader = readSession.ReadTable("/Root/LargeBatchRestored/Table",
                NYdb::NTable::TReadTableSettings().Ordered(true).ReturnNotNullAsOptional(false)).GetValueSync();
            if (!reader.IsSuccess()) {
                return reader;
            }
            ui32 row = 0;
            for (;;) {
                auto part = reader.ReadNext().GetValueSync();
                if (part.EOS()) {
                    break;
                }
                if (!part.IsSuccess()) {
                    return part;
                }
                TResultSetParser parser(part.GetPart());
                while (parser.TryNextRow()) {
                    UNIT_ASSERT_LT(row, rowCount);
                    UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("Key").GetUint32(), row);
                    const auto value = parser.ColumnParser("Value").GetOptionalString();
                    UNIT_ASSERT_C(value && *value == makeValue(row), "Restored value differs at row " << row);
                    ++row;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(row, rowCount);
            return TStatus(EStatus::SUCCESS, {});
        }, NYdb::NTable::TRetryOperationSettings().Idempotent(true).MaxTimeout(DEFAULT_OPERATION_WAIT_TIME));
        UNIT_ASSERT_C(readStatus.IsSuccess(), readStatus.GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(EncryptionAndCompression, IsOlap) {
        {
            NExport::TExportToS3Settings settings = MakeExportSettings("/Root/EncryptedExportAndImport/dir1/dir2", "Prefix");
            settings
                .SymmetricEncryption(NExport::TExportToS3Settings::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!")
                .Compression("zstd");

            auto res = YdbExportClient().ExportToS3(settings).GetValueSync();
            WaitOpSuccess(res);

            ValidateS3FileList({
                "/test_bucket/Prefix/export_complete.json",
                "/test_bucket/Prefix/metadata.json",
                "/test_bucket/Prefix/metadata.json.sha256",
                "/test_bucket/Prefix/SchemaMapping/metadata.json.enc",
                "/test_bucket/Prefix/SchemaMapping/metadata.json.sha256",
                "/test_bucket/Prefix/SchemaMapping/mapping.json.enc",
                "/test_bucket/Prefix/SchemaMapping/mapping.json.sha256",
                "/test_bucket/Prefix/001/metadata.json.enc",
                "/test_bucket/Prefix/001/metadata.json.sha256",
                "/test_bucket/Prefix/001/scheme.pb.enc",
                "/test_bucket/Prefix/001/scheme.pb.sha256",
                "/test_bucket/Prefix/001/permissions.pb.enc",
                "/test_bucket/Prefix/001/permissions.pb.sha256",
                "/test_bucket/Prefix/001/data_00.csv.zst.enc",
                "/test_bucket/Prefix/001/data_complete.json",
                "/test_bucket/Prefix/001/data_00.csv.sha256",
            });
        }

        {
            NImport::TImportFromS3Settings importSettings = MakeImportSettings("Prefix", "/Root/Restored");
            importSettings
                .SymmetricKey("Cool random key!");

            auto res = YdbImportClient().ImportFromS3(importSettings).GetValueSync();
            WaitOpSuccess(res);

            CheckRestoredData("/Root/Restored/EncryptedExportAndImportTable");
        }
    }

    Y_UNIT_TEST_TWIN(EncryptionAndChecksum, IsOlap) {
        Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableChecksumsExport(true);

        {
            NExport::TExportToS3Settings settings = MakeExportSettings("/Root/EncryptedExportAndImport/dir1/dir2", "Prefix");
            settings
                .SymmetricEncryption(NExport::TExportToS3Settings::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");

            auto res = YdbExportClient().ExportToS3(settings).GetValueSync();
            WaitOpSuccess(res);

            ValidateS3FileList({
                "/test_bucket/Prefix/export_complete.json",
                "/test_bucket/Prefix/metadata.json",
                "/test_bucket/Prefix/metadata.json.sha256",
                "/test_bucket/Prefix/SchemaMapping/metadata.json.enc",
                "/test_bucket/Prefix/SchemaMapping/metadata.json.sha256",
                "/test_bucket/Prefix/SchemaMapping/mapping.json.enc",
                "/test_bucket/Prefix/SchemaMapping/mapping.json.sha256",
                "/test_bucket/Prefix/001/metadata.json.enc",
                "/test_bucket/Prefix/001/metadata.json.sha256",
                "/test_bucket/Prefix/001/scheme.pb.enc",
                "/test_bucket/Prefix/001/scheme.pb.sha256",
                "/test_bucket/Prefix/001/data_00.csv.enc",
                "/test_bucket/Prefix/001/data_complete.json",
                "/test_bucket/Prefix/001/data_00.csv.sha256",
                "/test_bucket/Prefix/001/permissions.pb.enc",
                "/test_bucket/Prefix/001/permissions.pb.sha256",
            });
        }

        {
            NImport::TImportFromS3Settings importSettings = MakeImportSettings("Prefix", "/Root/Restored");
            importSettings
                .SymmetricKey("Cool random key!");

            auto res = YdbImportClient().ImportFromS3(importSettings).GetValueSync();
            WaitOpSuccess(res);

            CheckRestoredData("/Root/Restored/EncryptedExportAndImportTable");

            ModifyChecksumAndCheckThatImportFails({
                "/test_bucket/Prefix/metadata.json.sha256",
                "/test_bucket/Prefix/SchemaMapping/metadata.json.sha256",
                "/test_bucket/Prefix/SchemaMapping/mapping.json.sha256",
                "/test_bucket/Prefix/001/metadata.json.sha256",
                "/test_bucket/Prefix/001/scheme.pb.sha256",
                "/test_bucket/Prefix/001/data_00.csv.sha256",
            }, importSettings);
        }
    }

    Y_UNIT_TEST_TWIN(EncryptionChecksumAndCompression, IsOlap) {
        Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableChecksumsExport(true);

        {
            NExport::TExportToS3Settings settings = MakeExportSettings("/Root/EncryptedExportAndImport/dir1/dir2", "Prefix");
            settings
                .SymmetricEncryption(NExport::TExportToS3Settings::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!")
                .Compression("zstd");

            auto res = YdbExportClient().ExportToS3(settings).GetValueSync();
            WaitOpSuccess(res);

            ValidateS3FileList({
                "/test_bucket/Prefix/export_complete.json",
                "/test_bucket/Prefix/metadata.json",
                "/test_bucket/Prefix/metadata.json.sha256",
                "/test_bucket/Prefix/SchemaMapping/metadata.json.enc",
                "/test_bucket/Prefix/SchemaMapping/metadata.json.sha256",
                "/test_bucket/Prefix/SchemaMapping/mapping.json.enc",
                "/test_bucket/Prefix/SchemaMapping/mapping.json.sha256",
                "/test_bucket/Prefix/001/metadata.json.enc",
                "/test_bucket/Prefix/001/metadata.json.sha256",
                "/test_bucket/Prefix/001/scheme.pb.enc",
                "/test_bucket/Prefix/001/scheme.pb.sha256",
                "/test_bucket/Prefix/001/data_00.csv.zst.enc",
                "/test_bucket/Prefix/001/data_complete.json",
                "/test_bucket/Prefix/001/data_00.csv.sha256",
                "/test_bucket/Prefix/001/permissions.pb.enc",
                "/test_bucket/Prefix/001/permissions.pb.sha256",
            });
        }

        {
            NImport::TImportFromS3Settings importSettings = MakeImportSettings("Prefix", "/Root/Restored");
            importSettings
                .SymmetricKey("Cool random key!");

            auto res = YdbImportClient().ImportFromS3(importSettings).GetValueSync();
            WaitOpSuccess(res);

            CheckRestoredData("/Root/Restored/EncryptedExportAndImportTable");

            ModifyChecksumAndCheckThatImportFails({
                "/test_bucket/Prefix/metadata.json.sha256",
                "/test_bucket/Prefix/SchemaMapping/metadata.json.sha256",
                "/test_bucket/Prefix/SchemaMapping/mapping.json.sha256",
                "/test_bucket/Prefix/001/metadata.json.sha256",
                "/test_bucket/Prefix/001/scheme.pb.sha256",
                "/test_bucket/Prefix/001/data_00.csv.sha256",
            }, importSettings);
        }
    }

    Y_UNIT_TEST(ChangefeedEncryption) {
        Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableChecksumsExport(true);
        Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableChangefeedsExport(true);
        Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableChangefeedsImport(true);

        auto res = YdbQueryClient().ExecuteQuery(R"sql(
            ALTER TABLE `/Root/EncryptedExportAndImport/dir1/dir2/EncryptedExportAndImportTable` ADD CHANGEFEED `TestChangeFeed1` WITH (
                FORMAT = 'JSON',
                MODE = 'UPDATES'
            );

            ALTER TABLE `/Root/EncryptedExportAndImport/dir1/dir2/EncryptedExportAndImportTable` ADD CHANGEFEED `TestChangeFeed2` WITH (
                FORMAT = 'JSON',
                MODE = 'UPDATES'
            );
        )sql", NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());

        {
            NExport::TExportToS3Settings settings = MakeExportSettings("", "Prefix");
            settings
                .SymmetricEncryption(NExport::TExportToS3Settings::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");

            auto res = YdbExportClient().ExportToS3(settings).GetValueSync();
            WaitOpSuccess(res);

            ValidateS3FileList({
                "/test_bucket/Prefix/export_complete.json",
                "/test_bucket/Prefix/metadata.json",
                "/test_bucket/Prefix/metadata.json.sha256",
                "/test_bucket/Prefix/SchemaMapping/metadata.json.enc",
                "/test_bucket/Prefix/SchemaMapping/metadata.json.sha256",
                "/test_bucket/Prefix/SchemaMapping/mapping.json.enc",
                "/test_bucket/Prefix/SchemaMapping/mapping.json.sha256",
                "/test_bucket/Prefix/001/metadata.json.enc",
                "/test_bucket/Prefix/001/metadata.json.sha256",
                "/test_bucket/Prefix/001/scheme.pb.enc",
                "/test_bucket/Prefix/001/scheme.pb.sha256",
                "/test_bucket/Prefix/001/permissions.pb.enc",
                "/test_bucket/Prefix/001/permissions.pb.sha256",
                "/test_bucket/Prefix/001/data_00.csv.enc",
                "/test_bucket/Prefix/001/data_complete.json",
                "/test_bucket/Prefix/001/data_00.csv.sha256",
                "/test_bucket/Prefix/001/001/changefeed_description.pb.enc",
                "/test_bucket/Prefix/001/001/changefeed_description.pb.sha256",
                "/test_bucket/Prefix/001/001/topic_description.pb.enc",
                "/test_bucket/Prefix/001/001/topic_description.pb.sha256",
                "/test_bucket/Prefix/001/002/changefeed_description.pb.enc",
                "/test_bucket/Prefix/001/002/changefeed_description.pb.sha256",
                "/test_bucket/Prefix/001/002/topic_description.pb.enc",
                "/test_bucket/Prefix/001/002/topic_description.pb.sha256",
            });
        }

        {
            NImport::TImportFromS3Settings importSettings = MakeImportSettings("Prefix", "/Root/Restored");
            importSettings
                .SymmetricKey("Cool random key!");

            auto res = YdbImportClient().ImportFromS3(importSettings).GetValueSync();
            WaitOpSuccess(res);
        }

        auto changeFeed1Describe = YdbSchemeClient().DescribePath("/Root/Restored/EncryptedExportAndImport/dir1/dir2/EncryptedExportAndImportTable/TestChangeFeed1").GetValueSync();
        UNIT_ASSERT_C(changeFeed1Describe.IsSuccess(), changeFeed1Describe.GetIssues().ToString());

        auto changeFeed2Describe = YdbSchemeClient().DescribePath("/Root/Restored/EncryptedExportAndImport/dir1/dir2/EncryptedExportAndImportTable/TestChangeFeed2").GetValueSync();
        UNIT_ASSERT_C(changeFeed2Describe.IsSuccess(), changeFeed2Describe.GetIssues().ToString());
    }

    Y_UNIT_TEST(FulltextWithLocalBloomUsesPrimaryKeyAfterRestore) {
        auto& flags = Server().GetRuntime()->GetAppData().FeatureFlags;
        flags.SetEnableIndexMaterialization(true);
        flags.SetEnableExportFiltering(true);

        const auto query = [&](const TString& sql) {
            auto result = YdbQueryClient().ExecuteQuery(sql, NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };
        query(R"(
            CREATE TABLE `/Root/Source/Articles` (
                id Uint64 NOT NULL, body String, PRIMARY KEY (id),
                INDEX by_body GLOBAL USING fulltext_plain ON (body) WITH (tokenizer=standard)
            );
        )");
        query("ALTER TABLE `/Root/Source/Articles` ADD INDEX by_id LOCAL USING bloom_filter ON (id);");
        query("UPSERT INTO `/Root/Source/Articles` (id, body) VALUES (42, 'red scooter'), (99, 'green apple');");
        query("UPDATE `/Root/Source/Articles` SET body = 'red bicycle' WHERE id = 42;");

        auto exportSettings = MakeExportSettings("/Root/Source", "backup");
        exportSettings.IncludeIndexData(true).SymmetricEncryption(NExport::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");
        WaitOpSuccess(YdbExportClient().ExportToS3(exportSettings).GetValueSync());

        auto importSettings = MakeImportSettings("backup", "/Root/Restored");
        importSettings.IndexPopulationMode(NImport::EIndexPopulationMode::Import).SymmetricKey("Cool random key!");
        WaitOpSuccess(YdbImportClient().ImportFromS3(importSettings).GetValueSync());

        const auto result = query(R"(
            SELECT id FROM `/Root/Restored/Articles` VIEW by_body
            WHERE FulltextMatch(body, "bicycle");
        )");
        auto rows = result.GetResultSetParser(0);
        UNIT_ASSERT_VALUES_EQUAL(rows.RowsCount(), 1);
        UNIT_ASSERT(rows.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("id").GetUint64(), 42);

        query("UPDATE `/Root/Restored/Articles` SET body = 'blue train' WHERE id = 42;");
        const auto removed = query(R"(
            SELECT id FROM `/Root/Restored/Articles` VIEW by_body WHERE FulltextMatch(body, "bicycle");
        )");
        UNIT_ASSERT_VALUES_EQUAL(removed.GetResultSetParser(0).RowsCount(), 0);
        const auto added = query(R"(
            SELECT id FROM `/Root/Restored/Articles` VIEW by_body WHERE FulltextMatch(body, "train");
        )");
        auto matches = added.GetResultSetParser(0);
        UNIT_ASSERT_VALUES_EQUAL(matches.RowsCount(), 1);
        UNIT_ASSERT(matches.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(matches.ColumnParser("id").GetUint64(), 42);
    }

    Y_UNIT_TEST_TWIN(UniqueWithAnonymousBloom, Legacy) {
        auto& flags = Server().GetRuntime()->GetAppData().FeatureFlags;
        flags.SetEnableIndexMaterialization(true);
        flags.SetEnableExportFiltering(true);
        flags.SetEnableEncryptedExport(true);
        flags.SetEnableLocalIndexAsSchemeObject(false);

        const auto query = [&](const TString& sql) {
            return YdbQueryClient().ExecuteQuery(sql, NQuery::TTxControl::NoTx()).GetValueSync();
        };
        const auto create = query(R"(
            CREATE TABLE `/Root/BloomSource/T` (
                Key Uint64, Subkey Uint64, Value Utf8, PRIMARY KEY (Key, Subkey),
                INDEX idx_bloom_1 GLOBAL UNIQUE ON (Value)
            );
        )");
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
        const auto bloom = query(R"(
            ALTER TABLE `/Root/BloomSource/T`
                ADD INDEX first_key LOCAL USING bloom_filter ON (Key) WITH (false_positive_probability=0.05),
                ADD INDEX full_key LOCAL USING bloom_filter ON (Key, Subkey);
        )");
        UNIT_ASSERT_C(bloom.IsSuccess(), bloom.GetIssues().ToString());
        const auto insert = query("INSERT INTO `/Root/BloomSource/T` (Key, Subkey, Value) VALUES (1, 1, 'customer');");
        UNIT_ASSERT_C(insert.IsSuccess(), insert.GetIssues().ToString());

        auto exportSettings = MakeExportSettings("/Root/BloomSource", "BloomBackup");
        exportSettings.IncludeIndexData(true);
        if (!Legacy) {
            exportSettings.SymmetricEncryption(NExport::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");
        }
        WaitOpSuccess(YdbExportClient().ExportToS3(exportSettings).GetValueSync());
        if (Legacy) {
            // Old DataShards wrote the same two aliases to scheme.pb without recording their origin.
            auto& data = S3Mock().GetData();
            const TString path = "/test_bucket/BloomBackup/T/metadata.json";
            NJson::TJsonValue metadata;
            UNIT_ASSERT(NJson::ReadJsonTree(data.at(path), &metadata));
            UNIT_ASSERT_VALUES_EQUAL(metadata["anonymous_bloom_prefixes"].GetArraySafe().size(), 2);
            metadata.EraseValue("anonymous_bloom_prefixes");
            data[path] = NJson::WriteJson(metadata, false);
            data[NBackup::ChecksumKey(path)] = NBackup::ComputeChecksum(data.at(path));
        }

        flags.SetEnableLocalIndexAsSchemeObject(true);
        Tests::TClient schemeClient(*Server().ServerSettings);
        auto session = YdbTableClient().CreateSession().GetValueSync().GetSession();
        for (auto mode : {NImport::EIndexPopulationMode::Build, NImport::EIndexPopulationMode::Import, NImport::EIndexPopulationMode::Auto}) {
            const TString dir = TStringBuilder() << "/Root/Restored" << static_cast<int>(mode);
            auto settings = MakeImportSettings("BloomBackup", dir);
            settings.IndexPopulationMode(mode);
            if (!Legacy) {
                settings.SymmetricKey("Cool random key!");
            }
            WaitOpSuccess(YdbImportClient().ImportFromS3(settings).GetValueSync());
            const TString path = dir + "/T";
            const auto describe = session.DescribeTable(path).GetValueSync();
            UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
            const auto indexes = describe.GetTableDescription().GetIndexDescriptions();
            const auto unique = FindIf(indexes, [](const auto& index) {
                return index.GetIndexType() == NYdb::NTable::EIndexType::GlobalUnique;
            });
            UNIT_ASSERT(unique != indexes.end());
            UNIT_ASSERT_VALUES_EQUAL(unique->GetIndexName(), "idx_bloom_1");
            const auto filter = FindIf(indexes, [](const auto& index) {
                return index.GetIndexType() == NYdb::NTable::EIndexType::LocalBloomFilter
                    && index.GetIndexColumns() == std::vector<std::string>{"Key"};
            });
            UNIT_ASSERT(filter != indexes.end());
            const auto fpp = std::get<NYdb::NTable::TLocalBloomFilterSettings>(filter->GetIndexSettings()).FalsePositiveProbability;
            UNIT_ASSERT(fpp);
            UNIT_ASSERT_DOUBLES_EQUAL(*fpp, 0.05, 1e-9);
            // Only the legacy, non-colliding alias retains the historical named-object behavior.
            const auto physical = schemeClient.Ls(path);
            UNIT_ASSERT(physical->Record.GetPathDescription().HasTable());
            const auto& namedIndexes = physical->Record.GetPathDescription().GetTable().GetTableIndexes();
            UNIT_ASSERT_VALUES_EQUAL(AnyOf(namedIndexes, [](const auto& index) {
                return index.GetName() == "idx_bloom_2" && index.GetType() == NKikimrSchemeOp::EIndexTypeLocalBloomFilter;
            }), Legacy);
            const auto duplicate = query(TStringBuilder() << "INSERT INTO `" << path << "` (Key, Subkey, Value) VALUES (2, 2, 'customer');");
            UNIT_ASSERT_VALUES_EQUAL_C(duplicate.GetStatus(), EStatus::PRECONDITION_FAILED, duplicate.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_QUAD(IndexesWithOmittedChangefeeds, ExportChangefeeds, Encrypted) {
        auto& flags = Server().GetRuntime()->GetAppData().FeatureFlags;
        flags.SetEnableChangefeedsExport(ExportChangefeeds);
        flags.SetEnableChangefeedsImport(true);
        flags.SetEnableIndexMaterialization(true);

        const auto created = YdbQueryClient().ExecuteQuery(R"(
            CREATE TABLE `/Root/FilteredFeeds/Table` (
                Key Uint32 NOT NULL,
                Value Utf8,
                Value2 Utf8,
                PRIMARY KEY (Key),
                INDEX by_value GLOBAL ON (Value),
                INDEX by_value2 GLOBAL ON (Value2)
            );
        )", NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto inserted = YdbQueryClient().ExecuteQuery(
            "UPSERT INTO `/Root/FilteredFeeds/Table` (Key, Value, Value2) VALUES (1, 'value', 'value2');",
            NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());
        auto session = YdbTableClient().CreateSession().GetValueSync().GetSession();
        for (const TString name : {"application", "omitted", "replication"}) {
            auto feed = NYdb::NTable::TChangefeedDescription(name, NYdb::NTable::EChangefeedMode::Updates, NYdb::NTable::EChangefeedFormat::Json);
            if (name == "omitted") {
                feed.AddAttribute("__omit_backup", "true");
            } else if (name == "replication") {
                feed.AddAttribute("__async_replication", "{}");
            }
            const auto result = session.AlterTable("/Root/FilteredFeeds/Table",
                NYdb::NTable::TAlterTableSettings().AppendAddChangefeeds(feed)).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        auto exportSettings = MakeExportSettings("/Root/FilteredFeeds", "Filtered");
        // Encrypted index-data export has a pre-existing SchemaMapping/IV bug.
        // Check encrypted metadata separately; materialized restore is tested
        // without encryption until that independent issue is fixed.
        exportSettings.IncludeIndexData(!Encrypted);
        if (Encrypted) {
            exportSettings.SymmetricEncryption(NExport::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");
        }
        WaitOpSuccess(YdbExportClient().ExportToS3(exportSettings).GetValueSync());

        const auto& data = GetS3Data();
        const TString tablePrefix = Encrypted ? "/test_bucket/Filtered/001/" : "/test_bucket/Filtered/Table/";
        TString metadata;
        if (Encrypted) {
            const auto& content = data.at(tablePrefix + "metadata.json.enc");
            const auto decrypted = NBackup::TEncryptedFileDeserializer::DecryptFullFile(
                NBackup::TEncryptionKey("Cool random key!"), TBuffer(content.data(), content.size()));
            metadata = TString(decrypted.first.Data(), decrypted.first.Size());
        } else {
            metadata = data.at(tablePrefix + "metadata.json");
        }
        const auto descriptionMetadata = NBackup::TMetadata::Deserialize(metadata);
        const auto& indexes = descriptionMetadata.GetIndexes();
        UNIT_ASSERT(indexes);
        UNIT_ASSERT_VALUES_EQUAL(indexes->size(), 2);
        for (ui32 index = 0; index < indexes->size(); ++index) {
            const auto& item = indexes->at(index);
            if (Encrypted) {
                // All three source feeds reserve slots even though two are omitted.
                UNIT_ASSERT_VALUES_EQUAL(item.ExportPrefix, Sprintf("%03u", 1 + (ExportChangefeeds ? 3 : 0) + index));
            } else {
                UNIT_ASSERT_VALUES_EQUAL(item.ExportPrefix, item.ImplTablePrefix);
                UNIT_ASSERT(data.contains(tablePrefix + item.ExportPrefix + "/scheme.pb"));
                UNIT_ASSERT(data.contains(tablePrefix + item.ExportPrefix + "/data_00.csv"));
            }
        }
        const auto& exportedFeeds = descriptionMetadata.GetChangefeeds();
        UNIT_ASSERT_VALUES_EQUAL(exportedFeeds ? exportedFeeds->size() : 0, ExportChangefeeds ? 1 : 0);
        if (ExportChangefeeds) {
            UNIT_ASSERT_VALUES_EQUAL(exportedFeeds->front().Name, "application");
        }

        auto importSettings = MakeImportSettings("Filtered", "/Root/Restored");
        if (Encrypted) {
            importSettings.SymmetricKey("Cool random key!");
        } else {
            importSettings.IndexPopulationMode(NImport::EIndexPopulationMode::Import);
        }
        WaitOpSuccess(YdbImportClient().ImportFromS3(importSettings).GetValueSync());
        const auto description = session.DescribeTable("/Root/Restored/Table").GetValueSync();
        UNIT_ASSERT_C(description.IsSuccess(), description.GetIssues().ToString());
        const auto& feeds = description.GetTableDescription().GetChangefeedDescriptions();
        UNIT_ASSERT_VALUES_EQUAL(feeds.size(), ExportChangefeeds ? 1 : 0);
        if (ExportChangefeeds) {
            UNIT_ASSERT_VALUES_EQUAL(feeds.front().GetName(), "application");
        }
        for (const TString index : {"by_value", "by_value2"}) {
            const auto result = YdbQueryClient().ExecuteQuery(
                TStringBuilder() << "SELECT Key FROM `/Root/Restored/Table` VIEW " << index << " WHERE Key = 1;",
                NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 1);
        }
    }

    Y_UNIT_TEST(TopicEncryption) {
        TString query = R"sql(
            CREATE TOPIC `/Root/EncryptedExportAndImport/dir1/dir2/dir3/Topic` (
                CONSUMER Consumer
            );
        )sql";

        TSet<TString> s3FileList = {
            "/test_bucket/Prefix/export_complete.json",
            "/test_bucket/Prefix/metadata.json",
            "/test_bucket/Prefix/metadata.json.sha256",
            "/test_bucket/Prefix/SchemaMapping/metadata.json.enc",
            "/test_bucket/Prefix/SchemaMapping/metadata.json.sha256",
            "/test_bucket/Prefix/SchemaMapping/mapping.json.enc",
            "/test_bucket/Prefix/SchemaMapping/mapping.json.sha256",
            "/test_bucket/Prefix/001/create_topic.pb.enc",
            "/test_bucket/Prefix/001/create_topic.pb.sha256",
            "/test_bucket/Prefix/001/metadata.json.enc",
            "/test_bucket/Prefix/001/metadata.json.sha256",
            "/test_bucket/Prefix/001/permissions.pb.enc",
            "/test_bucket/Prefix/001/permissions.pb.sha256",
        };

        TestSchemeObjectEncryptedExportImport(query, "Topic", s3FileList);
    }

    Y_UNIT_TEST_TWIN(ViewEncryption, IsOlap) {
        TString query = R"sql(
            CREATE VIEW `/Root/EncryptedExportAndImport/dir1/dir2/dir3/View`
                WITH (security_invoker = TRUE) AS
                    SELECT Value FROM `/Root/EncryptedExportAndImport/dir1/dir2/EncryptedExportAndImportTable`
                        WHERE Key = 42;
        )sql";

        TSet<TString> s3FileList = {
            "/test_bucket/Prefix/export_complete.json",
            "/test_bucket/Prefix/metadata.json",
            "/test_bucket/Prefix/metadata.json.sha256",
            "/test_bucket/Prefix/SchemaMapping/metadata.json.enc",
            "/test_bucket/Prefix/SchemaMapping/metadata.json.sha256",
            "/test_bucket/Prefix/SchemaMapping/mapping.json.enc",
            "/test_bucket/Prefix/SchemaMapping/mapping.json.sha256",
            "/test_bucket/Prefix/001/create_view.sql.enc",
            "/test_bucket/Prefix/001/create_view.sql.sha256",
            "/test_bucket/Prefix/001/metadata.json.enc",
            "/test_bucket/Prefix/001/metadata.json.sha256",
            "/test_bucket/Prefix/001/permissions.pb.enc",
            "/test_bucket/Prefix/001/permissions.pb.sha256",
        };

        TestSchemeObjectEncryptedExportImport(query, "View", s3FileList);
    }

    Y_UNIT_TEST_TWIN(ReplicationEncryption, IsOlap) {
        TString query = Sprintf(R"sql(
            CREATE ASYNC REPLICATION `/Root/EncryptedExportAndImport/dir1/dir2/dir3/Replication`
            FOR `/Root/EncryptedExportAndImport/dir1/dir2/EncryptedExportAndImportTable` AS `/Root/EncryptedExportAndImport/dir1/dir2/EncryptedExportAndImportTableReplica`
            WITH (
                CONNECTION_STRING = 'grpc://localhost:%u/?database=/Root/EncryptedExportAndImport'
            );
        )sql", Server().GetPort());

        TSet<TString> s3FileList = {
            "/test_bucket/Prefix/001/create_async_replication.sql.enc",
            "/test_bucket/Prefix/001/create_async_replication.sql.sha256",
            "/test_bucket/Prefix/001/metadata.json.enc",
            "/test_bucket/Prefix/001/metadata.json.sha256",
            "/test_bucket/Prefix/001/permissions.pb.enc",
            "/test_bucket/Prefix/001/permissions.pb.sha256",
            "/test_bucket/Prefix/SchemaMapping/mapping.json.enc",
            "/test_bucket/Prefix/SchemaMapping/mapping.json.sha256",
            "/test_bucket/Prefix/SchemaMapping/metadata.json.enc",
            "/test_bucket/Prefix/SchemaMapping/metadata.json.sha256",
            "/test_bucket/Prefix/export_complete.json",
            "/test_bucket/Prefix/metadata.json",
            "/test_bucket/Prefix/metadata.json.sha256"
        };

        TestSchemeObjectEncryptedExportImport(query, "Replication", s3FileList);
    }

    Y_UNIT_TEST_TWIN(TransferEncryption, IsOlap) {
        auto query = Sprintf(R"sql(
            CREATE TOPIC `/Root/EncryptedExportAndImport/dir1/dir2/dir3/Topic`;

            $transformation_lambda = ($msg) -> {
                return [
                    <|
                        partition: $msg._partition,
                        offset: $msg._offset,
                        message: CAST($msg._data AS Utf8)
                    |>
                ];
            };

            CREATE TRANSFER `/Root/EncryptedExportAndImport/dir1/dir2/dir3/Transfer`
                FROM `/Root/EncryptedExportAndImport/dir1/dir2/dir3/Topic` TO `/Root/EncryptedExportAndImport/dir1/dir2/EncryptedExportAndImportTable` USING $transformation_lambda
            WITH (
                CONNECTION_STRING = 'grpc://localhost:%u/?database=/Root/EncryptedExportAndImport'
            );
        )sql", Server().GetPort());

        TSet<TString> s3FileList = {
            "/test_bucket/Prefix/001/create_transfer.sql.enc",
            "/test_bucket/Prefix/001/create_transfer.sql.sha256",
            "/test_bucket/Prefix/001/metadata.json.enc",
            "/test_bucket/Prefix/001/metadata.json.sha256",
            "/test_bucket/Prefix/001/permissions.pb.enc",
            "/test_bucket/Prefix/001/permissions.pb.sha256",
            "/test_bucket/Prefix/002/create_topic.pb.enc",
            "/test_bucket/Prefix/002/create_topic.pb.sha256",
            "/test_bucket/Prefix/002/metadata.json.enc",
            "/test_bucket/Prefix/002/metadata.json.sha256",
            "/test_bucket/Prefix/002/permissions.pb.enc",
            "/test_bucket/Prefix/002/permissions.pb.sha256",
            "/test_bucket/Prefix/SchemaMapping/mapping.json.enc",
            "/test_bucket/Prefix/SchemaMapping/mapping.json.sha256",
            "/test_bucket/Prefix/SchemaMapping/metadata.json.enc",
            "/test_bucket/Prefix/SchemaMapping/metadata.json.sha256",
            "/test_bucket/Prefix/export_complete.json",
            "/test_bucket/Prefix/metadata.json",
            "/test_bucket/Prefix/metadata.json.sha256"
        };

        TestSchemeObjectEncryptedExportImport(query, "Transfer", s3FileList);
    }

    Y_UNIT_TEST_TWIN(ExternalDataSourceEncryption, IsOlap) {
        auto query = R"sql(
            CREATE EXTERNAL DATA SOURCE `/Root/EncryptedExportAndImport/dir1/dir2/dir3/ExternalDataSource` WITH (
                SOURCE_TYPE="ObjectStorage",
                LOCATION="https://object_storage_domain/bucket/",
                AUTH_METHOD="NONE"
            );
        )sql";

        TSet<TString> s3FileList = {
            "/test_bucket/Prefix/001/create_external_data_source.sql.enc",
            "/test_bucket/Prefix/001/create_external_data_source.sql.sha256",
            "/test_bucket/Prefix/001/metadata.json.enc",
            "/test_bucket/Prefix/001/metadata.json.sha256",
            "/test_bucket/Prefix/001/permissions.pb.enc",
            "/test_bucket/Prefix/001/permissions.pb.sha256",
            "/test_bucket/Prefix/SchemaMapping/mapping.json.enc",
            "/test_bucket/Prefix/SchemaMapping/mapping.json.sha256",
            "/test_bucket/Prefix/SchemaMapping/metadata.json.enc",
            "/test_bucket/Prefix/SchemaMapping/metadata.json.sha256",
            "/test_bucket/Prefix/export_complete.json",
            "/test_bucket/Prefix/metadata.json",
            "/test_bucket/Prefix/metadata.json.sha256"
        };

        TestSchemeObjectEncryptedExportImport(query, "ExternalDataSource", s3FileList);
    }

    Y_UNIT_TEST_TWIN(ExternalTableEncryption, IsOlap) {
        auto query = R"sql(
            CREATE EXTERNAL DATA SOURCE `/Root/EncryptedExportAndImport/dir1/dir2/dir3/ExternalDataSource` WITH (
                SOURCE_TYPE="ObjectStorage",
                LOCATION="https://object_storage_domain/bucket/",
                AUTH_METHOD="NONE"
            );

            CREATE EXTERNAL TABLE `/Root/EncryptedExportAndImport/dir1/dir2/dir3/ExternalTable` (
                key Utf8 NOT NULL,
                value Utf8 NOT NULL
            ) WITH (
                DATA_SOURCE="/Root/EncryptedExportAndImport/dir1/dir2/dir3/ExternalDataSource",
                LOCATION="folder",
                FORMAT="csv_with_names",
                COMPRESSION="gzip"
            );
        )sql";

        TSet<TString> s3FileList = {
            "/test_bucket/Prefix/001/create_external_data_source.sql.enc",
            "/test_bucket/Prefix/001/create_external_data_source.sql.sha256",
            "/test_bucket/Prefix/001/metadata.json.enc",
            "/test_bucket/Prefix/001/metadata.json.sha256",
            "/test_bucket/Prefix/001/permissions.pb.enc",
            "/test_bucket/Prefix/001/permissions.pb.sha256",
            "/test_bucket/Prefix/002/create_external_table.sql.enc",
            "/test_bucket/Prefix/002/create_external_table.sql.sha256",
            "/test_bucket/Prefix/002/metadata.json.enc",
            "/test_bucket/Prefix/002/metadata.json.sha256",
            "/test_bucket/Prefix/002/permissions.pb.enc",
            "/test_bucket/Prefix/002/permissions.pb.sha256",
            "/test_bucket/Prefix/SchemaMapping/mapping.json.enc",
            "/test_bucket/Prefix/SchemaMapping/mapping.json.sha256",
            "/test_bucket/Prefix/SchemaMapping/metadata.json.enc",
            "/test_bucket/Prefix/SchemaMapping/metadata.json.sha256",
            "/test_bucket/Prefix/export_complete.json",
            "/test_bucket/Prefix/metadata.json",
            "/test_bucket/Prefix/metadata.json.sha256"
        };

        TestSchemeObjectEncryptedExportImport(query, "ExternalTable", s3FileList);
    }
}

class TBackupEncryptionCommonRequirementsTestFixture : public TS3BackupTestFixture {
    void SetUp(NUnitTest::TTestContext& /* context */) override {
        EnableAllExportAndImportInFeatureFlags();

        AppConfig().MutableFeatureFlags()->SetEnableExternalDataSources(true);
        AppConfig().MutableFeatureFlags()->SetDisableOldSecretCreation(false);
        AppConfig().MutableFeatureFlags()->SetDisableOldSecrets(false);
    }

    void TearDown(NUnitTest::TTestContext& /* context */) override {
    }

    void EnableAllExportAndImportInFeatureFlags() {
        // Enable all export/import features, even future features
        using namespace google::protobuf;
        NKikimrConfig::TFeatureFlags* featureFlags = AppConfig().MutableFeatureFlags();
        const Reflection* reflection = featureFlags->GetReflection();
        const Descriptor* descriptor = featureFlags->descriptor();
        for (int i = 0; i < descriptor->field_count(); ++i) {
            const FieldDescriptor* fieldDescriptor = descriptor->field(i);
            if (fieldDescriptor->name().find("Export") == TProtoStringType::npos && fieldDescriptor->name().find("Import") == TProtoStringType::npos) {
                continue;
            }
            if (fieldDescriptor->type() != FieldDescriptor::TYPE_BOOL) {
                continue;
            }
            reflection->SetBool(featureFlags, fieldDescriptor, true);
        }
    }

protected:
    bool NotEncryptedFileName(const TString& key, const TString& metadataPrefix) {
        const bool completionMarker = key.EndsWith("/data_complete.json") || key.EndsWith("/export_complete.json");
        return completionMarker || key.EndsWith(".sha256") || key == metadataPrefix + "metadata.json";
    }

    TString ReencryptWithDifferentIV(const TString& source, NBackup::TEncryptionKey& encryptionKey, const std::string& algorithm) {
        auto [content, iv] = NBackup::TEncryptedFileDeserializer::DecryptFullFile(
            encryptionKey,
            TBuffer(source.data(), source.size()));
        auto encrypted = NBackup::TEncryptedFileSerializer::EncryptFullFile(
            TString(algorithm),
            encryptionKey,
            NBackup::TEncryptionIV::Generate(),
            TStringBuf(content.Data(), content.Size()));
        return TString(encrypted.Data(), encrypted.Size());
    }

    void TestCommonEncryptionRequirements(bool useSchemaSecrets, bool isFsBackup = false) {
        using namespace ::fmt::literals;

        auto& runtime = *Server().GetRuntime();
        NKikimr::TControlBoard::SetValue(1, runtime.GetAppData().Icb->BackupControls.S3Controls.EnableKesusExport);
        NKikimr::TControlBoard::SetValue(1, runtime.GetAppData().Icb->BackupControls.S3Controls.EnableKesusImport);
        THolder<TTempDir> tempDirHolder;
        TString basePath;
        if (isFsBackup) {
            tempDirHolder = MakeHolder<TTempDir>();
            basePath = tempDirHolder->Path();
            runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
        }
        // Create different objects with names that are expected to be hidden (anonymized) in encrypted exports
        // Create two object of each type in order to verify that we don't duplicate IVs
        {
            auto res = YdbQueryClient().ExecuteQuery(
                fmt::format(
                    R"sql(
                        CREATE TABLE `/Root/Anonymized_Dir/Anonymized_Table` (
                            Key Uint32 NOT NULL,
                            Value String NOT NULL,
                            Value2 String NOT NULL,
                            PRIMARY KEY (Key),
                            INDEX `Anonymized_Index` GLOBAL ON (`Value`),
                            INDEX `Anonymized_Index2` GLOBAL ON (`Value2`)
                        )
                        WITH (
                            AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2,
                            PARTITION_AT_KEYS = (42)
                        );

                        CREATE TABLE `/Root/Anonymized_Dir/Anonymized_Table2` (
                            Key Uint32 NOT NULL,
                            Value String NOT NULL,
                            Value2 String NOT NULL,
                            PRIMARY KEY (Key),
                            INDEX `Anonymized_Index` GLOBAL ON (`Value`),
                            INDEX `Anonymized_Index2` GLOBAL ON (`Value2`)
                        );

                        ALTER TABLE `/Root/Anonymized_Dir/Anonymized_Table`
                            ADD CHANGEFEED Anonymized_Changefeed WITH (format="JSON", mode="UPDATES");

                        ALTER TABLE `/Root/Anonymized_Dir/Anonymized_Table`
                            ADD CHANGEFEED Anonymized_Changefeed2 WITH (format="JSON", mode="UPDATES");

                        CREATE VIEW `/Root/Anonymized_Dir/Anonymized_View`
                            WITH (security_invoker = TRUE) AS
                                SELECT Value FROM `/Root/Anonymized_Dir/Anonymized_Table`
                                    WHERE Key = 42;

                        CREATE VIEW `/Root/Anonymized_Dir/Anonymized_View2`
                            WITH (security_invoker = TRUE) AS
                                SELECT Value FROM `/Root/Anonymized_Dir/Anonymized_Table`
                                    WHERE Key = 42;

                        CREATE TOPIC `/Root/Anonymized_Dir/Anonymized_Topic` (
                            CONSUMER Anonymized_Consumer,
                            CONSUMER Anonymized_Consumer2
                        );

                        CREATE TOPIC `/Root/Anonymized_Dir/Anonymized_Topic2` (
                            CONSUMER Anonymized_Consumer,
                            CONSUMER Anonymized_Consumer2
                        );

                        CREATE USER anonymizeduser;
                        CREATE USER anonymizeduser2;

                        CREATE GROUP anonymizedgroup WITH USER anonymizeduser, anonymizeduser2;
                        CREATE GROUP anonymizedgroup2 WITH USER anonymizeduser, anonymizeduser2;

                        CREATE OBJECT id (TYPE SECRET) WITH (value=`test_id`);
                        CREATE OBJECT key (TYPE SECRET) WITH (value=`test_key`);
                        CREATE SECRET id WITH (value="test_id");
                        CREATE SECRET key WITH (value="test_key");
                        CREATE EXTERNAL DATA SOURCE `/Root/Anonymized_Dir/Anonymized_DataSource` WITH (
                            SOURCE_TYPE="ObjectStorage",
                            LOCATION="localhost:42",
                            AUTH_METHOD="AWS",
                            {secret_param_name_1}="id",
                            {secret_param_name_2}="key",
                            AWS_REGION="test-central-1"
                        );

                        CREATE OBJECT id2 (TYPE SECRET) WITH (value=`test_id`);
                        CREATE OBJECT key2 (TYPE SECRET) WITH (value=`test_key`);
                        CREATE SECRET id2 WITH (value="test_id");
                        CREATE SECRET key2 WITH (value="test_key");
                        CREATE EXTERNAL DATA SOURCE `/Root/Anonymized_Dir/Anonymized_DataSource2` WITH (
                            SOURCE_TYPE="ObjectStorage",
                            LOCATION="localhost:42",
                            AUTH_METHOD="AWS",
                            {secret_param_name_1}="id2",
                            {secret_param_name_2}="key2",
                            AWS_REGION="test-central-2"
                        );

                        CREATE EXTERNAL TABLE `/Root/Anonymized_Dir/Anonymized_ExternalTable` (
                            Key Uint64,
                            Value String
                        ) WITH (
                            DATA_SOURCE="/Root/Anonymized_Dir/Anonymized_DataSource",
                            LOCATION="/"
                        );

                        CREATE EXTERNAL TABLE `/Root/Anonymized_Dir/Anonymized_ExternalTable2` (
                            Key Uint64,
                            Value String
                        ) WITH (
                            DATA_SOURCE="/Root/Anonymized_Dir/Anonymized_DataSource2",
                            LOCATION="/"
                        );
                    )sql",
                    "secret_param_name_1"_a = useSchemaSecrets ? "AWS_ACCESS_KEY_ID_SECRET_PATH" : "AWS_ACCESS_KEY_ID_SECRET_NAME",
                    "secret_param_name_2"_a = useSchemaSecrets ? "AWS_SECRET_ACCESS_KEY_SECRET_PATH" : "AWS_SECRET_ACCESS_KEY_SECRET_NAME"
                ),
                NQuery::TTxControl::NoTx()
            ).GetValueSync();
            UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());

            auto res2 = YdbQueryClient().ExecuteQuery(R"sql(
                UPSERT INTO `/Root/Anonymized_Dir/Anonymized_Table`
                (Key, Value, Value2)
                VALUES
                    (1, "100", "100"),
                    (100, "1", "001");
            )sql", NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(res2.IsSuccess(), res2.GetIssues().ToString());

            auto createRateLimiterResource = [&](const TString& coordinationNodePath, const TString& path) {
                auto rateLimiterRes = YdbRateLimiterClient().CreateResource(
                    coordinationNodePath,
                    path,
                    NYdb::NRateLimiter::TCreateResourceSettings()
                        .MaxUnitsPerSecond(42.0)
                ).GetValueSync();
                UNIT_ASSERT_C(rateLimiterRes.IsSuccess(), rateLimiterRes.GetIssues().ToString());
            };

            auto createKesus = [&](const TString& path) {
                auto nodeRes = YdbCoordinationClient().CreateNode(path).GetValueSync();
                UNIT_ASSERT_C(nodeRes.IsSuccess(), nodeRes.GetIssues().ToString());

                createRateLimiterResource(path, "Anonymized_Dir");
                createRateLimiterResource(path, "Anonymized_Dir/Anonymized_Resource");
                createRateLimiterResource(path, "Anonymized_Dir/Anonymized_Resource2");
            };

            createKesus("/Root/Anonymized_Dir/Anonymized_Kesus");
            createKesus("/Root/Anonymized_Dir/Anonymized_Kesus2");
        }

        // Create recursive export
        if (isFsBackup) {
            NExport::TExportToFsSettings settings;
            settings
                .BasePath(basePath)
                .SymmetricEncryption(NExport::TExportToS3Settings::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");

            auto res = YdbExportClient().ExportToFs(settings).GetValueSync();
            WaitOpSuccess(res);
        } else {
            NExport::TExportToS3Settings settings = MakeExportSettings("", "Prefix");
            settings
                .SymmetricEncryption(NExport::TExportToS3Settings::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");

            auto res = YdbExportClient().ExportToS3(settings).GetValueSync();
            WaitOpSuccess(res);
        }

        NBackup::TEncryptionKey encryptionKey("Cool random key!");
        THashSet<TString> ivs;
        THashSet<TString> allKeyNames;

        THolder<NKikimr::NWrappers::NTestHelpers::TFsMock> fsMockOwner;
        if (isFsBackup) {
            fsMockOwner = MakeHolder<NKikimr::NWrappers::NTestHelpers::TFsMock>(basePath);
            fsMockOwner->Refresh();
        }
        auto& mock = isFsBackup
            ? static_cast<NKikimr::NWrappers::NTestHelpers::TBackupMock&>(*fsMockOwner)
            : static_cast<NKikimr::NWrappers::NTestHelpers::TBackupMock&>(S3Mock());

        const TString metadataPrefix = isFsBackup ? "" : "/test_bucket/Prefix/";

        Cerr << "Export files:\n";
        for (const auto& [key, content] : mock.GetData()) {
            Cerr << key << Endl;

            if (NotEncryptedFileName(key, metadataPrefix)) {
                continue;
            }

            allKeyNames.insert(key);

            // Check that files are encrypted
            UNIT_ASSERT_C(key.EndsWith(".enc"), key);

            // Check that we can decrypt content with our key (== it is really encrypted with our key)
            TBuffer decryptedData;
            NBackup::TEncryptionIV iv;
            UNIT_ASSERT_NO_EXCEPTION_C(std::tie(decryptedData, iv) = NBackup::TEncryptedFileDeserializer::DecryptFullFile(
                encryptionKey,
                TBuffer(content.data(), content.size())
            ), key);

            // All ivs are unique
            UNIT_ASSERT_C(ivs.insert(iv.GetBinaryString()).second, key);

            // Encrypted export must not show objects real names
            UNIT_ASSERT_C(key.find("Anonymized") == TString::npos, key);
            UNIT_ASSERT_C(key.find("anonymized") == TString::npos, key); // user/group
        }

        if (isFsBackup) {
            // TODO: FS import with encryption and recursive mode is not yet fully implemented
            // Skip import tests for FS backups for now
            Cerr << "Skipping import tests for FS backup (not yet fully implemented)" << Endl;
            return;
        }

        NImport::TImportFromS3Settings importSettings = MakeImportSettings("Prefix", "/Root/Restored");
        importSettings
            .SymmetricKey("Cool random key!");

        size_t importIndex = 0;
        auto copySettings = [&]() {
            NYdb::NImport::TImportFromS3Settings settings = importSettings;
            settings.DestinationPath(TStringBuilder() << "/Root/Prefix_" << importIndex++);
            return settings;
        };

        // Check that import is initially OK
        auto res = YdbImportClient().ImportFromS3(copySettings()).GetValueSync();
        WaitOpSuccess(res);
        ForgetOp(res);

        auto checkImportFails = [&](const TString& comments) {
            auto res = YdbImportClient().ImportFromS3(copySettings()).GetValueSync();
            WaitOpStatus(res, NYdb::EStatus::CANCELLED, comments);
            ForgetOp(res);
        };

        // Check that if we remove any key, import will fail,
        // if we modify the file, import will fail,
        // if we rewrite the file with another IV, import will fail.
        for (const TString& key : allKeyNames) {
            const auto fileIt = S3Mock().GetData().find(key);
            UNIT_ASSERT_C(fileIt != S3Mock().GetData().end(), "No file: " << key);

            const TString sourceValue = fileIt->second;

            Y_DEFER {
                S3Mock().GetData()[key] = sourceValue;
            };

            // Remove one file from export.
            // In case of encrypted backup it must cause error,
            // because no one should be able not modify export files,
            // in particular, remove an export part (==file).
            S3Mock().GetData().erase(key);
            checkImportFails(TStringBuilder() << "Remove key " << key);

            // Change IV (reencrypt with different, not expected, IV)
            S3Mock().GetData()[key] = ReencryptWithDifferentIV(sourceValue, encryptionKey, NExport::TExportToS3Settings::TEncryptionAlgorithm::AES_128_GCM);
            checkImportFails(TStringBuilder() << "Change IV of " << key);
        }
    }
};

Y_UNIT_TEST_SUITE_F(CommonEncryptionRequirementsTest, TBackupEncryptionCommonRequirementsTestFixture) {
    Y_UNIT_TEST(CommonEncryptionRequirements) {
        TestCommonEncryptionRequirements(/* useSchemaSecrets */ false);
    }

    Y_UNIT_TEST(CommonEncryptionRequirementsWithSchemaSecrets) {
        TestCommonEncryptionRequirements(/* useSchemaSecrets */ true);
    }

    Y_UNIT_TEST(CommonEncryptionRequirementsFs) {
        TestCommonEncryptionRequirements(/* useSchemaSecrets */ false, /* isFsBackup */ true);
    }

    Y_UNIT_TEST(CommonEncryptionRequirementsFsWithSchemaSecrets) {
        TestCommonEncryptionRequirements(/* useSchemaSecrets */ true, /* isFsBackup */ true);
    }
}
