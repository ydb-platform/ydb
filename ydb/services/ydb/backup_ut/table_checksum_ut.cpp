#include "fs_backup_test_base.h"
#include "s3_backup_test_base.h"

#include <ydb/core/base/path.h>
#include <ydb/core/backup/common/checksum.h>
#include <ydb/core/backup/common/encryption.h>
#include <ydb/core/backup/common/metadata.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <util/stream/file.h>
#include <util/string/subst.h>

using namespace NYdb;

namespace {

template <class TBase>
class TTableChecksumFixture : public TBase {
public:
    TString Prefix = "table";
    static constexpr bool IsFs = std::is_same_v<TBase, TFsBackupTestFixture>;

    void SetUp(NUnitTest::TTestContext&) override {
        auto& flags = this->Server().GetRuntime()->GetAppData().FeatureFlags;
        flags.SetEnableFsBackups(true);
        flags.SetEnableBackupTableChecksum(true);
        flags.SetEnableChecksumTable(true);
        flags.SetEnableChecksumsExport(true);
        flags.SetEnableSnapshotsLocking(true);
        Query(
            R"(
            CREATE TABLE `/Root/Source` (
                key Uint64 NOT NULL, value Utf8, PRIMARY KEY (key)
            );
        )",
            false);
        Query(
            R"(UPSERT INTO `/Root/Source` (key, value) VALUES (1ul, "one"), (2ul, NULL), (3ul, "three");)");
    }

    void Query(const TString& sql, bool transactional = true) {
        const auto result = this->YdbQueryClient()
                                .ExecuteQuery(
                                    sql,
                                    transactional ? NQuery::TTxControl::BeginTx().CommitTx()
                                                  : NQuery::TTxControl::NoTx())
                                .GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    void Enable(bool value) {
        this->Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableBackupTableChecksum(value);
    }

    void Export(bool encrypted = false, bool compressed = false) {
        if constexpr (IsFs) {
            auto settings = this->MakeExportSettings("");
            settings.AppendItem({ .Src = "/Root/Source", .Dst = Prefix });
            if (encrypted) {
                settings.SymmetricEncryption(
                    NExport::TExportToS3Settings::TEncryptionAlgorithm::AES_128_GCM,
                    "Cool random key!");
            }
            if (compressed) {
                settings.Compression("zstd");
            }
            this->WaitOpSuccess(this->YdbExportClient().ExportToFs(settings).GetValueSync());
        } else {
            auto settings = this->MakeExportSettings("", encrypted ? "backup" : "");
            settings.AppendItem({ .Src = "/Root/Source", .Dst = Prefix });
            if (encrypted) {
                settings.SymmetricEncryption(
                    NExport::TExportToS3Settings::TEncryptionAlgorithm::AES_128_GCM,
                    "Cool random key!");
            }
            if (compressed) {
                settings.Compression("zstd");
            }
            this->WaitOpSuccess(this->YdbExportClient().ExportToS3(settings).GetValueSync());
        }
    }

    void Import(
        EStatus expected = EStatus::SUCCESS,
        bool encrypted = false,
        const TString& issue = "",
        bool skipChecksumValidation = false) {
        auto check = [&](const auto& result) {
            UNIT_ASSERT_VALUES_EQUAL(
                result.Metadata().Settings.SkipChecksumValidation_.value_or(false),
                skipChecksumValidation);
            const auto operation = this->WaitOpStatus(result, expected);
            if (issue) {
                UNIT_ASSERT(operation);
                UNIT_ASSERT_STRING_CONTAINS(operation->Status().GetIssues().ToString(), issue);
            }
        };
        if constexpr (IsFs) {
            auto settings = this->MakeImportSettings("");
            settings.SkipChecksumValidation(skipChecksumValidation);
            if (encrypted) {
                settings.AppendItem({ .Src = "", .Dst = "/Root/Restored", .SrcPathDb = "Source" });
            } else {
                settings.AppendItem({ .Src = Prefix, .Dst = "/Root/Restored" });
            }
            if (encrypted) {
                settings.SymmetricKey("Cool random key!");
            }
            check(this->YdbImportClient().ImportFromFs(settings).GetValueSync());
        } else {
            auto settings = this->MakeImportSettings(encrypted ? "backup" : "", "");
            settings.SkipChecksumValidation(skipChecksumValidation);
            if (encrypted) {
                settings.AppendItem({ .Src = "", .Dst = "/Root/Restored", .SrcPath = "Source" });
            } else {
                settings.AppendItem({ .Src = Prefix, .Dst = "/Root/Restored" });
            }
            if (encrypted) {
                settings.SymmetricKey("Cool random key!");
            }
            check(this->YdbImportClient().ImportFromS3(settings).GetValueSync());
        }
    }

    TString Read(const TString& name, bool encrypted = false) {
        const TString prefix = encrypted && !IsFs ? TString("backup/") + Prefix : Prefix;
        if constexpr (IsFs) {
            return TFileInput(
                       TStringBuilder()
                       << this->GetTempDir().Path()
                       << "/"
                       << prefix
                       << "/"
                       << name)
                .ReadAll();
        } else {
            // The S3 SDK normalizes slashes in object paths
            const TString key =
                NKikimr::CanonizePath(TStringBuilder() << "/test_bucket/" << prefix << "/" << name);
            const auto* data = this->S3Mock().GetData().FindPtr(key);
            UNIT_ASSERT_C(data, key);
            return *data;
        }
    }

    void Write(const TString& name, const TString& content, bool encrypted = false) {
        const TString prefix = encrypted && !IsFs ? TString("backup/") + Prefix : Prefix;
        if constexpr (IsFs) {
            TFileOutput out(
                TStringBuilder() << this->GetTempDir().Path() << "/" << prefix << "/" << name);
            out.Write(content);
            out.Finish();
        } else {
            this->S3Mock().GetData()[NKikimr::CanonizePath(
                TStringBuilder() << "/test_bucket/" << prefix << "/" << name)] = content;
        }
    }

    void ReplaceFile(const TString& name, const TString& content) {
        Write(name, content);
        Write(
            NKikimr::NBackup::ChecksumKey(name),
            NKikimr::NBackup::ComputeChecksum(content) + " " + name);
    }

    TString ReadPlain(const TString& name, bool encrypted = false) {
        TString content = Read(encrypted ? name + ".enc" : name, encrypted);
        if (encrypted) {
            const auto decrypted = NKikimr::NBackup::TEncryptedFileDeserializer::DecryptFullFile(
                NKikimr::NBackup::TEncryptionKey("Cool random key!"),
                TBuffer(content.data(), content.size()));
            content.assign(decrypted.first.Data(), decrypted.first.Size());
        }
        return content;
    }

    NKikimr::NBackup::TTableChecksum ReadTableChecksum(bool encrypted = false) {
        return NKikimr::NBackup::ParseTableChecksumFile(
            ReadPlain(NKikimr::NBackup::TableChecksumFileName, encrypted));
    }

    void RunRoundTrip(bool encrypted = false, bool compressed = false) {
        Export(encrypted, compressed);
        const auto metadata =
            NKikimr::NBackup::TMetadata::Deserialize(ReadPlain("metadata.json", encrypted));
        UNIT_ASSERT(!metadata.GetTableChecksum());
        UNIT_ASSERT(metadata.IsTableChecksumEnabled());
        UNIT_ASSERT_VALUES_EQUAL(ReadTableChecksum(encrypted).Count, 3);
        Import(EStatus::SUCCESS, encrypted);
        const auto result = this->YdbQueryClient()
                                .ExecuteQuery(
                                    R"(
            SELECT count(*) FROM `/Root/Restored`;
        )",
                                    NQuery::TTxControl::BeginTx().CommitTx())
                                .GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser(0).GetUint64(), 3);
    }

    void RunMismatch(bool enabled, bool encrypted = false, bool skipChecksumValidation = false) {
        Export(encrypted);
        auto data = Read(encrypted ? "data_00.csv.enc" : "data_00.csv", encrypted);
        TMaybe<NKikimr::NBackup::TEncryptionIV> iv;
        if (encrypted) {
            auto decrypted = NKikimr::NBackup::TEncryptedFileDeserializer::DecryptFullFile(
                NKikimr::NBackup::TEncryptionKey("Cool random key!"),
                TBuffer(data.data(), data.size()));
            data.assign(decrypted.first.Data(), decrypted.first.Size());
            iv = std::move(decrypted.second);
        }
        UNIT_ASSERT(data.Contains("one"));
        SubstGlobal(data, "one", "changed");
        if (encrypted) {
            // Deliberately corrupt the encrypted fixture while keeping file-level checks valid
            const auto changed = NKikimr::NBackup::TEncryptedFileSerializer::EncryptFullFile(
                "AES-128-GCM", NKikimr::NBackup::TEncryptionKey("Cool random key!"), std::move(*iv),
                data);
            Write("data_00.csv.enc", TString(changed.Data(), changed.Size()), true);
            Write(
                NKikimr::NBackup::ChecksumKey("data_00.csv"),
                NKikimr::NBackup::ComputeChecksum(data) + " data_00.csv", true);
        } else {
            ReplaceFile("data_00.csv", data);
        }
        Enable(enabled);
        const bool validate = enabled && !skipChecksumValidation;
        Import(
            validate ? EStatus::CANCELLED : EStatus::SUCCESS, encrypted,
            validate ? "table checksum mismatch" : "", skipChecksumValidation);
        if (skipChecksumValidation) {
            UNIT_ASSERT(Calculate("/Root/Restored") != Calculate("/Root/Source"));
        }
    }

    void MetadataVersion(bool enabled, bool skipChecksumValidation = false) {
        Export();
        const TString file = NKikimr::NBackup::TableChecksumFileName;
        NJson::TJsonValue metadata;
        UNIT_ASSERT(NJson::ReadJsonTree(Read(file), &metadata));
        metadata["version"] = 999;
        ReplaceFile(file, NJson::WriteJson(&metadata, false));
        Enable(enabled);
        const bool validate = enabled && !skipChecksumValidation;
        Import(
            validate ? EStatus::CANCELLED : EStatus::SUCCESS, false,
            validate ? "unsupported table checksum version 999" : "", skipChecksumValidation);
        if (validate) {
            this->ValidateDoesNotHaveYdbTables({ "/Root/Restored" });
        } else {
            UNIT_ASSERT(Calculate("/Root/Restored") == Calculate("/Root/Source"));
        }
    }

    void RunChecksumError(bool enabled, bool skipChecksumValidation = false) {
        Export();
        const TString file = NKikimr::NBackup::TableChecksumFileName;
        NJson::TJsonValue metadata(NJson::JSON_MAP);
        metadata["version"] = 1;
        metadata["error"]["code"] = "SOURCE_SCHEMA_CHANGED";
        metadata["error"]["message"] = "Source schema changed during export";
        ReplaceFile(file, NJson::WriteJson(&metadata, false));
        Enable(enabled);
        const bool validate = enabled && !skipChecksumValidation;
        Import(
            validate ? EStatus::CANCELLED : EStatus::SUCCESS, false,
            validate ? "exported checksum unavailable: SOURCE_SCHEMA_CHANGED" : "",
            skipChecksumValidation);
        if (validate) {
            this->ValidateDoesNotHaveYdbTables({ "/Root/Restored" });
        } else {
            UNIT_ASSERT(Calculate("/Root/Restored") == Calculate("/Root/Source"));
        }
    }

    void RunMalformedChecksum(bool skipChecksumValidation) {
        Export();
        const TString file = NKikimr::NBackup::TableChecksumFileName;
        NJson::TJsonValue metadata;
        UNIT_ASSERT(NJson::ReadJsonTree(Read(file), &metadata));
        metadata["count"] = "invalid";
        ReplaceFile(file, NJson::WriteJson(&metadata, false));
        Import(
            skipChecksumValidation ? EStatus::SUCCESS : EStatus::CANCELLED, false,
            skipChecksumValidation ? "" : "invalid table_checksum.count", skipChecksumValidation);
        if (skipChecksumValidation) {
            UNIT_ASSERT(Calculate("/Root/Restored") == Calculate("/Root/Source"));
        }
    }

    void RunMalformedChecksumMarker(bool skipChecksumValidation) {
        Export();
        NJson::TJsonValue metadata;
        UNIT_ASSERT(NJson::ReadJsonTree(Read("metadata.json"), &metadata));
        metadata["table_checksum_enabled"] = "invalid";
        ReplaceFile("metadata.json", NJson::WriteJson(&metadata, false));
        Import(
            skipChecksumValidation ? EStatus::SUCCESS : EStatus::CANCELLED, false,
            skipChecksumValidation ? "" : "table_checksum_enabled must be a boolean",
            skipChecksumValidation);
    }

    void RunLegacy() {
        Export();
        const auto oldChecksum = ReadTableChecksum();
        Query("UPSERT INTO `/Root/Source` (key, value) VALUES (10ul, 'new row');");
        Enable(false);
        Export();
        UNIT_ASSERT(!NKikimr::NBackup::TMetadata::Deserialize(Read("metadata.json"))
                         .IsTableChecksumEnabled());
        UNIT_ASSERT(ReadTableChecksum() == oldChecksum);
        Enable(true);
        Import();
        UNIT_ASSERT(Calculate("/Root/Restored") == Calculate("/Root/Source"));
    }

    NKikimr::NBackup::TTableChecksum Calculate(const TString& path) {
        const auto result = this->YdbQueryClient()
                                .ExecuteQuery(
                                    TStringBuilder() << "CHECKSUM TABLE `" << path << "`;",
                                    NQuery::TTxControl::BeginTx().CommitTx())
                                .GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("version").GetUint32(), 1);
        return {
            .Count = parser.ColumnParser("count").GetUint64(),
            .Hash = TString(parser.ColumnParser("hash").GetString()),
            .Algorithm = TString(parser.ColumnParser("algorithm").GetUtf8()),
        };
    }

    void RunPartitionIndependence() {
        Query(
            R"(
            CREATE TABLE `/Root/Other` (
                key Uint64 NOT NULL, value Utf8, PRIMARY KEY (key)
            ) WITH (PARTITION_AT_KEYS = (2ul, 3ul, 4ul));
        )",
            false);
        Query(
            R"(UPSERT INTO `/Root/Other` (key, value) VALUES (3ul, "three"), (1ul, "one"), (2ul, NULL);)");
        UNIT_ASSERT(Calculate("/Root/Source") == Calculate("/Root/Other"));
        const auto original = Calculate("/Root/Other");
        Query(R"(UPSERT INTO `/Root/Other` (key, value) VALUES (2ul, "");)");
        UNIT_ASSERT(original != Calculate("/Root/Other"));
    }

    void RunChangefeeds(bool enabled) {
        auto& runtime = *this->Server().GetRuntime();
        for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
            runtime.GetAppData(node).FeatureFlags.SetEnableChangefeedsExport(enabled);
            runtime.GetAppData(node).FeatureFlags.SetEnableChangefeedsImport(true);
        }
        Query(
            R"(
            ALTER TABLE `/Root/Source` ADD CHANGEFEED `stream` WITH (
                FORMAT = 'JSON', MODE = 'UPDATES'
            );
        )",
            false);
        Export();
        const auto metadata = NKikimr::NBackup::TMetadata::Deserialize(Read("metadata.json"));
        UNIT_ASSERT_VALUES_EQUAL(ReadTableChecksum().Count, 3);
        UNIT_ASSERT(metadata.GetChangefeeds());
        UNIT_ASSERT_VALUES_EQUAL(metadata.GetChangefeeds()->size(), enabled ? 1 : 0);
        if (enabled) {
            UNIT_ASSERT_VALUES_EQUAL(metadata.GetChangefeeds()->front().Name, "stream");
            UNIT_ASSERT(!Read("stream/changefeed_description.pb").empty());
        }
        Import();
    }

    void RunEmpty() {
        Query("DELETE FROM `/Root/Source`;");
        Export();
        const auto checksum = ReadTableChecksum();
        UNIT_ASSERT_VALUES_EQUAL(checksum.Count, 0);
        UNIT_ASSERT_VALUES_EQUAL(checksum.Hash.find_first_not_of('0'), TString::npos);
        Import();
    }
};

} // namespace

Y_UNIT_TEST_SUITE_F(TableChecksumsS3, TTableChecksumFixture<TS3BackupTestFixture>) {
    Y_UNIT_TEST(MalformedChecksumMarker) {
        RunMalformedChecksumMarker(false);
    }
    Y_UNIT_TEST(SkipMalformedChecksumMarker) {
        RunMalformedChecksumMarker(true);
    }
    Y_UNIT_TEST(MissingTableChecksumFile) {
        Export();
        const TString key = TStringBuilder()
            << "/test_bucket/"
            << Prefix
            << '/'
            << NKikimr::NBackup::TableChecksumFileName;
        UNIT_ASSERT_VALUES_EQUAL(S3Mock().GetData().erase(key), 1);
        Import(EStatus::CANCELLED, false, "missing table checksum file");
    }

    Y_UNIT_TEST(ExportedChecksumError) {
        RunChecksumError(true);
    }
    Y_UNIT_TEST(DisabledIgnoresExportedChecksumError) {
        RunChecksumError(false);
    }
    Y_UNIT_TEST(SkipValidationIgnoresExportedChecksumError) {
        RunChecksumError(true, true);
    }
    Y_UNIT_TEST(RoundTrip) {
        RunRoundTrip();
    }
    Y_UNIT_TEST(TrailingSlashPrefix) {
        Prefix = "table/";
        RunRoundTrip();
    }
    Y_UNIT_TEST(Empty) {
        RunEmpty();
    }
    Y_UNIT_TEST(PartitionIndependence) {
        RunPartitionIndependence();
    }
    Y_UNIT_TEST(Encrypted) {
        RunRoundTrip(true);
    }
    Y_UNIT_TEST(EncryptedMismatch) {
        RunMismatch(true, true);
    }
    Y_UNIT_TEST(Compressed) {
        RunRoundTrip(false, true);
    }
    Y_UNIT_TEST(Mismatch) {
        RunMismatch(true);
    }
    Y_UNIT_TEST(DisabledIgnoresMismatch) {
        RunMismatch(false);
    }
    Y_UNIT_TEST(SkipChecksumValidationIgnoresMismatch) {
        RunMismatch(true, false, true);
    }
    Y_UNIT_TEST(SkipChecksumValidationIgnoresUnknownVersion) {
        MetadataVersion(true, true);
    }
    Y_UNIT_TEST(SkipChecksumValidationIgnoresMalformedChecksum) {
        RunMalformedChecksum(true);
    }
    Y_UNIT_TEST(MalformedChecksum) {
        RunMalformedChecksum(false);
    }
    Y_UNIT_TEST(UnknownVersion) {
        MetadataVersion(true);
    }
    Y_UNIT_TEST(DisabledIgnoresVersion) {
        MetadataVersion(false);
    }
    Y_UNIT_TEST(Legacy) {
        RunLegacy();
    }
    Y_UNIT_TEST(ChangefeedsEnabled) {
        RunChangefeeds(true);
    }
    Y_UNIT_TEST(ChangefeedsDisabled) {
        RunChangefeeds(false);
    }
}

Y_UNIT_TEST_SUITE_F(TableChecksumsFs, TTableChecksumFixture<TFsBackupTestFixture>) {
    Y_UNIT_TEST(ExportedChecksumError) {
        RunChecksumError(true);
    }
    Y_UNIT_TEST(DisabledIgnoresExportedChecksumError) {
        RunChecksumError(false);
    }
    Y_UNIT_TEST(SkipValidationIgnoresExportedChecksumError) {
        RunChecksumError(true, true);
    }
    Y_UNIT_TEST(RoundTrip) {
        RunRoundTrip();
    }
    Y_UNIT_TEST(TrailingSlashPrefix) {
        Prefix = "table/";
        RunRoundTrip();
    }
    Y_UNIT_TEST(Empty) {
        RunEmpty();
    }
    Y_UNIT_TEST(PartitionIndependence) {
        RunPartitionIndependence();
    }
    Y_UNIT_TEST(Encrypted) {
        RunRoundTrip(true);
    }
    Y_UNIT_TEST(EncryptedMismatch) {
        RunMismatch(true, true);
    }
    Y_UNIT_TEST(Compressed) {
        RunRoundTrip(false, true);
    }
    Y_UNIT_TEST(Mismatch) {
        RunMismatch(true);
    }
    Y_UNIT_TEST(DisabledIgnoresMismatch) {
        RunMismatch(false);
    }
    Y_UNIT_TEST(SkipChecksumValidationIgnoresMismatch) {
        RunMismatch(true, false, true);
    }
    Y_UNIT_TEST(SkipChecksumValidationIgnoresUnknownVersion) {
        MetadataVersion(true, true);
    }
    Y_UNIT_TEST(SkipChecksumValidationIgnoresMalformedChecksum) {
        RunMalformedChecksum(true);
    }
    Y_UNIT_TEST(MalformedChecksum) {
        RunMalformedChecksum(false);
    }
    Y_UNIT_TEST(UnknownVersion) {
        MetadataVersion(true);
    }
    Y_UNIT_TEST(DisabledIgnoresVersion) {
        MetadataVersion(false);
    }
    Y_UNIT_TEST(Legacy) {
        RunLegacy();
    }
    Y_UNIT_TEST(ChangefeedsEnabled) {
        RunChangefeeds(true);
    }
    Y_UNIT_TEST(ChangefeedsDisabled) {
        RunChangefeeds(false);
    }
}
