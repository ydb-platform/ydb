#pragma once

#include <ydb/core/backup/common/checksum.h>
#include <ydb/core/backup/common/encryption.h>
#include <ydb/core/wrappers/ut_helpers/s3_mock.h>
#include <ydb/public/api/protos/ydb_import.pb.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>

#include <util/folder/tempdir.h>
#include <util/stream/file.h>
#include <util/string/builder.h>

#include <functional>
#include <utility>

namespace NSchemeShardUT_Private {

class TBackupStorage {
    using TS3Mock = NKikimr::NWrappers::NTestHelpers::TS3Mock;
public:
    explicit TBackupStorage(bool isFs, const TString& algorithm = "AES-128-GCM")
        : IsFs(isFs)
        , Algorithm(algorithm)
        , Key(algorithm == "AES-128-GCM" ? "0123456789012345" : "Very very secret export key!!!!!")
        , Port(Ports.GetPort())
        , S3({}, TS3Mock::TSettings(Port))
    {
        if (!IsFs) {
            UNIT_ASSERT(S3.Start());
        }
    }

    TString ExportRequest(const TVector<std::pair<TString, TString>>& items, bool includeIndexData = true,
            const TString& compression = {}) const {
        TStringBuilder request;
        request << (IsFs ? "ExportToFsSettings {" : R"(ExportToS3Settings { destination_prefix: "export" )")
            << Settings() << " include_index_data: " << (includeIndexData ? "true" : "false");
        if (compression) {
            request << " compression: \"" << compression << "\"";
        }
        for (const auto& [source, destination] : items) {
            request << " items { source_path: \"" << source << "\" "
                << (IsFs ? "destination_path" : "destination_prefix") << ": \"" << destination << "\" }";
        }
        request << " }";
        return request;
    }

    TString ImportRequest(Ydb::Import::ImportFromS3Settings::IndexPopulationMode mode,
            const TVector<TString>& destinations) const {
        TStringBuilder request;
        request << (IsFs ? "ImportFromFsSettings {" : R"(ImportFromS3Settings { source_prefix: "export" )")
            << Settings() << " index_population_mode: " << Ydb::Import::ImportFromS3Settings::IndexPopulationMode_Name(mode);
        for (const auto& destination : destinations) {
            request << " items { " << (IsFs ? "source_path" : "source_prefix")
                << R"(: "backup" destination_path: ")" << destination << "\" }";
        }
        request << " }";
        return request;
    }

    TString Read(const TString& path) {
        if (IsFs) {
            return TFileInput(Dir.Name() + "/" + path).ReadAll();
        }
        const auto* content = S3.GetData().FindPtr("/export/" + path);
        UNIT_ASSERT_C(content, path);
        return *content;
    }

    void Write(const TString& path, const TString& content) {
        if (IsFs) {
            TFileOutput output(Dir.Name() + "/" + path);
            output.Write(content);
            output.Finish();
        } else {
            S3.GetData()["/export/" + path] = content;
        }
    }

    std::pair<TString, NKikimr::NBackup::TEncryptionIV> ReadEncrypted(const TString& path) {
        const TString content = Read(path);
        auto [plain, iv] = NKikimr::NBackup::TEncryptedFileDeserializer::DecryptFullFile(
            NKikimr::NBackup::TEncryptionKey(Key), TBuffer(content.data(), content.size()));
        return {TString(plain.Data(), plain.Size()), iv};
    }

    TString ReadBackupFile(const TString& path) {
        return Algorithm ? ReadEncrypted(path + ".enc").first : Read(path);
    }

    void WriteEncrypted(const TString& path, const TString& plain, const NKikimr::NBackup::TEncryptionIV& iv) {
        const auto ciphertext = NKikimr::NBackup::TEncryptedFileSerializer::EncryptFullFile(
            Algorithm, NKikimr::NBackup::TEncryptionKey(Key), iv, plain);
        Write(path, TString(ciphertext.Data(), ciphertext.Size()));
        Write(NKikimr::NBackup::ChecksumKey(path), NKikimr::NBackup::ComputeChecksum(plain));
    }

    void EditTableMetadata(const std::function<void(NJson::TJsonValue&)>& edit) {
        const TString path = Algorithm ? "backup/metadata.json.enc" : "backup/metadata.json";
        const auto [plain, iv] = Algorithm ? ReadEncrypted(path) : std::make_pair(Read(path), NKikimr::NBackup::TEncryptionIV{});
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(plain, &json));
        edit(json);
        const TString content = NJson::WriteJson(json, false);
        if (Algorithm) {
            WriteEncrypted(path, content, iv);
        } else {
            Write(path, content);
            Write(NKikimr::NBackup::ChecksumKey(path), NKikimr::NBackup::ComputeChecksum(content));
        }
    }

    void RemoveIndexListFromPlaintextMetadata() {
        EditTableMetadata([](NJson::TJsonValue& json) { json.EraseValue("indexes"); });
    }

private:
    TString Settings() const {
        TStringBuilder settings;
        if (IsFs) {
            settings << "base_path: \"" << Dir.Name() << "\"";
        } else {
            settings << "endpoint: \"localhost:" << Port << "\" scheme: HTTP";
        }
        if (Algorithm) {
            settings << " encryption_settings { encryption_algorithm: \"" << Algorithm
                << "\" symmetric_key { key: \"" << Key << "\" } }";
        }
        return settings;
    }

    const bool IsFs;
    const TString Algorithm;
    const TString Key;
    TTempDir Dir;
    TPortManager Ports;
    const ui16 Port;
    TS3Mock S3;
};

} // namespace NSchemeShardUT_Private
