#include "aws.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/import/import.h>

#if !defined(_win32_)
#include <aws/core/Aws.h>
#include <aws/core/auth/AWSCredentialsProvider.h>
#include <aws/s3/S3Client.h>
#include <aws/s3/model/GetObjectRequest.h>
#include <aws/s3/model/ListObjectsV2Request.h>
#include <library/cpp/json/json_reader.h>

#include <sstream>
#endif

namespace NYdb::NConsoleClient {

const TString TCommandWithAwsCredentials::AwsCredentialsFile = "~/.aws/credentials";
const TString TCommandWithAwsCredentials::AwsDefaultProfileName = "default";

TString TCommandWithAwsCredentials::ReadIniKey(const TString& iniKey) {
    using namespace NIniConfig;

    const auto fileName = "AWS Credentials";
    const auto& profileName = AwsProfile.GetOrElse(AwsDefaultProfileName);

    try {
        if (!Config) {
            TString filePath = AwsCredentialsFile;
            const auto content = ReadFromFile(filePath, fileName);
            Config.ConstructInPlace(TConfig::ReadIni(content));
        }

        const auto& profiles = Config->Get<TDict>();
        if (!profiles.contains(profileName)) {
            throw yexception() << fileName << " file does not contain a profile '" << profileName << "'";
        }

        const auto& profile = profiles.At(profileName).Get<TDict>();
        if (!profile.contains(iniKey)) {
            throw yexception() << "Invalid profile '" << profileName << "' in " << fileName << " file";
        }

        return profile.At(iniKey).As<TString>();
    } catch (const TConfigError& ex) {
        throw yexception() << "Invalid " << fileName << " file: " << ex.what();
    }
}

#if defined(_win32_)
std::unique_ptr<IS3ClientWrapper> CreateS3ClientWrapper(const NImport::TImportFromS3Settings& settings) {
    throw yexception() << "AWS API is not supported for windows platform";
}

void InitAwsAPI() {
    throw yexception() << "AWS API is not supported for windows platform";
}

void ShutdownAwsAPI() {
    throw yexception() << "AWS API is not supported for windows platform";
}
#else
class TS3ClientWrapper : public IS3ClientWrapper {
public:
    TS3ClientWrapper(const NImport::TImportFromS3Settings& settings) 
        : Bucket(settings.Bucket_)
    {
        Aws::S3::S3ClientConfiguration config;
        config.endpointOverride = settings.Endpoint_;
        if (settings.Scheme_ == ES3Scheme::HTTP) {
            config.scheme = Aws::Http::Scheme::HTTP;
        } else if (settings.Scheme_ == ES3Scheme::HTTPS) {
            config.scheme = Aws::Http::Scheme::HTTPS;
        } else {
            throw TMisuseException() << "\"" << settings.Scheme_ << "\" scheme type is not supported";
        }
        config.useVirtualAddressing = settings.UseVirtualAddressing_;

        Client = std::make_unique<Aws::S3::S3Client>(
            Aws::Auth::AWSCredentials(settings.AccessKey_, settings.SecretKey_),
            config,
            Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::Never,
            settings.UseVirtualAddressing_);
    }

    TListS3Result ListObjectKeys(const TString& prefix, const std::optional<TString>& token) override {
        auto request = Aws::S3::Model::ListObjectsV2Request()
            .WithBucket(Bucket)
            .WithPrefix(prefix);
        if (token) {
            request.WithContinuationToken(*token);
        }
        auto response = Client->ListObjectsV2(request);
        if (!response.IsSuccess()) {
            throw TMisuseException() << "ListObjectKeys error: " << response.GetError().GetMessage();
        }
        TListS3Result result;
        for (const auto& object : response.GetResult().GetContents()) {
            result.Keys.push_back(TString(object.GetKey()));
        }
        if (response.GetResult().GetIsTruncated()) {
            result.NextToken = TString(response.GetResult().GetNextContinuationToken());
        }
        return result;
    }

    TS3BackupMetadata ReadBackupMetadata(const TString& metadataKey) override {
        const auto metadata = ReadJson(metadataKey);
        TS3BackupMetadata result;
        if (metadata.Has("object_type")) {
            const auto& type = metadata["object_type"];
            if (!type.IsString() || type.GetStringSafe() != "directory") {
                throw TMisuseException() << "Unsupported backup object type in " << metadataKey;
            }
            result.Kind = TS3BackupMetadata::EKind::Directory;
        } else if (metadata["kind"].GetString() == "SimpleExportV0") {
            result.Kind = TS3BackupMetadata::EKind::Export;
        } else {
            for (const auto& index : metadata["indexes"].GetArray()) {
                result.IndexPrefixes.insert(index["export_prefix"].GetStringSafe());
            }
        }
        return result;
    }

    TS3BackupMapping ReadBackupMapping(const TString& prefix) override {
        const TString mappingKey = prefix + "SchemaMapping/mapping.json";
        const auto mapping = ReadJson(mappingKey);
        const auto& objects = mapping["exportedObjects"];
        if (!objects.IsMap()) {
            throw TMisuseException() << "Invalid backup mapping in " << mappingKey;
        }
        TS3BackupMapping result;
        for (const auto& [path, entry] : objects.GetMapSafe()) {
            const auto& destination = entry["exportPrefix"];
            if (!destination.IsString()) {
                throw TMisuseException() << "Invalid export prefix in " << mappingKey;
            }
            // The S3 SDK drops empty segments when constructing the object URI.
            // Keep literal dots and other characters in the key unchanged.
            TString relative;
            TStringBuf remaining(destination.GetStringSafe());
            while (remaining) {
                const auto segment = remaining.NextTok('/');
                if (segment) {
                    if (relative) {
                        relative += '/';
                    }
                    relative += segment;
                }
            }
            if (path.empty() && relative == "SchemaMapping/root") {
                result.HasMappedRoot = true;
            }
            result.ExportPrefixes.insert(prefix + relative);
        }
        return result;
    }

private:
    NJson::TJsonValue ReadJson(const TString& metadataKey) {
        const auto result = Client->GetObject(Aws::S3::Model::GetObjectRequest().WithBucket(Bucket).WithKey(metadataKey));
        if (!result.IsSuccess()) {
            throw TMisuseException() << "Cannot read " << metadataKey << ": " << result.GetError().GetMessage();
        }
        std::ostringstream body;
        body << result.GetResult().GetBody().rdbuf();
        NJson::TJsonValue metadata;
        if (!NJson::ReadJsonTree(TString(body.str()), &metadata)) {
            throw TMisuseException() << "Invalid backup metadata in " << metadataKey;
        }
        return metadata;
    }

    std::unique_ptr<Aws::S3::S3Client> Client;
    const TString Bucket;
};

std::unique_ptr<IS3ClientWrapper> CreateS3ClientWrapper(const NImport::TImportFromS3Settings& settings) {
    return std::make_unique<TS3ClientWrapper>(settings);
}

void InitAwsAPI() {
    Aws::InitAPI(Aws::SDKOptions());
}

void ShutdownAwsAPI() {
    Aws::ShutdownAPI(Aws::SDKOptions());
}
#endif

}
