#include "ydb_service_import.h"

#include "ydb_common.h"

#include <ydb/public/lib/ydb_cli/common/exclude_item.h>
#include <ydb/public/lib/ydb_cli/common/scheme_path_completer.h>
#include <library/cpp/getopt/small/completer.h>
#include <ydb/public/lib/ydb_cli/common/interactive.h>
#include <ydb/public/lib/ydb_cli/common/normalize_path.h>
#include <ydb/public/lib/ydb_cli/common/pretty_table.h>
#include <ydb/public/lib/ydb_cli/common/print_operation.h>
#include <ydb/public/lib/ydb_cli/common/print_utils.h>
#include <ydb/public/lib/ydb_cli/common/colors.h>
#include <ydb/public/lib/ydb_cli/dump/files/files.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status/status.h>
#include <ydb/library/backup/util.h>
#include <ydb/library/naming_conventions/index_table_names.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/map.h>
#include <util/generic/serialized_enum.h>
#include <util/string/builder.h>
#include <util/string/join.h>
#include <util/stream/format.h> // for SF_BYTES
#include <util/string/hex.h>

#if defined(_win32_)
#include <io.h>
#elif defined(_unix_)
#include <unistd.h>
#endif

namespace NYdb::NConsoleClient {

TCommandImport::TCommandImport()
    : TClientCommandTree("import", {}, "Import service operations")
{
    AddCommand(std::make_unique<TCommandImportFromS3>());
    AddCommand(std::make_unique<TCommandImportFromFile>());
    AddCommand(std::make_unique<TCommandImportFromNfs>());
}

TCommandImportBase::TCommandImportBase(const TString& name, const TString& description)
    : TYdbOperationCommand(name, {}, description)
{
    TItem::DefineFields({
        {"Source", {{"source", "src", "s"}, "Source path", true}},
        {"Destination", {{"destination", "dst", "d"}, "Destination database path for the imported object", true}},
    });
}

void TCommandImportBase::Config(TConfig& config) {
    TYdbOperationCommand::Config(config);
    auto colors = NConsoleClient::AutoColors(Cout);

    config.Opts->AddLongOption("destination-path", "Destination folder in database for the objects being imported")
        .RequiredArgument("PATH").StoreResult(&CommonDestinationPath);

    config.Opts->AddLongOption("include", "Schema objects to be included in the import. Directories are traversed recursively. The option can be used multiple times")
        .RequiredArgument("PATH").AppendTo(&IncludePaths);

    config.Opts->AddLongOption("exclude", "Pattern (PCRE) for paths excluded from import operation")
        .RequiredArgument("STRING").Handler([this](const TString& arg) {
            ExclusionPatterns.emplace_back(TRegExMatch(arg));
        });

    config.Opts->AddLongOption("description", "Textual description of import operation")
        .RequiredArgument("STRING").StoreResult(&Description);

    config.Opts->AddLongOption("retries", "Number of retries")
        .RequiredArgument("NUM").StoreResult(&NumberOfRetries).DefaultValue(NumberOfRetries);

    {
        TStringBuilder help;
        help << "Index population mode. Supported values: ";
        bool first = true;
        for (auto mode : GetEnumAllValues<NImport::EIndexPopulationMode>()) {
            if (mode == NImport::EIndexPopulationMode::Unknown) {
                continue;
            }

            if (!first && config.HelpCommandVerbosityLevel < 2) {
                help << ", ";
            }

            if (config.HelpCommandVerbosityLevel >= 2) {
                help << Endl;
                switch (mode) {
                case NImport::EIndexPopulationMode::Build:
                    help << "    - " << colors.BoldColor() << mode << colors.OldColor() << ": build index";
                    break;
                case NImport::EIndexPopulationMode::Import:
                    help << "    - " << colors.BoldColor() << mode << colors.OldColor() << ": import index data";
                    break;
                case NImport::EIndexPopulationMode::Auto:
                    help << "    - " << colors.BoldColor() << mode << colors.OldColor() << ": try to import index data, build otherwise";
                    break;
                case NImport::EIndexPopulationMode::Unknown:
                    break;
                }
            } else {
                help << colors.BoldColor() << mode << colors.OldColor();
            }

            first = false;
        }
        TVector<NLastGetopt::NComp::TChoice> modeChoices;
        for (auto mode : GetEnumAllValues<NImport::EIndexPopulationMode>()) {
            if (mode == NImport::EIndexPopulationMode::Unknown) {
                continue;
            }
            modeChoices.emplace_back(ToString(mode));
        }
        config.Opts->AddLongOption("index-population-mode", help)
            .RequiredArgument("STRING").StoreResult(&IndexPopulationMode).DefaultValue(IndexPopulationMode)
            .Completer(NLastGetopt::NComp::Choice(std::move(modeChoices)));
    }

    config.Opts->AddLongOption("no-acl", "Prevent importing of ACL and owner")
        .RequiredArgument("BOOL").StoreTrue(&NoACL).DefaultValue("false");

    config.Opts->AddLongOption("skip-checksum-validation", "Skip checksum validation during import")
        .RequiredArgument("BOOL").StoreTrue(&SkipChecksumValidation).DefaultValue("false");

    config.Opts->AddLongOption("encryption-key-file", "File path that contains encryption key or env that contains hex encoded key value")
        .Env("YDB_ENCRYPTION_KEY_FILE", true, "encryption key file")
        .Env("YDB_ENCRYPTION_KEY", false)
        .FileName("encryption key file").RequiredArgument("PATH")
        .StoreFilePath(&EncryptionKeyFile)
        .StoreResult(&EncryptionKey);

    AddDeprecatedJsonOption(config);
    AddOutputFormats(config, { EDataFormat::Pretty, EDataFormat::ProtoJsonBase64 });
    config.Opts->MutuallyExclusive("json", "format");
}

void TCommandImportBase::Parse(TConfig& config) {
    TClientCommand::Parse(config);
    ParseOutputFormats();

    Items = TItem::Parse(config, "item");
    if (Items.empty() && !CommonSourcePrefix) {
        throw TMisuseException() << "No source prefix was provided";
    }

    if (!Items.empty() && !IncludePaths.empty()) {
        throw TMisuseException() << "Both --item and --include parameters are not supported together";
    }

    if (!Items.empty() && ListObjectsInExistingExport) {
        throw TMisuseException() << "Cannot use --item parameter with --list";
    }

    if (!Items.empty() && (!EncryptionKey.empty() || !EncryptionKeyFile.empty())) {
        throw TMisuseException() << "Cannot use --item parameter with encrypted exports";
    }
}

void TCommandImportBase::ExtractParams(TConfig& config) {
    TClientCommand::ExtractParams(config);
    for (auto& item : Items) {
        if (item.Destination) {
            if (CommonDestinationPath && item.Destination[0] != '/'
                && (config.Database.empty() || config.Database.StartsWith('/'))) {
                item.Destination = CommonDestinationPath + "/" + item.Destination;
            }
            NConsoleClient::AdjustPath(item.Destination, config);
        }
    }
}

template <typename TSettings>
void TCommandImportBase::FillCommonImportSettings(TSettings& settings) {
    if (Description) {
        settings.Description(Description);
    }

    settings.NumberOfRetries(NumberOfRetries);
    settings.IndexPopulationMode(IndexPopulationMode);
    settings.NoACL(NoACL);
    settings.SkipChecksumValidation(SkipChecksumValidation);

    const bool encryption = !EncryptionKey.empty();
    if (encryption) {
        settings.SymmetricKey(EncryptionKey);
    }

    if (CommonDestinationPath) {
        settings.DestinationPath(CommonDestinationPath);
    }
}

bool IsSupportedObject(TStringBuf fileName) {
    return fileName == NDump::NFiles::TableScheme().FileName
        || fileName == NDump::NFiles::CreateView().FileName
        || fileName == NDump::NFiles::CreateTopic().FileName
        || fileName == NDump::NFiles::CreateCoordinationNode().FileName
        || fileName == NDump::NFiles::CreateAsyncReplication().FileName
        || fileName == NDump::NFiles::CreateTransfer().FileName
        || fileName == NDump::NFiles::CreateExternalDataSource().FileName
        || fileName == NDump::NFiles::CreateExternalTable().FileName
        || fileName == NDump::NFiles::SystemView().FileName;
}

template <typename TSettings>
void TCommandImportBase::FillItems(TSettings& settings) const {
    if (!Items.empty()) {
        FillItemsFromItemParam(settings);
    } else {
        FillItemsFromIncludeParam(settings);
    }

    const bool hadItemsSpecified = !Items.empty() || !IncludePaths.empty(); // Two ways of setting items explicitly
    ExcludeItems(settings, ExclusionPatterns, /* relativeRoot */ "");

    if (hadItemsSpecified && settings.Item_.empty()) {
        throw TMisuseException() << "No objects to import: the list of objects is empty after applying all filters";
    }
}

template <typename TSettings>
void TCommandImportBase::ApplyItems(TSettings& settings) const {
    for (const auto& item : Items) {
        settings.AppendItem({item.Source, item.Destination});
    }
}

template <>
void TCommandImportBase::FillItemsFromItemParam(NImport::TImportFromFsSettings& settings) const {
    ApplyItems(settings);
}

template <>
void TCommandImportBase::FillItemsFromItemParam(NImport::TImportFromS3Settings& settings) const {
#if defined(_win32_)
    Cerr << "On Windows, --item imports only the specified object. To include a directory's contents "
        << "from a backup with a schema mapping, use --source-prefix and --include." << Endl;
    ApplyItems(settings);
#else
    InitAwsAPI();
    try {
        auto s3Client = CreateS3ClientWrapper(settings);
        for (auto item : Items) {
            std::optional<TString> token;
            // The import RPC uses "/" for the bucket root. S3 lists that
            // prefix as the empty string and stores metadata.json without a slash.
            if (item.Source == "/") {
                item.Source.clear();
            }
            if (!item.Source.empty() && item.Source.back() != '/') {
                item.Source += "/";
            }
            if (item.Destination.StartsWith('/') && item.Destination.EndsWith("/.")) {
                item.Destination.pop_back();
            }
            if (item.Destination.empty() || item.Destination.back() != '/') {
                item.Destination += "/";
            }

            // --item addresses a physical S3 prefix, including backups without
            // SchemaMapping. Collect all pages before classifying metadata-only
            // prefixes so a later scheme.pb never yields a duplicate object.
            enum class EObjectKind { Unknown, Directory, Export, Leaf };
            struct TMarkers {
                EObjectKind Kind = EObjectKind::Unknown;
                TString MappedSource;
                std::unique_ptr<TS3BackupMetadata> Contents;
                bool Metadata = false;
                bool Scheme = false;
                bool Table = false;
            };
            TMap<TString, TMarkers> objects;
            TMap<TString, TString> mappedRoots;
            do {
                auto listResult = s3Client->ListObjectKeys(item.Source, token);
                token = listResult.NextToken;
                for (TStringBuf key : listResult.Keys) {
                    const TStringBuf fileName = key.RNextTok('/');
                    if (fileName == "mapping.json" && (key == "SchemaMapping" || key.EndsWith("/SchemaMapping"))) {
                        // Each nested backup has a distinct selected root.
                        const TString rootKey = TString(key) + "/root";
                        key.RNextTok('/');
                        mappedRoots.emplace(TString(key), rootKey);
                    } else if (IsSupportedObject(fileName)) {
                        auto& marker = objects[TString(key)];
                        marker.Scheme = true;
                        marker.Table = marker.Table || fileName == NDump::NFiles::TableScheme().FileName;
                    } else if (fileName == "metadata.json") {
                        objects[TString(key)].Metadata = true;
                    }
                }
            } while (token);

            const auto keyPrefix = [](const TString& key) {
                return key ? key + "/" : TString{};
            };
            using EMetadata = TS3BackupMetadata::EKind;
            const auto readMetadata = [&](const TString& key, TMarkers& marker) {
                if (!marker.Contents) {
                    marker.Contents = std::make_unique<TS3BackupMetadata>(
                        s3Client->ReadBackupMetadata(keyPrefix(key) + "metadata.json"));
                }
                return marker.Contents->Kind;
            };
            THashMap<TString, TS3BackupMapping> mappings;
            const auto mappingFor = [&](const TString& root) -> const TS3BackupMapping& {
                auto [it, inserted] = mappings.try_emplace(root);
                if (inserted) {
                    // A standalone export can overwrite the backup header
                    // without deleting the former mapping or its root files.
                    auto* header = objects.FindPtr(root);
                    if (!header || !header->Metadata || readMetadata(root, *header) == EMetadata::Export) {
                        it->second = s3Client->ReadBackupMapping(keyPrefix(root));
                    }
                }
                return it->second;
            };
            // A physical prefix can contain multiple backups. An explicit
            // entry in any enclosing mapping takes precedence over an omission
            // in a nested mapping, regardless of the object's name.
            enum class EMappingMatch { Object, AncestorOnly, Unknown };
            const auto matchMapping = [&](const TString& key, TStringBuf ancestor) {
                EMappingMatch match = EMappingMatch::Unknown;
                TStringBuf current(key);
                while (current) {
                    current.RNextTok('/');
                    const TString root(current);
                    if (!mappedRoots.contains(root)) {
                        continue;
                    }
                    const auto& mapping = mappingFor(root);
                    if (mapping.ExportPrefixes.contains(key)) {
                        return EMappingMatch::Object;
                    }
                    if (mapping.ExportPrefixes.contains(TString(ancestor)) || (root == ancestor && !mapping.ExportPrefixes.empty())) {
                        match = EMappingMatch::AncestorOnly;
                    }
                }
                return match;
            };
            const auto hasSelectedChildren = [&](const TString& key, const TString& ignore = {}, bool skipDirect = false) {
                const TString prefix = keyPrefix(key);
                auto child = prefix ? objects.lower_bound(prefix) : objects.upper_bound(key);
                for (; child != objects.end() && child->first.StartsWith(prefix); ++child) {
                    if (skipDirect && child->first.find('/', prefix.size()) == TString::npos) {
                        continue;
                    }
                    if (child->first != ignore && !IsExcluded(child->first.c_str(), ExclusionPatterns)) {
                        return true;
                    }
                }
                return false;
            };
            // The mapping file can outlive the export. An ordinary directory
            // named SchemaMapping owns its children, including a literal root.
            for (auto it = mappedRoots.begin(); it != mappedRoots.end();) {
                const TString folder(TStringBuf(it->second).RBefore('/'));
                auto* marker = objects.FindPtr(folder);
                if (marker && marker->Metadata
                    && (!IsExcluded(folder.c_str(), ExclusionPatterns) || hasSelectedChildren(folder))
                    && readMetadata(folder, *marker) == EMetadata::Directory) {
                    it = mappedRoots.erase(it);
                } else {
                    ++it;
                }
            }

            // Resolve mapped directory roots before walking their children.
            // A backup header (and possibly a stale scheme.pb) occupies the
            // logical prefix, while its directory object lives at SchemaMapping/root.
            for (const auto& [root, source] : mappedRoots) {
                auto* marker = objects.FindPtr(source);
                if (!marker || !marker->Metadata) {
                    continue;
                }
                // Do not fetch excluded metadata unless it is needed to classify
                // a stale scheme or independent objects under this prefix.
                const bool excluded = IsExcluded(source.c_str(), ExclusionPatterns);
                const auto* header = objects.FindPtr(root);
                if (excluded && (!header || !header->Scheme) && !hasSelectedChildren(root, source)) {
                    objects.erase(source);
                    continue;
                }
                // Legacy exports can use SchemaMapping/root for an ordinary table.
                if (readMetadata(source, *marker) != EMetadata::Directory) {
                    continue;
                }
                if (mappingFor(root).HasMappedRoot) {
                    objects[root].MappedSource = source;
                } else if (matchMapping(source, root) == EMappingMatch::Object) {
                    // An outer backup can use day/SchemaMapping/root as a
                    // normal object even if day/ contains its own mapping.
                    marker->Kind = EObjectKind::Directory;
                    continue;
                }
                objects.erase(source);
            }

            // The sorted map puts each prefix before its descendants, so
            // parent and grandparent classifications are already available.
            for (auto& [key, marker] : objects) {
                // A physical prefix can also contain independent exports.
                // Only a table can own <index>/<implementation> objects.
                TStringBuf parent(key);
                const auto name = parent.RNextTok('/');
                TStringBuf grandparent(parent);
                grandparent.RNextTok('/');
                const auto* ancestor = parent ? objects.FindPtr(TString(grandparent)) : nullptr;
                const bool underTable = ancestor && ancestor->Table && ancestor->Kind == EObjectKind::Leaf;
                const auto* owner = key ? objects.FindPtr(TString(parent)) : nullptr;
                const bool nestedDirectory = underTable && owner && owner->Kind == EObjectKind::Directory;
                const auto& source = marker.MappedSource ? marker.MappedSource : key;
                const bool excluded = IsExcluded(key.c_str(), ExclusionPatterns)
                    || (marker.MappedSource && IsExcluded(source.c_str(), ExclusionPatterns));
                // A stale scheme.pb may survive when a directory replaces a table.
                // Match SchemeShard's metadata-first decision before pruning children.
                // Ordinary leaf tables require no additional S3 reads.
                // An excluded prefix only affects index classification if it
                // can own a scheme or sits between a leaf and a possible index.
                const bool belowTable = owner && owner->Table && owner->Kind == EObjectKind::Leaf;
                const bool indexName = marker.Table && NKikimr::NTableIndex::IsPersistentImplTable(name);
                const bool possibleIndex = indexName && ancestor && ancestor->Table
                    && (ancestor->Kind == EObjectKind::Directory || ancestor->Kind == EObjectKind::Export || nestedDirectory)
                    && (!excluded || hasSelectedChildren(key));
                const bool classify = (!excluded && (!marker.Scheme || possibleIndex || underTable || mappedRoots.contains(key)))
                    || (marker.Metadata && (marker.Table || belowTable)
                        && hasSelectedChildren(key, {}, /* skipDirect */ excluded && !belowTable));
                const bool directory = marker.Kind == EObjectKind::Directory || marker.MappedSource
                    || (marker.Metadata && classify && readMetadata(key, marker) == EMetadata::Directory);
                if (!directory && marker.Contents && marker.Contents->Kind == EMetadata::Export) {
                    // A backup header replaces a table just as a directory does.
                    // Its mapping can still disambiguate old implementation tables.
                    marker.Kind = EObjectKind::Export;
                    continue;
                }
                if (underTable && ancestor->Contents && !excluded) {
                    const TString suffix = grandparent ? key.substr(grandparent.size() + 1) : key;
                    if (ancestor->Contents->IndexPrefixes.contains(suffix)) {
                        if (directory || matchMapping(key, grandparent) == EMappingMatch::Object) {
                            throw TMisuseException() << "Conflicting index and object metadata at " << key;
                        }
                        continue;
                    }
                }
                if (directory) {
                    // Independent backups can be nested below an excluded table.
                    // A directory cannot be a private implementation table.
                    marker.Kind = EObjectKind::Directory;
                } else if (marker.Scheme) {
                    if (possibleIndex || (indexName && underTable && !nestedDirectory)) {
                        const auto match = matchMapping(key, grandparent);
                        if (possibleIndex && match == EMappingMatch::Unknown) {
                            throw TMisuseException() << "Cannot distinguish an index from a table at " << key
                                << ". Select the table separately or exclude this path.";
                        }
                        if (match != EMappingMatch::Object) {
                            continue;
                        }
                    }
                    // A stale index cannot own descendants in a newer backup.
                    marker.Kind = EObjectKind::Leaf;
                }
                if (excluded || (!directory && !marker.Scheme)) {
                    continue;
                }

                const TString destination = key.size() <= item.Source.size()
                    ? NormalizePath(item.Destination)
                    : item.Destination + key.substr(item.Source.size());
                settings.AppendItem({source.empty() ? TString("/") : source, destination});
            }
        }
    } catch (...) {
        ShutdownAwsAPI();
        throw;
    }
    ShutdownAwsAPI();
#endif
}

template <typename TSettings>
void TCommandImportBase::FillItemsFromIncludeParam(TSettings& settings) const {
    for (const TString& path : IncludePaths) {
        settings.AppendItem({{} /*Src*/, {} /*Dst*/, path /*SrcPath / SrcPathDb*/});
    }
}

/// S3
TCommandImportFromS3::TCommandImportFromS3()
    : TCommandImportBase("s3", TStringBuilder() << "Create import from S3.\nFor more info go to: " << HttpsLink("ydb.tech/docs/en/reference/ydb-cli/export-import/import-s3", NConsoleClient::AutoColors(Cout)))
{
    TItemS3::DefineFields({
        {"Source", {{"source", "src", "s"}, "S3 object key prefix", true}},
        {"Destination", {{"destination", "dst", "d"}, "Destination database path for the imported object", true}},
    });
}

void TCommandImportFromS3::Config(TConfig& config) {
    TCommandImportBase::Config(config);

    config.Opts->AddLongOption("s3-endpoint", "S3 endpoint to connect to")
        .Required().RequiredArgument("ENDPOINT").StoreResult(&AwsEndpoint);

    auto colors = NConsoleClient::AutoColors(Cout);
    config.Opts->AddLongOption("scheme", TStringBuilder()
            << "S3 endpoint scheme - "
            << colors.BoldColor() << "http" << colors.OldColor()
            << " or "
            << colors.BoldColor() << "https" << colors.OldColor())
        .RequiredArgument("SCHEME").StoreResult(&AwsScheme).DefaultValue(AwsScheme)
        .ChoicesWithCompletion({{"http", "HTTP"}, {"https", "HTTPS"}});

    config.Opts->AddLongOption("bucket", "S3 bucket")
        .Required().RequiredArgument("BUCKET").StoreResult(&AwsBucket);

    config.Opts->AddLongOption("access-key", "AWS access key id")
        .Env("AWS_ACCESS_KEY_ID", false)
        .ManualDefaultValueDescription(TStringBuilder() << colors.Cyan() << "aws_access_key_id" << colors.OldColor() << " key in AWS credentials file \"" << AwsCredentialsFile << "\"")
        .RequiredArgument("STRING");

    config.Opts->AddLongOption("secret-key", "AWS secret key")
        .Env("AWS_SECRET_ACCESS_KEY", false)
        .ManualDefaultValueDescription(TStringBuilder() << colors.Cyan() << "aws_secret_access_key" << colors.OldColor() << " key in AWS credentials file \"" << AwsCredentialsFile << "\"")
        .RequiredArgument("STRING");

    config.Opts->AddLongOption("aws-profile", TStringBuilder() << "Named profile in AWS credentials file \"" << AwsCredentialsFile << "\"")
        .RequiredArgument("STRING")
        .Env("AWS_PROFILE", false)
        .DefaultValue(AwsDefaultProfileName);

    config.Opts->AddLongOption("source-prefix", "Source prefix for export in the bucket")
        .RequiredArgument("PREFIX").StoreResult(&CommonSourcePrefix);

    config.Opts->AddLongOption("item", TItemS3::FormatHelp("Item specification", config.HelpCommandVerbosityLevel, 2))
        .RequiredArgument("PROPERTY=VALUE,...");

    config.Opts->AddLongOption("use-virtual-addressing", TStringBuilder()
            << "Sets bucket URL style. Value "
            << colors.BoldColor() << "true" << colors.OldColor()
            << " means use Virtual-Hosted-Style URL, "
            << colors.BoldColor() << "false" << colors.OldColor()
            << " - Path-Style URL.")
        .RequiredArgument("BOOL").StoreResult<bool>(&UseVirtualAddressing).DefaultValue("true");

    config.Opts->AddLongOption('l', "list", "List objects in an existing export")
        .RequiredArgument("BOOL").StoreTrue(&ListObjectsInExistingExport).DefaultValue("false");
}

void TCommandImportFromS3::Parse(TConfig& config) {
    TCommandImportBase::Parse(config);

    ParseAwsProfile(config, "aws-profile");
    ParseAwsAccessKey(config, "access-key");
    ParseAwsSecretKey(config, "secret-key");
}

void TCommandImportFromS3::ExtractParams(TConfig& config) {
    TCommandImportBase::ExtractParams(config);
}

// Fill S3-specific settings (endpoint, bucket, credentials)
template <typename TSettings>
void TCommandImportFromS3::FillS3Settings(TSettings& settings) {
    settings.Endpoint(AwsEndpoint);
    settings.Scheme(AwsScheme);
    settings.Bucket(AwsBucket);
    settings.AccessKey(AwsAccessKey);
    settings.SecretKey(AwsSecretKey);
    settings.UseVirtualAddressing(UseVirtualAddressing);
}

NImport::TImportFromS3Settings TCommandImportFromS3::MakeImportSettings() {
    auto settings = FillSettings<NImport::TImportFromS3Settings>(NImport::TImportFromS3Settings());

    FillS3Settings(settings);
    FillCommonImportSettings(settings);

    if (CommonSourcePrefix) {
        settings.SourcePrefix(CommonSourcePrefix);
    }

    FillItems(settings);

    return settings;
}

NImport::TListObjectsInS3ExportSettings TCommandImportFromS3::MakeListObjectsSettings() {
    auto settings = FillSettings<NImport::TListObjectsInS3ExportSettings>(NImport::TListObjectsInS3ExportSettings());

    FillS3Settings(settings);
    settings.NumberOfRetries(NumberOfRetries);

    const bool encryption = !EncryptionKey.empty();
    if (encryption) {
        settings.SymmetricKey(EncryptionKey);
    }

    if (CommonSourcePrefix) {
        settings.Prefix(CommonSourcePrefix);
    }

    for (const TString& path : IncludePaths) {
        settings.AppendItem({.Path = path});
    }

    return settings;
}

static int PrintListObjectResultPretty(const NImport::TListObjectsInS3ExportResult& result) {
    TVector<TString> tableColums {"Path", "Prefix"};
    TPrettyTable table(tableColums);
    for (const NImport::TListObjectsInS3ExportResult::TItem& item : result.GetItems()) {
        auto& row = table.AddRow();
        row.Column(0, item.Path);
        row.Column(1, item.Prefix);
    }
    table.Print(Cout);
    return EXIT_SUCCESS;
}

static int PrintListObjectResultProtoJsonBase64(const NImport::TListObjectsInS3ExportResult& result) {
    return PrintProtoJsonBase64(TProtoAccessor::GetProto(result), Cout);
}

static int PrintListObjectResult(const NImport::TListObjectsInS3ExportResult& result, EDataFormat format) {
    switch (format) {
        case EDataFormat::Default:
        case EDataFormat::Pretty:
            return PrintListObjectResultPretty(result);
        case EDataFormat::ProtoJsonBase64:
            return PrintListObjectResultProtoJsonBase64(result);
        default:
            throw std::runtime_error(TStringBuilder() << "Unsupported output format: " << format);
    }
}

int TCommandImportFromS3::Run(TConfig& config) {
    if (EncryptionKey && !EncryptionKeyFile) { // We read key from env YDB_ENCRYPTION_KEY, treat as hex encoded
        try {
            EncryptionKey = HexDecode(EncryptionKey);
        } catch (const std::exception&) {
            // Don't print error, it may contain secret.
            Cerr << "Failed to decode encryption key from hex" << Endl;
            return EXIT_FAILURE;
        }
    }

    const bool encryption = !EncryptionKey.empty();
    if (encryption && !CommonSourcePrefix) {
        Cerr << "--source-prefix parameter is required" << Endl;
        return EXIT_FAILURE;
    }

    using namespace NImport;
    auto driver = CreateDriver(config);
    TImportClient client(driver);

    int returnCode = EXIT_SUCCESS;
    if (ListObjectsInExistingExport) {
        TListObjectsInS3ExportSettings settings = MakeListObjectsSettings();
        TListObjectsInS3ExportResult result = client.ListObjectsInS3Export(std::move(settings)).GetValueSync();
        NStatusHelpers::ThrowOnErrorOrPrintIssues(result);
        returnCode = PrintListObjectResult(result, OutputFormat);
    } else {
        TImportFromS3Settings settings = MakeImportSettings();
        TImportFromS3Response response = client.ImportFromS3(std::move(settings)).GetValueSync();
        ThrowOnError(response);
        PrintOperation(response, OutputFormat);
    }

    return returnCode;
}

/// NFS
TCommandImportFromNfs::TCommandImportFromNfs()
    : TCommandImportBase("nfs", "Create a massively parallel import from a network file system shared across YDB hosts.\n"
        "As a server-side operation, the system performs massively parallel reads of object schema\n"
        "and table data files from an identical path on every YDB host.\n"
        "Files are sourced from a directory mounted across all YDB hosts.")
{
    CompletionDescription = "Create import from a shared NFS directory";

    TItemNfs::DefineFields({
        {"Source", {{"source", "src", "s"}, "Single object path relative to --fs-path. Use --include to import a directory recursively", true}},
        {"Destination", {{"destination", "dst", "d"}, "Destination database path for the imported object", true}},
    });
}

void TCommandImportFromNfs::Config(TConfig& config) {
    TCommandImportBase::Config(config);

    config.Opts->AddLongOption("fs-path",
            "The absolute path in the file system on every YDB host relative to which the paths to YDB "
            "object data files are specified. Use the full path to the mounted directory. Example: /mnt/import/path.")
        .Required().RequiredArgument("PATH").StoreResult(&CommonSourcePrefix);

    config.Opts->AddLongOption("item", TItemNfs::FormatHelp("Item specification", config.HelpCommandVerbosityLevel, 2))
        .RequiredArgument("PROPERTY=VALUE,...");
}

void TCommandImportFromNfs::Parse(TConfig& config) {
    TCommandImportBase::Parse(config);
}

void TCommandImportFromNfs::ExtractParams(TConfig& config) {
    TCommandImportBase::ExtractParams(config);
}

NImport::TImportFromFsSettings TCommandImportFromNfs::MakeImportSettings() {
    using namespace NImport;

    TImportFromFsSettings settings = FillSettings<TImportFromFsSettings>(TImportFromFsSettings());

    settings.BasePath(CommonSourcePrefix);

    FillCommonImportSettings(settings);
    FillItems(settings);

    return settings;
}

int TCommandImportFromNfs::Run(TConfig& config) {
    if (EncryptionKey && !EncryptionKeyFile) { // We read key from env YDB_ENCRYPTION_KEY, treat as hex encoded
        try {
            EncryptionKey = HexDecode(EncryptionKey);
        } catch (const std::exception&) {
            // Don't print error, it may contain secret.
            Cerr << "Failed to decode encryption key from hex" << Endl;
            return EXIT_FAILURE;
        }
    }

    using namespace NImport;
    auto driver = CreateDriver(config);
    TImportClient client(driver);

    auto settings = MakeImportSettings();
    auto response = client.ImportFromFs(std::move(settings)).GetValueSync();
    ThrowOnError(response);
    PrintOperation(response, OutputFormat);

    return EXIT_SUCCESS;
}

/// File

TCommandImportFromFile::TCommandImportFromFile()
    : TClientCommandTree("file", {}, "Import data from file")
{
    AddCommand(std::make_unique<TCommandImportFromCsv>());
    AddCommand(std::make_unique<TCommandImportFromTsv>());
    AddCommand(std::make_unique<TCommandImportFromJson>());
    AddCommand(std::make_unique<TCommandImportFromParquet>());
}

/// Import File Shared Config

void TCommandImportFileBase::Config(TConfig& config) {
    TYdbCommand::Config(config);

    config.Opts->GetOpts().SetTrailingArgTitle("<input files...>",
            "One or more file paths to import from. If a directory is provided, all files in the directory with supported extension will be imported.");
    config.Opts->AddLongOption("timeout", "Operation timeout. Supports time units (e.g., '5s', '1m'). Plain number interpreted as milliseconds. "
            "There could also be a delay up to 200ms to receive timeout error from server.")
        .RequiredArgument("DURATION").StoreMappedResult(&OperationTimeout, &ParseDurationMilliseconds).DefaultValue(TDuration::Seconds(5 * 60));

    config.Opts->AddLongOption('p', "path", "Database path to existing table to import to")
        .Required().RequiredArgument("STRING").StoreResult(&Path)
        .SchemePathCompletionForTables();
    config.Opts->AddLongOption('i', "input-file").AppendTo(&FilePaths).Hidden();

    const TImportFileSettings defaults;
    config.Opts->AddLongOption("batch-bytes",
            "Use portions of this size in bytes to parse and upload file data."
            " Remember that in worse case memory consumption will be: \n"
            "    batch-bytes * (threads * 2 + max-in-flight)")
        .DefaultValue(HumanReadableSize(defaults.BytesPerRequest_, SF_BYTES)).StoreResult(&BytesPerRequest);
    config.Opts->AddLongOption("max-in-flight",
        "Maximum number of in-flight requests; increase to load big files faster (more memory needed)")
        .DefaultValue(defaults.MaxInFlightRequests_).StoreResult(&MaxInFlightRequests);
    config.Opts->AddLongOption("threads",
        "Maximum number of threads; number of available processors if not specified")
        .DefaultValue(defaults.Threads_).StoreResult(&Threads);
}

void TCommandImportFileBase::Parse(TConfig& config) {
    TYdbCommand::Parse(config);

    if (auto bytesPerRequest = NYdb::SizeFromString(BytesPerRequest)) {
        if (bytesPerRequest > TImportFileSettings::MaxBytesPerRequest) {
            throw TMisuseException()
                << "--batch-bytes cannot be larger than "
                << HumanReadableSize(TImportFileSettings::MaxBytesPerRequest, SF_BYTES);
        }
    }

    if (MaxInFlightRequests == 0) {
        throw TMisuseException()
            << "--max-in-flight must be greater than zero";
    }

    for (const auto& filePath : config.ParseResult->GetFreeArgs()) {
        FilePaths.push_back(filePath);
    }
    for (const auto& filePath : FilePaths) {
        if (filePath.empty()) {
            throw TMisuseException() << "File path is not allowed to be empty";
        }
    }
    TVector<TString> expandedFilePaths;
    const TString supportedExtension = GetFileExtension();

    for (const auto& filePath : FilePaths) {
        TFsPath fsPath(filePath);
        if (fsPath.IsDirectory()) {
            TVector<TFsPath> dirs;
            dirs.push_back(fsPath);
            while (!dirs.empty()) {
                TFsPath currentDir = dirs.back();
                dirs.pop_back();
                TVector<TFsPath> children;
                currentDir.List(children);
                for (const TFsPath& child : children) {
                    const TString name = child.GetName();
                    if (name.StartsWith('.')) {
                        continue; // skip hidden files/dirs
                    }
                    if (child.IsDirectory()) {
                        dirs.push_back(child);
                    } else {
                        // Include only supported extensions
                        if (to_lower(child.GetExtension()) == supportedExtension) {
                            expandedFilePaths.push_back(child.GetPath());
                        }
                    }
                }
            }
        } else {
            // Explicitly provided file paths should be accepted even if extension doesn't match
            expandedFilePaths.push_back(filePath);
        }
    }
    FilePaths = expandedFilePaths;
    // If no filenames or stdin isn't connected to tty, read from stdin.
    if (FilePaths.empty() || !IsStdinInteractive()) {
        FilePaths.push_back("");
    }
}

void TCommandImportFileBase::ExtractParams(TConfig& config) {
    TClientCommand::ExtractParams(config);
    AdjustPath(config);
}

TString TCommandImportFileBase::GetFileExtension() const {
    switch (InputFormat) {
        case EDataFormat::Csv:
            return "csv";
        case EDataFormat::Tsv:
            return "tsv";
        case EDataFormat::JsonUnicode:
            return "json";
        case EDataFormat::Parquet:
            return "parquet";
        default:
            throw TMisuseException() << "No known file extension for " << InputFormat << " format";
    }
}

/// Import CSV

TCommandImportFromCsv::TCommandImportFromCsv(const TString& cmd, const TString& cmdDescription)
    : TCommandImportFileBase(cmd, cmdDescription)
    , Delimiter(",")
{
    InputFormat = EDataFormat::Csv;
}

void TCommandImportFromCsv::Config(TConfig& config) {
    TCommandImportFileBase::Config(config);

    config.Opts->AddLongOption("skip-rows",
            "Number of header rows to skip (not including the row of column names, if any)")
        .RequiredArgument("NUM").StoreResult(&SkipRows).DefaultValue(SkipRows);
    config.Opts->AddLongOption("header",
            "Set if file contains column names at the first not skipped row")
        .StoreTrue(&Header);
    config.Opts->AddLongOption("columns",
            "String with column names that replaces header")
        .RequiredArgument("STR").StoreResult(&HeaderRow);
    config.Opts->AddLongOption("newline-delimited",
            "No newline characters inside records, enables some import optimizations (see docs)")
        .StoreTrue(&NewlineDelimited);
    TStringStream description;
    description << "Format that data will be serialized to before sending to YDB. Available options: ";
    NColorizer::TColors colors = NConsoleClient::AutoColors(Cout);
    description << "\n  " << colors.BoldColor() << "tvalue" << colors.OldColor()
        << "\n    " << "A default YDB protobuf format";
    description << "\n  " << colors.BoldColor() << "arrow" << colors.OldColor()
        << "\n    " << "Apache Arrow format";
    description << "\nDefault: " << colors.CyanColor() << "\"" << "tvalue" << "\"" << colors.OldColor() << ".";
    config.Opts->AddLongOption("send-format", description.Str())
        .RequiredArgument("STRING").StoreResult(&SendFormat)
        .Hidden();
    if (InputFormat == EDataFormat::Csv) {
        config.Opts->AddLongOption("delimiter", "Field delimiter in rows")
            .RequiredArgument("STRING").StoreResult(&Delimiter).DefaultValue(Delimiter);
    }
    config.Opts->AddLongOption("null-value", "Value that would be interpreted as NULL, no NULL value by default")
            .RequiredArgument("STRING").StoreResult(&NullValue);
    // TODO: quoting/quote_char
}

int TCommandImportFromCsv::Run(TConfig& config) {
    TImportFileSettings settings;
    settings.OperationTimeout(OperationTimeout);
    settings.ClientTimeout(OperationTimeout + TDuration::MilliSeconds(200));
    settings.Format(InputFormat);
    settings.MaxInFlightRequests(MaxInFlightRequests);
    settings.BytesPerRequest(NYdb::SizeFromString(BytesPerRequest));
    settings.Threads(Threads);
    settings.SkipRows(SkipRows);
    settings.Header(Header);
    settings.NewlineDelimited(NewlineDelimited);
    settings.HeaderRow(HeaderRow);
    settings.NullValue(NullValue);
    settings.Verbose(config.IsVerbose());
    settings.SendFormat(SendFormat);

    if (Delimiter.size() != 1) {
        throw TMisuseException()
            << "--delimiter should be a one symbol string. Got: '" << Delimiter << "'";
    } else {
        settings.Delimiter(Delimiter);
    }

    auto driver = CreateDriver(config);
    TImportFileClient client(driver, config, settings);
    NStatusHelpers::ThrowOnErrorOrPrintIssues(client.Import(FilePaths, Path));

    return EXIT_SUCCESS;
}


/// Import JSON

void TCommandImportFromJson::Config(TConfig& config) {
    TCommandImportFileBase::Config(config);

    AddLegacyJsonInputFormats(config);
}

void TCommandImportFromJson::Parse(TConfig& config) {
    TCommandImportFileBase::Parse(config);

    ParseInputFormats();
}

int TCommandImportFromJson::Run(TConfig& config) {
    TImportFileSettings settings;
    settings.OperationTimeout(OperationTimeout);
    settings.Format(EDataFormat::Json);
    settings.BinaryStringsEncoding(InputBinaryStringEncoding);
    settings.MaxInFlightRequests(MaxInFlightRequests);
    settings.BytesPerRequest(NYdb::SizeFromString(BytesPerRequest));
    settings.Threads(Threads);

    auto driver = CreateDriver(config);
    TImportFileClient client(driver, config, settings);
    NStatusHelpers::ThrowOnErrorOrPrintIssues(client.Import(FilePaths, Path));

    return EXIT_SUCCESS;
}

/// Import Parquet
void TCommandImportFromParquet::Config(TConfig& config) {
    TCommandImportFileBase::Config(config);
}

int TCommandImportFromParquet::Run(TConfig& config) {
    TImportFileSettings settings;
    settings.OperationTimeout(OperationTimeout);
    settings.Format(InputFormat);
    settings.MaxInFlightRequests(MaxInFlightRequests);
    settings.BytesPerRequest(NYdb::SizeFromString(BytesPerRequest));
    settings.Threads(Threads);

    auto driver = CreateDriver(config);
    TImportFileClient client(driver, config, settings);
    NStatusHelpers::ThrowOnErrorOrPrintIssues(client.Import(FilePaths, Path));

    return EXIT_SUCCESS;
}

// Explicit template instantiations
template void TCommandImportBase::FillCommonImportSettings<NImport::TImportFromS3Settings>(NImport::TImportFromS3Settings& settings);
template void TCommandImportBase::FillCommonImportSettings<NImport::TImportFromFsSettings>(NImport::TImportFromFsSettings& settings);

template void TCommandImportFromS3::FillS3Settings<NImport::TImportFromS3Settings>(NImport::TImportFromS3Settings& settings);
template void TCommandImportFromS3::FillS3Settings<NImport::TListObjectsInS3ExportSettings>(NImport::TListObjectsInS3ExportSettings& settings);

} // namespace NYdb::NConsoleClient
