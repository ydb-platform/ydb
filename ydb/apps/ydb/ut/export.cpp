#include "mock_table.h"

#include <ydb/public/api/grpc/ydb_export_v1.grpc.pb.h>

#include <ydb/library/testlib/helpers.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/regex/pcre/regexp.h>

#include <algorithm>
#include <type_traits>

const TString TEST_BUCKET = "test-bucket";
const TString TEST_S3_ENDPOINT = "https://ydb.s3.local";
const ui32 DEFAULT_RETRIES = 10;

class TExportImpl : public TMockGrpcServiceBase<Ydb::Export::V1::ExportService::Service> {
public:
    grpc::Status ExportToS3(grpc::ServerContext*, const Ydb::Export::ExportToS3Request* request, Ydb::Export::ExportToS3Response* response) override {
        CHECK_EXP(!ExpectExplicitItems, "Unexpected recursive export");
        return CheckExport(request, response);
    }

    grpc::Status ExportItemsToS3(grpc::ServerContext*, const Ydb::Export::ExportToS3Request* request, Ydb::Export::ExportToS3Response* response) override {
        CHECK_EXP(ExpectExplicitItems, "Unexpected explicit export");
        return CheckExport(request, response);
    }

    grpc::Status CheckExport(const Ydb::Export::ExportToS3Request* request, Ydb::Export::ExportToS3Response* response) {
        ++ExportCalls;
        CheckS3Params(request);
        CheckExcludeRegexps(request->settings());
        CheckItems(request);
        auto status = FillResponse<Ydb::Export::ExportToS3Result>(response, "s3");
        return status;
    }

    grpc::Status ExportToFs(grpc::ServerContext*, const Ydb::Export::ExportToFsRequest* request, Ydb::Export::ExportToFsResponse* response) override {
        CHECK_EXP(!ExpectExplicitItems, "Unexpected recursive export");
        return CheckExport(request, response);
    }

    grpc::Status ExportItemsToFs(grpc::ServerContext*, const Ydb::Export::ExportToFsRequest* request, Ydb::Export::ExportToFsResponse* response) override {
        CHECK_EXP(ExpectExplicitItems, "Unexpected explicit export");
        return CheckExport(request, response);
    }

    grpc::Status CheckExport(const Ydb::Export::ExportToFsRequest* request, Ydb::Export::ExportToFsResponse* response) {
        ++ExportCalls;
        CHECK_EXP(request->settings().base_path() == CommonDstPrefix, "Incorrect FS base path");
        CHECK_EXP(request->settings().source_path() == CommonSourcePrefix, "Incorrect FS source path");
        CheckExcludeRegexps(request->settings());
        CheckItems(request);
        return FillResponse<Ydb::Export::ExportToFsResult>(response, "fs");
    }

    void CheckS3Params(const Ydb::Export::ExportToS3Request* request) {
        const auto& settings = request->settings();
        CHECK_EXP(settings.bucket() == Bucket, "Incorrect bucket: \"" << settings.bucket() << "\" instead of \"" << Bucket << "\"");
        CHECK_EXP(settings.endpoint() == S3Endpoint, "Incorrect S3 endpoint: \"" << settings.endpoint() << "\" instead of \"" << S3Endpoint << "\"");
        CHECK_EXP(settings.scheme() == Scheme, "Incorrect scheme: \"" << Ydb::Export::ExportToS3Settings::Scheme_Name(settings.scheme()) << "\" instead of \"" << Ydb::Export::ExportToS3Settings::Scheme_Name(Scheme) << "\"");
        CHECK_EXP(settings.access_key() == S3AccessKey, "Incorrect S3 access key: \"" << settings.access_key() << "\" instead of \"" << S3AccessKey << "\"");
        CHECK_EXP(settings.secret_key() == S3SecretKey, "Incorrect S3 secret key: \"" << settings.secret_key() << "\" instead of \"" << S3SecretKey << "\"");
        CHECK_EXP(settings.description() == Description, "Incorrect description: \"" << settings.description() << "\" instead of \"" << Description << "\"");
        CHECK_EXP(settings.number_of_retries() == NumberOfRetries, "Incorrect number of retries: " << settings.number_of_retries() << " instead of " << NumberOfRetries);
        CHECK_EXP(settings.storage_class() == StorageClass, "Incorrect storage class: \"" << Ydb::Export::ExportToS3Settings::StorageClass_Name(settings.storage_class()) << "\" instead of \"" << Ydb::Export::ExportToS3Settings::StorageClass_Name(StorageClass) << "\"");
        CHECK_EXP(settings.compression() == Compression, "Incorrect compression: \"" << settings.compression() << "\" instead of \"" << Compression << "\"");
        CHECK_EXP(settings.region() == Region, "Incorrect region: \"" << settings.region() << "\" instead of \"" << Region << "\"");
        CHECK_EXP(settings.disable_virtual_addressing() == DisableVirtualAddressing, "Incorrect disable virtual addressing: " << settings.disable_virtual_addressing() << " instead of " << DisableVirtualAddressing);
        CHECK_EXP(settings.source_path() == CommonSourcePrefix, "Incorrect common source prefix: \"" << settings.source_path() << "\" instead of \"" << CommonSourcePrefix << "\"");
        CHECK_EXP(settings.destination_prefix() == CommonDstPrefix, "Incorrect common destination prefix: \"" << settings.destination_prefix() << "\" instead of \"" << CommonDstPrefix << "\"");
        CHECK_EXP(settings.include_index_data() == IncludeIndexData, "Incorrect include index data: " << settings.include_index_data() << " instead of " << IncludeIndexData);
        if (ParquetRowGroupSize) {
            CHECK_EXP(settings.has_parquet(), "Expected Parquet format");
            CHECK_EXP(settings.parquet().row_group_size() == *ParquetRowGroupSize,
                "Incorrect Parquet row group size: " << settings.parquet().row_group_size() << " instead of " << *ParquetRowGroupSize);
        } else {
            CHECK_EXP(settings.has_ydb_dump(), "Expected YDB dump format");
        }
        CheckEncryptionSettings(settings);
    }

    template <typename TRequest>
    void CheckItems(const TRequest* request) {
        const auto& settings = request->settings();
        CHECK_EXP(settings.items_size() == static_cast<int>(Items.size()),
            "Items size does not match. settings.items_size(): " << settings.items_size() << ". ExpectedItems.size(): " << Items.size());
        for (int i = 0; i < settings.items_size() && i < static_cast<int>(Items.size()); ++i) {
            CHECK_EXP(settings.items(i).source_path() == Items[i].first,
                "Incorrect item source path at " << i << ": \"" << settings.items(i).source_path() << "\" instead of \"" << Items[i].first << "\"");
            const auto& destination = [&]() -> const auto& {
                if constexpr (std::is_same_v<TRequest, Ydb::Export::ExportToS3Request>) {
                    return settings.items(i).destination_prefix();
                } else {
                    return settings.items(i).destination_path();
                }
            }();
            if (ExpectExplicitItems) {
                CHECK_EXP(settings.items(i).expected_type() != Ydb::Scheme::Entry::TYPE_UNSPECIFIED, "Missing expected type");
            }
            CHECK_EXP(destination == Items[i].second,
                "Incorrect item destination at " << i << ": \"" << destination << "\" instead of \"" << Items[i].second << "\"");
        }
    }

    void CheckEncryptionSettings(const Ydb::Export::ExportToS3Settings& settings) {
        const auto& encryptionSettings = settings.encryption_settings();
        CHECK_EXP(encryptionSettings.encryption_algorithm() == EncryptionAlgorithm,
            "Incorrect encryption algorithm: \"" << encryptionSettings.encryption_algorithm() << "\" instead of \"" << EncryptionAlgorithm << "\"");
        CHECK_EXP(encryptionSettings.symmetric_key().key() == SymmetricKey,
            "Incorrect symmetric encryption key: \"" << encryptionSettings.symmetric_key().key() << "\" instead of \"" << SymmetricKey << "\"");
    }

    template <typename TSettings>
    void CheckExcludeRegexps(const TSettings& settings) {
        CHECK_EXP(settings.exclude_regexps_size() == static_cast<int>(ExcludeRegexps.size()),
            "Exclude regexps size does not match. settings.exclude_regexps_size(): " << settings.exclude_regexps_size() << ". ExcludeRegexps.size(): " << ExcludeRegexps.size());
        for (int i = 0; i < settings.exclude_regexps_size() && i < static_cast<int>(ExcludeRegexps.size()); ++i) {
            CHECK_EXP(settings.exclude_regexps(i) == ExcludeRegexps[i],
                "Incorrect exclude regexp at " << i << ": \"" << settings.exclude_regexps(i) << "\" instead of \"" << ExcludeRegexps[i] << "\"");
        }
        if (LegacySelectedItem) {
            CheckLegacySelection(settings);
        }
    }

    template <typename TSettings>
    void CheckLegacySelection(const TSettings& settings) {
        std::vector<TRegExMatch> regexps;
        TString combined;
        for (const auto& pattern : settings.exclude_regexps()) {
            regexps.emplace_back(pattern);
            combined += (combined.empty() ? "(?:" : "|(?:") + TString(pattern) + ")";
        }
        try {
            TRegExMatch regexp(combined);
            regexps = {std::move(regexp)};
        } catch (const yexception&) {
            // Legacy servers fall back to the original expressions if the alternation fails to compile.
        }

        std::vector<TString> selected;
        for (const auto& item : settings.items()) {
            // Both test tables are direct children of the export root.
            const TString name(TStringBuf(item.source_path()).RNextTok('/'));
            if (std::none_of(regexps.begin(), regexps.end(), [&](const TRegExMatch& regexp) {
                return regexp.Match(name.c_str());
            })) {
                selected.emplace_back(item.source_path());
            }
        }
        CHECK_EXP(selected.size() == 1 && selected.front() == *LegacySelectedItem,
            "Legacy regex evaluation must select only " << *LegacySelectedItem << ", selected " << selected.size() << " items");
    }

    template <typename TResult, typename TResponse>
    grpc::Status FillResponse(TResponse* response, TStringBuf kind) {
        TResult res;
        auto* operation = response->mutable_operation();
        operation->set_ready(true);
        if (BadRequestMessage) {
            operation->set_status(Ydb::StatusIds::BAD_REQUEST);
            operation->add_issues()->set_message(BadRequestMessage);
            return grpc::Status();
        }
        operation->set_status(Ydb::StatusIds::SUCCESS);
        operation->set_id(TStringBuilder() << "ydb://export/6?id=1&kind=" << kind);
        operation->mutable_result()->PackFrom(res);
        return grpc::Status();
    }

    void CheckExpectations() override {
        CHECK_EXP(ExportCalls == ExpectedExportCalls, "Incorrect export calls count: " << ExportCalls << " instead of " << ExpectedExportCalls);
        TChecker::CheckExpectations();
    }

    void ClearExpectations() override {
        Items.clear();
        Bucket.clear();
        S3Endpoint.clear();
        S3AccessKey.clear();
        S3SecretKey.clear();
        Scheme = Ydb::Export::ExportToS3Settings::HTTPS;
        Description.clear();
        NumberOfRetries = DEFAULT_RETRIES;
        StorageClass = Ydb::Export::ExportToS3Settings::STORAGE_CLASS_UNSPECIFIED;
        Compression.clear();
        ParquetRowGroupSize.Clear();
        Region.clear();
        DisableVirtualAddressing = false;
        CommonSourcePrefix.clear();
        CommonDstPrefix.clear();
        EncryptionAlgorithm.clear();
        SymmetricKey.clear();
        IncludeIndexData = false;
        ExcludeRegexps.clear();
        ExpectExplicitItems = false;
        LegacySelectedItem.Clear();
        ExpectedExportCalls = 1;
        ExportCalls = 0;
        BadRequestMessage.clear();
    }

    TExportImpl& ExpectItem(TString srcPath, TString dstPrefix) {
        Items.emplace_back(std::move(srcPath), std::move(dstPrefix));
        return *this;
    }

    TExportImpl& ExpectNoExportCall() {
        ExpectedExportCalls = 0;
        return *this;
    }

    TExportImpl& ReplyWithBadRequest(TString message) {
        BadRequestMessage = std::move(message);
        return *this;
    }

    TExportImpl& ExpectBucket(TString bucket) {
        Bucket = std::move(bucket);
        return *this;
    }

    TExportImpl& ExpectS3Endpoint(TString s3Endpoint) {
        S3Endpoint = std::move(s3Endpoint);
        return *this;
    }

    TExportImpl& ExpectScheme(Ydb::Export::ExportToS3Settings::Scheme scheme) {
        Scheme = scheme;
        return *this;
    }

    TExportImpl& ExpectS3AccessKey(TString s3AccessKey) {
        S3AccessKey = std::move(s3AccessKey);
        return *this;
    }

    TExportImpl& ExpectS3SecretKey(TString s3SecretKey) {
        S3SecretKey = std::move(s3SecretKey);
        return *this;
    }

    TExportImpl& ExpectDescription(TString description) {
        Description = std::move(description);
        return *this;
    }

    TExportImpl& ExpectNumberOfRetries(ui32 numberOfRetries) {
        NumberOfRetries = numberOfRetries;
        return *this;
    }

    TExportImpl& ExpectStorageClass(Ydb::Export::ExportToS3Settings::StorageClass storageClass) {
        StorageClass = storageClass;
        return *this;
    }

    TExportImpl& ExpectCompression(TString compression) {
        Compression = std::move(compression);
        return *this;
    }

    TExportImpl& ExpectParquet(ui32 rowGroupSize) {
        ParquetRowGroupSize = rowGroupSize;
        return *this;
    }

    TExportImpl& ExpectRegion(TString region) {
        Region = std::move(region);
        return *this;
    }

    TExportImpl& ExpectDisableVirtualAddressing(bool disableVirtualAddressing) {
        DisableVirtualAddressing = disableVirtualAddressing;
        return *this;
    }

    TExportImpl& ExpectCommonSourcePrefix(TString commonSourcePrefix) {
        CommonSourcePrefix = std::move(commonSourcePrefix);
        return *this;
    }

    TExportImpl& ExpectCommonDstPrefix(TString commonDstPrefix) {
        CommonDstPrefix = std::move(commonDstPrefix);
        return *this;
    }

    TExportImpl& ExpectSymmetricEncryption(TString encryptionAlgorithm, TString symmetricKey) {
        EncryptionAlgorithm = std::move(encryptionAlgorithm);
        SymmetricKey = std::move(symmetricKey);
        return *this;
    }

    TExportImpl& ExpectIncludeIndexData(bool includeIndexData) {
        IncludeIndexData = includeIndexData;
        return *this;
    }

    TExportImpl& ExpectExcludeRegexp(TString excludeRegexp) {
        ExcludeRegexps.emplace_back(std::move(excludeRegexp));
        return *this;
    }

    TExportImpl& ExpectLegacySelectedItem(TString source) {
        LegacySelectedItem = std::move(source);
        return *this;
    }

    std::vector<std::pair<TString, TString>> Items;
    TString Bucket;
    TString S3Endpoint;
    Ydb::Export::ExportToS3Settings::Scheme Scheme = Ydb::Export::ExportToS3Settings::HTTPS;
    TString S3AccessKey;
    TString S3SecretKey;
    TString Description;
    ui32 NumberOfRetries = DEFAULT_RETRIES;
    Ydb::Export::ExportToS3Settings::StorageClass StorageClass = Ydb::Export::ExportToS3Settings::STORAGE_CLASS_UNSPECIFIED;
    TString Compression;
    TMaybe<ui32> ParquetRowGroupSize;
    TString Region;
    bool DisableVirtualAddressing = false;
    TString CommonSourcePrefix;
    TString CommonDstPrefix;
    TString EncryptionAlgorithm;
    TString SymmetricKey;
    bool IncludeIndexData = false;
    std::vector<TString> ExcludeRegexps;
    bool ExpectExplicitItems = false;
    TMaybe<TString> LegacySelectedItem;
    int ExpectedExportCalls = 1;
    int ExportCalls = 0;
    TString BadRequestMessage;
};

class TTableImpl : public TMockTableService {
public:
    grpc::Status DescribeTable(grpc::ServerContext* context, const Ydb::Table::DescribeTableRequest* request, Ydb::Table::DescribeTableResponse* response) override {
        Y_UNUSED(context);
        if (request->path() == DeniedPath) {
            auto* op = response->mutable_operation();
            op->set_ready(true);
            op->set_status(Ydb::StatusIds::UNAUTHORIZED);
            op->add_issues()->set_message("Access denied to " + DeniedPath);
            return grpc::Status::OK;
        }
        Ydb::Table::DescribeTableResult res;
        res.mutable_self()->set_name(TStringBuf(request->path()).RNextTok('/'));
        res.mutable_self()->set_type(Ydb::Scheme::Entry::TABLE);
        if (const auto it = TableAttributes.find(request->path()); it != TableAttributes.end()) {
            for (const auto& [name, value] : it->second) {
                (*res.mutable_attributes())[name] = value;
            }
        }
        FillOperation(response, res);
        return grpc::Status();
    }

    TTableImpl& SetTableAttribute(TString path, TString name, TString value) {
        TableAttributes[std::move(path)][std::move(name)] = std::move(value);
        return *this;
    }

    void ClearExpectations() override {
        TableAttributes.clear();
        DeniedPath.clear();
    }

    TString DeniedPath;

private:
    THashMap<TString, THashMap<TString, TString>> TableAttributes;
};

class TExportFixture : public TCliTestFixture {
    void AddServices() override {
        TCliTestFixture::AddServices();
        AddService<TExportImpl>();
        AddService<TTableImpl>();
    }

public:
    TList<TString> ExportArgs(const TList<TString>& options, const TString& database = {}, bool nfs = false) {
        TList<TString> args = {"-e", GetEndpoint(), "-d", database.empty() ? GetDatabase() : database, "export"};
        if (nfs) {
            args.insert(args.end(), {"nfs", "--fs-path", "/dst"});
        } else {
            args.insert(args.end(), {"s3", "--bucket", TEST_BUCKET, "--s3-endpoint", TEST_S3_ENDPOINT,
                "--access-key", "test-key", "--secret-key", "test-access-key", "--destination-prefix", "dst"});
        }
        args.insert(args.end(), options.begin(), options.end());
        return args;
    }
};

Y_UNIT_TEST_SUITE(ExportTest) {
    Y_UNIT_TEST_F(EmptyDirectoriesUseExplicitItems, TExportFixture) {
        const TString root = GetDatabase() + "/archive";
        for (bool nfs : {false, true}) {
            for (bool explicitItem : {false, true}) {
                auto& scheme = Service<TSchemeImpl>();
                scheme.SupportExplicitItems = true;
                scheme.ExpectListDirectory(root).ExpectChild(root, "skip", Ydb::Scheme::Entry::TABLE);
                auto& service = Service<TExportImpl>();
                service.ExpectExplicitItems = true;
                service.ExpectItem(root, "");
                auto args = ExportArgs({}, {}, nfs);
                if (nfs) {
                    service.ExpectCommonDstPrefix("/dst").ExpectCommonSourcePrefix(explicitItem ? TString{} : root);
                } else {
                    service.ExpectBucket(TEST_BUCKET).ExpectS3Endpoint(TEST_S3_ENDPOINT)
                        .ExpectS3AccessKey("test-key").ExpectS3SecretKey("test-access-key")
                        .ExpectCommonDstPrefix("dst").ExpectCommonSourcePrefix(explicitItem ? TString{} : root);
                }
                if (explicitItem) {
                    args.insert(args.end(), {"--include", "archive"});
                } else {
                    args.insert(args.end(), {"--root-path", root});
                }
                args.insert(args.end(), {"--exclude", "skip"});
                RunCli(std::move(args));
            }
        }
    }

    Y_UNIT_TEST_F(ExportUserDirectoryWithMetadataSuffix, TExportFixture) {
        const TString root = GetDatabase() + "/team.metadata";
        auto& scheme = Service<TSchemeImpl>();
        scheme.SupportExplicitItems = true;
        scheme.ExpectListDirectory(root)
            .ExpectChild(root, "secrets", Ydb::Scheme::Entry::DIRECTORY)
            .ExpectListDirectory(root + "/secrets")
            .ExpectChild(root, "skip", Ydb::Scheme::Entry::TABLE);
        auto& service = Service<TExportImpl>();
        service.ExpectExplicitItems = true;
        service.ExpectBucket(TEST_BUCKET).ExpectS3Endpoint(TEST_S3_ENDPOINT)
            .ExpectS3AccessKey("test-key").ExpectS3SecretKey("test-access-key")
            .ExpectCommonSourcePrefix(root).ExpectCommonDstPrefix("dst")
            .ExpectItem(root, "").ExpectItem(root + "/secrets", "");
        RunCli(ExportArgs({"--root-path", root, "--exclude", "^skip$"}, {}, false));
    }

    Y_UNIT_TEST_F(RelativeRootInAbsoluteDatabase, TExportFixture) {
        const TString root = GetDatabase() + "/app";
        for (const bool nfs : {false, true}) {
            auto& scheme = Service<TSchemeImpl>();
            scheme.SupportExplicitItems = true;
            scheme.ExpectListDirectory(root).ExpectChild(root, "orders", Ydb::Scheme::Entry::TABLE);
            // Attribute filtering belongs to the explicit RPC. The CLI must
            // forward the selected table without describing it first.
            Service<TTableImpl>().SetTableAttribute(root + "/orders", "__omit_backup", "true");
            auto& service = Service<TExportImpl>();
            service.ExpectExplicitItems = true;
            service.ExpectBucket(TEST_BUCKET).ExpectS3Endpoint(TEST_S3_ENDPOINT)
                .ExpectS3AccessKey("test-key").ExpectS3SecretKey("test-access-key")
                .ExpectCommonSourcePrefix(root).ExpectCommonDstPrefix(nfs ? "/dst" : "dst")
                .ExpectItem(root, "").ExpectItem(root + "/orders", "");
            RunCli(ExportArgs({"--root-path", "app", "--exclude", "never"}, {}, nfs));
        }
    }

    Y_UNIT_TEST_F(ExpandExternalDataSourcesAndCoordinationNodes, TExportFixture) {
        for (const bool nfs : {false, true}) {
            Service<TSchemeImpl>()
                .ExpectListDirectory(GetDatabase())
                .ExpectChild(GetDatabase(), "nested", Ydb::Scheme::Entry::DIRECTORY)
                .ExpectChild(GetDatabase(), "skip", Ydb::Scheme::Entry::EXTERNAL_DATA_SOURCE)
                .ExpectChild(GetDatabase(), "skip_node", Ydb::Scheme::Entry::COORDINATION_NODE)
                .ExpectListDirectory(GetDatabase() + "/nested")
                .ExpectChild(GetDatabase() + "/nested", "coord", Ydb::Scheme::Entry::COORDINATION_NODE)
                .ExpectChild(GetDatabase() + "/nested", "source", Ydb::Scheme::Entry::EXTERNAL_DATA_SOURCE);
            auto& service = Service<TExportImpl>();
            service.ExpectCommonDstPrefix("/dst")
                .ExpectItem(GetDatabase() + "/nested/coord", nfs ? "" : "/dst/nested/coord")
                .ExpectItem(GetDatabase() + "/nested/source", nfs ? "" : "/dst/nested/source");

            TList<TString> args = {"-e", GetEndpoint(), "-d", GetDatabase(), "export"};
            if (nfs) {
                args.insert(args.end(), {"nfs", "--fs-path", "/dst"});
            } else {
                service.ExpectBucket(TEST_BUCKET).ExpectS3Endpoint(TEST_S3_ENDPOINT)
                    .ExpectS3AccessKey("test-key").ExpectS3SecretKey("test-access-key");
                args.insert(args.end(), {"s3", "--destination-prefix", "/dst",
                    "--bucket", TEST_BUCKET, "--s3-endpoint", TEST_S3_ENDPOINT,
                    "--access-key", "test-key", "--secret-key", "test-access-key"});
            }
            args.insert(args.end(), {"--exclude", "skip"});
            RunCli(std::move(args));
        }
    }

    Y_UNIT_TEST_F(RelativeDatabaseNegotiatesDirectoryExport, TExportFixture) {
        for (const bool nfs : {false, true}) {
            for (const bool explicitItem : {false, true}) {
                auto& scheme = Service<TSchemeImpl>();
                scheme.ExpectedDatabase = "tenant";
                scheme.SupportExplicitItems = true;
                scheme.ExpectListDirectory(explicitItem ? "app/./archive" : "app");
                auto& service = Service<TExportImpl>();
                service.ExpectExplicitItems = true;
                service.ExpectBucket(TEST_BUCKET).ExpectS3Endpoint(TEST_S3_ENDPOINT)
                    .ExpectS3AccessKey("test-key").ExpectS3SecretKey("test-access-key")
                    .ExpectCommonSourcePrefix("app").ExpectCommonDstPrefix(nfs ? "/dst" : "dst")
                    .ExpectItem(explicitItem ? "archive" : ".", "")
                    .ExpectExcludeRegexp("^never$");
                auto args = ExportArgs({"--root-path", "app", "--exclude", "^never$"}, "tenant", nfs);
                if (explicitItem) {
                    args.insert(args.end(), {"--include", "./archive"});
                }
                RunCli(args);
            }
        }
    }

    Y_UNIT_TEST_F(RelativeDatabaseCommonBase, TExportFixture) {
        for (const auto& [nfs, expand] : {std::pair{false, false}, {false, true}, {true, false}, {true, true}}) {
            Service<TSchemeImpl>().ExpectedDatabase = "tenant";
            if (expand) {
                Service<TSchemeImpl>().ExpectListDirectory("root/path/orders", Ydb::Scheme::Entry::TABLE);
            }
            Service<TExportImpl>().ExpectBucket(TEST_BUCKET).ExpectS3Endpoint(TEST_S3_ENDPOINT)
                .ExpectS3AccessKey("test-key").ExpectS3SecretKey("test-access-key")
                .ExpectCommonSourcePrefix("root/path").ExpectCommonDstPrefix(nfs ? "/dst" : "dst")
                .ExpectItem("orders", "");
            auto args = ExportArgs({"--root-path", "root/path", "--include", "orders"}, "tenant", nfs);
            if (expand) {
                args.insert(args.end(), {"--exclude", "^never$"});
                Service<TExportImpl>().ExpectExcludeRegexp("^never$");
            }
            RunCli(args);
        }
    }

    Y_UNIT_TEST_F(RelativeDatabaseRootExclusions, TExportFixture) {
        for (const TString root : {"", ".", "reports", "reports/", "/test_database/tenant/reports", "table"}) {
            for (const auto& [nfs, excludeAll] : {std::pair{false, false}, {false, true}, {true, false}, {true, true}}) {
                const TString listRoot = root.empty() || root == "." ? TString(".") : root == "reports/" ? TString("reports") : root;
                Service<TSchemeImpl>().ExpectedDatabase = "tenant";
                Service<TSchemeImpl>().ExpectListDirectory(listRoot,
                    root == "table" ? Ydb::Scheme::Entry::TABLE : Ydb::Scheme::Entry::DIRECTORY);
                if (root != "table") {
                    Service<TSchemeImpl>().ExpectChild(listRoot, "keep", Ydb::Scheme::Entry::TABLE)
                        .ExpectChild(listRoot, "skip", Ydb::Scheme::Entry::TABLE);
                }
                auto& service = Service<TExportImpl>();
                service.ExpectBucket(TEST_BUCKET).ExpectS3Endpoint(TEST_S3_ENDPOINT)
                    .ExpectS3AccessKey("test-key").ExpectS3SecretKey("test-access-key")
                    .ExpectCommonSourcePrefix(root).ExpectCommonDstPrefix(nfs ? "/dst" : "dst")
                    .ExpectExcludeRegexp(excludeAll ? "^.*$" : "^skip$");
                if (root == "table") {
                    service.ExpectItem(".", nfs ? "" : "dst");
                } else {
                    service.ExpectItem("keep", nfs ? "" : "dst/keep")
                        .ExpectItem("skip", nfs ? "" : "dst/skip");
                }
                if (excludeAll) {
                    service.ReplyWithBadRequest("Nothing to export");
                    ExpectFail();
                }
                auto args = ExportArgs({"--exclude", excludeAll ? "^.*$" : "^skip$"}, "tenant", nfs);
                if (!root.empty()) {
                    args.insert(args.end(), {"--root-path", root});
                }
                TString error;
                RunCli(args, {}, {}, &error);
                if (excludeAll) {
                    UNIT_ASSERT_STRING_CONTAINS(error, "Nothing to export");
                }
            }
        }
    }

    Y_UNIT_TEST_F(ExplicitDirectoriesKeepOnlyListedChildren, TExportFixture) {
        const TString root = GetDatabase() + "/app";
        auto& scheme = Service<TSchemeImpl>();
        scheme.SupportExplicitItems = true;
        scheme.ExpectListDirectory(root)
            .ExpectChild(root, "archive", Ydb::Scheme::Entry::DIRECTORY)
            .ExpectChild(root, "orders", Ydb::Scheme::Entry::TABLE)
            .ExpectChild(root, "coord", Ydb::Scheme::Entry::COORDINATION_NODE)
            .ExpectChild(root, "replica", Ydb::Scheme::Entry::REPLICATION)
            .ExpectChild(root, "external", Ydb::Scheme::Entry::EXTERNAL_TABLE)
            .ExpectChild(root, "transfer", Ydb::Scheme::Entry::TRANSFER)
            .ExpectChild(root, "key", Ydb::Scheme::Entry::SECRET)
            .ExpectChild(root, "skip", Ydb::Scheme::Entry::TABLE)
            .ExpectListDirectory(root + "/archive");
        auto& service = Service<TExportImpl>();
        service.ExpectExplicitItems = true;
        service.ExpectBucket(TEST_BUCKET).ExpectS3Endpoint(TEST_S3_ENDPOINT)
            .ExpectS3AccessKey("test-key").ExpectS3SecretKey("test-access-key").ExpectCommonDstPrefix("dst")
            .ExpectItem(root, "target").ExpectItem(root + "/archive", "target/archive").ExpectItem(root + "/orders", "target/orders")
            .ExpectItem(root + "/coord", "target/coord");
        RunCli(ExportArgs({"--item", "src=app,dst=target", "--exclude", "/skip$"}));
    }

    Y_UNIT_TEST_F(ExplicitDirectoryAtBucketRoot, TExportFixture) {
        const TString root = GetDatabase() + "/app";
        auto& scheme = Service<TSchemeImpl>();
        scheme.SupportExplicitItems = true;
        scheme.ExpectListDirectory(root).ExpectChild(root, "orders", Ydb::Scheme::Entry::TABLE);
        auto& service = Service<TExportImpl>();
        service.ExpectExplicitItems = true;
        service.ExpectBucket(TEST_BUCKET).ExpectS3Endpoint(TEST_S3_ENDPOINT)
            .ExpectS3AccessKey("test-key").ExpectS3SecretKey("test-access-key")
            .ExpectItem(root, "/").ExpectItem(root + "/orders", "orders");
        RunCli({"-e", GetEndpoint(), "-d", GetDatabase(), "export", "s3",
            "--bucket", TEST_BUCKET, "--s3-endpoint", TEST_S3_ENDPOINT,
            "--access-key", "test-key", "--secret-key", "test-access-key", "--item", "src=app,dst=/"});
    }

    Y_UNIT_TEST_F(ExplicitSubtreeDefersAliasResolutionToServer, TExportFixture) {
        const TString root = GetDatabase() + "/app/export-reports/annual";
        auto& scheme = Service<TSchemeImpl>();
        scheme.SupportExplicitItems = true;
        scheme.ExpectListDirectory(root).ExpectChild(root, "orders", Ydb::Scheme::Entry::TABLE);
        auto& service = Service<TExportImpl>();
        service.ExpectExplicitItems = true;
        service.ExpectBucket(TEST_BUCKET).ExpectS3Endpoint(TEST_S3_ENDPOINT)
            .ExpectS3AccessKey("test-key").ExpectS3SecretKey("test-access-key").ExpectCommonDstPrefix("dst")
            .ExpectItem(root, "target").ExpectItem(root + "/orders", "target/orders");
        RunCli(ExportArgs({"--item", "src=app/export-reports/annual,dst=target", "--exclude", "never"}));
    }

    Y_UNIT_TEST_F(EmptyDirectoriesWithoutServerCapabilityUseClientSelection, TExportFixture) {
        Service<TSchemeImpl>().ExpectListDirectory(GetDatabase()).ExpectChild(GetDatabase(), "keep", Ydb::Scheme::Entry::TABLE);
        Service<TExportImpl>().ExpectBucket(TEST_BUCKET).ExpectS3Endpoint(TEST_S3_ENDPOINT)
            .ExpectS3AccessKey("test-key").ExpectS3SecretKey("test-access-key").ExpectCommonDstPrefix("dst")
            .ExpectItem(GetDatabase() + "/keep", "dst/keep");
        RunCli(ExportArgs({"--exclude", "skip"}));
    }

    Y_UNIT_TEST_F(DirectoryListingPropagatesAccessErrors, TExportFixture) {
        Service<TSchemeImpl>().ListDirectoryStatus = Ydb::StatusIds::UNAUTHORIZED;
        Service<TExportImpl>().ExpectNoExportCall();
        ExpectFail();
        TString stderrOutput;
        RunCli(ExportArgs({"--exclude", "skip"}), {}, {}, &stderrOutput);
        UNIT_ASSERT_STRING_CONTAINS(stderrOutput, "UNAUTHORIZED");
    }

    Y_UNIT_TEST_F(RelativeDatabaseEmptyExpansionDoesNotStartExport, TExportFixture) {
        for (const bool nfs : {false, true}) {
            Service<TSchemeImpl>().ExpectedDatabase = "tenant";
            Service<TSchemeImpl>().ExpectListDirectory("reports");
            Service<TExportImpl>().ExpectNoExportCall();
            ExpectFail();
            TString error;
            RunCli(ExportArgs({"--root-path", "reports", "--exclude", "^skip$"}, "tenant", nfs), {}, {}, &error);
            UNIT_ASSERT_STRING_CONTAINS(error, "No items to export");
        }
    }

    Y_UNIT_TEST_F(RelativeDatabaseDotIncludeExclusion, TExportFixture) {
        Service<TSchemeImpl>().ExpectedDatabase = "tenant";
        Service<TSchemeImpl>().ExpectListDirectory("reports/./private", Ydb::Scheme::Entry::TABLE);
        Service<TExportImpl>().ExpectBucket(TEST_BUCKET).ExpectS3Endpoint(TEST_S3_ENDPOINT)
            .ExpectS3AccessKey("test-key").ExpectS3SecretKey("test-access-key")
            .ExpectCommonSourcePrefix("reports").ExpectCommonDstPrefix("dst")
            .ExpectItem("private", "").ExpectExcludeRegexp("^private$")
            .ReplyWithBadRequest("Nothing to export");
        ExpectFail();
        TString error;
        RunCli(ExportArgs({"--root-path", "reports", "--include", "./private", "--exclude", "^private$"}, "tenant"), {}, {}, &error);
        UNIT_ASSERT_STRING_CONTAINS(error, "Nothing to export");
    }

    Y_UNIT_TEST_F(RelativeDatabaseAbsoluteIncludeExclusion, TExportFixture) {
        const TString source = GetDatabase() + "/tenant/reports/private";
        for (const auto& [nfs, root] : {std::pair<bool, TString>{false, "reports"}, {true, "reports"},
                                      {false, GetDatabase() + "/tenant/reports/priv"}, {true, GetDatabase() + "/tenant/reports/priv"}}) {
            Service<TSchemeImpl>().ExpectedDatabase = "tenant";
            Service<TSchemeImpl>().ExpectListDirectory(source, Ydb::Scheme::Entry::TABLE);
            Service<TExportImpl>().ExpectBucket(TEST_BUCKET).ExpectS3Endpoint(TEST_S3_ENDPOINT)
                .ExpectS3AccessKey("test-key").ExpectS3SecretKey("test-access-key")
                .ExpectCommonSourcePrefix(root).ExpectCommonDstPrefix(nfs ? "/dst" : "dst")
                .ExpectItem(source, "").ExpectExcludeRegexp("^private$");
            if (root == "reports") {
                Service<TExportImpl>().ReplyWithBadRequest("Nothing to export");
                ExpectFail();
            }
            RunCli(ExportArgs({"--root-path", root, "--include", source, "--exclude", "^private$"}, "tenant", nfs));
        }
    }

    Y_UNIT_TEST_F(RelativeDatabaseKeepsAbsoluteIncludeForServerExclusion, TExportFixture) {
        const TString source = GetDatabase() + "/tenant/reports/keep";
        const TString exclude = "^/|^skip$";
        for (const TString& root : {TString("reports"), GetDatabase() + "/tenant/./reports"}) {
            Service<TSchemeImpl>().ExpectedDatabase = "tenant";
            Service<TSchemeImpl>().ExpectListDirectory(source, Ydb::Scheme::Entry::TABLE)
                .ExpectListDirectory(root + "/skip", Ydb::Scheme::Entry::TABLE);
            Service<TExportImpl>().ExpectBucket(TEST_BUCKET).ExpectS3Endpoint(TEST_S3_ENDPOINT)
                .ExpectS3AccessKey("test-key").ExpectS3SecretKey("test-access-key")
                .ExpectCommonSourcePrefix(root).ExpectCommonDstPrefix("dst")
                .ExpectItem(source, "").ExpectItem("skip", "").ExpectExcludeRegexp(exclude);

            RunCli(ExportArgs({"--root-path", root, "--include", source, "--include", "skip",
                "--exclude", exclude}, "tenant"));
        }
    }

    Y_UNIT_TEST_F(RelativeDatabaseExclusionsKeepBackreferencesOnLegacyServer, TExportFixture) {
        const TString privateTable = GetDatabase() + "/tenant/reports/private-private";
        const TString scratchPattern = "(?<other>scratch)";
        const TString privatePattern = R"((?<name>private)-\1$)";
        Service<TSchemeImpl>().ExpectedDatabase = "tenant";
        Service<TSchemeImpl>().ExpectListDirectory(privateTable, Ydb::Scheme::Entry::TABLE)
            .ExpectListDirectory("reports/orders", Ydb::Scheme::Entry::TABLE);
        Service<TExportImpl>().ExpectBucket(TEST_BUCKET).ExpectS3Endpoint(TEST_S3_ENDPOINT)
            .ExpectS3AccessKey("test-key").ExpectS3SecretKey("test-access-key")
            .ExpectCommonSourcePrefix("reports").ExpectCommonDstPrefix("dst")
            .ExpectItem(privateTable, "").ExpectItem("orders", "")
            .ExpectExcludeRegexp(scratchPattern).ExpectExcludeRegexp(privatePattern)
            .ExpectExcludeRegexp("(*NO_START_OPT)(?!)")
            .ExpectLegacySelectedItem("orders");

        RunCli(ExportArgs({"--root-path", "reports", "--include", privateTable, "--include", "orders",
            "--exclude", scratchPattern, "--exclude", privatePattern}, "tenant"));
    }

    Y_UNIT_TEST_F(BadRequestDoesNotRetryWithTablesOnly, TExportFixture) {
        for (const bool nfs : {false, true}) {
            for (const bool includeTable : {false, true}) {
                for (const auto* message : {"Nothing to export", "Invalid export settings"}) {
                    Service<TSchemeImpl>().ExpectListDirectory(GetDatabase() + "/view", Ydb::Scheme::Entry::VIEW);
                    auto& service = Service<TExportImpl>();
                    service.ExpectCommonDstPrefix("/dst")
                        .ExpectItem(GetDatabase() + "/view", "")
                        .ReplyWithBadRequest(message);
                    TList<TString> args = {"-e", GetEndpoint(), "-d", GetDatabase(), "export"};
                    if (nfs) {
                        args.insert(args.end(), {"nfs", "--fs-path", "/dst"});
                    } else {
                        service.ExpectBucket(TEST_BUCKET).ExpectS3Endpoint(TEST_S3_ENDPOINT)
                            .ExpectS3AccessKey("test-key").ExpectS3SecretKey("test-access-key");
                        args.insert(args.end(), {"s3", "--destination-prefix", "/dst",
                            "--bucket", TEST_BUCKET, "--s3-endpoint", TEST_S3_ENDPOINT,
                            "--access-key", "test-key", "--secret-key", "test-access-key"});
                    }
                    args.insert(args.end(), {"--include", "view", "--exclude", "^never$"});
                    if (includeTable) {
                        Service<TSchemeImpl>().ExpectListDirectory(GetDatabase() + "/keep", Ydb::Scheme::Entry::TABLE);
                        service.ExpectItem(GetDatabase() + "/keep", "");
                        args.insert(args.end(), {"--include", "keep"});
                    }
                    ExpectFail();
                    RunCli(std::move(args));
                }
            }
        }
    }

    Y_UNIT_TEST_F(RejectEmptyExcludePattern, TExportFixture) {
        const TList<TString> cases[] = {{"--exclude", ""}, {"--exclude="}};
        for (bool nfs : {false, true}) {
            for (const auto& options : cases) {
                Service<TExportImpl>().ExpectNoExportCall();
                ExpectFail();
                TString error;
                RunCli(ExportArgs(options, "tenant", nfs), {}, {}, &error);
                UNIT_ASSERT_STRING_CONTAINS(error, "--exclude requires a non-empty pattern");
            }
        }
    }

    Y_UNIT_TEST_F(ExcludedNfsItemsDoNotStartExport, TExportFixture) {
        Service<TSchemeImpl>().ExpectListDirectory(GetDatabase())
            .ExpectChild(GetDatabase(), "skip", Ydb::Scheme::Entry::TABLE);
        Service<TExportImpl>().ExpectNoExportCall();
        ExpectFail();
        RunCli({"-e", GetEndpoint(), "-d", GetDatabase(), "export", "nfs",
            "--fs-path", "/dst", "--exclude", "skip"});
    }

    Y_UNIT_TEST_F(PassS3Parameters, TExportFixture) {
        const TString encryptionKey = "test-encryption-key";
        const TString encryptionKeyFile = EnvFile(encryptionKey, "export_encryption.key");

        Service<TExportImpl>()
            .ExpectBucket(TEST_BUCKET)
            .ExpectS3Endpoint(TEST_S3_ENDPOINT)
            .ExpectScheme(Ydb::Export::ExportToS3Settings::HTTP)
            .ExpectS3AccessKey("test-key")
            .ExpectS3SecretKey("test-access-key")
            .ExpectDescription("test export")
            .ExpectNumberOfRetries(42)
            .ExpectStorageClass(Ydb::Export::ExportToS3Settings::STANDARD_IA)
            .ExpectCompression("zstd-3")
            .ExpectDisableVirtualAddressing(true)
            .ExpectCommonSourcePrefix("/test_database/export-root")
            .ExpectCommonDstPrefix("common/prefix")
            .ExpectSymmetricEncryption("AES-128-GCM", encryptionKey)
            .ExpectIncludeIndexData(true);

        RunCli(
            {
                "-v",
                "-e", GetEndpoint(),
                "-d", GetDatabase(),
                "export", "s3",
                "--bucket", TEST_BUCKET,
                "--s3-endpoint", TEST_S3_ENDPOINT,
                "--scheme", "http",
                "--storage-class", "STANDARD_IA",
                "--access-key", "test-key",
                "--secret-key", "test-access-key",
                "--destination-prefix", "common/prefix",
                "--description", "test export",
                "--retries", "42",
                "--compression", "zstd-3",
                "--use-virtual-addressing", "false",
                "--root-path", "/test_database/export-root",
                "--encryption-algorithm", "AES-128-GCM",
                "--encryption-key-file", encryptionKeyFile,
                "--include-index-data", "true",
            }
        );
    }

    Y_UNIT_TEST_F(PassS3FileFormat, TExportFixture) {
        struct TTestCase {
            TList<TString> Options;
            TMaybe<ui32> RowGroupSize;
            TString Compression;
        };
        const TTestCase cases[] = {
            {{"--file-format", "csv"}, {}, {}},
            {{"--file-format", "parquet"}, 10000, {}},
            {{"--file-format", "parquet", "--parquet-row-group-size", "1", "--compression", "zstd-3"}, 1, "zstd-3"},
            {{"--file-format", "parquet", "--parquet-row-group-size", "10000000"}, 10000000, {}},
        };

        for (const auto& testCase : cases) {
            auto& service = Service<TExportImpl>()
                .ExpectBucket(TEST_BUCKET)
                .ExpectS3Endpoint(TEST_S3_ENDPOINT)
                .ExpectS3AccessKey("test-key")
                .ExpectS3SecretKey("test-access-key")
                .ExpectCommonDstPrefix("dst")
                .ExpectCompression(testCase.Compression);
            if (testCase.RowGroupSize) {
                service.ExpectParquet(*testCase.RowGroupSize);
            }

            auto args = ExportArgs(testCase.Options);
            args.insert(args.end(), {"--format", "proto-json-base64"});
            const auto output = RunCli(std::move(args));
            NJson::TJsonValue operation;
            UNIT_ASSERT(NJson::ReadJsonTree(output, &operation, true));
            UNIT_ASSERT_VALUES_EQUAL(operation["id"].GetStringSafe(), "ydb://export/6?id=1&kind=s3");
        }
    }

    Y_UNIT_TEST_F(RejectInvalidS3FileFormatOptions, TExportFixture) {
        struct TTestCase {
            TList<TString> Options;
            THashMap<TString, TString> Env;
            TString Error;
        };
        const TString keyFile = EnvFile("test-encryption-key", "parquet-export.key");
        const TTestCase cases[] = {
            {{"--file-format", "tsv"}, {}, "file-format"},
            {{"--file-format"}, {}, "file-format"},
            {{"--parquet-row-group-size", "1"}, {}, "--parquet-row-group-size"},
            {{"--file-format", "csv", "--parquet-row-group-size", "1"}, {}, "--parquet-row-group-size"},
            {{"--file-format", "parquet", "--parquet-row-group-size", "0"}, {}, "--parquet-row-group-size"},
            {{"--file-format", "parquet", "--parquet-row-group-size", "10000001"}, {}, "--parquet-row-group-size"},
            {{"--file-format", "parquet", "--parquet-row-group-size=-1"}, {}, "Unexpected symbol"},
            {{"--file-format", "parquet", "--parquet-row-group-size", "abc"}, {}, "Unexpected symbol"},
            {{"--file-format", "parquet", "--parquet-row-group-size", "4294967296"}, {}, "Integer overflow"},
            {{"--file-format", "parquet", "--parquet-row-group-size"}, {}, "parquet-row-group-size"},
            {{"--file-format", "parquet", "--encryption-algorithm", "AES-128-GCM"}, {}, "incompatible with YDB backup encryption"},
            {{"--file-format", "parquet", "--encryption-key-file", keyFile}, {}, "incompatible with YDB backup encryption"},
            {{"--file-format", "parquet"},
                {{"YDB_ENCRYPTION_KEY", "31323334353637383930313233343536"}}, "incompatible with YDB backup encryption"},
            {{"--file-format", "parquet"},
                {{"YDB_ENCRYPTION_KEY_FILE", keyFile}}, "incompatible with YDB backup encryption"},
        };

        for (const auto& testCase : cases) {
            Service<TExportImpl>().ExpectNoExportCall();
            ExpectFail();
            TString error;
            RunCli(ExportArgs(testCase.Options), testCase.Env, {}, &error);
            UNIT_ASSERT_STRING_CONTAINS(error, testCase.Error);
        }
    }

    Y_UNIT_TEST_F(PassItems, TExportFixture) {
        Service<TExportImpl>()
            .ExpectBucket(TEST_BUCKET)
            .ExpectS3Endpoint(TEST_S3_ENDPOINT)
            .ExpectS3AccessKey("test-key")
            .ExpectS3SecretKey("test-access-key")
            .ExpectCommonSourcePrefix("root/path")
            .ExpectCommonDstPrefix("dest/prefix")
            .ExpectItem("/test_database/root/path/path", "")
            .ExpectItem("/test_database/root/path/srcpath", "dstpath");

        RunCli(
            {
                "-v",
                "-e", GetEndpoint(),
                "-d", GetDatabase(),
                "export", "s3",
                "--bucket", TEST_BUCKET,
                "--s3-endpoint", TEST_S3_ENDPOINT,
                "--access-key", "test-key",
                "--secret-key", "test-access-key",
                "--root-path", "root/path",
                "--destination-prefix", "dest/prefix",
                "--item", "src=srcpath,dst=dstpath",
                "--include", "path",
            }
        );
    }

    Y_UNIT_TEST_F(CommonDestinationPrefixWithoutItems, TExportFixture) {
        // The main use case: export the whole database recursively
        {
            Service<TExportImpl>()
                .ExpectBucket(TEST_BUCKET)
                .ExpectS3Endpoint(TEST_S3_ENDPOINT)
                .ExpectS3AccessKey("test-key")
                .ExpectS3SecretKey("test-access-key")
                .ExpectCommonDstPrefix("dst");

            RunCli(
                {
                    "-v",
                    "-e", GetEndpoint(),
                    "-d", GetDatabase(),
                    "export", "s3",
                    "--bucket", TEST_BUCKET,
                    "--s3-endpoint", TEST_S3_ENDPOINT,
                    "--access-key", "test-key",
                    "--secret-key", "test-access-key",
                    "--destination-prefix", "dst",
                }
            );
        }

        const TString encryptionKey = "test-encryption-key";
        const TString encryptionKeyFile = EnvFile(encryptionKey, "encryption.key");

        {
            Service<TExportImpl>()
                .ExpectBucket(TEST_BUCKET)
                .ExpectS3Endpoint(TEST_S3_ENDPOINT)
                .ExpectS3AccessKey("test-key")
                .ExpectS3SecretKey("test-access-key")
                .ExpectCommonDstPrefix("dst")
                .ExpectSymmetricEncryption("AES-128-GCM", encryptionKey);

            RunCli(
                {
                    "-v",
                    "-e", GetEndpoint(),
                    "-d", GetDatabase(),
                    "export", "s3",
                    "--bucket", TEST_BUCKET,
                    "--s3-endpoint", TEST_S3_ENDPOINT,
                    "--access-key", "test-key",
                    "--secret-key", "test-access-key",
                    "--destination-prefix", "dst",
                    "--encryption-algorithm", "AES-128-GCM",
                    "--encryption-key-file", encryptionKeyFile,
                }
            );
        }
    }

    Y_UNIT_TEST_F(ApplyExcludeClientFilter, TExportFixture) {
        Service<TSchemeImpl>()
            .ExpectListDirectory("/test_database/export-root")
            .ExpectChild("/test_database/export-root", "keep", Ydb::Scheme::Entry::TABLE)
            .ExpectChild("/test_database/export-root", "skip", Ydb::Scheme::Entry::TABLE)
            .ExpectChild("/test_database/export-root", "nested", Ydb::Scheme::Entry::DIRECTORY)
            .ExpectListDirectory("/test_database/export-root/nested")
            .ExpectChild("/test_database/export-root/nested", "keep_nested", Ydb::Scheme::Entry::TABLE);

        Service<TExportImpl>()
            .ExpectBucket(TEST_BUCKET)
            .ExpectS3Endpoint(TEST_S3_ENDPOINT)
            .ExpectS3AccessKey("test-key")
            .ExpectS3SecretKey("test-access-key")
            .ExpectCommonSourcePrefix("/test_database/export-root")
            .ExpectCommonDstPrefix("dst")
            .ExpectItem("/test_database/export-root/keep", "dst/keep")
            .ExpectItem("/test_database/export-root/nested/keep_nested", "dst/nested/keep_nested");

        RunCli(
            {
                "-v",
                "-e", GetEndpoint(),
                "-d", GetDatabase(),
                "export", "s3",
                "--bucket", TEST_BUCKET,
                "--s3-endpoint", TEST_S3_ENDPOINT,
                "--access-key", "test-key",
                "--secret-key", "test-access-key",
                "--root-path", "/test_database/export-root",
                "--destination-prefix", "dst",
                "--exclude", "skip",
            }
        );
    }

    Y_UNIT_TEST_QUAD_F(ApplyAnchoredExcludePathsDuringClientExpansion, IsNfs, UseDbPath, TExportFixture) {
        const TString root = UseDbPath ? GetDatabase() : GetDatabase() + "/export-root";
        const TString nested = root + "/nested";
        Service<TSchemeImpl>()
            .ExpectListDirectory(root)
            .ExpectChild(root, "table", Ydb::Scheme::Entry::TABLE)
            .ExpectChild(root, "nested", Ydb::Scheme::Entry::DIRECTORY)
            .ExpectListDirectory(nested)
            .ExpectChild(nested, "table", Ydb::Scheme::Entry::TABLE)
            .ExpectChild(nested, "skip", Ydb::Scheme::Entry::TABLE);

        auto& exportService = Service<TExportImpl>();
        if constexpr (!IsNfs) {
            exportService.ExpectBucket(TEST_BUCKET)
                .ExpectS3Endpoint(TEST_S3_ENDPOINT)
                .ExpectS3AccessKey("test-key")
                .ExpectS3SecretKey("test-access-key");
        }
        exportService.ExpectCommonSourcePrefix(UseDbPath ? TString{} : root)
            .ExpectCommonDstPrefix(IsNfs ? "/dst" : "dst")
            .ExpectItem(nested + "/table", IsNfs ? "" : "dst/nested/table");

        TList<TString> options = {"--exclude", "^table$", "--exclude", "^nested/skip$"};
        if constexpr (!UseDbPath) {
            // The filter sees only the portion of the path below the export root.
            options.insert(options.end(), {"--root-path", root, "--exclude", "export-root/"});
        }
        RunCli(ExportArgs(options, /* database */ "", IsNfs));
    }

    Y_UNIT_TEST_F(ApplyFullPathExcludesOutsideRootPath, TExportFixture) {
        const TString root = GetDatabase() + "/backup";
        const TString outsideRoot = GetDatabase() + "/other/table";
        const TString outsideExcluded = GetDatabase() + "/other/skip";
        // backup-old shares the string prefix with its sibling backup.
        const TString samePrefix = root + "-old/table";
        Service<TSchemeImpl>()
            .ExpectListDirectory(root + "/table", Ydb::Scheme::Entry::TABLE)
            .ExpectListDirectory(outsideRoot, Ydb::Scheme::Entry::TABLE)
            .ExpectListDirectory(outsideExcluded, Ydb::Scheme::Entry::TABLE)
            .ExpectListDirectory(samePrefix, Ydb::Scheme::Entry::TABLE);
        Service<TExportImpl>()
            .ExpectCommonSourcePrefix(root)
            .ExpectCommonDstPrefix("/dst")
            .ExpectItem(outsideRoot, /* dstPrefix */ "")
            .ExpectItem(samePrefix, /* dstPrefix */ "");

        RunCli(ExportArgs({"--root-path", "backup", "--include", "table",
            "--include", outsideRoot, "--item", "src=" + outsideExcluded + ",dst=skip", "--include", samePrefix,
            "--exclude", "^(table|other/table|-old/table)$", "--exclude", "^/.*/other/skip$"},
            /* database */ "", /* nfs */ true));
    }

    Y_UNIT_TEST_F(ApplyAnchoredExcludeWithAbsoluteAndRelativeRootPaths, TExportFixture) {
        const TString root = GetDatabase() + "/backup";
        const TString nested = root + "/nested";
        // Each spelling must resolve to the absolute root before listing and export.
        const TString rootPaths[] = {"backup", "backup/", root + "//"};
        for (const auto& rootPath : rootPaths) {
            Service<TSchemeImpl>()
                .ExpectListDirectory(root)
                .ExpectChild(root, "table", Ydb::Scheme::Entry::TABLE)
                .ExpectChild(root, "nested", Ydb::Scheme::Entry::DIRECTORY)
                .ExpectListDirectory(nested)
                .ExpectChild(nested, "table", Ydb::Scheme::Entry::TABLE);

            Service<TExportImpl>()
                .ExpectCommonSourcePrefix(root)
                .ExpectCommonDstPrefix("/dst")
                .ExpectItem(nested + "/table", /* dstPrefix */ "");

            RunCli(ExportArgs({"--root-path", rootPath, "--exclude", "^table$"}, /* database */ "", /* nfs */ true));
        }
    }

    Y_UNIT_TEST_F(RejectRootPathThatNormalizesToEmpty, TExportFixture) {
        for (const TString root : {"/", "//", "/./"}) {
            Service<TSchemeImpl>()
                .ExpectListDirectory(GetDatabase())
                .ExpectChild(GetDatabase(), "keep", Ydb::Scheme::Entry::TABLE)
                .ExpectChild(GetDatabase(), "skip", Ydb::Scheme::Entry::TABLE);
            Service<TExportImpl>().ExpectNoExportCall();
            ExpectFail();

            RunCli(ExportArgs({"--root-path", root, "--exclude", "^skip$"}));
        }
    }

    Y_UNIT_TEST_F(PassRootPathUnchangedForServerExpansion, TExportFixture) {
        for (const TString& root : {TString("/"), GetDatabase().substr(1) + "/backup"}) {
            Service<TExportImpl>()
                .ExpectBucket(TEST_BUCKET)
                .ExpectS3Endpoint(TEST_S3_ENDPOINT)
                .ExpectS3AccessKey("test-key")
                .ExpectS3SecretKey("test-access-key")
                .ExpectCommonSourcePrefix(root)
                .ExpectCommonDstPrefix("dst");

            RunCli(ExportArgs({"--root-path", root}));
        }
    }

    Y_UNIT_TEST_F(ExportWithTwoLeadingSlashesInRootPath, TExportFixture) {
        // Resolving a relative --item source uses the normalized root even without --exclude.
        const TString root = GetDatabase() + "/backup";
        const TString keep = root + "/keep";
        Service<TSchemeImpl>().ExpectListDirectory(keep, Ydb::Scheme::Entry::TABLE);
        Service<TExportImpl>()
            .ExpectBucket(TEST_BUCKET)
            .ExpectS3Endpoint(TEST_S3_ENDPOINT)
            .ExpectS3AccessKey("test-key")
            .ExpectS3SecretKey("test-access-key")
            .ExpectCommonSourcePrefix(root)
            .ExpectItem(keep, "keep");

        RunCli({
            "-e", GetEndpoint(), "-d", GetDatabase(), "export", "s3",
            "--bucket", TEST_BUCKET, "--s3-endpoint", TEST_S3_ENDPOINT,
            "--access-key", "test-key", "--secret-key", "test-access-key",
            "--root-path", "/" + root, "--item", "src=keep,dst=keep",
        });
    }

    Y_UNIT_TEST_F(ExportWithRepeatedSlashesInDatabasePath, TExportFixture) {
        const TString database = GetDatabase() + "//tenant";
        const TString root = GetDatabase() + "/tenant/backup";
        Service<TSchemeImpl>().ExpectedDatabase = database;
        Service<TSchemeImpl>()
            .ExpectListDirectory(root + "/keep", Ydb::Scheme::Entry::TABLE)
            .ExpectListDirectory(root + "/other", Ydb::Scheme::Entry::TABLE);
        Service<TExportImpl>()
            .ExpectBucket(TEST_BUCKET)
            .ExpectS3Endpoint(TEST_S3_ENDPOINT)
            .ExpectS3AccessKey("test-key")
            .ExpectS3SecretKey("test-access-key")
            .ExpectCommonSourcePrefix(root)
            .ExpectItem(root + "/keep", "keep")
            .ExpectItem(root + "/other", "other");

        RunCli({
            "-e", GetEndpoint(), "-d", database, "export", "s3",
            "--bucket", TEST_BUCKET, "--s3-endpoint", TEST_S3_ENDPOINT,
            "--access-key", "test-key", "--secret-key", "test-access-key",
            "--root-path", "backup", "--item", "src=keep,dst=keep",
            "--item", "src=" + database + "/backup/other,dst=other",
        });
    }

    Y_UNIT_TEST_QUAD_F(ApplyRootRelativeExcludesToItems, IsNfs, AlsoInclude, TExportFixture) {
        const TString root = GetDatabase() + "/backup";
        const TString live = root + "/live";
        auto& schemeService = Service<TSchemeImpl>();
        schemeService
            .ExpectListDirectory(live)
            .ExpectChild(live, "orders", Ydb::Scheme::Entry::TABLE)
            .ExpectChild(live, "skip", Ydb::Scheme::Entry::TABLE);

        auto& exportService = Service<TExportImpl>();
        if constexpr (!IsNfs) {
            exportService.ExpectBucket(TEST_BUCKET)
                .ExpectS3Endpoint(TEST_S3_ENDPOINT)
                .ExpectS3AccessKey("test-key")
                .ExpectS3SecretKey("test-access-key");
        }
        exportService.ExpectCommonSourcePrefix(root)
            .ExpectCommonDstPrefix(IsNfs ? "/dst" : "dst")
            .ExpectItem(live + "/orders", "renamed/orders");

        // The relative source path controls filtering even when the item changes the destination.
        TList<TString> options = {"--root-path", "backup", "--item", "src=live,dst=renamed",
            "--exclude", "^live/skip$", "--exclude", "^" + live + "/orders$"};
        if constexpr (AlsoInclude) {
            // Selecting the excluded table again does not add it back to the export.
            schemeService.ExpectListDirectory(live + "/skip", Ydb::Scheme::Entry::TABLE);
            options.insert(options.end(), {"--include", "live/skip"});
        }
        RunCli(ExportArgs(options, /* database */ "", IsNfs));
    }

    Y_UNIT_TEST_F(ExcludeTableAtExportRootWithEmptyRelativePath, TExportFixture) {
        const TString root = GetDatabase() + "/table";
        Service<TSchemeImpl>().ExpectListDirectory(root, Ydb::Scheme::Entry::TABLE);
        Service<TExportImpl>().ExpectNoExportCall();
        ExpectFail();
        RunCli(ExportArgs({"--root-path", root, "--exclude", "^$"}));
    }

    Y_UNIT_TEST_F(SkipNotExportableItems, TExportFixture) {
        Service<TSchemeImpl>()
            .ExpectListDirectory("/test_database/export-root")
            .ExpectChild("/test_database/export-root", "keep", Ydb::Scheme::Entry::TABLE)
            .ExpectChild("/test_database/export-root", "omit", Ydb::Scheme::Entry::TABLE)
            .ExpectChild("/test_database/export-root", "omitted_column", Ydb::Scheme::Entry::COLUMN_TABLE)
            .ExpectChild("/test_database/export-root", "kept_column", Ydb::Scheme::Entry::COLUMN_TABLE)
            .ExpectChild("/test_database/export-root", "replica", Ydb::Scheme::Entry::TABLE)
            .ExpectChild("/test_database/export-root", "both", Ydb::Scheme::Entry::TABLE)
            .ExpectChild("/test_database/export-root", "false_attributes", Ydb::Scheme::Entry::TABLE)
            .ExpectChild("/test_database/export-root", "topic", Ydb::Scheme::Entry::TOPIC)
            .ExpectChild("/test_database/export-root", "omitted_view", Ydb::Scheme::Entry::VIEW)
            .ExpectChild("/test_database/export-root", "kept_view", Ydb::Scheme::Entry::VIEW);

        Service<TTableImpl>()
            .SetTableAttribute("/test_database/export-root/omit", "__omit_backup", "true")
            .SetTableAttribute("/test_database/export-root/omitted_column", "__omit_backup", "true")
            .SetTableAttribute("/test_database/export-root/replica", "__async_replica", "true")
            .SetTableAttribute("/test_database/export-root/both", "__async_replica", "true")
            .SetTableAttribute("/test_database/export-root/both", "__omit_backup", "true")
            .SetTableAttribute("/test_database/export-root/false_attributes", "__async_replica", "false")
            .SetTableAttribute("/test_database/export-root/false_attributes", "__omit_backup", "false");

        Service<TExportImpl>()
            .ExpectBucket(TEST_BUCKET)
            .ExpectS3Endpoint(TEST_S3_ENDPOINT)
            .ExpectS3AccessKey("test-key")
            .ExpectS3SecretKey("test-access-key")
            .ExpectItem("/test_database/export-root/keep", "dst/keep")
            .ExpectItem("/test_database/export-root/kept_column", "dst/kept_column")
            .ExpectItem("/test_database/export-root/false_attributes", "dst/false_attributes")
            .ExpectItem("/test_database/export-root/topic", "dst/topic")
            .ExpectItem("/test_database/export-root/omitted_view", "dst/omitted_view")
            .ExpectItem("/test_database/export-root/kept_view", "dst/kept_view");

        RunCli(
            {
                "-v",
                "-e", GetEndpoint(),
                "-d", GetDatabase(),
                "export", "s3",
                "--bucket", TEST_BUCKET,
                "--s3-endpoint", TEST_S3_ENDPOINT,
                "--access-key", "test-key",
                "--secret-key", "test-access-key",
                "--item", "src=export-root,dst=dst",
            }
        );
    }

    Y_UNIT_TEST_F(DoNotStartPartialExportWhenTableAttributesAreInaccessible, TExportFixture) {
        const TString root = GetDatabase() + "/reports";
        Service<TSchemeImpl>()
            .ExpectListDirectory(root)
            .ExpectChild(root, "orders", Ydb::Scheme::Entry::TABLE)
            .ExpectChild(root, "payments", Ydb::Scheme::Entry::TABLE);
        Service<TTableImpl>().DeniedPath = root + "/payments";
        Service<TExportImpl>().ExpectNoExportCall();
        ExpectFail();
        TString error;
        RunCli(ExportArgs({"--include", "reports", "--exclude", "^scratch$"}), {}, {}, &error);
        UNIT_ASSERT_STRING_CONTAINS(error, "Access denied to " + root + "/payments");
    }

    Y_UNIT_TEST_F(ExcludeClientFilterFailsWhenAllItemsFilteredOut, TExportFixture) {
        Service<TSchemeImpl>()
            .ExpectListDirectory("/test_database/export-root")
            .ExpectChild("/test_database/export-root", "skip1", Ydb::Scheme::Entry::TABLE)
            .ExpectChild("/test_database/export-root", "skip2", Ydb::Scheme::Entry::TABLE);
        Service<TExportImpl>().ExpectNoExportCall();

        ExpectFail();
        RunCli(
            {
                "-v",
                "-e", GetEndpoint(),
                "-d", GetDatabase(),
                "export", "s3",
                "--bucket", TEST_BUCKET,
                "--s3-endpoint", TEST_S3_ENDPOINT,
                "--access-key", "test-key",
                "--secret-key", "test-access-key",
                "--root-path", "/test_database/export-root",
                "--destination-prefix", "dst",
                "--exclude", "skip",
            }
        );
    }

    Y_UNIT_TEST_F(PassEncryptionKey, TExportFixture) {
        // An incomplete configuration must never silently start an unencrypted export.
        const TString keyFile = EnvFile("encryption-key", "key");
        auto reject = [&](const TList<TString>& options, const TString& message) {
            Service<TExportImpl>().ExpectNoExportCall();
            ExpectFail();
            TString error;
            RunCli(ExportArgs(options), {}, {}, &error);
            UNIT_ASSERT_STRING_CONTAINS(error, message);
        };
        reject({"--encryption-algorithm", "AES-128-GCM"}, "No encryption key provided");
        reject({"--encryption-key-file", keyFile}, "No encryption algorithm provided");

        {
            Service<TExportImpl>()
                .ExpectBucket(TEST_BUCKET)
                .ExpectS3Endpoint(TEST_S3_ENDPOINT)
                .ExpectS3AccessKey("test-key")
                .ExpectS3SecretKey("test-access-key")
                .ExpectCommonDstPrefix("dest/prefix")
                .ExpectSymmetricEncryption("ChaCha20-Poly1305", "1234567890");

            RunCli(
                {
                    "-v",
                    "-e", GetEndpoint(),
                    "-d", GetDatabase(),
                    "export", "s3",
                    "--bucket", TEST_BUCKET,
                    "--s3-endpoint", TEST_S3_ENDPOINT,
                    "--access-key", "test-key",
                    "--secret-key", "test-access-key",
                    "--destination-prefix", "dest/prefix",
                    "--encryption-algorithm", "ChaCha20-Poly1305",
                },
                {
                    {"YDB_ENCRYPTION_KEY", "31323334353637383930"} // Hex
                }
            );
        }

        {
            Service<TExportImpl>()
                .ExpectBucket(TEST_BUCKET)
                .ExpectS3Endpoint(TEST_S3_ENDPOINT)
                .ExpectS3AccessKey("test-key")
                .ExpectS3SecretKey("test-access-key")
                .ExpectCommonDstPrefix("dest/prefix")
                .ExpectSymmetricEncryption("AES-256-GCM", "encryption-key");

            RunCli(
                {
                    "-v",
                    "-e", GetEndpoint(),
                    "-d", GetDatabase(),
                    "export", "s3",
                    "--bucket", TEST_BUCKET,
                    "--s3-endpoint", TEST_S3_ENDPOINT,
                    "--access-key", "test-key",
                    "--secret-key", "test-access-key",
                    "--destination-prefix", "dest/prefix",
                    "--encryption-algorithm", "AES-256-GCM",
                },
                {
                    {"YDB_ENCRYPTION_KEY_FILE", keyFile}
                }
            );
        }

        {
            Service<TExportImpl>()
                .ExpectBucket(TEST_BUCKET)
                .ExpectS3Endpoint(TEST_S3_ENDPOINT)
                .ExpectS3AccessKey("test-key")
                .ExpectS3SecretKey("test-access-key")
                .ExpectCommonDstPrefix("dest/prefix")
                .ExpectSymmetricEncryption("AES-128-GCM", "encryption-key");

            RunCli(
                {
                    "-v",
                    "-e", GetEndpoint(),
                    "-d", GetDatabase(),
                    "export", "s3",
                    "--bucket", TEST_BUCKET,
                    "--s3-endpoint", TEST_S3_ENDPOINT,
                    "--access-key", "test-key",
                    "--secret-key", "test-access-key",
                    "--destination-prefix", "dest/prefix",
                    "--encryption-algorithm", "AES-128-GCM",
                    "--encryption-key-file", keyFile,
                }
            );
        }
    }

    Y_UNIT_TEST_F(SelectAwsParameters, TExportFixture) {
        EnvHomeFile(".aws/credentials", R"(
            [default]
            aws_access_key_id = default-test-key
            aws_secret_access_key = default-test-access-key

            [test-profile]
            aws_access_key_id = test-key
            aws_secret_access_key = test-access-key
        )");

        {
            Service<TExportImpl>()
                .ExpectBucket(TEST_BUCKET)
                .ExpectS3Endpoint(TEST_S3_ENDPOINT)
                .ExpectS3AccessKey("default-test-key")
                .ExpectS3SecretKey("default-test-access-key")
                .ExpectCommonDstPrefix("common/prefix");

            RunCli(
                {
                    "-v",
                    "-e", GetEndpoint(),
                    "-d", GetDatabase(),
                    "export", "s3",
                    "--bucket", TEST_BUCKET,
                    "--s3-endpoint", TEST_S3_ENDPOINT,
                    "--destination-prefix", "common/prefix",
                }
            );
        }

        {
            Service<TExportImpl>()
                .ExpectBucket(TEST_BUCKET)
                .ExpectS3Endpoint(TEST_S3_ENDPOINT)
                .ExpectS3AccessKey("test-key")
                .ExpectS3SecretKey("test-access-key")
                .ExpectCommonDstPrefix("common/prefix");

            RunCli(
                {
                    "-v",
                    "-e", GetEndpoint(),
                    "-d", GetDatabase(),
                    "export", "s3",
                    "--bucket", TEST_BUCKET,
                    "--s3-endpoint", TEST_S3_ENDPOINT,
                    "--aws-profile", "test-profile",
                    "--destination-prefix", "common/prefix",
                }
            );
        }

        {
            Service<TExportImpl>()
                .ExpectBucket(TEST_BUCKET)
                .ExpectS3Endpoint(TEST_S3_ENDPOINT)
                .ExpectS3AccessKey("test-key")
                .ExpectS3SecretKey("test-access-key")
                .ExpectCommonDstPrefix("common/prefix");

            RunCli(
                {
                    "-v",
                    "-e", GetEndpoint(),
                    "-d", GetDatabase(),
                    "export", "s3",
                    "--bucket", TEST_BUCKET,
                    "--s3-endpoint", TEST_S3_ENDPOINT,
                    "--destination-prefix", "common/prefix",
                },
                {
                    {"AWS_PROFILE", "test-profile"},
                }
            );
        }

        {
            Service<TExportImpl>()
                .ExpectBucket(TEST_BUCKET)
                .ExpectS3Endpoint(TEST_S3_ENDPOINT)
                .ExpectS3AccessKey("opt-test-key")
                .ExpectS3SecretKey("opt-test-access-key")
                .ExpectCommonDstPrefix("common/prefix");

            RunCli(
                {
                    "-v",
                    "-e", GetEndpoint(),
                    "-d", GetDatabase(),
                    "export", "s3",
                    "--bucket", TEST_BUCKET,
                    "--s3-endpoint", TEST_S3_ENDPOINT,
                    "--access-key", "opt-test-key",
                    "--secret-key", "opt-test-access-key",
                    "--destination-prefix", "common/prefix",
                }
            );
        }

        {
            Service<TExportImpl>()
                .ExpectBucket(TEST_BUCKET)
                .ExpectS3Endpoint(TEST_S3_ENDPOINT)
                .ExpectS3AccessKey("env-test-key")
                .ExpectS3SecretKey("env-test-access-key")
                .ExpectCommonDstPrefix("common/prefix");

            RunCli(
                {
                    "-v",
                    "-e", GetEndpoint(),
                    "-d", GetDatabase(),
                    "export", "s3",
                    "--bucket", TEST_BUCKET,
                    "--s3-endpoint", TEST_S3_ENDPOINT,
                    "--destination-prefix", "common/prefix",
                },
                {
                    {"AWS_ACCESS_KEY_ID", "env-test-key"},
                    {"AWS_SECRET_ACCESS_KEY", "env-test-access-key"},
                }
            );
        }
    }
}
