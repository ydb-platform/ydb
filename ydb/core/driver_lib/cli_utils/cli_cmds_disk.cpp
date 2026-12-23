#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_tools.h>
#include <ydb/core/blobstorage/pdisk/metadata/blobstorage_pdisk_metadata.h>
#include <ydb/core/util/random.h>
#include <ydb/public/lib/ydb_cli/common/colors.h>
#include "cli.h"
#include "cli_cmds.h"
#include <ydb/core/protos/blobstorage_distributed_config.pb.h>
#include <google/protobuf/text_format.h>
#include <google/protobuf/util/json_util.h>
#include <ydb/core/blobstorage/nodewarden/distconf.h>

namespace NKikimr {
namespace NDriverClient {

namespace {

NPDisk::TMainKey MakeMetadataMainKey(const TVector<NPDisk::TKey>& keys) {
    NPDisk::TMainKey mainKey;
    for (const auto& key : keys) {
        mainKey.Keys.push_back(key);
    }
    mainKey.Initialize();
    return mainKey;
}

void PrintDiskOpenError(const TString& path, const TString& details) {
    if (details.Contains("Permission denied")) {
        Cerr << "Cannot open disk '" << path << "': permission denied." << Endl;
        Cerr << "Try running the command with sudo." << Endl;
        return;
    }

    if (details.Contains("No such file or directory")) {
        Cerr << "Cannot open disk '" << path << "': no such file or directory." << Endl;
        Cerr << "Check that <PATH> points to an existing disk device." << Endl;
        return;
    }

    if (details.Contains("can't flock") || details.Contains("Resource temporarily unavailable")) {
        Cerr << "Cannot lock disk '" << path << "': the disk is already in use." << Endl;
        Cerr << "Stop YDB or any other process using this disk, then try again." << Endl;
        return;
    }

    Cerr << "Failed to clear YDB metadata from disk '" << path << "': " << details << Endl;
}

} // anonymous namespace

class TClientCommandDiskInfo : public TClientCommand {
public:
    TClientCommandDiskInfo()
        : TClientCommand("info", {}, "Get info about disk")
    {}

    bool IsVerbose;
    bool LockDevice;
    TVector<NPDisk::TKey> MainKeyTmp; // required for .AppendTo()
    NPDisk::TMainKey MainKey;
    TString Path;

    virtual void Config(TConfig& config) override {
        TClientCommand::Config(config);
        IsVerbose = false;
        LockDevice = false;
        MainKeyTmp = {};
        config.SetFreeArgsNum(1);
        SetFreeArgTitle(0, "<PATH>", "Disk path");
        config.Opts->AddLongOption('k', "main-key", "encryption main-key to use while reading").RequiredArgument("NUM")
            .Optional().AppendTo(&MainKeyTmp); // TODO: make required
        config.Opts->AddLongOption("master-key", "obsolete: use main-key").RequiredArgument("NUM")
            .Optional().AppendTo(&MainKeyTmp); // TODO: remove after migration
        config.Opts->AddLongOption('v', "verbose", "output detailed information for debugging").Optional()
            .StoreTrue(&IsVerbose);
        config.Opts->AddLongOption('l', "lock", "lock device before reading disk info").Optional()
            .StoreTrue(&LockDevice);
    }

    virtual void Parse(TConfig& config) override {
        TClientCommand::Parse(config);
        Path = config.ParseResult->GetFreeArgs()[0];
        // TODO: remove after master->main key migration
        bool hasMainOption = config.ParseResult->Has("main-key");
        bool hasMasterOption = config.ParseResult->Has("master-key");
        bool hasKOption = config.ParseResult->Has('k');
        if (!hasMainOption && !hasMasterOption && !hasKOption)
            ythrow yexception() << "missing main-key param";

        MainKey = {};
        for (auto& key : MainKeyTmp) {
            MainKey.Keys.push_back(key);
        }
    }

    virtual int Run(TConfig&) override {
        TPDiskInfo info;
        bool isOk = ReadPDiskFormatInfo(Path, MainKey, info, LockDevice);
        if (isOk) {
            Cout << "Version: " << info.Version << Endl;
            Cout << "DiskSize: " << info.DiskSize << Endl;
            Cout << "SectorSizeBytes: " << info.SectorSizeBytes << Endl;
            Cout << "UserAccessibleChunkSizeBytes: " << info.UserAccessibleChunkSizeBytes << Endl;
            Cout << "RawChunkSizeBytes: " << info.RawChunkSizeBytes << Endl;
            Cout << "Guid: " << info.DiskGuid << Endl;
            Cout << "Timestamp: " << info.Timestamp.ToString() << Endl;
            Cout << "FormatFlags: " << info.FormatFlags << Endl;
            Cout << "TextMessage: " << info.TextMessage << Endl;
            if (IsVerbose) {
                Cout << Endl;
                Cout << "SysLogSectorCount: " << info.SysLogSectorCount << Endl;
                Cout << "SystemChunkCount: " << info.SystemChunkCount << Endl;
                Cout << Endl;
                Cout << "sysLogSectorInfo: " << Endl;
                ui32 sectors = info.SectorInfo.size();
                ui32 lines = (sectors + 5) / 6;
                ui32 nonceReversalCount = 0;
                for (ui32 line = 0; line < lines; ++line) {
                    for (ui32 column = 0; column < 6; ++column) {
                        ui32 idx = line + column * lines;
                        if (idx < sectors) {
                            bool isSeq = (info.SectorInfo[idx].Nonce >= info.SectorInfo[(sectors + idx - 1) % sectors].Nonce);
                            if (!isSeq) {
                                nonceReversalCount++;
                            }
                            Cout << Sprintf("[%03" PRIu32 "v%" PRIu64 " n%010" PRIu64 "%s%s]", idx,
                                    info.SectorInfo[idx].Version, info.SectorInfo[idx].Nonce,
                                    (isSeq ? "  " : "N-"),
                                    (info.SectorInfo[idx].IsCrcOk ? "  " : "C-"));
                        }
                    }
                    Cout << Endl;
                }
                Cout << Endl;
                Cout << "nonceReversalCount: " << nonceReversalCount << Endl;
            }
            return 0;
        } else {
            Cerr << "Could not read disk format info"
                << " Path = " << Path
                << " ErrorReason = " << info.ErrorReason
                << Endl;
            return 1;
        }
    }
};

class TClientCommandDiskFormat : public TClientCommand {
public:
    TClientCommandDiskFormat()
        : TClientCommand("format", {}, "Format local disk")
    {}

    TString Path;
    NSize::TSize DiskSize;
    NSize::TSize ChunkSize;
    NSize::TSize PhysicalChunkSize;
    NSize::TSize SectorSize;
    ui64 Guid;
    TVector<NPDisk::TKey> MainKeyTmp;
    TString TextMessage;
    bool IsErasureEncode;

    virtual void Config(TConfig& config) override {
        TClientCommand::Config(config);
        MainKey = {};
        DiskSize = 0;
        ChunkSize = 128 << 20;
        PhysicalChunkSize = 0;
        SectorSize = 4 << 10;
        Guid = 0;
        IsErasureEncode = false;
        config.SetFreeArgsNum(1);
        SetFreeArgTitle(0, "<PATH>", "Disk path");
        config.Opts->AddLongOption('d', "disk-size", "disk size to set (supports K/M/G/T suffixes, 0 to autodetect, default = 0)\n"
            "kikimr needs disk of at least 16 GiB, disk must be large enough to contain at least 100 chunks")
            .OptionalArgument("BYTES").StoreResult(&DiskSize);
        config.Opts->AddLongOption('c', "chunk-size", "chunk size to set (supports K/M/G/T suffixes, default = 128M)\n"
            "kikimr needs chunks of at least 32 MiB, but was designed to work with 128 MiB chunks in mind.\n"
            "It is not recommended to format disks with more than 64000 chunks.")
            .OptionalArgument("BYTES").StoreResult(&ChunkSize);
        config.Opts->AddLongOption("physical-chunk-size", "physical chunk size to set (supports K/M/G/T suffixes)\n"
            "unlike --chunk-size, this is the space a chunk occupies on the device, including the per-sector\n"
            "PDisk metadata; the user-accessible size is derived from it and is slightly smaller.\n"
            "Mutually exclusive with --chunk-size, must be a multiple of 2 MiB and of the sector size.")
            .OptionalArgument("BYTES").StoreResult(&PhysicalChunkSize);
        config.Opts->AddLongOption('s', "sector-size", "sector size to set (suppords K/M/G/T suffixes, default = 4k)\n"
            "you must specify here the actual sector size of the physical device!")
            .OptionalArgument("BYTES").StoreResult(&SectorSize);
        config.Opts->AddLongOption('g', "guid", "guid to set while formatting").RequiredArgument("NUM").Required()
            .StoreResult(&Guid);
        config.Opts->AddLongOption('k', "main-key", "encryption main-key to set while formatting.\n"
            "Make sure you use the same master key when you format your pdisks and when you run kikimr.")
            .RequiredArgument("NUM").Optional().AppendTo(&MainKeyTmp);
        config.Opts->AddLongOption("master-key", "obsolete: user main-key")
            .RequiredArgument("NUM").Optional().AppendTo(&MainKeyTmp);
        config.Opts->AddLongOption('t', "text-message", "text message to store in format sector (up to 4000 characters long)")
            .OptionalArgument("STR").Optional().StoreResult(&TextMessage);
        config.Opts->AddLongOption('e', "erasure-encode", "erasure-encode data to recover from single-sector failures")
            .Optional().StoreTrue(&IsErasureEncode);

        config.Opts->SetCmdLineDescr("\n\n"
            "Kikimr was designed to work with large block-devices, like 4 TiB HDDs and 1 TiB SSDs\n"
            "It will work with files, but don't expect good performance.\n"
            "If you still want to run kikimr with a tiny file, specify --disk-size 17179869184 --chunk-size 33554432");
    }

    NPDisk::TKey ChunkKey;
    NPDisk::TKey LogKey;
    NPDisk::TKey SysLogKey;
    NPDisk::TMainKey MainKey;

    virtual void Parse(TConfig& config) override {
        TClientCommand::Parse(config);
        Path = config.ParseResult->GetFreeArgs()[0];
        SafeEntropyPoolRead(&ChunkKey, sizeof(NKikimr::NPDisk::TKey));
        SafeEntropyPoolRead(&LogKey, sizeof(NKikimr::NPDisk::TKey));
        SafeEntropyPoolRead(&SysLogKey, sizeof(NKikimr::NPDisk::TKey));
        bool hasMainOption = config.ParseResult->Has("main-key");
        bool hasMasterOption = config.ParseResult->Has("master-key");
        bool hasKOption = config.ParseResult->Has('k');
        if (!hasMainOption && !hasMasterOption && !hasKOption)
            ythrow yexception() << "missing main-key param";

        if (config.ParseResult->Has("physical-chunk-size") &&
                (config.ParseResult->Has("chunk-size") || config.ParseResult->Has('c'))) {
            ythrow yexception() << "chunk-size and physical-chunk-size are mutually exclusive";
        }
        if (config.ParseResult->Has("physical-chunk-size") &&
                (!PhysicalChunkSize || PhysicalChunkSize.GetValue() > Max<ui32>())) {
            ythrow yexception() << "physical-chunk-size must be non-zero and fit in uint32, got "
                << PhysicalChunkSize.GetValue();
        }

        for (auto& key : MainKeyTmp) {
            MainKey.Keys.push_back(key);
        }
    }

    virtual int Run(TConfig&) override {
        TFormatOptions options;
        options.IsErasureEncodeUserLog = IsErasureEncode;
        if (PhysicalChunkSize) {
            options.PhysicalChunkSizeBytes = static_cast<ui32>(PhysicalChunkSize.GetValue());
        }
        FormatPDisk(Path, DiskSize, SectorSize, ChunkSize, Guid, ChunkKey, LogKey, SysLogKey,
                MainKey.Keys.back(), TextMessage, options);
        return 0;
    }
};

class TClientCommandDiskObliterate : public TClientCommand {
public:
    TClientCommandDiskObliterate()
        : TClientCommand("obliterate", {}, "Clear YDB metadata from the disk, so YDB can format the disk again on startup")
    {}

    TString Path;

    virtual void Config(TConfig& config) override {
        TClientCommand::Config(config);
        config.SetFreeArgsNum(1);
        SetFreeArgTitle(0, "<PATH>", "Path to the block device");
    }

    void Prepare(TConfig& config) override {
        config.ArgsSettings = TConfig::TArgSettings();
        Opts.SetHelpCommandVerbosityLevel(config.HelpCommandVerbosityLevel);
        config.Opts = &Opts;
        Config(config);
        SetCustomUsage(config);
        try {
            SaveParseResult(config);
        } catch (const NLastGetopt::TUsageException& e) {
            const TString message = e.what();
            if (!message.Contains("free args")) {
                throw;
            }

            if (config.ArgC <= 1) {
                Cerr << "Missing required argument <PATH>." << Endl << Endl;
            } else {
                Cerr << "Specify exactly one disk device path." << Endl << Endl;
            }

            config.PrintHelpAndExit();
        }
        config.ParseResult = ParseResult.get();
        Parse(config);
    }

    void SetCustomUsage(TConfig& config) override {
        TStringBuilder fullName;
        for (const auto& parent : config.ParentCommands) {
            fullName << parent.Name << " ";
        }
        fullName << config.ArgV[0] << " <PATH>";
        config.Opts->SetCustomUsage(fullName);
    }

    virtual void Parse(TConfig& config) override {
        TClientCommand::Parse(config);
        Path = config.ParseResult->GetFreeArgs()[0];
    }

    virtual int Run(TConfig&) override {
        try {
            ObliterateDisk(Path);
        } catch (const yexception& e) {
            PrintDiskOpenError(Path, e.what());
            return 1;
        }
        return 0;
    }
};

class TClientCommandDiskMetadataRead : public TClientCommand {
public:
    TClientCommandDiskMetadataRead()
        : TClientCommand("read", {}, "Read PDisk metadata")
    {}

    TString Path;
    TVector<NPDisk::TKey> MainKeyTmp;
    NPDisk::TMainKey MainKey;
    TString CommittedYamlPath;
    TString ProposedYamlPath;
    bool JsonOut = false;

    void Config(TConfig& config) override {
        TClientCommand::Config(config);
        config.SetFreeArgsNum(1);
        SetFreeArgTitle(0, "<PATH>", "PDisk device path");
        config.Opts->AddLongOption('k', "main-key", "Encryption main-key to use while reading metadata").RequiredArgument("NUM")
            .Optional().AppendTo(&MainKeyTmp);
        config.Opts->AddLongOption("committed-yaml", "Extract CommittedStorageConfig.ConfigComposite to file")
            .Optional().RequiredArgument("PATH").StoreResult(&CommittedYamlPath);
        config.Opts->AddLongOption("proposed-yaml", "Extract ProposedStorageConfig.ConfigComposite to file")
            .Optional().RequiredArgument("PATH").StoreResult(&ProposedYamlPath);
        config.Opts->AddLongOption("json", "Print metadata as JSON to stdout")
            .Optional().StoreTrue(&JsonOut);
    }

    void Parse(TConfig& config) override {
        TClientCommand::Parse(config);
        Path = config.ParseResult->GetFreeArgs()[0];
        MainKey = MakeMetadataMainKey(MainKeyTmp);
    }

    int Run(TConfig& /*config*/) override {
        const bool requestedYaml = !CommittedYamlPath.empty() || !ProposedYamlPath.empty();

        std::optional<NKikimrBlobStorage::TPDiskMetadataRecord> metadata;
        try {
            metadata = ReadPDiskMetadata(Path, MainKey);
        } catch (const yexception& ex) {
            Cerr << "Failed to read PDisk metadata from '" << Path << "': " << ex.what() << Endl;
            return EXIT_FAILURE;
        }

        if (!metadata || metadata->ByteSizeLong() == 0) {
            const char* message = metadata ? "PDisk metadata is empty: " : "No PDisk metadata found: ";
            if (requestedYaml) {
                Cerr << message << Path << "; requested YAML files were not written" << Endl;
                return EXIT_FAILURE;
            }
            if (JsonOut) {
                Cout << "{}" << Endl;
            } else {
                Cout << message << Path << Endl;
            }
            return EXIT_SUCCESS;
        }
        const auto& rec = *metadata;

        auto decomposeToFile = [&](const TString& outPath, const char* label, auto getComposite, bool hasComposite) -> bool {
            if (outPath.empty()) {
                return true;
            }
            if (!hasComposite) {
                Cerr << label << " not found" << Endl;
                return false;
            }
            TString yaml;
            if (auto err = NStorage::DecomposeConfig(getComposite(), &yaml, nullptr, nullptr)) {
                Cerr << "Failed to extract " << label << " YAML: " << *err << Endl;
                return false;
            }
            try {
                TUnbufferedFileOutput out(outPath);
                out.Write(yaml.data(), yaml.size());
            } catch (const yexception& ex) {
                Cerr << "Failed to write YAML file '" << outPath << "': " << ex.what() << Endl;
                return false;
            }
            return true;
        };

        if (!decomposeToFile(CommittedYamlPath, "CommittedStorageConfig.ConfigComposite",
                [&]{ return rec.GetCommittedStorageConfig().GetConfigComposite(); },
                rec.HasCommittedStorageConfig() && rec.GetCommittedStorageConfig().HasConfigComposite())) {
            return EXIT_FAILURE;
        }
        if (!decomposeToFile(ProposedYamlPath, "ProposedStorageConfig.ConfigComposite",
                [&]{ return rec.GetProposedStorageConfig().GetConfigComposite(); },
                rec.HasProposedStorageConfig() && rec.GetProposedStorageConfig().HasConfigComposite())) {
            return EXIT_FAILURE;
        }

        if (JsonOut) {
            using namespace google::protobuf::util;
            TString json;
            JsonPrintOptions opts;
            opts.preserve_proto_field_names = true;
            auto st = MessageToJsonString(rec, &json, opts);
            if (!st.ok()) {
                Cerr << "Could not serialize metadata to JSON: " << st.ToString() << Endl;
                return EXIT_FAILURE;
            }
            Cout << json << Endl;
            return EXIT_SUCCESS;
        }

        if (!requestedYaml) {
            TString text;
            if (!google::protobuf::TextFormat::PrintToString(rec, &text)) {
                Cerr << "Could not serialize metadata to text" << Endl;
                return EXIT_FAILURE;
            }
            Cout << text;
        }

        return EXIT_SUCCESS;
    }
};

class TClientCommandDiskMetadataWrite : public TClientCommand {
public:
    TClientCommandDiskMetadataWrite()
        : TClientCommand("write", {}, "Write PDisk metadata from proto or JSON")
    {}

    TString Path;
    TString ProtoFile;
    TString JsonFile;
    TString CommittedYamlPath;
    TString ProposedYamlPath;
    TString ConfirmVotersPath;
    TVector<NPDisk::TKey> MainKeyTmp;
    NPDisk::TMainKey MainKey;
    bool ClearProposed = false;
    bool ValidateCfg = false;
    bool AutoPrev = false;
    bool DryRun = false;

    void Config(TConfig& config) override {
        TClientCommand::Config(config);
        config.SetFreeArgsNum(1);
        SetFreeArgTitle(0, "<PATH>", "PDisk device path");
        config.Opts->AddLongOption("from-proto", "Read TPDiskMetadataRecord from text-proto file")
            .Optional().RequiredArgument("PATH").StoreResult(&ProtoFile);
        config.Opts->AddLongOption("from-json", "Read TPDiskMetadataRecord from JSON file")
            .Optional().RequiredArgument("PATH").StoreResult(&JsonFile);
        config.Opts->AddLongOption("committed-yaml",
            "YAML file for CommittedStorageConfig.ConfigComposite. With voting enabled, stop and isolate all static group "
            "voters together. Keep them stopped until every disk has been updated and verified. "
            "Recovery requires stable voting membership and no pending switch to or from voting. "
            "Use the same unedited dump and corrected YAML on every static group disk. The new generation follows the "
            "highest commit or proposal in the dump. This discards accepted changes, including potentially acknowledged "
            "updates. Collect --dry-run output from every voter for --confirm-voters")
            .Optional().RequiredArgument("PATH").StoreResult(&CommittedYamlPath);
        config.Opts->AddLongOption("confirm-voters", "File containing one --dry-run output line per voter for --committed-yaml")
            .Optional().RequiredArgument("PATH").StoreResult(&ConfirmVotersPath);
        config.Opts->AddLongOption("proposed-yaml",
            "YAML file for ProposedStorageConfig.ConfigComposite. With voting enabled, stage a forced Replace on one "
            "stopped voter using its own dump. On restart the root must still have the same base and obtain quorum")
            .Optional().RequiredArgument("PATH").StoreResult(&ProposedYamlPath);
        config.Opts->AddLongOption("clear-proposed", "Clear ProposedStorageConfig before writing")
            .Optional().StoreTrue(&ClearProposed);
        config.Opts->AddLongOption("validate-config", "Validate storage configs before writing")
            .Optional().StoreTrue(&ValidateCfg);
        config.Opts->AddLongOption("dry-run", "Check voting metadata recovery without writing")
            .Optional().StoreTrue(&DryRun);
        config.Opts->AddLongOption("auto-prev", "Record the current committed configuration as the parent when applying new committed-yaml")
            .Optional().StoreTrue(&AutoPrev);
        config.Opts->AddLongOption('k', "main-key", "Encryption main-key to use for metadata operations").RequiredArgument("NUM")
            .Optional().AppendTo(&MainKeyTmp);
    }

    void Parse(TConfig& config) override {
        TClientCommand::Parse(config);
        Path = config.ParseResult->GetFreeArgs()[0];
        MainKey = MakeMetadataMainKey(MainKeyTmp);
    }

    int Run(TConfig& /*config*/) override {
        const bool hasProto = !ProtoFile.empty();
        const bool hasJson  = !JsonFile.empty();
        if (hasProto == hasJson) {
            Cerr << "Specify exactly one of --from-proto or --from-json" << Endl;
            return EXIT_FAILURE;
        }
        const TString& inputPath = hasProto ? ProtoFile : JsonFile;

        TString data;
        try {
            data = TUnbufferedFileInput(inputPath).ReadAll();
        } catch (const yexception& ex) {
            Cerr << "Failed to read input file '" << inputPath << "': " << ex.what() << Endl;
            return EXIT_FAILURE;
        }
        NKikimrBlobStorage::TPDiskMetadataRecord rec;
        bool parsed = false;
        if (hasProto) {
            parsed = google::protobuf::TextFormat::ParseFromString(data, &rec);
        } else {
            auto st = google::protobuf::util::JsonStringToMessage(std::string(data.data(), data.size()), &rec);
            parsed = st.ok();
            if (!st.ok()) {
                Cerr << "JSON parse error: " << st.ToString() << Endl;
            }
        }
        if (!parsed) {
            Cerr << "Failed to parse TPDiskMetadataRecord from '" << inputPath << "'" << Endl;
            return EXIT_FAILURE;
        }

        const bool voting = NStorage::IsVotingConfig(rec.GetCommittedStorageConfig());
        if (!ConfirmVotersPath.empty() && (!voting || CommittedYamlPath.empty() || DryRun)) {
            Cerr << "--confirm-voters is only for writing --committed-yaml in voting mode" << Endl;
            return EXIT_FAILURE;
        }
        if (voting && (!CommittedYamlPath.empty() || !ProposedYamlPath.empty())) {
            if ((!CommittedYamlPath.empty() && !ProposedYamlPath.empty()) || ClearProposed || AutoPrev) {
                Cerr << "Choose --proposed-yaml or --committed-yaml without other metadata edits" << Endl;
                return EXIT_FAILURE;
            }
            try {
                const bool propose = !ProposedYamlPath.empty();
                const auto mode = propose ? NPDisk::ERecoveryMode::Propose : NPDisk::ERecoveryMode::Commit;
                const auto yaml = TUnbufferedFileInput(propose ? ProposedYamlPath : CommittedYamlPath).ReadAll();
                const auto confirmations = ConfirmVotersPath.empty() ? TString() : TUnbufferedFileInput(ConfirmVotersPath).ReadAll();
                Cout << NPDisk::RecoverPDiskMetadata(Path, rec, MainKey, yaml, mode, DryRun, confirmations) << Endl;
                return EXIT_SUCCESS;
            } catch (const std::exception& ex) {
                Cerr << ex.what() << Endl;
                return EXIT_FAILURE;
            }
        }
        if (DryRun) {
            Cerr << "--dry-run requires a voting metadata dump and --proposed-yaml or --committed-yaml" << Endl;
            return EXIT_FAILURE;
        }

        if (rec.HasAcceptedBallot() && (ClearProposed || !ProposedYamlPath.empty() || !CommittedYamlPath.empty())) {
            Cerr << "Cannot use --clear-proposed, --proposed-yaml or --committed-yaml with an accepted ballot" << Endl;
            return EXIT_FAILURE;
        }
        if (rec.HasPromisedBallot() && !ProposedYamlPath.empty()) {
            Cerr << "Cannot use --proposed-yaml with a promised ballot" << Endl;
            return EXIT_FAILURE;
        }

        auto applyYaml = [&](const TString& path, const char* label, auto* cfg) -> bool {
            if (path.empty()) {
                return true;
            }
            TString yaml;
            try {
                yaml = TUnbufferedFileInput(path).ReadAll();
            } catch (const yexception& ex) {
                Cerr << "Failed to read " << label << " YAML file '" << path << "': " << ex.what() << Endl;
                return false;
            }
            if (auto err = NStorage::TDistributedConfigKeeper::UpdateConfigComposite(*cfg, yaml, TString(""))) {
                Cerr << "Failed to pack " << label << " YAML: " << *err << Endl;
                return false;
            }
            return true;
        };

        if (AutoPrev && !CommittedYamlPath.empty() && rec.HasCommittedStorageConfig()) {
            auto& committed = *rec.MutableCommittedStorageConfig();
            NStorage::SetStorageConfigParent(committed, committed);
        }

        if (!CommittedYamlPath.empty()) {
            if (!applyYaml(CommittedYamlPath, "committed", rec.MutableCommittedStorageConfig())) {
                return EXIT_FAILURE;
            }
        }
        if (!ProposedYamlPath.empty()) {
            if (!applyYaml(ProposedYamlPath, "proposed", rec.MutableProposedStorageConfig())) {
                return EXIT_FAILURE;
            }
        }

        if (ClearProposed) {
            rec.ClearProposedStorageConfig();
        }

        if (ValidateCfg) {
            if (rec.HasCommittedStorageConfig()) {
                if (auto err = NStorage::ValidateConfig(rec.GetCommittedStorageConfig())) {
                    Cerr << "CommittedStorageConfig validation failed: " << *err << Endl;
                    return EXIT_FAILURE;
                }
            }
            if (rec.HasProposedStorageConfig()) {
                if (auto err = NStorage::ValidateConfig(rec.GetProposedStorageConfig())) {
                    Cerr << "ProposedStorageConfig validation failed: " << *err << Endl;
                    return EXIT_FAILURE;
                }
            }
        }

        try {
            WritePDiskMetadata(Path, rec, MainKey, !CommittedYamlPath.empty());
            Cout << "OK" << Endl;
            return EXIT_SUCCESS;
        } catch (const yexception& ex) {
            Cerr << ex.what() << Endl;
            return EXIT_FAILURE;
        }
    }
};

class TClientCommandDiskMetadataClean : public TClientCommand {
public:
    TClientCommandDiskMetadataClean()
        : TClientCommand("clean", {}, "Clean PDisk metadata")
    {}

    TString Path;
    TVector<NPDisk::TKey> MainKeyTmp;
    NPDisk::TMainKey MainKey;

    void Config(TConfig& config) override {
        TClientCommand::Config(config);
        config.SetFreeArgsNum(1);
        SetFreeArgTitle(0, "<PATH>", "PDisk device path");
        config.Opts->AddLongOption('k', "main-key", "Encryption main-key to use while cleaning metadata")
            .RequiredArgument("NUM").Optional().AppendTo(&MainKeyTmp);
    }

    void Parse(TConfig& config) override {
        TClientCommand::Parse(config);
        Path = config.ParseResult->GetFreeArgs()[0];
        MainKey = MakeMetadataMainKey(MainKeyTmp);
    }

    int Run(TConfig& /*config*/) override {
        try {
            CleanPDiskMetadata(Path, MainKey);
            Cout << "PDisk metadata cleaned: " << Path << Endl;
            return EXIT_SUCCESS;
        } catch (const yexception& ex) {
            Cerr << ex.what() << Endl;
            return EXIT_FAILURE;
        }
    }
};

class TClientCommandDiskMetadata : public TClientCommandTree {
public:
    TClientCommandDiskMetadata()
        : TClientCommandTree("metadata", {}, "PDisk metadata management")
    {
        AddCommand(std::make_unique<TClientCommandDiskMetadataRead>());
        AddCommand(std::make_unique<TClientCommandDiskMetadataWrite>());
        AddCommand(std::make_unique<TClientCommandDiskMetadataClean>());
    }
};

class TClientCommandDisk : public TClientCommandTree {
public:
    TClientCommandDisk()
        : TClientCommandTree("disk", {}, "Disk management")
    {
        AddCommand(std::make_unique<TClientCommandDiskInfo>());
        AddCommand(std::make_unique<TClientCommandDiskFormat>());
        AddCommand(std::make_unique<TClientCommandDiskObliterate>());
        AddHiddenCommand(std::make_unique<TClientCommandDiskMetadata>());
    }
};

std::unique_ptr<TClientCommand> CreateClientCommandDisk() {
    return std::make_unique<TClientCommandDisk>();
}

}
}
