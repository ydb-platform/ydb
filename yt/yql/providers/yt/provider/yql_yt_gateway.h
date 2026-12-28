#pragma once

#include "yql_yt_table.h"
#include "yql_yt_table_desc.h"

#include <yt/yql/providers/yt/common/yql_yt_settings.h>
#include <yt/yql/providers/yt/lib/full_capture/yql_yt_full_capture.h>
#include <yt/yql/providers/yt/lib/row_spec/yql_row_spec.h>
#include <yt/yql/providers/yt/lib/temp_files/temp_files.h>
#include <yt/yql/providers/yt/lib/yt_token_resolver/yt_token_resolver.h>

#include <yql/providers/stat/uploader/yql_stat_uploader.h>

#include <yql/essentials/providers/common/gateway/yql_provider_gateway.h>
#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/yql_data_provider.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/core/yql_execution.h>
#include <yql/essentials/core/file_storage/storage.h>
#include <yql/essentials/minikql/runtime_settings/runtime_settings.h>
#include <yql/essentials/public/langver/yql_langver.h>

#include <yt/cpp/mapreduce/interface/common.h>

#include <library/cpp/time_provider/time_provider.h>
#include <library/cpp/random_provider/random_provider.h>
#include <library/cpp/yson/node/node.h>
#include <library/cpp/yson/public.h>
#include <library/cpp/threading/future/future.h>

#include <util/generic/ptr.h>
#include <util/generic/typetraits.h>
#include <util/generic/string.h>
#include <util/generic/hash.h>
#include <util/generic/maybe.h>
#include <util/generic/vector.h>

#include <utility>

namespace NYql {

class TYtClusterConfig;

namespace NCommon {
    class TMkqlCallableCompilerBase;
}

class IYtGateway : public TThrRefBase {
public:
    using TPtr = TIntrusivePtr<IYtGateway>;

#define OPTION_FIELD_METHODS(type, name)                        \
    public:                                                     \
    TSelf& name(TTypeTraits<type>::TFuncParam arg##name)& {     \
        name##_ = arg##name;                                    \
        return *this;                                           \
    }                                                           \
    TSelf&& name(TTypeTraits<type>::TFuncParam arg##name)&& {   \
        name##_ = arg##name;                                    \
        return std::move(*this);                                \
    }                                                           \
    TTypeTraits<type>::TFuncParam name() const {                \
        return name##_;                                         \
    }                                                           \
    type& name() {                                              \
        return name##_;                                         \
    }

#define OPTION_FIELD(type, name)                                \
    private:                                                    \
    type name##_;                                               \
    OPTION_FIELD_METHODS(type, name)

#define OPTION_FIELD_DEFAULT(type, name, def)                   \
    private:                                                    \
    type name##_ = def;                                         \
    OPTION_FIELD_METHODS(type, name)


    //////////////////////////////////////////////////////////////

    using TSecureParams = THashMap<TString, TString>;

    //////////////////////////////////////////////////////////////

    struct TCommonOptions {
        TString SessionId_;

        TCommonOptions(const TString& sessionId)
            : SessionId_(sessionId)
        {
        }

        const TString& SessionId() const {
            return SessionId_;
        }
    };

    //////////////////////////////////////////////////////////////

    struct TOpenSessionOptions : public TCommonOptions {
        using TSelf = TOpenSessionOptions;

        TOpenSessionOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TString, UserName)
        OPTION_FIELD(TOperationProgressWriter, ProgressWriter)
        OPTION_FIELD(TYqlOperationOptions, OperationOptions)
        OPTION_FIELD(TCredentials::TPtr, Credentials)
        OPTION_FIELD(TIntrusivePtr<IRandomProvider>, RandomProvider)
        OPTION_FIELD(TIntrusivePtr<ITimeProvider>, TimeProvider)
        OPTION_FIELD(TStatWriter, StatWriter)
        OPTION_FIELD_DEFAULT(bool, CreateOperationTracker, true)
        OPTION_FIELD_DEFAULT(TQContext, QContext, {})
        OPTION_FIELD_DEFAULT(IYtFullCapture::TPtr, FullCapture, nullptr)
        OPTION_FIELD(TSecureTmpStatePtr, UseSecureTmp)
        OPTION_FIELD(TString, MrJobLabel)
    };

    //////////////////////////////////////////////////////////////

    struct TCloseSessionOptions : public TCommonOptions {
        using TSelf = TCloseSessionOptions;

        TCloseSessionOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }
    };

    //////////////////////////////////////////////////////////////

    struct TCleanupSessionOptions : public TCommonOptions {
        using TSelf = TCleanupSessionOptions;

        TCleanupSessionOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }
    };

    //////////////////////////////////////////////////////////////

    struct TFinalizeOptions : public TCommonOptions {
        using TSelf = TFinalizeOptions;

        TFinalizeOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TYtSettings::TConstPtr, Config)
        OPTION_FIELD_DEFAULT(bool, Abort, false)
        OPTION_FIELD_DEFAULT(bool, DetachSnapshotTxs, false)
        OPTION_FIELD_DEFAULT(bool, CommitDumpTxs, false)
    };

    struct TFinalizeResult : public NCommon::TOperationResult {
    };

    //////////////////////////////////////////////////////////////

    struct TCanonizeReq {
        using TSelf = TCanonizeReq;

        OPTION_FIELD(TString, Cluster)
        OPTION_FIELD(TString, Path)
        OPTION_FIELD(TPosition, Pos)
    };

    struct TCanonizePathsOptions : public TCommonOptions {
        using TSelf = TCanonizePathsOptions;

        TCanonizePathsOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TVector<TCanonizeReq>, Paths)
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
    };

    struct TCanonizedPath {
        TString Path;
        TMaybe<TVector<TString>> Columns;
        TMaybe<TVector<NYT::TReadRange>> Ranges;
        TMaybe<TString> AdditionalAttributes;
    };

    struct TCanonizePathsResult: public NCommon::TOperationResult {
        TVector<TCanonizedPath> Data;
    };

    //////////////////////////////////////////////////////////////

    struct TTableReq {
        using TSelf = TTableReq;

        OPTION_FIELD(TString, Cluster)
        OPTION_FIELD(TString, Table)
        OPTION_FIELD_DEFAULT(bool, LockOnly, false)
        OPTION_FIELD(TYtTableIntents, Intents)
        OPTION_FIELD_DEFAULT(ui32, InferSchemaRows, 0)
        OPTION_FIELD_DEFAULT(bool, ForceInferSchema, false)
        OPTION_FIELD_DEFAULT(bool, Anonymous, false)
        OPTION_FIELD_DEFAULT(bool, IgnoreYamrDsv, false)
        OPTION_FIELD_DEFAULT(bool, IgnoreWeakSchema, false)
    };

    struct TGetTableInfoOptions : public TCommonOptions {
        using TSelf = TGetTableInfoOptions;

        TGetTableInfoOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TVector<TTableReq>, Tables)
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
        OPTION_FIELD_DEFAULT(bool, ReadOnly, false)
        OPTION_FIELD_DEFAULT(bool, PassiveExecution, false)
        OPTION_FIELD_DEFAULT(ui32, Epoch, 0)
    };

    struct TTableInfoResult: public NCommon::TOperationResult {
        struct TTableData {
            TYtTableMetaInfo::TPtr Meta;
            TYtTableStatInfo::TPtr Stat;
            bool WriteLock = false;
            bool SymlinkLock = false;
            bool ReferenceLock = false;
        };
        TVector<TTableData> Data;
    };

    struct TTableStatResult: public NCommon::TOperationResult {
        TYtTableStatInfo::TPtr Data;
    };

    //////////////////////////////////////////////////////////////

    struct TTableRangeOptions : public TCommonOptions {
        using TSelf = TTableRangeOptions;

        TTableRangeOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TString, Cluster)
        OPTION_FIELD(TString, Prefix)
        OPTION_FIELD_DEFAULT(const TExprNode*, Filter, nullptr)
        OPTION_FIELD_DEFAULT(TExprContext*, ExprCtx, nullptr)
        OPTION_FIELD(TString, Suffix)
        OPTION_FIELD(TUserDataTable, UserDataBlocks)
        OPTION_FIELD(TUdfModulesTable, UdfModules)
        OPTION_FIELD(IUdfResolver::TPtr, UdfResolver)
        OPTION_FIELD_DEFAULT(NKikimr::NUdf::EValidateMode, UdfValidateMode, NKikimr::NUdf::EValidateMode::None)
        OPTION_FIELD(TMaybe<ui32>, PublicId)
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
        OPTION_FIELD(TString, OptLLVM)
        OPTION_FIELD(TString, OperationHash)
        OPTION_FIELD(TMaybe<TString>, OutputHash)
        OPTION_FIELD(TPosition, Pos)
        OPTION_FIELD(TSecureParams, SecureParams)
        OPTION_FIELD_DEFAULT(NUdf::ELogLevel, RuntimeLogLevel, NUdf::ELogLevel::Info)
        OPTION_FIELD_DEFAULT(TLangVersion, LangVer, UnknownLangVersion)
        OPTION_FIELD_DEFAULT(TRuntimeSettings::TConstPtr, RuntimeSettings, MakeRuntimeSettings())
        OPTION_FIELD_DEFAULT(NKikimr::NUdf::EBridgeMode, BridgeMode, NKikimr::NUdf::EBridgeMode::None)
        OPTION_FIELD_DEFAULT(TString, BridgeBinaryPath, TString())
    };

    struct TTableRangeResult : public NCommon::TOperationResult {
        TVector<TCanonizedPath> Tables;
    };

    //////////////////////////////////////////////////////////////

    struct TFolderOptions : public TCommonOptions {
        using TSelf = TFolderOptions;

        TFolderOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TString, Cluster)
        OPTION_FIELD(TString, Prefix)
        OPTION_FIELD(TSet<TString>, Attributes)
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
        OPTION_FIELD(TPosition, Pos)
    };

    struct TBatchFolderOptions : public TCommonOptions {
        using TSelf = TBatchFolderOptions;

        TBatchFolderOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        struct TFolderPrefixAttrs {
            TString Prefix;
            TSet<TString> AttrKeys;
        };

        OPTION_FIELD(TString, Cluster)
        OPTION_FIELD(TVector<TFolderPrefixAttrs>, Folders)
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
        OPTION_FIELD(TPosition, Pos)
    };

    struct TBatchFolderResult : public NCommon::TOperationResult {
        struct TFolderItem {
            TString Path;
            TString Type;
            NYT::TNode Attributes;

        };
        TVector<TFolderItem> Items;
    };

    struct TSerializedFolderItem {
    };

    struct TFolderResult : public NCommon::TOperationResult {
        struct TFolderItem {
            TString Path;
            TString Type;
            TString Attributes;

            auto operator<=>(const TFolderItem&) const = default;
        };
        std::variant<TVector<TFolderItem>, TFileLinkPtr> ItemsOrFileLink;
    };

    //////////////////////////////////////////////////////////////

    struct TResolveOptions : public TCommonOptions {
        using TSelf = TResolveOptions;

        TResolveOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        struct TItemWithReqAttrs {
            TBatchFolderResult::TFolderItem Item;
            TSet<TString> AttrKeys;
        };

        OPTION_FIELD(TString, Cluster)
        OPTION_FIELD(TVector<TItemWithReqAttrs>, Items)
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
        OPTION_FIELD(TPosition, Pos)
    };

    //////////////////////////////////////////////////////////////

    struct TResOrPullOptions : public TCommonOptions {
        using TSelf = TResOrPullOptions;

        TResOrPullOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD_DEFAULT(bool, SkipFmr, false)
        OPTION_FIELD(TUserDataTable, UserDataBlocks)
        OPTION_FIELD(TUdfModulesTable, UdfModules)
        OPTION_FIELD(IUdfResolver::TPtr, UdfResolver)
        OPTION_FIELD_DEFAULT(NKikimr::NUdf::EValidateMode, UdfValidateMode, NKikimr::NUdf::EValidateMode::None)
        OPTION_FIELD(IDataProvider::TFillSettings, FillSettings)
        OPTION_FIELD(TMaybe<ui32>, PublicId)
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
        OPTION_FIELD(TString, UsedCluster)
        OPTION_FIELD(TString, OptLLVM)
        OPTION_FIELD(TString, OperationHash)
        OPTION_FIELD(TMaybe<TString>, OutputHash)
        OPTION_FIELD(TSecureParams, SecureParams)
        OPTION_FIELD_DEFAULT(NUdf::ELogLevel, RuntimeLogLevel, NUdf::ELogLevel::Info)
        OPTION_FIELD_DEFAULT(TLangVersion, LangVer, UnknownLangVersion)
        OPTION_FIELD_DEFAULT(TRuntimeSettings::TConstPtr, RuntimeSettings, MakeRuntimeSettings())
        OPTION_FIELD_DEFAULT(NKikimr::NUdf::EBridgeMode, BridgeMode, NKikimr::NUdf::EBridgeMode::None)
        OPTION_FIELD_DEFAULT(TString, BridgeBinaryPath, TString())
        OPTION_FIELD(TVector<TString>, LayersPaths)
    };

    struct TResOrPullResult : public NCommon::TOperationResult {
        bool FmrFallback = false;
        TString Data;
    };

    //////////////////////////////////////////////////////////////

    struct TRunOptions : public TCommonOptions {
        using TSelf = TRunOptions;

        TRunOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TUserDataTable, UserDataBlocks)
        OPTION_FIELD(TUdfModulesTable, UdfModules)
        OPTION_FIELD(IUdfResolver::TPtr, UdfResolver)
        OPTION_FIELD_DEFAULT(NKikimr::NUdf::EValidateMode, UdfValidateMode, NKikimr::NUdf::EValidateMode::None)
        OPTION_FIELD(TMaybe<ui32>, PublicId);
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
        OPTION_FIELD(TString, OptLLVM)
        OPTION_FIELD(TString, OperationHash)
        OPTION_FIELD(TMaybe<TString>, OutputHash)
        OPTION_FIELD(TSecureParams, SecureParams)
        OPTION_FIELD_DEFAULT(NUdf::ELogLevel, RuntimeLogLevel, NUdf::ELogLevel::Info)
        OPTION_FIELD_DEFAULT(TLangVersion, LangVer, UnknownLangVersion)
        OPTION_FIELD_DEFAULT(TRuntimeSettings::TConstPtr, RuntimeSettings, MakeRuntimeSettings())
        OPTION_FIELD_DEFAULT(NKikimr::NUdf::EBridgeMode, BridgeMode, NKikimr::NUdf::EBridgeMode::None)
        OPTION_FIELD_DEFAULT(TString, BridgeBinaryPath, TString())
        OPTION_FIELD_DEFAULT(TSet<TString>, AdditionalSecurityTags, {})
        OPTION_FIELD(TVector<TString>, LayersPaths)
        OPTION_FIELD_DEFAULT(bool, SkipFmr, false)
    };

    struct TRunResult : public NCommon::TOperationResult {
        // Ask the query thread to retry Run with SkipFmr enabled.
        bool FmrFallback = false;
        // Return pair of table name, table stat for each output table
        TVector<std::pair<TString, TYtTableStatInfo::TPtr>> OutTableStats;
    };


    //////////////////////////////////////////////////////////////

    struct TPrepareOptions : public TCommonOptions {
        using TSelf = TPrepareOptions;

        TPrepareOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TMaybe<ui32>, PublicId)
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
        OPTION_FIELD(TString, OperationHash)
        OPTION_FIELD(TMaybe<TString>, OutputHash)
        OPTION_FIELD_DEFAULT(TSet<TString>, SecurityTags, {})
    };

    //////////////////////////////////////////////////////////////

    struct TCalcOptions : public TCommonOptions {
        using TSelf = TCalcOptions;

        TCalcOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TString, Cluster)
        OPTION_FIELD(TUserDataTable, UserDataBlocks)
        OPTION_FIELD(TUdfModulesTable, UdfModules)
        OPTION_FIELD(IUdfResolver::TPtr, UdfResolver)
        OPTION_FIELD_DEFAULT(NKikimr::NUdf::EValidateMode, UdfValidateMode, NKikimr::NUdf::EValidateMode::None)
        OPTION_FIELD(TMaybe<ui32>, PublicId);
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
        OPTION_FIELD(TString, OptLLVM)
        OPTION_FIELD(TString, OperationHash)
        OPTION_FIELD(TMaybe<TString>, OutputHash)
        OPTION_FIELD(TSecureParams, SecureParams)
        OPTION_FIELD_DEFAULT(NUdf::ELogLevel, RuntimeLogLevel, NUdf::ELogLevel::Info)
        OPTION_FIELD_DEFAULT(TLangVersion, LangVer, UnknownLangVersion)
        OPTION_FIELD_DEFAULT(TRuntimeSettings::TConstPtr, RuntimeSettings, MakeRuntimeSettings())
        OPTION_FIELD_DEFAULT(NKikimr::NUdf::EBridgeMode, BridgeMode, NKikimr::NUdf::EBridgeMode::None)
        OPTION_FIELD_DEFAULT(TString, BridgeBinaryPath, TString())
    };

    struct TCalcResult : public NCommon::TOperationResult {
        TVector<NYT::TNode> Data;
    };

    //////////////////////////////////////////////////////////////

    struct TPublishOptions : public TCommonOptions {
        using TSelf = TPublishOptions;

        TPublishOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD_DEFAULT(bool, SkipFmr, false)
        OPTION_FIELD(TMaybe<ui32>, PublicId)
        OPTION_FIELD(TYqlRowSpecInfo::TPtr, DestinationRowSpec)
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
        OPTION_FIELD(TString, OptLLVM)
        OPTION_FIELD(TString, OperationHash)
        OPTION_FIELD(TMaybe<TString>, OutputHash)
    };

    struct TPublishResult : public NCommon::TOperationResult {
        bool FmrFallback = false;
    };

    //////////////////////////////////////////////////////////////

    struct TCommitOptions : public TCommonOptions {
        using TSelf = TCommitOptions;

        TCommitOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TString, Cluster)
    };

    struct TCommitResult : public NCommon::TOperationResult {
    };

    //////////////////////////////////////////////////////////////

    struct TDropTrackablesOptions : public TCommonOptions {
        using TSelf = TDropTrackablesOptions;

        struct TClusterAndPath
        {
            TString Cluster;
            TString Path;
        };

        TDropTrackablesOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TYtSettings::TConstPtr, Config)
        OPTION_FIELD(TVector<TClusterAndPath>, Paths)
    };

    struct TDropTrackablesResult : public NCommon::TOperationResult {
    };

    //////////////////////////////////////////////////////////////

    struct TUnlockTablesOptions : public TCommonOptions {
        using TSelf = TUnlockTablesOptions;

        struct TUnlockTable
        {
            TString Cluster;
            TString Path;
            ui32 Epoch;
            bool Anonymous;
        };

        TUnlockTablesOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TYtSettings::TConstPtr, Config)
        OPTION_FIELD(TVector<TUnlockTable>, Tables)
    };

    struct TUnlockTablesResult : public NCommon::TOperationResult {
    };

    //////////////////////////////////////////////////////////////

    struct TPathStatReq {
        using TSelf = TPathStatReq;

        OPTION_FIELD(NYT::TRichYPath, Path)
        OPTION_FIELD_DEFAULT(bool, IsTemp, false)
        OPTION_FIELD_DEFAULT(bool, IsAnonymous, false)
        OPTION_FIELD_DEFAULT(ui32, Epoch, 0)
    };

    struct TPathStatOptions : public TCommonOptions {
        using TSelf = TPathStatOptions;

        TPathStatOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TString, Cluster)
        OPTION_FIELD(TVector<TPathStatReq>, Paths)
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
        OPTION_FIELD_DEFAULT(bool, Extended, false)
    };

    struct TPathStatResult: public NCommon::TOperationResult {
        struct TExtendedResult {
            THashMap<TString, i64> DataWeight;
            THashMap<TString, ui64> EstimatedUniqueCounts;
        };
        TVector<ui64> DataSize;
        TVector<TMaybe<TExtendedResult>> Extended;
    };

    struct TFullResultTableOptions : public TCommonOptions {
        using TSelf = TFullResultTableOptions;

        TFullResultTableOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TString, Cluster)
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
        OPTION_FIELD(TYtOutTableInfo, OutTable)
    };

    struct TFullResultTableResult: public NCommon::TOperationResult {
        TMaybe<TString> RootTransactionId;
        TMaybe<TString> ExternalTransactionId;
        TString Server;
        TString Path;
        TString RefName;
        TString CodecSpec;
        TString TableAttrs;
    };

    struct TGetTablePartitionsOptions : public TCommonOptions {
        using TSelf = TGetTablePartitionsOptions;

        TGetTablePartitionsOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TString, Cluster)
        OPTION_FIELD(TVector<TYtPathInfo::TPtr>, Paths)
        OPTION_FIELD_DEFAULT(size_t, DataSizePerJob, 0)
        OPTION_FIELD_DEFAULT(size_t, MaxPartitions, 0)
        OPTION_FIELD_DEFAULT(bool, AdjustDataWeightPerPartition, true)
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
    };

    struct TGetTablePartitionsResult: public NCommon::TOperationResult {
        NYT::TMultiTablePartitions Partitions;
    };

    struct TDownloadTablesReq {
        using TSelf = TDownloadTablesReq;

        OPTION_FIELD(TString, Cluster)
        OPTION_FIELD(TString, Table)
        OPTION_FIELD_DEFAULT(bool, Anonymous, false)
        OPTION_FIELD(TString, TargetPath)
    };

    struct TDownloadTablesOptions : public TCommonOptions {
        using TSelf = TDownloadTablesOptions;

        TDownloadTablesOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TVector<TDownloadTablesReq>, Tables)
        OPTION_FIELD_DEFAULT(ui32, Epoch, 0)
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
    };

    struct TDownloadTablesResult: public NCommon::TOperationResult {
    };

    struct TUploadTableOptions : public TCommonOptions {
        using TSelf = TUploadTableOptions;

        TUploadTableOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TString, Cluster)
        OPTION_FIELD(TString, Table)
        OPTION_FIELD(TString, Path)
        OPTION_FIELD(TString, Attrs)
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
    };

    struct TUploadTableResult: public NCommon::TOperationResult {
    };

    struct TClusterConnectionOptions: public TCommonOptions {
        using TSelf = TClusterConnectionOptions;

        TClusterConnectionOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TString, Cluster)
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
    };

    struct TClusterConnectionResult: public NCommon::TOperationResult {
        TString TransactionId;
        TString YtServerName;
        TMaybe<TString> Token;
    };

    struct TGetTableFilePathOptions: public TCommonOptions {
        using TSelf = TGetTableFilePathOptions;

        TGetTableFilePathOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TString, Cluster)
        OPTION_FIELD(TString, Path)
        OPTION_FIELD(bool, IsTemp)
    };

    struct TSnapshotLayersOptions : public TCommonOptions {
        using TSelf = TSnapshotLayersOptions;

        TSnapshotLayersOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TString, Cluster)
        OPTION_FIELD(TVector<TString>, Layers)
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
    };

    struct TLayersSnapshotResult : public NCommon::TOperationResult {
        TVector<std::pair<TString, ui64>> Data;
    };

    struct TDumpOptions : public TCommonOptions {
        using TSelf = TDumpOptions;

        struct TEntry {
            TString SrcPath;
            TString DstPath;
        };

        using TEntries = TVector<TEntry>;
        using TEntriesPerCluster = THashMap<TString, TEntries>;

        TDumpOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TEntriesPerCluster, Entries);
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
    };

    struct TDumpResult : public NCommon::TOperationResult {
    };

    struct TDownloadTableOptions : public TCommonOptions {
        using TSelf = TDownloadTableOptions;

        TDownloadTableOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        struct TSamplingConfig {
            double SamplingPercent;
            ui64 SamplingSeed;
            bool IsSystemSampling;
        };

        struct TYtTableOptions {
            bool IsTemporary;
            bool IsAnonymous;
            ui32 Epoch;
        };

        struct TRemoteYtTable {
            NYT::TRichYPath RichPath;
            TYtTableOptions TableOptions;
            NYT::TNode Format;
        };

        using TStructColumns = THashMap<TString, ui32>;

        OPTION_FIELD(TString, Cluster)
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
        OPTION_FIELD(TVector<TRemoteYtTable>, Tables)
        OPTION_FIELD(TStructColumns, StructColumns)
        OPTION_FIELD(TMaybe<TSamplingConfig>, SamplingConfig)
        OPTION_FIELD(bool, ForceLocalTableContent)
        OPTION_FIELD(TMaybe<ui32>, PublicId)
        OPTION_FIELD(TString, UniqueId)
        OPTION_FIELD(TTempFiles::TPtr, TmpFiles)
        OPTION_FIELD(ETableContentDeliveryMode, DeliveryMode);
    };

    struct TDownloadTableResult: public NCommon::TOperationResult {
        TVector<NYT::TRichYPath> RemoteFiles;
        TVector<TString> LocalFiles;
    };

    struct TFileWithMd5 {
        TString Path;
        TString Md5;
        TMaybe<TString> RemotePath;
        TMaybe<TString> RemoteTx;
    };

    struct TUploadFilesToCacheOptions : public TCommonOptions {
        using TSelf = TUploadFilesToCacheOptions;

        TUploadFilesToCacheOptions(const TString& sessionId)
            : TCommonOptions(sessionId)
        {
        }

        OPTION_FIELD(TString, Cluster)
        OPTION_FIELD(TVector<TFileWithMd5>, Files)
        OPTION_FIELD(TYtSettings::TConstPtr, Config)
    };

    struct TUploadFilesToCacheResult: public NCommon::TOperationResult {
        TVector<TFileWithMd5> Files;
    };

public:
    virtual ~IYtGateway() = default;

    virtual void OpenSession(TOpenSessionOptions&& options) = 0;

    virtual NThreading::TFuture<void> CloseSession(TCloseSessionOptions&& options) = 0;

    virtual NThreading::TFuture<void> CleanupSession(TCleanupSessionOptions&& options) = 0;

    virtual NThreading::TFuture<TFinalizeResult> Finalize(TFinalizeOptions&& options) = 0;

    virtual NThreading::TFuture<TCanonizePathsResult> CanonizePaths(TCanonizePathsOptions&& options) = 0;

    virtual NThreading::TFuture<TTableInfoResult> GetTableInfo(TGetTableInfoOptions&& options) = 0;

    virtual NThreading::TFuture<TTableRangeResult> GetTableRange(TTableRangeOptions&& options) = 0;

    virtual NThreading::TFuture<TFolderResult> GetFolder(TFolderOptions&& options) = 0;

    virtual NThreading::TFuture<TBatchFolderResult> ResolveLinks(TResolveOptions&& options) = 0;

    virtual NThreading::TFuture<TBatchFolderResult> GetFolders(TBatchFolderOptions&& options) = 0;

    virtual NThreading::TFuture<TResOrPullResult> ResOrPull(const TExprNode::TPtr& node, TExprContext& ctx, TResOrPullOptions&& options) = 0;

    virtual NThreading::TFuture<TRunResult> Run(const TExprNode::TPtr& node, TExprContext& ctx, TRunOptions&& options) = 0;

    virtual NThreading::TFuture<TRunResult> Prepare(const TExprNode::TPtr& node, TExprContext& ctx, TPrepareOptions&& options) = 0;
    virtual NThreading::TFuture<TRunResult> GetTableStat(const TExprNode::TPtr& node, TExprContext& ctx, TPrepareOptions&& options) = 0 ;

    virtual NThreading::TFuture<TCalcResult> Calc(const TExprNode::TListType& nodes, TExprContext& ctx, TCalcOptions&& options) = 0;

    virtual NThreading::TFuture<TPublishResult> Publish(const TExprNode::TPtr& node, TExprContext& ctx, TPublishOptions&& options) = 0;

    virtual NThreading::TFuture<TCommitResult> Commit(TCommitOptions&& options) = 0;

    virtual NThreading::TFuture<TUnlockTablesResult> UnlockTables(TUnlockTablesOptions&& options) = 0;

    virtual NThreading::TFuture<TDropTrackablesResult> DropTrackables(TDropTrackablesOptions&& options) = 0;

    virtual NThreading::TFuture<TLayersSnapshotResult> SnapshotLayers(TSnapshotLayersOptions&& options) = 0;

    virtual NThreading::TFuture<TPathStatResult> PathStat(TPathStatOptions&& options) = 0;
    virtual TPathStatResult TryPathStat(TPathStatOptions&& options) = 0;

    virtual bool TryParseYtUrl(const TString& url, TString* cluster, TString* path) const = 0;

    virtual TString GetDefaultClusterName() const = 0;
    virtual TString GetClusterServer(const TString& cluster) const = 0;
    virtual TString GetClusterYtName(const TString& cluster) const = 0;
    virtual NYT::TRichYPath GetRealTable(const TString& sessionId, const TString& cluster, const TString& table, ui32 epoch, const TString& tmpFolder, bool temp, bool anonymous) const = 0;
    virtual NYT::TRichYPath GetWriteTable(const TString& sessionId, const TString& cluster, const TString& table, const TString& tmpFolder) const = 0;

    virtual NThreading::TFuture<TDownloadTablesResult> DownloadTables(TDownloadTablesOptions&& options) = 0;
    virtual NThreading::TFuture<TUploadTableResult> UploadTable(TUploadTableOptions&& options) = 0;

    virtual TFullResultTableResult PrepareFullResultTable(TFullResultTableOptions&& options) = 0;

    virtual void SetStatUploader(IStatUploader::TPtr statUploader) = 0;

    virtual void RegisterMkqlCompiler(NCommon::TMkqlCallableCompilerBase& compiler) = 0;

    virtual TGetTablePartitionsResult GetTablePartitions(TGetTablePartitionsOptions&& options) = 0;

    virtual void AddCluster(const TYtClusterConfig& cluster) = 0;

    virtual TClusterConnectionResult GetClusterConnection(const TClusterConnectionOptions&& options) const = 0;

    virtual TMaybe<TString> GetTableFilePath(const TGetTableFilePathOptions&& options) = 0;

    virtual NThreading::TFuture<TDumpResult> Dump(TDumpOptions&& options) = 0;

    virtual NThreading::TFuture<TDownloadTableResult> DownloadTable(TDownloadTableOptions&& options) = 0;

    virtual IYtTokenResolver::TPtr GetYtTokenResolver() const = 0;

    virtual NThreading::TFuture<TUploadFilesToCacheResult> UploadFilesToCache(TUploadFilesToCacheOptions&& options) = 0;
};

}
