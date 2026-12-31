#include "yql_yt_settings.h"

#include <yt/yql/providers/yt/common/yql_configuration.h>

#include <yql/essentials/providers/common/codec/yql_codec_type_flags.h>
#include <yql/essentials/providers/common/provider/yql_provider_names.h>
#include <yql/essentials/public/udf/udf_data_type.h>
#include <yql/essentials/utils/log/log.h>

#include <library/cpp/yson/node/node_io.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/regex/pcre/regexp.h>
#include <library/cpp/string_utils/parse_size/parse_size.h>

#include <util/generic/yexception.h>
#include <util/generic/size_literals.h>
#include <util/generic/vector.h>
#include <util/string/cast.h>
#include <util/string/split.h>
#include <util/system/compiler.h>

namespace NYql {

using namespace NCommon;

namespace {

// See https://wiki.yandex-team.ru/yt/userdoc/compression/#podderzhivaemyealgoritmyszhatija
const TRegExMatch CODECS("none|snappy|zlib_[1-9]|lz4(_high_compression)?|quick_lz|zstd_([1-9]|1[0-9]|2[0-1])|brotli_([1-9]|1[0-1])|lzma_[0-9]|bzip2_[1-9]");

} // namespace

bool ValidateCompressionCodecValue(const TString& codec) {
    return CODECS.Match(codec.c_str());
}

void MediaValidator(const NYT::TNode& value) {
    if (!value.IsMap()) {
        throw yexception() << "Expected yson map, but got " << value.GetType();
    }
    for (auto& p: value.AsMap()) {
        if (!p.second.IsMap()) {
            throw yexception() << "Expected yson map, but got " << p.second.GetType() << "\" for the " << p.first.Quote() << " key";
        }
        for (auto& pp: p.second.AsMap()) {
            if (pp.first == "replication_factor") {
                if (!pp.second.IsInt64()) {
                    throw yexception() << "Expected int64, but got \"" << pp.second.GetType() << "\" for the " << p.first << "." << pp.first << " key";
                }
            } else if (pp.first == "data_parts_only") {
                if (!pp.second.IsBool()) {
                    throw yexception() << "Expected bool, but got \"" << pp.second.GetType() << "\" for the " << p.first << "." << pp.first << " key";
                }
            } else {
                throw yexception() << "Expected key in "<< p.first <<".[replication_factor, data_parts_only], but got " << p.first << "." << pp.first << " key";
            }
        }
    }
}

TYtConfiguration::TYtConfiguration(TTypeAnnotationContext& typeCtx, const TQContext& qContext)
    : NCommon::TDispatcherAndSettings<TYtSettings>(YtProviderName, qContext, typeCtx.StrictConfigValidation)
{
    const auto codecValidator = [] (const TYtSettings&, const TString&, TString str) {
        if (!ValidateCompressionCodecValue(str)) {
            throw yexception() << "Bad codec value";
        }
    };

    const auto mediaValidator = [] (const TYtSettings&, const TString&, const NYT::TNode& value) {
        MediaValidator(value);
    };

    REGISTER_SETTING(*this, Auth)
        .ValueSetter([this](TYtSettings& settings, const TString&, const TString& value) {
            settings.Auth = value;
            for (auto& x: Tokens) {
                x.second = value;
            }
        })
        .IgnoreInFullReplay();
    REGISTER_SETTING(*this, ExternalTx).IgnoreInFullReplay();
    REGISTER_SETTING(*this, TmpFolder).IgnoreInFullReplay();
    REGISTER_SETTING(*this, TablesTmpFolder).IgnoreInFullReplay();
    REGISTER_SETTING(*this, TempTablesTtl).IgnoreInFullReplay();
    REGISTER_SETTING(*this, _DefaultTempTablesTtl).IgnoreInFullReplay();
    REGISTER_SETTING(*this, KeepTempTables)
        .ValueSetter([](TYtSettings& settings, const TString& cluster, bool value) {
            Y_UNUSED(cluster);
            if (value) {
                settings.ReleaseTempData = EReleaseTempDataMode::Never;
            }
        });
    REGISTER_SETTING(*this, InflightTempTablesLimit);
    REGISTER_SETTING(*this, ReleaseTempData).Parser([](const TString& v) { return FromString<EReleaseTempDataMode>(v); });
    REGISTER_SETTING(*this, ReleaseSnapshotLocks).Parser([](const TString& v) { return FromString<EReleaseSnapshotLocksMode>(v); });
    REGISTER_SETTING(*this, IgnoreYamrDsv);
    REGISTER_SETTING(*this, IgnoreWeakSchema);
    REGISTER_SETTING(*this, InferSchema)
        .Lower(1)
        .Upper(1000)
        .Parser([](const TString& v) { return v.empty() ? 1 : Max(1u, FromString<ui32>(v)); })
        .Validator([](const TYtSettings& settings, const TString&, ui32) {
            if (settings.ForceInferSchema.Get()) {
                throw yexception() << "InferSchema cannot be used together with ForceInferSchema";
            }
        });

    REGISTER_SETTING(*this, ForceInferSchema)
        .Lower(1)
        .Upper(1000)
        .Parser([](const TString& v) { return v.empty() ? 1 : Max(1u, FromString<ui32>(v)); })
        .Validator([](const TYtSettings& settings, const TString&, ui32) {
            if (settings.InferSchema.Get()) {
                throw yexception() << "ForceInferSchema cannot be used together with InferSchema";
            }
        });

    REGISTER_SETTING(*this, InferSchemaTableCountThreshold);

    REGISTER_SETTING(*this, QueryCacheMode)
        .Parser([](const TString& v) { return FromString<EQueryCacheMode>(v); })
        .IgnoreInFullReplay();
    REGISTER_SETTING(*this, QueryCacheIgnoreTableRevision);
    REGISTER_SETTING(*this, QueryCacheSalt);
    REGISTER_SETTING(*this, QueryCacheTtl);
    REGISTER_SETTING(*this, _DefaultQueryCacheTtl);
    REGISTER_SETTING(*this, QueryCacheUseForCalc);
    REGISTER_SETTING(*this, QueryCacheUseExpirationTimeout);
    REGISTER_SETTING(*this, QueryCacheReportProgress);
    REGISTER_SETTING(*this, EnableProgressDataStatistics);

    REGISTER_SETTING(*this, DefaultMemoryLimit);
    REGISTER_SETTING(*this, DefaultMemoryReserveFactor).Lower(0.0).Upper(1.0);
    REGISTER_SETTING(*this, DefaultMemoryDigestLowerBound).Lower(0.0).Upper(1.0);
    REGISTER_SETTING(*this, DefaultMaxJobFails);
    REGISTER_SETTING(*this, MaxRowWeight).Lower(1).Upper(128_MB);
    REGISTER_SETTING(*this, MaxKeyWeight).Lower(1).Upper(256_KB);
    REGISTER_SETTING(*this, BufferRowCount).Lower(1);
    REGISTER_SETTING(*this, DataSizePerJob);
    REGISTER_SETTING(*this, DataSizePerSortJob).Lower(10_MB);
    REGISTER_SETTING(*this, DataSizePerMapJob);
    REGISTER_SETTING(*this, DataSizePerPartition);
    REGISTER_SETTING(*this, DefaultLocalityTimeout);
    REGISTER_SETTING(*this, MapLocalityTimeout);
    REGISTER_SETTING(*this, ReduceLocalityTimeout);
    REGISTER_SETTING(*this, SortLocalityTimeout);
    REGISTER_SETTING(*this, MinLocalityInputDataWeight);
    REGISTER_SETTING(*this, MaxJobCount).Lower(1);
    REGISTER_SETTING(*this, UserSlots).Lower(1);
    REGISTER_SETTING(*this, Pool).NonEmpty().IgnoreInFullReplay();
    REGISTER_SETTING(*this, DefaultOperationWeight).Lower(0.0);
    REGISTER_SETTING(*this, DefaultMapSelectivityFactor).Lower(0.0);
    REGISTER_SETTING(*this, NightlyCompress);
    REGISTER_SETTING(*this, PublishedCompressionCodec).Validator(codecValidator);
    REGISTER_SETTING(*this, TemporaryCompressionCodec).Validator(codecValidator);
    // See https://wiki.yandex-team.ru/yt/userdoc/chunkowners/#replikacija
    REGISTER_SETTING(*this, PublishedErasureCodec).Parser([](const TString& v) { return FromString<NYT::EErasureCodecAttr>(v); });
    REGISTER_SETTING(*this, TemporaryErasureCodec).Parser([](const TString& v) { return FromString<NYT::EErasureCodecAttr>(v); });
    REGISTER_SETTING(*this, ClientMapTimeout).Deprecated();
    REGISTER_SETTING(*this, CoreDumpPath).NonEmpty().IgnoreInFullReplay();
    REGISTER_SETTING(*this, UseTmpfs);
    REGISTER_SETTING(*this, SuspendIfAccountLimitExceeded);
    REGISTER_SETTING(*this, ExtraTmpfsSize);
    REGISTER_SETTING(*this, OptimizeFor)
        .Parser([](const TString& v) {
            return FromString<NYT::EOptimizeForAttr>(v);
        });

    REGISTER_SETTING(*this, DefaultCluster)
        .Validator([this](const TYtSettings&, const TString&, TString value) {
            if (!GetValidClusters().contains(value)) {
                throw yexception() << "Unknown cluster name: " << value;
            }
        });
    REGISTER_SETTING(*this, UseTypeV2)
        .ValueSetter([](TYtSettings& settings, const TString& cluster, bool value) {
            Y_UNUSED(cluster);
            settings.UseNativeYtTypes = value;
        })
        .Deprecated("Pragma UseTypeV2 is deprecated. Use UseNativeYtTypes instead");
    REGISTER_SETTING(*this, UseNativeYtTypes);
    REGISTER_SETTING(*this, UseNativeDescSort)
        .Validator([](const TYtSettings& settings, const TString&, bool value) {
            if (value && !settings._AllowNativeDescSort.Get().GetOrElse(DEFAULT_ALLOW_NATIVE_DESC_SORT)) {
                throw yexception() << "Native descending sort support is currently disabled";
            }
        });
    REGISTER_SETTING(*this, _AllowNativeDescSort)
        .Validator([](const TYtSettings& settings, const TString&, bool value) {
            if (!value && settings.UseNativeDescSort.Get().GetOrElse(DEFAULT_USE_NATIVE_DESC_SORT)) {
                throw yexception() << "Native descending sort support is currently disabled";
            }
        });
    REGISTER_SETTING(*this, UseIntermediateSchema).Deprecated();
    REGISTER_SETTING(*this, UseIntermediateStreams);
    REGISTER_SETTING(*this, StaticPool).IgnoreInFullReplay();
    REGISTER_SETTING(*this, UseFlow)
        .ValueSetter([](TYtSettings& settings, const TString&, bool value) {
            settings.UseFlow = value;
            if (value) {
                settings.UseSystemColumns = true;
            } else {
                settings.MapJoinUseFlow = false;
            }
        });
    REGISTER_SETTING(*this, WideFlowLimit)
        .ValueSetter([](TYtSettings& settings, const TString&, ui16 value) {
            settings.WideFlowLimit = value;
            if (value > 0) {
                settings.UseSystemColumns = true;
            }
        });
    REGISTER_SETTING(*this, ExpirationDeadline)
        .Lower(qContext.CanRead() ? TInstant::Zero() : Now())
        .ValueSetter([](TYtSettings& settings, const TString& cluster, TInstant value) {
            settings.ExpirationDeadline[cluster] = value;
        });
    REGISTER_SETTING(*this, ExpirationInterval)
        .ValueSetter([](TYtSettings& settings, const TString& cluster, TDuration value) {
            settings.ExpirationInterval[cluster] = value;
        });
    REGISTER_SETTING(*this, ScriptCpu).Lower(1.0).GlobalOnly();
    REGISTER_SETTING(*this, PythonCpu).Lower(1.0).GlobalOnly();
    REGISTER_SETTING(*this, JavascriptCpu).Lower(1.0).GlobalOnly();
    REGISTER_SETTING(*this, ErasureCodecCpu).Lower(0.1);
    REGISTER_SETTING(*this, ErasureCodecCpuForDq).Lower(0.1);

    REGISTER_SETTING(*this, Owners)
        .NonEmpty()
        .ValueSetterWithRestore([](TYtSettings& settings, const TString& cluster, TSet<TString> owners) {
            if (ALL_CLUSTERS == cluster) {
                settings.Owners.UpdateAll([&owners] (const TString&, TSet<TString>& val) {
                    val.insert(owners.begin(), owners.end());
                });
            } else {
                settings.Owners[cluster].insert(owners.begin(), owners.end());
            }
        })
        .IgnoreInFullReplay();
    REGISTER_SETTING(*this, OperationReaders).NonEmpty().IgnoreInFullReplay();
    REGISTER_SETTING(*this, SchedulingTag).IgnoreInFullReplay();
    REGISTER_SETTING(*this, SchedulingTagFilter).IgnoreInFullReplay();
    REGISTER_SETTING(*this, PoolTrees).IgnoreInFullReplay()
        .NonEmpty()
        .ValueSetter([](TYtSettings& settings, const TString& cluster, TSet<TString> trees) {
            settings.HybridDqExecution = false;
            settings.PoolTrees[cluster] = trees;
        });
    REGISTER_SETTING(*this, TentativePoolTrees).NonEmpty().IgnoreInFullReplay();
    REGISTER_SETTING(*this, TentativeTreeEligibilitySampleJobCount);
    REGISTER_SETTING(*this, TentativeTreeEligibilityMaxJobDurationRatio);
    REGISTER_SETTING(*this, TentativeTreeEligibilityMinJobDuration);
    REGISTER_SETTING(*this, UseDefaultTentativePoolTrees);
    REGISTER_SETTING(*this, IntermediateAccount).NonEmpty().IgnoreInFullReplay();
    REGISTER_SETTING(*this, IntermediateReplicationFactor).Lower(1).Upper(10);
    REGISTER_SETTING(*this, _IntermediateOutputRecalculation);
    REGISTER_SETTING(*this, PublishedReplicationFactor).Lower(1).Upper(10);
    REGISTER_SETTING(*this, TemporaryReplicationFactor).Lower(1).Upper(10);
    REGISTER_SETTING(*this, AutoMerge).Enum({"relaxed", "economy", "disabled"})
        .ValueSetter([](TYtSettings& settings, const TString& cluster, const TString& value) {
            settings.PublishedAutoMerge[cluster] = value;
            settings.TemporaryAutoMerge[cluster] = value;
        });

    REGISTER_SETTING(*this, PublishedAutoMerge).Enum({ "relaxed", "economy", "disabled" });
    REGISTER_SETTING(*this, TemporaryAutoMerge).Enum({ "relaxed", "economy", "disabled" });
    REGISTER_SETTING(*this, UseSkiff)
        .ValueSetter([](TYtSettings& settings, const TString& cluster, bool value) {
            settings.UseSkiff[cluster] = value;
            if (!value) {
                settings.UseNativeYtTypes = false;
            }
        });
    REGISTER_SETTING(*this, TableContentCompressLevel).Upper(11);
    REGISTER_SETTING(*this, TableContentDeliveryMode).Parser([](const TString& v) { return FromString<ETableContentDeliveryMode>(v); });
    REGISTER_SETTING(*this, TableContentMaxChunksForNativeDelivery).Upper(1000);
    REGISTER_SETTING(*this, TableContentTmpFolder);
    REGISTER_SETTING(*this, TableContentColumnarStatistics);
    REGISTER_SETTING(*this, TableContentUseSkiff);
    REGISTER_SETTING(*this, TableContentLocalExecution)
        .Parser([](const TString& v) {
            // backward compatible parse from bool
            bool value = true;
            if (!v || TryFromString<bool>(v, value)) {
                return value ? 10_MB : 0_MB;
            } else {
                return NSize::ParseSize(v);
            }
        })
        .Upper(5_GB);
    REGISTER_SETTING(*this, DisableJobSplitting);
    REGISTER_SETTING(*this, UseColumnarStatistics)
        .Parser([](const TString& v) {
            // backward compatible parse from bool
            bool value = true;
            if (!v || TryFromString<bool>(v, value)) {
                return value ? EUseColumnarStatisticsMode::Force : EUseColumnarStatisticsMode::Disable;
            } else {
                return FromString<EUseColumnarStatisticsMode>(v);
            }
        })
        ;
    REGISTER_SETTING(*this, ParallelOperationsLimit).Lower(1);
    REGISTER_SETTING(*this, LocalCalcLimit).Lower(1);
    REGISTER_SETTING(*this, DefaultCalcMemoryLimit);
    REGISTER_SETTING(*this, LayerPaths).NonEmpty()
        .ValueSetter([](TYtSettings& settings, const TString& cluster, const TVector<TString>& value) {
            settings.LayerPaths[cluster] = value;
            settings.HybridDqExecution = false;
        });
    REGISTER_SETTING(*this, LayerCaches)
        .Parser([](const TString& v) {
            NJson::TJsonValue val;
            if (!NJson::ReadJsonTree(v, &val)) {
                throw yexception() << "yt.LayerCaches must be a valid JSON string";
            };
            if (!val.Has("name")) {
                throw yexception() << "yt.LayerCaches must contain layer name";
            }
            if (!val.Has("paths")) {
                throw yexception() << "yt.LayerCaches must contain layer paths";
            }
            if (!val["paths"].IsArray()) {
                throw yexception() << "yt.LayerCaches's paths must be an array";
            }
            for (const auto& path: val["paths"].GetArray()) {
                if (!path.IsString()) {
                    throw yexception() << "yt.LayerCaches's path must be a string";
                }
            }
            THashMap<TString, TVector<TString>> res;
            TVector<TString> paths;
            paths.reserve(val["paths"].GetArray().size());
            for (const auto& path: val["paths"].GetArray()) {
                paths.emplace_back(path.GetString());
            }
            res[val["name"].GetString()] = std::move(paths);
            return res;
        })
        .ValueSetter([](TYtSettings& settings, const TString& cluster, const THashMap<TString, TVector<TString>>& val) {
            for (const auto& [name, paths]: val) {
                settings.LayerCaches[cluster][name] = paths;
            }
        });

    REGISTER_SETTING(*this, DockerImage).NonEmpty()
        .ValueSetter([](TYtSettings& settings, const TString& cluster, const TString& value) {
            settings.DockerImage[cluster] = value;
            settings.HybridDqExecution = false;
        });
    REGISTER_SETTING(*this, _EnableDq);
    // Deprecated. Use MaxInputTables instead
    REGISTER_SETTING(*this, ExtendTableLimit).Lower(2).Upper(3000)
        .ValueSetter([](TYtSettings& settings, const TString& cluster, ui32 value) {
            Y_UNUSED(cluster);
            settings.MaxInputTables = value;
        })
        .Deprecated("Pragma ExtendTableLimit is deprecated. Use MaxInputTables instead");
    REGISTER_SETTING(*this, _CacheSchemaBySchemaId);
    REGISTER_SETTING(*this, CommonJoinCoreLimit);
    REGISTER_SETTING(*this, CombineCoreLimit).Lower(1_MB); // Min 1Mb
    REGISTER_SETTING(*this, SwitchLimit).Lower(1_MB); // Min 1Mb
    REGISTER_SETTING(*this, JoinCommonAnySideFirst);
    REGISTER_SETTING(*this, JoinMergeTablesLimit);
    REGISTER_SETTING(*this, JoinMergeUseSmallAsPrimary);
    REGISTER_SETTING(*this, JoinMergeReduceJobMaxSize).Lower(1); // YT requires max_data_size_per_job to be > 0, YT default is 200GB
    REGISTER_SETTING(*this, JoinMergeUnsortedFactor).Lower(0.0);
    REGISTER_SETTING(*this, JoinMergeForce);
    REGISTER_SETTING(*this, MapJoinLimit);
    REGISTER_SETTING(*this, BlockMapJoinLimit);
    REGISTER_SETTING(*this, MapJoinShardMinRows);
    REGISTER_SETTING(*this, MapJoinShardCount).Lower(1).Upper(10);
    REGISTER_SETTING(*this, MapJoinUseFlow);
    REGISTER_SETTING(*this, BlockMapJoin);
    REGISTER_SETTING(*this, EvaluationTableSizeLimit).Upper(10_MB); // Max 10Mb
    REGISTER_SETTING(*this, LookupJoinLimit).Upper(10_MB); // Same as EvaluationTableSizeLimit
    REGISTER_SETTING(*this, LookupJoinMaxRows).Upper(10000);
    REGISTER_SETTING(*this, ConvertDynamicTablesToStatic).Parser([](const TString& v) { return FromString<EConvertDynamicTablesToStatic>(v); });
    REGISTER_SETTING(*this, _EnableDynamicTablesWrite);
    REGISTER_SETTING(*this, KeepMergeWithDynamicInput);
    REGISTER_SETTING(*this, BypassMergeWithInputSettings);
    REGISTER_SETTING(*this, BypassIdentityMapWithSysColumns);
    REGISTER_SETTING(*this, DisableOptimizers);
    REGISTER_SETTING(*this, EnableHasItemsOverRead);
    REGISTER_SETTING(*this, MaxInputTables).Lower(2).Upper(3000); // 3000 - default max limit on YT clusters
    REGISTER_SETTING(*this, MaxOutputTables).Lower(1).Upper(100); // https://ml.yandex-team.ru/thread/yt/166633186212752141/
    REGISTER_SETTING(*this, MaxInputTablesForSortedMerge).Lower(2).Upper(1000); // https://st.yandex-team.ru/YTADMINREQ-16742
    REGISTER_SETTING(*this, DisableFuseOperations);
    REGISTER_SETTING(*this, LateFuseOperations);
    REGISTER_SETTING(*this, EnableFuseMapToMapReduce)
        .ValueSetter([](TYtSettings& settings, const TString& arg, bool value) {
            Y_UNUSED(arg);
            settings.FuseMapToMapReduce = value ? EFuseMapToMapReduceMode::Normal : EFuseMapToMapReduceMode::Disable;
        })
        .Deprecated("Pragma EnableFuseMapToMapReduce is deprected. Use FuseMapToMapReduce instead");
    REGISTER_SETTING(*this, FuseMapToMapReduce).Parser([](const TString& v) { return FromString<EFuseMapToMapReduceMode>(v); });
    REGISTER_SETTING(*this, MaxExtraJobMemoryToFuseOperations);
    REGISTER_SETTING(*this, MaxReplicationFactorToFuseOperations).Lower(1.0);
    REGISTER_SETTING(*this, MaxOperationFiles).Lower(2).Upper(1000);
    REGISTER_SETTING(*this, GeobaseDownloadUrl);
    REGISTER_SETTING(*this, MinPublishedAvgChunkSize);
    REGISTER_SETTING(*this, MinTempAvgChunkSize);
    REGISTER_SETTING(*this, TopSortMaxLimit);
    REGISTER_SETTING(*this, TopSortSizePerJob).Lower(1);
    REGISTER_SETTING(*this, TopSortRowMultiplierPerJob).Lower(1);
    REGISTER_SETTING(*this, JoinUseColumnarStatistics)
        .ValueSetter([](TYtSettings& settings, const TString& arg, bool value) {
            Y_UNUSED(arg);
            if (!value) {
                settings.JoinCollectColumnarStatistics = EJoinCollectColumnarStatisticsMode::Disable;
            }
        })
        .Deprecated("Pragma JoinUseColumnarStatistics is deprecated. Use JoinCollectColumnarStatistics instead");
    REGISTER_SETTING(*this, JoinCollectColumnarStatistics)
        .Parser([](const TString& v) { return FromString<EJoinCollectColumnarStatisticsMode>(v); });
    REGISTER_SETTING(*this, JoinColumnarStatisticsFetcherMode)
        .Parser([](const TString& v) { return FromString<NYT::EColumnarStatisticsFetcherMode>(v); });
    REGISTER_SETTING(*this, JoinWaitAllInputs);
    REGISTER_SETTING(*this, JoinAllowColumnRenames);
    REGISTER_SETTING(*this, JoinMergeSetTopLevelFullSort);
    REGISTER_SETTING(*this, JoinEnableStarJoin);
    REGISTER_SETTING(*this, JobEnv)
        .Parser([](const TString& v) { return NYT::NodeFromYsonString(v, ::NYson::EYsonType::Node); })
        .Validator([](const TYtSettings&, const TString&, const NYT::TNode& value) {
            if (!value.IsMap()) {
                throw yexception() << "Expected yson map, but got " << value.GetType();
            }
            for (auto& p: value.AsMap()) {
                if (!p.second.IsString()) {
                    throw yexception() << "Expected string, but got \"" << p.second.GetType() << "\" for the " << p.first.Quote() << " key";
                }
            }
        });
    REGISTER_SETTING(*this, OperationSpec)
        .Parser([](const TString& v) { return NYT::NodeFromYsonString(v, ::NYson::EYsonType::Node); })
        .Validator([](const TYtSettings&, const TString&, const NYT::TNode& value) {
            if (!value.IsMap()) {
                throw yexception() << "Expected yson map, but got " << value.GetType();
            }
        })
        .ValueSetter([](TYtSettings& settings, const TString& cluster, const NYT::TNode& spec) {
            settings.OperationSpec[cluster] = spec;
            settings.HybridDqExecution = false;
        })
        .IgnoreInFullReplay();
    REGISTER_SETTING(*this, FmrOperationSpec)
        .Parser([](const TString& v) { return NYT::NodeFromYsonString(v, ::NYson::EYsonType::Node); })
        .Validator([](const TYtSettings&, const TString&, const NYT::TNode& value) {
            if (!value.IsMap()) {
                throw yexception() << "Expected yson map, but got " << value.GetType();
            }
        });
    REGISTER_SETTING(*this, Annotations)
        .Parser([](const TString& v) { return NYT::NodeFromYsonString(v); })
        .Validator([](const TYtSettings&, const TString&, const NYT::TNode& value) {
            if (!value.IsMap()) {
                throw yexception() << "Expected yson map, but got " << value.GetType();
            }
        });
    REGISTER_SETTING(*this, Description)
        .Parser([](const TString& v) { return NYT::NodeFromYsonString(v); })
        .Validator([](const TYtSettings&, const TString&, const NYT::TNode& value) {
            if (!value.IsMap()) {
                throw yexception() << "Expected yson map, but got " << value.GetType();
            }
        });
    REGISTER_SETTING(*this, StartedBy)
        .Parser([](const TString& v) { return NYT::NodeFromYsonString(v); })
        .Validator([](const TYtSettings&, const TString&, const NYT::TNode& value) {
            if (!value.IsMap()) {
                throw yexception() << "Expected yson map, but got " << value.GetType();
            }
        });
    REGISTER_SETTING(*this, MaxSpeculativeJobCountPerTask);
    REGISTER_SETTING(*this, LLVMMemSize);
    REGISTER_SETTING(*this, LLVMPerNodeMemSize);
    REGISTER_SETTING(*this, LLVMNodeCountLimit);
    REGISTER_SETTING(*this, OmitInaccessibleRows);
    REGISTER_SETTING(*this, _EnableRLSTablesSupport);
    REGISTER_SETTING(*this, SamplingIoBlockSize);
    REGISTER_SETTING(*this, BinaryTmpFolder).IgnoreInFullReplay();
    REGISTER_SETTING(*this, _BinaryCacheFolder);
    REGISTER_SETTING(*this, BinaryExpirationInterval).IgnoreInFullReplay();
    REGISTER_SETTING(*this, FolderInlineDataLimit);
    REGISTER_SETTING(*this, FolderInlineItemsLimit);
    REGISTER_SETTING(*this, TableContentMinAvgChunkSize);
    REGISTER_SETTING(*this, TableContentMaxInputTables);
    REGISTER_SETTING(*this, UseSystemColumns)
        .ValueSetter([](TYtSettings& settings, const TString&, bool value) {
            settings.UseSystemColumns = value;
            if (!value) {
                settings.UseFlow = false;
                settings.WideFlowLimit = 0;
            }
        });
    REGISTER_SETTING(*this, PublishedMedia)
        .Parser([](const TString& v) { return NYT::NodeFromYsonString(v, ::NYson::EYsonType::Node); })
        .Validator(mediaValidator);
    REGISTER_SETTING(*this, TemporaryMedia)
        .Parser([](const TString& v) { return NYT::NodeFromYsonString(v, ::NYson::EYsonType::Node); })
        .Validator(mediaValidator);
    REGISTER_SETTING(*this, PublishedPrimaryMedium);
    REGISTER_SETTING(*this, TemporaryPrimaryMedium);
    REGISTER_SETTING(*this, IntermediateDataMedium);
    REGISTER_SETTING(*this, PrimaryMedium).ValueSetter([](TYtSettings& settings, const TString& cluster, const TString& value) {
        settings.PublishedPrimaryMedium[cluster] = value;
        settings.TemporaryPrimaryMedium[cluster] = value;
        settings.IntermediateDataMedium[cluster] = value;
    });
    REGISTER_SETTING(*this, QueryCacheChunkLimit);
    REGISTER_SETTING(*this, IgnoreTypeV3);
    REGISTER_SETTING(*this, HybridDqExecution);
    REGISTER_SETTING(*this, EnableHybridSortWithAuxColumns);
    REGISTER_SETTING(*this, HybridDqDataSizeLimitForOrdered);
    REGISTER_SETTING(*this, HybridDqDataSizeLimitForUnordered);
    REGISTER_SETTING(*this, HybridDqExecutionFallback);
    REGISTER_SETTING(*this, NativeYtTypeCompatibility)
        .Parser([](const TString& v) {
            ui64 res = 0;
            TVector<TString> vec;
            StringSplitter(v).SplitBySet(",;| ").AddTo(&vec);
            for (auto& s: vec) {
                if (s.empty()) {
                    throw yexception() << "Empty value item";
                }
                res |= FromString<ENativeTypeCompatFlags>(s);
            }
            return res;
        });
    REGISTER_SETTING(*this, _UseKeyBoundApi);
    REGISTER_SETTING(*this, UseYqlRowSpecCompactForm);
    REGISTER_SETTING(*this, UseNewPredicateExtraction);
    REGISTER_SETTING(*this, PruneKeyFilterLambda);
    REGISTER_SETTING(*this, DqPruneKeyFilterLambda);
    REGISTER_SETTING(*this, UseQLFilter);
    REGISTER_SETTING(*this, PruneQLFilterLambda).Deprecated();
    REGISTER_SETTING(*this, _EnableQLFilter);
    REGISTER_SETTING(*this, QLFilterDepthLimit);
    REGISTER_SETTING(*this, MergeAdjacentPointRanges);
    REGISTER_SETTING(*this, KeyFilterForStartsWith);
    REGISTER_SETTING(*this, MaxKeyRangeCount).Upper(10000);
    REGISTER_SETTING(*this, MaxChunksForDqRead).Lower(1);
    REGISTER_SETTING(*this, NetworkProject).IgnoreInFullReplay();
    REGISTER_SETTING(*this, StaticNetworkProject).IgnoreInFullReplay();
    REGISTER_SETTING(*this, FileCacheTtl).IgnoreInFullReplay();
    REGISTER_SETTING(*this, _DefaultFileCacheTtl).IgnoreInFullReplay();
    REGISTER_SETTING(*this, _EnableFileCacheLock);
    REGISTER_SETTING(*this, _ImpersonationUser);
    REGISTER_SETTING(*this, InferSchemaMode).Parser([](const TString& v) { return FromString<EInferSchemaMode>(v); });
    REGISTER_SETTING(*this, BatchListFolderConcurrency).Lower(1); // Upper bound on concurrent batch folder list requests https://yt.yandex-team.ru/docs/api/commands#execute_batch
    REGISTER_SETTING(*this, ForceTmpSecurity);
    REGISTER_SETTING(*this, JoinCommonUseMapMultiOut);
    REGISTER_SETTING(*this, JoinCommonUseFlatPayload);
    REGISTER_SETTING(*this, JoinCommonFlatPayloadColumnLimit);
    REGISTER_SETTING(*this, _EnableYtPartitioning);
    REGISTER_SETTING(*this, EnableDynamicStoreReadInDQ);
    REGISTER_SETTING(*this, UseDefaultArrowAllocatorInJobs);
    REGISTER_SETTING(*this, UseNativeYtDefaultColumnOrder);
    REGISTER_SETTING(*this, EarlyPartitionPruning);
    REGISTER_SETTING(*this, UseAggPhases);
    REGISTER_SETTING(*this, UsePartitionsByKeysForFinalAgg);
    REGISTER_SETTING(*this, ForceJobSizeAdjuster);
    REGISTER_SETTING(*this, EnforceJobUtc);
    REGISTER_SETTING(*this, _EnforceRegexpProbabilityFail);
    REGISTER_SETTING(*this, UseRPCReaderInDQ);
    REGISTER_SETTING(*this, _UseRetryingRPCReaderInDQ);
    REGISTER_SETTING(*this, UseRPCWriterInDQ);
    REGISTER_SETTING(*this, PassOptLLVMToDqCodecs);
    REGISTER_SETTING(*this, DQRPCReaderInflight).Lower(1);
    REGISTER_SETTING(*this, DQRPCReaderTimeout);
    REGISTER_SETTING(*this, DQRPCWriterTimeout);
    REGISTER_SETTING(*this, BlockReaderSupportedTypes);
    REGISTER_SETTING(*this, BlockReaderSupportedDataTypes)
        .Parser([](const TString& v) {
            TSet<TString> vec;
            StringSplitter(v).SplitBySet(",;| ").AddTo(&vec);
            TSet<NUdf::EDataSlot> res;
            for (auto& s: vec) {
                res.emplace(NUdf::GetDataSlot(s));
            }
            return res;
        });
    REGISTER_SETTING(*this, JobBlockInputSupportedTypes);
    REGISTER_SETTING(*this, JobBlockInputSupportedDataTypes)
        .Parser([](const TString& v) {
            TSet<TString> vec;
            StringSplitter(v).SplitBySet(",;| ").AddTo(&vec);
            TSet<NUdf::EDataSlot> res;
            for (auto& s: vec) {
                res.emplace(NUdf::GetDataSlot(s));
            }
            return res;
        });
    REGISTER_SETTING(*this, JobBlockOutputSupportedTypes);
    REGISTER_SETTING(*this, JobBlockOutputSupportedDataTypes)
        .Parser([](const TString& v) {
            TSet<TString> vec;
            StringSplitter(v).SplitBySet(",;| ").AddTo(&vec);
            TSet<NUdf::EDataSlot> res;
            for (auto& s: vec) {
                res.emplace(NUdf::GetDataSlot(s));
            }
            return res;
        });
    REGISTER_SETTING(*this, MaxCpuUsageToFuseMultiOuts).Lower(1.0);
    REGISTER_SETTING(*this, MaxReplicationFactorToFuseMultiOuts).Lower(1.0);
    REGISTER_SETTING(*this, ApplyStoredConstraints)
        .Parser([](const TString& v) {
            ui64 res = 0;
            TVector<TString> vec;
            StringSplitter(v).SplitBySet(",;| ").AddTo(&vec);
            for (auto& s: vec) {
                if (s.empty()) {
                    throw yexception() << "Empty value item";
                }
                res |= ui64(FromString<EStoredConstraint>(s));
            }
            return res;
        });
    REGISTER_SETTING(*this, ViewIsolation);
    REGISTER_SETTING(*this, PartitionByConstantKeysViaMap);
    REGISTER_SETTING(*this, ColumnGroupMode)
        .Parser([](const TString& v) {
            return FromString<EColumnGroupMode>(v);
        });
    REGISTER_SETTING(*this, MinColumnGroupSize).Lower(2);
    REGISTER_SETTING(*this, MaxColumnGroups);
    REGISTER_SETTING(*this, ExtendedStatsMaxChunkCount);
    REGISTER_SETTING(*this, JobBlockInput);
    REGISTER_SETTING(*this, JobBlockTableContent);
    REGISTER_SETTING(*this, JobBlockOutput).Parser([](const TString& v) { return FromString<EBlockOutputMode>(v); });
    REGISTER_SETTING(*this, _EnableYtDqProcessWriteConstraints);
    REGISTER_SETTING(*this, CompactForDistinct);
    REGISTER_SETTING(*this, DropUnusedKeysFromKeyFilter);
    REGISTER_SETTING(*this, ReportEquiJoinStats);
    REGISTER_SETTING(*this, RuntimeCluster)
        .Validator([this](const TYtSettings&, const TString& cluster, TString value) {
            if (cluster != "$all") {
                throw yexception() << "Per-cluster setting is not supported for RuntimeCluster";
            }
            if (!GetValidClusters().contains(value)) {
                throw yexception() << "Unknown cluster name: " << value;
            }
        });
    REGISTER_SETTING(*this, RuntimeClusterSelection).Parser([](const TString& v) { return FromString<ERuntimeClusterSelectionMode>(v); });
    REGISTER_SETTING(*this, DefaultRuntimeCluster)
        .Validator([this](const TYtSettings&, const TString&, TString value) {
            if (!GetValidClusters().contains(value)) {
                throw yexception() << "Unknown cluster name: " << value;
            }
        });
    REGISTER_SETTING(*this, _AllowRemoteClusterInput);
    REGISTER_SETTING(*this, UseColumnGroupsFromInputTables);
    REGISTER_SETTING(*this, UseNativeDynamicTableRead);
    REGISTER_SETTING(*this, _ForbidSensitiveDataInOperationSpec);
    REGISTER_SETTING(*this, DontForceTransformForInputTables);
    REGISTER_SETTING(*this, _RequestOnlyRequiredAttrs);
    REGISTER_SETTING(*this, _LocalTableContentLimit);
    REGISTER_SETTING(*this, ValidatePool);
    REGISTER_SETTING(*this, ValidateClusters);
    REGISTER_SETTING(*this, _QueryDumpFolder);
    REGISTER_SETTING(*this, _QueryDumpAccount);
    REGISTER_SETTING(*this, _QueryDumpTableSizeLimit);
    REGISTER_SETTING(*this, _QueryDumpTableCountPerClusterLimit);
    REGISTER_SETTING(*this, _QueryDumpFileCountPerOperationLimit);
    REGISTER_SETTING(*this, KeepWorldDepForFillOp);
    REGISTER_SETTING(*this, CostBasedOptimizerPartial);
    REGISTER_SETTING(*this, _MinJobStateSizeToPassViaFile);
    REGISTER_SETTING(*this, _SecureTmpRoot);
    REGISTER_SETTING(*this, _SecureTmpWaitForAclDelay);
    REGISTER_SETTING(*this, _SecureTmpWaitForAclMaxAttempts);
    REGISTER_SETTING(*this, _SecureTmpAttributes).Parser([](const TString& v) { return NYT::NodeFromYsonString(v, ::NYson::EYsonType::Node); });
    REGISTER_SETTING(*this, TmpSecurity).Parser([](const TString& v) { return FromString<ETmpSecurityMode>(v); });
    REGISTER_SETTING(*this, _ParseExpressionColumns);
    REGISTER_SETTING(*this, _SecureTmpAccessPeriod);
    REGISTER_SETTING(*this, _FixEndlessLoopInDropIfExists);
    REGISTER_SETTING(*this, _ForbidReservedColumns);
    REGISTER_SETTING(*this, _ReplaceEmptyOpWithTouch);
    REGISTER_SETTING(*this, _PruneSync);
    REGISTER_SETTING(*this, ApplyMaxJobCountToAll);
}

EReleaseTempDataMode GetReleaseTempDataMode(const TYtSettings& settings) {
    return settings.ReleaseTempData.Get().GetOrElse(EReleaseTempDataMode::Finish);
}

EReleaseSnapshotLocksMode GetReleaseSnapshotLocksMode(const TYtSettings& settings) {
    return settings.ReleaseSnapshotLocks.Get().GetOrElse(EReleaseSnapshotLocksMode::Finish);
}

EJoinCollectColumnarStatisticsMode GetJoinCollectColumnarStatisticsMode(const TYtSettings& settings) {
    return settings.JoinCollectColumnarStatistics.Get().GetOrElse(EJoinCollectColumnarStatisticsMode::Async);
}

TString GetUserTablesTmpFolder(const TYtSettings& settings, const TString& cluster) {
    return settings.TablesTmpFolder.Get(cluster).GetOrElse(settings.TmpFolder.Get(cluster).GetOrElse({}));
}

namespace {

bool UsesTmpRoot(TStringBuf folder) {
    TStringBuf path(folder);
    path.SkipPrefix("//");
    return folder.empty() || path == "tmp" || path.StartsWith("tmp/");
}

TDuration CapExpirationTimeout(TDuration ttl, TDuration limit) {
    return ttl && limit ? Min(ttl, limit) : Max(ttl, limit);
}

} // namespace

TDuration GetTempTablesTtl(const TYtSettings& settings, const TString& cluster) {
    const auto ttl = settings.TempTablesTtl.Get().GetOrElse(DEFAULT_TEMP_TABLES_TTL);
    if (const auto& limit = settings._DefaultTempTablesTtl.Get(); limit && UsesTmpRoot(GetUserTablesTmpFolder(settings, cluster))) {
        return CapExpirationTimeout(ttl, *limit);
    }
    return ttl;
}

TDuration GetQueryCacheTtl(const TYtSettings& settings, const TString& cluster) {
    const auto ttl = settings.QueryCacheTtl.Get().GetOrElse(DEFAULT_QUERY_CACHE_TTL);
    // Both query cache TTL settings treat zero as immediate expiration.
    if (const auto& limit = settings._DefaultQueryCacheTtl.Get(); limit && UsesTmpRoot(GetUserTablesTmpFolder(settings, cluster))) {
        return Min(ttl, *limit);
    }
    return ttl;
}

TDuration GetFileCacheTtl(const TYtSettings& settings, TStringBuf fileStorage) {
    const auto ttl = settings.FileCacheTtl.Get().GetOrElse(DEFAULT_FILE_CACHE_TTL);
    if (const auto& limit = settings._DefaultFileCacheTtl.Get(); limit && UsesTmpRoot(fileStorage)) {
        return CapExpirationTimeout(ttl, *limit);
    }
    return ttl;
}

TString GetSecureTmpOwner(const TYqlOperationOptions& operationOptions) {
    if (operationOptions.AgentOwner) {
        return *operationOptions.AgentOwner;
    }

    YQL_ENSURE(operationOptions.AuthenticatedUser);
    return *operationOptions.AuthenticatedUser;
}

TString GetTablesTmpFolder(const TYtSettings& settings, const TString& cluster, const TSecureTmpStatePtr& useSecureTmp, const TYqlOperationOptions& operationOptions) {
    YQL_ENSURE(useSecureTmp);

    auto tablesTmpFolder = GetUserTablesTmpFolder(settings, cluster);
    auto secureTmpRoot = settings._SecureTmpRoot.Get(cluster);
    if (tablesTmpFolder || !useSecureTmp->load() || !secureTmpRoot) {
        return tablesTmpFolder;
    }

    if (operationOptions.ProjectSlug) {
        return TStringBuilder() << *secureTmpRoot << "/project/" << *operationOptions.ProjectSlug;
    } else {
        return TStringBuilder() << *secureTmpRoot << "/personal/" << GetSecureTmpOwner(operationOptions);
    }
}

TYtSettings::TConstPtr TYtConfiguration::Snapshot() const {
    return std::make_shared<const TYtSettings>(*this);
}

size_t TYtVersionedConfiguration::FindNodeVer(const TExprNode& node) {
    auto it = NodeIdToVer.find(node.UniqueId());
    if (it != NodeIdToVer.end()) {
        return it->second;
    }

    size_t ver = 0;
    for (auto& child: node.Children()) {
        ver = Max<size_t>(ver, FindNodeVer(*child));
    }
    NodeIdToVer.emplace(node.UniqueId(), ver);
    return ver;
}

void TYtVersionedConfiguration::CopyNodeVer(const TExprNode& from, const TExprNode& to) {
    const size_t ver = FindNodeVer(from);
    NodeIdToVer.emplace(to.UniqueId(), ver);
}

void TYtVersionedConfiguration::FreezeZeroVersion() {
    if (FrozenSettings.empty()) [[unlikely]] {
        FrozenSettings.push_back(Snapshot());
    }
}

void TYtVersionedConfiguration::PromoteVersion(const TExprNode& node) {
    NodeIdToVer[node.UniqueId()] = FrozenSettings.size();
    FrozenSettings.push_back(Snapshot());
}

TYtSettings::TConstPtr TYtVersionedConfiguration::GetSettingsForNode(const TExprNode& node) {
    FreezeZeroVersion();
    size_t ver = FindNodeVer(node);
    YQL_CLOG(DEBUG, ProviderYt) << "Using settings ver." << ver;
    return FrozenSettings.at(ver);
}

TYtSettings::TConstPtr TYtVersionedConfiguration::GetSettingsVer(size_t ver) {
    FreezeZeroVersion();
    YQL_CLOG(DEBUG, ProviderYt) << "Using settings ver." << ver;
    return FrozenSettings.at(ver);
}

void TYtVersionedConfiguration::ClearVersions() {
    FrozenSettings.clear();
    NodeIdToVer.clear();
}

}
