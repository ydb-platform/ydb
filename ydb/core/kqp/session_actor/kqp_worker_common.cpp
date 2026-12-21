#include "kqp_worker_common.h"

#include <ydb/library/security/util.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_SLOW_LOG

namespace NKikimr::NKqp {

using namespace NYql;

namespace {

bool IsSameProtoTypeImpl(const NKikimrMiniKQL::TDataType& actual, const NKikimrMiniKQL::TDataType& expected) {
    return actual.GetScheme() == expected.GetScheme() &&
        actual.GetDecimalParams().GetPrecision() == expected.GetDecimalParams().GetPrecision() &&
        actual.GetDecimalParams().GetScale() == expected.GetDecimalParams().GetScale();
}

bool IsSameProtoTypeImpl(const NKikimrMiniKQL::TTupleType& actual, const NKikimrMiniKQL::TTupleType& expected) {
    size_t size = actual.ElementSize();
    if (size != expected.ElementSize()) {
        return false;
    }
    for (size_t i = 0; i < size; ++i) {
        if (!IsSameProtoType(actual.GetElement(i), expected.GetElement(i))) {
            return false;
        }
    }
    return true;
}

bool IsSameProtoTypeImpl(const NKikimrMiniKQL::TStructType& actual, const NKikimrMiniKQL::TStructType& expected) {
    size_t size = actual.MemberSize();
    if (size != expected.MemberSize()) {
        return false;
    }
    std::map<TString, NKikimrMiniKQL::TType> expected_fields;
    for (size_t i = 0; i < size; ++i) {
        auto& st = expected.GetMember(i);
        expected_fields.emplace(st.GetName(), st.GetType());
    }
    for (size_t i = 0; i < size; ++i) {
        auto& f = actual.GetMember(i);
        auto it = expected_fields.find(f.GetName());
        if (it == expected_fields.end()) {
            return false;
        }

        if (!IsSameProtoType(f.GetType(), it->second)) {
            return false;
        }
    }
    return true;
}

bool IsSameProtoTypeImpl(const NKikimrMiniKQL::TVariantType& actual, const NKikimrMiniKQL::TVariantType& expected) {
    if (actual.GetTypeCase() != expected.GetTypeCase()) {
        return false;
    }
    switch (actual.GetTypeCase()) {
        case NKikimrMiniKQL::TVariantType::kTupleItems:
            return IsSameProtoTypeImpl(actual.GetTupleItems(), expected.GetTupleItems());
        case NKikimrMiniKQL::TVariantType::kStructItems:
            return IsSameProtoTypeImpl(actual.GetStructItems(), expected.GetStructItems());
        case NKikimrMiniKQL::TVariantType::TYPE_NOT_SET:
            Y_ENSURE(false, "Variant type not set");
            return false;
    }
}

} // namespace

TKikimrQueryLimits GetQueryLimits(const TKqpWorkerSettings& settings) {
    const auto& queryLimitsProto = settings.TableService.GetQueryLimits();
    const auto& phaseLimitsProto = queryLimitsProto.GetPhaseLimits();

    TKikimrQueryLimits queryLimits;
    auto& phaseLimits = queryLimits.PhaseLimits;
    phaseLimits.AffectedShardsLimit = phaseLimitsProto.GetAffectedShardsLimit();
    phaseLimits.ReadsetCountLimit = phaseLimitsProto.GetReadsetCountLimit();
    phaseLimits.ComputeNodeMemoryLimitBytes = phaseLimitsProto.GetComputeNodeMemoryLimitBytes();
    phaseLimits.TotalReadSizeLimitBytes = phaseLimitsProto.GetTotalReadSizeLimitBytes();

    return queryLimits;
}

void SlowLogQuery(const TActorContext &ctx, const TKikimrConfiguration* config, const TKqpRequestInfo& requestInfo,
    const TDuration& duration, Ydb::StatusIds::StatusCode status, const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, ui64 parametersSize,
    NKikimrKqp::TEvQueryResponse *record, const std::function<TString()> extractQueryText)
{
    auto logSettings = ctx.LoggerSettings();
    if (!logSettings) {
        return;
    }

    ui32 thresholdMs = 0;
    NActors::NLog::EPriority priority;

    if (logSettings->Satisfies(NActors::NLog::PRI_TRACE, NKikimrServices::KQP_SLOW_LOG)) {
        priority = NActors::NLog::PRI_TRACE;
        thresholdMs = config->_KqpSlowLogTraceThresholdMs.Get().GetRef();
    } else if (logSettings->Satisfies(NActors::NLog::PRI_NOTICE, NKikimrServices::KQP_SLOW_LOG)) {
        priority = NActors::NLog::PRI_NOTICE;
        thresholdMs = config->_KqpSlowLogNoticeThresholdMs.Get().GetRef();
    } else if (logSettings->Satisfies(NActors::NLog::PRI_WARN, NKikimrServices::KQP_SLOW_LOG)) {
        priority = NActors::NLog::PRI_WARN;
        thresholdMs = config->_KqpSlowLogWarningThresholdMs.Get().GetRef();
    } else {
        return;
    }

    if (duration >= TDuration::MilliSeconds(thresholdMs)) {
        auto username = userToken->GetUserSID();
        if (username.empty()) {
            username = "UNAUTHENTICATED";
        }

        Y_DEBUG_ABORT_UNLESS(extractQueryText);
        auto protectedQueryText = NKikimr::ProtectQueryForLoggingIfSensitive(extractQueryText());

        auto paramsSize = TStringBuilder()
            << ToString(parametersSize)
            << 'b';

        ui64 resultsSize = 0;
        for (auto& result : record->GetResponse().GetYdbResults()) {
            resultsSize += result.ByteSize();
        }

        YDB_LOG_CTX(ctx, priority, "Slow query, b",
            {"requestInfo", requestInfo},
            {"duration", duration},
            {"status", status},
            {"user", username},
            {"results", resultsSize},
            {"text", EscapeC(protectedQueryText)},
            {"parameters", paramsSize});
    }
}

bool IsSameProtoType(const NKikimrMiniKQL::TType& actual, const NKikimrMiniKQL::TType& expected) {
    if (actual.GetKind() != expected.GetKind()) {
        return false;
    }

    switch (actual.GetKind()) {
        case NKikimrMiniKQL::ETypeKind::Void:
            return true;
        case NKikimrMiniKQL::ETypeKind::Data:
            return IsSameProtoTypeImpl(actual.GetData(), expected.GetData());
        case NKikimrMiniKQL::ETypeKind::Optional:
            return IsSameProtoType(actual.GetOptional().GetItem(), expected.GetOptional().GetItem());
        case NKikimrMiniKQL::ETypeKind::EmptyList:
            return true;
        case NKikimrMiniKQL::ETypeKind::List:
            return IsSameProtoType(actual.GetList().GetItem(), expected.GetList().GetItem());
        case NKikimrMiniKQL::ETypeKind::Tuple:
            return IsSameProtoTypeImpl(actual.GetTuple(), expected.GetTuple());
        case NKikimrMiniKQL::ETypeKind::Struct:
            return IsSameProtoTypeImpl(actual.GetStruct(), expected.GetStruct());
        case NKikimrMiniKQL::ETypeKind::EmptyDict:
            return true;
        case NKikimrMiniKQL::ETypeKind::Dict:
            return IsSameProtoType(actual.GetDict().GetKey(), expected.GetDict().GetKey()) &&
                IsSameProtoType(actual.GetDict().GetPayload(), expected.GetDict().GetPayload());
        case NKikimrMiniKQL::ETypeKind::Variant:
            return IsSameProtoTypeImpl(actual.GetVariant(), expected.GetVariant());
        case NKikimrMiniKQL::ETypeKind::Null:
            return true;
        case NKikimrMiniKQL::ETypeKind::Pg:
            return actual.GetPg().Getoid() == expected.GetPg().Getoid();
        case NKikimrMiniKQL::ETypeKind::Tagged:
            return (actual.GetTagged().GetTag() == expected.GetTagged().GetTag()) &&
                IsSameProtoType(actual.GetTagged().GetItem(), expected.GetTagged().GetItem());
        case NKikimrMiniKQL::ETypeKind::Unknown:
        case NKikimrMiniKQL::ETypeKind::Reserved_14:
            return false;
    }
}

bool CanCacheQuery(const NKqpProto::TKqpPhyQuery& query) {
    for (const auto& tx : query.GetTransactions()) {
        // Keep CHECKSUM TABLE plans cacheable so Table API clients can execute them by prepared query ID.
        if (tx.GetType() == NKqpProto::TKqpPhyTx::TYPE_SCHEME && !tx.GetSchemeOperation().HasPublishChecksum()) {
            return false;
        }

        if (const auto* sink = FindTableTruncateSink(tx)) {
            const auto& table = sink->GetTableTruncateSettings().GetTable();
            if (query.TransactionsSize() != 1 || !table.GetOwnerId() || !table.GetTableId() || !table.GetVersion()) {
                return false;
            }
        }

        for (const auto& stage : tx.GetStages()) {
            for (const auto& source : stage.GetSources()) {
                if (!source.HasExternalSource()) {
                    continue;
                }
                const auto& externalSourceType = source.GetExternalSource().GetType();

                // S3 provider stores S3 paths to read in AST,
                // S3 and solomon providers may use runtime listing,
                // YT provider opens read session during compilation,
                // so we can't cache such queries
                if (externalSourceType == "S3Source" ||
                    externalSourceType == "SolomonSource" ||
                    externalSourceType == YtProviderName) {
                    return false;
                }
            }
        }
    }

    return true;
}

} // namespace NKikimr::NKqp
