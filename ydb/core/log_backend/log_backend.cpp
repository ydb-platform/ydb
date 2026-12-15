#include "log_backend.h"
#include "json_envelope.h"
#include "log_backend_build.h"
#include <ydb/core/audit/audit_log_service.h>
#include <ydb/core/base/counters.h>

#include <library/cpp/unified_agent_client/proto/unified_agent.pb.h>
#include <google/protobuf/io/coded_stream.h>

#include <util/system/mutex.h>

#include <optional>

namespace NKikimr {

struct TAuditPayloadLimits {
    size_t Raw = Max<size_t>();
    size_t WithFraming = Max<size_t>();
};

class TAuditLogBackend final : public TLogBackend, public NAudit::ILimitedAuditLogBackend {
public:
    TAuditLogBackend(const TString& jsonEnvelope, THolder<TLogBackend> logBackend, TAuditPayloadLimits limits = {})
        : LogBackend(std::move(logBackend))
        , Limits(limits)
    {
        if (jsonEnvelope) {
            JsonEnvelope.emplace(jsonEnvelope);
        }
    }

    size_t MaxRecordBytes() const override {
        return Limits.Raw;
    }

    size_t FallbackRecordBytes() const override {
        return Limits.WithFraming;
    }

    TString Prepare(TString line) const override {
        if (JsonEnvelope) {
            return JsonEnvelope->ApplyJsonEnvelope(line);
        }
        return line;
    }

    void WritePrepared(TStringBuf primary, TStringBuf fallback) override {
        const TLogRecord record(ELogPriority::TLOG_INFO, primary.data(), primary.size());
        if (fallback) {
            if (auto* agent = dynamic_cast<NUnifiedAgent::ILogBackendWithFallback*>(LogBackend.Get())) {
                agent->WriteDataWithFallback(record, TLogRecord(record.Priority, fallback.data(), fallback.size()));
                return;
            }
        }
        LogBackend->WriteData(record);
    }

    void WriteData(const TLogRecord& rec) override {
        if (!JsonEnvelope) {
            LogBackend->WriteData(rec);
            return;
        }

        try {
            TLogRecord record = rec;
            TString data = JsonEnvelope->ApplyJsonEnvelope(TStringBuf(record.Data, record.Len));
            record.Data = data.data();
            record.Len = data.size();
            LogBackend->WriteData(record);
        } catch (const std::exception& ex) {
            try {
                TStringBuilder error;
                error << "Exception on writing audit log line with json envelope: " << ex.what();
                TString data = JsonEnvelope->ApplyJsonEnvelope(error);
                TLogRecord record = rec;
                record.Data = data.data();
                record.Len = data.size();
                LogBackend->WriteData(record);
            } catch (...) {
            }
            throw;
        }
    }

    void ReopenLog() override {
        LogBackend->ReopenLog();
    }

    void ReopenLogNoFlush() override {
        LogBackend->ReopenLogNoFlush();
    }

    ELogPriority FiltrationLevel() const override {
        return LogBackend->FiltrationLevel();
    }

    size_t QueueSize() const override {
        return LogBackend->QueueSize();
    }

private:
    std::optional<TJsonEnvelope> JsonEnvelope;
    const THolder<TLogBackend> LogBackend;
    const TAuditPayloadLimits Limits;
};

TAutoPtr<TLogBackend> CreateLogBackendWithUnifiedAgent(
        const TKikimrRunConfig& runConfig,
        NMonitoring::TDynamicCounterPtr counters)
{
    if (runConfig.AppConfig.HasLogConfig()) {
        const auto& logConfig = runConfig.AppConfig.GetLogConfig();
        const auto& dnConfig = runConfig.AppConfig.GetDynamicNameserviceConfig();
        TAutoPtr<TLogBackend> logBackend = TLogBackendBuildHelper::CreateLogBackendFromLogConfig(logConfig);
        if (logConfig.HasUAClientConfig()) {
            const auto& uaClientConfig = logConfig.GetUAClientConfig();
            auto uaCounters = GetServiceCounters(counters, "utils")->GetSubgroup("subsystem", "ua_client");
            auto logName = uaClientConfig.GetLogName();
            auto maxStaticNodeId = dnConfig.GetMaxStaticNodeId();
            TAutoPtr<TLogBackend> uaLogBackend = TLogBackendBuildHelper::CreateLogBackendFromUAClientConfig(
                uaClientConfig,
                uaCounters,
                logName,
                runConfig.NodeId <= maxStaticNodeId ? "static" : "slot",
                runConfig.TenantName,
                logConfig.HasClusterName() ? logConfig.GetClusterName() : ""
            );
            logBackend = logBackend ? NActors::CreateCompositeLogBackend({logBackend, uaLogBackend}) : uaLogBackend;
        }
        if (logBackend) {
            return logBackend;
        }
    }

    return NActors::CreateStderrBackend();
}

TAutoPtr<TLogBackend> CreateMeteringLogBackendWithUnifiedAgent(
        const TKikimrRunConfig& runConfig,
        NMonitoring::TDynamicCounterPtr counters)
{
    TAutoPtr<TLogBackend> logBackend;
    if (!runConfig.AppConfig.HasMeteringConfig())
        return logBackend;

    const auto& meteringConfig = runConfig.AppConfig.GetMeteringConfig();
    if (meteringConfig.HasMeteringFilePath()) {
        const auto& filePath = meteringConfig.GetMeteringFilePath();
        try {
            logBackend = new TFileLogBackend(filePath);
        } catch (const TFileError& ex) {
            Cerr << "CreateMeteringLogBackendWithUnifiedAgent: failed to open file '" << filePath << "': " << ex.what() << Endl;
            exit(1);
        }
    }

    if (meteringConfig.GetUnifiedAgentEnable() && runConfig.AppConfig.HasLogConfig() && runConfig.AppConfig.GetLogConfig().HasUAClientConfig()) {
        const auto& logConfig = runConfig.AppConfig.GetLogConfig();
        const auto& dnConfig = runConfig.AppConfig.GetDynamicNameserviceConfig();
        const auto& uaClientConfig = logConfig.GetUAClientConfig();
        auto uaCounters = GetServiceCounters(counters, "utils")->GetSubgroup("subsystem", "ua_client");
        auto logName = meteringConfig.HasLogName()
            ? meteringConfig.GetLogName()
            : uaClientConfig.GetLogName();
        auto maxStaticNodeId = dnConfig.GetMaxStaticNodeId();
        TAutoPtr<TLogBackend> uaLogBackend = TLogBackendBuildHelper::CreateLogBackendFromUAClientConfig(
            uaClientConfig,
            uaCounters,
            logName,
            runConfig.NodeId <= maxStaticNodeId ? "static" : "slot",
            runConfig.TenantName,
            logConfig.HasClusterName() ? logConfig.GetClusterName() : ""
        );
        logBackend = logBackend ? NActors::CreateCompositeLogBackend({logBackend, uaLogBackend}) : uaLogBackend;
    }

    if (logBackend) {
        return logBackend;
    }
    return NActors::CreateStderrBackend();
}

TAutoPtr<TLogBackend> CreateAuditLogFileBackend(
        const TKikimrRunConfig& runConfig)
{
    TAutoPtr<TLogBackend> logBackend;
    if (!runConfig.AppConfig.HasAuditConfig())
        return logBackend;

    const auto& auditConfig = runConfig.AppConfig.GetAuditConfig();
    if (auditConfig.HasFileBackend() && auditConfig.GetFileBackend().HasFilePath()) {
        const auto& filePath = auditConfig.GetFileBackend().GetFilePath();
        try {
            logBackend = new TFileLogBackend(filePath);
        } catch (const TFileError& ex) {
            Cerr << "CreateAuditLogFileBackend: failed to open file '" << filePath << "': " << ex.what() << Endl;
            exit(1);
        }
    }

    return logBackend;
}


static const NKikimrConfig::TUAClientConfig& GetAuditUAClientConfig(const NKikimrConfig::TAppConfig& appConfig) {
    const auto& uaBackend = appConfig.GetAuditConfig().GetUnifiedAgentBackend();
    return uaBackend.HasUAClientConfig() ? uaBackend.GetUAClientConfig() : appConfig.GetLogConfig().GetUAClientConfig();
}

static TAuditPayloadLimits AuditPayloadLimits(const NKikimrConfig::TUAClientConfig& config) {
    const size_t grpcLimit = config.HasGrpcMaxMessageSize()
        ? config.GetGrpcMaxMessageSize() : NUnifiedAgent::TClientParameters::DefaultGrpcMaxMessageSize;
    const auto empty = NUnifiedAgent::MakeDefaultRecordConverter()->Convert(TLogRecord(ELogPriority::TLOG_INFO, "", 0));

    // The raw limit selects the primary record. Reserve worst-case protobuf
    // framing only for a fallback, which the UA client may need after handshake.
    NUnifiedAgentProto::Request request;
    auto* batch = request.MutableDataBatch();
    batch->AddSeqNo(Max<ui64>());
    batch->AddTimestamp(Max<ui64>());
    batch->AddPayload("");
    for (const auto& [key, value] : *empty.Meta) {
        auto* item = batch->AddMeta();
        item->SetKey(key);
        item->AddValue(value);
    }
    // Both payload and data_batch have one-byte lengths in the empty request.
    const auto lengthBytes = google::protobuf::io::CodedOutputStream::VarintSize64(grpcLimit);
    const size_t wireOverhead = request.ByteSizeLong() + 2 * (lengthBytes - 1);
    const size_t rawOverhead = NUnifiedAgent::SizeOf(empty);
    const size_t rawLimit = Min<size_t>(grpcLimit, config.GetMaxInflightBytes());
    return {
        .Raw = rawLimit > rawOverhead ? rawLimit - rawOverhead : 0,
        .WithFraming = grpcLimit > wireOverhead ? grpcLimit - wireOverhead : 0,
    };
}

THolder<TLogBackend> TLogBackendBuildHelper::WrapAuditLogUnifiedAgentBackend(
        THolder<TLogBackend> backend, const NKikimrConfig::TAppConfig& appConfig) {
    return MakeHolder<TAuditLogBackend>(appConfig.GetAuditConfig().GetUnifiedAgentBackend().GetLogJsonEnvelope(),
        std::move(backend), AuditPayloadLimits(GetAuditUAClientConfig(appConfig)));
}

TAutoPtr<TLogBackend> CreateAuditLogUnifiedAgentBackend(
        const TKikimrRunConfig& runConfig,
        NMonitoring::TDynamicCounterPtr counters)
{
    const auto& appConfig = runConfig.AppConfig;
    TAutoPtr<TLogBackend> logBackend;

    if (!appConfig.HasAuditConfig() || !appConfig.GetAuditConfig().HasUnifiedAgentBackend()) {
        return logBackend;
    }

    const auto& uaBackend = appConfig.GetAuditConfig().GetUnifiedAgentBackend();

    if (!uaBackend.HasUAClientConfig() && !(appConfig.HasLogConfig() && appConfig.GetLogConfig().HasUAClientConfig())) {
        return logBackend;
    }

    auto clusterName = appConfig.HasLogConfig() && appConfig.GetLogConfig().HasClusterName() ? appConfig.GetLogConfig().GetClusterName() : "";
    const auto& dnConfig = appConfig.GetDynamicNameserviceConfig();
    auto uaCounters = GetServiceCounters(counters, "utils")->GetSubgroup("subsystem", "ua_client");
    const auto& maxStaticNodeId = dnConfig.GetMaxStaticNodeId();
    const auto& uaClientConfig = GetAuditUAClientConfig(appConfig);
    const auto& logName = uaBackend.HasLogName() ? uaBackend.GetLogName() : uaClientConfig.GetLogName();

    return TLogBackendBuildHelper::CreateLogBackendFromUAClientConfig(
        uaClientConfig,
        uaCounters,
        logName,
        runConfig.NodeId <= maxStaticNodeId ? "static" : "slot",
        runConfig.TenantName,
        clusterName
    );
}

THolder<TLogBackend> MaybeWrapWithJsonEnvelope(THolder<TLogBackend> logBackend, const TString& jsonEnvelope) {
    Y_ASSERT(logBackend);
    if (jsonEnvelope.empty()) {
        return logBackend;
    }

    return MakeHolder<TAuditLogBackend>(jsonEnvelope, std::move(logBackend));
}

TMap<NKikimrConfig::TAuditConfig::EFormat, TVector<THolder<TLogBackend>>> CreateAuditLogBackends(
        const TKikimrRunConfig& runConfig,
        NMonitoring::TDynamicCounterPtr counters) {
    TMap<NKikimrConfig::TAuditConfig::EFormat, TVector<THolder<TLogBackend>>> logBackends;

    if (runConfig.AppConfig.HasAuditConfig()) {
        const auto& auditConfig = runConfig.AppConfig.GetAuditConfig();
        if (auditConfig.HasStderrBackend()) {
            auto logBackend = NActors::CreateStderrBackend();
            auto format = auditConfig.GetStderrBackend().GetFormat();
            logBackends[format].push_back(MaybeWrapWithJsonEnvelope(std::move(logBackend), auditConfig.GetStderrBackend().GetLogJsonEnvelope()));
        }

        if (auditConfig.HasFileBackend()) {
            auto logBackend = CreateAuditLogFileBackend(runConfig);
            if (logBackend) {
                auto format = auditConfig.GetFileBackend().GetFormat();
                logBackends[format].push_back(MaybeWrapWithJsonEnvelope(std::move(logBackend), auditConfig.GetFileBackend().GetLogJsonEnvelope()));
            }
        }

        if (auditConfig.HasUnifiedAgentBackend()) {
            auto logBackend = CreateAuditLogUnifiedAgentBackend(runConfig, counters);
            if (logBackend) {
                auto format = auditConfig.GetUnifiedAgentBackend().GetFormat();
                logBackends[format].push_back(TLogBackendBuildHelper::WrapAuditLogUnifiedAgentBackend(
                    std::move(logBackend), runConfig.AppConfig));
            }
        }
    }

    return logBackends;
}


} // NKikimr
