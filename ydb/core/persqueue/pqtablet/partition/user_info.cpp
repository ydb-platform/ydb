#include "user_info.h"

#include <ydb/core/persqueue/common/percentiles.h>
#include <ydb/core/persqueue/pqtablet/common/constants.h>
#include <ydb/core/persqueue/public/config.h>
#include <ydb/core/persqueue/public/metrics/metrics.h>

#include <library/cpp/containers/absl/flat_hash_map.h>
#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <ydb/library/actors/core/log.h>

namespace NKikimr {
namespace NPQ {

TString EscapeBadChars(const TString& str) {
    TStringBuilder res;
    for (ui32 i = 0; i < str.size();++i) {
        if (str[i] == '|') res << '/';
        else res << str[i];
    }
    return res;
}

namespace NDeprecatedUserData {
    TBuffer Serialize(ui64 offset, ui32 gen, ui32 step, const TString& session) {
        TBuffer data;
        data.Resize(sizeof(ui64) + sizeof(ui32) * 2 + session.size());
        memcpy(data.Data(), &offset, sizeof(ui64));
        memcpy(data.Data() + sizeof(ui64), &gen, sizeof(ui32));
        memcpy(data.Data() + sizeof(ui64) + sizeof(ui32), &step, sizeof(ui32));
        memcpy(data.Data() + sizeof(ui64) + 2 * sizeof(ui32), session.data(), session.size());
        return data;
    }

    void Parse(const TString& data, ui64& offset, ui32& gen, ui32& step, TString& session) {
        YDB_LOG_ENSURE(sizeof(ui64) <= data.size());

        offset = *reinterpret_cast<const ui64*>(data.c_str());
        gen = 0;
        step = 0;
        if (data.size() > sizeof(ui64)) {
            gen = reinterpret_cast<const ui32*>(data.c_str() + sizeof(ui64))[0];
            step = reinterpret_cast<const ui32*>(data.c_str() + sizeof(ui64))[1];
            session = data.substr(sizeof(ui64) + 2 * sizeof(ui32));
        }
    }
} // NDeprecatedUserData

TUserInfo::TUserInfo(
    const TActorContext& ctx,
    NMonitoring::TDynamicCounterPtr streamCountersSubgroup,
    TConstArrayRef<NMonitoring::TDynamicCounterPtr> partitionCountersSubgroups,
    const TString& user,
    const ui64 readRuleGeneration, const bool important, const TDuration availabilityPeriod,
    const NPersQueue::TTopicConverterPtr& topicConverter,
    const ui32 partition, const TString& session, ui64 partitionSession, ui32 gen, ui32 step, i64 offset,
    const ui64 readOffsetRewindSum, const TString& dcId, TInstant readFromTimestamp,
    const TString& dbPath, bool meterRead, const TActorId& pipeClient, bool anyCommits,
    const std::optional<TString>& committedMetadata,
    bool exportCounters
)
    : TUserInfoBase{user, readRuleGeneration, session, gen, step, offset, anyCommits, important, availabilityPeriod,
                    readFromTimestamp, partitionSession, pipeClient, {}, committedMetadata}
    , ActualTimestamps(false)
    , WriteTimestamp(TInstant::Zero())
    , CreateTimestamp(TInstant::Zero())
    , ReadTimestamp(TAppData::TimeProvider->Now())
    , ReadOffset(-1)
    , ReadWriteTimestamp(TInstant::Zero())
    , ReadCreateTimestamp(TInstant::Zero())
    , ReadOffsetRewindSum(readOffsetRewindSum)
    , ReadScheduled(false)
    , HasReadRule(false)
    , TopicConverter(topicConverter)
    , Counter(nullptr)
    , ActiveReads(0)
    , ReadsInQuotaQueue(0)
    , Subscriptions(0)
    , Partition(partition)
    , AvgReadBytes{{TDuration::Seconds(1), SECOND_WINDOW_BUCKETS}, {TDuration::Minutes(1), MINUTE_WINDOW_BUCKETS},
                    {TDuration::Hours(1), HOUR_WINDOW_BUCKETS}, {TDuration::Days(1), DAY_WINDOW_BUCKETS}}
    , AvgReadMessages(TDuration::Minutes(1), MINUTE_WINDOW_BUCKETS)
    , WriteLagMs(TDuration::Minutes(1), LAG_WINDOW_BUCKETS)
    , NoConsumer(user == CLIENTID_WITHOUT_CONSUMER)
    , MeterRead(meterRead)
{
    if (AppData(ctx)->Counters) {
        SetupDetailedMetrics(ctx, partitionCountersSubgroups);

        if (AppData()->PQConfig.GetTopicsAreFirstClassCitizen()) {
            LabeledCounters = CreateProtobufTabletLabeledCounters<EClientLabeledCounters_descriptor>(
                EscapeBadChars(user) + "||" + EscapeBadChars(topicConverter->GetClientsideName()), partition, dbPath);

            if (exportCounters) {
                SetupStreamCounters(streamCountersSubgroup);
            }
        } else {
            LabeledCounters = CreateProtobufTabletLabeledCounters<EClientLabeledCounters_descriptor>(
                user + "/" + (ImporantOrExtendedAvailabilityPeriod(*this) ? "1" : "0") + "/" + topicConverter->GetClientsideName(),
                partition);

            if (exportCounters) {
                SetupTopicCounters(ctx, dcId, ToString<ui32>(partition));
            }
        }
    }
}

TUserInfo::~TUserInfo() {
    if (TotalCacheSize) {
        *TotalCacheSize -= Cache.size();
    }
}

void TUserInfo::ForgetSubscription(i64 endOffset, const TInstant& now) {
    if (Subscriptions > 0)
        --Subscriptions;
    UpdateReadingTimeAndState(endOffset, now);
}

void TUserInfo::UpdateReadingState() {
    Counter.UpdateState(Subscriptions > 0 || ActiveReads > 0 || ReadsInQuotaQueue > 0); //no data for read or got read requests from client
}

void TUserInfo::UpdateReadingTimeAndState(i64 endOffset, TInstant now) {
    Counter.UpdateWorkingTime(now);
    UpdateReadingState();

    if (endOffset == GetReadOffset()) { //no data to read, so emulate client empty reads
        WriteLagMs.Update(0, now);
    }
    if (Subscriptions > 0) {
        ReadTimestamp = now;
    }
}

void TUserInfo::ReadDone(const TActorContext& ctx, const TInstant& now, ui64 readSize, ui32 readCount,
                const TString& clientDC, const TActorId& tablet, bool isExternalRead, i64 endOffset) {
    Y_UNUSED(tablet);
    for (auto& counters : PerPartitionCounters) {
        counters.BytesReadPerPartition->Add(readSize);
        counters.MessagesReadPerPartition->Add(readCount);
    }
    if (BytesRead && !clientDC.empty()) {
        BytesRead.Inc(readSize);
        if (!isExternalRead && BytesReadGrpc) {
            BytesReadGrpc.Inc(readSize);
        }

        if (MsgsRead) {
            MsgsRead.Inc(readCount);
            if (!isExternalRead && MsgsReadGrpc) {
                MsgsReadGrpc.Inc(readCount);
            }
        }

        auto it = BytesReadFromDC.find(clientDC);
        if (it == BytesReadFromDC.end()) {
            auto pos = TopicConverter->GetFederationPath().find("/");
            if (pos != TString::npos) {
                auto labels = NPersQueue::GetLabelsForCustomCluster(TopicConverter, clientDC);
                if (!labels.empty()) {
                    labels.pop_back();
                }
                it = BytesReadFromDC.emplace(clientDC,
                    TMultiCounter(GetServiceCounters(AppData(ctx)->Counters, "pqproxy|readSession"),
                                    labels, {{"ClientDC", clientDC},
                                            {"Client", User},
                                            {"ConsumerPath", MetricsConsumerName(User)}},
                                    {"BytesReadFromDC"}, true)).first;
            }
        }
        if (it != BytesReadFromDC.end())
            it->second.Inc(readSize);
    }
    for (auto& avg : AvgReadBytes) {
        avg.Update(readSize, now);
    }
    AvgReadMessages.Update(readCount, now);
    YDB_LOG_ENSURE(ActiveReads > 0);
    --ActiveReads;
    UpdateReadingTimeAndState(endOffset, now);
    ReadTimestamp = now;
}

static TUserInfo::TPerPartitionCounters CreateDetailedMetricsForSubgroup(const TString& user, NMonitoring::TDynamicCounterPtr subgroup) {
    YDB_LOG_ENSURE(subgroup);

    bool fcc = AppData()->PQConfig.GetTopicsAreFirstClassCitizen();

    auto consumerSubgroup = subgroup->GetSubgroup(
        fcc ? "consumer" : "ConsumerPath",
        MetricsConsumerName(user));

    auto getCounter = [&](const TString& forFCC, const TString& forFederation, bool deriv) {
        return consumerSubgroup->GetExpiringNamedCounter(
            fcc ? "name" : "sensor",
            fcc ? "topic.partition." + forFCC : forFederation + "PerPartition",
            deriv);
    };
    TUserInfo::TPerPartitionCounters counters;
    counters.BytesReadPerPartition = getCounter("read.bytes", "BytesRead", true);
    counters.MessagesReadPerPartition = getCounter("read.messages", "MessagesRead", true);
    counters.MessageLagByLastReadPerPartition = getCounter("read.lag_messages", "MessageLagByLastRead", false);
    counters.MessageLagByCommittedPerPartition = getCounter("committed_lag_messages", "MessageLagByCommitted", false);
    counters.WriteTimeLagMsByLastReadPerPartition = getCounter("write.lag_milliseconds", "WriteTimeLagMsByLastRead", false);
    counters.WriteTimeLagMsByCommittedPerPartition = getCounter("committed_read_lag_milliseconds", "WriteTimeLagMsByCommitted", false);
    counters.TimeSinceLastReadMsPerPartition = getCounter("read.idle_milliseconds", "TimeSinceLastReadMs", false);
    counters.ReadTimeLagMsPerPartition = getCounter("read.lag_milliseconds", "ReadTimeLagMs", false);
    return counters;
}

void TUserInfo::SetupDetailedMetrics(const TActorContext&, TConstArrayRef<NMonitoring::TDynamicCounterPtr> subgroups) {
    TVector<TPerPartitionCounters> counters;
    counters.reserve(subgroups.size());
    for (const auto& subgroup : subgroups) {
        counters.push_back(CreateDetailedMetricsForSubgroup(User, subgroup));
    }
    PerPartitionCounters.swap(counters);
}

void TUserInfo::ResetDetailedMetrics() {
    PerPartitionCounters.clear();
}

void TUserInfo::ResetCounters() {
    BytesRead = {};
    MsgsRead = {};
    BytesReadGrpc = {};
    MsgsReadGrpc = {};
    BytesReadFromDC.clear();
    ReadTimeLag.reset();
    Counter.ResetCounter();
}

void TUserInfo::SetupStreamCounters(NMonitoring::TDynamicCounterPtr subgroup) {
    YDB_LOG_ENSURE(subgroup);
    TVector<std::pair<TString, TString>> subgroups;
    if (!NoConsumer) {
        subgroups.push_back({"consumer", MetricsConsumerName(User)});
    }

    BytesRead = TMultiCounter(subgroup, {}, subgroups, {"topic.read.bytes"}, true, "name");
    MsgsRead = TMultiCounter(subgroup, {}, subgroups,{"topic.read.messages"}, true, "name");
    BytesReadGrpc = TMultiCounter(subgroup, {}, subgroups, {"api.grpc.topic.stream_read.bytes"}, true, "name");
    MsgsReadGrpc = TMultiCounter(subgroup, {}, subgroups, {"api.grpc.topic.stream_read.messages"}, true, "name");

    subgroups.emplace_back("name", "topic.read.lag_milliseconds");
    ReadTimeLag.reset(new TPercentileCounter(
                    subgroup, {}, subgroups, "bin",
                    SLOW_LATENCY_INTERVALS,
                    true));
}

void TUserInfo::SetupTopicCounters(const TActorContext& ctx, const TString& dcId, const TString& partition) {
    auto subgroup = [&](const TString& subsystem) {
        return GetServiceCounters(AppData(ctx)->Counters, subsystem);
    };
    auto aggr = NPersQueue::GetLabels(TopicConverter);
    TVector<std::pair<TString, TString>> additional_labels = {{"Client", User},
                                {"ConsumerPath", MetricsConsumerName(User)}
                            };

    Counter.SetCounter(subgroup("readingTime"),
                        {{"Client", User},
                        {"ConsumerPath", MetricsConsumerName(User)},
                        {"host", dcId},
                        {"Partition", partition}},
                        {"sensor", "ReadTime", true});

    BytesRead = TMultiCounter(subgroup("pqproxy|readSession"), aggr, additional_labels,
                                {"BytesRead"}, true);
    MsgsRead = TMultiCounter(subgroup("pqproxy|readSession"), aggr, additional_labels,
                                {"MessagesRead"}, true);

    additional_labels.push_back({"sensor", "TimeLags"});
    ReadTimeLag.reset(new TPercentileCounter(subgroup("pqproxy|readTimeLag"), aggr,
                    additional_labels, "Interval",
                    SLOW_LATENCY_MS_INTERVALS,
                    true));
}

void TUserInfo::UpdateReadOffset(const i64 offset, TInstant writeTimestamp, TInstant createTimestamp, TInstant now, bool force) {
    ReadOffset = offset;
    ReadWriteTimestamp = writeTimestamp;
    ReadCreateTimestamp = createTimestamp;
    WriteLagMs.Update((ReadWriteTimestamp - ReadCreateTimestamp).MilliSeconds(), ReadWriteTimestamp);
    if (Subscriptions > 0 || force) {
        ReadTimestamp = now;
    }
}

void TUserInfo::AddTimestampToCache(const ui64 offset, TInstant writeTimestamp, TInstant createTimestamp, bool isUserRead, TInstant now) {
    if ((ui64)Max<i64>(Offset, 0) == offset) {
        WriteTimestamp = writeTimestamp;
        CreateTimestamp = createTimestamp;
        ActualTimestamps = true;
        if (ReadOffset == -1) {
            UpdateReadOffset(offset, writeTimestamp, createTimestamp, now);
        }
    }
    if (isUserRead) {
        UpdateReadOffset(offset, writeTimestamp, createTimestamp, now);
        if (ReadTimeLag) {
            ReadTimeLag->IncFor((now - createTimestamp).MilliSeconds(), 1);
        }
    }
    if (!Cache.empty() && Cache.back().first >= offset) //already got data in cache
        return;
    const size_t prevSize = Cache.size();
    Cache.push_back(std::make_pair(offset, std::make_pair(writeTimestamp, createTimestamp)));
    if (Cache.size() > MAX_USER_TS_CACHE_SIZE)
        Cache.pop_front();
    if (TotalCacheSize) {
        *TotalCacheSize += Cache.size() - prevSize;
    }
}

bool TUserInfo::UpdateTimestampFromCache() {
    while (!Cache.empty() && (i64)Cache.front().first < Offset) {
        Cache.pop_front();
        if (TotalCacheSize) {
            --*TotalCacheSize;
        }
    }
    if (!Cache.empty() && Cache.front().first == (ui64)Max<i64>(Offset, 0)) {
        WriteTimestamp = Cache.front().second.first;
        CreateTimestamp = Cache.front().second.second;
        ActualTimestamps = true;
        if (ReadOffset == -1) {
            UpdateReadOffset(Offset - 1, Cache.front().second.first, Cache.front().second.second, TAppData::TimeProvider->Now());
        }
        return true;
    }
    return false;
}

void TUserInfo::SetImportant(bool important, TDuration availabilityPeriod) {
    Important = important;
    AvailabilityPeriod = availabilityPeriod;
    if (!AppData()->PQConfig.GetTopicsAreFirstClassCitizen() && LabeledCounters) {
        LabeledCounters->SetGroup(User + "/" + (ImporantOrExtendedAvailabilityPeriod(*this) ? "1" : "0") + "/" + TopicConverter->GetClientsideName());
    }
}

TUsersInfoStorage::TUsersInfoStorage(
    TString dcId,
    const NPersQueue::TTopicConverterPtr& topicConverter,
    ui32 partition,
    const NKikimrPQ::TPQTabletConfig& config,
    const TString& cloudId,
    const TString& dbId,
    const TString& dbPath,
    const bool isServerless,
    const TString& folderId,
    bool isSupportive
)
    : DCId(std::move(dcId))
    , TopicConverter(topicConverter)
    , Partition(partition)
    , Config(config)
    , CloudId(cloudId)
    , DbId(dbId)
    , DbPath(dbPath)
    , IsServerless(isServerless)
    , FolderId(folderId)
    , IsSupportive(isSupportive)
    , CurReadRuleGeneration(0)
{
}

void TUsersInfoStorage::Init(TActorId tabletActor, TActorId partitionActor, const TActorContext& ctx) {
    YDB_LOG_ENSURE(UsersInfo.empty());
    YDB_LOG_ENSURE(!TabletActor);
    YDB_LOG_ENSURE(!PartitionActor);
    TabletActor = tabletActor;
    PartitionActor = partitionActor;

    if (AppData(ctx)->Counters && AppData()->PQConfig.GetTopicsAreFirstClassCitizen()) {
        StreamCountersSubgroup = NPersQueue::GetCountersForTopic(AppData(ctx)->Counters, IsServerless);
        auto subgroups = NPersQueue::GetSubgroupsForTopic(TopicConverter, CloudId, DbId, DbPath, FolderId);
        for (auto& group : subgroups) {
            StreamCountersSubgroup = StreamCountersSubgroup->GetSubgroup(group.first, group.second);
        }
    }
}

void TUsersInfoStorage::ParseDeprecated(const TString& key, const TString& data, const TActorContext& ctx) {
    YDB_LOG_ENSURE(key.size() >= TKeyPrefix::MarkedSize());
    YDB_LOG_ENSURE(key[TKeyPrefix::MarkPosition()] == TKeyPrefix::MarkUserDeprecated);
    TString user = key.substr(TKeyPrefix::MarkedSize());

    TUserInfo* userInfo = GetIfExists(user);
    if (userInfo && userInfo->Parsed) {
        return;
    }

    ui64 offset = 0;
    ui32 gen = 0;
    ui32 step = 0;
    TString session;
    NDeprecatedUserData::Parse(data, offset, gen, step, session);
    YDB_LOG_ENSURE(offset <= (ui64)Max<i64>(),
        {"description", "Offset is too big"},
        {"offset", offset});

    if (!userInfo) {
        Create(ctx, user, 0, false, TDuration::Zero(), session, 0, gen, step, static_cast<i64>(offset), 0, TInstant::Zero(), {}, false);
    } else {
        userInfo->Session = session;
        userInfo->Generation = gen;
        userInfo->Step = step;
        userInfo->Offset = static_cast<i64>(offset);
    }
}

void TUsersInfoStorage::Parse(const TString& key, const TString& data, const TActorContext& ctx) {
    YDB_LOG_ENSURE(key.size() >= TKeyPrefix::MarkedSize());
    YDB_LOG_ENSURE(key[TKeyPrefix::MarkPosition()] == TKeyPrefix::MarkUser);
    TString user = key.substr(TKeyPrefix::MarkedSize());

    YDB_LOG_ENSURE(sizeof(ui64) <= data.size());

    NKikimrPQ::TUserInfo userData;
    bool res = userData.ParseFromString(data);
    YDB_LOG_ENSURE(res);

    YDB_LOG_ENSURE(userData.GetOffset() <= (ui64)Max<i64>(),
        {"description", "Offset is too big"},
        {"offset", userData.GetOffset()});
    i64 offset = static_cast<i64>(userData.GetOffset());

    TUserInfo* userInfo = GetIfExists(user);
    if (!userInfo) {
        Create(
            ctx, user, userData.GetReadRuleGeneration(), false, TDuration::Zero(), userData.GetSession(), userData.GetPartitionSessionId(),
            userData.GetGeneration(), userData.GetStep(), offset,
            userData.GetOffsetRewindSum(), TInstant::Zero(),  {}, userData.GetAnyCommits(),
            userData.HasCommittedMetadata() ? static_cast<std::optional<TString>>(userData.GetCommittedMetadata()) : std::nullopt
        );
    } else {
        userInfo->Session = userData.GetSession();
        userInfo->Generation = userData.GetGeneration();
        userInfo->Step = userData.GetStep();
        userInfo->Offset = offset;
        userInfo->ReadOffsetRewindSum = userData.GetOffsetRewindSum();
        userInfo->ReadRuleGeneration = userData.GetReadRuleGeneration();
    }
    userInfo = GetIfExists(user);
    YDB_LOG_ENSURE(userInfo);
    userInfo->Parsed = true;
}

void TUsersInfoStorage::Remove(const TString& user, const TActorContext&) {
    auto it = UsersInfo.find(user);
    YDB_LOG_ENSURE(it != UsersInfo.end());
    if (ImporantOrExtendedAvailabilityPeriod(*it->second)) {
        UpdateImportantExtSlice(it->second.Get(), EImportantSliceAction::Remove);
    } else {
        YDB_LOG_ENSURE(!ImportantExtUsersInfoSlice.contains(user),
            {"user", user});
    }
    UsersInfo.erase(it);
}

TInstant TUsersInfoStorage::GetLastReadMetricsUpdateTime() const {
    return LastReadMetricsUpdateTime;
}

void TUsersInfoStorage::SetLastReadMetricsUpdateTime(TInstant time) {
    LastReadMetricsUpdateTime = time;
}

TUserInfo& TUsersInfoStorage::GetOrCreate(const TString& user, const TActorContext& ctx, TMaybe<ui64> readRuleGeneration) {
    auto it = UsersInfo.find(user.empty() ? CLIENTID_WITHOUT_CONSUMER : user);
    if (it == UsersInfo.end()) {
        return Create(
                ctx, user, readRuleGeneration ? *readRuleGeneration : ++CurReadRuleGeneration, false, TDuration::Zero(), "", 0,
                0, 0, 0, 0, TInstant::Zero(), {}, false
        );
    }
    return *it->second;
}

TUsersInfoStorage::TDetailedCounterSubgroup TUsersInfoStorage::GetPartitionCounterSubgroup(const TActorContext& ctx) const {
    if (!DetailedMetricsAreEnabled(Config)) {
        return {nullptr, Config.GetMonitoringProjectId()};
    }
    return GetPartitionCounterSubgroupImpl(ctx, Config.GetMonitoringProjectId());
}

TUsersInfoStorage::TDetailedCounterSubgroup TUsersInfoStorage::GetPartitionCounterSubgroupImpl(const TActorContext& ctx, const TString& monitoringProjectId) const {
    if (IsSupportive) {
        return {nullptr, monitoringProjectId};
    }
    NMonitoring::TDynamicCounterPtr s = AppData(ctx)->Counters;
    if (!s) {
        return {nullptr, monitoringProjectId};
    }
    if (AppData()->PQConfig.GetTopicsAreFirstClassCitizen()) {
        s = s
            ->GetSubgroup("counters", IsServerless ? "topics_per_partition_serverless" : "topics_per_partition")
            ->GetSubgroup("host", "");
        if (!monitoringProjectId.empty()) {
            s = s->GetSubgroup("monitoring_project_id", monitoringProjectId);
        }
        s = s
            ->GetSubgroup("database", Config.GetYdbDatabasePath())
            ->GetSubgroup("cloud_id", CloudId)
            ->GetSubgroup("folder_id", FolderId)
            ->GetSubgroup("database_id", DbId)
            ->GetSubgroup("topic", TopicConverter->GetClientsideName())
            ->GetSubgroup("partition_id", ToString(Partition));
    } else {
        s = s
            ->GetSubgroup("counters", "topics_per_partition")
            ->GetSubgroup("host", "cluster");
        if (!monitoringProjectId.empty()) {
            s = s->GetSubgroup("monitoring_project_id", monitoringProjectId);
        }
        s = s
            ->GetSubgroup("Account", TopicConverter->GetAccount())
            ->GetSubgroup("TopicPath", TopicConverter->GetFederationPath())
            ->GetSubgroup("OriginDC", to_title(TopicConverter->GetCluster()))
            ->GetSubgroup("Partition", ToString(Partition));
    }
    return {s, monitoringProjectId};
}

static bool DetailedMetricsAreEnabledForConsumer(const NKikimrPQ::TPQTabletConfig_TConsumer& consumerConfig) {
    return consumerConfig.GetMetricsLevel() == METRICS_LEVEL_DETAILED
        && !consumerConfig.GetMonitoringProjectId().empty()
        && AppData()->FeatureFlags.GetEnableMetricsLevel();
}

TUsersInfoStorage::TDetailedCounterSubgroup TUsersInfoStorage::GetConsumerCounterSubgroup(const TActorContext& ctx, const NKikimrPQ::TPQTabletConfig_TConsumer& consumerConfig) const {
    if (Config.HasMetricsLevel() && Config.GetMetricsLevel() == METRICS_LEVEL_DISABLED) {
        return {nullptr, consumerConfig.GetMonitoringProjectId()};
    }
    if (!DetailedMetricsAreEnabledForConsumer(consumerConfig)) {
        return {nullptr, consumerConfig.GetMonitoringProjectId()};
    }
    return GetPartitionCounterSubgroupImpl(ctx, consumerConfig.GetMonitoringProjectId());
}

// returns non-null subgroups with unique keys
static TStackOnlyVec<::NMonitoring::TDynamicCounterPtr, 2> FilterDetailedMetricsSubgroups(const TUsersInfoStorage::TDetailedCounterSubgroup& a, const TUsersInfoStorage::TDetailedCounterSubgroup& b) {
    TStackOnlyVec<::NMonitoring::TDynamicCounterPtr, 2> result;
    TStackOnlyVec<TStringBuf, 2> keys;
    for (auto* g : {&a, &b}) {
        if (g->Subgroup != nullptr && FindPtr(keys, g->Key) == nullptr) {
            result.push_back(std::move(g->Subgroup));
            keys.push_back(g->Key);
        }
    }
    return result;
}

void TUsersInfoStorage::SetupCounters(const TActorContext& ctx) {
    const bool exportCounters = !Config.HasMetricsLevel() || Config.GetMetricsLevel() != METRICS_LEVEL_DISABLED;
    for (auto&& [userName, userInfo] : GetAll()) {
        if (!exportCounters) {
            userInfo.ResetCounters();
        } else if (AppData()->PQConfig.GetTopicsAreFirstClassCitizen()) {
            userInfo.SetupStreamCounters(StreamCountersSubgroup);
        } else {
            userInfo.SetupTopicCounters(ctx, DCId, ToString(Partition));
        }
    }
}

void TUsersInfoStorage::SetupDetailedMetrics(const TActorContext& ctx) {
    const TDetailedCounterSubgroup partitionSubgroup = GetPartitionCounterSubgroup(ctx);
    const bool hasConsumerWithDetailedMetrics = FindIfPtr(Config.GetConsumers(), DetailedMetricsAreEnabledForConsumer) != nullptr;
    absl::flat_hash_map<std::string_view, const NKikimrPQ::TPQTabletConfig_TConsumer*> configMap;
    if (hasConsumerWithDetailedMetrics) {
        configMap.reserve(Config.ConsumersSize());
        for (const auto& consumerConfig : Config.GetConsumers()) {
            configMap.emplace(consumerConfig.GetName(), &consumerConfig);
        }
    }
    for (auto&& [userName, userInfo] : GetAll()) {
        TDetailedCounterSubgroup consumerSubgroup;
        if (hasConsumerWithDetailedMetrics) {
            if (const auto* consumerConfig = MapFindPtr(configMap, userName)) {
                consumerSubgroup = GetConsumerCounterSubgroup(ctx, **consumerConfig);
            }
        }
        userInfo.SetupDetailedMetrics(ctx, FilterDetailedMetricsSubgroups(partitionSubgroup, consumerSubgroup));
    }
}

void TUsersInfoStorage::ResetDetailedMetrics() {
    for (auto&& userInfo : GetAll()) {
        userInfo.second.ResetDetailedMetrics();
    }
}

const TUserInfo* TUsersInfoStorage::GetIfExists(const TString& user) const {
    auto it = UsersInfo.find(user);
    return it != UsersInfo.end() ? &*it->second : nullptr;
}

TUserInfo* TUsersInfoStorage::GetIfExists(const TString& user) {
    auto it = UsersInfo.find(user);
    return it != UsersInfo.end() ? &*it->second : nullptr;
}

TIntrusivePtr<TUserInfo> TUsersInfoStorage::CreateUserInfo(const TActorContext& ctx,
                                            const TString& user,
                                            const ui64 readRuleGeneration,
                                            bool important,
                                            const TDuration availabilityPeriod,
                                            const TString& session,
                                            ui64 partitionSessionId,
                                            ui32 gen, ui32 step, i64 offset, ui64 readOffsetRewindSum,
                                            TInstant readFromTimestamp, const TActorId& pipeClient, bool anyCommits,
                                            const std::optional<TString>& committedMetadata) const
{
    TString defaultServiceType = AppData(ctx)->PQConfig.GetDefaultClientServiceType().GetName();
    const auto* consumerConfig = FindIfPtr(Config.GetConsumers(), [&user](const auto& consumer) { return consumer.GetName() == user; });
    const TString userServiceType = consumerConfig ? consumerConfig->GetServiceType() : "";
    bool meterRead = userServiceType.empty() || userServiceType == defaultServiceType;
    const TDetailedCounterSubgroup partitionSubgroup = GetPartitionCounterSubgroup(ctx);
    const TDetailedCounterSubgroup consumerSubgroup = consumerConfig ? GetConsumerCounterSubgroup(ctx, *consumerConfig) : TDetailedCounterSubgroup{};

    auto userInfo = MakeIntrusive<TUserInfo>(
        ctx, StreamCountersSubgroup, FilterDetailedMetricsSubgroups(partitionSubgroup, consumerSubgroup),
        user, readRuleGeneration, important, availabilityPeriod, TopicConverter, Partition,
        session, partitionSessionId, gen, step, offset, readOffsetRewindSum, DCId, readFromTimestamp, DbPath,
        meterRead, pipeClient, anyCommits, committedMetadata,
        !Config.HasMetricsLevel() || Config.GetMetricsLevel() != METRICS_LEVEL_DISABLED
    );
    if (consumerConfig) {
        userInfo->Type = consumerConfig->GetType();
    }
    return userInfo;
}

TUserInfoBase TUsersInfoStorage::CreateUserInfo(const TString& user,
                                            TMaybe<ui64> readRuleGeneration) const
{
    return TUserInfoBase{user, readRuleGeneration ? *readRuleGeneration : ++CurReadRuleGeneration,
                          "", 0, 0, 0, false, false, TDuration::Zero(), {}, 0, {}, {}};
}

TUserInfo& TUsersInfoStorage::Create(
        const TActorContext& ctx, const TString& user, const ui64 readRuleGeneration,
        bool important, const TDuration availabilityPeriod, const TString& session,
        ui64 partitionSessionId, ui32 gen, ui32 step, i64 offset, ui64 readOffsetRewindSum,
        TInstant readFromTimestamp, const TActorId& pipeClient, bool anyCommits,
        const std::optional<TString>& committedMetadata
) {
    TIntrusivePtr<TUserInfo> userInfo = CreateUserInfo(ctx, user, readRuleGeneration, important, availabilityPeriod, session, partitionSessionId,
                                              gen, step, offset, readOffsetRewindSum, readFromTimestamp, pipeClient,
                                              anyCommits, committedMetadata);
    auto result = UsersInfo.emplace(user, userInfo);
    YDB_LOG_ENSURE(result.second);
    userInfo->TotalCacheSize = TotalCacheSize;
    if (ImporantOrExtendedAvailabilityPeriod(*userInfo)) {
        UpdateImportantExtSlice(userInfo.Get(), EImportantSliceAction::Insert);
    }
    return *userInfo;
}

void TUsersInfoStorage::UpdateImportantExtSlice(TUserInfo* userInfo, EImportantSliceAction action) {
    Y_ASSERT(userInfo != nullptr);
    switch (action) {
        using enum EImportantSliceAction;
        case Insert: {
            YDB_LOG_ENSURE(ImportantExtUsersInfoSlice.emplace(userInfo->User, userInfo).second,
                {"user", userInfo->User});
            break;
        }
        case Remove: {
            YDB_LOG_ENSURE(ImportantExtUsersInfoSlice.erase(userInfo->User) > 0,
                {"user", userInfo->User});
            break;
        }
    }
}

ui64 TUsersInfoStorage::GetMemoryUsage() const {
    // AvgReadBytes, AvgReadMessages and WriteLagMs
    static constexpr ui64 windowsBytes = sizeof(ui64) * (AVG_WINDOWS_BUCKETS + MINUTE_WINDOW_BUCKETS + LAG_WINDOW_BUCKETS);
    static constexpr ui64 userBytes = sizeof(decltype(UsersInfo)::value_type) + HASH_NODE_OVERHEAD_BYTES
        + sizeof(TUserInfo) + windowsBytes;

    return UsersInfo.size() * userBytes + *TotalCacheSize * sizeof(decltype(TUserInfo::Cache)::value_type);
}

void TUsersInfoStorage::Clear(const TActorContext&) {
    ImportantExtUsersInfoSlice.clear();
    UsersInfo.clear();
}

void TUsersInfoStorage::SetImportant(TUserInfo& userInfo, bool important, TDuration availabilityPeriod) {
    bool prev = ImporantOrExtendedAvailabilityPeriod(userInfo);
    userInfo.SetImportant(important, availabilityPeriod);
    bool curr = ImporantOrExtendedAvailabilityPeriod(userInfo);
    if (prev && !curr) {
        UpdateImportantExtSlice(&userInfo, EImportantSliceAction::Remove);
    } else if (!prev && curr) {
        UpdateImportantExtSlice(&userInfo, EImportantSliceAction::Insert);
    }
}

} //NPQ
} //NKikimr
