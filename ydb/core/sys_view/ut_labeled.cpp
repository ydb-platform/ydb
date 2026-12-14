#include "ut_common.h"

#include "ut_common.h"

#include <ydb/core/base/counters.h>
#include <ydb/core/sys_view/common/events.h>
#include <ydb/core/protos/counters_pq.pb.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/persqueue/ut/common/pq_ut_common.h>

#include <ydb/library/actors/core/monotonic.h>

namespace NKikimr {
namespace NSysView {

using namespace NYdb;
using namespace NYdb::NTable;
using namespace NYdb::NScheme;

const ui32 partitionsN = 32;
const TString topicName = "topic";


namespace {

void CreateDatabase(TTestEnv& env, const TString& databaseName) {
    auto subdomain = GetSubDomainDeclareSettings(databaseName);
    UNIT_ASSERT_VALUES_EQUAL(NMsgBusProxy::MSTATUS_OK,
        env.GetClient().CreateExtSubdomain("/Root", subdomain));

    env.GetTenants().Run("/Root/" + databaseName, 2);

    auto subdomainSettings = GetSubDomainDefaultSettings(databaseName, env.GetPools());
    subdomainSettings.SetExternalSysViewProcessor(true);
    subdomainSettings.SetExternalSchemeShard(true);
    UNIT_ASSERT_VALUES_EQUAL(NMsgBusProxy::MSTATUS_OK,
        env.GetClient().AlterExtSubdomain("/Root", subdomainSettings));
}

bool CheckCounter(::NMonitoring::TDynamicCounterPtr group, const char* sensorName, ui32 refValue,
                  bool isDerivative) {
    auto value = group->GetNamedCounter("name", sensorName, isDerivative)->Val();
    Cerr << "CHECK COUNTER " << sensorName << " wait " << refValue << " got " << value << "\n";
    return (value == refValue);
}

bool CheckLtCounter(::NMonitoring::TDynamicCounterPtr group, const char* sensorName, ui32 refValue,
                  bool isDerivative) {
    auto value = group->GetNamedCounter("name", sensorName, isDerivative)->Val();
    Cerr << "CHECK COUNTER " << sensorName << " wait less than " << refValue << " got " << value << "\n";
    return (value <= refValue);
}

bool CheckLabeledCounters(::NMonitoring::TDynamicCounterPtr databaseGroup, const TString& dbId,
    std::function<bool(::NMonitoring::TDynamicCounterPtr)> particularCountersCheck, bool dumpCounters) {
    bool isGood{true};
    Y_UNUSED(dbId);

    auto topicGroup = databaseGroup
            ->GetSubgroup("cloud_id", "")
            ->GetSubgroup("folder_id", "")
            ->GetSubgroup("database_id", "")
            ->GetSubgroup("host", "")
            ->GetSubgroup("topic", topicName);
    {
        if (dumpCounters) {
            TStringStream ss;
            topicGroup->OutputHtml(ss);
            Cerr << ss.Str() << Endl;
        }

        isGood &= particularCountersCheck(topicGroup);
    }

    return isGood;
}

void GetCounters(TTestEnv& env, const TString& databaseName, const TString& databasePath,
                 std::function<bool(::NMonitoring::TDynamicCounterPtr)> particularCountersCheck) {
    const auto deadline = TMonotonic::Now() + TDuration::Seconds(350);
    auto nextDump = TMonotonic::Now();
    while (TMonotonic::Now() < deadline) {
        // Poll readiness more frequently without multiplying full counter dumps.
        const bool dumpCounters = TMonotonic::Now() >= nextDump;
        if (dumpCounters) {
            nextDump = TMonotonic::Now() + TDuration::Seconds(10);
        }

        bool checkDb = false;

        for (ui32 nodeId = 0; nodeId < env.GetServer().GetRuntime()->GetNodeCount(); ++nodeId) {
            auto counters = env.GetServer().GetRuntime()->GetAppData(nodeId).Counters;
            auto labeledGroup = GetServiceCounters(counters, "labeled_serverless", false);
            Y_ABORT_UNLESS(labeledGroup);

            auto databaseGroup = labeledGroup->FindSubgroup("database", databasePath);
            if (databaseGroup) {
                checkDb = CheckLabeledCounters(databaseGroup, databaseName, particularCountersCheck, dumpCounters);
            }
        }

        if (checkDb) {
            return;
        }

        Sleep(TDuration::Seconds(1));
    }
    UNIT_ASSERT_C(false, "counters did not become ready within 350s");
}

void WaitForDatabaseLabeledCounters(TTestEnv& env, const TString& databasePath,
    const std::function<bool(::NMonitoring::TDynamicCounterPtr)>& check) {
    auto& runtime = *env.GetServer().GetRuntime();
    const auto deadline = TMonotonic::Now() + TDuration::Seconds(350);
    while (TMonotonic::Now() < deadline) {
        bool found = false;
        bool ready = true;
        for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
            auto group = GetServiceCounters(runtime.GetAppData(node).Counters, "labeled_serverless", false);
            for (const auto& [label, value] : TVector<std::pair<TString, TString>>{
                    {"database", databasePath}, {"cloud_id", ""}, {"folder_id", ""},
                    {"database_id", ""}, {"host", ""}}) {
                if (group) {
                    group = group->FindSubgroup(label, value);
                }
            }
            if (group) {
                found = true;
                ready &= check(group);
            }
        }
        if (found && ready) {
            return;
        }
        Sleep(TDuration::Seconds(1));
    }
    UNIT_FAIL("Labeled counters did not reach the expected state within 350s");
}

bool HasAliveCount(::NMonitoring::TDynamicCounterPtr group, i64 expected) {
    if (!group) {
        return false;
    }
    auto counter = group->FindNamedCounter("name", "topic.partition.alive_count");
    return counter && counter->Val() == expected;
}

class TLabeledSnapshotSender {
public:
    TLabeledSnapshotSender(TTestEnv& env, const TString& databasePath)
        : Runtime(*env.GetServer().GetRuntime())
        , Edge(Runtime.AllocateEdgeActor())
    {
        const auto description = DescribePath(Runtime, TString(databasePath));
        Processor = description.GetDomainDescription().GetProcessingParams().GetSysViewProcessor();
        UNIT_ASSERT(Processor);
    }

    void Submit(ui32 node, const TVector<std::pair<TString, ui64>>& groups) {
        auto request = MakeHolder<TEvSysView::TEvSendDbLabeledCountersRequest>();
        auto& record = request->Record;
        record.SetNodeId(node);
        record.SetGeneration(++Generation);
        if (!groups.empty()) {
            auto* service = record.AddServiceCounters();
            service->SetService(NKikimrSysView::LABELED);
            for (const auto& [name, value] : groups) {
                auto* group = service->MutableCounters()->AddLabeledCounters()->MutableAggregatedPerTablets();
                group->SetGroup(name);
                group->SetDelimiter("|");
                auto* counter = group->AddLabeledCounter();
                counter->SetNameId(name.Contains('|')
                    ? ui32(NPQ::METRIC_USER_PARTITIONS) : ui32(NPQ::METRIC_PARTITIONS));
                counter->SetType(TLabeledCounterOptions::CT_SIMPLE);
                counter->SetAggregateFunc(TLabeledCounterOptions::EAF_SUM);
                counter->SetValue(value);
            }
        }
        Runtime.SendToPipe(Processor, Edge, request.Release());
        auto response = Runtime.GrabEdgeEvent<TEvSysView::TEvSendDbLabeledCountersResponse>(Edge);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetGeneration(), Generation);
    }

private:
    TTestActorRuntime& Runtime;
    TActorId Edge;
    ui64 Processor = 0;
    ui64 Generation = 0;
};

} // namespace

Y_UNIT_TEST_SUITE(LabeledDbCounters) {

    Y_UNIT_TEST(OneTablet) {
        TTestEnv env(1, 2, {.PqTabletsN = 1, .EnableSVP = true});
        const TString databaseName = NPQ::TTabletPreparationParameters().databaseId;
        const TString databasePath = NPQ::TTabletPreparationParameters().databasePath;
        auto edge = env.GetServer().GetRuntime()->AllocateEdgeActor();
        auto check = [](::NMonitoring::TDynamicCounterPtr topicGroup) {
            bool isGood{true};

            isGood &= CheckCounter(topicGroup, "topic.partition.alive_count", partitionsN, false);
            isGood &= CheckCounter(topicGroup, "topic.partition.write.speed_limit_bytes_per_second", 50'000'000, false);
            isGood &= CheckCounter(topicGroup, "topic.producers_count", 0, false);

            return isGood;
        };

        CreateDatabase(env, databaseName);
        NPQ::PQTabletPrepare({.partitions=partitionsN}, {}, *env.GetServer().GetRuntime(),
                                 env.GetPqTabletIds()[0], edge);
        GetCounters(env, databaseName, databasePath, check);
    }


    Y_UNIT_TEST(OneTabletRemoveCounters) {
        TTestEnv env(1, 2, {.PqTabletsN = 1, .EnableSVP = true});
        const TString databaseName = NPQ::TTabletPreparationParameters().databaseId;
        const TString databasePath = NPQ::TTabletPreparationParameters().databasePath;
        auto edge = env.GetServer().GetRuntime()->AllocateEdgeActor();
        auto checkExists = [](::NMonitoring::TDynamicCounterPtr topicGroup) {
            bool isGood{true};
            auto consumerGroup = topicGroup->FindSubgroup("consumer", "consumer");
            if (!consumerGroup)
                return false;
            isGood &= CheckCounter(consumerGroup, "topic.partition.alive_count", partitionsN, false);

            return isGood;
        };

        CreateDatabase(env, databaseName);
        NPQ::PQTabletPrepare({.partitions=partitionsN}, {{.Name = "consumer"}}, *env.GetServer().GetRuntime(),
                                 env.GetPqTabletIds()[0], edge);
        GetCounters(env, databaseName, databasePath, checkExists);

        NPQ::PQTabletPrepare({.partitions=partitionsN}, {}, *env.GetServer().GetRuntime(),
                                 env.GetPqTabletIds()[0], edge);
        auto checkNotExists = [](::NMonitoring::TDynamicCounterPtr topicGroup) {
            auto consumerGroup = topicGroup->FindSubgroup("consumer", "consumer");
            return !consumerGroup;
        };

        GetCounters(env, databaseName, databasePath, checkNotExists);

    }


    Y_UNIT_TEST(DisableMetricsRemovesExportedTopic) {
        TTestEnv env(1, 2, {.PqTabletsN = 1, .EnableSVP = true});
        const TString databaseName = NPQ::TTabletPreparationParameters().databaseId;
        const TString databasePath = NPQ::TTabletPreparationParameters().databasePath;
        auto& runtime = *env.GetServer().GetRuntime();
        auto edge = runtime.AllocateEdgeActor();
        CreateDatabase(env, databaseName);

        NPQ::TTabletPreparationParameters parameters{
            .partitions = 1, .metricsLevel = NPQ::METRICS_LEVEL_OBJECT};
        const auto configure = [&] {
            NPQ::PQTabletPrepare(parameters, {{.Name = "consumer"}}, runtime,
                env.GetPqTabletIds()[0], edge);
        };
        const auto checkPresent = [](::NMonitoring::TDynamicCounterPtr group) {
            auto topic = group->FindSubgroup("topic", topicName);
            return HasAliveCount(topic, 1)
                && HasAliveCount(topic->FindSubgroup("consumer", "consumer"), 1);
        };
        configure();
        WaitForDatabaseLabeledCounters(env, databasePath, checkPresent);

        parameters.metricsLevel = NPQ::METRICS_LEVEL_DISABLED;
        configure();
        WaitForDatabaseLabeledCounters(env, databasePath, [](auto group) {
            return !group->FindSubgroup("topic", topicName);
        });

        parameters.metricsLevel = NPQ::METRICS_LEVEL_OBJECT;
        configure();
        WaitForDatabaseLabeledCounters(env, databasePath, checkPresent);
    }

    Y_UNIT_TEST(NodeSnapshotsWithdrawMissingGroups) {
        TTestEnv env(1, 2, {.EnableSVP = true});
        const TString databaseName = "LabeledSnapshots";
        const TString databasePath = "/Root/" + databaseName;
        CreateDatabase(env, databaseName);
        TLabeledSnapshotSender sender(env, databasePath);
        const auto submit = [&](ui32 node, const TVector<std::pair<TString, ui64>>& groups) {
            sender.Submit(node, groups);
        };

        submit(1'000'001, {{"topic", 2}, {"removed||topic", 2}, {"other", 7}});
        submit(1'000'002, {{"topic", 3}, {"removed||topic", 3}, {"zero||topic", 0}});
        WaitForDatabaseLabeledCounters(env, databasePath, [](auto group) {
            auto topic = group->FindSubgroup("topic", "topic");
            return HasAliveCount(topic, 5)
                && HasAliveCount(topic->FindSubgroup("consumer", "removed"), 5)
                && HasAliveCount(topic->FindSubgroup("consumer", "zero"), 0)
                && HasAliveCount(group->FindSubgroup("topic", "other"), 7);
        });

        submit(1'000'001, {{"other", 7}});
        submit(1'000'002, {{"topic", 3}, {"zero||topic", 0}});
        WaitForDatabaseLabeledCounters(env, databasePath, [](auto group) {
            auto topic = group->FindSubgroup("topic", "topic");
            return HasAliveCount(topic, 3)
                && !topic->FindSubgroup("consumer", "removed")
                && HasAliveCount(topic->FindSubgroup("consumer", "zero"), 0)
                && HasAliveCount(group->FindSubgroup("topic", "other"), 7);
        });

        // A consumer snapshot may remain after the topic's own snapshot disappears.
        submit(1'000'001, {{"other", 7}});
        submit(1'000'002, {{"zero||topic", 0}});
        WaitForDatabaseLabeledCounters(env, databasePath, [](auto group) {
            auto topic = group->FindSubgroup("topic", "topic");
            return topic && !topic->FindNamedCounter("name", "topic.partition.alive_count")
                && HasAliveCount(topic->FindSubgroup("consumer", "zero"), 0)
                && HasAliveCount(group->FindSubgroup("topic", "other"), 7);
        });

        submit(1'000'001, {{"other", 7}});
        submit(1'000'002, {});
        WaitForDatabaseLabeledCounters(env, databasePath, [](auto group) {
            return !group->FindSubgroup("topic", "topic")
                && HasAliveCount(group->FindSubgroup("topic", "other"), 7);
        });

        // The last source can omit the whole LABELED service in its next snapshot.
        submit(1'000'001, {});
        submit(1'000'002, {});
        WaitForDatabaseLabeledCounters(env, databasePath, [](auto group) {
            return !group->FindSubgroup("topic", "topic")
                && !group->FindSubgroup("topic", "other");
        });
    }

    Y_UNIT_TEST(TimedOutNodeDoesNotWithdrawGroups) {
        TTestEnv env(1, 2, {.EnableSVP = true});
        const TString databaseName = "LabeledTimeout";
        const TString databasePath = "/Root/" + databaseName;
        CreateDatabase(env, databaseName);
        TLabeledSnapshotSender sender(env, databasePath);

        sender.Submit(1'000'001, {{"topic", 2}});
        sender.Submit(1'000'002, {{"topic", 3}});
        WaitForDatabaseLabeledCounters(env, databasePath, [](auto group) {
            return HasAliveCount(group->FindSubgroup("topic", "topic"), 5);
        });

        // Both reports expire. Preserve the old behavior: reset values, keep the group.
        WaitForDatabaseLabeledCounters(env, databasePath, [](auto group) {
            return HasAliveCount(group->FindSubgroup("topic", "topic"), 0);
        });

        // One node explicitly withdraws; the other node is still silent.
        // A new marker makes the check wait for the processor to apply this report.
        sender.Submit(1'000'001, {{"marker", 1}});
        WaitForDatabaseLabeledCounters(env, databasePath, [](auto group) {
            return HasAliveCount(group->FindSubgroup("topic", "marker"), 1)
                && HasAliveCount(group->FindSubgroup("topic", "topic"), 0);
        });

        // Only the last node's explicit withdrawal removes the group.
        sender.Submit(1'000'002, {});
        WaitForDatabaseLabeledCounters(env, databasePath, [](auto group) {
            return !group->FindSubgroup("topic", "topic")
                && HasAliveCount(group->FindSubgroup("topic", "marker"), 1);
        });
    }

    Y_UNIT_TEST(OneTabletRestart) {
        TTestEnv env(1, 2, {.PqTabletsN = 1, .EnableSVP = true});
        const TString databaseName = NPQ::TTabletPreparationParameters().databaseId;
        const TString databasePath = NPQ::TTabletPreparationParameters().databasePath;
        auto edge = env.GetServer().GetRuntime()->AllocateEdgeActor();

        CreateDatabase(env, databaseName);
        NPQ::PQTabletPrepare({.partitions=partitionsN}, {}, *env.GetServer().GetRuntime(),
                                 env.GetPqTabletIds()[0], edge);

        {
            auto check = [](::NMonitoring::TDynamicCounterPtr topicGroup) {
                bool isGood{true};

                isGood &= CheckCounter(topicGroup, "topic.partition.alive_count", partitionsN, false);
                isGood &= CheckCounter(topicGroup, "topic.partition.write.speed_limit_bytes_per_second", 50'000'000, false);
                isGood &= CheckCounter(topicGroup, "topic.producers_count", 0, false);

                return isGood;
            };
            GetCounters(env, databaseName, databasePath, check);
        }

        Sleep(TDuration::Seconds(60));
        env.GetServer().GetRuntime()->Register(CreateTabletKiller(env.GetPqTabletIds()[0]));

        {
            auto check = [](::NMonitoring::TDynamicCounterPtr topicGroup) {
                bool isGood{true};

                isGood &= CheckLtCounter(topicGroup, "topic.partition.uptime_milliseconds_min",
                                         TDuration::Seconds(60).MilliSeconds() + 200, false);
                isGood &= CheckCounter(topicGroup, "topic.partition.alive_count", partitionsN, false);
                return isGood;
            };
            GetCounters(env, databaseName, databasePath, check);
        }
    }

    Y_UNIT_TEST(TwoTablets) {
        TTestEnv env(1, 2, {.PqTabletsN = 2, .EnableSVP = true});
        const TString databaseName = NPQ::TTabletPreparationParameters().databaseId;
        const TString databasePath = NPQ::TTabletPreparationParameters().databasePath;
        auto check = [](::NMonitoring::TDynamicCounterPtr topicGroup) {
            bool isGood{true};

            isGood &= CheckCounter(topicGroup, "topic.partition.alive_count", partitionsN*2, false);
            isGood &= CheckCounter(topicGroup, "topic.partition.write.speed_limit_bytes_per_second", 50'000'000, false);
            isGood &= CheckCounter(topicGroup, "topic.producers_count", 0, false);

            return isGood;
        };

        CreateDatabase(env, databaseName);
        for (auto& tbId : env.GetPqTabletIds()) {
            NPQ::PQTabletPrepare({.partitions=partitionsN}, {}, *env.GetServer().GetRuntime(),
                                     tbId, env.GetServer().GetRuntime()->AllocateEdgeActor());
        }

        GetCounters(env, databaseName, databasePath, check);
    }

    Y_UNIT_TEST(TwoTabletsKillOneTablet) {
        TTestEnv env(1, 2, {.PqTabletsN = 2, .EnableSVP = true});
        const TString databaseName = NPQ::TTabletPreparationParameters().databaseId;
        const TString databasePath = NPQ::TTabletPreparationParameters().databasePath;
        auto edge = env.GetServer().GetRuntime()->AllocateEdgeActor();
        CreateDatabase(env, databaseName);
        for (auto& tbId : env.GetPqTabletIds()) {
            NPQ::PQTabletPrepare({.partitions=partitionsN}, {}, *env.GetServer().GetRuntime(),
                                     tbId, edge);
        }

        {
            auto check = [](::NMonitoring::TDynamicCounterPtr topicGroup) {
                bool isGood{true};

                isGood &= CheckCounter(topicGroup, "topic.partition.alive_count", partitionsN*2, false);
                isGood &= CheckCounter(topicGroup, "topic.partition.write.speed_limit_bytes_per_second", 50'000'000, false);
                isGood &= CheckCounter(topicGroup, "topic.producers_count", 0, false);

                return isGood;
            };

            GetCounters(env, databaseName, databasePath, check);
        }

        for (ui32 i = 0; i < env.GetServer().StaticNodes() + env.GetServer().DynamicNodes(); i++) {
            env.GetClient().MarkNodeInHive(env.GetServer().GetRuntime(), i, false);
        }
        env.GetServer().GetRuntime()->Register(CreateTabletKiller(env.GetPqTabletIds()[0]));

        {
            auto check = [](::NMonitoring::TDynamicCounterPtr topicGroup) {
                bool isGood{true};

                isGood &= CheckCounter(topicGroup, "topic.partition.alive_count", partitionsN, false);

                return isGood;
            };

            GetCounters(env, databaseName, databasePath, check);
        }
    }
}

} // NSysView
} // NKikimr
