#include <ydb/core/subsystems/inmemory_metrics_monitoring/subsystem.h>
#include <ydb/core/subsystems/inmemory_metrics_monitoring/counter_sampler.h>
#include <ydb/core/subsystems/inmemory_metrics_monitoring/viewer.h>
#include <ydb/library/actors/core/mon.h>
#include <ydb/library/actors/core/subsystems/inmemory_metrics.h>
#include <ydb/library/actors/metrics/inmemory_backend.h>
#include <ydb/library/actors/metrics/lines/group_line_frontend.h>
#include <ydb/library/actors/metrics/lines/dynamic_group_line.h>
#include <ydb/library/actors/metrics/lines/on_change_line_frontend.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/monlib/service/mon_service_http_request.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/set.h>
#include <util/folder/tempdir.h>
#include <util/string/builder.h>
#include <limits>
#include <util/stream/str.h>

namespace NKikimr::NInMemoryMetricsMonitoring {
namespace {
using namespace NActors;

struct TTestFields {
    template<class TValue>
    struct TField {
        using TValueType = TValue;
        inline static constexpr std::array<TLineLabelView, 0> Labels = {};
    };
    struct TValue : TField<double> { static constexpr TStringBuf Name = "test.value"; };
    struct TCount : TField<ui64> { static constexpr TStringBuf Name = "test.count"; };
    using TFields = std::tuple<TValue, TCount>;
};
using TTestFrontend = TGroupLineFrontend<TTestFields>;

void Pump(TInMemoryMetricsBackend* backend) {
    backend->BeginMaintenance();
    backend->ProcessMaintenance();
}

NJson::TJsonValue Json(const TInMemorySnapshot& snapshot, const TInMemoryMetricsBackend& backend, bool history = true) {
    NJson::TJsonValue json;
    UNIT_ASSERT(NJson::ReadJsonTree(SerializeSnapshot(snapshot, backend.GetStats(), backend.GetConfig(), "test-instance",
        TInstant::Now(), TDuration::Minutes(5), history), &json, true));
    UNIT_ASSERT_VALUES_EQUAL(json["instance_id"].GetString(), "test-instance");
    return json;
}

const NJson::TJsonValue& Line(const NJson::TJsonValue& json, TStringBuf name) {
    for (const auto& line : json["lines"].GetArray()) {
        if (line["name"].GetString() == name) {
            return line;
        }
    }
    UNIT_FAIL("Missing metric line");
    Y_UNREACHABLE();
}

struct TSnapshotRequest : NMonitoring::TMonService2HttpRequest {
    TSnapshotRequest()
        : TMonService2HttpRequest(nullptr, nullptr, nullptr, nullptr, {}, nullptr)
    {}

    const TCgiParameters& GetParams() const override {
        return Params;
    }

    TCgiParameters Params{"format=json"};
};

struct TViewerRuntime {
    TSnapshotRequest Request;
    TActorId Viewer;
    TActorId Client;
    TTestActorRuntimeBase Runtime;

    TViewerRuntime() {
        Runtime.SetupNodeSubSystems = [&](ui32, TActorSystemSetup* setup) {
            setup->RegisterSubSystem(MakeInMemoryMetricsRegistry({.MemoryBytes = 64 * 1024, .MaxLines = 8}));
            TConfig config;
            config.RegisterPage = [&](TActorSystem&, const TActorId& actor) { Viewer = actor; };
            setup->RegisterSubSystem(MakeInMemoryMetricsMonitoring(std::move(config)));
        };
        Runtime.SetScheduledEventFilter([&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev, TDuration, TInstant&) {
            return ev->Recipient != Viewer;
        });
        Runtime.Initialize();
        Client = Runtime.AllocateEdgeActor();
    }

    void SendRequest(ui64 cookie) {
        Runtime.SendAsync(IEventHandle::Create(Viewer, Client, NActors::NewEvent<NMon::TEvHttpInfo>(Request), 0, cookie));
    }

    void CheckReply(ui64 cookie, TStringBuf status) {
        NMon::IEvHttpInfoRes::TPtr reply = Runtime.GrabEdgeEvent<NMon::IEvHttpInfoRes>(Client, TDuration::Seconds(11));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, cookie);
        TStringStream response;
        reply->Get()->Output(response);
        UNIT_ASSERT_C(response.Str().StartsWith(status), response.Str());
    }
};
} // namespace

Y_UNIT_TEST_SUITE(TInMemoryMetricsViewerTest) {
    Y_UNIT_TEST(RetainedCounterLabelsAndPointsSurviveChangedPageSchema) {
        TTempDir dir;
        const TInMemoryMetricsConfig config{.FreeChunkReservePercent = 0, .Pools = {
            {.Name = "dynamic_counters", .Prefixes = {"monium."}, .MemoryBytes = 8192,
                .ChunkSizeBytes = 512, .SharedMemoryPath = (dir.Path() / "counts").GetPath()},
        }};
        NJson::TJsonValue expected;
        {
            TInMemoryMetricsBackend backend(config);
            auto first = TDynamicGroupLine::Create(&backend, "monium.page.old", {
                {"monium.utils", {{"sensor", "elapsed"}, {"execpool", "IC"}}, EGroupValueType::Unsigned},
                {"monium.utils", {{"sensor", "queue"}}, EGroupValueType::Signed},
            });
            Pump(&backend);
            UNIT_ASSERT(first.Append(std::array<TLineNumericValue, 2>{ui64(19), i64(-3)}));
            expected = Line(Json(backend.CaptureSnapshot(), backend), "monium.page.old");
        }
        TInMemoryMetricsBackend backend(config);
        auto verify = [&] {
            NJson::TJsonValue json = Json(backend.CaptureSnapshot(), backend);
            const auto& recovered = Line(json, "monium.page.old");
            UNIT_ASSERT(recovered["closed"].GetBoolean());
            UNIT_ASSERT(recovered["fields"] == expected["fields"]);
            UNIT_ASSERT(recovered["points"] == expected["points"]);
        };
        verify(); // Before the sampler has registered anything.
        TFsPath directory = dir.Path() / "counts.schemas-v1";
        TVector<TString> descriptors;
        directory.ListNames(descriptors);
        UNIT_ASSERT_VALUES_EQUAL(descriptors.size(), 1);

        auto next = TDynamicGroupLine::Create(&backend, "monium.page.new", {
            {"monium.utils", {{"sensor", "elapsed"}, {"execpool", "User"}}, EGroupValueType::Unsigned},
        });
        Pump(&backend);
        UNIT_ASSERT(next.Append(std::array<TLineNumericValue, 1>{ui64(23)}));
        verify();
    }

    Y_UNIT_TEST(OverviewAndPoolCatalogsUseActualPoolGeometry) {
        TInMemoryMetricsBackend backend({.MemoryBytes = 64 * 1024, .ChunkSizeBytes = 4096,
            .Pools = {{.Name = "custom", .Prefixes = {"test."}, .MemoryBytes = 32 * 1024, .ChunkSizeBytes = 1024}}});
        auto group = backend.CreateLine<TTestFrontend>("test.group", {});
        auto other = backend.CreateLine("other", {});
        Pump(&backend);
        UNIT_ASSERT(group.Append({TTestFrontend::Value<TTestFields::TValue>(1.0), TTestFrontend::Value<TTestFields::TCount>(2)}));
        UNIT_ASSERT(other.Append(5));
        TInMemorySnapshot snapshot = backend.CaptureSnapshot();
        auto render = [&](TStringBuf pool) {
            NJson::TJsonValue json;
            UNIT_ASSERT(NJson::ReadJsonTree(SerializeSnapshot(snapshot, backend.GetStats(), backend.GetConfig(), "test-instance",
                TInstant::Now(), TDuration::Minutes(5), false, backend.GetPoolUsage(), pool), &json, true));
            return json;
        };
        NJson::TJsonValue overview = render({});
        UNIT_ASSERT(overview["lines"].GetArray().empty());
        const auto& pools = overview["pools"];
        UNIT_ASSERT_VALUES_EQUAL(pools.GetArray().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(pools[0]["name"].GetString(), "default");
        UNIT_ASSERT_VALUES_EQUAL(pools[0]["total_chunks"].GetUInteger(), 16);
        UNIT_ASSERT_VALUES_EQUAL(pools[1]["prefixes"][0].GetString(), "test.");
        UNIT_ASSERT_VALUES_EQUAL(pools[1]["total_chunks"].GetUInteger(), 32);
        UNIT_ASSERT_VALUES_EQUAL(pools[1]["max_lines"].GetUInteger(), 16);
        UNIT_ASSERT_VALUES_EQUAL(pools[1]["open_lines"].GetUInteger(), 1);
        UNIT_ASSERT_VALUES_EQUAL(pools[1]["used_chunks"].GetUInteger()+pools[1]["free_chunks"].GetUInteger(), 32);
        UNIT_ASSERT(pools[1]["used_chunks"].GetUInteger() > 0);
        NJson::TJsonValue detail = render("custom");
        UNIT_ASSERT_VALUES_EQUAL(detail["lines"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(Line(detail, "test.group")["field_count"].GetUInteger(), 2);
        UNIT_ASSERT_VALUES_EQUAL(render("default")["lines"][0]["name"].GetString(), "other");
    }

    Y_UNIT_TEST(PoolCatalogIncludesOnlyItsOwnHistoryFromSystemStorage) {
        TInMemoryMetricsBackend backend({.MemoryBytes = 64 * 1024, .Pools = {
            {.Name = "system", .Prefixes = {"inmemory_metrics."}, .MemoryBytes = 1 << 20}}});
        backend.UpdateSelfMetrics();
        Pump(&backend);
        backend.UpdateSelfMetrics();
        TInMemorySnapshot snapshot = backend.CaptureSnapshot();
        for (TStringBuf pool : {"default", "system"}) {
            NJson::TJsonValue json;
            UNIT_ASSERT(NJson::ReadJsonTree(SerializeSnapshot(snapshot, backend.GetStats(), backend.GetConfig(), "test-instance",
                TInstant::Now(), TDuration::Minutes(5), false, backend.GetPoolUsage(), pool), &json, true));
            const auto& history = json["history_lines"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(history.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(history[0]["pool"].GetString(), "system");
            UNIT_ASSERT_VALUES_EQUAL(history[0]["labels"][0]["value"].GetString(), pool);
            UNIT_ASSERT_VALUES_EQUAL(history[0]["fields"].GetArray().size(), 11);
            UNIT_ASSERT_VALUES_EQUAL(json["lines"].GetArray().empty(), pool == "default");
        }
    }

    Y_UNIT_TEST(ScalarTypesKeepValuesAndLabels) {
        TInMemoryMetricsBackend backend({.MemoryBytes = 64 * 1024, .MaxLines = 8});
        const std::array<TLabel, 1> labels = {{{"name", "<unsafe>"}}};
        auto integer = backend.CreateLine<TRawLineFrontend<ui64>>("integer", labels);
        auto signedInteger = backend.CreateLine<TRawLineFrontend<i64>>("signed", {});
        auto boolean = backend.CreateLine<TOnChangeLineFrontend<bool>>("boolean", {});
        auto number = backend.CreateLine<TRawLineFrontend<float>>("float", {});
        Pump(&backend);
        UNIT_ASSERT(integer.Append(std::numeric_limits<ui64>::max()));
        UNIT_ASSERT(signedInteger.Append(-42));
        UNIT_ASSERT(boolean.Append(true));
        UNIT_ASSERT(number.Append(1.5f));
        const auto snapshot = backend.CaptureSnapshot();
        const auto json = Json(snapshot, backend);
        UNIT_ASSERT_VALUES_EQUAL(Line(json, "integer")["points"][0]["values"][0].GetString(), "18446744073709551615");
        UNIT_ASSERT_VALUES_EQUAL(Line(json, "signed")["points"][0]["values"][0].GetString(), "-42");
        UNIT_ASSERT_VALUES_EQUAL(Line(json, "boolean")["points"][0]["values"][0].GetString(), "1");
        UNIT_ASSERT_VALUES_EQUAL(Line(json, "float")["points"][0]["values"][0].GetString(), "1.5");
        UNIT_ASSERT_VALUES_EQUAL(Line(json, "integer")["labels"][0]["value"].GetString(), "<unsafe>");
        const auto metadata = Json(snapshot, backend, false);
        UNIT_ASSERT(!Line(metadata, "integer").Has("points"));
        UNIT_ASSERT_VALUES_EQUAL(Line(metadata, "integer")["chunks"].GetUInteger(), 1);
    }

    Y_UNIT_TEST(GroupFieldsAndSelectedSnapshot) {
        TInMemoryMetricsBackend backend({.MemoryBytes = 64 * 1024, .MaxLines = 4});
        auto group = backend.CreateLine<TTestFrontend>("test.group", {});
        auto unrelated = backend.CreateLine("other", {});
        Pump(&backend);
        UNIT_ASSERT(group.Append({
            TTestFrontend::Value<TTestFields::TValue>(1.25),
            TTestFrontend::Value<TTestFields::TCount>(42),
        }));
        UNIT_ASSERT(unrelated.Append(10));
        const auto json = Json(backend.CaptureSnapshot(group.GetLineId()), backend);
        UNIT_ASSERT_VALUES_EQUAL(json["lines"].GetArray().size(), 1);
        const auto& line = Line(json, "test.group");
        UNIT_ASSERT_VALUES_EQUAL(line["fields"].GetArray().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(line["fields"][0]["name"].GetString(), "test.value");
        UNIT_ASSERT_VALUES_EQUAL(line["points"][0]["values"][0].GetString(), "1.25");
        UNIT_ASSERT_VALUES_EQUAL(line["points"][0]["values"][1].GetString(), "42");
    }

    Y_UNIT_TEST(HistoryIsBoundedAndNonfiniteIsNull) {
        TInMemoryMetricsBackend backend({.MemoryBytes = 4 * 1024 * 1024, .ChunkSizeBytes = 64 * 1024, .MaxLines = 2});
        auto line = backend.CreateLine<TRawLineFrontend<double>>("number", {});
        Pump(&backend);
        for (size_t i = 0; i < MaxHistoryPoints + 10; ++i) {
            if (!line.Append(static_cast<double>(i))) {
                Pump(&backend);
                UNIT_ASSERT(line.Append(static_cast<double>(i)));
            }
        }
        UNIT_ASSERT(line.Append(std::numeric_limits<double>::quiet_NaN()));
        const auto json = Json(backend.CaptureSnapshot(), backend);
        const auto& output = Line(json, "number");
        UNIT_ASSERT(output["truncated"].GetBoolean());
        UNIT_ASSERT_VALUES_EQUAL(output["points"].GetArray().size(), MaxHistoryPoints);
        UNIT_ASSERT(output["points"].GetArray().back()["values"][0].IsNull());
        UNIT_ASSERT_VALUES_EQUAL(output["points"][0]["values"][0].GetString(), "11");
    }

    Y_UNIT_TEST(MissingLineProducesEmptyList) {
        TInMemoryMetricsBackend backend({.MemoryBytes = 4096, .MaxLines = 2});
        const auto json = Json(backend.CaptureSnapshot(123), backend);
        UNIT_ASSERT(json["lines"].GetArray().empty());
    }

    Y_UNIT_TEST(SamplerKeepsLeafAndGroupLabelsAcrossTicks) {
        TTestActorRuntimeBase runtime;
        runtime.SetScheduledEventFilter([](auto&&, auto&&, auto&&, auto&&) { return false; });
        runtime.SetupNodeSubSystems = [](ui32, TActorSystemSetup* setup) {
            setup->RegisterSubSystem(MakeInMemoryMetricsRegistry({.Pools = {
                {.Name = "dynamic_counters", .Prefixes = {"monium."}, .MemoryBytes = 1 << 20},
            }}));
        };
        runtime.Initialize();
        auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto group = counters->GetSubgroup("counters", "storage");
        auto gauge = group->GetNamedCounter("sensor", "depth");
        gauge->Set(-42);
        TActorId sampler = runtime.Register(CreateCounterSampler(counters));
        TActorId edge = runtime.AllocateEdgeActor();
        auto* registry = GetInMemoryMetrics(*runtime.GetActorSystem(0));
        auto capture = [&] {
            UNIT_ASSERT(registry->RequestSnapshot(edge));
            auto ev = runtime.GrabEdgeEventRethrow<TEvInMemoryMetricsSnapshot>(edge, TDuration::Seconds(5));
            return ev->Get()->Snapshot;
        };
        capture(); // Dispatch bootstrap and the pending line registration.
        runtime.Send(sampler, edge, new TEvents::TEvWakeup(1));
        capture();
        gauge->Set(13);
        runtime.Send(sampler, edge, new TEvents::TEvWakeup());
        TInMemorySnapshot snapshot = capture();
        snapshot.Read([](const TSnapshotView& view) {
            UNIT_ASSERT_VALUES_EQUAL(view.LinesSize(), 1);
            const TLineSnapshot& line = view.GetLine(0);
            UNIT_ASSERT_VALUES_EQUAL(line.PoolName, "dynamic_counters");
            const auto& field = line.Meta.Frontend->Fields[0];
            UNIT_ASSERT_VALUES_EQUAL(field.Name, "monium.storage");
            UNIT_ASSERT_VALUES_EQUAL(field.Labels.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(field.Labels[0].Name, "counters");
            UNIT_ASSERT_VALUES_EQUAL(field.Labels[0].Value, "storage");
            UNIT_ASSERT_VALUES_EQUAL(field.Labels[1].Name, "sensor");
            UNIT_ASSERT_VALUES_EQUAL(field.Labels[1].Value, "depth");
            TVector<i64> values;
            line.Meta.Frontend->ReadNumericRange(line, TInstant::Zero(), TInstant::Max(), &values,
                [](void* out, TInstant, std::span<const TLineNumericValue> point) {
                    static_cast<TVector<i64>*>(out)->push_back(std::get<i64>(point[0]));
                });
            UNIT_ASSERT_VALUES_EQUAL(values, (TVector<i64>{-42, 13}));
        });

        // A temporary replacement followed by the original schema must keep both generations.
        auto tick = [&] {
            runtime.Send(sampler, edge, new TEvents::TEvWakeup());
            capture();
            runtime.Send(sampler, edge, new TEvents::TEvWakeup(1));
            return capture();
        };
        UNIT_ASSERT(group->RemoveNamedCounter("sensor", "depth"));
        group->GetNamedCounter("sensor", "temporary")->Set(55);
        tick();
        UNIT_ASSERT(group->RemoveNamedCounter("sensor", "temporary"));
        group->GetNamedCounter("sensor", "depth")->Set(21);
        tick().Read([](const TSnapshotView& view) {
            TVector<i64> oldDepth, currentDepth;
            view.ForEachLine([&](const TLineSnapshot& line) {
                if (line.Meta.Frontend->Fields[0].Labels.back().Value == "depth") {
                    auto& values = line.Closed ? oldDepth : currentDepth;
                    line.Meta.Frontend->ReadNumericRange(line, TInstant::Zero(), TInstant::Max(), &values,
                        [](void* out, TInstant, std::span<const TLineNumericValue> point) {
                            static_cast<TVector<i64>*>(out)->push_back(std::get<i64>(point[0]));
                        });
                }
            });
            UNIT_ASSERT_VALUES_EQUAL(oldDepth, (TVector<i64>{-42, 13}));
            UNIT_ASSERT_VALUES_EQUAL(currentDepth, (TVector<i64>{21}));
        });

        group->GetNamedCounter("name", "queue.bytes")->Set(3);
        group->GetSubgroup("sensor", "latency")->GetNamedCounter("percentile", "99")->Set(7);
        counters->GetSubgroup("counters", "compute")->GetCounter("depth")->Set(5);
        counters->GetCounter("unscoped")->Set(1);
        group->GetHistogram("delay", ::NMonitoring::ExplicitHistogram({10}), false)->Collect(5);
        runtime.Send(sampler, edge, new TEvents::TEvWakeup());
        capture();
        runtime.Send(sampler, edge, new TEvents::TEvWakeup(1));
        capture().Read([](const TSnapshotView& view) {
            TSet<TString> observed;
            view.ForEachLine([&](const TLineSnapshot& line) {
                if (line.Closed) {
                    return;
                }
                for (const auto& field : line.Meta.Frontend->Fields) {
                    THashMap<TStringBuf, TStringBuf> labels;
                    for (const auto& label : field.Labels) {
                        labels[label.Name] = label.Value;
                    }
                    TString key = TStringBuilder() << field.Name << "/" << labels.at("sensor");
                    if (labels.contains("upper_bound")) {
                        UNIT_ASSERT_VALUES_EQUAL(labels.at("histogram_type"), "gauge");
                        key += TStringBuilder() << "/" << labels.at("upper_bound");
                    }
                    if (labels.at("sensor") == "queue.bytes") {
                        UNIT_ASSERT_VALUES_EQUAL(labels.at("name"), "queue.bytes");
                    }
                    if (labels.at("sensor") == "latency") {
                        UNIT_ASSERT_VALUES_EQUAL(labels.at("percentile"), "99");
                    }
                    observed.insert(key);
                }
            });
            const TSet<TString> expected = {"monium.storage/depth", "monium.compute/depth",
                "monium.storage/queue.bytes", "monium.storage/latency",
                "monium.storage/delay/10", "monium.storage/delay/+Inf"};
            UNIT_ASSERT(observed == expected);
        });
    }

    Y_UNIT_TEST(SamplerStoresIntervalDeltasAndCurrentGauges) {
        TTestActorRuntimeBase runtime;
        runtime.SetScheduledEventFilter([](auto&&, auto&&, auto&&, auto&&) { return false; });
        runtime.SetupNodeSubSystems = [](ui32, TActorSystemSetup* setup) {
            setup->RegisterSubSystem(MakeInMemoryMetricsRegistry({.MemoryBytes = 1 << 20}));
        };
        runtime.Initialize();
        auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto service = counters->GetSubgroup("counters", "queue");
        auto put = service->GetCounter("put", true);
        auto other = counters->GetSubgroup("counters", "other")->GetCounter("put", true);
        auto depth = service->GetCounter("depth");
        auto hist = service->GetHistogram("latency", ::NMonitoring::ExplicitHistogram({10}), true);
        put->Set(100);
        other->Set(9000);
        depth->Set(-4);
        hist->Collect(5., 100);
        TActorId actor = runtime.Register(CreateCounterSampler(counters));
        TActorId edge = runtime.AllocateEdgeActor();
        auto* registry = GetInMemoryMetrics(*runtime.GetActorSystem(0));
        auto capture = [&] {
            UNIT_ASSERT(registry->RequestSnapshot(edge));
            return runtime.GrabEdgeEventRethrow<TEvInMemoryMetricsSnapshot>(edge, TDuration::Seconds(5))->Get()->Snapshot;
        };
        auto sample = [&](bool tick = true) {
            if (tick) {
                runtime.Send(actor, edge, new TEvents::TEvWakeup());
            }
            capture();
            runtime.Send(actor, edge, new TEvents::TEvWakeup(1));
            TInMemorySnapshot snapshot = capture();
            THashMap<TString, TLineNumericValue> latest;
            snapshot.Read([&](const TSnapshotView& view) {
                view.ForEachLine([&](const TLineSnapshot& line) {
                    if (line.Closed) {
                        return;
                    }
                    TVector<TLineNumericValue> values;
                    line.Meta.Frontend->ReadNumericRange(line, TInstant::Zero(), TInstant::Max(), &values,
                        [](void* out, TInstant, std::span<const TLineNumericValue> point) {
                            static_cast<TVector<TLineNumericValue>*>(out)->assign(point.begin(), point.end());
                        });
                    for (size_t i = 0; i < values.size(); ++i) {
                        const auto& field = line.Meta.Frontend->Fields[i];
                        TString key(field.Name);
                        for (const auto& label : field.Labels) {
                            if (label.Name == "sensor" || label.Name == "upper_bound") {
                                key += TStringBuilder() << "/" << label.Value;
                            }
                        }
                        latest[key] = values[i];
                    }
                });
            });
            return latest;
        };
        auto first = sample(false);
        UNIT_ASSERT_VALUES_EQUAL(first.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(std::get<i64>(first.at("monium.queue/depth")), -4);

        put->Add(27);
        other->Inc();
        hist->Collect(5., 4);
        hist->Collect(20., 2);
        depth->Set(8);
        auto next = sample();
        UNIT_ASSERT_VALUES_EQUAL(std::get<ui64>(next.at("monium.queue/put")), 27);
        UNIT_ASSERT_VALUES_EQUAL(std::get<ui64>(next.at("monium.other/put")), 1);
        UNIT_ASSERT_VALUES_EQUAL(std::get<i64>(next.at("monium.queue/depth")), 8);
        UNIT_ASSERT_VALUES_EQUAL(std::get<ui64>(next.at("monium.queue/latency/10")), 4);
        UNIT_ASSERT_VALUES_EQUAL(std::get<ui64>(next.at("monium.queue/latency/+Inf")), 2);

        put->Set(2);
        hist->Reset();
        auto reset = sample();
        UNIT_ASSERT(!reset.contains("monium.queue/put"));
        UNIT_ASSERT(!reset.contains("monium.queue/latency/10"));
        UNIT_ASSERT_VALUES_EQUAL(std::get<ui64>(reset.at("monium.other/put")), 0);
        put->Add(5);
        UNIT_ASSERT_VALUES_EQUAL(std::get<ui64>(sample().at("monium.queue/put")), 5);
        service->RemoveCounter("put");
        UNIT_ASSERT(!sample().contains("monium.queue/put"));
        service->GetCounter("put", true)->Set(1000);
        UNIT_ASSERT(!sample().contains("monium.queue/put"));
    }

    Y_UNIT_TEST(SubsystemStartsAndStopsWithRuntime) {
        constexpr ui32 BatchPoolId = 3;
        for (ui32 i = 0; i < 2; ++i) {
            TActorId endpoint;
            TTestActorRuntimeBase runtime(1, true);
            runtime.SetupNodeSubSystems = [&](ui32, TActorSystemSetup* setup) {
                setup->RegisterSubSystem(MakeInMemoryMetricsRegistry({.MemoryBytes = 64 * 1024, .MaxLines = 8}));
                TConfig config;
                config.ExecutorPool = BatchPoolId;
                config.RegisterPage = [&](TActorSystem&, const TActorId& actor) { endpoint = actor; };
                setup->RegisterSubSystem(MakeInMemoryMetricsMonitoring(std::move(config)));
            };
            runtime.Initialize();
            UNIT_ASSERT(endpoint);
            UNIT_ASSERT_VALUES_EQUAL(endpoint.PoolID(), BatchPoolId);
            UNIT_ASSERT(runtime.GetActorSystem(0)->GetSubSystem<TInMemoryMetricsMonitoring>());
        }
    }

    Y_UNIT_TEST(CompletedSnapshotsDoNotWakeViewerPerRequest) {
        TViewerRuntime env;
        ui32 wakeups = 0;
        TTestActorRuntimeBase::TEventObserverHolder observer = env.Runtime.AddObserver<TEvents::TEvWakeup>(
            [&](TEvents::TEvWakeup::TPtr& ev) {
                if (ev->Recipient == env.Viewer) {
                    ++wakeups;
                }
            });
        for (ui64 cookie = 1; cookie <= 16; ++cookie) {
            env.SendRequest(cookie);
            env.CheckReply(cookie, "HTTP/1.1 200 OK");
        }
        env.Runtime.SimulateSleep(TDuration::Seconds(11));
        UNIT_ASSERT_C(wakeups <= 1, "Viewer wakeups: " << wakeups);
    }

    Y_UNIT_TEST(SnapshotTimeoutsKeepIndividualDeadlines) {
        TViewerRuntime env;
        env.SendRequest(1);
        env.CheckReply(1, "HTTP/1.1 200 OK");
        TTestActorRuntimeBase::TEventObserverHolder observer = env.Runtime.AddObserver<TEvInMemoryMetricsSnapshot>(
            [&](TEvInMemoryMetricsSnapshot::TPtr& ev) {
                if (ev->Recipient == env.Viewer) {
                    ev.Reset();
                }
            });
        env.Runtime.SimulateSleep(TDuration::Seconds(1));
        TInstant first = env.Runtime.GetCurrentTime();
        env.SendRequest(2);
        env.Runtime.SimulateSleep(TDuration::Seconds(1));
        env.SendRequest(3);
        env.CheckReply(2, "HTTP/1.1 504 Gateway Timeout");
        UNIT_ASSERT_VALUES_EQUAL(env.Runtime.GetCurrentTime(), first + TDuration::Seconds(10));
        env.CheckReply(3, "HTTP/1.1 504 Gateway Timeout");
        UNIT_ASSERT_VALUES_EQUAL(env.Runtime.GetCurrentTime(), first + TDuration::Seconds(11));
    }
}
} // namespace NKikimr::NInMemoryMetricsMonitoring
