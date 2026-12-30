#include <library/cpp/testing/unittest/registar.h>

#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_async_io_factory.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_async_input_helper.h>
#include <ydb/library/yql/dq/runtime/dq_async_input.h>
#include <ydb/library/yql/dq/actors/input_transforms/dq_input_transform_lookup.h>
#include <ydb/library/yql/dq/proto/dq_tasks.pb.h>
#include <ydb/library/yql/dq/runtime/streaming/dq_compute_actor_watermarks.h>

#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/mkql_node_serialization.h>
#include <yql/essentials/minikql/mkql_node_builder.h>

namespace NYql::NDq {
namespace {

using namespace NKikimr::NMiniKQL;
using namespace NActors;

class TInput : public NUdf::TBoxedValue {
public:
    explicit TInput(const THolderFactory& factory)
        : Factory(factory)
    {}

    NUdf::TUnboxedValue Row(i32 value) const {
        NUdf::TUnboxedValue* items;
        auto row = Factory.CreateDirectArrayHolder(1, items);
        items[0] = NUdf::TUnboxedValuePod(value);
        return row;
    }

    NUdf::EFetchStatus Fetch(NUdf::TUnboxedValue& row) override {
        if (Keys.empty()) {
            return NUdf::EFetchStatus::Yield;
        }
        if (Boxed) {
            NUdf::TUnboxedValue* columns;
            row = Factory.CreateDirectArrayHolder(2, columns);
            if (MultiGet) {
                columns[0] = Row(Keys.front()); // singleton key list
            } else {
                columns[0] = NUdf::TUnboxedValuePod(Keys.front());
            }
            NUdf::TUnboxedValue* items;
            columns[1] = Factory.CreateDirectArrayHolder(256, items);
            for (i32 i = 0; i < 256; ++i) {
                items[i] = NUdf::TUnboxedValuePod(i);
            }
        } else {
            row = Row(Keys.front());
        }
        Keys.pop_front();
        return NUdf::EFetchStatus::Ok;
    }

    const THolderFactory& Factory;
    bool Boxed = false;
    bool MultiGet = false;
    std::deque<i32> Keys;
};

// A wakeup is a fence on the lookup mailbox. After its acknowledgement the
// test can inspect all requests from a poll, including the absence of a request.
class TLookup : public TActor<TLookup>, public IDqAsyncLookupSource {
public:
    explicit TLookup(size_t maxKeys)
        : TActor(&TLookup::ReceiveEvent)
        , MaxKeys(maxKeys)
    {}

    size_t GetMaxSupportedKeysInRequest() const override { return MaxKeys; }
    size_t GetMaxSupportedFullscanRequest() const override { return 100; }
    void AsyncLookup(std::weak_ptr<TUnboxedValueMap>) override { Y_ABORT(); }

    STFUNC(ReceiveEvent) {
        switch (ev->GetTypeRewrite()) {
            case TEvLookupRequest::EventType:
                Requests.push_back(ev->Release<TEvLookupRequest>());
                break;
            case TEvents::TEvWakeup::EventType:
                Send(ev->Sender, new TEvents::TEvWakeup());
                break;
            default:
                Y_ABORT();
        }
    }

    const size_t MaxKeys;
    TVector<THolder<TEvLookupRequest>> Requests;
};

struct TLookupTest {
    std::shared_ptr<TScopedAlloc> Alloc = std::make_shared<TScopedAlloc>(__LOCATION__);
    TTypeEnvironment Env{*Alloc};
    TMemoryUsageHolder Memory{"lookup"};
    THolderFactory Factory{Alloc->Ref(), Memory};
    TInput* Input = new TInput(Factory);
    TLookup* Source = nullptr;
    TIntrusivePtr<TDqAsyncIoFactory> Io = MakeIntrusive<TDqAsyncIoFactory>();
    TDqComputeActorWatermarks Watermarks{"lookup"};
    TTestActorRuntimeBase Runtime;
    TActorId Edge;
    TActorId TransformId;
    IDqComputeActorAsyncInput* Transform = nullptr;

    TStructType* OutputType = nullptr;

    enum class EInput { Simple, Boxed, BoxedMultiGet };

    explicit TLookupTest(ui32 limit, ui32 maxDelayedRows = 10, EInput mode = EInput::Simple) {
        Runtime.Initialize();
        Runtime.GetLogSettings(0)->Append(NKikimrServices::EServiceKikimr_MIN, NKikimrServices::EServiceKikimr_MAX,
            NKikimrServices::EServiceKikimr_Name<NActors::NLog::EComponent>);
        Runtime.SetDispatchTimeout(TDuration::Seconds(5));
        Edge = Runtime.AllocateEdgeActor();
        Io->RegisterLookupSource("controlled", [this](IDqAsyncIoFactory::TLookupSourceArguments&& args) {
            Source = new TLookup(args.MaxKeysInRequest);
            return std::pair{Source, Source};
        });

        auto* type = TDataType::Create(NUdf::TDataType<i32>::Id, Env);
        TStructTypeBuilder inputBuilder(Env), outputBuilder(Env);
        Input->Boxed = mode != EInput::Simple;
        Input->MultiGet = mode == EInput::BoxedMultiGet;
        auto* list = TListType::Create(type, Env);
        TType* keyType = type;
        TType* valueType = TOptionalType::Create(type, Env);
        if (Input->MultiGet) {
            keyType = list;
            valueType = TOptionalType::Create(TListType::Create(valueType, Env), Env);
        }
        inputBuilder.Add("k", keyType);
        outputBuilder.Add("l.k", keyType);
        if (Input->Boxed) {
            inputBuilder.Add("list", list);
            outputBuilder.Add("l.list", list);
        }
        auto* input = inputBuilder.Build();
        auto* right = TStructTypeBuilder(Env).Add("k", type).Add("v", type).Build();
        OutputType = outputBuilder.Add("r.v", valueType).Build();
        NDqProto::TDqInputTransformLookupSettings settings;
        settings.SetLeftLabel("l");
        settings.SetRightLabel("r");
        settings.SetJoinType("Left");
        settings.AddLeftJoinKeyNames("k");
        settings.AddRightJoinKeyNames("k");
        settings.SetIsMultiMatches(!Input->MultiGet);
        settings.SetIsMultiget(Input->MultiGet);
        settings.SetCacheLimit(10);
        settings.SetCacheTtlSeconds(300);
        settings.SetMaxDelayedRows(maxDelayedRows);
        settings.SetFullscanLimit(limit);
        settings.MutableRightSource()->SetProviderName("controlled");
        settings.MutableRightSource()->SetSerializedRowType(SerializeNode(right, Env));
        settings.SetNarrowInputRowType(SerializeNode(input, Env));
        settings.SetNarrowOutputRowType(SerializeNode(OutputType, Env));
        NDqProto::TTaskInput desc;
        desc.MutableTransform()->SetInputType(settings.GetNarrowInputRowType());
        desc.MutableTransform()->SetOutputType(settings.GetNarrowOutputRowType());
        const THashMap<TString, TString> params;
        auto [transform, actor] = CreateInputTransformStreamLookup(Io.Get(), std::move(settings), {
            .InputDesc = desc, .InputIndex = 0, .StatsLevel = TCollectStatsLevel::None,
            .TxId = ui64{1}, .TaskId = 1, .TransformInput = NUdf::TUnboxedValuePod(Input),
            .SecureParams = params, .TaskParams = params, .ComputeActorId = Edge, .TaskCounters = {},
            .TypeEnv = Env, .HolderFactory = Factory, .Alloc = Alloc, .WatermarksTracker = &Watermarks, .TraceId = {},
        });
        Transform = transform;
        TransformId = Runtime.Register(actor);
    }

    // Payloads in these tests are positive. Zero denotes an unmatched row.
    using TRows = TVector<std::pair<i32, i32>>;

    i64 LastBytes = 0;

    TRows Poll(TMaybe<TInstant> expectedWatermark = {}) {
        auto rows = Runtime.RunCall([&] {
            TRows result;
            TUnboxedValueBatch batch;
            bool finished = false;
            TMaybe<TInstant> watermark;
            LastBytes = Transform->GetAsyncInputData(batch, watermark, finished, 1024);
            UNIT_ASSERT_VALUES_EQUAL(watermark, expectedWatermark);
            batch.ForEachRow([&](const NUdf::TUnboxedValue& row) {
                auto key = row.GetElement(0);
                auto value = row.GetElement(Input->Boxed ? 2 : 1);
                if (Input->Boxed) {
                    UNIT_ASSERT_VALUES_EQUAL(row.GetElement(1).GetListLength(), 256);
                }
                if (Input->MultiGet) {
                    UNIT_ASSERT_VALUES_EQUAL(key.GetListLength(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(value.GetListLength(), 1);
                    key = key.GetElement(0);
                    value = value.GetElement(0);
                }
                result.emplace_back(key.Get<i32>(), value ? value.Get<i32>() : 0);
            });
            return result;
        });
        Fence();
        return rows;
    }

    i64 PollBytes(const TRows& expected) {
        UNIT_ASSERT_VALUES_EQUAL(Poll(), expected);
        return LastBytes;
    }

    void Fence() {
        Runtime.Send(Source->SelfId(), Edge, new TEvents::TEvWakeup(), 0, true);
        UNIT_ASSERT(Runtime.GrabEdgeEvent<TEvents::TEvWakeup>(Edge, TDuration::Seconds(5)));
    }

    void Reply(ui32 limit, i32 key, const TVector<i32>& values) {
        auto& pending = Source->Requests;
        auto it = FindIf(pending, [limit](const auto& req) { return req->FullscanLimit == limit; });
        UNIT_ASSERT_C(it != pending.end(), "Missing request with limit " << limit);
        auto request = (*it)->Request.lock();
        UNIT_ASSERT(request);
        auto k = Input->Row(key);
        if (limit) {
            UNIT_ASSERT(request->empty());
        } else {
            UNIT_ASSERT_VALUES_EQUAL(request->size(), 1);
            UNIT_ASSERT(request->contains(k));
        }
        if (Input->MultiGet) {
            UNIT_ASSERT_VALUES_EQUAL(values.size(), 1);
            (*request)[k] = Input->Row(values.front());
        } else if (!values.empty()) {
            NUdf::TUnboxedValue* items;
            auto list = Factory.CreateDirectArrayHolder(values.size(), items);
            for (i32 value : values) {
                *items++ = Input->Row(value);
            }
            (*request)[k] = std::move(list);
        }
        pending.erase(it);
        Runtime.Send(TransformId, Source->SelfId(),
            new IDqAsyncLookupSource::TEvLookupResult(request, values.size(), limit));
    }
};

} // namespace

Y_UNIT_TEST_SUITE(DqStreamLookup) {
    Y_UNIT_TEST(FullscanBoundary) {
        for (ui32 limit : {2, 3, 4}) {
            for (bool scanFirst : {false, true}) {
                for (bool empty : {false, true}) {
                    TLookupTest test(limit);
                    const TVector<i32> values = empty ? TVector<i32>{} : TVector<i32>{11, 12, 13};
                    const TVector<i32> scan(values.begin(), values.begin() + Min<size_t>(limit, values.size()));
                    test.Input->Keys = {1};
                    UNIT_ASSERT(test.Poll().empty());
                    UNIT_ASSERT_VALUES_EQUAL(test.Source->Requests.size(), 2);
                    if (scanFirst) {
                        test.Reply(limit, 1, scan);
                    } else {
                        test.Reply(0, 1, values);
                    }
                    // The limit counts rows, even though the result map has only one key.
                    const bool complete = values.size() < limit;
                    const TLookupTest::TRows expected = empty
                        ? TLookupTest::TRows{{1, 0}}
                        : TLookupTest::TRows{{1, 11}, {1, 12}, {1, 13}};
                    const bool ready = !scanFirst || complete;
                    UNIT_ASSERT_VALUES_EQUAL(test.Poll(), ready ? expected : TLookupTest::TRows{});
                    if (scanFirst) {
                        test.Reply(0, 1, values);
                    } else {
                        test.Reply(limit, 1, scan);
                    }
                    UNIT_ASSERT_VALUES_EQUAL(test.Poll(), ready ? TLookupTest::TRows{} : expected);
                    test.Input->Keys = {2};
                    if (!complete) {
                        UNIT_ASSERT_C(test.Poll().empty(), "Incomplete scan reused at limit " << limit);
                        test.Reply(0, 2, {});
                    }
                    UNIT_ASSERT_VALUES_EQUAL(test.Poll(), (TLookupTest::TRows{{2, 0}}));
                    UNIT_ASSERT(test.Source->Requests.empty());
                }
            }
        }
    }

    Y_UNIT_TEST(DelayedRowsAndWatermark) {
        using TRows = TLookupTest::TRows;
        const ui32 expectedHits[] = {0, 0, 1, 2, 2};
        for (ui32 limit = 0; limit < std::size(expectedHits); ++limit) {
            TLookupTest test(/* fullscan */ 0, limit);
            for (i32 key : {2, 3}) {
                test.Input->Keys = {key};
                UNIT_ASSERT(test.Poll().empty());
                test.Reply(0, key, {10 * key});
                UNIT_ASSERT_VALUES_EQUAL(test.Poll(), (TRows{{key, 10 * key}}));
            }

            // The input yields at the watermark after key 3. Only a look-ahead
            // of 4 reaches that yield while the lookup for key 1 is pending.
            const auto watermark = TInstant::Seconds(42);
            test.Input->Keys = {1, 2, 3};
            test.Runtime.RunCall([&] {
                test.Watermarks.RegisterAsyncInput(0);
                return test.Watermarks.NotifyAsyncInputWatermarkReceived(0, watermark);
            });

            // The miss itself counts towards the limit. Even at zero we
            // consume the miss, but no following hit may overtake it.
            const TRows hits{{2, 20}, {3, 30}};
            const auto split = hits.begin() + expectedHits[limit];
            UNIT_ASSERT_VALUES_EQUAL_C(test.Poll(), TRows(hits.begin(), split), "limit " << limit);
            UNIT_ASSERT_VALUES_EQUAL(test.Watermarks.HasPendingWatermark(), limit < 4);
            UNIT_ASSERT(test.Poll().empty());
            UNIT_ASSERT_VALUES_EQUAL(test.Source->Requests.size(), 1);

            test.Reply(0, 1, {10});
            TRows rest{{1, 10}};
            rest.insert(rest.end(), split, hits.end());
            UNIT_ASSERT_VALUES_EQUAL_C(test.Poll(watermark), rest, "limit " << limit);
            UNIT_ASSERT(!test.Watermarks.HasPendingWatermark());

            test.Input->Keys = {1, 3};
            UNIT_ASSERT_VALUES_EQUAL(test.Poll(), (TRows{{1, 10}, {3, 30}}));
            UNIT_ASSERT(test.Source->Requests.empty());
        }
    }

    Y_UNIT_TEST(BatchDistinctKeys) {
        for (i32 count : {999, 1000, 1001}) {
            TLookupTest test(0, /* maxDelayedRows */ 2000);
            TLookupTest::TRows expected;
            for (i32 key = 1; key <= count; ++key) {
                test.Input->Keys.push_back(key);
                expected.emplace_back(key, key + 1);
                if (key == 1 || key == 998) {
                    test.Input->Keys.push_back(key);
                    expected.emplace_back(key, key + 1);
                }
            }

            UNIT_ASSERT(test.Poll().empty());
            TLookupTest::TRows actual;
            for (i32 first = 1; first <= count; first += 1000) {
                auto& requests = test.Source->Requests;
                UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(requests.front()->FullscanLimit, 0);
                auto keys = requests.front()->Request.lock();
                UNIT_ASSERT(keys);
                const i32 end = Min(first + 1000, count + 1);
                UNIT_ASSERT_VALUES_EQUAL(keys->size(), end - first);
                for (i32 key = first; key < end; ++key) {
                    auto it = keys->find(test.Input->Row(key));
                    UNIT_ASSERT(it != keys->end());
                    NUdf::TUnboxedValue* items;
                    it->second = test.Factory.CreateDirectArrayHolder(1, items);
                    items[0] = test.Input->Row(key + 1);
                }
                requests.clear();
                test.Runtime.Send(test.TransformId, test.Source->SelfId(),
                    new IDqAsyncLookupSource::TEvLookupResult(keys, keys->size(), 0));
                keys.reset();
                auto rows = test.Poll();
                actual.insert(actual.end(), rows.begin(), rows.end());
            }
            UNIT_ASSERT_VALUES_EQUAL(actual, expected);
            UNIT_ASSERT(test.Input->Keys.empty());
            UNIT_ASSERT(test.Source->Requests.empty());
        }
    }

    Y_UNIT_TEST(BoxedRowsBackpressure) {
        TLookupTest test(0, 10, TLookupTest::EInput::Boxed);
        constexpr i64 capacity = 128;
        TComputeActorAsyncInputHelperSync helper("lookup", 0, NDqProto::WATERMARKS_MODE_DISABLED, TDuration::Max());
        helper.AsyncInput = test.Transform;
        helper.Buffer = CreateDqAsyncInputBuffer(0, "lookup", test.OutputType, capacity, TCollectStatsLevel::Basic);
        TDqComputeActorMetrics metrics{NMonitoring::TDynamicCounterPtr{}};
        auto poll = [&] {
            return test.Runtime.RunCall([&] { return helper.PollAsyncInput(metrics, capacity); });
        };
        auto drain = [&](i32 key) {
            TUnboxedValueBatch batch;
            TMaybe<TInstant> watermark;
            UNIT_ASSERT(helper.Buffer->Pop(batch, watermark));
            UNIT_ASSERT_VALUES_EQUAL(batch.RowCount(), 1);
            batch.ForEachRow([&](const NUdf::TUnboxedValue& row) {
                UNIT_ASSERT_VALUES_EQUAL(row.GetElement(0).Get<i32>(), key);
                UNIT_ASSERT_VALUES_EQUAL(row.GetElement(1).GetListLength(), 256);
                UNIT_ASSERT_VALUES_EQUAL(row.GetElement(2).Get<i32>(), 10 * key);
            });
            UNIT_ASSERT_VALUES_EQUAL(helper.GetFreeSpace(), capacity);
        };

        test.Input->Keys = {1};
        UNIT_ASSERT(test.Poll().empty());
        test.Reply(0, 1, {10});
        UNIT_ASSERT(poll() == EResumeSource::CAPollAsync);
        // The fixed-width columns alone would leave room for another poll.
        UNIT_ASSERT(helper.GetFreeSpace() <= 0);
        test.Input->Keys = {2};
        UNIT_ASSERT(poll() == EResumeSource::CAPollAsyncNoSpace);
        UNIT_ASSERT_VALUES_EQUAL(test.Input->Keys.size(), 1);
        drain(1);

        UNIT_ASSERT(!poll());
        UNIT_ASSERT(test.Input->Keys.empty());
        test.Fence();
        test.Reply(0, 2, {20});
        UNIT_ASSERT(poll() == EResumeSource::CAPollAsync);
        drain(2);
    }

    Y_UNIT_TEST(MultiMatchSharedPayloadBytes) {
        TLookupTest test(0, 10, TLookupTest::EInput::Boxed);
        test.Input->Keys = {1};
        test.PollBytes({});
        test.Reply(0, 1, {10});
        const auto single = test.PollBytes({{1, 10}});
        const i64 slots = test.OutputType->GetMembersCount() * sizeof(NUdf::TUnboxedValuePod);
        UNIT_ASSERT(single > slots);

        // Only the three fixed-width output slots are new for each extra match.
        test.Input->Keys = {2};
        test.PollBytes({});
        test.Reply(0, 2, {20, 21, 22});
        const auto group = test.PollBytes({{2, 20}, {2, 21}, {2, 22}});
        UNIT_ASSERT_VALUES_EQUAL(group, single + 2 * slots);

        // Two separate input rows each own a list, even on a cache hit.
        test.Input->Keys = {2, 2};
        UNIT_ASSERT_VALUES_EQUAL(test.PollBytes({{2, 20}, {2, 21}, {2, 22}, {2, 20}, {2, 21}, {2, 22}}), 2 * group);
    }

    Y_UNIT_TEST(MultiGetBatchBytes) {
        TLookupTest test(0, 10, TLookupTest::EInput::BoxedMultiGet);
        test.Input->Keys = {1};
        test.PollBytes({});
        test.Reply(0, 1, {10});
        const auto single = test.PollBytes({{1, 10}});
        UNIT_ASSERT(single >= static_cast<i64>(256 * sizeof(i32)));

        // Key 1 is ready immediately. Key 2 must keep all its bytes until
        // the next batch, including space for both lists of key/value slots.
        test.Input->Keys = {1, 2};
        const auto hit = test.PollBytes({{1, 10}});
        test.Reply(0, 2, {20});
        const auto miss = test.PollBytes({{2, 20}});
        UNIT_ASSERT_VALUES_EQUAL_C(hit, single, "pending row billed " << miss);
        UNIT_ASSERT_VALUES_EQUAL(miss, single);

        test.Input->Keys = {1};
        UNIT_ASSERT_VALUES_EQUAL(test.PollBytes({{1, 10}}), single);
    }
}

} // namespace NYql::NDq
