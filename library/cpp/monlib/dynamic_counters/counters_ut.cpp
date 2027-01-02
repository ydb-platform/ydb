#include "counters.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>

#include <barrier>
#include <thread>

using namespace NMonitoring;

class TCountersPrinter: public ICountableConsumer {
public:
    TCountersPrinter(IOutputStream* out)
        : Out_(out)
        , Level_(0)
    {
    }

private:
    void OnCounter(
        const TString& labelName, const TString& labelValue,
        const TCounterForPtr* counter) override {
        Indent(Out_, Level_)
            << labelName << ':' << labelValue
            << " = " << counter->Val() << '\n';
    }

    void OnHistogram(
        const TString& labelName, const TString& labelValue,
        IHistogramSnapshotPtr snapshot, bool /*derivative*/) override {
        Indent(Out_, Level_)
            << labelName << ':' << labelValue
            << " = " << *snapshot << '\n';
    }

    void OnGroupBegin(
        const TString& labelName, const TString& labelValue,
        const TDynamicCounters*) override {
        Indent(Out_, Level_++) << labelName << ':' << labelValue << " {\n";
    }

    void OnGroupEnd(
        const TString&, const TString&,
        const TDynamicCounters*) override {
        Indent(Out_, --Level_) << "}\n";
    }

    static IOutputStream& Indent(IOutputStream* out, int level) {
        for (int i = 0; i < level; i++) {
            out->Write("  ");
        }
        return *out;
    }

private:
    IOutputStream* Out_;
    int Level_ = 0;
};

Y_UNIT_TEST_SUITE(TDynamicCountersTest) {
    Y_UNIT_TEST(LazyRateRegistrationAndStart) {
        TDynamicCounters group;
        TDynamicCounters::TCounterPtr rate = group.GetLazyRate("bytes");
        const auto found = group.FindCounter("bytes");
        UNIT_ASSERT(found == rate);
        found->Add(0, 10);
        TStringStream idle;
        group.OutputPlainText(idle);
        UNIT_ASSERT(idle.Str().empty());
        found->Add(7, 10);
        *rate += 3;
        UNIT_ASSERT_VALUES_EQUAL(found->Val(), 7 + 3);
        UNIT_ASSERT_VALUES_EQUAL(*found->StartTimeSeconds(), 10);
        found->Restore(0);
        UNIT_ASSERT_VALUES_EQUAL(*found->StartTimeSeconds(), 0);
        TStringStream active;
        group.OutputPlainText(active);
        UNIT_ASSERT_VALUES_EQUAL(active.Str(), "sensor=bytes: 0\n");

        group.ResetCounters(true);
        UNIT_ASSERT(group.FindCounter("bytes") == rate);
        UNIT_ASSERT(!rate->StartTimeSeconds());
        rate->Restore(0);
        UNIT_ASSERT_VALUES_EQUAL(*rate->StartTimeSeconds(), 0);
        rate->Reset();
        (*found)++;
        UNIT_ASSERT_VALUES_EQUAL(found->Val(), 1);
        UNIT_ASSERT(*found->StartTimeSeconds() > 0);
        *found = 3;
        UNIT_ASSERT_VALUES_EQUAL(*found->StartTimeSeconds(), 0);
        UNIT_ASSERT_VALUES_EQUAL(rate->Val(), 3);
    }

    Y_UNIT_TEST(LazyRateUnsignedDelta) {
        TDynamicCounters group;
        const auto rate = group.GetLazyRate("bytes");
        rate->AddRate(0, 10);
        UNIT_ASSERT(rate->IsIdleLazy());
        const ui64 delta = ui64{1} << 63;
        rate->AddRate(delta, 20);
        UNIT_ASSERT_VALUES_EQUAL(*rate->StartTimeSeconds(), 20);
        UNIT_ASSERT_VALUES_EQUAL(ui64(rate->Val()), delta);
    }

    Y_UNIT_TEST(NamedLazyRateRegistration) {
        TDynamicCounters group;
        const auto rate = group.GetNamedLazyRate("method", "retry", TCountableBase::EVisibility::Private, true);
        UNIT_ASSERT(group.FindNamedCounter("method", "retry") == rate);
        UNIT_ASSERT(rate->IsMemOnly());
        UNIT_ASSERT_EQUAL(rate->Visibility(), TCountableBase::EVisibility::Private);
        UNIT_ASSERT_EXCEPTION(group.GetNamedCounter("method", "retry", true), yexception);
        group.GetExpiringCounter("other");
        UNIT_ASSERT_EXCEPTION(group.GetLazyRate("other"), yexception);
    }

    Y_UNIT_TEST(LazyHistogramRateRegistrationAndStart) {
        TDynamicCounters group;
        const auto rate = group.GetLazyHistogramRate("latency", ExplicitHistogram({10}));
        UNIT_ASSERT(group.FindHistogram("latency") == rate);
        rate->Collect(15.0, 0, 10);
        rate->Collect(*rate->Snapshot());
        TStringStream idle;
        group.OutputPlainText(idle);
        UNIT_ASSERT(idle.Str().empty());

        rate->Collect(0.0, 7, 20);
        rate->Collect(i64(5), 3);
        rate->Collect(15.0, 1, 30);
        UNIT_ASSERT_VALUES_EQUAL(*rate->StartTimeSeconds(), 20);
        UNIT_ASSERT_VALUES_EQUAL(rate->Snapshot()->Value(0), 7 + 3);
        auto snapshot = rate->Snapshot();
        auto eager = group.GetHistogram("eager", ExplicitHistogram({10}));
        eager->Collect(5.0);
        group.ResetCounters(true);
        UNIT_ASSERT(group.FindHistogram("latency") == rate);
        UNIT_ASSERT(rate->IsIdleLazy());
        UNIT_ASSERT_VALUES_EQUAL(rate->Snapshot()->Value(0), 0);
        UNIT_ASSERT_VALUES_EQUAL(eager->Snapshot()->Value(0), 1);

        rate->Collect(*snapshot);
        UNIT_ASSERT(*rate->StartTimeSeconds() > 0);
        UNIT_ASSERT_VALUES_EQUAL(rate->Snapshot()->Value(1), 1);
        rate->Reset();
        rate->Collect(0.0);
        UNIT_ASSERT(*rate->StartTimeSeconds() > 0);
        UNIT_ASSERT_VALUES_EQUAL(rate->Snapshot()->Value(0), 1);
    }

    Y_UNIT_TEST(LazyHistogramPublishesAfterCollection) {
        struct TCollector : IHistogramCollector {
            IHistogramCollectorPtr Inner = ExplicitHistogram({10});
            THistogramCounter* Rate = nullptr;
            bool IdleDuringWrite = false;

            void Collect(double value, ui64 count) noexcept override {
                IdleDuringWrite = Rate->IsIdleLazy();
                Inner->Collect(value, count);
            }

            void Reset() noexcept override { Inner->Reset(); }
            IHistogramSnapshotPtr Snapshot() const override { return Inner->Snapshot(); }
            IHistogramCollectorPtr Clone() override { return Inner->Clone(); }
        };

        TDynamicCounters group;
        auto collector = MakeHolder<TCollector>();
        auto& probe = *collector;
        const auto rate = group.GetLazyHistogramRate("latency", std::move(collector));
        probe.Rate = rate.Get();
        rate->Collect(15.0, 7, 42);
        UNIT_ASSERT(probe.IdleDuringWrite);
        UNIT_ASSERT_VALUES_EQUAL(*rate->StartTimeSeconds(), 42);
        UNIT_ASSERT_VALUES_EQUAL(rate->Snapshot()->Value(1), 7);
    }

    Y_UNIT_TEST(NamedLazyHistogramRateRegistration) {
        TDynamicCounters group;
        const auto rate = group.GetNamedLazyHistogramRate("method", "read", ExplicitHistogram({10}),
            TCountableBase::EVisibility::Private, true);
        UNIT_ASSERT(group.FindNamedHistogram("method", "read") == rate);
        UNIT_ASSERT(rate->IsMemOnly());
        UNIT_ASSERT_EQUAL(rate->Visibility(), TCountableBase::EVisibility::Private);
        UNIT_ASSERT_EXCEPTION(group.GetNamedHistogram("method", "read", ExplicitHistogram({10})), yexception);
        UNIT_ASSERT_EXCEPTION(group.GetExpiringNamedHistogram("method", "read", ExplicitHistogram({10})), yexception);
        group.GetHistogram("other", ExplicitHistogram({10}));
        UNIT_ASSERT_EXCEPTION(group.GetLazyHistogramRate("other", ExplicitHistogram({10})), yexception);
    }

    Y_UNIT_TEST(ConcurrentLazyRateWriters) {
        TDynamicCounters group;
        constexpr size_t incrementsPerWriter = 1000;
        std::barrier start(2);
        auto write = [&](ui32 birth) {
            const auto rate = group.GetLazyRate("rate");
            start.arrive_and_wait();
            for (size_t i = 0; i < incrementsPerWriter; ++i) {
                rate->Add(1, birth);
            }
        };
        std::thread other(write, 10);
        write(20);
        other.join();

        const auto rate = group.FindCounter("rate");
        UNIT_ASSERT_VALUES_EQUAL(rate->Val(), incrementsPerWriter + incrementsPerWriter);
        const auto birth = *rate->StartTimeSeconds();
        UNIT_ASSERT(birth == 10 || birth == 20);
    }

    Y_UNIT_TEST(SelectiveSnapshotAndLabelPages) {
        TDynamicCounters root;
        root.GetCounter("rollup");
        root.GetSubgroup("zone", "west");
        TVector<TString> values;
        for (size_t i = 0; i < 65; ++i) {
            values.push_back(ToString(i));
            root.GetSubgroup("tablet", values.back());
        }
        Sort(values);
        const auto others = root.ReadSnapshotExcept("tablet");
        UNIT_ASSERT_VALUES_EQUAL(others.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(others.front().first.LabelName, "sensor");
        UNIT_ASSERT_VALUES_EQUAL(others.back().first.LabelName, "zone");
        const auto first = root.ReadLabelPage("tablet", nullptr);
        UNIT_ASSERT_VALUES_EQUAL(first.size(), 64);
        for (size_t i = 0; i < first.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(first[i].first.LabelValue, values[i]);
        }
        root.RemoveSubgroup("tablet", first.back().first.LabelValue);
        const auto last = root.ReadLabelPage("tablet", &first.back().first.LabelValue);
        UNIT_ASSERT_VALUES_EQUAL(last.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(last.front().first.LabelValue, values.back());
        UNIT_ASSERT(root.ReadLabelPage("tablet", &last.back().first.LabelValue).empty());
        UNIT_ASSERT(root.ReadLabelPage("missing", nullptr).empty());
    }

    Y_UNIT_TEST(SelectiveReadsExpireOnlyVisitedCounters) {
        TDynamicCounters root;
        auto live = root.GetExpiringNamedCounter("tablet", "00");
        root.GetExpiringNamedCounter("tablet", "01");
        root.GetExpiringNamedHistogram("other", "hist", ExplicitHistogram({1}));
        for (size_t i = 0; i < 64; ++i) {
            root.GetSubgroup("tablet", "b" + ToString(i));
        }
        root.GetExpiringNamedCounter("tablet", "z");

        UNIT_ASSERT(root.ReadSnapshotExcept("tablet").empty());
        UNIT_ASSERT(!root.FindNamedHistogram("other", "hist"));
        UNIT_ASSERT(root.FindNamedCounter("tablet", "01"));
        const auto first = root.ReadLabelPage("tablet", nullptr);
        UNIT_ASSERT_VALUES_EQUAL(first.size(), 64);
        UNIT_ASSERT_EQUAL(first.front().second.Get(), live.Get());
        UNIT_ASSERT(!root.FindNamedCounter("tablet", "01"));
        UNIT_ASSERT(root.FindNamedCounter("tablet", "z"));
        const auto tail = root.ReadLabelPage("tablet", &first.back().first.LabelValue);
        UNIT_ASSERT_VALUES_EQUAL(tail.size(), 1);
        UNIT_ASSERT(!root.FindNamedCounter("tablet", "z"));

        auto unnamed = root.GetNamedCounter("", "live");
        root.GetExpiringNamedCounter("", "expired");
        const auto all = root.ReadSnapshot();
        UNIT_ASSERT(!all.empty());
        UNIT_ASSERT_EQUAL(all.front().second.Get(), unnamed.Get());
        UNIT_ASSERT(!root.FindNamedCounter("", "expired"));
    }

    Y_UNIT_TEST(CountersConsumer) {
        TDynamicCounterPtr rootGroup(new TDynamicCounters());

        auto usersCounter = rootGroup->GetNamedCounter("users", "count");
        *usersCounter = 7;

        auto hostGroup = rootGroup->GetSubgroup("counters", "resources");
        auto cpuCounter = hostGroup->GetNamedCounter("resource", "cpu");
        *cpuCounter = 30;

        auto memGroup = hostGroup->GetSubgroup("resource", "mem");
        auto usedCounter = memGroup->GetCounter("used");
        auto freeCounter = memGroup->GetCounter("free");
        *usedCounter = 100;
        *freeCounter = 28;

        auto netGroup = hostGroup->GetSubgroup("resource", "net");
        auto rxCounter = netGroup->GetCounter("rx", true);
        auto txCounter = netGroup->GetCounter("tx", true);
        *rxCounter = 8;
        *txCounter = 9;

        TStringStream ss;
        TCountersPrinter printer(&ss);
        rootGroup->Accept("root", "counters", printer);

        UNIT_ASSERT_STRINGS_EQUAL(ss.Str(),
                                  "root:counters {\n"
                                  "  counters:resources {\n"
                                  "    resource:cpu = 30\n"
                                  "    resource:mem {\n"
                                  "      sensor:free = 28\n"
                                  "      sensor:used = 100\n"
                                  "    }\n"
                                  "    resource:net {\n"
                                  "      sensor:rx = 8\n"
                                  "      sensor:tx = 9\n"
                                  "    }\n"
                                  "  }\n"
                                  "  users:count = 7\n"
                                  "}\n");
    }

    Y_UNIT_TEST(MergeSubgroup) {
        TDynamicCounterPtr rootGroup(new TDynamicCounters());

        auto sensor1 = rootGroup->GetNamedCounter("sensor", "1");
        *sensor1 = 1;

        auto group1 = rootGroup->GetSubgroup("group", "1");
        auto sensor2 = group1->GetNamedCounter("sensor", "2");
        *sensor2 = 2;

        auto group2 = group1->GetSubgroup("group", "2");
        auto sensor3 = group2->GetNamedCounter("sensor", "3");
        *sensor3 = 3;

        rootGroup->MergeWithSubgroup("group", "1");

        TStringStream ss;
        TCountersPrinter printer(&ss);
        rootGroup->Accept("root", "counters", printer);

        UNIT_ASSERT_STRINGS_EQUAL(ss.Str(),
                                  "root:counters {\n"
                                  "  group:2 {\n"
                                  "    sensor:3 = 3\n"
                                  "  }\n"
                                  "  sensor:1 = 1\n"
                                  "  sensor:2 = 2\n"
                                  "}\n");
    }

    Y_UNIT_TEST(ResetCounters) {
        TDynamicCounterPtr rootGroup(new TDynamicCounters());

        auto sensor1 = rootGroup->GetNamedCounter("sensor", "1");
        *sensor1 = 1;

        auto group1 = rootGroup->GetSubgroup("group", "1");
        auto sensor2 = group1->GetNamedCounter("sensor", "2");
        *sensor2 = 2;

        auto group2 = group1->GetSubgroup("group", "2");
        auto sensor3 = group2->GetNamedCounter("sensor", "3", true);
        *sensor3 = 3;

        rootGroup->ResetCounters(true);

        TStringStream ss1;
        TCountersPrinter printer1(&ss1);
        rootGroup->Accept("root", "counters", printer1);

        UNIT_ASSERT_STRINGS_EQUAL(ss1.Str(),
                                  "root:counters {\n"
                                  "  group:1 {\n"
                                  "    group:2 {\n"
                                  "      sensor:3 = 0\n"
                                  "    }\n"
                                  "    sensor:2 = 2\n"
                                  "  }\n"
                                  "  sensor:1 = 1\n"
                                  "}\n");

        rootGroup->ResetCounters();

        TStringStream ss2;
        TCountersPrinter printer2(&ss2);
        rootGroup->Accept("root", "counters", printer2);

        UNIT_ASSERT_STRINGS_EQUAL(ss2.Str(),
                                  "root:counters {\n"
                                  "  group:1 {\n"
                                  "    group:2 {\n"
                                  "      sensor:3 = 0\n"
                                  "    }\n"
                                  "    sensor:2 = 0\n"
                                  "  }\n"
                                  "  sensor:1 = 0\n"
                                  "}\n");
    }

    Y_UNIT_TEST(RemoveCounter) {
        TDynamicCounterPtr rootGroup(new TDynamicCounters());

        auto live = rootGroup->GetExpiringNamedCounter("label", "1");
        rootGroup->GetCounter("2");
        rootGroup->GetCounter("3");
        rootGroup->GetSubgroup("group", "1");

        rootGroup->RemoveNamedCounter("label", "1");
        rootGroup->RemoveNamedCounter("label", "5");
        rootGroup->RemoveNamedCounter("group", "1");
        rootGroup->RemoveCounter("2");
        rootGroup->RemoveCounter("5");

        TStringStream ss;
        TCountersPrinter printer(&ss);
        rootGroup->Accept("root", "counters", printer);

        UNIT_ASSERT_STRINGS_EQUAL(ss.Str(),
                                  "root:counters {\n"
                                  "  group:1 {\n"
                                  "  }\n"
                                  "  sensor:3 = 0\n"
                                  "}\n");
    }

    Y_UNIT_TEST(RemoveHistogram) {
        TDynamicCounterPtr rootGroup(new TDynamicCounters());

        rootGroup->GetHistogram("h1", ExponentialHistogram(4, 2));
        auto live = rootGroup->GetExpiringNamedHistogram("label", "h2", ExponentialHistogram(4, 2));
        rootGroup->GetHistogram("h3", ExponentialHistogram(4, 2));
        rootGroup->GetCounter("c");

        rootGroup->RemoveHistogram("h1");
        rootGroup->RemoveHistogram("missing");
        rootGroup->RemoveNamedHistogram("label", "h2");
        // A plain counter must not be removed via the histogram methods...
        rootGroup->RemoveHistogram("c");
        // ...and a histogram must not be removed via the counter methods.
        rootGroup->RemoveCounter("h3");

        TStringStream ss;
        TCountersPrinter printer(&ss);
        rootGroup->Accept("root", "counters", printer);

        UNIT_ASSERT_STRINGS_EQUAL(ss.Str(),
                                  "root:counters {\n"
                                  "  sensor:c = 0\n"
                                  "  sensor:h3 = {1: 0, 2: 0, 4: 0, inf: 0}\n"
                                  "}\n");
    }

    Y_UNIT_TEST(RemoveSubgroup) {
        TDynamicCounterPtr rootGroup(new TDynamicCounters());

        rootGroup->GetSubgroup("group", "1");
        rootGroup->GetSubgroup("group", "2");
        rootGroup->GetCounter("2");

        rootGroup->RemoveSubgroup("group", "1");
        rootGroup->RemoveSubgroup("group", "3");
        rootGroup->RemoveSubgroup("sensor", "2");

        TStringStream ss;
        TCountersPrinter printer(&ss);
        rootGroup->Accept("root", "counters", printer);

        UNIT_ASSERT_STRINGS_EQUAL(ss.Str(),
                                  "root:counters {\n"
                                  "  group:2 {\n"
                                  "  }\n"
                                  "  sensor:2 = 0\n"
                                  "}\n");
    }

    Y_UNIT_TEST(ExpiringCounters) {
        TDynamicCounterPtr rootGroup{new TDynamicCounters()};

        {
            auto c = rootGroup->GetExpiringCounter("foo");
            auto h = rootGroup->GetExpiringHistogram("bar", ExplicitHistogram({1, 42}));
            h->Collect(15);

            TStringStream ss;
            TCountersPrinter printer(&ss);
            rootGroup->Accept("root", "counters", printer);
            UNIT_ASSERT_STRINGS_EQUAL(ss.Str(),
                                      "root:counters {\n"
                                      "  sensor:bar = {1: 0, 42: 1, inf: 0}\n"
                                      "  sensor:foo = 0\n"
                                      "}\n");
        }

        TStringStream ss;
        TCountersPrinter printer(&ss);
        rootGroup->Accept("root", "counters", printer);
        UNIT_ASSERT_STRINGS_EQUAL(ss.Str(),
                                  "root:counters {\n"
                                  "}\n");
    }

    Y_UNIT_TEST(ExpiringCountersDiesAfterRegistry) {
        TDynamicCounters::TCounterPtr ptr;

        {
            TDynamicCounterPtr rootGroup{new TDynamicCounters()};
            ptr = rootGroup->GetExpiringCounter("foo");

            TStringStream ss;
            TCountersPrinter printer(&ss);
            rootGroup->Accept("root", "counters", printer);
            UNIT_ASSERT_STRINGS_EQUAL(ss.Str(),
                                      "root:counters {\n"
                                      "  sensor:foo = 0\n"
                                      "}\n");
        }
    }

    Y_UNIT_TEST(HistogramCounter) {
        TDynamicCounterPtr rootGroup(new TDynamicCounters());

        auto h = rootGroup->GetHistogram("timeMillis", ExponentialHistogram(4, 2));
        for (i64 i = 1; i < 100; i++) {
            h->Collect(i);
        }

        TStringStream ss;
        TCountersPrinter printer(&ss);
        rootGroup->Accept("root", "counters", printer);
        UNIT_ASSERT_STRINGS_EQUAL(ss.Str(),
                                  "root:counters {\n"
                                  "  sensor:timeMillis = {1: 1, 2: 1, 4: 2, inf: 95}\n"
                                  "}\n");
    }

    Y_UNIT_TEST(CounterLookupCounter) {
        TDynamicCounterPtr rootGroup(new TDynamicCounters());
        TDynamicCounters::TCounterPtr lookups = rootGroup->GetCounter("Lookups", true);
        rootGroup->SetLookupCounter(lookups);

        // Create subtree and check that counter is inherited
        TDynamicCounterPtr serviceGroup = rootGroup->GetSubgroup("service", "MyService");
        UNIT_ASSERT_VALUES_EQUAL(lookups->Val(), 1);

        TDynamicCounterPtr subGroup = serviceGroup->GetSubgroup("component", "MyComponent");
        UNIT_ASSERT_VALUES_EQUAL(lookups->Val(), 2);

        auto counter = subGroup->GetNamedCounter("range", "20 msec", true);
        UNIT_ASSERT_VALUES_EQUAL(lookups->Val(), 3);

        auto hist = subGroup->GetHistogram("timeMsec", ExponentialHistogram(4, 2));
        UNIT_ASSERT_VALUES_EQUAL(lookups->Val(), 4);

        // Replace the counter for subGroup
        auto subGroupLookups = rootGroup->GetCounter("LookupsInMyComponent", true);
        UNIT_ASSERT_VALUES_EQUAL(lookups->Val(), 5);
        subGroup->SetLookupCounter(subGroupLookups);
        auto counter2 = subGroup->GetNamedCounter("range", "30 msec", true);
        UNIT_ASSERT_VALUES_EQUAL(subGroupLookups->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(lookups->Val(), 5);
    }

    Y_UNIT_TEST(FindCounters) {
        TDynamicCounterPtr rootGroup(new TDynamicCounters());

        auto counter = rootGroup->FindCounter("counter1");
        UNIT_ASSERT(!counter);
        rootGroup->GetCounter("counter1");
        counter = rootGroup->FindCounter("counter1");
        UNIT_ASSERT(counter);

        counter = rootGroup->FindNamedCounter("name", "counter2");
        UNIT_ASSERT(!counter);
        rootGroup->GetNamedCounter("name", "counter2");
        counter = rootGroup->FindNamedCounter("name", "counter2");
        UNIT_ASSERT(counter);

        auto histogram = rootGroup->FindHistogram("histogram1");
        UNIT_ASSERT(!histogram);
        rootGroup->GetHistogram("histogram1", ExponentialHistogram(4, 2));
        histogram = rootGroup->FindHistogram("histogram1");
        UNIT_ASSERT(histogram);

        histogram = rootGroup->FindNamedHistogram("name", "histogram2");
        UNIT_ASSERT(!histogram);
        rootGroup->GetNamedHistogram("name", "histogram2", ExponentialHistogram(4, 2));
        histogram = rootGroup->FindNamedHistogram("name", "histogram2");
        UNIT_ASSERT(histogram);
    }

    Y_UNIT_TEST(FindSubgroup) {
        TDynamicCounterPtr rootGroup(new TDynamicCounters());

        auto a = rootGroup->GetSubgroup("a", "1");
        auto b1 = rootGroup->GetSubgroup("b", "1");
        auto b2 = rootGroup->GetSubgroup("b", "2");
        auto c = rootGroup->GetSubgroup("c", "1");
        auto e = rootGroup->GetSubgroup("e", "1");

        UNIT_ASSERT(a == rootGroup->FindSubgroup("a"));
        UNIT_ASSERT(a == rootGroup->FindSubgroup("a", "1"));
        UNIT_ASSERT(nullptr == rootGroup->FindSubgroup("a", "2"));

        UNIT_ASSERT(nullptr == rootGroup->FindSubgroup("b"));
        UNIT_ASSERT(b1 == rootGroup->FindSubgroup("b", "1"));
        UNIT_ASSERT(b2 == rootGroup->FindSubgroup("b", "2"));
        UNIT_ASSERT(nullptr == rootGroup->FindSubgroup("b", "3"));

        UNIT_ASSERT(c == rootGroup->FindSubgroup("c"));
        UNIT_ASSERT(c == rootGroup->FindSubgroup("c", "1"));
        UNIT_ASSERT(nullptr == rootGroup->FindSubgroup("c", "2"));

        UNIT_ASSERT(nullptr == rootGroup->FindSubgroup("d"));
        UNIT_ASSERT(nullptr == rootGroup->FindSubgroup("f"));
    }
}
