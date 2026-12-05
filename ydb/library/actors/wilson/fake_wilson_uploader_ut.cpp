#include "test_util/fake_wilson_uploader.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NWilson {

Y_UNIT_TEST_SUITE(TFakeWilsonUploaderTest) {
    Y_UNIT_TEST(ChildrenWithSameStartTime) {
        TTraceSnapshot snapshot;
        auto addSpan = [&](const char* id, const char* parent, const char* name, ui64 startTime) {
            TTraceSnapshot::TOtelSpan span;
            span.set_trace_id("trace");
            span.set_span_id(id);
            span.set_parent_span_id(parent);
            span.set_name(name);
            span.set_start_time_unix_nano(startTime);
            snapshot.AddSpan(span);
        };
        addSpan("p", "", "parent", 1);
        addSpan("b", "p", "second", 3);
        addSpan("z", "p", "earliest", 2);
        addSpan("a", "p", "first", 3);

        const auto& trace = snapshot.Traces.at("trace");
        const auto expected = "(parent -> [(earliest) , (first) , (second)])";
        UNIT_ASSERT(snapshot.BuildTraceTrees());
        UNIT_ASSERT_VALUES_EQUAL(trace.ToString(), expected);
        UNIT_ASSERT(snapshot.BuildTraceTrees());
        UNIT_ASSERT_VALUES_EQUAL(trace.ToString(), expected);
    }
}

} // namespace NWilson
