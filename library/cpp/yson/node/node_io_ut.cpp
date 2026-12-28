#include "node_io.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/mem.h>

using namespace NYson;

namespace {
    void GenerateDeepJson(TStringStream& stream, ui64 depth) {
        stream << "{\"key\":";
        for (ui32 i = 0; i < depth - 1; ++i) {
            stream << "[";
        }
        for (ui32 i = 0; i < depth - 1; ++i) {
            stream << "]";
        }
        stream << "}";
    }
}

Y_UNIT_TEST_SUITE(TNodeStringInput) {
    Y_UNIT_TEST(YsonFragmentsAndEof) {
        const auto check = [](TStringBuf text, EYsonType type) {
            TMemoryInput stream(text);
            UNIT_ASSERT(NYT::NodeFromYsonString(text, type) == NYT::NodeFromYsonStream(&stream, type));
        };
        check("", EYsonType::ListFragment);
        check("", EYsonType::MapFragment);
        check("1;2;#;", EYsonType::ListFragment);
        check("a=1;b=[%true;];", EYsonType::MapFragment);
        check("<a=1;>{b=2;}", EYsonType::Node);
        const NYT::TNode node(TString(70000, '\0'));
        check(NYT::NodeToYsonString(node, EYsonFormat::Binary), EYsonType::Node);
        UNIT_ASSERT_EXCEPTION(NYT::NodeFromYsonString("{}{}"), std::exception);
    }

    Y_UNIT_TEST(JsonErrors) {
        NYT::TNode result;
        UNIT_ASSERT(!NYT::TryNodeFromJsonString("[1,]", result));
        UNIT_ASSERT_EXCEPTION(NYT::NodeFromJsonString("[1,]"), std::exception);
        UNIT_ASSERT(NYT::TryNodeFromJsonString(R"({"a":1})", result));
        UNIT_ASSERT(result == NYT::NodeFromJsonStringIterative(R"({"a":1})"));
    }
} // Y_UNIT_TEST_SUITE(TNodeStringInput)

Y_UNIT_TEST_SUITE(TestNodeFromJsonStringIterativeTest) {
    Y_UNIT_TEST(NoCrashOn1e5Brackets) {
        constexpr ui32 brackets = static_cast<ui32>(1e5);

        TStringStream jsonStream;
        GenerateDeepJson(jsonStream, brackets);

        UNIT_ASSERT_EXCEPTION(
            NYT::NodeFromJsonStringIterative(jsonStream.Str()),
            std::exception);
    }

    Y_UNIT_TEST(NoCrashOn1025Brackets) {
        constexpr ui32 brackets = 1025;

        TStringStream jsonStream;
        GenerateDeepJson(jsonStream, brackets);

        UNIT_ASSERT_EXCEPTION(
            NYT::NodeFromJsonStringIterative(jsonStream.Str()),
            std::exception);
    }

    Y_UNIT_TEST(NoErrorOn1024Brackets) {
        constexpr ui32 brackets = 1024;

        TStringStream jsonStream;
        GenerateDeepJson(jsonStream, brackets);

        UNIT_ASSERT_NO_EXCEPTION(NYT::NodeFromJsonStringIterative(jsonStream.Str()));
    }
}
