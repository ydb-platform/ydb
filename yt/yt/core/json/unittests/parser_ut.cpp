#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/test_framework/yson_consumer_mock.h>

#include <yt/yt/core/json/json_parser.h>

#include <yt/yt/core/concurrency/action_queue.h>

#include <yt/yt/core/yson/writer.h>

#include <util/stream/mem.h>

namespace NYT::NJson {
namespace {

using namespace NYson;

using ::testing::InSequence;
using ::testing::StrictMock;
using ::testing::NiceMock;

////////////////////////////////////////////////////////////////////////////////

inline std::string SurroundWithQuotes(const std::string& s)
{
    std::string quote = "\"";
    return quote + s + quote;
}

// Basic types:
TEST(TJsonParserTest, List)
{
    StrictMock<TMockYsonConsumer> Mock;
    InSequence dummy;

    EXPECT_CALL(Mock, OnBeginList());
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnInt64Scalar(1));
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnStringScalar("aaa"));
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnDoubleScalar(::testing::DoubleEq(3.5)));
    EXPECT_CALL(Mock, OnEndList());

    std::string input = "[1,\"aaa\",3.5]";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, Map)
{
    StrictMock<TMockYsonConsumer> Mock;
    //InSequence dummy; // order in map is not specified

    EXPECT_CALL(Mock, OnBeginMap());
        EXPECT_CALL(Mock, OnKeyedItem("hello"));
        EXPECT_CALL(Mock, OnStringScalar("world"));
        EXPECT_CALL(Mock, OnKeyedItem("foo"));
        EXPECT_CALL(Mock, OnStringScalar("bar"));
    EXPECT_CALL(Mock, OnEndMap());

    std::string input = "{\"hello\":\"world\",\"foo\":\"bar\"}";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, Integer1)
{
    StrictMock<TMockYsonConsumer> Mock;
    //InSequence dummy; // order in map is not specified

    EXPECT_CALL(Mock, OnInt64Scalar(1ll << 62));

    std::string input = "4611686018427387904";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, Integer2)
{
    StrictMock<TMockYsonConsumer> Mock;
    //InSequence dummy; // order in map is not specified

    EXPECT_CALL(Mock, OnInt64Scalar(std::numeric_limits<i64>::max()));

    std::string input = "9223372036854775807";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, UnsignedInteger)
{
    StrictMock<TMockYsonConsumer> Mock;
    //InSequence dummy; // order in map is not specified

    EXPECT_CALL(Mock, OnUint64Scalar((1ull << 63) + (1ull << 62)));

    std::string input = "13835058055282163712";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, UnsignedInteger2)
{
    StrictMock<TMockYsonConsumer> Mock;
    //InSequence dummy; // order in map is not specified

    EXPECT_CALL(Mock, OnUint64Scalar((1ull << 63)));

    std::string input = "9223372036854775808";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, Infinity)
{
    StrictMock<TMockYsonConsumer> Mock;
    //InSequence dummy; // order in map is not specified

    EXPECT_CALL(Mock, OnDoubleScalar(std::numeric_limits<double>::infinity()));

    std::string input = "inf";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, MinusInfinity)
{
    StrictMock<TMockYsonConsumer> Mock;
    //InSequence dummy; // order in map is not specified

    EXPECT_CALL(Mock, OnDoubleScalar(-std::numeric_limits<double>::infinity()));

    std::string input = "-inf";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, IncorrectInfinity)
{
    StrictMock<TMockYsonConsumer> Mock;
    //InSequence dummy; // order in map is not specified

    std::string input = "[0, -in, 1.0]";

    TMemoryInput stream(input);
    EXPECT_ANY_THROW(
        ParseJson(&stream, &Mock));
}

TEST(TJsonParserTest, UnsignedInteger3)
{
    StrictMock<TMockYsonConsumer> Mock;
    //InSequence dummy; // order in map is not specified

    EXPECT_CALL(Mock, OnUint64Scalar(std::numeric_limits<ui64>::max()));

    std::string input = "18446744073709551615";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, Entity)
{
    StrictMock<TMockYsonConsumer> Mock;
    InSequence dummy;

    EXPECT_CALL(Mock, OnEntity());

    std::string input = "null";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, EmptyString)
{
    StrictMock<TMockYsonConsumer> Mock;
    InSequence dummy;

    EXPECT_CALL(Mock, OnStringScalar(""));

    std::string input = SurroundWithQuotes("");

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}


TEST(TJsonParserTest, OutOfRangeUnicodeSymbols)
{
    StrictMock<TMockYsonConsumer> Mock;

    std::string input = SurroundWithQuotes("\\u0100");
    TMemoryInput stream(input);

    EXPECT_ANY_THROW(
        ParseJson(&stream, &Mock));
}

TEST(TJsonParserTest, EscapedUnicodeSymbols)
{
    StrictMock<TMockYsonConsumer> Mock;
    InSequence dummy;

    std::string s = std::string("\x80\n\xFF", 3);
    EXPECT_CALL(Mock, OnStringScalar(TStringBuf(s)));

    std::string input = SurroundWithQuotes("\\u0080\\u000A\\u00FF");

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, Boolean)
{
    StrictMock<TMockYsonConsumer> Mock;
    std::string input = "true";

    EXPECT_CALL(Mock, OnBooleanScalar(true));

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, InvalidJson)
{
    StrictMock<TMockYsonConsumer> Mock;
    std::string input = "{\"hello\" = \"world\"}"; // YSon style instead of json

    TMemoryInput stream(input);
    EXPECT_ANY_THROW(
        ParseJson(&stream, &Mock));
}

TEST(TJsonParserTest, Embedded)
{
    StrictMock<TMockYsonConsumer> Mock;
    InSequence dummy;

    EXPECT_CALL(Mock, OnBeginMap());
        EXPECT_CALL(Mock, OnKeyedItem("a"));
        EXPECT_CALL(Mock, OnBeginMap());
            EXPECT_CALL(Mock, OnKeyedItem("foo"));
            EXPECT_CALL(Mock, OnStringScalar("bar"));
        EXPECT_CALL(Mock, OnEndMap());
        EXPECT_CALL(Mock, OnKeyedItem("b"));
        EXPECT_CALL(Mock, OnBeginList());
            EXPECT_CALL(Mock, OnListItem());
            EXPECT_CALL(Mock, OnInt64Scalar(1));
        EXPECT_CALL(Mock, OnEndList());
    EXPECT_CALL(Mock, OnEndMap());

    std::string input =
        "{"
            "\"a\":{\"foo\":\"bar\"}"
            ","
            "\"b\":[1]"
        "}";
    TMemoryInput stream(input);

    ParseJson(&stream, &Mock);
}

////////////////////////////////////////////////////////////////////////////////

TEST(TJsonParserPlainTest, Simple)
{
    StrictMock<TMockYsonConsumer> Mock;
    InSequence dummy;

    EXPECT_CALL(Mock, OnBeginList());
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnInt64Scalar(1));
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnStringScalar("aaa"));
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnDoubleScalar(::testing::DoubleEq(3.5)));
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnBeginMap());
        EXPECT_CALL(Mock, OnKeyedItem("a"));
        EXPECT_CALL(Mock, OnEntity());
        EXPECT_CALL(Mock, OnEndMap());
    EXPECT_CALL(Mock, OnEndList());

    std::string input = "[1,\"aaa\",3.5,{\"a\": null}]";

    TMemoryInput stream(input);

    auto config = New<TJsonFormatConfig>();
    config->Plain = true;

    ParseJson(&stream, &Mock, config);
}

TEST(TJsonParserPlainTest, Incorrect)
{
    InSequence dummy;

    StrictMock<TMockYsonConsumer> Mock;
    EXPECT_CALL(Mock, OnBeginMap());
        EXPECT_CALL(Mock, OnKeyedItem("$attributes"));
        EXPECT_CALL(Mock, OnBeginMap());
            EXPECT_CALL(Mock, OnKeyedItem("foo"));
            EXPECT_CALL(Mock, OnStringScalar("bar"));
        EXPECT_CALL(Mock, OnEndMap());
        EXPECT_CALL(Mock, OnKeyedItem("$value"));
        EXPECT_CALL(Mock, OnBeginList());
            EXPECT_CALL(Mock, OnListItem());
            EXPECT_CALL(Mock, OnInt64Scalar(1));
        EXPECT_CALL(Mock, OnEndList());
    EXPECT_CALL(Mock, OnEndMap());

    std::string input =
        "{"
            "\"$attributes\":{\"foo\":\"bar\"}"
            ","
            "\"$value\":[1]"
        "}";
    TMemoryInput stream(input);

    auto config = New<TJsonFormatConfig>();
    config->Plain = true;

    ParseJson(&stream, &Mock, config);
}

TEST(TJsonParserPlainTest, ListFragment)
{
    StrictMock<TMockYsonConsumer> Mock;
    InSequence dummy;

    EXPECT_CALL(Mock, OnListItem());
    EXPECT_CALL(Mock, OnBeginMap());
        EXPECT_CALL(Mock, OnKeyedItem("hello"));
        EXPECT_CALL(Mock, OnStringScalar("world"));
    EXPECT_CALL(Mock, OnEndMap());
    EXPECT_CALL(Mock, OnListItem());
    EXPECT_CALL(Mock, OnBeginMap());
        EXPECT_CALL(Mock, OnKeyedItem("foo"));
        EXPECT_CALL(Mock, OnStringScalar("bar"));
    EXPECT_CALL(Mock, OnEndMap());

    std::string input = "{\"hello\":\"world\"}\n{\"foo\":\"bar\"}\n";

    auto config = New<TJsonFormatConfig>();
    config->Plain = true;

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock, config, EYsonType::ListFragment);
}

////////////////////////////////////////////////////////////////////////////////

// Values with attributes:
TEST(TJsonParserTest, ListWithAttributes)
{
    StrictMock<TMockYsonConsumer> Mock;
    InSequence dummy;

    EXPECT_CALL(Mock, OnBeginAttributes());
        EXPECT_CALL(Mock, OnKeyedItem("foo"));
        EXPECT_CALL(Mock, OnStringScalar("bar"));
    EXPECT_CALL(Mock, OnEndAttributes());

    EXPECT_CALL(Mock, OnBeginList());
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnInt64Scalar(1));
    EXPECT_CALL(Mock, OnEndList());

    std::string input =
        "{"
            "\"$attributes\":{\"foo\":\"bar\"}"
            ","
            "\"$value\":[1]"
        "}";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, MapWithAttributes)
{
    StrictMock<TMockYsonConsumer> Mock;
    InSequence dummy;

    EXPECT_CALL(Mock, OnBeginAttributes());
        EXPECT_CALL(Mock, OnKeyedItem("foo"));
        EXPECT_CALL(Mock, OnStringScalar("bar"));
    EXPECT_CALL(Mock, OnEndAttributes());

    EXPECT_CALL(Mock, OnBeginMap());
        EXPECT_CALL(Mock, OnKeyedItem("spam"));
        EXPECT_CALL(Mock, OnStringScalar("bad"));
    EXPECT_CALL(Mock, OnEndMap());

    std::string input =
        "{"
            "\"$attributes\":{\"foo\":\"bar\"}"
            ","
            "\"$value\":{\"spam\":\"bad\"}"
        "}";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, Int64WithAttributes)
{
    StrictMock<TMockYsonConsumer> Mock;
    InSequence dummy;

    EXPECT_CALL(Mock, OnBeginAttributes());
        EXPECT_CALL(Mock, OnKeyedItem("foo"));
        EXPECT_CALL(Mock, OnStringScalar("bar"));
    EXPECT_CALL(Mock, OnEndAttributes());

    EXPECT_CALL(Mock, OnInt64Scalar(42));

    std::string input =
        "{"
            "\"$attributes\":{\"foo\":\"bar\"}"
            ","
            "\"$value\":42"
        "}";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, EntityWithAttributes)
{
    StrictMock<TMockYsonConsumer> Mock;
    InSequence dummy;

    EXPECT_CALL(Mock, OnBeginAttributes());
        EXPECT_CALL(Mock, OnKeyedItem("foo"));
        EXPECT_CALL(Mock, OnStringScalar("bar"));
    EXPECT_CALL(Mock, OnEndAttributes());

    EXPECT_CALL(Mock, OnEntity());

    std::string input =
        "{"
            "\"$attributes\":{\"foo\":\"bar\"}"
            ","
            "\"$value\":null"
        "}";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, StringWithAttributes)
{
    StrictMock<TMockYsonConsumer> Mock;
    InSequence dummy;

    EXPECT_CALL(Mock, OnBeginAttributes());
        EXPECT_CALL(Mock, OnKeyedItem("foo"));
        EXPECT_CALL(Mock, OnStringScalar("bar"));
    EXPECT_CALL(Mock, OnEndAttributes());

    EXPECT_CALL(Mock, OnStringScalar("some_string"));

    std::string input =
        "{"
            "\"$attributes\":{\"foo\":\"bar\"}"
            ","
            "\"$value\":\"some_string\""
        "}";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, DoubleAttributes)
{
    StrictMock<TMockYsonConsumer> Mock;
    InSequence dummy;

    EXPECT_CALL(Mock, OnBeginAttributes());
        EXPECT_CALL(Mock, OnKeyedItem("foo"));
        EXPECT_CALL(Mock, OnBeginAttributes());
            EXPECT_CALL(Mock, OnKeyedItem("another_foo"));
            EXPECT_CALL(Mock, OnStringScalar("another_bar"));
        EXPECT_CALL(Mock, OnEndAttributes());
        EXPECT_CALL(Mock, OnStringScalar("bar"));
    EXPECT_CALL(Mock, OnEndAttributes());

    EXPECT_CALL(Mock, OnStringScalar("some_string"));

    std::string input =
        "{"
            "\"$attributes\":{\"foo\":"
                "{"
                    "\"$attributes\":{\"another_foo\":\"another_bar\"}"
                    ","
                    "\"$value\":\"bar\"}"
                "}"
            ","
            "\"$value\":\"some_string\""
        "}";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, AnnotateWithTypes)
{
    StrictMock<TMockYsonConsumer> Mock;
    InSequence dummy;

    EXPECT_CALL(Mock, OnBeginList());
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnInt64Scalar(42));
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnUint64Scalar(123));
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnDoubleScalar(::testing::DoubleEq(71.6)));
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnBooleanScalar(true));
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnBooleanScalar(false));
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnStringScalar("aaa"));

        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnInt64Scalar(42));
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnUint64Scalar(123));
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnDoubleScalar(::testing::DoubleEq(71.6)));
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnBooleanScalar(true));
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnBooleanScalar(false));

        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnInt64Scalar(89));
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnUint64Scalar(89));
        EXPECT_CALL(Mock, OnListItem());
        EXPECT_CALL(Mock, OnDoubleScalar(::testing::DoubleEq(89)));
    EXPECT_CALL(Mock, OnEndList());

    std::string input =
        "["
            "{\"$value\":\"42\",\"$type\":\"int64\"},"
            "{\"$value\":\"123\",\"$type\":\"uint64\"},"
            "{\"$value\":\"71.6\",\"$type\":\"double\"},"
            "{\"$value\":\"true\",\"$type\":\"boolean\"},"
            "{\"$value\":\"false\",\"$type\":\"boolean\"},"
            "{\"$value\":\"aaa\",\"$type\":\"string\"},"

            "{\"$value\":42,\"$type\":\"int64\"},"
            "{\"$value\":123,\"$type\":\"uint64\"},"
            "{\"$value\":71.6,\"$type\":\"double\"},"
            "{\"$value\":true,\"$type\":\"boolean\"},"
            "{\"$value\":false,\"$type\":\"boolean\"},"

            "{\"$value\":89,\"$type\":\"int64\"},"
            "{\"$value\":89,\"$type\":\"uint64\"},"
            "{\"$value\":89,\"$type\":\"double\"}"
        "]";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, SomeHackyTest)
{
    std::string input = "{\"$value\": \"yamr\", \"$attributes\": {\"lenval\": \"false\", \"has_subkey\": \"false\"}}";

    StrictMock<TMockYsonConsumer> Mock;
    InSequence dummy;

    EXPECT_CALL(Mock, OnBeginAttributes());
        EXPECT_CALL(Mock, OnKeyedItem("lenval"));
        EXPECT_CALL(Mock, OnStringScalar("false"));
        EXPECT_CALL(Mock, OnKeyedItem("has_subkey"));
        EXPECT_CALL(Mock, OnStringScalar("false"));
    EXPECT_CALL(Mock, OnEndAttributes());

    EXPECT_CALL(Mock, OnStringScalar("yamr"));

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, EmptyListFragment)
{
    StrictMock<TMockYsonConsumer> Mock;
    InSequence dummy;

    std::string empty;
    TMemoryInput stream(empty);
    ParseJson(&stream, &Mock, nullptr, EYsonType::ListFragment);
}

TEST(TJsonParserTest, ListFragment)
{
    StrictMock<TMockYsonConsumer> Mock;
    InSequence dummy;

    EXPECT_CALL(Mock, OnListItem());
    EXPECT_CALL(Mock, OnBeginMap());
        EXPECT_CALL(Mock, OnKeyedItem("hello"));
        EXPECT_CALL(Mock, OnStringScalar("world"));
    EXPECT_CALL(Mock, OnEndMap());
    EXPECT_CALL(Mock, OnListItem());
    EXPECT_CALL(Mock, OnBeginMap());
        EXPECT_CALL(Mock, OnKeyedItem("foo"));
        EXPECT_CALL(Mock, OnStringScalar("bar"));
    EXPECT_CALL(Mock, OnEndMap());

    std::string input = "{\"hello\":\"world\"}\n{\"foo\":\"bar\"}\n";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock, nullptr, EYsonType::ListFragment);
}

TEST(TJsonParserTest, SpecialKeys)
{
    StrictMock<TMockYsonConsumer> Mock;
    InSequence dummy;

    EXPECT_CALL(Mock, OnListItem());
    EXPECT_CALL(Mock, OnBeginMap());
        EXPECT_CALL(Mock, OnKeyedItem("$$value"));
        EXPECT_CALL(Mock, OnStringScalar("10"));
        EXPECT_CALL(Mock, OnKeyedItem("$attributes"));
        EXPECT_CALL(Mock, OnStringScalar("20"));
    EXPECT_CALL(Mock, OnEndMap());

    std::string input = "{\"$$$value\":\"10\",\"$$attributes\":\"20\"}\n";

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock, nullptr, EYsonType::ListFragment);
}

TEST(TJsonParserTest, AttributesWithoutValue)
{
    StrictMock<TMockYsonConsumer> Mock;

    std::string input = "{\"$attributes\":\"20\"}";

    TMemoryInput stream(input);
    EXPECT_ANY_THROW(
        ParseJson(&stream, &Mock));
}

TEST(TJsonParserTest, Trash)
{
    StrictMock<TMockYsonConsumer> Mock;

    std::string input = "fdslfsdhfkajsdhf";

    TMemoryInput stream(input);
    EXPECT_ANY_THROW(
        ParseJson(&stream, &Mock));
}

TEST(TJsonParserTest, TrailingTrash)
{
    StrictMock<TMockYsonConsumer> Mock;
    EXPECT_CALL(Mock, OnBeginMap());
    EXPECT_CALL(Mock, OnKeyedItem("a"));
    EXPECT_CALL(Mock, OnStringScalar("b"));
    EXPECT_CALL(Mock, OnEndMap());

    std::string input = "{\"a\":\"b\"} fdslfsdhfkajsdhf";

    TMemoryInput stream(input);
    EXPECT_ANY_THROW(
        ParseJson(&stream, &Mock));
}

TEST(TJsonParserTest, MultipleValues)
{
    StrictMock<TMockYsonConsumer> Mock;
    EXPECT_CALL(Mock, OnBeginMap());
    EXPECT_CALL(Mock, OnKeyedItem("a"));
    EXPECT_CALL(Mock, OnStringScalar("b"));
    EXPECT_CALL(Mock, OnEndMap());

    std::string input = "{\"a\":\"b\"}{\"a\":\"b\"}";

    TMemoryInput stream(input);
    EXPECT_ANY_THROW(
        ParseJson(&stream, &Mock));
}

TEST(TJsonParserTest, ReservedKeyName)
{
    StrictMock<TMockYsonConsumer> Mock;

    EXPECT_CALL(Mock, OnBeginMap());

    std::string input = "{\"$other\":\"20\"}";

    TMemoryInput stream(input);
    EXPECT_ANY_THROW(
        ParseJson(&stream, &Mock));
}

TEST(TJsonParserTest, MemoryLimit1)
{
    StrictMock<TMockYsonConsumer> Mock;

    auto config = New<TJsonFormatConfig>();
    config->MemoryLimit = 10;

    std::string input = "{\"my_string\":\"" + std::string(100000, 'X') + "\"}";

    TMemoryInput stream(input);
    EXPECT_ANY_THROW(
        ParseJson(&stream, &Mock, config));
}

TEST(TJsonParserTest, MemoryLimit2)
{
    StrictMock<TMockYsonConsumer> Mock;

    EXPECT_CALL(Mock, OnBeginMap());
        EXPECT_CALL(Mock, OnKeyedItem("my_string"));
        std::string expectedString(100000, 'X');
        EXPECT_CALL(Mock, OnStringScalar(TStringBuf(expectedString)));
    EXPECT_CALL(Mock, OnEndMap());

    std::string input = "{\"my_string\":\"" + std::string(100000, 'X') + "\"}";

    auto config = New<TJsonFormatConfig>();
    config->MemoryLimit = 500000;

    TMemoryInput stream(input);
    ParseJson(&stream, &Mock);
}

TEST(TJsonParserTest, MemoryLimit3)
{
    StrictMock<TMockYsonConsumer> Mock;

    auto config = New<TJsonFormatConfig>();
    config->MemoryLimit = 1000;

    int keyCount = 100;
    TStringStream stream;
    stream << "{";
    for (int i = 0; i < keyCount; ++i) {
        stream << "\"key" << ToString(i) << "\": \"value\"";
        if (i + 1 < keyCount) {
            stream << ",";
        }
    }
    stream << "}";

    EXPECT_ANY_THROW(
        ParseJson(&stream, &Mock, config));
}

TEST(TJsonParserTest, MemoryLimit4)
{
    NiceMock<TMockYsonConsumer> Mock;

    auto config = New<TJsonFormatConfig>();
    config->MemoryLimit = 200000;
    config->BufferSize = 512;

    int rowCount = 1000;
    int keyCount = 100;

    TStringStream stream;
    for (int j = 0; j < rowCount; ++j) {
        stream << "{";
        for (int i = 0; i < keyCount; ++i) {
            stream << "\"key" << ToString(i) << "\": \"value\"";
            if (i + 1 < keyCount) {
                stream << ",";
            }
        }
        stream << "}\n";
    }

    // Not throw, because of total memory occupied by all rows is greater than MemoryLimit,
    // but memory occuied by individual row is much lower than MemoryLimit.
    ParseJson(&stream, &Mock, config, EYsonType::ListFragment);
}

////////////////////////////////////////////////////////////////////////////////

std::string MakeDeepMapJson(int depth)
{
    std::string result;
    for (int i = 0; i < depth; ++i) {
        result += "{\"k\":";
    }
    result += "0";
    for (int i = 0; i < depth; ++i) {
        result += "}";
    }
    return result;
}

std::string MakeDeepListJson(int depth)
{
    std::string result;
    for (int i = 0; i < depth; ++i) {
        result += "[";
    }
    result += "0";
    for (int i = 0; i < depth; ++i) {
        result += "]";
    }
    return result;
}

TEST(TJsonParserTest, ParseDeepMapNoExcept)
{
    TStringStream yson;
    NYT::NYson::TBufferedYsonWriter writer(&yson);
    auto config = NYT::New<TJsonFormatConfig>();
    config->NestingLevelLimit = 20;
    TJsonParser parser(&writer, config, EYsonType::Node);
    EXPECT_NO_THROW(parser.Read(MakeDeepMapJson(config->NestingLevelLimit)));
    writer.Flush();
}

TEST(TJsonParserTest, ParseDeepMapExcept)
{
    TStringStream yson;
    NYT::NYson::TBufferedYsonWriter writer(&yson);
    auto config = NYT::New<TJsonFormatConfig>();
    config->NestingLevelLimit = 20;
    TJsonParser parser(&writer, config, EYsonType::Node);
    EXPECT_THROW(parser.Read(MakeDeepMapJson(config->NestingLevelLimit + 1)), NYT::TErrorException);
    writer.Flush();
}

TEST(TJsonParserTest, ParseDeepListNoExcept)
{
    TStringStream yson;
    NYT::NYson::TBufferedYsonWriter writer(&yson);
    auto config = NYT::New<TJsonFormatConfig>();
    config->NestingLevelLimit = 20;
    TJsonParser parser(&writer, config, EYsonType::Node);
    EXPECT_NO_THROW(parser.Read(MakeDeepListJson(config->NestingLevelLimit)));
    writer.Flush();
}

TEST(TJsonParserTest, ParseDeepListExcept)
{
    TStringStream yson;
    NYT::NYson::TBufferedYsonWriter writer(&yson);
    auto config = NYT::New<TJsonFormatConfig>();
    config->NestingLevelLimit = 20;
    TJsonParser parser(&writer, config, EYsonType::Node);
    EXPECT_THROW(parser.Read(MakeDeepListJson(config->NestingLevelLimit + 1)), NYT::TErrorException);
    writer.Flush();
}

std::string MakeDeepAttributesJson(int depth)
{
    std::string result;
    for (int i = 0; i < depth; ++i) {
        result += "{\"$attributes\":{\"a\":";
    }
    result += "0";
    for (int i = 0; i < depth; ++i) {
        result += "},\"$value\":0}";
    }
    return result;
}

TEST(TJsonParserTest, ParseDeepAttributesNoExcept)
{
    TStringStream yson;
    NYT::NYson::TBufferedYsonWriter writer(&yson);
    auto config = NYT::New<TJsonFormatConfig>();
    config->NestingLevelLimit = 20;
    TJsonParser parser(&writer, config, EYsonType::Node);
    EXPECT_NO_THROW(parser.Read(MakeDeepAttributesJson(config->NestingLevelLimit)));
    writer.Flush();
}

TEST(TJsonParserTest, ParseDeepAttributesExcept)
{
    TStringStream yson;
    NYT::NYson::TBufferedYsonWriter writer(&yson);
    auto config = NYT::New<TJsonFormatConfig>();
    config->NestingLevelLimit = 20;
    TJsonParser parser(&writer, config, EYsonType::Node);
    EXPECT_THROW(parser.Read(MakeDeepAttributesJson(config->NestingLevelLimit + 1)), NYT::TErrorException);
    writer.Flush();
}

// Each level of a deep JSON document is enclosed in a (prefix, suffix) wrapper.
struct TDeepJsonShape
{
    std::string Name;
    // Alternates between the two wrappers if the second one is set.
    std::pair<std::string, std::string> Wrapper;
    std::optional<std::pair<std::string, std::string>> AlternateWrapper;
};

const std::vector<TDeepJsonShape>& GetDeepJsonShapes()
{
    static const std::vector<TDeepJsonShape> shapes = {
        {"map", {R"({"a":)", "}"}, {}},
        {"list", {"[", "]"}, {}},
        {"mixed", {R"({"a":)", "}"}, std::pair<std::string, std::string>{"[", "]"}},
        // Two raw levels per logical one.
        {"attributes", {R"({"$attributes":{"a":)", R"(},"$value":0})"}, {}},
        {"value", {R"({"$attributes":{"a":0},"$value":)", "}"}, {}},
    };
    return shapes;
}

std::pair<std::string, std::string> MakeDeepJsonParts(const TDeepJsonShape& shape, int depth)
{
    auto getWrapper = [&] (int level) -> const std::pair<std::string, std::string>& {
        return (shape.AlternateWrapper && level % 2 == 1) ? *shape.AlternateWrapper : shape.Wrapper;
    };
    std::string prefix;
    for (int i = 0; i < depth; ++i) {
        prefix += getWrapper(i).first;
    }
    std::string suffix;
    for (int i = depth - 1; i >= 0; --i) {
        suffix += getWrapper(i).second;
    }
    return {std::move(prefix), std::move(suffix)};
}

std::string MakeDeepJson(const TDeepJsonShape& shape, int depth, const std::string& leaf = "0")
{
    auto [prefix, suffix] = MakeDeepJsonParts(shape, depth);
    return prefix + leaf + suffix;
}

// Like the YSON parser, the JSON one relies on the nesting level limit to fit
// into a small fiber stack in release builds only.
#if !defined(NDEBUG) || defined(_asan_enabled_) || defined(_msan_enabled_)
#define SKIP_IF_DEEP_RECURSION_DOES_NOT_FIT_INTO_STACK() \
    GTEST_SKIP() << "Deep recursion does not fit into a small fiber stack in debug and sanitizer builds"
#else
#define SKIP_IF_DEEP_RECURSION_DOES_NOT_FIT_INTO_STACK()
#endif

TError ParseJsonInFiber(const std::string& json, EYsonType ysonType = EYsonType::Node)
{
    auto queue = New<NConcurrency::TActionQueue>("Json");
    return BIND([&] {
        TStringStream yson;
        TBufferedBinaryYsonWriter writer(&yson, ysonType);
        TJsonParser parser(&writer, New<TJsonFormatConfig>(), ysonType);
        parser.Read(json);
        parser.Finish();
        writer.Flush();
    })
        .AsyncVia(queue->GetInvoker())
        .Run()
        .BlockingGet();
}

// YT-30507: JSON within the default nesting level limit must not overflow
// the default (small) fiber stack.
TEST(TJsonParserTest, ParseDeepJsonInFiber)
{
    SKIP_IF_DEEP_RECURSION_DOES_NOT_FIT_INTO_STACK();

    auto limit = New<TJsonFormatConfig>()->NestingLevelLimit;
    for (const auto& shape : GetDeepJsonShapes()) {
        for (int depth : {limit - 1, limit}) {
            SCOPED_TRACE(Format("Shape: %v, depth: %v", shape.Name, depth));
            auto error = ParseJsonInFiber(MakeDeepJson(shape, depth));
            EXPECT_TRUE(error.IsOK()) << ToString(error);
        }
        SCOPED_TRACE(Format("Shape: %v, typed leaf", shape.Name));
        auto error = ParseJsonInFiber(MakeDeepJson(shape, limit - 1, R"({"$type":"int64","$value":"1"})"));
        EXPECT_TRUE(error.IsOK()) << ToString(error);
    }
}

TEST(TJsonParserTest, ParseDeepJsonRowsInFiber)
{
    SKIP_IF_DEEP_RECURSION_DOES_NOT_FIT_INTO_STACK();

    auto limit = New<TJsonFormatConfig>()->NestingLevelLimit;
    for (const auto& shape : GetDeepJsonShapes()) {
        SCOPED_TRACE(Format("Shape: %v", shape.Name));
        auto row = MakeDeepJson(shape, limit);
        auto error = ParseJsonInFiber(row + "\n" + row + "\n" + row, EYsonType::ListFragment);
        EXPECT_TRUE(error.IsOK()) << ToString(error);
    }
}

// YT-30507: JSON beyond the nesting level limit must be rejected
// without overflowing the stack.
TEST(TJsonParserTest, ParseTooDeepJsonInFiber)
{
    SKIP_IF_DEEP_RECURSION_DOES_NOT_FIT_INTO_STACK();

    auto limit = New<TJsonFormatConfig>()->NestingLevelLimit;
    for (const auto& shape : GetDeepJsonShapes()) {
        for (int depth : {limit + 1, limit + 2, 2 * limit, 2 * limit + 1, 2 * limit + 2, 2 * limit + 3, 4 * limit, 100'000}) {
            SCOPED_TRACE(Format("Shape: %v, depth: %v", shape.Name, depth));
            auto error = ParseJsonInFiber(MakeDeepJson(shape, depth));
            EXPECT_FALSE(error.IsOK());
            EXPECT_NE(ToString(error).find("JSON nesting level limit exceeded"), std::string::npos)
                << ToString(error);
        }
    }
}

// YT-30507: a deep partially built tree must be destroyed without overflowing the stack.
TEST(TJsonParserTest, ParseDeepJsonWithSyntaxErrorInFiber)
{
    auto limit = New<TJsonFormatConfig>()->NestingLevelLimit;
    for (const auto& shape : GetDeepJsonShapes()) {
        for (int depth : {limit, 2 * limit, 2 * limit + 1, 2 * limit + 2, 100'000}) {
            SCOPED_TRACE(Format("Shape: %v, depth: %v", shape.Name, depth));
            auto error = ParseJsonInFiber(MakeDeepJsonParts(shape, depth).first + "0,}");
            EXPECT_FALSE(error.IsOK());
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NJson
