#include "serialize_ut.h"

#include <yt/yt/core/test_framework/framework.h>
#include <yt/yt/core/test_framework/yson_consumer_mock.h>

#include <yt/yt/core/misc/fenwick_tree.h>
#include <yt/yt/core/misc/indexed_vector.h>
#include <yt/yt/core/misc/maybe_inf.h>
#include <yt/yt/core/misc/serialize.h>

#include <yt/yt/core/yson/pull_parser_deserialize.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/precise_time.h>
#include <yt/yt/core/ytree/serialize.h>
#include <yt/yt/core/ytree/size.h>
#include <yt/yt/core/ytree/ypath_client.h>

#include <yt/yt/core/ytree/unittests/proto/test.pb.h>

#include <library/cpp/yt/misc/arcadia_enum.h>

#include <array>
#include <limits>
#include <memory>
#include <variant>

namespace NYT::NYTree {

////////////////////////////////////////////////////////////////////////////////

struct TCustomOrderedMapKey
{
    int Value = 0;
};

template <>
struct TAssociativeContainerKeyTraits<TCustomOrderedMapKey>
    : public TDefaultAssociativeContainerKeyTraits<TCustomOrderedMapKey>
{
    static std::string Serialize(const TCustomOrderedMapKey& key);
    static bool Compare(const TCustomOrderedMapKey& lhs, const TCustomOrderedMapKey& rhs);
};

std::string TAssociativeContainerKeyTraits<TCustomOrderedMapKey>::Serialize(const TCustomOrderedMapKey& key)
{
    return ToString(key.Value);
}

bool TAssociativeContainerKeyTraits<TCustomOrderedMapKey>::Compare(
    const TCustomOrderedMapKey& lhs,
    const TCustomOrderedMapKey& rhs)
{
    return lhs.Value > rhs.Value;
}

////////////////////////////////////////////////////////////////////////////////

namespace NProto {

////////////////////////////////////////////////////////////////////////////////

bool operator==(const TTestMessage& l, const TTestMessage& r)
{
    return l.int32_field() == r.int32_field() && l.string_field() == r.string_field();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NProto

YT_DEFINE_ARCADIA_ENUM_TRAITS(ESerializableArcadiaEnum)

namespace {

using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(ETestEnum,
    ((One)      (1) )
    ((FortyTwo) (42))
);

DEFINE_BIT_ENUM(ETestBitEnum,
    ((Red)    (0x0001))
    ((Yellow) (0x0002))
    ((Green)  (0x0004))
);

enum class EVanillaTestEnum
{
    First,
    Second,
};

template <typename T>
T PullParserConvert(TYsonStringBuf s)
{
    TMemoryInput input(s.AsStringBuf());
    TYsonPullParser parser(&input, s.GetType());
    TYsonPullParserCursor cursor(&parser);
    T result;
    Deserialize(result, &cursor);
    EXPECT_EQ(cursor->GetType(), EYsonItemType::EndOfStream);
    return result;
}

template <typename TOriginal, typename TResult = TOriginal>
void TestSerializationDeserializationPullParser(const TOriginal& original, EYsonType ysonType = EYsonType::Node)
{
    auto yson = ConvertToYsonString(original);
    if (ysonType != EYsonType::Node) {
        auto buf = yson.AsStringBuf();
        yson = TYsonString(buf.SubString(1, buf.size() - 2), ysonType);
    }
    auto deserialized = PullParserConvert<TResult>(yson);
    EXPECT_EQ(original, deserialized);
    auto node = ConvertTo<INodePtr>(original);
    node->MutableAttributes()->Set("some_attribute", 14);
    auto ysonWithAttribute = ConvertToYsonString(node);
    auto deserializedWithAttribute = PullParserConvert<TResult>(ysonWithAttribute);
    EXPECT_EQ(original, deserializedWithAttribute);
}

template <typename TOriginal, typename TResult = TOriginal>
void TestSerializationDeserializationNode(const TOriginal& original)
{
    auto node = ConvertToNode(original);
    auto deserialized = ConvertTo<TResult>(node);
    EXPECT_EQ(original, deserialized);
}

template <typename TOriginal, typename TResult = TOriginal>
void TestSerializationDeserialization(const TOriginal& original, EYsonType ysonType = EYsonType::Node)
{
    TestSerializationDeserializationPullParser<TOriginal, TResult>(original, ysonType);
    TestSerializationDeserializationNode<TOriginal, TResult>(original);
}

template <typename TResult, typename TSource>
void TestDeserialization(const TResult& expected, const TSource& source)
{
    auto yson = ConvertToYsonString(source);
    auto node = ConvertTo<INodePtr>(yson);
    EXPECT_EQ(expected, PullParserConvert<TResult>(yson));
    EXPECT_EQ(expected, ConvertTo<TResult>(node));
}

std::string RemoveSpaces(const std::string& str)
{
    std::string res = str;
    while (true) {
        size_t pos = res.find(" ");
        if (pos == std::string::npos) {
            break;
        }
        res.replace(pos, 1, "");
    }
    return res;
}

TEST(TYTreeSerializationTest, ConvertToBinaryYsonString)
{
    const std::array inputs = {
        TYsonStringBuf("{key=[1;2]}"),
        TYsonStringBuf("key=1;other=2;", EYsonType::MapFragment),
        TYsonStringBuf("1;2;", EYsonType::ListFragment),
    };
    for (auto yson : inputs) {
        EXPECT_EQ(ConvertToYsonString(yson), ConvertToYsonString(yson, EYsonFormat::Binary));
    }
    EXPECT_THROW(ConvertToYsonString(TYsonStringBuf("{key=}")), std::exception);
}

TEST(TYTreeSerializationTest, All)
{
    TYsonString canonicalYson(TStringBuf(
        "<\"acl\"={\"execute\"=[\"*\";];};>"
        "{\"mode\"=755;\"path\"=\"/home/sandello\";}"));
    auto root = ConvertToNode(canonicalYson);
    auto deserializedYson = ConvertToYsonString(root, NYson::EYsonFormat::Text);
    EXPECT_EQ(RemoveSpaces(canonicalYson.ToString()), deserializedYson.ToString());
}

TEST(TCustomTypeSerializationTest, TInstant)
{
    {
        TInstant value = TInstant::MilliSeconds(100500);
        TestSerializationDeserialization(value);
        TestDeserialization<TInstant, double>(value, 100500.);
        TestDeserialization<TInstant, i64>(value, 100500);
        TestDeserialization<TInstant, ui64>(value, 100500U);
        TestDeserialization<TInstant, std::string>(value, "1970-01-01T00:01:40.500000");
    }
    {
        TDuration value = TDuration::MilliSeconds(100500);
        TestSerializationDeserialization(value);
        TestDeserialization<TDuration, double>(value, 100500.);
        TestDeserialization<TDuration, i64>(value, 100500);
        TestDeserialization<TDuration, ui64>(value, 100500U);
        TestDeserialization<TDuration, std::string>(value, "100.5s");

        TestDeserialization<TDuration, double>(TDuration::MicroSeconds(500), 0.5);
    }
    {
        constexpr auto testException = [](auto source) {
            auto yson = ConvertToYsonString(source, NYson::EYsonFormat::Text);
            EXPECT_THROW(PullParserConvert<TDuration>(yson), std::exception) << "Yson: " << yson.ToString();
            EXPECT_THROW(ConvertTo<TDuration>(ConvertTo<INodePtr>(yson)), std::exception) << "Yson: " << yson.ToString();
        };

        testException(-1.0);
        testException(NAN);

        testException(-1LL);

        testException("-10s");
    }
}

namespace NAdlSerialization {

struct TValue
{
    int Value = 0;
};

void Serialize(const TValue& value, IYsonConsumer* consumer)
{
    consumer->OnStringScalar(Format("custom-%v", value.Value));
}

} // namespace NAdlSerialization

TEST(TSerializationTest, SmartPointers)
{
    using NAdlSerialization::TValue;

    auto owned = std::make_unique<TValue>(TValue{.Value = 7});
    EXPECT_EQ(ConvertTo<std::string>(ConvertToYsonString(owned)), "custom-7");
    owned.reset();
    EXPECT_EQ(ConvertToNode(ConvertToYsonString(owned))->GetType(), ENodeType::Entity);

    auto shared = std::make_shared<TValue>(TValue{.Value = 8});
    EXPECT_EQ(ConvertTo<std::string>(ConvertToYsonString(shared)), "custom-8");
    shared.reset();
    EXPECT_EQ(ConvertToNode(ConvertToYsonString(shared))->GetType(), ENodeType::Entity);
}

TEST(TSerializationTest, Variant)
{
    using NAdlSerialization::TValue;

    std::variant<int, std::string, TValue> value = 42;
    EXPECT_EQ(ConvertTo<int>(ConvertToYsonString(value)), 42);
    value = std::string("text");
    EXPECT_EQ(ConvertTo<std::string>(ConvertToYsonString(value)), "text");
    value = TValue{.Value = 9};
    EXPECT_EQ(ConvertTo<std::string>(ConvertToYsonString(value)), "custom-9");
}

TEST(TSerializationTest, NestedSmartPointersAndVariants)
{
    using NAdlSerialization::TValue;
    using TItem = std::variant<std::unique_ptr<TValue>, std::shared_ptr<TValue>, std::optional<TValue>>;

    std::vector<TItem> values;
    values.push_back(std::make_unique<TValue>(TValue{.Value = 1}));
    values.push_back(std::make_shared<TValue>(TValue{.Value = 2}));
    values.push_back(std::optional<TValue>(TValue{.Value = 3}));
    values.push_back(std::optional<TValue>());

    auto expected = ConvertToNode(TYsonStringBuf(R"(["custom-1";"custom-2";"custom-3";#])"));
    EXPECT_TRUE(AreNodesEqual(ConvertToNode(ConvertToYsonString(values)), expected));
}

TEST(TSerializationTest, IndexedVector)
{
    TIndexedVector<int> values;
    EXPECT_TRUE(ConvertTo<std::vector<int>>(ConvertToYsonString(values)).empty());

    const std::vector<int> expected{3, 1, 2};
    for (const auto& item : expected) {
        values.PushBack(item);
    }
    EXPECT_EQ(ConvertTo<std::vector<int>>(ConvertToYsonString(values)), expected);
}

TEST(TSerializationTest, FenwickTree)
{
    TFenwickTree<int> tree;
    EXPECT_TRUE(ConvertTo<std::vector<int>>(ConvertToYsonString(tree)).empty());

    tree.PushBack(3);
    tree.PushBack(1);
    tree.PushBack(2);
    const std::vector<int> expected{3, 4, 6};
    EXPECT_EQ(ConvertTo<std::vector<int>>(ConvertToYsonString(tree)), expected);

    tree.Increment(/*index*/ 1, /*delta*/ 5);
    const std::vector<int> updated{3, 9, 11};
    EXPECT_EQ(ConvertTo<std::vector<int>>(ConvertToYsonString(tree)), updated);
}

TEST(TSerializationTest, MaybeInf)
{
    using TLimit = TMaybeInf<ui64>;

    EXPECT_EQ(ConvertTo<std::string>(ConvertToYsonString(TLimit(0))), "0");
    EXPECT_EQ(ConvertTo<std::string>(ConvertToYsonString(TLimit(7))), "7");
    EXPECT_EQ(
        ConvertTo<std::string>(ConvertToYsonString(TLimit(std::numeric_limits<ui64>::max() - 1))),
        "18446744073709551614");
    EXPECT_EQ(ConvertTo<std::string>(ConvertToYsonString(TLimit::Infinity())), "inf");
}

TEST(TCustomTypeSerializationTest, Optional)
{
    {
        std::optional<int> value(10);
        auto yson = ConvertToYsonString(value);
        EXPECT_EQ(10, ConvertTo<std::optional<int>>(yson));
        TestSerializationDeserialization(value);
    }
    {
        std::optional<int> value;
        auto yson = ConvertToYsonString(value);
        EXPECT_EQ(std::string("#"), yson.ToString());
        EXPECT_EQ(value, ConvertTo<std::optional<int>>(yson));
        TestSerializationDeserialization(value);
    }
}

TEST(TSerializationTest, Simple)
{
    {
        signed char value = -127;
        TestSerializationDeserialization(value);
    }
    {
        unsigned char value = 255;
        TestSerializationDeserialization(value);
    }
    {
        short value = -30'000;
        TestSerializationDeserialization(value);
    }
    {
        unsigned short value = 65'535;
        TestSerializationDeserialization(value);
    }
    {
        int value = -2'000'000;
        TestSerializationDeserialization(value);
    }
    {
        unsigned value = 4'000'000;
        TestSerializationDeserialization(value);
    }
    {
        long value = -1'999'999;
        TestSerializationDeserialization(value);
    }
    {
        unsigned long value = 3'999'999;
        TestSerializationDeserialization(value);
    }
    {
        long long value = -8'000'000'000'000LL;
        TestSerializationDeserialization(value);
        TestDeserialization<long long int, unsigned long long int>(
            1000000,
            1000000U);
    }
    {
        unsigned long long value = 16'000'000'000'000uLL;
        TestSerializationDeserialization(value);
    }

    {
        double value = 2.7182818284590452353602874713527e12;
        TestSerializationDeserialization(value);
        TestDeserialization<double, i64>(1.0, 1);
        TestDeserialization<double, ui64>(1.0, 1U);
    }

    {
        std::string value = "abacaba";
        TestSerializationDeserialization(value);
    }

    {
        bool value = true;
        TestSerializationDeserialization(value);
        value = false;
        TestSerializationDeserialization(value);

        TestDeserialization(true, std::string("true"));
        TestDeserialization(false, std::string("false"));

        TestDeserialization(false, i64(0));
        TestDeserialization(true, i64(1));
        TestDeserialization(false, ui64(0));
        TestDeserialization(true, ui64(1));

        EXPECT_THROW(ConvertTo<bool>(ConvertTo<INodePtr>(i64(-1))), std::exception);
        EXPECT_THROW(ConvertTo<bool>(ConvertTo<INodePtr>(ui64(12))), std::exception);
        EXPECT_THROW(PullParserConvert<bool>(ConvertToYsonString(i64(-1))), std::exception);
        EXPECT_THROW(PullParserConvert<bool>(ConvertToYsonString(ui64(12U))), std::exception);
    }

    {
        char value = 'a';
        TestSerializationDeserialization(value);
        value = 'Z';
        TestSerializationDeserialization(value);
    }
}

TEST(TSerializationTest, PackRefs)
{
    std::vector<TSharedRef> refs;
    refs.push_back(TSharedRef::FromString(std::string("abc")));
    refs.push_back(TSharedRef::FromString(std::string("12")));

    auto packed = PackRefs(refs);
    auto unpacked = UnpackRefs(packed);

    EXPECT_EQ(2u, unpacked.size());
    EXPECT_EQ("abc", ToString(unpacked[0]));
    EXPECT_EQ("12", ToString(unpacked[1]));
}

TEST(TSerializationTest, Map)
{
    std::map<std::string, size_t> original{{"First", 12U}, {"Second", 7883U}, {"Third", 7U}};
    TestSerializationDeserialization(original);
    TestSerializationDeserialization(original, EYsonType::MapFragment);
}

TEST(TSerializationTest, MapWithCustomKeyOrdering)
{
    auto compare = [] (const TCustomOrderedMapKey& lhs, const TCustomOrderedMapKey& rhs) {
        return lhs.Value < rhs.Value;
    };
    std::map<TCustomOrderedMapKey, int, decltype(compare)> items(compare);
    items.emplace(TCustomOrderedMapKey{1}, 10);
    items.emplace(TCustomOrderedMapKey{2}, 20);

    testing::StrictMock<TMockYsonConsumer> consumer;
    testing::InSequence sequence;
    EXPECT_CALL(consumer, OnBeginMap());
    EXPECT_CALL(consumer, OnKeyedItem("2"));
    EXPECT_CALL(consumer, OnInt64Scalar(20));
    EXPECT_CALL(consumer, OnKeyedItem("1"));
    EXPECT_CALL(consumer, OnInt64Scalar(10));
    EXPECT_CALL(consumer, OnEndMap());

    Serialize(items, &consumer);
}

TEST(TSerializationTest, MapWithDefaultKeyOrdering)
{
    std::map<int, int, std::greater<int>> items{{10, 100}, {2, 20}};

    testing::StrictMock<TMockYsonConsumer> consumer;
    testing::InSequence sequence;
    EXPECT_CALL(consumer, OnBeginMap());
    EXPECT_CALL(consumer, OnKeyedItem("2"));
    EXPECT_CALL(consumer, OnInt64Scalar(20));
    EXPECT_CALL(consumer, OnKeyedItem("10"));
    EXPECT_CALL(consumer, OnInt64Scalar(100));
    EXPECT_CALL(consumer, OnEndMap());

    Serialize(items, &consumer);
}

TEST(TSerializationTest, CompactMap)
{
    TCompactFlatMap<std::string, size_t, 4> original{{"First", 12U}, {"Second", 7883U}, {"Third", 7U}};
    TestSerializationDeserialization(original);
}

TEST(TSerializationTest, Set)
{
    std::set<std::string> original{"First", "Second", "Third"};
    TestSerializationDeserialization(original);
    TestSerializationDeserialization(original, EYsonType::ListFragment);
}

TEST(TSerializationTest, CompactFlatSet)
{
    TCompactFlatSet<std::string, 4> original{"First", "Second", "Third"};
    TestSerializationDeserialization(original);
    TestSerializationDeserialization(original, EYsonType::ListFragment);
}

TEST(TSerializationTest, CompactSet)
{
    TCompactSet<std::string, 4> original{"First", "Second", "Third"};
    TestSerializationDeserialization(original);
    TestSerializationDeserialization(original, EYsonType::ListFragment);
}

TEST(TSerializationTest, MultiSet)
{
    std::multiset<std::string> original{"First", "Second", "Third", "Second", "Third", "Third"};
    TestSerializationDeserialization(original);
    TestSerializationDeserialization(original, EYsonType::ListFragment);
}

TEST(TSerializationTest, MultiMap)
{
    std::multimap<std::string, size_t> original{{"First", 12U}, {"Second", 7883U}, {"Third", 7U}};
    TestSerializationDeserialization(original);
    TestSerializationDeserialization(original, EYsonType::MapFragment);
}

TEST(TSerializationTest, MultiMapErrorDuplicateKey)
{
    std::multimap<std::string, size_t> original{{"First", 12U}, {"Second", 7883U}, {"First", 2U}, {"Second", 3U}};
    auto yson = ConvertToYsonString(original);
    EXPECT_THROW(ConvertTo<std::decay<decltype(original)>::type>(yson), std::exception);
}

TEST(TSerializationTest, UnorderedMap)
{
    std::unordered_map<std::string, size_t> original{{"First", 12U}, {"Second", 7883U}, {"Third", 7U}};
    TestSerializationDeserialization(original);
    TestSerializationDeserialization(original, EYsonType::MapFragment);
}

TEST(TSerializationTest, UnorderedSet)
{
    const std::unordered_set<std::string> original{"First", "Second", "Third"};
    TestSerializationDeserialization(original);
    TestSerializationDeserialization(original, EYsonType::ListFragment);
}

TEST(TSerializationTest, UnorderedMultiSet)
{
    const std::unordered_multiset<std::string> original{"First", "Second", "Third", "Second", "Third", "Third"};
    TestSerializationDeserialization(original);
    TestSerializationDeserialization(original, EYsonType::ListFragment);
}

TEST(TSerializationTest, UnorderedMultiMap)
{
    const std::unordered_multimap<std::string, size_t> original{{"First", 12U}, {"Second", 7883U}, {"Third", 7U}};
    TestSerializationDeserialization(original);
    TestSerializationDeserialization(original, EYsonType::MapFragment);
}

TEST(TSerializationTest, UnorderedMultiMapErrorDuplicateKey)
{
    const std::unordered_multimap<std::string, size_t> original{{"Second", 7883U}, {"Third", 7U}, {"Second", 7U}};
    auto yson = ConvertToYsonString(original);
    EXPECT_THROW(ConvertTo<std::decay<decltype(original)>::type>(yson), std::exception);
}

TEST(TSerializationTest, Vector)
{
    const std::vector<std::string> original{"First", "Second", "Third"};
    TestSerializationDeserialization(original);
    TestSerializationDeserialization(original, EYsonType::ListFragment);
}

TEST(TSerializationTest, Deque)
{
    const std::deque<std::string> original{"First", "Second", "Third"};
    TestSerializationDeserialization(original);
    TestSerializationDeserialization(original, EYsonType::ListFragment);
}

TEST(TSerializationTest, Pair)
{
    auto original = std::pair<size_t, std::string>(1U, "Second");
    TestSerializationDeserialization(original);
}

TEST(TSerializationTest, Atomic)
{
    std::atomic<size_t> original(42U);
    TestSerializationDeserialization<std::atomic<size_t>, size_t>(original);
}

TEST(TSerializationTest, Array)
{
    std::array<std::string, 4> original{{"One", "Two", "3", "4"}};
    TestSerializationDeserialization(original);
    TestSerializationDeserialization(original, EYsonType::ListFragment);
}

TEST(TSerializationTest, Tuple)
{
    auto original = std::tuple<int, std::string, size_t>(43, "std::string", 343U);
    TestSerializationDeserialization(original);
    TestSerializationDeserialization(original, EYsonType::ListFragment);
}

TEST(TSerializationTest, VectorOfTuple)
{
    std::vector<std::tuple<int, std::string, size_t>> original{
        std::tuple<int, std::string, size_t>(43, "First", 343U),
        std::tuple<int, std::string, size_t>(0, "Second", 7U),
        std::tuple<int, std::string, size_t>(2323, "Third", 9U),
    };

    TestSerializationDeserialization(original);
    TestSerializationDeserialization(original, EYsonType::ListFragment);
}

TEST(TSerializationTest, MapOnArray)
{
    std::map<std::string, std::array<size_t, 3>> original{
        {"1", {{2112U, 4343U, 5445U}}},
        {"22", {{54654U, 93U, 5U}}},
        {"333", {{7U, 93U, 9U}}},
        {"rel", {{233U, 9763U, 0U}}},
    };
    TestSerializationDeserialization(original);
    TestSerializationDeserialization(original, EYsonType::MapFragment);
}

TEST(TSerializationTest, Enum)
{
    for (auto original : TEnumTraits<ETestEnum>::GetDomainValues()) {
        TestSerializationDeserialization(original);
    }
}

TEST(TSerializationTest, BitEnum)
{
    for (auto original : TEnumTraits<ETestBitEnum>::GetDomainValues()) {
        TestSerializationDeserialization(original);
    }
    TestSerializationDeserialization(ETestBitEnum::Green | ETestBitEnum::Red);
    TestSerializationDeserialization(ETestBitEnum::Green | ETestBitEnum::Red | ETestBitEnum::Yellow);
}

TEST(TSerializationTest, SerializableArcadiaEnum)
{
    for (auto original : GetEnumAllValues<ESerializableArcadiaEnum>()) {
        TestSerializationDeserialization(original);
    }
}

TEST(TSerializationTest, PlainEnum)
{
    TestSerializationDeserialization(EVanillaTestEnum::First);

    TestSerializationDeserialization(static_cast<EVanillaTestEnum>(42));
}

TEST(TSerializationTest, TError)
{
    TestSerializationDeserialization(TError());
    TestSerializationDeserialization(TErrorOr<ui64>(5ull));
    TestSerializationDeserialization(TError("some error"));
    TestSerializationDeserialization(TErrorOr<ui64>(TError("some error")));
}

TEST(TSerializationTest, TSize)
{
    TestSerializationDeserialization(TSize(123));
    TestSerializationDeserialization(TSize::FromString("123M"));
    TestSerializationDeserialization(TSize::FromString("123Pi"));
}

TEST(TSerializationTest, TPreciseInstant)
{
    TestSerializationDeserialization(TPreciseInstant(TInstant::Now()));
    TestSerializationDeserialization(TPreciseInstant(TInstant::Hours(10)));
    TestSerializationDeserialization(TPreciseInstant(TInstant::Seconds(10)));
    TestSerializationDeserialization(TPreciseInstant(TInstant::MilliSeconds(25)));
    TestSerializationDeserialization(TPreciseInstant(TInstant::MicroSeconds(50)));
}

TEST(TSerializationTest, TPreciseDuration)
{
    TestSerializationDeserialization(TPreciseDuration(TDuration::Hours(10)));
    TestSerializationDeserialization(TPreciseDuration(TDuration::Seconds(10)));
    TestSerializationDeserialization(TPreciseDuration(TDuration::MilliSeconds(25)));
    TestSerializationDeserialization(TPreciseDuration(TDuration::MicroSeconds(50)));
}


TEST(TYTreeSerializationTest, Protobuf)
{
    NProto::TTestMessage message;
    message.set_int32_field(1);
    message.set_string_field("test");
    TestSerializationDeserialization(message);

    auto stringYson = ConvertToYsonString(message.SerializeAsString());
    EXPECT_EQ(ConvertTo<NProto::TTestMessage>(ConvertToNode(stringYson)), message);
    EXPECT_EQ(PullParserConvert<NProto::TTestMessage>(stringYson), message);
}

TEST(TYTreeSerializationTest, ProtobufKeepUnknown)
{
    TYsonString canonicalYson(TStringBuf("{\"int32_field\"=1;\"string_field\"=\"test\";\"unknown_field\"=1;}"));
    {
        auto node = ConvertTo<NProto::TTestMessage>(canonicalYson);
        auto deserializedYson = ConvertToYsonString(node, NYson::EYsonFormat::Text);
        EXPECT_EQ(RemoveSpaces(canonicalYson.ToString()), deserializedYson.ToString());
    }
    {
        auto node = PullParserConvert<NProto::TTestMessage>(canonicalYson);
        auto deserializedYson = ConvertToYsonString(node, NYson::EYsonFormat::Text);
        EXPECT_EQ(RemoveSpaces(canonicalYson.ToString()), deserializedYson.ToString());
    }
}

using TTestMessageAsString = TProtoSerializedAsString<NProto::TTestMessage>;

TEST(TYTreeSerializationTest, ProtobufAsString)
{
    TTestMessageAsString message;
    message.set_int32_field(1);
    message.set_string_field("test");

    auto yson = ConvertToYsonString(message);
    EXPECT_EQ(yson, ConvertToYsonString(message.SerializeAsString()));

    // ConvertTo takes the pull parser for a YSON string, so pass a node to reach the other overload.
    EXPECT_EQ(ConvertTo<TTestMessageAsString>(ConvertToNode(yson)), message);
    EXPECT_EQ(PullParserConvert<TTestMessageAsString>(yson), message);

    auto mapYson = ConvertToYsonString(static_cast<const NProto::TTestMessage&>(message));
    EXPECT_EQ(ConvertTo<TTestMessageAsString>(ConvertToNode(mapYson)), message);
    EXPECT_EQ(PullParserConvert<TTestMessageAsString>(mapYson), message);
}

TEST(TYTreeSerializationTest, ProtobufAsStringFromMap)
{
    auto yson = TYsonString(TStringBuf("{int32_field=1;string_field=test;unknown_field=42;}"));
    auto nodeMessage = ConvertTo<TTestMessageAsString>(ConvertToNode(yson));
    auto cursorMessage = PullParserConvert<TTestMessageAsString>(yson);

    EXPECT_EQ(nodeMessage.int32_field(), 1);
    EXPECT_EQ(nodeMessage.string_field(), "test");
    EXPECT_EQ(cursorMessage, nodeMessage);
    EXPECT_EQ(cursorMessage.SerializeAsString(), nodeMessage.SerializeAsString());
    EXPECT_EQ(ConvertToYsonString(nodeMessage), ConvertToYsonString(nodeMessage.SerializeAsString()));
    EXPECT_TRUE(AreNodesEqual(
        ConvertToNode(static_cast<const NProto::TTestMessage&>(nodeMessage)),
        ConvertToNode(yson)));
}

TEST(TYTreeSerializationTest, ProtobufAsStringFromMapWithAttributes)
{
    auto plainYson = TYsonString(TStringBuf("{int32_field=1;string_field=test;unknown_field=42;}"));
    auto attributedYson = TYsonString(TStringBuf("<tag=1;>{int32_field=1;string_field=test;unknown_field=42;}"));
    auto nodeMessage = ConvertTo<TTestMessageAsString>(ConvertToNode(plainYson));
    auto cursorMessage = PullParserConvert<TTestMessageAsString>(attributedYson);

    EXPECT_EQ(cursorMessage.int32_field(), 1);
    EXPECT_EQ(cursorMessage.string_field(), "test");
    EXPECT_EQ(cursorMessage.SerializeAsString(), nodeMessage.SerializeAsString());
}

TEST(TYTreeSerializationTest, ProtobufAsStringInvalidMap)
{
    auto yson = TYsonString(TStringBuf("{int32_field=invalid;}"));

    EXPECT_THROW(ConvertTo<TTestMessageAsString>(ConvertToNode(yson)), std::exception);
    EXPECT_THROW(PullParserConvert<TTestMessageAsString>(yson), std::exception);
}

TEST(TYTreeSerializationTest, ProtobufAsStringMalformed)
{
    // Field 2, length-delimited, declares 5 bytes of payload but carries only 2.
    auto yson = BuildYsonStringFluently().Value(TStringBuf("\x12\x05" "ab"));

    EXPECT_THROW_WITH_SUBSTRING(
        ConvertTo<TTestMessageAsString>(ConvertToNode(yson)),
        "Error parsing protobuf message from string");
    EXPECT_THROW_WITH_SUBSTRING(
        PullParserConvert<TTestMessageAsString>(yson),
        "Error parsing protobuf message from string");
}

TEST(TSerializationTest, ProtobufRepeatedField)
{
    google::protobuf::RepeatedField<i64> original;
    original.Add(1);
    original.Add(2);
    original.Add(3);

    auto node = ConvertToNode(original);
    auto deserialized = ConvertTo<google::protobuf::RepeatedField<i64>>(node);
    EXPECT_TRUE(std::ranges::equal(original, deserialized));
}

TEST(TSerializationTest, ProtobufRepeatedPtrField)
{
    google::protobuf::RepeatedPtrField<TProtoStringType> original;
    original.Add("one");
    original.Add("two");
    original.Add("three");

    auto node = ConvertToNode(original);
    auto deserialized = ConvertTo<google::protobuf::RepeatedPtrField<TProtoStringType>>(node);
    EXPECT_TRUE(std::ranges::equal(original, deserialized));
}

////////////////////////////////////////////////////////////////////////////////

class TTestClass
{
public:
    INodePtr Attributes;
    int Field = 123;
};

class TTestClassRC
    : public TRefCounted
    , public TTestClass
{ };

DECLARE_REFCOUNTED_CLASS(TTestClassRC)
DEFINE_REFCOUNTED_TYPE(TTestClassRC)

void Deserialize(TTestClass& value, const INodePtr& node)
{
    value.Attributes = node->Attributes().ToMap();
    value.Field = node->GetValue<i64>();
}

void Deserialize(TTestClass& value, TYsonPullParserCursor* cursor)
{
    Deserialize(value, ExtractTo<INodePtr>(cursor));
}

TEST(TSerializationTest, Pointers)
{
    TYsonString yson(TStringBuf("<x=12;y=#>42"));

    auto expectedNode = BuildYsonNodeFluently().BeginMap()
        .Item("x").Value(12)
        .Item("y").Entity()
    .EndMap();

    auto check = [&] (TStringBuf message, const auto& ptr) {
        SCOPED_TRACE(message);
        ASSERT_TRUE(ptr);
        ASSERT_EQ(ptr->Field, 42);
        ASSERT_TRUE(AreNodesEqual(ptr->Attributes, expectedNode));
    };

    auto uniqueFromNode = ConvertTo<std::unique_ptr<TTestClass>>(ConvertToNode(yson));
    check("unique_ptr:FromNode", uniqueFromNode);

    auto uniqueFromPullParser = PullParserConvert<std::unique_ptr<TTestClass>>(yson);
    check("unique_ptr:FromNode", uniqueFromPullParser);

    auto intrusiveFromNode = ConvertTo<TTestClassRCPtr>(ConvertToNode(yson));
    check("intrusive:FromNode", intrusiveFromNode);

    auto intrusiveFromPullParser = PullParserConvert<TTestClassRCPtr>(yson);
    check("intrusive:FromNode", intrusiveFromPullParser);
}

TEST(TSerializationTest, PointersFromEntity)
{
    TYsonString yson(TStringBuf("<x=12;y=#>#"));

    auto check = [&] (TStringBuf message, const auto& ptr) {
        SCOPED_TRACE(message);
        ASSERT_TRUE(ptr);
        ASSERT_EQ(ptr->Field, 123);
        ASSERT_EQ(ptr->Attributes, nullptr);
    };

    auto uniqueFromNode = ConvertTo<std::unique_ptr<TTestClass>>(ConvertToNode(yson));
    check("unique_ptr:FromNode", uniqueFromNode);

    auto uniqueFromPullParser = PullParserConvert<std::unique_ptr<TTestClass>>(yson);
    check("unique_ptr:FromNode", uniqueFromPullParser);

    auto intrusiveFromNode = ConvertTo<TTestClassRCPtr>(ConvertToNode(yson));
    check("intrusive:FromNode", intrusiveFromNode);

    auto intrusiveFromPullParser = PullParserConvert<TTestClassRCPtr>(yson);
    check("intrusive:FromNode", intrusiveFromPullParser);
}

TEST(TDeserializeTest, Enums)
{
    {
        auto originalYson = BuildYsonNodeFluently()
            .BeginList()
                .Item().Value(1)
                .Item().Value("forty_two")
            .EndList();
        auto expectedEnums = std::vector<ETestEnum>{ETestEnum::One, ETestEnum::FortyTwo};

        std::vector<ETestEnum> deserialized;
        Deserialize(deserialized, originalYson);
        EXPECT_EQ(deserialized, expectedEnums);

        deserialized.clear();
        EXPECT_THROW(
            Deserialize(deserialized, BuildYsonNodeFluently().BeginList().Item().Value(1.42).EndList()),
            std::exception);
    }
}

////////////////////////////////////////////////////////////////////////////////

struct TYsonConceptsTest
    : public ::testing::Test
{
    struct TEmptyStruct
    { };

    struct TStructWithSerialize
    { };

    struct TStructWithDeserialize
    { };

    struct TStructWithBoth
        : TStructWithSerialize
        , TStructWithDeserialize
    { };
};

[[maybe_unused]] void Serialize(const TYsonConceptsTest::TStructWithSerialize& /*value*/, NYson::IYsonConsumer* /*consumer*/)
{ }

[[maybe_unused]] void Deserialize(TYsonConceptsTest::TStructWithDeserialize& /*value*/, NYTree::INodePtr /*node*/)
{ }

TEST_F(TYsonConceptsTest, EmptyStruct)
{
    static_assert(!CYsonSerializable<TEmptyStruct>);
    static_assert(!CYsonDeserializable<TEmptyStruct>);
    static_assert(!CYsonSerializableDeserializable<TEmptyStruct>);
}

TEST_F(TYsonConceptsTest, StructWithSerialize)
{
    static_assert(CYsonSerializable<TStructWithSerialize>);
    static_assert(!CYsonDeserializable<TStructWithSerialize>);
    static_assert(!CYsonSerializableDeserializable<TStructWithSerialize>);
}

TEST_F(TYsonConceptsTest, StructWithDeserialize)
{
    static_assert(!CYsonSerializable<TStructWithDeserialize>);
    static_assert(CYsonDeserializable<TStructWithDeserialize>);
    static_assert(!CYsonSerializableDeserializable<TStructWithDeserialize>);
}

TEST_F(TYsonConceptsTest, StructWithBoth)
{
    static_assert(CYsonSerializableDeserializable<TStructWithBoth>);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NYTree
