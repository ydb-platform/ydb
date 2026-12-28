#include <gtest/gtest.h>

#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/serialize.h>
#include <yt/yt/core/ytree/ypath_client.h>

#include <yt/yt/core/phoenix/descriptors.h>
#include <yt/yt/core/phoenix/schemas.h>
#include <yt/yt/core/phoenix/type_registry.h>
#include <yt/yt/core/phoenix/type_decl.h>
#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_decl.h>
#include <yt/yt/core/phoenix/yson_def.h>

#include <library/cpp/testing/gtest_extensions/assertions.h>

#include <library/cpp/yt/string/stream.h>

#include <util/stream/mem.h>

namespace NYT::NPhoenix {
namespace {

using namespace NYson;
using namespace NYTree;

using NYT::Save;
using NYT::Load;

////////////////////////////////////////////////////////////////////////////////

template <class T>
std::string Serialize(const T& value, int version = 0)
{
    std::string buffer;
    TStdStringOutput output(buffer);
    TSaveContext context(&output, version);
    Save(context, value);
    context.Finish();
    return buffer;
}

template <class F>
std::string MakeBuffer(F&& func)
{
    std::string buffer;
    TStdStringOutput output(buffer);
    TSaveContext context(&output);
    func(context);
    context.Finish();
    return buffer;
}

template <class T>
T Deserialize(const std::string& buffer, int version = 0, const TUniverseSchemaPtr& schema = nullptr)
{
    T value;
    TMemoryInput input(buffer);
    TLoadContext context(&input);
    if (schema) {
        context.SetSchema(schema);
    }
    context.SetVersion(version);
    context.ConfigureDump(ESerializationDumpMode::Content);
    Load(context, value);
    return value;
}

template <class T>
void InplaceDeserialize(const TIntrusivePtr<T>& value, const std::string& buffer, int version = 0)
{
    TMemoryInput input(buffer);
    TLoadContext context(&input);
    context.SetVersion(version);
    context.ConfigureDump(ESerializationDumpMode::Content);
    NPhoenix::NDetail::TSerializer::InplaceLoad(context, value);
}

////////////////////////////////////////////////////////////////////////////////

class TPoint
{
public:
    TPoint() = default;
    TPoint(int x, int y)
        : X_(x)
        , Y_(y)
    { }

    bool operator==(const TPoint&) const = default;

    DEFINE_BYVAL_RO_PROPERTY(int, X);
    DEFINE_BYVAL_RO_PROPERTY(int, Y);

private:
    PHOENIX_DECLARE_TYPE(TPoint, 0xba6234ad);
    PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(TPoint);
};

void TPoint::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, X_);
    PHOENIX_REGISTER_FIELD(2, Y_);
}

PHOENIX_DEFINE_TYPE(TPoint);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TPoint);

////////////////////////////////////////////////////////////////////////////////

struct TBaseStruct
{
    int A;

    bool operator==(const TBaseStruct&) const = default;

    PHOENIX_DECLARE_TYPE(TBaseStruct, 0x791ba62a);
    PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(TBaseStruct);
};

void TBaseStruct::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, A);
}

PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TBaseStruct);

////////////////////////////////////////////////////////////////////////////////

struct TDerivedStruct
    : public TBaseStruct
{
    int B;

    bool operator==(const TDerivedStruct&) const = default;

    PHOENIX_DECLARE_TYPE(TDerivedStruct, 0x216ba9fa);
    PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(TDerivedStruct);
};

void TDerivedStruct::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TBaseStruct>();
    PHOENIX_REGISTER_FIELD(1, B);
}

PHOENIX_DEFINE_TYPE(TDerivedStruct); // <- TRegisterTypeDescriptor() for BaseStruct is not called yet
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TDerivedStruct);
PHOENIX_DEFINE_TYPE(TBaseStruct);

////////////////////////////////////////////////////////////////////////////////

template <class T1, class T2>
struct TPair
{
    T1 First;
    T2 Second;

    bool operator==(const TPair&) const = default;

    PHOENIX_DECLARE_TEMPLATE_TYPE(TPair, 0xa36b7192);
    PHOENIX_DECLARE_YSON_DUMPABLE_TEMPLATE_MIXIN(TPair);
};

template <class T1, class T2>
void TPair<T1, T2>::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, First);
    PHOENIX_REGISTER_FIELD(2, Second);
}

PHOENIX_DEFINE_TEMPLATE_TYPE(TPair, (_, _));

////////////////////////////////////////////////////////////////////////////////

struct TRefCountedStruct
    : public TRefCounted
{
    PHOENIX_DECLARE_TYPE(TRefCountedStruct, 0x0baf628e1);
};

void TRefCountedStruct::RegisterMetadata(auto&& /*registrar*/)
{ }

PHOENIX_DEFINE_TYPE(TRefCountedStruct);

////////////////////////////////////////////////////////////////////////////////

struct TAbstractStruct
{
    virtual void Foo() = 0;

    PHOENIX_DECLARE_TYPE(TAbstractStruct, 0xb692acf9);
};

void TAbstractStruct::RegisterMetadata(auto&& /*registrar*/)
{ }

PHOENIX_DEFINE_TYPE(TAbstractStruct);

////////////////////////////////////////////////////////////////////////////////

struct TConcreteStruct
    : public TAbstractStruct
{
    void Foo() override
    { }

    PHOENIX_DECLARE_TYPE(TConcreteStruct, 0x6629b1f9);
};

void TConcreteStruct::RegisterMetadata(auto&& /*registrar*/)
{ }

PHOENIX_DEFINE_TYPE(TConcreteStruct);

////////////////////////////////////////////////////////////////////////////////

struct TRefCountedAbstractStruct
    : public TRefCounted
    , public NPhoenix::IPersistent
{
    virtual void Foo() = 0;

    PHOENIX_DECLARE_POLYMORPHIC_TYPE(TRefCountedAbstractStruct, 0x7e16f830);
};

void TRefCountedAbstractStruct::RegisterMetadata(auto&& /*registrar*/)
{ }

PHOENIX_DEFINE_TYPE(TRefCountedAbstractStruct);

////////////////////////////////////////////////////////////////////////////////

TEST(TPhoenixTest, Point)
{
    TPoint p1(123, 456);

    auto buffer = Serialize(p1);

    auto p2 = Deserialize<TPoint>(buffer);
    EXPECT_EQ(p1, p2);
}

TEST(TPhoenixTest, Derived)
{
    TDerivedStruct s1;
    s1.A = 123;
    s1.B = 456;

    auto buffer = Serialize(s1);

    auto s2 = Deserialize<TDerivedStruct>(buffer);
    EXPECT_EQ(s1, s2);
}

////////////////////////////////////////////////////////////////////////////////

namespace NSinceVersion {

struct S
{
    int A;
    int B;
    int C;

    bool operator==(const S&) const = default;

    PHOENIX_DECLARE_TYPE(S, 0x67bc71fa);
};

void S::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, A);
    PHOENIX_REGISTER_FIELD(2, B,
        .SinceVersion(100));
    PHOENIX_REGISTER_FIELD(3, C,
        .SinceVersion(200)
        .WhenMissing([] (TThis* this_, auto& /*context*/) {
            this_->C = 777;
        }));
}

PHOENIX_DEFINE_TYPE(S);

} // namespace NSinceVersion

TEST(TPhoenixTest, SinceVersionOld)
{
    using namespace NSinceVersion;

    S s1;
    s1.A = 123;
    s1.B = 0;
    s1.C = 777;

    auto buffer = MakeBuffer([] (auto& context) {
        Save<int>(context, 123);
    });

    auto s2 = Deserialize<S>(buffer);
    EXPECT_EQ(s1, s2);
}

TEST(TPhoenixTest, SinceVersionNew)
{
    using namespace NSinceVersion;

    S s1;
    s1.A = 123;
    s1.B = 456;
    s1.C = 321;

    auto buffer = Serialize(s1);

    auto s2 = Deserialize<S>(buffer, /*version*/ 200);
    EXPECT_EQ(s1, s2);
}

////////////////////////////////////////////////////////////////////////////////

namespace NKeepWhenMissing {

struct S
{
    int A = 0;
    int B = 42;
    int C = 42;

    PHOENIX_DECLARE_TYPE(S, 0xcdf77a11);
};

void S::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, A);
    PHOENIX_REGISTER_FIELD(2, B,
        .SinceVersion(100)
        .KeepWhenMissing());
    PHOENIX_REGISTER_FIELD(3, C,
        .SinceVersion(100));
}

PHOENIX_DEFINE_TYPE(S);

} // namespace NKeepWhenMissing

TEST(TPhoenixTest, KeepWhenMissing)
{
    using namespace NKeepWhenMissing;

    auto buffer = MakeBuffer([] (auto& context) {
        Save<int>(context, 123);
    });

    auto s = Deserialize<S>(buffer);
    EXPECT_EQ(s.A, 123);
    // Kept as is.
    EXPECT_EQ(s.B, 42);
    // Reset by default.
    EXPECT_EQ(s.C, 0);
}

////////////////////////////////////////////////////////////////////////////////

namespace NBeforeVersion {

struct S
{
    int A;
    int B;
    int C;

    bool operator==(const S&) const = default;

    PHOENIX_DECLARE_TYPE(S, 0xc8da1575);
};

void S::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, A);
    PHOENIX_REGISTER_FIELD(2, B,
        .BeforeVersion(100));
    PHOENIX_REGISTER_FIELD(3, C,
        .BeforeVersion(200)
        .WhenMissing([] (TThis* this_, auto& /*context*/) {
            this_->C = 777;
        }));
}

PHOENIX_DEFINE_TYPE(S);

} // namespace NBeforeVersion

TEST(TPhoenixTest, BeforeVersionOld)
{
    using namespace NBeforeVersion;

    S s1;
    s1.A = 123;
    s1.B = 456;
    s1.C = 321;

    auto buffer = Serialize(s1);
    ASSERT_EQ(buffer.size(), sizeof(s1));

    auto s2 = Deserialize<S>(buffer);
    EXPECT_EQ(s1, s2);
}

TEST(TPhoenixTest, BeforeVersionNew)
{
    using namespace NBeforeVersion;

    S s1;
    s1.A = 123;
    s1.B = 0;
    s1.C = 777;

    int version = 200;

    auto buffer = Serialize(s1, version);
    ASSERT_EQ(buffer.size(), sizeof(s1.A));

    auto s2 = Deserialize<S>(buffer, version);
    EXPECT_EQ(s1, s2);
}

////////////////////////////////////////////////////////////////////////////////

namespace NInVersions {

struct S
{
    int A;
    int B;
    int C;

    bool operator==(const S&) const = default;

    PHOENIX_DECLARE_TYPE(S, 0x81be71aa);
};

void S::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, A);
    PHOENIX_REGISTER_FIELD(2, B,
        .InVersions([] (int version) {
            return version >= 150 && version <= 250;
        }));
    PHOENIX_REGISTER_FIELD(3, C,
        .InVersions([] (int version) {
            return version >= 100 && version <= 200;
        })
        .WhenMissing([] (TThis* this_, auto& /*context*/) {
            this_->C = 777;
        }));
}

PHOENIX_DEFINE_TYPE(S);

} // namespace NInVersions

TEST(TPhoenixTest, InVersion1)
{
    using namespace NInVersions;

    S s1;
    s1.A = 123;
    s1.B = 0;
    s1.C = 777;

    auto buffer = MakeBuffer([] (auto& context) {
        Save<int>(context, 123);
    });

    auto s2 = Deserialize<S>(buffer, /*version*/ 10);
    EXPECT_EQ(s1, s2);
}

TEST(TPhoenixTest, InVersion2)
{
    using namespace NInVersions;

    S s1;
    s1.A = 123;
    s1.B = 0;
    s1.C = 456;

    auto buffer = MakeBuffer([] (auto& context) {
        Save<int>(context, 123);
        Save<int>(context, 456);
    });

    auto s2 = Deserialize<S>(buffer, /*version*/ 100);
    EXPECT_EQ(s1, s2);
}

TEST(TPhoenixTest, InVersion3)
{
    using namespace NInVersions;

    S s1;
    s1.A = 123;
    s1.B = 456;
    s1.C = 789;

    auto buffer = MakeBuffer([] (auto& context) {
        Save<int>(context, 123);
        Save<int>(context, 456);
        Save<int>(context, 789);
    });

    auto s2 = Deserialize<S>(buffer, /*version*/ 150);
    EXPECT_EQ(s1, s2);
}

TEST(TPhoenixTest, InVersion4)
{
    using namespace NInVersions;

    S s1;
    s1.A = 123;
    s1.B = 456;
    s1.C = 777;

    auto buffer = MakeBuffer([] (auto& context) {
        Save<int>(context, 123);
        Save<int>(context, 456);
    });

    auto s2 = Deserialize<S>(buffer, /*version*/ 210);
    EXPECT_EQ(s1, s2);
}

TEST(TPhoenixTest, InVersion5)
{
    using namespace NInVersions;

    S s1;
    s1.A = 123;
    s1.B = 0;
    s1.C = 777;

    auto buffer = MakeBuffer([] (auto& context) {
        Save<int>(context, 123);
    });

    auto s2 = Deserialize<S>(buffer, /*version*/ 300);
    EXPECT_EQ(s1, s2);
}

TEST(TPhoenixTest, InVersionSave)
{
    using namespace NInVersions;

    S s;
    s.A = 123;
    s.B = 0;
    s.C = 777;

    auto expected = MakeBuffer([] (auto& context) {
        Save<int>(context, 123);
    });

    auto serialized = Serialize(s);
    EXPECT_EQ(expected, serialized);
}

////////////////////////////////////////////////////////////////////////////////

namespace NAfterLoad {

struct S
{
    bool AfterLoadInvoked = false;

    PHOENIX_DECLARE_TYPE(S, 0x76ba8fd1);
};

void S::RegisterMetadata(auto&& registrar)
{
    registrar.AfterLoad([] (TThis* this_, auto& /*context*/) {
        EXPECT_FALSE(std::exchange(this_->AfterLoadInvoked, true));
    });
}

PHOENIX_DEFINE_TYPE(S);

////////////////////////////////////////////////////////////////////////////////

} // namespace NAfterLoad

TEST(TPhoenixTest, AfterLoad)
{
    using namespace NAfterLoad;

    auto s = Deserialize<S>(std::string());
    EXPECT_TRUE(s.AfterLoadInvoked);
}

////////////////////////////////////////////////////////////////////////////////

namespace NFieldSerializer {

struct TSerializer
{
    template <class T, class C>
    static void Save(C& context, const T& value)
    {
        NYT::Save<bool>(context, true);
        NYT::Save(context, value);
    }

    template <class T, class C>
    static void Load(C& context, T& value)
    {
        EXPECT_TRUE(NYT::Load<bool>(context));
        NYT::Load(context, value);
    }
};

struct S
{
    int A;
    int B;

    bool operator==(const S&) const = default;

    PHOENIX_DECLARE_TYPE(S, 0xb6fe9151);
};

void S::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, A,
        .template Serializer<TSerializer>());
    PHOENIX_REGISTER_FIELD(2, B);
}

PHOENIX_DEFINE_TYPE(S);

} // namespace NFieldSerializer

TEST(TPhoenixTest, NativeFieldSerializer)
{
    using namespace NFieldSerializer;

    S s1;
    s1.A = 123;
    s1.B = 456;

    auto buffer = Serialize(s1);
    EXPECT_EQ(buffer.length(), sizeof(bool) + 2 * sizeof(int));

    auto s2 = Deserialize<S>(buffer);
    EXPECT_EQ(s1, s2);
}

TEST(TPhoenixTest, CompatFieldSerializer)
{
    using namespace NFieldSerializer;

    auto buffer = MakeBuffer([] (auto& context) {
        Save<bool>(context, true);
        Save<int>(context, 123);
    });

    auto loadSchema = ConvertTo<TUniverseSchemaPtr>(TYsonString(TStringBuf(R"""(
        {
            types = [
                {
                    name = S;
                    tag = 3070136657u;
                    fields = [
                        {
                            name = a;
                            tag = 1u;
                        }
                    ]
                }
            ];
        }
    )""")));
    EXPECT_TRUE(NDetail::ComputeUniverseLoadSchedule(loadSchema));

    auto s = Deserialize<S>(buffer, /*version*/ 0, loadSchema);
    EXPECT_EQ(s.A, 123);
    EXPECT_EQ(s.B, 0);
}

////////////////////////////////////////////////////////////////////////////////

namespace NSchemaEvolution {

struct S
{
    int A;
    int C;

    bool operator==(const S&) const = default;

    PHOENIX_DECLARE_TYPE(S, 0x4910d939);
};

enum EVersion
{
    Initial = 1,
    RemoveB = 2,
    AddC = 3,
};

void S::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, A);

    registrar.VirtualField(
        /*tag*/ 2,
        "B",
        [] (TThis* /*this_*/, auto& context) {
            Load<int>(context);
        })
        .BeforeVersion(RemoveB)();

    PHOENIX_REGISTER_FIELD(3, C,
        .SinceVersion(AddC)
        .WhenMissing([] (TThis* this_, auto& /*context*/) {
            this_->C = 777;
        }));
}

PHOENIX_DEFINE_TYPE(S);

} // NSchemaEvolution

TEST(TPhoenixTest, AddFieldAfterDeletedField)
{
    using namespace NSchemaEvolution;
    auto buffer = MakeBuffer([] (auto& context) {
        Save<int>(context, 123);
    });

    auto removeBSchema = ConvertTo<TUniverseSchemaPtr>(TYsonString(TStringBuf(R"""(
        {
            types = [
                {
                    name = S;
                    tag = 1225840953u;
                    fields = [
                        {
                            name = a;
                            tag = 1u;
                        };
                        {
                            name = b;
                            tag = 2u;
                        };
                    ]
                }
            ];
        }
    )""")));

    EXPECT_TRUE(NDetail::ComputeUniverseLoadSchedule(removeBSchema));

    auto s = Deserialize<S>(buffer, RemoveB, removeBSchema);
    EXPECT_EQ(s.A, 123);
    EXPECT_EQ(s.C, 777);
}

////////////////////////////////////////////////////////////////////////////////

TEST(TPhoenixTest, YsonDumpablePair)
{
    TPair<std::string, double> p{.First = "hello", .Second = 3.14};
    auto ysonStr = ConvertToYsonString(p);
    auto canonicalYsonStr = TYsonString(std::string("{First=hello;Second=3.14}"));
    EXPECT_TRUE(AreNodesEqual(ConvertToNode(ysonStr), ConvertToNode(canonicalYsonStr)));
}

TEST(TPhoenixTest, YsonDumpablePoint)
{
    TPoint p(123, 456);
    auto ysonStr = ConvertToYsonString(p);
    auto canonicalYsonStr = TYsonString(std::string("{X_=123;Y_=456}"));
    EXPECT_TRUE(AreNodesEqual(ConvertToNode(ysonStr), ConvertToNode(canonicalYsonStr)));
}

TEST(TPhoenixTest, YsonDumpableDerived)
{
    TDerivedStruct s;
    s.A = 123;
    s.B = 456;
    auto ysonStr = ConvertToYsonString(s);
    auto canonicalYsonStr = TYsonString(std::string("{A=123;B=456}"));
    EXPECT_TRUE(AreNodesEqual(ConvertToNode(ysonStr), ConvertToNode(canonicalYsonStr)));
}

////////////////////////////////////////////////////////////////////////////////

namespace NYsonDumpFields {

struct TInner
{
    int X = 0;

    PHOENIX_DECLARE_TYPE(TInner, 0xcac8f39d);
    PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(TInner);
};

void TInner::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, X);
}

PHOENIX_DEFINE_TYPE(TInner);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TInner);

struct TCustom
    : public TInner
{
    int Value = 10;

    void Save(auto& context) const
    {
        NYT::Save(context, Value);
    }

    void Load(auto& context)
    {
        NYT::Load(context, Value);
    }
};

void Serialize(const TCustom& value, IYsonConsumer* consumer)
{
    consumer->OnStringScalar(Format("custom-%v", value.Value));
}

void Serialize(const TCustom* value, IYsonConsumer* consumer)
{
    consumer->OnStringScalar(Format("custom-ref-%v", value->Value));
}

struct TFailing
    : public TCustom
{ };

void Serialize(const TFailing& /*value*/, IYsonConsumer* consumer)
{
    consumer->OnBeginMap();
    consumer->OnKeyedItem("partial");
    THROW_ERROR_EXCEPTION("Dump failed");
}

struct TFields
{
    int Plain = 1;
    TInner Inner{.X = 2};
    std::optional<int> Present = 3;
    std::optional<int> Absent;
    std::vector<TInner> Vector{{.X = 4}, {.X = 5}};
    std::map<int, std::string> Map{{6, "six"}};
    std::pair<int, std::string> Pair{7, "seven"};
    std::vector<bool> Bits{true, false};
    TCustom Custom;
    std::optional<TFailing> Failing;
    TYsonString NullYson;
    int Virtual = 8;

    int Property = 9;

    PHOENIX_DECLARE_TYPE(TFields, 0x62cb9df4);
    PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(TFields);
};

void TFields::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, Plain);
    PHOENIX_REGISTER_FIELD(2, Inner);
    PHOENIX_REGISTER_FIELD(3, Present);
    PHOENIX_REGISTER_FIELD(4, Absent);
    PHOENIX_REGISTER_FIELD(5, Vector);
    PHOENIX_REGISTER_FIELD(6, Map);
    PHOENIX_REGISTER_FIELD(7, Pair);
    PHOENIX_REGISTER_FIELD(8, Bits);
    PHOENIX_REGISTER_FIELD(13, Custom);
    PHOENIX_REGISTER_FIELD(14, Failing);
    PHOENIX_REGISTER_FIELD(15, NullYson);
    registrar.PropertyField(
        /*tag*/ 10,
        "Property",
        &TThis::Property,
        [] (TThis* this_, int value) {
            this_->Property = value;
        })();
    registrar.VirtualField(
        /*tag*/ 11,
        "Virtual",
        [] (TThis* this_, auto& context) {
            this_->Virtual = Load<int>(context);
        },
        [] (const TThis* this_, auto& context) {
            NYT::Save(context, this_->Virtual);
        })();
    registrar.VirtualField(
        /*tag*/ 12,
        "LoadOnly",
        [] (TThis* /*this_*/, auto& context) {
            Load<int>(context);
        })
        .BeforeVersion(1)
        .YsonDumper([] (const TThis* this_, IYsonConsumer* consumer) {
            NYTree::Serialize(this_->Virtual, consumer);
        })
        .SinceVersion(0)();
}

PHOENIX_DEFINE_TYPE(TFields);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TFields);

struct TFailingVirtual
{
    int Value = 0;

    PHOENIX_DECLARE_TYPE(TFailingVirtual, 0x6cad3f82);
    PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(TFailingVirtual);
};

void TFailingVirtual::RegisterMetadata(auto&& registrar)
{
    registrar.VirtualField(
        /*tag*/ 1,
        "FailingVirtual",
        [] (TThis* this_, auto& context) {
            this_->Value = Load<int>(context);
        },
        [] (const TThis* this_, auto& context) {
            NYT::Save(context, this_->Value);
        })
        .YsonDumper([] (const TThis* /*this_*/, IYsonConsumer* consumer) {
            Serialize(TFailing(), consumer);
        })();
}

PHOENIX_DEFINE_TYPE(TFailingVirtual);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TFailingVirtual);

struct TDeferredVirtual
{
    PHOENIX_DECLARE_TYPE(TDeferredVirtual, 0x8e51a6cf);
    PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(TDeferredVirtual);
};

void TDeferredVirtual::RegisterMetadata(auto&& registrar)
{
    registrar.VirtualField(
        /*tag*/ 1,
        "Virtual",
        [] (TThis* /*this_*/, auto& /*context*/) { })
        .YsonDumper([] (const TThis* /*this_*/, IYsonConsumer* consumer) {
            NYTree::Serialize(1, consumer);
        })
        .YsonDumper([value = std::make_unique<int>(2)] (const TThis* /*this_*/, IYsonConsumer* consumer) {
            NYTree::Serialize(*value, consumer);
        })();

    static_cast<void>(registrar.VirtualField(
        /*tag*/ 2,
        "Unfinalized",
        [] (TThis* /*this_*/, auto& /*context*/) { })
        .YsonDumper([] (const TThis* /*this_*/, IYsonConsumer* consumer) {
            NYTree::Serialize(3, consumer);
        }));
}

PHOENIX_DEFINE_TYPE(TDeferredVirtual);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TDeferredVirtual);

} // namespace NYsonDumpFields

TEST(TPhoenixTest, YsonSerializePointerOverload)
{
    const NYsonDumpFields::TCustom custom;
    auto yson = BuildYsonStringFluently()
        .Do([&] (TFluentAny fluent) {
            Serialize(&custom, fluent.GetConsumer());
        });
    EXPECT_EQ(ConvertTo<std::string>(yson), "custom-ref-10");
}

TEST(TPhoenixTest, YsonDumpableFields)
{
    using namespace NYsonDumpFields;

    auto node = ConvertToNode(ConvertToYsonString(TFields()));
    auto canonicalNode = BuildYsonNodeFluently()
        .BeginMap()
            .Item("Plain").Value(1)
            .Item("Inner").BeginMap()
                .Item("X").Value(2)
            .EndMap()
            .Item("Present").Value(3)
            .Item("Absent").Entity()
            .Item("Vector").BeginList()
                .Item().BeginMap()
                    .Item("X").Value(4)
                .EndMap()
                .Item().BeginMap()
                    .Item("X").Value(5)
                .EndMap()
            .EndList()
            .Item("Map").BeginMap()
                .Item("6").Value("six")
            .EndMap()
            .Item("Pair").BeginList()
                .Item().Value(7)
                .Item().Value("seven")
            .EndList()
            .Item("Bits").BeginList()
                .Item().Value(true)
                .Item().Value(false)
            .EndList()
            .Item("Custom").Value("custom-10")
            .Item("Failing").Entity()
            .Item("NullYson").Entity()
            .Item("Property").Value(9)
            .Item("LoadOnly").Value(8)
        .EndMap();

    EXPECT_TRUE(AreNodesEqual(node, canonicalNode))
        << ConvertToYsonString(node, EYsonFormat::Text).ToString();
}

TEST(TPhoenixTest, YsonDumpableFieldError)
{
    NYsonDumpFields::TFields fields;
    fields.Failing.emplace();

    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        ConvertToYsonString(fields),
        TErrorException,
        "Error dumping field \"Failing\" to YSON");
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        ConvertToYsonString(fields),
        TErrorException,
        "Dump failed");
}

TEST(TPhoenixTest, YsonDumpableVirtualFieldFinalization)
{
    EXPECT_TRUE(AreNodesEqual(
        ConvertToNode(ConvertToYsonString(NYsonDumpFields::TDeferredVirtual())),
        BuildYsonNodeFluently()
            .BeginMap()
                .Item("Virtual").Value(2)
            .EndMap()));
}

TEST(TPhoenixTest, YsonDumpableVirtualFieldError)
{
    NYsonDumpFields::TFailingVirtual value;
    value.Value = 42;
    auto restored = Deserialize<NYsonDumpFields::TFailingVirtual>(Serialize(value));
    EXPECT_EQ(restored.Value, 42);

    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        ConvertToYsonString(value),
        TErrorException,
        "Error dumping field \"FailingVirtual\" to YSON");
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        ConvertToYsonString(value),
        TErrorException,
        "Dump failed");
}

////////////////////////////////////////////////////////////////////////////////

namespace NYsonDumpVirtual {

struct TRoot
{
    int A = 1;

    virtual ~TRoot() = default;

    PHOENIX_DECLARE_TYPE(TRoot, 0x9dbfee58);
    PHOENIX_DECLARE_YSON_DUMPABLE_VIRTUAL_MIXIN(TRoot);
};

void TRoot::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, A);
}

PHOENIX_DEFINE_TYPE(TRoot);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TRoot);

struct TDerived
    : public TRoot
{
    int B = 2;

    PHOENIX_DECLARE_TYPE(TDerived, 0x62719946);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TDerived);
};

void TDerived::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TRoot>();

    PHOENIX_REGISTER_FIELD(1, B);
}

PHOENIX_DEFINE_TYPE(TDerived);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TDerived);

struct TDerivedWithoutMixin
    : public TRoot
{
    int C = 3;

    PHOENIX_DECLARE_TYPE(TDerivedWithoutMixin, 0x976848d4);
};

void TDerivedWithoutMixin::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TRoot>();

    PHOENIX_REGISTER_FIELD(1, C);
}

PHOENIX_DEFINE_TYPE(TDerivedWithoutMixin);

struct TDerivedWithVirtualBase
    : public TRoot
{
    int B = 2;

    PHOENIX_DECLARE_TYPE(TDerivedWithVirtualBase, 0x650469bf);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TDerivedWithVirtualBase);
};

void TDerivedWithVirtualBase::RegisterMetadata(auto&& registrar)
{
    registrar.VirtualField(
        /*tag*/ 1,
        "Base",
        [] (TThis* this_, auto& context) {
            this_->TRoot::Load(context);
        },
        [] (const TThis* this_, auto& context) {
            this_->TRoot::Save(context);
        })
        .YsonDumper([] (const TThis* this_, IYsonConsumer* consumer) {
            consumer->OnBeginMap();
            NDetail::YsonSerializeFieldsImpl(static_cast<const TRoot*>(this_), consumer);
            consumer->OnEndMap();
        })();
    PHOENIX_REGISTER_FIELD(2, B);
}

PHOENIX_DEFINE_TYPE(TDerivedWithVirtualBase);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TDerivedWithVirtualBase);

struct TAnotherRoot
{
    int C = 3;

    virtual ~TAnotherRoot() = default;

    PHOENIX_DECLARE_TYPE(TAnotherRoot, 0x78b03c9e);
    PHOENIX_DECLARE_YSON_DUMPABLE_VIRTUAL_MIXIN(TAnotherRoot);
};

void TAnotherRoot::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, C);
}

PHOENIX_DEFINE_TYPE(TAnotherRoot);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TAnotherRoot);

struct TMultipleBases
    : public TRoot
    , public TAnotherRoot
{
    PHOENIX_DECLARE_TYPE(TMultipleBases, 0x54eac38f);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TMultipleBases);
};

void TMultipleBases::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TRoot>();
    registrar.template BaseType<TAnotherRoot>();
}

PHOENIX_DEFINE_TYPE(TMultipleBases);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TMultipleBases);

template <class T>
struct TMultipleBasesTemplate
    : public TRoot
    , public TAnotherRoot
{
    PHOENIX_DECLARE_TEMPLATE_TYPE(TMultipleBasesTemplate, 0xb7af2d40);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_TEMPLATE_MIXIN(TMultipleBasesTemplate);
};

template <class T>
void TMultipleBasesTemplate<T>::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TRoot>();
    registrar.template BaseType<TAnotherRoot>();
}

PHOENIX_DEFINE_TEMPLATE_TYPE(TMultipleBasesTemplate, (_));

template <class T>
void CheckMultipleBasesDump()
{
    T value;
    auto expected = BuildYsonNodeFluently()
        .BeginMap()
            .Item("A").Value(1)
            .Item("C").Value(3)
        .EndMap();
    EXPECT_TRUE(AreNodesEqual(
        ConvertToNode(ConvertToYsonString(static_cast<const TRoot&>(value))),
        expected));
    EXPECT_TRUE(AreNodesEqual(
        ConvertToNode(ConvertToYsonString(static_cast<const TAnotherRoot&>(value))),
        expected));

    struct TWithoutMixin
        : public T
    {
        int D = 4;
    };

    TWithoutMixin withoutMixin;
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        ConvertToYsonString(static_cast<const TRoot&>(withoutMixin)),
        TErrorException,
        "lacks YSON dumpable mixin");
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        ConvertToYsonString(static_cast<const TAnotherRoot&>(withoutMixin)),
        TErrorException,
        "lacks YSON dumpable mixin");
}

} // namespace NYsonDumpVirtual

TEST(TPhoenixTest, YsonDumpableMultipleBases)
{
    NYsonDumpVirtual::CheckMultipleBasesDump<NYsonDumpVirtual::TMultipleBases>();
}

TEST(TPhoenixTest, YsonDumpableMultipleBasesTemplate)
{
    NYsonDumpVirtual::CheckMultipleBasesDump<NYsonDumpVirtual::TMultipleBasesTemplate<int>>();
}

TEST(TPhoenixTest, YsonDumpableVirtualBase)
{
    using namespace NYsonDumpVirtual;

    TDerivedWithVirtualBase value;
    value.A = 17;
    value.B = 23;
    auto restored = Deserialize<TDerivedWithVirtualBase>(Serialize(value));
    EXPECT_EQ(restored.A, 17);
    EXPECT_EQ(restored.B, 23);
    EXPECT_TRUE(TDerivedWithVirtualBase::GetTypeDescriptor().BaseTypeTags().empty());

    const TRoot& root = restored;
    EXPECT_TRUE(AreNodesEqual(
        ConvertToNode(ConvertToYsonString(root)),
        BuildYsonNodeFluently()
            .BeginMap()
                .Item("Base").BeginMap()
                    .Item("A").Value(17)
                .EndMap()
                .Item("B").Value(23)
            .EndMap()));
}

TEST(TPhoenixTest, YsonDumpableVirtual)
{
    using namespace NYsonDumpVirtual;

    TDerived derived;
    const TRoot& root = derived;
    EXPECT_TRUE(AreNodesEqual(
        ConvertToNode(ConvertToYsonString(root)),
        ConvertToNode(TYsonString(TStringBuf("{A=1;B=2}")))));

    TDerivedWithoutMixin derivedWithoutMixin;
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        ConvertToYsonString(static_cast<const TRoot&>(derivedWithoutMixin)),
        TErrorException,
        "lacks YSON dumpable mixin");
}

////////////////////////////////////////////////////////////////////////////////

namespace NCompatPointLoadSchema {

const auto Schema = ConvertTo<TUniverseSchemaPtr>(TYsonString(TStringBuf(R"""(
    {
        types = [
            {
                name = TPoint;
                tag = 3126998189u;
                fields = [
                    {name = y; tag = 2u};
                ];
            }
        ];
    }
)""")));

} // namespace NCompatPointLoadSchema

TEST(TPhoenixTest, CompatLoadPointFieldAdded)
{
    using namespace NCompatPointLoadSchema;

    auto buffer = MakeBuffer([] (auto& context) {
        Save<int>(context, 123);
    });

    EXPECT_TRUE(NDetail::ComputeUniverseLoadSchedule(Schema));

    auto p = Deserialize<TPoint>(buffer, /*version*/ 0, Schema);
    EXPECT_EQ(p.GetX(), 0);
    EXPECT_EQ(p.GetY(), 123);
}

TEST(TPhoenixTest, CompatLoadPointsFieldAdded)
{
    using namespace NCompatPointLoadSchema;

    constexpr int N = 10;

    auto buffer = MakeBuffer([] (auto& context) {
        TSizeSerializer::Save(context, N);
        for (int i = 0; i < N; i++) {
            Save<int>(context, i + 123);
        }
    });

    EXPECT_TRUE(NDetail::ComputeUniverseLoadSchedule(Schema));

    auto points = Deserialize<std::vector<TPoint>>(buffer, /*version*/ 0, Schema);
    EXPECT_EQ(std::ssize(points), N);
    for (int i = 0; i < N; i++) {
        EXPECT_EQ(points[i].GetX(), 0);
        EXPECT_EQ(points[i].GetY(), i + 123);
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST(TPhoenixTest, NativeLoadWithIdenticalSchema)
{
    EXPECT_FALSE(NDetail::ComputeUniverseLoadSchedule(ITypeRegistry::Get()->GetUniverseDescriptor().GetSchema()));
}

TEST(TPhoenixTest, NativeLoadWithEquivalentSchema)
{
    auto schemaNode = ConvertTo<IMapNodePtr>(ITypeRegistry::Get()->GetUniverseDescriptor().GetSchemaYson());
    auto typesNode = schemaNode->GetChildOrThrow("types")->AsList();
    for (const auto& typeNode : typesNode->GetChildren()) {
        auto nameNode = typeNode->AsMap()->GetChildOrThrow("name")->AsString();
        nameNode->SetValue("~" + nameNode->GetValue());
    }

    EXPECT_FALSE(NDetail::ComputeUniverseLoadSchedule(ConvertTo<TUniverseSchemaPtr>(schemaNode)));
}

TEST(TPhoenixTest, NativeLoadDerivedStructNoSchema)
{
    auto buffer = MakeBuffer([] (auto& context) {
        Save<int>(context, 123);
        Save<int>(context, 456);
    });

    auto loadSchema = ConvertTo<TUniverseSchemaPtr>(TYsonString(TStringBuf(R"""(
        {
            types = [];
        }
    )""")));
    EXPECT_FALSE(NDetail::ComputeUniverseLoadSchedule(loadSchema));

    auto s = Deserialize<TDerivedStruct>(buffer, /*version*/ 0, loadSchema);
    EXPECT_EQ(s.A, 123);
    EXPECT_EQ(s.B, 456);
}

////////////////////////////////////////////////////////////////////////////////

namespace NLoadOnlyVirtualField {

struct S
{
    int A = 0;

    PHOENIX_DECLARE_TYPE(S, 0x6282bc99);
};

void S::RegisterMetadata(auto&& registrar)
{
    registrar.VirtualField(
        /*tag*/ 1,
        "a",
        [] (TThis* this_, auto& context) {
            this_->A = Load<int>(context);
        })();
}

PHOENIX_DEFINE_TYPE(S);

} // namespace NLoadOnlyVirtualField

TEST(TPhoenixTest, LoadOnlyVirtualField)
{
    using namespace NLoadOnlyVirtualField;

    auto buffer = MakeBuffer([] (auto& context) {
        Save<int>(context, 123);
    });

    auto s = Deserialize<S>(buffer);
    EXPECT_EQ(s.A, 123);
}

////////////////////////////////////////////////////////////////////////////////

namespace NSaveLoadVirtualField {

struct S
{
    int A = 0;

    bool operator==(const S&) const = default;

    PHOENIX_DECLARE_TYPE(S, 0x67bdf7f9);
};

void S::RegisterMetadata(auto&& registrar)
{
    registrar.VirtualField(
        /*tag*/ 1,
        "a",
        [] (TThis* this_, auto& context) {
            this_->A = Load<int>(context);
        },
        [] (const TThis* this_, auto& context) {
            NYT::Save(context, this_->A);
        })();
}

PHOENIX_DEFINE_TYPE(S);

} // namespace NSaveLoadVirtualField

TEST(TPhoenixTest, SaveLoadVirtualField)
{
    using namespace NSaveLoadVirtualField;

    S s1;
    s1.A = 123;
    auto s2 = Deserialize<S>(Serialize(s1));
    EXPECT_EQ(s1, s2);
}

////////////////////////////////////////////////////////////////////////////////

namespace NInlineRegisterMetadata {

struct TInline
{
    int A = 0;
    std::string B;

    PHOENIX_DECLARE_TYPE(TInline, 0x86932a96)
    {
        PHOENIX_REGISTER_FIELD(1, A);
        PHOENIX_REGISTER_FIELD(2, B);
    }

    // Still private, as after an out-of-line declaration.
    int Hidden = 0;
};

PHOENIX_DEFINE_TYPE(TInline);

template <class T>
concept CHasPublicHidden = requires (T t) { t.Hidden; };

static_assert(!CHasPublicHidden<TInline>);

template <class T1, class T2>
struct TInlinePair
{
    T1 First;
    T2 Second;

    PHOENIX_DECLARE_TEMPLATE_TYPE(TInlinePair, 0x4ad80fea)
    {
        PHOENIX_REGISTER_FIELD(1, First);
        PHOENIX_REGISTER_FIELD(2, Second);
    }
};

PHOENIX_DEFINE_TEMPLATE_TYPE(TInlinePair, (_, _));

} // namespace NInlineRegisterMetadata

TEST(TPhoenixTest, InlineRegisterMetadata)
{
    using namespace NInlineRegisterMetadata;

    TInline s1;
    s1.A = 123;
    s1.B = "hello";
    auto s2 = Deserialize<TInline>(Serialize(s1));
    EXPECT_EQ(s2.A, 123);
    EXPECT_EQ(s2.B, "hello");

    // Same bytes as the out-of-line TPair.
    TInlinePair<int, std::string> p1{.First = 1, .Second = "x"};
    auto buffer = Serialize(p1);
    EXPECT_EQ((Serialize(TPair<int, std::string>{.First = 1, .Second = "x"})), buffer);
    auto p2 = Deserialize<TInlinePair<int, std::string>>(buffer);
    EXPECT_EQ(p2.First, 1);
    EXPECT_EQ(p2.Second, "x");
}

////////////////////////////////////////////////////////////////////////////////

namespace NPropertyField {

class TWithAccessors
{
public:
    int GetA() const
    {
        return A_;
    }

    void SetA(int value)
    {
        A_ = value;
        ++SetACount_;
    }

    const std::vector<std::string>& GetB() const
    {
        return B_;
    }

    void SetB(std::vector<std::string> value)
    {
        B_ = std::move(value);
    }

    int GetSetACount() const
    {
        return SetACount_;
    }

    int C = 0;

private:
    int A_ = 0;
    std::vector<std::string> B_;
    int SetACount_ = 0;

    PHOENIX_DECLARE_TYPE(TWithAccessors, 0x7825e083);
};

void TWithAccessors::RegisterMetadata(auto&& registrar)
{
    registrar.PropertyField(
        /*tag*/ 1,
        "A",
        &TThis::GetA,
        &TThis::SetA)();
    registrar.PropertyField(
        /*tag*/ 2,
        "B",
        &TThis::GetB,
        &TThis::SetB)();
    auto prefix = std::string("property-");
    registrar.PropertyField(
        /*tag*/ 3,
        "C",
        [prefix] (const TThis* this_) {
            return prefix + std::to_string(this_->C);
        },
        [prefix] (TThis* this_, std::string value) {
            this_->C = std::stoi(value.substr(prefix.size()));
        })();
}

PHOENIX_DEFINE_TYPE(TWithAccessors);

struct TPlain
{
    int A = 0;
    std::vector<std::string> B;
    std::string C;

    PHOENIX_DECLARE_TYPE(TPlain, 0x54b96d39);
};

void TPlain::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, A);
    PHOENIX_REGISTER_FIELD(2, B);
    PHOENIX_REGISTER_FIELD(3, C);
}

PHOENIX_DEFINE_TYPE(TPlain);

} // namespace NPropertyField

TEST(TPhoenixTest, PropertyField)
{
    using namespace NPropertyField;

    TWithAccessors s1;
    s1.SetA(123);
    s1.SetB({"x", "y"});
    s1.C = 456;

    auto buffer = Serialize(s1);

    // Persisted exactly as the plain fields of the deduced types.
    TPlain plain;
    plain.A = 123;
    plain.B = {"x", "y"};
    plain.C = "property-456";
    EXPECT_EQ(Serialize(plain), buffer);

    auto s2 = Deserialize<TWithAccessors>(buffer);
    EXPECT_EQ(s2.GetA(), 123);
    EXPECT_EQ(s2.GetB(), (std::vector<std::string>{"x", "y"}));
    EXPECT_EQ(s2.C, 456);
    EXPECT_EQ(s2.GetSetACount(), 1);
}

TEST(TPhoenixTest, PropertyFieldCompatLoad)
{
    using namespace NPropertyField;

    auto typeSchema = New<TTypeSchema>();
    typeSchema->Tag = TWithAccessors::TypeTag;
    for (auto tag : {3, 1, 2}) {
        auto fieldSchema = New<TFieldSchema>();
        fieldSchema->Tag = TFieldTag(tag);
        typeSchema->Fields.push_back(std::move(fieldSchema));
    }
    auto schema = New<TUniverseSchema>();
    schema->Types.push_back(std::move(typeSchema));
    EXPECT_TRUE(NDetail::ComputeUniverseLoadSchedule(schema));

    auto buffer = MakeBuffer([] (auto& context) {
        Save(context, std::string("property-456"));
        Save(context, 123);
        Save(context, std::vector<std::string>{"x", "y"});
    });
    auto restored = Deserialize<TWithAccessors>(buffer, /*version*/ 0, schema);
    EXPECT_EQ(restored.GetA(), 123);
    EXPECT_EQ(restored.GetB(), (std::vector<std::string>{"x", "y"}));
    EXPECT_EQ(restored.C, 456);
    EXPECT_EQ(restored.GetSetACount(), 1);
}

////////////////////////////////////////////////////////////////////////////////

namespace NSaveVersionConstraints {

struct TMarkedSerializer
{
    template <class T, class C>
    static void Save(C& context, const T& value)
    {
        NYT::Save<bool>(context, true);
        NYT::Save(context, value);
    }

    template <class T, class C>
    static void Load(C& context, T& value)
    {
        EXPECT_TRUE(NYT::Load<bool>(context));
        NYT::Load(context, value);
    }
};

enum EVersion
{
    Initial = 1,
    RemoveBD = 2,
};

bool IsOddVersion(int version)
{
    return version % 2 == 1;
}

struct S
{
    int A = 0;
    int B = 0;
    int C = 0;
    int D = 0;
    int E = 0;

    bool operator==(const S&) const = default;

    PHOENIX_DECLARE_TYPE(S, 0x5e1d7a93);
};

void S::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, A);
    PHOENIX_REGISTER_FIELD(2, B,
        .BeforeVersion(RemoveBD)
        .template Serializer<TMarkedSerializer>());
    PHOENIX_REGISTER_FIELD(3, C,
        .InVersions(IsOddVersion)
        .template Serializer<TMarkedSerializer>());

    registrar.VirtualField(
        /*tag*/ 4,
        "D",
        [] (TThis* this_, auto& context) {
            this_->D = Load<int>(context);
        },
        [] (const TThis* this_, auto& context) {
            NYT::Save(context, this_->D);
        })
        .BeforeVersion(RemoveBD)();

    registrar.VirtualField(
        /*tag*/ 5,
        "E",
        [] (TThis* this_, auto& context) {
            this_->E = Load<int>(context);
        },
        [] (const TThis* this_, auto& context) {
            NYT::Save(context, this_->E);
        })
        .InVersions(IsOddVersion)();
}

PHOENIX_DEFINE_TYPE(S);

S MakeS()
{
    return {
        .A = 1,
        .B = 2,
        .C = 3,
        .D = 4,
        .E = 5,
    };
}

} // namespace NSaveVersionConstraints

TEST(TPhoenixTest, SaveAllFieldsInInitialVersion)
{
    using namespace NSaveVersionConstraints;

    auto s1 = MakeS();
    auto buffer = Serialize(s1, Initial);
    EXPECT_EQ(buffer.length(), 5 * sizeof(int) + 2 * sizeof(bool));

    auto s2 = Deserialize<S>(buffer, Initial);
    EXPECT_EQ(s1, s2);
}

TEST(TPhoenixTest, SaveHonorsBeforeVersionAndInVersions)
{
    using namespace NSaveVersionConstraints;

    auto s1 = MakeS();

    {
        auto buffer = Serialize(s1, RemoveBD);
        EXPECT_EQ(buffer.length(), sizeof(int));

        auto s2 = Deserialize<S>(buffer, RemoveBD);
        S expected;
        expected.A = 1;
        EXPECT_EQ(s2, expected);
    }

    {
        auto buffer = Serialize(s1, RemoveBD + 1);
        EXPECT_EQ(buffer.length(), 3 * sizeof(int) + sizeof(bool));

        auto s2 = Deserialize<S>(buffer, RemoveBD + 1);
        S expected;
        expected.A = 1;
        expected.C = 3;
        expected.E = 5;
        EXPECT_EQ(s2, expected);
    }
}

////////////////////////////////////////////////////////////////////////////////

namespace NExternalType {

// Mimics a class from a library that knows nothing of Phoenix.
class S
{
public:
    S() = default;

    S(int a, std::string b)
        : A_(a)
        , B_(std::move(b))
    { }

    bool operator==(const S&) const = default;

protected:
    int A_ = 0;
    std::string B_;
};

} // namespace NExternalType

} // namespace
} // namespace NYT::NPhoenix

PHOENIX_DECLARE_EXTERNAL_TYPE(
    NYT::NPhoenix::NExternalType::S,
    0x1a7c3e95,
    NYT::NPhoenix::TSaveContext,
    NYT::NPhoenix::TLoadContext);

PHOENIX_DEFINE_EXTERNAL_TYPE(NYT::NPhoenix::NExternalType::S)
{
    PHOENIX_REGISTER_FIELD(1, A_);
    PHOENIX_REGISTER_FIELD(2, B_);
}

namespace NYT::NPhoenix {
namespace {

TEST(TPhoenixTest, ExternalType)
{
    using namespace NExternalType;

    S s1(123, "hello");

    auto s2 = Deserialize<S>(Serialize(s1));
    EXPECT_EQ(s1, s2);
}

////////////////////////////////////////////////////////////////////////////////

namespace NExternalBaseType {

// Mimics a class from a library that knows nothing of Phoenix.
class TBase
{
public:
    TBase() = default;

    explicit TBase(int a)
        : A_(a)
    { }

    bool operator==(const TBase&) const = default;

protected:
    int A_ = 0;
};

struct S
    : public TBase
{
    std::string B;

    S() = default;

    S(int a, std::string b)
        : TBase(a)
        , B(std::move(b))
    { }

    bool operator==(const S&) const = default;

    PHOENIX_DECLARE_TYPE(S, 0x3c9e50b7);
    PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(S);
};

} // namespace NExternalBaseType

} // namespace
} // namespace NYT::NPhoenix

PHOENIX_DECLARE_EXTERNAL_TYPE(
    NYT::NPhoenix::NExternalBaseType::TBase,
    0x2b8d4fa6,
    NYT::NPhoenix::TSaveContext,
    NYT::NPhoenix::TLoadContext);

PHOENIX_DEFINE_EXTERNAL_TYPE(NYT::NPhoenix::NExternalBaseType::TBase)
{
    PHOENIX_REGISTER_FIELD(1, A_);
}

namespace NYT::NPhoenix {
namespace {

namespace NExternalBaseType {

void S::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TBase>();
    PHOENIX_REGISTER_FIELD(1, B);
}

PHOENIX_DEFINE_TYPE(S);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(S);

} // namespace NExternalBaseType

TEST(TPhoenixTest, ExternalBaseType)
{
    using namespace NExternalBaseType;

    S s1(123, "hello");

    auto s2 = Deserialize<S>(Serialize(s1));
    EXPECT_EQ(s1, s2);
}

TEST(TPhoenixTest, YsonDumpableExternalBaseType)
{
    using namespace NExternalBaseType;

    S s(123, "hello");

    auto ysonStr = ConvertToYsonString(s);
    auto canonicalYsonStr = TYsonString(std::string("{A_=123;B=hello}"));
    EXPECT_TRUE(AreNodesEqual(ConvertToNode(ysonStr), ConvertToNode(canonicalYsonStr)));
}

////////////////////////////////////////////////////////////////////////////////

TEST(TPhoenixTest, Pair)
{
    TPair<std::string, double> p1{.First = "hello", .Second = 3.14};

    auto buffer = Serialize(p1);

    auto p2 = Deserialize<TPair<std::string, double>>(buffer);
    EXPECT_EQ(p1, p2);
}

////////////////////////////////////////////////////////////////////////////////

TEST(TPhoenixTest, UniverseSchema)
{
    const auto& descriptor = ITypeRegistry::Get()->GetUniverseDescriptor();
    Cerr << ConvertToYsonString(descriptor.GetSchema(), EYsonFormat::Pretty).AsStringBuf() << Endl;
}

TEST(TPhoenixTest, UnknownTypeTag)
{
    const auto& universeDescriptor = ITypeRegistry::Get()->GetUniverseDescriptor();
    constexpr auto tag = TTypeTag(0xbebebebe);
    EXPECT_EQ(universeDescriptor.FindTypeDescriptorByTag(tag), nullptr);
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        universeDescriptor.GetTypeDescriptorByTagOrThrow(tag),
        std::exception,
        "is not registered");
}

TEST(TPhoenixTest, UnknownTypeInfo)
{
    const auto& universeDescriptor = ITypeRegistry::Get()->GetUniverseDescriptor();
    EXPECT_EQ(universeDescriptor.FindTypeDescriptorByTypeIndex(typeid (void)), nullptr);
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        universeDescriptor.GetTypeDescriptorByTypeIndexOrThrow(typeid (void)),
        std::exception,
        "is not registered");
}

TEST(TPhoenixTest, TypeDescriptorByTypeInfo)
{
    const auto& universeDescriptor = ITypeRegistry::Get()->GetUniverseDescriptor();
    const auto* typeDescriptor = &universeDescriptor.GetTypeDescriptorByTagOrThrow(TPoint::TypeTag);
    EXPECT_EQ(universeDescriptor.FindTypeDescriptorByTypeIndex(typeid(TPoint)), typeDescriptor);
    EXPECT_EQ(&universeDescriptor.GetTypeDescriptorByTypeIndexOrThrow(typeid(TPoint)), typeDescriptor);
}

////////////////////////////////////////////////////////////////////////////////

TEST(TPhoenixTest, InstantiateSimple)
{
    const auto& descriptor = ITypeRegistry::Get()->GetUniverseDescriptor().GetTypeDescriptorByTagOrThrow(TPoint::TypeTag);
    auto* p = descriptor.ConstructOrThrow<TPoint>();
    delete p;
}

TEST(TPhoenixTest, InstantiateRefCounted)
{
    const auto& descriptor = ITypeRegistry::Get()->GetUniverseDescriptor().GetTypeDescriptorByTagOrThrow(TRefCountedStruct::TypeTag);
    auto* s = descriptor.ConstructOrThrow<TRefCountedStruct>();
    EXPECT_EQ(s->GetRefCount(), 1);
    s->Unref();
}

TEST(TPhoenixTest, InstantiateNonconstructable)
{
    const auto& descriptor = ITypeRegistry::Get()->GetUniverseDescriptor().GetTypeDescriptorByTagOrThrow(TAbstractStruct::TypeTag);
    EXPECT_EQ(descriptor.TryConstruct<TAbstractStruct>(), nullptr);
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        descriptor.ConstructOrThrow<TAbstractStruct>(),
        std::exception,
        "Cannot instantiate");
}

////////////////////////////////////////////////////////////////////////////////

namespace NInstantiatePolymorphic {

struct TBase
    : public TPolymorphicBase
{
    int A;

    PHOENIX_DECLARE_TYPE(TBase, 0xbfad62ab);
};

void TBase::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, A);
}

PHOENIX_DEFINE_TYPE(TBase);

struct TDerived
    : public virtual TBase
{
    PHOENIX_DECLARE_TYPE(TDerived, 0x623bdf71);
};

void TDerived::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TBase>();
}

PHOENIX_DEFINE_TYPE(TDerived);

} // namespace NInstantiatePolymorphic

TEST(TPhoenixTest, InstantiatePolymorphic)
{
    using namespace NInstantiatePolymorphic;

    const auto& descriptor = ITypeRegistry::Get()->GetUniverseDescriptor().GetTypeDescriptorByTagOrThrow(TDerived::TypeTag);
    auto* b = descriptor.ConstructOrThrow<TBase>();
    auto* d = dynamic_cast<TDerived*>(b);
    d->A = 123;
    EXPECT_EQ(d->A, 123);
    delete b;
}

////////////////////////////////////////////////////////////////////////////////

namespace NIntrusivePtr {

struct A;
struct B;

struct A
    : public TRefCounted
{
    TIntrusivePtr<B> X;
    TIntrusivePtr<B> Y;

    PHOENIX_DECLARE_TYPE(A, 0xb894f591);
};

void A::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, X);
    PHOENIX_REGISTER_FIELD(2, Y);
}

PHOENIX_DEFINE_TYPE(A);

struct B
    : public TRefCounted
{
    int V = -1;

    PHOENIX_DECLARE_TYPE(B, 0x7e871324);
};

void B::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, V);
}

PHOENIX_DEFINE_TYPE(B);

} // namespace NIntrusivePtr

TEST(TPhoenixTest, IntrusivePtr)
{
    using namespace NIntrusivePtr;

    auto a1 = New<A>();
    a1->X = New<B>();
    a1->X->V = 1;
    a1->Y = New<B>();
    a1->Y->V = 2;

    auto a2 = Deserialize<TIntrusivePtr<A>>(Serialize(a1));
    EXPECT_EQ(a2->GetRefCount(), 1);
    EXPECT_EQ(a2->X->GetRefCount(), 1);
    EXPECT_EQ(a2->X->V, 1);
    EXPECT_EQ(a2->Y->GetRefCount(), 1);
    EXPECT_EQ(a2->Y->V, 2);
}

////////////////////////////////////////////////////////////////////////////////

namespace NIntrusivePtrCycle {

struct A
    : public TRefCounted
{
    TIntrusivePtr<A> X;

    PHOENIX_DECLARE_TYPE(A, 0xa85e9743);
};

void A::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, X);
}

PHOENIX_DEFINE_TYPE(A);

} // namespace NIntrusivePtrCycle

TEST(TPhoenixTest, IntrusivePtrCycle1)
{
    using namespace NIntrusivePtrCycle;

    auto a1 = New<A>();

    auto a2 = Deserialize<TIntrusivePtr<A>>(Serialize(a1));
    EXPECT_EQ(a2->GetRefCount(), 1);
    EXPECT_FALSE(a2->X.operator bool());
}

TEST(TPhoenixTest, IntrusivePtrCycle2)
{
    using namespace NIntrusivePtrCycle;

    auto a1 = New<A>();
    a1->X = a1;

    auto a2 = Deserialize<TIntrusivePtr<A>>(Serialize(a1));
    EXPECT_EQ(a2->GetRefCount(), 2);
    EXPECT_EQ(a2->X, a2);

    // Kill cycles to avoid leaking memory.
    a1->X.Reset();
    a2->X.Reset();
}

////////////////////////////////////////////////////////////////////////////////

namespace NRawPtrCycle {

struct A
    : public TRefCounted
{
    A* X = nullptr;

    PHOENIX_DECLARE_TYPE(A, 0x5e4825a2);
};

void A::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, X);
}

PHOENIX_DEFINE_TYPE(A);

} // namespace NRawPtrCycle

TEST(TPhoenixTest, RawPtrCycle1)
{
    using namespace NRawPtrCycle;

    auto a1 = New<A>();

    auto a2 = Deserialize<TIntrusivePtr<A>>(Serialize(a1));
    EXPECT_EQ(a2->GetRefCount(), 1);
    EXPECT_FALSE(a2->X);
}

TEST(TPhoenixTest, RawPtrCycle2)
{
    using namespace NRawPtrCycle;

    auto a1 = New<A>();
    a1->X = a1.Get();

    auto a2 = Deserialize<TIntrusivePtr<A>>(Serialize(a1));
    EXPECT_EQ(a2->GetRefCount(), 1);
    EXPECT_TRUE(a2->X);
    EXPECT_EQ(a2->X, a2);
}

////////////////////////////////////////////////////////////////////////////////

namespace NWeakPtrCycle {

struct A
    : public TRefCounted
{
    TWeakPtr<A> X;

    PHOENIX_DECLARE_TYPE(A, 0x5e1325ef);
};

void A::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, X);
}

PHOENIX_DEFINE_TYPE(A);

struct B
    : public TRefCounted
{
    TIntrusivePtr<A> L;
    TIntrusivePtr<A> R;

    PHOENIX_DECLARE_TYPE(B, 0x7ccd0099);
};

void B::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, L);
    PHOENIX_REGISTER_FIELD(2, R);
}

PHOENIX_DEFINE_TYPE(B);

} // namespace NWeakPtrCycle

TEST(TPhoenixTest, WeakPtrCycle1)
{
    using namespace NWeakPtrCycle;

    auto a1 = New<A>();
    EXPECT_EQ(a1->GetWeakRefCount(), 1);

    a1->X = a1;

    auto a2 = Deserialize<TIntrusivePtr<A>>(Serialize(a1));
    EXPECT_EQ(a2->GetRefCount(), 1);
    EXPECT_EQ(a2->GetWeakRefCount(), 2);
    EXPECT_TRUE(a2->X.Lock());
    EXPECT_EQ(a2->X.Lock(), a2);
}

TEST(TPhoenixTest, WeakPtrCycle2)
{
    using namespace NWeakPtrCycle;

    auto a1 = New<A>();
    auto a2 = New<A>();
    a1->X = a2;
    a2->X = a1;
    a2 = nullptr;

    auto a3 = Deserialize<TIntrusivePtr<A>>(Serialize(a1));
    EXPECT_EQ(a3->GetRefCount(), 1);
    EXPECT_EQ(a3->GetWeakRefCount(), 1);
    EXPECT_TRUE(!a3->X.Lock());

    auto a4 = Deserialize<TWeakPtr<A>>(Serialize(a1->X));
    EXPECT_TRUE(!a4.Lock());
}

TEST(TPhoenixTest, WeakPtrCycle3)
{
    using namespace NWeakPtrCycle;

    auto b1 = New<B>();
    b1->L = New<A>();
    b1->R = New<A>();
    b1->L->X = b1->R;
    b1->R->X = b1->L;

    auto b2 = Deserialize<TIntrusivePtr<B>>(Serialize(b1));
    EXPECT_EQ(b2->L->GetRefCount(), 1);
    EXPECT_EQ(b2->L->GetWeakRefCount(), 2);
    EXPECT_EQ(b2->R->GetRefCount(), 1);
    EXPECT_EQ(b2->R->GetWeakRefCount(), 2);
    EXPECT_EQ(b2->L->X.Lock(), b2->R);
    EXPECT_EQ(b2->R->X.Lock(), b2->L);
}

////////////////////////////////////////////////////////////////////////////////

namespace NIntrusiveAndRawPtr {

struct A;
struct B;

struct A
    : public TRefCounted
{
    B* X = nullptr;
    TIntrusivePtr<B> Y;

    PHOENIX_DECLARE_TYPE(A, 0xba21394a);
};

void A::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, X);
    PHOENIX_REGISTER_FIELD(2, Y);
}

PHOENIX_DEFINE_TYPE(A);

struct B
    : public TRefCounted
{
    int V = -1;

    PHOENIX_DECLARE_TYPE(B, 0xea191431);
};

void B::RegisterMetadata(auto&& registrar)
{
    registrar.template Field<&B::V>(/*tag*/ 1, "v")();
}

PHOENIX_DEFINE_TYPE(B);

} // namespace NIntrusiveAndRawPtr

TEST(TPhoenixTest, IntrusiveAndRawPtr)
{
    using namespace NIntrusiveAndRawPtr;

    auto a1 = New<A>();
    a1->Y = New<B>();
    a1->Y->V = 7;
    a1->X = a1->Y.Get();

    auto a2 = Deserialize<TIntrusivePtr<A>>(Serialize(a1));
    EXPECT_EQ(a2->GetRefCount(), 1);
    EXPECT_EQ(a2->Y->GetRefCount(), 1);
    EXPECT_EQ(a2->Y->V, 7);
    EXPECT_EQ(a2->X, a2->Y);
}

////////////////////////////////////////////////////////////////////////////////

namespace NIntrusiveAndWeakPtr {

struct A;
struct B;

struct A
    : public TRefCounted
{
    B* X = nullptr;
    TIntrusivePtr<B> Y;

    PHOENIX_DECLARE_TYPE(A, 0xab7d77a9);
};

void A::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, X);
    PHOENIX_REGISTER_FIELD(2, Y);
}

PHOENIX_DEFINE_TYPE(A);

struct B
    : public TRefCounted
{
    int V = -1;
    TWeakPtr<A> W;

    PHOENIX_DECLARE_TYPE(B, 0xea924741);
};

void B::RegisterMetadata(auto&& registrar)
{
    registrar.template Field<&B::V>(/*tag*/ 1, "v")();
    PHOENIX_REGISTER_FIELD(2, W);
}

PHOENIX_DEFINE_TYPE(B);

struct C
    : public TRefCounted
{
    TIntrusivePtr<A> APtr;
    TIntrusivePtr<B> BPtr;
    TWeakPtr<B> BWeakPtr;

    PHOENIX_DECLARE_TYPE(C, 0xea038112);
};

void C::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, APtr);
    PHOENIX_REGISTER_FIELD(2, BPtr);
    PHOENIX_REGISTER_FIELD(3, BWeakPtr);
}

PHOENIX_DEFINE_TYPE(C);

} // namespace NIntrusiveAndWeakPtr

TEST(TPhoenixTest, IntrusiveAndWeakPtr)
{
    using namespace NIntrusiveAndWeakPtr;

    auto c1 = New<C>();
    c1->APtr = New<A>();
    c1->BPtr = New<B>();
    c1->BWeakPtr = c1->BPtr;
    c1->BPtr->W = c1->APtr;
    c1->APtr->Y = c1->BPtr;
    EXPECT_EQ(c1->BPtr->GetRefCount(), 2);
    EXPECT_EQ(c1->APtr->Y->GetRefCount(), 2);

    c1->APtr->Y->V = 7;
    c1->APtr->X = c1->APtr->Y.Get();

    auto c2 = Deserialize<TIntrusivePtr<C>>(Serialize(c1));
    EXPECT_EQ(c2->APtr->GetRefCount(), 1);
    EXPECT_EQ(c2->APtr->GetWeakRefCount(), c1->APtr->GetWeakRefCount());
    EXPECT_EQ(c2->APtr->Y->GetRefCount(), 2);
    EXPECT_EQ(c2->APtr->Y->GetWeakRefCount(), c1->APtr->Y->GetWeakRefCount());
    EXPECT_EQ(c2->APtr->Y->W.Lock(), c2->APtr);
    EXPECT_EQ(c2->APtr->Y->V, 7);
    EXPECT_EQ(c2->APtr->X, c2->APtr->Y);

    EXPECT_EQ(c2->BPtr->GetRefCount(), 2);
    EXPECT_EQ(c2->BPtr->GetWeakRefCount(), c1->BPtr->GetWeakRefCount());
    EXPECT_EQ(c2->BPtr->W.Lock(), c2->APtr);
    EXPECT_EQ(c2->BPtr->W.Lock()->Y, c2->BPtr);
    EXPECT_EQ(c2->BPtr->V, 7);

    EXPECT_EQ(c2->BWeakPtr.Lock()->GetWeakRefCount(), c1->BPtr->GetWeakRefCount());
    EXPECT_EQ(c2->BWeakPtr.Lock()->GetRefCount(), 3);
    EXPECT_EQ(c2->BWeakPtr.Lock(), c2->BPtr);
}

////////////////////////////////////////////////////////////////////////////////

namespace NPersistentPolymorphic {

struct TBase
    : public TRefCounted
    , public IPersistent
{
    PHOENIX_DECLARE_TYPE(TBase, 0x612bb411);
};

void TBase::RegisterMetadata(auto&& /*registrar*/)
{ }

PHOENIX_DEFINE_TYPE(TBase);

struct TDerived1
    : public TBase
{
    int V = -1;

    PHOENIX_DECLARE_TYPE(TDerived1, 0x71297841);
};

void TDerived1::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TBase>();
    PHOENIX_REGISTER_FIELD(1, V);
}

PHOENIX_DEFINE_TYPE(TDerived1);

struct TDerived2
    : public TBase
{
    double V = -1;

    PHOENIX_DECLARE_TYPE(TDerived2, 0x62745629);
};

void TDerived2::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TBase>();
    PHOENIX_REGISTER_FIELD(1, V);
}

PHOENIX_DEFINE_TYPE(TDerived2);

} // namespace NPersistentPolymorphic

TEST(TPhoenixTest, PersistentPolymorphic)
{
    using namespace NPersistentPolymorphic;

    auto derived1 = New<TDerived1>();
    derived1->V = 5;
    TIntrusivePtr<TBase> base1(derived1);

    auto base2 = Deserialize<TIntrusivePtr<TBase>>(Serialize(base1));
    EXPECT_EQ(base2->GetRefCount(), 1);
    auto* derived2 = dynamic_cast<TDerived1*>(base2.Get());
    EXPECT_NE(derived2, nullptr);
    EXPECT_EQ(derived2->V, 5);
}

////////////////////////////////////////////////////////////////////////////////

namespace NInplaceNonconstructable {

struct S
    : public TRefCounted
{
    explicit S(int x)
        : X(x)
    { }

    int X;

    PHOENIX_DECLARE_TYPE(S, 0x14712618);
};

void S::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, X);
}

PHOENIX_DEFINE_TYPE(S);

} // namespace NInplaceNonconstructable

TEST(TPhoenixTest, InplaceNonConstructable)
{
    using namespace NInplaceNonconstructable;

    auto obj1 = New<S>(123);
    EXPECT_EQ(obj1->X, 123);

    auto obj2 = New<S>(456);
    InplaceDeserialize(obj2, Serialize(obj1));
    EXPECT_EQ(obj2->X, 123);
}

////////////////////////////////////////////////////////////////////////////////

namespace NUniquePtr {

struct A;
struct B;

struct A
{
    int X = 0;
    std::unique_ptr<B> T;

    PHOENIX_DECLARE_TYPE(A, 0x61839413);
};

void A::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, X);
    PHOENIX_REGISTER_FIELD(2, T);
}

PHOENIX_DEFINE_TYPE(A);

struct B
{
    int Y = 0;
    A* Z = nullptr;

    PHOENIX_DECLARE_TYPE(B, 0x98734632);
};

void B::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, Y);
    PHOENIX_REGISTER_FIELD(2, Z);
}

PHOENIX_DEFINE_TYPE(B);

} // namespace NUniquePtr

TEST(TPhoenixTest, UniquePtr)
{
    using namespace NUniquePtr;

    std::unique_ptr<A> a1(new A());
    a1->X = 123;
    a1->T.reset(new B());
    a1->T->Y = 456;
    a1->T->Z = a1.get();

    auto a2 = Deserialize<std::unique_ptr<A>>(Serialize(a1));
    EXPECT_EQ(a2->X, 123);
    EXPECT_EQ(a2->T->Y, 456);
    EXPECT_EQ(a2->T->Z, a2.get());
}

////////////////////////////////////////////////////////////////////////////////

namespace NPolymorphicTemplate {

struct TBase;

template <class T>
struct TDerived;

struct TBase
    : public IPersistent
{
    virtual void Foo() = 0;

    PHOENIX_DECLARE_POLYMORPHIC_TYPE(TBase, 0x0f07ba7c);
};

void TBase::RegisterMetadata(auto&& /*registrar*/)
{ }

PHOENIX_DEFINE_TYPE(TBase);

template <class T>
struct TDerived
    : public TBase
{
    void Foo() override
    { }

    PHOENIX_DECLARE_POLYMORPHIC_TEMPLATE_TYPE(TDerived, 0x8bf17dc9);
};

template <class T>
void TDerived<T>::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TBase>();
}

PHOENIX_DEFINE_TEMPLATE_TYPE(TDerived, (_));

} // namespace NPolymorphicTemplate

////////////////////////////////////////////////////////////////////////////////

namespace NPolymorphicRawPtr {

struct TBase;
struct TDervied;

struct TBase
    : public IPersistent
{
    explicit TBase(int x)
        : X(x)
    { }

    int X;

    virtual void Foo() = 0;

    PHOENIX_DECLARE_POLYMORPHIC_TYPE(TBase, 0x12b64e8c);
};

void TBase::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, X);
}

PHOENIX_DEFINE_TYPE(TBase);

struct TDervied
    : public TBase
{
    TDervied()
        : TBase(0)
    { }

    int Y = 0;
    TBase* Z = nullptr;

    void Foo() override
    { }

    PHOENIX_DECLARE_POLYMORPHIC_TYPE(TDervied, 0x54717818);
};

void TDervied::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TBase>();
    PHOENIX_REGISTER_FIELD(1, Y);
    PHOENIX_REGISTER_FIELD(2, Z);
}

PHOENIX_DEFINE_TYPE(TDervied);

} // namespace NPolymorphicRawPtr

TEST(TPhoenixTest, PolymorphicRawPtr)
{
    using namespace NPolymorphicRawPtr;

    std::unique_ptr<TDervied> b1(new TDervied());
    b1->X = 123;
    b1->Y = 456;
    b1->Z = b1.get();
    std::unique_ptr<TBase> a1(b1.release());

    auto a2 = Deserialize<std::unique_ptr<TBase>>(Serialize(a1));
    TDervied* b2 = dynamic_cast<TDervied*>(a2.get());
    EXPECT_NE(b2, nullptr);
    EXPECT_EQ(b2->X, 123);
    EXPECT_EQ(b2->Y, 456);
    EXPECT_EQ(b2->Z, b2);
}

////////////////////////////////////////////////////////////////////////////////

namespace NPolymorphicIntrusivePtr {

struct TBase1
    : public virtual TRefCounted
    , public virtual IPersistent
{
    int X1 = 0;

    PHOENIX_DECLARE_POLYMORPHIC_TYPE(TBase1, 0x149f8345);
};

void TBase1::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, X1);
}

PHOENIX_DEFINE_TYPE(TBase1);

struct TBase2
    : public virtual TRefCounted
    , public virtual IPersistent
{
    int X2 = 0;

    PHOENIX_DECLARE_POLYMORPHIC_TYPE(TBase2, 0x185ec0d);
};

void TBase2::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, X2);
}

PHOENIX_DEFINE_TYPE(TBase2);

struct TDerived
    : public TBase1
    , public TBase2
{
    int Y;
    TIntrusivePtr<TBase2> Z;

    PHOENIX_DECLARE_POLYMORPHIC_TYPE(TDerived, 0x57818795);
};

void TDerived::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TBase1>();
    registrar.template BaseType<TBase2>();
    PHOENIX_REGISTER_FIELD(1, Y);
    PHOENIX_REGISTER_FIELD(2, Z);
}

PHOENIX_DEFINE_TYPE(TDerived);

} // namespace NPolymorphicIntrusivePtr

TEST(TPhoenixTest, PolymorphicIntrusivePtr)
{
    using namespace NPolymorphicIntrusivePtr;

    auto obj1 = New<TDerived>();
    obj1->X1= 123;
    obj1->Y = 456;
    obj1->Z = obj1.Get();

    auto obj2 = New<TDerived>();
    InplaceDeserialize(obj2, Serialize(TIntrusivePtr<TBase1>(obj1)));
    EXPECT_EQ(obj2->X1, 123);
    EXPECT_EQ(obj2->Y, 456);
    EXPECT_EQ(obj2->Z, obj2);

    // Kill cycles to avoid leaking memory.
    obj1->Z.Reset();
    obj2->Z.Reset();
}

TEST(TPhoenixTest, PolymorphicMultipleInheritance)
{
    using namespace NPolymorphicIntrusivePtr;

    auto obj1 = New<TDerived>();
    obj1->X1 = 11;
    obj1->X2 = 12;
    obj1->Y = 13;

    auto obj2 = New<TDerived>();
    obj2->X1 = 21;
    obj2->X2 = 22;
    obj2->Y = 23;
    obj2->Z = obj1;

    auto obj3 = New<TDerived>();
    auto x = Serialize(TIntrusivePtr<TBase1>(obj2));
    InplaceDeserialize(obj3, x);
    EXPECT_EQ(obj3->X1, 21);
    EXPECT_EQ(obj3->X2, 22);
    EXPECT_EQ(obj3->Y, 23);
    EXPECT_EQ(obj3->Z->X2, 12);
}

////////////////////////////////////////////////////////////////////////////////

namespace NOpaque {

using namespace NYTree;

struct TYsonBase
    : public TYsonStruct
    , public TPolymorphicBase
{
    int X;

    REGISTER_YSON_STRUCT(TYsonBase);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("x", &TThis::X);
    }
};

struct TYsonDerived
    : public TYsonBase
{
    int Y;

    PHOENIX_DECLARE_OPAQUE_TYPE(TDerived, 0xbab60123);
    REGISTER_YSON_STRUCT(TYsonDerived);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("y", &TThis::Y);
    }
};

PHOENIX_DEFINE_OPAQUE_TYPE(TYsonDerived);

struct S
{
    TIntrusivePtr<TYsonBase> A;

    PHOENIX_DECLARE_TYPE(S, 0x6134b91a);
};

void S::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, A);
}

PHOENIX_DEFINE_TYPE(S);

} // namespace NOpaque

TEST(TPhoenixTest, Opaque)
{
    using namespace NOpaque;

    S s1;
    auto obj1 = New<TYsonDerived>();
    obj1->X = 123;
    obj1->Y = 456;
    s1.A = obj1;

    auto s2 = Deserialize<S>(Serialize(s1));
    EXPECT_NE(s2.A, nullptr);
    auto obj2 = DynamicPointerCast<TYsonDerived>(s2.A);
    EXPECT_NE(obj2, nullptr);
    EXPECT_EQ(obj2->X, 123);
    EXPECT_EQ(obj2->Y, 456);
}

////////////////////////////////////////////////////////////////////////////////

namespace NPrivateInner {

class TOuter
{
public:
    static void Test()
    {
        TInner inner1;
        inner1.A = 123;

        auto inner2 = Deserialize<TInner>(Serialize(inner1));
        EXPECT_EQ(inner1, inner2);
    }

private:
    struct TInner
    {
        int A;

        bool operator==(const TInner&) const = default;

        PHOENIX_DECLARE_TYPE(TInner, 0xbca5a722);
    };
};

PHOENIX_DEFINE_TYPE(TOuter::TInner);

void TOuter::TInner::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, A);
}

} // namespace NPrivateInner

TEST(TPhoenixTest, PrivateInner)
{
    NPrivateInner::TOuter::Test();
}

////////////////////////////////////////////////////////////////////////////////

namespace NSeveralSpecializationsOfOneTemplate {

struct TDerivedFromTemplate
    : public TPair<double, double>
{
    bool operator==(const TDerivedFromTemplate&) const = default;

    PHOENIX_DECLARE_TYPE(TDerivedFromTemplate, 0xf09c298f);
};

void TDerivedFromTemplate::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TPair<double, double>>();
}

PHOENIX_DEFINE_TYPE(TDerivedFromTemplate);

} // namespace NSeveralSpecializationsOfOneTemplate

TEST(TPhoenixTest, SeveralSpecializationsOfOneTemplate)
{
    using namespace NSeveralSpecializationsOfOneTemplate;

    TDerivedFromTemplate tp1;
    tp1.First = 1.1;
    tp1.Second = 2.2;

    auto tp2 = Deserialize<TDerivedFromTemplate>(Serialize(tp1));
    EXPECT_EQ(tp1, tp2);
}

////////////////////////////////////////////////////////////////////////////////

namespace NIntrusivePtrOnFinal {

struct TSomeFinalStruct final
    : public TPair<int, int>
{
    bool operator==(const TSomeFinalStruct&) const = default;

    PHOENIX_DECLARE_TYPE(TSomeFinalStruct, 0x3b849252);
};

void TSomeFinalStruct::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TPair<int, int>>();
}

PHOENIX_DEFINE_TYPE(TSomeFinalStruct);

TEST(TPhoenixTest, IntrusivePtrOnFinal)
{
    auto obj1 = New<TSomeFinalStruct>();
    obj1->First = 5;
    obj1->Second = 2;

    auto obj2 = Deserialize<TIntrusivePtr<TSomeFinalStruct>>(Serialize(obj1));
    EXPECT_EQ(*obj1, *obj2);
}

struct TFinalStructWithPtrs final
{
    TSomeFinalStruct Obj1;

    TWeakPtr<TSomeFinalStruct> Weak1;
    TIntrusivePtr<TSomeFinalStruct> Ptr1;

    bool operator==(const TFinalStructWithPtrs& rhs) const
    {
        if (Obj1 != rhs.Obj1) {
            return false;
        }

        if (Ptr1 != rhs.Ptr1 && (Ptr1 == nullptr || rhs.Ptr1 == nullptr || *Ptr1 != *rhs.Ptr1)) {
            return false;
        }

        auto weak1 = Weak1.Lock();
        auto rhsWeak1 = rhs.Weak1.Lock();

        if (weak1 != rhsWeak1 && (weak1 == nullptr || rhsWeak1 == nullptr || *weak1 != *rhsWeak1)) {
            return false;
        }

        return true;
    }

    PHOENIX_DECLARE_TYPE(TFinalStructWithPtrs, 0x0dcf3aed);
};

void TFinalStructWithPtrs::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, Obj1);
    PHOENIX_REGISTER_FIELD(2, Weak1);
    PHOENIX_REGISTER_FIELD(3, Ptr1);
}

PHOENIX_DEFINE_TYPE(TFinalStructWithPtrs);

TEST(TPhoenixTest, FinalStructWithNullPtrs)
{
    auto initial = New<TFinalStructWithPtrs>();
    initial->Obj1.First = 3;
    initial->Obj1.Second = 2;

    auto result = Deserialize<TIntrusivePtr<TFinalStructWithPtrs>>(Serialize(initial));
    EXPECT_EQ(*initial, *result);
}

TEST(TPhoenixTest, FinalStructWithNonNullPtrs)
{
    auto initial = New<TFinalStructWithPtrs>();
    initial->Obj1.First = 5;
    initial->Obj1.Second = 6;

    auto ptr = New<TSomeFinalStruct>();
    ptr->First = 10;
    ptr->Second = 20;

    initial->Ptr1 = ptr;
    initial->Weak1 = ptr;

    auto result = Deserialize<TIntrusivePtr<TFinalStructWithPtrs>>(Serialize(initial));
    EXPECT_EQ(*initial, *result);
}

TEST(TPhoenixTest, FinalStructWithNullWeakAndNonNullStrong)
{
    auto initial = New<TFinalStructWithPtrs>();
    initial->Obj1.First = 7;
    initial->Obj1.Second = 8;

    auto ptr = New<TSomeFinalStruct>();
    ptr->First = 15;
    ptr->Second = 25;

    initial->Ptr1 = ptr;
    initial->Weak1 = nullptr;

    auto result = Deserialize<TIntrusivePtr<TFinalStructWithPtrs>>(Serialize(initial));
    EXPECT_EQ(*initial, *result);
}

} // namespace NIntrusivePtrOnFinal

////////////////////////////////////////////////////////////////////////////////

namespace NForeignContext {

DEFINE_ENUM(EForeignVersion,
    ((V1) (1))
    ((V2) (2))
);

class TForeignSaveContext
    : public TStreamSaveContext
{
public:
    using TStreamSaveContext::TStreamSaveContext;

    EForeignVersion GetVersion() const
    {
        return static_cast<EForeignVersion>(TStreamSaveContext::GetVersion());
    }
};

class TForeignLoadContext
    : public TStreamLoadContext
{
public:
    using TStreamLoadContext::TStreamLoadContext;

    EForeignVersion GetVersion() const
    {
        return static_cast<EForeignVersion>(TStreamLoadContext::GetVersion());
    }
};

using TSaveContext = TForeignSaveContext;
using TLoadContext = TForeignLoadContext;

class TBase
{
public:
    virtual ~TBase() = default;

    int A = 0;

    PHOENIX_DECLARE_VIRTUAL_TYPE(TBase, 0x6a1d0b37);
};

void TBase::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, A);
}

PHOENIX_DEFINE_TYPE(TBase);

class TDerived
    : public TBase
{
public:
    int B = 0;
    int C = 0;

    PHOENIX_DECLARE_POLYMORPHIC_TYPE(TDerived, 0x3e94c2d1);
};

void TDerived::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TBase>();
    PHOENIX_REGISTER_FIELD(1, B);
    PHOENIX_REGISTER_FIELD(2, C,
        .SinceVersion(EForeignVersion::V2));
}

PHOENIX_DEFINE_TYPE(TDerived);

std::string SerializeViaBase(const TBase& value, EForeignVersion version)
{
    std::string buffer;
    TStdStringOutput output(buffer);
    TForeignSaveContext context(&output, ToUnderlying(version));
    value.Save(context);
    context.Finish();
    return buffer;
}

void DeserializeViaBase(TBase* value, const std::string& buffer, EForeignVersion version)
{
    TMemoryInput input(buffer);
    TForeignLoadContext context(&input);
    context.SetVersion(ToUnderlying(version));
    value->Load(context);
}

TEST(TPhoenixTest, ForeignContextVirtualType)
{
    TDerived derived1;
    derived1.A = 1;
    derived1.B = 2;
    derived1.C = 3;

    auto buffer = SerializeViaBase(derived1, EForeignVersion::V2);
    EXPECT_EQ(buffer.size(), 3 * sizeof(int));

    TDerived derived2;
    DeserializeViaBase(&derived2, buffer, EForeignVersion::V2);
    EXPECT_EQ(derived2.A, 1);
    EXPECT_EQ(derived2.B, 2);
    EXPECT_EQ(derived2.C, 3);
}

TEST(TPhoenixTest, ForeignContextSinceVersion)
{
    auto buffer = MakeBuffer([] (auto& context) {
        Save<int>(context, 1);
        Save<int>(context, 2);
    });

    TDerived derived;
    derived.C = 3;
    DeserializeViaBase(&derived, buffer, EForeignVersion::V1);
    EXPECT_EQ(derived.A, 1);
    EXPECT_EQ(derived.B, 2);
    EXPECT_EQ(derived.C, 0);
}

////////////////////////////////////////////////////////////////////////////////

struct TBeforeSaveStruct
{
    int A = 0;
    mutable int SaveCount = 0;

    PHOENIX_DECLARE_TYPE(TBeforeSaveStruct, 0x2f5c7e18);
};

void TBeforeSaveStruct::RegisterMetadata(auto&& registrar)
{
    registrar.BeforeSave([] (const TThis* this_, auto& /*context*/) {
        ++this_->SaveCount;
    });

    PHOENIX_REGISTER_FIELD(1, A);
}

PHOENIX_DEFINE_TYPE(TBeforeSaveStruct);

TEST(TPhoenixTest, BeforeSave)
{
    TBeforeSaveStruct value;
    value.A = 123;

    std::string buffer;
    TStdStringOutput output(buffer);
    TForeignSaveContext context(&output);
    value.Save(context);
    context.Finish();

    EXPECT_EQ(value.SaveCount, 1);
    EXPECT_EQ(buffer.size(), sizeof(int));
}

} // namespace NForeignContext

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NPhoenix
