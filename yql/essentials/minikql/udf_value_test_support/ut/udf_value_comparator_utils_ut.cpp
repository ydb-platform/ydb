#include <yql/essentials/minikql/udf_value_test_support/udf_value_comparator_utils.h>

#include <yql/essentials/public/udf/arrow/block_item.h>
#include <yql/essentials/public/udf/udf_value.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/vector.h>

namespace NYql::NUdf {
namespace {

class TTestTuple: public TBoxedValueBase {
public:
    explicit TTestTuple(TVector<TUnboxedValue> elements)
        : Elements_(std::move(elements))
    {
    }

    TUnboxedValue GetElement(ui32 index) const override {
        return Elements_[index];
    }

    const TUnboxedValue* GetElements() const override {
        return Elements_.data();
    }

private:
    TVector<TUnboxedValue> Elements_;
};

class TTestVariant: public TBoxedValueBase {
public:
    TTestVariant(ui32 index, TUnboxedValue value)
        : Index_(index)
        , Value_(std::move(value))
    {
    }

    ui32 GetVariantIndex() const override {
        return Index_;
    }

    TUnboxedValue GetVariantItem() const override {
        return Value_;
    }

private:
    ui32 Index_;
    TUnboxedValue Value_;
};

class TTestList: public TBoxedValueBase {
public:
    explicit TTestList(TVector<TUnboxedValue> elements)
        : Elements_(std::move(elements))
    {
    }

    bool HasFastListLength() const override {
        return true;
    }

    ui64 GetListLength() const override {
        return Elements_.size();
    }

    bool HasListItems() const override {
        return !Elements_.empty();
    }

    TUnboxedValue GetListIterator() const override {
        return TUnboxedValuePod(IBoxedValuePtr(new TIterator(Elements_)));
    }

private:
    class TIterator: public TBoxedValueBase {
    public:
        explicit TIterator(const TVector<TUnboxedValue>& elements)
            : Elements_(elements)
            , Index_(0)
        {
        }

        bool Next(TUnboxedValue& value) override {
            if (Index_ >= Elements_.size()) {
                return false;
            }
            value = Elements_[Index_++];
            return true;
        }

        bool Skip() override {
            if (Index_ >= Elements_.size()) {
                return false;
            }
            ++Index_;
            return true;
        }

    private:
        const TVector<TUnboxedValue>& Elements_;
        size_t Index_;
    };

    TVector<TUnboxedValue> Elements_;
};

class TTestStream: public TBoxedValueBase {
public:
    explicit TTestStream(TVector<TUnboxedValue> elements)
        : Elements_(std::move(elements))
    {
    }

    EFetchStatus Fetch(TUnboxedValue& value) override {
        if (Index_ >= Elements_.size()) {
            return EFetchStatus::Finish;
        }
        value = Elements_[Index_++];
        return EFetchStatus::Ok;
    }

private:
    TVector<TUnboxedValue> Elements_;
    size_t Index_ = 0;
};

TUnboxedValue MakeStream(TVector<TUnboxedValue> elements) {
    return TUnboxedValuePod(IBoxedValuePtr(new TTestStream(std::move(elements))));
}

TUnboxedValue MakeTuple(TVector<TUnboxedValue> elements) {
    return TUnboxedValuePod(IBoxedValuePtr(new TTestTuple(std::move(elements))));
}

TUnboxedValue MakeStruct(TVector<TUnboxedValue> elements) {
    return MakeTuple(elements);
}

TUnboxedValue MakeVariant(ui32 index, TUnboxedValue value) {
    return TUnboxedValuePod(IBoxedValuePtr(new TTestVariant(index, std::move(value))));
}

TUnboxedValue MakeList(TVector<TUnboxedValue> elements) {
    return TUnboxedValuePod(IBoxedValuePtr(new TTestList(std::move(elements))));
}

Y_UNIT_TEST_SUITE(TUdfValueComparatorTest) {

Y_UNIT_TEST(PrimitivesEqual) {
    AssertUnboxedValueElementEqual(TUnboxedValuePod(i64(42)), i64(42));
    AssertUnboxedValueElementEqual(TUnboxedValuePod(i32(-7)), i32(-7));
    AssertUnboxedValueElementEqual(TUnboxedValuePod(ui32(100U)), ui32(100U));
    AssertUnboxedValueElementEqual(TUnboxedValuePod(ui64(0U)), ui64(0U));
    AssertUnboxedValueElementEqual(TUnboxedValuePod(double(3.14)), double(3.14));
    AssertUnboxedValueElementEqual(TUnboxedValuePod(float(1.5F)), float(1.5F));
    AssertUnboxedValueElementEqual(TUnboxedValuePod(true), true);
    AssertUnboxedValueElementEqual(TUnboxedValuePod(false), false);
}

Y_UNIT_TEST(PrimitivesNotEqual) {
    UNIT_ASSERT(!CompareValues(TUnboxedValuePod(i64(42)), i64(43)));
    UNIT_ASSERT(!CompareValues(TUnboxedValuePod(i32(0)), i32(1)));
    UNIT_ASSERT(!CompareValues(TUnboxedValuePod(true), false));
    UNIT_ASSERT(!CompareValues(TUnboxedValuePod(double(1.0)), double(2.0)));
}

Y_UNIT_TEST(InvalidBoolByte) {
    UNIT_ASSERT_EXCEPTION_CONTAINS(AssertUnboxedValueElementEqual(TUnboxedValuePod(ui8(2)), true), yexception, "Invalid Bool byte: 2");
    UNIT_ASSERT_EXCEPTION_CONTAINS(AssertUnboxedValueElementEqual(TBlockItem(ui8(2)), true), yexception, "Invalid Bool byte: 2");
}

Y_UNIT_TEST(StringEqual) {
    AssertUnboxedValueElementEqual(TUnboxedValue::Embedded("hello"), TString("hello"));
    AssertUnboxedValueElementEqual(TUnboxedValue::Embedded(""), TString(""));
    AssertUnboxedValueElementEqual(TUnboxedValue::Embedded("abc"), TString("abc"));
}

Y_UNIT_TEST(StringNotEqual) {
    UNIT_ASSERT(!CompareValues(TUnboxedValue::Embedded("hello"), TString("world")));
    UNIT_ASSERT(!CompareValues(TUnboxedValue::Embedded("abc"), TString("ab")));
    UNIT_ASSERT(!CompareValues(TUnboxedValue::Embedded(""), TString("x")));
}

Y_UNIT_TEST(StringBufEqual) {
    AssertUnboxedValueElementEqual(TUnboxedValue::Embedded("hello"), TStringBuf("hello"));
    AssertUnboxedValueElementEqual(TUnboxedValue::Embedded(""), TStringBuf(""));
    AssertUnboxedValueElementEqual(TUnboxedValue::Embedded("abc"), TStringBuf("abc"));
}

Y_UNIT_TEST(StringBufNotEqual) {
    UNIT_ASSERT(!CompareValues(TUnboxedValue::Embedded("hello"), TStringBuf("world")));
    UNIT_ASSERT(!CompareValues(TUnboxedValue::Embedded("abc"), TStringBuf("ab")));
    UNIT_ASSERT(!CompareValues(TUnboxedValue::Embedded(""), TStringBuf("x")));
}

Y_UNIT_TEST(MaybeNothing) {
    TUnboxedValuePod nothing;
    AssertUnboxedValueElementEqual(nothing, TMaybe<i32>{});
    AssertUnboxedValueElementEqual(nothing, TMaybe<TString>{});
    UNIT_ASSERT(!CompareValues(nothing, TMaybe<i32>{42}));
}

Y_UNIT_TEST(MaybeDefined) {
    TUnboxedValuePod opt = TUnboxedValuePod(i32(42)).MakeOptional();
    AssertUnboxedValueElementEqual(opt, TMaybe<i32>{42});
    UNIT_ASSERT(!CompareValues(opt, TMaybe<i32>{}));
    UNIT_ASSERT(!CompareValues(opt, TMaybe<i32>{43}));
}

Y_UNIT_TEST(MaybeDefinedString) {
    TUnboxedValue str = TUnboxedValue::Embedded("hi");
    TUnboxedValuePod opt = str.MakeOptional();
    AssertUnboxedValueElementEqual(opt, TMaybe<TString>{"hi"});
    UNIT_ASSERT(!CompareValues(opt, TMaybe<TString>{"bye"}));
    UNIT_ASSERT(!CompareValues(opt, TMaybe<TString>{}));
}

Y_UNIT_TEST(MaybeNested) {
    TUnboxedValuePod inner = TUnboxedValuePod(i32(7)).MakeOptional();
    TUnboxedValuePod outer = inner.MakeOptional();
    AssertUnboxedValueElementEqual(outer, TMaybe<TMaybe<i32>>{TMaybe<i32>{7}});
    UNIT_ASSERT(!CompareValues(outer, TMaybe<TMaybe<i32>>{TMaybe<i32>{}}));
    UNIT_ASSERT(!CompareValues(outer, TMaybe<TMaybe<i32>>{}));
}

Y_UNIT_TEST(MaybeNestedSecondLevel) {
    TUnboxedValuePod value = TUnboxedValuePod().MakeOptional();
    AssertUnboxedValueElementEqual(value, TMaybe<TMaybe<i32>>{TMaybe<i32>{}});
    UNIT_ASSERT(!CompareValues(value, TMaybe<TMaybe<i32>>{TMaybe<i32>{7}}));
    UNIT_ASSERT(!CompareValues(value, TMaybe<TMaybe<i32>>{}));
}

Y_UNIT_TEST(OptionalNull) {
    const TMaybe<NTest::TSingularNull> present{NTest::TSingularNull{}};
    AssertUnboxedValueElementEqual(TUnboxedValuePod().MakeOptional(), present);
    UNIT_ASSERT(!CompareValues(TUnboxedValuePod(), present));
    UNIT_ASSERT_EXCEPTION_CONTAINS(AssertUnboxedValueElementEqual(TUnboxedValuePod(true), NTest::TSingularNull{}), yexception, "Expected Null");
}

Y_UNIT_TEST(OptionalPgInt) {
    AssertUnboxedValueElementEqual(TUnboxedValuePod(i32(-1)), NTest::TPgInt(-1));
    AssertUnboxedValueElementEqual(TUnboxedValuePod(), NTest::TPgInt{});
    UNIT_ASSERT(!CompareValues(TUnboxedValuePod(i32(0)), NTest::TPgInt{}));
    const TMaybe<NTest::TPgInt> present{NTest::TPgInt{}};
    AssertUnboxedValueElementEqual(TUnboxedValuePod().MakeOptional(), present);
    UNIT_ASSERT(!CompareValues(TUnboxedValuePod(), present));
}

Y_UNIT_TEST(TaggedOptional) {
    using TTagged = NTest::TTagged<TMaybe<TStringBuf>, NTest::ETag::A>;
    AssertUnboxedValueElementEqual(TUnboxedValue::Embedded("value"), TTagged{TMaybe<TStringBuf>{"value"}});
    AssertUnboxedValueElementEqual(TUnboxedValuePod(), TTagged{});
    UNIT_ASSERT(!CompareValues(TUnboxedValue::Embedded(""), TTagged{}));
}

Y_UNIT_TEST(StructVariantUsesSortedMemberNames) {
    using TLast = NTest::TStructMember<"z", TStringBuf>;
    using TFirst = NTest::TStructMember<"a", TStringBuf>;
    using TVariant = NTest::TStructVariant<TLast, TFirst>;
    auto first = MakeVariant(0, TUnboxedValue::Embedded("same"));
    auto last = MakeVariant(1, TUnboxedValue::Embedded("same"));
    AssertUnboxedValueElementEqual(first, TVariant{TFirst{"same"}});
    AssertUnboxedValueElementEqual(last, TVariant{TLast{"same"}});
    UNIT_ASSERT(!CompareValues(first, TVariant{TLast{"same"}}));
    UNIT_ASSERT(!CompareValues(last, TVariant{TLast{"other"}}));
    UNIT_ASSERT_EXCEPTION_CONTAINS(AssertUnboxedValueElementEqual(MakeVariant(2, TUnboxedValuePod()), TVariant{}), yexception, "Variant index out of range: 2");
}

Y_UNIT_TEST(TupleEqual) {
    auto tuple = MakeTuple({TUnboxedValuePod(i32(1)), TUnboxedValue::Embedded("x")});
    AssertUnboxedValueElementEqual(tuple, std::tuple{i32(1), TString("x")});
}

Y_UNIT_TEST(TupleNotEqual) {
    auto tuple = MakeTuple({TUnboxedValuePod(i32(1)), TUnboxedValue::Embedded("x")});
    UNIT_ASSERT(!CompareValues(tuple, std::tuple{i32(2), TString("x")}));
    UNIT_ASSERT(!CompareValues(tuple, std::tuple{i32(1), TString("y")}));
}

Y_UNIT_TEST(TupleNested) {
    auto inner = MakeTuple({TUnboxedValuePod(i32(5)), TUnboxedValuePod(true)});
    auto outer = MakeTuple({inner, TUnboxedValue::Embedded("z")});
    using TInner = std::tuple<i32, bool>;
    using TOuter = std::tuple<TInner, TString>;
    AssertUnboxedValueElementEqual(outer, TOuter{TInner{i32(5), true}, TString("z")});
    UNIT_ASSERT(!CompareValues(outer, TOuter{TInner{i32(5), false}, TString("z")}));
}

Y_UNIT_TEST(TupleWithMaybe) {
    TUnboxedValuePod opt = TUnboxedValuePod(i64(99)).MakeOptional();
    auto tuple = MakeTuple({opt, TUnboxedValuePod(i32(1))});
    AssertUnboxedValueElementEqual(tuple, std::tuple{TMaybe<i64>{99}, i32(1)});
    UNIT_ASSERT(!CompareValues(tuple, std::tuple{TMaybe<i64>{}, i32(1)}));
}

Y_UNIT_TEST(VariantFirstAlternative) {
    auto var = MakeVariant(0, TUnboxedValuePod(i32(42)));
    using TVar = std::variant<i32, TString>;
    AssertUnboxedValueElementEqual(var, TVar{i32(42)});
    UNIT_ASSERT(!CompareValues(var, TVar{TString("x")}));
}

Y_UNIT_TEST(VariantSecondAlternative) {
    auto var = MakeVariant(1, TUnboxedValue::Embedded("hello"));
    using TVar = std::variant<i32, TString>;
    AssertUnboxedValueElementEqual(var, TVar{TString("hello")});
    UNIT_ASSERT(!CompareValues(var, TVar{i32(0)}));
}

Y_UNIT_TEST(VariantWrongIndex) {
    auto var = MakeVariant(0, TUnboxedValuePod(i32(42)));
    using TVar = std::variant<i32, TString>;
    UNIT_ASSERT(!CompareValues(var, TVar{TString("42")}));
}

Y_UNIT_TEST(VariantThreeAlternatives) {
    auto var = MakeVariant(1, TUnboxedValuePod(double(3.14)));
    using TVar = std::variant<i32, double, TString>;
    AssertUnboxedValueElementEqual(var, TVar{double(3.14)});
    UNIT_ASSERT(!CompareValues(var, TVar{i32(0)}));
    UNIT_ASSERT(!CompareValues(var, TVar{TString("3.14")}));
}

Y_UNIT_TEST(VectorEqual) {
    auto list = MakeList({TUnboxedValuePod(i32(1)), TUnboxedValuePod(i32(2)), TUnboxedValuePod(i32(3))});
    AssertUnboxedValueElementEqual(list, TVector<i32>{1, 2, 3});
}

Y_UNIT_TEST(VectorNotEqual) {
    auto list = MakeList({TUnboxedValuePod(i32(1)), TUnboxedValuePod(i32(2))});
    UNIT_ASSERT(!CompareValues(list, TVector<i32>{1, 3}));
}

Y_UNIT_TEST(VectorTooShort) {
    auto list = MakeList({TUnboxedValuePod(i32(1))});
    UNIT_ASSERT(!CompareValues(list, TVector<i32>{1, 2}));
}

Y_UNIT_TEST(VectorTooLong) {
    auto list = MakeList({TUnboxedValuePod(i32(1)), TUnboxedValuePod(i32(2))});
    UNIT_ASSERT(!CompareValues(list, TVector<i32>{1}));
}

Y_UNIT_TEST(VectorEmpty) {
    auto list = MakeList({});
    AssertUnboxedValueElementEqual(list, TVector<i32>{});
    UNIT_ASSERT(!CompareValues(list, TVector<i32>{0}));
}

Y_UNIT_TEST(VectorOfStrings) {
    auto list = MakeList({TUnboxedValue::Embedded("foo"), TUnboxedValue::Embedded("bar")});
    AssertUnboxedValueElementEqual(list, TVector<TString>{"foo", "bar"});
    UNIT_ASSERT(!CompareValues(list, TVector<TString>{"foo", "baz"}));
}

Y_UNIT_TEST(VectorUnorderedEqual) {
    auto list = MakeList({TUnboxedValuePod(i32(3)), TUnboxedValuePod(i32(1)), TUnboxedValuePod(i32(2))});
    AssertUnboxedValueElementEqualUnordered(list, TVector<i32>{1, 2, 3});
}

Y_UNIT_TEST(VectorUnorderedEmpty) {
    auto list = MakeList({});
    AssertUnboxedValueElementEqualUnordered(list, TVector<i32>{});
}

Y_UNIT_TEST(VectorUnorderedWithDuplicates) {
    auto list = MakeList({TUnboxedValuePod(i32(1)), TUnboxedValuePod(i32(1)), TUnboxedValuePod(i32(2))});
    AssertUnboxedValueElementEqualUnordered(list, TVector<i32>{1, 2, 1});
    UNIT_ASSERT(!CompareValuesUnordered(list, TVector<i32>{1, 1, 1}));
}

Y_UNIT_TEST(VectorUnorderedDifferentMultiset) {
    auto list = MakeList({TUnboxedValuePod(i32(1)), TUnboxedValuePod(i32(2))});
    UNIT_ASSERT(!CompareValuesUnordered(list, TVector<i32>{1, 3}));
}

Y_UNIT_TEST(VectorUnorderedSizeMismatch) {
    auto list = MakeList({TUnboxedValuePod(i32(1))});
    UNIT_ASSERT(!CompareValuesUnordered(list, TVector<i32>{1, 1}));
}

Y_UNIT_TEST(VectorUnorderedOfStrings) {
    auto list = MakeList({TUnboxedValue::Embedded("bar"), TUnboxedValue::Embedded("foo")});
    AssertUnboxedValueElementEqualUnordered(list, TVector<TString>{"foo", "bar"});
}

Y_UNIT_TEST(VectorUnorderedNestedStillOrdered) {
    auto list = MakeList({
        MakeList({TUnboxedValuePod(i32(1)), TUnboxedValuePod(i32(2))}),
        MakeList({TUnboxedValuePod(i32(3)), TUnboxedValuePod(i32(4))}),
    });
    using TInner = TVector<i32>;
    AssertUnboxedValueElementEqualUnordered(list, TVector<TInner>{TInner{3, 4}, TInner{1, 2}});
    UNIT_ASSERT(!CompareValuesUnordered(list, TVector<TInner>{TInner{4, 3}, TInner{1, 2}}));
}

Y_UNIT_TEST(VectorOfMaybe) {
    auto list = MakeList({TUnboxedValuePod(i32(5)).MakeOptional(), TUnboxedValuePod()});
    AssertUnboxedValueElementEqual(list, TVector<TMaybe<i32>>{5, {}});
    UNIT_ASSERT(!CompareValues(list, TVector<TMaybe<i32>>{{}, 5}));
}

// TStringBuf (a view) nested inside a container: the converter must own the bytes internally
// (TConvertedValueType), since the per-element holder here is a single reused local variable
// that gets overwritten on every iteration — a bare view into it would show the wrong element.
Y_UNIT_TEST(VectorOfStringBuf) {
    auto list = MakeList({TUnboxedValue::Embedded("foo"), TUnboxedValue::Embedded("bar")});
    AssertUnboxedValueElementEqual(list, TVector<TStringBuf>{"foo", "bar"});
    UNIT_ASSERT(!CompareValues(list, TVector<TStringBuf>{"foo", "baz"}));
}

Y_UNIT_TEST(TupleOfStringBuf) {
    auto tuple = MakeTuple({TUnboxedValue::Embedded("x"), TUnboxedValue::Embedded("y")});
    AssertUnboxedValueElementEqual(tuple, std::tuple{TStringBuf("x"), TStringBuf("y")});
    UNIT_ASSERT(!CompareValues(tuple, std::tuple{TStringBuf("x"), TStringBuf("z")}));
}

Y_UNIT_TEST(MaybeOfStringBuf) {
    TUnboxedValuePod opt = TUnboxedValue::Embedded("hi").MakeOptional();
    AssertUnboxedValueElementEqual(opt, TMaybe<TStringBuf>{"hi"});
    UNIT_ASSERT(!CompareValues(opt, TMaybe<TStringBuf>{"bye"}));
}

Y_UNIT_TEST(VariantOfStringBuf) {
    auto var = MakeVariant(1, TUnboxedValue::Embedded("hello"));
    using TVar = std::variant<i32, TStringBuf>;
    AssertUnboxedValueElementEqual(var, TVar{TStringBuf("hello")});
    UNIT_ASSERT(!CompareValues(var, TVar{TStringBuf("world")}));
}

Y_UNIT_TEST(BlockItemPrimitives) {
    AssertUnboxedValueElementEqual(TBlockItem(i64(42)), i64(42));
    UNIT_ASSERT(!CompareValues(TBlockItem(i64(42)), i64(43)));
    AssertUnboxedValueElementEqual(TBlockItem(ui32(7U)), ui32(7U));
    AssertUnboxedValueElementEqual(TBlockItem(true), true);
    UNIT_ASSERT(!CompareValues(TBlockItem(false), true));
}

Y_UNIT_TEST(StreamViewEqual) {
    auto stream = MakeStream({TUnboxedValuePod(i32(1)), TUnboxedValuePod(i32(2)), TUnboxedValuePod(i32(3))});
    AssertUnboxedValueElementEqual(stream, TUnboxedValueComparatorStreamView<i32>({1, 2, 3}));
}

Y_UNIT_TEST(StreamViewNotEqual) {
    auto stream = MakeStream({TUnboxedValuePod(i32(1)), TUnboxedValuePod(i32(2))});
    UNIT_ASSERT(!CompareValues(stream, TUnboxedValueComparatorStreamView<i32>({1, 99})));
}

Y_UNIT_TEST(StreamViewTooShort) {
    auto stream = MakeStream({TUnboxedValuePod(i32(1))});
    UNIT_ASSERT(!CompareValues(stream, TUnboxedValueComparatorStreamView<i32>({1, 2})));
}

Y_UNIT_TEST(StreamViewTooLong) {
    auto stream = MakeStream({TUnboxedValuePod(i32(1)), TUnboxedValuePod(i32(2))});
    UNIT_ASSERT(!CompareValues(stream, TUnboxedValueComparatorStreamView<i32>({1})));
}

Y_UNIT_TEST(StreamViewEmpty) {
    auto stream = MakeStream({});
    AssertUnboxedValueElementEqual(stream, TUnboxedValueComparatorStreamView<i32>({}));
}

Y_UNIT_TEST(StreamViewOfTuples) {
    using TRow = std::tuple<i32, TString>;
    auto stream = MakeStream({
        MakeTuple({TUnboxedValuePod(i32(7)), TUnboxedValue::Embedded("A")}),
        MakeTuple({TUnboxedValuePod(i32(1)), TUnboxedValue::Embedded("D")}),
    });
    TVector<TRow> expected = {TRow{i32(7), TString("A")}, TRow{i32(1), TString("D")}};
    AssertUnboxedValueElementEqual(stream, TUnboxedValueComparatorStreamView<TRow>(expected));
}

Y_UNIT_TEST(StructEqual) {
    auto structUnboxedValue = MakeStruct({TUnboxedValuePod(ui32(42)), TUnboxedValue::Embedded("hello")});
    AssertUnboxedValueElementEqual(structUnboxedValue,
                                   NTest::TStructType<
                                       NTest::TStructMember<"value", TStringBuf>,
                                       NTest::TStructMember<"key", ui32>>{{{"hello"}, {ui32(42)}}});
    AssertUnboxedValueElementEqual(structUnboxedValue,
                                   NTest::TStructType<
                                       NTest::TStructMember<"key", ui32>,
                                       NTest::TStructMember<"value", TStringBuf>>{{{ui32(42)}, {TStringBuf("hello")}}});
}

Y_UNIT_TEST(StructNotEqual) {
    auto structUnboxedValue = MakeStruct({TUnboxedValuePod(ui32(42)), TUnboxedValue::Embedded("hello")});
    UNIT_ASSERT(!CompareValues(structUnboxedValue,
                               NTest::TStructType<
                                   NTest::TStructMember<"value", TStringBuf>,
                                   NTest::TStructMember<"key", ui32>>{{{"hello"}, {ui32(7)}}}));
    UNIT_ASSERT(!CompareValues(structUnboxedValue,
                               NTest::TStructType<
                                   NTest::TStructMember<"key", ui32>,
                                   NTest::TStructMember<"value", TStringBuf>>{{{ui32(42)}, {TStringBuf("world")}}}));
}

Y_UNIT_TEST(StructWithMaybe) {
    auto structUnboxedValue = MakeStruct({TUnboxedValuePod(i64(99)).MakeOptional(), TUnboxedValuePod()});
    AssertUnboxedValueElementEqual(structUnboxedValue,
                                   NTest::TStructType<
                                       NTest::TStructMember<"a", TMaybe<i64>>,
                                       NTest::TStructMember<"b", TMaybe<i32>>>{{{TMaybe<i64>{99}}, {TMaybe<i32>{}}}});
}

// TGUID (16 bytes) doesn't fit TUnboxedValuePod's embedded buffer (14 bytes), so these use
// TBlockItem's raw-pointer string constructor, which has no size limit, to hold the bytes.
Y_UNIT_TEST(GuidEqual) {
    TGUID guid{.dw = {1, 2, 3, 4}};
    TBlockItem item(TStringRef(reinterpret_cast<const char*>(&guid), sizeof(TGUID)));
    AssertUnboxedValueElementEqual(item, guid);
}

Y_UNIT_TEST(GuidNotEqual) {
    TGUID guid{.dw = {1, 2, 3, 4}};
    TGUID other{.dw = {9, 0, 0, 0}};
    TBlockItem item(TStringRef(reinterpret_cast<const char*>(&guid), sizeof(TGUID)));
    UNIT_ASSERT(!CompareValues(item, other));
}

Y_UNIT_TEST(DyNumberEqual) {
    const auto bytes = *NKikimr::NDyNumber::ParseDyNumberString("1.5");
    TBlockItem item{TStringRef(bytes)};
    AssertUnboxedValueElementEqual(item, NTest::TTestDyNumber("1.5"));
    AssertUnboxedValueElementEqual(item, NTest::TTestDyNumber("1.50"));
}

Y_UNIT_TEST(DyNumberDifferentEncoding) {
    const NTest::TTestDyNumber expected("150e2");
    auto padded = expected.ToBytes();
    padded.push_back('\0');
    UNIT_ASSERT(NKikimr::NDyNumber::IsValidDyNumber(padded));
    UNIT_ASSERT(!CompareValues(TBlockItem{TStringRef(padded)}, expected));
}

Y_UNIT_TEST(DyNumberNotEqual) {
    const auto bytes = *NKikimr::NDyNumber::ParseDyNumberString("1.5");
    TBlockItem item{TStringRef(bytes)};
    UNIT_ASSERT(!CompareValues(item, NTest::TTestDyNumber("2.5")));
}

} // Y_UNIT_TEST_SUITE(TUdfValueComparatorTest)

} // namespace
} // namespace NYql::NUdf
