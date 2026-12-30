#include "dq_arrow_helpers.h"

#include <memory>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/array_binary.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/array_nested.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/array_primitive.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/type_fwd.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/builder.h>
#include <util/string/hex.h>
#include <util/system/yassert.h>

#include <ydb/library/yverify_stream/yverify_stream.h>

#include <yql/essentials/minikql/computation/mkql_block_reader.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/computation/mkql_value_builder.h>
#include <yql/essentials/minikql/mkql_node.h>
#include <yql/essentials/minikql/mkql_string_util.h>
#include <yql/essentials/minikql/mkql_type_ops.h>
#include <yql/essentials/public/udf/arrow/defs.h>
#include <yql/essentials/public/udf/udf_data_type.h>
#include <yql/essentials/public/udf/udf_string_ref.h>
#include <yql/essentials/public/udf/udf_type_ops.h>
#include <yql/essentials/public/udf/udf_value.h>

using namespace NKikimr::NMiniKQL;
using namespace NYql::NArrow;
using namespace NYql;

namespace {

NUdf::TUnboxedValue GetValueOfBasicType(TType* type, ui64 value) {
    Y_ABORT_UNLESS(type->GetKind() == TType::EKind::Data);
    auto dataType = static_cast<const TDataType*>(type);
    auto slot = *dataType->GetDataSlot().Get();
    switch(slot) {
        case NUdf::EDataSlot::Bool:
            return NUdf::TUnboxedValuePod(static_cast<bool>(value % 2 == 0));
        case NUdf::EDataSlot::Int8:
            return NUdf::TUnboxedValuePod(static_cast<i8>(-(value % 126)));
        case NUdf::EDataSlot::Uint8:
            return NUdf::TUnboxedValuePod(static_cast<ui8>(value % 255));
        case NUdf::EDataSlot::Int16:
            return NUdf::TUnboxedValuePod(static_cast<i16>(-(value % ((1 << 15) - 1))));
        case NUdf::EDataSlot::Uint16:
            return NUdf::TUnboxedValuePod(static_cast<ui16>(value % (1 << 16)));
        case NUdf::EDataSlot::Int32:
            return NUdf::TUnboxedValuePod(static_cast<i32>(-(value % ((1ULL << 31) - 1))));
        case NUdf::EDataSlot::Uint32:
            return NUdf::TUnboxedValuePod(static_cast<ui32>(value % (1 << 31)));
        case NUdf::EDataSlot::Int64:
            return NUdf::TUnboxedValuePod(static_cast<i64>(- (value / 2)));
        case NUdf::EDataSlot::Uint64:
            return NUdf::TUnboxedValuePod(static_cast<ui64>(value));
        case NUdf::EDataSlot::Float:
            return NUdf::TUnboxedValuePod(static_cast<float>(value) / 1234);
        case NUdf::EDataSlot::Double:
            return NUdf::TUnboxedValuePod(static_cast<double>(value) / 12345);
        case NUdf::EDataSlot::TzDate: {
            auto ret = NUdf::TUnboxedValuePod(static_cast<ui16>(value % NUdf::MAX_DATE));
            ret.SetTimezoneId(NKikimr::NMiniKQL::GetTimezoneId("Europe/Moscow"));
            return ret;
        }
        case NUdf::EDataSlot::TzDatetime: {
            auto ret = NUdf::TUnboxedValuePod(static_cast<ui32>(value % NUdf::MAX_DATETIME));
            ret.SetTimezoneId(NKikimr::NMiniKQL::GetTimezoneId("Asia/Omsk"));
            return ret;
        }
        case NUdf::EDataSlot::TzTimestamp: {
            auto ret = NUdf::TUnboxedValuePod(static_cast<ui64>(value % NUdf::MAX_TIMESTAMP));
            ret.SetTimezoneId(NKikimr::NMiniKQL::GetTimezoneId("Europe/Tallinn"));
            return ret;
        }
        case NUdf::EDataSlot::TzDate32: {
            auto ret = NUdf::TUnboxedValuePod(static_cast<i32>(value % NUdf::MAX_DATE32));
            ret.SetTimezoneId(NKikimr::NMiniKQL::GetTimezoneId("US/Eastern"));
            return ret;
        }
        case NUdf::EDataSlot::TzDatetime64: {
            auto ret = NUdf::TUnboxedValuePod(static_cast<i64>(value % NUdf::MAX_DATETIME64));
            ret.SetTimezoneId(NKikimr::NMiniKQL::GetTimezoneId("America/Nuuk"));
            return ret;
        }
        case NUdf::EDataSlot::TzTimestamp64: {
            auto ret = NUdf::TUnboxedValuePod(static_cast<i64>(value % NUdf::MAX_TIMESTAMP64));
            ret.SetTimezoneId(NKikimr::NMiniKQL::GetTimezoneId("Atlantic/Faroe"));
            return ret;
        }
        default:
            Y_ABORT("Not implemented creation value for such type");
    }
}

ui64 GetScalarDatumSize(const arrow::Datum& datum) {
    UNIT_ASSERT_C(datum.is_scalar(), "Expected scalar datum");
    return NUdf::GetSizeOfArrayDataInBytes(*ARROW_RESULT(arrow::MakeArrayFromScalar(*datum.scalar(), 1))->data());
}

struct TBlockColumn {
    using TPtr = std::shared_ptr<TBlockColumn>;

    arrow::Datum Datum;
    TBlockType* Type;
    std::unique_ptr<IBlockReader> BlockReader;
    ui64 Size = 0;
};

struct TBlockValue {
    TUnboxedValueVector Values;
    std::vector<std::unique_ptr<IBlockReader>> BlockReaders;
    const TMultiType* Type;
    ui64 ArraysSize = 0;
    ui64 ScalarsSize = 0;
};

struct TTestContext {
    TScopedAlloc Alloc;
    TTypeEnvironment TypeEnv;
    TMemoryUsageHolder MemInfo;
    THolderFactory HolderFactory;
    TDefaultValueBuilder Vb;
    ui16 VariantSize = 0;

    // Used to create LargeVariantType
    TVector<TType*> BasicTypes = {
        TDataType::Create(NUdf::TDataType<bool>::Id, TypeEnv),
        TDataType::Create(NUdf::TDataType<i8>::Id, TypeEnv),
        TDataType::Create(NUdf::TDataType<ui8>::Id, TypeEnv),
        TDataType::Create(NUdf::TDataType<i16>::Id, TypeEnv),
        TDataType::Create(NUdf::TDataType<ui16>::Id, TypeEnv),
        TDataType::Create(NUdf::TDataType<i32>::Id, TypeEnv),
        TDataType::Create(NUdf::TDataType<ui32>::Id, TypeEnv),
        TDataType::Create(NUdf::TDataType<i64>::Id, TypeEnv),
        TDataType::Create(NUdf::TDataType<ui64>::Id, TypeEnv),
        TDataType::Create(NUdf::TDataType<float>::Id, TypeEnv),
        TDataType::Create(NUdf::TDataType<double>::Id, TypeEnv),
        TDataType::Create(NUdf::TDataType<NUdf::TTzDate>::Id, TypeEnv),
        TDataType::Create(NUdf::TDataType<NUdf::TTzDatetime>::Id, TypeEnv),
        TDataType::Create(NUdf::TDataType<NUdf::TTzTimestamp>::Id, TypeEnv),
        TDataType::Create(NUdf::TDataType<NUdf::TTzDate32>::Id, TypeEnv),
        TDataType::Create(NUdf::TDataType<NUdf::TTzDatetime64>::Id, TypeEnv),
        TDataType::Create(NUdf::TDataType<NUdf::TTzTimestamp64>::Id, TypeEnv)
    };

    TTestContext()
        : Alloc(__LOCATION__)
        , TypeEnv(Alloc)
        , MemInfo("TestMem")
        , HolderFactory(Alloc.Ref(), MemInfo)
        , Vb(HolderFactory)
    {
    }

    TType* GetStructType() {
        TStructMember members[3] = {
            {"s", TDataType::Create(NUdf::TDataType<char*>::Id, TypeEnv)},
            {"x", TDataType::Create(NUdf::TDataType<i32>::Id, TypeEnv)},
            {"y", TDataType::Create(NUdf::TDataType<ui64>::Id, TypeEnv)}
        };
        return TStructType::Create(3, members, TypeEnv);
    }

    TUnboxedValueVector CreateStructs(ui32 quantity) {
        TUnboxedValueVector values;
        for (ui32 value = 0; value < quantity; ++value) {
            NUdf::TUnboxedValue* items;
            auto structValue = Vb.NewArray(3, items);
            std::string string = TStringBuilder() << value;
            items[0] = MakeString(NUdf::TStringRef(string.data(), string.size()));
            items[1] = NUdf::TUnboxedValuePod(static_cast<i32>(-value));
            items[2] = NUdf::TUnboxedValuePod((ui64) (value * value));
            values.emplace_back(std::move(structValue));
        }
        return values;
    }

    TType* GetTupleType() {
        TType* members[3] = {
            TDataType::Create(NUdf::TDataType<bool>::Id, TypeEnv),
            TDataType::Create(NUdf::TDataType<i8>::Id, TypeEnv),
            TDataType::Create(NUdf::TDataType<ui8>::Id, TypeEnv)
        };
        return TTupleType::Create(3, members, TypeEnv);
    }

    TUnboxedValueVector CreateTuples(ui32 quantity) {
        NKikimr::NMiniKQL::TUnboxedValueVector values;
        for (ui32 value = 0; value < quantity; ++value) {
            auto array = NArrow::MakeArray(values, GetTupleType());
            auto str = NArrow::SerializeArray(array);
            NUdf::TUnboxedValue* items;
            auto tupleValue = Vb.NewArray(3, items);
            items[0] = NUdf::TUnboxedValuePod(value % 3 == 0);
            items[1] = NUdf::TUnboxedValuePod(static_cast<i8>(-value));
            items[2] = NUdf::TUnboxedValuePod(static_cast<ui8>(value));
            values.push_back(std::move(tupleValue));
        }
        return values;
    }

    TType* GetDictUtf8ToIntervalType() {
        TType* keyType = TDataType::Create(NUdf::TDataType<NUdf::TUtf8>::Id, TypeEnv);
        TType* payloadType = TDataType::Create(NUdf::TDataType<NUdf::TInterval>::Id, TypeEnv);
        return TDictType::Create(keyType, payloadType, TypeEnv);
    }

    TUnboxedValueVector CreateDictUtf8ToInterval(ui32 quantity) {
        NKikimr::NMiniKQL::TUnboxedValueVector values;
        auto dictType = GetDictUtf8ToIntervalType();
        for (ui32 value = 0; value < quantity; ++value) {
            auto dictBuilder = Vb.NewDict(dictType, 0);
            for (ui32 i = 0; i < value * value; ++i) {
                std::string string = TStringBuilder() << "This is a long string #" << i;
                NUdf::TUnboxedValue key = MakeString(NUdf::TStringRef(string.data(), string.size()));
                NUdf::TUnboxedValue payload = NUdf::TUnboxedValuePod(static_cast<i64>(value * i));
                dictBuilder->Add(std::move(key), std::move(payload));
            }
            auto dictValue = dictBuilder->Build();
            values.emplace_back(std::move(dictValue));
        }
        return values;
    }

    TType* GetListOfJsonsType() {
        TType* itemType = TDataType::Create(NUdf::TDataType<NUdf::TJson>::Id, TypeEnv);
        return TListType::Create(itemType, TypeEnv);
    }

    TUnboxedValueVector CreateListOfJsons(ui32 quantity) {
        TUnboxedValueVector values;
        for (ui64 value = 0; value < quantity; ++value) {
            TUnboxedValueVector items;
            items.reserve(value);
            for (ui64 i = 0; i < value; ++i) {
                std::string json = TStringBuilder() << "{'item':" << i << "}";
                items.push_back(MakeString(NUdf::TStringRef(json.data(), json.size())));
            }
            auto listValue = Vb.NewList(items.data(), value);
            values.emplace_back(std::move(listValue));
        }
        return values;
    }

    TType* GetOptionalListOfOptional() {
        TType* itemType = TOptionalType::Create(TDataType::Create(NUdf::TDataType<i32>::Id, TypeEnv), TypeEnv);
        return TOptionalType::Create(TListType::Create(itemType, TypeEnv), TypeEnv);
    }

    TUnboxedValueVector CreateOptionalListOfOptional(ui32 quantity) {
        TUnboxedValueVector values;
        for (ui64 value = 0; value < quantity; ++value) {
            if (value % 2 == 0) {
                values.emplace_back(NUdf::TUnboxedValuePod());
                continue;
            }

            TUnboxedValueVector items;
            items.reserve(value);
            for (ui64 i = 0; i < value; ++i) {
                NUdf::TUnboxedValue item = ((value + i) % 2 == 0) ? NUdf::TUnboxedValuePod() : NUdf::TUnboxedValuePod(i);
                items.push_back(std::move(item).MakeOptional());
            }

            auto listValue = Vb.NewList(items.data(), value);
            values.emplace_back(std::move(listValue).MakeOptional());
        }
        return values;
    }

    TType* GetVariantOverStructType() {
        TStructMember members[4] = {
            {"0_yson", TDataType::Create(NUdf::TDataType<NUdf::TYson>::Id, TypeEnv)},
            {"1_json-document", TDataType::Create(NUdf::TDataType<NUdf::TJsonDocument>::Id, TypeEnv)},
            {"2_uuid", TDataType::Create(NUdf::TDataType<NUdf::TUuid>::Id, TypeEnv)},
            {"3_float", TDataType::Create(NUdf::TDataType<float>::Id, TypeEnv)}
        };
        auto structType = TStructType::Create(4, members, TypeEnv);
        return TVariantType::Create(structType, TypeEnv);
    }

    TUnboxedValueVector CreateVariantOverStruct(ui32 quantity) {
        TUnboxedValueVector values;
        for (ui64 value = 0; value < quantity; ++value) {
            auto typeIndex = value % 4;
            NUdf::TUnboxedValue item;
            if (typeIndex == 0) {
                std::string data = TStringBuilder() << "{value=" << value << "}";
                item = MakeString(NUdf::TStringRef(data.data(), data.size()));
            } else if (typeIndex == 1) {
                std::string data = TStringBuilder() << "{value:" << value << "}";
                item = MakeString(NUdf::TStringRef(data.data(), data.size()));
            } else if (typeIndex == 2) {
                std::string sample = "7856341212905634789012345678901";
                std::string data = TStringBuilder() << HexDecode(sample + static_cast<char>('0' + (value % 10)));
                item = MakeString(NUdf::TStringRef(data.data(), data.size()));
            } else if (typeIndex == 3) {
                item = NUdf::TUnboxedValuePod(static_cast<float>(value) / 4);
            }
            auto wrapped = Vb.NewVariant(typeIndex, std::move(item));
            values.push_back(std::move(wrapped));
        }
        return values;
    }

    TType* GetOptionalVariantOverStructType() {
        return TOptionalType::Create(GetVariantOverStructType(), TypeEnv);
    }

    TUnboxedValueVector CreateOptionalVariantOverStruct(ui32 quantity) {
        TUnboxedValueVector values;
        for (ui64 value = 0; value < quantity; ++value) {
            auto typeIndex = value % 4;
            NUdf::TUnboxedValue item;

            if (value % 2 == 0) {
                values.push_back(NUdf::TUnboxedValuePod());
                continue;
            }

            if (typeIndex == 0) {
                std::string data = TStringBuilder() << "{value=" << value << "}";
                item = MakeString(NUdf::TStringRef(data.data(), data.size()));
            } else if (typeIndex == 1) {
                std::string data = TStringBuilder() << "{value:" << value << "}";
                item = MakeString(NUdf::TStringRef(data.data(), data.size()));
            } else if (typeIndex == 2) {
                std::string sample = "7856341212905634789012345678901";
                std::string data = TStringBuilder() << HexDecode(sample + static_cast<char>('0' + (value % 10)));
                item = MakeString(NUdf::TStringRef(data.data(), data.size()));
            } else if (typeIndex == 3) {
                item = NUdf::TUnboxedValuePod(static_cast<float>(value) / 4);
            }
            auto wrapped = Vb.NewVariant(typeIndex, std::move(item)).MakeOptional();
            values.push_back(std::move(wrapped));
        }
        return values;
    }

    TType* GetDoubleOptionalVariantOverStructType() {
        return TOptionalType::Create(GetOptionalVariantOverStructType(), TypeEnv);
    }

    TUnboxedValueVector CreateDoubleOptionalVariantOverStruct(ui32 quantity) {
        TUnboxedValueVector values;
        for (ui64 value = 0; value < quantity; ++value) {
            auto typeIndex = value % 4;
            NUdf::TUnboxedValue item;

            if (value % 3 == 0) {
                if (typeIndex == 0) {
                    std::string data = TStringBuilder() << "{value=" << value << "}";
                    item = MakeString(NUdf::TStringRef(data.data(), data.size()));
                } else if (typeIndex == 1) {
                    std::string data = TStringBuilder() << "{value:" << value << "}";
                    item = MakeString(NUdf::TStringRef(data.data(), data.size()));
                } else if (typeIndex == 2) {
                    std::string sample = "7856341212905634789012345678901";
                    std::string data = TStringBuilder() << HexDecode(sample + static_cast<char>('0' + (value % 10)));
                    item = MakeString(NUdf::TStringRef(data.data(), data.size()));
                } else if (typeIndex == 3) {
                    item = NUdf::TUnboxedValuePod(static_cast<float>(value) / 4);
                }

                item = Vb.NewVariant(typeIndex, std::move(item)).MakeOptional();
            } else {
                item = NUdf::TUnboxedValuePod();
            }

            if (value % 3 != 2) {
                item = item.MakeOptional();
            }

            values.push_back(std::move(item));
        }
        return values;
    }

    TType* GetVariantOverTupleWithOptionalsType() {
        TType* members[5] = {
            TDataType::Create(NUdf::TDataType<bool>::Id, TypeEnv),
            TDataType::Create(NUdf::TDataType<i16>::Id, TypeEnv),
            TDataType::Create(NUdf::TDataType<ui16>::Id, TypeEnv),
            TDataType::Create(NUdf::TDataType<i32>::Id, TypeEnv),
            TOptionalType::Create(TDataType::Create(NUdf::TDataType<ui32>::Id, TypeEnv), TypeEnv)
        };
        auto tupleType = TTupleType::Create(5, members, TypeEnv);
        return TVariantType::Create(tupleType, TypeEnv);
    }

    TUnboxedValueVector CreateVariantOverTupleWithOptionals(ui32 quantity) {
        NKikimr::NMiniKQL::TUnboxedValueVector values;
        for (ui64 value = 0; value < quantity; ++value) {
            auto typeIndex = value % 5;
            NUdf::TUnboxedValue item;
            if (typeIndex == 0) {
                item = NUdf::TUnboxedValuePod(value % 3 == 0);
            } else if (typeIndex == 1) {
                item = NUdf::TUnboxedValuePod(static_cast<i16>(-value));
            } else if (typeIndex == 2) {
                item = NUdf::TUnboxedValuePod(static_cast<ui16>(value));
            } else if (typeIndex == 3) {
                item = NUdf::TUnboxedValuePod(static_cast<i32>(-value));
            } else if (typeIndex == 4) {
                NUdf::TUnboxedValue innerItem;
                innerItem = value % 2 == 0
                            ? NUdf::TUnboxedValuePod(static_cast<i32>(value))
                            : NUdf::TUnboxedValuePod();
                item = innerItem.MakeOptional();
            }
            auto wrapped = Vb.NewVariant(typeIndex, std::move(item));
            values.emplace_back(std::move(wrapped));
        }
        return values;
    }

    TType* GetOptionalVariantOverTupleWithOptionalsType() {
        return TOptionalType::Create(GetVariantOverTupleWithOptionalsType(), TypeEnv);
    }

    TUnboxedValueVector CreateOptionalVariantOverTupleWithOptionals(ui32 quantity) {
        NKikimr::NMiniKQL::TUnboxedValueVector values;
        for (ui64 value = 0; value < quantity; ++value) {

            if (value % 2 == 0) {
                values.push_back(NUdf::TUnboxedValuePod());
                continue;
            }

            auto typeIndex = value % 5;
            NUdf::TUnboxedValue item;
            if (typeIndex == 0) {
                item = NUdf::TUnboxedValuePod(value % 3 == 0);
            } else if (typeIndex == 1) {
                item = NUdf::TUnboxedValuePod(static_cast<i16>(-value));
            } else if (typeIndex == 2) {
                item = NUdf::TUnboxedValuePod(static_cast<ui16>(value));
            } else if (typeIndex == 3) {
                item = NUdf::TUnboxedValuePod(static_cast<i32>(-value));
            } else if (typeIndex == 4) {
                NUdf::TUnboxedValue innerItem;
                innerItem = value % 2 == 0
                            ? NUdf::TUnboxedValuePod(static_cast<i32>(value))
                            : NUdf::TUnboxedValuePod();
                item = innerItem.MakeOptional();
            }
            auto wrapped = Vb.NewVariant(typeIndex, std::move(item)).MakeOptional();
            values.emplace_back(std::move(wrapped));
        }
        return values;
    }

    TType* GetDoubleOptionalVariantOverTupleWithOptionalsType() {
        return TOptionalType::Create(GetOptionalVariantOverTupleWithOptionalsType(), TypeEnv);
    }

    TUnboxedValueVector CreateDoubleOptionalVariantOverTupleWithOptionals(ui32 quantity) {
        NKikimr::NMiniKQL::TUnboxedValueVector values;
        for (ui64 value = 0; value < quantity; ++value) {
            auto typeIndex = value % 5;
            NUdf::TUnboxedValue item;

            if (value % 3 == 0) {
                if (typeIndex == 0) {
                    item = NUdf::TUnboxedValuePod(value % 3 == 0);
                } else if (typeIndex == 1) {
                    item = NUdf::TUnboxedValuePod(static_cast<i16>(-value));
                } else if (typeIndex == 2) {
                    item = NUdf::TUnboxedValuePod(static_cast<ui16>(value));
                } else if (typeIndex == 3) {
                    item = NUdf::TUnboxedValuePod(static_cast<i32>(-value));
                } else if (typeIndex == 4) {
                    NUdf::TUnboxedValue innerItem;
                    innerItem = value % 2 == 0
                                ? NUdf::TUnboxedValuePod(static_cast<i32>(value))
                                : NUdf::TUnboxedValuePod();
                    item = innerItem.MakeOptional();
                }

                item = Vb.NewVariant(typeIndex, std::move(item));
            } else {
                item = NUdf::TUnboxedValuePod();
            }

            if (value % 3 != 2) {
                item = item.MakeOptional();
            }

            values.emplace_back(std::move(item));
        }
        return values;
    }

    TType* GetDictOptionalToTupleType() {
        TType* keyType = TOptionalType::Create(TDataType::Create(NUdf::TDataType<double>::Id, TypeEnv), TypeEnv);
        TType* members[2] = {
            TDataType::Create(NUdf::TDataType<i32>::Id, TypeEnv),
            TDataType::Create(NUdf::TDataType<ui32>::Id, TypeEnv),
        };
        TType* payloadType = TTupleType::Create(2, members, TypeEnv);
        return TDictType::Create(keyType, payloadType, TypeEnv);
    }

    TUnboxedValueVector CreateDictOptionalToTuple(ui32 quantity) {
        NKikimr::NMiniKQL::TUnboxedValueVector values;
        for (ui64 value = 0; value < quantity; ++value) {
            auto dictBuilder = Vb.NewDict(GetDictOptionalToTupleType(), 0);
            for (ui64 i = 0; i < value * value; ++i) {
                NUdf::TUnboxedValue key;
                if (i == 0) {
                    key = NUdf::TUnboxedValuePod();
                } else {
                    key = NUdf::TUnboxedValuePod(value / 4).MakeOptional();
                }
                NUdf::TUnboxedValue* items;
                auto payload = Vb.NewArray(2, items);
                items[0] = NUdf::TUnboxedValuePod(static_cast<i32>(-value));
                items[1] = NUdf::TUnboxedValuePod(static_cast<ui32>(value));
                dictBuilder->Add(std::move(key), std::move(payload));
            }
            auto dictValue = dictBuilder->Build();
            values.emplace_back(std::move(dictValue));
        }
        return values;
    }

    TType* GetOptionalOfOptionalType() {
        return TOptionalType::Create(
                   TOptionalType::Create(
                       TDataType::Create(NUdf::TDataType<i32>::Id, TypeEnv),
                       TypeEnv),
                   TypeEnv);
    }

    TUnboxedValueVector CreateOptionalOfOptional(ui32 quantity) {
        TUnboxedValueVector values;
        for (ui64 value = 0; value < quantity; ++value) {
            NUdf::TUnboxedValue element = value % 3 == 0
                                        ? NUdf::TUnboxedValuePod(value).MakeOptional()
                                        : NUdf::TUnboxedValuePod();
            if (value % 3 != 2) {
                element = element.MakeOptional();
            }
            values.emplace_back(std::move(element));
        }
        return values;
    }

    TType* GetLargeVariantType(const ui16 variantSize) {
        VariantSize = variantSize;
        TVector<TType*> tupleTypes;
        tupleTypes.reserve(variantSize);
        for (ui64 index = 0; index < variantSize; ++index) {
            TVector<TType*> selectedTypes;
            for (ui32 i = 0; i < BasicTypes.size(); ++i) {
                if ((index ^ i) % 5 >= 2) {
                    selectedTypes.push_back(BasicTypes[i]);
                }
            }
            tupleTypes.push_back(TTupleType::Create(selectedTypes.size(), selectedTypes.data(), TypeEnv));
        }
        auto tupleOfTuplesType = TTupleType::Create(variantSize, tupleTypes.data(), TypeEnv);
        return TVariantType::Create(tupleOfTuplesType, TypeEnv);
    }

    TUnboxedValueVector CreateLargeVariant(ui32 quantity) {
        TUnboxedValueVector values;
        for (ui64 index = 0; index < quantity; ++index) {
            NUdf::TUnboxedValue item;
            auto typeIndex = index % VariantSize;
            TUnboxedValueVector tupleItems;
            for (ui64 i = 0; i < BasicTypes.size(); ++i) {
                if ((typeIndex ^ i) % 5 >= 2) {
                    tupleItems.push_back(GetValueOfBasicType(BasicTypes[i], i));
                }
            }
            auto wrapped = Vb.NewVariant(typeIndex, HolderFactory.VectorAsArray(tupleItems));
            values.emplace_back(std::move(wrapped));
        }
        return values;
    }

    template <typename TDataSlot, typename TScalar>
    TBlockColumn::TPtr CreateBlockColumn(std::optional<ui64> numberRows, std::function<std::shared_ptr<arrow::Array>(ui64)> arrayBuilder, std::function<TScalar()> scalarFiller) {
        TBlockColumn result = {
            .Type = TBlockType::Create(TDataType::Create(NUdf::TDataType<TDataSlot>::Id, TypeEnv), numberRows ? TBlockType::EShape::Many : TBlockType::EShape::Scalar, TypeEnv)
        };

        if (numberRows) {
            result.Datum = arrayBuilder(*numberRows);
            result.BlockReader = MakeBlockReader(TTypeInfoHelper(), result.Type->GetItemType());
            result.Size = result.BlockReader->GetDataWeight(*result.Datum.array());
        } else {
            result.Datum = arrow::Datum(std::make_shared<TScalar>(scalarFiller()));
            result.Size = GetScalarDatumSize(result.Datum);
        }

        return std::make_shared<TBlockColumn>(std::move(result));
    }

    TBlockColumn::TPtr CreateStringBlockColumn(std::optional<ui64> numberRows) {
        return CreateBlockColumn<char*, arrow::StringScalar>(numberRows,
            [](ui64 rows) -> std::shared_ptr<arrow::Array> {
                constexpr ui32 poolSize = 8;
                constexpr ui32 strLen = 512;
                std::vector<TString> pool;
                pool.reserve(poolSize);
                for (ui32 i = 0; i < poolSize; ++i) {
                    pool.emplace_back(NUnitTest::RandomString(strLen, i));
                }
                arrow::StringBuilder builder;
                Y_ABORT_UNLESS(builder.Reserve(rows).ok());
                for (ui64 i = 0; i < rows; ++i) {
                    const TString& str = pool[i % poolSize];
                    Y_ABORT_UNLESS(builder.Append(str.data(), static_cast<arrow::StringBuilder::offset_type>(str.size())).ok());
                }
                return *builder.Finish();
            },
            [&]() {
                return arrow::StringScalar(TString(512, 'x'));
            });
    }

    TBlockColumn::TPtr CreateIntBlockColumn(std::optional<ui64> numberRows) {
        return CreateBlockColumn<i32, arrow::Int32Scalar>(numberRows,
            [](ui64 rows) -> std::shared_ptr<arrow::Array> {
                arrow::Int32Builder builder;
                Y_ABORT_UNLESS(builder.Reserve(rows).ok());
                for (ui64 i = 0; i < rows; ++i) {
                    Y_ABORT_UNLESS(builder.Append(static_cast<i32>(i)).ok());
                }
                return *builder.Finish();
            },
            [&]() {
                return arrow::Int32Scalar(0);
            });
    }

    TBlockValue ComposeBlockColumns(std::vector<TBlockColumn::TPtr> columns, ui64 numberRows) {
        TBlockValue result;
        std::vector<TType* const> columnTypes;
        result.Values.reserve(columns.size() + 1);
        result.BlockReaders.reserve(columns.size());
        columnTypes.reserve(columns.size() + 1);
        for (auto& column : columns) {
            if (column->Datum.is_scalar()) {
                result.ScalarsSize += column->Size;
            } else {
                result.ArraysSize += column->Size;
            }

            result.Values.emplace_back(HolderFactory.CreateArrowBlock(std::move(column->Datum), NYql::DefaultDatumTestValidationMode));
            result.BlockReaders.emplace_back(std::move(column->BlockReader));
            columnTypes.emplace_back(column->Type);
        }

        auto lengtDatum = arrow::Datum(std::make_shared<arrow::UInt64Scalar>(numberRows));
        result.ScalarsSize += GetScalarDatumSize(lengtDatum);
        result.Values.emplace_back(HolderFactory.CreateArrowBlock(std::move(lengtDatum), NYql::DefaultDatumTestValidationMode));
        columnTypes.emplace_back(TBlockType::Create(TDataType::Create(NUdf::TDataType<ui64>::Id, TypeEnv), TBlockType::EShape::Scalar, TypeEnv));

        result.Type = TMultiType::Create(columnTypes.size(), columnTypes.data(), TypeEnv);
        return result;
    }
};

// Note this equality check is not fully valid. But it is sufficient for UnboxedValues used in tests.
void AssertUnboxedValuesAreEqual(NUdf::TUnboxedValue& left, NUdf::TUnboxedValue& right, TType* type) {
    switch (type->GetKind()) {
        case TType::EKind::Void:
        case TType::EKind::Null:
        case TType::EKind::EmptyList:
        case TType::EKind::EmptyDict: {
            UNIT_ASSERT(!left.HasValue());
            UNIT_ASSERT(!right.HasValue());
            break;
        }

        case TType::EKind::Data: {
            auto dataType = static_cast<const TDataType*>(type);
            auto dataSlot = *dataType->GetDataSlot().Get();
            // Json-like type are not comparable so just skip them
            if (dataSlot != NUdf::EDataSlot::Json && dataSlot != NUdf::EDataSlot::Yson && dataSlot != NUdf::EDataSlot::JsonDocument) {
                UNIT_ASSERT(NUdf::EquateValues(dataSlot, left, right));
            }
            break;
        }

        case TType::EKind::Optional: {
            UNIT_ASSERT_EQUAL(left.HasValue(), right.HasValue());
            if (left.HasValue()) {
                auto innerType = static_cast<const TOptionalType*>(type)->GetItemType();
                NUdf::TUnboxedValue leftInner = left.GetOptionalValue();
                NUdf::TUnboxedValue rightInner = right.GetOptionalValue();
                AssertUnboxedValuesAreEqual(leftInner, rightInner, innerType);
            }
            break;
        }

        case TType::EKind::List: {
            auto listType = static_cast<const TListType*>(type);
            auto itemType = listType->GetItemType();
            auto leftPtr = left.GetElements();
            auto rightPtr = right.GetElements();
            UNIT_ASSERT_EQUAL(leftPtr != nullptr, rightPtr != nullptr);
            if (leftPtr != nullptr) {
                auto leftLen = left.GetListLength();
                auto rightLen = right.GetListLength();
                UNIT_ASSERT_EQUAL(leftLen, rightLen);
                while (leftLen > 0) {
                    NUdf::TUnboxedValue leftItem = *leftPtr++;
                    NUdf::TUnboxedValue rightItem = *rightPtr++;
                    AssertUnboxedValuesAreEqual(leftItem, rightItem, itemType);
                    --leftLen;
                }
            } else {
                const auto leftIter = left.GetListIterator();
                const auto rightIter = right.GetListIterator();
                NUdf::TUnboxedValue leftItem;
                NUdf::TUnboxedValue rightItem;
                bool leftHasValue = leftIter.Next(leftItem);
                bool rightHasValue = rightIter.Next(leftItem);
                while (leftHasValue && rightHasValue) {
                    AssertUnboxedValuesAreEqual(leftItem, rightItem, itemType);
                    leftHasValue = leftIter.Next(leftItem);
                    rightHasValue = rightIter.Next(leftItem);
                }
                UNIT_ASSERT_EQUAL(leftHasValue, rightHasValue);
            }
            break;
        }

        case TType::EKind::Struct: {
            auto structType = static_cast<const TStructType*>(type);
            UNIT_ASSERT_EQUAL(left.GetListLength(), structType->GetMembersCount());
            UNIT_ASSERT_EQUAL(right.GetListLength(), structType->GetMembersCount());
            for (ui32 index = 0; index < structType->GetMembersCount(); ++index) {
                auto memberType = structType->GetMemberType(index);
                NUdf::TUnboxedValue leftMember = left.GetElement(index);
                NUdf::TUnboxedValue rightMember = right.GetElement(index);
                AssertUnboxedValuesAreEqual(leftMember, rightMember, memberType);
            }
            break;
        }

        case TType::EKind::Tuple: {
            auto tupleType = static_cast<const TTupleType*>(type);
            UNIT_ASSERT_EQUAL(left.GetListLength(), tupleType->GetElementsCount());
            UNIT_ASSERT_EQUAL(right.GetListLength(), tupleType->GetElementsCount());
            for (ui32 index = 0; index < tupleType->GetElementsCount(); ++index) {
                auto elementType = tupleType->GetElementType(index);
                NUdf::TUnboxedValue leftMember = left.GetElement(index);
                NUdf::TUnboxedValue rightMember = right.GetElement(index);
                AssertUnboxedValuesAreEqual(leftMember, rightMember, elementType);
            }
            break;
        }

        case TType::EKind::Dict: {
            auto dictType = static_cast<const TDictType*>(type);
            auto payloadType = dictType->GetPayloadType();

            UNIT_ASSERT_EQUAL(left.GetDictLength(), right.GetDictLength());
            const auto leftIter = left.GetDictIterator();
            for (NUdf::TUnboxedValue key, leftPayload; leftIter.NextPair(key, leftPayload);) {
                UNIT_ASSERT(right.Contains(key));
                NUdf::TUnboxedValue rightPayload = right.Lookup(key);
                AssertUnboxedValuesAreEqual(leftPayload, rightPayload, payloadType);
            }
            break;
        }

        case TType::EKind::Variant: {
            auto variantType = static_cast<const TVariantType*>(type);
            UNIT_ASSERT_EQUAL(left.GetVariantIndex(), right.GetVariantIndex());
            ui32 variantIndex = left.GetVariantIndex();
            TType* innerType = variantType->GetUnderlyingType();
            if (innerType->IsStruct()) {
                innerType = static_cast<TStructType*>(innerType)->GetMemberType(variantIndex);
            } else {
                Y_VERIFY_S(innerType->IsTuple(), "Unexpected underlying variant type: " << innerType->GetKindAsStr());
                innerType = static_cast<TTupleType*>(innerType)->GetElementType(variantIndex);
            }
            NUdf::TUnboxedValue leftValue = left.GetVariantItem();
            NUdf::TUnboxedValue rightValue = right.GetVariantItem();
            AssertUnboxedValuesAreEqual(leftValue, rightValue, innerType);
            break;
        }

    default:
        THROW yexception() << "Unsupported type: " << type->GetKindAsStr();
    }
}

} // namespace


Y_UNIT_TEST_SUITE(DqUnboxedValueToNativeArrowConversion) {
    Y_UNIT_TEST(Struct) {
        TTestContext context;

        auto structType = context.GetStructType();
        UNIT_ASSERT(NArrow::IsArrowCompatible(structType));

        auto values = context.CreateStructs(100);
        auto array = NArrow::MakeArray(values, structType);

        UNIT_ASSERT(array->ValidateFull().ok());
        UNIT_ASSERT(array->length() == static_cast<i64>(values.size()));
        UNIT_ASSERT(array->type_id() == arrow::Type::STRUCT);
        auto structArray = static_pointer_cast<arrow::StructArray>(array);
        UNIT_ASSERT(structArray->num_fields() == 3);
        UNIT_ASSERT(structArray->field(0)->type_id() == arrow::Type::BINARY);
        UNIT_ASSERT(structArray->field(1)->type_id() == arrow::Type::INT32);
        UNIT_ASSERT(structArray->field(2)->type_id() == arrow::Type::UINT64);
        UNIT_ASSERT(static_cast<ui64>(structArray->field(0)->length()) == values.size());
        UNIT_ASSERT(static_cast<ui64>(structArray->field(1)->length()) == values.size());
        UNIT_ASSERT(static_cast<ui64>(structArray->field(2)->length()) == values.size());
        auto binaryArray = static_pointer_cast<arrow::BinaryArray>(structArray->field(0));
        auto int32Array = static_pointer_cast<arrow::Int32Array>(structArray->field(1));
        auto uint64Array = static_pointer_cast<arrow::UInt64Array>(structArray->field(2));
        auto index = 0;
        for (const auto& value: values) {
            auto stringValue = value.GetElement(0);
            auto stringRef = stringValue.AsStringRef();
            auto stringView = binaryArray->GetView(index);
            UNIT_ASSERT_EQUAL(std::string(stringRef.Data(), stringRef.Size()), std::string(stringView));

            auto intValue = value.GetElement(1).Get<i32>();
            auto intArrow = int32Array->Value(index);
            UNIT_ASSERT_EQUAL(intValue, intArrow);

            auto uIntValue = value.GetElement(2).Get<ui64>();
            auto uIntArrow = uint64Array->Value(index);
            UNIT_ASSERT_EQUAL(uIntValue, uIntArrow);
            ++index;
        }
    }

    Y_UNIT_TEST(Tuple) {
        TTestContext context;

        auto tupleType = context.GetTupleType();
        UNIT_ASSERT(NArrow::IsArrowCompatible(tupleType));

        auto values = context.CreateTuples(100);
        auto array = NArrow::MakeArray(values, tupleType);
        UNIT_ASSERT(array->ValidateFull().ok());

        UNIT_ASSERT(array->length() == static_cast<i64>(values.size()));
        UNIT_ASSERT(array->type_id() == arrow::Type::STRUCT);
        auto structArray = static_pointer_cast<arrow::StructArray>(array);
        UNIT_ASSERT(structArray->num_fields() == 3);
        UNIT_ASSERT(structArray->field(0)->type_id() == arrow::Type::UINT8);
        UNIT_ASSERT(structArray->field(1)->type_id() == arrow::Type::INT8);
        UNIT_ASSERT(structArray->field(2)->type_id() == arrow::Type::UINT8);
        UNIT_ASSERT(static_cast<ui64>(structArray->field(0)->length()) == values.size());
        UNIT_ASSERT(static_cast<ui64>(structArray->field(1)->length()) == values.size());
        UNIT_ASSERT(static_cast<ui64>(structArray->field(2)->length()) == values.size());
        auto boolArray = static_pointer_cast<arrow::UInt8Array>(structArray->field(0));
        auto int8Array = static_pointer_cast<arrow::Int8Array>(structArray->field(1));
        auto uint8Array = static_pointer_cast<arrow::UInt8Array>(structArray->field(2));
        auto index = 0;
        for (const auto& value: values) {
            auto boolValue = value.GetElement(0).Get<bool>();
            auto boolArrow = boolArray->Value(index);
            UNIT_ASSERT(boolValue == boolArrow);

            auto intValue = value.GetElement(1).Get<i8>();
            auto intArrow = int8Array->Value(index);
            UNIT_ASSERT(intValue == intArrow);

            auto uIntValue = value.GetElement(2).Get<ui8>();
            auto uIntArrow = uint8Array->Value(index);
            UNIT_ASSERT(uIntValue == uIntArrow);
            ++index;
        }
    }

    Y_UNIT_TEST(ListOfJsons) {
        TTestContext context;

        auto listType = context.GetListOfJsonsType();
        Y_ABORT_UNLESS(NArrow::IsArrowCompatible(listType));

        auto values = context.CreateListOfJsons(100);
        auto array = NArrow::MakeArray(values, listType);
        UNIT_ASSERT(array->ValidateFull().ok());
        UNIT_ASSERT(static_cast<ui64>(array->length()) == values.size());
        UNIT_ASSERT(array->type_id() == arrow::Type::LIST);
        auto listArray = static_pointer_cast<arrow::ListArray>(array);

        UNIT_ASSERT(listArray->num_fields() == 1);
        UNIT_ASSERT(listArray->value_type()->id() == arrow::Type::STRING);
        auto jsonArray = static_pointer_cast<arrow::StringArray>(listArray->values());
        auto index = 0;
        auto innerIndex = 0;
        for (const auto& value: values) {
            UNIT_ASSERT(value.GetListLength() == static_cast<ui64>(listArray->value_length(index)));
            const auto iter = value.GetListIterator();
            for (NUdf::TUnboxedValue item; iter.Next(item);) {
                auto view = jsonArray->GetView(innerIndex);
                std::string itemArrow(view.data(), view.size());
                auto stringRef = item.AsStringRef();
                std::string itemList(stringRef.Data(), stringRef.Size());
                UNIT_ASSERT(itemList == itemArrow);
                ++innerIndex;
            }
            ++index;
        }
    }

    Y_UNIT_TEST(OptionalListOfOptional) {
        TTestContext context;

        auto listType = context.GetOptionalListOfOptional();
        Y_ABORT_UNLESS(NArrow::IsArrowCompatible(listType));

        auto values = context.CreateOptionalListOfOptional(100);
        auto array = NArrow::MakeArray(values, listType);
        UNIT_ASSERT(array->ValidateFull().ok());
        UNIT_ASSERT(static_cast<ui64>(array->length()) == values.size());
        UNIT_ASSERT(array->type_id() == arrow::Type::LIST);

        auto listArray = static_pointer_cast<arrow::ListArray>(array);
        UNIT_ASSERT(listArray->num_fields() == 1);
        UNIT_ASSERT(listArray->value_type()->id() == arrow::Type::INT32);

        auto i32Array = static_pointer_cast<arrow::Int32Array>(listArray->values());
        auto index = 0;
        auto innerIndex = 0;
        for (const auto& value: values) {
            if (!value.HasValue()) {
                UNIT_ASSERT(listArray->IsNull(index));
                ++index;
                continue;
            }

            auto listValue = value.GetOptionalValue();

            UNIT_ASSERT_VALUES_EQUAL(listValue.GetListLength(), static_cast<ui64>(listArray->value_length(index)));
            const auto iter = listValue.GetListIterator();
            for (NUdf::TUnboxedValue item; iter.Next(item);) {
                if (!item.HasValue()) {
                    UNIT_ASSERT(i32Array->IsNull(innerIndex));
                } else {
                    UNIT_ASSERT(i32Array->Value(innerIndex) == item.GetOptionalValue().Get<i32>());
                }
                ++innerIndex;
            }
            ++index;
        }
    }

    Y_UNIT_TEST(VariantOverStruct) {
        TTestContext context;

        auto variantType = context.GetVariantOverStructType();
        UNIT_ASSERT(NArrow::IsArrowCompatible(variantType));

        auto values = context.CreateVariantOverStruct(100);
        auto array = NArrow::MakeArray(values, variantType);
        UNIT_ASSERT(array->ValidateFull().ok());
        UNIT_ASSERT(static_cast<ui64>(array->length()) == values.size());
        UNIT_ASSERT(array->type_id() == arrow::Type::DENSE_UNION);
        auto unionArray = static_pointer_cast<arrow::DenseUnionArray>(array);

        UNIT_ASSERT(unionArray->num_fields() == 4);
        UNIT_ASSERT(unionArray->field(0)->type_id() == arrow::Type::BINARY);
        UNIT_ASSERT(unionArray->field(1)->type_id() == arrow::Type::BINARY);
        UNIT_ASSERT(unionArray->field(2)->type_id() == arrow::Type::FIXED_SIZE_BINARY);
        UNIT_ASSERT(unionArray->field(3)->type_id() == arrow::Type::FLOAT);

        auto ysonArray = static_pointer_cast<arrow::BinaryArray>(unionArray->field(0));
        auto jsonDocArray = static_pointer_cast<arrow::BinaryArray>(unionArray->field(1));
        auto uuidArray = static_pointer_cast<arrow::FixedSizeBinaryArray>(unionArray->field(2));
        auto floatArray = static_pointer_cast<arrow::FloatArray>(unionArray->field(3));

        for (ui64 index = 0; index < values.size(); ++index) {
            auto value = values[index];
            UNIT_ASSERT(value.GetVariantIndex() == static_cast<ui32>(unionArray->child_id(index)));
            auto fieldIndex = unionArray->value_offset(index);
            if (value.GetVariantIndex() == 3) {
                auto valueArrow = floatArray->Value(fieldIndex);
                auto valueInner = value.GetVariantItem().Get<float>();
                UNIT_ASSERT(valueArrow == valueInner);
            } else {
                arrow::util::string_view viewArrow;
                if (value.GetVariantIndex() == 0) {
                    viewArrow = ysonArray->GetView(fieldIndex);
                } else if (value.GetVariantIndex() == 1) {
                    viewArrow = jsonDocArray->GetView(fieldIndex);
                } else if (value.GetVariantIndex() == 2) {
                    viewArrow = uuidArray->GetView(fieldIndex);
                }
                std::string valueArrow(viewArrow.data(), viewArrow.size());
                auto innerItem = value.GetVariantItem();
                auto refInner = innerItem.AsStringRef();
                std::string valueInner(refInner.Data(), refInner.Size());
                UNIT_ASSERT(valueArrow == valueInner);
            }
        }
    }

    Y_UNIT_TEST(OptionalVariantOverStruct) {
        TTestContext context;

        auto variantType = context.GetOptionalVariantOverStructType();
        UNIT_ASSERT(!NArrow::IsArrowCompatible(variantType));

        auto values = context.CreateOptionalVariantOverStruct(100);
        auto array = NArrow::MakeArray(values, variantType);
        UNIT_ASSERT(array->ValidateFull().ok());
        UNIT_ASSERT(static_cast<ui64>(array->length()) == values.size());
        UNIT_ASSERT(array->type_id() == arrow::Type::STRUCT);

        auto structArray = static_pointer_cast<arrow::StructArray>(array);
        UNIT_ASSERT(structArray->num_fields() == 1);
        UNIT_ASSERT(structArray->field(0)->type_id() == arrow::Type::DENSE_UNION);

        auto unionArray = static_pointer_cast<arrow::DenseUnionArray>(structArray->field(0));

        UNIT_ASSERT(unionArray->num_fields() == 4);
        UNIT_ASSERT(unionArray->field(0)->type_id() == arrow::Type::BINARY);
        UNIT_ASSERT(unionArray->field(1)->type_id() == arrow::Type::BINARY);
        UNIT_ASSERT(unionArray->field(2)->type_id() == arrow::Type::FIXED_SIZE_BINARY);
        UNIT_ASSERT(unionArray->field(3)->type_id() == arrow::Type::FLOAT);

        auto ysonArray = static_pointer_cast<arrow::BinaryArray>(unionArray->field(0));
        auto jsonDocArray = static_pointer_cast<arrow::BinaryArray>(unionArray->field(1));
        auto uuidArray = static_pointer_cast<arrow::FixedSizeBinaryArray>(unionArray->field(2));
        auto floatArray = static_pointer_cast<arrow::FloatArray>(unionArray->field(3));

        for (ui64 index = 0; index < values.size(); ++index) {
            auto value = values[index];
            if (!value.HasValue()) {
                // NULL
                UNIT_ASSERT(structArray->IsNull(index));
                continue;
            }

            UNIT_ASSERT(!structArray->IsNull(index));

            UNIT_ASSERT(value.GetVariantIndex() == static_cast<ui32>(unionArray->child_id(index)));
            auto fieldIndex = unionArray->value_offset(index);
            if (value.GetVariantIndex() == 3) {
                auto valueArrow = floatArray->Value(fieldIndex);
                auto valueInner = value.GetVariantItem().Get<float>();
                UNIT_ASSERT(valueArrow == valueInner);
            } else {
                arrow::util::string_view viewArrow;
                if (value.GetVariantIndex() == 0) {
                    viewArrow = ysonArray->GetView(fieldIndex);
                } else if (value.GetVariantIndex() == 1) {
                    viewArrow = jsonDocArray->GetView(fieldIndex);
                } else if (value.GetVariantIndex() == 2) {
                    viewArrow = uuidArray->GetView(fieldIndex);
                }
                std::string valueArrow(viewArrow.data(), viewArrow.size());
                auto innerItem = value.GetVariantItem();
                auto refInner = innerItem.AsStringRef();
                std::string valueInner(refInner.Data(), refInner.Size());
                UNIT_ASSERT(valueArrow == valueInner);
            }
        }
    }

    Y_UNIT_TEST(DoubleOptionalVariantOverStruct) {
        TTestContext context;

        auto variantType = context.GetDoubleOptionalVariantOverStructType();
        UNIT_ASSERT(!NArrow::IsArrowCompatible(variantType));

        auto values = context.CreateDoubleOptionalVariantOverStruct(100);
        auto array = NArrow::MakeArray(values, variantType);
        UNIT_ASSERT(array->ValidateFull().ok());
        UNIT_ASSERT(static_cast<ui64>(array->length()) == values.size());
        UNIT_ASSERT(array->type_id() == arrow::Type::STRUCT);

        auto firstStructArray = static_pointer_cast<arrow::StructArray>(array);
        UNIT_ASSERT(firstStructArray->num_fields() == 1);
        UNIT_ASSERT(firstStructArray->field(0)->type_id() == arrow::Type::STRUCT);

        auto secondStructArray = static_pointer_cast<arrow::StructArray>(firstStructArray->field(0));
        UNIT_ASSERT(secondStructArray->num_fields() == 1);
        UNIT_ASSERT(secondStructArray->field(0)->type_id() == arrow::Type::DENSE_UNION);

        auto unionArray = static_pointer_cast<arrow::DenseUnionArray>(secondStructArray->field(0));

        UNIT_ASSERT(unionArray->num_fields() == 4);
        UNIT_ASSERT(unionArray->field(0)->type_id() == arrow::Type::BINARY);
        UNIT_ASSERT(unionArray->field(1)->type_id() == arrow::Type::BINARY);
        UNIT_ASSERT(unionArray->field(2)->type_id() == arrow::Type::FIXED_SIZE_BINARY);
        UNIT_ASSERT(unionArray->field(3)->type_id() == arrow::Type::FLOAT);

        auto ysonArray = static_pointer_cast<arrow::BinaryArray>(unionArray->field(0));
        auto jsonDocArray = static_pointer_cast<arrow::BinaryArray>(unionArray->field(1));
        auto uuidArray = static_pointer_cast<arrow::FixedSizeBinaryArray>(unionArray->field(2));
        auto floatArray = static_pointer_cast<arrow::FloatArray>(unionArray->field(3));

        for (ui64 index = 0; index < values.size(); ++index) {
            auto value = values[index];
            if (!value.HasValue()) {
                if (value) {
                    // Optional(NULL)
                    UNIT_ASSERT(secondStructArray->IsNull(index));
                } else {
                    // NULL
                    UNIT_ASSERT(firstStructArray->IsNull(index));
                }
                continue;
            }

            UNIT_ASSERT(!firstStructArray->IsNull(index) && !secondStructArray->IsNull(index));

            UNIT_ASSERT(value.GetVariantIndex() == static_cast<ui32>(unionArray->child_id(index)));
            auto fieldIndex = unionArray->value_offset(index);
            if (value.GetVariantIndex() == 3) {
                auto valueArrow = floatArray->Value(fieldIndex);
                auto valueInner = value.GetVariantItem().Get<float>();
                UNIT_ASSERT_VALUES_EQUAL(valueArrow, valueInner);
            } else {
                arrow::util::string_view viewArrow;
                if (value.GetVariantIndex() == 0) {
                    viewArrow = ysonArray->GetView(fieldIndex);
                } else if (value.GetVariantIndex() == 1) {
                    viewArrow = jsonDocArray->GetView(fieldIndex);
                } else if (value.GetVariantIndex() == 2) {
                    viewArrow = uuidArray->GetView(fieldIndex);
                }
                std::string valueArrow(viewArrow.data(), viewArrow.size());
                auto innerItem = value.GetVariantItem();
                auto refInner = innerItem.AsStringRef();
                std::string valueInner(refInner.Data(), refInner.Size());
                UNIT_ASSERT_VALUES_EQUAL(valueArrow, valueInner);
            }
        }
    }

    Y_UNIT_TEST(VariantOverTupleWithOptionals) {
        TTestContext context;

        auto variantType = context.GetVariantOverTupleWithOptionalsType();
        UNIT_ASSERT(NArrow::IsArrowCompatible(variantType));

        auto values = context.CreateVariantOverTupleWithOptionals(100);
        auto array = NArrow::MakeArray(values, variantType);
        UNIT_ASSERT(array->ValidateFull().ok());
        UNIT_ASSERT(static_cast<ui64>(array->length()) == values.size());
        UNIT_ASSERT(array->type_id() == arrow::Type::DENSE_UNION);
        auto unionArray = static_pointer_cast<arrow::DenseUnionArray>(array);

        UNIT_ASSERT(unionArray->num_fields() == 5);
        UNIT_ASSERT(unionArray->field(0)->type_id() == arrow::Type::UINT8);
        UNIT_ASSERT(unionArray->field(1)->type_id() == arrow::Type::INT16);
        UNIT_ASSERT(unionArray->field(2)->type_id() == arrow::Type::UINT16);
        UNIT_ASSERT(unionArray->field(3)->type_id() == arrow::Type::INT32);
        UNIT_ASSERT(unionArray->field(4)->type_id() == arrow::Type::UINT32);
        auto boolArray = static_pointer_cast<arrow::UInt8Array>(unionArray->field(0));
        auto i16Array = static_pointer_cast<arrow::Int16Array>(unionArray->field(1));
        auto ui16Array = static_pointer_cast<arrow::UInt16Array>(unionArray->field(2));
        auto i32Array = static_pointer_cast<arrow::Int32Array>(unionArray->field(3));
        auto ui32Array = static_pointer_cast<arrow::UInt32Array>(unionArray->field(4));
        for (ui64 index = 0; index < values.size(); ++index) {
            auto value = values[index];
            UNIT_ASSERT(value.GetVariantIndex() == static_cast<ui32>(unionArray->child_id(index)));
            auto fieldIndex = unionArray->value_offset(index);
            if (value.GetVariantIndex() == 0) {
                bool valueArrow = boolArray->Value(fieldIndex);
                auto valueInner = value.GetVariantItem().Get<bool>();
                UNIT_ASSERT_VALUES_EQUAL(valueArrow, valueInner);
            } else if (value.GetVariantIndex() == 1) {
                auto valueArrow = i16Array->Value(fieldIndex);
                auto valueInner = value.GetVariantItem().Get<i16>();
                UNIT_ASSERT_VALUES_EQUAL(valueArrow, valueInner);
            } else if (value.GetVariantIndex() == 2) {
                auto valueArrow = ui16Array->Value(fieldIndex);
                auto valueInner = value.GetVariantItem().Get<ui16>();
                UNIT_ASSERT_VALUES_EQUAL(valueArrow, valueInner);
            } else if (value.GetVariantIndex() == 3) {
                auto valueArrow = i32Array->Value(fieldIndex);
                auto valueInner = value.GetVariantItem().Get<i32>();
                UNIT_ASSERT_VALUES_EQUAL(valueArrow, valueInner);
            } else if (value.GetVariantIndex() == 4) {
                if (!value.GetVariantItem().HasValue()) {
                    UNIT_ASSERT(ui32Array->IsNull(fieldIndex));
                } else {
                    auto valueArrow = ui32Array->Value(fieldIndex);
                    auto valueInner = value.GetVariantItem().Get<ui32>();
                    UNIT_ASSERT_VALUES_EQUAL(valueArrow, valueInner);
                }
            }
        }
    }

    Y_UNIT_TEST(OptionalVariantOverTupleWithOptionals) {
        // DenseUnionArray does not support NULL values, so we wrap it in a StructArray

        TTestContext context;

        auto variantType = context.GetOptionalVariantOverTupleWithOptionalsType();
        UNIT_ASSERT(!NArrow::IsArrowCompatible(variantType));

        auto values = context.CreateOptionalVariantOverTupleWithOptionals(100);
        auto array = NArrow::MakeArray(values, variantType);
        UNIT_ASSERT(array->ValidateFull().ok());
        UNIT_ASSERT(static_cast<ui64>(array->length()) == values.size());
        UNIT_ASSERT(array->type_id() == arrow::Type::STRUCT);

        auto structArray = static_pointer_cast<arrow::StructArray>(array);
        UNIT_ASSERT(structArray->num_fields() == 1);
        UNIT_ASSERT(structArray->field(0)->type_id() == arrow::Type::DENSE_UNION);

        auto unionArray = static_pointer_cast<arrow::DenseUnionArray>(structArray->field(0));
        UNIT_ASSERT(unionArray->num_fields() == 5);
        UNIT_ASSERT(unionArray->field(0)->type_id() == arrow::Type::UINT8);
        UNIT_ASSERT(unionArray->field(1)->type_id() == arrow::Type::INT16);
        UNIT_ASSERT(unionArray->field(2)->type_id() == arrow::Type::UINT16);
        UNIT_ASSERT(unionArray->field(3)->type_id() == arrow::Type::INT32);
        UNIT_ASSERT(unionArray->field(4)->type_id() == arrow::Type::UINT32);
        auto boolArray = static_pointer_cast<arrow::UInt8Array>(unionArray->field(0));
        auto i16Array = static_pointer_cast<arrow::Int16Array>(unionArray->field(1));
        auto ui16Array = static_pointer_cast<arrow::UInt16Array>(unionArray->field(2));
        auto i32Array = static_pointer_cast<arrow::Int32Array>(unionArray->field(3));
        auto ui32Array = static_pointer_cast<arrow::UInt32Array>(unionArray->field(4));
        for (ui64 index = 0; index < values.size(); ++index) {
            auto value = values[index];
            if (!value) {
                // NULL
                UNIT_ASSERT(structArray->IsNull(index));
                continue;
            }

            UNIT_ASSERT(!structArray->IsNull(index));

            UNIT_ASSERT(value.GetVariantIndex() == static_cast<ui32>(unionArray->child_id(index)));
            auto fieldIndex = unionArray->value_offset(index);
            if (value.GetVariantIndex() == 0) {
                bool valueArrow = boolArray->Value(fieldIndex);
                auto valueInner = value.GetVariantItem().Get<bool>();
                UNIT_ASSERT_VALUES_EQUAL(valueArrow, valueInner);
            } else if (value.GetVariantIndex() == 1) {
                auto valueArrow = i16Array->Value(fieldIndex);
                auto valueInner = value.GetVariantItem().Get<i16>();
                UNIT_ASSERT_VALUES_EQUAL(valueArrow, valueInner);
            } else if (value.GetVariantIndex() == 2) {
                auto valueArrow = ui16Array->Value(fieldIndex);
                auto valueInner = value.GetVariantItem().Get<ui16>();
                UNIT_ASSERT_VALUES_EQUAL(valueArrow, valueInner);
            } else if (value.GetVariantIndex() == 3) {
                auto valueArrow = i32Array->Value(fieldIndex);
                auto valueInner = value.GetVariantItem().Get<i32>();
                UNIT_ASSERT_VALUES_EQUAL(valueArrow, valueInner);
            } else if (value.GetVariantIndex() == 4) {
                if (!value.GetVariantItem().HasValue()) {
                    UNIT_ASSERT(ui32Array->IsNull(fieldIndex));
                } else {
                    auto valueArrow = ui32Array->Value(fieldIndex);
                    auto valueInner = value.GetVariantItem().Get<ui32>();
                    UNIT_ASSERT_VALUES_EQUAL(valueArrow, valueInner);
                }
            }
        }
    }

    Y_UNIT_TEST(DoubleOptionalVariantOverTupleWithOptionals) {
        // DenseUnionArray does not support NULL values, so we wrap it in a StructArray

        TTestContext context;

        auto variantType = context.GetDoubleOptionalVariantOverTupleWithOptionalsType();
        UNIT_ASSERT(!NArrow::IsArrowCompatible(variantType));

        auto values = context.CreateDoubleOptionalVariantOverTupleWithOptionals(100);
        auto array = NArrow::MakeArray(values, variantType);
        UNIT_ASSERT(array->ValidateFull().ok());
        UNIT_ASSERT(static_cast<ui64>(array->length()) == values.size());
        UNIT_ASSERT(array->type_id() == arrow::Type::STRUCT);

        auto firstStructArray = static_pointer_cast<arrow::StructArray>(array);
        UNIT_ASSERT(firstStructArray->num_fields() == 1);
        UNIT_ASSERT(firstStructArray->field(0)->type_id() == arrow::Type::STRUCT);

        auto secondStructArray = static_pointer_cast<arrow::StructArray>(firstStructArray->field(0));
        UNIT_ASSERT(secondStructArray->num_fields() == 1);
        UNIT_ASSERT(secondStructArray->field(0)->type_id() == arrow::Type::DENSE_UNION);

        auto unionArray = static_pointer_cast<arrow::DenseUnionArray>(secondStructArray->field(0));
        UNIT_ASSERT(unionArray->num_fields() == 5);
        UNIT_ASSERT(unionArray->field(0)->type_id() == arrow::Type::UINT8);
        UNIT_ASSERT(unionArray->field(1)->type_id() == arrow::Type::INT16);
        UNIT_ASSERT(unionArray->field(2)->type_id() == arrow::Type::UINT16);
        UNIT_ASSERT(unionArray->field(3)->type_id() == arrow::Type::INT32);
        UNIT_ASSERT(unionArray->field(4)->type_id() == arrow::Type::UINT32);
        auto boolArray = static_pointer_cast<arrow::UInt8Array>(unionArray->field(0));
        auto i16Array = static_pointer_cast<arrow::Int16Array>(unionArray->field(1));
        auto ui16Array = static_pointer_cast<arrow::UInt16Array>(unionArray->field(2));
        auto i32Array = static_pointer_cast<arrow::Int32Array>(unionArray->field(3));
        auto ui32Array = static_pointer_cast<arrow::UInt32Array>(unionArray->field(4));
        for (ui64 index = 0; index < values.size(); ++index) {
            auto value = values[index];
            if (!value.HasValue()) {
                if (value && !value.GetOptionalValue()) {
                    // Optional(NULL)
                    UNIT_ASSERT(secondStructArray->IsNull(index));
                } else if (!value) {
                    // NULL
                    UNIT_ASSERT(firstStructArray->IsNull(index));
                }
                continue;
            }

            UNIT_ASSERT(!firstStructArray->IsNull(index) && !secondStructArray->IsNull(index));

            UNIT_ASSERT(value.GetVariantIndex() == static_cast<ui32>(unionArray->child_id(index)));
            auto fieldIndex = unionArray->value_offset(index);
            if (value.GetVariantIndex() == 0) {
                bool valueArrow = boolArray->Value(fieldIndex);
                auto valueInner = value.GetVariantItem().Get<bool>();
                UNIT_ASSERT_VALUES_EQUAL(valueArrow, valueInner);
            } else if (value.GetVariantIndex() == 1) {
                auto valueArrow = i16Array->Value(fieldIndex);
                auto valueInner = value.GetVariantItem().Get<i16>();
                UNIT_ASSERT_VALUES_EQUAL(valueArrow, valueInner);
            } else if (value.GetVariantIndex() == 2) {
                auto valueArrow = ui16Array->Value(fieldIndex);
                auto valueInner = value.GetVariantItem().Get<ui16>();
                UNIT_ASSERT_VALUES_EQUAL(valueArrow, valueInner);
            } else if (value.GetVariantIndex() == 3) {
                auto valueArrow = i32Array->Value(fieldIndex);
                auto valueInner = value.GetVariantItem().Get<i32>();
                UNIT_ASSERT_VALUES_EQUAL(valueArrow, valueInner);
            } else if (value.GetVariantIndex() == 4) {
                if (!value.GetVariantItem().HasValue()) {
                    UNIT_ASSERT(ui32Array->IsNull(fieldIndex));
                } else {
                    auto valueArrow = ui32Array->Value(fieldIndex);
                    auto valueInner = value.GetVariantItem().Get<ui32>();
                    UNIT_ASSERT_VALUES_EQUAL(valueArrow, valueInner);
                }
            }
        }
    }
}

Y_UNIT_TEST_SUITE(DqUnboxedValueDoNotFitToArrow) {
    Y_UNIT_TEST(DictUtf8ToInterval) {
        TTestContext context;

        auto dictType = context.GetDictUtf8ToIntervalType();
        UNIT_ASSERT(!NArrow::IsArrowCompatible(dictType));

        auto values = context.CreateDictUtf8ToInterval(100);
        auto array = NArrow::MakeArray(values, dictType);
        UNIT_ASSERT(array->ValidateFull().ok());

        UNIT_ASSERT(array->type_id() == arrow::Type::STRUCT);
        auto wrapArray = static_pointer_cast<arrow::StructArray>(array);
        UNIT_ASSERT_VALUES_EQUAL(wrapArray->num_fields(), 2);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(wrapArray->length()), values.size());

        UNIT_ASSERT(wrapArray->field(0)->type_id() == arrow::Type::MAP);
        auto mapArray = static_pointer_cast<arrow::MapArray>(wrapArray->field(0));
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(mapArray->length()), values.size());

        UNIT_ASSERT(wrapArray->field(1)->type_id() == arrow::Type::UINT64);
        auto customArray = static_pointer_cast<arrow::UInt64Array>(wrapArray->field(1));
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(customArray->length()), values.size());

        UNIT_ASSERT_VALUES_EQUAL(mapArray->num_fields(), 1);

        UNIT_ASSERT(mapArray->keys()->type_id() == arrow::Type::STRING);
        auto utf8Array = static_pointer_cast<arrow::StringArray>(mapArray->keys());

        UNIT_ASSERT(mapArray->items()->type_id() == arrow::Type::INT64);
        auto intervalArray = static_pointer_cast<arrow::Int64Array>(mapArray->items());

        ui64 index = 0;
        for (const auto& value: values) {
            UNIT_ASSERT_VALUES_EQUAL(value.GetDictLength(), static_cast<ui64>(mapArray->value_length(index)));
            for (auto subindex = mapArray->value_offset(index); subindex < mapArray->value_offset(index + 1); ++subindex) {
                auto keyArrow = utf8Array->GetView(subindex);
                NUdf::TUnboxedValue key = MakeString(NUdf::TStringRef(keyArrow.data(), keyArrow.size()));
                UNIT_ASSERT(value.Contains(key));
                NUdf::TUnboxedValue payloadValue = value.Lookup(key);
                UNIT_ASSERT_VALUES_EQUAL(intervalArray->Value(subindex), payloadValue.Get<i64>());
            }
            ++index;
        }
    }

    Y_UNIT_TEST(DictOptionalToTuple) {
        TTestContext context;

        auto dictType = context.GetDictOptionalToTupleType();
        UNIT_ASSERT(!NArrow::IsArrowCompatible(dictType));

        auto values = context.CreateDictOptionalToTuple(100);
        auto array = NArrow::MakeArray(values, dictType);
        UNIT_ASSERT(array->ValidateFull().ok());
        UNIT_ASSERT_EQUAL(static_cast<ui64>(array->length()), values.size());
        UNIT_ASSERT_EQUAL(array->type_id(), arrow::Type::STRUCT);

        auto wrapArray = static_pointer_cast<arrow::StructArray>(array);
        UNIT_ASSERT_EQUAL(wrapArray->num_fields(), 2);
        UNIT_ASSERT_EQUAL(wrapArray->field(0)->type_id(), arrow::Type::LIST);

        UNIT_ASSERT_EQUAL(wrapArray->field(1)->type_id(), arrow::Type::UINT64);
        auto listArray = static_pointer_cast<arrow::ListArray>(wrapArray->field(0));
        UNIT_ASSERT_EQUAL(static_cast<ui64>(listArray->length()), values.size());

        UNIT_ASSERT_EQUAL(wrapArray->field(1)->type_id(), arrow::Type::UINT64);
        auto customArray = static_pointer_cast<arrow::UInt64Array>(wrapArray->field(1));
        UNIT_ASSERT_EQUAL(static_cast<ui64>(customArray->length()), values.size());

        UNIT_ASSERT_EQUAL(listArray->value_type()->id(), arrow::Type::STRUCT);
        auto structArray = static_pointer_cast<arrow::StructArray>(listArray->values());

        UNIT_ASSERT_EQUAL(listArray->num_fields(), 1);
        UNIT_ASSERT_EQUAL(structArray->num_fields(), 2);
        UNIT_ASSERT_EQUAL(structArray->field(0)->type_id(), arrow::Type::DOUBLE);
        UNIT_ASSERT_EQUAL(structArray->field(1)->type_id(), arrow::Type::STRUCT);
        auto keysArray = static_pointer_cast<arrow::DoubleArray>(structArray->field(0));
        auto itemsArray = static_pointer_cast<arrow::StructArray>(structArray->field(1));
        UNIT_ASSERT_EQUAL(itemsArray->num_fields(), 2);
        UNIT_ASSERT_EQUAL(itemsArray->field(0)->type_id(), arrow::Type::INT32);
        UNIT_ASSERT_EQUAL(itemsArray->field(1)->type_id(), arrow::Type::UINT32);
        auto i32Array = static_pointer_cast<arrow::Int32Array>(itemsArray->field(0));
        auto ui32Array = static_pointer_cast<arrow::UInt32Array>(itemsArray->field(1));

        ui64 index = 0;
        for (const auto& value: values) {
            UNIT_ASSERT(value.GetDictLength() == static_cast<ui64>(listArray->value_length(index)));
            for (auto subindex = listArray->value_offset(index); subindex < listArray->value_offset(index + 1); ++subindex) {
                NUdf::TUnboxedValue key = keysArray->IsNull(subindex)
                                        ? NUdf::TUnboxedValuePod()
                                        : NUdf::TUnboxedValuePod(keysArray->Value(subindex));
                UNIT_ASSERT(value.Contains(key));
                NUdf::TUnboxedValue payloadValue = value.Lookup(key);
                UNIT_ASSERT_EQUAL(payloadValue.GetElement(0).Get<i32>(), i32Array->Value(subindex));
                UNIT_ASSERT_EQUAL(payloadValue.GetElement(1).Get<ui32>(), ui32Array->Value(subindex));
            }
            ++index;
        }
    }

    Y_UNIT_TEST(OptionalOfOptional) {
        TTestContext context;

        auto doubleOptionalType = context.GetOptionalOfOptionalType();
        UNIT_ASSERT(!NArrow::IsArrowCompatible(doubleOptionalType));

        auto values = context.CreateOptionalOfOptional(100);
        auto array = NArrow::MakeArray(values, doubleOptionalType);
        UNIT_ASSERT(array->ValidateFull().ok());
        UNIT_ASSERT_EQUAL(static_cast<ui64>(array->length()), values.size());

        auto index = 0;
        for (auto value: values) {
            std::shared_ptr<arrow::Array> currentArray = array;
            int depth = 0;

            while (currentArray->type()->id() == arrow::Type::STRUCT) {
                auto structArray = static_pointer_cast<arrow::StructArray>(currentArray);
                UNIT_ASSERT_EQUAL(structArray->num_fields(), 1);

                if (structArray->IsNull(index)) {
                    break;
                }

                ++depth;

                auto childArray = structArray->field(0);
                if (childArray->type()->id() == arrow::Type::DENSE_UNION) {
                    break;
                }

                currentArray = childArray;
            }

            while (depth--) {
                UNIT_ASSERT(value);
                value = value.GetOptionalValue();
            }

            if (value.HasValue()) {
                if (currentArray->type()->id() == arrow::Type::INT32) {
                    UNIT_ASSERT_EQUAL(value.Get<i32>(), static_pointer_cast<arrow::Int32Array>(currentArray)->Value(index));
                } else {
                    UNIT_ASSERT(!currentArray->IsNull(index));
                }
            } else {
                UNIT_ASSERT(currentArray->IsNull(index));
            }

            ++index;
        }
    }

    Y_UNIT_TEST(LargeVariant) {
        TTestContext context;

        ui32 numberOfTypes = 500;
        auto variantType = context.GetLargeVariantType(numberOfTypes);
        bool isCompatible = NArrow::IsArrowCompatible(variantType);
        UNIT_ASSERT(!isCompatible);

        auto values = context.CreateLargeVariant(1000);
        auto array = NArrow::MakeArray(values, variantType);
        UNIT_ASSERT(array->ValidateFull().ok());
        UNIT_ASSERT_EQUAL(static_cast<ui64>(array->length()), values.size());
        UNIT_ASSERT_EQUAL(array->type_id(), arrow::Type::DENSE_UNION);
        auto unionArray = static_pointer_cast<arrow::DenseUnionArray>(array);
        ui32 numberOfGroups = (numberOfTypes - 1) / arrow::UnionType::kMaxTypeCode + 1;
        UNIT_ASSERT_EQUAL(numberOfGroups, static_cast<ui32>(unionArray->num_fields()));
        ui32 typesInArrow = 0;
        for (auto i = 0 ; i < unionArray->num_fields(); ++i) {
            UNIT_ASSERT_EQUAL(unionArray->field(i)->type_id(), arrow::Type::DENSE_UNION);
            typesInArrow += unionArray->field(i)->num_fields();
        }
        UNIT_ASSERT_EQUAL(numberOfTypes, typesInArrow);
        // TODO Check array content.
    }
}

Y_UNIT_TEST_SUITE(ConvertUnboxedValueToArrowAndBack){
    Y_UNIT_TEST(Struct) {
        TTestContext context;

        auto structType = context.GetStructType();
        auto values = context.CreateStructs(100);
        auto array = NArrow::MakeArray(values, structType);
        auto restoredValues = NArrow::ExtractUnboxedValues(array, structType, context.HolderFactory);
        UNIT_ASSERT_EQUAL(values.size(), restoredValues.size());
        for (ui64 index = 0; index < values.size(); ++index) {
            AssertUnboxedValuesAreEqual(values[index], restoredValues[index], structType);
        }
    }

    Y_UNIT_TEST(Tuple) {
        TTestContext context;

        auto tupleType = context.GetTupleType();
        UNIT_ASSERT(NArrow::IsArrowCompatible(tupleType));

        auto values = context.CreateTuples(100);
        auto array = NArrow::MakeArray(values, tupleType);
        auto restoredValues = NArrow::ExtractUnboxedValues(array, tupleType, context.HolderFactory);
        UNIT_ASSERT_EQUAL(values.size(), restoredValues.size());
        for (ui64 index = 0; index < values.size(); ++index) {
            AssertUnboxedValuesAreEqual(values[index], restoredValues[index], tupleType);
        }
    }

    Y_UNIT_TEST(DictUtf8ToInterval) {
        TTestContext context;

        auto dictType = context.GetDictUtf8ToIntervalType();
        UNIT_ASSERT(!NArrow::IsArrowCompatible(dictType));

        auto values = context.CreateDictUtf8ToInterval(100);
        auto array = NArrow::MakeArray(values, dictType);
        auto restoredValues = NArrow::ExtractUnboxedValues(array, dictType, context.HolderFactory);
        UNIT_ASSERT_EQUAL(values.size(), restoredValues.size());
        for (ui64 index = 0; index < values.size(); ++index) {
            AssertUnboxedValuesAreEqual(values[index], restoredValues[index], dictType);
        }
    }

    Y_UNIT_TEST(ListOfJsons) {
        TTestContext context;

        auto listType = context.GetListOfJsonsType();
        Y_ABORT_UNLESS(NArrow::IsArrowCompatible(listType));

        auto values = context.CreateListOfJsons(100);
        auto array = NArrow::MakeArray(values, listType);
        auto restoredValues = NArrow::ExtractUnboxedValues(array, listType, context.HolderFactory);
        UNIT_ASSERT_EQUAL(values.size(), restoredValues.size());
        for (ui64 index = 0; index < values.size(); ++index) {
            AssertUnboxedValuesAreEqual(values[index], restoredValues[index], listType);
        }
    }

    Y_UNIT_TEST(OptionalListOfOptional) {
        TTestContext context;

        auto listType = context.GetOptionalListOfOptional();
        Y_ABORT_UNLESS(NArrow::IsArrowCompatible(listType));

        auto values = context.CreateOptionalListOfOptional(100);
        auto array = NArrow::MakeArray(values, listType);
        auto restoredValues = NArrow::ExtractUnboxedValues(array, listType, context.HolderFactory);
        UNIT_ASSERT_EQUAL(values.size(), restoredValues.size());
        for (ui64 index = 0; index < values.size(); ++index) {
            AssertUnboxedValuesAreEqual(values[index], restoredValues[index], listType);
        }
    }

    Y_UNIT_TEST(VariantOverStruct) {
        TTestContext context;

        auto variantType = context.GetVariantOverStructType();
        UNIT_ASSERT(NArrow::IsArrowCompatible(variantType));

        auto values = context.CreateVariantOverStruct(100);
        auto array = NArrow::MakeArray(values, variantType);
        auto restoredValues = NArrow::ExtractUnboxedValues(array, variantType, context.HolderFactory);
        UNIT_ASSERT_EQUAL(values.size(), restoredValues.size());
        for (ui64 index = 0; index < values.size(); ++index) {
            AssertUnboxedValuesAreEqual(values[index], restoredValues[index], variantType);
        }
    }

    Y_UNIT_TEST(OptionalVariantOverStruct) {
        TTestContext context;

        auto optionalVariantType = context.GetOptionalVariantOverStructType();
        UNIT_ASSERT(!NArrow::IsArrowCompatible(optionalVariantType));

        auto values = context.CreateOptionalVariantOverStruct(100);
        auto array = NArrow::MakeArray(values, optionalVariantType);
        auto restoredValues = NArrow::ExtractUnboxedValues(array, optionalVariantType, context.HolderFactory);
        UNIT_ASSERT_EQUAL(values.size(), restoredValues.size());
        for (ui64 index = 0; index < values.size(); ++index) {
            AssertUnboxedValuesAreEqual(values[index], restoredValues[index], optionalVariantType);
        }
    }

    Y_UNIT_TEST(DoubleOptionalVariantOverStruct) {
        TTestContext context;

        auto doubleOptionalVariantType = context.GetDoubleOptionalVariantOverStructType();
        UNIT_ASSERT(!NArrow::IsArrowCompatible(doubleOptionalVariantType));

        auto values = context.CreateDoubleOptionalVariantOverStruct(100);
        auto array = NArrow::MakeArray(values, doubleOptionalVariantType);
        auto restoredValues = NArrow::ExtractUnboxedValues(array, doubleOptionalVariantType, context.HolderFactory);
        UNIT_ASSERT_EQUAL(values.size(), restoredValues.size());
        for (ui64 index = 0; index < values.size(); ++index) {
            AssertUnboxedValuesAreEqual(values[index], restoredValues[index], doubleOptionalVariantType);
        }
    }

    Y_UNIT_TEST(VariantOverTupleWithOptionals) {
        TTestContext context;

        auto variantType = context.GetVariantOverTupleWithOptionalsType();
        UNIT_ASSERT(NArrow::IsArrowCompatible(variantType));

        auto values = context.CreateVariantOverTupleWithOptionals(100);
        auto array = NArrow::MakeArray(values, variantType);
        auto restoredValues = NArrow::ExtractUnboxedValues(array, variantType, context.HolderFactory);
        UNIT_ASSERT_EQUAL(values.size(), restoredValues.size());
        for (ui64 index = 0; index < values.size(); ++index) {
            AssertUnboxedValuesAreEqual(values[index], restoredValues[index], variantType);
        }
    }

    Y_UNIT_TEST(OptionalVariantOverTupleWithOptionals) {
        TTestContext context;

        auto optionalVariantType = context.GetOptionalVariantOverTupleWithOptionalsType();
        UNIT_ASSERT(!NArrow::IsArrowCompatible(optionalVariantType));

        auto values = context.CreateOptionalVariantOverTupleWithOptionals(100);
        auto array = NArrow::MakeArray(values, optionalVariantType);
        auto restoredValues = NArrow::ExtractUnboxedValues(array, optionalVariantType, context.HolderFactory);
        UNIT_ASSERT_EQUAL(values.size(), restoredValues.size());
        for (ui64 index = 0; index < values.size(); ++index) {
            AssertUnboxedValuesAreEqual(values[index], restoredValues[index], optionalVariantType);
        }
    }

    Y_UNIT_TEST(DoubleOptionalVariantOverTupleWithOptionals) {
        TTestContext context;

        auto doubleOptionalVariantType = context.GetDoubleOptionalVariantOverTupleWithOptionalsType();
        UNIT_ASSERT(!NArrow::IsArrowCompatible(doubleOptionalVariantType));

        auto values = context.CreateDoubleOptionalVariantOverTupleWithOptionals(100);
        auto array = NArrow::MakeArray(values, doubleOptionalVariantType);
        auto restoredValues = NArrow::ExtractUnboxedValues(array, doubleOptionalVariantType, context.HolderFactory);
        UNIT_ASSERT_EQUAL(values.size(), restoredValues.size());
        for (ui64 index = 0; index < values.size(); ++index) {
            AssertUnboxedValuesAreEqual(values[index], restoredValues[index], doubleOptionalVariantType);
        }
    }

    Y_UNIT_TEST(DictOptionalToTuple) {
        TTestContext context;

        auto dictType = context.GetDictOptionalToTupleType();
        UNIT_ASSERT(!NArrow::IsArrowCompatible(dictType));

        auto values = context.CreateDictOptionalToTuple(100);
        auto array = NArrow::MakeArray(values, dictType);
        auto restoredValues = NArrow::ExtractUnboxedValues(array, dictType, context.HolderFactory);
        UNIT_ASSERT_EQUAL(values.size(), restoredValues.size());
        for (ui64 index = 0; index < values.size(); ++index) {
            AssertUnboxedValuesAreEqual(values[index], restoredValues[index], dictType);
        }
    }

    Y_UNIT_TEST(OptionalOfOptional) {
        TTestContext context;

        auto doubleOptionalType = context.GetOptionalOfOptionalType();
        UNIT_ASSERT(!NArrow::IsArrowCompatible(doubleOptionalType));

        auto values = context.CreateOptionalOfOptional(100);
        auto array = NArrow::MakeArray(values, doubleOptionalType);
        auto restoredValues = NArrow::ExtractUnboxedValues(array, doubleOptionalType, context.HolderFactory);
        UNIT_ASSERT_EQUAL(values.size(), restoredValues.size());
        for (ui64 index = 0; index < values.size(); ++index) {
            AssertUnboxedValuesAreEqual(values[index], restoredValues[index], doubleOptionalType);
        }
    }

    Y_UNIT_TEST(LargeVariant) {
        TTestContext context;

        auto variantType = context.GetLargeVariantType(500);
        bool isCompatible = NArrow::IsArrowCompatible(variantType);
        UNIT_ASSERT(!isCompatible);

        auto values = context.CreateLargeVariant(1000);
        auto array = NArrow::MakeArray(values, variantType);
        auto restoredValues = NArrow::ExtractUnboxedValues(array, variantType, context.HolderFactory);
        UNIT_ASSERT_EQUAL(values.size(), restoredValues.size());
        for (ui64 index = 0; index < values.size(); ++index) {
            AssertUnboxedValuesAreEqual(values[index], restoredValues[index], variantType);
        }
    }
}

Y_UNIT_TEST_SUITE(TestArrowBlockSplitter) {
    void ValidateSplit(const TBlockValue& initialItem, ui64 numberParts, ui64 sizeLimit, const std::vector<std::vector<arrow::Datum>>& splittedItems) {
        UNIT_ASSERT_VALUES_EQUAL(splittedItems.size(), numberParts);
        const ui64 numberRows = TArrowBlock::From(initialItem.Values.back()).GetDatum().scalar_as<arrow::UInt64Scalar>().value;
        const ui64 expectedSplittedSize = numberRows / numberParts;
        const ui64 width = initialItem.Type->GetElementsCount();

        ui64 rowsCount = 0;
        for (const auto& splittedBatch : splittedItems) {
            const auto batchSuffix = TStringBuilder() << "rows count: " << rowsCount;

            UNIT_ASSERT_VALUES_EQUAL_C(width, splittedBatch.size(), batchSuffix);
            UNIT_ASSERT_C(splittedBatch.back().is_scalar(), batchSuffix);

            const auto splittedSize = splittedBatch.back().scalar_as<arrow::UInt64Scalar>().value;
            UNIT_ASSERT_VALUES_EQUAL_C(splittedSize, expectedSplittedSize, batchSuffix);

            ui64 itemSize = 0;
            for (ui64 i = 0; i < width - 1; ++i) {
                const auto columnSuffix = TStringBuilder() << batchSuffix << ", column: " << i;

                const auto initialDatum = TArrowBlock::From(initialItem.Values[i]).GetDatum();
                const auto splittedDatum = splittedBatch[i];
                if (initialDatum.is_scalar()) {
                    UNIT_ASSERT_C(splittedDatum.is_scalar(), columnSuffix);
                    UNIT_ASSERT_C(initialDatum.Equals(splittedDatum), columnSuffix);
                    itemSize += GetScalarDatumSize(splittedDatum);
                } else {
                    UNIT_ASSERT_C(splittedDatum.is_array(), columnSuffix);

                    const auto splittedArray = splittedDatum.make_array();
                    UNIT_ASSERT_VALUES_EQUAL_C(splittedSize, splittedArray->length(), columnSuffix);
                    UNIT_ASSERT_VALUES_EQUAL_C(initialDatum.array()->offset + rowsCount, splittedArray->offset(), columnSuffix);
                    UNIT_ASSERT_C(splittedArray->Equals(initialDatum.make_array()->Slice(rowsCount, splittedSize)), columnSuffix);
                    itemSize += initialItem.BlockReaders[i]->GetDataWeight(*splittedArray->data());
                }
            }
            UNIT_ASSERT_LE_C(itemSize, sizeLimit, batchSuffix);

            rowsCount += splittedSize;
        }
        UNIT_ASSERT_VALUES_EQUAL(numberRows, rowsCount);
    }

    Y_UNIT_TEST(SplitLargeBlock) {
        TTestContext context;

        constexpr ui64 numberRows = 2048;
        const auto& item = context.ComposeBlockColumns({
            context.CreateStringBlockColumn(numberRows),
            context.CreateIntBlockColumn(numberRows)
        }, numberRows);

        constexpr ui64 numberParts = 8;
        const ui64 sizeLimit = item.ScalarsSize + item.ArraysSize / numberParts;
        const auto splitter = NArrow::CreateBlockSplitter(item.Type, sizeLimit);

        UNIT_ASSERT(splitter->ShouldSplitItem(item.Values.data(), item.Values.size()));
        ValidateSplit(item, numberParts, sizeLimit, splitter->SplitItem(item.Values.data(), item.Values.size()));
    }

    Y_UNIT_TEST(SplitSlicedBlock) {
        TTestContext context;
        constexpr ui64 rows = 128;
        auto keys = context.CreateIntBlockColumn(rows + 17);
        keys->Datum = arrow::Datum(keys->Datum.array()->Slice(17, rows));
        keys->Size = keys->BlockReader->GetDataWeight(*keys->Datum.array());
        const auto item = context.ComposeBlockColumns({keys, context.CreateStringBlockColumn(rows)}, rows);
        const ui64 limit = item.ScalarsSize + item.ArraysSize / 4;
        const auto splitter = NArrow::CreateBlockSplitter(item.Type, limit);
        UNIT_ASSERT(splitter->ShouldSplitItem(item.Values.data(), item.Values.size()));
        ValidateSplit(item, 4, limit, splitter->SplitItem(item.Values.data(), item.Values.size()));
    }

    Y_UNIT_TEST(SplitWithScalars) {
        TTestContext context;

        constexpr ui64 numberRows = 2048;
        const auto& item = context.ComposeBlockColumns({
            context.CreateStringBlockColumn(std::nullopt),
            context.CreateIntBlockColumn(numberRows)
        }, numberRows);

        constexpr ui64 numberParts = 8;
        const ui64 sizeLimit = item.ScalarsSize + item.ArraysSize / numberParts;
        const auto splitter = NArrow::CreateBlockSplitter(item.Type, sizeLimit);

        UNIT_ASSERT(splitter->ShouldSplitItem(item.Values.data(), item.Values.size()));
        ValidateSplit(item, numberParts, sizeLimit, splitter->SplitItem(item.Values.data(), item.Values.size()));
    }

    Y_UNIT_TEST(PassSmallBlock) {
        TTestContext context;

        constexpr ui64 numberRows = 2048;
        const auto& item = context.ComposeBlockColumns({
            context.CreateStringBlockColumn(std::nullopt),
            context.CreateStringBlockColumn(numberRows),
            context.CreateIntBlockColumn(std::nullopt),
            context.CreateIntBlockColumn(numberRows)
        }, numberRows);

        const auto splitter = NArrow::CreateBlockSplitter(item.Type, 2 * (item.ArraysSize + item.ScalarsSize));
        UNIT_ASSERT(!splitter->ShouldSplitItem(item.Values.data(), item.Values.size()));
    }

    Y_UNIT_TEST(CheckLargeRows) {
        TTestContext context;

        constexpr ui64 numberRows = 2048;
        const auto& item = context.ComposeBlockColumns({context.CreateStringBlockColumn(numberRows)}, numberRows);

        const ui64 sizeLimit = item.ArraysSize / numberRows;
        const auto splitter = NArrow::CreateBlockSplitter(item.Type, sizeLimit);
        UNIT_ASSERT(splitter->ShouldSplitItem(item.Values.data(), item.Values.size()));
        UNIT_ASSERT_EXCEPTION_CONTAINS(splitter->SplitItem(item.Values.data(), item.Values.size()), yexception, TStringBuilder() << "Row size in block is " << item.ArraysSize / numberRows + item.ScalarsSize << ", that is larger than allowed limit " << sizeLimit);
    }

    Y_UNIT_TEST(CheckLargeScalarRows) {
        TTestContext context;

        constexpr ui64 numberRows = 2048;
        const auto& item = context.ComposeBlockColumns({context.CreateStringBlockColumn(std::nullopt)}, numberRows);

        const ui64 sizeLimit = item.ScalarsSize / 2;
        const auto splitter = NArrow::CreateBlockSplitter(item.Type, sizeLimit);
        UNIT_ASSERT(splitter->ShouldSplitItem(item.Values.data(), item.Values.size()));
        UNIT_ASSERT_EXCEPTION_CONTAINS(splitter->SplitItem(item.Values.data(), item.Values.size()), yexception, TStringBuilder() << "Row size in block is " << item.ScalarsSize << ", that is larger than allowed limit " << sizeLimit);
    }
}
