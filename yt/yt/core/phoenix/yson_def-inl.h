#ifndef YSON_DEF_INL_H_
#error "Direct inclusion of this file is not allowed, include yson_def.h"
// For the sake of sane code completion.
#include "yson_def.h"
#endif

#include "type_def.h"

#include <yt/yt/core/misc/error.h>

#include <yt/yt/core/ytree/serialize.h>

#include <library/cpp/yt/yson/consumer.h>

#include <util/system/type_name.h>

////////////////////////////////////////////////////////////////////////////////

#undef PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN
#undef PHOENIX_YSON_DUMPABLE__INSTANTIATE_FIELDS
#undef PHOENIX_DECLARE_YSON_DUMPABLE_TEMPLATE_MIXIN
#undef PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_TEMPLATE_MIXIN

////////////////////////////////////////////////////////////////////////////////

#define PHOENIX_YSON_DUMPABLE_MIXIN__SERIALIZE_BODY(type)                                                    \
    {                                                                                                        \
        consumer->OnBeginMap();                                                                              \
        obj.YsonSerializeFields(consumer);                                                                   \
        consumer->OnEndMap();                                                                                \
    }

#define PHOENIX_YSON_DUMPABLE_MIXIN__SERIALIZE_FIELDS_BODY(type)                                             \
    {                                                                                                        \
        ::NYT::NPhoenix::NDetail::ValidateYsonDumpableDynamicType<type>(this);                               \
        ::NYT::NPhoenix::NDetail::YsonSerializeFieldsImpl<type>(this, consumer);                             \
    }

#define PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(type)                                                        \
    [[maybe_unused]] void Serialize(const type& obj, ::NYT::NYson::IYsonConsumer* consumer)                  \
    PHOENIX_YSON_DUMPABLE_MIXIN__SERIALIZE_BODY(type)                                                        \
                                                                                                             \
    void type::YsonSerializeFields(::NYT::NYson::IYsonConsumer* consumer) const                              \
    PHOENIX_YSON_DUMPABLE_MIXIN__SERIALIZE_FIELDS_BODY(type)                                                 \
                                                                                                             \
    PHOENIX_YSON_DUMPABLE__INSTANTIATE_FIELDS(type)

// NB: Implicit instantiations are not reliably emitted for other translation units
// (they may be dropped once inlined), hence explicit ones.
#define PHOENIX_YSON_DUMPABLE__INSTANTIATE_FIELDS(type)                                                      \
    template void type::RegisterMetadata<::NYT::NPhoenix::NDetail::TYsonSerializeBaseTypesRegistrar<type>&>( \
        ::NYT::NPhoenix::NDetail::TYsonSerializeBaseTypesRegistrar<type>&);                                  \
    template void type::RegisterMetadata<::NYT::NPhoenix::NDetail::TYsonSerializeFieldsRegistrar<type>&>(    \
        ::NYT::NPhoenix::NDetail::TYsonSerializeFieldsRegistrar<type>&)

#define PHOENIX_DECLARE_YSON_DUMPABLE_TEMPLATE_MIXIN__IMPL(type, prefix, suffix)                             \
public:                                                                                                      \
    friend void Serialize(const type& obj, ::NYT::NYson::IYsonConsumer* consumer)                            \
    PHOENIX_YSON_DUMPABLE_MIXIN__SERIALIZE_BODY(type)                                                        \
                                                                                                             \
private:                                                                                                     \
    prefix void YsonSerializeFields(::NYT::NYson::IYsonConsumer* consumer) const suffix                      \
    PHOENIX_YSON_DUMPABLE_MIXIN__SERIALIZE_FIELDS_BODY(type)

#define PHOENIX_DECLARE_YSON_DUMPABLE_TEMPLATE_MIXIN(type)                                                   \
    PHOENIX_DECLARE_YSON_DUMPABLE_TEMPLATE_MIXIN__IMPL(type, , )

#define PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_TEMPLATE_MIXIN(type)                                       \
public:                                                                                                      \
    static constexpr bool YsonDumpableVirtual = true;                                                        \
                                                                                                             \
    PHOENIX_DECLARE_YSON_DUMPABLE_TEMPLATE_MIXIN__IMPL(type, , override)

////////////////////////////////////////////////////////////////////////////////

namespace NYT::NPhoenix::NDetail {

////////////////////////////////////////////////////////////////////////////////

template <class TThis>
void YsonSerializeFieldsImpl(const TThis* this_, NYson::IYsonConsumer* consumer);

template <class TThis>
void ValidateYsonDumpableDynamicType(const TThis* this_)
{
    if constexpr (requires { requires TThis::YsonDumpableVirtual; }) {
        if (typeid(*this_) != typeid(TThis)) {
            THROW_ERROR_EXCEPTION("Type %Qv lacks YSON dumpable mixin",
                TypeName(typeid(*this_)));
        }
    }
}

void SerializeYsonField(TStringBuf name, const auto& serialize)
{
    try {
        serialize();
    } catch (const std::exception& ex) {
        THROW_ERROR_EXCEPTION("Error dumping field %Qv to YSON", name)
            .With(ex);
    }
}

template <class TThis>
class TYsonSerializeBaseTypesRegistrar
    : public TTypeRegistrarBase
{
public:
    TYsonSerializeBaseTypesRegistrar(const TThis* this_, NYson::IYsonConsumer* consumer)
        : This_(this_)
        , Consumer_(consumer)
    { }

    template <class TBase>
    void BaseType()
    {
        YsonSerializeFieldsImpl(static_cast<const TBase*>(This_), Consumer_);
    }

private:
    const TThis* const This_;
    NYson::IYsonConsumer* const Consumer_;
};

template <class TThis, class THandler = std::nullptr_t>
class [[nodiscard("Did you forget to call operator()?")]] TYsonSerializeVirtualFieldRegistrar
    : public TFieldRegistrarBase<TYsonSerializeVirtualFieldRegistrar<TThis, THandler>>
{
public:
    TYsonSerializeVirtualFieldRegistrar(
        const TThis* this_,
        NYson::IYsonConsumer* consumer,
        TStringBuf name,
        THandler handler = {})
        : This_(this_)
        , Consumer_(consumer)
        , Name_(name)
        , Handler_(std::move(handler))
    { }

    auto YsonDumper(auto handler) &&
    {
        return TYsonSerializeVirtualFieldRegistrar<TThis, decltype(handler)>(
            This_,
            Consumer_,
            Name_,
            std::move(handler));
    }

    void operator()() &&
    {
        if constexpr (!std::is_same_v<THandler, std::nullptr_t>) {
            Consumer_->OnKeyedItem(Name_);
            SerializeYsonField(Name_, [&] {
                Handler_(This_, Consumer_);
            });
        }
    }

private:
    const TThis* const This_;
    NYson::IYsonConsumer* const Consumer_;
    const TStringBuf Name_;

    THandler Handler_;
};

template <class TThis>
class TYsonSerializeFieldsRegistrar
    : public TTypeRegistrarBase
{
public:
    TYsonSerializeFieldsRegistrar(const TThis* this_, NYson::IYsonConsumer* consumer)
        : This_(this_)
        , Consumer_(consumer)
    { }

    template <auto Member>
    TDummyFieldRegistrar Field(TFieldTag::TUnderlying /*tag*/, TStringBuf name)
    {
        Consumer_->OnKeyedItem(name);
        SerializeYsonField(name, [&] {
            using NYTree::Serialize;
            Serialize(This_->*Member, Consumer_);
        });
        return {};
    }

    auto VirtualField(
        TFieldTag::TUnderlying /*tag*/,
        TStringBuf name,
        auto&& /*loadHandler*/)
    {
        return TYsonSerializeVirtualFieldRegistrar(This_, Consumer_, name);
    }

    auto VirtualField(
        TFieldTag::TUnderlying tag,
        TStringBuf name,
        auto&& loadHandler,
        auto&& /*saveHandler*/)
    {
        return VirtualField(
            tag,
            name,
            loadHandler);
    }

    template <class TSerializer = TDefaultSerializer>
    TDummyFieldRegistrar PropertyField(
        TFieldTag::TUnderlying /*tag*/,
        TStringBuf name,
        const auto& getter,
        auto&& /*setter*/)
    {
        Consumer_->OnKeyedItem(name);
        SerializeYsonField(name, [&] {
            using NYTree::Serialize;
            Serialize(std::invoke(getter, This_), Consumer_);
        });
        return {};
    }

private:
    const TThis* const This_;
    NYson::IYsonConsumer* const Consumer_;
};

template <class TThis>
void YsonSerializeFieldsImpl(const TThis* this_, NYson::IYsonConsumer* consumer)
{
    RunRegistrar<TThis>(TYsonSerializeBaseTypesRegistrar(this_, consumer));
    RunRegistrar<TThis>(TYsonSerializeFieldsRegistrar(this_, consumer));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPhoenix::NDetail
