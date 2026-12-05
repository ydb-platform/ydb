#ifndef TYPE_DEF_INL_H_
#error "Direct inclusion of this file is not allowed, include type_def.h"
// For the sake of sane code completion.
#include "type_def.h"
#endif

#include "factory.h"
#include "polymorphic.h"
#include "context.h"
#include "descriptors.h"
#include "type_decl.h"
#include "type_registry.h"

#include <library/cpp/yt/misc/static_initializer.h>

#include <concepts>
#include <functional>

namespace NYT::NPhoenix::NDetail {

////////////////////////////////////////////////////////////////////////////////

//! Extracts the registered type from a TPhoenixTypeInitializer__ specialization.
//! NB: The initializer refers to the type through its injected class name only, since
//! names in a specialization's body are access-checked while its template arguments are not.
//! This lets private nested types be registered without befriending the initializer.
template <class TInitializer>
struct TTypeInitializerTraits;

template <template <class> class TInitializer, class T>
struct TTypeInitializerTraits<TInitializer<T>>
{
    using TType = T;
};

////////////////////////////////////////////////////////////////////////////////

#undef PHOENIX_DEFINE_EXTERNAL_TYPE
#undef PHOENIX_DEFINE_TYPE
#undef PHOENIX_DEFINE_TEMPLATE_TYPE
#undef PHOENIX_DEFINE_OPAQUE_TYPE

////////////////////////////////////////////////////////////////////////////////

#define PHOENIX_DEFINE_TYPE(type) \
    const ::NYT::NPhoenix::TTypeDescriptor& type::GetTypeDescriptor() \
    { \
        static const auto& Descriptor = ::NYT::NPhoenix::ITypeRegistry::Get()->GetUniverseDescriptor().GetTypeDescriptorByTag(TypeTag); \
        return Descriptor; \
    } \
    \
    auto type::GetRuntimeFieldDescriptorMap() -> const ::NYT::NPhoenix::NDetail::TRuntimeFieldDescriptorMap<type, TLoadContext>& \
    { \
        static const auto Map = ::NYT::NPhoenix::NDetail::BuildRuntimeFieldDescriptorMap<TThis, TLoadContext>(); \
        return Map; \
    } \
    \
    void type::Save(TSaveContext& context) const \
    { \
        ::NYT::NPhoenix::NDetail::SaveImpl(this, context); \
    } \
    \
    void type::Load(TLoadContext& context) \
    { \
        ::NYT::NPhoenix::NDetail::LoadImpl(this, context); \
    } \
    \
    template <class T> \
    struct TPhoenixTypeInitializer__; \
    \
    template <> \
    struct TPhoenixTypeInitializer__<type> \
    { \
        YT_STATIC_INITIALIZER({ \
            ::NYT::NPhoenix::NDetail::RegisterTypeDescriptorImpl<typename ::NYT::NPhoenix::NDetail::TTypeInitializerTraits<TPhoenixTypeInitializer__>::TType, false>(); \
        }); \
    }

#define PHOENIX_DEFINE_TEMPLATE_TYPE(type, typeArgs) \
    template <class T> \
    struct TPhoenixTypeInitializer__; \
    \
    template <> \
    struct TPhoenixTypeInitializer__<type<PP_DEPAREN(typeArgs)>> \
    { \
        YT_STATIC_INITIALIZER({ \
            ::NYT::NPhoenix::NDetail::RegisterTypeDescriptorImpl<typename ::NYT::NPhoenix::NDetail::TTypeInitializerTraits<TPhoenixTypeInitializer__>::TType, true>(); \
        }); \
    }

#define PHOENIX_DEFINE_EXTERNAL_TYPE(type) \
    void ::NYT::NPhoenix::NDetail::TExternalMetadata<type>::Save( \
        TSaveContextImpl& context, \
        const type& value) \
    { \
        ::NYT::NPhoenix::NDetail::SaveImpl(&value, context); \
    } \
    \
    void ::NYT::NPhoenix::NDetail::TExternalMetadata<type>::Load( \
        TLoadContextImpl& context, \
        type& value) \
    { \
        ::NYT::NPhoenix::NDetail::LoadImpl(&value, context); \
    } \
    \
    auto ::NYT::NPhoenix::NDetail::TExternalMetadata<type>::GetRuntimeFieldDescriptorMap() \
        -> const ::NYT::NPhoenix::NDetail::TRuntimeFieldDescriptorMap<type, TLoadContextImpl>& \
    { \
        static const auto Map = ::NYT::NPhoenix::NDetail::BuildRuntimeFieldDescriptorMap<type, TLoadContextImpl>(); \
        return Map; \
    } \
    \
    template <class T> \
    struct TPhoenixTypeInitializer__; \
    \
    template <> \
    struct TPhoenixTypeInitializer__<type> \
    { \
        YT_STATIC_INITIALIZER({ \
            ::NYT::NPhoenix::NDetail::RegisterTypeDescriptorImpl<typename ::NYT::NPhoenix::NDetail::TTypeInitializerTraits<TPhoenixTypeInitializer__>::TType, false>(); \
        }); \
    }; \
    \
    void ::NYT::NPhoenix::NDetail::TExternalMetadata<type>::RegisterMetadata(auto&& registrar)

#define PHOENIX_DEFINE_OPAQUE_TYPE(type) \
    const ::NYT::NPhoenix::TTypeDescriptor& type::GetTypeDescriptor() \
    { \
        static const auto& Descriptor = ::NYT::NPhoenix::ITypeRegistry::Get()->GetUniverseDescriptor().GetTypeDescriptorByTag(TypeTag); \
        return Descriptor; \
    } \
    \
    template <class T> \
    struct TPhoenixTypeInitializer__; \
    \
    template <> \
    struct TPhoenixTypeInitializer__<type> \
    { \
        YT_STATIC_INITIALIZER({ \
            ::NYT::NPhoenix::NDetail::RegisterOpaqueTypeDescriptorImpl<typename ::NYT::NPhoenix::NDetail::TTypeInitializerTraits<TPhoenixTypeInitializer__>::TType>(); \
        }); \
    }

////////////////////////////////////////////////////////////////////////////////

// COMPAT(coteeq): Older snapshots are broken: they have virtual fields in schema,
// but these fields may not be physically serialized. As we need to check
// the version manually inside the load callback, we need to be able to capture the version.
template <class TThis, class TContext>
using TScheduledFieldLoadHandler = std::function<void(TThis*, TContext&)>;

template <class TThis, class TContext>
using TFieldMissingHandler = void (*)(TThis*, TContext&);

//! Resets a field skipped on load (by its version range) unless it has a missing handler.
template <auto Member, class TThis>
void ResetMissingField(TThis* this_)
{
    using TField = std::remove_cvref_t<decltype(this_->*Member)>;
    // NB(coteeq): Don't default initialize fields that cannot be default-initialized.
    // NB: Assign a value-initialized temporary rather than |{}|: e.g. for a vector of
    // move-only elements |= {}| picks the initializer_list overload, which passes
    // the requires-check but fails to instantiate.
    if constexpr (requires { this_->*Member = TField{}; }) {
        this_->*Member = TField{};
    }
}

////////////////////////////////////////////////////////////////////////////////

//! Deduces the persisted type of a property from its setter's value parameter.
//! A setter is either a member function taking the value or a non-generic callable
//! taking |(TThis*, value)|.
template <class TSetter>
struct TPropertySetterTraits
    : public TPropertySetterTraits<decltype(&TSetter::operator())>
{ };

template <class TClass, class TResult, class TArg, bool NoExcept>
struct TPropertySetterTraits<TResult (TClass::*)(TArg) noexcept(NoExcept)>
{
    using TValueArg = TArg;
};

template <class TCallable, class TResult, class TThis, class TArg, bool NoExcept>
struct TPropertySetterTraits<TResult (TCallable::*)(TThis*, TArg) const noexcept(NoExcept)>
{
    using TValueArg = TArg;
};

template <class TGetter, class TSetter, class TSerializer>
struct TPropertyFieldHandlers
{
    using TValueArg = typename TPropertySetterTraits<TSetter>::TValueArg;
    using TValue = std::remove_cvref_t<TValueArg>;

    static_assert(
        !std::is_lvalue_reference_v<TValueArg> || std::is_const_v<std::remove_reference_t<TValueArg>>,
        "Property setter must take its value by value, by rvalue reference or by const reference");

    template <class TThis, class TContext>
    static auto MakeLoadHandler(TSetter setter)
    {
        return [setter = std::move(setter)] (TThis* this_, TContext& context) {
            TValue value;
            TSerializer::Load(context, value);
            std::invoke(setter, this_, std::move(value));
        };
    }

    template <class TThis, class TContext>
    static auto MakeSaveHandler(TGetter getter)
    {
        static_assert(
            std::is_same_v<std::remove_cvref_t<std::invoke_result_t<TGetter, const TThis*>>, TValue>,
            "Property getter must return the type taken by its setter");
        return [getter = std::move(getter)] (const TThis* this_, TContext& context) {
            TSerializer::Save(context, std::invoke(getter, this_));
        };
    }
};

////////////////////////////////////////////////////////////////////////////////

//! Set by PHOENIX_DECLARE_EXTERNAL_TYPE.
template <class T>
concept CExternallyRegistered = TExternalMetadata<T>::External;

template <class T>
struct TMetadataTraits
{
    using TMetadata = T;

    //! Qualified: exactly T, never an override from a more derived type.
    static void Save(const T* this_, auto& context)
    {
        this_->T::Save(context);
    }

    static void Load(T* this_, auto& context)
    {
        this_->T::Load(context);
    }
};

template <CExternallyRegistered T>
struct TMetadataTraits<T>
{
    using TMetadata = TExternalMetadata<T>;

    static void Save(const T* this_, auto& context)
    {
        TExternalMetadata<T>::Save(context, *this_);
    }

    static void Load(T* this_, auto& context)
    {
        TExternalMetadata<T>::Load(context, *this_);
    }
};

template <class T>
using TMetadataOf = typename TMetadataTraits<T>::TMetadata;

template <class TThis>
struct TTraits
{
    using TVersion = decltype(std::declval<typename TMetadataOf<TThis>::TLoadContextImpl>().GetVersion());

    static void RegisterMetadata(auto&& registrar)
    {
        TMetadataOf<TThis>::RegisterMetadata(registrar);
    }
};

////////////////////////////////////////////////////////////////////////////////

template <class TThis>
using TVersionFilter = bool (*)(typename TTraits<TThis>::TVersion version);

template <class TVersion>
constexpr TVersion GetPreviousVersion(TVersion version)
{
    return static_cast<TVersion>(static_cast<i64>(version) - 1);
}

////////////////////////////////////////////////////////////////////////////////

#define PHOENIX_REGISTRAR_NODISCARD [[nodiscard("Did you forget to call operator()?")]]

class PHOENIX_REGISTRAR_NODISCARD TDummyFieldRegistrar
{
public:
    auto SinceVersion(auto /*version*/) &&
    {
        return std::move(*this);
    }

    auto BeforeVersion(auto /*version*/) &&
    {
        return std::move(*this);
    }

    auto InVersions(auto /*filter*/) &&
    {
        return std::move(*this);
    }

    auto WhenMissing(auto&& /*handler*/) &&
    {
        return std::move(*this);
    }

    //! Keeps the current value (e.g. its in-class default) of a field skipped on load,
    //! instead of resetting it to |{}|.
    auto KeepWhenMissing() &&
    {
        return std::move(*this).WhenMissing(nullptr);
    }

    template <class TSerializer>
    auto Serializer() &&
    {
        return std::move(*this);
    }

    void operator()() &&
    { }
};

class TTypeRegistrarBase
{
public:
    template <auto Member>
    TDummyFieldRegistrar Field(TFieldTag::TUnderlying /*tag*/, auto&& /*name*/)
    {
        return {};
    }

    //! Registers a virtual field persisted via a getter and a setter.
    //! The persisted type is deduced from the setter's value parameter, and the getter must return
    //! the same type (modulo cv-ref). Setters should take the value by value; it is always moved in.
    template <class TSerializer = TDefaultSerializer>
    TDummyFieldRegistrar PropertyField(
        TFieldTag::TUnderlying /*tag*/,
        auto&& /*name*/,
        auto&& /*getter*/,
        auto&& /*setter*/)
    {
        return {};
    }

    TDummyFieldRegistrar VirtualField(
        TFieldTag::TUnderlying /*tag*/,
        auto&& /*name*/,
        auto&& /*loadHandler*/)
    {
        return {};
    }

    TDummyFieldRegistrar VirtualField(
        TFieldTag::TUnderlying /*tag*/,
        auto&& /*name*/,
        auto&& /*loadHandler*/,
        auto&& /*saveHandler*/)
    {
        return {};
    }

    template <class TBase>
    void BaseType()
    { }

    void BeforeSave(auto&& /*handler*/)
    { }

    void AfterLoad(auto&& /*handler*/)
    { }

    void operator()() &&
    { }
};

template <class TThis>
decltype(auto) RunRegistrar(auto&& registrar)
{
    TTraits<TThis>::RegisterMetadata(registrar);
    return std::move(registrar)();
}

////////////////////////////////////////////////////////////////////////////////

class TTypeSchemaBuilderRegistrar
    : public TTypeRegistrarBase
{
public:
    TTypeSchemaBuilderRegistrar(
        std::vector<const std::type_info*> typeInfos,
        TTypeTag tag,
        bool isTemplate,
        TPolymorphicConstructor polymorphicConstructor,
        TConcreteConstructor concreteConstructor);

    template <auto Member>
    auto Field(TFieldTag::TUnderlying tag, std::string name)
    {
        return DoField(tag, std::move(name));
    }

    auto VirtualField(
        TFieldTag::TUnderlying tag,
        std::string name,
        auto&& /*loadHandler*/)
    {
        return DoField(tag, std::move(name));
    }

    auto VirtualField(
        TFieldTag::TUnderlying tag,
        std::string name,
        auto&& loadHandler,
        auto&& /*saveHandler*/)
    {
        return VirtualField(
            tag,
            std::move(name),
            loadHandler);
    }

    template <class TSerializer = TDefaultSerializer>
    auto PropertyField(
        TFieldTag::TUnderlying tag,
        std::string name,
        auto&& /*getter*/,
        auto&& /*setter*/)
    {
        return DoField(tag, std::move(name));
    }

    template <class TBase>
    void BaseType()
    {
        TypeDescriptor_->BaseTypeTags_.push_back(TMetadataOf<TBase>::TypeTag);
    }

    const TTypeDescriptor& operator()() &&;

private:
    std::unique_ptr<TTypeDescriptor> TypeDescriptor_ = std::make_unique<TTypeDescriptor>();

    TDummyFieldRegistrar DoField(TFieldTag::TUnderlying tag, std::string name)
    {
        auto fieldDescriptor = std::make_unique<TFieldDescriptor>();
        fieldDescriptor->Name_ = std::move(name);
        fieldDescriptor->Tag_ = TFieldTag(tag);
        TypeDescriptor_->Fields_.push_back(std::move(fieldDescriptor));
        return TDummyFieldRegistrar();
    }
};

template <class T>
std::vector<const std::type_info*> GetTypeInfos()
{
    return {&typeid (T)};
}

template <class T>
    requires std::derived_from<T, TRefCounted> && (!std::is_abstract_v<TRefCountedWrapperMock<T>>)
std::vector<const std::type_info*> GetTypeInfos()
{
    return {&typeid (T), &typeid (TRefCountedWrapper<T>)};
}

template <class TThis, bool Template>
auto MakeTypeSchemaBuilderRegistrar()
{
    return TTypeSchemaBuilderRegistrar(
        GetTypeInfos<TThis>(),
        TMetadataOf<TThis>::TypeTag,
        Template,
        TFactoryTraits<TThis>::TFactory::PolymorphicConstructor,
        TFactoryTraits<TThis>::TFactory::ConcreteConstructor);
}

template <class TThis, bool Template>
const TTypeDescriptor& RegisterTypeDescriptorImpl()
{
    return RunRegistrar<TThis>(MakeTypeSchemaBuilderRegistrar<TThis, Template>());
}

template <class TThis>
const TTypeDescriptor& RegisterOpaqueTypeDescriptorImpl()
{
    return MakeTypeSchemaBuilderRegistrar<TThis, /*Template*/ false>()();
}

////////////////////////////////////////////////////////////////////////////////

template <class TThis, class TContext>
class TSaveBaseTypesRegistrar
    : public TTypeRegistrarBase
{
public:
    TSaveBaseTypesRegistrar(const TThis* this_, TContext& context)
        : This_(this_)
        , Context_(context)
    { }

    template <class TBase>
    void BaseType()
    {
        TMetadataTraits<TBase>::Save(This_, Context_);
    }

private:
    const TThis* const This_;
    TContext& Context_;
};

template <auto Member, class TThis, class TContext, class TFieldSerializer>
class PHOENIX_REGISTRAR_NODISCARD TFieldSaveRegistrar
{
public:
    using TVersion = typename TTraits<TThis>::TVersion;

    TFieldSaveRegistrar(const TThis* this_, TContext& context)
        : This_(this_)
        , Context_(context)
    { }

    template <class TFieldSerializer_>
    TFieldSaveRegistrar(TFieldSaveRegistrar<Member, TThis, TContext, TFieldSerializer_>&& other)
        : This_(other.This_)
        , Context_(other.Context_)
        , VersionFilter_(other.VersionFilter_)
        , MaxVersion_(other.MaxVersion_)
    { }

    auto SinceVersion(auto /*version*/) &&
    {
        return TFieldSaveRegistrar(std::move(*this));
    }

    auto BeforeVersion(TVersion version) &&
    {
        MaxVersion_ = GetPreviousVersion(version);
        return TFieldSaveRegistrar(std::move(*this));
    }

    auto InVersions(TVersionFilter<TThis> filter) &&
    {
        VersionFilter_ = filter;
        return TFieldSaveRegistrar(std::move(*this));
    }

    auto WhenMissing(auto&& /*handler*/) &&
    {
        return TFieldSaveRegistrar(std::move(*this));
    }

    auto KeepWhenMissing() &&
    {
        return std::move(*this).WhenMissing(nullptr);
    }

    template <class TFieldSerializer_>
    auto Serializer() &&
    {
        return TFieldSaveRegistrar<Member, TThis, TContext, TFieldSerializer_>(std::move(*this));
    }

    void operator()() &&
    {
        if (auto version = Context_.GetVersion(); version <= MaxVersion_ && (!VersionFilter_ || VersionFilter_(version))) {
            TFieldSerializer::Save(Context_, This_->*Member);
        }
    }

private:
    template <auto Member_, class TThis_, class TContext_, class TFieldSerializer_>
    friend class TFieldSaveRegistrar;

    const TThis* const This_;
    TContext& Context_;

    TVersionFilter<TThis> VersionFilter_ = nullptr;
    //! Inclusive: the default comparison is then a tautology the optimizer drops.
    TVersion MaxVersion_ = static_cast<TVersion>(std::numeric_limits<int>::max());
};

template <class TThis, class TContext, class THandler>
class PHOENIX_REGISTRAR_NODISCARD TVirtualFieldSaveRegistrar
{
public:
    using TVersion = typename TTraits<TThis>::TVersion;

    TVirtualFieldSaveRegistrar(
        const TThis* this_,
        TContext& context,
        THandler saveHandler)
        : This_(this_)
        , Context_(context)
        , SaveHandler_(std::move(saveHandler))
    { }

    TVirtualFieldSaveRegistrar(TVirtualFieldSaveRegistrar&& other) noexcept(std::is_nothrow_move_constructible_v<THandler>)
        : This_(other.This_)
        , Context_(other.Context_)
        , SaveHandler_(std::move(other.SaveHandler_))
        , VersionFilter_(other.VersionFilter_)
        , MaxVersion_(other.MaxVersion_)
    { }

    auto SinceVersion(auto /*version*/) &&
    {
        return TVirtualFieldSaveRegistrar(std::move(*this));
    }

    auto BeforeVersion(TVersion version) &&
    {
        MaxVersion_ = GetPreviousVersion(version);
        return TVirtualFieldSaveRegistrar(std::move(*this));
    }

    auto InVersions(TVersionFilter<TThis> filter) &&
    {
        VersionFilter_ = filter;
        return TVirtualFieldSaveRegistrar(std::move(*this));
    }

    auto WhenMissing(auto&& /*handler*/) &&
    {
        return TVirtualFieldSaveRegistrar(std::move(*this));
    }

    auto KeepWhenMissing() &&
    {
        return std::move(*this).WhenMissing(nullptr);
    }

    void operator()() &&
    {
        if (auto version = Context_.GetVersion(); version <= MaxVersion_ && (!VersionFilter_ || VersionFilter_(version))) {
            SaveHandler_(This_, Context_);
        }
    }

private:
    const TThis* const This_;
    TContext& Context_;
    THandler SaveHandler_;

    TVersionFilter<TThis> VersionFilter_ = nullptr;
    //! Inclusive: the default comparison is then a tautology the optimizer drops.
    TVersion MaxVersion_ = static_cast<TVersion>(std::numeric_limits<int>::max());
};

template <class TThis, class TContext>
class TSaveFieldsRegistrar
    : public TTypeRegistrarBase
{
public:
    TSaveFieldsRegistrar(const TThis* this_, TContext& context)
        : This_(this_)
        , Context_(context)
    { }

    template <auto Member>
    auto Field(TFieldTag::TUnderlying /*tag*/, auto&& /*name*/)
    {
        return TFieldSaveRegistrar<Member, TThis, TContext, TDefaultSerializer>(
            This_,
            Context_);
    }

    auto VirtualField(
        TFieldTag::TUnderlying /*tag*/,
        auto&& /*name*/,
        auto&& /*loadHandler*/)
    {
        return TDummyFieldRegistrar();
    }

    auto VirtualField(
        TFieldTag::TUnderlying /*tag*/,
        auto&& /*name*/,
        auto&& /*loadHandler*/,
        auto saveHandler)
    {
        return TVirtualFieldSaveRegistrar(
            This_,
            Context_,
            std::move(saveHandler));
    }

    template <class TSerializer = TDefaultSerializer>
    auto PropertyField(
        TFieldTag::TUnderlying /*tag*/,
        auto&& /*name*/,
        auto getter,
        auto setter)
    {
        using THandlers = TPropertyFieldHandlers<decltype(getter), decltype(setter), TSerializer>;
        return TVirtualFieldSaveRegistrar(
            This_,
            Context_,
            THandlers::template MakeSaveHandler<TThis, TContext>(std::move(getter)));
    }

private:
    const TThis* const This_;
    TContext& Context_;
};

template <class TThis, class TContext>
class TBeforeSaveRegistrar
    : public TTypeRegistrarBase
{
public:
    TBeforeSaveRegistrar(const TThis* this_, TContext& context)
        : This_(this_)
        , Context_(context)
    { }

    using TBeforeSave = void (*)(const TThis*, TContext&);

    void BeforeSave(TBeforeSave handler)
    {
        handler(This_, Context_);
    }

private:
    const TThis* const This_;
    TContext& Context_;
};

template <class TThis, class TContext>
void SaveImpl(const TThis* this_, TContext& context)
{
    RunRegistrar<TThis>(TBeforeSaveRegistrar(this_, context));
    RunRegistrar<TThis>(TSaveBaseTypesRegistrar(this_, context));
    RunRegistrar<TThis>(TSaveFieldsRegistrar(this_, context));
}

////////////////////////////////////////////////////////////////////////////////

template <class TThis, class TContext>
class TLoadBaseTypesRegistrar
    : public TTypeRegistrarBase
{
public:
    TLoadBaseTypesRegistrar(TThis* this_, TContext& context)
        : This_(this_)
        , Context_(context)
    { }

    template <class TBase>
    void BaseType()
    {
        TMetadataTraits<TBase>::Load(This_, Context_);
    }

private:
    TThis* const This_;
    TContext& Context_;
};

template <auto Member, class TThis, class TContext, class TFieldSerializer>
class PHOENIX_REGISTRAR_NODISCARD TFieldLoadRegistrar
{
public:
    TFieldLoadRegistrar(
        TThis* this_,
        TContext& context,
        const char* name)
        : This_(this_)
        , Context_(context)
        , Name_(name)
    { }

    template <class TFieldSerializer_>
    TFieldLoadRegistrar(TFieldLoadRegistrar<Member, TThis, TContext, TFieldSerializer_>&& other)
        : This_(other.This_)
        , Context_(other.Context_)
        , Name_(other.Name_)
        , MinVersion_(other.MinVersion_)
        , MaxVersion_(other.MaxVersion_)
        , VersionFilter_(other.VersionFilter_)
        , MissingHandler_(other.MissingHandler_)
    { }

    using TVersion = typename TTraits<TThis>::TVersion;

    auto SinceVersion(TVersion version) &&
    {
        MinVersion_ = version;
        return TFieldLoadRegistrar(std::move(*this));
    }

    auto BeforeVersion(TVersion version) &&
    {
        MaxVersion_ = GetPreviousVersion(version);
        return TFieldLoadRegistrar(std::move(*this));
    }

    auto WhenMissing(TFieldMissingHandler<TThis, TContext> handler) &&
    {
        MissingHandler_ = handler;
        return TFieldLoadRegistrar(std::move(*this));
    }

    auto KeepWhenMissing() &&
    {
        return std::move(*this).WhenMissing([] (TThis* /*this_*/, TContext& /*context*/) { });
    }

    auto InVersions(TVersionFilter<TThis> filter) &&
    {
        VersionFilter_ = filter;
        return TFieldLoadRegistrar(std::move(*this));
    }

    template <class TFieldSerializer_>
    auto Serializer() &&
    {
        return TFieldLoadRegistrar<Member, TThis, TContext, TFieldSerializer_>(std::move(*this));
    }

    void operator()() &&
    {
        if (auto version = Context_.GetVersion(); version >= MinVersion_ && version <= MaxVersion_ && (!VersionFilter_ || VersionFilter_(version))) {
            Context_.Dumper().SetFieldName(Name_);
            TFieldSerializer::Load(Context_, This_->*Member);
        } else if (MissingHandler_) {
            MissingHandler_(This_, Context_);
        } else {
            ResetMissingField<Member>(This_);
        }
    }

private:
    template <auto Member_, class TThis_, class TContext_, class TFieldSerializer_>
    friend class TFieldLoadRegistrar;

    TThis* const This_;
    TContext& Context_;
    const char* const Name_;

    TVersion MinVersion_ = static_cast<TVersion>(std::numeric_limits<int>::min());
    //! Inclusive: the default comparison is then a tautology the optimizer drops.
    TVersion MaxVersion_ = static_cast<TVersion>(std::numeric_limits<int>::max());
    TVersionFilter<TThis> VersionFilter_ = nullptr;
    TFieldMissingHandler<TThis, TContext> MissingHandler_ = nullptr;
};

template <class TThis, class TContext, class THandler>
class PHOENIX_REGISTRAR_NODISCARD TVirtualFieldLoadRegistrar
{
public:
    TVirtualFieldLoadRegistrar(
        TThis* this_,
        TContext& context,
        const char* name,
        THandler loadHandler)
        : This_(this_)
        , Context_(context)
        , Name_(name)
        , LoadHandler_(std::move(loadHandler))
    { }

    TVirtualFieldLoadRegistrar(TVirtualFieldLoadRegistrar&& other) noexcept(std::is_nothrow_move_constructible_v<THandler>)
        : This_(other.This_)
        , Context_(other.Context_)
        , Name_(other.Name_)
        , LoadHandler_(std::move(other.LoadHandler_))
        , MinVersion_(other.MinVersion_)
        , MaxVersion_(other.MaxVersion_)
        , VersionFilter_(other.VersionFilter_)
        , MissingHandler_(other.MissingHandler_)
    { }

    using TVersion = typename TTraits<TThis>::TVersion;

    auto SinceVersion(TVersion version) &&
    {
        MinVersion_ = version;
        return TVirtualFieldLoadRegistrar(std::move(*this));
    }

    auto BeforeVersion(TVersion version) &&
    {
        MaxVersion_ = GetPreviousVersion(version);
        return TVirtualFieldLoadRegistrar(std::move(*this));
    }

    auto WhenMissing(TFieldMissingHandler<TThis, TContext> handler) &&
    {
        MissingHandler_ = handler;
        return TVirtualFieldLoadRegistrar(std::move(*this));
    }

    auto KeepWhenMissing() &&
    {
        return std::move(*this).WhenMissing([] (TThis* /*this_*/, TContext& /*context*/) { });
    }

    using TVersionFilter = bool (*)(TVersion version);

    auto InVersions(TVersionFilter filter) &&
    {
        VersionFilter_ = filter;
        return TVirtualFieldLoadRegistrar(std::move(*this));
    }

    void operator()() &&
    {
        if (auto version = Context_.GetVersion(); version >= MinVersion_ && version <= MaxVersion_ && (!VersionFilter_ || VersionFilter_(version))) {
            Context_.Dumper().SetFieldName(Name_);
            LoadHandler_(This_, Context_);
        } else if (MissingHandler_) {
            MissingHandler_(This_, Context_);
        }
    }

private:
    TThis* const This_;
    TContext& Context_;
    const char* const Name_;
    THandler LoadHandler_;

    TVersion MinVersion_ = static_cast<TVersion>(std::numeric_limits<int>::min());
    //! Inclusive: the default comparison is then a tautology the optimizer drops.
    TVersion MaxVersion_ = static_cast<TVersion>(std::numeric_limits<int>::max());
    TVersionFilter VersionFilter_ = nullptr;
    TFieldMissingHandler<TThis, TContext> MissingHandler_ = nullptr;
};

template <class TThis, class TContext>
class TLoadFieldsRegistrar
    : public TTypeRegistrarBase
{
public:
    TLoadFieldsRegistrar(TThis* this_, TContext& context)
        : This_(this_)
        , Context_(context)
    { }

    template <auto Member>
    auto Field(TFieldTag::TUnderlying /*tag*/, const char* name)
    {
        return TFieldLoadRegistrar<Member, TThis, TContext, TDefaultSerializer>(
            This_,
            Context_,
            name);
    }

    auto VirtualField(
        TFieldTag::TUnderlying /*tag*/,
        const char* name,
        auto loadHandler)
    {
        return TVirtualFieldLoadRegistrar(
            This_,
            Context_,
            name,
            std::move(loadHandler));
    }

    auto VirtualField(
        TFieldTag::TUnderlying tag,
        const char* name,
        auto loadHandler,
        auto&& /*saveHandler*/)
    {
        return VirtualField(
            tag,
            name,
            std::move(loadHandler));
    }

    template <class TSerializer = TDefaultSerializer>
    auto PropertyField(
        TFieldTag::TUnderlying tag,
        const char* name,
        auto getter,
        auto setter)
    {
        using THandlers = TPropertyFieldHandlers<decltype(getter), decltype(setter), TSerializer>;
        return VirtualField(
            tag,
            name,
            THandlers::template MakeLoadHandler<TThis, TContext>(std::move(setter)));
    }

private:
    TThis* const This_;
    TContext& Context_;
};

template <class TThis, class TContext>
class TAfterLoadRegistrar
    : public TTypeRegistrarBase
{
public:
    TAfterLoadRegistrar(TThis* this_, TContext& context)
        : This_(this_)
        , Context_(context)
    { }

    using TAfterLoad = void (*)(TThis*, TContext&);

    void AfterLoad(TAfterLoad handler)
    {
        handler(This_, Context_);
    }

private:
    TThis* const This_;
    TContext& Context_;
};

template <class TThis, class TContext>
struct TRuntimeTypeLoadSchedule;

template <class TThis, class TContext>
const TRuntimeTypeLoadSchedule<TThis, TContext>* FindRuntimeTypeLoadSchedule(TContext& context);

Y_NO_INLINE void CompatLoadImpl(auto* this_, auto& context, const auto& schedule);

template <class TThis, class TContext>
void LoadImpl(TThis* this_, TContext& context)
{
    RunRegistrar<TThis>(TLoadBaseTypesRegistrar(this_, context));
    if (const auto* runtimeSchedule = FindRuntimeTypeLoadSchedule<TThis>(context)) [[unlikely]] {
        CompatLoadImpl(this_, context, *runtimeSchedule);
    } else {
        RunRegistrar<TThis>(TLoadFieldsRegistrar<TThis, TContext>(this_, context));
    }
    RunRegistrar<TThis>(TAfterLoadRegistrar(this_, context));
}

////////////////////////////////////////////////////////////////////////////////

template <class TThis, class TContext>
struct TRuntimeFieldDescriptor
{
    TScheduledFieldLoadHandler<TThis, TContext> LoadHandler;
    TFieldMissingHandler<TThis, TContext> MissingHandler = nullptr;
};

template <auto Member, class TThis, class TContext, class TFieldSerializer>
class PHOENIX_REGISTRAR_NODISCARD TRuntimeFieldDescriptorBuilderRegistrar
{
public:
    using TRuntimeFieldDescriptor = NPhoenix::NDetail::TRuntimeFieldDescriptor<TThis, TContext>;

    explicit TRuntimeFieldDescriptorBuilderRegistrar(TRuntimeFieldDescriptor* descriptor)
        : Descriptor_(descriptor)
    { }

    template <class TFieldSerializer_>
    TRuntimeFieldDescriptorBuilderRegistrar(TRuntimeFieldDescriptorBuilderRegistrar<Member, TThis, TContext, TFieldSerializer_>&& other)
        : Descriptor_(other.Descriptor_)
    { }

    auto SinceVersion(auto /*version*/) &&
    {
        return std::move(*this);
    }

    auto BeforeVersion(auto /*version*/) &&
    {
        return std::move(*this);
    }

    auto InVersions(auto /*filter*/) &&
    {
        return std::move(*this);
    }

    auto WhenMissing(TFieldMissingHandler<TThis, TContext> handler) &&
    {
        Descriptor_->MissingHandler = handler;
        return std::move(*this);
    }

    auto KeepWhenMissing() &&
    {
        return std::move(*this).WhenMissing([] (TThis* /*this_*/, TContext& /*context*/) { });
    }

    template <class TFieldSerializer_>
    auto Serializer() &&
    {
        return TRuntimeFieldDescriptorBuilderRegistrar<Member, TThis, TContext, TFieldSerializer_>(std::move(*this));
    }

    void operator()() &&
    {
        Descriptor_->LoadHandler = [] (TThis* this_, TContext& context) {
            TFieldSerializer::Load(context, this_->*Member);
        };
    }

private:
    template <auto Member_, class TThis_, class TContext_, class TFieldSerializer_>
    friend class TRuntimeFieldDescriptorBuilderRegistrar;

    TRuntimeFieldDescriptor* const Descriptor_;
};

template <class TThis, class TContext>
class TRuntimeVirtualFieldDescriptorBuilderRegistrar
{
public:
    using TRuntimeFieldDescriptor = NPhoenix::NDetail::TRuntimeFieldDescriptor<TThis, TContext>;

    TRuntimeVirtualFieldDescriptorBuilderRegistrar(TRuntimeFieldDescriptor* descriptor)
        : Descriptor_(descriptor)
    { }

    using TVersion = typename TTraits<TThis>::TVersion;

    auto SinceVersion(TVersion version) &&
    {
        MinVersion_ = version;
        return *this;
    }

    auto BeforeVersion(TVersion version) &&
    {
        BeforeVersion_ = version;
        return *this;
    }

    auto InVersions(TVersionFilter<TThis> filter) &&
    {
        VersionFilter_ = filter;
        return *this;
    }

    auto WhenMissing(TFieldMissingHandler<TThis, TContext> handler) &&
    {
        Descriptor_->MissingHandler = handler;
        return std::move(*this);
    }

    auto KeepWhenMissing() &&
    {
        return std::move(*this).WhenMissing([] (TThis* /*this_*/, TContext& /*context*/) { });
    }

    template <class TFieldSerializer_>
    auto Serializer() &&
    {
        return std::move(*this);
    }

    void operator()() &&
    {
        bool haveSimpleFilter =
            MinVersion_ != static_cast<TVersion>(std::numeric_limits<int>::min()) ||
            BeforeVersion_ != static_cast<TVersion>(std::numeric_limits<int>::max());

        YT_VERIFY(
            !haveSimpleFilter || !VersionFilter_,
            "Cannot specify SinceVersion/BeforeVersion and InVersions at the same time");

        Descriptor_->LoadHandler = [
            since = MinVersion_,
            before = BeforeVersion_,
            filter = VersionFilter_,
            underlyingHandler = Descriptor_->LoadHandler
        ] (TThis* this_, TContext& context) {
            auto version = context.GetVersion();
            if (since <= version && version < before && (!filter || filter(version))) {
                underlyingHandler(this_, context);
            }
        };
    }

private:
    TRuntimeFieldDescriptor* const Descriptor_;
    TVersion MinVersion_ = static_cast<TVersion>(std::numeric_limits<int>::min());
    TVersion BeforeVersion_ = static_cast<TVersion>(std::numeric_limits<int>::max());
    TVersionFilter<TThis> VersionFilter_ = nullptr;
};

template <class TThis, class TContext>
class TRuntimeFieldDescriptorMapBuilderRegistrar
    : public TTypeRegistrarBase
{
public:
    using TRuntimeFieldDescriptor = NDetail::TRuntimeFieldDescriptor<TThis, TContext>;

    template <auto Member>
    auto Field(TFieldTag::TUnderlying tag, auto&& /*name*/)
    {
        auto* descriptor = AddField(tag);
        descriptor->MissingHandler = [] (TThis* this_, TContext& /*context*/) {
            ResetMissingField<Member>(this_);
        };
        return TRuntimeFieldDescriptorBuilderRegistrar<Member, TThis, TContext, TDefaultSerializer>(descriptor);
    }

    auto VirtualField(
        TFieldTag::TUnderlying tag,
        auto&& /*name*/,
        auto loadHandler)
    {
        auto* descriptor = AddField(tag);
        descriptor->LoadHandler = std::move(loadHandler);
        return TRuntimeVirtualFieldDescriptorBuilderRegistrar<TThis, TContext>(descriptor);
    }

    auto VirtualField(
        TFieldTag::TUnderlying tag,
        auto&& name,
        auto loadHandler,
        auto&& /*saveHandler*/)
    {
        return VirtualField(
            tag,
            name,
            std::move(loadHandler));
    }

    template <class TSerializer = TDefaultSerializer>
    auto PropertyField(
        TFieldTag::TUnderlying tag,
        auto&& name,
        auto getter,
        auto setter)
    {
        using THandlers = TPropertyFieldHandlers<decltype(getter), decltype(setter), TSerializer>;
        return VirtualField(
            tag,
            name,
            THandlers::template MakeLoadHandler<TThis, TContext>(std::move(setter)));
    }

    auto operator()() &&
    {
        return std::move(Map_);
    }

private:
    TRuntimeFieldDescriptorMap<TThis, TContext> Map_;

    TRuntimeFieldDescriptor* AddField(TFieldTag::TUnderlying tag)
    {
        auto it = EmplaceOrCrash(Map_, TFieldTag(tag), TRuntimeFieldDescriptor());
        return &it->second;
    }
};

template <class TThis, class TContext>
auto BuildRuntimeFieldDescriptorMap()
{
    return RunRegistrar<TThis>(TRuntimeFieldDescriptorMapBuilderRegistrar<TThis, TContext>());
}

////////////////////////////////////////////////////////////////////////////////

struct TTypeLoadSchedule
{
    std::vector<TFieldTag> LoadFieldTags;
    std::vector<TFieldTag> MissingFieldTags;
};

struct TRuntimeTypeLoadScheduleBase
{
    virtual ~TRuntimeTypeLoadScheduleBase() = default;
};

template <class TThis, class TContext>
struct TRuntimeTypeLoadSchedule
    : public TRuntimeTypeLoadScheduleBase
{
    std::vector<TScheduledFieldLoadHandler<TThis, TContext>> LoadFieldHandlers;
    std::vector<TFieldMissingHandler<TThis, TContext>> MissingFieldHandlers;
};

int AllocateRuntimeTypeLoadScheduleIndex();

template <class TThis, class TContext>
int GetRuntimeTypeLoadScheduleIndex()
{
    static const int Index = AllocateRuntimeTypeLoadScheduleIndex();
    return Index;
}

struct TUniverseLoadSchedule
{
    struct TRuntimeTypeLoadScheduleSlot
    {
        bool Initialized = false;
        std::unique_ptr<TRuntimeTypeLoadScheduleBase> Schedule;
    };

    THashMap<TTypeTag, TTypeLoadSchedule> LoadScheduleMap;
    //! Indexed by #GetRuntimeTypeLoadScheduleIndex.
    std::vector<TRuntimeTypeLoadScheduleSlot> RuntimeTypeLoadScheduleSlots;

    const TTypeLoadSchedule* FindTypeLoadSchedule(TTypeTag tag);

    template <class TThis, class TContext>
    const TRuntimeTypeLoadSchedule<TThis, TContext>* FindRuntimeTypeLoadSchedule();
};

//! Returns null if no type needs compat loading.
std::unique_ptr<TUniverseLoadSchedule> ComputeUniverseLoadSchedule(const TUniverseSchemaPtr& loadUniverseSchema);

template <class TThis, class TContext>
std::unique_ptr<TRuntimeTypeLoadSchedule<TThis, TContext>> BuildRuntimeTypeLoadSchedule(const TTypeLoadSchedule* schedule)
{
    if (!schedule) {
        return nullptr;
    }

    auto runtimeSchedule = std::make_unique<TRuntimeTypeLoadSchedule<TThis, TContext>>();
    runtimeSchedule->LoadFieldHandlers.reserve(schedule->LoadFieldTags.size());
    runtimeSchedule->MissingFieldHandlers.reserve(schedule->MissingFieldTags.size());

    const auto& runtimeFieldDescriptorMap = TMetadataOf<TThis>::GetRuntimeFieldDescriptorMap();
    for (auto fieldTag : schedule->LoadFieldTags) {
        runtimeSchedule->LoadFieldHandlers.push_back(GetOrCrash(runtimeFieldDescriptorMap, fieldTag).LoadHandler);
    }
    for (auto fieldTag : schedule->MissingFieldTags) {
        runtimeSchedule->MissingFieldHandlers.push_back(GetOrCrash(runtimeFieldDescriptorMap, fieldTag).MissingHandler);
    }

    return runtimeSchedule;
}

template <class TThis, class TContext>
const TRuntimeTypeLoadSchedule<TThis, TContext>* TUniverseLoadSchedule::FindRuntimeTypeLoadSchedule()
{
    auto index = GetRuntimeTypeLoadScheduleIndex<TThis, TContext>();
    if (index >= std::ssize(RuntimeTypeLoadScheduleSlots)) {
        RuntimeTypeLoadScheduleSlots.resize(index + 1);
    }

    auto& slot = RuntimeTypeLoadScheduleSlots[index];
    if (!slot.Initialized) {
        slot.Schedule = BuildRuntimeTypeLoadSchedule<TThis, TContext>(FindTypeLoadSchedule(TMetadataOf<TThis>::TypeTag));
        slot.Initialized = true;
    }

    return static_cast<const TRuntimeTypeLoadSchedule<TThis, TContext>*>(slot.Schedule.get());
}

template <class TThis, class TContext>
const TRuntimeTypeLoadSchedule<TThis, TContext>* FindRuntimeTypeLoadSchedule(TContext& context)
{
    // Contexts not derived from TLoadContext lack schema support and load solely by version.
    if constexpr (std::derived_from<TContext, TLoadContext>) {
        auto* schedule = context.GetLoadSchedule();
        if (!schedule) [[likely]] {
            return nullptr;
        }
        return schedule->template FindRuntimeTypeLoadSchedule<TThis, TContext>();
    } else {
        return nullptr;
    }
}

Y_NO_INLINE void CompatLoadImpl(auto* this_, auto& context, const auto& runtimeSchedule)
{
    for (const auto& handler : runtimeSchedule.LoadFieldHandlers) {
        handler(this_, context);
    }
    for (const auto& handler : runtimeSchedule.MissingFieldHandlers) {
        handler(this_, context);
    }
}

////////////////////////////////////////////////////////////////////////////////

struct TSerializer
{
    template <class T, class C>
    static void Save(C& context, const TIntrusivePtr<T>& ptr)
    {
        SaveImpl(context, ptr.Get());
    }

    template <class T, class C>
    static void Save(C& context, const std::unique_ptr<T>& ptr)
    {
        SaveImpl(context, ptr.get());
    }

    template <class T, class C>
    static void Save(C& context, T* ptr)
    {
        SaveImpl(context, ptr);
    }

    template <class T, class C>
    static void Save(C& context, const TWeakPtr<T>& ptr)
    {
        SaveImpl(context, ptr.Lock().Get());
    }

    template <class T, class C>
    static void SaveImpl(C& context, T* ptr)
    {
        using NYT::Save;

        if (!ptr) {
            Save(context, NullObjectId);
            return;
        }

        auto* basePtr = static_cast<typename TPolymorphicTraits<T>::TBase*>(ptr);
        auto typeIndex = TPolymorphicTraits<T>::Polymorphic ? std::make_optional<std::type_index>(typeid(*ptr)) : std::nullopt;
        auto objectId = context.FindObjectId(basePtr, typeIndex);
        if (objectId != NullObjectId) {
            Save(context, objectId);
            return;
        }

        objectId = context.GenerateObjectId(basePtr, typeIndex);

        Save(context, TObjectId(objectId.Underlying() | InlineObjectIdMask.Underlying()));
        if constexpr(TPolymorphicTraits<T>::Polymorphic) {
            const auto& universeDescriptor = ITypeRegistry::Get()->GetUniverseDescriptor();
            const auto& typeDescriptor = universeDescriptor.GetTypeDescriptorByTypeIndexOrThrow(*typeIndex);
            Save(context, typeDescriptor.GetTag());
        }
        Save(context, *ptr);
    }

    template <class T, class C>
    static void Load(C& context, TIntrusivePtr<T>& ptr)
    {
        T* rawPtr = nullptr;
        LoadImpl</*Inplace*/ false, /*UseRefCountedConstructor*/ std::is_final_v<T>>(context, rawPtr);
        ptr.Reset(rawPtr);
    }

    template <class T, class C>
    static void InplaceLoad(C& context, const TIntrusivePtr<T>& ptr)
    {
        T* rawPtr = ptr.Get();
        LoadImpl</*Inplace*/ true, /*UseRefCountedConstructor*/ false>(context, rawPtr);
    }

    template <class T, class C>
    static void Load(C& context, std::unique_ptr<T>& ptr)
    {
        T* rawPtr = nullptr;
        LoadImpl</*Inplace*/ false, /*UseRefCountedConstructor*/ false>(context, rawPtr);
        ptr.reset(rawPtr);
    }

    template <class T, class C>
    static void InplaceLoad(C& context, const std::unique_ptr<T>& ptr)
    {
        T* rawPtr = ptr.get();
        LoadImpl</*Inplace*/ true, /*UseRefCountedConstructor*/ false>(context, rawPtr);
    }

    template <class T, class C>
    static void Load(C& context, T*& rawPtr)
    {
        rawPtr = nullptr;
        LoadImpl</*Inplace*/ false, /*UseRefCountedConstructor*/ false>(context, rawPtr);
    }

    template <class T, class C>
    static void InplaceLoad(C& context, T* rawPtr)
    {
        LoadImpl</*Inplace*/ true, /*UseRefCountedConstructor*/ false>(context, rawPtr);
    }

    template <class T, class C>
    static void Load(C& context, TWeakPtr<T>& ptr)
    {
        T* rawPtr = nullptr;
        LoadImpl</*Inplace*/ false, /*UseRefCountedConstructor*/ std::is_final_v<T>>(context, rawPtr);
        ptr.Reset(rawPtr);
    }

    template <bool Inplace, bool UseRefCountedConstructor, class T, class C>
    static void LoadImpl(C& context, T*& rawPtr)
    {
        using TBase = typename TPolymorphicTraits<T>::TBase;
        using NYT::Load;

        auto objectId = LoadSuspended<TObjectId>(context);
        if (objectId == NullObjectId) {
            rawPtr = nullptr;
            return;
        }

        if (TObjectId(objectId.Underlying() & InlineObjectIdMask.Underlying())) {
            if constexpr(Inplace) {
                YT_VERIFY(rawPtr);
                if constexpr(TPolymorphicTraits<T>::Polymorphic) {
                    auto runtimeTypeIndex = std::type_index(typeid (*rawPtr));
                    const auto& universeDescriptor = ITypeRegistry::Get()->GetUniverseDescriptor();
                    const auto& typeDescriptor = universeDescriptor.GetTypeDescriptorByTypeIndexOrThrow(runtimeTypeIndex);
                    auto runtimeTag = typeDescriptor.GetTag();
                    auto streamTag = LoadSuspended<TTypeTag>(context);
                    YT_VERIFY(streamTag == runtimeTag);
                }
            } else {
                if constexpr(TPolymorphicTraits<T>::Polymorphic) {
                    auto tag = LoadSuspended<TTypeTag>(context);
                    const auto& descriptor = ITypeRegistry::Get()->GetUniverseDescriptor().GetTypeDescriptorByTagOrThrow(tag);
                    rawPtr = descriptor.template ConstructOrThrow<T>();
                } else if constexpr (UseRefCountedConstructor) {
                    rawPtr = static_cast<T*>(TRefCountedFactory<T>::ConcreteConstructor());
                } else {
                    using TFactory = typename TFactoryTraits<T>::TFactory;
                    static_assert(TFactory::ConcreteConstructor);
                    rawPtr = static_cast<T*>(TFactory::ConcreteConstructor());
                }
                if constexpr (std::derived_from<T, TRefCounted> || UseRefCountedConstructor) {
                    context.Deleters_.push_back([=] { Unref(rawPtr); });
                }
            }

            TBase* basePtr = rawPtr;
            context.RegisterObject(TObjectId(objectId.Underlying() & ~InlineObjectIdMask.Underlying()), basePtr);

            Load(context, *rawPtr);
        } else {
            auto* basePtr = static_cast<TBase*>(context.GetObject(objectId));
            rawPtr = dynamic_cast<T*>(basePtr);
        }
    }
};

#undef PHOENIX_REGISTRAR_NODISCARD

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPhoenix::NDetail

namespace NYT {

////////////////////////////////////////////////////////////////////////////////

template <class T, class C>
    requires (std::derived_from<C, NPhoenix::NDetail::TContextBase>) && (
        std::same_as<T, TIntrusivePtr<typename T::TUnderlying>> ||
        std::same_as<T, std::unique_ptr<typename T::element_type>> ||
        std::is_pointer_v<T> ||
        std::same_as<T, TWeakPtr<typename T::TUnderlying>>)
struct TSerializerTraits<T, C>
{
    using TSerializer = NPhoenix::NDetail::TSerializer;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT
