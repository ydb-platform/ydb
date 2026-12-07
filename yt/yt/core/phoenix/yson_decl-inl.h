#ifndef YSON_DECL_INL_H_
#error "Direct inclusion of this file is not allowed, include yson_decl.h"
// For the sake of sane code completion.
#include "yson_decl.h"
#endif

#include <library/cpp/yt/yson/public.h>

namespace NYT::NPhoenix {

////////////////////////////////////////////////////////////////////////////////

#undef PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN
#undef PHOENIX_DECLARE_YSON_DUMPABLE_VIRTUAL_MIXIN
#undef PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN

////////////////////////////////////////////////////////////////////////////////

#define PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN__IMPL(type, prefix, suffix)            \
public:                                                                            \
    friend void Serialize(const type& obj, ::NYT::NYson::IYsonConsumer* consumer); \
                                                                                   \
private:                                                                           \
    prefix void YsonSerializeFields(::NYT::NYson::IYsonConsumer* consumer) const suffix

#define PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(type)                                  \
    PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN__IMPL(type, , )

#define PHOENIX_DECLARE_YSON_DUMPABLE_VIRTUAL_MIXIN(type)                          \
public:                                                                            \
    static constexpr bool YsonDumpableVirtual = true;                              \
                                                                                   \
    PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN__IMPL(type, virtual, )

#define PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(type)                      \
public:                                                                            \
    static constexpr bool YsonDumpableVirtual = true;                              \
                                                                                   \
    PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN__IMPL(type, , override)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPhoenix
