#pragma once

#include "public.h"

#include <library/cpp/yt/yson/public.h>

namespace NYT::NPhoenix {

////////////////////////////////////////////////////////////////////////////////

/*
 * Generates |Serialize| function for serializing (dumping) objects into YSON.
 * Must be used in conjunction with PHOENIX_DECLARE_* / PHOENIX_DEFINE_* macros.
 *
 * This file contains lightweight PHOENIX_DECLARE_YSON_* macros.
 * For PHOENIX_DEFINE_YSON_* macros, see yson_def.h.
 *
 * Fields are serialized via |Serialize|. Dump failures name the failing field.
 * Virtual fields are skipped unless they provide a |YsonDumper| callback.
 */

//! Declares YSON serialization mixin for a type.
#define PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(type)

//! Similar to PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN but makes the dump virtual:
//! |Serialize| for this type dumps the fields of the most derived type.
//! Every descendant must then use PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN
//! (or its template counterpart); dumping an object whose dynamic type lacks it throws.
#define PHOENIX_DECLARE_YSON_DUMPABLE_VIRTUAL_MIXIN(type)

//! Declares YSON serialization mixin for a descendant of a type with a virtual one.
#define PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(type)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPhoenix

#define YSON_DECL_INL_H_
#include "yson_decl-inl.h"
#undef YSON_DECL_INL_H_
