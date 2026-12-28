#pragma once

#include <yt/yt/core/ytree/public.h>

#include <library/cpp/skiff/public.h>

namespace NYT::NSkiffExt {

////////////////////////////////////////////////////////////////////////////////

// YT aims to adhere to the Avro specification (https://avro.apache.org/docs/1.12.0/specification).
//
// YT rejects schemas with recursive types or `fixed` sizes above `NSkiff::MaxStringLength` bytes.
//
// The remaining schemas are divided into three sets:
// 1. schemas that both the spec and YT accept
// 2. schemas that YT accepts and the spec rejects
// 3. schemas that both YT and the spec reject
// This means that among the remaining schemas there are none that YT rejects and the spec accepts.
//
// The second set exists only because we don't validate the schema attributes we don't use.
// YT may start rejecting schemas it previously accepted, but only if the spec rejects them
// as well.
// In other words, between versions a schema can be moved only from the second set to the third.
//
// The fields we currently ignore and therefore don't validate:
// - record:
//     - doc
//     - aliases
//     - in each entry of `fields`:
//         - doc
//         - order
//         - aliases
//         - default
// - enum:
//     - doc
//     - aliases
//     - default
// - fixed:
//     - aliases
//
// Caveat: YT validates `utf8` and `json` values leniently, allowing surrogate code points.
// Skiff validates `Utf8Var` values strictly.
// A read from YT can therefore fail for `utf8` or `json` values if the corresponding Skiff type
// is `Utf8Var`.
NSkiff::TSkiffSchemaPtr ParseAvroSchema(const NYTree::INodePtr& schemaNode);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSkiffExt
