#pragma once

#include <yt/yt/client/table_client/public.h>
#include <yt/yt/core/yson/public.h>

#include <vector>

namespace NYT::NComplexTypes {

////////////////////////////////////////////////////////////////////////////////

Y_FORCE_INLINE void EnsureYsonToken(
    const NTableClient::TComplexTypeFieldDescriptor& descriptor,
    const NYson::TYsonPullParserCursor& cursor,
    NYson::EYsonItemType expected);

void ThrowUnexpectedYsonTokenException(
    const NTableClient::TComplexTypeFieldDescriptor& descriptor,
    const NYson::TYsonPullParserCursor& cursor,
    const std::vector<NYson::EYsonItemType>& expected);

//! Throws if #cursor points to the end of a variant list, i.e. the variant value is missing.
void EnsureVariantValuePresent(
    const NTableClient::TComplexTypeFieldDescriptor& descriptor,
    const NYson::TYsonPullParserCursor& cursor);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NComplexTypes

#define CHECK_YSON_TOKEN_INL_H_
#include "check_yson_token-inl.h"
#undef CHECK_YSON_TOKEN_INL_H_
