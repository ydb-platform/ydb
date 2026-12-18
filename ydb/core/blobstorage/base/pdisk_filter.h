#pragma once

#include <ydb/core/protos/blobstorage_config.pb.h>

namespace NKikimr {

// Unknown fields anywhere inside a required property, including enum values this binary does not know, make the
// entire filter ineligible.
bool HasUnknownPDiskFilterFields(const NKikimrBlobStorage::TPDiskFilter::TRequiredProperty& property);

} // namespace NKikimr
