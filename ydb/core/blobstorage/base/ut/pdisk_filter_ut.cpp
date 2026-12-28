#include <ydb/core/blobstorage/base/pdisk_filter.h>
#include <ydb/core/protos/blobstorage_base3.pb.h>
#include <ydb/library/actors/protos/interconnect.pb.h>

#include <library/cpp/testing/gtest/gtest.h>

namespace NKikimr {
namespace {

TEST(PDiskFilter, UnknownEnumValueCountsAsUnknownField) {
    NKikimrBlobStorage::TPDiskFilter::TRequiredProperty property;
    property.SetType(NKikimrBlobStorage::SSD);
    EXPECT_FALSE(HasUnknownPDiskFilterFields(property));
    // proto3 keeps an enum value this binary does not know in the field itself, not in the unknown field set.
    property.SetType(static_cast<NKikimrBlobStorage::EPDiskType>(100));
    EXPECT_TRUE(property.GetReflection()->GetUnknownFields(property).empty());
    EXPECT_TRUE(HasUnknownPDiskFilterFields(property));

    auto *location = property.MutableLocation();
    location->SetDataCenter("dc");
    EXPECT_FALSE(HasUnknownPDiskFilterFields(property));
    location->GetReflection()->MutableUnknownFields(location)->AddVarint(100, 7);
    EXPECT_TRUE(HasUnknownPDiskFilterFields(property));
}

} // namespace
} // namespace NKikimr
