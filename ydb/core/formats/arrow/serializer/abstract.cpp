#include "abstract.h"
#include "native.h"
#include <ydb/library/conclusion/verify/verify.h>
namespace NKikimr::NArrow::NSerialization {

NKikimr::TConclusionStatus TSerializerContainer::DeserializeFromProto(const NKikimrSchemeOp::TCompressionOptions& proto) {
    NKikimrSchemeOp::TOlapColumn::TSerializer serializerProto;
    serializerProto.SetClassName(NArrow::NSerialization::TNativeSerializer::GetClassNameStatic());
    *serializerProto.MutableArrowCompression() = proto;
<<<<<<< HEAD
    AFL_VERIFY(Initialize(NArrow::NSerialization::TNativeSerializer::GetClassNameStatic(), true));
=======
    YDB_LOG_VERIFY_OR_THROW(Initialize(NArrow::NSerialization::TNativeSerializer::GetClassNameStatic(), true));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return GetObjectPtr()->DeserializeFromProto(serializerProto);
}

NKikimr::TConclusionStatus TSerializerContainer::DeserializeFromRequest(NYql::TFeaturesExtractor& features) {
    const std::optional<TString> className = features.Extract("SERIALIZER.CLASS_NAME");
    if (!className) {
        return TConclusionStatus::Success();
    }
    if (!TBase::Initialize(*className)) {
        return TConclusionStatus::Fail("do not know anything about class_name=" + *className);
    }
    return TBase::GetObjectPtr()->DeserializeFromRequest(features);
}

std::shared_ptr<ISerializer> TSerializerContainer::GetDefaultSerializer() {
    return std::make_shared<TNativeSerializer>();
}
std::shared_ptr<ISerializer> TSerializerContainer::GetFastestSerializer() {
    return std::make_shared<TNativeSerializer>(arrow::Compression::UNCOMPRESSED);
}


}
