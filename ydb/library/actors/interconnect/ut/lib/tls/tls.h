#pragma once

#include <util/system/tempfile.h>

namespace NInterconnect {

TString GetPrivateKeyForTest();
TString GetCertificateForTest();
TTempFile MakeTempCaFileForTest();

}
