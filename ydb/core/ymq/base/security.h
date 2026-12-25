#pragma once

#include <util/generic/strbuf.h>
#include <util/generic/string.h>

#include <tuple>

namespace NKikimr::NSQS {

template <typename TReq>
TString ExtractSecurityToken(const TReq& request) {
    if (request.HasCredentials()) {
        switch (request.GetCredentials().AccessKey_case()) {
            case TCredentials::kOAuthToken: {
                return request.GetCredentials().GetOAuthToken();
            }
            case TCredentials::kTvmTicket: {
                return request.GetCredentials().GetTvmTicket();
            }
            case TCredentials::kStaticCreds: {
                return request.GetCredentials().GetStaticCreds();
            }
            default: {
                // leave the token empty
            }
        }
    }

    return {};
}

// Returns user name, folder id and user SID
inline std::tuple<TString, TString, TString> ParseCloudSecurityToken(TStringBuf token) {
    const TString userName(token.NextTok(':'));
    const TString folderId(token.NextTok(':'));
    const TString userSID(token.NextTok(':'));
    return {userName, folderId, userSID};
}

} // namespace NKikimr::NSQS
