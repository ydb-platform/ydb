```bash
TAG=v3.28.0
BASE="https://github.com/ydb-platform/ydb-cpp-sdk/releases/download/${TAG}"

wget "${BASE}/yandex-googleapis-api-common-protos_1.0.0_amd64.deb"
wget "${BASE}/libydb-cpp-dev_${TAG#v}_amd64.deb"

sudo apt-get update
sudo apt-get install ./yandex-googleapis-api-common-protos_1.0.0_amd64.deb \
    "./libydb-cpp-dev_${TAG#v}_amd64.deb"
```
