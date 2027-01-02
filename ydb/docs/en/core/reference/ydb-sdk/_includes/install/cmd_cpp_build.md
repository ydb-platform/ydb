```bash
cmake --preset release-clang -DYDB_SDK_INSTALL=ON
cmake --build build --parallel
cmake --install build --prefix "$HOME/ydb-cpp-sdk-install"
```
