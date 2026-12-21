# Installing the {{ ydb-short-name }} SDK

<!-- markdownlint-disable blanks-around-fences -->

Follow the instructions below to quickly install the OpenSource SDK. Make sure to preinstall and configure tools for working with the selected programming language and package managers on your workstation.

The build process using the source code is described in the source code repositories on GitHub. Follow the links given on the [{{ ydb-short-name }} SDK - Overview](../index.md) page.

{% list tabs %}

- Go

  Run the command from the command line:

  {% include [install/cmd_go.md](install/cmd_go.md) %}

  To ensure that the installation is successful, make sure that your environment is running [Go](https://go.dev/doc/install) 1.17 or higher.

- Java

  Add dependencies to the Maven project as described in the ["Install the SDK"](https://github.com/ydb-platform/ydb-java-sdk#install-the-sdk) step of the `readme.md` file in the source code repository.

- Python

  Run the command from the command line:

  {% include [install/cmd_python.md](install/cmd_python.md) %}

  If the command fails, make sure your environment has [Python](https://www.python.org/downloads/) 3.8 or newer installed with the [pip](https://pypi.org/project/pip/) package manager enabled.

- C# (.NET)

  {% include [install/cmd_dotnet.md](install/cmd_dotnet.md) %}

- JavaScript

  {% include [install/cmd_npm.md](install/cmd_npm.md) %}

  The minimum supported [Node.js®](https://nodejs.org/en/download) version is 20.19.

- Rust

  {% include [install/cmd_rust.md](install/cmd_rust.md) %}

- C++

  Choose an installation method for your platform. Look for packages and archives under **Assets** in the [SDK release on GitHub](https://github.com/ydb-platform/ydb-cpp-sdk/releases). If the release doesn't include the file you need, build the SDK from source.

  ## Ubuntu 24.04 (amd64)

  Install both packages from the same release. The example uses `v3.28.0`. To install a different version, change `TAG`.

  {% include [install/cmd_cpp_deb.md](install/cmd_cpp_deb.md) %}

  The `yandex-googleapis-api-common-protos` package provides a required dependency. The `libydb-cpp-dev` package contains the static library, headers, and CMake configuration. Pass `-DCMAKE_PREFIX_PATH=/usr/share/yandex` when configuring your project.

  Download any optional plugins you need from the same release and install them with `sudo apt install ./filename.deb`.

  - `libydb-cpp-iam-dev` provides IAM authentication.
  - `libydb-cpp-otel-metrics-dev` provides OpenTelemetry metrics.
  - `libydb-cpp-otel-tracing-dev` provides OpenTelemetry tracing. Install it together with the metrics plugin.

  ## macOS (Apple Silicon)

  To build the latest code from the `main` branch, add the SDK repository as a [Homebrew](https://brew.sh/) tap and install the formula with `--HEAD`.

  ```bash
  brew tap ydb-platform/ydb-cpp-sdk https://github.com/ydb-platform/ydb-cpp-sdk.git
  brew install --HEAD ydb-platform/ydb-cpp-sdk/ydb-cpp-sdk
  ```

  Copy the `CMAKE_PREFIX_PATH` value from the Homebrew output. To update the SDK, run `brew upgrade --fetch-HEAD ydb-platform/ydb-cpp-sdk/ydb-cpp-sdk`.

  To use a specific release on macOS 26 or later, extract `ydb-cpp-sdk-<version>-macos-arm64.tar.gz` from that release. Run `brew install libidn libidn2 libnghttp2 openssl@3` to install the dependencies. Add the extracted SDK directory and the dependency prefixes to `CMAKE_PREFIX_PATH`. Use `brew --prefix` to find each prefix, for example, `brew --prefix libidn`.

  ## Windows (x64)

  To install with [Chocolatey](https://chocolatey.org/), download `ydb-cpp-sdk.<version>.nupkg` from the release. Open PowerShell as an administrator in the directory containing the package and use that directory as the source.

  ```powershell
  choco install ydb-cpp-sdk --source="$PWD"
  ```

  Chocolatey installs the SDK in `$env:ChocolateyInstall\lib\ydb-cpp-sdk\tools\sdk`. To upgrade, download the new package into the same directory and run `choco upgrade ydb-cpp-sdk --source="$PWD"`.

  To install without Chocolatey, extract `ydb-cpp-sdk-<version>-windows-x64.zip` from the release.

  For both methods, use `clang-cl` with the Visual Studio 2022 x64 toolchain and a Release build with `-DCMAKE_MSVC_RUNTIME_LIBRARY=MultiThreaded`. Set `CMAKE_PREFIX_PATH` to a semicolon-separated list of the SDK directory and the prefixes of compatible static x64 Release builds of OpenSSL and GNU libiconv.

  ## Build from source

  Install the [build dependencies](https://github.com/ydb-platform/ydb-cpp-sdk#prerequisites), clone the [SDK repository](https://github.com/ydb-platform/ydb-cpp-sdk), and switch to its root directory. The example uses Clang. For GCC, replace `release-clang` with `release-gcc`.

  {% include [install/cmd_cpp_build.md](install/cmd_cpp_build.md) %}

  Pass `-DCMAKE_PREFIX_PATH="$HOME/ydb-cpp-sdk-install"` when configuring your project.

  ## Use the SDK in a CMake project

  Add the following calls to `CMakeLists.txt` after defining the `myapp` target to find the SDK and link the `Driver` and `Table` components. Replace `myapp` with your application's target name.

  {% include [install/cmd_cpp_cmake.md](install/cmd_cpp_cmake.md) %}

- PHP

  {% include [install/cmd_php.md](install/cmd_php.md) %}

{% endlist %}
