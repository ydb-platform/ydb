# Sourced by the build step to populate its Bash argument array and test policy.
DASHBOARD_SANITIZER=""

case "$BUILD_PRESET" in
  debug)
    params+=(--build "debug")
    ;;
  relwithdebinfo)
    params+=(--build "relwithdebinfo")
    ;;
  release)
    params+=(--build "release")
    ;;
  release-asan)
    params+=(
      --build "release" --sanitize="address"
    )
    DASHBOARD_SANITIZER="address"
    ;;
  release-tsan)
    params+=(
      --build "release" --sanitize="thread"
    )
    DASHBOARD_SANITIZER="thread"
    if [ -z "$TEST_RETRY_COUNT" ]; then
      TEST_RETRY_COUNT=1
    fi
    IS_TEST_RESULT_IGNORED=1
    ;;
  release-msan)
    params+=(
      --build "release" --sanitize="memory"
    )
    DASHBOARD_SANITIZER="memory"
    if [ -z "$TEST_RETRY_COUNT" ]; then
      TEST_RETRY_COUNT=1
    fi
    IS_TEST_RESULT_IGNORED=1
    ;;
  *)
    echo "Invalid preset: $BUILD_PRESET"
    exit 1
    ;;
esac
