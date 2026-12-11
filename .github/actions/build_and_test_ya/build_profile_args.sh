# Sourced by the build step to populate its Bash argument array and test policy.
DASHBOARD_SANITIZER=""

if [[ -n "$BUILD_PROFILE" ]]; then
  if [[ -n "$ADDITIONAL_YA_MAKE_ARGS" && "$ADDITIONAL_YA_MAKE_ARGS" != "-DDEBUGINFO_LINES_ONLY" ]]; then
    echo "::error::With build_profile, additional_ya_make_args must be empty or -DDEBUGINFO_LINES_ONLY"
    exit 1
  fi

  profile_dir=$(mktemp -d)
  python3 -I "$BUILD_PROFILES_SNAPSHOT" "$BUILD_PROFILE" --output-dir "$profile_dir"
  mapfile -t profile_args < "$profile_dir/args"
  params+=("${profile_args[@]}")
  DASHBOARD_SANITIZER=$(<"$profile_dir/sanitize")
  rm -r -- "$profile_dir"
else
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
      ;;
    release-msan)
      params+=(
        --build "release" --sanitize="memory"
      )
      DASHBOARD_SANITIZER="memory"
      ;;
    *)
      echo "Invalid preset: $BUILD_PRESET"
      exit 1
      ;;
  esac

  if [[ -n "$ADDITIONAL_YA_MAKE_ARGS" ]]; then
    params+=($ADDITIONAL_YA_MAKE_ARGS)
  fi
fi

if [[ "$DASHBOARD_SANITIZER" == thread || "$DASHBOARD_SANITIZER" == memory ]]; then
  if [ -z "$TEST_RETRY_COUNT" ]; then
    TEST_RETRY_COUNT=1
  fi
  IS_TEST_RESULT_IGNORED=1
fi
