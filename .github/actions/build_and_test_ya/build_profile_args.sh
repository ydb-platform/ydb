# Sourced by the build step to populate its Bash argument array and test policy.
DASHBOARD_SANITIZER=""

if [[ -n "$BUILD_PROFILE" ]]; then
  if [[ -n "$ADDITIONAL_YA_MAKE_ARGS" && "$ADDITIONAL_YA_MAKE_ARGS" != "-DDEBUGINFO_LINES_ONLY" ]]; then
    echo "::error::With build_profile, additional_ya_make_args must be empty or -DDEBUGINFO_LINES_ONLY"
    exit 1
  fi

  if [[ ! -f "$BUILD_PROFILES_SNAPSHOT" ]]; then
    echo "::error::build_profiles_snapshot must point to a readable CI profile module when build_profile is set"
    exit 1
  fi
  profile_dir="$TMP_DIR/build-profile"
  python3 -I "$BUILD_PROFILES_SNAPSHOT" "$BUILD_PROFILE" --output-dir "$profile_dir"
  mapfile -t profile_args < "$profile_dir/args"
  DASHBOARD_SANITIZER=$(<"$profile_dir/sanitize")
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
    args_file="$TMP_DIR/additional-ya-make-args"
    python3 -c '
import os
import shlex
import sys

try:
    args = shlex.split(os.environ["ADDITIONAL_YA_MAKE_ARGS"])
except ValueError as error:
    raise SystemExit(f"Invalid additional_ya_make_args: {error}")
for arg in args:
    sys.stdout.buffer.write(os.fsencode(arg) + bytes(1))
' > "$args_file" || exit 1
    mapfile -d "" -t additional_args < "$args_file"
    params+=("${additional_args[@]}")
  fi
fi

# A checkout profile may change compiler flags, but not the required test policy.
if [[ "$BUILD_PRESET" == release-tsan || "$BUILD_PRESET" == release-msan ]]; then
  if [ -z "$TEST_RETRY_COUNT" ]; then
    TEST_RETRY_COUNT=1
  fi
  IS_TEST_RESULT_IGNORED=1
fi
