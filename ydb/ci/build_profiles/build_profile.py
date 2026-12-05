"""Translate a named build profile to an argument vector for ya make."""

import argparse
import logging
import os
import subprocess
import shlex
from pathlib import Path

import yaml

PROFILE_PATH = Path("ydb/ci/build_profiles/profiles.yaml")


def load_profiles(path=None):
    with Path(path or PROFILE_PATH).open() as stream:
        return yaml.safe_load(stream)


def load_ci_profiles():
    ref = os.environ.get("GITHUB_WORKFLOW_SHA")
    if not ref:
        return None
    # Read from the exact workflow revision, never from a moving main branch.
    command = ["git", "show", f"{ref}:{PROFILE_PATH}"]
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode:
        subprocess.run(["git", "fetch", "--no-tags", "--depth=1", "origin", ref], check=True)
        result = subprocess.run(command, capture_output=True, text=True, check=True)
    profiles = yaml.safe_load(result.stdout)
    if not isinstance(profiles, dict):
        raise ValueError("CI build profiles must be a mapping")
    return profiles


def resolve_profile(name, fallback=None):
    profiles = load_profiles() if PROFILE_PATH.is_file() else {}
    if not isinstance(profiles, dict):
        raise ValueError("Build profiles must be a mapping")
    if name in profiles:
        args = profiles[name]
    elif fallback is not None and name in fallback:
        args = fallback[name]
    else:
        ci_profiles = load_ci_profiles() or {}
        if name not in ci_profiles:
            raise ValueError(f"Unknown build profile: {name}")
        args = ci_profiles[name]
    if not isinstance(args, list) or not args or any(
        not isinstance(arg, str) or not arg or "\n" in arg or "\r" in arg for arg in args
    ):
        raise ValueError(f"Build profile {name!r} must contain a list of nonempty arguments without line breaks")
    sanitizer = ""
    for i, arg in enumerate(args):
        if arg.startswith("--sanitize="):
            sanitizer = arg.partition("=")[2]
        elif arg == "--sanitize" and i + 1 < len(args):
            sanitizer = args[i + 1]
    return {"args": args, "sanitize": sanitizer}


def profile_for_preset(preset):
    return {
        "relwithdebinfo": "ci-tests",
        "release-asan": "ci-tests-asan",
        "release-tsan": "ci-tests-tsan",
        "release-msan": "ci-tests-msan",
        "debug": "dev-cache-warm-debug",
        "profile": "release",
    }.get(preset, preset)


def portable_reproduction_args(args, profile_args=()):
    # Reports are public: never copy arbitrary test environments or credentials.
    # Preserve only compiler options understood by the shared profiles.
    value_options = {"--build", "--sanitize"}
    definitions = {"HARDENING", "CFLAGS", "DEBUGINFO_LINES_ONLY"}
    # Profile definitions are already public; retain their effective overrides too.
    definitions.update(arg[2:].split("=", 1)[0] for arg in profile_args if arg.startswith("-D"))
    result = []
    index = 0
    while index < len(args):
        arg = args[index]
        if arg == "-D":
            if index + 1 < len(args):
                definition = args[index + 1]
                if definition.split("=", 1)[0] in definitions:
                    result.append("-D" + definition)
            index += 2
            continue
        if arg in value_options:
            if index + 1 < len(args):
                result.extend(args[index:index + 2])
            index += 2
            continue
        if arg in {"--thinlto", "--no-thinlto"} or any(arg.startswith(opt + "=") for opt in value_options):
            result.append(arg)
        elif arg.startswith("-D") and arg[2:].split("=", 1)[0] in definitions:
            result.append(arg)
        index += 1
    return shlex.join([*profile_args, *result])


def reproduction_args(name):
    # A missing/invalid profile must not hide the test results themselves.
    try:
        return shlex.join(resolve_profile(profile_for_preset(name))["args"])
    except (OSError, ValueError, TypeError, KeyError, subprocess.CalledProcessError, yaml.YAMLError) as error:
        logging.warning("Cannot generate a reproduction command for profile %r: %s", name, error)
        return ""


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile")
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--preset", action="store_true", help="Resolve a CI preset name")
    options = parser.parse_args(argv)
    try:
        profile = resolve_profile(profile_for_preset(options.profile) if options.preset else options.profile)
    except (ValueError, OSError, subprocess.CalledProcessError, yaml.YAMLError) as error:
        parser.error(str(error))
    output_dir = Path(options.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "args").write_text("\n".join(profile["args"]) + "\n")
    (output_dir / "sanitize").write_text(profile["sanitize"] + "\n")


if __name__ == "__main__":
    main()
