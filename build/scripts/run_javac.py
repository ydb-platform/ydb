import sys
import subprocess
import optparse
import os
import re

# Explicitly enable local imports
# Don't forget to add imported scripts to inputs of the calling command!
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

COLD_C1_FLAG = '-J-XX:TieredStopAtLevel=1'


def parse_args(args=None):
    parser = optparse.OptionParser()
    parser.disable_interspersed_args()
    parser.add_option('--sources-list')
    parser.add_option('--classpath-jar', help='build from trailing --classpath-entries arguments if sources exist')
    parser.add_option('--cold-c1-max-files', type='int')
    parser.add_option('--cold-c1-force', default=False, action='store_true')
    parser.add_option('--error-prone')
    parser.add_option('--error-prone-plugin-cplst', action='append', default=[])
    parser.add_option('--verbose', default=False, action='store_true')
    parser.add_option('--remove-notes', default=False, action='store_true')
    parser.add_option('--ignore-errors', default=False, action='store_true')
    parser.add_option('--kotlin', default=False, action='store_true')
    parser.add_option('--with-setup-java-tmpdir', default=False, action='store_true')
    parser.add_option('--subprocess-jvm-opt', action='append', dest='subprocess_jvm_opts', default=[])
    opts, cmd = parser.parse_args(args)
    if opts.subprocess_jvm_opts and not opts.kotlin:
        parser.error('--subprocess-jvm-opt is only supported with --kotlin')
    return opts, cmd


COLORING = {
    r'^(?P<path>.*):(?P<line>\d*): error: (?P<msg>.*)': lambda m: '[[unimp]]{path}[[rst]]:[[alt2]]{line}[[rst]]: [[c:light-red]]error[[rst]]: [[bad]]{msg}[[rst]]'.format(
        path=m.group('path'),
        line=m.group('line'),
        msg=m.group('msg'),
    ),
    r'^(?P<path>.*):(?P<line>\d*): warning: (?P<msg>.*)': lambda m: '[[unimp]]{path}[[rst]]:[[alt2]]{line}[[rst]]: [[c:light-yellow]]warning[[rst]]: {msg}'.format(
        path=m.group('path'),
        line=m.group('line'),
        msg=m.group('msg'),
    ),
    r'^warning: ': lambda m: '[[c:light-yellow]]warning[[rst]]: ',
    r'^error: (?P<msg>.*)': lambda m: '[[c:light-red]]error[[rst]]: [[bad]]{msg}[[rst]]'.format(msg=m.group('msg')),
    r'^Note: ': lambda m: '[[c:light-cyan]]Note[[rst]]: ',
}


def colorize(err):
    for regex, sub in COLORING.iteritems():
        err = re.sub(regex, sub, err, flags=re.MULTILINE)
    return err


def remove_notes(err):
    return '\n'.join([line for line in err.split('\n') if not line.startswith('Note:')])


def _insert_kotlin_subprocess_jvm_opts(cmd, subprocess_jvm_opts):
    if not subprocess_jvm_opts:
        return cmd
    # Place cold-subprocess defaults before existing pre-'-jar' launcher flags
    # so explicit module flags (e.g. -Xss128m, -Xmx...) stay later and win.
    jar_idx = cmd.index('-jar')
    return [cmd[0]] + list(subprocess_jvm_opts) + cmd[1:jar_idx] + cmd[jar_idx:]


def read_cplst_files(paths):
    # A .cplst holds one already os.pathsep-joined classpath line (make_java_classpath_file.py).
    # It only exists for a JAVA_CONTRIB_ANNOTATION_PROCESSOR module: a plain JAVA_CONTRIB still
    # resolves as a tool, but yields the bare jar, so a missing file means the wrong module type.
    classpaths = []
    for p in paths:
        if not os.path.isfile(p):
            sys.stderr.write(
                'error: Error Prone plugin classpath file not found: {}\n'
                'The plugin contrib must be declared as JAVA_CONTRIB_ANNOTATION_PROCESSOR.\n'.format(p)
            )
            sys.exit(1)
        with open(p) as f:
            classpaths.append(f.read().strip())
    return classpaths


def cold_jvm_args(cmd, source_count, max_files, force=False):
    if (
        source_count > 0
        and (force or (max_files is not None and source_count <= max_files))
        and os.path.basename(cmd[0]) in ('javac', 'javac.exe')
        and not any(a.startswith('-J-XX:TieredStopAtLevel=') or a == '-J-XX:-TieredCompilation' for a in cmd[1:])
    ):
        return [COLD_C1_FLAG]
    return []


def main():
    opts, cmd = parse_args()

    with open(opts.sources_list) as f:
        input_files = f.read().strip().split()

    if opts.kotlin:
        input_files = [i for i in input_files if i.endswith('.kt')]
        # When ijar is active, compilation classpaths contain X-interface.jar instead of X.jar.
        # Rewrite -Xfriend-paths=X.jar -> -Xfriend-paths=X-interface.jar when the interface
        # jar exists, so that Kotlin grants 'internal' access from the correct classpath entry.

        def _remap_friend_paths(arg):
            prefix = '-Xfriend-paths='
            if not arg.startswith(prefix):
                return arg
            parts = re.split(r'([:,])', arg[len(prefix) :])
            remapped = []
            for p in parts:
                if p.endswith('.jar') and not p.endswith('-interface.jar'):
                    ijar_path = p[: -len('.jar')] + '-interface.jar'
                    if os.path.exists(ijar_path):
                        p = ijar_path
                remapped.append(p)
            return prefix + ''.join(remapped)

        cmd = [_remap_friend_paths(a) for a in cmd]

    if not input_files:
        if opts.verbose:
            sys.stderr.write('No files to compile, javac is not launched.\n')

    else:
        if opts.classpath_jar:
            from make_manifest_from_bf import write_classpath_jar
            from process_command_files import iter_args

            # Expand only the classpath response file, not javac's @sources.
            entries_idx = cmd.index('--classpath-entries')
            write_classpath_jar(opts.classpath_jar, iter_args(cmd[entries_idx + 1 :]))
            cmd = cmd[:entries_idx]

        if opts.with_setup_java_tmpdir:
            from setup_java_tmpdir import fix_tmpdir

            cmd = fix_tmpdir(cmd)

        if opts.error_prone:
            from build_java_with_error_prone2 import add_error_prone_to_cmd

            cmd = add_error_prone_to_cmd(opts.error_prone, cmd, read_cplst_files(opts.error_prone_plugin_cplst))

        fallback_jvm_args = (
            []
            if opts.kotlin
            else cold_jvm_args(cmd, len(input_files), opts.cold_c1_max_files, force=opts.cold_c1_force)
        )

        import javac_daemon_client as jdc

        # cmd[0] is either the javac binary (plain javac) or the java binary (kotlin).
        if jdc.is_enabled() and not opts.error_prone:
            if opts.kotlin:
                # cmd = [java_bin, (<jvm args>...,) '-jar', kotlin_compiler.jar, kotlinc_args...]
                # Derive javac_bin from java_bin (same JDK).
                java_bin = cmd[0]
                javac_bin = os.path.join(os.path.dirname(java_bin), 'javac')
                # Find '-jar' sentinel to split JVM args from kotlinc args.
                jar_idx = cmd.index('-jar')
                kotlin_compiler = cmd[jar_idx + 1]
                # Keep the launcher/compiler split from the command line:
                #   pre-'-jar'  -> JVM launcher flags (-D props, --add-opens,
                #                  --enable-native-access, -Xss, ...)
                #   post-'-jar' -> kotlinc compiler args (pure compiler options;
                #                  bare --enable-native-access etc. here are NOT
                #                  launcher flags and pass straight through).
                # The client classifies only the launcher flags: semantic ones
                # select/launch the right side-daemon, resource flags force a
                # subprocess fallback so they are never silently dropped.
                jvm_launcher_flags = cmd[1:jar_idx]
                kotlinc_args = cmd[jar_idx + 2 :]
                rc, err_bytes = jdc.compile_kotlin(
                    javac_bin,
                    kotlin_compiler,
                    kotlinc_args,
                    jvm_launcher_flags=jvm_launcher_flags,
                    subprocess_jvm_flags=opts.subprocess_jvm_opts,
                )
            else:
                # Pass "-J..." launcher flags through to the daemon client.
                # The client classifies them (java.conf sends e.g. -J--add-opens
                # for error-prone, -J-Xss128m for lombok): semantic flags route to
                # a side-daemon launched with them; resource flags (-Xss/-Xmx/-XX:)
                # force a subprocess fallback so they are never silently dropped.
                # (Previously all -J flags were stripped here, which silently lost
                # required settings — Issue B.)
                rc, err_bytes = jdc.compile_raw(cmd[0], cmd[1:], fallback_jvm_args=fallback_jvm_args)
            err = err_bytes.decode('utf-8', errors='replace')
        else:
            subprocess_cmd = (
                _insert_kotlin_subprocess_jvm_opts(cmd, opts.subprocess_jvm_opts)
                if opts.kotlin
                else [cmd[0], *fallback_jvm_args, *cmd[1:]]
            )
            p = subprocess.Popen(subprocess_cmd, stderr=subprocess.PIPE)
            _, err_bytes = p.communicate()
            rc = p.wait()
            err = err_bytes.decode()

        if opts.remove_notes:
            err = remove_notes(err)

        try:
            err = colorize(err)

        except Exception:
            pass

        if opts.ignore_errors and rc:
            sys.stderr.write('error: javac actually failed with exit code {}\n'.format(rc))
            rc = 0
        sys.stderr.write(err)
        sys.exit(rc)


if __name__ == '__main__':
    main()
