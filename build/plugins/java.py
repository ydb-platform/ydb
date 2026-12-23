import _common as common
import ymake
import json
import os
import base64
import re

DELIM = '================================'
CONTRIB_JAVA_PREFIX = 'contrib/java/'
NULLAWAY_CONTRIB_DIR = 'contrib/java/com/uber/nullaway/nullaway'
ERROR_PRONE_CONTRIB_DIR = 'contrib/java/com/google/errorprone/error_prone_core'
ERROR_PRONE_VERSION_PATTERN = re.compile(r'[0-9]+\.[0-9]+(?:\.[0-9]+)?')


def split_args(s):  # TODO quotes, escapes
    return list(filter(None, s.split()))


def extract_macro_calls(unit, macro_value_name, macro_calls_delim):
    value = unit.get_subst(macro_value_name)
    if not value:
        return []

    return list(
        filter(
            None,
            map(split_args, value.strip().split(macro_calls_delim)),
        )
    )


def extract_macro_calls2(unit, macro_value_name):
    value = unit.get_subst(macro_value_name)
    if not value:
        return []

    calls = []
    for call_encoded_args in value.strip().split():
        call_args = json.loads(base64.b64decode(call_encoded_args))
        calls.append(call_args)

    return calls


@ymake.macro
def JAVA_MODULE(unit: ymake.Unit, *args: str):
    args_delim = unit.get('ARGS_DELIM')

    if unit.get('YA_IDE_IDEA') != 'yes':
        return

    data = {
        'BUNDLE_NAME': unit.name(),
        'PATH': unit.path(),
        'MODULE_TYPE': unit.get('MODULE_TYPE'),
        'MODULE_ARGS': unit.get('MODULE_ARGS'),
        'MANAGED_PEERS': '${MANAGED_PEERS}',
        'MANAGED_PEERS_CLOSURE': '${MANAGED_PEERS_CLOSURE}',
        'NON_NAMAGEABLE_PEERS': '${NON_NAMAGEABLE_PEERS}',
        'JAVA_SRCS': extract_macro_calls(unit, 'JAVA_SRCS_VALUE', args_delim),
        'JAVAC_FLAGS': extract_macro_calls(unit, 'JAVAC_FLAGS_VALUE', args_delim),
        'ANNOTATION_PROCESSOR': extract_macro_calls(unit, 'ANNOTATION_PROCESSOR_VALUE', args_delim),
        # TODO remove when java test dart is in prod
        'UNITTEST_DIR': unit.get('UNITTEST_DIR'),
        'JVM_ARGS': extract_macro_calls(unit, 'JVM_ARGS_VALUE', args_delim),
        'IDEA_EXCLUDE': extract_macro_calls(unit, 'IDEA_EXCLUDE_DIRS_VALUE', args_delim),
        'IDEA_RESOURCE': extract_macro_calls(unit, 'IDEA_RESOURCE_DIRS_VALUE', args_delim),
        'IDEA_MODULE_NAME': extract_macro_calls(unit, 'IDEA_MODULE_NAME_VALUE', args_delim),
        'TEST_DATA': extract_macro_calls(unit, 'TEST_DATA_VALUE', args_delim),
        'JDK_RESOURCE': 'JDK' + (unit.get('JDK_VERSION') or unit.get('JDK_REAL_VERSION') or '_DEFAULT'),
    }
    if unit.get('ENABLE_PREVIEW_VALUE') == 'yes' and (unit.get('JDK_VERSION') or unit.get('JDK_REAL_VERSION')) in (
        '17',
        '21',
        '22',
        '23',
        '24',
        '25',
    ):
        data['ENABLE_PREVIEW'] = extract_macro_calls(unit, 'ENABLE_PREVIEW_VALUE', args_delim)

    if unit.get('SAVE_JAVAC_GENERATED_SRCS_DIR') and unit.get('SAVE_JAVAC_GENERATED_SRCS_TAR'):
        data['SAVE_JAVAC_GENERATED_SRCS_TAR'] = extract_macro_calls(unit, 'SAVE_JAVAC_GENERATED_SRCS_TAR', args_delim)

    if unit.get('JAVA_ADD_DLLS_VALUE') == 'yes':
        data['ADD_DLLS_FROM_DEPENDS'] = extract_macro_calls(unit, 'JAVA_ADD_DLLS_VALUE', args_delim)

    if unit.get('ERROR_PRONE_VALUE') == 'yes':
        data['ERROR_PRONE'] = extract_macro_calls(unit, 'ERROR_PRONE_VALUE', args_delim)

    if unit.get('WITH_KOTLIN_VALUE') == 'yes':
        if unit.get('KOTLINC_OPTS_VALUE'):
            data['KOTLINC_OPTS'] = extract_macro_calls(unit, 'KOTLINC_OPTS_VALUE', args_delim)

    if unit.get('JAVA_EXTERNAL_DEPENDENCIES_VALUE'):
        valid = []
        for dep in sum(extract_macro_calls(unit, 'JAVA_EXTERNAL_DEPENDENCIES_VALUE', args_delim), []):
            if os.path.normpath(dep).startswith('..'):
                ymake.report_configure_error(
                    '{}: {} - relative paths in JAVA_EXTERNAL_DEPENDENCIES is not allowed'.format(unit.path(), dep)
                )
            elif os.path.isabs(dep):
                ymake.report_configure_error(
                    '{}: {} absolute paths in JAVA_EXTERNAL_DEPENDENCIES is not allowed'.format(unit.path(), dep)
                )
            else:
                valid.append(dep)
        if valid:
            data['EXTERNAL_DEPENDENCIES'] = [valid]

    # IMPORTANT before switching vcs_info.py to python3 the value was always evaluated to $YMAKE_PYTHON but no
    # code in java dart parser extracts its value only checks this key for existance.
    data['EMBED_VCS'] = [['yes']]
    # FORCE_VCS_INFO_UPDATE is responsible for setting special value of VCS_INFO_DISABLE_CACHE__NO_UID__
    macro_val = extract_macro_calls(unit, 'FORCE_VCS_INFO_UPDATE', args_delim)
    macro_str = macro_val[0][0] if macro_val and macro_val[0] and macro_val[0][0] else ''
    if macro_str and macro_str == 'yes':
        data['VCS_INFO_DISABLE_CACHE__NO_UID__'] = macro_val

    for java_srcs_args in data['JAVA_SRCS']:
        external = None

        for i in range(len(java_srcs_args)):
            arg = java_srcs_args[i]

            if arg == 'EXTERNAL':
                if not i + 1 < len(java_srcs_args):
                    continue  # TODO configure error

                ex = java_srcs_args[i + 1]

                if ex in ('EXTERNAL', 'SRCDIR', 'PACKAGE_PREFIX', 'EXCLUDE'):
                    continue  # TODO configure error

                if external is not None:
                    continue  # TODO configure error

                external = ex

        if external:
            unit.onpeerdir(external)

    data = {k: v for k, v in data.items() if v}

    _dump_java_module(unit, data)


@ymake.macro
def JAVA_RUNTIME_MODULE(unit: ymake.Unit, *args: str):
    if unit.get('YA_IDE_IDEA') == 'yes':
        _dump_java_module(
            unit,
            {
                'PATH': unit.path(),
                'RUNTIME_MANAGED_PEERS_CLOSURE': '${MANAGED_PEERS_CLOSURE}',
            },
        )


def _dump_java_module(unit, data):
    dart = 'JAVA_DART: ' + base64.b64encode(json.dumps(data).encode('utf-8')).decode('utf-8') + '\n' + DELIM + '\n'
    unit.set_property(['JAVA_DART_DATA', dart])


@ymake.macro
def _ADD_JAVA_STYLE_CHECKS(unit: ymake.Unit, *args: str):
    if unit.get('LINT_LEVEL_VALUE') != "none" and common.get_no_lint_value(unit) != 'none':
        unit.onadd_check(['JAVA_STYLE', unit.get('LINT_LEVEL_VALUE')] + list(args))


@ymake.macro
def _ADD_KOTLIN_STYLE_CHECKS(unit: ymake.Unit, *args: str):
    """
    ktlint can be disabled using NO_LINT() and NO_LINT(ktlint)
    """
    if unit.get('WITH_KOTLIN_VALUE') == 'yes':
        if common.get_no_lint_value(unit) == '':
            unit.onadd_check(['ktlint'] + list(args))


@ymake.macro
def _ADD_CLASSPATH_CLASH_CHECK(unit: ymake.Unit, *args: str):
    jdeps_val = (unit.get('CHECK_JAVA_DEPS_VALUE') or '').lower()
    if jdeps_val and jdeps_val not in ('yes', 'no', 'strict'):
        ymake.report_configure_error('CHECK_JAVA_DEPS: "yes", "no" or "strict" required')
    if jdeps_val and jdeps_val != 'no':
        unit.onjava_test_deps(jdeps_val)


@ymake.macro
def _ADD_CLASSPATH_CLASH_CHECK_IF_UBERJAR(unit: ymake.Unit, *args: str):
    uberjar_val = (unit.get('MAKE_UBERJAR_VALUE') or '').lower()
    if uberjar_val and uberjar_val not in ('yes', 'no'):
        ymake.report_configure_error('MAKE_UBERJAR: "yes" or "no" required')
    if uberjar_val == 'yes':
        _ADD_CLASSPATH_CLASH_CHECK(unit, *args)


@ymake.macro
def _ADD_CLASSPATH_CLASH_CHECK_IF_NOT_UBERJAR(unit: ymake.Unit, *args: str):
    uberjar_val = (unit.get('MAKE_UBERJAR_VALUE') or '').lower()
    if uberjar_val and uberjar_val not in ('yes', 'no'):
        ymake.report_configure_error('MAKE_UBERJAR: "yes" or "no" required')
    if uberjar_val != 'yes':
        _ADD_CLASSPATH_CLASH_CHECK(unit, *args)


@ymake.macro
def _ADD_DETEKT_REPORT_CHECK(unit: ymake.Unit, *args: str):
    if unit.get('WITH_KOTLIN_VALUE') == 'yes' and unit.get('WITH_KOTLINC_PLUGIN_DETEKT') == 'yes':
        unit.onadd_check(['detekt.report'] + list(args))


# Ymake java modules related macros


@ymake.macro
def _CHECK_JAVA_SRCDIR(unit: ymake.Unit, *args: str):
    args = list(args)
    if 'SKIP_CHECK_SRCDIR' in args:
        return
    for arg in args:
        if '$' not in arg:
            arc_srcdir = os.path.join(unit.get('MODDIR'), arg)
            srcdir_arg = os.path.join('${ARCADIA_ROOT}', arc_srcdir).replace(os.sep, '/')
            unit.oncheck_srcdir(srcdir_arg)
            return
        srcdir = common.resolve_common_const(unit.resolve_arc_path(arg))
        if srcdir and srcdir.startswith('$S'):
            srcdir_arg = os.path.join('${ARCADIA_ROOT}', srcdir[3:]).replace(os.sep, '/')
            unit.oncheck_srcdir(srcdir_arg)


@ymake.macro
def _FILL_JAR_COPY_RESOURCES_CMD(unit: ymake.Unit, *args: str):
    if len(args) == 4:
        varname, srcdir, base_classes_dir, reslist = tuple(args)
        package = ''
    else:
        varname, srcdir, base_classes_dir, package, reslist = tuple(args)
    dest_dir = os.path.join(base_classes_dir, *package.split('.')) if package else base_classes_dir
    var = unit.get_nosubst(varname)
    var += ' && $FS_TOOLS copy_files {} {} {}'.format(
        srcdir if srcdir.startswith('"$') else '${CURDIR}/' + srcdir, dest_dir, reslist
    )
    unit.set([varname, var])


@ymake.macro
def _FILL_JAR_GEN_SRCS(unit: ymake.Unit, *args: str):
    varname, jar_type, srcdir, base_classes_dir, java_list, kt_list, res_list = tuple(args[0:7])
    resolved_srcdir = unit.resolve_arc_path(srcdir)
    if not resolved_srcdir.startswith('$') or resolved_srcdir.startswith('$S'):
        return
    if jar_type == 'SRC_JAR' and unit.get('SOURCES_JAR') != 'yes':
        return

    args_delim = unit.get('JAR_BUILD_SCRIPT_FLAGS_DELIM')
    exclude_pos = args.index('EXCLUDE')
    globs = ' '.join(args[7:exclude_pos])
    excludes = ' '.join(args[exclude_pos + 1 :])
    var = unit.get_nosubst(varname)
    var += f' {args_delim} --append -d {srcdir} -s {java_list} -k {kt_list} -r {res_list} --include-patterns {globs}'
    if jar_type == 'SRC_JAR':
        var += ' --all-resources'
    if len(excludes) > 0:
        var += f' --exclude-patterns {excludes}'
    if unit.get('WITH_KOTLIN_VALUE') == 'yes':
        var += ' --resolve-kotlin'
    unit.set([varname, var])


@ymake.macro
def _CHECK_RUN_JAVA_PROG_CLASSPATH(unit: ymake.Unit, *args: str):
    if len(args) != 1:
        ymake.report_configure_error(
            'multiple CLASSPATH elements in RUN_JAVA_PROGRAM invocation no more supported. Use JAVA_RUNTIME_PEERDIR on the JAVA_PROGRAM module instead'
        )


def extract_words(words, keys):
    kv = {}
    k = None

    for w in words:
        if w in keys:
            k = w
        else:
            if k not in kv:
                kv[k] = []
            kv[k].append(w)

    return kv


def parse_words(words):
    kv = extract_words(words, {'OUT', 'TEMPLATE'})
    if 'TEMPLATE' not in kv:
        kv['TEMPLATE'] = ['template.tmpl']
    ws = []
    for item in ('OUT', 'TEMPLATE'):
        for i, word in list(enumerate(kv[item])):
            if word == 'CUSTOM_PROPERTY':
                ws += kv[item][i:]
                kv[item] = kv[item][:i]
    templates = kv['TEMPLATE']
    outputs = kv['OUT']
    if len(outputs) < len(templates):
        ymake.report_configure_error('To many arguments for TEMPLATE parameter')
        return
    if ws and ws[0] != 'CUSTOM_PROPERTY':
        ymake.report_configure_error('''Can't parse {}'''.format(ws))
    custom_props = []
    for item in ws:
        if item == 'CUSTOM_PROPERTY':
            custom_props.append([])
        else:
            custom_props[-1].append(item)
    props = []
    for p in custom_props:
        if not p:
            ymake.report_configure_error('Empty CUSTOM_PROPERTY')
            continue
        props.append('-B')
        if len(p) > 1:
            props.append(base64.b64encode("{}={}".format(p[0], ' '.join(p[1:])).encode('utf-8')).decode('utf-8'))
        else:
            ymake.report_configure_error('CUSTOM_PROPERTY "{}" value is not specified'.format(p[0]))
    for i, o in enumerate(outputs):
        yield o, templates[min(i, len(templates) - 1)], props


@ymake.macro
def GENERATE_SCRIPT(unit: ymake.Unit, *args: str):
    for out, tmpl, props in parse_words(list(args)):
        unit.on_add_gen_java_script([out, tmpl] + list(props))


@ymake.macro
def _JDK_VERSION_MACRO_CHECK(unit: ymake.Unit, *args: str):
    if len(args) != 1:
        unit.message(["error", "Invalid syntax. Single argument required."])
    jdk_version = args[0]
    available_versions = (
        '11',
        '17',
        '21',
        '22',
        '23',
        '24',
        '25',
        '26',
        '27',
    )
    if jdk_version not in available_versions:
        ymake.report_configure_error(
            "Invalid jdk version: {}. {} are available".format(jdk_version, available_versions)
        )
    if int(jdk_version) >= 19 and unit.get('WITH_JDK_VALUE') != 'yes' and unit.get('MODULE_TAG') == 'JAR_RUNNABLE':
        msg = (
            "Missing WITH_JDK() macro for JDK version >= 19"
            # temporary link with additional explanation
            ". For more info see https://clubs.at.yandex-team.ru/arcadia/28543"
        )
        ymake.report_configure_error(msg)


def _check_java_tool_version_args(macro, args, pattern, version_format):
    if len(args) > 1:
        ymake.report_configure_error(f'{macro}([Version]) accepts at most one version')
        return False
    if args and not re.fullmatch(pattern, args[0]):
        ymake.report_configure_error(f'{macro}: expected a version in {version_format} format, got {args[0]!r}')
        return False
    return True


def _check_java_tool_imported(unit, macro, contrib_dir, version):
    if os.path.isdir(unit.resolve(os.path.join('$S', contrib_dir, version))):
        return True
    ymake.report_configure_error(f'{macro}: {version} is not in Arcadia, import it into {contrib_dir} first')
    return False


@ymake.macro
def _CONFIGURE_ERROR_PRONE_VERSION(unit: ymake.Unit, *args: str):
    if not _check_java_tool_version_args('USE_ERROR_PRONE', args, ERROR_PRONE_VERSION_PATTERN, 'major.minor[.patch]'):
        return
    if not args:
        return

    _check_java_tool_imported(unit, 'USE_ERROR_PRONE', ERROR_PRONE_CONTRIB_DIR, args[0])


@ymake.macro
def _CONFIGURE_ERROR_PRONE(unit: ymake.Unit, *args: str):
    if not unit.enabled('ERROR_PRONE_VALUE'):
        return

    version = unit.get_subst('ERROR_PRONE_VERSION') or ''
    if not ERROR_PRONE_VERSION_PATTERN.fullmatch(version):
        return
    major, minor, *_ = map(int, version.split('.'))

    unit.set(['_USE_ERROR_PRONE_SEM', 'use_errorprone ' + version])
    # Gradle can use a different JDK and resolves one Error Prone version for all source sets.
    error_prone_needs_type_annotations = (major, minor) >= (2, 46)
    if error_prone_needs_type_annotations:
        unit.set(['_ERROR_PRONE_TYPE_ANNOTATIONS_SEM', 'errorprone_requires_type_annotations'])
    if 'EXPORT_ONLY' in args:
        return

    flags = []
    if (major, minor) >= (2, 36):
        flags.append(unit.get('ERROR_PRONE_SHOULD_STOP_OPTS'))
    jdk = unit.get('JDK_REAL_VERSION')
    if not unit.get('USE_SYSTEM_JDK') and jdk and (major, minor) >= (2, 43) and int(jdk) < 21:
        ymake.report_configure_error(f'USE_ERROR_PRONE: {version} requires JDK 21 or newer, got {jdk}')
        return

    nullaway_needs_type_annotations = unit.enabled('USE_NULLAWAY_VALUE') and jdk in ('11', '17', '21')
    if (jdk == '21' and error_prone_needs_type_annotations) or nullaway_needs_type_annotations:
        # javac 22+ already keeps type annotations on symbols (JDK-8225377).
        flags.append('-XDaddTypeAnnotationsToSymbol=true')
    unit.set(['_ERROR_PRONE_JAVAC_FLAGS', ' '.join(flags)])


@ymake.macro
def _CHECK_NULLAWAY_VERSION_ARGS(unit: ymake.Unit, *args: str):
    _check_java_tool_version_args('USE_NULLAWAY', args, r'[0-9]+\.[0-9]+\.[0-9]+', 'major.minor.patch')


@ymake.macro
def _CHECK_NULLAWAY(unit: ymake.Unit, *args: str):
    if not unit.enabled('USE_NULLAWAY_VALUE'):
        return

    if unit.get('ERROR_PRONE_VALUE') != 'yes':
        ymake.report_configure_error('USE_NULLAWAY() requires USE_ERROR_PRONE()')
        return

    version = unit.get_subst('NULLAWAY_REAL_VERSION')
    if not version:
        ymake.report_configure_error(
            'USE_NULLAWAY: no NullAway version for JDK {}, see the Error Prone ladder in java.conf'.format(
                unit.get('JDK_REAL_VERSION') or '<unset>'
            )
        )
        return

    if not _check_java_tool_imported(unit, 'USE_NULLAWAY', NULLAWAY_CONTRIB_DIR, version):
        return

    nullaway_version = tuple(map(int, version.split('.')))
    minimum_error_prone = None
    if nullaway_version >= (0, 13, 0):
        minimum_error_prone = (2, 36, 0)
    elif nullaway_version >= (0, 11, 0):
        minimum_error_prone = (2, 14, 0)
    elif nullaway_version == (0, 10, 20):
        minimum_error_prone = (2, 24, 0)
    elif nullaway_version >= (0, 10, 15):
        minimum_error_prone = (2, 10, 0)

    error_prone_version = unit.get_subst('ERROR_PRONE_VERSION')
    if error_prone_version and not ERROR_PRONE_VERSION_PATTERN.fullmatch(error_prone_version):
        return  # _CONFIGURE_ERROR_PRONE_VERSION reports malformed versions.
    error_prone = tuple(map(int, error_prone_version.split('.'))) if error_prone_version else ()
    if len(error_prone) == 2:
        error_prone += (0,)
    if error_prone and minimum_error_prone and error_prone < minimum_error_prone:
        ymake.report_configure_error(
            'USE_NULLAWAY: {} requires Error Prone {} or newer, got {} for JDK {}'.format(
                version, '.'.join(map(str, minimum_error_prone)), error_prone_version, unit.get('JDK_REAL_VERSION')
            )
        )
        return

    jdk_version = unit.get('JDK_REAL_VERSION')
    if jdk_version:
        if nullaway_version >= (0, 13, 0) and int(jdk_version) < 17:
            ymake.report_configure_error(f'USE_NULLAWAY: {version} requires JDK 17 or newer, got {jdk_version}')
            return

    severity = 'ERROR'  # The module's flags come after the default NullAway severity.
    options = {}
    for flag in split_args(unit.get_subst('JAVAC_OPTS') or ''):
        if flag == '-XepDisableAllChecks':
            # Error Prone clears the overrides, which is different from explicitly setting OFF.
            severity = None
        elif flag == '-XepAllErrorsAsWarnings' and severity == 'ERROR':
            severity = 'WARN'
        elif flag == '-XepDisableAllWarnings' and severity == 'WARN':
            severity = 'OFF'
        elif flag == '-XepAllDisabledChecksAsWarnings' and severity == 'OFF':
            severity = 'WARN'
        elif flag == '-Xep:NullAway':
            severity = 'DEFAULT'
        elif flag.startswith('-Xep:NullAway:'):
            severity = flag.removeprefix('-Xep:NullAway:')
        elif flag.startswith('-XepOpt:NullAway:'):
            name, separator, value = flag.removeprefix('-XepOpt:NullAway:').partition('=')
            options[name] = value if separator else 'true'
    annotated_packages = 'AnnotatedPackages' in options
    only_null_marked = options.get('OnlyNullMarked')
    supports_only_null_marked = nullaway_version >= (0, 12, 3)
    if severity is None or severity == 'OFF':
        if supports_only_null_marked and not annotated_packages and only_null_marked is None:
            unit.set(['_NULLAWAY_SCOPE_EXPORT_DEFAULT', '-XepOpt:NullAway:OnlyNullMarked'])
        return

    if not supports_only_null_marked:
        if not annotated_packages:
            ymake.report_configure_error('USE_NULLAWAY: set JAVAC_FLAGS(-XepOpt:NullAway:AnnotatedPackages=ru.yandex)')
        return

    if only_null_marked is None:
        if not annotated_packages:
            unit.set(['_NULLAWAY_SCOPE_DEFAULT', '-XepOpt:NullAway:OnlyNullMarked'])
    elif only_null_marked.lower() not in ('true', 'false'):
        ymake.report_configure_error('USE_NULLAWAY: OnlyNullMarked expects true or false')
    elif annotated_packages == (only_null_marked.lower() == 'true'):
        ymake.report_configure_error('USE_NULLAWAY: set either AnnotatedPackages or OnlyNullMarked=true')


def _maven_coords_for_project(unit, project_dir):
    parts = project_dir.split('/')

    g = '.'.join(parts[2:-2])
    a = parts[-2]
    v = parts[-1]
    c = ''

    pom_path = unit.resolve(os.path.join('$S', project_dir, 'pom.xml'))
    if os.path.exists(pom_path):
        try:
            # TODO(YMAKE-1694): xml is not currenly ready for Python subinterpreters, so we temporarily switch to parser implemented in ymake module
            if hasattr(ymake, 'get_artifact_id_from_pom_xml'):
                with open(pom_path, 'rb') as f:
                    artifact = ymake.get_artifact_id_from_pom_xml(f.read())
                    if artifact is not None:
                        if a != artifact and a.startswith(artifact):
                            c = a[len(artifact) :].lstrip('-_')
                            a = artifact
            else:
                import xml.etree.ElementTree as et

                with open(pom_path, 'rb') as f:
                    root = et.fromstring(f.read())
                for xpath in ('./{http://maven.apache.org/POM/4.0.0}artifactId', './artifactId'):
                    artifact = root.find(xpath)
                    if artifact is not None:
                        artifact = artifact.text
                        if a != artifact and a.startswith(artifact):
                            c = a[len(artifact) :].lstrip('-_')
                            a = artifact
                        break
        except Exception as e:
            raise Exception(f"Can't parse {pom_path}: {str(e)}") from None

    return '{}:{}:{}:{}'.format(g, a, v, c)


@ymake.macro
def _SETUP_MAVEN_EXPORT_COORDS_IF_NEED(unit: ymake.Unit, *args: str):
    if not unit.enabled('MAVEN_EXPORT'):
        return

    unit.set(['MAVEN_EXPORT_COORDS_GLOBAL', _maven_coords_for_project(unit, args[0])])


def _get_classpath(unit, dir):
    if dir.startswith(CONTRIB_JAVA_PREFIX):
        return '\\"{}\\"'.format(_maven_coords_for_project(unit, dir).rstrip(':'))
    else:
        return 'project(\\":{}\\")'.format(dir.replace('/', ':'))


@ymake.macro
def _SETUP_PROJECT_COORDS_IF_NEEDED(unit: ymake.Unit, *args: str):
    if not unit.enabled('EXPORT_GRADLE'):
        return

    project_dir = args[0]
    unit.set(['EXPORT_GRADLE_CLASSPATH', _get_classpath(unit, project_dir)])


@ymake.macro
def _JAVA_RESOURCE_TAR_VALIDATE_EXTRACT_ROOT(unit: ymake.Unit, extract_root: str):
    if extract_root == '<required>':
        ymake.report_configure_error(
            'Macro JAVA_RESOURCE_TAR requires to set EXTRACT_ROOT. '
            'Usage JAVA_RESOURCE_TAR(tar_path EXTRACT_ROOT root_dir)'
        )


@ymake.macro
def JAVAC_FLAGS(unit: ymake.Unit, *args: str):
    if '-proc:full' in args or '-proc:only' in args:
        ymake.report_configure_error(
            'Usage -proc:full and -proc:only is forbidden in JAVAC_FLAGS, please, use ANNOTATION_PROCESSOR or USE_ANNOTATION_PROCESSOR macroses'
        )


@ymake.macro
def ENABLE_KOTLIN_ABI_JAR(unit: ymake.Unit):
    if not unit.enabled('WITH_KOTLIN_VALUE'):
        ymake.report_configure_error('ENABLE_KOTLIN_ABI_JAR requires WITH_KOTLIN')
        return

    version = unit.get('_KOTLIN_VERSION')
    try:
        parsed_version = tuple(int(component) for component in version.split('.'))
    except (AttributeError, ValueError):
        ymake.report_configure_error(
            'ENABLE_KOTLIN_ABI_JAR requires a numeric Kotlin version; found {}'.format(version or '<empty>')
        )
        return

    if parsed_version < (2, 3, 10):
        ymake.report_configure_error('ENABLE_KOTLIN_ABI_JAR requires Kotlin 2.3.10 or newer; found {}'.format(version))
