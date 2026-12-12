import sys
import zipfile
import os


def prepare_path(path):
    return ('file:/' + path.lstrip('/')) if os.path.isabs(path) else path


def write_classpath_jar(mf, entries):
    os.makedirs(os.path.dirname(os.path.abspath(mf)), exist_ok=True)
    class_path = ' '.join(map(prepare_path, entries))
    with zipfile.ZipFile(mf, 'w') as zf:
        lines = []
        while class_path:
            lines.append(class_path[:60])
            class_path = class_path[60:]
        if lines:
            zf.writestr('META-INF/MANIFEST.MF', 'Manifest-Version: 1.0\nClass-Path: \n ' + '\n '.join(lines) + ' \n\n')


def main(args):
    bf, mf = args[0], args[1]
    with open(bf) as f:
        write_classpath_jar(mf, f.read().strip().split('\n'))


if __name__ == '__main__':
    main(sys.argv[1:])
