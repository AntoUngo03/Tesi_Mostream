"""Build and test the inter-stage backends through the real MoStream runtimes."""
import argparse
from pathlib import Path
import subprocess
import tempfile

# Compile-time definition selecting each backend (None = default Vyukov).
BACKENDS = {
    'vyukov': None,
    'rigtorp': 'MOSTREAM_RIGTORP',
    'tsigas': 'MOSTREAM_TSIGAS',
    'wcq': 'MOSTREAM_WCQ',
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mojo', default='mojo', help='Mojo 1.1 compiler')
    parser.add_argument('--timeout', type=float, default=60)
    parser.add_argument('--backends', default=','.join(BACKENDS),
                        help='comma-separated subset of ' + ', '.join(BACKENDS))
    args = parser.parse_args()
    backends = [name.strip() for name in args.backends.split(',') if name.strip()]
    unknown = [name for name in backends if name not in BACKENDS]
    if unknown:
        parser.error('unknown backends: ' + ', '.join(unknown))
    root = Path(__file__).resolve().parents[1]
    if 'wcq' in backends:
        # wCQ needs the C atomic primitives linked into every program.
        subprocess.run(['make', '-s', '-C', str(root / 'MoStream/lib'), 'wcq'], check=True)
    configurations = 0
    with tempfile.TemporaryDirectory(prefix='mostream-runtime-') as directory:
        for backend in backends:
            binary = Path(directory) / backend
            command = [args.mojo, 'build', '-I', str(root)]
            if BACKENDS[backend]:
                command += ['-D', BACKENDS[backend] + '=1']
            if backend == 'wcq':
                command += ['-Xlinker', str(root / 'MoStream/lib/wcq_atomics.o')]
            command += [str(root / 'Tests/test_runtime_queue.mojo'), '-o', str(binary)]
            subprocess.run(command, check=True, timeout=300)
            for topology in ('farm', 'mpmc'):
                for runtime in ('standard', 'cooperative'):
                    for workers in (1, 2, 4):
                        for messages in (0, 1, 2003):
                            for capacity in (2, 16):
                                print(backend, topology, runtime, workers, messages, capacity, flush=True)
                                subprocess.run([str(binary), str(messages), str(workers),
                                                str(capacity), runtime, topology], cwd=root,
                                               check=True, timeout=args.timeout)
                                configurations += 1
    print(f'PASS: {configurations} integration configurations across '
          f'{len(backends)} backends ({", ".join(backends)})')


if __name__ == '__main__':
    main()
