#!/usr/bin/env python3
"""Apply reviewed sources after the branding patcher; never build or fetch code."""
import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import tempfile


def digest(data):
    return hashlib.sha256(data).hexdigest()


def normalized(data):
    return digest(data.replace(b'\r\n', b'\n'))


def safe_path(root, relative):
    path = PurePosixPath(relative)
    if not relative or '\\' in relative or ':' in relative or path.is_absolute() or '..' in path.parts:
        raise ValueError('invalid overlay path: ' + relative)
    target = root.joinpath(*path.parts)
    if not target.resolve().is_relative_to(root.resolve()):
        raise ValueError('overlay path escapes root: ' + relative)
    return target


def apply(bundle, root, verify=False):
    bundle, root = Path(bundle).resolve(), Path(root).resolve()
    manifest = json.loads((bundle / 'manifest.json').read_text(encoding='utf-8'))
    if manifest.get('version') != 1 or not isinstance(manifest.get('files'), list) or not manifest['files']:
        raise ValueError('unsupported or empty overlay manifest')
    prepared = []
    seen = set()
    # Complete preflight before any source mutation. Accept only the reviewed
    # branding baseline or the desired output, including normal Git CRLF checkout.
    for entry in manifest['files']:
        relative = entry['path']
        if relative in seen:
            raise ValueError('duplicate overlay path: ' + relative)
        seen.add(relative)
        source = safe_path(bundle / 'files', relative)
        target = safe_path(root, relative)
        data = source.read_bytes()
        # Git may convert text inside the bundle as well as in the target.
        # The authenticated canonical hash permits only CRLF/LF differences.
        if normalized(data) != entry['normalized_sha256']:
            raise ValueError('overlay checksum mismatch: ' + relative)
        present = target.is_file()
        current = normalized(target.read_bytes()) if present else None
        if verify:
            if current != entry['normalized_sha256']:
                raise ValueError('overlay verify mismatch: ' + relative)
        elif current not in (entry['base_normalized_sha256'], entry['normalized_sha256']):
            raise ValueError('unknown source; refusing overwrite: ' + relative)
        if target.exists() and not present:
            raise ValueError('overlay target is not a file: ' + relative)
        prepared.append((target, data, current == entry['normalized_sha256']))
    if not verify:
        for target, data, unchanged in prepared:
            if unchanged:
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            descriptor, temporary = tempfile.mkstemp(prefix='.udp-codec-', dir=target.parent)
            try:
                with os.fdopen(descriptor, 'wb') as output:
                    output.write(data)
                os.replace(temporary, target)
            finally:
                if os.path.exists(temporary):
                    os.unlink(temporary)
    print('UDP_CODEC_OVERLAY_' + ('VERIFIED' if verify else 'APPLIED'), len(prepared), 'files')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--repo-root', default='.')
    parser.add_argument('--bundle', type=Path, default=Path(__file__).with_name('udp-codec-overlay'))
    parser.add_argument('--verify', action='store_true', help='Verify desired sources without writing')
    args = parser.parse_args()
    apply(args.bundle, Path(args.repo_root), args.verify)


if __name__ == '__main__':
    main()
