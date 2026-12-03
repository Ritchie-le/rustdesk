"""Source-only overlay regression tests; no Rust/Flutter tools are invoked."""
import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

class OverlayTests(unittest.TestCase):
    def setUp(self):
        spec=importlib.util.spec_from_file_location('overlay', Path(__file__).with_name('apply_udp_codec_overlay.py'))
        self.overlay=importlib.util.module_from_spec(spec);spec.loader.exec_module(self.overlay)
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)/'repo';self.root.mkdir()
        self.bundle=Path(self.temp.name)/'bundle';(self.bundle/'files/src').mkdir(parents=True)
        (self.root/'src').mkdir();(self.root/'src/a.rs').write_bytes(b'old\r\n')
        (self.bundle/'files/src/a.rs').write_bytes(b'new\n')
        (self.bundle/'files/src/b.rs').write_bytes(b'added\n')
        digest=lambda b:hashlib.sha256(b).hexdigest()
        self.entries=[{'path':'src/a.rs','sha256':digest(b'new\n'),'normalized_sha256':digest(b'new\n'),'base_normalized_sha256':digest(b'old\n')},
                      {'path':'src/b.rs','sha256':digest(b'added\n'),'normalized_sha256':digest(b'added\n'),'base_normalized_sha256':None}]
        self.manifest()
    def manifest(self):
        (self.bundle/'manifest.json').write_text(json.dumps({'version':1,'files':self.entries}))
    def test_apply_is_idempotent_and_verify_does_not_write(self):
        self.overlay.apply(self.bundle,self.root)
        self.assertEqual((self.root/'src/a.rs').read_bytes(),b'new\n')
        self.assertEqual((self.root/'src/b.rs').read_bytes(),b'added\n')
        self.overlay.apply(self.bundle,self.root)
        stamp=(self.root/'src/a.rs').stat().st_mtime_ns
        self.overlay.apply(self.bundle,self.root,verify=True)
        self.assertEqual((self.root/'src/a.rs').stat().st_mtime_ns,stamp)
    def test_bundle_crlf_checkout_is_accepted_without_changing_content(self):
        for path in (self.bundle/'files').rglob('*'):
            if path.is_file():path.write_bytes(path.read_bytes().replace(b'\n', b'\r\n'))
        self.overlay.apply(self.bundle,self.root)
        self.assertEqual((self.root/'src/a.rs').read_bytes().replace(b'\r\n',b'\n'),b'new\n')
        self.overlay.apply(self.bundle,self.root,verify=True)
    def test_unknown_source_aborts_before_any_write(self):
        (self.root/'src/b.rs').write_bytes(b'user modification\n')
        with self.assertRaisesRegex(ValueError,'unknown source'):
            self.overlay.apply(self.bundle,self.root)
        self.assertEqual((self.root/'src/a.rs').read_bytes(),b'old\r\n')
        self.assertEqual((self.root/'src/b.rs').read_bytes(),b'user modification\n')
    def test_corrupt_bundle_or_path_escape_is_rejected(self):
        (self.bundle/'files/src/b.rs').write_bytes(b'corrupt')
        with self.assertRaisesRegex(ValueError,'checksum'):
            self.overlay.apply(self.bundle,self.root)
        self.assertEqual((self.root/'src/a.rs').read_bytes(),b'old\r\n')
        self.entries[0]['path']='../outside';self.manifest()
        with self.assertRaisesRegex(ValueError,'path'):
            self.overlay.apply(self.bundle,self.root)
if __name__=='__main__':unittest.main()
