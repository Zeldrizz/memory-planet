"""Run with python3 -m unittest discover -s local -p 'test_*.py'."""

import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import catalog_source as catalog


class CatalogTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.bundle = self.root / "bundle"
        self.bundle.mkdir()
        self.state = self.root / "state"
        self.state.mkdir()
        self.snapshot = self.bundle / "cities500.zip"
        self.write_zip(self.snapshot, "Bundled city")
        self.digest = hashlib.sha256(self.snapshot.read_bytes()).hexdigest()
        (self.bundle / "metadata.json").write_text(json.dumps({
            "source_url": catalog.SOURCE_URL, "sha256": self.digest,
        }))

    def write_zip(self, path, text, name="cities500.txt"):
        with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
            archive.writestr(name, text)

    def ensure(self, **kwargs):
        return catalog.ensure_catalog(self.state, bundle=self.bundle, **kwargs)

    def test_first_start_is_offline(self):
        with patch.object(catalog.urllib.request, "urlopen", side_effect=AssertionError("network used")):
            self.assertEqual(self.ensure(), self.digest)
        self.assertEqual((self.state / "cities500.zip").read_bytes(), self.snapshot.read_bytes())

    def test_existing_valid_cache_is_preserved(self):
        cache = self.state / "cities500.zip"
        self.write_zip(cache, "Existing city")
        previous = cache.read_bytes()
        self.assertEqual(self.ensure(), hashlib.sha256(previous).hexdigest())
        self.assertEqual(cache.read_bytes(), previous)

    def test_failed_refresh_retries_and_keeps_cache(self):
        self.ensure()
        with patch.object(catalog.time, "sleep"), patch.object(catalog.urllib.request, "urlopen", side_effect=TimeoutError) as request:
            self.assertEqual(self.ensure(refresh=True), self.digest)
            self.assertEqual(request.call_count, 3)
        self.assertEqual(list(self.state.glob(".catalog-*")), [])

    def test_failed_refresh_on_empty_state_uses_bundle(self):
        with patch.object(catalog, "download", side_effect=OSError), patch.object(catalog.time, "sleep"):
            self.assertEqual(self.ensure(refresh=True), self.digest)

    def test_refresh_succeeds_after_transient_failure(self):
        replacement = self.root / "replacement.zip"
        self.write_zip(replacement, "New city")
        responses = [OSError("temporary"), replacement.open("rb")]
        self.addCleanup(responses[1].close)
        with patch.object(catalog.urllib.request, "urlopen", side_effect=responses) as request, patch.object(catalog.time, "sleep"):
            self.assertEqual(self.ensure(refresh=True), hashlib.sha256(replacement.read_bytes()).hexdigest())
            self.assertEqual(request.call_count, 2)

    def test_corrupt_cache_is_repaired(self):
        (self.state / "cities500.zip").write_bytes(b"incomplete download")
        self.assertEqual(self.ensure(), self.digest)

    def test_tampered_bundle_is_rejected(self):
        self.write_zip(self.snapshot, "Changed data")
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.ensure()
        self.assertFalse((self.state / "cities500.zip").exists())

    def test_invalid_download_cannot_replace_valid_cache(self):
        self.ensure()
        with self.assertRaises(ValueError):
            catalog.install(self.state / "cities500.zip", lambda output: output.write(b"error page"))
        self.assertEqual(catalog.validate(self.state / "cities500.zip"), self.digest)
        self.assertEqual(list(self.state.glob(".catalog-*")), [])

    def test_corrupt_compressed_cache_is_repaired(self):
        cache = self.state / "cities500.zip"
        self.write_zip(cache, "Existing city")
        with zipfile.ZipFile(cache) as archive:
            info = archive.getinfo("cities500.txt")
            offset = info.header_offset + 30 + len(info.filename.encode()) + len(info.extra)
        data = bytearray(cache.read_bytes())
        data[offset] = 0xFF
        cache.write_bytes(data)
        self.assertEqual(self.ensure(), self.digest)

    def test_unexpected_archive_member_is_rejected(self):
        wrong = self.root / "wrong.zip"
        self.write_zip(wrong, "data", "other.txt")
        with self.assertRaisesRegex(ValueError, "cities500.txt"):
            catalog.validate(wrong)


if __name__ == "__main__":
    unittest.main()
