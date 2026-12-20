import io
import json
import unittest
from unittest.mock import patch

import release


class ReleaseTests(unittest.TestCase):
    def test_tag(self):
        for version in ("0.1.0-rc.1", "12.34.56"):
            self.assertEqual(release.version_for("v" + version), version)
        for tag in ("1.2.3", "v01.2.3", "v1.02.3", "v1.2.3-rc.0", "v1.2.3-alpha",
                    "v1.2.3-rc.01", "v1.2.3+build", "v1.2.3\n"):
            with self.subTest(tag=tag), self.assertRaises(SystemExit):
                release.version_for(tag)

    def test_lock_must_match(self):
        with self.assertRaises(SystemExit):
            release.package_version('[package]\nname="prokrust"\nversion="1.0.0"',
                                    '[[package]]\nname="prokrust"\nversion="0.9.0"')

    def test_recovery_requires_the_exact_unyanked_crate(self):
        version = "0.1.0-rc.1"
        digest = "a" * 64

        def index(yanked=False):
            item = {"name": "prokrust", "vers": version, "cksum": digest, "yanked": yanked}
            return patch("release.urlopen", return_value=io.StringIO(json.dumps(item)))

        with index(), patch("builtins.print") as output:
            release.lookup(version, digest)
            output.assert_called_once_with("present")
        with index(), patch("builtins.print") as output:
            release.lookup("0.1.0", digest)
            output.assert_called_once_with("missing")
        with index(), self.assertRaises(SystemExit):
            release.lookup(version, "b" * 64)
        with index(yanked=True), self.assertRaises(SystemExit):
            release.lookup(version, digest)


if __name__ == "__main__":
    unittest.main()
