#!/usr/bin/env python3
"""Prepare and verify a prokrust crate from a verified release tag."""

import hashlib
import json
from pathlib import Path
import re
import sys
import tarfile
import tomllib
from urllib.error import HTTPError
from urllib.request import urlopen

NUMBER = r"(?:0|[1-9][0-9]{0,8})"
TAG = re.compile(rf"v({NUMBER}\.{NUMBER}\.{NUMBER}(?:-rc\.[1-9][0-9]{{0,8}})?)")


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def version_for(tag):
    match = TAG.fullmatch(tag)
    require(match, "Expected vX.Y.Z or vX.Y.Z-rc.N")
    return match[1]


def package_version(manifest, lock):
    package = tomllib.loads(manifest)["package"]
    require(package["name"] == "prokrust", "Unexpected package")
    local = [p for p in tomllib.loads(lock)["package"] if "source" not in p]
    require(len(local) == 1 and local[0]["name"] == "prokrust", "Expected one local crate")
    require(local[0]["version"] == package["version"], "Manifest and lockfile differ")
    return package["version"]


def stamp(version):
    manifest, lock = Path("Cargo.toml"), Path("Cargo.lock")
    contents = [manifest.read_text(), lock.read_text()]
    previous = package_version(*contents)
    header = 'name = "prokrust"\nversion = '
    updated = [text.replace(header + f'"{previous}"', header + f'"{version}"', 1)
               for text in contents]
    require(package_version(*updated) == version, "Could not set the package version")
    for path, text in zip((manifest, lock), updated, strict=True):
        path.write_text(text)


def inspect(version):
    prefix = f"prokrust-{version}"
    archive = Path(f"target/package/{prefix}.crate")
    with tarfile.open(archive, "r:gz") as crate:
        for member in crate:
            path = Path(member.name)
            require(member.isfile() and path.parts[0] == prefix and ".." not in path.parts,
                    "Unexpected archive entry")
        for path in ("LICENSE", "NOTICE", "README.md", "sdk.lock.json", "src/lib.rs",
                     "src/generated/messages.rs", "src/generated/services.rs", "examples/synthetic.rs"):
            require(crate.extractfile(f"{prefix}/{path}").read() == Path(path).read_bytes(),
                    f"Missing or changed {path}")
        manifest, lock = (crate.extractfile(f"{prefix}/{path}").read().decode()
                          for path in ("Cargo.toml", "Cargo.lock"))
        require(package_version(manifest, lock) == version, "Packaged version differs from tag")
    print(hashlib.sha256(archive.read_bytes()).hexdigest())


def lookup(version, expected):
    require(re.fullmatch("[0-9a-f]{64}", expected), "Invalid crate checksum")
    try:
        with urlopen("https://index.crates.io/pr/ok/prokrust", timeout=30) as response:
            records = [json.loads(line) for line in response]
    except HTTPError as error:
        if error.code == 404:
            raise SystemExit("First publication requires an owner. Follow README.md.") from error
        raise
    require(records and all(item["name"] == "prokrust" for item in records), "Invalid sparse index")
    for record in records:
        if record["vers"] == version:
            require(record["cksum"] == expected and not record["yanked"],
                    "Existing crate differs or is yanked. Stop and review.")
            print("present")
            return
    print("missing")


if __name__ == "__main__":
    operation, tag, *args = sys.argv[1:]
    version = version_for(tag)
    if operation == "prepare":
        stamp(version)
        print(version)
    elif operation == "inspect":
        inspect(version)
    elif operation == "lookup":
        lookup(version, *args)
    else:
        raise SystemExit("Expected prepare, inspect or lookup")
