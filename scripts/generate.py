#!/usr/bin/env python3
"""Import the generated Rust modules from two checksum-pinned public Buf archives."""

import argparse
import hashlib
import io
import json
from pathlib import Path
import tarfile
from urllib.request import urlopen

# control-proto v0.6.0-rc.5 (72890eda661cc158532c3143100f9769a52c205b).
COMMIT = "92e6761fccc14994bafa43be7758cc1e"
GENERATED = Path(__file__).resolve().parents[1] / "src" / "generated"
ARCHIVES = {
    "messages": (
        "prokrust_control_anthropics_buffa",
        f"0.9.1-00000000000000-{COMMIT[:12]}.1",
        "9ab002d417ff7a309567c6c606a66cbc609595b93abb0c53ee853fb77d91c080",
    ),
    "services": (
        "prokrust_control_connectrpc_rust",
        f"0.9.0-00000000000000-{COMMIT[:12]}.3",
        "876cb2c3c6183e2376360ea4c78124402beb519730b553ad8c5d8425ba935175",
    ),
}


def download(name, version, checksum):
    url = f"https://buf.build/gen/cargo/public/crates/{name}/{version}/download"
    with urlopen(url, timeout=60) as response:
        data = response.read()
    if hashlib.sha256(data).hexdigest() != checksum:
        raise SystemExit(f"Unexpected checksum for {name} {version}")
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        return archive.extractfile(
            f"{name}-{version}/src/prokrust.api.v1alpha1.rs"
        ).read()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    pin = json.loads((GENERATED.parents[1] / "sdk.lock.json").read_text())["control"]
    if pin["module"] != "buf.build/prokrust/control" or pin["commit"] != COMMIT:
        raise SystemExit("Update the pinned generator archives for sdk.lock.json")
    GENERATED.mkdir(exist_ok=True)
    for module, spec in ARCHIVES.items():
        data = download(*spec)
        if module == "services":
            # Use the local message module instead of a second Cargo registry.
            data = data.replace(
                b"::prokrust_control_anthropics_buffa::prokrust::api::v1alpha1::",
                b"crate::v1alpha1::",
            )
            if b"prokrust_control_anthropics_buffa" in data:
                raise SystemExit("Unrecognized generated reference to message crate")
        path = GENERATED / f"{module}.rs"
        if args.check:
            if path.read_bytes() != data:
                raise SystemExit(f"{path} differs from the pinned Buf output")
        else:
            path.write_bytes(data)


if __name__ == "__main__":
    main()
