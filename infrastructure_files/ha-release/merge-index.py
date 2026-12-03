import hashlib
import json
from pathlib import Path
import sys


def main(layout: Path) -> None:
    index_path = layout / "index.json"
    index = json.loads(index_path.read_text())
    platforms = ("amd64", "arm64")
    ref = "org.opencontainers.image.ref.name"
    image_manifest = "application/vnd.oci.image.manifest.v1+json"
    image_index = "application/vnd.oci.image.index.v1+json"

    manifests = []
    for arch in platforms:
        (descriptor,) = [
            entry for entry in index["manifests"]
            if entry.get("annotations", {}).get(ref) == arch
        ]
        if descriptor["mediaType"] != image_manifest:
            raise ValueError(f"{arch} must be a single OCI image manifest")
        manifests.append({
            "mediaType": descriptor["mediaType"],
            "digest": descriptor["digest"],
            "size": descriptor["size"],
            "platform": {"os": "linux", "architecture": arch},
        })

    encoded = json.dumps({
        "schemaVersion": 2,
        "mediaType": image_index,
        "manifests": manifests,
    }, separators=(",", ":")).encode()
    digest = hashlib.sha256(encoded).hexdigest()
    (layout / "blobs" / "sha256" / digest).write_bytes(encoded)
    index["manifests"] = [{
        "mediaType": image_index,
        "digest": f"sha256:{digest}",
        "size": len(encoded),
        "annotations": {ref: "release"},
    }]
    index_path.write_text(json.dumps(index) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
