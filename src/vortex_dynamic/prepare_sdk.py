"""Export the qualified SPFresh source with the synchronous RocksDB overlay."""

import hashlib
import io
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile

sdk, overlay, output = map(Path, sys.argv[1:])
source = Path((sdk / "source.txt").read_text().strip())
revision = "5893eb61ee3b18610b6b00f1939be7dae1af8904"


def git(*args):
    return subprocess.check_output(["git", "-C", str(source), *args])


static_patch = git("diff", "HEAD", "--binary")
if (
    git("rev-parse", "HEAD").decode().strip() != revision
    or git("ls-files", "--others")
    or hashlib.sha256(static_patch).hexdigest() != (sdk / "patch-sha256.txt").read_text().strip()
):
    raise SystemExit("Expected the qualified SPFresh source for the static SDK")
dynamic_patch = overlay.read_bytes()
key = hashlib.sha256(static_patch + dynamic_patch).hexdigest()
target = output / ("source-" + key)
if not target.exists():
    with tempfile.TemporaryDirectory(dir=output) as temporary:
        prepared = Path(temporary) / "source"
        prepared.mkdir()
        archive = git("archive", revision)
        with tarfile.open(fileobj=io.BytesIO(archive)) as stream:
            stream.extractall(prepared, filter="data")
        for patch in (static_patch, dynamic_patch):
            subprocess.run(["git", "apply", "-"], cwd=prepared, input=patch, check=True)
        prepared.rename(target)
print(target)
