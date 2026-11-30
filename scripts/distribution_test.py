"""Verify shipped legal texts survive browser and CLI release packaging."""
import os
from pathlib import Path
import subprocess
import tempfile
import zipfile

from package_distribution import build, legal_files, verify_archive


def reject_missing_notices(archive, kind, directory):
    with zipfile.ZipFile(archive) as original:
        entries = {name: original.read(name) for name in original.namelist()}
    damaged = directory / "damaged.zip"
    for missing in legal_files():
        with zipfile.ZipFile(damaged, "w") as output:
            for name, content in entries.items():
                if name != missing:
                    output.writestr(name, content)
        try:
            verify_archive(damaged, kind)
        except ValueError:
            continue
        raise AssertionError(f"missing legal file was accepted: {missing}")
    for changed in (("NOTICE", "browser.js") if kind == "browser" else ("NOTICE",)):
        with zipfile.ZipFile(damaged, "w") as output:
            for name, content in entries.items():
                if name == changed:
                    content = (content.split(b"*/\n", 1)[1] if name == "browser.js"
                               else b"truncated notice")
                output.writestr(name, content)
        try:
            verify_archive(damaged, kind)
        except ValueError:
            continue
        raise AssertionError(f"stripped legal text was accepted: {changed}")


def main():
    for kind in ("browser", "cli"):
        archive = build(kind)
        with tempfile.TemporaryDirectory(prefix="distribution-check-", dir=archive.parent) as directory:
            directory = Path(directory)
            reject_missing_notices(archive, kind, directory)
            with zipfile.ZipFile(archive) as package:
                package.extractall(directory)
            if kind == "browser":
                # Exercise the shipped JS with Node's standard WebSocket implementation.
                # The DOM adapter supplies only the two elements used by the example.
                harness = """
const result = {};
const deadline = setTimeout(() => { throw Error('browser example timed out'); }, 8000);
Object.defineProperty(result, 'textContent', {set(text) {
  if (text === 'Connecting…') return;
  clearTimeout(deadline);
  if (!text.includes('Hello from MoonBit WebSocket')) throw Error(text);
  console.log(text);
}});
globalThis.document = {getElementById(id) {
  return id === 'server' ? {value: 'ws://127.0.0.1:18080'} : result;
}};
require(process.argv[1]);
"""
                subprocess.run(["node", "-e", harness, str(directory / "browser.js")],
                               check=True, timeout=15)
            else:
                executable = directory / ("moonnats.exe" if os.name == "nt" else "moonnats")
                executable.chmod(0o755)
                subprocess.run([str(executable), "--help"], check=True, timeout=10,
                               stdout=subprocess.DEVNULL)
                env = {**os.environ, "MOONNATS_URL": "nats://127.0.0.1:14222"}
                subprocess.run([str(executable), "info"], env=env, check=True, timeout=10)
    print("distribution: complete notices, stripped-file rejection, shipped JS and CLI PASS")


if __name__ == "__main__":
    main()
