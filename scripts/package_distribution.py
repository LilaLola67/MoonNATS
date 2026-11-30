"""Build standalone browser/CLI archives with retained upstream legal texts."""
import argparse
import hashlib
import json
import os
import platform
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import zipfile


ROOT = Path(__file__).resolve().parent.parent
LEGAL = ("LICENSE", "NOTICE", "THIRD_PARTY.md")


def digest(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def legal_files():
    manifest = json.loads((ROOT / "LICENSES/manifest.json").read_text(encoding="utf-8"))
    result = {name: (ROOT / name).read_text(encoding="utf-8") for name in LEGAL}
    for name, expected in manifest["files"].items():
        text = (ROOT / "LICENSES" / name).read_text(encoding="utf-8")
        if digest(text) != expected:
            raise ValueError(f"upstream legal text changed: {name}")
        result["LICENSES/" + name] = text
    result["LICENSES/manifest.json"] = (ROOT / "LICENSES/manifest.json").read_text(encoding="utf-8")
    if result["LICENSES/moonbit-core-NOTICE.txt"] not in result["NOTICE"]:
        raise ValueError("root NOTICE lost the complete upstream core notice")
    return result


def check_sources():
    manifest = json.loads((ROOT / "LICENSES/manifest.json").read_text(encoding="utf-8"))
    if (ROOT / ".moonbit-version").read_text().strip() != manifest["toolchain"]:
        raise ValueError("refresh the legal inventory for the selected toolchain")
    versions = subprocess.check_output(["moon", "version", "--all"], cwd=ROOT,
                                       encoding="utf-8", timeout=15)
    if "moonc v" + manifest["toolchain"] not in versions:
        raise ValueError("use the pinned MoonBit compiler to build distributions")
    home = Path(os.environ.get("MOON_HOME", Path.home() / ".moon"))
    for original, retained in (
        (home / "lib/core/LICENSE", "moonbit-core-LICENSE.txt"),
        (home / "lib/core/NOTICE", "moonbit-core-NOTICE.txt"),
        (home / "CREDITS.md", "moonbit-toolchain-CREDITS.md"),
        (ROOT / ".mooncakes/hustcer/ed25519/LICENSE", "hustcer-ed25519-LICENSE.txt"),
    ):
        if digest(original.read_text(encoding="utf-8")) != manifest["files"][retained]:
            raise ValueError(f"upstream legal inventory is stale: {original.name}")
    module = (ROOT / "moon.mod").read_text(encoding="utf-8")
    for name, version in manifest["dependencies"].items():
        if f'"{name}@{version}"' not in module:
            raise ValueError(f"refresh the legal inventory for {name}")
        dependency = ROOT / ".mooncakes" / name / "moon.mod"
        if f'version = "{version}"' not in dependency.read_text(encoding="utf-8"):
            raise ValueError(f"installed dependency version differs: {name}")
    header = (ROOT / ".mooncakes/moonbitlang/x/crypto/sha256.mbt").read_text(
        encoding="utf-8").split("///|", 1)[0]
    if digest(header) != manifest["files"]["moonbitlang-x-COPYRIGHT.txt"]:
        raise ValueError("moonbitlang/x copyright inventory is stale")


def license_banner(files):
    sections = ["MoonNATS - Apache-2.0. Retained third-party licenses and notices."]
    for name, text in files.items():
        if name != "LICENSES/manifest.json":
            sections.append(f"===== {name} =====\n{text}")
    # Do not let an upstream text terminate the JavaScript comment.
    return "/*! @license\n" + "\n\n".join(sections).replace("*/", "* /") + "\n*/\n"


def verify_archive(path, kind):
    expected = legal_files()
    with zipfile.ZipFile(path) as archive:
        names = archive.namelist()
        if len(names) != len(set(names)):
            raise ValueError("duplicate archive entries")
        for name, text in expected.items():
            if name not in names or archive.read(name).decode("utf-8") != text:
                raise ValueError(f"missing or modified distribution notice: {name}")
        if kind == "browser":
            script = archive.read("browser.js").decode("utf-8")
            if not script.startswith(license_banner(expected)):
                raise ValueError("browser.js lost its embedded legal texts")
            page = archive.read("index.html").decode("utf-8")
            if 'href="NOTICE"' not in page or 'href="LICENSE"' not in page:
                raise ValueError("browser page lost its legal links")
        elif not any(name in names for name in ("moonnats", "moonnats.exe")):
            raise ValueError("missing native CLI")


def build(kind):
    legal = legal_files()
    check_sources()
    version = re.search(r'^version = "([^"]+)"', (ROOT / "moon.mod").read_text(),
                        re.MULTILINE).group(1)
    target, package = ("js", "examples/browser") if kind == "browser" else ("native", "cmd/moonnats")
    subprocess.run(["moon", "build", package, "--target", target, "--release"],
                   cwd=ROOT, check=True, timeout=180)
    output = ROOT / "_build/dist"
    output.mkdir(parents=True, exist_ok=True)
    suffix = "" if kind == "browser" else "-" + os.sys.platform + "-" + platform.machine()
    archive = output / f"moonnats-{version}-{kind}{suffix}.zip"
    with tempfile.TemporaryDirectory(prefix="distribution-", dir=output) as temporary:
        staging = Path(temporary)
        for name, text in legal.items():
            destination = staging / name
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_text(text, encoding="utf-8", newline="\n")
        if kind == "browser":
            script = ROOT / "_build/js/release/build/examples/browser/browser.js"
            (staging / "browser.js").write_text(
                license_banner(legal) + script.read_text(encoding="utf-8"),
                encoding="utf-8", newline="\n")
            page = (ROOT / "examples/browser/index.html").read_text(encoding="utf-8")
            page = page.replace("../../_build/js/debug/build/examples/browser/browser.js", "browser.js")
            page = page.replace("../../NOTICE", "NOTICE").replace("../../LICENSE", "LICENSE")
            (staging / "index.html").write_text(page, encoding="utf-8")
            subprocess.run(["node", "--check", str(staging / "browser.js")], check=True, timeout=30)
        else:
            executable = ROOT / "_build/native/release/build/cmd/moonnats/moonnats.exe"
            shutil.copy2(executable, staging / ("moonnats.exe" if os.name == "nt" else "moonnats"))
        # Verify a temporary archive before replacing any previous release output.
        candidate = staging / "output.zip"
        with zipfile.ZipFile(candidate, "w", zipfile.ZIP_DEFLATED) as bundle:
            for path in sorted(staging.rglob("*")):
                if path.is_file() and path != candidate:
                    bundle.write(path, path.relative_to(staging).as_posix())
        verify_archive(candidate, kind)
        os.replace(candidate, archive)
    print(archive)
    return archive


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kind", choices=("browser", "cli"))
    build(parser.parse_args().kind)
