"""Check MIT declarations in source, wheel, sdist, and release workflows."""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
import tarfile
import zipfile
from email.parser import Parser
from pathlib import Path, PurePosixPath

import tomllib

_EXTRA_MARKER = re.compile(r";\s*extra\s*==\s*['\"]spark['\"]", re.IGNORECASE)


def fail(message: str) -> None:
    raise SystemExit(f"License consistency check failed: {message}")


def normalize(text: str) -> str:
    return text.replace("\r\n", "\n").strip()


def check_metadata(text: str, artifact: str) -> None:
    metadata = Parser().parsestr(text)
    if metadata.get("Name") != "pysparky-pipeline":
        fail(f"{artifact} must declare Name: pysparky-pipeline")
    if metadata.get("License-Expression") != "MIT":
        fail(f"{artifact} must declare License-Expression: MIT")
    if not any(
        PurePosixPath(name).name.upper() == "LICENSE"
        for name in metadata.get_all("License-File", [])
    ):
        fail(f"{artifact} must declare LICENSE in License-File metadata")
    if metadata.get("Requires-Python") != ">=3.10":
        fail(f"{artifact} must require Python >=3.10")
    if "spark" not in metadata.get_all("Provides-Extra", []):
        fail(f"{artifact} must expose the optional spark extra")

    requirements = metadata.get_all("Requires-Dist", [])
    if not requirements:
        fail(f"{artifact} must retain the optional PySpark extra")
    if any(not _EXTRA_MARKER.search(requirement) for requirement in requirements):
        fail(f"{artifact} must keep all runtime dependencies optional")
    if not any(
        requirement.lower().startswith("pyspark") for requirement in requirements
    ):
        fail(f"{artifact} must declare PySpark only under the spark extra")


def check_source(root: Path) -> str:
    scope_script = root / "scripts" / "check_license_scope.py"
    result = subprocess.run(
        [sys.executable, str(scope_script)],
        cwd=root,
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        fail(f"source license scope check failed: {result.stdout}{result.stderr}")

    license_path = root / "LICENSE"
    if not license_path.is_file():
        fail("LICENSE is missing")
    license_text = license_path.read_text(encoding="utf-8")
    for marker in (
        "MIT License",
        "Permission is hereby granted, free of charge",
        'THE SOFTWARE IS PROVIDED "AS IS"',
    ):
        if marker not in license_text:
            fail(f"LICENSE is missing MIT text marker {marker!r}")

    with (root / "pyproject.toml").open("rb") as file:
        project = tomllib.load(file).get("project", {})
    if project.get("license") != "MIT":
        fail("pyproject.toml must declare project.license = 'MIT'")
    if "LICENSE" not in project.get("license-files", []):
        fail("pyproject.toml must include LICENSE in project.license-files")
    if project.get("requires-python") != ">=3.10":
        fail("pyproject.toml must require Python >=3.10")
    if project.get("dependencies") != []:
        fail("pysparky-pipeline must not declare mandatory runtime dependencies")

    extras = project.get("optional-dependencies", {})
    spark = extras.get("spark", [])
    if len(spark) != 1 or not spark[0].lower().startswith("pyspark"):
        fail("the spark extra must declare PySpark as its only dependency")

    for workflow_name in ("package.yml", "release-validation.yml"):
        workflow_path = root / ".github" / "workflows" / workflow_name
        if not workflow_path.is_file():
            fail(f".github/workflows/{workflow_name} is missing")
        workflow = workflow_path.read_text(encoding="utf-8")
        if "license_check_script: scripts/check_license_consistency.py" not in workflow:
            fail(f"{workflow_name} must run the source and artifact license check")
        if "b4ae890bded57793705ad7f1e514a6e8741912f3" not in workflow:
            fail(f"{workflow_name} must pin the reviewed shared workflow")
        if "contents: read" not in workflow:
            fail(f"{workflow_name} must limit repository permissions to read")

    release = (root / ".github/workflows/release-validation.yml").read_text(
        encoding="utf-8"
    )
    if "workflow_dispatch" not in release or '"v*"' not in release:
        fail("release validation must support manual and version-tag triggers")
    if "publish" in release.lower() or "pypi" in release.lower():
        fail("release validation must not publish packages")

    return normalize(license_text)


def check_wheel(path: Path, license_text: str) -> None:
    with zipfile.ZipFile(path) as wheel:
        names = wheel.namelist()
        metadata_names = [
            name for name in names if name.endswith(".dist-info/METADATA")
        ]
        if len(metadata_names) != 1:
            fail(f"{path.name} must contain exactly one METADATA file")
        metadata_text = wheel.read(metadata_names[0]).decode("utf-8")
        check_metadata(metadata_text, path.name)
        if "pysparky_pipeline/__init__.py" not in names:
            fail(f"{path.name} does not contain the package import module")

        license_names = [
            name for name in names if PurePosixPath(name).name.upper() == "LICENSE"
        ]
        if not license_names:
            fail(f"{path.name} does not include LICENSE")
        if not any(
            normalize(wheel.read(name).decode("utf-8")) == license_text
            for name in license_names
        ):
            fail(f"{path.name} LICENSE differs from source LICENSE")


def check_sdist(path: Path, license_text: str) -> None:
    with tarfile.open(path, mode="r:gz") as source:
        members = source.getmembers()
        metadata_members = [
            member for member in members if member.name.endswith("/PKG-INFO")
        ]
        if len(metadata_members) != 1:
            fail(f"{path.name} must contain exactly one PKG-INFO file")
        metadata_file = source.extractfile(metadata_members[0])
        if metadata_file is None:
            fail(f"{path.name} PKG-INFO is not a regular file")
        check_metadata(metadata_file.read().decode("utf-8"), path.name)

        license_members = [
            member
            for member in members
            if member.isfile() and PurePosixPath(member.name).name.upper() == "LICENSE"
        ]
        if not license_members:
            fail(f"{path.name} does not include LICENSE")
        license_file = source.extractfile(license_members[0])
        if (
            license_file is None
            or normalize(license_file.read().decode("utf-8")) != license_text
        ):
            fail(f"{path.name} LICENSE differs from source LICENSE")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dist",
        type=Path,
        required=True,
        help="directory containing uv build artifacts",
    )
    args = parser.parse_args()
    root = Path.cwd()
    license_text = check_source(root)

    wheels = sorted(args.dist.glob("*.whl"))
    sdists = sorted(args.dist.glob("*.tar.gz"))
    if not wheels:
        fail(f"no wheel found in {args.dist}")
    if not sdists:
        fail(f"no source distribution found in {args.dist}")

    for wheel in wheels:
        check_wheel(wheel, license_text)
    for sdist in sdists:
        check_sdist(sdist, license_text)

    print(
        f"MIT consistency verified: source, {len(wheels)} wheel(s), "
        f"and {len(sdists)} source distribution(s)."
    )


if __name__ == "__main__":
    main()
