import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REQUIRED = {
    "LICENSE": ("MIT License", "Permission is hereby granted, free of charge"),
    "README.md": (
        "original PySparky README and handoff",
        "[LICENSE](LICENSE)",
        "excluded from this grant",
    ),
    "handoff.md": ("License original PySparky code and documentation under MIT",),
    "PROVENANCE.md": ("MIT grant", "image", "excluded"),
    "THIRD-PARTY-NOTICES.md": (
        "user-attachments",
        "excluded from the MIT license scope",
    ),
}

failures = []
for name, phrases in REQUIRED.items():
    path = ROOT / name
    if not path.is_file():
        failures.append(f"missing required file: {name}")
        continue
    content = " ".join(path.read_text(encoding="utf-8").split())
    for phrase in phrases:
        if phrase not in content:
            failures.append(f"{name} is missing required license-scope text: {phrase}")

if failures:
    for failure in failures:
        print(f"ERROR: {failure}", file=sys.stderr)
    raise SystemExit(1)

print("MIT license scope and excluded external image are documented consistently.")
