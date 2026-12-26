"""Select the Go jobs for a pull request or push to main."""

import json
import os
from pathlib import Path
import re
import subprocess


def changed_files(base, head, pull_request):
    if not base or not head or not base.strip("0"):
        return []
    # PRs include the whole branch. Pushes include every commit since before.
    revisions = f"{base}...{head}" if pull_request else f"{base}..{head}"
    try:
        # Keep both paths of a rename, including a move out of a code directory.
        diff = subprocess.check_output(
            ["git", "diff", "--no-renames", "--name-only", "-z", revisions, "--"]
        )
    except subprocess.CalledProcessError:
        print("::warning::Cannot compare revisions. Running all checks.")
        return []
    return [os.fsdecode(name) for name in diff.split(b"\0") if name]


def is_docs_or_metadata(path):
    return (
        path in {"README.md", "AGENTS.md", "CONTRIBUTING.md", ".github/pull_request_template.md"}
        or (path.startswith("docs/") and path.endswith(".md"))
        or (path.startswith("docs/images/") and path.endswith((".png", ".jpg", ".svg")))
        or path.startswith((".idea/", ".vscode/"))
    )


def full_targets():
    # Discover new integration packages on full runs. Keep unusual paths out
    # of Make variables by falling back to the same wildcard used locally.
    packages = {p.parent.as_posix() for p in Path("test/integration").rglob("*_test.go")}
    if not packages or any(not re.fullmatch(r"[a-zA-Z0-9_/-]+", p) for p in packages):
        return ["check", "./test/integration/..."]
    return ["check", *(f"./{p}" for p in sorted(packages))]


def targets(files):
    if not files:
        return full_targets()
    if all(is_docs_or_metadata(path) for path in files):
        return []

    # Only test files private to these packages qualify for a narrower run.
    selected = set()
    for path in files:
        match = re.fullmatch(r"test/integration/(command|raft|transport)/[^/]*_test\.go", path)
        if not match:
            return full_targets()
        selected.add(f"./test/integration/{match[1]}")
    return sorted(selected)


if __name__ == "__main__":
    files = changed_files(
        os.environ["BASE"], os.environ["HEAD_SHA"],
        os.environ["GITHUB_EVENT_NAME"] == "pull_request",
    )
    jobs = json.dumps(targets(files))
    print(f"Changed paths: {len(files)}. Go jobs: {jobs}")
    with open(os.environ["GITHUB_OUTPUT"], "a") as output:
        print(f"targets={jobs}", file=output)
