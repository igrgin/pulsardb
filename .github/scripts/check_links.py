"""Check inline Markdown links and images against files in this checkout."""

from pathlib import Path
import re
import subprocess
from urllib.parse import unquote, urlsplit


def broken_links(document):
    fenced = False
    for number, line in enumerate(document.read_text(encoding="utf-8").splitlines(), 1):
        if line.lstrip().startswith(("```", "~~~")):
            fenced = not fenced
        if fenced:
            continue
        for link in re.findall(r"\]\(([^)\s]+)\)", line):
            url = urlsplit(link)
            if url.scheme or url.netloc or not url.path:
                continue
            path = document.parent / unquote(url.path)
            if not path.exists():
                yield f"{document}:{number}: missing file {link}"


if __name__ == "__main__":
    files = subprocess.check_output(["git", "ls-files", "-z", "--", "*.md"])
    documents = [Path(name) for name in files.decode().split("\0") if name]
    errors = [error for document in documents for error in broken_links(document)]
    if errors:
        raise SystemExit("\n".join(errors))
    print(f"Checked local file links in {len(documents)} Markdown files.")
