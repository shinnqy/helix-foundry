#!/usr/bin/env python3
"""Prepare and compare successive source trees for the Helix Foundry guide."""

import argparse
from difflib import unified_diff
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

try:
    import tomllib
except ModuleNotFoundError:
    import os
    for python in ("python3.13", "python3.12", "python3.11"):
        if shutil.which(python):
            os.execvp(python, [python, *sys.argv])
    sys.exit("steps.py needs Python 3.11 or later")

GUIDE = Path(__file__).resolve().parents[1]
ROOT = GUIDE.parent
PLAN = tomllib.loads((GUIDE / "steps.toml").read_text())
STEPS = PLAN["steps"]
BLOCK = re.compile(r"^<!-- (implement|stage): ([^ ]+) -->\n\n```go\n(.*?)^```$", re.M | re.S)


def pinned_files():
    """Read the fixed tree from Git objects, independent of the working copy."""
    result = subprocess.check_output(
        ["git", "-C", ROOT, "ls-tree", "-rz", PLAN["revision"], "--", *PLAN["source_roots"]]
    )
    entries = []
    for row in result.split(b"\0"):
        if row:
            meta, name = row.split(b"\t", 1)
            mode, kind, oid = meta.split()
            if kind != b"blob" or mode not in (b"100644", b"100755"):
                raise ValueError(f"unsupported entry {name!r}")
            entries.append((name.decode(), mode == b"100755", oid))
    output = subprocess.check_output(
        ["git", "-C", ROOT, "cat-file", "--batch"],
        input=b"".join(oid + b"\n" for _, _, oid in entries),
    )
    cursor = 0
    files = {}
    for name, executable, oid in entries:
        end = output.index(b"\n", cursor)
        actual, kind, size = output[cursor:end].split()
        if actual != oid or kind != b"blob":
            raise ValueError(f"missing blob for {name}")
        cursor = end + 1 + int(size)
        files[name] = (output[end + 1:cursor], executable)
        cursor += 1
    return files


def checkout(ref, number):
    files = {}
    for stage, step in STEPS.items():
        if stage > number:
            break
        if step.get("complete"):
            files = dict(ref)
        for name in step.get("source", []) + step.get("restore", []):
            files[name] = ref[name]
        for name, changes in step.get("changes", {}).items():
            lines = ref[name][0].splitlines(keepends=True)
            # All line numbers refer to the pinned file (1-based, inclusive).
            # Applying backwards keeps coordinates independent.
            upper = len(lines) + 1
            for first, last, body in reversed(changes):
                if not 1 <= first <= last + 1 <= upper:
                    raise ValueError(f"invalid source range in {name}: {first}, {last}")
                lines[first - 1:last] = [body.encode()]
                upper = first
            files[name] = (b"".join(lines), ref[name][1])
        folder = GUIDE / "code" / stage
        if folder.exists():
            for p in folder.rglob("*"):
                if p.is_file():
                    name = p.relative_to(folder).as_posix()
                    if name not in files:
                        raise ValueError(f"stage {stage}: unknown source file {name}")
                    files[name] = (p.read_bytes(), ref[name][1])
    return files


def exercises(stage, files, ref):
    page, = GUIDE.glob(f"{stage}-*.md")
    seen = set()
    for kind, name, text in BLOCK.findall(page.read_text()):
        body = text.encode()
        if (name, body) in seen or files[name][0].count(body) != 1:
            raise ValueError(f"{page.name}: fragment missing or repeated in {name}: {text.splitlines()[0]}")
        if kind == "implement" and ref[name][0].count(body) != 1:
            raise ValueError(f"{page.name}: fragment differs from the pinned source: {name}")
        seen.add((name, body))
        yield name, body


def chapter(ref, number):
    previous = checkout(ref, f"{int(number) - 1:02}")
    final = checkout(ref, number)
    draft = dict(final)
    for name, body in exercises(number, final, ref):
        # Code which already worked in the preceding chapter stays in place.
        if name in previous and body in previous[name][0]:
            continue
        signature, sep, _ = body.partition(b" {\n")
        if not sep or not signature.startswith(b"func "):
            raise ValueError(f"{name}: expected a whole Go function")
        stub = signature + b' {\n\tpanic("TODO")\n}\n'
        draft[name] = (draft[name][0].replace(body, stub, 1), final[name][1])
    return previous, draft, final


def file_matches(path, entry):
    if not path.is_file() or path.is_symlink():
        return False
    data, executable = entry
    return bool(path.stat().st_mode & 0o111) == executable and path.read_bytes() == data


def install(path, entry):
    data, executable = entry
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as temp:
        tmp = Path(temp.name)
        try:
            temp.write(data)
            temp.flush()
            tmp.chmod(0o755 if executable else 0o644)
            tmp.replace(path)
        finally:
            tmp.unlink(missing_ok=True)


def support(directory, previous, draft, final, units):
    updates, conflicts = [], []
    for name, entry in draft.items():
        old = previous.get(name)
        p = directory / name
        if file_matches(p, entry) or file_matches(p, final[name]):
            continue
        if (p.exists() or p.is_symlink()) and not (old and file_matches(p, old)):
            # An unchanged dependency, or a solution in progress, belongs to the
            # reader. Prepare the other paths without overwriting that work.
            if old == entry:
                continue
            if p.is_file() and not p.is_symlink():
                current = p.read_bytes()
                for target, body in units:
                    if target == name and body not in entry[0]:
                        signature = body.partition(b" {\n")[0]
                        current = current.replace(body, signature + b' {\n\tpanic("TODO")\n}\n', 1)
                if current == entry[0]:
                    continue
            conflicts.append(name)
        else:
            updates.append((p, entry))
    if conflicts:
        raise ValueError("local edits preserved; compare these paths with the previous and current reference builds:\n" + "\n".join(conflicts))
    for p, entry in updates:
        install(p, entry)
    print(f"{len(updates)} supporting files prepared")


def check(directory, files):
    errors = [name for name, entry in files.items() if not file_matches(directory / name, entry)]
    for root in PLAN["source_roots"]:
        p = directory / root
        if p.is_dir() and not p.is_symlink():
            for item in p.rglob("*"):
                if (item.is_file() or item.is_symlink()) and item.relative_to(directory).as_posix() not in files:
                    errors.append(item.relative_to(directory).as_posix())
        elif (p.exists() or p.is_symlink()) and root not in files:
            errors.append(root)
    if errors:
        raise ValueError("different, missing or extra files:\n" + "\n".join(sorted(set(errors))))
    print(f"{len(files)} files match")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for action in ("files", "support", "diff", "build", "check", "audit"):
        cmd = commands.add_parser(action)
        cmd.add_argument("chapter", choices=STEPS)
        if action in ("support", "build", "check"):
            cmd.add_argument("directory", type=Path)
    args = parser.parse_args()
    try:
        ref = pinned_files()
        previous, draft, final = chapter(ref, args.chapter)
        if args.command == "files":
            for name in sorted(final):
                if draft[name] != final[name]:
                    print("edit   ", name)
                elif previous.get(name) != final[name]:
                    print("support", name)
        elif args.command == "audit":
            for stage in STEPS:
                if stage <= args.chapter:
                    units = list(exercises(stage, checkout(ref, stage), ref))
                    print(f"{stage}: {len(units)} verified fragments")
            if STEPS[args.chapter].get("complete") and final != ref:
                raise ValueError("final tree differs from the pinned commit")
        elif args.command == "diff":
            for name in sorted(final):
                if draft[name] != final[name]:
                    for line in unified_diff(draft[name][0].decode().splitlines(True),
                                             final[name][0].decode().splitlines(True),
                                             f"a/{name}", f"b/{name}"):
                        print(line, end="")
        else:
            dest = args.directory.resolve()
            if args.command != "check" and (dest == ROOT or dest in ROOT.parents):
                raise ValueError("choose a separate learner directory")
            if args.command == "build":
                if dest.exists() and any(dest.iterdir()):
                    raise ValueError("build needs an empty or new directory")
                dest.mkdir(parents=True, exist_ok=True)
                for name, entry in final.items():
                    install(dest / name, entry)
                print(f"{len(final)} files built")
            elif not dest.is_dir():
                raise ValueError("learner directory does not exist")
            elif args.command == "support":
                support(dest, previous, draft, final, list(exercises(args.chapter, final, ref)))
            else:
                check(dest, final)
    except (OSError, KeyError, ValueError, subprocess.CalledProcessError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
