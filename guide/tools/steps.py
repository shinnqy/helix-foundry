#!/usr/bin/env python3
"""Prepare, replay, audit, and compare the incremental Helix Foundry guide."""

import argparse
from collections import defaultdict
from difflib import unified_diff
from fnmatch import fnmatchcase
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile

try:
    import tomllib
except ModuleNotFoundError:  # Python < 3.11: re-exec with python3.11+ if available
    for candidate in ("python3.13", "python3.12", "python3.11"):
        exe = shutil.which(candidate)
        if exe and Path(exe).resolve() != Path(sys.executable).resolve():
            os.execv(exe, [exe, *sys.argv])
    try:
        import tomli as tomllib  # type: ignore[no-redef]
    except ModuleNotFoundError:
        sys.exit("steps.py requires Python 3.11+ (tomllib) or `pip install tomli`.")


GUIDE = Path(__file__).resolve().parents[1]
ROOT = GUIDE.parent
PLAN = tomllib.loads((GUIDE / "steps.toml").read_text(encoding="utf-8"))
REVISION = PLAN["revision"]
STAGES = PLAN["steps"]
BLOCK = re.compile(
    r"^<!-- (write|implement|insert-before): ([^\n]+) -->\n\n```[^\n]*\n(.*?)^```$",
    re.M | re.S,
)


def git(*args):
    return subprocess.check_output(["git", "-C", str(ROOT), *args])


def reference_paths():
    names = git("ls-tree", "-r", "-z", "--name-only", REVISION, "--", *PLAN["source_roots"])
    return sorted(name.decode() for name in names.split(b"\0") if name)


def chapters():
    return {path.name[:2]: path for path in GUIDE.glob("[0-9][0-9]-*.md")}


def collect_chapters(paths):
    source = {}
    edits = defaultdict(list)
    introduced = {}
    for edit in PLAN.get("edits", []):
        edits[edit["chapter"]].append(edit)
        if edit["name"] in introduced:
            raise ValueError(f"duplicate implementation unit {edit['name']}")
        introduced[edit["name"]] = edit["chapter"]
    for stage, step in STAGES.items():
        for name in step.get("requires", []):
            chapter = introduced.get(name)
            if chapter is None:
                raise ValueError(f"chapter {stage}: unknown prerequisite {name}")
            if chapter > stage:
                raise ValueError(f"chapter {stage}: requires {name} from later chapter {chapter}")

    for shim in PLAN.get("shims", []):
        if shim["until"] not in STAGES:
            raise ValueError(f"shim {shim['file']}: unknown until chapter {shim['until']}")

    pages = chapters()
    available = set()
    for stage, step in STAGES.items():
        added = set()
        for pattern in step.get("source", []):
            if pattern.startswith("!"):
                added = {path for path in added if not fnmatchcase(path, pattern[1:])}
                continue
            matched = {path for path in paths if fnmatchcase(path, pattern)}
            if not matched:
                raise ValueError(f"chapter {stage}: no pinned paths match {pattern}")
            added.update(matched)
        available.update(added)

        whole = {}
        implementations = {}
        implementation_order = []
        inserts = []
        for kind, name, body in BLOCK.findall(pages[stage].read_text(encoding="utf-8")):
            if kind == "insert-before":
                if " :: " not in name:
                    raise ValueError(f"chapter {stage}: invalid insert-before target {name!r}")
                target_file, anchor = name.split(" :: ", 1)
                inserts.append((target_file.strip(), anchor.strip(), body.encode()))
                continue
            target = whole if kind == "write" else implementations
            if name in target:
                raise ValueError(f"chapter {stage}: duplicate {name}")
            target[name] = body.encode()
            if kind == "implement":
                implementation_order.append(name)

        expected = {
            part
            for edit in edits[stage]
            for part in edit.get("parts", [edit["name"]])
        }
        if expected != implementations.keys():
            raise ValueError(
                f"chapter {stage}: implement markers differ: {sorted(expected ^ implementations.keys())}"
            )
        for edit in edits[stage]:
            if "parts" in edit:
                positions = [implementation_order.index(part) for part in edit["parts"]]
                if positions != sorted(positions):
                    raise ValueError(f"chapter {stage}: {edit['name']} pieces are out of order")
                implementations[edit["name"]] = b"".join(
                    implementations.pop(part) for part in edit["parts"]
                )
        if added.intersection(whole):
            raise ValueError(f"chapter {stage}: a file is both source and write")
        for edit in edits[stage]:
            if edit["file"] not in available:
                raise ValueError(f"chapter {stage}: {edit['file']} has not been introduced")
        source[stage] = (added, whole, implementations, inserts)
    return source


def snapshot(chapters_data, through):
    files = {}
    for stage, (added, whole, _, inserts) in chapters_data.items():
        for name in added:
            files[name] = None
        files.update(whole)
        for name, anchor, body in inserts:
            current = files.get(name)
            if current is None:
                raise ValueError(f"chapter {stage}: insert-before target {name} is not a written file")
            marker = anchor.encode()
            pos = current.find(marker)
            if pos < 0:
                raise ValueError(f"chapter {stage}: anchor {anchor!r} not found in {name}")
            files[name] = current[:pos] + body + current[pos:]
        if stage == through:
            return files
    raise ValueError(f"unknown chapter {through}")


def archive(names, destination):
    if not names:
        return
    wanted = set(names)
    roots = [
        root
        for root in PLAN["source_roots"]
        if any(name == root or name.startswith(root + "/") for name in wanted)
    ]
    command = ["git", "-C", str(ROOT), "archive", REVISION, "--", *roots]
    with subprocess.Popen(command, stdout=subprocess.PIPE) as proc:
        with proc.stdout, tarfile.open(fileobj=proc.stdout, mode="r|") as members:
            for member in members:
                if member.name not in wanted:
                    continue
                path = destination / member.name
                path.parent.mkdir(parents=True, exist_ok=True)
                if member.issym():
                    path.symlink_to(member.linkname)
                elif member.isfile():
                    path.write_bytes(members.extractfile(member).read())
                    path.chmod(member.mode)
                else:
                    raise ValueError(f"unexpected archive entry for {member.name}")
                wanted.remove(member.name)
        if proc.wait() or wanted:
            raise ValueError(f"could not archive pinned paths: {sorted(wanted)[:5]}")


def implement(chapters_data, stage, destination, source_files, *, draft=False):
    by_file = defaultdict(list)
    for edit in PLAN.get("edits", []):
        if edit["file"] in source_files:
            by_file[edit["file"]].append(("edit", edit))
    for shim in PLAN.get("shims", []):
        if shim["file"] in source_files and stage < shim["until"]:
            by_file[shim["file"]].append(("shim", shim))

    pending_files = []
    for name, entries in by_file.items():
        path = destination / name
        original = path.read_bytes().splitlines(keepends=True)
        result = []
        cursor = 0
        pending = False
        for kind, entry in sorted(entries, key=lambda item: item[1]["lines"][0]):
            first, last = entry["lines"]
            label = entry.get("name", f"shim:{name}:{first}-{last}")
            if not cursor < first <= last <= len(original):
                raise ValueError(f"{name}: overlapping or invalid source range for {label}")
            result += original[cursor:first - 1]
            if kind == "shim":
                result.append(entry["body"].encode())
                pending = True
            else:
                chapter = entry["chapter"]
                solved = chapter < stage or (chapter == stage and not draft)
                if solved:
                    body = chapters_data[chapter][2][entry["name"]]
                    if body != b"".join(original[first - 1:last]):
                        raise ValueError(
                            f"{name}: {entry['name']} differs from the pinned source at {first}-{last}"
                        )
                    result.append(body)
                else:
                    result.append(entry["starter"].encode())
                    pending = True
            cursor = last
        result += original[cursor:]
        path.write_bytes(b"".join(result))
        if pending:
            pending_files.append(str(path))
    pending_files = [name for name in pending_files if name.endswith(".go")]
    if pending_files:
        subprocess.run(
            ["go", "run", str(GUIDE / "tools" / "format_source.go"), "--", *pending_files],
            check=True,
        )


def build(chapters_data, stage, destination, *, draft=False, only=None):
    files = snapshot(chapters_data, stage)
    if draft:
        _, whole, _, inserts = chapters_data[stage]
        prior = [number for number in STAGES if number < stage]
        previous = snapshot(chapters_data, prior[-1]) if prior else {}
        for name in set(whole) | {n for n, _, _ in inserts}:
            if name in previous:
                files[name] = previous[name]
            else:
                files.pop(name, None)
    if only is not None:
        files = {name: files[name] for name in only if name in files}

    destination.mkdir(parents=True)
    pinned = {name for name, data in files.items() if data is None}
    archive(pinned, destination)
    for name, data in files.items():
        if data is not None:
            path = destination / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
    implement(chapters_data, stage, destination, pinned, draft=draft)
    return files


def chapter_changes(chapters_data, stage):
    source, whole, _, inserts = chapters_data[stage]
    earlier = [number for number in STAGES if number < stage]
    previous = snapshot(chapters_data, earlier[-1]) if earlier else {}
    expiring = {
        shim["file"]
        for shim in PLAN.get("shims", [])
        if shim["until"] == stage and shim["file"] in previous
    }
    additions = {name for name in source if name not in previous or previous[name] is not None} | expiring
    implementations = {edit["file"] for edit in PLAN.get("edits", []) if edit["chapter"] == stage}
    return additions, set(whole) | {n for n, _, _ in inserts} | implementations, previous


def support(chapters_data, stage, workspace):
    additions, _, previous = chapter_changes(chapters_data, stage)
    earlier = [number for number in STAGES if number < stage]
    expiring = {
        shim["file"]
        for shim in PLAN.get("shims", [])
        if shim["until"] == stage and shim["file"] in previous
    }
    with tempfile.TemporaryDirectory(prefix="foundry-guide-support-") as tmp:
        scratch = Path(tmp) / "source"
        build(chapters_data, stage, scratch, draft=True, only=additions)
        prev_scratch = None
        if expiring and earlier:
            prev_scratch = Path(tmp) / "prev"
            build(chapters_data, earlier[-1], prev_scratch, draft=False, only=expiring)
        installed = 0
        for name in sorted(additions):
            origin = scratch / name
            target = workspace / name
            target.parent.mkdir(parents=True, exist_ok=True)
            if target.exists() or target.is_symlink():
                earlier_bytes = previous.get(name)
                if earlier_bytes is None and prev_scratch is not None and name in expiring:
                    earlier_bytes = (prev_scratch / name).read_bytes()
                if earlier_bytes is not None and target.is_file() and not target.is_symlink() and target.read_bytes() == earlier_bytes:
                    shutil.copy2(origin, target)
                    installed += 1
                continue
            if origin.is_symlink():
                target.symlink_to(origin.readlink())
            else:
                with origin.open("rb") as incoming, target.open("xb") as output:
                    shutil.copyfileobj(incoming, output)
                shutil.copymode(origin, target)
            installed += 1
    print(f"chapter {stage}: {installed} supporting files prepared")


def diff(chapters_data, stage):
    _, changed, _ = chapter_changes(chapters_data, stage)
    with tempfile.TemporaryDirectory(prefix="foundry-guide-diff-") as tmp:
        before = Path(tmp) / "before"
        after = Path(tmp) / "after"
        prior_files = build(chapters_data, stage, before, draft=True, only=changed)
        build(chapters_data, stage, after, only=changed)
        for name in sorted(changed):
            old = (before / name).read_text(encoding="utf-8").splitlines(keepends=True) if name in prior_files else []
            new = (after / name).read_text(encoding="utf-8").splitlines(keepends=True)
            for line in unified_diff(old, new, f"a/{name}" if old else "/dev/null", f"b/{name}"):
                print(line, end="")


def check(chapters_data, stage, workspace):
    with tempfile.TemporaryDirectory(prefix="foundry-guide-check-") as tmp:
        reference = Path(tmp) / "reference"
        expected = build(chapters_data, stage, reference)
        differed = False
        for name in sorted(expected):
            path = workspace / name
            wanted = reference / name
            if wanted.is_symlink():
                same = path.is_symlink() and path.readlink() == wanted.readlink()
            else:
                same = path.is_file() and not path.is_symlink() and path.read_bytes() == wanted.read_bytes()
            if not same:
                print(f"different or missing {name}")
                differed = True
        for root in PLAN["source_roots"]:
            base = workspace / root
            if base.is_dir() and not base.is_symlink():
                for path in base.rglob("*"):
                    name = path.relative_to(workspace).as_posix()
                    if (path.is_file() or path.is_symlink()) and name not in expected:
                        print(f"extra {name}")
                        differed = True
            elif (base.exists() or base.is_symlink()) and root not in expected:
                print(f"extra {root}")
                differed = True
    if not differed:
        print(f"chapter {stage}: {len(expected)} files match")
    return int(differed)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="command", required=True)
    for command, help_text in [
        ("files", "list this chapter's supporting and edited files"),
        ("support", "prepare this chapter's scaffolding in a learner workspace"),
        ("diff", "print the code edits after support has run"),
        ("build", "reconstruct a checkpoint in a new directory"),
        ("check", "compare a learner workspace with the checkpoint"),
        ("audit", "verify chapter fragments against the pinned source and report taught code"),
    ]:
        sub = actions.add_parser(command, help=help_text)
        sub.add_argument("chapter", choices=STAGES)
        if command in {"support", "build", "check"}:
            sub.add_argument("directory", type=Path)

    args = parser.parse_args()
    try:
        data = collect_chapters(reference_paths())
        stage = args.chapter
        if args.command == "files":
            added, edited, _ = chapter_changes(data, stage)
            for name in sorted(added - edited):
                print(f"support {name}")
            for name in sorted(edited):
                print(f"edit    {name}")
        elif args.command == "support":
            if not args.directory.is_dir():
                raise ValueError(f"workspace does not exist: {args.directory}")
            support(data, stage, args.directory)
        elif args.command == "diff":
            diff(data, stage)
        elif args.command == "build":
            files = build(data, stage, args.directory)
            print(f"chapter {stage}: {len(files)} files in {args.directory}")
        elif args.command == "audit":
            count = lines = 0
            for edit in PLAN.get("edits", []):
                if edit["chapter"] > stage:
                    continue
                original = git("show", f"{REVISION}:{edit['file']}").splitlines(keepends=True)
                first, last = edit["lines"]
                if data[edit["chapter"]][2][edit["name"]] != b"".join(original[first - 1:last]):
                    raise ValueError(f"{edit['name']}: the chapter differs from its source")
                count += 1
                lines += last - first + 1
            print(f"through chapter {stage}: {count} taught fragments, {lines} source lines verified")
        else:
            if not args.directory.is_dir():
                raise ValueError(f"workspace does not exist: {args.directory}")
            return check(data, stage, args.directory)
        return 0
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
