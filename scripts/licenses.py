#!/usr/bin/env python3
"""Writes the licences of all crates in the binary to THIRD_PARTY_LICENSES.txt.

Put this file next to each binary that you give to others. Run it from the root of the
repository, after `cargo fetch`: python3 scripts/licenses.py
"""

import collections
import json
import pathlib
import subprocess

TARGETS = ["x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu", "aarch64-apple-darwin"]
NAMES = ("license", "licence", "copying", "notice", "unlicense", "copyright")


# These packages have no licence file. The text is the one of their repository.
APACHE = "crates/taktlog/LICENSE-APACHE"
INFLUXDATA = "crates/taktlog/LICENSE-MIT"
SAME_REPOSITORY = {"alloc-stdlib": "alloc-no-stdlib", "tonic-prost": "tonic"}
KNOWN = {"pbjson": INFLUXDATA, "pbjson-types": INFLUXDATA}


def in_binary(target):
    """The packages that the binary needs for a target, without the ones for tests and builds."""
    command = ["cargo", "metadata", "--format-version", "1", "--locked", "--filter-platform", target]
    data = json.loads(subprocess.check_output(command))
    packages = {package["id"]: package for package in data["packages"]}
    nodes = {node["id"]: node for node in data["resolve"]["nodes"]}
    todo = [i for i, package in packages.items() if package["name"] == "taktlog"]
    found = {}
    while todo:
        package = todo.pop()
        if package in found:
            continue
        found[package] = packages[package]
        for dependency in nodes[package]["deps"]:
            if any(kind["kind"] is None for kind in dependency["dep_kinds"]):
                todo.append(dependency["pkg"])
    return found


def is_licence(path):
    return (
        path.is_file()
        and path.name.lower().startswith(NAMES)
        and path.suffix.lower() not in (".rs", ".html", ".toml", ".json")
    )


def files(package):
    """The licence files of a package. In a git repository, they can be in a directory above."""
    folder = pathlib.Path(package["manifest_path"]).parent
    while True:
        found = sorted(path for path in folder.iterdir() if is_licence(path))
        in_git = "git+" in (package["source"] or "") and not (folder / ".git").exists()
        if found or not in_git or folder == folder.parent:
            return found
        folder = folder.parent


def texts(package, by_name):
    name = package["name"]
    found = files(package)
    if not found and name in SAME_REPOSITORY:
        found = files(by_name[SAME_REPOSITORY[name]])
    if not found and name in KNOWN:
        found = [pathlib.Path(KNOWN[name])]
    # A package with a choice of licences: taktlog uses it with the Apache licence.
    if not found and "Apache-2.0" in package["license"]:
        found = [pathlib.Path(APACHE)]
    assert found, f"{name} has no licence file. Add it to SAME_REPOSITORY or KNOWN"
    return [path.read_text(errors="replace").strip() for path in found]


def main():
    packages = {}
    for target in TARGETS:
        packages.update(in_binary(target))
    own = [package for package in packages.values() if package["name"].startswith("taktlog")]
    others = [package for package in packages.values() if package not in own]
    others.sort(key=lambda package: (package["name"], package["version"]))
    by_name = {package["name"]: package for package in others}
    users = collections.OrderedDict()
    lines = ["Licences of the crates in taktlog. scripts/licenses.py makes this file.", ""]
    for package in others:
        name = f"{package['name']} {package['version']}"
        licence = package["license"]
        assert licence, f"{name} has no licence"
        assert not any(word in licence for word in ("GPL", "SSPL", "BUSL")), f"{name}: {licence}"
        lines.append(f"{name}: {licence}")
        for text in texts(package, by_name):
            users.setdefault(text, []).append(name)
    for text, names in users.items():
        lines += ["", "=" * 80, "Used by: " + ", ".join(dict.fromkeys(names)), "=" * 80, "", text]
    pathlib.Path("THIRD_PARTY_LICENSES.txt").write_text("\n".join(lines) + "\n")
    print(f"{len(others)} crates, {len(users)} texts")


if __name__ == "__main__":
    main()
