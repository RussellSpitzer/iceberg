#!/usr/bin/env python3
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""Reports what changed between two Spark version modules.

  dev/spark-port-audit.py 4.2 4.3
  dev/spark-port-audit.py 4.2 4.3 --ref my-port-branch
  dev/spark-port-audit.py 4.2 4.3 --old-jars a.jar b.jar --new-jars c.jar d.jar

The jars are the spark-catalyst, spark-sql-api and spark-sql jars of each version. When given, the
report lists connector APIs that are new in Spark and whether the new module refers to them.
"""

import argparse
import collections
import difflib
import re
import subprocess
import sys
import zipfile

TOKEN = re.compile(
    r'"""(?:\\.|[^\\])*?"""'
    r'|"(?:\\.|[^"\\\n])*"'
    r"|'(?:\\.|[^'\\\n])+'"
    r"|//[^\n]*|/\*.*?\*/"
    r"|[A-Za-z_$][\w$]*|\d[\w.]*|\s+|.",
    re.S,
)
MODIFIERS = {"public", "protected", "private", "static", "final", "abstract", "synchronized"}
TEST_ANNOTATIONS = {"Test", "TestTemplate", "ParameterizedTest", "RepeatedTest", "TestFactory"}
CHECKS = re.compile(r"^(assert\w*|fail|verify\w*|has[A-Z]\w*|contains\w*|is[A-Z]\w*|doesNot\w*)$")
CONNECTOR_PACKAGE = "org/apache/spark/sql/connector/"

Member = collections.namedtuple("Member", "name annotations tokens")


def git(*args):
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout


def read_tree(ref, version):
    """Returns the Java and Scala sources under a Spark version module, keyed by relative path."""
    prefix = f"spark/v{version}/"
    paths = git("ls-tree", "-r", "--name-only", ref, prefix).splitlines()
    paths = [p for p in paths if p.endswith((".java", ".scala")) and "/src/jmh/" not in p]
    if not paths:
        sys.exit(f"No sources found in {prefix} at {ref}")

    request = "".join(f"{ref}:{p}\n" for p in paths).encode()
    out = subprocess.run(
        ["git", "cat-file", "--batch"], input=request, check=True, capture_output=True
    ).stdout
    sources, position = {}, 0
    for path in paths:
        end = out.index(b"\n", position)
        size = int(out[position:end].split()[-1])
        sources[path[len(prefix) :]] = out[end + 1 : end + 1 + size].decode()
        position = end + size + 2
    return sources


def tokenize(source):
    tokens = TOKEN.findall(source)
    return [t for t in tokens if not t.isspace() and not t.startswith(("//", "/*"))]


def closing(tokens, start, opener, closer):
    depth = 0
    for index in range(start, len(tokens)):
        if tokens[index] == opener:
            depth += 1
        elif tokens[index] == closer:
            depth -= 1
            if depth == 0:
                return index
    return len(tokens) - 1


def split_members(tokens):
    """Splits the body of the first type in a Java file into its top-level members."""
    kinds = ("class", "interface", "enum", "record")
    start = next((i for i, t in enumerate(tokens) if t in kinds), None)
    if start is None:
        return [], []

    index = tokens.index("{", start)
    header, end = tokens[start:index], closing(tokens, index, "{", "}")
    members, begin, index = [], index + 1, index + 1
    while index < end:
        token, done = tokens[index], False
        if token == "(":
            index = closing(tokens, index, "(", ")")
        elif token == "{":
            index = closing(tokens, index, "{", "}")
            done = index + 1 >= end or tokens[index + 1] not in (";", ",", ".", ")")
        elif token == ";":
            done = True
        index += 1
        if done:
            members.append(to_member(tokens[begin:index]))
            begin = index
    return header, [m for m in members if m.tokens != [";"]]


def to_member(tokens):
    annotations, index = [], 0
    while index < len(tokens):
        if tokens[index] == "@":
            annotations.append(tokens[index + 1])
            index += 2
            if index < len(tokens) and tokens[index] == "(":
                index = closing(tokens, index, "(", ")") + 1
        elif tokens[index] in MODIFIERS:
            index += 1
        else:
            break
    rest = tokens[index:]
    stop = next((i for i, t in enumerate(rest) if t in ("(", "=", "{", ";")), len(rest) - 1)
    return Member(rest[stop - 1] if stop else "<initializer>", annotations, tokens)


def split_tests(source):
    header, members = split_members(tokenize(source))
    tests, other = {}, [header]
    for member in members:
        if TEST_ANNOTATIONS & set(member.annotations):
            tests[member.name] = member
        else:
            other.append(member.tokens)
    return tests, other


def same_tokens(old, new, old_version, new_version):
    """Compares tokens, ignoring version strings that were updated for the new module."""
    return len(old) == len(new) and all(
        a == b or (a[0] == '"' and a.replace(old_version, new_version) == b)
        for a, b in zip(old, new)
    )


def changed_statements(old, new):
    def statements(tokens):
        out, current = [], []
        for token in tokens:
            current.append(token)
            if token in (";", "{", "}"):
                out.append(tuple(current))
                current = []
        return out + ([tuple(current)] if current else [])

    before, after = statements(old), statements(new)
    matcher = difflib.SequenceMatcher(None, before, after, autojunk=False)
    removed, added = [], []
    for tag, i1, i2, j1, j2 in matcher.get_opcodes():
        if tag != "equal":
            removed += before[i1:i2]
            added += after[j1:j2]
    return removed, added


def has_checks(statements):
    return any(CHECKS.match(token) for statement in statements for token in statement)


def is_skipped(member):
    return "Disabled" in member.annotations or any(t.startswith("assume") for t in member.tokens)


def audit_tests(old, new, old_version, new_version):
    findings = collections.defaultdict(list)
    for path in sorted(old.keys() | new.keys()):
        if "/src/main/" in path or not path.endswith(".java"):
            continue

        name = path.rsplit("/", 1)[-1][: -len(".java")]
        if path not in new:
            findings["Removed test files"].append(name)
            continue
        if path not in old:
            findings["New test files"].append(name)
            continue

        old_tests, old_other = split_tests(old[path])
        new_tests, new_other = split_tests(new[path])
        for test in old_tests.keys() | new_tests.keys():
            label = f"{name}.{test}"
            before, after = old_tests.get(test), new_tests.get(test)
            if after is None:
                findings["Removed tests"].append(label)
            elif before is None:
                findings["New tests"].append(label)
            elif not same_tokens(before.tokens, after.tokens, old_version, new_version):
                removed, added = changed_statements(before.tokens, after.tokens)
                if is_skipped(after) and not is_skipped(before):
                    findings["Newly skipped tests"].append(label)
                elif has_checks(removed) or has_checks(added):
                    findings["Tests with changed checks"].append(label)
                else:
                    findings["Tests with changed setup only"].append(label)
        if len(old_other) != len(new_other) or not all(
            same_tokens(a, b, old_version, new_version) for a, b in zip(old_other, new_other)
        ):
            findings["Changed helpers, fields or parameters"].append(name)
    return {key: sorted(values) for key, values in findings.items()}


def audit_main(old, new):
    rows = []
    for path in sorted(old.keys() | new.keys()):
        if "/src/main/" not in path:
            continue
        before, after = old.get(path, "").splitlines(), new.get(path, "").splitlines()
        if before == after:
            continue
        added = removed = 0
        for line in difflib.unified_diff(before, after, n=0, lineterm=""):
            if line.startswith(("+++", "---", "@@")) or line[1:].startswith("import "):
                continue
            added += line.startswith("+")
            removed += line.startswith("-")
        status = "added" if path not in old else "removed" if path not in new else "changed"
        rows.append((added + removed, added, removed, status, path))
    return sorted(rows, key=lambda row: (-row[0], row[4]))


def read_connector_api(jars):
    """Returns the Java connector types in the jars, each with its public method signatures.

    Types written in Scala are left out because they are Spark internals, not connector API.
    """
    api = {}
    for jar in jars:
        with zipfile.ZipFile(jar) as archive:
            names = [
                n[: -len(".class")]
                for n in archive.namelist()
                if n.startswith(CONNECTOR_PACKAGE)
                and n.endswith(".class")
                and not re.search(r"\$(\d|\.|$)|\$\.class", n)
            ]
        names = [n.replace("/", ".") for n in names if not n.endswith("$")]
        if not names:
            continue
        out = subprocess.run(
            ["javap", "-public", "-cp", jar, *names], check=True, capture_output=True, text=True
        ).stdout
        pattern = r'^Compiled from "[^"]*\.java"\n(public [^\n]*\{\n.*?^\})'
        for block in re.findall(pattern, out, re.S | re.M):
            declaration, *lines = block.splitlines()
            type_name = re.search(r"(?:class|interface) ([\w.$]+)", declaration).group(1)
            methods = set()
            for line in lines[:-1]:
                match = re.search(r"([\w$]+)\((.*)\)", line)
                if match and "$" not in match.group(1) and "." not in match.group(1):
                    parameters = re.sub(r"[\w.]+\.", "", match.group(2))
                    methods.add(f"{match.group(1)}({parameters})")
            api[type_name] = (" interface " in declaration, methods)
    return api


def audit_api(old_jars, new_jars, new_sources):
    main = "\n".join(source for path, source in new_sources.items() if "/src/main/" in path)
    words = set(re.findall(r"\w+", main))
    imports = set(re.findall(r"^import (?:static )?([\w.]+)", main, re.M))
    old, new = read_connector_api(old_jars), read_connector_api(new_jars)

    def is_used(type_name):
        outer, _, nested = type_name.partition("$")
        if type_name.replace("$", ".") in imports:
            return True
        reference = f"{outer.rsplit('.', 1)[-1]}.{nested}"
        return outer in imports and (not nested or reference in main)

    types, methods, overloads = [], [], []
    for name in sorted(new):
        display = name.rsplit(".", 1)[-1].replace("$", ".")
        if name not in old:
            types.append((display, is_used(name)))
        elif new[name][0] and is_used(name):
            old_names = {method.split("(")[0] for method in old[name][1]}
            for method in sorted(new[name][1] - old[name][1]):
                method_name = method.split("(")[0]
                if method_name in old_names:
                    overloads.append(f"{display}.{method}")
                else:
                    methods.append((f"{display}.{method}", method_name in words))
    removed = sorted(n.rsplit(".", 1)[-1].replace("$", ".") for n in old.keys() - new.keys())
    return types, methods, overloads, removed


def print_list(title, items):
    print(f"\n### {title} ({len(items)})\n")
    for item in items:
        print(f"- {item}")


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("old", help="Spark version the port started from, for example 4.2")
    parser.add_argument("new", help="Spark version that was added, for example 4.3")
    parser.add_argument("--ref", default="HEAD", help="Git ref to read both modules from")
    parser.add_argument("--old-jars", nargs="+", default=[], metavar="JAR")
    parser.add_argument("--new-jars", nargs="+", default=[], metavar="JAR")
    args = parser.parse_args()
    if bool(args.old_jars) != bool(args.new_jars):
        parser.error("--old-jars and --new-jars must be used together")

    old, new = read_tree(args.ref, args.old), read_tree(args.ref, args.new)
    print(f"# Spark {args.old} to {args.new} port audit ({args.ref})")

    print("\n## Test expectations")
    findings = audit_tests(old, new, args.old, args.new)
    order = (
        "Removed test files",
        "Removed tests",
        "Newly skipped tests",
        "Tests with changed checks",
        "Changed helpers, fields or parameters",
        "Tests with changed setup only",
        "New test files",
        "New tests",
    )
    for title in order:
        print_list(title, findings.get(title, []))

    rows = audit_main(old, new)
    added, removed = sum(r[1] for r in rows), sum(r[2] for r in rows)
    print(f"\n## Main code\n\n{len(rows)} files, +{added} -{removed} lines, imports excluded\n")
    for _, plus, minus, status, path in rows:
        print(f"- {path.rsplit('/', 1)[-1]}: +{plus} -{minus} ({status})")

    if args.new_jars:
        types, methods, overloads, gone = audit_api(args.old_jars, args.new_jars, new)
        print("\n## Spark connector API")
        sections = (
            ("New types, not referenced", types, False),
            ("New types, referenced", types, True),
            ("New methods on interfaces in use, name not found", methods, False),
            ("New methods on interfaces in use, name found", methods, True),
        )
        for title, items, wanted in sections:
            print_list(title, [name for name, used in items if used == wanted])
        print_list("New or changed signatures of existing methods", overloads)
        print_list("Removed types", gone)


if __name__ == "__main__":
    main()
