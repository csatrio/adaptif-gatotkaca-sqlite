#!/usr/bin/env python3
"""Who imports whom in `src/`: finds import cycles, helpers that are not in `src/helpers/`, and shared types that are not
in `src/contracts/`; and code in a `lib.rs` or `mod.rs`.

    scripts/check_modules.py            check; exit 1 and say what is wrong
    scripts/check_modules.py --graph    print what each file imports, and check
    scripts/check_modules.py --src DIR  another crate's source folder

Five rules (src/AGENTS.md, "Code rules"):

1. No cycle: following imports from a file never leads back to it. A name counts as imported from the file that defines
   it, however many re-exports lie in between.
2. `helpers/` is at the bottom: it imports only itself, `contracts/helpers/`, which holds its types, and
   `contracts/constants.rs`, which imports nothing. `contracts/` does not import it, except `contracts/errors/`, which
   holds its own implementation.
3. Every helper is in `helpers/`: a free function elsewhere that uses no type and no state of the crate, only helpers,
   constants and other such functions, is one.
4. Every type that crosses a boundary is in `contracts/`: one that is `pub`, and one of the crate's own that more than one
   part uses. A part is a folder of `src/`, or a file at its root. `KEPT` lists the exceptions.
5. A `lib.rs`, `main.rs` or `mod.rs` holds no code: only `mod name;`, `use` and attributes. This one is for `tests/` too.

`contracts/` declares traits over the crate's types and every type implements them, so the two name each other by nature.
What `contracts/` imports is therefore left out of rule 1. Tests (`#[cfg(test)]`) are left out of the first four. A call of a
method names no file, so it is not seen: only names and paths are. A path that cannot be resolved is an error, so that the
check cannot pass by not understanding the code.
"""

import argparse
import itertools
import re
import sys
from collections import deque
from pathlib import Path

BOTTOM = "helpers"
INTERFACE = "contracts"
# What helpers may import of the contracts: their own types, and the constant strings.
BELOW = {(INTERFACE, BOTTOM), (INTERFACE, "constants")}
# The folder of the contracts that implements what it declares, and so may import helpers.
IMPLEMENTED = (INTERFACE, "errors")
# Types of the crate's own that parts share and that stay beside their code: `unsafe` code there relies on their fields,
# which only stay private in the file that defines them (src/contracts/AGENTS.md).
KEPT = {"GkSetupList", "GkSlotRegistry", "GkStackSlot", "GkThreadSlot", "RandomState"}
# The files that only declare modules and re-export.
ROOTS = ("lib.rs", "main.rs", "mod.rs")
# Where a name leads that another crate defines.
OUTSIDE = (None, None)

IDENT = r"[A-Za-z_]\w*"
PATH = re.compile(rf"(?<![\w:.$'])(?:\$?{IDENT})(?:\s*::\s*{IDENT})+(?!\w)")
WORD = re.compile(rf"(?<![\w:.$'])({IDENT})\b(?!\s*::)")
ITEM = re.compile(
    rf"(?<!['\w])(?:fn|struct|enum|union|trait|type|const(?!\s+(?:unsafe\s+)?fn\b)|static|mod|macro_rules!)\s+(?:mut\s+)?({IDENT})"
)
SQL_WORDS = re.compile(rf"\bsql_words!\(\s*(?:pub(?:\([a-z]+\))?\s+)?({IDENT})\s*=")
MACRO = re.compile(rf"^macro_rules!\s+({IDENT})", re.MULTILINE)
CALL = re.compile(rf"^({IDENT})!\s*[({{\[]", re.MULTILINE)
USE = re.compile(r"(?<![\w$])use\s+([^;]+);")
TYPE = re.compile(rf"^[ \t]*(?:(pub)(\([a-z ]+\))?\s+)?(?:struct|enum|union|type)\s+({IDENT})", re.MULTILINE)
ATTRIBUTE = re.compile(r"#!?\[(?:[^\[\]]|\[[^\[\]]*\])*\]")
DECLARATION = re.compile(rf"(?<!\w)(?:pub(?:\s*\([^)]*\))?\s+)?(?:mod\s+{IDENT}|use\s[^;]+);")
TOP_ITEM = re.compile(
    rf"^(?:pub(?:\([a-z ]+\))?\s+)?(?:(?:const|async|unsafe)\s+(?=fn|unsafe))*(fn|const)\s+({IDENT})", re.MULTILINE
)


def blank(text):
    """The same length and the same lines, with nothing in them."""
    return re.sub(r"[^\n]", " ", text)


def strip_text(code):
    """`code` with its comments, strings and characters blanked."""
    token = re.compile(
        r"//[^\n]*|/\*.*?\*/|b?r(#*)\".*?\"\1|b?\"(?:\\.|[^\"\\])*\"|b?'(?:\\[^\n]{1,10}?|[^'\\\n])'",
        re.DOTALL,
    )
    return token.sub(lambda m: blank(m.group(0)), code)


def block_end(code, start):
    """Just past the `}` or `;` that ends the item starting at `start`."""
    depth = 0
    for at in range(start, len(code)):
        char = code[at]
        if char in "{([":
            depth += 1
        elif char in "})]":
            depth -= 1
            if depth == 0 and char == "}":
                return at + 1
        elif char == ";" and depth == 0:
            return at + 1
    return len(code)


def strip_tests(code):
    for match in reversed(list(re.finditer(r"#\[cfg\(test\)\]", code))):
        end = block_end(code, match.end())
        code = code[: match.start()] + blank(code[match.start() : end]) + code[end:]
    return code


def use_tree(text, prefix=()):
    """The (path, local name) pairs of a `use`; the name of a glob is `*`."""
    text = text.strip()
    if "{" in text and text.endswith("}"):
        head, body = text.split("{", 1)
        prefix += tuple(p.strip() for p in head.split("::") if p.strip())
        depth, part = 0, ""
        for char in body[:-1] + ",":
            if char == "," and depth == 0:
                if part.strip():
                    yield from use_tree(part, prefix)
                part = ""
                continue
            depth += (char == "{") - (char == "}")
            part += char
        return
    text, _, alias = text.partition(" as ")
    path = prefix + tuple(p.strip() for p in text.split("::") if p.strip())
    name = alias.strip() or path[-1]
    if path[-1] == "self":
        path = path[:-1]
        name = alias.strip() or path[-1]
    yield path, name


def items_at(code, wanted):
    """The names of the items of `code` that are inside `wanted` pairs of braces."""
    depth, names = 0, set()
    for match in re.finditer(r"[{}]|" + ITEM.pattern, code):
        if match.group(0) in "{}":
            depth += 1 if match.group(0) == "{" else -1
        elif depth == wanted:
            names.add(match.group(1))
    return names


class Module:
    def __init__(self, src, file):
        self.file = file
        self.rel = file.relative_to(src).as_posix()
        parts = list(file.relative_to(src).with_suffix("").parts)
        self.declares = parts[-1] in ("lib", "main", "mod")
        self.path = tuple(parts[:-1] if self.declares else parts)
        self.code = strip_tests(strip_text(file.read_text(encoding="utf-8")))
        self.aliases, self.globs, self.imports = {}, [], []
        for match in USE.finditer(self.code):
            line = self.line(match.start())
            for path, name in use_tree(match.group(1)):
                self.imports.append((path, line))
                if name == "*":
                    self.globs.append(path[:-1])
                else:
                    self.aliases[name] = path
        self.body = USE.sub(lambda m: blank(m.group(0)), self.code)
        self.items = {m.group(1) for m in SQL_WORDS.finditer(self.body)}
        for match in re.finditer(r"^thread_local!\s*\{", self.body, re.MULTILINE):
            text = self.body[match.start() : block_end(self.body, match.start())]
            self.items.update(re.findall(rf"(?<!')\bstatic\s+({IDENT})", text))
        self.items.update(items_at(self.body, 0))
        # What each macro of this file defines where it is called: the items of its arms.
        self.macros = {
            m.group(1): items_at(self.body[m.start() : block_end(self.body, m.start())], 2)
            for m in MACRO.finditer(self.body)
        }

    def line(self, at):
        return self.code.count("\n", 0, at) + 1


class Crate:
    def __init__(self, src):
        self.modules = {}
        for file in sorted(src.rglob("*.rs")):
            module = Module(src, file)
            self.modules[module.path] = module
        macros = {name: items for module in self.modules.values() for name, items in module.macros.items()}
        for module in self.modules.values():
            for match in CALL.finditer(module.body):
                module.items |= macros.get(match.group(1), set())
        self.unresolved = []

    def lookup(self, module, name, seen=frozenset()):
        """Where `name` in the scope of `module` is defined: (module path, name or None for the module itself),
        `OUTSIDE`, or `None` when the scope has no such name."""
        if (module.path, name) in seen:
            return None
        seen = seen | {(module.path, name)}
        if module.path + (name,) in self.modules:
            return module.path + (name,), None
        if name in module.items:
            return module.path, name
        if name in module.aliases:
            return self.resolve(module, module.aliases[name], seen)
        for glob in module.globs:
            found = self.resolve(module, glob, seen)
            if found and found[1] is None:
                inner = found[0] is not None and self.lookup(self.modules[found[0]], name, seen)
                if inner:
                    return inner
        return None

    def resolve(self, module, path, seen=frozenset()):
        """Where `path`, written in `module`, leads: as `lookup`."""
        path = list(path)
        first = path.pop(0)
        if first in ("crate", "$crate"):
            at = ((), None)
        elif first == "self":
            at = (module.path, None)
        elif first == "super":
            at = (module.path[:-1], None)
            while path and path[0] == "super":
                path.pop(0)
                at = (at[0][:-1], None)
        else:
            at = self.lookup(module, first, seen) or OUTSIDE
        for name in path:
            # Past an item (an enum's variant, an associated function), outside the crate, or a glob: this far.
            if at is None or at == OUTSIDE or at[1] is not None or name == "*":
                break
            at = self.lookup(self.modules[at[0]], name, seen)
        return at

    def uses(self, module, text, offset=0):
        """Every (module path, name, line) of the crate that `text`, a part of `module`, names."""
        for match in PATH.finditer(text):
            path = tuple(re.split(r"\s*::\s*", match.group(0)))
            found = self.resolve(module, path)
            line = module.line(offset + match.start())
            if found and found != OUTSIDE:
                yield (*found, line)
            elif found is None:
                self.unresolved.append((module.rel, line, "::".join(path)))
        for match in WORD.finditer(text):
            found = self.lookup(module, match.group(1))
            # A module is only named at the start of a path: a bare word like one is a variable.
            if found and found[1] is not None:
                yield (*found, module.line(offset + match.start()))

    def edges(self, counts=lambda source, target, name: True):
        """file -> imported file -> (line, name) of the first use that `counts`."""
        graph = {}
        for module in self.modules.values():
            targets = graph[module] = {}
            found = list(self.uses(module, module.body))
            # The compiler refuses an unused import, except in the files that import to re-export.
            for path, line in [] if module.declares else module.imports:
                target = self.resolve(module, path)
                if target and target != OUTSIDE:
                    found.append((*target, line))
                elif target is None:
                    self.unresolved.append((module.rel, line, "::".join(path)))
            for path, name, line in sorted(found, key=lambda use: use[2]):
                target = self.modules[path]
                # A folder's own file holds only declarations: naming it is naming no code.
                if target is module or (name is None and target.declares and target.path != (INTERFACE,)):
                    continue
                if counts(module, target, name):
                    targets.setdefault(target, (line, name or path[-1]))
        return graph


def components(graph):
    """The groups of files that all reach each other (Tarjan)."""
    index, low, stack, groups = {}, {}, [], []

    def visit(node):
        index[node] = low[node] = len(index)
        stack.append(node)
        for target in graph[node]:
            if target not in index:
                visit(target)
                low[node] = min(low[node], low[target])
            elif target in stack:
                low[node] = min(low[node], index[target])
        if low[node] == index[node]:
            group = stack[stack.index(node) :]
            del stack[-len(group) :]
            if len(group) > 1:
                groups.append(group)

    for node in graph:
        if node not in index:
            visit(node)
    return groups


def shortest_cycle(graph, group):
    best = None
    for start in group:
        before, queue = {start: None}, deque([start])
        while queue:
            node = queue.popleft()
            if start in graph[node]:
                path = [start]
                while node is not None:
                    path.append(node)
                    node = before[node]
                path.reverse()
                if best is None or len(path) < len(best):
                    best = path
                break
            for target in graph[node]:
                if target in group and target not in before:
                    before[target] = node
                    queue.append(target)
    return best


def in_folder(module, folder):
    return module.path[:1] == (folder,)


def stray_helpers(crate):
    """Free functions outside `helpers/` that use only helpers, other crates, plain constants, and each other."""
    for module in crate.modules.values():
        if in_folder(module, BOTTOM):
            continue
        # What each function and constant of the file uses of the crate.
        needs, functions = {}, {}
        for match in TOP_ITEM.finditer(module.body):
            kind, name = match.groups()
            text = module.body[match.end() : block_end(module.body, match.end())]
            needs[name] = {
                (path, used)
                for path, used, _ in crate.uses(module, text, match.end())
                if path[:1] != (BOTTOM,) and path[:2] not in BELOW and (path, used) != (module.path, name)
            }
            if kind == "fn":
                functions[name] = module.line(match.start())
        free = set()
        while found := {n for n, used in needs.items() if n not in free and used <= {(module.path, f) for f in free}}:
            free |= found
        for name, line in functions.items():
            if name in free:
                yield module, line, name


def stray_code(file):
    """The line of the first thing in a `lib.rs`, `main.rs` or `mod.rs` that is not `mod name;`, `use` or an attribute;
    `None` when there is none."""
    code = strip_text(file.read_text(encoding="utf-8"))
    code = ATTRIBUTE.sub(lambda m: blank(m.group(0)), code)
    code = DECLARATION.sub(lambda m: blank(m.group(0)), code)
    found = re.search(r"\S", code)
    return found and code.count("\n", 0, found.start()) + 1


def part(module):
    """The folder of `src/` a file is in, or the file itself when it is at the root."""
    return module.path[:1]


def stray_types(crate, kept):
    """Types outside `contracts/` that cross a boundary: (module, line, name, why). Then the names of `kept` with no
    reason to be there."""
    users = {}
    for module in crate.modules.values():
        found = list(crate.uses(module, module.body))
        found += [(*to, 0) for path, _ in module.imports if (to := crate.resolve(module, path)) and to != OUTSIDE]
        for path, name, _ in found:
            if name and not in_folder(module, INTERFACE):
                users.setdefault((path, name), set()).add(part(module))
    shared = set()
    for module in crate.modules.values():
        if in_folder(module, INTERFACE):
            continue
        for match in TYPE.finditer(module.body):
            public, limited, name = match.groups()
            # Not a type of the file: an associated type, or one inside a function.
            if name not in module.items:
                continue
            line = module.line(match.start(3))
            others = users.get((module.path, name), set()) - {part(module)}
            if public and not limited:
                yield module, line, name, "is public"
            elif others and name in kept:
                shared.add(name)
            elif others:
                yield module, line, name, f"is used by {', '.join(sorted('/'.join(o) or 'lib' for o in others))} too"
    for name in sorted(kept - shared):
        yield None, 0, name, ""


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--src", type=Path, default=Path(__file__).resolve().parent.parent / "src")
    parser.add_argument("--graph", action="store_true", help="print what each file imports")
    options = parser.parse_args()
    crate = Crate(options.src.resolve())
    if () not in crate.modules:
        sys.exit(f"no lib.rs in {options.src}")
    graph = crate.edges()

    def ruled(source, target, name):
        """Leaves out what rule 2 allows: the helpers' own types and the constants."""
        if in_folder(source, BOTTOM):
            return target.path[:2] not in BELOW
        return True

    below = crate.edges(ruled)
    problems = []

    if options.graph:
        for module, targets in graph.items():
            print(f"{module.rel}: {', '.join(sorted(t.rel for t in targets)) or '-'}")
    for file, line, path in crate.unresolved:
        problems.append(f"src/{file}:{line}: cannot tell where `{path}` leads: teach this script")

    def step(source, target, graph=graph):
        line, name = graph[source][target]
        return f"  src/{source.rel}:{line} imports `{name}` of src/{target.rel}"

    for module, targets in below.items():
        for target in targets:
            if in_folder(module, BOTTOM) and not in_folder(target, BOTTOM):
                problems.append(f"{BOTTOM}/ imports the rest of the crate:\n{step(module, target, below)}")
            if in_folder(module, INTERFACE) and module.path[:2] != IMPLEMENTED and in_folder(target, BOTTOM):
                problems.append(f"{INTERFACE}/ imports {BOTTOM}/, which implements it:\n{step(module, target, below)}")

    checked = {m: {} if in_folder(m, INTERFACE) else t for m, t in graph.items()}
    for group in components(checked):
        path = shortest_cycle(checked, group)
        steps = "\n".join(step(a, b) for a, b in itertools.pairwise(path))
        names = ", ".join(sorted(m.rel for m in group))
        problems.append(f"import cycle ({len(group)} files reach each other: {names}); the shortest:\n{steps}")

    for module, line, name in stray_helpers(crate):
        problems.append(f"src/{module.rel}:{line}: `{name}` is a helper: move it to {BOTTOM}/")

    kept = KEPT if options.src == parser.get_default("src") else set()
    for module, line, name, why in stray_types(crate, kept):
        if module is None:
            problems.append(f"`{name}` is in KEPT of this script, and no other part uses it: take it off the list")
        else:
            problems.append(f"src/{module.rel}:{line}: `{name}` {why}: move it to {INTERFACE}/")

    folders = [options.src]
    if options.src == parser.get_default("src"):
        folders.append(options.src.parent / "tests")
    for folder in folders:
        for file in sorted(f for f in folder.rglob("*.rs") if f.name in ROOTS):
            if line := stray_code(file):
                name = file.relative_to(folder).as_posix()
                problems.append(
                    f"{folder.name}/{name}:{line}: code in a {file.name}, which only declares modules and re-exports: "
                    f"move it to the file of its subject, or to {BOTTOM}/"
                )

    for problem in problems:
        print(problem, file=sys.stderr)
    if problems:
        sys.exit(f"check_modules: {len(problems)} problem(s)")
    print(
        f"check_modules: {len(graph)} files, no cycle, every helper in {BOTTOM}/, every shared type in {INTERFACE}/, "
        "no code in lib.rs and mod.rs"
    )


if __name__ == "__main__":
    main()
