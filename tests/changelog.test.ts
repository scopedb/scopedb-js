/*
 * Copyright 2024 ScopeDB, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import assert from "node:assert/strict";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, relative, resolve, sep } from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

// Dated blocks up to and including this version predate the structural rules and stay exempt;
// Unreleased and every newer dated block are checked.
const HISTORICAL_CUTOFF: readonly [number, number, number] = [0, 2, 0];
const SECTION_ORDER = ["Breaking Changes", "New Features", "Bug Fixes", "Improvements"] as const;

interface Subsection {
  title: string;
  nonempty: boolean;
}

interface Block {
  title: string;
  body: string;
  subsections: Subsection[];
  breakingBody: string;
  hasDashItem: boolean;
}

function parseVersion(title: string): [number, number, number] | undefined {
  const token = title.split(/\s+/)[0] ?? "";
  const match = /^v(\d+)\.(\d+)\.(\d+)$/.exec(token);
  if (!match) return undefined;
  return [Number(match[1]!), Number(match[2]!), Number(match[3]!)];
}

function newerThanCutoff(title: string): boolean {
  const version = parseVersion(title);
  if (!version) return false;
  if (version[0] !== HISTORICAL_CUTOFF[0]) return version[0] > HISTORICAL_CUTOFF[0];
  if (version[1] !== HISTORICAL_CUTOFF[1]) return version[1] > HISTORICAL_CUTOFF[1];
  return version[2] > HISTORICAL_CUTOFF[2];
}

function fenceRun(trimmed: string): { ch: string; len: number; rest: string } | undefined {
  const ch = trimmed[0];
  if (ch !== "`" && ch !== "~") return undefined;
  let len = 0;
  while (len < trimmed.length && trimmed[len] === ch) len++;
  if (len < 3) return undefined;
  return { ch, len, rest: trimmed.slice(len) };
}

function visibleLines(text: string): string[] {
  const lines: string[] = [];
  let fence: { ch: string; len: number } | undefined;
  for (const line of text.split(/\r?\n/)) {
    const marker = fenceRun(line.trimStart());
    if (!fence) {
      if (marker) {
        fence = { ch: marker.ch, len: marker.len };
      } else {
        lines.push(line);
      }
      continue;
    }
    if (marker && marker.ch === fence.ch && marker.len >= fence.len && marker.rest.trim() === "") {
      fence = undefined;
    }
  }
  return lines;
}

function stripInlineCode(line: string): string {
  let result = "";
  let rest = line;
  for (;;) {
    const start = rest.indexOf("`");
    if (start < 0) return result + rest;
    result += rest.slice(0, start);
    let run = 0;
    while (rest[start + run] === "`") run++;
    const marker = "`".repeat(run);
    const end = rest.indexOf(marker, start + run);
    if (end < 0) return result + rest.slice(start + run);
    rest = rest.slice(end + run);
  }
}

function referenceDefinitions(content: string): Map<string, string> {
  const definitions = new Map<string, string>();
  for (const rawLine of visibleLines(content)) {
    const line = stripInlineCode(rawLine).trimStart();
    if (!line.startsWith("[")) continue;
    const match = /^\[([^\]]+)\]:\s*(\S+)/.exec(line);
    if (match) definitions.set(match[1]!.toLowerCase(), match[2]!);
  }
  return definitions;
}

function inlineDestinations(line: string): string[] {
  const destinations: string[] = [];
  let rest = line;
  for (;;) {
    const start = rest.indexOf("](");
    if (start < 0) return destinations;
    rest = rest.slice(start + 2).trimStart();
    if (rest.startsWith("<")) {
      const end = rest.indexOf(">");
      if (end < 0) return destinations;
      destinations.push(rest.slice(1, end));
      rest = rest.slice(end + 1);
      continue;
    }
    const end = rest.search(/[)\s]/);
    if (end < 0) return destinations;
    destinations.push(rest.slice(0, end));
    rest = rest.slice(end);
  }
}

function referenceDestinations(line: string, definitions: Map<string, string>): string[] {
  const destinations: string[] = [];
  let rest = line;
  for (;;) {
    const start = rest.indexOf("][");
    if (start < 0) return destinations;
    const after = rest.slice(start + 2);
    const end = after.indexOf("]");
    if (end < 0) return destinations;
    let label = after.slice(0, end);
    if (label === "") {
      const open = rest.lastIndexOf("[", start);
      label = open >= 0 ? rest.slice(open + 1, start) : "";
    }
    const dest = definitions.get(label.toLowerCase());
    if (dest !== undefined) destinations.push(dest);
    rest = after.slice(end + 1);
  }
}

function linkDestinations(text: string, definitions: Map<string, string>): string[] {
  const destinations: string[] = [];
  for (const rawLine of visibleLines(text)) {
    const line = stripInlineCode(rawLine);
    destinations.push(...inlineDestinations(line), ...referenceDestinations(line, definitions));
  }
  return destinations;
}

function slug(heading: string): string {
  let result = "";
  for (const ch of heading) {
    if (ch === "`") continue;
    if ((ch >= "a" && ch <= "z") || (ch >= "0" && ch <= "9") || ch === "-" || ch === "_") result += ch;
    else if (ch >= "A" && ch <= "Z") result += ch.toLowerCase();
    else if (ch === " ") result += "-";
  }
  return result;
}

function headingSlugs(content: string): Set<string> {
  const slugs = new Set<string>();
  for (const line of visibleLines(content)) {
    const match = /^(#{1,6})[ \t]+(.*)$/.exec(line);
    if (match) slugs.add(slug(match[2]!.trim()));
  }
  return slugs;
}

function splitBlocks(content: string): Block[] {
  const blocks: Block[] = [];
  for (const line of visibleLines(content)) {
    if (line.startsWith("## ")) {
      blocks.push({ title: line.slice(3).trim(), body: "", subsections: [], breakingBody: "", hasDashItem: false });
      continue;
    }
    const block = blocks[blocks.length - 1];
    if (!block) continue;
    block.body += line + "\n";
    if (line.startsWith("### ")) {
      block.subsections.push({ title: line.slice(4).trim(), nonempty: false });
    } else {
      if (line.startsWith("* ") || line.startsWith("- ")) {
        const sub = block.subsections[block.subsections.length - 1];
        if (sub) sub.nonempty = true;
      }
      if (line.startsWith("- ")) block.hasDashItem = true;
      if (block.subsections[block.subsections.length - 1]?.title === "Breaking Changes") {
        block.breakingBody += line + "\n";
      }
    }
  }
  return blocks;
}

function breakingBodyLinksMigration(body: string, definitions: Map<string, string>): boolean {
  return linkDestinations(body, definitions).some((dest) => {
    if (/^(https?:|mailto:)/.test(dest)) return false;
    const path = dest.split("#")[0] ?? dest;
    const rest = path.startsWith("docs/migration-") ? path.slice("docs/".length) : undefined;
    return rest !== undefined && rest.endsWith(".md") && !rest.includes("/");
  });
}

function checkBlock(block: Block, definitions: Map<string, string>): string[] {
  const violations: string[] = [];
  let lastIndex = -1;
  for (const sub of block.subsections) {
    const index = SECTION_ORDER.indexOf(sub.title as (typeof SECTION_ORDER)[number]);
    if (index < 0) {
      violations.push(`CHANGELOG.md: \`## ${block.title}\` has unknown subsection \`${sub.title}\``);
      continue;
    }
    if (index <= lastIndex) {
      violations.push(
        `CHANGELOG.md: \`## ${block.title}\` subsections out of order at \`${sub.title}\` (expected Breaking Changes, New Features, Bug Fixes, Improvements)`,
      );
    }
    lastIndex = index;
  }
  for (const sub of block.subsections) {
    if (!sub.nonempty) violations.push(`CHANGELOG.md: \`## ${block.title}\` subsection \`${sub.title}\` is empty`);
  }
  if (block.hasDashItem) violations.push(`CHANGELOG.md: \`## ${block.title}\` uses \`-\` list items; use \`*\` bullets`);
  if (
    block.subsections.some((sub) => sub.title === "Breaking Changes") &&
    !breakingBodyLinksMigration(block.breakingBody, definitions)
  ) {
    violations.push(
      `CHANGELOG.md: \`## ${block.title}\` Breaking Changes has no relative link to a migration guide under \`docs/\``,
    );
  }
  return violations;
}

function checkLinks(block: Block, root: string, selfContent: string, definitions: Map<string, string>): string[] {
  const violations: string[] = [];
  for (const dest of linkDestinations(block.body, definitions)) {
    if (dest === "" || /^(https?:|mailto:)/.test(dest)) continue;
    const hashIndex = dest.indexOf("#");
    const path = hashIndex >= 0 ? dest.slice(0, hashIndex) : dest;
    const anchor = hashIndex >= 0 ? dest.slice(hashIndex + 1) : "";
    if (path === "") {
      if (anchor && !headingSlugs(selfContent).has(anchor)) {
        violations.push(`CHANGELOG.md: link \`#${anchor}\` has no matching heading`);
      }
      continue;
    }
    const target = resolve(root, path);
    const rel = relative(resolve(root), target);
    if (rel.startsWith(".." + sep) || rel === ".." || rel.startsWith("/")) {
      violations.push(`CHANGELOG.md: broken relative link \`${dest}\``);
      continue;
    }
    if (!existsSync(target) || !statSync(target).isFile()) {
      violations.push(`CHANGELOG.md: broken relative link \`${dest}\``);
      continue;
    }
    if (anchor && path.endsWith(".md")) {
      let targetContent: string;
      try {
        targetContent = readFileSync(target, "utf8");
      } catch (err) {
        violations.push(`CHANGELOG.md: link \`${dest}\` target \`${path}\` cannot be read: ${String(err)}`);
        continue;
      }
      if (!headingSlugs(targetContent).has(anchor)) {
        violations.push(`CHANGELOG.md: link \`${dest}\` has no matching heading in \`${path}\``);
      }
    }
  }
  return violations;
}

function checkChangelog(content: string, root: string): string[] {
  const violations: string[] = [];
  const blocks = splitBlocks(content);
  if (blocks[0]?.title !== "Unreleased") {
    violations.push(
      `CHANGELOG.md: first \`##\` heading must be \`## Unreleased\`, found ${blocks[0] ? JSON.stringify(blocks[0].title) : "none"}`,
    );
  }
  if (blocks.filter((block) => block.title === "Unreleased").length !== 1) {
    violations.push("CHANGELOG.md: `## Unreleased` must appear exactly once");
  }
  const definitions = referenceDefinitions(content);
  for (const block of blocks) {
    if (block.title === "Unreleased" || newerThanCutoff(block.title)) {
      violations.push(...checkBlock(block, definitions));
    }
  }
  for (const block of blocks) {
    violations.push(...checkLinks(block, root, content, definitions));
  }
  return violations;
}

function fixture(changelog: string, migrations: Record<string, string> = {}): { root: string; cleanup: () => void } {
  const root = mkdtempSync(join(tmpdir(), "scopedb-changelog-lint-"));
  writeFileSync(join(root, "CHANGELOG.md"), changelog);
  mkdirSync(join(root, "docs"), { recursive: true });
  for (const [name, body] of Object.entries(migrations)) {
    writeFileSync(join(root, "docs", name), body || "# Upgrade heading\n");
  }
  return { root, cleanup: () => rmSync(root, { recursive: true, force: true }) };
}

describe("CHANGELOG structure and migration links", () => {
  it("passes on the repository tree", () => {
    const root = fileURLToPath(new URL("../../", import.meta.url));
    const content = readFileSync(join(root, "CHANGELOG.md"), "utf8");
    assert.deepEqual(checkChangelog(content, root), []);
  });

  it("passes on a valid minimal tree", () => {
    const changelog = [
      "## Unreleased", "", "### Breaking Changes", "",
      "* Change the thing. See [Upgrade](docs/migration-0.7.md#upgrade-heading).", "",
      "### Bug Fixes", "", "* Fix the other thing.", "",
      "## v0.2.0 (2026-01-01)", "", "### Breaking Changes", "",
      "* Historical change predates the rule.", "",
    ].join("\n");
    const { root, cleanup } = fixture(changelog, { "migration-0.7.md": "" });
    try {
      assert.deepEqual(checkChangelog(changelog, root), []);
    } finally {
      cleanup();
    }
  });

  it("reports Unreleased order and dash bullets", () => {
    const changelog = [
      "## Unreleased", "", "### Improvements", "", "- Dash bullet.", "",
      "### Bug Fixes", "", "* Fix.", "",
    ].join("\n");
    const { root, cleanup } = fixture(changelog);
    try {
      const joined = checkChangelog(changelog, root).join("\n");
      assert.match(joined, /out of order/);
      assert.match(joined, /uses `-` list items/);
    } finally {
      cleanup();
    }
  });

  it("reports empty sections in newer dated blocks", () => {
    const changelog = [
      "## Unreleased", "", "## v0.7.0 (2026-02-01)", "", "### Bug Fixes", "",
    ].join("\n");
    const { root, cleanup } = fixture(changelog);
    try {
      const violations = checkChangelog(changelog, root);
      assert.ok(
        violations.some((v) => v.includes("`## v0.7.0 (2026-02-01)` subsection `Bug Fixes` is empty")),
        violations.join("\n"),
      );
    } finally {
      cleanup();
    }
  });

  it("reports traversal links, unclosed backtick remainders, and unclosed destinations", () => {
    const traversal = [
      "## Unreleased", "", "### Bug Fixes", "",
      "* See [outside](docs/../../CHANGELOG.md).", "",
    ].join("\n");
    const first = fixture(traversal);
    try {
      assert.match(checkChangelog(traversal, first.root).join("\n"), /broken relative link/);
    } finally {
      first.cleanup();
    }

    const unclosedCode = [
      "## Unreleased", "", "### Bug Fixes", "",
      "* Sample `unclosed code and [missing](docs/migration-9.9.md).", "",
    ].join("\n");
    const second = fixture(unclosedCode);
    try {
      assert.match(checkChangelog(unclosedCode, second.root).join("\n"), /broken relative link/);
    } finally {
      second.cleanup();
    }

    const unclosedDest = [
      "## Unreleased", "", "### Breaking Changes", "",
      "* Change the thing. See [guide](docs/migration-0.7.md.", "",
    ].join("\n");
    const third = fixture(unclosedDest, { "migration-0.7.md": "" });
    try {
      assert.match(
        checkChangelog(unclosedDest, third.root).join("\n"),
        /no relative link to a migration guide/,
      );
    } finally {
      third.cleanup();
    }
  });

  it("reports broken links and bad anchors while ignoring code spans and fences", () => {
    const migration = "# Upgrade heading\n\n```ts\n# not a heading\n```ts\n# still fenced\n```\n";
    const changelog = [
      "## Unreleased", "", "### Bug Fixes", "",
      "* Sample `arr[0](x)` is not a link. See [missing](docs/migration-9.9.md), [fenced](docs/migration-0.7.md#still-fenced), and [bad](docs/migration-0.7.md#no-such-heading).", "",
    ].join("\n");
    const { root, cleanup } = fixture(changelog, { "migration-0.7.md": migration });
    try {
      const violations = checkChangelog(changelog, root);
      assert.ok(violations.some((v) => v.includes("broken relative link")));
      assert.equal(violations.filter((v) => v.includes("no matching heading")).length, 2);
    } finally {
      cleanup();
    }
  });

  it("requires the migration link inside Breaking Changes itself", () => {
    const otherSection = [
      "## Unreleased", "", "### Breaking Changes", "", "* Change the thing.", "",
      "### New Features", "", "* See [Upgrade](docs/migration-0.7.md).", "",
    ].join("\n");
    const first = fixture(otherSection, { "migration-0.7.md": "" });
    try {
      assert.match(checkChangelog(otherSection, first.root).join("\n"), /no relative link to a migration guide/);
    } finally {
      first.cleanup();
    }

    const external = [
      "## Unreleased", "", "### Breaking Changes", "",
      "* Change the thing. See [guide](https://example.com/docs/migration-0.7.md).", "",
    ].join("\n");
    const second = fixture(external);
    try {
      assert.match(checkChangelog(external, second.root).join("\n"), /no relative link to a migration guide/);
    } finally {
      second.cleanup();
    }
  });

  it("resolves reference definitions collected from the end of the file", () => {
    const valid = [
      "## Unreleased", "", "### Breaking Changes", "",
      "* Change the thing. See [Upgrade guide][migration-0.7].", "",
      "## v0.6.0 (2026-01-01)", "", "### Bug Fixes", "", "* Fix.", "",
      "[migration-0.7]: docs/migration-0.7.md#upgrade-heading", "",
    ].join("\n");
    const first = fixture(valid, { "migration-0.7.md": "" });
    try {
      assert.deepEqual(checkChangelog(valid, first.root), []);
    } finally {
      first.cleanup();
    }

    const broken = [
      "## Unreleased", "", "### Bug Fixes", "",
      "* See [missing guide][migration-9.9].", "",
      "## v0.6.0 (2026-01-01)", "", "### Bug Fixes", "", "* Fix.", "",
      "[migration-9.9]: docs/migration-9.9.md", "",
    ].join("\n");
    const second = fixture(broken);
    try {
      assert.match(checkChangelog(broken, second.root).join("\n"), /broken relative link/);
    } finally {
      second.cleanup();
    }
  });

  it("reports a misplaced Unreleased section wherever Unreleased sits", () => {
    const changelog = [
      "## v0.7.0 (2026-01-01)", "", "### Bug Fixes", "", "* Fix.", "",
      "## Unreleased", "", "### Improvements", "", "* Something.", "", "### Bug Fixes", "", "* Something else.", "",
    ].join("\n");
    const { root, cleanup } = fixture(changelog);
    try {
      const joined = checkChangelog(changelog, root).join("\n");
      assert.match(joined, /first `##` heading must be `## Unreleased`/);
      assert.match(joined, /out of order/);
    } finally {
      cleanup();
    }
  });
});
