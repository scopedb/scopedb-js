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

import { readFileSync } from "node:fs";

const packageJson = JSON.parse(
  readFileSync(new URL("../package.json", import.meta.url), "utf8"),
);
const source = readFileSync(new URL("../src/version.ts", import.meta.url), "utf8");
const declared = /CLIENT_VERSION = "([^"]+)"/.exec(source)?.[1];

if (declared !== packageJson.version) {
  console.error(
    `src/version.ts declares ${declared ?? "no version"} but package.json declares ${packageJson.version}`,
  );
  process.exit(1);
}
