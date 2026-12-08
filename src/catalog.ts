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

import type { RequestOptions } from "./client.js";
import type { DataType } from "./protocol.js";
import { isDataType } from "./protocol.js";

export interface CatalogOptions extends RequestOptions {
  /** Total deadline for a catalog mutation, including its response body. */
  timeoutMs?: number | null;
  dryRun?: boolean;
  allowDestructive?: boolean;
  /** Require this opaque tenant catalog version; preserve its quotes. A stale version fails with HTTP 412. */
  expectedVersion?: string;
}

export interface CatalogDocument {
  [extension: string]: unknown;
  databases?: CatalogDatabase[];
}
export interface CatalogDatabase {
  [extension: string]: unknown;
  name: string;
  comment?: string | null;
  schemas?: CatalogSchema[];
}
export interface CatalogSchema {
  [extension: string]: unknown;
  name: string;
  comment?: string | null;
  tables?: CatalogTable[];
  views?: CatalogView[];
}
export interface CatalogSearchAnalyzer {
  patterns: string[];
}
export interface CatalogColumnIndex {
  [extension: string]: unknown;
  type: "search";
  analyzer?: CatalogSearchAnalyzer;
}
export interface CatalogColumn {
  [extension: string]: unknown;
  name: string;
  data_type: DataType;
  expression?: string | null;
  comment?: string | null;
  indexes?: CatalogColumnIndex[];
}
export interface CatalogTable {
  [extension: string]: unknown;
  name: string;
  comment?: string | null;
  columns?: CatalogColumn[];
  partition_by?: string[];
  cluster_by?: string[];
  distinct?: { on?: string[]; by?: string[] };
  retention_days?: number | null;
  storage?: Record<string, unknown>;
}
export interface TableStats {
  num_rows: number;
  compressed_bytes: number;
  uncompressed_bytes: number;
}
export interface CatalogView {
  [extension: string]: unknown;
  name: string;
  statement: string;
  comment?: string | null;
}
export interface CatalogSnapshot<T> {
  definition: T;
  /** Opaque tenant catalog version, including quotes. */
  version: string;
}
export interface CatalogResult<T> {
  before: T | null;
  after: T | null;
  destructive: boolean;
  /** Opaque tenant catalog version, including quotes; dry runs return the base version. */
  version: string;
}

type Transport = (
  method: string,
  path: string[],
  definition: unknown,
  options: CatalogOptions,
) => Promise<{ body: Record<string, unknown>; version: string }>;

/** A complete declarative resource. Writes are single attempts and never automatically retried. */
export class CatalogResource<T> {
  private constructor(
    private readonly transport: Transport,
    private readonly path: string[],
  ) {}

  /** @internal */
  static create<T>(transport: Transport, path: string[]): CatalogResource<T> {
    return new CatalogResource(transport, path);
  }

  async get(options: RequestOptions = {}): Promise<CatalogSnapshot<T>> {
    const result = await this.transport("GET", this.path, undefined, options);
    return { definition: result.body as T, version: result.version };
  }

  /** Replaces the entire resource. Omitted fields and children are cleared; use dryRun to preview. */
  async apply(
    definition: T,
    options: CatalogOptions = {},
  ): Promise<CatalogResult<T>> {
    const result = await this.transport("PUT", this.path, definition, options);
    return { ...result.body, version: result.version } as unknown as CatalogResult<T>;
  }

  /** Removes a resource; potentially destructive changes require allowDestructive. */
  async delete(options: CatalogOptions = {}): Promise<CatalogResult<T>> {
    const result = await this.transport(
      "DELETE",
      this.path,
      undefined,
      options,
    );
    return { ...result.body, version: result.version } as unknown as CatalogResult<T>;
  }
}

/** Selects resources by unescaped names; reads return complete definitions without pagination. */
export class Catalog {
  private readonly root: CatalogResource<CatalogDocument>;
  private constructor(private readonly transport: Transport) {
    this.root = CatalogResource.create(transport, []);
  }

  /** @internal */
  static create(transport: Transport): Catalog {
    return new Catalog(transport);
  }
  get(options: RequestOptions = {}): Promise<CatalogSnapshot<CatalogDocument>> {
    return this.root.get(options);
  }
  apply(
    definition: CatalogDocument,
    options: CatalogOptions = {},
  ): Promise<CatalogResult<CatalogDocument>> {
    return this.root.apply(definition, options);
  }
  database(database: string): CatalogResource<CatalogDatabase> {
    return CatalogResource.create(this.transport, ["databases", database]);
  }
  schema(database: string, schema: string): CatalogResource<CatalogSchema> {
    return CatalogResource.create(this.transport, [
      "databases",
      database,
      "schemas",
      schema,
    ]);
  }
  table(
    database: string,
    schema: string,
    table: string,
  ): CatalogResource<CatalogTable> {
    return CatalogResource.create(this.transport, [
      "databases",
      database,
      "schemas",
      schema,
      "tables",
      table,
    ]);
  }
  view(
    database: string,
    schema: string,
    view: string,
  ): CatalogResource<CatalogView> {
    return CatalogResource.create(this.transport, [
      "databases",
      database,
      "schemas",
      schema,
      "views",
      view,
    ]);
  }
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null) return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype === null || prototype === Object.prototype;
}

/** @internal */
export function decodeTableStats(value: unknown, response: Response): TableStats {
  if (response.status !== 200 || !isPlainObject(value)) {
    throw new Error("invalid table stats response");
  }
  const count = (field: keyof TableStats): number => {
    if (!Object.hasOwn(value, field)) throw new Error(`missing table stats.${field}`);
    const counter = value[field];
    if (counter === null) return 0;
    if (typeof counter !== "number" || !Number.isSafeInteger(counter) || counter < 0) {
      throw new Error(`invalid table stats.${field}`);
    }
    return counter;
  };
  return {
    num_rows: count("num_rows"),
    compressed_bytes: count("compressed_bytes"),
    uncompressed_bytes: count("uncompressed_bytes"),
  };
}

function isDefaultAnalyzer(value: unknown): boolean {
  return value === null || value === "log" ||
    (isPlainObject(value) && Object.keys(value).length === 0);
}

/** @internal */
export function normalizeCatalogDefinition(definition: unknown, path: string[]): unknown {
  const hierarchy = ["databases", "schemas", "tables", "columns", "indexes"];
  const kind = path.at(-2);
  if (kind === "views") return definition;

  function normalize(value: unknown, depth: number): unknown {
    if (!isPlainObject(value)) return value;
    const child = hierarchy[depth];
    if (child === undefined) {
      if (!isDefaultAnalyzer(value["analyzer"])) return value;
      const index = { ...value };
      delete index["analyzer"];
      return index;
    }
    const children = value[child];
    return Array.isArray(children)
      ? { ...value, [child]: children.map((item) => normalize(item, depth + 1)) }
      : value;
  }
  return normalize(definition, kind === undefined ? 0 : hierarchy.indexOf(kind) + 1);
}

// Validate modeled fields without rebuilding objects: extensions survive a
// read/modify/write cycle at every level, including future index/storage fields.
/** @internal */
export function validateCatalogResponse(
  value: unknown,
  path: string[],
  method: string,
): void {
  const kind = path.length === 0 ? "catalog" : path[path.length - 2]!;
  const name = path.at(-1);
  if (method === "GET") {
    definition(value, kind, name);
    return;
  }
  const result = record(value, "catalog mutation");
  if (typeof result["destructive"] !== "boolean") {
    throw new Error("invalid catalog destructive flag");
  }
  for (const field of ["before", "after"]) {
    if (result[field] !== null) definition(result[field], kind, name);
  }
  if (method === "DELETE" && result["after"] !== null) {
    throw new Error("catalog deletion returned an existing resource");
  }
}

function record(value: unknown, label: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error(`invalid ${label}`);
  }
  return value as Record<string, unknown>;
}

function definition(value: unknown, kind: string, name?: string): void {
  const object = record(value, kind);
  if (
    kind !== "catalog" &&
    (typeof object["name"] !== "string" ||
      (name !== undefined && object["name"] !== name))
  ) {
    throw new Error(`invalid ${kind} name`);
  }
  const optional = (field: string, check: (value: unknown) => boolean) => {
    if (object[field] !== undefined && !check(object[field])) {
      throw new Error(`invalid ${kind}.${field}`);
    }
  };
  const children = (field: string) =>
    optional(field, (value) => {
      if (!Array.isArray(value)) return false;
      for (const child of value) definition(child, field);
      return true;
    });
  const string = (value: unknown) => typeof value === "string";
  const strings = (value: unknown) =>
    Array.isArray(value) && value.every(string);
  optional("comment", (value) => value === null || string(value));
  switch (kind) {
    case "catalog":
      if (!Array.isArray(object["databases"])) {
        throw new Error("invalid catalog.databases");
      }
      children("databases");
      break;
    case "databases":
      children("schemas");
      break;
    case "schemas":
      children("tables");
      children("views");
      break;
    case "tables":
      children("columns");
      optional("partition_by", strings);
      optional("cluster_by", strings);
      optional(
        "retention_days",
        (value) =>
          value === null ||
          (Number.isSafeInteger(value) && (value as number) >= 0),
      );
      optional("storage", (value) => {
        record(value, "storage");
        return true;
      });
      optional("distinct", (value) => {
        const distinct = record(value, "distinct");
        return ["on", "by"].every((key) =>
          distinct[key] === undefined || strings(distinct[key])
        );
      });
      break;
    case "columns":
      if (!isDataType(object["data_type"])) {
        throw new Error("invalid column data_type");
      }
      optional("expression", (value) => value === null || string(value));
      optional(
        "indexes",
        (value) =>
          Array.isArray(value) && value.every((index) => {
            if (!isPlainObject(index) || index["type"] !== "search") return false;
            const analyzer = index["analyzer"];
            if (analyzer === undefined) return true;
            if (isDefaultAnalyzer(analyzer)) {
              delete index["analyzer"];
              return true;
            }
            return isPlainObject(analyzer) &&
              Object.keys(analyzer).every((key) => key === "patterns") &&
              strings(analyzer["patterns"]);
          }),
      );
      break;
    case "views":
      if (!string(object["statement"])) {
        throw new Error("invalid view statement");
      }
      break;
    default:
      throw new Error(`unknown catalog resource ${kind}`);
  }
}
