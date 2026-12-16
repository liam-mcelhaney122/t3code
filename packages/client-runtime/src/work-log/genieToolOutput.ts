import type { OrchestrationV2TurnItem } from "@t3tools/contracts";
import { parseGenieMcpToolName, type GenieMcpToolName } from "@t3tools/shared/genieMcpTools";
import { MCP_APP_OUTPUT_KEY } from "@t3tools/shared/mcpApp";
import { mSource, msg, part, plural } from "gt-i18n";
import type { M } from "gt-i18n";

export type GenieToolName = GenieMcpToolName;

export type GenieResponseStatus =
  | "in_progress"
  | "completed"
  | "incomplete"
  | "failed"
  | "pending_approval"
  | "cancellation_requested"
  | "unknown";

export interface GenieQueryItem {
  readonly itemId: string;
  readonly embedId?: string;
  readonly sql?: string;
}

export interface GenieQueryColumn {
  readonly name: string;
  readonly typeText?: string;
}

export interface GenieOntologyPage {
  readonly name: string;
  readonly displayName?: string;
  readonly description?: string;
  readonly state?: string;
}

export interface GenieOntologySnippet {
  readonly id: string;
  readonly headline?: string;
  readonly text: string;
  readonly type?: string;
}

export type GenieToolOutput =
  | {
      readonly kind: "ask";
      readonly tool: "view_ask" | "genie_ask";
      readonly question?: string;
      readonly conversationId?: string;
      readonly responseId?: string;
      readonly status: GenieResponseStatus;
      readonly deepLink?: string;
    }
  | {
      readonly kind: "response";
      readonly status: GenieResponseStatus;
      readonly finalAnswer?: string;
      readonly progressSteps: ReadonlyArray<string>;
      readonly queryItems: ReadonlyArray<GenieQueryItem>;
      readonly deepLink?: string;
    }
  | {
      readonly kind: "query-result";
      readonly statementState: string;
      readonly ready: boolean;
      readonly error?: string;
      readonly columns: ReadonlyArray<GenieQueryColumn>;
      /** Rows align to `columns`; the backend sends every value as a string or null. */
      readonly rows: ReadonlyArray<ReadonlyArray<string | null>>;
      readonly totalRowCount?: number;
      readonly truncated: boolean;
      readonly deepLink?: string;
    }
  | {
      readonly kind: "cancel";
      readonly conversationId?: string;
      readonly deepLink?: string;
    }
  | {
      readonly kind: "ontology-search";
      readonly pages: ReadonlyArray<GenieOntologyPage>;
      readonly snippets: ReadonlyArray<GenieOntologySnippet>;
      readonly errors: ReadonlyArray<string>;
    }
  | {
      readonly kind: "ontology-domains";
      readonly domains: ReadonlyArray<{
        readonly name: string;
        readonly displayName: string;
        readonly description?: string;
      }>;
    }
  | {
      readonly kind: "ontology-asset";
      readonly assetId: string;
      readonly assetType: string;
      /** Notebook or knowledge-page body, when the asset carries one. */
      readonly content?: string;
    }
  | {
      readonly kind: "ontology-page-created";
      readonly page?: GenieOntologyPage;
      readonly linkErrors: ReadonlyArray<string>;
    }
  | { readonly kind: "ontology-feedback"; readonly accepted: boolean }
  | { readonly kind: "error"; readonly message: string };

const MAX_TEXT_LENGTH = 20_000;
const MAX_LIST_LENGTH = 100;
const MAX_ROWS = 500;
const MAX_COLUMNS = 100;
const TEXT_ROWS = 50;
const TEXT_CELL_LENGTH = 60;

const STATUSES: ReadonlySet<string> = new Set<GenieResponseStatus>([
  "in_progress",
  "completed",
  "incomplete",
  "failed",
  "pending_approval",
  "cancellation_requested",
  "unknown",
]);

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function text(value: unknown, maxLength = MAX_TEXT_LENGTH): string | undefined {
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  if (!trimmed) return undefined;
  return trimmed.length > maxLength ? `${trimmed.slice(0, maxLength)}…` : trimmed;
}

function list(value: unknown): ReadonlyArray<unknown> {
  return Array.isArray(value) ? value.slice(0, MAX_LIST_LENGTH) : [];
}

function texts(value: unknown): ReadonlyArray<string> {
  return list(value).flatMap((entry) => text(entry) ?? []);
}

function isStatus(value: unknown): value is GenieResponseStatus {
  return typeof value === "string" && STATUSES.has(value);
}

function status(value: unknown, fallback: GenieResponseStatus = "unknown"): GenieResponseStatus {
  return isStatus(value) ? value : fallback;
}

function httpUrl(value: unknown): string | undefined {
  if (typeof value !== "string" || value.length > 4096) return undefined;
  try {
    const url = new URL(value);
    return url.protocol === "https:" || url.protocol === "http:" ? url.href : undefined;
  } catch {
    return undefined;
  }
}

function optional<K extends string, V>(key: K, value: V | undefined) {
  return (value === undefined ? {} : { [key]: value }) as Partial<Record<K, V>>;
}

function parseJson(value: string): unknown {
  try {
    return JSON.parse(value);
  } catch {
    return undefined;
  }
}

function blocksText(value: unknown): string | undefined {
  if (typeof value === "string") return value;
  if (!Array.isArray(value)) return undefined;
  const parts = value.flatMap((block) =>
    isRecord(block) && block.type === "text" && typeof block.text === "string" ? [block.text] : [],
  );
  return parts.length > 0 ? parts.join("\n") : undefined;
}

type ToolResult = { readonly data: Record<string, unknown> } | { readonly error: string };

function readResult(value: unknown): ToolResult | undefined {
  if (isRecord(value) && ("content" in value || "structuredContent" in value)) {
    if (value.isError === true) return { error: text(blocksText(value.content)) ?? "" };
    if (isRecord(value.structuredContent) && Object.keys(value.structuredContent).length > 0) {
      return { data: value.structuredContent };
    }
    return readResult(value.content);
  }
  if (isRecord(value)) {
    const keys = Object.keys(value);
    // Codex records a failed MCP call as `{ error }`, with any partial result beside it.
    if (
      typeof value.error === "string" &&
      keys.every((key) => key === "error" || key === "result")
    ) {
      return { error: text(value.error) ?? "" };
    }
    return { data: value };
  }
  const raw = blocksText(value);
  const parsed = raw === undefined ? undefined : parseJson(raw.trim());
  return isRecord(parsed) ? { data: parsed } : undefined;
}

function toolInput(item: Extract<OrchestrationV2TurnItem, { type: "dynamic_tool" }>) {
  const input = isRecord(item.input) ? item.input : undefined;
  return typeof input?.toolName === "string" && isRecord(input.args) ? input.args : input;
}

function cell(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value === "string") return value.slice(0, MAX_TEXT_LENGTH);
  if (typeof value === "number" || typeof value === "boolean") return String(value);
  return (JSON.stringify(value) ?? "").slice(0, MAX_TEXT_LENGTH);
}

function page(value: unknown): GenieOntologyPage | undefined {
  if (!isRecord(value)) return undefined;
  const name = text(value.name, 512);
  if (!name) return undefined;
  return {
    name,
    ...optional("displayName", text(value.display_name, 512)),
    ...optional("description", text(value.description, 2_000)),
    ...optional("state", text(value.state, 64)),
  };
}

function parseData(
  tool: GenieToolName,
  data: Record<string, unknown>,
  question: string | undefined,
): GenieToolOutput | undefined {
  switch (tool) {
    case "view_ask":
    case "genie_ask":
      return {
        kind: "ask",
        tool,
        ...optional("question", question),
        ...optional("conversationId", text(data.conversation_id, 256)),
        ...optional("responseId", text(data.response_id, 256)),
        status: status(data.status, "in_progress"),
        ...optional("deepLink", httpUrl(data.deep_link)),
      };
    case "genie_poll_response":
      return {
        kind: "response",
        status: status(data.status),
        ...optional("finalAnswer", text(data.final_answer)),
        progressSteps: texts(data.progress_steps),
        queryItems: list(data.query_items).flatMap((entry) => {
          const itemId = isRecord(entry) ? text(entry.item_id, 512) : undefined;
          if (!isRecord(entry) || !itemId) return [];
          return [
            {
              itemId,
              ...optional("embedId", text(entry.embed_id, 512)),
              ...optional("sql", text(entry.sql)),
            },
          ];
        }),
        ...optional("deepLink", httpUrl(data.deep_link)),
      };
    case "genie_get_query_result": {
      const columns = (
        Array.isArray(data.columns) ? data.columns.slice(0, MAX_COLUMNS) : []
      ).flatMap((column) => {
        const name = isRecord(column) ? text(column.name, 512) : undefined;
        if (!isRecord(column) || !name) return [];
        return [{ name, ...optional("typeText", text(column.type_text, 128)) }];
      });
      const allRows = Array.isArray(data.rows) ? data.rows : [];
      const rows = allRows
        .slice(0, MAX_ROWS)
        .map((row) => (Array.isArray(row) ? row.slice(0, MAX_COLUMNS).map(cell) : []));
      const reported =
        typeof data.total_row_count === "number" && Number.isSafeInteger(data.total_row_count)
          ? data.total_row_count
          : undefined;
      // Dropped rows still count, so the "more rows" note stays right without a reported total.
      const totalRowCount =
        allRows.length > rows.length ? Math.max(reported ?? 0, allRows.length) : reported;
      return {
        kind: "query-result",
        statementState: text(data.statement_state, 64) ?? "UNKNOWN",
        ready: data.ready === true,
        ...optional("error", text(data.error)),
        columns,
        rows,
        ...optional("totalRowCount", totalRowCount),
        truncated: data.truncated === true || allRows.length > rows.length,
        ...optional("deepLink", httpUrl(data.deep_link)),
      };
    }
    case "genie_cancel_response":
      return {
        kind: "cancel",
        ...optional("conversationId", text(data.conversation_id, 256)),
        ...optional("deepLink", httpUrl(data.deep_link)),
      };
    case "ontology_search":
      return {
        kind: "ontology-search",
        pages: list(data.pages).flatMap((entry) => page(entry) ?? []),
        snippets: list(data.snippets).flatMap((entry) => {
          if (!isRecord(entry)) return [];
          const id = text(entry.id, 512);
          const body = text(entry.text, 4_000);
          if (!id || !body) return [];
          return [
            {
              id,
              text: body,
              ...optional("headline", text(entry.headline, 512)),
              ...optional("type", text(entry.type, 64)),
            },
          ];
        }),
        errors: list(data.errors).flatMap((entry) =>
          isRecord(entry) ? (text(entry.message, 2_000) ?? text(entry.code, 128) ?? []) : [],
        ),
      };
    case "ontology_list_domains":
      return {
        kind: "ontology-domains",
        domains: list(data.domains).flatMap((entry) => {
          const name = isRecord(entry) ? text(entry.name, 512) : undefined;
          if (!isRecord(entry) || !name) return [];
          return [
            {
              name,
              displayName: text(entry.display_name, 512) ?? name,
              ...optional("description", text(entry.description, 2_000)),
            },
          ];
        }),
      };
    case "ontology_get_asset_info": {
      const assetId = text(data.asset_id, 1_024);
      if (!assetId) return undefined;
      const body = [data.notebook, data.knowledge_page]
        .map((detail) => (isRecord(detail) ? text(detail.content) : undefined))
        .find((content) => content !== undefined);
      return {
        kind: "ontology-asset",
        assetId,
        assetType: text(data.asset_type, 64) ?? "UNKNOWN",
        ...optional("content", body ?? text(data.truncated_content)),
      };
    }
    case "ontology_create_page": {
      const created = page(data.page);
      return {
        kind: "ontology-page-created",
        ...optional("page", created),
        linkErrors: list(data.asset_link_errors).flatMap((entry) => {
          if (!isRecord(entry)) return [];
          const code = text(entry.error_code, 128);
          const asset = [text(entry.asset_type, 64), text(entry.asset_id, 512)]
            .filter(Boolean)
            .join(" ");
          return code ? [asset ? `${asset}: ${code}` : code] : [];
        }),
      };
    }
    case "ontology_submit_feedback":
      return { kind: "ontology-feedback", accepted: data.accepted !== false };
  }
}

/** The Genie One MCP tool a turn item called, or undefined when it is another tool. */
export function genieToolName(item: OrchestrationV2TurnItem): GenieToolName | undefined {
  return item.type === "dynamic_tool" ? parseGenieMcpToolName(item.toolName) : undefined;
}

/** Parses a Genie One MCP tool item's stored output. Undefined when the item is not Genie or has no readable output. */
export function genieToolOutput(item: OrchestrationV2TurnItem): GenieToolOutput | undefined {
  if (item.type !== "dynamic_tool" || item.outputOmitted === true) return undefined;
  const tool = genieToolName(item);
  if (!tool) return undefined;
  const output = item.output;
  const raw =
    isRecord(output) && MCP_APP_OUTPUT_KEY in output && "result" in output ? output.result : output;
  if (raw === undefined || raw === null) return undefined;
  const result = readResult(raw);
  if (!result) return undefined;
  if ("error" in result) return { kind: "error", message: result.error };
  return parseData(tool, result.data, text(toolInput(item)?.question));
}

function statusLabel(value: GenieResponseStatus, resolve: M): string {
  switch (value) {
    case "in_progress":
      return resolve(msg("In progress"));
    case "completed":
      return resolve(msg({ context: "Genie response status" })`Completed`);
    case "incomplete":
      return resolve(msg("Incomplete"));
    case "failed":
      return resolve(msg({ context: "Genie response status" })`Failed`);
    case "pending_approval":
      return resolve(msg("Waiting for approval"));
    case "cancellation_requested":
      return resolve(msg("Cancellation requested"));
    case "unknown":
      return resolve(msg({ context: "Genie response status" })`Unknown`);
  }
}

function fence(code: string, language = ""): string {
  const longest = Math.max(2, ...Array.from(code.matchAll(/`+/g), (match) => match[0].length));
  const ticks = "`".repeat(longest + 1);
  return `${ticks}${language}\n${code}\n${ticks}`;
}

function tableText(
  columns: ReadonlyArray<GenieQueryColumn>,
  rows: ReadonlyArray<ReadonlyArray<string | null>>,
): string {
  const width = Math.max(columns.length, ...rows.map((row) => row.length));
  const clip = (value: string) => {
    const flat = value.replace(/\s+/g, " ");
    return flat.length > TEXT_CELL_LENGTH ? `${flat.slice(0, TEXT_CELL_LENGTH - 1)}…` : flat;
  };
  const lines = [
    Array.from({ length: width }, (_, index) => clip(columns[index]?.name ?? "")),
    ...rows.map((row) => Array.from({ length: width }, (_, index) => clip(row[index] ?? "null"))),
  ];
  const widths = Array.from({ length: width }, (_, index) =>
    Math.max(3, ...lines.map((line) => line[index]?.length ?? 0)),
  );
  const format = (line: ReadonlyArray<string>) =>
    line
      .map((value, index) => value.padEnd(widths[index] ?? 0))
      .join(" | ")
      .trimEnd();
  const [header = [], ...body] = lines;
  return [
    format(header),
    widths.map((size) => "-".repeat(size)).join("-|-"),
    ...body.map(format),
  ].join("\n");
}

function deepLinkLine(url: string | undefined, resolve: M): string | undefined {
  return url ? resolve(msg`Open in Databricks: ${{ url }}`) : undefined;
}

function section(heading: string, lines: ReadonlyArray<string>): string | undefined {
  return lines.length > 0 ? [heading, ...lines].join("\n") : undefined;
}

/** Plain-text rendering for clients that show tool output as text. */
export function genieToolOutputText(output: GenieToolOutput, resolve: M = mSource): string {
  const parts: Array<string | undefined> = [];
  switch (output.kind) {
    case "ask":
      parts.push(
        resolve(msg`Status: ${{ status: statusLabel(output.status, resolve) }}`),
        output.question ? resolve(msg`Question: ${{ question: output.question }}`) : undefined,
        deepLinkLine(output.deepLink, resolve),
      );
      break;
    case "response":
      parts.push(
        resolve(msg`Status: ${{ status: statusLabel(output.status, resolve) }}`),
        output.finalAnswer ? [resolve(msg("Answer:")), output.finalAnswer].join("\n") : undefined,
        section(
          resolve(msg("Progress:")),
          output.progressSteps.map((step) => `- ${step}`),
        ),
        section(
          resolve(msg("SQL:")),
          output.queryItems.flatMap((query) => (query.sql ? [fence(query.sql, "sql")] : [])),
        ),
        deepLinkLine(output.deepLink, resolve),
      );
      break;
    case "query-result": {
      const shown = output.rows.slice(0, TEXT_ROWS);
      const more = Math.max(0, (output.totalRowCount ?? output.rows.length) - shown.length);
      parts.push(
        output.error
          ? resolve(msg`Error: ${{ error: output.error }}`)
          : output.ready
            ? undefined
            : resolve(msg`Query state: ${{ state: output.statementState }}`),
        output.columns.length > 0 || shown.length > 0
          ? tableText(output.columns, shown)
          : undefined,
        output.ready && output.columns.length > 0 && output.rows.length === 0
          ? resolve(msg("No rows."))
          : undefined,
        more > 0
          ? resolve(
              msg`${plural(
                { count: more },
                {
                  one: part`${{ count: more }} more row`,
                  other: part`${{ count: more }} more rows`,
                },
              )}`,
            )
          : output.truncated
            ? resolve(msg("More rows are available in Databricks."))
            : undefined,
        deepLinkLine(output.deepLink, resolve),
      );
      break;
    }
    case "cancel":
      parts.push(resolve(msg("Cancellation requested")), deepLinkLine(output.deepLink, resolve));
      break;
    case "ontology-search":
      parts.push(
        section(
          resolve(msg("Pages:")),
          output.pages.map((entry) =>
            [`- ${entry.displayName ?? entry.name}`, entry.description].filter(Boolean).join(": "),
          ),
        ),
        section(
          resolve(msg("Snippets:")),
          output.snippets.map((snippet) =>
            snippet.headline ? `- ${snippet.headline}\n  ${snippet.text}` : `- ${snippet.text}`,
          ),
        ),
        section(
          resolve(msg("Errors:")),
          output.errors.map((error) => `- ${error}`),
        ),
      );
      if (output.pages.length + output.snippets.length + output.errors.length === 0) {
        parts.push(resolve(msg("No results.")));
      }
      break;
    case "ontology-domains":
      parts.push(
        output.domains.length > 0
          ? output.domains
              .map((domain) =>
                [`- ${domain.displayName} (${domain.name})`, domain.description]
                  .filter(Boolean)
                  .join(": "),
              )
              .join("\n")
          : resolve(msg("No domains.")),
      );
      break;
    case "ontology-asset":
      parts.push(`${output.assetType} ${output.assetId}`, output.content);
      break;
    case "ontology-page-created":
      parts.push(
        output.page
          ? resolve(msg`Created page: ${{ name: output.page.displayName ?? output.page.name }}`)
          : resolve(msg("Created page")),
        output.page?.description,
        output.page?.state ? resolve(msg`State: ${{ state: output.page.state }}`) : undefined,
        section(
          resolve(msg("Link errors:")),
          output.linkErrors.map((error) => `- ${error}`),
        ),
      );
      break;
    case "ontology-feedback":
      parts.push(
        output.accepted ? resolve(msg("Feedback accepted")) : resolve(msg("Feedback not accepted")),
      );
      break;
    case "error":
      parts.push(
        output.message
          ? resolve(msg`Error: ${{ error: output.message }}`)
          : resolve(msg("Genie returned an error.")),
      );
      break;
  }
  return parts.filter((entry): entry is string => Boolean(entry)).join("\n\n");
}
