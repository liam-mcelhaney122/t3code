import { GENIE_DISPLAY_NAME } from "@t3tools/contracts";
import type { ToolActivityIcon, ToolActivitySource } from "@t3tools/contracts";
import { genieMcpToolName, type GenieMcpToolName } from "@t3tools/shared/genieMcpTools";
import {
  isT3McpServerName,
  resolveT3McpToolDefinition,
} from "@t3tools/shared/t3McpToolPresentation";

export function normalizeMcpText(value: unknown, maxLength = 160): string | undefined {
  if (typeof value !== "string") return undefined;
  const text = value.trim().replace(/\s+/gu, " ");
  return text.length > 0 && text.length <= maxLength ? text : undefined;
}

export function normalizeMcpHttpUrl(value: unknown): string | undefined {
  if (typeof value !== "string" || value.length > 4096) return undefined;
  try {
    const url = new URL(value);
    return (url.protocol === "https:" || url.protocol === "http:") && url.href.length <= 4096
      ? url.href
      : undefined;
  } catch {
    return undefined;
  }
}

const GENIE_TOOL_TITLES: Record<GenieMcpToolName, string> = {
  view_ask: "Ask Genie",
  genie_ask: "Ask Genie",
  genie_poll_response: "Check Genie response",
  genie_get_query_result: "Get Genie query result",
  genie_cancel_response: "Cancel Genie response",
  ontology_search: "Search Genie knowledge",
  ontology_get_asset_info: "Get asset info",
  ontology_create_page: "Create knowledge page",
  ontology_list_domains: "List knowledge domains",
  ontology_submit_feedback: "Send knowledge feedback",
};

export function mcpToolPresentation(input: {
  readonly toolName?: unknown;
  readonly serverName?: unknown;
  readonly title?: unknown;
  readonly serverDisplayName?: unknown;
  readonly iconUrl?: unknown;
  readonly iconUrlDark?: unknown;
  readonly source?: unknown;
}): {
  readonly title?: string;
  readonly toolIcon?: ToolActivityIcon;
  readonly toolSource?: ToolActivitySource;
} {
  const source =
    typeof input.source === "object" && input.source !== null ? input.source : undefined;
  const qualified =
    typeof input.toolName === "string" ? /^mcp__(.+?)__(.+)$/i.exec(input.toolName) : null;
  const server = normalizeMcpText(input.serverName ?? qualified?.[1] ?? input.serverDisplayName);
  const tool = normalizeMcpText(qualified?.[2] ?? input.toolName);
  if (server && tool && resolveT3McpToolDefinition(`${server}.${tool}`)) return {};
  const genieTool = server && tool ? genieMcpToolName(server, tool) : undefined;
  const title =
    (genieTool && GENIE_TOOL_TITLES[genieTool]) ??
    normalizeMcpText(input.title) ??
    (server && tool ? normalizeMcpText(tool.replace(/[_-]+/gu, " ")) : undefined);
  // T3's own tools are never a third-party integration, even ones the summary registry lacks.
  if (!server || isT3McpServerName(server)) return title ? { title } : {};
  const name =
    normalizeMcpText(input.serverDisplayName) ??
    normalizeMcpText(source && Reflect.get(source, "name")) ??
    normalizeMcpText(server.replace(/[_-]+/gu, " ")) ??
    server;
  const logoUrl =
    normalizeMcpHttpUrl(input.iconUrl) ??
    normalizeMcpHttpUrl(source && Reflect.get(source, "logoUrl"));
  const logoUrlDark =
    normalizeMcpHttpUrl(input.iconUrlDark) ??
    normalizeMcpHttpUrl(source && Reflect.get(source, "logoUrlDark"));
  const icon = logoUrl
    ? { _tag: "themed-logo" as const, logoUrl, ...(logoUrlDark ? { logoUrlDark } : {}) }
    : undefined;
  return {
    ...(title ? { title } : {}),
    ...(icon ? { toolIcon: icon } : {}),
    toolSource: {
      // The user names the Genie server, so one fixed key groups every workspace's calls.
      key: genieTool ? "mcp:databricks-genie" : `mcp:${server.toLowerCase()}`,
      name: genieTool ? GENIE_DISPLAY_NAME : name,
      kind: "integration",
      ...(icon ? { icon } : {}),
    },
  };
}
