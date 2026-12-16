const GENIE_MCP_TOOL_NAMES = [
  "view_ask",
  "genie_ask",
  "genie_poll_response",
  "genie_get_query_result",
  "genie_cancel_response",
  "ontology_search",
  "ontology_get_asset_info",
  "ontology_create_page",
  "ontology_list_domains",
  "ontology_submit_feedback",
] as const;

export type GenieMcpToolName = (typeof GENIE_MCP_TOOL_NAMES)[number];

const GENIE_MCP_TOOLS: ReadonlySet<string> = new Set(GENIE_MCP_TOOL_NAMES);

function isGenieMcpTool(tool: string): tool is GenieMcpToolName {
  return GENIE_MCP_TOOLS.has(tool);
}

// Users choose the server name when they add the Genie One server, so only its tool names are fixed.
export function genieMcpToolName(server: string, tool: string): GenieMcpToolName | undefined {
  return isGenieMcpTool(tool) && /genie/i.test(server) ? tool : undefined;
}

/** Reads both the Codex `server.tool` form and the `mcp__server__tool` form. */
export function parseGenieMcpToolName(
  toolName: string | null | undefined,
): GenieMcpToolName | undefined {
  if (!toolName) return undefined;
  const qualified = /^mcp__(.+?)__(.+)$/i.exec(toolName);
  if (qualified?.[1] && qualified[2]) return genieMcpToolName(qualified[1], qualified[2]);
  const dot = toolName.lastIndexOf(".");
  return dot > 0 ? genieMcpToolName(toolName.slice(0, dot), toolName.slice(dot + 1)) : undefined;
}
