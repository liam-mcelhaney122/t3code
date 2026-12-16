import { describe, expect, it } from "@effect/vitest";
import { mcpToolPresentation } from "./mcpToolPresentation.ts";

describe("mcpToolPresentation", () => {
  it.each(["javascript:alert(1)"])("ignores an invalid logo %s", (iconUrl) => {
    expect(
      mcpToolPresentation({
        serverName: "weather",
        toolName: "get_weather",
        iconUrl,
        title: "x".repeat(161),
      }),
    ).toEqual({
      title: "get weather",
      toolSource: { key: "mcp:weather", name: "weather", kind: "integration" },
    });
  });
});

describe("Genie One tools", () => {
  const genieSource = {
    key: "mcp:databricks-genie",
    name: "Databricks Genie",
    kind: "integration",
  };

  it.each([
    [
      { serverName: "genie_one_mcp-example-dev", toolName: "genie_poll_response" },
      "Check Genie response",
    ],
    [{ toolName: "mcp__genie_one__view_ask", title: "view_ask" }, "Ask Genie"],
  ])("titles %j and groups it under Databricks Genie", (input, title) => {
    expect(mcpToolPresentation(input)).toEqual({ title, toolSource: genieSource });
  });

  it("keeps a Genie tool name on another server generic", () => {
    expect(mcpToolPresentation({ serverName: "warehouse", toolName: "genie_ask" })).toEqual({
      title: "genie ask",
      toolSource: { key: "mcp:warehouse", name: "warehouse", kind: "integration" },
    });
  });
});
