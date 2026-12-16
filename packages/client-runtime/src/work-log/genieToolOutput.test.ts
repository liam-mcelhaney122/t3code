import { ThreadId, TurnItemId, type OrchestrationV2TurnItem } from "@t3tools/contracts";
import { MCP_APP_OUTPUT_KEY } from "@t3tools/shared/mcpApp";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import { genieToolName, genieToolOutput, genieToolOutputText } from "./genieToolOutput.ts";
import { turnItemOutputText } from "./itemDetail.ts";

const DEEP_LINK = "https://example.cloud.databricks.com/one/chat/threads/conv-1";

function genieItem(
  toolName: string,
  output: unknown,
  input: unknown = {},
): Extract<OrchestrationV2TurnItem, { type: "dynamic_tool" }> {
  return {
    id: TurnItemId.make("genie"),
    threadId: ThreadId.make("thread"),
    runId: null,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: 1,
    status: "completed",
    title: null,
    startedAt: null,
    completedAt: null,
    updatedAt: DateTime.makeUnsafe("2026-10-01T00:00:00Z"),
    type: "dynamic_tool",
    toolName,
    input,
    output,
  };
}

const pollOutput = {
  response_id: "resp-1",
  conversation_id: "conv-1",
  status: "completed",
  deep_link: DEEP_LINK,
  final_answer: "There were 42 trips.",
  progress_steps: null,
  narration_instruction: "Tell the user what Genie is doing.",
  query_items: [{ item_id: "item-1", embed_id: "query_1", sql: "SELECT count(*) FROM trips" }],
};

describe("genieToolOutput", () => {
  it.each([
    ["genie_one_mcp-example-dev.genie_poll_response", "genie_poll_response"],
    ["mcp__genie_one__ontology_search", "ontology_search"],
    ["warehouse.genie_ask", undefined],
    ["genie_one.view_poll_response", undefined],
  ])("recognizes %s as %s", (toolName, expected) => {
    expect(genieToolName(genieItem(toolName, null))).toBe(expected);
  });

  it("parses a poll response and drops model-only narration", () => {
    expect(genieToolOutput(genieItem("genie_one.genie_poll_response", pollOutput))).toEqual({
      kind: "response",
      status: "completed",
      finalAnswer: "There were 42 trips.",
      progressSteps: [],
      queryItems: [{ itemId: "item-1", embedId: "query_1", sql: "SELECT count(*) FROM trips" }],
      deepLink: DEEP_LINK,
    });
  });

  it("reads the question and result of an MCP App ask call", () => {
    const output = {
      [MCP_APP_OUTPUT_KEY]: { attachmentId: "app-1", server: "genie_one", tool: "view_ask" },
      result: {
        content: [{ type: "text", text: "Started." }],
        structuredContent: {
          response_id: "resp-1",
          conversation_id: "conv-1",
          status: "in_progress",
          deep_link: DEEP_LINK,
        },
      },
    };
    expect(
      genieToolOutput(genieItem("genie_one.view_ask", output, { question: "How many trips?" })),
    ).toEqual({
      kind: "ask",
      tool: "view_ask",
      question: "How many trips?",
      conversationId: "conv-1",
      responseId: "resp-1",
      status: "in_progress",
      deepLink: DEEP_LINK,
    });
  });

  it("parses JSON text content when a provider drops structured content", () => {
    const output = [
      {
        type: "text",
        text: JSON.stringify({ domains: [{ name: "domains/d-1", display_name: "General" }] }),
      },
    ];
    expect(genieToolOutput(genieItem("mcp__genie_one__ontology_list_domains", output))).toEqual({
      kind: "ontology-domains",
      domains: [{ name: "domains/d-1", displayName: "General" }],
    });
  });

  it.each([
    [{ content: [{ type: "text", text: "Permission denied" }], isError: true }],
    [{ error: "Permission denied" }],
  ])("reports a failed call %j as an error", (output) => {
    expect(genieToolOutput(genieItem("genie_one.genie_get_query_result", output))).toEqual({
      kind: "error",
      message: "Permission denied",
    });
  });

  it("keeps a query result's own error field as part of the result", () => {
    expect(
      genieToolOutput(
        genieItem("genie_one.genie_get_query_result", {
          statement_state: "FAILED",
          ready: false,
          error: "Table not found",
          columns: [],
          rows: [],
          total_row_count: null,
          truncated: false,
        }),
      ),
    ).toMatchObject({ kind: "query-result", statementState: "FAILED", error: "Table not found" });
  });

  it("rejects a deep link that is not http", () => {
    expect(
      genieToolOutput(
        genieItem("genie_one.genie_cancel_response", {
          conversation_id: "conv-1",
          deep_link: "javascript:alert(1)",
          status: "cancellation_requested",
        }),
      ),
    ).toEqual({ kind: "cancel", conversationId: "conv-1" });
  });
});

describe("genieToolOutputText", () => {
  it("renders a poll response as readable text through turnItemOutputText", () => {
    expect(turnItemOutputText(genieItem("genie_one.genie_poll_response", pollOutput))).toBe(
      [
        "Status: Completed",
        "Answer:\nThere were 42 trips.",
        "SQL:\n```sql\nSELECT count(*) FROM trips\n```",
        `Open in Databricks: ${DEEP_LINK}`,
      ].join("\n\n"),
    );
  });

  it("renders a capped, aligned query result table", () => {
    const text = genieToolOutputText({
      kind: "query-result",
      statementState: "SUCCEEDED",
      ready: true,
      columns: [{ name: "zip" }, { name: "trips" }],
      rows: Array.from({ length: 60 }, (_, index) => [`1000${index}`, index === 0 ? null : "7"]),
      totalRowCount: 120,
      truncated: true,
    });
    const lines = text.split("\n");
    expect(lines.slice(0, 3)).toEqual(["zip    | trips", "-------|------", "10000  | null"]);
    expect(lines.filter((line) => line.startsWith("1000"))).toHaveLength(50);
    expect(lines.at(-1)).toBe("70 more rows");
  });
});
