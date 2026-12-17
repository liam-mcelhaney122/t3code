import { ThreadId, TurnItemId, type OrchestrationV2TurnItem } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import {
  databricksToolName,
  databricksToolOutput,
  databricksToolOutputText,
} from "./databricksToolOutput.ts";
import { turnItemOutputText } from "./itemDetail.ts";

const URL = "https://adb-1.azuredatabricks.net/jobs/1/runs/918273645";

function item(
  tool: string,
  output: unknown,
  extra: Partial<Extract<OrchestrationV2TurnItem, { type: "dynamic_tool" }>> = {},
): Extract<OrchestrationV2TurnItem, { type: "dynamic_tool" }> {
  return {
    id: TurnItemId.make("databricks"),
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
    toolName: `mcp__t3-code__${tool}`,
    input: {},
    output,
    ...extra,
  };
}

function mcp(structuredContent: unknown) {
  return { content: [{ type: "text", text: "ok" }], structuredContent };
}

const jobRef = { kind: "job", profile: "ncdot-dev", runId: "918273645" };

const jobSnapshot = {
  ref: jobRef,
  name: "hr_silver_refresh",
  phase: "running",
  tasks: [
    {
      key: "ingest_workday",
      phase: "succeeded",
      kind: "notebook",
      dependsOn: [],
      startedAt: "2026-10-01T00:00:00Z",
      endedAt: "2026-10-01T00:01:12Z",
    },
    { key: "silver_layer", phase: "running", kind: "pipeline", dependsOn: ["ingest_workday"] },
    { key: "gold_eeo_views", phase: "pending", dependsOn: ["silver_layer"] },
  ],
  taskCount: 3,
  url: URL,
  host: "adb-1.azuredatabricks.net",
  observedAt: "2026-10-01T00:02:00Z",
};

const pipelineSnapshot = {
  ref: { kind: "pipeline", profile: "ncdot-dev", pipelineId: "p1", updateId: "u1" },
  name: "hr_silver",
  phase: "running",
  stage: "RUNNING",
  refresh: "full_selected",
  tasks: [
    {
      key: "silver.eeo_snapshot",
      phase: "pending",
      kind: "dataset",
      dependsOn: ["silver.employee_current"],
    },
    {
      key: "silver.employee_current",
      phase: "running",
      kind: "dataset",
      dependsOn: ["bronze.workday_employees"],
      rowsWritten: 48201,
      rowsDropped: 12,
    },
    {
      key: "bronze.workday_employees",
      phase: "unknown",
      kind: "dataset",
      dependsOn: [],
      external: true,
    },
  ],
  taskCount: 3,
  host: "adb-1.azuredatabricks.net",
  observedAt: "2026-10-01T00:02:00Z",
};

const testSnapshot = {
  ref: { kind: "tests", profile: "ncdot-dev", runId: "77", testRunId: "7f3c" },
  name: "tests/ -k silver",
  phase: "failed",
  tasks: [],
  taskCount: 0,
  host: "adb-1.azuredatabricks.net",
  tests: {
    passed: 41,
    failed: 2,
    skipped: 3,
    errors: 0,
    xfailed: 0,
    durationSeconds: 198,
    failures: [
      {
        nodeId: "tests/test_employee_current.py::test_drops_terminated",
        outcome: "failed",
        durationSeconds: 2.1,
        message: "AssertionError: expected 0 rows\nmore detail",
        traceback: "  df = build()\n> assert df.count() == 0",
      },
    ],
    reportPath: "/Workspace/Users/me/.t3code/test-runs/7f3c/report.xml",
  },
  observedAt: "2026-10-01T00:02:00Z",
};

describe("databricksToolName", () => {
  it.each([
    ["mcp__t3-code__databricks_job_run", "databricks_job_run"],
    ["mcp__t3-code__databricks_run_logs", "databricks_run_logs"],
    ["mcp__other__databricks_job_run", undefined],
    ["mcp__t3-code__thread_read", undefined],
  ])("recognizes %s", (toolName, expected) => {
    expect(databricksToolName({ ...item("x", null), toolName })).toBe(expected);
  });
});

describe("databricksToolOutput", () => {
  it("parses a full job run snapshot", () => {
    const output = databricksToolOutput(item("databricks_job_run", mcp(jobSnapshot)));
    expect(output).toMatchObject({
      kind: "run",
      tool: "databricks_job_run",
      run: { ref: jobRef, name: "hr_silver_refresh", phase: "running", url: URL, taskCount: 3 },
    });
    expect(output?.kind === "run" && output.run.tasks.map((task) => task.key)).toEqual([
      "ingest_workday",
      "silver_layer",
      "gold_eeo_views",
    ]);
  });

  it("reads the timeout flag of a wait", () => {
    expect(
      databricksToolOutput(item("databricks_run_wait", mcp({ ...jobSnapshot, timedOut: true }))),
    ).toMatchObject({ kind: "run", timedOut: true });
  });

  it("reads the compact form a thread snapshot keeps", () => {
    const compact = { databricksRun: { ref: jobRef, phase: "queued", name: "hr", url: URL } };
    expect(
      databricksToolOutput(item("databricks_job_run", compact, { outputOmitted: true })),
    ).toEqual({
      kind: "compact",
      tool: "databricks_job_run",
      ref: jobRef,
      phase: "queued",
      name: "hr",
      url: URL,
    });
    expect(databricksToolOutput(item("databricks_job_run", {}, { outputOmitted: true }))).toBe(
      undefined,
    );
  });

  it("reads errors from isError, the Codex form and a code", () => {
    expect(
      databricksToolOutput(
        item("databricks_job_run", {
          isError: true,
          content: [{ type: "text", text: "Sign in first." }],
          structuredContent: { code: "auth_required", message: "Run databricks auth login." },
        }),
      ),
    ).toEqual({ kind: "error", code: "auth_required", message: "Run databricks auth login." });
    expect(databricksToolOutput(item("databricks_job_run", { error: "tool call failed" }))).toEqual(
      { kind: "error", message: "tool call failed" },
    );
    expect(
      databricksToolOutput(
        item("databricks_run_get", mcp({ code: "not_found", message: "No such run." })),
      ),
    ).toEqual({ kind: "error", code: "not_found", message: "No such run." });
  });

  it("maps unknown phases and drops invalid fields", () => {
    const output = databricksToolOutput(
      item(
        "databricks_run_get",
        mcp({
          ...jobSnapshot,
          phase: "EXPLODED",
          url: "javascript:alert(1)",
          ref: { kind: "job", profile: "" },
          refresh: "sometimes",
          tasks: [
            { key: "a", phase: 7, kind: "wizard", dependsOn: "x", rowsWritten: -1 },
            { phase: "running" },
            "junk",
          ],
          taskCount: -4,
        }),
      ),
    );
    expect(output).toMatchObject({ kind: "run", run: { phase: "unknown", taskCount: 1 } });
    if (output?.kind !== "run") throw new Error("expected a run");
    expect(output.run.url).toBeUndefined();
    expect(output.run.ref).toBeUndefined();
    expect(output.run.refresh).toBeUndefined();
    expect(output.run.tasks).toEqual([
      { key: "a", phase: "unknown", dependsOn: [], external: false },
    ]);
  });

  it("bounds oversize values", () => {
    const output = databricksToolOutput(
      item(
        "databricks_job_run",
        mcp({
          ...jobSnapshot,
          message: "m".repeat(50_000),
          tasks: Array.from({ length: 500 }, (_, index) => ({
            key: `task_${index}`,
            phase: "pending",
            dependsOn: Array.from({ length: 50 }, (_, dep) => `d${dep}`),
          })),
          taskCount: 500,
        }),
      ),
    );
    if (output?.kind !== "run") throw new Error("expected a run");
    expect(output.run.tasks).toHaveLength(100);
    expect(output.run.tasks[0]?.dependsOn).toHaveLength(20);
    expect(output.run.taskCount).toBe(500);
    expect(output.run.message?.length).toBeLessThanOrEqual(2_001);

    const logs = databricksToolOutput(
      item(
        "databricks_run_logs",
        mcp({ ref: jobRef, lines: Array(1_000).fill("x"), truncated: false }),
      ),
    );
    expect(logs).toMatchObject({ kind: "logs", truncated: true });
    expect(logs?.kind === "logs" && logs.lines.length).toBe(400);
  });

  it("parses test cases and targets", () => {
    expect(
      databricksToolOutput(
        item(
          "databricks_tests_result",
          mcp({
            summary: testSnapshot.tests,
            cases: [{ nodeId: "t::a", outcome: "passed", durationSeconds: 0.2 }, { nodeId: "bad" }],
            total: 46,
          }),
        ),
      ),
    ).toMatchObject({
      kind: "test-cases",
      cases: [{ nodeId: "t::a", outcome: "passed" }],
      total: 46,
    });
    expect(
      databricksToolOutput(
        item(
          "databricks_targets_list",
          mcp({
            profile: "ncdot-dev",
            host: "adb-1",
            targets: [{ kind: "job", id: "1", name: "hr_silver_refresh", source: "bundle" }],
          }),
        ),
      ),
    ).toEqual({
      kind: "targets",
      profile: "ncdot-dev",
      host: "adb-1",
      targets: [{ kind: "job", id: "1", name: "hr_silver_refresh", source: "bundle" }],
    });
  });
});

describe("databricksToolOutputText", () => {
  it("writes a job run as text", () => {
    const output = databricksToolOutput(item("databricks_job_run", mcp(jobSnapshot)));
    if (!output) throw new Error("expected output");
    expect(databricksToolOutputText(output)).toBe(
      [
        "Status: Running",
        [
          "Tasks: 1 of 3 done",
          "- ingest_workday: Succeeded (1m 12s)",
          "- silver_layer: Running, after ingest_workday",
          "- gold_eeo_views: Pending, after silver_layer",
        ].join("\n"),
        `Open in Databricks: ${URL}`,
      ].join("\n\n"),
    );
  });

  it("lists pipeline datasets in graph layer order", () => {
    const output = databricksToolOutput(item("databricks_pipeline_update", mcp(pipelineSnapshot)));
    if (!output) throw new Error("expected output");
    expect(databricksToolOutputText(output)).toBe(
      [
        "Status: Running",
        "Stage: Running",
        [
          "Datasets:",
          "- bronze.workday_employees: Source",
          "- silver.employee_current: Running (48201 rows written, 12 dropped), after bronze.workday_employees",
          "- silver.eeo_snapshot: Pending, after silver.employee_current",
        ].join("\n"),
      ].join("\n\n"),
    );
  });

  it("writes test results as text, and item detail uses it", () => {
    const testItem = item("databricks_tests_run", mcp(testSnapshot));
    const output = databricksToolOutput(testItem);
    if (!output) throw new Error("expected output");
    const text = databricksToolOutputText(output);
    expect(text).toBe(
      [
        "Status: Failed",
        "Tests: 41 passed, 2 failed, 3 skipped, 0 errors",
        "Duration: 3m 18s",
        [
          "Failures:",
          "- tests/test_employee_current.py::test_drops_terminated (2.1s)",
          "  AssertionError: expected 0 rows",
        ].join("\n"),
        "Report: /Workspace/Users/me/.t3code/test-runs/7f3c/report.xml",
      ].join("\n\n"),
    );
    expect(turnItemOutputText(testItem)).toBe(text);
  });
});
