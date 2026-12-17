import { describe, expect, it } from "@effect/vitest";

import {
  applyPipelineEvents,
  EMPTY_PIPELINE_GRAPH,
  jobRunPhase,
  mapJobRun,
  mapPipelineUpdate,
  readTestSummary,
} from "./databricksMappers.ts";

const host = "https://adb-1.azuredatabricks.net";
const observedAt = "2026-01-01T00:00:00.000Z";

describe("jobRunPhase", () => {
  it.each([
    [{ status: { state: "RUNNING" } }, "running", "RUNNING"],
    [
      { status: { state: "TERMINATED", termination_details: { code: "SUCCESS" } } },
      "succeeded",
      "SUCCESS",
    ],
    [
      {
        status: {
          state: "TERMINATED",
          termination_details: { code: "DRIVER_ERROR", type: "CLIENT_ERROR" },
        },
      },
      "failed",
      "DRIVER_ERROR",
    ],
    // `status` wins over the older `state` fields when both are present.
    [
      {
        status: { state: "QUEUED" },
        state: { life_cycle_state: "TERMINATED", result_state: "SUCCESS" },
      },
      "queued",
      "QUEUED",
    ],
    [
      { state: { life_cycle_state: "TERMINATED", result_state: "TIMEDOUT" } },
      "timed_out",
      "TIMEDOUT",
    ],
    [{ status: { state: "NEW_STATE_2030" } }, "unknown", "NEW_STATE_2030"],
    [
      { status: { state: "TERMINATED", termination_details: { code: "NEW_CODE" } } },
      "unknown",
      "NEW_CODE",
    ],
  ])("maps %j", (run, phase, stage) => {
    expect(jobRunPhase(run)).toEqual({ phase, stage });
  });
});

describe("mapJobRun", () => {
  it("keeps task dependencies and enforces the contract bounds", () => {
    const tasks = Array.from({ length: 130 }, (_, index) => ({
      task_key: `task_${index}`,
      depends_on: Array.from({ length: 30 }, (_, upstream) => ({ task_key: `up_${upstream}` })),
      notebook_task: {},
      status: { state: "PENDING" },
    }));
    const snapshot = mapJobRun({
      ref: { kind: "job", profile: "dev", runId: "7" },
      host,
      observedAt,
      run: {
        run_name: "x".repeat(900),
        run_page_url: "javascript:alert(1)",
        status: {
          state: "TERMINATED",
          termination_details: {
            code: "RUN_EXECUTION_ERROR",
            type: "CLIENT_ERROR",
            message: "m".repeat(5_000),
          },
        },
        tasks,
      },
    });
    expect(snapshot.name).toHaveLength(512);
    expect(snapshot.message).toHaveLength(2_000);
    expect(snapshot.url).toBeUndefined();
    expect(snapshot.tasks).toHaveLength(100);
    expect(snapshot.taskCount).toBe(130);
    expect(snapshot.tasks[0]).toMatchObject({ key: "task_0", kind: "notebook", phase: "pending" });
    expect(snapshot.tasks[0]!.dependsOn).toHaveLength(20);
  });
});

describe("pipeline graph", () => {
  const events = [
    {
      id: "1",
      timestamp: "2026-01-01T00:00:01Z",
      origin: { update_id: "u1", flow_name: "silver_flow" },
      event_type: "flow_definition",
      details: {
        flow_definition: { output_dataset: "silver", input_datasets: ["bronze", "raw.orders"] },
      },
    },
    {
      id: "2",
      timestamp: "2026-01-01T00:00:02Z",
      origin: { update_id: "u1", flow_name: "bronze" },
      event_type: "flow_definition",
      details: { flow_definition: { output_dataset: "bronze", input_datasets: ["raw.events"] } },
    },
    {
      id: "3",
      timestamp: "2026-01-01T00:00:05Z",
      origin: { update_id: "u1", flow_name: "silver_flow" },
      event_type: "flow_progress",
      details: {
        flow_progress: {
          status: "COMPLETED",
          metrics: { num_output_rows: 40 },
          data_quality: { dropped_records: 2 },
        },
      },
    },
    {
      id: "4",
      timestamp: "2026-01-01T00:00:06Z",
      origin: { update_id: "u1", flow_name: "bronze" },
      event_type: "flow_progress",
      details: { flow_progress: { status: "SOMETHING_NEW" } },
    },
  ];

  it("builds datasets from flow definitions and marks inputs no flow writes as external", () => {
    const graph = applyPipelineEvents(EMPTY_PIPELINE_GRAPH, events);
    // A second poll that returns the same events changes nothing.
    expect(applyPipelineEvents(graph, events)).toBe(graph);
    const snapshot = mapPipelineUpdate({
      ref: { kind: "pipeline", profile: "dev", pipelineId: "p1", updateId: "u1" },
      host,
      observedAt,
      name: "Sales",
      update: { state: "SETTING_UP_TABLES", creation_time: 1_767_225_600_000, full_refresh: true },
      graph,
    });
    expect(snapshot).toMatchObject({
      phase: "running",
      stage: "SETTING_UP_TABLES",
      refresh: "full_all",
    });
    expect(snapshot.tasks).toEqual([
      { key: "raw.orders", phase: "unknown", kind: "dataset", dependsOn: [], external: true },
      { key: "raw.events", phase: "unknown", kind: "dataset", dependsOn: [], external: true },
      {
        key: "silver",
        phase: "succeeded",
        kind: "dataset",
        dependsOn: ["bronze", "raw.orders"],
        endedAt: "2026-01-01T00:00:05.000Z",
        rowsWritten: 40,
        rowsDropped: 2,
      },
      { key: "bronze", phase: "unknown", kind: "dataset", dependsOn: ["raw.events"] },
    ]);
  });

  it("gives views, which report no progress, the phase of the update", () => {
    // Shapes follow a live event log: view flows have flow_type VIEW and no flow_progress.
    const graph = applyPipelineEvents(EMPTY_PIPELINE_GRAPH, [
      {
        id: "v",
        timestamp: "2026-12-17T02:26:50Z",
        origin: { update_id: "u1", flow_name: "orders_state" },
        details: {
          flow_definition: {
            output_dataset: "orders_state",
            input_datasets: [],
            flow_type: "VIEW",
          },
        },
      },
    ]);
    const viewPhase = (state: string) =>
      mapPipelineUpdate({
        ref: { kind: "pipeline", profile: "dev", pipelineId: "p1", updateId: "u1" },
        host,
        observedAt,
        name: "Sales",
        update: { state },
        graph,
      }).tasks[0]?.phase;
    expect(viewPhase("RUNNING")).toBe("running");
    expect(viewPhase("COMPLETED")).toBe("succeeded");
    expect(viewPhase("FAILED")).toBe("unknown");
  });

  it("merges progress that arrives before its flow definition, in sequence order", () => {
    // Shapes follow a live event log: a flow that fails to resolve reports progress first.
    const at = "2026-12-16T10:14:00.368Z";
    const live = [
      {
        id: "b",
        timestamp: at,
        sequence: { control_plane_seq_no: 2 },
        origin: { update_id: "u1", flow_name: "orders_source" },
        details: { flow_progress: { status: "FAILED" } },
        error: { exceptions: [{ message: "[TABLE_OR_VIEW_NOT_FOUND] dev.raw.orders" }] },
      },
      {
        id: "a",
        timestamp: at,
        sequence: { control_plane_seq_no: 1 },
        origin: { update_id: "u1", flow_name: "orders_source" },
        details: { flow_progress: { status: "STARTING" } },
      },
      {
        id: "c",
        timestamp: "2026-12-16T10:14:00.719Z",
        origin: { update_id: "u1", flow_name: "orders_source" },
        details: {
          flow_definition: {
            output_dataset: "dev.silver.orders",
            input_datasets: ["dev.raw.orders"],
          },
        },
      },
    ];
    const graph = applyPipelineEvents(EMPTY_PIPELINE_GRAPH, live);
    expect([...graph.nodes.keys()]).toEqual(["dev.silver.orders"]);
    expect(graph.nodes.get("dev.silver.orders")).toMatchObject({
      phase: "failed",
      inputs: ["dev.raw.orders"],
      message: "[TABLE_OR_VIEW_NOT_FOUND] dev.raw.orders",
    });
  });

  it("maps an unknown update state to unknown and keeps the raw value", () => {
    const snapshot = mapPipelineUpdate({
      ref: { kind: "pipeline", profile: "dev", pipelineId: "p1", updateId: "u1" },
      host,
      observedAt,
      name: undefined,
      update: { state: "WARMING_UP" },
      graph: EMPTY_PIPELINE_GRAPH,
    });
    expect(snapshot).toMatchObject({ phase: "unknown", stage: "WARMING_UP", name: "Pipeline p1" });
  });
});

describe("readTestSummary", () => {
  it("puts failures first and bounds lists and text", () => {
    const parsed = readTestSummary({
      passed: 1,
      failed: 1,
      skipped: 0,
      errors: 0,
      xfailed: 0,
      durationSeconds: 3.5,
      reportPath: "/Workspace/Users/a/.t3code/test-runs/x/results/junit.xml",
      cases: [
        { nodeId: "tests/test_a.py::ok", outcome: "passed", durationSeconds: 1 },
        {
          nodeId: "tests/test_a.py::bad",
          outcome: "failed",
          durationSeconds: 2,
          message: "e".repeat(900),
        },
        { nodeId: "tests/test_a.py::odd", outcome: "exploded", durationSeconds: 1 },
      ],
    });
    expect(parsed?.cases.map((entry) => entry.nodeId)).toEqual([
      "tests/test_a.py::bad",
      "tests/test_a.py::ok",
    ]);
    expect(parsed?.summary.failures).toHaveLength(1);
    expect(parsed?.summary.failures[0]?.message).toHaveLength(500);
    expect(readTestSummary("not json")).toBeUndefined();
  });
});
