import {
  DatabricksRunError,
  DatabricksRunLogs,
  DatabricksRunRef,
  DatabricksRunSnapshot,
  DatabricksTestCasesPage,
  DatabricksTestOutcome,
  OrchestratorMcpFailure,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as Orchestrator from "../../../orchestration-v2/Orchestrator.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const dependencies = [
  McpInvocationContext.McpInvocationContext,
  ThreadManagementService.ThreadManagementService,
  Orchestrator.OrchestratorV2,
  ProjectService.ProjectService,
];

export const DatabricksToolError = Schema.Union([OrchestratorMcpFailure, DatabricksRunError]);

const Id = TrimmedNonEmptyString.check(Schema.isMaxLength(128));
const Key = TrimmedNonEmptyString.check(Schema.isMaxLength(512));

export const DatabricksTarget = Schema.Struct({
  kind: Schema.Literals(["job", "pipeline"]),
  id: Schema.String,
  name: Schema.String,
  source: Schema.Literals(["bundle", "workspace"]),
  bundleKey: Schema.optionalKey(Schema.String),
  url: Schema.optionalKey(Schema.String),
});

export const DatabricksTargetsList = Schema.Struct({
  profile: Schema.String,
  host: Schema.String,
  targets: Schema.Array(DatabricksTarget),
});

export const DatabricksRunWaitResult = Schema.Struct({
  ...DatabricksRunSnapshot.fields,
  timedOut: Schema.Boolean.annotate({
    description:
      "True when the run had not ended at the time limit. Call databricks_run_wait again.",
  }),
});

const RefInput = Schema.Struct({
  ref: DatabricksRunRef.annotate({
    description: "The ref a start tool returned.",
  }),
});

const TargetsListTool = Tool.make("databricks_targets_list", {
  description:
    "List the Databricks jobs and pipelines you may start for this project: the project bundle's deployed resources and the extra targets in Settings. Start tools refuse other targets.",
  parameters: Schema.Struct({
    kind: Schema.optionalKey(Schema.Literals(["job", "pipeline"])),
    query: Schema.optionalKey(
      Schema.String.check(Schema.isMaxLength(200)).annotate({
        description: "Text to match in the name or bundle key.",
      }),
    ),
    limit: Schema.optionalKey(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 50 }))),
  }),
  success: DatabricksTargetsList,
  failure: DatabricksToolError,
  dependencies,
})
  .annotate(Tool.Title, "List Databricks targets")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const JobRunTool = Tool.make("databricks_job_run", {
  description:
    "Start a run of an allowed Databricks job. Returns at once with a ref. Then call databricks_run_wait instead of repeated databricks_run_get. The user may be asked to approve. After declined, do not retry.",
  parameters: Schema.Struct({
    jobId: Schema.optionalKey(Id.annotate({ description: "Pass jobId or bundleKey, not both." })),
    bundleKey: Schema.optionalKey(Key.annotate({ description: "The job's key in the bundle." })),
    jobParameters: Schema.optionalKey(
      Schema.Record(Schema.String, Schema.String).check(Schema.isMaxProperties(50)),
    ),
    onlyTasks: Schema.optionalKey(
      Schema.Array(Key).check(Schema.isMaxLength(100)).annotate({
        description: "Run only these task keys.",
      }),
    ),
    idempotencyKey: Schema.optionalKey(
      Id.annotate({ description: "Databricks starts one run per key." }),
    ),
  }),
  success: DatabricksRunSnapshot,
  failure: DatabricksToolError,
  dependencies,
})
  .annotate(Tool.Title, "Run Databricks job")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const PipelineUpdateTool = Tool.make("databricks_pipeline_update", {
  description:
    "Start an update of an allowed Databricks pipeline. Returns at once with a ref. If an update already runs, returns that update. Use full refresh only when the user asked for it. Then call databricks_run_wait instead of repeated databricks_run_get. After declined, do not retry.",
  parameters: Schema.Struct({
    pipelineId: Schema.optionalKey(
      Id.annotate({ description: "Pass pipelineId or bundleKey, not both." }),
    ),
    bundleKey: Schema.optionalKey(
      Key.annotate({ description: "The pipeline's key in the bundle." }),
    ),
    refresh: Schema.optionalKey(
      Schema.Literals([
        "default",
        "selected",
        "full_selected",
        "full_all",
        "validate_only",
      ]).annotate({
        description:
          "Default: default. full_selected and full_all drop and rebuild tables; use them only when the user asked for a full refresh.",
      }),
    ),
    tables: Schema.optionalKey(
      Schema.Array(Key).check(Schema.isMaxLength(100)).annotate({
        description: "Tables for selected and full_selected.",
      }),
    ),
  }),
  success: DatabricksRunSnapshot,
  failure: DatabricksToolError,
  dependencies,
})
  .annotate(Tool.Title, "Start Databricks pipeline update")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const TestsRunTool = Tool.make("databricks_tests_run", {
  description:
    "Copy this project's working tree to the Databricks workspace and run pytest on serverless compute. Returns at once with a ref. Then call databricks_run_wait, and read failures with databricks_tests_result (outcome failed) before you edit code. After declined, do not retry.",
  parameters: Schema.Struct({
    paths: Schema.optionalKey(
      Schema.Array(Key).check(Schema.isMaxLength(50)).annotate({
        description: "pytest paths relative to the project root. Default: pyproject testpaths.",
      }),
    ),
    keyword: Schema.optionalKey(Key.annotate({ description: "pytest -k expression." })),
    marker: Schema.optionalKey(Key.annotate({ description: "pytest -m expression." })),
    extraArgs: Schema.optionalKey(Schema.Array(Key).check(Schema.isMaxLength(20))),
    failFast: Schema.optionalKey(Schema.Boolean.annotate({ description: "pytest -x." })),
  }),
  success: DatabricksRunSnapshot,
  failure: DatabricksToolError,
  dependencies,
})
  .annotate(Tool.Title, "Run tests on Databricks")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const RunGetTool = Tool.make("databricks_run_get", {
  description:
    "Get the current state of a Databricks job run, pipeline update or test run. To wait for the end, use databricks_run_wait instead of repeated databricks_run_get.",
  parameters: RefInput,
  success: DatabricksRunSnapshot,
  failure: DatabricksToolError,
  dependencies,
})
  .annotate(Tool.Title, "Check Databricks run")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const RunWaitTool = Tool.make("databricks_run_wait", {
  description:
    "Wait until a Databricks run ends or the time limit passes, then return its state. If timedOut is true, call it again.",
  parameters: Schema.Struct({
    ...RefInput.fields,
    timeoutSeconds: Schema.optionalKey(
      Schema.Int.check(Schema.isBetween({ minimum: 10, maximum: 600 })).annotate({
        description: "Default: 300.",
      }),
    ),
  }),
  success: DatabricksRunWaitResult,
  failure: DatabricksToolError,
  dependencies,
})
  .annotate(Tool.Title, "Wait for Databricks run")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const RunLogsTool = Tool.make("databricks_run_logs", {
  description:
    "Get the output tail and error of one job task (default: the first failed task), or the error and warning events of a pipeline update.",
  parameters: Schema.Struct({
    ...RefInput.fields,
    taskKey: Schema.optionalKey(
      Key.annotate({ description: "Job task key or pipeline flow name." }),
    ),
    maxLines: Schema.optionalKey(
      Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 400 })).annotate({
        description: "Default: 100.",
      }),
    ),
  }),
  success: DatabricksRunLogs,
  failure: DatabricksToolError,
  dependencies,
})
  .annotate(Tool.Title, "Read Databricks run output")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const TestsResultTool = Tool.make("databricks_tests_result", {
  description:
    "Get test cases of a finished Databricks test run, failed and errored first. Filter with outcome and nodeIdPrefix; page with offset.",
  parameters: Schema.Struct({
    ...RefInput.fields,
    outcome: Schema.optionalKey(DatabricksTestOutcome),
    nodeIdPrefix: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(500))),
    offset: Schema.optionalKey(Schema.Int.check(Schema.isGreaterThanOrEqualTo(0))),
    limit: Schema.optionalKey(
      Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 100 })).annotate({
        description: "Default: 50.",
      }),
    ),
  }),
  success: DatabricksTestCasesPage,
  failure: DatabricksToolError,
  dependencies,
})
  .annotate(Tool.Title, "Read Databricks test results")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const RunCancelTool = Tool.make("databricks_run_cancel", {
  description:
    "Cancel a Databricks job run or test run, or stop a pipeline update. The user may be asked to approve. After declined, do not retry.",
  parameters: RefInput,
  success: DatabricksRunSnapshot,
  failure: DatabricksToolError,
  dependencies,
})
  .annotate(Tool.Title, "Cancel Databricks run")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients)
  .annotate(Tool.Destructive, true);

const RunRepairTool = Tool.make("databricks_run_repair", {
  description:
    "Run again the failed tasks of a finished job run or test run, and the tasks that depend on them. The user may be asked to approve. After declined, do not retry.",
  parameters: Schema.Struct({
    ...RefInput.fields,
    tasks: Schema.optionalKey(
      Schema.Array(Key).check(Schema.isMaxLength(100)).annotate({
        description: "Task keys to run again. Default: the failed tasks.",
      }),
    ),
  }),
  success: DatabricksRunSnapshot,
  failure: DatabricksToolError,
  dependencies,
})
  .annotate(Tool.Title, "Repair Databricks run")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const DatabricksToolkit = Toolkit.make(
  TargetsListTool,
  JobRunTool,
  PipelineUpdateTool,
  TestsRunTool,
  RunGetTool,
  RunWaitTool,
  RunLogsTool,
  TestsResultTool,
  RunCancelTool,
  RunRepairTool,
);
