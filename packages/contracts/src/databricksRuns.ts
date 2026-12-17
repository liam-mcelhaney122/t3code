import * as Schema from "effect/Schema";

import { IsoDateTime, NonNegativeInt, ThreadId, TrimmedNonEmptyString } from "./baseSchemas.ts";

// Databricks job runs, pipeline updates and test runs that T3 starts and watches. Every field is
// bounded so one snapshot stays small enough to resend whole on each change.

const Id = TrimmedNonEmptyString.check(Schema.isMaxLength(128));
const Name = Schema.String.check(Schema.isMaxLength(512));

export const DatabricksRunRef = Schema.Union([
  Schema.Struct({ kind: Schema.Literal("job"), profile: Id, runId: Id }),
  Schema.Struct({
    kind: Schema.Literal("pipeline"),
    profile: Id,
    pipelineId: Id,
    updateId: Id,
  }),
  Schema.Struct({ kind: Schema.Literal("tests"), profile: Id, runId: Id, testRunId: Id }),
]);
export type DatabricksRunRef = typeof DatabricksRunRef.Type;

export const DatabricksRunPhase = Schema.Literals([
  "queued",
  "pending",
  "running",
  "terminating",
  "succeeded",
  "failed",
  "canceled",
  "timed_out",
  "skipped",
  "blocked",
  "waiting_for_retry",
  "unknown",
]);
export type DatabricksRunPhase = typeof DatabricksRunPhase.Type;

const FINAL_PHASES: ReadonlySet<DatabricksRunPhase> = new Set([
  "succeeded",
  "failed",
  "canceled",
  "timed_out",
  "skipped",
]);

export function isFinalDatabricksRunPhase(phase: DatabricksRunPhase): boolean {
  return FINAL_PHASES.has(phase);
}

export const DatabricksTaskKind = Schema.Literals([
  "notebook",
  "python",
  "wheel",
  "pipeline",
  "sql",
  "dbt",
  "run_job",
  "dataset",
  "other",
]);
export type DatabricksTaskKind = typeof DatabricksTaskKind.Type;

/** One job task, or one dataset of a pipeline update. */
export const DatabricksTaskState = Schema.Struct({
  key: Name,
  phase: DatabricksRunPhase,
  kind: Schema.optionalKey(DatabricksTaskKind),
  /** Job: upstream task keys. Pipeline: upstream dataset names. */
  dependsOn: Schema.Array(Name).check(Schema.isMaxLength(20)),
  /** Pipeline only: a dataset the pipeline reads but does not write. */
  external: Schema.optionalKey(Schema.Boolean),
  startedAt: Schema.optionalKey(IsoDateTime),
  endedAt: Schema.optionalKey(IsoDateTime),
  message: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(500))),
  rowsWritten: Schema.optionalKey(NonNegativeInt),
  rowsDropped: Schema.optionalKey(NonNegativeInt),
});
export type DatabricksTaskState = typeof DatabricksTaskState.Type;

export const DatabricksTestOutcome = Schema.Literals([
  "passed",
  "failed",
  "skipped",
  "error",
  "xfailed",
  "xpassed",
]);
export type DatabricksTestOutcome = typeof DatabricksTestOutcome.Type;

export const DatabricksTestCase = Schema.Struct({
  nodeId: Schema.String.check(Schema.isMaxLength(500)),
  outcome: DatabricksTestOutcome,
  durationSeconds: Schema.Number,
  message: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(500))),
  traceback: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(4_000))),
});
export type DatabricksTestCase = typeof DatabricksTestCase.Type;

export const DatabricksTestSummary = Schema.Struct({
  passed: NonNegativeInt,
  failed: NonNegativeInt,
  skipped: NonNegativeInt,
  errors: NonNegativeInt,
  xfailed: NonNegativeInt,
  durationSeconds: Schema.Number,
  /** Failed and errored cases first. */
  failures: Schema.Array(DatabricksTestCase).check(Schema.isMaxLength(20)),
  /** Workspace path of the full JUnit XML report. */
  reportPath: Schema.String.check(Schema.isMaxLength(1_024)),
});
export type DatabricksTestSummary = typeof DatabricksTestSummary.Type;

export const DatabricksRunSnapshot = Schema.Struct({
  ref: DatabricksRunRef,
  name: Name,
  phase: DatabricksRunPhase,
  /** Exact Databricks state, for example a pipeline update's `SETTING_UP_TABLES`. */
  stage: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(64))),
  message: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(2_000))),
  startedAt: Schema.optionalKey(IsoDateTime),
  endedAt: Schema.optionalKey(IsoDateTime),
  tasks: Schema.Array(DatabricksTaskState).check(Schema.isMaxLength(100)),
  /** True total; `tasks` holds at most 100. */
  taskCount: NonNegativeInt,
  /** Pipeline updates: the refresh mode the update was started with. */
  refresh: Schema.optionalKey(
    Schema.Literals(["default", "selected", "full_selected", "full_all", "validate_only"]),
  ),
  url: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(4_096))),
  host: Schema.String.check(Schema.isMaxLength(512)),
  tests: Schema.optionalKey(DatabricksTestSummary),
  observedAt: IsoDateTime,
});
export type DatabricksRunSnapshot = typeof DatabricksRunSnapshot.Type;

export const DatabricksRunLogs = Schema.Struct({
  ref: DatabricksRunRef,
  taskKey: Schema.optionalKey(Name),
  lines: Schema.Array(Schema.String.check(Schema.isMaxLength(2_000))).check(
    Schema.isMaxLength(400),
  ),
  truncated: Schema.Boolean,
  error: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(2_000))),
  errorTrace: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(8_000))),
});
export type DatabricksRunLogs = typeof DatabricksRunLogs.Type;

export const DatabricksTestCasesPage = Schema.Struct({
  summary: DatabricksTestSummary,
  cases: Schema.Array(DatabricksTestCase).check(Schema.isMaxLength(100)),
  total: NonNegativeInt,
});
export type DatabricksTestCasesPage = typeof DatabricksTestCasesPage.Type;

export const DATABRICKS_RUNS_WS_METHODS = {
  subscribe: "databricksRuns.subscribe",
  get: "databricksRuns.get",
  logs: "databricksRuns.logs",
  testCases: "databricksRuns.testCases",
} as const;

/** A client reads a run only through a thread it can read, so the run inherits that thread's scope. */
export const DatabricksRunTarget = Schema.Struct({ threadId: ThreadId, ref: DatabricksRunRef });
export type DatabricksRunTarget = typeof DatabricksRunTarget.Type;

export const DatabricksRunLogsInput = Schema.Struct({
  threadId: ThreadId,
  ref: DatabricksRunRef,
  taskKey: Schema.optionalKey(Name),
  maxLines: Schema.optionalKey(NonNegativeInt.check(Schema.isLessThanOrEqualTo(400))),
});
export type DatabricksRunLogsInput = typeof DatabricksRunLogsInput.Type;

export const DatabricksTestCasesInput = Schema.Struct({
  threadId: ThreadId,
  ref: DatabricksRunRef,
  outcome: Schema.optionalKey(DatabricksTestOutcome),
  nodeIdPrefix: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(500))),
  offset: Schema.optionalKey(NonNegativeInt),
  limit: Schema.optionalKey(NonNegativeInt.check(Schema.isLessThanOrEqualTo(100))),
});
export type DatabricksTestCasesInput = typeof DatabricksTestCasesInput.Type;

export const DatabricksErrorCode = Schema.Literals([
  "auth_required",
  "profile_missing",
  "target_not_allowed",
  "declined",
  "already_running",
  "databricks_error",
  "rate_limited",
  "not_found",
  "invalid_request",
]);
export type DatabricksErrorCode = typeof DatabricksErrorCode.Type;

export class DatabricksRunError extends Schema.TaggedError<DatabricksRunError>()(
  "DatabricksRunError",
  {
    code: DatabricksErrorCode,
    message: Schema.String,
    retryAfterSeconds: Schema.optionalKey(NonNegativeInt),
  },
) {}

/** The compact key `compactDynamicToolOutput` keeps on thread snapshots for Databricks tool rows. */
export const DATABRICKS_RUN_OUTPUT_KEY = "databricksRun";
