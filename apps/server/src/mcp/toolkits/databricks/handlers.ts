import { DatabricksRunError } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Duration from "effect/Duration";

import * as DatabricksRuns from "../../../databricks/DatabricksRuns.ts";
import * as Orchestrator from "../../../orchestration-v2/Orchestrator.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import * as TaskFolders from "../../../workspace/TaskFolders.ts";
import * as McpClientInput from "../../McpClientInput.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { DatabricksToolkit } from "./tools.ts";

const APPROVAL_KEY = "databricks-run";
const MAX_STATE_LENGTH = 1_000;

const isFullRefresh = (plan: DatabricksRuns.StartPlan) =>
  plan.kind === "pipeline" && (plan.refresh === "full_selected" || plan.refresh === "full_all");

const listOf = (values: ReadonlyArray<string> | undefined) =>
  values === undefined || values.length === 0 ? "none" : values.join(", ");

const parametersOf = (values: Readonly<Record<string, string>> | undefined) =>
  values === undefined || Object.keys(values).length === 0
    ? "none"
    : Object.entries(values)
        .map(([key, value]) => `${key}=${value}`)
        .join(", ");

/** What the person reads before they approve: target, workspace, profile and the exact inputs. */
const approvalMessage = (plan: DatabricksRuns.StartPlan): string => {
  const where = `Workspace: ${plan.host}. Profile: ${plan.profile}.`;
  switch (plan.kind) {
    case "job":
      return `Start a run of the Databricks job ${plan.target.name} (${plan.target.id}). ${where} Parameters: ${parametersOf(plan.jobParameters)}. Only tasks: ${listOf(plan.onlyTasks)}.`;
    case "pipeline":
      return `Start a ${plan.refresh} update of the Databricks pipeline ${plan.target.name} (${plan.target.id}). ${where} Tables: ${listOf(plan.tables)}.${isFullRefresh(plan) ? " A full refresh deletes the data in the tables and builds it again." : ""}`;
    case "tests":
      return `Copy the project ${plan.projectName} to the Databricks workspace and run pytest on serverless compute. ${where} pytest arguments: ${listOf(plan.pytestArgs)}.`;
    case "cancel":
      return `Cancel the Databricks run ${plan.snapshot.name}. ${where}`;
    case "repair":
      return `Run these tasks of the Databricks run ${plan.snapshot.name} again: ${listOf(plan.tasks)}. ${where}`;
  }
};

/** An answer counts only for the request it was given for. */
const approvalState = (plan: DatabricksRuns.StartPlan): string => {
  const subject =
    plan.kind === "job"
      ? [plan.target.id, plan.jobParameters ?? {}, plan.onlyTasks ?? []]
      : plan.kind === "pipeline"
        ? [plan.target.id, plan.refresh, plan.tables ?? []]
        : plan.kind === "tests"
          ? [plan.projectName, plan.pytestArgs]
          : [plan.snapshot.ref, plan.tasks];
  return JSON.stringify([plan.kind, plan.profile, ...subject]).slice(0, MAX_STATE_LENGTH);
};

const refused = (message: string) => new DatabricksRunError({ code: "declined", message });

const DECLINED =
  "The user declined. Nothing was started. Do not retry without a new request from the user.";
const UNCONFIRMED =
  "T3 Code has no approval from the user for this request. Nothing was started. Call the tool again to ask.";
const UNAVAILABLE =
  "This client cannot ask the user to approve. Nothing was started. Ask the user to set the thread to Full access, or to start it in Databricks.";

/** The MCP result of a failure is its message, so the code goes first where clients can read it. */
const withCode = (error: DatabricksRunError) =>
  new DatabricksRunError({
    code: error.code,
    message: `${error.code}: ${error.message}`,
    ...(error.retryAfterSeconds === undefined
      ? {}
      : { retryAfterSeconds: error.retryAfterSeconds }),
  });

const make = Effect.gen(function* () {
  const runs = yield* DatabricksRuns.DatabricksRuns;
  const engine = yield* Orchestrator.OrchestratorV2;
  // The administrator's limit, fixed for the server's life as it is where turns start.
  const maxRuntimeMode = (yield* ServerSettings.ServerSettingsService).managedPolicy?.limits
    ?.maxRuntimeMode;

  const callerThread = Effect.fn("DatabricksToolkit.callerThread")(function* () {
    const scope = yield* McpInvocationContext.McpInvocationContext;
    const caller = yield* McpInvocationContext.requireThreadScope(scope, "This Databricks tool");
    return { threadId: caller.thread.threadId } satisfies DatabricksRuns.RunContext;
  });

  /** Below Full access every start, cancel and repair waits for the person; a full refresh always does. */
  const approveFor = Effect.fn("DatabricksToolkit.approveFor")(function* (
    context: DatabricksRuns.RunContext,
  ) {
    const thread = yield* engine
      .getThreadShell(context.threadId)
      .pipe(Effect.orElseSucceed(() => null));
    const fullAccess =
      thread !== null &&
      TaskFolders.projectCommandsForAgent(thread.linkOrigin, thread, maxRuntimeMode) ===
        "permitted";
    return Effect.fnUntraced(function* (plan: DatabricksRuns.StartPlan) {
      if (fullAccess && !isFullRefresh(plan)) return;
      const answer = yield* McpClientInput.askApproval({
        key: APPROVAL_KEY,
        state: approvalState(plan),
        message: approvalMessage(plan),
      });
      if (answer === "accepted") return;
      return yield* refused(
        answer === "declined"
          ? DECLINED
          : answer === "unconfirmed"
            ? UNCONFIRMED
            : answer === "unavailable"
              ? UNAVAILABLE
              : // Never read: the question is this call's answer.
                "Waiting for approval.",
      );
    });
  });

  const run = <A, R>(
    body: (context: DatabricksRuns.RunContext) => Effect.Effect<A, DatabricksRunError, R>,
  ) =>
    callerThread().pipe(Effect.flatMap((context) => body(context).pipe(Effect.mapError(withCode))));

  return {
    databricks_targets_list: McpToolAccess.reads((input) =>
      run((context) => runs.listTargets(context, input)),
    ),
    databricks_job_run: McpToolAccess.writesWithCapability((input) =>
      run((context) =>
        Effect.flatMap(approveFor(context), (approve) => runs.startJob(context, input, approve)),
      ),
    ),
    databricks_pipeline_update: McpToolAccess.writesWithCapability((input) =>
      run((context) =>
        Effect.flatMap(approveFor(context), (approve) =>
          runs.startPipeline(context, input, approve),
        ),
      ),
    ),
    databricks_tests_run: McpToolAccess.writesWithCapability((input) =>
      run((context) =>
        Effect.flatMap(approveFor(context), (approve) => runs.runTests(context, input, approve)),
      ),
    ),
    databricks_run_get: McpToolAccess.reads((input) =>
      run((context) => runs.get(context, input.ref)),
    ),
    databricks_run_wait: McpToolAccess.reads((input) =>
      run((context) =>
        runs.wait(context, input.ref, Duration.seconds(input.timeoutSeconds ?? 300)),
      ),
    ),
    databricks_run_logs: McpToolAccess.reads((input) =>
      run((context) => runs.logs(context, input)),
    ),
    databricks_tests_result: McpToolAccess.reads((input) =>
      run((context) => runs.testCases(context, input)),
    ),
    databricks_run_cancel: McpToolAccess.writesWithCapability((input) =>
      run((context) =>
        Effect.flatMap(approveFor(context), (approve) => runs.cancel(context, input.ref, approve)),
      ),
    ),
    databricks_run_repair: McpToolAccess.writesWithCapability((input) =>
      run((context) =>
        Effect.flatMap(approveFor(context), (approve) =>
          runs.repair(context, input.ref, input.tasks, approve),
        ),
      ),
    ),
  } satisfies McpToolAccess.Handlers<typeof DatabricksToolkit.tools>;
});

export const layer = McpToolAccess.toLayer(DatabricksToolkit, make);
