import {
  type DatabricksRunLogs,
  type DatabricksRunPhase,
  type DatabricksRunRef,
  type DatabricksRunSnapshot,
  type DatabricksTaskKind,
  type DatabricksTaskState,
  type DatabricksTestCase,
  type DatabricksTestOutcome,
  type DatabricksTestSummary,
  isFinalDatabricksRunPhase,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Predicate from "effect/Predicate";

// Every bound below matches `packages/contracts/src/databricksRuns.ts`. Mappers truncate; they never fail.
const MAX_TASKS = 100;
const MAX_DEPENDS_ON = 20;
const MAX_NAME = 512;
const MAX_STAGE = 64;
const MAX_MESSAGE = 2_000;
const MAX_TASK_MESSAGE = 500;
const MAX_URL = 4_096;
const MAX_LOG_LINES = 400;
const MAX_LOG_LINE = 2_000;
const MAX_ERROR_TRACE = 8_000;
const MAX_NODE_ID = 500;
const MAX_TRACEBACK = 4_000;
const MAX_FAILURES = 20;
const MAX_REPORT_PATH = 1_024;
const MAX_CASES = 2_000;
const MAX_SEEN_EVENTS = 5_000;

type Json = { readonly [key: string]: unknown };

const record = (value: unknown): Json | undefined =>
  Predicate.isObject(value) && !Array.isArray(value) ? (value as Json) : undefined;
const string = (value: unknown) => (typeof value === "string" ? value : undefined);
const array = (value: unknown): ReadonlyArray<unknown> => (Array.isArray(value) ? value : []);

export const clip = (text: string, max: number): string => {
  if (text.length <= max) return text;
  const cut = text.slice(0, max);
  // Do not leave half of a surrogate pair at the end.
  return /[\uD800-\uDBFF]$/.test(cut) ? cut.slice(0, -1) : cut;
};

const optionalText = (value: unknown, max: number) => {
  const text = string(value)?.trim();
  return text === undefined || text === "" ? undefined : clip(text, max);
};

export const isoFromEpoch = (millis: number) => DateTime.formatIso(DateTime.makeUnsafe(millis));

const isoFromMillis = (value: unknown) => {
  const millis = typeof value === "string" ? Number(value) : value;
  return typeof millis === "number" && Number.isFinite(millis) && millis > 0
    ? isoFromEpoch(millis)
    : undefined;
};

const isoFromString = (value: unknown) => {
  const text = string(value);
  const millis = text === undefined ? Number.NaN : Date.parse(text);
  return Number.isFinite(millis) ? isoFromEpoch(millis) : undefined;
};

const count = (value: unknown) => {
  const number = typeof value === "string" ? Number(value) : value;
  return typeof number === "number" && Number.isFinite(number) && number >= 0
    ? Math.floor(number)
    : undefined;
};

const httpsUrl = (value: unknown) => {
  const text = string(value);
  return text !== undefined && text.length <= MAX_URL && text.startsWith("https://")
    ? text
    : undefined;
};

const optional = <K extends string, V>(key: K, value: V | undefined) =>
  (value === undefined ? {} : { [key]: value }) as { [P in K]?: V };

const STATUS_PHASES: Readonly<Record<string, DatabricksRunPhase>> = {
  QUEUED: "queued",
  PENDING: "pending",
  RUNNING: "running",
  TERMINATING: "terminating",
  BLOCKED: "blocked",
  WAITING: "waiting_for_retry",
};

const TERMINATION_PHASES: Readonly<Record<string, DatabricksRunPhase>> = {
  SUCCESS: "succeeded",
  SUCCESS_WITH_FAILURES: "succeeded",
  CANCELED: "canceled",
  USER_CANCELED: "canceled",
  SKIPPED: "skipped",
  DISABLED: "skipped",
  EXCLUDED: "skipped",
  TIMED_OUT: "timed_out",
  TIMEDOUT: "timed_out",
};

const TERMINATION_TYPE_PHASES: Readonly<Record<string, DatabricksRunPhase>> = {
  SUCCESS: "succeeded",
  INTERNAL_ERROR: "failed",
  CLIENT_ERROR: "failed",
  CLOUD_FAILURE: "failed",
};

const LIFE_CYCLE_PHASES: Readonly<Record<string, DatabricksRunPhase>> = {
  QUEUED: "queued",
  PENDING: "pending",
  RUNNING: "running",
  TERMINATING: "terminating",
  BLOCKED: "blocked",
  WAITING_FOR_RETRY: "waiting_for_retry",
  SKIPPED: "skipped",
  INTERNAL_ERROR: "failed",
};

const RESULT_PHASES: Readonly<Record<string, DatabricksRunPhase>> = {
  SUCCESS: "succeeded",
  SUCCESS_WITH_FAILURES: "succeeded",
  FAILED: "failed",
  UPSTREAM_FAILED: "failed",
  MAXIMUM_CONCURRENT_RUNS_REACHED: "failed",
  TIMEDOUT: "timed_out",
  CANCELED: "canceled",
  UPSTREAM_CANCELED: "canceled",
  EXCLUDED: "skipped",
  DISABLED: "skipped",
};

const phaseAndStage = (
  phase: DatabricksRunPhase | undefined,
  stage: string | undefined,
): { readonly phase: DatabricksRunPhase; readonly stage?: string } => ({
  phase: phase ?? "unknown",
  ...optional("stage", stage === undefined ? undefined : clip(stage, MAX_STAGE)),
});

/** A job run or task: `status` first, then the older `state` fields. */
export const jobRunPhase = (
  value: unknown,
): { readonly phase: DatabricksRunPhase; readonly stage?: string } => {
  const run = record(value) ?? {};
  const status = record(run.status);
  const statusState = string(status?.state);
  if (statusState !== undefined) {
    if (statusState !== "TERMINATED") return phaseAndStage(STATUS_PHASES[statusState], statusState);
    const details = record(status?.termination_details);
    const code = string(details?.code);
    const type = string(details?.type);
    const phase =
      (code === undefined ? undefined : TERMINATION_PHASES[code]) ??
      (type === undefined ? undefined : TERMINATION_TYPE_PHASES[type]);
    return phaseAndStage(phase, code ?? statusState);
  }
  const state = record(run.state);
  const lifeCycle = string(state?.life_cycle_state);
  if (lifeCycle === undefined) return { phase: "unknown" };
  if (lifeCycle !== "TERMINATED") return phaseAndStage(LIFE_CYCLE_PHASES[lifeCycle], lifeCycle);
  const result = string(state?.result_state);
  return phaseAndStage(
    result === undefined ? undefined : RESULT_PHASES[result],
    result ?? lifeCycle,
  );
};

const runMessage = (run: Json, max: number) =>
  optionalText(record(record(run.status)?.termination_details)?.message, max) ??
  optionalText(record(run.state)?.state_message, max);

const TASK_KINDS: ReadonlyArray<readonly [string, DatabricksTaskKind]> = [
  ["notebook_task", "notebook"],
  ["spark_python_task", "python"],
  ["python_wheel_task", "wheel"],
  ["pipeline_task", "pipeline"],
  ["sql_task", "sql"],
  ["dbt_task", "dbt"],
  ["run_job_task", "run_job"],
];

const taskKind = (task: Json): DatabricksTaskKind =>
  TASK_KINDS.find(([field]) => task[field] !== undefined)?.[1] ?? "other";

const jobTask = (value: unknown): DatabricksTaskState | undefined => {
  const task = record(value);
  const key = optionalText(task?.task_key, MAX_NAME);
  if (task === undefined || key === undefined) return undefined;
  const dependsOn = array(task.depends_on)
    .flatMap((entry) => {
      const upstream = optionalText(record(entry)?.task_key, MAX_NAME);
      return upstream === undefined ? [] : [upstream];
    })
    .slice(0, MAX_DEPENDS_ON);
  return {
    key,
    phase: jobRunPhase(task).phase,
    kind: taskKind(task),
    dependsOn,
    ...optional("startedAt", isoFromMillis(task.start_time)),
    ...optional("endedAt", isoFromMillis(task.end_time)),
    ...optional("message", runMessage(task, MAX_TASK_MESSAGE)),
  };
};

export const mapJobRun = (input: {
  readonly ref: DatabricksRunRef;
  readonly host: string;
  readonly observedAt: string;
  readonly run: unknown;
  readonly tests?: DatabricksTestSummary | undefined;
}): DatabricksRunSnapshot => {
  const run = record(input.run) ?? {};
  const tasks = array(run.tasks).flatMap((task) => jobTask(task) ?? []);
  const { phase, stage } = jobRunPhase(run);
  const runId = "runId" in input.ref ? input.ref.runId : "";
  return {
    ref: input.ref,
    name: optionalText(run.run_name, MAX_NAME) ?? `Run ${runId}`,
    phase,
    ...optional("stage", stage),
    ...optional("message", runMessage(run, MAX_MESSAGE)),
    ...optional("startedAt", isoFromMillis(run.start_time)),
    ...optional(
      "endedAt",
      isFinalDatabricksRunPhase(phase) ? isoFromMillis(run.end_time) : undefined,
    ),
    tasks: tasks.slice(0, MAX_TASKS),
    taskCount: tasks.length,
    ...optional("url", httpsUrl(run.run_page_url)),
    host: clip(input.host, MAX_NAME),
    ...optional("tests", input.tests),
    observedAt: input.observedAt,
  };
};

const UPDATE_PHASES: Readonly<Record<string, DatabricksRunPhase>> = {
  QUEUED: "queued",
  CREATED: "queued",
  WAITING_FOR_RESOURCES: "pending",
  INITIALIZING: "running",
  RESETTING: "running",
  SETTING_UP_TABLES: "running",
  RUNNING: "running",
  STOPPING: "terminating",
  COMPLETED: "succeeded",
  FAILED: "failed",
  CANCELED: "canceled",
};

const FLOW_PHASES: Readonly<Record<string, DatabricksRunPhase>> = {
  QUEUED: "queued",
  PLANNING: "pending",
  STARTING: "pending",
  RUNNING: "running",
  IDLE: "running",
  COMPLETED: "succeeded",
  FAILED: "failed",
  SKIPPED: "skipped",
  EXCLUDED: "skipped",
  STOPPED: "canceled",
};

interface FlowNode {
  readonly dataset: string;
  readonly inputs: ReadonlyArray<string>;
  readonly phase: DatabricksRunPhase;
  readonly startedAt?: string;
  readonly endedAt?: string;
  readonly rowsWritten?: number;
  readonly rowsDropped?: number;
  readonly message?: string;
  /** Views run inside the flows that read them and report no progress of their own. */
  readonly view?: boolean;
}

/** What a poller learned from an update's event log so far. */
export interface PipelineGraph {
  readonly seen: ReadonlyArray<string>;
  /** Keyed by output dataset, in definition order. */
  readonly nodes: ReadonlyMap<string, FlowNode>;
  /** Flow name to output dataset. */
  readonly flowOutputs: ReadonlyMap<string, string>;
  readonly lastError?: string;
  readonly endedAt?: string;
}

export const EMPTY_PIPELINE_GRAPH: PipelineGraph = {
  seen: [],
  nodes: new Map(),
  flowOutputs: new Map(),
};

const eventTime = (event: Json) => {
  const millis = Date.parse(string(event.timestamp) ?? "");
  return Number.isFinite(millis) ? millis : 0;
};

// Events in one millisecond keep the control plane's order.
const eventSequence = (event: Json) => {
  const value = record(event.sequence)?.control_plane_seq_no;
  return typeof value === "number" && Number.isFinite(value) ? value : 0;
};

const eventErrorMessage = (event: Json, max: number) => {
  const exceptions = array(record(event.error)?.exceptions);
  const exception = exceptions.length === 0 ? undefined : record(exceptions[0]);
  return optionalText(exception?.message, max) ?? optionalText(event.message, max);
};

const datasetNames = (value: unknown) =>
  array(value).flatMap((entry) => {
    const name = optionalText(string(entry) ?? record(entry)?.name, MAX_NAME);
    return name === undefined ? [] : [name];
  });

const addRows = (current: number | undefined, more: number | undefined) =>
  more === undefined ? current : (current ?? 0) + more;

/** Folds new event log entries into the graph. The events API returns them newest first. */
export const applyPipelineEvents = (
  graph: PipelineGraph,
  events: ReadonlyArray<unknown>,
): PipelineGraph => {
  const seen = new Set(graph.seen);
  const fresh = events
    .flatMap((value) => {
      const event = record(value);
      const id = string(event?.id);
      return event === undefined || id === undefined || seen.has(id) ? [] : [{ id, event }];
    })
    .sort(
      (a, b) =>
        eventTime(a.event) - eventTime(b.event) || eventSequence(a.event) - eventSequence(b.event),
    );
  if (fresh.length === 0) return graph;
  const nodes = new Map(graph.nodes);
  const flowOutputs = new Map(graph.flowOutputs);
  let lastError = graph.lastError;
  let endedAt = graph.endedAt;
  for (const { id, event } of fresh) {
    seen.add(id);
    const origin = record(event.origin) ?? {};
    const details = record(event.details) ?? {};
    const flowName = optionalText(origin.flow_name, MAX_NAME);
    const at = isoFromString(event.timestamp);
    const definition = record(details.flow_definition);
    if (definition !== undefined) {
      const dataset =
        optionalText(definition.output_dataset, MAX_NAME) ??
        optionalText(origin.dataset_name, MAX_NAME) ??
        flowName;
      if (dataset === undefined) continue;
      if (flowName !== undefined) flowOutputs.set(flowName, dataset);
      // A flow that fails to resolve reports progress before its definition, under the flow name.
      const earlyKey = flowName !== undefined && flowName !== dataset ? flowName : undefined;
      const early = earlyKey === undefined ? undefined : nodes.get(earlyKey);
      if (earlyKey !== undefined) nodes.delete(earlyKey);
      const existing =
        nodes.get(dataset) ?? (early === undefined ? undefined : { ...early, dataset });
      nodes.set(dataset, {
        ...existing,
        dataset,
        inputs: datasetNames(definition.input_datasets),
        phase: existing?.phase ?? "queued",
        ...optional("view", string(definition.flow_type) === "VIEW" ? true : undefined),
      });
      continue;
    }
    const progress = record(details.flow_progress);
    if (progress !== undefined) {
      const dataset =
        (flowName === undefined ? undefined : flowOutputs.get(flowName)) ??
        optionalText(origin.dataset_name, MAX_NAME) ??
        flowName;
      if (dataset === undefined) continue;
      const existing = nodes.get(dataset) ?? { dataset, inputs: [], phase: "queued" as const };
      const status = string(progress.status);
      const phase = status === undefined ? existing.phase : (FLOW_PHASES[status] ?? "unknown");
      const quality = record(progress.data_quality);
      const final = isFinalDatabricksRunPhase(phase);
      const message = phase === "failed" ? eventErrorMessage(event, MAX_TASK_MESSAGE) : undefined;
      nodes.set(dataset, {
        ...existing,
        phase,
        ...optional(
          "startedAt",
          existing.startedAt ?? (phase === "running" || phase === "pending" ? at : undefined),
        ),
        ...optional("endedAt", final ? at : existing.endedAt),
        // Streaming flows report rows per micro-batch, so the counts add up.
        ...optional(
          "rowsWritten",
          addRows(existing.rowsWritten, count(record(progress.metrics)?.num_output_rows)),
        ),
        ...optional("rowsDropped", addRows(existing.rowsDropped, count(quality?.dropped_records))),
        ...optional("message", message ?? existing.message),
      });
      continue;
    }
    const updateState = string(record(details.update_progress)?.state);
    if (
      updateState !== undefined &&
      isFinalDatabricksRunPhase(UPDATE_PHASES[updateState] ?? "unknown")
    ) {
      endedAt = at ?? endedAt;
    }
    if (string(event.level) === "ERROR") {
      const message = eventErrorMessage(event, MAX_MESSAGE);
      const dataset = flowName === undefined ? undefined : (flowOutputs.get(flowName) ?? flowName);
      const node = dataset === undefined ? undefined : nodes.get(dataset);
      if (node !== undefined && message !== undefined) {
        nodes.set(node.dataset, { ...node, message: clip(message, MAX_TASK_MESSAGE) });
      } else if (message !== undefined) {
        lastError = message;
      }
    }
  }
  const kept = [...seen];
  return {
    seen: kept.length > MAX_SEEN_EVENTS ? kept.slice(kept.length - MAX_SEEN_EVENTS) : kept,
    nodes,
    flowOutputs,
    ...optional("lastError", lastError),
    ...optional("endedAt", endedAt),
  };
};

const refreshMode = (update: Json): NonNullable<DatabricksRunSnapshot["refresh"]> => {
  if (update.validate_only === true) return "validate_only";
  if (update.full_refresh === true) return "full_all";
  if (array(update.full_refresh_selection).length > 0) return "full_selected";
  if (array(update.refresh_selection).length > 0) return "selected";
  return "default";
};

export const pipelineUpdatePhase = (state: string | undefined) =>
  phaseAndStage(state === undefined ? undefined : UPDATE_PHASES[state], state);

export const mapPipelineUpdate = (input: {
  readonly ref: Extract<DatabricksRunRef, { readonly kind: "pipeline" }>;
  readonly host: string;
  readonly observedAt: string;
  readonly name: string | undefined;
  /** The `update` object of `GET /api/2.0/pipelines/{id}/updates/{update_id}`. */
  readonly update: unknown;
  readonly graph: PipelineGraph;
  readonly message?: string | undefined;
}): DatabricksRunSnapshot => {
  const update = record(input.update) ?? {};
  const { phase, stage } = pipelineUpdatePhase(string(update.state));
  const written = new Set(input.graph.nodes.keys());
  const externals: DatabricksTaskState[] = [];
  const externalSeen = new Set<string>();
  for (const node of input.graph.nodes.values()) {
    for (const source of node.inputs) {
      if (written.has(source) || externalSeen.has(source)) continue;
      externalSeen.add(source);
      externals.push({
        key: source,
        phase: "unknown",
        kind: "dataset",
        dependsOn: [],
        external: true,
      });
    }
  }
  // A view can only be judged by the update: on a failed update it may or may not be the cause.
  const viewPhase: DatabricksRunPhase =
    phase === "succeeded" || !isFinalDatabricksRunPhase(phase) ? phase : "unknown";
  const datasets = [...input.graph.nodes.values()].map((node): DatabricksTaskState => ({
    key: node.dataset,
    phase: node.view === true ? viewPhase : node.phase,
    kind: "dataset",
    dependsOn: node.inputs.slice(0, MAX_DEPENDS_ON),
    ...optional("startedAt", node.startedAt),
    ...optional("endedAt", node.endedAt),
    ...optional("message", node.message),
    ...optional("rowsWritten", node.rowsWritten),
    ...optional("rowsDropped", node.rowsDropped),
  }));
  const tasks = [...externals, ...datasets];
  const message = input.message ?? (phase === "failed" ? input.graph.lastError : undefined);
  return {
    ref: input.ref,
    name: clip(input.name ?? `Pipeline ${input.ref.pipelineId}`, MAX_NAME),
    phase,
    ...optional("stage", stage),
    ...optional("message", message === undefined ? undefined : clip(message, MAX_MESSAGE)),
    ...optional("startedAt", isoFromMillis(update.creation_time)),
    ...optional("endedAt", isFinalDatabricksRunPhase(phase) ? input.graph.endedAt : undefined),
    tasks: tasks.slice(0, MAX_TASKS),
    taskCount: tasks.length,
    refresh: refreshMode(update),
    url: `${input.host}/pipelines/${encodeURIComponent(input.ref.pipelineId)}/updates/${encodeURIComponent(input.ref.updateId)}`,
    host: clip(input.host, MAX_NAME),
    observedAt: input.observedAt,
  };
};

const tailLines = (text: string, maxLines: number) => {
  const lines = text.split(/\r?\n/);
  if (lines.at(-1) === "") lines.pop();
  const limit = Math.min(maxLines, MAX_LOG_LINES);
  return {
    lines: lines.slice(Math.max(0, lines.length - limit)).map((line) => clip(line, MAX_LOG_LINE)),
    truncated: lines.length > limit,
  };
};

/** `GET /api/2.2/jobs/runs/get-output` for one task run. */
export const mapJobLogs = (input: {
  readonly ref: DatabricksRunRef;
  readonly taskKey: string | undefined;
  readonly output: unknown;
  readonly maxLines: number;
}): DatabricksRunLogs => {
  const output = record(input.output) ?? {};
  const text = string(output.logs) ?? string(record(output.notebook_output)?.result) ?? "";
  const { lines, truncated } = tailLines(text, input.maxLines);
  return {
    ref: input.ref,
    ...optional("taskKey", input.taskKey === undefined ? undefined : clip(input.taskKey, MAX_NAME)),
    lines,
    truncated: truncated || output.logs_truncated === true,
    ...optional("error", optionalText(output.error, MAX_MESSAGE)),
    ...optional("errorTrace", optionalText(output.error_trace, MAX_ERROR_TRACE)),
  };
};

/** Error and warning events of one pipeline update, oldest first. */
export const mapPipelineLogs = (input: {
  readonly ref: DatabricksRunRef;
  readonly taskKey: string | undefined;
  readonly events: ReadonlyArray<unknown>;
  readonly maxLines: number;
}): DatabricksRunLogs => {
  const events = input.events
    .flatMap((value) => {
      const event = record(value);
      const level = string(event?.level);
      return event === undefined || (level !== "ERROR" && level !== "WARN") ? [] : [event];
    })
    .filter((event) => {
      if (input.taskKey === undefined) return true;
      const origin = record(event.origin);
      return origin?.flow_name === input.taskKey || origin?.dataset_name === input.taskKey;
    })
    .sort((a, b) => eventTime(a) - eventTime(b));
  const text = events
    .map((event) => {
      const origin = record(event.origin);
      const where = optionalText(origin?.flow_name, MAX_NAME) ?? "pipeline";
      return `${string(event.level)} ${where}: ${eventErrorMessage(event, MAX_LOG_LINE) ?? ""}`;
    })
    .join("\n");
  const { lines, truncated } = tailLines(text, input.maxLines);
  const lastError = [...events].reverse().find((event) => event.level === "ERROR");
  return {
    ref: input.ref,
    ...optional("taskKey", input.taskKey === undefined ? undefined : clip(input.taskKey, MAX_NAME)),
    lines,
    truncated,
    ...optional(
      "error",
      lastError === undefined ? undefined : eventErrorMessage(lastError, MAX_MESSAGE),
    ),
  };
};

const OUTCOMES: ReadonlySet<string> = new Set<DatabricksTestOutcome>([
  "passed",
  "failed",
  "skipped",
  "error",
  "xfailed",
  "xpassed",
]);

const testCase = (value: unknown): DatabricksTestCase | undefined => {
  const entry = record(value);
  const nodeId = string(entry?.nodeId);
  const outcome = string(entry?.outcome);
  if (
    entry === undefined ||
    nodeId === undefined ||
    outcome === undefined ||
    !OUTCOMES.has(outcome)
  ) {
    return undefined;
  }
  const duration = typeof entry.durationSeconds === "number" ? entry.durationSeconds : 0;
  return {
    nodeId: clip(nodeId, MAX_NODE_ID),
    outcome: outcome as DatabricksTestOutcome,
    durationSeconds: Number.isFinite(duration) && duration >= 0 ? duration : 0,
    ...optional("message", optionalText(entry.message, MAX_TASK_MESSAGE)),
    ...optional(
      "traceback",
      string(entry.traceback) === undefined
        ? undefined
        : clip(string(entry.traceback)!.slice(-MAX_TRACEBACK * 2), MAX_TRACEBACK),
    ),
  };
};

const isFailure = (entry: DatabricksTestCase) =>
  entry.outcome === "failed" || entry.outcome === "error";

/** The `summary.json` that `runner.py` writes. A value that does not parse gives `undefined`. */
export const readTestSummary = (
  value: unknown,
):
  | { readonly summary: DatabricksTestSummary; readonly cases: ReadonlyArray<DatabricksTestCase> }
  | undefined => {
  const json = record(value);
  if (json === undefined) return undefined;
  const cases = array(json.cases)
    .slice(0, MAX_CASES)
    .flatMap((entry) => testCase(entry) ?? []);
  const listedFailures = array(json.failures).flatMap((entry) => testCase(entry) ?? []);
  const failures = (listedFailures.length > 0 ? listedFailures : cases.filter(isFailure)).slice(
    0,
    MAX_FAILURES,
  );
  const duration = typeof json.durationSeconds === "number" ? json.durationSeconds : 0;
  return {
    summary: {
      passed: count(json.passed) ?? 0,
      failed: count(json.failed) ?? 0,
      skipped: count(json.skipped) ?? 0,
      errors: count(json.errors) ?? 0,
      xfailed: count(json.xfailed) ?? 0,
      durationSeconds: Number.isFinite(duration) && duration >= 0 ? duration : 0,
      failures,
      reportPath: clip(string(json.reportPath) ?? "", MAX_REPORT_PATH),
    },
    cases: [...cases.filter(isFailure), ...cases.filter((entry) => !isFailure(entry))],
  };
};
