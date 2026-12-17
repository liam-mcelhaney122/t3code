import {
  DATABRICKS_RUN_OUTPUT_KEY,
  isFinalDatabricksRunPhase,
  type DatabricksErrorCode,
  type DatabricksRunPhase,
  type DatabricksRunRef,
  type DatabricksTaskKind,
  type DatabricksTestOutcome,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import { MCP_APP_OUTPUT_KEY } from "@t3tools/shared/mcpApp";
import { resolveT3McpToolId } from "@t3tools/shared/t3McpToolPresentation";
import { mSource, msg, part, plural } from "gt-i18n";
import type { M } from "gt-i18n";

import { layoutRunGraph } from "./runGraphLayout.ts";

const DATABRICKS_TOOL_NAMES = [
  "databricks_targets_list",
  "databricks_job_run",
  "databricks_pipeline_update",
  "databricks_tests_run",
  "databricks_run_get",
  "databricks_run_wait",
  "databricks_run_logs",
  "databricks_tests_result",
  "databricks_run_cancel",
  "databricks_run_repair",
] as const;
export type DatabricksToolName = (typeof DATABRICKS_TOOL_NAMES)[number];

export type DatabricksRefreshMode =
  | "default"
  | "selected"
  | "full_selected"
  | "full_all"
  | "validate_only";

export interface DatabricksTaskView {
  readonly key: string;
  readonly phase: DatabricksRunPhase;
  readonly kind?: DatabricksTaskKind;
  readonly dependsOn: ReadonlyArray<string>;
  readonly external: boolean;
  readonly startedAt?: string;
  readonly endedAt?: string;
  readonly message?: string;
  readonly rowsWritten?: number;
  readonly rowsDropped?: number;
}

export interface DatabricksTestCaseView {
  readonly nodeId: string;
  readonly outcome: DatabricksTestOutcome;
  readonly durationSeconds: number;
  readonly message?: string;
  readonly traceback?: string;
}

export interface DatabricksTestSummaryView {
  readonly passed: number;
  readonly failed: number;
  readonly skipped: number;
  readonly errors: number;
  readonly xfailed: number;
  readonly durationSeconds: number;
  readonly failures: ReadonlyArray<DatabricksTestCaseView>;
  readonly reportPath?: string;
}

/** A run snapshot as the client reads it. Every field is checked; `ref` is absent when invalid. */
export interface DatabricksRunView {
  readonly ref?: DatabricksRunRef;
  readonly name: string;
  readonly phase: DatabricksRunPhase;
  readonly stage?: string;
  readonly message?: string;
  readonly startedAt?: string;
  readonly endedAt?: string;
  readonly tasks: ReadonlyArray<DatabricksTaskView>;
  readonly taskCount: number;
  readonly refresh?: DatabricksRefreshMode;
  readonly url?: string;
  readonly host?: string;
  readonly tests?: DatabricksTestSummaryView;
  readonly observedAt?: string;
}

export interface DatabricksTargetView {
  readonly kind: string;
  readonly id: string;
  readonly name: string;
  readonly source?: string;
  readonly bundleKey?: string;
  readonly url?: string;
}

export type DatabricksToolOutput =
  | {
      readonly kind: "run";
      readonly tool: DatabricksToolName;
      readonly run: DatabricksRunView;
      readonly timedOut?: boolean;
    }
  | {
      /** The thread snapshot keeps only this; the full output loads when the row opens. */
      readonly kind: "compact";
      readonly tool: DatabricksToolName;
      readonly ref?: DatabricksRunRef;
      readonly phase: DatabricksRunPhase;
      readonly name: string;
      readonly url?: string;
    }
  | {
      readonly kind: "logs";
      readonly ref?: DatabricksRunRef;
      readonly taskKey?: string;
      readonly lines: ReadonlyArray<string>;
      readonly truncated: boolean;
      readonly error?: string;
      readonly errorTrace?: string;
    }
  | {
      readonly kind: "test-cases";
      readonly summary?: DatabricksTestSummaryView;
      readonly cases: ReadonlyArray<DatabricksTestCaseView>;
      readonly total: number;
    }
  | {
      readonly kind: "targets";
      readonly profile?: string;
      readonly host?: string;
      readonly targets: ReadonlyArray<DatabricksTargetView>;
    }
  | { readonly kind: "error"; readonly code?: DatabricksErrorCode; readonly message: string };

const MAX_TEXT_LENGTH = 20_000;
const MAX_LIST_LENGTH = 100;
const MAX_LOG_LINES = 400;
const MAX_DEPENDENCIES = 20;

const PHASES: ReadonlySet<string> = new Set<DatabricksRunPhase>([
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
const TASK_KINDS: ReadonlySet<string> = new Set<DatabricksTaskKind>([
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
const OUTCOMES: ReadonlySet<string> = new Set<DatabricksTestOutcome>([
  "passed",
  "failed",
  "skipped",
  "error",
  "xfailed",
  "xpassed",
]);
const REFRESH_MODES: ReadonlySet<string> = new Set<DatabricksRefreshMode>([
  "default",
  "selected",
  "full_selected",
  "full_all",
  "validate_only",
]);
const ERROR_CODES: ReadonlySet<string> = new Set<DatabricksErrorCode>([
  "auth_required",
  "profile_missing",
  "target_not_allowed",
  "declined",
  "already_running",
  "databricks_error",
  "rate_limited",
  "not_found",
]);
const TOOL_NAMES: ReadonlySet<string> = new Set<string>(DATABRICKS_TOOL_NAMES);

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function clip(value: string, maxLength: number): string {
  return value.length > maxLength ? `${value.slice(0, maxLength)}…` : value;
}

function text(value: unknown, maxLength = MAX_TEXT_LENGTH): string | undefined {
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  return trimmed ? clip(trimmed, maxLength) : undefined;
}

/** Keeps leading whitespace, which tracebacks and log lines need. */
function rawText(value: unknown, maxLength = MAX_TEXT_LENGTH): string | undefined {
  if (typeof value !== "string" || !value.trim()) return undefined;
  return clip(value.trimEnd(), maxLength);
}

function list(value: unknown, maxLength = MAX_LIST_LENGTH): ReadonlyArray<unknown> {
  return Array.isArray(value) ? value.slice(0, maxLength) : [];
}

function count(value: unknown): number | undefined {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : undefined;
}

function seconds(value: unknown): number {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : 0;
}

function isoTime(value: unknown): string | undefined {
  const raw = text(value, 64);
  return raw !== undefined && !Number.isNaN(Date.parse(raw)) ? raw : undefined;
}

function phase(value: unknown): DatabricksRunPhase {
  return typeof value === "string" && PHASES.has(value) ? (value as DatabricksRunPhase) : "unknown";
}

function httpUrl(value: unknown): string | undefined {
  if (typeof value !== "string" || value.length > 4096) return undefined;
  try {
    const url = new URL(value);
    return url.protocol === "https:" || url.protocol === "http:" ? url.href : undefined;
  } catch {
    return undefined;
  }
}

function optional<K extends string, V>(key: K, value: V | undefined) {
  return (value === undefined ? {} : { [key]: value }) as Partial<Record<K, V>>;
}

function parseJson(value: string): unknown {
  try {
    return JSON.parse(value);
  } catch {
    return undefined;
  }
}

function blocksText(value: unknown): string | undefined {
  if (typeof value === "string") return value;
  if (!Array.isArray(value)) return undefined;
  const parts = value.flatMap((block) =>
    isRecord(block) && block.type === "text" && typeof block.text === "string" ? [block.text] : [],
  );
  return parts.length > 0 ? parts.join("\n") : undefined;
}

function errorOf(data: Record<string, unknown> | undefined, fallback: string | undefined) {
  const code =
    typeof data?.code === "string" && ERROR_CODES.has(data.code)
      ? (data.code as DatabricksErrorCode)
      : undefined;
  return {
    kind: "error" as const,
    ...optional("code", code),
    message: text(data?.message, 2_000) ?? text(fallback, 2_000) ?? "",
  };
}

type ToolResult =
  | { readonly data: Record<string, unknown> }
  | Extract<DatabricksToolOutput, { kind: "error" }>;

function readResult(value: unknown): ToolResult | undefined {
  if (isRecord(value) && ("content" in value || "structuredContent" in value)) {
    const structured = isRecord(value.structuredContent) ? value.structuredContent : undefined;
    if (value.isError === true) return errorOf(structured, blocksText(value.content));
    if (structured && Object.keys(structured).length > 0) return { data: structured };
    return readResult(value.content);
  }
  if (isRecord(value)) {
    const keys = Object.keys(value);
    // Codex records a failed MCP call as `{ error }`, with any partial result beside it.
    if (
      typeof value.error === "string" &&
      keys.every((key) => key === "error" || key === "result")
    ) {
      const parsed = parseJson(value.error);
      return errorOf(isRecord(parsed) ? parsed : undefined, value.error);
    }
    return { data: value };
  }
  const raw = blocksText(value);
  const parsed = raw === undefined ? undefined : parseJson(raw.trim());
  return isRecord(parsed) ? { data: parsed } : undefined;
}

function id(value: unknown): string | undefined {
  return text(value, 128);
}

function runRef(value: unknown): DatabricksRunRef | undefined {
  if (!isRecord(value)) return undefined;
  const profile = id(value.profile);
  if (!profile) return undefined;
  if (value.kind === "job") {
    const runId = id(value.runId);
    return runId ? { kind: "job", profile, runId } : undefined;
  }
  if (value.kind === "pipeline") {
    const pipelineId = id(value.pipelineId);
    const updateId = id(value.updateId);
    return pipelineId && updateId ? { kind: "pipeline", profile, pipelineId, updateId } : undefined;
  }
  if (value.kind === "tests") {
    const runId = id(value.runId);
    const testRunId = id(value.testRunId);
    return runId && testRunId ? { kind: "tests", profile, runId, testRunId } : undefined;
  }
  return undefined;
}

function task(value: unknown): DatabricksTaskView | undefined {
  if (!isRecord(value)) return undefined;
  const key = text(value.key, 512);
  if (!key) return undefined;
  return {
    key,
    phase: phase(value.phase),
    ...optional(
      "kind",
      typeof value.kind === "string" && TASK_KINDS.has(value.kind)
        ? (value.kind as DatabricksTaskKind)
        : undefined,
    ),
    dependsOn: list(value.dependsOn, MAX_DEPENDENCIES).flatMap((entry) => text(entry, 512) ?? []),
    external: value.external === true,
    ...optional("startedAt", isoTime(value.startedAt)),
    ...optional("endedAt", isoTime(value.endedAt)),
    ...optional("message", text(value.message, 500)),
    ...optional("rowsWritten", count(value.rowsWritten)),
    ...optional("rowsDropped", count(value.rowsDropped)),
  };
}

function testCase(value: unknown): DatabricksTestCaseView | undefined {
  if (!isRecord(value)) return undefined;
  const nodeId = text(value.nodeId, 500);
  if (!nodeId || typeof value.outcome !== "string" || !OUTCOMES.has(value.outcome)) {
    return undefined;
  }
  return {
    nodeId,
    outcome: value.outcome as DatabricksTestOutcome,
    durationSeconds: seconds(value.durationSeconds),
    ...optional("message", text(value.message, 500)),
    ...optional("traceback", rawText(value.traceback, 4_000)),
  };
}

function testSummary(value: unknown): DatabricksTestSummaryView | undefined {
  if (!isRecord(value)) return undefined;
  return {
    passed: count(value.passed) ?? 0,
    failed: count(value.failed) ?? 0,
    skipped: count(value.skipped) ?? 0,
    errors: count(value.errors) ?? 0,
    xfailed: count(value.xfailed) ?? 0,
    durationSeconds: seconds(value.durationSeconds),
    failures: list(value.failures).flatMap((entry) => testCase(entry) ?? []),
    ...optional("reportPath", text(value.reportPath, 1_024)),
  };
}

export function parseDatabricksRunSnapshot(data: unknown): DatabricksRunView | undefined {
  if (!isRecord(data) || (!("phase" in data) && !("ref" in data))) return undefined;
  const tasks = list(data.tasks).flatMap((entry) => task(entry) ?? []);
  return {
    ...optional("ref", runRef(data.ref)),
    name: text(data.name, 512) ?? "",
    phase: phase(data.phase),
    ...optional("stage", text(data.stage, 64)),
    ...optional("message", text(data.message, 2_000)),
    ...optional("startedAt", isoTime(data.startedAt)),
    ...optional("endedAt", isoTime(data.endedAt)),
    tasks,
    taskCount: Math.max(count(data.taskCount) ?? 0, tasks.length),
    ...optional(
      "refresh",
      typeof data.refresh === "string" && REFRESH_MODES.has(data.refresh)
        ? (data.refresh as DatabricksRefreshMode)
        : undefined,
    ),
    ...optional("url", httpUrl(data.url)),
    ...optional("host", text(data.host, 512)),
    ...optional("tests", testSummary(data.tests)),
    ...optional("observedAt", isoTime(data.observedAt)),
  };
}

function parseData(
  tool: DatabricksToolName,
  data: Record<string, unknown>,
): DatabricksToolOutput | undefined {
  if (
    typeof data.code === "string" &&
    ERROR_CODES.has(data.code) &&
    !("phase" in data) &&
    !("lines" in data)
  ) {
    return errorOf(data, undefined);
  }
  switch (tool) {
    case "databricks_targets_list":
      return {
        kind: "targets",
        ...optional("profile", text(data.profile, 128)),
        ...optional("host", text(data.host, 512)),
        targets: list(data.targets).flatMap((entry) => {
          if (!isRecord(entry)) return [];
          const targetId = id(entry.id);
          if (!targetId) return [];
          return [
            {
              kind: text(entry.kind, 32) ?? "other",
              id: targetId,
              name: text(entry.name, 512) ?? targetId,
              ...optional("source", text(entry.source, 64)),
              ...optional("bundleKey", text(entry.bundleKey, 512)),
              ...optional("url", httpUrl(entry.url)),
            },
          ];
        }),
      };
    case "databricks_run_logs": {
      const allLines = Array.isArray(data.lines) ? data.lines : [];
      const lines = allLines
        .slice(0, MAX_LOG_LINES)
        .map((line) => (typeof line === "string" ? clip(line, 2_000) : ""));
      return {
        kind: "logs",
        ...optional("ref", runRef(data.ref)),
        ...optional("taskKey", text(data.taskKey, 512)),
        lines,
        truncated: data.truncated === true || allLines.length > lines.length,
        ...optional("error", text(data.error, 2_000)),
        ...optional("errorTrace", rawText(data.errorTrace, 8_000)),
      };
    }
    case "databricks_tests_result": {
      const cases = list(data.cases).flatMap((entry) => testCase(entry) ?? []);
      return {
        kind: "test-cases",
        ...optional("summary", testSummary(data.summary)),
        cases,
        total: Math.max(count(data.total) ?? 0, cases.length),
      };
    }
    default: {
      const run = parseDatabricksRunSnapshot(data);
      if (!run) return undefined;
      return {
        kind: "run",
        tool,
        run,
        ...optional("timedOut", typeof data.timedOut === "boolean" ? data.timedOut : undefined),
      };
    }
  }
}

/** The Databricks tool a turn item called, or undefined for any other tool. */
export function databricksToolName(item: OrchestrationV2TurnItem): DatabricksToolName | undefined {
  if (item.type !== "dynamic_tool") return undefined;
  const name = resolveT3McpToolId(item.toolName);
  return name !== null && TOOL_NAMES.has(name) ? (name as DatabricksToolName) : undefined;
}

function compactOutput(
  tool: DatabricksToolName,
  output: unknown,
): DatabricksToolOutput | undefined {
  const compact = isRecord(output) ? output[DATABRICKS_RUN_OUTPUT_KEY] : undefined;
  if (!isRecord(compact)) return undefined;
  return {
    kind: "compact",
    tool,
    ...optional("ref", runRef(compact.ref)),
    phase: phase(compact.phase),
    name: text(compact.name, 512) ?? "",
    ...optional("url", httpUrl(compact.url)),
  };
}

/** Parses a Databricks tool item's output, full or compact. Never throws. */
export function databricksToolOutput(
  item: OrchestrationV2TurnItem,
): DatabricksToolOutput | undefined {
  if (item.type !== "dynamic_tool") return undefined;
  const tool = databricksToolName(item);
  if (!tool) return undefined;
  const output = item.output;
  if (item.outputOmitted === true) return compactOutput(tool, output);
  const raw =
    isRecord(output) && MCP_APP_OUTPUT_KEY in output && "result" in output ? output.result : output;
  if (raw === undefined || raw === null) return undefined;
  const result = readResult(raw);
  if (!result) return undefined;
  if ("kind" in result) return result;
  return parseData(tool, result.data) ?? compactOutput(tool, result.data);
}

/** The run a Databricks output names, for a live subscription. */
export function databricksOutputRunRef(output: DatabricksToolOutput): DatabricksRunRef | undefined {
  if (output.kind === "run") return output.run.ref;
  if (output.kind === "compact" || output.kind === "logs") return output.ref;
  return undefined;
}

export function databricksOutputIsFinal(output: DatabricksToolOutput): boolean {
  if (output.kind === "run") return isFinalDatabricksRunPhase(output.run.phase);
  if (output.kind === "compact") return isFinalDatabricksRunPhase(output.phase);
  return true;
}

export function databricksRunPhaseLabel(value: DatabricksRunPhase, resolve: M): string {
  switch (value) {
    case "queued":
      return resolve(msg({ context: "Databricks run status" })`Queued`);
    case "pending":
      return resolve(msg({ context: "Databricks run status" })`Pending`);
    case "running":
      return resolve(msg({ context: "Databricks run status" })`Running`);
    case "terminating":
      return resolve(msg({ context: "Databricks run status" })`Stopping`);
    case "succeeded":
      return resolve(msg({ context: "Databricks run status" })`Succeeded`);
    case "failed":
      return resolve(msg({ context: "Databricks run status" })`Failed`);
    case "canceled":
      return resolve(msg({ context: "Databricks run status" })`Canceled`);
    case "timed_out":
      return resolve(msg({ context: "Databricks run status" })`Timed out`);
    case "skipped":
      return resolve(msg({ context: "Databricks run status" })`Skipped`);
    case "blocked":
      return resolve(msg({ context: "Databricks run status" })`Blocked`);
    case "waiting_for_retry":
      return resolve(msg({ context: "Databricks run status" })`Waiting for retry`);
    case "unknown":
      return resolve(msg({ context: "Databricks run status" })`Unknown`);
  }
}

export const DATABRICKS_PIPELINE_STAGES = [
  "QUEUED",
  "INITIALIZING",
  "SETTING_UP_TABLES",
  "RUNNING",
  "COMPLETED",
] as const;

/** A pipeline update state. An unknown value shows as Databricks sends it. */
export function databricksPipelineStageLabel(stage: string, resolve: M): string {
  switch (stage) {
    case "CREATED":
    case "WAITING_FOR_RESOURCES":
    case "QUEUED":
      return resolve(msg({ context: "Databricks run status" })`Queued`);
    case "INITIALIZING":
    case "RESETTING":
      return resolve(msg({ context: "Databricks run status" })`Initializing`);
    case "SETTING_UP_TABLES":
      return resolve(msg({ context: "Databricks run status" })`Setting up tables`);
    case "RUNNING":
      return resolve(msg({ context: "Databricks run status" })`Running`);
    case "STOPPING":
      return resolve(msg({ context: "Databricks run status" })`Stopping`);
    case "COMPLETED":
      return resolve(msg({ context: "Databricks run status" })`Completed`);
    case "FAILED":
      return resolve(msg({ context: "Databricks run status" })`Failed`);
    case "CANCELED":
      return resolve(msg({ context: "Databricks run status" })`Canceled`);
    default:
      return stage;
  }
}

/** The step of `DATABRICKS_PIPELINE_STAGES` a stage belongs to, or -1. */
export function databricksPipelineStageStep(stage: string | undefined): number {
  switch (stage) {
    case "CREATED":
    case "WAITING_FOR_RESOURCES":
    case "QUEUED":
      return 0;
    case "INITIALIZING":
    case "RESETTING":
      return 1;
    case "SETTING_UP_TABLES":
      return 2;
    case "RUNNING":
    case "STOPPING":
      return 3;
    case "COMPLETED":
    case "FAILED":
    case "CANCELED":
      return 4;
    default:
      return -1;
  }
}

export function databricksTaskDurationSeconds(
  entry: { readonly startedAt?: string; readonly endedAt?: string },
  now: number,
): number | undefined {
  if (!entry.startedAt) return undefined;
  const start = Date.parse(entry.startedAt);
  const end = entry.endedAt ? Date.parse(entry.endedAt) : now;
  return Number.isFinite(start) && Number.isFinite(end) && end >= start
    ? (end - start) / 1000
    : undefined;
}

/** "1m 12s" style. Under ten seconds keeps one decimal. */
export function formatDatabricksDuration(totalSeconds: number): string {
  if (totalSeconds < 10) return `${Math.round(totalSeconds * 10) / 10}s`;
  const whole = Math.round(totalSeconds);
  const hours = Math.floor(whole / 3600);
  const minutes = Math.floor((whole % 3600) / 60);
  const rest = whole % 60;
  if (hours > 0) return `${hours}h ${String(minutes).padStart(2, "0")}m`;
  return minutes > 0 ? `${minutes}m ${String(rest).padStart(2, "0")}s` : `${rest}s`;
}

export function isDatabricksPipeline(run: DatabricksRunView): boolean {
  return run.ref?.kind === "pipeline" || run.tasks.some((entry) => entry.kind === "dataset");
}

export function databricksTasksDone(run: DatabricksRunView): number {
  return run.tasks.filter((entry) => !entry.external && isFinalDatabricksRunPhase(entry.phase))
    .length;
}

/** Datasets in graph layer order, for text and the table view. */
function databricksTasksInLayerOrder(
  tasks: ReadonlyArray<DatabricksTaskView>,
): ReadonlyArray<DatabricksTaskView> {
  const layout = layoutRunGraph(
    tasks.map((entry) => ({ id: entry.key, external: entry.external })),
    tasks.flatMap((entry) => entry.dependsOn.map((from) => ({ from, to: entry.key }))),
  );
  const byKey = new Map(tasks.map((entry) => [entry.key, entry]));
  return layout.nodes.flatMap((node) => byKey.get(node.id) ?? []);
}

function openLine(url: string | undefined, resolve: M): string | undefined {
  return url ? resolve(msg`Open in Databricks: ${{ url }}`) : undefined;
}

function statusLine(value: DatabricksRunPhase, resolve: M): string {
  return resolve(msg`Status: ${{ status: databricksRunPhaseLabel(value, resolve) }}`);
}

function taskLine(entry: DatabricksTaskView, resolve: M): string {
  const status = entry.external
    ? resolve(msg({ context: "Databricks pipeline dataset" })`Source`)
    : databricksRunPhaseLabel(entry.phase, resolve);
  const details: Array<string> = [];
  const duration = entry.endedAt ? databricksTaskDurationSeconds(entry, 0) : undefined;
  if (duration !== undefined) details.push(formatDatabricksDuration(duration));
  if (entry.rowsWritten !== undefined) {
    details.push(
      resolve(
        msg`${plural(
          { count: entry.rowsWritten },
          {
            one: part`${{ count: entry.rowsWritten }} row written`,
            other: part`${{ count: entry.rowsWritten }} rows written`,
          },
        )}`,
      ),
    );
  }
  if (entry.rowsDropped) {
    details.push(resolve(msg`${{ count: entry.rowsDropped }} dropped`));
  }
  const after =
    entry.dependsOn.length > 0
      ? resolve(msg`after ${{ inputs: entry.dependsOn.join(", ") }}`)
      : undefined;
  return [
    `- ${entry.key}: ${status}`,
    details.length > 0 ? ` (${details.join(", ")})` : "",
    after ? `, ${after}` : "",
  ].join("");
}

function failureLines(failure: DatabricksTestCaseView): string {
  const head = `- ${failure.nodeId} (${formatDatabricksDuration(failure.durationSeconds)})`;
  const first = failure.message?.split("\n", 1)[0];
  return first ? `${head}\n  ${first}` : head;
}

function moreLine(more: number, resolve: M): string | undefined {
  return more > 0 ? resolve(msg`${{ count: more }} more`) : undefined;
}

function runText(
  output: Extract<DatabricksToolOutput, { kind: "run" }>,
  resolve: M,
): Array<string | undefined> {
  const { run } = output;
  const parts: Array<string | undefined> = [statusLine(run.phase, resolve)];
  if (output.timedOut === true && !isFinalDatabricksRunPhase(run.phase)) {
    parts.push(resolve(msg("The wait timed out. The run is still active.")));
  }
  if (run.stage && isDatabricksPipeline(run)) {
    parts.push(resolve(msg`Stage: ${{ stage: databricksPipelineStageLabel(run.stage, resolve) }}`));
  }
  if (run.message) parts.push(run.message);
  if (run.tests) {
    const tests = run.tests;
    parts.push(
      resolve(
        msg`Tests: ${{ passed: tests.passed }} passed, ${{ failed: tests.failed }} failed, ${{ skipped: tests.skipped }} skipped, ${{ errors: tests.errors }} errors`,
      ),
      resolve(msg`Duration: ${{ duration: formatDatabricksDuration(tests.durationSeconds) }}`),
      tests.failures.length > 0
        ? [resolve(msg("Failures:")), ...tests.failures.map(failureLines)].join("\n")
        : undefined,
      tests.reportPath ? resolve(msg`Report: ${{ path: tests.reportPath }}`) : undefined,
    );
  } else if (run.tasks.length > 0) {
    const pipeline = isDatabricksPipeline(run);
    const tasks = pipeline ? databricksTasksInLayerOrder(run.tasks) : run.tasks;
    const heading = pipeline
      ? resolve(msg("Datasets:"))
      : resolve(
          msg`Tasks: ${{ done: databricksTasksDone(run) }} of ${{ total: run.taskCount }} done`,
        );
    parts.push(
      [
        heading,
        ...tasks.map((entry) => taskLine(entry, resolve)),
        moreLine(run.taskCount - run.tasks.length, resolve),
      ]
        .filter(Boolean)
        .join("\n"),
    );
  }
  parts.push(openLine(run.url, resolve));
  return parts;
}

/** Plain text for clients that show tool output as text. */
/**
 * The run a Databricks tool item reports in a final phase, as a key. A settled turn keeps the
 * last such item per run visible as a card, so the result stays on screen.
 */
export function databricksFinalRunKey(item: OrchestrationV2TurnItem): string | undefined {
  const output = databricksToolOutput(item);
  const run =
    output?.kind === "run"
      ? { ref: output.run.ref, phase: output.run.phase }
      : output?.kind === "compact"
        ? { ref: output.ref, phase: output.phase }
        : undefined;
  if (run?.ref === undefined || !isFinalDatabricksRunPhase(run.phase)) return undefined;
  const { ref } = run;
  const id = ref.kind === "pipeline" ? `${ref.pipelineId}/${ref.updateId}` : ref.runId;
  return `${ref.kind}:${ref.profile}:${id}`;
}

export function databricksToolOutputText(
  output: DatabricksToolOutput,
  resolve: M = mSource,
): string {
  let parts: Array<string | undefined>;
  switch (output.kind) {
    case "run":
      parts = runText(output, resolve);
      break;
    case "compact":
      parts = [
        output.name || undefined,
        statusLine(output.phase, resolve),
        openLine(output.url, resolve),
      ];
      break;
    case "logs":
      parts = [
        output.taskKey ? resolve(msg`Task: ${{ task: output.taskKey }}`) : undefined,
        output.truncated ? resolve(msg("Earlier output not shown.")) : undefined,
        output.lines.length > 0 ? output.lines.join("\n") : resolve(msg("No output.")),
        output.error ? resolve(msg`Error: ${{ error: output.error }}`) : undefined,
        output.errorTrace,
      ];
      break;
    case "test-cases":
      parts = [
        output.cases.length > 0
          ? output.cases
              .map(
                (entry) =>
                  `- ${entry.outcome} ${entry.nodeId} (${formatDatabricksDuration(entry.durationSeconds)})`,
              )
              .join("\n")
          : resolve(msg("No test cases.")),
        moreLine(output.total - output.cases.length, resolve),
      ];
      break;
    case "targets":
      parts = [
        output.profile ? resolve(msg`Profile: ${{ profile: output.profile }}`) : undefined,
        output.targets.length > 0
          ? output.targets
              .map((target) => `- ${target.kind} ${target.name} (${target.id})`)
              .join("\n")
          : resolve(msg("No allowed jobs or pipelines.")),
      ];
      break;
    case "error":
      parts = [
        output.message
          ? resolve(msg`Error: ${{ error: output.message }}`)
          : resolve(msg("Databricks returned an error.")),
      ];
      break;
  }
  return parts.filter((entry): entry is string => Boolean(entry)).join("\n\n");
}
