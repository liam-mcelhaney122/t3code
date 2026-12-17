import type {
  DatabricksRunPhase,
  DatabricksRunRef,
  DatabricksRunSnapshot,
  DatabricksRunLogs,
  DatabricksTestCasesPage,
  EnvironmentId,
  ScopedThreadRef,
} from "@t3tools/contracts";
import { isFinalDatabricksRunPhase } from "@t3tools/contracts";
import {
  DATABRICKS_PIPELINE_STAGES,
  databricksOutputIsFinal,
  databricksOutputRunRef,
  databricksPipelineStageLabel,
  databricksPipelineStageStep,
  databricksRunPhaseLabel,
  databricksTaskDurationSeconds,
  databricksTasksDone,
  formatDatabricksDuration,
  isDatabricksPipeline,
  parseDatabricksRunSnapshot,
  type DatabricksRunView,
  type DatabricksTaskView,
  type DatabricksTestCaseView,
  type DatabricksToolOutput,
} from "@t3tools/client-runtime/work-log/databricks-tool-output";
import {
  layoutRunGraph,
  RUN_GRAPH_NODE_HEIGHT,
  RUN_GRAPH_NODE_WIDTH,
  type RunGraphLayout,
} from "@t3tools/client-runtime/work-log/run-graph-layout";
import { ChevronRightIcon } from "lucide-react";
import { T, Var, plural, part, useGT, useMessages } from "gt-react";
import { useLayoutEffect, useRef, useState, type ReactNode } from "react";

import { useNowSecond } from "../../hooks/useNowSecond";
import { useFormattingLocale } from "~/i18n/I18nProvider";
import { observeIntersection } from "../../lib/observeIntersection";
import { cn } from "../../lib/utils";
import { databricksRunEnvironment } from "../../state/databricksRuns";
import { useEnvironmentQuery } from "../../state/query";
import { Badge } from "../ui/badge";
import { Button } from "../ui/button";
import { Collapsible, CollapsiblePanel, CollapsibleTrigger } from "../ui/collapsible";
import { Popover, PopoverPopup, PopoverTrigger } from "../ui/popover";
import { Toggle, ToggleGroup } from "../ui/toggle-group";
import { fileToolResultFrameClassName } from "./FileToolResult";
import { MarkdownTable } from "./MarkdownTable";
import {
  ToolOutputDot,
  ToolOutputEmpty,
  ToolOutputErrors,
  ToolOutputHeader,
  ToolOutputSection,
  ToolOutputStatus,
  toolOutputMonoClassName,
  type ToolOutputTone,
} from "./ToolOutputParts";

const MAX_GRAPH_FLOWS = 100;
const TABLE_MODE_NODES = 60;
const NARROW_INSPECTOR_PX = 420;
const TEST_CASE_PAGE = 50;
const LOG_LINES = 100;

interface RunContext {
  readonly environmentId: EnvironmentId;
  readonly threadRef: ScopedThreadRef;
}

function phaseTone(phase: DatabricksRunPhase): ToolOutputTone {
  switch (phase) {
    case "succeeded":
      return "success";
    case "failed":
    case "timed_out":
      return "error";
    case "canceled":
    case "blocked":
    case "waiting_for_retry":
      return "warning";
    case "running":
    case "terminating":
      return "info";
    case "queued":
    case "pending":
    case "skipped":
    case "unknown":
      return "muted";
  }
}

function useFormatCount() {
  return new Intl.NumberFormat(useFormattingLocale()).format;
}

function RunStatus({ phase }: { readonly phase: DatabricksRunPhase }) {
  const m = useMessages();
  return <ToolOutputStatus tone={phaseTone(phase)} label={databricksRunPhaseLabel(phase, m)} />;
}

function UpdatedAgoTicking({ observedAt }: { readonly observedAt: number }) {
  const now = useNowSecond();
  const seconds = Math.max(0, Math.floor((now - observedAt) / 1000));
  return (
    <T>
      Updated <Var>{seconds}</Var> s ago
    </T>
  );
}

/** Re-renders each second only while on screen. */
function UpdatedAgo({ observedAt }: { readonly observedAt: string }) {
  const ref = useRef<HTMLSpanElement>(null);
  const [visible, setVisible] = useState(false);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- subscribes to the browser's intersection observer so the clock runs only while the label is on screen
  useLayoutEffect(() => {
    const element = ref.current;
    if (!element) return;
    return observeIntersection(element, (entry) => setVisible(entry.isIntersecting));
  }, []);
  const time = Date.parse(observedAt);
  return (
    <span ref={ref} className="shrink-0 text-3xs text-muted-foreground tabular-nums">
      {visible && Number.isFinite(time) ? <UpdatedAgoTicking observedAt={time} /> : null}
    </span>
  );
}

function RunHeader(props: {
  readonly run: DatabricksRunView;
  readonly live: boolean;
  readonly context: RunContext;
  readonly children?: ReactNode;
}) {
  return (
    <ToolOutputHeader
      href={props.run.url}
      threadRef={props.context.threadRef}
      linkLabel={<T>Open in Databricks</T>}
      trailing={
        props.live && props.run.observedAt ? (
          <UpdatedAgo observedAt={props.run.observedAt} />
        ) : undefined
      }
    >
      <RunStatus phase={props.run.phase} />
      {props.children}
    </ToolOutputHeader>
  );
}

function taskDuration(entry: DatabricksTaskView, run: DatabricksRunView) {
  // A running task's duration counts up to the snapshot time, so render stays pure.
  const now = run.observedAt ? Date.parse(run.observedAt) : Number.NaN;
  const value = databricksTaskDurationSeconds(entry, now);
  return value === undefined ? "–" : formatDatabricksDuration(value);
}

function TaskBar({ run }: { readonly run: DatabricksRunView }) {
  const total = Math.max(run.taskCount, 1);
  const succeeded = run.tasks.filter((entry) => entry.phase === "succeeded").length;
  const failed = run.tasks.filter(
    (entry) => entry.phase === "failed" || entry.phase === "timed_out",
  ).length;
  const running = run.tasks.filter((entry) => phaseTone(entry.phase) === "info").length;
  return (
    <div aria-hidden className="flex h-1 overflow-hidden rounded-full bg-muted">
      <span className="bg-success" style={{ width: `${(succeeded / total) * 100}%` }} />
      <span className="bg-destructive" style={{ width: `${(failed / total) * 100}%` }} />
      <span className="bg-info" style={{ width: `${(running / total) * 100}%` }} />
    </div>
  );
}

function MoreNote({ more }: { readonly more: number }) {
  const formatCount = useFormatCount();
  if (more <= 0) return null;
  return (
    <p className="text-muted-foreground">
      <T>
        <Var>{formatCount(more)}</Var> more
      </T>
    </p>
  );
}

function RunLogs(props: { readonly runRef: DatabricksRunRef; readonly context: RunContext }) {
  const { data, error, isPending, refresh } = useEnvironmentQuery<DatabricksRunLogs, unknown>(
    databricksRunEnvironment.logs({
      environmentId: props.context.environmentId,
      input: {
        threadId: props.context.threadRef.threadId,
        ref: props.runRef,
        maxLines: LOG_LINES,
      },
    }),
  );
  if (!data) {
    return error ? (
      <ToolOutputErrors items={[error]} />
    ) : (
      <ToolOutputEmpty>
        <T>Loading output…</T>
      </ToolOutputEmpty>
    );
  }
  return (
    <div className="space-y-1.5">
      <div className="flex min-w-0 items-center gap-2 text-muted-foreground">
        <span className="min-w-0 flex-1 truncate">
          {data.taskKey ? <span className={toolOutputMonoClassName}>{data.taskKey}</span> : null}
          {data.truncated ? (
            <>
              {data.taskKey ? " · " : null}
              <T>Earlier output not shown</T>
            </>
          ) : null}
        </span>
        <Button size="xs" variant="ghost" disabled={isPending} onClick={refresh}>
          <T>Refresh</T>
        </Button>
      </div>
      {data.lines.length > 0 ? (
        <pre
          className={cn(
            "max-h-80 overflow-auto px-2.5 py-2 text-muted-foreground",
            toolOutputMonoClassName,
            fileToolResultFrameClassName,
          )}
        >
          {data.lines.join("\n")}
        </pre>
      ) : (
        <ToolOutputEmpty>
          <T>No output.</T>
        </ToolOutputEmpty>
      )}
      {data.error ? <ToolOutputErrors items={[data.error]} /> : null}
      {data.errorTrace ? (
        <pre
          className={cn(
            "max-h-60 overflow-auto px-2.5 py-2 text-muted-foreground",
            toolOutputMonoClassName,
            fileToolResultFrameClassName,
          )}
        >
          {data.errorTrace}
        </pre>
      ) : null}
    </div>
  );
}

function DisclosureSection(props: { readonly label: ReactNode; readonly children: ReactNode }) {
  const [open, setOpen] = useState(false);
  return (
    <Collapsible open={open} onOpenChange={setOpen}>
      <CollapsibleTrigger className="flex items-center gap-1 text-3xs font-medium tracking-wide text-muted-foreground/80 uppercase hover:text-foreground">
        <ChevronRightIcon aria-hidden className={cn("size-3", open && "rotate-90")} />
        {props.label}
      </CollapsibleTrigger>
      <CollapsiblePanel animate={false}>
        {open ? <div className="pt-1">{props.children}</div> : null}
      </CollapsiblePanel>
    </Collapsible>
  );
}

function JobRunView(props: {
  readonly run: DatabricksRunView;
  readonly live: boolean;
  readonly context: RunContext;
}) {
  const { run } = props;
  const done = databricksTasksDone(run);
  const runId = run.ref?.kind === "job" ? run.ref.runId : undefined;
  return (
    <>
      <RunHeader run={run} live={props.live} context={props.context}>
        {runId ? (
          <Badge size="sm" variant="outline">
            <span className="font-mono">
              <T>
                run <Var>{runId}</Var>
              </T>
            </span>
          </Badge>
        ) : null}
        {run.ref ? (
          <Badge size="sm" variant="outline">
            {run.ref.profile}
          </Badge>
        ) : null}
      </RunHeader>
      {run.message && phaseTone(run.phase) === "error" ? (
        <ToolOutputErrors items={[run.message]} />
      ) : null}
      {run.tasks.length > 0 ? (
        <ToolOutputSection
          label={
            <T>
              Tasks · <Var>{done}</Var> of <Var>{run.taskCount}</Var> done
            </T>
          }
        >
          <TaskBar run={run} />
          <ul className={cn("mt-1.5 divide-y divide-border/60", fileToolResultFrameClassName)}>
            {run.tasks.map((entry) => (
              <li key={entry.key} className="flex min-w-0 items-center gap-2 px-2.5 py-1">
                <ToolOutputDot tone={phaseTone(entry.phase)} />
                <span
                  className={cn("min-w-0 flex-1 truncate text-foreground", toolOutputMonoClassName)}
                >
                  {entry.key}
                </span>
                {entry.dependsOn.length > 0 ? (
                  <span className="min-w-0 shrink truncate text-3xs text-muted-foreground">
                    <T>
                      after <Var>{entry.dependsOn.join(", ")}</Var>
                    </T>
                  </span>
                ) : entry.kind && entry.kind !== "notebook" && entry.kind !== "other" ? (
                  <Badge size="sm" variant="outline">
                    {entry.kind}
                  </Badge>
                ) : null}
                <span className="w-14 shrink-0 text-end text-muted-foreground tabular-nums">
                  {taskDuration(entry, run)}
                </span>
              </li>
            ))}
          </ul>
          <MoreNote more={run.taskCount - run.tasks.length} />
        </ToolOutputSection>
      ) : null}
      {run.ref ? (
        <DisclosureSection label={<T>Output</T>}>
          <RunLogs key={done} runRef={run.ref} context={props.context} />
        </DisclosureSection>
      ) : null}
    </>
  );
}

function TestCount(props: {
  readonly value: number;
  readonly label: ReactNode;
  readonly className?: string | undefined;
}) {
  const formatCount = useFormatCount();
  return (
    <div className={cn("min-w-18 px-2 py-1", fileToolResultFrameClassName)}>
      <p className={cn("text-sm font-semibold tabular-nums", props.className)}>
        {formatCount(props.value)}
      </p>
      <p className="text-muted-foreground">{props.label}</p>
    </div>
  );
}

function TestFailure({ failure }: { readonly failure: DatabricksTestCaseView }) {
  const firstLine = failure.message?.split("\n", 1)[0];
  return (
    <li className="min-w-0 space-y-0.5 px-2.5 py-1.5">
      <div className="flex min-w-0 items-center gap-2">
        <ToolOutputDot tone={failure.outcome === "passed" ? "success" : "error"} />
        <span
          className={cn("min-w-0 flex-1 wrap-anywhere text-foreground", toolOutputMonoClassName)}
        >
          {failure.nodeId}
        </span>
        <span className="shrink-0 text-muted-foreground tabular-nums">
          {formatDatabricksDuration(failure.durationSeconds)}
        </span>
      </div>
      {firstLine ? <p className="wrap-anywhere text-muted-foreground">{firstLine}</p> : null}
      {failure.traceback ? (
        <DisclosureSection label={<T>Traceback</T>}>
          <pre
            className={cn(
              "max-h-60 overflow-auto px-2.5 py-2 text-muted-foreground",
              toolOutputMonoClassName,
              fileToolResultFrameClassName,
            )}
          >
            {failure.traceback}
          </pre>
        </DisclosureSection>
      ) : null}
    </li>
  );
}

function TestCases(props: { readonly runRef: DatabricksRunRef; readonly context: RunContext }) {
  const [offset, setOffset] = useState(0);
  const formatCount = useFormatCount();
  const { data, error } = useEnvironmentQuery<DatabricksTestCasesPage, unknown>(
    databricksRunEnvironment.testCases({
      environmentId: props.context.environmentId,
      input: {
        threadId: props.context.threadRef.threadId,
        ref: props.runRef,
        offset,
        limit: TEST_CASE_PAGE,
      },
    }),
  );
  if (!data) {
    return error ? (
      <ToolOutputErrors items={[error]} />
    ) : (
      <ToolOutputEmpty>
        <T>Loading test cases…</T>
      </ToolOutputEmpty>
    );
  }
  const end = offset + data.cases.length;
  return (
    <div className="space-y-1.5">
      <ul className={cn("divide-y divide-border/60", fileToolResultFrameClassName)}>
        {data.cases.map((entry) => (
          <TestFailure key={entry.nodeId} failure={entry} />
        ))}
      </ul>
      <div className="flex items-center gap-2 text-muted-foreground">
        <span className="min-w-0 flex-1">
          <T>
            <Var>{formatCount(data.cases.length === 0 ? 0 : offset + 1)}</Var>–
            <Var>{formatCount(end)}</Var> of <Var>{formatCount(data.total)}</Var>
          </T>
        </span>
        <Button
          size="xs"
          variant="ghost"
          disabled={offset === 0}
          onClick={() => setOffset(Math.max(0, offset - TEST_CASE_PAGE))}
        >
          <T>Previous</T>
        </Button>
        <Button
          size="xs"
          variant="ghost"
          disabled={end >= data.total}
          onClick={() => setOffset(offset + TEST_CASE_PAGE)}
        >
          <T>Next</T>
        </Button>
      </div>
    </div>
  );
}

function TestRunView(props: {
  readonly run: DatabricksRunView;
  readonly live: boolean;
  readonly context: RunContext;
}) {
  const { run } = props;
  const tests = run.tests;
  const formatCount = useFormatCount();
  const [showAll, setShowAll] = useState(false);
  const total = tests
    ? tests.passed + tests.failed + tests.skipped + tests.errors + tests.xfailed
    : 0;
  return (
    <>
      <RunHeader run={run} live={props.live} context={props.context}>
        <Badge size="sm" variant="outline">
          <T>serverless</T>
        </Badge>
        {tests ? (
          <Badge size="sm" variant="outline">
            <span className="font-mono">{formatDatabricksDuration(tests.durationSeconds)}</span>
          </Badge>
        ) : null}
      </RunHeader>
      {/* Failed tests fail the task, and the job message then only repeats that. */}
      {run.message &&
      phaseTone(run.phase) === "error" &&
      !(tests && tests.failed + tests.errors > 0) ? (
        <ToolOutputErrors items={[run.message]} />
      ) : null}
      {tests ? (
        <>
          <div className="flex flex-wrap gap-1.5">
            <TestCount value={tests.passed} label={<T>passed</T>} className="text-success" />
            <TestCount
              value={tests.failed}
              label={<T>failed</T>}
              className={tests.failed > 0 ? "text-destructive" : undefined}
            />
            <TestCount
              value={tests.skipped}
              label={<T>skipped</T>}
              className={tests.skipped > 0 ? "text-warning" : undefined}
            />
            <TestCount
              value={tests.errors}
              label={<T>errors</T>}
              className={tests.errors > 0 ? "text-destructive" : undefined}
            />
          </div>
          {tests.failures.length > 0 && !showAll ? (
            <ToolOutputSection label={<T>Failures</T>}>
              <ul className={cn("divide-y divide-border/60", fileToolResultFrameClassName)}>
                {tests.failures.map((failure) => (
                  <TestFailure key={failure.nodeId} failure={failure} />
                ))}
              </ul>
            </ToolOutputSection>
          ) : null}
          {run.ref && total > 0 ? (
            showAll ? (
              <ToolOutputSection label={<T>All test cases</T>}>
                <TestCases runRef={run.ref} context={props.context} />
              </ToolOutputSection>
            ) : (
              <Button size="xs" variant="outline" onClick={() => setShowAll(true)}>
                <T>Show all</T>
              </Button>
            )
          ) : null}
          <p className="wrap-anywhere text-3xs text-muted-foreground">
            {tests.reportPath ? (
              <T>
                Report: <Var>{tests.reportPath}</Var> · <Var>{formatCount(total)}</Var> cases
              </T>
            ) : (
              <T>
                <Var>{formatCount(total)}</Var> cases
              </T>
            )}
          </p>
        </>
      ) : null}
    </>
  );
}

function RefreshBadge({ refresh }: { readonly refresh: DatabricksRunView["refresh"] }) {
  switch (refresh) {
    case "full_all":
      return (
        <Badge size="sm" variant="warning">
          <T>full refresh: all tables</T>
        </Badge>
      );
    case "full_selected":
      return (
        <Badge size="sm" variant="warning">
          <T>full refresh: selected tables</T>
        </Badge>
      );
    case "selected":
      return (
        <Badge size="sm" variant="outline">
          <T>selected tables</T>
        </Badge>
      );
    case "validate_only":
      return (
        <Badge size="sm" variant="outline">
          <T>validate only</T>
        </Badge>
      );
    default:
      return null;
  }
}

function StageSteps({ run }: { readonly run: DatabricksRunView }) {
  const m = useMessages();
  const step = databricksPipelineStageStep(run.stage);
  if (step < 0) {
    return run.stage ? (
      <p className="text-muted-foreground">{databricksPipelineStageLabel(run.stage, m)}</p>
    ) : null;
  }
  const final = isFinalDatabricksRunPhase(run.phase);
  return (
    <ol className="flex flex-wrap items-center gap-y-1 text-muted-foreground">
      {DATABRICKS_PIPELINE_STAGES.map((stage, index) => {
        const tone: ToolOutputTone =
          index < step || (index === step && final && run.phase === "succeeded")
            ? "success"
            : index === step
              ? final
                ? phaseTone(run.phase)
                : "info"
              : "muted";
        return (
          <li key={stage} className="flex items-center">
            {index > 0 ? <span aria-hidden className="mx-1.5 h-px w-4 bg-border" /> : null}
            <span
              className={cn(
                "inline-flex items-center gap-1.5",
                index === step && "font-medium text-foreground",
              )}
              aria-current={index === step ? "step" : undefined}
            >
              <ToolOutputDot tone={tone} />
              {index === step && step === 4
                ? databricksPipelineStageLabel(run.stage ?? stage, m)
                : databricksPipelineStageLabel(stage, m)}
            </span>
          </li>
        );
      })}
    </ol>
  );
}

function splitDatasetName(name: string) {
  const dot = name.lastIndexOf(".");
  return dot > 0 && dot < name.length - 1
    ? { schema: name.slice(0, dot), table: name.slice(dot + 1) }
    : { schema: undefined, table: name };
}

// Dataset names in one pipeline often share a prefix, so keep both ends of a long name.
const NODE_LABEL_CHARS = 11;
function nodeLabel(table: string) {
  if (table.length <= NODE_LABEL_CHARS) return table;
  const tail = Math.ceil((NODE_LABEL_CHARS - 1) / 2) + 1;
  return `${table.slice(0, NODE_LABEL_CHARS - 1 - tail)}…${table.slice(-tail)}`;
}

const layoutCache = new Map<string, RunGraphLayout>();

// State frames rebuild the tasks; the layout depends only on the node and edge sets.
function graphLayout(tasks: ReadonlyArray<DatabricksTaskView>): RunGraphLayout {
  const nodes = tasks.map((entry) => ({ id: entry.key, external: entry.external }));
  const edges = tasks.flatMap((entry) => entry.dependsOn.map((from) => ({ from, to: entry.key })));
  const key = JSON.stringify([nodes, edges]);
  const cached = layoutCache.get(key);
  if (cached) return cached;
  const layout = layoutRunGraph(nodes, edges);
  if (layoutCache.size >= 20) layoutCache.clear();
  layoutCache.set(key, layout);
  return layout;
}

function NodeDetails({ entry }: { readonly entry: DatabricksTaskView }) {
  const m = useMessages();
  const formatCount = useFormatCount();
  return (
    <div className="space-y-1.5 text-xs">
      <p className={cn("wrap-anywhere font-medium text-foreground", toolOutputMonoClassName)}>
        {entry.key}
      </p>
      {entry.external ? (
        <p className="text-muted-foreground">
          <T>A source outside the pipeline.</T>
        </p>
      ) : (
        <>
          <ToolOutputStatus
            tone={phaseTone(entry.phase)}
            label={databricksRunPhaseLabel(entry.phase, m)}
          />
          <dl className="grid grid-cols-[auto_1fr] gap-x-3 gap-y-0.5">
            <dt className="text-muted-foreground">
              <T>Rows written</T>
            </dt>
            <dd className="tabular-nums">
              {entry.rowsWritten === undefined ? "–" : formatCount(entry.rowsWritten)}
            </dd>
            <dt className="text-muted-foreground">
              <T>Rows dropped</T>
            </dt>
            <dd className={cn("tabular-nums", entry.rowsDropped ? "text-warning" : undefined)}>
              {entry.rowsDropped === undefined ? "–" : formatCount(entry.rowsDropped)}
            </dd>
          </dl>
          {entry.message ? (
            <p className="wrap-anywhere text-muted-foreground">{entry.message}</p>
          ) : null}
        </>
      )}
    </div>
  );
}

function GraphNode(props: {
  readonly entry: DatabricksTaskView;
  readonly x: number;
  readonly y: number;
}) {
  const m = useMessages();
  const formatCount = useFormatCount();
  const { entry } = props;
  const { schema, table } = splitDatasetName(entry.key);
  const running = phaseTone(entry.phase) === "info" && !entry.external;
  const detail = entry.external
    ? null
    : entry.rowsWritten !== undefined
      ? formatCount(entry.rowsWritten)
      : databricksRunPhaseLabel(entry.phase, m);
  return (
    <Popover>
      <PopoverTrigger
        render={
          <button
            type="button"
            className={cn(
              "absolute flex flex-col justify-center gap-0.5 overflow-hidden rounded-md border bg-background px-2 text-start outline-none hover:bg-accent/50 focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-inset",
              entry.external
                ? "border-dashed border-border text-muted-foreground"
                : running
                  ? "border-info"
                  : "border-border",
            )}
            style={{
              left: props.x,
              top: props.y,
              width: RUN_GRAPH_NODE_WIDTH,
              height: RUN_GRAPH_NODE_HEIGHT,
            }}
          />
        }
      >
        <span className="flex min-w-0 items-center gap-1.5">
          {entry.external ? null : <ToolOutputDot tone={phaseTone(entry.phase)} />}
          <span className={cn("min-w-0 truncate", toolOutputMonoClassName, "whitespace-nowrap")}>
            {nodeLabel(table)}
          </span>
        </span>
        <span className="truncate text-3xs text-muted-foreground">
          {entry.external ? (
            schema ? (
              <T>
                <Var>{schema}</Var> · source
              </T>
            ) : (
              <T>source</T>
            )
          ) : (
            <>
              {schema ? `${schema} · ` : null}
              {entry.rowsWritten !== undefined ? (
                <T>
                  <Var>{detail}</Var> rows
                </T>
              ) : (
                detail
              )}
              {entry.rowsDropped ? (
                <span className="text-warning"> · {formatCount(entry.rowsDropped)} ▾</span>
              ) : null}
            </>
          )}
        </span>
      </PopoverTrigger>
      <PopoverPopup width="sm" padding="compact">
        <NodeDetails entry={entry} />
      </PopoverPopup>
    </Popover>
  );
}

function PipelineGraph(props: {
  readonly tasks: ReadonlyArray<DatabricksTaskView>;
  readonly flows: number;
  readonly sources: number;
}) {
  const gt = useGT();
  const layout = graphLayout(props.tasks);
  const byKey = new Map(props.tasks.map((entry) => [entry.key, entry]));
  const label = gt`${plural(
    { count: props.flows },
    {
      one: part`Pipeline graph: ${{ count: props.flows }} flow, ${{ sources: props.sources }} sources, ${{ edges: layout.edges.length }} links`,
      other: part`Pipeline graph: ${{ count: props.flows }} flows, ${{ sources: props.sources }} sources, ${{ edges: layout.edges.length }} links`,
    },
  )}`;
  return (
    <div className={cn("overflow-x-auto p-2", fileToolResultFrameClassName)}>
      <div className="relative" style={{ width: layout.width, height: layout.height }}>
        <svg
          role="img"
          aria-label={label}
          width={layout.width}
          height={layout.height}
          className="absolute inset-0"
        >
          {layout.edges.map((edge) => {
            const target = byKey.get(edge.to);
            const active = target !== undefined && phaseTone(target.phase) === "info";
            const bend = Math.max(8, (edge.x2 - edge.x1) / 2);
            const tipX = edge.x2 - 1;
            return (
              <g
                key={`${edge.from}>${edge.to}`}
                className={active ? "stroke-info" : "stroke-muted-foreground/40"}
                fill="none"
                strokeWidth={1.2}
              >
                <path
                  d={`M${edge.x1} ${edge.y1} C${edge.x1 + bend} ${edge.y1} ${tipX - bend} ${edge.y2} ${tipX} ${edge.y2}`}
                />
                <path
                  d={`M${tipX - 5} ${edge.y2 - 3} L${tipX} ${edge.y2} L${tipX - 5} ${edge.y2 + 3}`}
                />
              </g>
            );
          })}
        </svg>
        {layout.nodes.map((node) => {
          const entry = byKey.get(node.id) ?? {
            key: node.id,
            phase: "unknown" as const,
            dependsOn: [],
            external: true,
          };
          return <GraphNode key={node.id} entry={entry} x={node.x} y={node.y} />;
        })}
      </div>
    </div>
  );
}

function PipelineTable({ tasks }: { readonly tasks: ReadonlyArray<DatabricksTaskView> }) {
  const m = useMessages();
  const formatCount = useFormatCount();
  const ordered = graphLayout(tasks).nodes.flatMap((node) => {
    const entry = tasks.find((task) => task.key === node.id);
    return entry && !entry.external ? [entry] : [];
  });
  return (
    <div className={cn("overflow-x-auto", fileToolResultFrameClassName)}>
      <MarkdownTable className="w-full border-collapse text-xs tabular-nums">
        <thead>
          <tr className="border-b border-border/70">
            <th className="px-2.5 py-1.5 text-start font-medium">
              <T>Flow</T>
            </th>
            <th className="px-2.5 py-1.5 text-start font-medium">
              <T>State</T>
            </th>
            <th className="px-2.5 py-1.5 text-end font-medium">
              <T>Rows written</T>
            </th>
            <th className="px-2.5 py-1.5 text-end font-medium">
              <T>Rows dropped</T>
            </th>
            <th className="px-2.5 py-1.5 text-start font-medium">
              <T>After</T>
            </th>
          </tr>
        </thead>
        <tbody className="bg-background/60">
          {ordered.map((entry) => (
            <tr key={entry.key} className="border-b border-border/40 last:border-b-0">
              <td className={cn("px-2.5 py-1 align-top", toolOutputMonoClassName)}>{entry.key}</td>
              <td className="px-2.5 py-1 align-top whitespace-nowrap">
                {databricksRunPhaseLabel(entry.phase, m)}
              </td>
              <td className="px-2.5 py-1 text-end align-top">
                {entry.rowsWritten === undefined ? "–" : formatCount(entry.rowsWritten)}
              </td>
              <td
                className={cn(
                  "px-2.5 py-1 text-end align-top",
                  entry.rowsDropped ? "text-warning" : undefined,
                )}
              >
                {entry.rowsDropped === undefined ? "–" : formatCount(entry.rowsDropped)}
              </td>
              <td
                className={cn(
                  "px-2.5 py-1 align-top text-muted-foreground",
                  toolOutputMonoClassName,
                )}
              >
                {entry.dependsOn.join(", ")}
              </td>
            </tr>
          ))}
        </tbody>
      </MarkdownTable>
    </div>
  );
}

function PipelineView(props: {
  readonly run: DatabricksRunView;
  readonly live: boolean;
  readonly context: RunContext;
}) {
  const { run } = props;
  const gt = useGT();
  const [mode, setMode] = useState<"graph" | "table" | null>(null);
  const [narrow, setNarrow] = useState(false);
  const keys = new Set(run.tasks.map((entry) => entry.key));
  const flows = run.tasks.filter((entry) => !entry.external).length;
  const sources = new Set([
    ...run.tasks.filter((entry) => entry.external).map((entry) => entry.key),
    ...run.tasks.flatMap((entry) => entry.dependsOn.filter((input) => !keys.has(input))),
  ]).size;
  const graphAllowed = flows <= MAX_GRAPH_FLOWS;
  const shown = !graphAllowed
    ? "table"
    : (mode ?? (narrow || flows + sources > TABLE_MODE_NODES ? "table" : "graph"));
  const messages = [
    ...(run.message && phaseTone(run.phase) === "error" ? [run.message] : []),
    ...run.tasks.flatMap((entry) => (entry.message ? [`${entry.key}: ${entry.message}`] : [])),
  ];
  return (
    <>
      <RunHeader run={run} live={props.live} context={props.context}>
        <RefreshBadge refresh={run.refresh} />
      </RunHeader>
      <StageSteps run={run} />
      {run.tasks.length > 0 ? (
        <div
          ref={(element) => {
            if (element && element.clientWidth > 0 && element.clientWidth < NARROW_INSPECTOR_PX) {
              setNarrow(true);
            }
          }}
        >
          <ToolOutputSection
            label={gt`${plural(
              { count: flows },
              {
                one: part`${{ count: flows }} flow · ${{ sources }} sources`,
                other: part`${{ count: flows }} flows · ${{ sources }} sources`,
              },
            )}`}
            action={
              graphAllowed ? (
                <ToggleGroup
                  aria-label={gt`Pipeline view`}
                  value={[shown]}
                  onValueChange={(next) => {
                    const value = next[0];
                    if (value === "graph" || value === "table") setMode(value);
                  }}
                >
                  <Toggle value="graph">
                    <T>Graph</T>
                  </Toggle>
                  <Toggle value="table">
                    <T>Table</T>
                  </Toggle>
                </ToggleGroup>
              ) : undefined
            }
          >
            {shown === "graph" ? (
              <>
                <PipelineGraph tasks={run.tasks} flows={flows} sources={sources} />
                <p className="text-3xs text-muted-foreground">
                  <T>
                    Select a node to see its rows and messages. Sources outside the pipeline have
                    dashed borders.
                  </T>
                </p>
              </>
            ) : (
              <PipelineTable tasks={run.tasks} />
            )}
            <MoreNote more={run.taskCount - run.tasks.length} />
          </ToolOutputSection>
        </div>
      ) : null}
      <ToolOutputErrors items={messages} />
    </>
  );
}

function RunView(props: {
  readonly run: DatabricksRunView;
  readonly live: boolean;
  readonly context: RunContext;
}) {
  if (props.run.tests || props.run.ref?.kind === "tests") return <TestRunView {...props} />;
  if (isDatabricksPipeline(props.run)) return <PipelineView {...props} />;
  return <JobRunView {...props} />;
}

function errorHint(code: string | undefined) {
  switch (code) {
    case "auth_required":
      return <T>Sign in with the Databricks CLI on the host, then try again.</T>;
    case "profile_missing":
      return <T>The Databricks CLI profile is missing on the host.</T>;
    case "target_not_allowed":
      return <T>This job or pipeline is not in the project's allowed list.</T>;
    case "rate_limited":
      return <T>Databricks limited the request rate. Try again later.</T>;
    default:
      return null;
  }
}

function StaticOutput(props: {
  readonly output: Exclude<DatabricksToolOutput, { kind: "run" | "compact" }>;
  readonly context: RunContext;
}) {
  const gt = useGT();
  const { output } = props;
  switch (output.kind) {
    case "logs":
      return (
        <div className="space-y-1.5">
          {output.taskKey || output.truncated ? (
            <p className="text-muted-foreground">
              {output.taskKey ? (
                <span className={toolOutputMonoClassName}>{output.taskKey}</span>
              ) : null}
              {output.truncated ? (
                <>
                  {output.taskKey ? " · " : null}
                  <T>Earlier output not shown</T>
                </>
              ) : null}
            </p>
          ) : null}
          {output.lines.length > 0 ? (
            <pre
              className={cn(
                "max-h-80 overflow-auto px-2.5 py-2 text-muted-foreground",
                toolOutputMonoClassName,
                fileToolResultFrameClassName,
              )}
            >
              {output.lines.join("\n")}
            </pre>
          ) : (
            <ToolOutputEmpty>
              <T>No output.</T>
            </ToolOutputEmpty>
          )}
          {output.error ? <ToolOutputErrors items={[output.error]} /> : null}
          {output.errorTrace ? (
            <pre
              className={cn(
                "max-h-60 overflow-auto px-2.5 py-2 text-muted-foreground",
                toolOutputMonoClassName,
                fileToolResultFrameClassName,
              )}
            >
              {output.errorTrace}
            </pre>
          ) : null}
        </div>
      );
    case "test-cases":
      return output.cases.length > 0 ? (
        <>
          <ul className={cn("divide-y divide-border/60", fileToolResultFrameClassName)}>
            {output.cases.map((entry) => (
              <TestFailure key={entry.nodeId} failure={entry} />
            ))}
          </ul>
          <MoreNote more={output.total - output.cases.length} />
        </>
      ) : (
        <ToolOutputEmpty>
          <T>No test cases.</T>
        </ToolOutputEmpty>
      );
    case "targets":
      return output.targets.length > 0 ? (
        <>
          {output.profile ? (
            <p className="flex items-center gap-2">
              <Badge size="sm" variant="outline">
                {output.profile}
              </Badge>
              {output.host ? (
                <span
                  className={cn("min-w-0 truncate text-muted-foreground", toolOutputMonoClassName)}
                >
                  {output.host}
                </span>
              ) : null}
            </p>
          ) : null}
          <ul className={cn("divide-y divide-border/60", fileToolResultFrameClassName)}>
            {output.targets.map((target) => (
              <li key={`${target.kind}:${target.id}`} className="min-w-0 px-2.5 py-1.5">
                <ToolOutputHeader
                  href={target.url}
                  threadRef={props.context.threadRef}
                  linkLabel={<T>Open in Databricks</T>}
                >
                  <Badge size="sm" variant="outline">
                    {target.kind}
                  </Badge>
                  <span className="min-w-0 truncate font-medium text-foreground">
                    {target.name}
                  </span>
                  <span
                    className={cn(
                      "min-w-0 truncate text-muted-foreground",
                      toolOutputMonoClassName,
                    )}
                  >
                    {target.id}
                  </span>
                </ToolOutputHeader>
              </li>
            ))}
          </ul>
        </>
      ) : (
        <ToolOutputEmpty>
          <T>No allowed jobs or pipelines.</T>
        </ToolOutputEmpty>
      );
    case "error":
      return (
        <>
          <ToolOutputErrors items={[output.message || gt`Databricks returned an error.`]} />
          {errorHint(output.code) ? (
            <p className="text-muted-foreground">{errorHint(output.code)}</p>
          ) : null}
        </>
      );
  }
}

function useLiveRun(
  output: DatabricksToolOutput,
  context: RunContext,
  enabled: boolean,
): DatabricksRunView | undefined {
  const ref =
    enabled && !databricksOutputIsFinal(output) ? databricksOutputRunRef(output) : undefined;
  const { data } = useEnvironmentQuery<DatabricksRunSnapshot, unknown>(
    ref
      ? databricksRunEnvironment.run({
          environmentId: context.environmentId,
          input: { threadId: context.threadRef.threadId, ref },
        })
      : null,
  );
  return data ? parseDatabricksRunSnapshot(data) : undefined;
}

/** The body of an expanded Databricks tool row. A run that is not final updates live. */
export function DatabricksRunOutputView(props: {
  readonly output: DatabricksToolOutput;
  readonly environmentId: EnvironmentId;
  readonly threadRef: ScopedThreadRef;
  /** False where the client cannot call RPC, such as guest links. */
  readonly live: boolean;
}) {
  const m = useMessages();
  const { output } = props;
  const context = { environmentId: props.environmentId, threadRef: props.threadRef };
  const liveRun = useLiveRun(output, context, props.live);
  const run = liveRun ?? (output.kind === "run" ? output.run : undefined);
  return (
    <div
      className="space-y-2 font-sans text-xs text-foreground"
      data-databricks-output={output.kind}
    >
      {run ? (
        <>
          {output.kind === "run" &&
          output.timedOut === true &&
          !isFinalDatabricksRunPhase(run.phase) ? (
            <ToolOutputEmpty>
              <T>The wait timed out. The run is still active.</T>
            </ToolOutputEmpty>
          ) : null}
          <RunView
            run={run}
            live={liveRun !== undefined && !isFinalDatabricksRunPhase(run.phase)}
            context={context}
          />
        </>
      ) : output.kind === "compact" ? (
        <ToolOutputHeader
          href={output.url}
          threadRef={props.threadRef}
          linkLabel={<T>Open in Databricks</T>}
        >
          <ToolOutputStatus
            tone={phaseTone(output.phase)}
            label={databricksRunPhaseLabel(output.phase, m)}
          />
          {output.name ? (
            <span className={cn("min-w-0 truncate text-muted-foreground", toolOutputMonoClassName)}>
              {output.name}
            </span>
          ) : null}
        </ToolOutputHeader>
      ) : output.kind === "run" ? null : (
        <StaticOutput output={output} context={context} />
      )}
    </div>
  );
}
