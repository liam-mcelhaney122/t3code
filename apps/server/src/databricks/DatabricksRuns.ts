import {
  DatabricksRunError,
  type DatabricksRunLogs,
  type DatabricksRunLogsInput,
  type DatabricksRunRef,
  type DatabricksRunSnapshot,
  type DatabricksRunTarget,
  type DatabricksTestCase,
  type DatabricksTestCasesInput,
  type DatabricksTestCasesPage,
  type DatabricksTestSummary,
  isFinalDatabricksRunPhase,
  type ThreadId,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Predicate from "effect/Predicate";
import * as PubSub from "effect/PubSub";
import * as Semaphore from "effect/Semaphore";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Stream from "effect/Stream";

import * as ProcessRunner from "../processRunner.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as DatabricksApi from "./DatabricksApi.ts";
import * as DatabricksAuth from "./DatabricksAuth.ts";
import {
  applyPipelineEvents,
  clip,
  EMPTY_PIPELINE_GRAPH,
  isoFromEpoch,
  mapJobLogs,
  mapJobRun,
  mapPipelineLogs,
  mapPipelineUpdate,
  type PipelineGraph,
  pipelineUpdatePhase,
  readTestSummary,
} from "./databricksMappers.ts";
import * as DatabricksProjects from "./DatabricksProjects.ts";
import {
  type DatabricksTarget,
  type DatabricksTargetKind,
  type DeployedResource,
  parseBundleResources,
  resolveTargets,
} from "./databricksTargets.ts";
import {
  type PytestInput,
  pytestArgs,
  RUNNER_SCRIPT,
  RUNNER_TAG,
  RUNNER_TASK_KEY,
  runnerDependencies,
  runnerJobName,
  runnerJobSettings,
  TEST_RUN_RETENTION_MS,
  testRunId,
  testRunStartedAt,
} from "./databricksTestRunner.ts";

const MAX_POLLERS = 20;
const IDLE_STOP_MS = 2 * 60_000;
const FRAME_INTERVAL = "2 seconds";
const MAX_FINAL_SNAPSHOTS = 200;
const MAX_TEST_RESULTS = 50;
const MAX_THREADS_TRACKED = 500;
const MAX_REFS_PER_THREAD = 200;
const TARGETS_CACHE_MS = 60_000;
const MAX_LIST_PAGES = 10;
const MAX_EVENT_PAGES = 10;
const MAX_SYNC_BYTES = 100 * 1024 * 1024;
const MAX_SYNC_FILES = 100_000;
const SYNC_TIMEOUT = "10 minutes";
const SYNC_EXCLUDES = [".venv", "node_modules", ".git"];
const MAX_BUNDLE_FILES = 200;

export interface RunContext {
  readonly threadId: ThreadId;
}

export type StartPlan =
  | {
      readonly kind: "job";
      readonly profile: string;
      readonly host: string;
      readonly target: DatabricksTarget;
      readonly jobParameters: Readonly<Record<string, string>> | undefined;
      readonly onlyTasks: ReadonlyArray<string> | undefined;
    }
  | {
      readonly kind: "pipeline";
      readonly profile: string;
      readonly host: string;
      readonly target: DatabricksTarget;
      readonly refresh: NonNullable<DatabricksRunSnapshot["refresh"]>;
      readonly tables: ReadonlyArray<string> | undefined;
    }
  | {
      readonly kind: "tests";
      readonly profile: string;
      readonly host: string;
      readonly projectName: string;
      readonly pytestArgs: ReadonlyArray<string>;
    }
  | {
      readonly kind: "cancel" | "repair";
      readonly profile: string;
      readonly host: string;
      readonly snapshot: DatabricksRunSnapshot;
      readonly tasks: ReadonlyArray<string>;
    };

/** Asks the person before a side effect. Fails to stop the start. */
export type Approve<R> = (plan: StartPlan) => Effect.Effect<void, DatabricksRunError, R>;

export interface JobRunInput {
  readonly jobId?: string | undefined;
  readonly bundleKey?: string | undefined;
  readonly jobParameters?: Readonly<Record<string, string>> | undefined;
  readonly onlyTasks?: ReadonlyArray<string> | undefined;
  readonly idempotencyKey?: string | undefined;
}

export interface PipelineUpdateInput {
  readonly pipelineId?: string | undefined;
  readonly bundleKey?: string | undefined;
  readonly refresh?: NonNullable<DatabricksRunSnapshot["refresh"]> | undefined;
  readonly tables?: ReadonlyArray<string> | undefined;
}

export interface TargetsListInput {
  readonly kind?: DatabricksTargetKind | undefined;
  readonly query?: string | undefined;
  readonly limit?: number | undefined;
}

export interface TargetsList {
  readonly profile: string;
  readonly host: string;
  readonly targets: ReadonlyArray<DatabricksTarget>;
}

export type WaitResult = DatabricksRunSnapshot & { readonly timedOut: boolean };

interface Entry {
  readonly key: string;
  readonly ref: DatabricksRunRef;
  latest: DatabricksRunSnapshot | undefined;
  graph: PipelineGraph;
  interest: number;
  idleSince: number;
  readonly changes: PubSub.PubSub<DatabricksRunSnapshot>;
  readonly done: Deferred.Deferred<DatabricksRunSnapshot, DatabricksRunError>;
}

type Json = { readonly [key: string]: unknown };
const record = (value: unknown): Json =>
  Predicate.isObject(value) && !Array.isArray(value) ? (value as Json) : {};
const list = (value: unknown): ReadonlyArray<unknown> => (Array.isArray(value) ? value : []);
const idString = (value: unknown) =>
  typeof value === "number" || (typeof value === "string" && value !== "")
    ? String(value)
    : undefined;
/** Job and run ids are int64 numbers on the wire. */
const numericId = (id: string) => (/^\d{1,15}$/.test(id) ? Number(id) : id);

const refKey = (ref: DatabricksRunRef) =>
  ref.kind === "pipeline"
    ? `pipeline\u0000${ref.profile}\u0000${ref.pipelineId}\u0000${ref.updateId}`
    : `${ref.kind}\u0000${ref.profile}\u0000${ref.runId}`;

const parseJson = (text: string): unknown => {
  try {
    return JSON.parse(text);
  } catch {
    return undefined;
  }
};

const stableJson = (value: unknown) => JSON.stringify(value);

const withoutObservedAt = (snapshot: DatabricksRunSnapshot) =>
  JSON.stringify({ ...snapshot, observedAt: "" });

const sameSnapshot = (a: DatabricksRunSnapshot | undefined, b: DatabricksRunSnapshot) =>
  a !== undefined && withoutObservedAt(a) === withoutObservedAt(b);

/** 3 s for the first 30 s, then 10 s, then 30 s after 5 minutes. */
export const pollDelayMs = (elapsedMs: number) =>
  elapsedMs < 30_000 ? 3_000 : elapsedMs < 5 * 60_000 ? 10_000 : 30_000;

const setBounded = <V>(map: Map<string, V>, key: string, value: V, max: number) => {
  map.delete(key);
  map.set(key, value);
  if (map.size > max) map.delete(map.keys().next().value!);
};

const rememberIn = (map: Map<string, Set<string>>, threadId: string, key: string) => {
  const refs = map.get(threadId) ?? new Set<string>();
  refs.delete(key);
  refs.add(key);
  if (refs.size > MAX_REFS_PER_THREAD) refs.delete(refs.values().next().value!);
  setBounded(map, threadId, refs, MAX_THREADS_TRACKED);
};

const error = (code: DatabricksRunError["code"], message: string) =>
  new DatabricksRunError({ code, message });

const notInThread = () =>
  error("not_found", "This Databricks run does not belong to this thread or its project.");

export class DatabricksRuns extends Context.Service<
  DatabricksRuns,
  {
    readonly listTargets: (
      context: RunContext,
      input: TargetsListInput,
    ) => Effect.Effect<TargetsList, DatabricksRunError>;
    readonly startJob: <R>(
      context: RunContext,
      input: JobRunInput,
      approve: Approve<R>,
    ) => Effect.Effect<DatabricksRunSnapshot, DatabricksRunError, R>;
    readonly startPipeline: <R>(
      context: RunContext,
      input: PipelineUpdateInput,
      approve: Approve<R>,
    ) => Effect.Effect<DatabricksRunSnapshot, DatabricksRunError, R>;
    readonly runTests: <R>(
      context: RunContext,
      input: PytestInput,
      approve: Approve<R>,
    ) => Effect.Effect<DatabricksRunSnapshot, DatabricksRunError, R>;
    readonly get: (
      context: RunContext,
      ref: DatabricksRunRef,
    ) => Effect.Effect<DatabricksRunSnapshot, DatabricksRunError>;
    /** Shares the run's poller; adds no Databricks calls of its own while the poller runs. */
    readonly wait: (
      context: RunContext,
      ref: DatabricksRunRef,
      timeout: Duration.Input,
    ) => Effect.Effect<WaitResult, DatabricksRunError>;
    readonly logs: (
      context: RunContext,
      input: Omit<DatabricksRunLogsInput, "threadId">,
    ) => Effect.Effect<DatabricksRunLogs, DatabricksRunError>;
    readonly testCases: (
      context: RunContext,
      input: Omit<DatabricksTestCasesInput, "threadId">,
    ) => Effect.Effect<DatabricksTestCasesPage, DatabricksRunError>;
    readonly cancel: <R>(
      context: RunContext,
      ref: DatabricksRunRef,
      approve: Approve<R>,
    ) => Effect.Effect<DatabricksRunSnapshot, DatabricksRunError, R>;
    readonly repair: <R>(
      context: RunContext,
      ref: DatabricksRunRef,
      tasks: ReadonlyArray<string> | undefined,
      approve: Approve<R>,
    ) => Effect.Effect<DatabricksRunSnapshot, DatabricksRunError, R>;
    /** A client may read a run only when its thread started or read it, or its project allows the target. */
    readonly authorize: (target: DatabricksRunTarget) => Effect.Effect<void, DatabricksRunError>;
    /** Full snapshots, at most one each 2 s and only on change. Ends after a final snapshot. */
    readonly subscribe: (
      target: DatabricksRunTarget,
    ) => Stream.Stream<DatabricksRunSnapshot, DatabricksRunError>;
  }
>()("t3/databricks/DatabricksRuns") {}

const make = Effect.gen(function* () {
  const api = yield* DatabricksApi.DatabricksApi;
  const auth = yield* DatabricksAuth.DatabricksAuth;
  const projects = yield* DatabricksProjects.DatabricksProjects;
  const settings = yield* ServerSettings.ServerSettingsService;
  const runner = yield* ProcessRunner.ProcessRunner;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const random = yield* SecureRandom.SecureRandom;
  const scope = yield* Effect.scope;

  const pollers = Semaphore.makeUnsafe(MAX_POLLERS);
  const entries = new Map<string, Entry>();
  const finals = new Map<string, DatabricksRunSnapshot>();
  const testResults = new Map<
    string,
    { readonly summary: DatabricksTestSummary; readonly cases: ReadonlyArray<DatabricksTestCase> }
  >();
  const seenByThread = new Map<string, Set<string>>();
  const startedByThread = new Map<string, Set<string>>();
  const pipelineNames = new Map<string, string>();
  const users = new Map<string, string>();
  const runnerJobs = new Map<string, { readonly jobId: string; readonly settings: string }>();
  const targetsCache = new Map<
    string,
    { readonly targets: ReadonlyArray<DatabricksTarget>; readonly readAt: number }
  >();

  const call = (profile: string, request: DatabricksApi.DatabricksRequest) =>
    api.call(profile, request).pipe(Effect.mapError((failure) => failure.error));

  const observedAt = Clock.currentTimeMillis.pipe(Effect.map(isoFromEpoch));

  const seen = (threadId: ThreadId, ref: DatabricksRunRef) =>
    Effect.sync(() => rememberIn(seenByThread, threadId, refKey(ref)));

  const currentUser = Effect.fn("DatabricksRuns.currentUser")(function* (profile: string) {
    const cached = users.get(profile);
    if (cached !== undefined) return cached;
    const me = record(yield* call(profile, { method: "GET", path: "/api/2.0/preview/scim/v2/Me" }));
    const userName = typeof me.userName === "string" ? me.userName : "";
    if (userName === "" || userName.includes("/")) {
      return yield* error("databricks_error", "Databricks did not return the current user name.");
    }
    users.set(profile, userName);
    return userName;
  });

  const t3Folder = (user: string) => `/Workspace/Users/${user}/.t3code`;
  const resultPath = (user: string, id: string) => `${t3Folder(user)}/test-runs/${id}/results`;

  const readWorkspaceJson = Effect.fn("DatabricksRuns.readWorkspaceJson")(function* (
    profile: string,
    workspacePath: string,
  ) {
    const exported = record(
      yield* call(profile, {
        method: "GET",
        path: "/api/2.0/workspace/export",
        query: { path: workspacePath, format: "AUTO" },
      }),
    );
    if (typeof exported.content !== "string") return undefined;
    return parseJson(Buffer.from(exported.content, "base64").toString("utf8"));
  });

  const readTestResults = Effect.fn("DatabricksRuns.readTestResults")(function* (
    ref: Extract<DatabricksRunRef, { readonly kind: "tests" }>,
  ) {
    const key = refKey(ref);
    const cached = testResults.get(key);
    if (cached !== undefined) return cached;
    const user = yield* currentUser(ref.profile);
    const parsed = readTestSummary(
      yield* readWorkspaceJson(ref.profile, `${resultPath(user, ref.testRunId)}/summary.json`),
    );
    if (parsed !== undefined) setBounded(testResults, key, parsed, MAX_TEST_RESULTS);
    return parsed;
  });

  const pipelineName = Effect.fn("DatabricksRuns.pipelineName")(function* (
    profile: string,
    pipelineId: string,
  ) {
    const key = `${profile}\u0000${pipelineId}`;
    const cached = pipelineNames.get(key);
    if (cached !== undefined) return cached;
    const pipeline = record(
      yield* call(profile, {
        method: "GET",
        path: `/api/2.0/pipelines/${encodeURIComponent(pipelineId)}`,
      }).pipe(Effect.orElseSucceed(() => ({}))),
    );
    const name = typeof pipeline.name === "string" ? pipeline.name : undefined;
    if (name !== undefined) setBounded(pipelineNames, key, name, 500);
    return name;
  });

  /**
   * The events API filters only by level, id and timestamp, so pages are read newest first
   * until an event this graph has seen, or one older than the update.
   */
  const updateEvents = Effect.fn("DatabricksRuns.updateEvents")(function* (
    ref: Extract<DatabricksRunRef, { readonly kind: "pipeline" }>,
    options: {
      readonly seen: ReadonlySet<string>;
      readonly since: number | undefined;
      readonly filter?: string;
    },
  ) {
    const events: unknown[] = [];
    let pageToken: string | undefined;
    for (let page = 0; page < MAX_EVENT_PAGES; page++) {
      const response = record(
        yield* call(ref.profile, {
          method: "GET",
          path: `/api/2.0/pipelines/${encodeURIComponent(ref.pipelineId)}/events`,
          query: {
            max_results: 100,
            ...(pageToken === undefined
              ? { order_by: "timestamp desc", filter: options.filter }
              : { page_token: pageToken }),
          },
        }),
      );
      let reachedKnown = false;
      for (const value of list(response.events)) {
        const event = record(value);
        const id = typeof event.id === "string" ? event.id : undefined;
        const time = Date.parse(typeof event.timestamp === "string" ? event.timestamp : "");
        if (
          (id !== undefined && options.seen.has(id)) ||
          (options.since !== undefined && time < options.since)
        ) {
          reachedKnown = true;
          continue;
        }
        if (record(event.origin).update_id === ref.updateId) events.push(value);
      }
      pageToken =
        typeof response.next_page_token === "string" ? response.next_page_token : undefined;
      if (reachedKnown || pageToken === undefined) break;
    }
    return events;
  });

  /** One read of the run's state. Pipelines fold new events into `graph`. */
  const fetchSnapshot = Effect.fn("DatabricksRuns.fetchSnapshot")(function* (
    ref: DatabricksRunRef,
    graph: PipelineGraph,
  ) {
    const host = yield* auth.hostOf(ref.profile);
    if (ref.kind === "pipeline") {
      const response = record(
        yield* call(ref.profile, {
          method: "GET",
          path: `/api/2.0/pipelines/${encodeURIComponent(ref.pipelineId)}/updates/${encodeURIComponent(ref.updateId)}`,
        }),
      );
      const update = record(response.update);
      const created = typeof update.creation_time === "number" ? update.creation_time : undefined;
      const events = yield* updateEvents(ref, { seen: new Set(graph.seen), since: created });
      const nextGraph = applyPipelineEvents(graph, events);
      const snapshot = mapPipelineUpdate({
        ref,
        host,
        observedAt: yield* observedAt,
        name: yield* pipelineName(ref.profile, ref.pipelineId),
        update,
        graph: nextGraph,
      });
      return { snapshot, graph: nextGraph };
    }
    const run = yield* call(ref.profile, {
      method: "GET",
      path: "/api/2.2/jobs/runs/get",
      query: { run_id: ref.runId },
    });
    const base = mapJobRun({ ref, host, observedAt: yield* observedAt, run });
    if (ref.kind !== "tests" || !isFinalDatabricksRunPhase(base.phase)) {
      return { snapshot: base, graph };
    }
    const results = yield* readTestResults(ref).pipe(Effect.orElseSucceed(() => undefined));
    return {
      snapshot: results === undefined ? base : { ...base, tests: results.summary },
      graph,
    };
  });

  const finish = Effect.fn("DatabricksRuns.finish")(function* (
    entry: Entry,
    snapshot: DatabricksRunSnapshot,
  ) {
    setBounded(finals, entry.key, snapshot, MAX_FINAL_SNAPSHOTS);
    if (entries.get(entry.key) === entry) entries.delete(entry.key);
    yield* Deferred.succeed(entry.done, snapshot);
  });

  const publish = Effect.fn("DatabricksRuns.publish")(function* (
    entry: Entry,
    snapshot: DatabricksRunSnapshot,
  ) {
    if (sameSnapshot(entry.latest, snapshot)) return;
    entry.latest = snapshot;
    yield* PubSub.publish(entry.changes, snapshot);
  });

  const pollLoop = Effect.fn("DatabricksRuns.poll")(function* (entry: Entry) {
    const startedAt = yield* Clock.currentTimeMillis;
    let delay = entry.latest === undefined ? 0 : pollDelayMs(0);
    while (true) {
      if (delay > 0) yield* Effect.sleep(Duration.millis(delay));
      const now = yield* Clock.currentTimeMillis;
      if (entry.interest === 0 && now - entry.idleSince >= IDLE_STOP_MS) {
        if (entries.get(entry.key) === entry) entries.delete(entry.key);
        return;
      }
      delay = pollDelayMs(now - startedAt);
      const result = yield* fetchSnapshot(entry.ref, entry.graph).pipe(Effect.result);
      if (result._tag === "Success") {
        entry.graph = result.success.graph;
        yield* publish(entry, result.success.snapshot);
        if (isFinalDatabricksRunPhase(result.success.snapshot.phase)) {
          return yield* finish(entry, result.success.snapshot);
        }
        continue;
      }
      const failure = result.failure;
      if (failure.code === "rate_limited") {
        delay = Math.max(delay, (failure.retryAfterSeconds ?? 30) * 1000);
      } else if (failure.code === "not_found") {
        if (entries.get(entry.key) === entry) entries.delete(entry.key);
        return yield* Deferred.fail(entry.done, failure);
      }
    }
  });

  const ensureEntry = Effect.fn("DatabricksRuns.ensureEntry")(function* (
    ref: DatabricksRunRef,
    initial?: DatabricksRunSnapshot,
  ) {
    const key = refKey(ref);
    const existing = entries.get(key);
    if (existing !== undefined) {
      if (initial !== undefined) yield* publish(existing, initial);
      return existing;
    }
    const entry: Entry = {
      key,
      ref,
      latest: initial,
      graph: EMPTY_PIPELINE_GRAPH,
      interest: 0,
      idleSince: yield* Clock.currentTimeMillis,
      changes: yield* PubSub.unbounded<DatabricksRunSnapshot>(),
      done: yield* Deferred.make<DatabricksRunSnapshot, DatabricksRunError>(),
    };
    entries.set(key, entry);
    yield* pollers
      .withPermits(1)(pollLoop(entry))
      .pipe(
        Effect.ensuring(Effect.sync(() => entries.get(key) === entry && entries.delete(key))),
        Effect.forkIn(scope),
      );
    return entry;
  });

  const holdInterest = (entry: Entry) =>
    Effect.acquireRelease(
      Effect.sync(() => {
        entry.interest += 1;
      }),
      () =>
        Effect.flatMap(Clock.currentTimeMillis, (now) =>
          Effect.sync(() => {
            entry.interest -= 1;
            if (entry.interest === 0) entry.idleSince = now;
          }),
        ),
    );

  /** A read with no poller: pipelines rebuild their graph from the event log. */
  const readOnce = Effect.fn("DatabricksRuns.readOnce")(function* (ref: DatabricksRunRef) {
    const { snapshot } = yield* fetchSnapshot(ref, EMPTY_PIPELINE_GRAPH);
    if (isFinalDatabricksRunPhase(snapshot.phase)) {
      setBounded(finals, refKey(ref), snapshot, MAX_FINAL_SNAPSHOTS);
    }
    return snapshot;
  });

  const current = Effect.fn("DatabricksRuns.current")(function* (ref: DatabricksRunRef) {
    const key = refKey(ref);
    return finals.get(key) ?? entries.get(key)?.latest ?? (yield* readOnce(ref));
  });

  const bundleFiles = Effect.fn("DatabricksRuns.bundleFiles")(function* (root: string) {
    const read = (file: string) =>
      fileSystem.readFileString(file).pipe(
        Effect.map((text) => [{ text }]),
        Effect.orElseSucceed(() => []),
      );
    const files = [...(yield* read(path.join(root, "databricks.yml")))];
    const pending = [path.join(root, "resources")];
    while (pending.length > 0 && files.length < MAX_BUNDLE_FILES) {
      const dir = pending.pop()!;
      const names = yield* fileSystem.readDirectory(dir).pipe(Effect.orElseSucceed(() => []));
      for (const name of names) {
        const full = path.join(dir, name);
        const info = yield* fileSystem.stat(full).pipe(Effect.option);
        if (Option.isNone(info)) continue;
        if (info.value.type === "Directory") pending.push(full);
        else if (info.value.type === "File" && /\.ya?ml$/i.test(name))
          files.push(...(yield* read(full)));
      }
    }
    return files;
  });

  const listDeployed = Effect.fn("DatabricksRuns.listDeployed")(function* (profile: string) {
    const deployed: DeployedResource[] = [];
    let pageToken: string | undefined;
    for (let page = 0; page < MAX_LIST_PAGES; page++) {
      const response = record(
        yield* call(profile, {
          method: "GET",
          path: "/api/2.2/jobs/list",
          query: { limit: 100, page_token: pageToken },
        }),
      );
      for (const value of list(response.jobs)) {
        const job = record(value);
        const id = idString(job.job_id);
        const name = record(job.settings).name;
        if (id !== undefined && typeof name === "string") deployed.push({ kind: "job", id, name });
      }
      pageToken =
        typeof response.next_page_token === "string" ? response.next_page_token : undefined;
      if (pageToken === undefined) break;
    }
    pageToken = undefined;
    for (let page = 0; page < MAX_LIST_PAGES; page++) {
      const response = record(
        yield* call(profile, {
          method: "GET",
          path: "/api/2.0/pipelines",
          query: { max_results: 100, page_token: pageToken },
        }),
      );
      for (const value of list(response.statuses)) {
        const pipeline = record(value);
        const id = idString(pipeline.pipeline_id);
        if (id !== undefined && typeof pipeline.name === "string") {
          deployed.push({ kind: "pipeline", id, name: pipeline.name });
        }
      }
      pageToken =
        typeof response.next_page_token === "string" ? response.next_page_token : undefined;
      if (pageToken === undefined) break;
    }
    return deployed;
  });

  const allowedTargets = Effect.fn("DatabricksRuns.allowedTargets")(function* (
    project: DatabricksProjects.DatabricksProject,
    profile: DatabricksAuth.DatabricksProfile,
  ) {
    const key = `${project.root}\u0000${profile.profile}`;
    const now = yield* Clock.currentTimeMillis;
    const cached = targetsCache.get(key);
    if (cached !== undefined && now - cached.readAt < TARGETS_CACHE_MS) return cached.targets;
    const bundle = parseBundleResources(yield* bundleFiles(project.root));
    const extra =
      (yield* settings.getSettings.pipe(Effect.orElseSucceed(() => undefined)))?.databricks
        .extraTargets ?? [];
    const deployed =
      bundle.length === 0 && extra.length === 0 ? [] : yield* listDeployed(profile.profile);
    const targets = resolveTargets({ host: profile.host, bundle, deployed, extra });
    setBounded(targetsCache, key, { targets, readAt: now }, 50);
    return targets;
  });

  const listTargets = Effect.fn("DatabricksRuns.listTargets")(function* (
    context: RunContext,
    input: TargetsListInput,
  ) {
    const project = yield* projects.forThread(context.threadId);
    const profile = yield* auth.resolveProfile;
    const query = input.query?.trim().toLowerCase();
    const targets = (yield* allowedTargets(project, profile))
      .filter((target) => input.kind === undefined || target.kind === input.kind)
      .filter(
        (target) =>
          query === undefined ||
          query === "" ||
          target.name.toLowerCase().includes(query) ||
          target.bundleKey?.toLowerCase().includes(query) === true,
      )
      .slice(0, input.limit ?? 20);
    return { profile: profile.profile, host: profile.host, targets } satisfies TargetsList;
  });

  const resolveTarget = Effect.fn("DatabricksRuns.resolveTarget")(function* (
    context: RunContext,
    kind: DatabricksTargetKind,
    id: string | undefined,
    bundleKey: string | undefined,
  ) {
    const noun = kind === "job" ? "job" : "pipeline";
    if ((id === undefined) === (bundleKey === undefined)) {
      return yield* error(
        "invalid_request",
        `Pass exactly one of ${kind === "job" ? "jobId" : "pipelineId"} and bundleKey.`,
      );
    }
    const project = yield* projects.forThread(context.threadId);
    const profile = yield* auth.resolveProfile;
    const targets = (yield* allowedTargets(project, profile)).filter(
      (target) => target.kind === kind,
    );
    const matches =
      id !== undefined
        ? targets.filter((target) => target.id === id)
        : targets.filter((target) => target.bundleKey === bundleKey);
    if (matches.length === 0) {
      return yield* error(
        "target_not_allowed",
        `The ${noun} ${id ?? bundleKey} is not an allowed target for this project. Call databricks_targets_list to see the allowed targets.`,
      );
    }
    if (matches.length > 1) {
      return yield* error(
        "invalid_request",
        `Several deployed ${noun}s match bundle key ${bundleKey}: ${matches.map((target) => `${target.name} (${target.id})`).join(", ")}. Pass the id.`,
      );
    }
    return { target: matches[0]!, profile, project };
  });

  const started = Effect.fn("DatabricksRuns.started")(function* (
    context: RunContext,
    ref: DatabricksRunRef,
    fallback: { readonly name: string; readonly host: string; readonly message?: string },
  ) {
    yield* Effect.sync(() => {
      rememberIn(startedByThread, context.threadId, refKey(ref));
      rememberIn(seenByThread, context.threadId, refKey(ref));
    });
    const read = yield* fetchSnapshot(ref, EMPTY_PIPELINE_GRAPH).pipe(Effect.option);
    const snapshot: DatabricksRunSnapshot = Option.isSome(read)
      ? read.value.snapshot
      : {
          ref,
          name: clip(fallback.name, 512),
          phase: "queued",
          tasks: [],
          taskCount: 0,
          host: fallback.host,
          observedAt: yield* observedAt,
        };
    const withMessage =
      fallback.message === undefined ? snapshot : { ...snapshot, message: fallback.message };
    if (isFinalDatabricksRunPhase(withMessage.phase)) {
      setBounded(finals, refKey(ref), withMessage, MAX_FINAL_SNAPSHOTS);
      return withMessage;
    }
    const entry = yield* ensureEntry(ref, withMessage);
    if (Option.isSome(read)) entry.graph = read.value.graph;
    return withMessage;
  });

  const startJob = Effect.fn("DatabricksRuns.startJob")(function* <R>(
    context: RunContext,
    input: JobRunInput,
    approve: Approve<R>,
  ) {
    const { target, profile } = yield* resolveTarget(context, "job", input.jobId, input.bundleKey);
    yield* approve({
      kind: "job",
      profile: profile.profile,
      host: profile.host,
      target,
      jobParameters: input.jobParameters,
      onlyTasks: input.onlyTasks,
    });
    const response = record(
      yield* call(profile.profile, {
        method: "POST",
        path: "/api/2.2/jobs/run-now",
        body: {
          job_id: numericId(target.id),
          ...(input.jobParameters === undefined ? {} : { job_parameters: input.jobParameters }),
          ...(input.onlyTasks === undefined ? {} : { only: input.onlyTasks }),
          ...(input.idempotencyKey === undefined
            ? {}
            : { idempotency_token: input.idempotencyKey }),
        },
      }),
    );
    const runId = idString(response.run_id);
    if (runId === undefined) {
      return yield* error("databricks_error", "Databricks did not return a run id.");
    }
    return yield* started(
      context,
      { kind: "job", profile: profile.profile, runId },
      { name: target.name, host: profile.host },
    );
  });

  const activeUpdate = Effect.fn("DatabricksRuns.activeUpdate")(function* (
    profile: string,
    pipelineId: string,
  ) {
    const pipeline = record(
      yield* call(profile, {
        method: "GET",
        path: `/api/2.0/pipelines/${encodeURIComponent(pipelineId)}`,
      }),
    );
    for (const value of list(pipeline.latest_updates)) {
      const update = record(value);
      const updateId = idString(update.update_id);
      const state = typeof update.state === "string" ? update.state : undefined;
      if (updateId !== undefined && !isFinalDatabricksRunPhase(pipelineUpdatePhase(state).phase)) {
        return updateId;
      }
    }
    return undefined;
  });

  const startPipeline = Effect.fn("DatabricksRuns.startPipeline")(function* <R>(
    context: RunContext,
    input: PipelineUpdateInput,
    approve: Approve<R>,
  ) {
    const refresh = input.refresh ?? "default";
    const tables = input.tables ?? [];
    if ((refresh === "selected" || refresh === "full_selected") && tables.length === 0) {
      return yield* error("invalid_request", `Refresh ${refresh} needs tables.`);
    }
    const { target, profile } = yield* resolveTarget(
      context,
      "pipeline",
      input.pipelineId,
      input.bundleKey,
    );
    yield* approve({
      kind: "pipeline",
      profile: profile.profile,
      host: profile.host,
      target,
      refresh,
      tables: input.tables,
    });
    const outcome = yield* api
      .call(profile.profile, {
        method: "POST",
        path: `/api/2.0/pipelines/${encodeURIComponent(target.id)}/updates`,
        body: {
          full_refresh: refresh === "full_all",
          validate_only: refresh === "validate_only",
          ...(refresh === "selected" ? { refresh_selection: tables } : {}),
          ...(refresh === "full_selected" ? { full_refresh_selection: tables } : {}),
          cause: "API_CALL",
        },
      })
      .pipe(Effect.result);
    let updateId: string | undefined;
    let message: string | undefined;
    if (outcome._tag === "Success") {
      updateId = idString(record(outcome.success).update_id);
    } else {
      const failure = outcome.failure;
      // Databricks refuses a start while an update runs. The active update is returned instead.
      const conflict =
        failure.status === 409 ||
        failure.errorCode === "RESOURCE_CONFLICT" ||
        /active update/i.test(failure.error.message);
      const active = conflict ? yield* activeUpdate(profile.profile, target.id) : undefined;
      if (active === undefined) return yield* failure.error;
      updateId = active;
      message =
        "An update was already running, so no new update started. This is the active update. Watch it with databricks_run_wait.";
    }
    if (updateId === undefined) {
      return yield* error("databricks_error", "Databricks did not return an update id.");
    }
    return yield* started(
      context,
      { kind: "pipeline", profile: profile.profile, pipelineId: target.id, updateId },
      { name: target.name, host: profile.host, ...(message === undefined ? {} : { message }) },
    );
  });

  /** An estimate of what `databricks sync` copies: it also skips `.gitignore` entries. */
  const syncSize = Effect.fn("DatabricksRuns.syncSize")(function* (root: string) {
    let bytes = 0;
    let files = 0;
    const pending = [root];
    while (pending.length > 0) {
      const dir = pending.pop()!;
      const names = yield* fileSystem.readDirectory(dir).pipe(Effect.orElseSucceed(() => []));
      for (const name of names) {
        if (SYNC_EXCLUDES.includes(name)) continue;
        const full = path.join(dir, name);
        const info = yield* fileSystem.stat(full).pipe(Effect.option);
        if (Option.isNone(info)) continue;
        if (info.value.type === "Directory") pending.push(full);
        else if (info.value.type === "File") {
          bytes += Number(info.value.size);
          files += 1;
        }
        if (bytes > MAX_SYNC_BYTES || files > MAX_SYNC_FILES)
          return { bytes, files, overLimit: true };
      }
    }
    return { bytes, files, overLimit: false };
  });

  const cleanupTestRuns = Effect.fn("DatabricksRuns.cleanupTestRuns")(function* (
    profile: string,
    user: string,
    now: number,
  ) {
    const listed = record(
      yield* call(profile, {
        method: "GET",
        path: "/api/2.0/workspace/list",
        query: { path: `${t3Folder(user)}/test-runs` },
      }),
    );
    const old = list(listed.objects).flatMap((value) => {
      const object = record(value);
      const folder = typeof object.path === "string" ? object.path : undefined;
      const startedAt =
        folder === undefined ? undefined : testRunStartedAt(folder.split("/").at(-1) ?? "");
      return object.object_type === "DIRECTORY" &&
        folder !== undefined &&
        startedAt !== undefined &&
        now - startedAt > TEST_RUN_RETENTION_MS
        ? [folder]
        : [];
    });
    for (const folder of old.slice(0, 50)) {
      yield* call(profile, {
        method: "POST",
        path: "/api/2.0/workspace/delete",
        body: { path: folder, recursive: true },
      });
    }
  });

  const findRunnerJob = Effect.fn("DatabricksRuns.findRunnerJob")(function* (
    project: DatabricksProjects.DatabricksProject,
    profile: string,
  ) {
    const known = runnerJobs.get(`${project.projectId}\u0000${profile}`);
    if (known !== undefined) return known.jobId;
    const response = record(
      yield* call(profile, {
        method: "GET",
        path: "/api/2.2/jobs/list",
        query: { name: runnerJobName(project.name), limit: 25 },
      }),
    );
    for (const value of list(response.jobs)) {
      const job = record(value);
      const id = idString(job.job_id);
      if (
        id !== undefined &&
        record(record(job.settings).tags)[RUNNER_TAG.key] === RUNNER_TAG.value
      ) {
        return id;
      }
    }
    return undefined;
  });

  const ensureRunnerJob = Effect.fn("DatabricksRuns.ensureRunnerJob")(function* (
    project: DatabricksProjects.DatabricksProject,
    profile: string,
    user: string,
  ) {
    const runnerFolder = `${t3Folder(user)}/runner`;
    const runnerPath = `${runnerFolder}/runner.py`;
    yield* call(profile, {
      method: "POST",
      path: "/api/2.0/workspace/mkdirs",
      body: { path: runnerFolder },
    });
    yield* call(profile, {
      method: "POST",
      path: "/api/2.0/workspace/import",
      body: {
        path: runnerPath,
        format: "AUTO",
        overwrite: true,
        content: Buffer.from(RUNNER_SCRIPT, "utf8").toString("base64"),
      },
    });
    const pyproject = yield* fileSystem
      .readFileString(path.join(project.root, "pyproject.toml"))
      .pipe(Effect.option, Effect.map(Option.getOrUndefined));
    const desired = runnerJobSettings({
      projectName: project.name,
      runnerPath,
      dependencies: runnerDependencies(pyproject),
    });
    const desiredJson = stableJson(desired);
    const key = `${project.projectId}\u0000${profile}`;
    const known = runnerJobs.get(key);
    if (known !== undefined && known.settings === desiredJson) return known.jobId;
    const existing = yield* findRunnerJob(project, profile);
    if (existing !== undefined) {
      const reset = yield* call(profile, {
        method: "POST",
        path: "/api/2.2/jobs/reset",
        body: { job_id: numericId(existing), new_settings: desired },
      }).pipe(
        Effect.as(true),
        Effect.catchTags({
          DatabricksRunError: (failure) =>
            failure.code === "not_found" ? Effect.succeed(false) : Effect.fail(failure),
        }),
      );
      if (reset) {
        runnerJobs.set(key, { jobId: existing, settings: desiredJson });
        return existing;
      }
    }
    const created = record(
      yield* call(profile, { method: "POST", path: "/api/2.2/jobs/create", body: desired }),
    );
    const jobId = idString(created.job_id);
    if (jobId === undefined)
      return yield* error("databricks_error", "Databricks did not return a job id.");
    runnerJobs.set(key, { jobId, settings: desiredJson });
    return jobId;
  });

  const runTests = Effect.fn("DatabricksRuns.runTests")(function* <R>(
    context: RunContext,
    input: PytestInput,
    approve: Approve<R>,
  ) {
    const parsed = pytestArgs(input);
    if ("error" in parsed) return yield* parsed.error;
    const { args } = parsed;
    const project = yield* projects.forThread(context.threadId);
    const profile = yield* auth.resolveProfile;
    yield* approve({
      kind: "tests",
      profile: profile.profile,
      host: profile.host,
      projectName: project.name,
      pytestArgs: args,
    });
    const size = yield* syncSize(project.root);
    if (size.overLimit) {
      return yield* error(
        "invalid_request",
        "The project is larger than 100 MB or 100,000 files without .venv, node_modules and .git. Add large data folders to .gitignore.",
      );
    }
    const user = yield* currentUser(profile.profile);
    const now = yield* Clock.currentTimeMillis;
    const id = testRunId(now, (yield* random.uuidV4().pipe(Effect.orDie)).slice(0, 8));
    yield* cleanupTestRuns(profile.profile, user, now).pipe(Effect.ignore);
    const srcPath = `${t3Folder(user)}/test-runs/${id}/src`;
    // `databricks sync` writes a snapshot into the project; keep the project as the user left it.
    const cliFolder = path.join(project.root, ".databricks");
    const hadCliFolder = yield* fileSystem.exists(cliFolder).pipe(Effect.orElseSucceed(() => true));
    const sync = yield* runner
      .run({
        command: "databricks",
        args: [
          "sync",
          project.root,
          srcPath,
          "--full",
          "--profile",
          profile.profile,
          ...SYNC_EXCLUDES.flatMap((pattern) => ["--exclude", pattern]),
        ],
        env: DatabricksAuth.databricksCliEnv(),
        timeout: SYNC_TIMEOUT,
        timeoutBehavior: "timedOutResult",
        maxOutputBytes: 256 * 1024,
        outputMode: "truncate",
      })
      .pipe(
        Effect.mapError(() =>
          error("databricks_error", "Could not run `databricks sync` on the host."),
        ),
        Effect.ensuring(
          hadCliFolder
            ? Effect.void
            : fileSystem.remove(cliFolder, { recursive: true, force: true }).pipe(Effect.ignore),
        ),
      );
    if (sync.timedOut || sync.code !== 0) {
      return yield* error(
        "databricks_error",
        clip(
          `databricks sync failed${sync.timedOut ? " (timed out)" : ""}: ${sync.stderr.trim() || sync.stdout.trim()}`,
          2_000,
        ),
      );
    }
    const jobId = yield* ensureRunnerJob(project, profile.profile, user);
    const response = record(
      yield* call(profile.profile, {
        method: "POST",
        path: "/api/2.2/jobs/run-now",
        body: {
          job_id: numericId(jobId),
          job_parameters: {
            src_path: srcPath,
            result_path: resultPath(user, id),
            pytest_args: stableJson(args),
          },
        },
      }),
    );
    const runId = idString(response.run_id);
    if (runId === undefined)
      return yield* error("databricks_error", "Databricks did not return a run id.");
    return yield* started(
      context,
      { kind: "tests", profile: profile.profile, runId, testRunId: id },
      { name: runnerJobName(project.name), host: profile.host },
    );
  });

  const get = Effect.fn("DatabricksRuns.get")(function* (
    context: RunContext,
    ref: DatabricksRunRef,
  ) {
    yield* seen(context.threadId, ref);
    return yield* current(ref);
  });

  const wait = Effect.fn("DatabricksRuns.wait")(function* (
    context: RunContext,
    ref: DatabricksRunRef,
    timeout: Duration.Input,
  ) {
    yield* seen(context.threadId, ref);
    const cached = finals.get(refKey(ref));
    if (cached !== undefined) return { ...cached, timedOut: false } satisfies WaitResult;
    return yield* Effect.scoped(
      Effect.gen(function* () {
        const entry = yield* ensureEntry(ref);
        yield* holdInterest(entry);
        const done = yield* Deferred.await(entry.done).pipe(Effect.timeoutOption(timeout));
        if (Option.isSome(done)) return { ...done.value, timedOut: false } satisfies WaitResult;
        const latest = entry.latest ?? (yield* readOnce(ref));
        return {
          ...latest,
          timedOut: !isFinalDatabricksRunPhase(latest.phase),
        } satisfies WaitResult;
      }),
    );
  });

  const logs = Effect.fn("DatabricksRuns.logs")(function* (
    context: RunContext,
    input: Omit<DatabricksRunLogsInput, "threadId">,
  ) {
    const { ref } = input;
    yield* seen(context.threadId, ref);
    const maxLines = Math.max(1, input.maxLines ?? 100);
    if (ref.kind === "pipeline") {
      const events = yield* updateEvents(ref, {
        seen: new Set(),
        since: undefined,
        filter: "level in ('ERROR', 'WARN')",
      });
      return mapPipelineLogs({ ref, taskKey: input.taskKey, events, maxLines });
    }
    const run = record(
      yield* call(ref.profile, {
        method: "GET",
        path: "/api/2.2/jobs/runs/get",
        query: { run_id: ref.runId },
      }),
    );
    const tasks = list(run.tasks).map(record);
    const failed = (task: Json) => {
      const snapshot = mapJobRun({ ref, host: "", observedAt: "", run: { tasks: [task] } });
      const phase = snapshot.tasks[0]?.phase;
      return phase === "failed" || phase === "timed_out";
    };
    const task =
      input.taskKey !== undefined
        ? tasks.find((candidate) => candidate.task_key === input.taskKey)
        : (tasks.find(failed) ?? tasks.at(-1));
    if (input.taskKey !== undefined && task === undefined) {
      return yield* error("not_found", `The run has no task ${input.taskKey}.`);
    }
    const taskRunId = idString(task?.run_id) ?? ref.runId;
    const output = yield* call(ref.profile, {
      method: "GET",
      path: "/api/2.2/jobs/runs/get-output",
      query: { run_id: taskRunId },
    });
    const taskKey = typeof task?.task_key === "string" ? task.task_key : input.taskKey;
    return mapJobLogs({ ref, taskKey, output, maxLines });
  });

  const testCases = Effect.fn("DatabricksRuns.testCases")(function* (
    context: RunContext,
    input: Omit<DatabricksTestCasesInput, "threadId">,
  ) {
    const { ref } = input;
    if (ref.kind !== "tests") {
      return yield* error(
        "invalid_request",
        "Test results exist only for runs that databricks_tests_run started.",
      );
    }
    yield* seen(context.threadId, ref);
    const snapshot = yield* current(ref);
    if (!isFinalDatabricksRunPhase(snapshot.phase)) {
      return yield* error(
        "invalid_request",
        "The test run has not finished. Call databricks_run_wait first.",
      );
    }
    const results = yield* readTestResults(ref);
    if (results === undefined) {
      return yield* error(
        "not_found",
        "The test run wrote no results. pytest may not have started. Read the output with databricks_run_logs.",
      );
    }
    const matching = results.cases.filter(
      (entry) =>
        (input.outcome === undefined || entry.outcome === input.outcome) &&
        (input.nodeIdPrefix === undefined || entry.nodeId.startsWith(input.nodeIdPrefix)),
    );
    const offset = input.offset ?? 0;
    const limit = Math.min(100, input.limit ?? 50);
    return {
      summary: results.summary,
      cases: matching.slice(offset, offset + limit),
      total: matching.length,
    } satisfies DatabricksTestCasesPage;
  });

  /** Whether the run's job or pipeline is one this thread's project may start. */
  const belongsToProject = Effect.fn("DatabricksRuns.belongsToProject")(function* (
    threadId: ThreadId,
    ref: DatabricksRunRef,
  ) {
    const project = yield* projects.forThread(threadId);
    const profile = yield* auth.resolveProfile;
    if (ref.profile !== profile.profile) return false;
    if (ref.kind === "pipeline") {
      return (yield* allowedTargets(project, profile)).some(
        (target) => target.kind === "pipeline" && target.id === ref.pipelineId,
      );
    }
    const run = record(
      yield* call(ref.profile, {
        method: "GET",
        path: "/api/2.2/jobs/runs/get",
        query: { run_id: ref.runId },
      }),
    );
    const jobId = idString(run.job_id);
    if (jobId === undefined) return false;
    if (ref.kind === "tests") return jobId === (yield* findRunnerJob(project, ref.profile));
    return (yield* allowedTargets(project, profile)).some(
      (target) => target.kind === "job" && target.id === jobId,
    );
  });

  const authorizeIn = Effect.fn("DatabricksRuns.authorizeIn")(function* (
    known: Map<string, Set<string>>,
    threadId: ThreadId,
    ref: DatabricksRunRef,
  ) {
    if (known.get(threadId)?.has(refKey(ref)) === true) return;
    if (!(yield* belongsToProject(threadId, ref))) return yield* notInThread();
    rememberIn(seenByThread, threadId, refKey(ref));
  });

  const authorize = (target: DatabricksRunTarget) =>
    authorizeIn(seenByThread, target.threadId, target.ref);

  const cancel = Effect.fn("DatabricksRuns.cancel")(function* <R>(
    context: RunContext,
    ref: DatabricksRunRef,
    approve: Approve<R>,
  ) {
    // A read alone does not let an agent stop a run outside its project.
    yield* authorizeIn(startedByThread, context.threadId, ref);
    const snapshot = yield* current(ref);
    if (isFinalDatabricksRunPhase(snapshot.phase)) return snapshot;
    const host = yield* auth.hostOf(ref.profile);
    yield* approve({ kind: "cancel", profile: ref.profile, host, snapshot, tasks: [] });
    yield* ref.kind === "pipeline"
      ? call(ref.profile, {
          method: "POST",
          path: `/api/2.0/pipelines/${encodeURIComponent(ref.pipelineId)}/stop`,
        })
      : call(ref.profile, {
          method: "POST",
          path: "/api/2.2/jobs/runs/cancel",
          body: { run_id: numericId(ref.runId) },
        });
    const after = yield* readOnce(ref).pipe(Effect.orElseSucceed(() => snapshot));
    if (!isFinalDatabricksRunPhase(after.phase)) yield* ensureEntry(ref, after);
    return after;
  });

  const repair = Effect.fn("DatabricksRuns.repair")(function* <R>(
    context: RunContext,
    ref: DatabricksRunRef,
    tasks: ReadonlyArray<string> | undefined,
    approve: Approve<R>,
  ) {
    if (ref.kind === "pipeline") {
      return yield* error(
        "invalid_request",
        "Repair works for job runs and test runs only. Start a new pipeline update instead.",
      );
    }
    yield* authorizeIn(startedByThread, context.threadId, ref);
    const run = record(
      yield* call(ref.profile, {
        method: "GET",
        path: "/api/2.2/jobs/runs/get",
        query: { run_id: ref.runId },
      }),
    );
    const host = yield* auth.hostOf(ref.profile);
    const snapshot = mapJobRun({ ref, host, observedAt: yield* observedAt, run });
    if (!isFinalDatabricksRunPhase(snapshot.phase)) {
      return yield* error(
        "invalid_request",
        "The run has not finished. Repair works only on a finished run.",
      );
    }
    const rerun =
      tasks ??
      (ref.kind === "tests"
        ? [RUNNER_TASK_KEY]
        : snapshot.tasks
            .filter(
              (task) =>
                task.phase === "failed" || task.phase === "timed_out" || task.phase === "canceled",
            )
            .map((task) => task.key));
    if (rerun.length === 0)
      return yield* error("invalid_request", "The run has no failed tasks to repair.");
    yield* approve({ kind: "repair", profile: ref.profile, host, snapshot, tasks: rerun });
    const repairs = list(run.repair_history)
      .map(record)
      .filter((entry) => entry.type === "REPAIR")
      .flatMap((entry) => idString(entry.id) ?? []);
    const latestRepairId = repairs.at(-1);
    yield* call(ref.profile, {
      method: "POST",
      path: "/api/2.2/jobs/runs/repair",
      body: {
        run_id: numericId(ref.runId),
        rerun_tasks: rerun,
        rerun_dependent_tasks: true,
        ...(latestRepairId === undefined ? {} : { latest_repair_id: numericId(latestRepairId) }),
      },
    });
    const key = refKey(ref);
    finals.delete(key);
    testResults.delete(key);
    const after = yield* fetchSnapshot(ref, EMPTY_PIPELINE_GRAPH).pipe(
      Effect.map((read) => read.snapshot),
      Effect.orElseSucceed(() => ({ ...snapshot, phase: "queued" as const })),
    );
    // The run reads as finished until Databricks queues the repair, so the poller starts anyway.
    yield* ensureEntry(
      ref,
      isFinalDatabricksRunPhase(after.phase) ? { ...after, phase: "queued" } : after,
    );
    return after;
  });

  const subscribe = (target: DatabricksRunTarget) =>
    Stream.unwrap(
      Effect.gen(function* () {
        yield* authorize(target);
        const key = refKey(target.ref);
        const cached = finals.get(key);
        if (cached !== undefined) return Stream.make(cached);
        const entry = yield* ensureEntry(target.ref);
        yield* holdInterest(entry);
        const subscription = yield* PubSub.subscribe(entry.changes);
        const first = entry.latest ?? (yield* readOnce(target.ref));
        if (isFinalDatabricksRunPhase(first.phase)) return Stream.make(first);
        const failed = Deferred.await(entry.done).pipe(Effect.andThen(Effect.never));
        return Stream.make(first).pipe(
          Stream.concat(Stream.fromSubscription(subscription)),
          Stream.changesWith(sameSnapshot),
          Stream.rechunk(1),
          Stream.throttle({ cost: (chunk) => chunk.length, units: 1, duration: FRAME_INTERVAL }),
          Stream.takeUntil((snapshot) => isFinalDatabricksRunPhase(snapshot.phase)),
          Stream.interruptWhen(failed),
        );
      }),
    );

  return DatabricksRuns.of({
    listTargets,
    startJob,
    startPipeline,
    runTests,
    get,
    wait,
    logs,
    testCases,
    cancel,
    repair,
    authorize,
    subscribe,
  });
});

export const layer = Layer.effect(DatabricksRuns, make);

/** Everything `DatabricksRuns` needs except the host services the server already provides. */
export const layerLive = layer.pipe(
  Layer.provide(DatabricksApi.layer),
  Layer.provide(DatabricksAuth.layer),
  Layer.provide(DatabricksProjects.layer),
);
