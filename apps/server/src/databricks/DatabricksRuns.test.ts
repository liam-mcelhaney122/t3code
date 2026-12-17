import * as NodeServices from "@effect/platform-node/NodeServices";
import { DatabricksRunError, ProjectId, ThreadId } from "@t3tools/contracts";
import { assert, describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";
import * as SecureRandom from "effect/crypto/SecureRandom";
import { HttpClient, HttpClientResponse } from "effect/http";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as TestClock from "effect/testing/TestClock";

import * as ProcessRunner from "../processRunner.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as DatabricksApi from "./DatabricksApi.ts";
import * as DatabricksAuth from "./DatabricksAuth.ts";
import * as DatabricksProjects from "./DatabricksProjects.ts";
import * as DatabricksRuns from "./DatabricksRuns.ts";

const HOST = "https://adb-1.azuredatabricks.net";
const context = { threadId: ThreadId.make("thread-1") };
const allow = () => Effect.void;

interface Fake {
  readonly requests: Array<{
    readonly method: string;
    readonly path: string;
    readonly body: unknown;
  }>;
  readonly cli: Array<ReadonlyArray<string>>;
  run: unknown;
  tokenWorks: boolean;
}

const decoder = new TextDecoder();

const respond = (fake: Fake, method: string, path: string, body: unknown): unknown => {
  if (path === "/api/2.2/jobs/list") {
    return {
      jobs: [
        { job_id: 1, settings: { name: "[dev liam] etl dev" } },
        { job_id: 2, settings: { name: "other" } },
      ],
    };
  }
  if (path === "/api/2.0/pipelines") return { statuses: [] };
  if (path === "/api/2.2/jobs/run-now") return { run_id: 7 };
  if (path === "/api/2.2/jobs/runs/get") return fake.run;
  return { method, path, body };
};

const makeLayer = (fake: Fake, root: string) =>
  DatabricksRuns.layer.pipe(
    Layer.provideMerge(DatabricksApi.layer),
    Layer.provide(DatabricksAuth.layer),
    Layer.provide(
      Layer.succeed(DatabricksProjects.DatabricksProjects, {
        forThread: () =>
          Effect.succeed({ projectId: ProjectId.make("project-1"), name: "Sales", root }),
      }),
    ),
    Layer.provide(
      Layer.succeed(ProcessRunner.ProcessRunner, {
        run: (input) =>
          Effect.sync(() => {
            fake.cli.push(input.args);
            const stdout =
              input.args[1] === "profiles"
                ? JSON.stringify({ profiles: [{ name: "dev", host: HOST, default: true }] })
                : JSON.stringify({ access_token: "secret", expiry: "1970-01-01T00:10:00Z" });
            const ok = input.args[1] !== "token" || fake.tokenWorks;
            return {
              stdout: ok ? stdout : "",
              stderr: ok ? "" : "error: refresh token is invalid",
              code: ChildProcessSpawner.ExitCode(ok ? 0 : 1),
              timedOut: false,
              stdoutTruncated: false,
              stderrTruncated: false,
              stdoutInvalidUtf8: false,
              stderrInvalidUtf8: false,
            };
          }),
      }),
    ),
    Layer.provide(ServerSettings.layerTest({ databricks: { profile: "dev" } })),
    Layer.provide(
      Layer.succeed(
        HttpClient.HttpClient,
        HttpClient.make((request) =>
          Effect.sync(() => {
            const url = new URL(request.url);
            const body =
              request.body._tag === "Uint8Array"
                ? (JSON.parse(decoder.decode(request.body.body)) as unknown)
                : undefined;
            fake.requests.push({ method: request.method, path: url.pathname, body });
            return HttpClientResponse.fromWeb(
              request,
              new Response(JSON.stringify(respond(fake, request.method, url.pathname, body)), {
                status: 200,
              }),
            );
          }),
        ),
      ),
    ),
    Layer.provide(SecureRandom.layerWebCrypto),
  );

const running = { run_name: "etl", status: { state: "RUNNING" } };
const succeeded = {
  run_name: "etl",
  status: { state: "TERMINATED", termination_details: { code: "SUCCESS" } },
};

/** A project folder whose bundle defines one job, and a fake workspace with two deployed jobs. */
const withService = <A, E>(
  body: (
    fake: Fake,
  ) => Effect.Effect<A, E, DatabricksRuns.DatabricksRuns | DatabricksApi.DatabricksApi>,
) =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const root = yield* fileSystem.makeTempDirectoryScoped();
    yield* fileSystem.writeFileString(
      path.join(root, "databricks.yml"),
      "resources:\n  jobs:\n    etl:\n      name: etl ${bundle.target}\n",
    );
    const fake: Fake = { requests: [], cli: [], run: running, tokenWorks: true };
    return yield* body(fake).pipe(Effect.provide(makeLayer(fake, root)));
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer));

const runGets = (fake: Fake) =>
  fake.requests.filter((request) => request.path === "/api/2.2/jobs/runs/get").length;

describe("DatabricksRuns", () => {
  it.effect("starts only allowed targets and resolves bundle keys to the deployed job", () =>
    withService((fake) =>
      Effect.gen(function* () {
        const runs = yield* DatabricksRuns.DatabricksRuns;
        const refused = yield* runs.startJob(context, { jobId: "2" }, allow).pipe(Effect.flip);
        expect(refused.code).toBe("target_not_allowed");
        fake.run = succeeded;
        const snapshot = yield* runs.startJob(context, { bundleKey: "etl" }, allow);
        expect(snapshot).toMatchObject({ ref: { kind: "job", runId: "7" }, phase: "succeeded" });
        const started = fake.requests.filter((request) => request.path === "/api/2.2/jobs/run-now");
        expect(started.map((request) => request.body)).toEqual([{ job_id: 1 }]);
      }),
    ),
  );

  it.effect("starts nothing when the approval fails", () =>
    withService((fake) =>
      Effect.gen(function* () {
        const runs = yield* DatabricksRuns.DatabricksRuns;
        const declined = yield* runs
          .startJob(context, { bundleKey: "etl" }, () =>
            Effect.fail(
              new DatabricksRunError({ code: "declined", message: "The user declined." }),
            ),
          )
          .pipe(Effect.flip);
        expect(declined.code).toBe("declined");
        expect(fake.requests.some((request) => request.path === "/api/2.2/jobs/run-now")).toBe(
          false,
        );
      }),
    ),
  );

  it.effect("refuses pytest flags that write outside the run folder before any copy", () =>
    withService((fake) =>
      Effect.gen(function* () {
        const runs = yield* DatabricksRuns.DatabricksRuns;
        for (const extraArgs of [
          ["--rootdir=/tmp"],
          ["--junitxml", "x.xml"],
          ["-o", "a=b"],
          ["-oa=b"],
        ]) {
          const refused = yield* runs.runTests(context, { extraArgs }, allow).pipe(Effect.flip);
          expect(refused.code).toBe("invalid_request");
        }
        const outside = yield* runs
          .runTests(context, { paths: ["../other"] }, allow)
          .pipe(Effect.flip);
        expect(outside.code).toBe("invalid_request");
        expect(fake.cli.some((args) => args[0] === "sync")).toBe(false);
      }),
    ),
  );

  it.effect("caches the token until 60 seconds before it expires", () =>
    withService((fake) =>
      Effect.gen(function* () {
        const api = yield* DatabricksApi.DatabricksApi;
        const tokenReads = () => fake.cli.filter((args) => args[1] === "token").length;
        yield* api.call("dev", { method: "GET", path: "/api/2.0/x" });
        yield* api.call("dev", { method: "GET", path: "/api/2.0/x" });
        assert.strictEqual(tokenReads(), 1);
        yield* TestClock.adjust("9 minutes");
        yield* api.call("dev", { method: "GET", path: "/api/2.0/x" });
        assert.strictEqual(tokenReads(), 2);
      }),
    ),
  );

  it.effect("asks for a CLI sign-in when the token command fails", () =>
    withService((fake) =>
      Effect.gen(function* () {
        fake.tokenWorks = false;
        const runs = yield* DatabricksRuns.DatabricksRuns;
        const failure = yield* runs
          .get(context, { kind: "job", profile: "dev", runId: "7" })
          .pipe(Effect.flip);
        expect(failure.code).toBe("auth_required");
        expect(failure.message).toContain("databricks auth login --profile dev");
        expect(failure.message).not.toContain("secret");
      }),
    ),
  );

  it.effect("shares one poller, publishes only changes, and ends after the final state", () =>
    withService((fake) =>
      Effect.gen(function* () {
        const runs = yield* DatabricksRuns.DatabricksRuns;
        const snapshot = yield* runs.startJob(context, { bundleKey: "etl" }, allow);
        const target = { threadId: context.threadId, ref: snapshot.ref };
        const frames = yield* runs.subscribe(target).pipe(Stream.runCollect, Effect.forkChild);
        const waited = yield* runs.wait(context, snapshot.ref, "10 minutes").pipe(Effect.forkChild);
        yield* TestClock.adjust("3 seconds");
        yield* TestClock.adjust("3 seconds");
        assert.strictEqual(runGets(fake), 3);
        fake.run = succeeded;
        yield* TestClock.adjust("3 seconds");
        const result = yield* Fiber.join(waited);
        expect(result).toMatchObject({ phase: "succeeded", timedOut: false });
        yield* TestClock.adjust("2 seconds");
        const phases = (yield* Fiber.join(frames)).map((frame) => frame.phase);
        expect(phases).toEqual(["running", "succeeded"]);
        // The wait and the stream read the poller's state; they make no calls of their own.
        assert.strictEqual(runGets(fake), 4);
        yield* TestClock.adjust("1 minute");
        assert.strictEqual(runGets(fake), 4);
      }),
    ),
  );

  it.effect("stops polling a run nobody watches after two minutes", () =>
    withService((fake) =>
      Effect.gen(function* () {
        const runs = yield* DatabricksRuns.DatabricksRuns;
        yield* runs.startJob(context, { bundleKey: "etl" }, allow);
        yield* TestClock.adjust("125 seconds");
        const polled = runGets(fake);
        yield* TestClock.adjust("10 minutes");
        assert.strictEqual(runGets(fake), polled);
      }),
    ),
  );

  it("backs off from 3 to 10 to 30 seconds", () => {
    expect([0, 29_999, 30_000, 299_999, 300_000].map(DatabricksRuns.pollDelayMs)).toEqual([
      3_000, 3_000, 10_000, 10_000, 30_000,
    ]);
  });
});
