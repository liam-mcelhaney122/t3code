import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ProcessRunner from "../processRunner.ts";
import * as GenieWarehouses from "./GenieWarehouses.ts";

const CONFIG = `
model_provider = "databricks"

[workspaces]
default_workspace_profile = "test-profile"
`;

const output = (stdout: string, code = 0, stderr = ""): ProcessRunner.ProcessRunOutput => ({
  stdout,
  stderr,
  code: ChildProcessSpawner.ExitCode(code),
  timedOut: false,
  stdoutTruncated: false,
  stderrTruncated: false,
  stdoutInvalidUtf8: false,
  stderrInvalidUtf8: false,
});

const listWith = (input: {
  readonly config?: string;
  readonly env?: NodeJS.ProcessEnv;
  readonly run: ProcessRunner.ProcessRunner["Service"]["run"];
}) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const genieHome = yield* fs.makeTempDirectoryScoped();
    if (input.config !== undefined) {
      yield* fs.writeFileString(path.join(genieHome, "config.toml"), input.config);
    }
    const service = yield* GenieWarehouses.GenieWarehouses;
    return yield* service.list.pipe(
      Effect.provideService(HostProcess.HomeDirectory, "/nonexistent-home"),
      Effect.provideService(HostProcess.Environment, { GENIE_HOME: genieHome, ...input.env }),
    );
  }).pipe(
    Effect.scoped,
    Effect.provide(
      GenieWarehouses.layer.pipe(
        Layer.provide(Layer.succeed(ProcessRunner.ProcessRunner, { run: input.run })),
        Layer.provideMerge(NodeServices.layer),
      ),
    ),
  );

it.effect("lists the profile's warehouses, serverless first, then by name", () =>
  Effect.gen(function* () {
    const calls: Array<ProcessRunner.ProcessRunInput> = [];
    const result = yield* listWith({
      config: CONFIG,
      env: { DATABRICKS_HOST: "https://other.example", DATABRICKS_CONFIG_FILE: "/cfg" },
      run: (input) => {
        calls.push(input);
        return Effect.succeed(
          output(
            JSON.stringify([
              { id: "c1", name: "Zeta", warehouse_type: "CLASSIC", state: "STOPPED" },
              { id: "p1", name: "Beta", warehouse_type: "PRO", state: "RUNNING", extra: 1 },
              { id: "s1", name: "Gamma", enable_serverless_compute: true, state: "RUNNING" },
              { id: "s2", name: "Alpha", enable_serverless_compute: true, warehouse_type: "PRO" },
              { name: "No id" },
            ]),
          ),
        );
      },
    });
    assert.deepStrictEqual(result.warehouses, [
      { id: "s2", name: "Alpha", kind: "serverless", state: "UNKNOWN" },
      { id: "s1", name: "Gamma", kind: "serverless", state: "RUNNING" },
      { id: "p1", name: "Beta", kind: "pro", state: "RUNNING" },
      { id: "c1", name: "Zeta", kind: "classic", state: "STOPPED" },
    ]);
    assert.deepStrictEqual(calls[0]?.args, [
      "warehouses",
      "list",
      "--profile",
      "test-profile",
      "-o",
      "json",
    ]);
    // Only the named profile picks the workspace.
    assert.deepStrictEqual(calls[0]?.env, { DATABRICKS_HOST: undefined });
  }),
);

it.effect("asks the user to select a workspace when Genie has none", () =>
  Effect.gen(function* () {
    let ran = false;
    const run = () => {
      ran = true;
      return Effect.succeed(output("[]"));
    };
    for (const config of [undefined, "[workspaces]\n", "not = [valid"]) {
      const error = yield* Effect.flip(listWith({ ...(config ? { config } : {}), run }));
      assert.strictEqual(error.reason, "noWorkspace");
    }
    assert.isFalse(ran);
  }),
);

it.effect("maps CLI failures to errors the user can act on", () =>
  Effect.gen(function* () {
    const failWith = (run: ProcessRunner.ProcessRunner["Service"]["run"]) =>
      Effect.flip(listWith({ config: CONFIG, run }));

    const signIn = yield* failWith(() =>
      Effect.succeed(output("", 1, "Error: default auth: cannot configure default credentials")),
    );
    assert.strictEqual(signIn.reason, "signInRequired");
    assert.include(signIn.message, "databricks auth login --profile test-profile");

    const failed = yield* failWith(() =>
      Effect.succeed(output("", 1, "Error: workspace is unreachable\nmore detail")),
    );
    assert.strictEqual(failed.reason, "failed");
    assert.include(failed.message, "workspace is unreachable");
    assert.notInclude(failed.message, "more detail");

    const badJson = yield* failWith(() => Effect.succeed(output("not json")));
    assert.strictEqual(badJson.reason, "failed");

    const missing = yield* failWith(() =>
      Effect.fail(
        new ProcessRunner.ProcessSpawnError({
          command: "databricks",
          argumentCount: 6,
          cause: PlatformError.systemError({
            _tag: "NotFound",
            module: "ChildProcess",
            method: "spawn",
          }),
        }),
      ),
    );
    assert.strictEqual(missing.reason, "cliMissing");
  }),
);
