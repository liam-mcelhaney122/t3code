/**
 * Lists the SQL warehouses in the workspace Genie Code signs in to, for the warehouse picker in
 * Genie's settings. The Databricks CLI does the sign-in, so T3 Code never holds a token.
 */
import {
  GenieWarehousesError,
  type GenieWarehouse,
  type GenieWarehouseKind,
} from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import { parse as parseToml } from "smol-toml";

import * as ProcessRunner from "../processRunner.ts";

const SELECT_WORKSPACE = "Run genie in a terminal to select your Databricks workspace.";
// The CLI reports a missing or expired sign-in in these words.
const SIGN_IN_HINT =
  /auth|token|login|credential|unauthori[sz]ed|\b40[13]\b|expired|profile configured/iu;

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

function workspaceProfile(configText: string): string | undefined {
  let config: unknown;
  try {
    config = parseToml(configText);
  } catch {
    return undefined;
  }
  const workspaces = isRecord(config) ? config.workspaces : undefined;
  const profile = isRecord(workspaces) ? workspaces.default_workspace_profile : undefined;
  return typeof profile === "string" && profile.trim().length > 0 ? profile.trim() : undefined;
}

function warehouseKind(entry: Record<string, unknown>): GenieWarehouseKind {
  if (entry.enable_serverless_compute === true) return "serverless";
  return entry.warehouse_type === "CLASSIC" ? "classic" : "pro";
}

function parseWarehouses(stdout: string): ReadonlyArray<GenieWarehouse> | undefined {
  let parsed: unknown;
  try {
    parsed = JSON.parse(stdout);
  } catch {
    return undefined;
  }
  // Older CLI versions wrap the list in the API's `warehouses` field.
  const entries = Array.isArray(parsed)
    ? parsed
    : isRecord(parsed) && Array.isArray(parsed.warehouses)
      ? parsed.warehouses
      : undefined;
  if (entries === undefined) return undefined;
  const rank = (kind: GenieWarehouseKind) => (kind === "serverless" ? 0 : 1);
  return entries
    .flatMap((entry): ReadonlyArray<GenieWarehouse> => {
      if (!isRecord(entry) || typeof entry.id !== "string" || entry.id.length === 0) return [];
      const name = typeof entry.name === "string" && entry.name.length > 0 ? entry.name : entry.id;
      const state = typeof entry.state === "string" ? entry.state : "UNKNOWN";
      return [{ id: entry.id, name, kind: warehouseKind(entry), state }];
    })
    .toSorted(
      (left, right) => rank(left.kind) - rank(right.kind) || left.name.localeCompare(right.name),
    );
}

function firstLine(text: string): string {
  const line = text
    .split("\n")
    .map((entry) => entry.trim())
    .find((entry) => entry.length > 0);
  return (line ?? "").replace(/^Error:\s*/u, "").slice(0, 300);
}

/** Only the named profile may choose the workspace; the config file location stays the user's. */
function databricksEnvironment(env: NodeJS.ProcessEnv): NodeJS.ProcessEnv {
  return Object.fromEntries(
    Object.keys(env)
      .filter((name) => name.startsWith("DATABRICKS_") && name !== "DATABRICKS_CONFIG_FILE")
      .map((name) => [name, undefined]),
  );
}

export class GenieWarehouses extends Context.Service<
  GenieWarehouses,
  {
    readonly list: Effect.Effect<
      { readonly warehouses: ReadonlyArray<GenieWarehouse> },
      GenieWarehousesError
    >;
  }
>()("t3/provider/GenieWarehouses") {}

const make = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const runner = yield* ProcessRunner.ProcessRunner;

  const list = Effect.fn("GenieWarehouses.list")(function* () {
    const env = yield* HostProcess.Environment;
    const home = yield* HostProcess.HomeDirectory;
    const genieHome = env.GENIE_HOME?.trim() || path.join(home, ".genie");
    const configText = yield* fs
      .readFileString(path.join(genieHome, "config.toml"))
      .pipe(Effect.orElseSucceed(() => ""));
    const profile = workspaceProfile(configText);
    if (profile === undefined) {
      return yield* new GenieWarehousesError({ reason: "noWorkspace", message: SELECT_WORKSPACE });
    }
    const signIn = `Sign in to Databricks: run databricks auth login --profile ${profile} in a terminal.`;
    const output = yield* runner
      .run({
        command: "databricks",
        args: ["warehouses", "list", "--profile", profile, "-o", "json"],
        env: databricksEnvironment(env),
        timeout: "30 seconds",
        maxOutputBytes: 4 * 1024 * 1024,
      })
      .pipe(
        Effect.catchTags({
          ProcessSpawnError: (error) =>
            Effect.fail(
              PlatformError.isPlatformError(error.cause) && error.cause.reason._tag === "NotFound"
                ? new GenieWarehousesError({
                    reason: "cliMissing",
                    message: "Install the Databricks CLI to list SQL warehouses.",
                  })
                : new GenieWarehousesError({
                    reason: "failed",
                    message: "Could not start the Databricks CLI.",
                  }),
            ),
          ProcessTimeoutError: () =>
            Effect.fail(
              new GenieWarehousesError({
                reason: "failed",
                message: "The Databricks CLI did not respond in 30 seconds.",
              }),
            ),
          ProcessOutputLimitError: () =>
            Effect.fail(
              new GenieWarehousesError({
                reason: "failed",
                message: "The Databricks CLI returned too much output.",
              }),
            ),
          ProcessStdinError: () =>
            Effect.fail(
              new GenieWarehousesError({ reason: "failed", message: "The Databricks CLI failed." }),
            ),
          ProcessReadError: () =>
            Effect.fail(
              new GenieWarehousesError({ reason: "failed", message: "The Databricks CLI failed." }),
            ),
        }),
      );
    if (output.code !== 0) {
      const detail = firstLine(output.stderr) || firstLine(output.stdout);
      return yield* SIGN_IN_HINT.test(detail)
        ? new GenieWarehousesError({ reason: "signInRequired", message: signIn })
        : new GenieWarehousesError({
            reason: "failed",
            message: detail
              ? `The Databricks CLI could not list SQL warehouses: ${detail}`
              : "The Databricks CLI could not list SQL warehouses.",
          });
    }
    const warehouses = parseWarehouses(output.stdout);
    if (warehouses === undefined) {
      return yield* new GenieWarehousesError({
        reason: "failed",
        message: "The Databricks CLI returned output that is not a warehouse list.",
      });
    }
    return { warehouses };
  });

  return GenieWarehouses.of({ list: list() });
});

export const layer = Layer.effect(GenieWarehouses, make);
