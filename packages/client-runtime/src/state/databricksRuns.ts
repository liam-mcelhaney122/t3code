import {
  DATABRICKS_RUNS_WS_METHODS,
  isFinalDatabricksRunPhase,
  type DatabricksRunSnapshot,
} from "@t3tools/contracts";
import type { Atom } from "effect/reactivity";

import type { EnvironmentRegistry } from "../connection/registry.ts";
import {
  createEnvironmentRpcQueryAtomFamily,
  createEnvironmentRpcSubscriptionAtomFamily,
} from "./runtime.ts";

export function createDatabricksRunEnvironmentAtoms<R, E>(
  runtime: Atom.AtomRuntime<EnvironmentRegistry | R, E>,
) {
  return {
    // One expanded run row. Hidden rows receive nothing; a final run keeps its last snapshot.
    run: createEnvironmentRpcSubscriptionAtomFamily(runtime, {
      label: "environment-data:databricks-runs:run",
      tag: DATABRICKS_RUNS_WS_METHODS.subscribe,
      idleTtlMs: 0,
      completeWhen: (snapshot: DatabricksRunSnapshot) => isFinalDatabricksRunPhase(snapshot.phase),
      completedTtlMs: 5 * 60_000,
    }),
    // Read only when a row opens its output section or asks for every test case.
    logs: createEnvironmentRpcQueryAtomFamily(runtime, {
      label: "environment-data:databricks-runs:logs",
      tag: DATABRICKS_RUNS_WS_METHODS.logs,
      staleTimeMs: 0,
      idleTtlMs: 0,
    }),
    testCases: createEnvironmentRpcQueryAtomFamily(runtime, {
      label: "environment-data:databricks-runs:test-cases",
      tag: DATABRICKS_RUNS_WS_METHODS.testCases,
      staleTimeMs: 60_000,
      idleTtlMs: 60_000,
    }),
  };
}
