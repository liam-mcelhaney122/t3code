import { createDatabricksRunEnvironmentAtoms } from "@t3tools/client-runtime/state/databricks-runs";

import { connectionAtomRuntime } from "../connection/runtime";

export const databricksRunEnvironment = createDatabricksRunEnvironmentAtoms(connectionAtomRuntime);
