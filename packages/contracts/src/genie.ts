import * as Schema from "effect/Schema";

export const GenieWarehouseKind = Schema.Literals(["serverless", "pro", "classic"]);
export type GenieWarehouseKind = typeof GenieWarehouseKind.Type;

export const GenieWarehouse = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  kind: GenieWarehouseKind,
  /** As the Databricks CLI reports it, e.g. `RUNNING` or `STOPPED`. */
  state: Schema.String,
});
export type GenieWarehouse = typeof GenieWarehouse.Type;

/** The SQL warehouses in the workspace that Genie Code signs in to. */
export const GenieWarehouses = Schema.Struct({ warehouses: Schema.Array(GenieWarehouse) });
export type GenieWarehouses = typeof GenieWarehouses.Type;

export class GenieWarehousesError extends Schema.TaggedError<GenieWarehousesError>()(
  "GenieWarehousesError",
  {
    reason: Schema.Literals(["noWorkspace", "cliMissing", "signInRequired", "failed"]),
    message: Schema.String,
  },
) {}
