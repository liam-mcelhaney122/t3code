import { DatabricksRunError, type ProjectId, type ThreadId } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectService from "../project/ProjectService.ts";

export interface DatabricksProject {
  readonly projectId: ProjectId;
  readonly name: string;
  /** The thread's working tree: its worktree when it has one, else the project folder. */
  readonly root: string;
}

const threadMissing = (threadId: ThreadId) =>
  new DatabricksRunError({ code: "not_found", message: `Thread ${threadId} was not found.` });

/** Which project a thread works in, so runs stay inside that project's targets. */
export class DatabricksProjects extends Context.Service<
  DatabricksProjects,
  {
    readonly forThread: (
      threadId: ThreadId,
    ) => Effect.Effect<DatabricksProject, DatabricksRunError>;
  }
>()("t3/databricks/DatabricksProjects") {}

const make = Effect.gen(function* () {
  const engine = yield* Orchestrator.OrchestratorV2;
  const projects = yield* ProjectService.ProjectService;

  const forThread = Effect.fn("DatabricksProjects.forThread")(function* (threadId: ThreadId) {
    const thread = yield* engine
      .getThreadShell(threadId)
      .pipe(Effect.mapError(() => threadMissing(threadId)));
    if (thread === null || thread.deletedAt !== null) return yield* threadMissing(threadId);
    const project = yield* projects
      .getById(thread.projectId)
      .pipe(Effect.mapError(() => threadMissing(threadId)));
    if (Option.isNone(project)) return yield* threadMissing(threadId);
    return {
      projectId: project.value.id,
      name: project.value.title,
      root: thread.worktreePath ?? project.value.workspaceRoot,
    } satisfies DatabricksProject;
  });

  return DatabricksProjects.of({ forThread });
});

export const layer = Layer.effect(DatabricksProjects, make);
