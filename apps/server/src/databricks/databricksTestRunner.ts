import { DatabricksRunError } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Predicate from "effect/Predicate";
import { parse as parseToml } from "smol-toml";

export const RUNNER_TASK_KEY = "pytest";
export const RUNNER_TAG = { key: "t3code", value: "test-runner" } as const;
export const TEST_RUN_RETENTION_MS = 7 * 24 * 60 * 60_000;

/** Flags that would write outside the run folder or move pytest's root. */
const FORBIDDEN_FLAGS = [
  "--junitxml",
  "--junit-xml",
  "--rootdir",
  "-o",
  "--override-ini",
  "--basetemp",
];

export const runnerJobName = (projectName: string) =>
  `t3code-test-runner · ${projectName}`.slice(0, 512);

/**
 * Runs in the job's serverless Python task. It writes `summary.json` in the `DatabricksTestSummary`
 * shape plus a `cases` list, then exits with the pytest exit code so the task fails with the tests.
 */
export const RUNNER_SCRIPT = String.raw`import json
import os
import sys
import time

MAX_CASES = 2000
MAX_FAILURES = 20


def clip(text, limit):
    text = text or ""
    return text if len(text) <= limit else text[:limit]


class Collector:
    def __init__(self):
        self.cases = {}

    def _case(self, nodeid):
        return self.cases.setdefault(
            nodeid, {"nodeId": clip(nodeid, 500), "outcome": "passed", "durationSeconds": 0.0}
        )

    def _failure_text(self, case, report):
        text = getattr(report, "longreprtext", "") or ""
        crash = getattr(getattr(report, "longrepr", None), "reprcrash", None)
        first = getattr(crash, "message", None) or (text.strip().splitlines() or [""])[-1]
        case["message"] = clip(first.splitlines()[0] if first else "", 500)
        case["traceback"] = clip("\n".join(text.splitlines()[-40:]), 4000)

    def pytest_runtest_logreport(self, report):
        case = self._case(report.nodeid)
        case["durationSeconds"] += float(getattr(report, "duration", 0.0) or 0.0)
        xfail = hasattr(report, "wasxfail")
        if report.when == "call":
            if xfail:
                outcome = "xfailed" if report.skipped else "xpassed"
            elif report.failed:
                outcome = "failed"
            elif report.skipped:
                outcome = "skipped"
            else:
                outcome = "passed"
            if case["outcome"] != "error":
                case["outcome"] = outcome
        elif report.failed:
            case["outcome"] = "error"
        elif report.skipped:
            case["outcome"] = "xfailed" if xfail else "skipped"
        if report.failed:
            self._failure_text(case, report)

    def pytest_collectreport(self, report):
        if report.failed:
            case = self._case(report.nodeid or "collection")
            case["outcome"] = "error"
            self._failure_text(case, report)


def summarize(cases, duration, report_path):
    values = list(cases.values())
    failures = [case for case in values if case["outcome"] in ("failed", "error")]
    others = [case for case in values if case["outcome"] not in ("failed", "error")]

    def total(outcome):
        return sum(1 for case in values if case["outcome"] == outcome)

    return {
        "passed": total("passed") + total("xpassed"),
        "failed": total("failed"),
        "skipped": total("skipped"),
        "errors": total("error"),
        "xfailed": total("xfailed"),
        "durationSeconds": duration,
        "failures": failures[:MAX_FAILURES],
        "reportPath": report_path,
        "cases": (failures + others)[:MAX_CASES],
    }


def main():
    src_path = sys.argv[1]
    result_path = sys.argv[2]
    args = json.loads(sys.argv[3]) if len(sys.argv) > 3 and sys.argv[3] else []
    os.makedirs(result_path, exist_ok=True)
    sys.dont_write_bytecode = True
    for path in (src_path, os.path.join(src_path, "src")):
        if os.path.isdir(path) and path not in sys.path:
            sys.path.insert(0, path)
    os.chdir(src_path)
    report_path = os.path.join(result_path, "junit.xml")
    collector = Collector()
    started = time.time()
    code = 3
    try:
        import pytest

        code = int(pytest.main(args + ["--junitxml", report_path, "-p", "no:cacheprovider"], plugins=[collector]))
    finally:
        summary = summarize(collector.cases, time.time() - started, report_path)
        with open(os.path.join(result_path, "summary.json"), "w") as handle:
            json.dump(summary, handle)
    sys.exit(code)


main()
`;

const invalidArgument = (message: string) =>
  new DatabricksRunError({ code: "invalid_request", message });

export interface PytestInput {
  readonly paths?: ReadonlyArray<string> | undefined;
  readonly keyword?: string | undefined;
  readonly marker?: string | undefined;
  readonly extraArgs?: ReadonlyArray<string> | undefined;
  readonly failFast?: boolean | undefined;
}

/** The `pytest_args` job parameter. Refuses paths outside the project and flags in `FORBIDDEN_FLAGS`. */
export const pytestArgs = (
  input: PytestInput,
): { readonly args: ReadonlyArray<string> } | { readonly error: DatabricksRunError } => {
  const args: string[] = [];
  for (const path of input.paths ?? []) {
    const normalized = path.replace(/\\/g, "/");
    if (
      normalized.startsWith("/") ||
      normalized.split("/").includes("..") ||
      /^[a-z]:/i.test(normalized)
    ) {
      return {
        error: invalidArgument(
          `The test path ${path} is outside the project. Pass paths relative to the project root.`,
        ),
      };
    }
    args.push(normalized);
  }
  if (input.keyword !== undefined) args.push("-k", input.keyword);
  if (input.marker !== undefined) args.push("-m", input.marker);
  if (input.failFast === true) args.push("-x");
  for (const arg of input.extraArgs ?? []) {
    const flag = arg.split("=", 1)[0]!;
    if (FORBIDDEN_FLAGS.includes(flag) || (flag.startsWith("-o") && !flag.startsWith("--"))) {
      return {
        error: invalidArgument(
          `The pytest flag ${flag} is not allowed. T3 Code sets the report path and root folder.`,
        ),
      };
    }
    args.push(arg);
  }
  return { args };
};

/** `pytest` plus the project's `[dependency-groups].dev`. Includes of other groups are left out. */
export const runnerDependencies = (pyproject: string | undefined): ReadonlyArray<string> => {
  let dev: unknown;
  try {
    const document = pyproject === undefined ? undefined : parseToml(pyproject);
    dev =
      Predicate.isObject(document) && Predicate.isObject(document["dependency-groups"])
        ? document["dependency-groups"].dev
        : undefined;
  } catch {
    dev = undefined;
  }
  const entries = Array.isArray(dev)
    ? dev.filter((entry): entry is string => typeof entry === "string" && entry.trim() !== "")
    : [];
  const hasPytest = entries.some((entry) => /^pytest(?![-\w])/i.test(entry.trim()));
  return [...(hasPytest ? [] : ["pytest"]), ...entries.map((entry) => entry.trim())];
};

export const runnerJobSettings = (input: {
  readonly projectName: string;
  readonly runnerPath: string;
  readonly dependencies: ReadonlyArray<string>;
}) => ({
  name: runnerJobName(input.projectName),
  tags: { [RUNNER_TAG.key]: RUNNER_TAG.value },
  max_concurrent_runs: 3,
  timeout_seconds: 3600,
  queue: { enabled: true },
  parameters: [
    { name: "src_path", default: "" },
    { name: "result_path", default: "" },
    { name: "pytest_args", default: "[]" },
  ],
  tasks: [
    {
      task_key: RUNNER_TASK_KEY,
      environment_key: "default",
      // Serverless auto-optimization retries a failed task, and failed tests fail the task.
      disable_auto_optimization: true,
      spark_python_task: {
        python_file: input.runnerPath,
        source: "WORKSPACE",
        parameters: [
          "{{job.parameters.src_path}}",
          "{{job.parameters.result_path}}",
          "{{job.parameters.pytest_args}}",
        ],
      },
    },
  ],
  environments: [
    {
      environment_key: "default",
      spec: { environment_version: "2", dependencies: [...input.dependencies] },
    },
  ],
});

/** Sortable and dated, so cleanup reads the age from the folder name. */
export const testRunId = (now: number, suffix: string) => {
  const stamp = DateTime.formatIso(DateTime.makeUnsafe(now))
    .replace(/[-:]/g, "")
    .replace(/\.\d+Z$/, "Z");
  return `${stamp}-${suffix}`;
};

export const testRunStartedAt = (id: string): number | undefined => {
  const match = /^(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})Z-/.exec(id);
  if (match === null) return undefined;
  const [, year, month, day, hour, minute, second] = match;
  const millis = Date.UTC(+year!, +month! - 1, +day!, +hour!, +minute!, +second!);
  return Number.isFinite(millis) ? millis : undefined;
};
