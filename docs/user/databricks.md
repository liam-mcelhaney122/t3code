# Databricks tests, jobs and pipelines

Agents in T3 Code can run your project's tests on Databricks, start Databricks jobs and pipeline updates, and watch them run. Progress shows in the thread, on every device.

## Set up

1. Install the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) on the machine that runs T3 Code.
2. Sign in on that machine: `databricks auth login --profile <name>`.
3. In **Settings → Source control & issues → Databricks**, enter the profile name. Leave it empty to use the profile the CLI marks as default.

T3 Code uses the CLI's sign-in and saves no Databricks token. When the sign-in expires, the agent tells you to run `databricks auth login` again on that machine. You cannot sign in from a phone or a remote browser.

## What agents can start

Agents can start only the jobs and pipelines that the project's bundle (`databricks.yml`) defines and that are deployed to the profile's workspace. To allow other jobs or pipelines, add their IDs in **Settings → Source control & issues → Databricks**.

T3 Code never deploys a bundle.

## Approvals

Below **Full access**, T3 Code asks you before each start, cancel or repair. It always asks before a pipeline full refresh, because a full refresh deletes and rebuilds table data.

## Tests on Databricks

Ask the agent to run the tests on Databricks. T3 Code copies the project folder (without files in `.gitignore`, `.venv`, `node_modules` and `.git`) to a folder in your workspace user folder, and runs pytest on serverless compute.

The first test run creates one job in your workspace, named `t3code-test-runner · <project>`. Later runs reuse it. The job installs `pytest` and the project's `dev` dependency group from `pyproject.toml`. Test folders older than 7 days are deleted.

For a quick check without serverless start time, run pytest in a terminal with Databricks Connect.

## Watching a run

Open a run's row in the thread to see its tasks, its output and, for tests, the failed cases. A pipeline update shows its tables as a graph. **Open in Databricks** opens the run in the workspace.

A run continues after the agent's turn ends. Open the row again to see its latest state.
