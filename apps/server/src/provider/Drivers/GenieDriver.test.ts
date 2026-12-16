import { expect, it } from "@effect/vitest";
import { GenieDriver, genieModel, genieVersion } from "./GenieDriver.ts";

it("uses the native executable and a distinct driver", () => {
  expect(GenieDriver.driverKind).toBe("genie");
  expect(GenieDriver.defaultConfig().binaryPath).toBe("genie");
});

it("labels discovered models without changing routing or capabilities", () => {
  for (const [name, expected] of [
    ["GPT-6.1-Sol", "Genie-6.1-sol"],
    ["gpt-5.6-Sol", "Genie-5.6-sol"],
    ["GPT-5.4", "Genie-5.4"],
    ["GPT-", "GPT-"],
    ["Other GPT-5.4", "Other GPT-5.4"],
    ["Workspace default", "Workspace default"],
  ] as const) {
    const model = {
      name,
      slug: "genie-code-cli-primary",
      isCustom: false,
      isDefault: true,
      capabilities: null,
    };
    expect(genieModel(model)).toEqual({ ...model, name: expected });
  }
});

it("reads the server version from a handshake and tolerates unknown formats", () => {
  expect(genieVersion("T3 Code/0.6.0 (macOS)")).toBe("0.6.0");
  expect(genieVersion("Genie/0.7.0-beta.1")).toBe("0.7.0-beta.1");
  expect(genieVersion("Genie/0.6")).toBeNull();
  expect(genieVersion("")).toBeNull();
});
