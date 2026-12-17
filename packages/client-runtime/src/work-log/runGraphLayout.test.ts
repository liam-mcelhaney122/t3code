import { describe, expect, it } from "vite-plus/test";

import { layoutRunGraph } from "./runGraphLayout.ts";

function placement(layout: ReturnType<typeof layoutRunGraph>) {
  return layout.nodes.map((node) => `${node.layer}:${node.order}:${node.id}`);
}

describe("layoutRunGraph", () => {
  it("puts each node in the layer of its longest upstream path", () => {
    const layout = layoutRunGraph(
      [{ id: "a" }, { id: "b" }, { id: "c" }, { id: "d" }],
      [
        { from: "a", to: "b" },
        { from: "b", to: "c" },
        { from: "a", to: "c" },
        { from: "c", to: "d" },
      ],
    );
    expect(placement(layout)).toEqual(["0:0:a", "1:0:b", "2:0:c", "3:0:d"]);
    expect(layout.edges).toHaveLength(4);
    expect(layout.width).toBeGreaterThan(0);
  });

  it("orders a layer by the mean position of its inputs", () => {
    const layout = layoutRunGraph(
      [{ id: "s1" }, { id: "s2" }, { id: "fromS2" }, { id: "fromS1" }],
      [
        { from: "s2", to: "fromS2" },
        { from: "s1", to: "fromS1" },
      ],
    );
    expect(placement(layout)).toEqual(["0:0:s1", "0:1:s2", "1:0:fromS1", "1:1:fromS2"]);
  });

  it("drops the edge that closes a cycle and terminates", () => {
    const layout = layoutRunGraph(
      [{ id: "a" }, { id: "b" }, { id: "c" }],
      [
        { from: "a", to: "b" },
        { from: "b", to: "c" },
        { from: "c", to: "a" },
        { from: "a", to: "a" },
      ],
    );
    expect(placement(layout)).toEqual(["0:0:a", "1:0:b", "2:0:c"]);
    expect(layout.edges.map((edge) => `${edge.from}>${edge.to}`)).toEqual(["a>b", "b>c"]);
  });

  it("keeps external sources in the first layer and adds unknown inputs as sources", () => {
    const layout = layoutRunGraph(
      [{ id: "raw", external: true }, { id: "silver" }, { id: "gold" }],
      [
        { from: "raw", to: "silver" },
        { from: "silver", to: "gold" },
        { from: "upstream", to: "gold" },
        { from: "gold", to: "raw" },
      ],
    );
    const byId = new Map(layout.nodes.map((node) => [node.id, node]));
    expect(byId.get("raw")).toMatchObject({ layer: 0, external: true });
    expect(byId.get("upstream")).toMatchObject({ layer: 0, external: true });
    expect(byId.get("gold")?.layer).toBe(2);
    expect(layout.edges.some((edge) => edge.to === "raw")).toBe(false);
  });

  it("handles an empty graph", () => {
    expect(layoutRunGraph([], [])).toEqual({ nodes: [], edges: [], width: 0, height: 0 });
  });
});
