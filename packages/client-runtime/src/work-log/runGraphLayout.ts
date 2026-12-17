export interface RunGraphNodeInput {
  readonly id: string;
  /** A source the run reads but does not write. Always in the first layer. */
  readonly external?: boolean | undefined;
}

export interface RunGraphEdgeInput {
  readonly from: string;
  readonly to: string;
}

export interface RunGraphNode {
  readonly id: string;
  readonly external: boolean;
  readonly layer: number;
  readonly order: number;
  readonly x: number;
  readonly y: number;
}

export interface RunGraphEdge {
  readonly from: string;
  readonly to: string;
  readonly x1: number;
  readonly y1: number;
  readonly x2: number;
  readonly y2: number;
}

export interface RunGraphLayout {
  /** In layer order, then top to bottom: the Tab order. */
  readonly nodes: ReadonlyArray<RunGraphNode>;
  readonly edges: ReadonlyArray<RunGraphEdge>;
  readonly width: number;
  readonly height: number;
}

export const RUN_GRAPH_NODE_WIDTH = 118;
export const RUN_GRAPH_NODE_HEIGHT = 36;
const COLUMN_GAP = 16;
const ROW_GAP = 10;

function sortLayer(
  layer: Array<number>,
  neighbors: ReadonlyArray<ReadonlyArray<number>>,
  position: Array<number>,
) {
  const key = layer.map((node) => {
    const linked = neighbors[node] ?? [];
    if (linked.length === 0) return position[node] ?? 0;
    return linked.reduce((sum, other) => sum + (position[other] ?? 0), 0) / linked.length;
  });
  const indexes = layer.map((_, index) => index);
  // Ties keep the previous order, so the result is stable.
  indexes.sort((a, b) => (key[a] ?? 0) - (key[b] ?? 0) || a - b);
  const sorted = indexes.map((index) => layer[index] ?? 0);
  sorted.forEach((node, index) => {
    layer[index] = node;
    position[node] = index;
  });
}

/**
 * A layered left-to-right layout. A node's layer is its longest upstream path. Each layer is
 * ordered by the mean position of its inputs, then of its outputs. Edges that close a cycle are
 * dropped. An edge from an unknown node adds that node as an external source.
 */
export function layoutRunGraph(
  inputNodes: ReadonlyArray<RunGraphNodeInput>,
  inputEdges: ReadonlyArray<RunGraphEdgeInput>,
): RunGraphLayout {
  const index = new Map<string, number>();
  const ids: Array<string> = [];
  const external: Array<boolean> = [];
  const add = (id: string, isExternal: boolean) => {
    const known = index.get(id);
    if (known !== undefined) return known;
    index.set(id, ids.length);
    ids.push(id);
    external.push(isExternal);
    return ids.length - 1;
  };
  for (const node of inputNodes) add(node.id, node.external === true);
  const edgeKeys = new Set<string>();
  const edgePairs: Array<[number, number]> = [];
  for (const edge of inputEdges) {
    const to = index.get(edge.to);
    if (to === undefined || external[to] || edge.from === edge.to) continue;
    const from = add(edge.from, true);
    const key = `${from}>${to}`;
    if (edgeKeys.has(key)) continue;
    edgeKeys.add(key);
    edgePairs.push([from, to]);
  }

  const count = ids.length;
  const outgoing: Array<Array<number>> = Array.from({ length: count }, () => []);
  for (const [from, to] of edgePairs) outgoing[from]?.push(to);

  // Iterative depth-first search: an edge to a node still on the stack closes a cycle.
  const state = new Uint8Array(count);
  const dropped = new Set<string>();
  for (let root = 0; root < count; root++) {
    if (state[root] !== 0) continue;
    const stack: Array<[number, number]> = [[root, 0]];
    state[root] = 1;
    while (stack.length > 0) {
      const top = stack[stack.length - 1]!;
      const [node, next] = top;
      const targets = outgoing[node] ?? [];
      if (next >= targets.length) {
        state[node] = 2;
        stack.pop();
        continue;
      }
      top[1] = next + 1;
      const target = targets[next]!;
      if (state[target] === 1) dropped.add(`${node}>${target}`);
      else if (state[target] === 0) {
        state[target] = 1;
        stack.push([target, 0]);
      }
    }
  }
  const kept = edgePairs.filter(([from, to]) => !dropped.has(`${from}>${to}`));

  const inputs: Array<Array<number>> = Array.from({ length: count }, () => []);
  const outputs: Array<Array<number>> = Array.from({ length: count }, () => []);
  const indegree = new Array<number>(count).fill(0);
  for (const [from, to] of kept) {
    inputs[to]?.push(from);
    outputs[from]?.push(to);
    indegree[to] = (indegree[to] ?? 0) + 1;
  }

  const layerOf = new Array<number>(count).fill(0);
  const queue: Array<number> = [];
  for (let node = 0; node < count; node++) if (indegree[node] === 0) queue.push(node);
  for (let head = 0; head < queue.length; head++) {
    const node = queue[head]!;
    for (const target of outputs[node] ?? []) {
      layerOf[target] = Math.max(layerOf[target] ?? 0, (layerOf[node] ?? 0) + 1);
      indegree[target] = (indegree[target] ?? 0) - 1;
      if (indegree[target] === 0) queue.push(target);
    }
  }

  const layerCount = count === 0 ? 0 : Math.max(...layerOf) + 1;
  const layers: Array<Array<number>> = Array.from({ length: layerCount }, () => []);
  const position = new Array<number>(count).fill(0);
  for (let node = 0; node < count; node++) {
    const layer = layers[layerOf[node] ?? 0]!;
    position[node] = layer.length;
    layer.push(node);
  }
  for (let layer = 1; layer < layerCount; layer++) sortLayer(layers[layer]!, inputs, position);
  for (let layer = layerCount - 2; layer >= 0; layer--) {
    sortLayer(layers[layer]!, outputs, position);
  }

  const tallest = Math.max(0, ...layers.map((layer) => layer.length));
  const rowStep = RUN_GRAPH_NODE_HEIGHT + ROW_GAP;
  const columnStep = RUN_GRAPH_NODE_WIDTH + COLUMN_GAP;
  const nodes: Array<RunGraphNode> = [];
  const placed = new Map<number, RunGraphNode>();
  layers.forEach((layer, layerIndex) => {
    const offset = ((tallest - layer.length) * rowStep) / 2;
    layer.forEach((node, order) => {
      const entry: RunGraphNode = {
        id: ids[node]!,
        external: external[node] ?? false,
        layer: layerIndex,
        order,
        x: layerIndex * columnStep,
        y: offset + order * rowStep,
      };
      nodes.push(entry);
      placed.set(node, entry);
    });
  });
  const edges = kept.map(([from, to]): RunGraphEdge => {
    const source = placed.get(from)!;
    const target = placed.get(to)!;
    return {
      from: source.id,
      to: target.id,
      x1: source.x + RUN_GRAPH_NODE_WIDTH,
      y1: source.y + RUN_GRAPH_NODE_HEIGHT / 2,
      x2: target.x,
      y2: target.y + RUN_GRAPH_NODE_HEIGHT / 2,
    };
  });
  return {
    nodes,
    edges,
    width: layerCount === 0 ? 0 : layerCount * columnStep - COLUMN_GAP,
    height: tallest === 0 ? 0 : tallest * rowStep - ROW_GAP,
  };
}
