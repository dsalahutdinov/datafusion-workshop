export interface VertexFeatures {
  id: string;
  pagerank: number | null;
}

export interface GraphEdge {
  src: string;
  dst: string;
  total: number;
  txs: number;
}

export interface GraphResponse {
  vertex: VertexFeatures;
  nodes: VertexFeatures[];
  edges: GraphEdge[];
  truncated: boolean;
}

// Выбор кликом на графе: узел (id счёта) или ребро (id в vis —
// `e${индекс}` строки GraphResponse.edges, так их строит GraphView).
export type Selection =
  | { kind: "node"; id: string }
  | { kind: "edge"; id: string };
