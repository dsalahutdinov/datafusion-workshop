import { useEffect, useRef } from "react";
import { DataSet } from "vis-data";
import { Network } from "vis-network";
import type { Options } from "vis-network";
import type { GraphResponse, Selection } from "./types";

interface Props {
  data: GraphResponse | null;
  // Одинарный клик по узлу или ребру — показать карточку (null — клик
  // по пустому месту).
  onSelect: (sel: Selection | null) => void;
}

// Физика раскладки: forceAtlas2Based хорошо раздувает хабы. Рёбра
// масштабируются по сумме переводов (value) — толстые = крупные.
const OPTIONS: Options = {
  physics: {
    solver: "forceAtlas2Based",
    forceAtlas2Based: { gravitationalConstant: -80, springLength: 120 },
    stabilization: { iterations: 200 },
  },
  interaction: { hover: true, tooltipDelay: 100 },
  nodes: { shape: "dot", size: 12, font: { size: 11 } },
  edges: { arrows: "to", color: "#94a3b8", scaling: { min: 1, max: 12 } },
};

export default function GraphView({ data, onSelect }: Props) {
  const container = useRef<HTMLDivElement>(null);
  const network = useRef<Network | null>(null);

  // Сеть живёт всё время работы страницы; одинарный клик — карточка
  // с метриками узла или ребра (раскрытие узла — кнопкой в карточке).
  useEffect(() => {
    if (!container.current) return;
    const net = new Network(
      container.current,
      { nodes: new DataSet([]), edges: new DataSet([]) },
      OPTIONS,
    );
    net.on(
      "click",
      (params: { nodes: Array<string | number>; edges: Array<string | number> }) => {
        const node = params.nodes[0];
        const edge = params.edges[0];
        if (node != null) onSelect({ kind: "node", id: String(node) });
        else if (edge != null) onSelect({ kind: "edge", id: String(edge) });
        else onSelect(null);
      },
    );
    network.current = net;
    return () => {
      net.destroy();
      network.current = null;
    };
  }, [onSelect]);

  // Новый ответ API — новый набор узлов и рёбер; в подсказке —
  // агрегаты перевода.
  useEffect(() => {
    const net = network.current;
    if (!net) return;
    if (!data) {
      net.setData({ nodes: new DataSet([]), edges: new DataSet([]) });
      return;
    }
    const focus = data.vertex.id;
    const nodes = new DataSet(
      data.nodes.map((n) => ({
        id: n.id,
        label: n.id,
        size: n.id === focus ? 22 : 12,
        color: n.id === focus ? "#f59e0b" : "#60a5fa",
        title: `PageRank ${n.pagerank ?? "—"}`,
      })),
    );
    const edges = new DataSet(
      data.edges.map((e, i) => ({
        // id ребра — `e${i}`: по нему App находит строку data.edges.
        id: `e${i}`,
        from: e.src,
        to: e.dst,
        value: Math.max(e.total, 0.01),
        title:
          `${e.src} → ${e.dst}\n` +
          `сумма ${e.total.toFixed(2)} · переводов ${e.txs}`,
      })),
    );
    net.setData({ nodes, edges });
    net.fit();
  }, [data]);

  return <div className="graph" ref={container} />;
}
