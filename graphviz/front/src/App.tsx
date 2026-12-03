import { useCallback, useEffect, useMemo, useState } from "react";
import { fetchVertex } from "./api";
import GraphView from "./GraphView";
import type { GraphEdge, GraphResponse, Selection, VertexFeatures } from "./types";

// Вершина живёт в hash: /#/070:100428810 — ссылка шарится, серверу
// fallback для произвольных путей не нужен.
function readHash(): string | null {
  return window.location.hash.replace(/^#\/?/, "") || null;
}

function fmt(x: number | null): string {
  return x == null ? "—" : x.toFixed(4);
}

const edgeKey = (e: GraphEdge): string => `${e.src}->${e.dst}`;

// Кнопка раскрытия одного направления выбранной вершины: не загружено —
// кликабельна, в полёте — спиннер, загружено — неактивна.
function ExpandButton(props: {
  id: string;
  dir: "out" | "in";
  label: string;
  expanded: Set<string>;
  loading: string | null;
  onExpand: (id: string, dir: "out" | "in") => void;
}) {
  const key = `${props.id}|${props.dir}`;
  const done = props.expanded.has(key);
  const busy = props.loading === key;
  return (
    <button
      className="toggle-btn"
      disabled={done || props.loading != null}
      title={done ? "связи уже на графе" : undefined}
      onClick={() => props.onExpand(props.id, props.dir)}
    >
      {busy ? (
        <>
          <span className="spinner spinner-sm" /> загрузка…
        </>
      ) : (
        props.label
      )}
    </button>
  );
}

export default function App() {
  const [vertexId, setVertexId] = useState<string | null>(readHash);
  // Накопленные данные: всё, что уже приходило из API (свойства вершин и
  // рёбра по ключу "src->dst"); на канвасе — только включённые рёбра.
  const [nodes, setNodes] = useState<Map<string, VertexFeatures>>(new Map());
  const [edges, setEdges] = useState<Map<string, GraphEdge>>(new Map());
  const [shown, setShown] = useState<Set<string>>(new Set());
  // Раскрытые направления ("id|out"/"id|in") и пометки об усечении.
  const [expanded, setExpanded] = useState<Set<string>>(new Set());
  const [truncated, setTruncated] = useState<Set<string>>(new Set());
  const [loadingFocus, setLoadingFocus] = useState(false);
  const [loadingAction, setLoadingAction] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [sel, setSel] = useState<Selection | null>(null);

  useEffect(() => {
    const onHash = () => setVertexId(readHash());
    window.addEventListener("hashchange", onHash);
    return () => window.removeEventListener("hashchange", onHash);
  }, []);

  // Смена вершины: полный сброс и загрузка фокуса (на канвасе — только
  // вершина, связи раскрываются кнопками из карточки).
  useEffect(() => {
    setNodes(new Map());
    setEdges(new Map());
    setShown(new Set());
    setExpanded(new Set());
    setTruncated(new Set());
    setSel(null);
    setError(null);
    if (!vertexId) return;
    let cancelled = false;
    setLoadingFocus(true);
    fetchVertex(vertexId)
      .then((d) => {
        if (cancelled) return;
        setNodes((prev) => {
          const nm = new Map(prev);
          nm.set(d.vertex.id, d.vertex);
          for (const n of d.nodes) nm.set(n.id, n);
          return nm;
        });
        setEdges((prev) => {
          const em = new Map(prev);
          for (const e of d.edges) em.set(edgeKey(e), e);
          return em;
        });
      })
      .catch((e: Error) => {
        if (!cancelled) setError(e.message);
      })
      .finally(() => {
        if (!cancelled) setLoadingFocus(false);
      });
    return () => {
      cancelled = true;
    };
  }, [vertexId]);

  // Раскрыть направление выбранной вершины: догружаем её рёбра и
  // накладываем на граф (уже показанные связи остаются).
  const expand = useCallback(
    (id: string, dir: "out" | "in") => {
      const key = `${id}|${dir}`;
      if (expanded.has(key) || loadingAction != null) return;
      setLoadingAction(key);
      fetchVertex(id)
        .then((d) => {
          setNodes((prev) => {
            const nm = new Map(prev);
            nm.set(d.vertex.id, d.vertex);
            for (const n of d.nodes) nm.set(n.id, n);
            return nm;
          });
          setEdges((prev) => {
            const em = new Map(prev);
            for (const e of d.edges) em.set(edgeKey(e), e);
            return em;
          });
          const keys = d.edges
            .filter((e) => (dir === "out" ? e.src === id : e.dst === id))
            .map(edgeKey);
          setShown((prev) => new Set([...prev, ...keys]));
          setExpanded((prev) => new Set(prev).add(key));
          if (d.truncated) setTruncated((prev) => new Set(prev).add(key));
          setError(null);
        })
        .catch((e: Error) => setError(e.message))
        .finally(() => setLoadingAction(null));
    },
    [expanded, loadingAction],
  );

  // Сброс к одной вершине: накопленное остаётся в кэше, на канвасе —
  // только фокус.
  const reset = useCallback(() => {
    setShown(new Set());
    setExpanded(new Set());
    setTruncated(new Set());
    setSel(null);
  }, []);

  // Кнопка «Сделать центром» = переход на вершину: та же загрузка, hash
  // меняется.
  const open = useCallback((id: string) => {
    window.location.hash = `/${id}`;
  }, []);

  // Граф для канваса: фокус-вершина плюс концы включённых рёбер.
  const visible = useMemo<GraphResponse | null>(() => {
    const focus = vertexId ? nodes.get(vertexId) : undefined;
    if (!focus) return null;
    const shownEdges: GraphEdge[] = [];
    for (const k of shown) {
      const e = edges.get(k);
      // Страховка: ребро без свойств конца не рисуем.
      if (e && nodes.has(e.src) && nodes.has(e.dst)) shownEdges.push(e);
    }
    const vnodes: VertexFeatures[] = [focus];
    const seen = new Set([focus.id]);
    for (const e of shownEdges) {
      for (const id of [e.src, e.dst]) {
        if (seen.has(id)) continue;
        seen.add(id);
        const n = nodes.get(id);
        if (n) vnodes.push(n);
      }
    }
    return { vertex: focus, nodes: vnodes, edges: shownEdges, truncated: false };
  }, [vertexId, nodes, edges, shown]);

  // Метрики выбранного кликом узла/ребра — из накопленных данных (id
  // ребра в vis — `e${индекс}` строки edges ответа, ушедшего в GraphView).
  const selectedNode = sel?.kind === "node" ? nodes.get(sel.id) ?? null : null;
  const selectedEdge =
    visible && sel?.kind === "edge"
      ? visible.edges[Number(sel.id.slice(1))] ?? null
      : null;
  const focus = vertexId ? nodes.get(vertexId) ?? null : null;

  return (
    <div className="app">
      <header>
        <h1>Граф AML</h1>
        {focus && (
          <div className="vertex-info">
            <code>{focus.id}</code>
            <span>PageRank: {fmt(focus.pagerank)}</span>
            <span>Рёбра: {visible ? visible.edges.length : 0}</span>
          </div>
        )}
        {vertexId && loadingFocus && (
          <span className="muted">
            <span className="spinner" /> загрузка…
          </span>
        )}
        {visible && visible.edges.length > 0 && (
          <button className="toggle-btn" onClick={reset}>
            Сброс
          </button>
        )}
        {!vertexId && (
          <span className="muted">
            Укажите счёт в адресе: /#070:100428810, клик по узлу — карточка
            с кнопками связей
          </span>
        )}
        {vertexId && focus && visible && visible.edges.length === 0 && !loadingFocus && (
          <span className="muted">
            кликните по вершине — в карточке кнопки исходящих и входящих связей
          </span>
        )}
        {error && <span className="error">{error}</span>}
      </header>
      <div className="graph-area">
        <GraphView data={visible} onSelect={setSel} />
        {visible && selectedNode && (
          <aside className="info-panel">
            <code>{selectedNode.id}</code>
            <div>PageRank: {fmt(selectedNode.pagerank)}</div>
            <div className="direction-btns">
              <ExpandButton
                id={selectedNode.id}
                dir="out"
                label="Исходящие"
                expanded={expanded}
                loading={loadingAction}
                onExpand={expand}
              />
              <ExpandButton
                id={selectedNode.id}
                dir="in"
                label="Входящие"
                expanded={expanded}
                loading={loadingAction}
                onExpand={expand}
              />
            </div>
            {(truncated.has(`${selectedNode.id}|out`) ||
              truncated.has(`${selectedNode.id}|in`)) && (
              <div className="hint">показаны крупнейшие связи (лимит API)</div>
            )}
            {selectedNode.id !== visible.vertex.id && (
              <button className="toggle-btn" onClick={() => open(selectedNode.id)}>
                Сделать центром
              </button>
            )}
          </aside>
        )}
        {selectedEdge && (
          <aside className="info-panel">
            <code>
              {selectedEdge.src} → {selectedEdge.dst}
            </code>
            <div>
              Сумма:{" "}
              {selectedEdge.total.toLocaleString("ru-RU", {
                maximumFractionDigits: 2,
              })}
            </div>
            <div>Переводов: {selectedEdge.txs}</div>
          </aside>
        )}
      </div>
    </div>
  );
}
