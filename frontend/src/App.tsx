import React, { useCallback, useEffect, useMemo, useState } from 'react';
import {
  Activity,
  AlertTriangle,
  Cpu,
  Database,
  GitBranch,
  Layers,
  Play,
  RefreshCw,
  Terminal,
  TrendingUp,
} from 'lucide-react';
import { CosmosGraphView } from './components/CosmosGraphView';
import type {
  ErrorItem,
  FundamentalItem,
  GraphLayer,
  GraphNode,
  GraphPayload,
  LodSetting,
  StoreSchemaInfo,
  TradeLeg,
} from './types';

type RightTab = 'inspector' | 'trailing' | 'fundamentals' | 'errors' | 'cypher';

const PRESET_QUERIES = [
  {
    label: 'Unified Label Counts',
    cypher: 'MATCH (n) UNWIND labels(n) AS label RETURN label, count(*) AS total ORDER BY total DESC LIMIT 20',
  },
  {
    label: 'Trailing TP Escalation (LTF -> HTF)',
    cypher:
      'MATCH (t:TradeLeg) RETURN t.timeframe AS tf, t.next_htf AS next_htf, t.tp_target AS tp, t.action AS action, t.trail_stop AS trail_stop ORDER BY t.ts ASC LIMIT 10',
  },
  {
    label: 'Fundamental Progression Chains',
    cypher:
      'MATCH (a:Fundamental)-[r:EVOLVES_TO]->(b:Fundamental) RETURN a.title AS from_event, a.stage AS from_stage, b.title AS to_event, b.stage AS to_stage, r.strength_delta AS delta LIMIT 20',
  },
  {
    label: 'Vector Similarity Clusters (Signal)',
    cypher:
      'MATCH (a:Signal)-[r:SIMILAR_PATTERN]->(b:Signal) RETURN a.timeframe AS tf_a, a.pattern AS pat_a, b.timeframe AS tf_b, b.pattern AS pat_b, r.similarity AS sim ORDER BY sim DESC LIMIT 15',
  },
  {
    label: 'Clash & Mistake Memory',
    cypher:
      'MATCH (e:ErrorEvent)-[r:RESEMBLES_MISTAKE]->(h:ErrorEvent) RETURN e.kind AS kind, e.timeframe AS tf, e.lesson AS clash, h.lesson AS historical_lesson, r.similarity AS sim LIMIT 15',
  },
];

const IS_STATIC_BUILD = import.meta.env.VITE_STATIC_DEMO === 'true';

interface StaticDemoSnapshot {
  graphs: Record<string, GraphPayload>;
  stats: { stores: Record<string, StoreSchemaInfo> };
  trailingTp: { legs: TradeLeg[] };
  fundamentals: { fundamentals: FundamentalItem[] };
  errors: { errors: ErrorItem[] };
  presets: Record<string, unknown>;
}

let staticDemoPromise: Promise<StaticDemoSnapshot> | null = null;

function loadStaticDemo(): Promise<StaticDemoSnapshot> {
  if (!staticDemoPromise) {
    staticDemoPromise = fetch(`${import.meta.env.BASE_URL}demo-data.json`).then((res) => {
      if (!res.ok) throw new Error(`Failed to load static demo snapshot (${res.status})`);
      return res.json() as Promise<StaticDemoSnapshot>;
    });
  }
  return staticDemoPromise;
}

async function fetchApiJson<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, init);
  const contentType = res.headers.get('content-type') || '';
  if (!res.ok || !contentType.includes('application/json')) {
    throw new Error(`API unavailable (${res.status})`);
  }
  return res.json() as Promise<T>;
}

function buildStaticGraphPayload(
  demo: StaticDemoSnapshot,
  layer: GraphLayer,
  lod: 'macro' | 'detail',
  timeframe: string,
  limit: number,
): GraphPayload {
  const tfKey = lod === 'macro' ? 'ALL' : timeframe;
  const raw = demo.graphs[`${layer}:${lod}:${tfKey}`] ?? demo.graphs[`${layer}:detail:ALL`];
  if (!raw) {
    return {
      nodes: [],
      links: [],
      meta: { exists: false, layer, lod, database: `${layer}.rl`, node_count: 0, link_count: 0, truncated: false },
    };
  }
  const nodes = raw.nodes.slice(0, limit);
  const nodeIds = new Set(nodes.map((n) => n.id));
  const links = raw.links.filter((l) => nodeIds.has(l.source) && nodeIds.has(l.target));
  return {
    nodes,
    links,
    meta: {
      ...raw.meta,
      node_count: nodes.length,
      link_count: links.length,
      truncated: raw.nodes.length > limit || raw.meta.truncated,
    },
  };
}

export const App: React.FC = () => {
  const [layer, setLayer] = useState<GraphLayer>('unified');
  const [lodSetting, setLodSetting] = useState<LodSetting>('auto');
  const [zoomScale, setZoomScale] = useState<number>(1.0);
  const [timeframe, setTimeframe] = useState<string>('ALL');
  const [gpuBudget, setGpuBudget] = useState<number>(250);
  const [simEnabled, setSimEnabled] = useState<boolean>(true);
  const [staticMode, setStaticMode] = useState<boolean>(IS_STATIC_BUILD);

  const [graphData, setGraphData] = useState<GraphPayload | null>(null);
  const [stores, setStores] = useState<Record<string, StoreSchemaInfo>>({});
  const [trailingLegs, setTrailingLegs] = useState<TradeLeg[]>([]);
  const [fundamentals, setFundamentals] = useState<FundamentalItem[]>([]);
  const [errors, setErrors] = useState<ErrorItem[]>([]);

  const [selectedNode, setSelectedNode] = useState<GraphNode | null>(null);
  const [neighbors, setNeighbors] = useState<GraphNode[]>([]);
  const [activeTab, setActiveTab] = useState<RightTab>('trailing');

  const [cypherInput, setCypherInput] = useState<string>(PRESET_QUERIES[1].cypher);
  const [cypherResult, setCypherResult] = useState<string>('');
  const [loading, setLoading] = useState<boolean>(false);
  const [pipelineRunning, setPipelineRunning] = useState<boolean>(false);

  // Compute effective LOD with hysteresis when in Auto LOD mode
  const effectiveLod = useMemo<'macro' | 'detail'>(() => {
    if (layer !== 'unified') return 'detail';
    if (lodSetting === 'macro') return 'macro';
    if (lodSetting === 'detail') return 'detail';
    return zoomScale < 0.65 ? 'macro' : 'detail';
  }, [layer, lodSetting, zoomScale]);

  const fetchGraph = useCallback(async () => {
    setLoading(true);
    try {
      if (!staticMode) {
        try {
          const params = new URLSearchParams({
            layer,
            lod: effectiveLod,
            timeframe,
            limit: String(gpuBudget),
          });
          const data = await fetchApiJson<GraphPayload>(`/api/graph?${params.toString()}`);
          setGraphData(data);
          return;
        } catch {
          setStaticMode(true);
        }
      }
      const demo = await loadStaticDemo();
      setGraphData(buildStaticGraphPayload(demo, layer, effectiveLod, timeframe, gpuBudget));
    } finally {
      setLoading(false);
    }
  }, [layer, effectiveLod, timeframe, gpuBudget, staticMode]);

  const fetchSidePanels = useCallback(async () => {
    if (!staticMode) {
      try {
        const [statsJson, tpJson, fundJson, errJson] = await Promise.all([
          fetchApiJson<{ stores?: Record<string, StoreSchemaInfo> }>('/api/stats'),
          fetchApiJson<{ legs?: TradeLeg[] }>('/api/trailing-tp'),
          fetchApiJson<{ fundamentals?: FundamentalItem[] }>('/api/fundamentals'),
          fetchApiJson<{ errors?: ErrorItem[] }>('/api/errors'),
        ]);
        setStores(statsJson.stores || {});
        setTrailingLegs(tpJson.legs || []);
        setFundamentals(fundJson.fundamentals || []);
        setErrors(errJson.errors || []);
        return;
      } catch {
        setStaticMode(true);
      }
    }
    const demo = await loadStaticDemo();
    setStores(demo.stats?.stores || {});
    setTrailingLegs(demo.trailingTp?.legs || []);
    setFundamentals(demo.fundamentals?.fundamentals || []);
    setErrors(demo.errors?.errors || []);
  }, [staticMode]);

  useEffect(() => {
    fetchGraph();
  }, [fetchGraph]);

  useEffect(() => {
    fetchSidePanels();
  }, [fetchSidePanels]);

  const handleRunPipeline = async () => {
    if (staticMode) return;
    setPipelineRunning(true);
    try {
      await fetch('/api/pipeline/run', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ use_csv: false, hours: 96 }),
      });
      await Promise.all([fetchGraph(), fetchSidePanels()]);
    } finally {
      setPipelineRunning(false);
    }
  };

  const handleRunCypher = async (queryText?: string) => {
    const q = (queryText ?? cypherInput).trim();
    if (!q) return;
    if (!staticMode) {
      try {
        const data = await fetchApiJson('/api/query', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ layer, cypher: q, max_rows: 50 }),
        });
        setCypherResult(JSON.stringify(data, null, 2));
        return;
      } catch {
        setStaticMode(true);
      }
    }
    const demo = await loadStaticDemo();
    const presetResult = demo.presets?.[`${layer}:${q}`];
    if (presetResult) {
      setCypherResult(JSON.stringify(presetResult, null, 2));
    } else {
      setCypherResult(
        JSON.stringify(
          {
            mode: 'static_demo',
            message:
              'Custom Cypher execution requires the local Python backend (python3 backend/server.py). Preset queries above work offline.',
          },
          null,
          2,
        ),
      );
    }
  };

  const handleSelectNode = useCallback((node: GraphNode | null, nbs: GraphNode[]) => {
    setSelectedNode(node);
    setNeighbors(nbs);
    if (node) setActiveTab('inspector');
  }, []);

  const unifiedBytes = stores.unified?.size_bytes ?? 0;

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="brand">
          <GitBranch size={18} className="brand-icon" />
          <div>
            <div className="brand-title">Relate Forex Intelligence</div>
            <div className="brand-sub">
              Separated .rl Agents → Unified <code>graph.rl</code> · cosmos.gl GPU
            </div>
          </div>
        </div>

        <div className="controls-row">
          <div className="control-group">
            <Layers size={14} />
            <label>Store Layer</label>
            <select value={layer} onChange={(e) => setLayer(e.target.value as GraphLayer)}>
              <option value="unified">Unified (graph.rl)</option>
              <option value="signals">Signals (signals.rl)</option>
              <option value="fundamentals">Fundamentals (fundamentals.rl)</option>
              <option value="errors">Errors &amp; Clashes (errors.rl)</option>
            </select>
          </div>

          <div className="control-group">
            <Activity size={14} />
            <label>Timeframe</label>
            <select value={timeframe} onChange={(e) => setTimeframe(e.target.value)}>
              <option value="ALL">All (H4→M5)</option>
              <option value="H4">H4</option>
              <option value="H1">H1</option>
              <option value="M15">M15</option>
              <option value="M5">M5</option>
            </select>
          </div>

          <div className="control-group">
            <Cpu size={14} />
            <label>Zoom LOD</label>
            <select value={lodSetting} onChange={(e) => setLodSetting(e.target.value as LodSetting)}>
              <option value="auto">Auto (Zoom Shrink)</option>
              <option value="macro">Macro Clusters</option>
              <option value="detail">Full Detail</option>
            </select>
          </div>

          <div className="control-group budget-control">
            <label>GPU Max Nodes: {gpuBudget}</label>
            <input
              type="range"
              min={40}
              max={400}
              step={10}
              value={gpuBudget}
              onChange={(e) => setGpuBudget(Number(e.target.value))}
            />
          </div>

          <button
            className={`btn btn-ghost ${simEnabled ? 'btn-active' : ''}`}
            onClick={() => setSimEnabled((v) => !v)}
            title="Toggle cosmos.gl GPU physics"
          >
            <Play size={14} />
            {simEnabled ? 'Physics On' : 'Paused'}
          </button>

          <button
            className="btn btn-primary"
            onClick={handleRunPipeline}
            disabled={pipelineRunning || staticMode}
            title={staticMode ? 'Static GitHub Pages demo — run backend/server.py locally to re-run agents' : undefined}
          >
            <RefreshCw size={14} className={pipelineRunning ? 'spin' : ''} />
            {staticMode ? 'Static Snapshot' : pipelineRunning ? 'Running 5 Agents...' : 'Re-run 5 Agents'}
          </button>
        </div>
      </header>

      <main className="workspace">
        <section className="graph-stage">
          <div className="hud-bar">
            <span className="badge badge-cyan">
              LOD: {effectiveLod === 'macro' ? 'Macro Clusters (Zoomed Out)' : 'Detailed Nodes'}
            </span>
            <span className="badge">
              Nodes: {graphData?.meta.node_count ?? 0} · Links: {graphData?.meta.link_count ?? 0}
            </span>
            <span className="badge">
              Zoom: {zoomScale.toFixed(2)}x
            </span>
            <span className="badge badge-green">
              Relate Query: {(graphData?.meta.timings_ms?.elapsed_ms ?? 0).toFixed(2)} ms
            </span>
            <span className="badge">
              graph.rl: {(unifiedBytes / 1024).toFixed(0)} KB
            </span>
            {staticMode && <span className="badge badge-amber">Static Demo</span>}
            {loading && <span className="badge badge-amber">Loading...</span>}
          </div>

          <CosmosGraphView
            nodes={graphData?.nodes ?? []}
            links={graphData?.links ?? []}
            selectedNodeId={selectedNode?.id ?? null}
            simulationEnabled={simEnabled}
            onSelectNode={handleSelectNode}
            onZoomScaleChange={setZoomScale}
          />

          <div className="legend-bar">
            <span><i className="dot" style={{ background: '#38bdf8' }} /> TimeHeader (◆)</span>
            <span><i className="dot" style={{ background: '#22c55e' }} /> Bullish Signal (●)</span>
            <span><i className="dot" style={{ background: '#f43f5e' }} /> Bearish Signal (●)</span>
            <span><i className="dot" style={{ background: '#f59e0b' }} /> Fundamental (★)</span>
            <span><i className="dot" style={{ background: '#a855f7' }} /> AI Cluster (⬡)</span>
            <span><i className="dot" style={{ background: '#14b8a6' }} /> Trailing TP Leg (■)</span>
            <span><i className="dot" style={{ background: '#ef4444' }} /> Error / Clash (✖)</span>
          </div>
        </section>

        <aside className="side-panel">
          <div className="tabs">
            <button
              className={activeTab === 'trailing' ? 'tab active' : 'tab'}
              onClick={() => setActiveTab('trailing')}
            >
              <TrendingUp size={14} /> Trailing TP
            </button>
            <button
              className={activeTab === 'fundamentals' ? 'tab active' : 'tab'}
              onClick={() => setActiveTab('fundamentals')}
            >
              <Database size={14} /> Macro
            </button>
            <button
              className={activeTab === 'errors' ? 'tab active' : 'tab'}
              onClick={() => setActiveTab('errors')}
            >
              <AlertTriangle size={14} /> Clashes ({errors.length})
            </button>
            <button
              className={activeTab === 'inspector' ? 'tab active' : 'tab'}
              onClick={() => setActiveTab('inspector')}
            >
              Node
            </button>
            <button
              className={activeTab === 'cypher' ? 'tab active' : 'tab'}
              onClick={() => setActiveTab('cypher')}
            >
              <Terminal size={14} /> Cypher
            </button>
          </div>

          <div className="tab-body">
            {activeTab === 'trailing' && (
              <div className="panel-stack">
                <div className="section-note">
                  <strong>Top-Down Bias (H4 → M5) · Bottom-Up Execution (M5 → H4):</strong>
                  <p>
                    When an LTF Take Profit is hit, the agent checks the next Higher Timeframe.
                    If the HTF trigger is not yet satisfied, it converts into a <code>TRAIL_TP</code> until HTF target completes.
                  </p>
                </div>
                {trailingLegs.map((leg) => (
                  <div key={leg.id} className="card">
                    <div className="card-head">
                      <span className="tf-pill">{leg.timeframe} → {leg.next_htf}</span>
                      <span
                        className={`action-pill ${
                          leg.action === 'CLOSE_AT_HTF_TARGET' ? 'pill-close' : 'pill-trail'
                        }`}
                      >
                        {leg.action}
                      </span>
                    </div>
                    <div className="metrics-grid">
                      <div><span>Entry</span><b>{leg.entry_price}</b></div>
                      <div><span>TP Target</span><b>{leg.tp_target}</b></div>
                      <div><span>Trail Stop</span><b>{leg.trail_stop}</b></div>
                      <div><span>HTF Triggered</span><b>{leg.htf_trigger_satisfied ? 'YES' : 'NO'}</b></div>
                    </div>
                    <p className="card-desc">{leg.rationale}</p>
                  </div>
                ))}

                <div className="stores-box">
                  <h4>Separated .rl Stores → Unified graph.rl</h4>
                  {(['signals', 'fundamentals', 'errors', 'unified'] as const).map((k) => {
                    const info = stores[k];
                    return (
                      <div key={k} className="store-row">
                        <span>{k}.rl</span>
                        <span>{info?.exists ? `${((info.size_bytes ?? 0) / 1024).toFixed(0)} KB` : 'missing'}</span>
                      </div>
                    );
                  })}
                </div>
              </div>
            )}

            {activeTab === 'fundamentals' && (
              <div className="panel-stack">
                <div className="section-note">
                  <strong>Fundamental Strength Evolution:</strong>
                  <p>
                    Weak early releases link forward (<code>EVOLVES_TO</code>) as momentum builds.
                    Zooming out in cosmos.gl shrinks each chain into a single Macro Cluster.
                  </p>
                </div>
                {fundamentals.map((f) => (
                  <div key={f.id} className="card">
                    <div className="card-head">
                      <span className="tf-pill">{f.currency} · {f.timeframe_scope}</span>
                      <span className={`stage-pill stage-${f.stage}`}>{f.stage.toUpperCase()} ({Math.round(f.strength * 100)}%)</span>
                    </div>
                    <div className="card-title">{f.title}</div>
                    <div className="metrics-grid">
                      <div><span>Actual</span><b>{f.actual}</b></div>
                      <div><span>Forecast</span><b>{f.forecast}</b></div>
                      <div><span>Bias</span><b>{f.bias}</b></div>
                      <div><span>Chain</span><b>{f.chain_id}</b></div>
                    </div>
                    <p className="card-desc">{f.summary}</p>
                    {f.evolves_to && (
                      <div className="evolve-line">
                        → Evolves to <code>{f.evolves_to}</code> (+{f.strength_delta})
                      </div>
                    )}
                  </div>
                ))}
              </div>
            )}

            {activeTab === 'errors' && (
              <div className="panel-stack">
                <div className="section-note">
                  <strong>Error &amp; Clash Memory (errors.rl):</strong>
                  <p>
                    Detects LTF-vs-HTF clashes, multi-platform divergences, and matches new setups against past mistakes via <code>vector.similarity.cosine</code>.
                  </p>
                </div>
                {errors.map((err) => (
                  <div key={err.id} className="card card-error">
                    <div className="card-head">
                      <span className="err-kind">{err.kind}</span>
                      <span className="tf-pill">{err.timeframe} · {err.severity}</span>
                    </div>
                    <p className="card-desc">{err.lesson}</p>
                    <div className="resolution-line">Fix: {err.resolution}</div>
                    {err.similar_to && (
                      <div className="sim-line">
                        Matches mistake <code>{err.similar_to}</code> (cosine sim: {err.similarity})
                      </div>
                    )}
                  </div>
                ))}
              </div>
            )}

            {activeTab === 'inspector' && (
              <div className="panel-stack">
                {!selectedNode ? (
                  <div className="section-note">
                    Click any node in the cosmos.gl canvas to inspect its Relate properties and connected neighbors.
                  </div>
                ) : (
                  <div className="card">
                    <div className="card-head">
                      <span className="tf-pill">{selectedNode.kind}</span>
                      <span className="badge">{selectedNode.group}</span>
                    </div>
                    <div className="card-title">{selectedNode.label}</div>
                    <div className="metrics-grid">
                      <div><span>ID</span><b>{selectedNode.id}</b></div>
                      <div><span>Direction</span><b>{selectedNode.direction}</b></div>
                      <div><span>Strength</span><b>{selectedNode.strength}</b></div>
                      <div><span>Time Bucket</span><b>{selectedNode.time_bucket || '—'}</b></div>
                      {selectedNode.strategy && <div><span>Strategy</span><b>{selectedNode.strategy}</b></div>}
                      {selectedNode.platform && <div><span>Platform</span><b>{selectedNode.platform}</b></div>}
                    </div>
                    <p className="card-desc">{selectedNode.details}</p>

                    <h4 className="neighbors-title">Connected Neighbors ({neighbors.length})</h4>
                    <div className="neighbor-list">
                      {neighbors.slice(0, 14).map((nb) => (
                        <button
                          key={nb.id}
                          className="neighbor-chip"
                          onClick={() => handleSelectNode(nb, [])}
                        >
                          <i className="dot" style={{ background: nb.color }} />
                          <span>{nb.kind}: {nb.label}</span>
                        </button>
                      ))}
                    </div>
                  </div>
                )}
              </div>
            )}

            {activeTab === 'cypher' && (
              <div className="panel-stack">
                <div className="section-note">
                  Runs via <code>relate query --database {layer}.rl --read-only --mode envelope</code>
                </div>
                <div className="preset-list">
                  {PRESET_QUERIES.map((pq) => (
                    <button
                      key={pq.label}
                      className="preset-btn"
                      onClick={() => {
                        setCypherInput(pq.cypher);
                        handleRunCypher(pq.cypher);
                      }}
                    >
                      {pq.label}
                    </button>
                  ))}
                </div>
                <textarea
                  className="cypher-box"
                  rows={4}
                  value={cypherInput}
                  onChange={(e) => setCypherInput(e.target.value)}
                />
                <button className="btn btn-primary" onClick={() => handleRunCypher()}>
                  Execute Read-Only Query
                </button>
                {cypherResult && (
                  <pre className="cypher-output">{cypherResult}</pre>
                )}
              </div>
            )}
          </div>
        </aside>
      </main>
    </div>
  );
};

export default App;
