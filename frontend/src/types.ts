export type GraphLayer = 'unified' | 'signals' | 'fundamentals' | 'errors';
export type LodSetting = 'auto' | 'macro' | 'detail';

export interface GraphNode {
  id: string;
  kind: string;
  label: string;
  group: string;
  direction: string;
  strength: number;
  weight: number;
  epoch_sec: number;
  time_bucket: string;
  details: string;
  strategy?: string;
  stage?: string;
  platform?: string;
  price_level?: number;
  color: string;
  size: number;
}

export interface GraphLink {
  source: string;
  target: string;
  relType: string;
}

export interface GraphMeta {
  exists: boolean;
  layer: string;
  lod: string;
  database: string;
  node_count: number;
  link_count: number;
  truncated: boolean;
  timings_ms?: {
    elapsed_ms?: number;
    execute_ms?: number;
  };
}

export interface GraphPayload {
  nodes: GraphNode[];
  links: GraphLink[];
  meta: GraphMeta;
}

export interface TradeLeg {
  id: string;
  timeframe: string;
  next_htf: string;
  entry_price: number;
  tp_target: number;
  tp_satisfied: boolean;
  htf_trigger_satisfied: boolean;
  action: string;
  trail_stop: number;
  ts: string;
  rationale: string;
  trigger_pattern?: string;
  htf_pattern?: string;
}

export interface ErrorItem {
  id: string;
  kind: string;
  severity: string;
  timeframe: string;
  ts: string;
  source_id: string;
  target_id: string;
  lesson: string;
  resolution: string;
  similar_to?: string;
  similarity?: number;
}

export interface FundamentalItem {
  id: string;
  currency: string;
  title: string;
  ts: string;
  timeframe_scope: string;
  stage: string;
  strength: number;
  impact_score: number;
  bias: string;
  actual: string;
  forecast: string;
  chain_id: string;
  sequence: number;
  summary: string;
  evolves_to?: string;
  strength_delta?: number;
}

export interface StoreSchemaInfo {
  exists: boolean;
  path: string;
  size_bytes?: number;
  labels?: Array<{ label: string; count: number }>;
  relationships?: Array<{ relType: string; count: number }>;
}
