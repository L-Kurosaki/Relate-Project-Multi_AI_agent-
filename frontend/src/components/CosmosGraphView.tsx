import React, { useEffect, useRef, useState } from 'react';
import { Graph, PointShape } from '@cosmograph/cosmos';
import type { GraphLink, GraphNode } from '../types';

interface Props {
  nodes: GraphNode[];
  links: GraphLink[];
  selectedNodeId: string | null;
  simulationEnabled: boolean;
  onSelectNode: (node: GraphNode | null, neighbors: GraphNode[]) => void;
  onZoomScaleChange: (scale: number) => void;
}

function hexToRgba(hex: string, alpha = 1): [number, number, number, number] {
  const clean = hex.replace('#', '');
  const full = clean.length === 3
    ? clean.split('').map((c) => c + c).join('')
    : clean.padEnd(6, '0').slice(0, 6);
  const num = parseInt(full, 16);
  return [
    ((num >> 16) & 255) / 255,
    ((num >> 8) & 255) / 255,
    (num & 255) / 255,
    alpha,
  ];
}

function shapeForKind(kind: string): number {
  switch (kind) {
    case 'TimeHeader':
      return PointShape.Diamond;
    case 'Cluster':
      return PointShape.Hexagon;
    case 'Fundamental':
    case 'FundamentalChain':
      return PointShape.Star;
    case 'ErrorEvent':
      return PointShape.Cross;
    case 'TradeLeg':
      return PointShape.Square;
    case 'Platform':
      return PointShape.Pentagon;
    default:
      return PointShape.Circle;
  }
}

function linkColorForType(relType: string): [number, number, number, number] {
  switch (relType) {
    case 'EVOLVES_TO':
    case 'REINFORCES':
      return [0.96, 0.62, 0.04, 0.85];
    case 'CONTRADICTS':
    case 'FLAGS_SIGNAL':
    case 'FLAGS_FUNDAMENTAL':
    case 'PLATFORM_DIVERGENCE':
    case 'CLUSTER_CLASHES':
      return [0.94, 0.27, 0.27, 0.85];
    case 'ESCALATES_TO':
    case 'TRIGGERED_BY':
    case 'AWAITS_HTF':
      return [0.08, 0.72, 0.65, 0.9];
    case 'NEXT_TIME':
    case 'AT_TIME':
      return [0.22, 0.74, 0.97, 0.45];
    case 'SIMILAR_PATTERN':
    case 'RESEMBLES_MISTAKE':
      return [0.66, 0.33, 0.97, 0.55];
    default:
      return [0.58, 0.64, 0.72, 0.4];
  }
}

export const CosmosGraphView: React.FC<Props> = ({
  nodes,
  links,
  selectedNodeId,
  simulationEnabled,
  onSelectNode,
  onZoomScaleChange,
}) => {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const graphRef = useRef<Graph | null>(null);
  const nodesRef = useRef<GraphNode[]>(nodes);
  const [hovered, setHovered] = useState<{ node: GraphNode; x: number; y: number } | null>(null);

  nodesRef.current = nodes;

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;

    const g = new Graph(el, {
      backgroundColor: '#070b14',
      spaceSize: 2048,
      enableSimulation: simulationEnabled,
      simulationDecay: 900,
      simulationFriction: 0.2,
      simulationGravity: 0.05,
      simulationRepulsion: 0.8,
      simulationLinkSpring: 0.35,
      simulationLinkDistance: 14,
      simulationCollision: 0.8,
      simulationCollisionPadding: 2,
      curvedLinks: true,
      linkDefaultWidth: 1.4,
      linkDefaultArrows: true,
      pointDefaultStrokeWidth: 1.2,
      renderHoveredPointRing: true,
      hoveredPointRingColor: '#f8fafc',
      focusedPointRingColor: '#38bdf8',
      fitViewOnInit: true,
      fitViewDelay: 350,
      fitViewPadding: 0.18,
      enableDrag: true,
      scalePointsOnZoom: true,
      pixelRatio: Math.min(window.devicePixelRatio || 1, 2),
      onPointClick: (index) => {
        const list = nodesRef.current;
        const clicked = list[index];
        if (!clicked) return;
        const neighborIndices = g.getConnectedPointIndices(index) ?? [];
        const neighbors = neighborIndices
          .map((idx) => list[idx])
          .filter((item): item is GraphNode => Boolean(item));
        onSelectNode(clicked, neighbors);
      },
      onBackgroundClick: () => {
        onSelectNode(null, []);
      },
      onPointMouseOver: (index, _pos, event) => {
        const node = nodesRef.current[index];
        if (!node) return;
        const mouseEvt = event && 'clientX' in event ? (event as MouseEvent) : undefined;
        const rect = el.getBoundingClientRect();
        setHovered({
          node,
          x: mouseEvt ? mouseEvt.clientX - rect.left : rect.width / 2,
          y: mouseEvt ? mouseEvt.clientY - rect.top : rect.height / 2,
        });
      },
      onPointMouseOut: () => {
        setHovered(null);
      },
      onZoomEnd: (evt) => {
        if (evt?.transform?.k) {
          onZoomScaleChange(evt.transform.k);
        }
      },
    });

    graphRef.current = g;
    return () => {
      graphRef.current = null;
      g.destroy();
    };
  }, []);

  useEffect(() => {
    const g = graphRef.current;
    if (!g) return;
    g.setConfigPartial({ enableSimulation: simulationEnabled });
  }, [simulationEnabled]);

  useEffect(() => {
    const g = graphRef.current;
    if (!g) return;

    if (nodes.length === 0) {
      g.setPointPositions(new Float32Array(0));
      g.setLinks(new Float32Array(0));
      g.render();
      return;
    }

    const indexById = new Map<string, number>();
    nodes.forEach((n, idx) => indexById.set(n.id, idx));

    // Deterministic Time-X x Domain-Y initial coordinates so graph starts structured
    const epochs = nodes.map((n) => n.epoch_sec).filter((e) => e > 0);
    const minEp = epochs.length ? Math.min(...epochs) : 0;
    const maxEp = epochs.length ? Math.max(...epochs) : 1;
    const epSpan = Math.max(1, maxEp - minEp);

    const positions = new Float32Array(nodes.length * 2);
    const colors = new Float32Array(nodes.length * 4);
    const sizes = new Float32Array(nodes.length);
    const shapes = new Float32Array(nodes.length);

    nodes.forEach((n, i) => {
      const tNorm = n.epoch_sec > 0 ? (n.epoch_sec - minEp) / epSpan : 0.5;
      const x = 320 + tNorm * 1400 + ((i % 7) - 3) * 24;
      let y = 1024;
      if (n.kind === 'Fundamental' || n.kind === 'FundamentalChain') y = 520 + (i % 4) * 55;
      else if (n.kind === 'Cluster') y = 700 + (i % 5) * 90;
      else if (n.kind === 'TimeHeader') y = 980;
      else if (n.kind === 'TradeLeg') y = 1120 + (i % 4) * 35;
      else if (n.kind === 'Signal') y = 1260 + (i % 6) * 52;
      else if (n.kind === 'ErrorEvent') y = 1580 + (i % 5) * 42;
      else if (n.kind === 'Platform') y = 1720;

      positions[i * 2] = x;
      positions[i * 2 + 1] = y;

      const [r, gr, b, a] = hexToRgba(n.color, n.kind === 'Platform' ? 0.85 : 0.96);
      colors[i * 4] = r;
      colors[i * 4 + 1] = gr;
      colors[i * 4 + 2] = b;
      colors[i * 4 + 3] = a;

      sizes[i] = n.id === selectedNodeId ? n.size * 1.45 : n.size;
      shapes[i] = shapeForKind(n.kind);
    });

    const validLinks = links.filter(
      (l) => indexById.has(l.source) && indexById.has(l.target)
    );
    const linkPairs = new Float32Array(validLinks.length * 2);
    const linkColors = new Float32Array(validLinks.length * 4);
    const linkArrows: boolean[] = [];

    validLinks.forEach((l, i) => {
      linkPairs[i * 2] = indexById.get(l.source)!;
      linkPairs[i * 2 + 1] = indexById.get(l.target)!;
      const [r, gr, b, a] = linkColorForType(l.relType);
      linkColors[i * 4] = r;
      linkColors[i * 4 + 1] = gr;
      linkColors[i * 4 + 2] = b;
      linkColors[i * 4 + 3] = a;
      linkArrows.push(l.relType !== 'SIMILAR_PATTERN');
    });

    g.setPointPositions(positions);
    g.setPointColors(colors);
    g.setPointSizes(sizes);
    g.setPointShapes(shapes);
    g.setLinks(linkPairs);
    g.setLinkColors(linkColors);
    g.setLinkArrows(linkArrows);

    if (selectedNodeId && indexById.has(selectedNodeId)) {
      const selIdx = indexById.get(selectedNodeId)!;
      const neighbors = g.getConnectedPointIndices(selIdx) ?? [];
      g.setConfigPartial({
        highlightedPointIndices: [selIdx, ...neighbors],
      });
    } else {
      g.setConfigPartial({
        highlightedPointIndices: undefined,
      });
    }

    g.render();
  }, [nodes, links, selectedNodeId]);

  return (
    <div className="cosmos-wrapper">
      <div ref={containerRef} className="cosmos-canvas" />
      {hovered && (
        <div
          className="node-tooltip"
          style={{
            left: Math.min(hovered.x + 14, 720),
            top: Math.max(hovered.y - 12, 12),
          }}
        >
          <div className="tooltip-kind" style={{ color: hovered.node.color }}>
            {hovered.node.kind} · {hovered.node.group}
          </div>
          <div className="tooltip-title">{hovered.node.label}</div>
          {hovered.node.time_bucket && (
            <div className="tooltip-meta">Time: {hovered.node.time_bucket}</div>
          )}
          {hovered.node.details && (
            <div className="tooltip-desc">{hovered.node.details}</div>
          )}
        </div>
      )}
    </div>
  );
};
