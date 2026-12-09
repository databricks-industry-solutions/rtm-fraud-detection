// The SVG path and label position of one How it works edge, from the two boxes' rectangles inside the diagram.
// Pure geometry, so the tests can check every route without a DOM.
import type { Edge } from '@/lib/howModel';

export interface Rect { l: number; r: number; t: number; b: number; cx: number; cy: number }

export interface Drawn {
  d: string;
  label?: { text: string; x: number; y: number; anchor?: 'start' | 'middle' | 'end' };
}

/** The SVG path (and label position) of one edge, from the two boxes' rectangles inside the diagram. */
export function route(e: Edge, a: Rect, b: Rect): Drawn {
  const text = e.label;
  switch (e.route) {
    case 'up':
      // from a wide box straight up into the target, at the target's center
      return { d: `M${b.cx},${a.t} V${b.b}`, label: text ? { text, x: b.cx + 6, y: (a.t + b.b) / 2 + 4, anchor: 'start' } : undefined };
    case 'down':
      // straight down from the source's center into a wide box
      // label just under the source, clear of any row label above the target
      return { d: `M${a.cx},${a.b} V${b.t}`, label: text ? { text, x: a.cx + 6, y: a.b + 14, anchor: 'start' } : undefined };
    case 'vert': {
      const down = b.cy > a.cy;
      const d = down ? `M${a.cx},${a.b} V${b.t}` : `M${a.cx},${a.t} V${b.b}`;
      return { d, label: text ? { text, x: a.cx + 6, y: (down ? a.b + b.t : a.t + b.b) / 2 + 4, anchor: 'start' } : undefined };
    }
    case 'gap': {
      // down into the gap above the Lakehouse, across under the streaming row, then into the target's left side
      const y = a.b + 22;
      const x = b.l - 18;
      return { d: `M${a.cx},${a.b} V${y} H${x} V${b.cy - 10} H${b.l}`, label: text ? { text, x: (a.cx + x) / 2, y: y - 6 } : undefined };
    }
    case 'side': {
      // outside the right column, past whatever sits between the two boxes
      const x = Math.max(a.r, b.r) + 16;
      // label inside the line, in the gap next to the source (the right column's outer edge has no room)
      const y = b.cy < a.cy ? a.t - 10 : a.b + 16;
      return { d: `M${a.r},${a.cy} H${x} V${b.cy} H${b.r}`, label: text ? { text, x: x - 6, y, anchor: 'end' } : undefined };
    }
    case 'around': {
      // along the bottom, then up outside the left column
      const x = b.l - 14;
      return { d: `M${a.l},${a.cy} H${x} V${b.cy} H${b.l}`, label: text ? { text, x: (a.l + x) / 2, y: a.cy - 7 } : undefined };
    }
    default: {
      // same row: one straight line between the facing sides, at the middle of their overlap
      const y = (Math.max(a.t, b.t) + Math.min(a.b, b.b)) / 2 + (e.dy ?? 0);
      const d = b.cx > a.cx ? `M${a.r},${y} H${b.l}` : `M${a.l},${y} H${b.r}`;
      // label centered in the gap between the two boxes
      const gapX = b.cx > a.cx ? (a.r + b.l) / 2 : (b.r + a.l) / 2;
      return { d, label: text ? { text, x: gapX, y: y - 7 } : undefined };
    }
  }
}
