import { onTheme } from './theme';

// The logo as an object: its four bars are slabs, back and left edges aligned,
// each reaching further than the one above. Their surface is sampled as points,
// lit, and rasterised into a coarse grid of bars, wider where brighter.

// In the logo's own units, top bar first.
const SLABS = [
  { width: 50, depth: 32, shade: 1 },
  { width: 60, depth: 42, shade: 0.82 },
  { width: 70, depth: 52, shade: 0.66 },
  { width: 80, depth: 62, shade: 0.52 },
];
const [THICK, PITCH, ROUND] = [10, 18, 3];
const FOUND = 2;

const smooth = (t: number) => t * t * (3 - 2 * t);
export const ramp = (from: number, to: number, x: number) => smooth(Math.min(1, Math.max(0, (x - from) / (to - from))));

// What a layer holds, seen from above: blocks of files, the same on each visit.
function files(x: number, z: number, slab: number) {
  const [i, j] = [Math.floor(x / 5), Math.floor(z / 5)];
  if (x - i * 5 < 0.9 || z - j * 5 < 0.9) return 0.12;
  const noise = Math.abs(Math.sin(i * 127.1 + j * 311.7 + slab * 74.7) * 43758.5453) % 1;
  return noise > 0.72 ? 1.5 : noise > 0.4 ? 0.75 : 0.3;
}

// Points as x, y, z, nx, ny, nz, shade, slab. Only the top, front and right
// faces: the view never goes round to the others.
const STRIDE = 8;
function sample(step: number) {
  const out: number[] = [];
  SLABS.forEach(({ width, depth, shade }, slab) => {
    const half = [width / 2, THICK / 2, depth / 2];
    const centre = [width / 2 - 40, (1.5 - slab) * PITCH, depth / 2 - 31];
    const add = (q: number[], light: number) => {
      // A point of the box, pulled onto the rounded one inside it.
      const core = q.map((v, i) => Math.min(half[i] - ROUND, Math.max(ROUND - half[i], v)));
      const away = q.map((v, i) => v - core[i]);
      const n = Math.hypot(...away);
      out.push(...core.map((v, i) => centre[i] + v + (away[i] / n) * ROUND), ...away.map((v) => v / n), shade * light, slab);
    };
    const span = (h: number) => Array.from({ length: Math.ceil((2 * h) / step) + 1 }, (_, i) => Math.min(h, i * step - h));
    const [xs, ys, zs] = half.map(span);
    for (const x of xs) for (const z of zs) add([x, half[1], z], files(x + half[0], z + half[2], slab));
    for (const x of xs) for (const y of ys) add([x, y, half[2]], 1);
    for (const z of zs) for (const y of ys) add([half[0], y, z], 1);
  });
  return new Float32Array(out);
}

export interface Pose {
  /** The centre of the stack and the size of a logo unit, in CSS pixels. */
  x: number;
  y: number;
  unit: number;
  /** 0 as in the logo, 1 with its slabs apart. */
  open: number;
  /** 0 to 1, how much the slab to look at turns to clay. */
  found: number;
}

/**
 * Draws the stack while it is on screen. `pose` places it each frame, given the
 * size of the canvas; `placed` gets a point on the right edge of every slab.
 */
export function stack(
  canvas: HTMLCanvasElement,
  pose: (width: number, height: number) => Pose,
  placed?: (slabs: { x: number; y: number }[]) => void,
) {
  const still = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const g = canvas.getContext('2d')!;
  const [CELL_W, CELL_H] = innerWidth < 700 ? [4, 5] : [5, 6];
  let points = new Float32Array();
  let densest = 0;
  let [width, height, cols, rows] = [0, 0, 0, 0];
  let depth: Float32Array, target: Float32Array, shown: Float32Array, owner: Uint8Array;
  let [ink, clay] = ['', ''];
  let [leanX, leanY, aimX, aimY] = [0, 0, 0, 0];
  let started = 0;
  let visible = false;
  let frame = 0;

  const resize = () => {
    width = canvas.clientWidth;
    height = canvas.clientHeight;
    const dpr = Math.min(devicePixelRatio, 2);
    canvas.width = width * dpr;
    canvas.height = height * dpr;
    g.setTransform(dpr, 0, 0, dpr, 0, 0);
    cols = Math.ceil(width / CELL_W);
    rows = Math.ceil(height / CELL_H);
    depth = new Float32Array(cols * rows);
    target = new Float32Array(cols * rows);
    shown = new Float32Array(cols * rows);
    owner = new Uint8Array(cols * rows);
    if (still) draw(0);
  };

  const draw = (now: number) => {
    started ||= now;
    const age = still ? 1e4 : now - started;
    const p = pose(width, height);
    // Close enough that neighbours never skip a cell, with room to grow.
    if (p.unit > densest) {
      densest = p.unit * 1.25;
      points = sample(CELL_W / densest);
    }
    leanX += (aimX - leanX) * 0.05;
    leanY += (aimY - leanY) * 0.05;

    // It arrives flat, as the logo, then turns to show its depth.
    const turned = ramp(900, 2300, age);
    const yaw = turned * (0.62 + p.open * 0.12 + Math.sin(age * 0.0004) * 0.07 + leanX * 0.22);
    const tilt = turned * (0.4 + p.open * 0.08 + Math.sin(age * 0.00031) * 0.03 + leanY * 0.12);
    const [ca, sa, ct, st] = [Math.cos(yaw), Math.sin(yaw), Math.cos(tilt), Math.sin(tilt)];
    const unit = p.unit * (1 - p.open * 0.12);
    // One slab after the other, the bottom one first, as a pull stacks them.
    const slabs = SLABS.map((_, i) => {
      const arrived = ramp((3 - i) * 160, (3 - i) * 160 + 700, age);
      return { x: (1 - arrived) * -34, y: (1.5 - i) * p.open * 13, shade: arrived };
    });
    const project = (x: number, y: number, z: number) => {
      const [rx, rz] = [x * ca - z * sa, x * sa + z * ca];
      const near = y * st + rz * ct;
      const scale = unit / (1 - near * 0.0016);
      return [p.x + rx * scale, p.y - (y * ct - rz * st) * scale, near];
    };

    depth.fill(-Infinity);
    target.fill(0);
    for (let i = 0; i < points.length; i += STRIDE) {
      const slab = points[i + 7];
      const { x: dx, y: dy, shade } = slabs[slab];
      const [px, py, near] = project(points[i] + dx, points[i + 1] + dy, points[i + 2]);
      const [cx, cy] = [(px / CELL_W) | 0, (py / CELL_H) | 0];
      if (cx < 0 || cy < 0 || cx >= cols || cy >= rows) continue;
      const cell = cy * cols + cx;
      if (near <= depth[cell]) continue;
      depth[cell] = near;
      owner[cell] = slab;
      const nx = points[i + 3] * ca - points[i + 5] * sa;
      const nz = points[i + 3] * sa + points[i + 5] * ca;
      const light = Math.max(0, nx * -0.5 + points[i + 4] * 0.5 + nz * 0.8);
      target[cell] = Math.min(1, points[i + 6] * (0.24 + light * 0.9)) * shade;
    }

    g.clearRect(0, 0, width, height);
    for (let cell = 0; cell < shown.length; cell++) shown[cell] += (target[cell] - shown[cell]) * (still ? 1 : 0.45);
    for (const [color, ofFound, alpha] of [[ink, false, 1], [ink, true, 1 - p.found], [clay, true, p.found]] as const) {
      if (alpha <= 0) continue;
      g.globalAlpha = alpha;
      g.fillStyle = color;
      for (let cell = 0; cell < shown.length; cell++) {
        const b = shown[cell];
        if (b < 0.05 || (owner[cell] === FOUND) !== ofFound) continue;
        g.fillRect((cell % cols) * CELL_W, ((cell / cols) | 0) * CELL_H, CELL_W * Math.min(1, b * 1.15), 0.8 + b * (CELL_H - 2.6));
      }
    }

    // The corner furthest right.
    placed?.(
      SLABS.map(({ width }, i) => {
        const [x, y] = project(width - 40, (1.5 - i) * PITCH + slabs[i].y, -29);
        return { x, y };
      }),
    );
  };

  const loop = (now: number) => {
    draw(now);
    frame = visible ? requestAnimationFrame(loop) : 0;
  };

  onTheme(() => {
    const style = getComputedStyle(canvas);
    [ink, clay] = [style.color, style.getPropertyValue('accent-color')];
    if (still && width) draw(0);
  });
  resize();
  new ResizeObserver(resize).observe(canvas);
  if (still) return;
  addEventListener('pointermove', (e) => ([aimX, aimY] = [e.clientX / innerWidth - 0.5, e.clientY / innerHeight - 0.5]), { passive: true });
  new IntersectionObserver(([entry]) => {
    visible = entry.isIntersecting;
    if (visible && !frame) frame = requestAnimationFrame(loop);
  }).observe(canvas);
}
