import { ramp, stack } from './stack';

const all = <T extends HTMLElement>(selector: string, root: ParentNode = document) => [...root.querySelectorAll<T>(selector)];
const clamp = (x: number) => Math.min(1, Math.max(0, x));
const mix = (a: number, b: number, t: number) => a + (b - a) * t;

const moves = !matchMedia('(prefers-reduced-motion: reduce)').matches;
const hero = document.querySelector<HTMLElement>('.hero')!;
const first = document.querySelector<HTMLElement>('.first')!;
const labels = all('.layers li', hero);
const tracks = all('[data-track]');
const scrollies = all('[data-steps]').map((el) => ({
  steps: all('.step', el),
  shots: all('.shot', el),
  lines: all('.line', el),
}));

// Scroll drives the page through one number per section, --p, that the
// stylesheet turns into movement. A pinned section goes from 0 to 1 while its
// stage holds still; a passing one while it crosses the window.
const progress = new Map<HTMLElement, number>();
function update() {
  for (const el of tracks) {
    const { top, height } = el.getBoundingClientRect();
    const passing = el.dataset.track === 'pass';
    const p = clamp(passing ? (innerHeight - top) / (innerHeight + height) : -top / (height - innerHeight));
    progress.set(el, p);
    el.style.setProperty('--p', p.toFixed(4));
  }
  first.inert = moves && progress.get(hero)! > 0.15;

  // A step is on from the moment it reaches mid-window, or sooner on a narrow
  // one, where the screen covers the upper half. Its screenshot pans from top
  // to bottom as it goes by, or its lines of code light up.
  const line = innerHeight * (innerWidth > 860 ? 0.5 : 0.75);
  for (const { steps, shots, lines } of scrollies) {
    const on = Math.max(0, steps.findLastIndex((step) => step.getBoundingClientRect().top < line));
    const { top, height } = steps[on].getBoundingClientRect();
    steps.forEach((step, i) => step.toggleAttribute('data-on', i === on));
    shots.forEach((shot, i) => shot.toggleAttribute('data-on', i <= on));
    if (moves) shots[on]?.style.setProperty('--pan', clamp((innerHeight * 0.3 - top) / height).toFixed(4));
    const lit = (steps[on].dataset.lines ?? '').split(',').map((range) => range.split('-').map(Number));
    lines.forEach((el, i) => el.toggleAttribute('data-on', lit.some(([from, to = from]) => i + 1 >= from && i + 1 <= to)));
  }
}

document.documentElement.classList.add('js');
document.documentElement.classList.toggle('moves', moves);
let queued = 0;
const queue = () => {
  queued ||= requestAnimationFrame(() => {
    queued = 0;
    update();
  });
};
addEventListener('scroll', queue, { passive: true });
addEventListener('resize', queue);
update();

// On a narrow window the stack takes the room each scene's text leaves below it.
const actions = first.querySelector<HTMLElement>('.actions')!;
const second = document.querySelector<HTMLElement>('.second')!;
let ends = [0, 0];
const measure = () => (ends = [actions.offsetTop + actions.offsetHeight, second.offsetTop + second.offsetHeight]);
addEventListener('resize', measure);
document.fonts.ready.then(measure);
measure();

stack(
  document.querySelector<HTMLCanvasElement>('.mark')!,
  (w, h) => {
    const p = moves ? progress.get(hero)! : 0;
    const open = ramp(0.05, 0.42, p);
    const found = ramp(0.55, 0.65, p);
    if (w > 860) return { x: mix(w * 0.765, w * 0.6, open), y: h * 0.52, unit: Math.min(w / 270, h / 165), open, found };
    const [closed, opened] = ends.map((end) => h - end);
    return {
      x: mix(w * 0.5, w * 0.31, open),
      y: h - mix(closed, opened, open) / 2,
      unit: mix(Math.min(w / 118, closed / 100), Math.min(w / 172, opened / 125), open),
      open,
      found,
    };
  },
  (slabs) => {
    if (moves) labels.forEach((label, i) => (label.style.translate = `${slabs[i].x}px ${slabs[i].y}px`));
  },
);
