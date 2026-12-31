import { onTheme } from './theme';

for (const pre of document.querySelectorAll<HTMLElement>('.prose pre.astro-code')) {
  const button = document.createElement('button');
  button.type = 'button';
  button.className = 'copy';
  button.textContent = 'Copy';
  button.addEventListener('click', async () => {
    await navigator.clipboard.writeText(pre.innerText);
    button.textContent = 'Copied';
    setTimeout(() => (button.textContent = 'Copy'), 1500);
  });
  // Beside the block rather than in it, so it stays put while the code scrolls.
  const frame = document.createElement('div');
  frame.className = 'code';
  pre.replaceWith(frame);
  frame.append(pre, button);
}

const headings = document.querySelectorAll<HTMLElement>('.prose :is(h2, h3, h4)[id]');
for (const heading of headings) {
  const anchor = document.createElement('a');
  anchor.className = 'anchor';
  anchor.href = `#${heading.id}`;
  anchor.ariaLabel = `Link to ${heading.textContent}`;
  heading.append(anchor);
}

// The table of contents marks the last heading above the upper third.
const toc = new Map([...document.querySelectorAll<HTMLAnchorElement>('.toc a')].map((a) => [a.hash.slice(1), a]));
if (toc.size) {
  const tracked = [...headings].filter((h) => toc.has(h.id));
  const mark = () => {
    const current = tracked.findLast((h) => h.getBoundingClientRect().top < innerHeight / 3) ?? tracked[0];
    const link = toc.get(current.id)!;
    if (link.ariaCurrent) return;
    for (const a of toc.values()) a.ariaCurrent = a === link ? 'true' : null;
    // A list longer than the window follows along.
    const list = link.closest('aside')!;
    list.scrollTop = link.offsetTop - list.clientHeight / 2;
  };
  addEventListener('scroll', mark, { passive: true });
  mark();
}

const diagrams = [...document.querySelectorAll<HTMLElement>('code.language-mermaid')].map((code) => {
  const figure = document.createElement('figure');
  figure.className = 'diagram';
  code.parentElement!.replaceWith(figure);
  return { figure, source: code.textContent! };
});
if (diagrams.length) {
  const { default: mermaid } = await import('mermaid');
  let run = 0;
  onTheme(async (dark) => {
    const mine = ++run;
    const [ink, line, box, edge, note] = dark
      ? ['#edf4f5', '#74878d', '#0f2a31', '#2b6a79', '#182529']
      : ['#0b1a1e', '#66787d', '#dff3f8', '#7fc0d0', '#e2e9eb'];
    mermaid.initialize({
      startOnLoad: false,
      theme: 'base',
      themeVariables: {
        darkMode: dark,
        fontFamily: getComputedStyle(document.body).fontFamily,
        background: 'transparent',
        primaryColor: box,
        primaryTextColor: ink,
        primaryBorderColor: edge,
        lineColor: line,
        textColor: ink,
        secondaryColor: note,
        tertiaryColor: note,
        noteBkgColor: note,
        noteTextColor: ink,
        noteBorderColor: line,
        edgeLabelBackground: note,
      },
    });
    for (const [i, { figure, source }] of diagrams.entries()) {
      const { svg } = await mermaid.render(`diagram-${mine}-${i}`, source);
      if (mine !== run) return;
      figure.innerHTML = svg;
    }
  });
}
