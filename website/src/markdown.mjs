import { readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { defineMdastPlugin } from 'satteri';

const DOC = fileURLToPath(new URL('../../doc/', import.meta.url));

// The docs are written to read on GitHub: relative links to .md files, images
// beside them, and <picture> for the light and dark screenshots. This maps the
// three onto the site. check-links.mjs fails the build on whatever it gets wrong.
export const docsMarkdown = defineMdastPlugin({
  name: 'angos-docs',

  link(node, ctx) {
    const [file, hash] = node.url.split('#');
    if (/^\w+:/.test(file) || !file.endsWith('.md')) return;
    const id = resolve(file, ctx).replace(/\.md$/, '').replace(/(^|\/)index$/, '');
    ctx.setField(node, 'url', `/docs/${id}${id && '/'}${hash ? `#${hash}` : ''}`);
  },

  image(node, ctx) {
    if (!/^\w+:/.test(node.url)) ctx.setField(node, 'url', `/docs/${resolve(node.url, ctx)}`);
  },

  // The theme can be set apart from the system's, which <picture> cannot
  // follow, so both images are emitted and the stylesheet shows one.
  html(node, ctx) {
    if (!node.value.startsWith('<picture>')) return;
    const alt = /alt="([^"]*)"/.exec(node.value)[1];
    const img = (theme) => {
      const [, src] = new RegExp(`${theme}\\)"\\s+srcset="([^"]+)"`).exec(node.value);
      const file = resolve(src, ctx);
      return `<img class="${theme}-only" loading="lazy" alt="${alt}" src="/docs/${file}" ${pngSize(path.join(DOC, file))}>`;
    };
    ctx.replaceNode(node, { type: 'html', value: `<p>${img('light')}${img('dark')}</p>` });
  },

  // :::note and :::warning, with an optional [title].
  containerDirective(node, ctx) {
    ctx.setField(node, 'data', { hName: 'aside', hProperties: { class: `callout ${node.name}` } });
    const label = node.children[0]?.data?.directiveLabel;
    if (!label) {
      const title = node.name[0].toUpperCase() + node.name.slice(1);
      ctx.prependChild(node, { type: 'paragraph', children: [{ type: 'text', value: title }] });
    }
  },
});

/** The width and height attributes of a PNG, so its place is kept while it loads. */
export function pngSize(file) {
  const png = readFileSync(file);
  return `width="${png.readUInt32BE(16)}" height="${png.readUInt32BE(20)}"`;
}

function resolve(url, ctx) {
  return path.relative(DOC, path.resolve(path.dirname(fileURLToPath(ctx.fileURL)), url));
}
