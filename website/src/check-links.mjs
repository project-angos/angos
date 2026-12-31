import { existsSync, globSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

// Fails the build on a link, image or anchor that leads nowhere on the site.
export const checkLinks = {
  name: 'check-links',
  hooks: {
    'astro:build:done': ({ dir }) => {
      const root = fileURLToPath(dir);
      const pages = new Map(
        globSync('**/*.html', { cwd: root }).map((file) => {
          const html = readFileSync(path.join(root, file), 'utf8');
          return ['/' + file.replace(/index\.html$/, ''), html];
        }),
      );
      const ids = new Map([...pages].map(([url, html]) => [url, new Set(html.match(/(?<=\sid=")[^"]+/g))]));

      const broken = [];
      for (const [url, html] of pages) {
        for (const [, ref] of html.matchAll(/\s(?:href|src)="([^"]+)"/g)) {
          const target = new URL(ref.replaceAll('&amp;', '&'), `https://site${url}`);
          if (target.host !== 'site') continue;
          const page = decodeURIComponent(target.pathname);
          const hash = decodeURIComponent(target.hash.slice(1));
          const found = pages.has(page) ? !hash || ids.get(page).has(hash) : path.extname(page) && existsSync(root + page);
          if (!found) broken.push(`${url} -> ${ref}`);
        }
      }
      if (broken.length) throw new Error(`Broken links:\n  ${broken.join('\n  ')}`);
    },
  },
};
