import { defineConfig } from 'astro/config';
import { satteri } from '@astrojs/markdown-satteri';
import { docsMarkdown } from './src/markdown.mjs';
import { checkLinks } from './src/check-links.mjs';

export default defineConfig({
  site: 'https://angos.dev',
  outDir: 'build',
  publicDir: 'static',
  prefetch: { prefetchAll: true },
  integrations: [checkLinks],
  markdown: {
    processor: satteri({ mdastPlugins: [docsMarkdown], features: { directive: true, smartPunctuation: false } }),
    syntaxHighlight: { type: 'shiki', excludeLangs: ['mermaid'] },
    shikiConfig: {
      themes: { light: 'github-light', dark: 'github-dark' },
      defaultColor: 'light-dark()',
      // Shiki has no CEL or PromQL grammar; these read close enough.
      langAlias: { cel: 'javascript', promql: 'text' },
    },
  },
});
