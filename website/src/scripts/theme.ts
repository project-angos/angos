// Runs the callback now and whenever the page switches between light and dark.
export function onTheme(callback: (dark: boolean) => void) {
  const system = matchMedia('(prefers-color-scheme: dark)');
  const run = () => callback((document.documentElement.dataset.theme ?? (system.matches ? 'dark' : 'light')) === 'dark');
  system.addEventListener('change', run);
  new MutationObserver(run).observe(document.documentElement, { attributeFilter: ['data-theme'] });
  run();
}
