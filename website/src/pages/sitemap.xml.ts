import { getCollection } from 'astro:content';
import { docUrl } from '../nav';

export async function GET({ site }: { site: URL }) {
  const paths = ['/', ...(await getCollection('docs')).map((doc) => docUrl(doc.id))];
  const urls = paths.map((path) => `<url><loc>${new URL(path, site)}</loc></url>`).join('');
  return new Response(
    `<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">${urls}</urlset>`,
  );
}
