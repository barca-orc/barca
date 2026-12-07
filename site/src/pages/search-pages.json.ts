import { getCollection } from 'astro:content';

export async function GET() {
  const docs = await getCollection('docs', entry => entry.id !== '404' && !entry.data.draft);
  return Response.json(docs.map(({ id, data }) => ({
    title: data.title,
    url: id === 'index' || !id ? '/' : `/${id}/`,
    description: data.description ?? '',
  })));
}
