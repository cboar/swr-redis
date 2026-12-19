import { defineConfig } from 'astro/config'
import starlight from '@astrojs/starlight'

export default defineConfig({
  site: 'https://cboar.github.io',
  base: '/swr-redis',
  trailingSlash: 'always',
  vite: {
    tsconfig: './tsconfig.json',
  },
  integrations: [
    starlight({
      title: 'swr-redis',
      description:
        'Stale-while-revalidate Redis cache for Node.js and TypeScript, with cache stampede protection through per-key Redis locks.',
      head: [
        {
          tag: 'meta',
          attrs: {
            property: 'og:image',
            content: 'https://cboar.github.io/swr-redis/og-image.png',
          },
        },
        { tag: 'meta', attrs: { property: 'og:image:width', content: '1200' } },
        { tag: 'meta', attrs: { property: 'og:image:height', content: '630' } },
        {
          tag: 'meta',
          attrs: {
            property: 'og:image:alt',
            content: 'swr-redis: stale-while-revalidate Redis cache for Node.js and TypeScript',
          },
        },
        { tag: 'meta', attrs: { name: 'twitter:card', content: 'summary_large_image' } },
      ],
      social: [
        { icon: 'github', label: 'GitHub', href: 'https://github.com/cboar/swr-redis' },
        { icon: 'npm', label: 'npm', href: 'https://www.npmjs.com/package/swr-redis' },
      ],
      editLink: {
        baseUrl: 'https://github.com/cboar/swr-redis/edit/main/docs/',
      },
      sidebar: [
        { label: 'Getting started', slug: 'index' },
        {
          label: 'Using the cache',
          items: [
            { label: 'Cache methods', slug: 'cache-methods' },
            { label: 'Fetch results', slug: 'fetch-results' },
            { label: 'Paginated lists', slug: 'pagination' },
          ],
        },
        {
          label: 'Behavior',
          items: [
            { label: 'Cache stampedes', slug: 'cache-stampede' },
            { label: 'Stale data & failures', slug: 'stale-and-failures' },
          ],
        },
        {
          label: 'Reference',
          items: [
            { label: 'Configuration', slug: 'configuration' },
            { label: 'Codecs & compression', slug: 'codecs' },
            { label: 'Observability & errors', slug: 'observability' },
          ],
        },
      ],
    }),
  ],
})
