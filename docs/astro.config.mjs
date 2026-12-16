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
        'Stale-while-revalidate Redis cache for Node.js and TypeScript, with cache stampede protection through distributed locking.',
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
        { label: 'Cache stampedes', slug: 'cache-stampede' },
        { label: 'Codecs', slug: 'codecs' },
        { label: 'Configuration', slug: 'configuration' },
        { label: 'Fetch results', slug: 'fetch-results' },
        { label: 'Stale data & failures', slug: 'stale-and-failures' },
        { label: 'Paginated lists', slug: 'pagination' },
        { label: 'Observability & errors', slug: 'observability' },
      ],
    }),
  ],
})
