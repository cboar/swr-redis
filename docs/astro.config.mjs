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
      // No share image yet, so don't advertise a large one.
      head: [{ tag: 'meta', attrs: { name: 'twitter:card', content: 'summary' } }],
      social: [
        { icon: 'github', label: 'GitHub', href: 'https://github.com/cboar/swr-redis' },
        { icon: 'npm', label: 'npm', href: 'https://www.npmjs.com/package/swr-redis' },
      ],
      editLink: {
        baseUrl: 'https://github.com/cboar/swr-redis/edit/main/docs/',
      },
      sidebar: [
        { label: 'Getting started', slug: 'index' },
        { label: 'Codecs', slug: 'codecs' },
        { label: 'Configuration', slug: 'configuration' },
        { label: 'Fetch results', slug: 'fetch-results' },
        { label: 'Consistency & failures', slug: 'consistency' },
        { label: 'Observability & errors', slug: 'observability' },
      ],
    }),
  ],
})
