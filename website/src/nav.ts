// The order of the docs, by section, then by group within one.
export const SECTIONS = [
  {
    label: 'Learn',
    dir: 'tutorials',
    groups: [{ docs: ['quickstart', 'your-first-private-registry', 'mirror-docker-hub'] }],
  },
  {
    label: 'Guides',
    dir: 'how-to',
    groups: [
      { label: 'Deployment', docs: ['deploy-docker-compose', 'deploy-kubernetes'] },
      {
        label: 'Authentication',
        docs: [
          'configure-mtls',
          'configure-github-actions-oidc',
          'push-from-github-actions',
          'configure-generic-oidc',
          'configure-kubernetes-oidc',
        ],
      },
      {
        label: 'Policies',
        docs: [
          'set-up-access-control',
          'configure-retention-policies',
          'protect-tags-immutability',
          'configure-webhook-authorization',
        ],
      },
      { label: 'Images', docs: ['configure-event-webhooks', 'scan-images', 'explore-image-filesystems'] },
      {
        label: 'Operations',
        docs: [
          'configure-replication',
          'run-storage-maintenance',
          'durable-cache-jobs',
          'enable-web-ui',
          'troubleshoot-common-issues',
          'upgrade',
        ],
      },
    ],
  },
  {
    label: 'Reference',
    dir: 'reference',
    groups: [
      {
        docs: [
          'configuration',
          'cli',
          'cel-expressions',
          'api-endpoints',
          'ui',
          'event-webhooks',
          'metrics',
          'rust-style-guide',
        ],
      },
    ],
  },
  {
    label: 'Concepts',
    dir: 'explanation',
    groups: [
      {
        docs: [
          'architecture',
          'storage-backends',
          'authentication-authorization',
          'pull-through-caching',
          'replication',
          'security-model',
        ],
      },
    ],
  },
].map(({ label, dir, groups }) => ({
  label,
  dir,
  groups: groups.map((g: { label?: string; docs: string[] }) => ({
    label: g.label,
    ids: g.docs.map((doc) => `${dir}/${doc}`),
  })),
}));

export const GITHUB = 'https://github.com/project-angos/angos';

export const docUrl = (id: string) => (id === 'index' ? '/docs/' : `/docs/${id}/`);

export const idsOf = (section: (typeof SECTIONS)[number]) => section.groups.flatMap((g) => g.ids);
