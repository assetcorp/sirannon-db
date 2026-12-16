import { defineConfig } from 'tsup'

export default defineConfig({
  entry: { index: 'src/index.ts' },
  format: ['esm'],
  platform: 'node',
  target: 'es2022',
  treeshake: true,
  dts: true,
  clean: false,
  outExtension: () => ({ js: '.mjs' }),
  external: [/^@delali\/sirannon-db/, /^@mastra\//],
})
