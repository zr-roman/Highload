import { createRequire } from 'node:module'

const require = createRequire(new URL('./tools/lint/package.json', import.meta.url))

export default [{
  files: ['src/**/*.{ts,tsx}'],
  languageOptions: { parser: require('@typescript-eslint/parser') },
  rules: {
    complexity: ['error', 15],
    'max-depth': ['error', 4],
    'no-else-return': 'error',
  },
}]
