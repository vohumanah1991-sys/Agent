import { describe, expect, it } from 'vitest'

import { isLikelyProseCodeBlock, isLikelyProseFence } from './markdown-code'

// 8/10 test matrix: trigger is proseLines >= 3 && codeSignals === 0 (plus
// yaml-list bullet path and non-COMMON fallback). After the fix: any explicit
// valid tag (gdscript/zsh/md/text) and bare fences render as code blocks; only
// invalid/unknown tags or info strings with list/URL features are prose.

const LOREM_3 = ['lorem ipsum dolor sit amet', 'consectetur adipiscing elit', 'sed do eiusmod tempor'].join('\n')

const SENTENCE_3 = [
  'The quarterly report shows steady growth across all sectors.',
  'Regional performance exceeded expectations by twelve percent.',
  'Customer retention rates improved for the third consecutive month.'
].join('\n')

const PATHS_3 = [
  'apps/desktop/src/components/assistant-ui/thread.tsx',
  'apps/desktop/src/lib/markdown-code.ts',
  'apps/desktop/src/styles.css'
].join('\n')

const YAML_LIST = ['providers:', '  - name: deepseek', '  - name: openai'].join('\n')

describe('isLikelyProseFence', () => {
  it('keeps bare fences (no language tag) as code', () => {
    expect(isLikelyProseFence('', LOREM_3)).toBe(false)
  })

  it('keeps explicit text fences as code even with zero code signals', () => {
    expect(isLikelyProseFence('text', LOREM_3)).toBe(false)
  })

  it('keeps plain/plaintext fences as code', () => {
    expect(isLikelyProseFence('plain', LOREM_3)).toBe(false)
    expect(isLikelyProseFence('plaintext', LOREM_3)).toBe(false)
  })

  it('keeps gdscript fences as code (non-COMMON explicit tag)', () => {
    expect(isLikelyProseFence('gdscript', SENTENCE_3)).toBe(false)
  })

  it('keeps markdown fences as code instead of rich-rendering them', () => {
    expect(isLikelyProseFence('markdown', ['# 部署文档', '', '这是一个文档块测试'].join('\n'))).toBe(false)
  })

  it('keeps sentence content containing JS keywords as code', () => {
    expect(isLikelyProseFence('text', SENTENCE_3)).toBe(false)
  })

  it('still detects prose with list-marker info strings', () => {
    expect(isLikelyProseFence('- Notes', ['first point', 'second point'].join('\n'))).toBe(true)
  })
})

describe('isLikelyProseCodeBlock', () => {
  it('detects prose that Streamdown mislabels as an unknown language', () => {
    expect(
      isLikelyProseCodeBlock(
        'heads',
        [
          '- Pure white (`#ffffff`), roughness 0.55, no emissive',
          '- Black wireframe edges at 35% opacity',
          '',
          'Want the bunny gone, or want me to keep riffing on it?'
        ].join('\n')
      )
    ).toBe(true)
  })

  it('keeps real code blocks', () => {
    expect(isLikelyProseCodeBlock('ts', 'const value = { bunny: true };\nreturn value')).toBe(false)
  })

  it('keeps bare (no tag) blocks as code', () => {
    expect(isLikelyProseCodeBlock(undefined, LOREM_3)).toBe(false)
    expect(isLikelyProseCodeBlock('', LOREM_3)).toBe(false)
  })

  it('keeps text fences as code even with zero code signals', () => {
    expect(isLikelyProseCodeBlock('text', LOREM_3)).toBe(false)
    expect(isLikelyProseCodeBlock('text', PATHS_3)).toBe(false)
  })

  it('keeps gdscript as code (non-COMMON explicit tag)', () => {
    expect(isLikelyProseCodeBlock('gdscript', SENTENCE_3)).toBe(false)
  })

  it('keeps markdown as code', () => {
    expect(isLikelyProseCodeBlock('markdown', SENTENCE_3)).toBe(false)
    expect(isLikelyProseCodeBlock('md', SENTENCE_3)).toBe(false)
  })

  it('keeps yaml bullet lists as code', () => {
    expect(isLikelyProseCodeBlock('yaml', YAML_LIST)).toBe(false)
  })

  it('keeps sentence content containing JS keywords as code', () => {
    expect(isLikelyProseCodeBlock('text', SENTENCE_3)).toBe(false)
  })
})
