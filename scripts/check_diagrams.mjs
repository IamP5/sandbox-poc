// Renders every Mermaid source in the architecture page with the Pele build the page pins.
// Usage: node scripts/check_diagrams.mjs [page.html]
import { existsSync } from 'node:fs'
import { readFile, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'

const page = process.argv[2] ?? 'docs/architecture/index.html'
const html = await readFile(page, 'utf8')

const url = html.match(/https:\/\/cdn\.jsdelivr\.net\/npm\/pele@\d+\.\d+\.\d+\/dist\/pele\.js/)?.[0]
if (!url) throw new Error(`${page} pins no pele build`)
const cached = join(tmpdir(), url.replace(/[^\w.@-]+/g, '_').replace(/\.js$/, '.mjs'))
if (!existsSync(cached)) {
	const res = await fetch(url)
	if (!res.ok) throw new Error(`${url}: HTTP ${res.status}`)
	await writeFile(cached, await res.text())
}
const { render } = await import(pathToFileURL(cached).href)

const sources = new Map([...html.matchAll(/<script type="text\/x-mermaid" id="([\w-]+)">([\s\S]*?)<\/script>/g)].map(([, id, text]) => [id, text]))
const targets = [...html.matchAll(/data-diagram="([\w-]+)"/g)].map(([, id]) => id)
const problems = []
for (const id of targets) if (!sources.has(id)) problems.push(`target ${id} has no source`)
for (const id of sources.keys()) if (!targets.includes(id)) problems.push(`source ${id} has no target`)

for (const [id, text] of sources) {
	try {
		const r = render(text)
		console.log(`ok    ${id.padEnd(14)} ${r.type.padEnd(10)} ${Math.round(r.width)}x${Math.round(r.height)}`)
	} catch (e) {
		problems.push(`${id}: ${e.code ?? 'error'} at line ${e.line ?? '?'}: ${e.message}`)
	}
}
for (const p of problems) console.log(`FAIL  ${p}`)
console.log(`${sources.size} diagrams, ${problems.length} problems, ${url}`)
process.exit(problems.length ? 1 : 0)
