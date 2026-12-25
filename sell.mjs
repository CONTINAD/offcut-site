#!/usr/bin/env node
// Sell your spare AI power. One file, nothing to install besides Node 22 and Ollama (or any server with /v1/completions).
//   node sell.mjs --market https://… --model gemma3-4b --in 0.02 --out 0.05 --pay <your Solana address>
// It connects outwards, so no port is opened. It answers one call at a time and rests while your PC is short on memory.
import { generateKeyPairSync, createPrivateKey, createPublicKey, sign, createHash } from 'node:crypto'
import { readFileSync, writeFileSync, existsSync, mkdirSync, chmodSync } from 'node:fs'
import { freemem, totalmem, homedir, cpus, platform } from 'node:os'
import { join, dirname } from 'node:path'
import { execFile } from 'node:child_process'
import { pathToFileURL } from 'node:url'

const A = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'
const b58 = (buf) => { let n = BigInt('0x' + Buffer.from(buf).toString('hex')), s = ''; while (n) { s = A[Number(n % 58n)] + s; n /= 58n } for (const b of buf) { if (b) break; s = '1' + s } return s }
const sha = (x) => createHash('sha256').update(x).digest('hex')

function openKey(file) {
  if (!existsSync(file)) {
    mkdirSync(dirname(file), { recursive: true })
    writeFileSync(file, generateKeyPairSync('ed25519').privateKey.export({ format: 'pem', type: 'pkcs8' }), { mode: 0o600 }); try { chmodSync(file, 0o600) } catch {}
  }
  const key = createPrivateKey(readFileSync(file)), pub = createPublicKey(key).export({ format: 'der', type: 'spki' }).subarray(12)
  return { id: b58(pub), sign: (m) => b58(sign(null, Buffer.from(m), key)) }
}
const gear = () => new Promise((done) => execFile('nvidia-smi', ['--query-gpu=name,memory.total', '--format=csv,noheader,nounits'], { timeout: 4000 }, (e, out) => {
  const [name, mb] = e ? [] : String(out).trim().split('\n')[0].split(',').map((s) => s.trim())
  done({ gpu: name || cpus()[0]?.model?.trim() || 'CPU', vram: mb ? Math.round(mb / 1024) : 0, ram: Math.round(totalmem() / 2 ** 30), os: platform() })
}))

/** How we talk to the program that runs the model. Both read the finished text exactly as the market wrote it. */
const engines = {
  async ollama({ base, model, job, signal, keep, onToken }) {
    const r = await fetch(base + '/api/generate', { method: 'POST', signal, body: JSON.stringify({ model, prompt: job.prompt, raw: true, stream: true, logprobs: true, top_logprobs: job.top ?? 5, keep_alive: keep,
      options: { num_predict: job.max, temperature: job.temp, top_p: job.top_p, seed: job.seed, num_ctx: job.ctx, stop: job.stop } }) })
    if (!r.ok) throw Error('Ollama said ' + r.status + ' ' + (await r.text()).slice(0, 120))
    let why = 'error', n = 0
    for await (const l of lines(r.body)) { const o = JSON.parse(l); if (o.error) throw Error(o.error)
      for (const p of o.logprobs ?? []) { n++; onToken([Buffer.from(p.bytes ?? Buffer.from(p.token)).toString('base64'), +p.logprob.toFixed(4), (p.top_logprobs ?? []).map((t) => [t.token, +t.logprob.toFixed(4)])]) }
      if (o.done) why = o.done_reason === 'length' ? 'length' : 'stop' }
    return why
  },
  async openai({ base, model, job, signal, onToken }) {
    const r = await fetch(base + '/v1/completions', { method: 'POST', signal, headers: { 'content-type': 'application/json' }, body: JSON.stringify({ model, prompt: job.prompt, stream: true, logprobs: job.top ?? 5, max_tokens: job.max, temperature: job.temp, top_p: job.top_p, seed: job.seed, stop: job.stop }) })
    if (!r.ok) throw Error('The model server said ' + r.status)
    let why = 'stop'
    for await (const l of lines(r.body)) { if (!l.startsWith('data:')) continue; const d = l.slice(5).trim(); if (d === '[DONE]') break
      const c = JSON.parse(d).choices?.[0]; if (!c) continue
      const lp = c.logprobs; if (lp?.tokens) lp.tokens.forEach((t, i) => onToken([Buffer.from(t).toString('base64'), +(lp.token_logprobs[i] ?? 0).toFixed(4), Object.entries(lp.top_logprobs?.[i] ?? {}).map(([a, b]) => [a, +b.toFixed(4)])])); else if (c.text) onToken([Buffer.from(c.text).toString('base64'), 0, []])
      if (c.finish_reason) why = c.finish_reason === 'length' ? 'length' : 'stop' }
    return why
  },
}
async function* lines(body) { const d = new TextDecoder(); let b = ''; for await (const c of body) { b += d.decode(c, { stream: true }); let i; while ((i = b.indexOf('\n')) >= 0) { const l = b.slice(0, i).trim(); b = b.slice(i + 1); if (l) yield l } } if (b.trim()) yield b.trim() }

/** offers: [{ model, local, in, out }], prices in dollars for a million tokens. */
export async function sell({ market, offers, pay, name = '', keyFile = join(homedir(), '.offcut', 'seller.pem'), engine = 'ollama', base = 'http://127.0.0.1:11434', minFreeGb = 4, keep = '3m', log = console.log, run = engines[engine] }) {
  const key = openKey(keyFile), hw = await gear(), jobs = new Map()
  let ws, closed = false, wait = 1000, paused = null, sold = 0, earned = 0
  const say = (o) => { if (ws?.readyState === 1) ws.send(JSON.stringify(o)) }
  const free = () => freemem() / 2 ** 30
  const look = () => { const low = free() < minFreeGb && !jobs.size, now = low ? `memory short (${free().toFixed(1)} GB free)` : null; if (!!now !== !!paused) log(now ? 'Resting: ' + now : 'Back to work.'); if (!!now !== !!paused) say({ t: now ? 'rest' : 'ready', why: now ?? undefined }); paused = now }
  const timer = setInterval(look, 4000)
  async function work(job) {
    const offer = offers.find((o) => o.model === job.model); if (!offer || jobs.size || job.in < Math.round(offer.in * 1e6) || job.out < Math.round(offer.out * 1e6)) return say({ t: 'end', id: job.id, why: 'busy' })
    const stop = new AbortController(); jobs.set(job.id, stop)
    let text = [], box = [], n = 0
    const flush = () => { if (box.length) say({ t: 'tok', id: job.id, x: box }); box = [] }, beat = setInterval(flush, 40)
    const over = (why) => { flush(); say({ t: 'end', id: job.id, why, n, sig: key.sign(`offcut call|${sha(job.id)}|${n}|${sha(Buffer.concat([Buffer.from(job.id), ...text]))}|${job.in}|${job.out}`) }); sold++ } // signs for the words it sent and the price it asked
    try {
      const why = await run({ base, model: offer.local, job, signal: stop.signal, keep, onToken: (x) => { if (stop.signal.aborted) return; box.push(x); text.push(Buffer.from(x[0], 'base64')); n++ } })
      over(stop.signal.aborted ? 'stopped' : why)
    } catch (e) { if (stop.signal.aborted) over('stopped'); else { flush(); say({ t: 'end', id: job.id, why: 'error', note: String(e.message).slice(0, 120) }); log('Call failed: ' + e.message) } }
    finally { clearInterval(beat); jobs.delete(job.id); look() }
  }
  function connect() {
    if (closed) return
    ws = new WebSocket(market.replace(/^http/, 'ws').replace(/\/$/, '') + '/sell')
    ws.onmessage = (ev) => { let m; try { m = JSON.parse(ev.data) } catch { return }
      if (m.t === 'challenge') say({ t: 'hello', v: 1, key: key.id, sig: key.sign(`offcut seller|${m.nonce}|${new URL(market).host}`), name, pay, gear: hw, rest: paused ?? undefined, offers: offers.map((o) => ({ model: o.model, in: Math.round(o.in * 1e6), out: Math.round(o.out * 1e6), quant: o.quant ?? 'Q4_K_M' })) })
      else if (m.t === 'welcome') { wait = 1000; log(`Connected as ${m.name}. ${offers.map((o) => `${o.model} at $${o.in} in, $${o.out} out per million tokens`).join('; ')}.`) }
      else if (m.t === 'job') work(m)
      else if (m.t === 'stop') jobs.get(m.id)?.abort()
      else if (m.t === 'earned') { earned += m.atomic; log(`Sold ${m.tokens} tokens for $${(m.atomic / 1e6).toFixed(6)}. ${sold} calls, $${(earned / 1e6).toFixed(6)} since you started.`) }
      else if (m.t === 'note') log(m.text)
      else if (m.t === 'no') { log('The market said no: ' + m.why); if (m.final) { closed = true; clearInterval(timer) } } }
    ws.onclose = () => { for (const c of jobs.values()) c.abort(); if (!closed) { setTimeout(connect, wait); wait = Math.min(wait * 2, 30_000) } }
    ws.onerror = () => {}
  }
  look(); connect()
  return { id: key.id, close: () => { closed = true; clearInterval(timer); for (const c of jobs.values()) c.abort(); ws?.close() }, drop: () => ws?.close(), setPrice: (model, a, b) => { const o = offers.find((x) => x.model === model); o.in = a; o.out = b; say({ t: 'price', model, in: Math.round(a * 1e6), out: Math.round(b * 1e6) }) } }
}

const known = { 'gemma3-4b': 'gemma3:4b', 'gemma3-12b': 'gemma3:12b', 'qwen3-8b': 'qwen3:8b', 'qwen3-14b': 'qwen3:14b', 'qwen3-30b': 'qwen3:30b' }
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const a = {}; for (let i = 2; i < process.argv.length; i += 2) a[process.argv[i].replace(/^--/, '')] = process.argv[i + 1]
  const bad = !a.market || !known[a.model] || !(+a.in >= 0) || !(+a.out > 0) || !a.pay
  if (bad) { console.log(`Use: node sell.mjs --market <address> --model ${Object.keys(known).join('|')} --in <$ per million> --out <$ per million> --pay <Solana address>\nMore: --name "My PC"  --local <model name in your program>  --engine ollama|openai  --base <http://127.0.0.1:11434>  --min-free 4`); process.exit(2) }
  const s = await sell({ market: a.market, pay: a.pay, name: a.name, engine: a.engine || 'ollama', base: a.base, minFreeGb: +(a['min-free'] ?? 4), keyFile: a.key, offers: [{ model: a.model, local: a.local || known[a.model], in: +a.in, out: +a.out }] })
  console.log('Your seller id: ' + s.id + '\nPeople who buy from you send their text to this machine. Do not keep or share it.')
  process.on('SIGINT', () => { s.close(); process.exit(0) })
}
