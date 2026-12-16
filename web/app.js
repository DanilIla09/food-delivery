const $ = s => document.querySelector(s)
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => `&#${c.charCodeAt(0)};`)
const money = n => Number(n).toLocaleString('ru-RU') + ' ₸'
const api = async (path, opts = {}) => {
  const r = await fetch('/api/' + path, opts)
  const body = await r.json().catch(() => ({}))
  if (!r.ok) throw Object.assign(new Error(
    typeof body.detail === 'string' ? body.detail : `error ${r.status}`), { status: r.status })
  return Object.assign(body, { readFrom: r.headers.get('X-Read-From') })
}
const post = (path, data, headers = {}) =>
  api(path, { method: 'POST', headers: { 'Content-Type': 'application/json', ...headers }, body: JSON.stringify(data ?? {}) })
const put = (el, html) => { if (el.dataset.html !== html) { el.innerHTML = html; el.dataset.html = html } }

let restaurants = [], cart = { restaurant: null, items: {} }, token = null
let key = crypto.randomUUID?.() ?? String(Math.random()).slice(2) + Date.now()
const newKey = () => { key = crypto.randomUUID?.() ?? String(Math.random()).slice(2) + Date.now() }
const customer = () => $('#customer').value

/* ---------- shop ---------- */
async function loadRestaurants() {
  restaurants = await api('catalog/restaurants')
  put($('#restaurants'), restaurants.map(r => `
    <article class="card">
      <div class="row"><strong>${esc(r.emoji)} ${esc(r.name)}</strong><span class="dim">${esc(r.cuisine)} · ★ ${r.rating}</span></div>
      ${r.menu.map(d => `<div class="dish row"><span>${esc(d.name)}</span>
        <span class="right"><span class="num">${money(d.price)}</span>
        <button data-add="${esc(d.dish_id)}" data-r="${esc(r._id)}" aria-label="Add ${esc(d.name)}">Add</button></span></div>`).join('')}
    </article>`).join(''))
}
function drawCart() {
  const menu = restaurants.find(r => r._id === cart.restaurant)?.menu ?? []
  const lines = menu.filter(d => cart.items[d.dish_id])
  const total = lines.reduce((s, d) => s + d.price * cart.items[d.dish_id], 0)
  put($('#cart-items'), lines.length ? lines.map(d => `<div class="dish row"><span>${esc(d.name)} × ${cart.items[d.dish_id]}</span>
      <span class="right"><span class="num">${money(d.price * cart.items[d.dish_id])}</span>
      <button type="button" data-remove="${esc(d.dish_id)}" aria-label="Remove one ${esc(d.name)}">−</button></span></div>`).join('')
    : '<p class="dim">Add dishes from one restaurant.</p>')
  $('#submit').disabled = !lines.length
  $('#submit').textContent = lines.length ? `Place order for ${money(total)}` : 'Place order'
}
function say(text, ok) { $('#message').textContent = text; $('#message').className = ok ? 'ok' : '' }

const STEPS = ['CREATED', 'PAID', 'COOKING', 'READY', 'DELIVERING', 'DELIVERED']
const LABEL = { CREATED: 'Waiting for payment', PAID: 'Paid', COOKING: 'Cooking', READY: 'Ready, looking for a courier',
  DELIVERING: 'On the way', DELIVERED: 'Delivered', CANCELLING: 'Cancelling, returning money', CANCELLED: 'Cancelled' }
async function drawOrders() {
  const orders = await api(`order/customers/${customer()}/orders?limit=8`,
    token ? { headers: { 'X-Consistency-Token': token } } : {})
  put($('#orders'), [...orders].map(o => {
    const at = STEPS.indexOf(o.status), bad = at < 0
    const canCancel = at >= 0 && at <= 2 && !o.cancel_requested
    return `<article class="card ${bad ? 'bad' : ''}">
      <div class="row"><strong>${esc(o.restaurant_name)}</strong><span class="num">${money(o.total)}</span></div>
      <div class="dim">${o.items.map(i => `${esc(i.name)} × ${i.qty}`).join(', ')}</div>
      <div class="steps">${STEPS.map((_, i) => `<i class="${i <= at ? 'done' : ''}"></i>`).join('')}</div>
      <div class="row"><span><span class="status">${LABEL[o.status]}</span>${o.cancel_reason ? ` <span class="dim">(${esc(o.cancel_reason)})</span>` : ''}</span>
      ${canCancel ? `<button data-cancel="${o.id}">Cancel</button>` : ''}</div>
      <div class="dim"><code>${o.id.slice(0, 8)}</code> · shard ${o.shard} · read from ${orders.readFrom}</div>
    </article>`
  }).join('') || '<p class="dim">No orders yet.</p>')
  const a = await api('payment/accounts/' + customer())
  $('#balance').textContent = money(a.balance)
}

/* ---------- system ---------- */
async function drawShards() {
  const shards = await api('order/cluster')
  put($('#shards'), [...shards].map(s => `<div class="card"><strong>Shard ${s.shard}</strong>
    <div class="dim">buckets ${s.buckets[0]}–${s.buckets.at(-1)} of 64</div>
    ${s.nodes.map(n => `<div class="node"><span>${esc(n.host)}<br><span class="dim">${n.role === 'down' ? 'not reachable' : `${n.orders} orders · WAL ${esc(n.lsn)}`}</span></span>
      <span><span class="tag ${n.role === 'primary' ? 'primary-role' : n.role}">${n.role}</span></span></div>`).join('')}</div>`).join(''))
}
async function drawKafka() {
  const k = await api('analytics/kafka')
  put($('#kafka'), `<div class="card scroll"><div class="dim">Brokers online: ${k.brokers.join(', ')}</div>
    <table><tr><th>Topic</th>${k.topics[0].partitions.map(p => `<th>p${p.id}</th>`).join('')}</tr>
    ${k.topics.map(t => `<tr><td>${esc(t.topic)}</td>${t.partitions.map(p =>
      `<td class="${p.isr.length < p.replicas.length ? 'warn' : ''}">broker ${p.leader}<br><span class="dim">${p.isr.length} of ${p.replicas.length}</span></td>`).join('')}</tr>`).join('')}</table></div>`)
}
async function drawDead() {
  const d = await api('analytics/dead-letters')
  put($('#dead'), d.length ? `<div class="card scroll"><table><tr><th>Consumer</th><th>Message</th><th>Error</th></tr>${[...d].slice(0, 10).map(m =>
    `<tr><td>${esc(m.consumer)}</td><td>${esc(m.topic)}/${m.partition}@${m.offset}</td><td>${esc(m.error)}</td></tr>`).join('')}</table></div>` : '<p class="dim">Empty. All messages were processed.</p>')
}
async function drawStats() {
  const s = await api('analytics/stats'), t = s.totals
  const names = Object.fromEntries(restaurants.map(r => [r._id, r.name]))
  put($('#stats'), `<div class="card">
    <div class="row"><span>Orders</span><b class="num">${t.orders}</b></div>
    <div class="row"><span>Delivered</span><b class="num">${t.delivered}</b></div>
    <div class="row"><span>Cancelled</span><b class="num">${t.cancelled}</b></div>
    <div class="row"><span>Revenue</span><b class="num">${money(t.revenue)}</b></div>
    <div class="row"><span>Median delivery time</span><b class="num">${t.median_seconds == null ? '–' : t.median_seconds.toFixed(1) + ' s'}</b></div>
    ${s.restaurants.map(r => `<div class="dish row"><span>${esc(names[r.restaurant_id] ?? r.restaurant_id)}</span><span class="num">${money(r.revenue)} · ${r.share}%</span></div>`).join('')}</div>`)
}
async function drawEvents() {
  const ev = await api('analytics/events?limit=25')
  put($('#events'), `<div class="card">${[...ev].map(e => `<div class="event"><div class="row"><b>${esc(e.event_type)}</b><code>${e.order_id.slice(0, 8)}</code></div>
    <span class="dim">${new Date(e.occurred_at).toLocaleTimeString()} · ${esc(e.topic)}/${e.partition}@${e.offset} · schema ${e.schema_id}</span></div>`).join('') || '<span class="dim">No events yet.</span>'}</div>`)
}

/* ---------- actions ---------- */
document.addEventListener('click', async e => {
  const b = e.target.closest('button')
  if (!b) return
  const d = b.dataset
  try {
    if (d.tab) {
      document.querySelectorAll('nav button').forEach(x => x.classList.toggle('on', x === b))
      $('#shop').hidden = d.tab !== 'shop'; $('#system').hidden = d.tab !== 'system'
      tick()
    } else if (d.add) {
      if (cart.restaurant !== d.r) cart = { restaurant: d.r, items: {} }
      cart.items[d.add] = Math.min((cart.items[d.add] ?? 0) + 1, 20)
      newKey(); say(''); drawCart()
    } else if (d.remove) {
      cart.items[d.remove]--
      newKey(); drawCart()
    } else if (d.cancel) {
      b.disabled = true
      await post(`order/orders/${d.cancel}/cancel`)
      drawOrders()
    } else if (b.id === 'topup') {
      await post(`payment/accounts/${customer()}/topup`, { amount: 10000 })
      drawOrders()
    }
  } catch (err) { say(err.message) }
})
$('#cart').addEventListener('submit', async e => {
  e.preventDefault()
  const f = new FormData(e.target)
  $('#submit').disabled = true
  try {
    // The key changes only when the cart changes, so a double click or a retry
    // after a network error cannot create a second order.
    const r = await post('order/orders', {
      customer_id: customer(), restaurant_id: cart.restaurant, address: f.get('address'), comment: f.get('comment'),
      items: Object.entries(cart.items).filter(([, q]) => q > 0).map(([dish_id, qty]) => ({ dish_id, qty })),
    }, { 'Idempotency-Key': key })
    token = r.consistency_token
    cart = { restaurant: null, items: {} }; newKey()
    say('Order placed.', true)
    await drawOrders()
  } catch (err) { say(err.message) }
  drawCart()
})
$('#customer').addEventListener('change', () => { token = null; newKey(); drawOrders().catch(() => {}) })

const quietly = f => f().catch(err => console.warn(f.name, err.message))
async function tick() {
  if (!restaurants.length) await quietly(loadRestaurants), drawCart()
  if (!$('#shop').hidden) await quietly(drawOrders)
  else await Promise.all([drawShards, drawKafka, drawDead, drawStats, drawEvents].map(quietly))
}
(async function loop() { await tick(); setTimeout(loop, 1000) })()
