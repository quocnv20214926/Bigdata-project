const byId = id => document.getElementById(id);
const esc = value => String(value ?? '').replace(/[&<>"']/g, c => ({
  '&':'&amp;', '<':'&lt;', '>':'&gt;', '"':'&quot;', "'":'&#39;'
})[c]);
const actions = {
  view: 'Viewed',
  cart: 'Added to cart',
  remove_from_cart: 'Removed from cart',
  purchase: 'Simulated purchase'
};
const catalog = new Map();
let user, noticeTimer, refreshTimers = [], registering = false;
const priceFormat = new Intl.NumberFormat('en-US', {style:'currency', currency:'USD'});

function displayWords(value) {
  return (value || '').trim().replaceAll('_', ' ').replace(/\b[a-z]/g, c => c.toUpperCase());
}
// REES46 has no model names. Keep the product ID visible even for identical labels.
function title(item) {
  const leaf = item.category_code?.split('.').pop();
  const category = leaf === 'tv' ? 'TV' : displayWords(leaf);
  return [displayWords(item.brand), category].filter(Boolean).join(' ') || 'Product';
}
function price(item) {
  return item.price == null || item.price === '' ? 'Price unavailable' : priceFormat.format(item.price);
}
function productName(id) {
  return title(catalog.get(id) || {}) + ' #' + id;
}
function notify(message) {
  const box = byId('notice');
  box.textContent = message;
  box.hidden = false;
  clearTimeout(noticeTimer);
  noticeTimer = setTimeout(() => box.hidden = true, 5500);
}
async function api(path, method = 'GET', data) {
  const headers = {'Content-Type':'application/json'};
  if (user && method !== 'GET') headers['X-CSRF-Token'] = user.csrf_token;
  const response = await fetch('/shop/api/' + path, {method, headers, body: JSON.stringify(data)});
  const result = await response.json();
  if (!response.ok) {
    const error = new Error(typeof result.detail === 'string' ? result.detail : 'Please check your input and try again.');
    error.status = response.status;
    throw error;
  }
  return result;
}
function selectMode(create) {
  registering = create;
  byId('auth-title').textContent = byId('submit').textContent = create ? 'Create account' : 'Sign in';
  byId('switch').textContent = create ? 'Already have an account? Sign in' : 'Create a new account';
  byId('hint').hidden = !create;
  byId('username').pattern = create ? '[A-Za-z][A-Za-z0-9_]{2,31}' : '.+';
  byId('password').minLength = create ? 6 : 1;
  byId('password').autocomplete = create ? 'new-password' : 'current-password';
  byId('error').textContent = '';
}
byId('switch').onclick = () => selectMode(!registering);
byId('fill').onclick = () => {
  selectMode(false);
  byId('username').value = 'demo_512698113';
  byId('password').value = '1';
  byId('submit').focus();
};
byId('auth-form').onsubmit = async event => {
  event.preventDefault();
  byId('submit').disabled = true;
  try {
    const result = await api(registering ? 'register' : 'login', 'POST', {
      username: byId('username').value.trim(), password: byId('password').value
    });
    if (result.role === 'admin') location.assign(result.redirect);
    else await boot();
  } catch (error) { byId('error').textContent = error.message; }
  finally { byId('submit').disabled = false; }
};
byId('logout').onclick = async () => {
  try { await api('logout','POST'); location.assign('/shop'); }
  catch (error) { notify(error.message); }
};
byId('dashboard').onclick = async () => {
  try { location.assign((await api('admin-ticket')).redirect); }
  catch (error) { notify(error.message); }
};

function button(kind, id, label, primary = false) {
  return '<button data-kind="' + kind + '" data-id="' + Number(id) + '" class="' +
    (primary ? 'primary' : '') + '">' + esc(label) + '</button>';
}
function cards(items) {
  if (!items.length) return '<p>No products available yet.</p>';
  return items.map(item => {
    const id = Number(item.product_id);
    catalog.set(id, item);
    return '<article class="card" data-tone="' + esc(item.category_code?.split('.')[0]) +
      '"><small>Product #' + id + '</small><h3>' + esc(title(item)) +
      '</h3><div class="price">' + esc(price(item)) + '</div><div class="actions">' +
      button('view',id,'View details') + button('cart',id,'Add to cart',true) + '</div></article>';
  }).join('');
}
async function feed() {
  const data = await api('feed');
  const rec = data.recommendations;
  byId('reason').textContent = rec.realtime_available ? 'Based on your recent activity.' :
    rec.batch_available ? 'Based on your shopping history.' :
    'Explore popular products to personalize your recommendations.';
  byId('discover-title').textContent = data.trending.items[0]?.source === 'trending'
    ? 'Trending now' : 'Popular products';
  byId('suggestions').innerHTML = cards(rec.items);
  byId('trends').innerHTML = cards(data.trending.items);
}
async function activity() {
  const data = await api('activity');
  for (const item of data.products || []) {
    if (!catalog.has(item.product_id)) catalog.set(item.product_id, item);
  }
  byId('count').textContent = data.cart.length;
  byId('cart-items').innerHTML = data.cart.map(id =>
    '<div class="row"><span>' + esc(productName(id)) + '</span>' +
    '<div class="actions">' + button('remove_from_cart',id,'Remove') +
    button('checkout',id,'Review item') + '</div></div>'
  ).join('') || '<p>Your cart is empty.</p>';
  byId('events').innerHTML = data.events.map(event => {
    const time = new Date(event.created_at * 1000).toLocaleString('en-US');
    return '<div class="row"><div><strong>' + esc(actions[event.event_type]) + '</strong> · ' +
      esc(productName(event.product_id)) + '<small>' + esc(time) +
      (event.published ? '' : ' · Saved, waiting to sync') + '</small></div></div>';
  }).join('') || '<p>Your views, cart changes and purchases will appear here.</p>';
}
function scheduleRefresh() {
  refreshTimers.forEach(clearTimeout);
  refreshTimers = [3500,10000].map(delay => setTimeout(() => feed().catch(e => notify(e.message)), delay));
}
async function record(id, kind) {
  const result = await api('events','POST',{product_id:id,event_type:kind});
  if (kind !== 'view' && byId('detail').open) byId('detail').close();
  if (kind !== 'view' || !result.published) {
    notify(actions[kind] + ' · ' + productName(id) + (result.published ? '' : ' · Waiting to sync'));
  }
  await activity();
  scheduleRefresh();
}
async function details(id) {
  const data = await api('product/' + id);
  const item = data.attributes;
  catalog.set(id,item);
  byId('detail-body').innerHTML = '<small>Product #' + id + '</small><h2 id="detail-title">' +
    esc(title(item)) + '</h2><p>Brand: ' + esc(item.brand || 'Unavailable') +
    '<br>Category: ' + esc(item.category_code || 'Unavailable') +
    '</p><p class="price">' + esc(price(item)) +
    '</p><p>A simulated purchase adds an order to your history.</p><div class="actions">' +
    button('cart',id,'Add to cart') + button('purchase',id,'Simulate purchase',true) + '</div>';
  if (data.similar.items?.length) {
    byId('detail-body').insertAdjacentHTML('beforeend','<h3 class="related">Similar products</h3><div class="actions">' +
      data.similar.items.map(sim => button('view',sim.product_id,title(sim) + ' #' + sim.product_id)).join('') + '</div>');
  }
  if (!byId('detail').open) byId('detail').showModal();
  await record(id,'view');
}
document.addEventListener('click', async event => {
  const control = event.target.closest('button[data-kind]');
  if (!control || control.disabled) return;
  const {kind,id} = control.dataset;
  control.disabled = true;
  try {
    if (kind === 'view' || kind === 'checkout') await details(Number(id));
    else await record(Number(id),kind);
  } catch (error) {
    if (byId('detail').open) byId('detail').close();
    notify(error.message);
  } finally { control.disabled = false; }
});
byId('lookup').onsubmit = async event => {
  event.preventDefault();
  try { await details(Number(byId('product-id').value)); }
  catch (error) { notify(error.message); }
};
byId('refresh').onclick = () => feed().catch(error => notify(error.message));
async function boot() {
  try {
    user = await api('me');
    byId('auth').hidden = true;
    byId('name').textContent = user.username;
    byId('account').hidden = false;
    if (user.role === 'admin') { byId('admin').hidden = false; return; }
    byId('store').hidden = byId('nav').hidden = false;
    await feed();
    await activity();
  } catch (error) {
    if (error.status === 401) byId('auth').hidden = false;
    else notify(error.message);
  } finally { byId('loading').hidden = true; }
}
boot();
