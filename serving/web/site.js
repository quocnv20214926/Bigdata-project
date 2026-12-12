const byId = id => document.getElementById(id);
const esc = value => String(value ?? '').replace(/[&<>"']/g, c => ({
  '&':'&amp;', '<':'&lt;', '>':'&gt;', '"':'&quot;', "'":'&#39;'
})[c]);
const categories = {
  smartphone:'Điện thoại', headphone:'Tai nghe', notebook:'Máy tính xách tay',
  player:'Đầu phát', videoregister:'Camera hành trình', air_heater:'Máy sưởi',
  refrigerator:'Tủ lạnh', washer:'Máy giặt', tv:'Tivi', vacuum:'Máy hút bụi',
  tablet:'Máy tính bảng', clocks:'Đồng hồ', mouse:'Chuột máy tính'
};
const actions = {view:'Đã xem', cart:'Đã thêm vào giỏ', remove_from_cart:'Đã bỏ khỏi giỏ', purchase:'Đã mua mô phỏng'};
const catalog = new Map();
let user, noticeTimer, refreshTimers = [], registering = false;
const priceFormat = new Intl.NumberFormat('vi-VN', {style:'currency', currency:'USD'});

function title(item) {
  const leaf = item.category_code?.split('.').pop();
  const group = categories[leaf] || leaf?.replaceAll('_', ' ') || 'Sản phẩm';
  return [group, item.brand?.toUpperCase()].filter(Boolean).join(' ');
}
function price(item) {
  return item.price == null || item.price === '' ? 'Chưa có giá' : priceFormat.format(item.price);
}
function productName(id) {
  return catalog.has(id) ? title(catalog.get(id)) : 'Sản phẩm #' + id;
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
    const messages = {
      'Invalid username or password.':'Tên đăng nhập hoặc mật khẩu chưa đúng.',
      'Username already exists.':'Tên đăng nhập đã được sử dụng.',
      'Product not in the local demo catalogue.':'Không tìm thấy mã sản phẩm này trong cửa hàng.'
    };
    const error = new Error(messages[result.detail] || 'Yêu cầu chưa hoàn tất. Vui lòng thử lại.');
    error.status = response.status;
    throw error;
  }
  return result;
}
function selectMode(create) {
  registering = create;
  byId('auth-title').textContent = byId('submit').textContent = create ? 'Tạo tài khoản' : 'Đăng nhập';
  byId('switch').textContent = create ? 'Đã có tài khoản? Đăng nhập' : 'Tạo tài khoản mới';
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
  if (!items.length) return '<p>Chưa có sản phẩm để hiển thị.</p>';
  return items.map(item => {
    const id = Number(item.product_id);
    catalog.set(id, item);
    return '<article class="card" data-tone="' + esc(item.category_code?.split('.')[0]) +
      '"><small>Mã ' + id + '</small><h3>' + esc(title(item)) +
      '</h3><div class="price">' + esc(price(item)) + '</div><div class="actions">' +
      button('view',id,'Xem chi tiết') + button('cart',id,'Thêm vào giỏ',true) + '</div></article>';
  }).join('');
}
async function feed() {
  const data = await api('feed');
  const rec = data.recommendations;
  byId('reason').textContent = rec.realtime_available ? 'Gợi ý có xét đến các sản phẩm bạn vừa tương tác.' :
    rec.batch_available ? 'Gợi ý dựa trên lịch sử mua sắm của bạn.' :
    'Bắt đầu với các sản phẩm phổ biến. Hãy xem một món bạn thích để cá nhân hóa gợi ý.';
  byId('suggestions').innerHTML = cards(rec.items);
  byId('trends').innerHTML = cards(data.trending.items);
}
async function activity() {
  const data = await api('activity');
  byId('count').textContent = data.cart.length;
  byId('cart-items').innerHTML = data.cart.map(id =>
    '<div class="row"><span>' + esc(productName(id)) + '</span>' +
    '<div class="actions">' + button('remove_from_cart',id,'Bỏ khỏi giỏ') +
    button('checkout',id,'Xem và mua') + '</div></div>'
  ).join('') || '<p>Giỏ hàng đang trống.</p>';
  byId('events').innerHTML = data.events.map(event => {
    const time = new Date(event.created_at * 1000).toLocaleString('vi-VN');
    return '<div class="row"><div><strong>' + esc(actions[event.event_type]) + '</strong> · ' +
      esc(productName(event.product_id)) + '<small>' + esc(time) +
      (event.published ? '' : ' · Đã lưu, đang chờ đồng bộ') + '</small></div></div>';
  }).join('') || '<p>Lượt xem, thêm giỏ và mua sẽ xuất hiện tại đây.</p>';
}
function scheduleRefresh() {
  refreshTimers.forEach(clearTimeout);
  refreshTimers = [3500,10000].map(delay => setTimeout(() => feed().catch(e => notify(e.message)), delay));
}
async function record(id, kind) {
  const result = await api('events','POST',{product_id:id,event_type:kind});
  if (kind !== 'view' && byId('detail').open) byId('detail').close();
  if (kind !== 'view' || !result.published) {
    notify(actions[kind] + ' · ' + productName(id) + (result.published ? '' : ' · Đang chờ đồng bộ'));
  }
  await activity();
  scheduleRefresh();
}
async function details(id) {
  const data = await api('product/' + id);
  const item = data.attributes;
  catalog.set(id,item);
  byId('detail-body').innerHTML = '<small>Mã sản phẩm ' + id + '</small><h2 id="detail-title">' +
    esc(title(item)) + '</h2><p class="price">' + esc(price(item)) +
    '</p><p>Mua mô phỏng sẽ ghi một đơn vào lịch sử của bạn.</p><div class="actions">' +
    button('cart',id,'Thêm vào giỏ') + button('purchase',id,'Mua mô phỏng',true) + '</div>';
  if (data.similar.items?.length) {
    byId('detail-body').insertAdjacentHTML('beforeend','<h3 class="related">Sản phẩm tương tự</h3><div class="actions">' +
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
