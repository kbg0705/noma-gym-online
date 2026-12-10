/* 노마짐 연결 프로토타입 · 공통 연결 코드
   - python3 server.py 로 켰을 때(주소에 :8780): 예전처럼 노트북 서버로 연결해요.
   - 온라인 주소(GitHub Pages 등)에서 열었을 때: 공개 실시간 서버(MQTT)로 화면끼리 연결해요.
     서버를 켤 필요도, 같은 와이파이일 필요도 없어요. 방을 나누려면 주소 끝에 ?room=이름 을 붙여요. */
window.NOMA = (() => {
  let state = null, subs = [], started = false;
  const SNAP = (() => { try { const m = location.hash.match(/state=([^&]+)/); return m ? JSON.parse(decodeURIComponent(m[1])) : null; } catch (e) { return null; } })();
  const QS = new URLSearchParams(location.search);
  const SERVER = QS.has('server') || location.port === '8780';
  const ROOM = ((QS.get('room') || 'main').replace(/[^a-zA-Z0-9-]/g, '').slice(0, 24)) || 'main';
  const BROKER = /^wss?:\/\//.test(QS.get('broker') || '') ? QS.get('broker') : 'wss://broker.hivemq.com:8884/mqtt';
  const MQTT_JS = 'https://cdn.jsdelivr.net/npm/mqtt@5.10.1/dist/mqtt.min.js';
  const ME = document.currentScript ? document.currentScript.src : location.href;
  const SITE = new URL('./', ME).href.replace(/\/$/, '');   // common.js가 있는 폴더 = 사이트 첫 화면
  const emit = prev => subs.forEach(f => f(state, prev));
  const clone = o => JSON.parse(JSON.stringify(o));

  /* ---------- 노트북 서버 방식 (기존 그대로) ---------- */
  let es = null, retry = 0;
  function openServer() {
    es = new EventSource('/api/stream');
    es.onmessage = e => { const prev = state; state = JSON.parse(e.data); retry = 0; emit(prev); };
    es.onerror = () => { es.close(); es = null; setTimeout(openServer, Math.min(4000, 500 * ++retry)); };
  }
  async function postServer(path, body) {
    const r = await fetch(path, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body || {}) });
    return r.json();
  }

  /* ---------- 온라인 방식 (MQTT) ---------- */
  // server.py 의 initial_state()와 같은 처음 상태
  const initial = () => ({
    stage: 'idle', booking: null,
    condition: { body: '보통이에요', mood: '같이 힘내고 싶어요', sleep: '6:10', hr: 64 },
    cheer: { mode: '조용히', local: true, remote: true },
    changed: [], liveStart: null, focus: false, coachMsgs: [],
    booth: { reps: {}, good: {}, errs: {}, last: null, hr: 128 },
    report: null, feedback: null, v: 0, _seen: []
  });
  const merge = (dst, src) => { for (const [k, v] of Object.entries(src)) { if (v && typeof v === 'object' && !Array.isArray(v) && dst[k] && typeof dst[k] === 'object' && !Array.isArray(dst[k])) merge(dst[k], v); else dst[k] = v; } };
  const T = 'nomagym-3team/' + ROOM + '/';
  const myId = Math.random().toString(36).slice(2, 10);
  let client = null, seq = 0, waiting = {};
  function applyOp(op) {
    if (state && (state._seen || []).includes(op.id)) return;
    const prev = state, s = op.type === 'reset' ? initial() : clone(state || initial());
    if (op.type === 'patch') merge(s, op.body || {});
    if (op.type === 'push') (s[op.body.key] = s[op.body.key] || []).push(op.body.item);
    s.v = ((prev && prev.v) || 0) + 1;
    s._seen = [...(op.type === 'reset' ? [] : (s._seen || [])), op.id].slice(-60);
    state = s; emit(prev);
    if (op.from === myId) client.publish(T + 'state', JSON.stringify(state), { retain: true, qos: 1 });
    if (waiting[op.id]) { waiting[op.id](state); delete waiting[op.id]; }
  }
  function openMqtt() {
    const go = () => {
      client = window.mqtt.connect(BROKER, { clientId: 'noma-' + myId, reconnectPeriod: 2000, connectTimeout: 8000, clean: true });
      client.on('connect', () => {
        client.subscribe([T + 'state', T + 'op'], { qos: 1 });
        // 방에 아직 상태가 없으면 처음 상태를 만들어요
        setTimeout(() => { if (!state) { state = initial(); client.publish(T + 'state', JSON.stringify(state), { retain: true, qos: 1 }); emit(null); } }, 1500);
      });
      client.on('message', (topic, buf) => {
        let d; try { d = JSON.parse(buf.toString()); } catch (e) { return; }
        if (topic === T + 'state') { if (!state || (d.v || 0) > (state.v || 0)) { const prev = state; state = d; emit(prev); } }
        else if (topic === T + 'op') applyOp(d);
      });
    };
    if (window.mqtt) return go();
    const sc = document.createElement('script'); sc.src = MQTT_JS; sc.onload = go;
    sc.onerror = () => console.warn('실시간 연결 라이브러리를 불러오지 못했어요');
    document.head.appendChild(sc);
  }
  function sendOp(type, body) {
    const op = { id: myId + '-' + (++seq), from: myId, type, body };
    return new Promise(res => {
      waiting[op.id] = res;
      const pub = () => client ? client.publish(T + 'op', JSON.stringify(op), { qos: 1 }) : setTimeout(pub, 300);
      pub();
      setTimeout(() => { if (waiting[op.id]) { delete waiting[op.id]; res(state); } }, 5000);
    });
  }

  function connect(cb) {
    if (SNAP) { state = SNAP; if (cb) { subs.push(cb); setTimeout(() => cb(state, null), 0); } return; }
    if (cb) subs.push(cb);
    if (started) { if (state && cb) cb(state, null); return; }
    started = true;
    SERVER ? openServer() : openMqtt();
  }
  return {
    connect,
    get state() { return state; },
    patch: o => SERVER ? postServer('/api/patch', o) : sendOp('patch', o),
    push: (key, item) => SERVER ? postServer('/api/push', { key, item }) : sendOp('push', { key, item }),
    reset: () => SERVER ? postServer('/api/reset') : sendOp('reset'),
    // 회원 앱 QR 주소: 서버 방식이면 노트북 IP, 온라인이면 이 사이트 주소 (뒤에 '/m'이 붙어요)
    url: s => SERVER ? `http://${s.ip}:${s.port}` : SITE,
    roomQuery: ROOM === 'main' ? '' : '?room=' + ROOM,
    // 회원이 첫 화면에서 넣은 이름(memberName)을 화면 속 '정현' 자리에 보여 줘요
    name: () => (state && state.memberName) || '정현',
    // 여러 회원: guests = { id: {name, t, stage, condition, cheer, changed, booking, feedback} }
    guests: s => Object.entries((s && s.guests) || {}).filter(([k, g]) => g && g.name).map(([id, g]) => ({ id, ...g })).sort((a, b) => (a.t || 0) - (b.t || 0)),
    // 수업 전에는 가장 많이 진행한 회원의 단계를 반 전체 단계로 봐요
    agg(s) { if (!s) return 'idle'; if (s.stage !== 'idle') return s.stage; const O = ['arrived', 'reserved', 'prepared', 'waiting']; let m = -1; Object.values(s.guests || {}).forEach(g => { if (g && g.name) m = Math.max(m, O.indexOf(g.stage)); }); return m < 0 ? 'idle' : O[m]; },
    nameSwap(root, getter) {
      const SKIP = { SCRIPT: 1, STYLE: 1, TEXTAREA: 1, INPUT: 1 };
      const run = () => {
        const nm = (getter && getter()) || (state && state.memberName) || '정현';
        const w = document.createTreeWalker(root, NodeFilter.SHOW_TEXT); let n;
        while ((n = w.nextNode())) {
          if (n.parentNode && SKIP[n.parentNode.nodeName]) continue;
          if (n._o === undefined) { if (n.nodeValue.indexOf('정현') < 0) continue; n._o = n.nodeValue; }
          const v = n._o.split('정현').join(nm); if (n.nodeValue !== v) n.nodeValue = v;
        }
        root.querySelectorAll('[placeholder]').forEach(e => { if (e.dataset.oph === undefined) { if (e.placeholder.indexOf('정현') < 0) return; e.dataset.oph = e.placeholder; } const v = e.dataset.oph.split('정현').join(nm); if (e.placeholder !== v) e.placeholder = v; });
        if (nm !== '정현') root.querySelectorAll('img[src$="p_jh.png"]').forEach(im => {
          const sp = document.createElement('span'); sp.className = im.className; sp.setAttribute('data-jh', '1');
          const r = im.getBoundingClientRect(); const px = Math.round(r.width || 40);
          sp.style.cssText = (im.getAttribute('style') || '') + `;width:${px}px;height:${px}px;display:inline-flex;align-items:center;justify-content:center;border-radius:50%;background:#172624;color:#8FECE3;font-weight:700;font-size:${Math.round(px * .42)}px;flex:none`;
          im.replaceWith(sp);
        });
        root.querySelectorAll('[data-jh]').forEach(e => { const c = nm[0]; if (e.textContent !== c) e.textContent = c; });
      };
      new MutationObserver(run).observe(root, { childList: true, subtree: true, characterData: true });
      setInterval(run, 700); run(); return run;
    }
  };
})();
