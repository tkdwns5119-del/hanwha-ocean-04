// 04의 한화오션 — GitHub Pages용 실시간 연결
// 전용 서버 없이 공개 MQTT 중계 서버(WebSocket)로 같은 방의 메시지를 주고받습니다.
// 여러 중계 서버에 동시에 접속하고, 한 곳이라도 살아 있으면 계속 이어집니다.
// 중계 서버는 내용을 저장하지 않으며, 누구나 볼 수 있으니 비밀을 보내면 안 됩니다.
(() => {
  if (window.claude?.use) return;
  const RELAYS = window.OC04_RELAYS || [
    'wss://mqtt.eclipseprojects.io:443/mqtt',
    'wss://broker.emqx.io:8084/mqtt',
    'wss://broker.hivemq.com:8884/mqtt',
  ];
  const ROOM = window.OC04_ROOM || 'oc04-tkdwns5119/v1';
  const BEAT = 7000, GONE = 22000, GAP = 250;

  const store = {
    get(k) { try { return localStorage.getItem(k) } catch { return null } },
    set(k, v) { try { localStorage.setItem(k, v) } catch {} },
  };
  const myId = () => {
    let id = store.get('oc04-id');
    if (!id) { id = 'g-' + Math.random().toString(36).slice(2, 12); store.set('oc04-id', id) }
    return id;
  };

  function room() {
    const me = myId(), tab = Math.random().toString(36).slice(2, 12);
    const live = new Map();   // 탭 → { by, presence, at }
    const past = new Map();   // 사람 → 마지막 기록 (나간 사람 포함)
    const onP = [], onC = [], clients = [];
    let mine = {}, timer = 0, last = 0, up = false;

    // 내 기록은 이 브라우저에도 저장해 새로 고침해도 이어진다
    let saved = null;
    try { const v = JSON.parse(store.get('oc04-me')); if (v?.s) saved = v } catch {}

    const keep = (by, p) => {
      if (!by || !p?.s) return;
      const o = past.get(by), a = p.s, b = o?.s;
      if (b && (b.r > a.r || (b.r === a.r && b.n > a.n))) { if (p.c && !o.c) o.c = p.c; return }
      past.set(by, { s: a, c: p.c || o?.c });
      if (past.size > 80) past.delete(past.keys().next().value);
    };
    const peers = () => {
      const on = new Set([me, ...[...live.values()].map(x => x.by)]);
      const list = [{ kind: 'viewer', by: me, sameTab: true, presence: mine }];
      for (const x of live.values()) list.push({ kind: 'viewer', by: x.by, sameTab: false, presence: x.presence });
      for (const [by, p] of past) if (!on.has(by)) list.push({ kind: 'viewer', by, gone: true, sameTab: false, presence: p });
      if (saved) list.push({ kind: 'viewer', by: me, gone: true, sameTab: false, presence: saved });
      return list;
    };
    const tell = () => { const v = peers(); if (onP.length) saved = null; for (const f of onP) try { f({ peers: v, joined: [], left: [], updated: [] }) } catch (e) { console.error(e) } };
    const cast = m => {
      const s = JSON.stringify({ v: 1, p: tab, i: me, ...m });
      if (s.length > 60000) return;
      for (const c of clients) if (c.connected) c.publish(ROOM, s, { qos: 0 });
    };
    const flush = () => { timer = 0; last = Date.now(); if (mine.s) cast({ t: 's', d: mine }) };
    const later = () => { if (!timer) timer = setTimeout(flush, Math.max(0, GAP - (Date.now() - last))) };

    const hear = raw => {
      let m; try { m = JSON.parse(raw) } catch { return }
      if (!m || m.v !== 1 || m.p === tab || typeof m.p !== 'string' || typeof m.i !== 'string') return;
      const p = m.p.slice(0, 20), by = m.i.slice(0, 80);
      if (m.t === 'x') { if (live.delete(p)) tell(); return }
      if (m.t === 'h') {           // 새로 온 사람에게 지금 상태를 알려 준다
        setTimeout(later, Math.random() * 300);
        const first = [tab, ...live.keys()].sort()[0] === tab;
        if (first) setTimeout(() => { const a = [...past].slice(-48); for (let i = 0; i < a.length; i += 12) cast({ t: 'g', d: a.slice(i, i + 12) }) }, 200 + Math.random() * 200);
        return;
      }
      if (m.t === 'g' && Array.isArray(m.d)) {
        for (const e of m.d) if (Array.isArray(e) && typeof e[0] === 'string') keep(e[0].slice(0, 80), e[1]);
        return tell();
      }
      if (m.t === 's' && m.d && typeof m.d === 'object') {
        if (live.size > 200 && !live.has(p)) return;
        live.set(p, { by, presence: m.d, at: Date.now() }); keep(by, m.d); tell();
      }
    };

    const state = () => { const v = clients.some(c => c.connected); if (v !== up) { up = v; for (const f of onC) f(v) } };
    for (const url of RELAYS) {
      try {
        const c = mqtt.connect(url, {
          clientId: 'oc04_' + tab + Math.random().toString(36).slice(2, 6), clean: true, keepalive: 40,
          reconnectPeriod: 5000, connectTimeout: 12000, queueQoSZero: false,
          will: { topic: ROOM, payload: JSON.stringify({ v: 1, p: tab, i: me, t: 'x' }), qos: 0, retain: false },
        });
        c.on('connect', () => c.subscribe(ROOM, { qos: 0 }, e => { if (!e) { state(); cast({ t: 'h' }); later() } }));
        c.on('close', state); c.on('error', () => {});
        c.on('message', (_, b) => hear(new TextDecoder().decode(b)));
        clients.push(c);
      } catch (e) { console.warn('relay', url, e) }
    }
    setInterval(() => {
      if (mine.s) later();
      let n = 0; for (const [k, v] of live) if (Date.now() - v.at > GONE) { live.delete(k); n++ }
      if (n) tell();
    }, BEAT);
    addEventListener('pagehide', () => cast({ t: 'x' }));
    addEventListener('pageshow', e => { if (e.persisted) { cast({ t: 'h' }); later() } });

    return {
      onPeers(f) { onP.push(f); setTimeout(tell); return () => onP.splice(onP.indexOf(f), 1) },
      onConnection(f) { onC.push(f); setTimeout(() => f(up)); return () => onC.splice(onC.indexOf(f), 1) },
      async presence(patch) {
        mine = { ...mine, ...patch };
        keep(me, mine); const k = past.get(me); if (k && mine.s?.n) store.set('oc04-me', JSON.stringify(k));
        later();
      },
    };
  }

  let r;
  window.claude = {
    async use(name) {
      if (name === 'user') return { id: async () => myId(), can: async () => null, isOwner: async () => false };
      if (name === 'room') return r ??= room();
      return null;
    },
  };
})();
