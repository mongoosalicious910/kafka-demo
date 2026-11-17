#pragma once

// The viewer. Served from the demo driver; renders only what the driver read
// back from live brokers. No external dependencies: it has to work on a
// conference-room laptop with no network.
inline const char* kDemoPage = R"PAGE(<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Orderbus</title>
<style>
:root{
  --bg:#0E1417; --panel:#141C20; --edge:#223037; --ink:#E8EDEB; --dim:#7D9196;
  --safe:#2FA98F; --safe-dk:#1C6B5B;
  --wait:#D9A33C; --wait-dk:#6B4F18;
  --doom:#D95940; --doom-dk:#6E2A1E;
  --gap:7px; --bw:46px; --bh:54px;
}
*{box-sizing:border-box;margin:0;padding:0}
html,body{height:100%}
body{background:var(--bg);color:var(--ink);
  font-family:ui-sans-serif,system-ui,-apple-system,"Segoe UI",sans-serif;
  display:flex;flex-direction:column;overflow:hidden}
.mono{font-family:ui-monospace,"SF Mono",Menlo,monospace;font-variant-numeric:tabular-nums}

/* ---- top bar ---- */
header{display:flex;align-items:center;gap:20px;padding:16px 28px;border-bottom:1px solid var(--edge)}
.brand{font-weight:800;letter-spacing:.14em;font-size:14px}
.brand i{font-style:normal;color:var(--safe)}
.acts{display:flex;gap:0;margin-left:auto;align-items:center}
.act{font-size:12px;letter-spacing:.1em;text-transform:uppercase;color:var(--dim);
  padding:7px 16px;border-left:1px solid var(--edge);white-space:nowrap}
.act:first-child{border-left:0}
.act.on{color:var(--ink);font-weight:700}
.act.on b{color:var(--safe)}
.tgl{margin-left:18px;background:transparent;border:1px solid var(--edge);color:var(--dim);
  font:inherit;font-size:12px;padding:7px 13px;border-radius:5px;cursor:pointer}
.tgl:hover{color:var(--ink);border-color:var(--dim)}
.tgl.on{background:var(--ink);color:var(--bg);border-color:var(--ink)}

/* ---- stage ---- */
main{flex:1;display:flex;flex-direction:column;justify-content:center;
  padding:0 28px;min-height:0;position:relative}
.rows{position:relative;align-self:center}
.row{display:flex;align-items:center;gap:18px;margin:12px 0;transition:opacity .45s}
.row.off{opacity:.22}
.row.frozen{opacity:.5}
.tag{width:148px;text-align:right;flex:0 0 auto}
.tag .nm{font-weight:700;font-size:15px;letter-spacing:.01em}
.tag .st{font-size:11.5px;letter-spacing:.09em;text-transform:uppercase;color:var(--dim);margin-top:3px}
.tag .st.lead{color:var(--safe)}
.tag .st.gone{color:var(--doom)}
.track{display:flex;gap:var(--gap);height:var(--bh);align-items:stretch}
.blk{width:var(--bw);border-radius:6px;flex:0 0 auto;
  background:var(--wait-dk);border:2px solid var(--wait);
  transform-origin:center;
  animation:pop .34s cubic-bezier(.2,1.3,.5,1);
  transition:background .45s,border-color .45s,opacity .3s,transform .3s}
.blk.safe{background:var(--safe-dk);border-color:var(--safe)}
.blk.doom{background:var(--doom-dk);border-color:var(--doom);animation:throb 1s ease-in-out infinite}
.blk.bye{opacity:0;transform:scale(.3) translateY(-18px)}
@keyframes pop{from{transform:scale(.45);opacity:0}to{transform:scale(1);opacity:1}}
@keyframes throb{50%{opacity:.45}}
@media (prefers-reduced-motion:reduce){.blk{animation:none}.blk.doom{animation:none}}

/* safety line */
.line{position:absolute;width:3px;background:var(--safe);border-radius:2px;z-index:2;
  transition:left .45s cubic-bezier(.3,.9,.3,1),height .3s;pointer-events:none}
.line b{position:absolute;bottom:100%;left:50%;transform:translateX(-50%);margin-bottom:9px;
  background:var(--safe);color:#06110E;font-size:11.5px;font-weight:700;
  letter-spacing:.04em;padding:3px 9px;border-radius:4px;white-space:nowrap}

/* readers: same 148px tag + track geometry as a machine row, so the
   markers sit directly under the blocks they point at */
.rrow{display:flex;align-items:flex-start;gap:18px;margin-top:22px}
.rrow .lbl{width:148px;text-align:right;font-size:11.5px;letter-spacing:.09em;
  text-transform:uppercase;color:var(--dim);flex:0 0 auto;padding-top:2px}
.rtrack{position:relative;height:46px;flex:1;min-width:420px}
.rdr{position:absolute;top:0;transform:translateX(-50%);text-align:center;
  transition:left .5s cubic-bezier(.3,.9,.3,1)}
.rdr .pin{font-size:13px;line-height:1;color:var(--ink)}
.rdr .who{font-size:11.5px;color:var(--dim);margin-top:3px;white-space:nowrap}

/* ---- caption ---- */
footer{border-top:1px solid var(--edge);padding:18px 28px 20px}
.say{font-size:clamp(17px,2.1vw,25px);line-height:1.35;font-weight:600;
  letter-spacing:-.012em;max-width:62ch;min-height:2.7em}
.say em{font-style:normal;color:var(--safe)}
.say .warn{color:var(--doom)}
.aside{font-size:12.5px;color:var(--dim);margin-top:7px;min-height:1.2em}
.bar{display:flex;align-items:center;gap:10px;margin-top:14px}
button.nav{font:inherit;font-size:14px;font-weight:600;padding:9px 20px;border-radius:7px;
  border:1px solid var(--edge);background:transparent;color:var(--ink);cursor:pointer}
button.nav:hover:not(:disabled){border-color:var(--safe)}
button.nav.go{background:var(--safe);border-color:var(--safe);color:#06110E}
button.nav:disabled{opacity:.33;cursor:default}
.count{margin-left:auto;font-size:12.5px;color:var(--dim)}
.lost{font-size:12.5px;font-weight:700;padding:6px 12px;border-radius:5px;
  background:var(--safe-dk);color:var(--safe)}
.lost.bad{background:var(--doom-dk);color:var(--doom)}

/* ---- details ---- */
.det{display:none;border-top:1px solid var(--edge);padding:12px 28px;
  gap:10px 28px;flex-wrap:wrap;font-size:12.5px;color:var(--dim)}
.det.on{display:flex}
.det span b{color:var(--ink);font-weight:600}
.key{display:flex;gap:16px;flex-wrap:wrap;font-size:12px;color:var(--dim);
  justify-content:center;margin-top:34px}
.key i{width:13px;height:13px;border-radius:3px;display:inline-block;vertical-align:-2px;
  margin-right:6px;border:2px solid}
</style></head><body>

<header>
  <div class="brand">ORDER<i>BUS</i></div>
  <div class="acts" id="acts"></div>
  <button class="tgl" id="tgl">Details</button>
</header>

<main>
  <div class="rows" id="rows">
    <div class="line" id="line"><b>safe up to here</b></div>
  </div>

  <div class="key">
    <span><i style="background:var(--safe-dk);border-color:var(--safe)"></i>safe &mdash; every machine has it</span>
    <span><i style="background:var(--wait-dk);border-color:var(--wait)"></i>written, not safe yet</span>
    <span><i style="background:var(--doom-dk);border-color:var(--doom)"></i>about to be thrown away</span>
  </div>
</main>

<div class="det" id="det"></div>

<footer>
  <div class="say" id="say">&nbsp;</div>
  <div class="aside" id="aside">&nbsp;</div>
  <div class="bar">
    <button class="nav go" id="next">Next &rarr;</button>
    <span class="lost" id="lost">nothing lost</span>
    <span class="count" id="count"></span>
  </div>
</footer>

<script>
const BW = 46, GAP = 7;
let busy = false;
const el = {rows:document.getElementById('rows'), line:document.getElementById('line'),
  say:document.getElementById('say'), aside:document.getElementById('aside'),
  acts:document.getElementById('acts'), det:document.getElementById('det'),
  count:document.getElementById('count'), lost:document.getElementById('lost')};
const rowEls = new Map();   // machine id -> {row, track, blocks:Map(offset->el)}
const readerRow = document.createElement('div');
readerRow.className = 'rrow';
readerRow.innerHTML = '<div class="lbl">reading</div><div class="rtrack" id="rtrack"></div>';

document.getElementById('tgl').onclick = e => {
  el.det.classList.toggle('on'); e.target.classList.toggle('on');
};
document.getElementById('next').onclick = () => step('next');
document.addEventListener('keydown', e => {
  if (e.key === 'ArrowRight' || e.key === ' ') { e.preventDefault(); step('next'); }
});
function step(dir){ if (busy) return; busy = true;
  fetch('/' + dir).finally(() => setTimeout(() => busy = false, 150)); }

function ensureRow(m){
  let r = rowEls.get(m.id);
  if (r) return r;
  const row = document.createElement('div'); row.className = 'row';
  row.innerHTML = '<div class="tag"><div class="nm"></div><div class="st"></div></div>' +
                  '<div class="track"></div>';
  el.rows.appendChild(row);
  r = {row, tag:row.querySelector('.nm'), st:row.querySelector('.st'),
       track:row.querySelector('.track'), blocks:new Map()};
  rowEls.set(m.id, r);
  return r;
}

function render(s){
  // acts
  el.acts.innerHTML = s.acts.map((a,i) =>
    `<div class="act ${i===s.act?'on':''}">${i===s.act?'<b>&rsaquo;</b> ':''}${a}</div>`).join('');

  for (const m of s.machines){
    const r = ensureRow(m);
    r.tag.textContent = m.name;
    r.st.textContent = m.offline ? 'offline' : m.frozen ? 'frozen' :
                       (m.leader ? 'taking orders' : 'copy');
    r.st.className = 'st' + (m.offline ? ' gone' : (m.leader ? ' lead' : ''));
    r.row.classList.toggle('off', !!m.offline);
    r.row.classList.toggle('frozen', !!m.frozen);

    const want = new Set();
    m.blocks.forEach((b, i) => {
      want.add(i);
      let e = r.blocks.get(i);
      if (!e){ e = document.createElement('div'); e.className = 'blk';
               r.track.appendChild(e); r.blocks.set(i, e); }
      e.className = 'blk' + (b === 2 ? ' doom' : b === 1 ? ' safe' : '');
    });
    // blocks that went away: animate out, then drop
    for (const [i, e] of [...r.blocks]){
      if (want.has(i)) continue;
      r.blocks.delete(i);
      e.classList.add('bye');
      setTimeout(() => e.remove(), 320);
    }
  }

  // safety line sits on a block boundary
  const n = s.safeUpTo;
  el.line.style.left = (148 + 18 + n * (BW + GAP) - 5) + 'px';
  el.line.style.height = (rowEls.size * (54 + 24) - 24) + 'px';
  el.line.style.top = '0px';
  el.line.style.opacity = n > 0 ? 1 : 0;

  // readers go last, in the same geometry as a machine row
  el.rows.appendChild(readerRow);
  const rt = readerRow.querySelector('.rtrack');
  const placed = [];
  (s.readers || []).forEach((rd, i) => {
    let e = rt.children[i];
    if (!e){ e = document.createElement('div'); e.className = 'rdr';
             e.innerHTML = '<div class="pin">&#9650;</div><div class="who"></div>';
             rt.appendChild(e); }
    e.querySelector('.who').textContent = rd.name;
    const x = rd.at * (BW + GAP) + BW / 2;
    // two readers at the same place would print on top of each other
    const clash = placed.some(px => Math.abs(px - x) < 90);
    e.style.left = x + 'px';
    e.style.top = (clash ? 23 : 0) + 'px';
    placed.push(x);
  });

  el.say.innerHTML = s.say;
  el.aside.innerHTML = s.aside || '&nbsp;';
  el.count.textContent = 'moment ' + (s.moment + 1) + ' of ' + s.total;
  document.getElementById('next').disabled = s.moment >= s.total - 1;
  el.lost.textContent = s.lost === 0 ? 'nothing lost' : (s.lost + ' lost');
  el.lost.classList.toggle('bad', s.lost !== 0);
  el.det.innerHTML = s.detail.map(d => '<span>' + d + '</span>').join('');
}

async function tick(){
  try { const r = await fetch('/state', {cache:'no-store'});
        if (r.ok) render(await r.json()); } catch(e){}
  setTimeout(tick, 220);
}
tick();
</script></body></html>
)PAGE";
