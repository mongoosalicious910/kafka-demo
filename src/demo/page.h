#pragma once

// The console. Served by the demo driver; shows only what the driver read
// back from live brokers. No external dependencies: it has to work on a
// conference-room laptop with no network.
inline const char* kDemoPage = R"PAGE(<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Orderbus</title>
<style>
:root{
  --bg:#0E1417; --panel:#141C20; --edge:#223037; --ink:#E8EDEB; --dim:#7D9196;
  --safe:#2FA98F; --safe-dk:#1A6354; --wait:#D9A33C; --wait-dk:#5E4517;
  --doom:#D95940; --doom-dk:#64261B;
  --bw:26px; --gap:5px;
}
*{box-sizing:border-box;margin:0;padding:0}
body{background:var(--bg);color:var(--ink);font-family:ui-sans-serif,system-ui,-apple-system,
  "Segoe UI",sans-serif;height:100vh;display:flex;flex-direction:column;overflow:hidden}
.mono{font-family:ui-monospace,"SF Mono",Menlo,monospace;font-variant-numeric:tabular-nums}

header{display:flex;align-items:center;gap:16px;padding:13px 24px;border-bottom:1px solid var(--edge)}
.brand{font-weight:800;letter-spacing:.14em;font-size:14px}
.brand i{font-style:normal;color:var(--safe)}
.chip{font-size:12px;padding:5px 11px;border-radius:999px;border:1px solid var(--edge);color:var(--dim)}
.chip b{color:var(--ink);font-weight:700}
.chip.hot{border-color:var(--doom);color:var(--doom)}
.chip.warn{border-color:var(--wait);color:var(--wait)}
.spacer{margin-left:auto}
.seg{display:flex;border:1px solid var(--edge);border-radius:999px;overflow:hidden}
.seg button{font:inherit;font-size:12px;font-weight:600;padding:5px 14px;border:0;
  border-left:1px solid var(--edge);background:transparent;color:var(--dim);cursor:pointer}
.seg button:first-child{border-left:0}
.seg button:hover{color:var(--ink)}
.seg button[aria-pressed="true"]{background:var(--safe);color:#06110E}

main{flex:1;display:grid;grid-template-columns:minmax(0,1.5fr) minmax(300px,.85fr);
  gap:0;min-height:0}
.left{padding:18px 24px;display:flex;flex-direction:column;gap:18px;min-height:0;
  overflow:hidden;justify-content:center}
.right{border-left:1px solid var(--edge);padding:18px 22px;display:flex;flex-direction:column;
  gap:14px;min-height:0}

/* counters */
.nums{display:grid;grid-template-columns:repeat(4,1fr);gap:10px}
.num{background:var(--panel);border:1px solid var(--edge);border-radius:9px;padding:11px 13px}
.num .k{font-size:11px;letter-spacing:.07em;text-transform:uppercase;color:var(--dim)}
.num .v{font-size:27px;font-weight:800;letter-spacing:-.02em;margin-top:3px;
  font-variant-numeric:tabular-nums}
.num.hero{border-color:var(--safe)}
.num.hero .v{color:var(--safe)}
.num.hero.bad{border-color:var(--doom);background:#2A1511}
.num.hero.bad .v{color:var(--doom)}

/* machines */
.rows{position:relative}
.row{display:flex;align-items:center;gap:14px;margin:9px 0;min-height:34px;transition:opacity .4s}
.row.off{opacity:.24}.row.frozen{opacity:.52}
.tag{width:148px;text-align:right;flex:0 0 auto}
.tag .nm{font-weight:700;font-size:13.5px}
.tag .st{font-size:10.5px;letter-spacing:.08em;text-transform:uppercase;color:var(--dim);margin-top:2px}
.tag .st.lead{color:var(--safe)}.tag .st.gone{color:var(--doom)}
.track{display:flex;gap:var(--gap);height:34px}
.blk{width:var(--bw);border-radius:4px;flex:0 0 auto;background:var(--wait-dk);
  border:2px solid var(--wait);
  transition:background .35s ease,border-color .35s ease,opacity .35s ease}
.blk.none{background:transparent;border-color:var(--edge);opacity:.25}
.blk.safe{background:var(--safe-dk);border-color:var(--safe)}
.blk.doom{background:var(--doom-dk);border-color:var(--doom);animation:throb 1s ease-in-out infinite}
@keyframes throb{50%{opacity:.45}}
@media (prefers-reduced-motion:reduce){.blk.doom{animation:none}}
.key{display:flex;gap:16px;flex-wrap:wrap;font-size:11.5px;color:var(--dim)}
.key i{width:11px;height:11px;border-radius:3px;display:inline-block;vertical-align:-1px;
  margin-right:5px;border:2px solid}
.rrow{display:flex;gap:14px;align-items:flex-start;margin-top:14px}
.rrow .lbl{width:148px;text-align:right;font-size:10.5px;letter-spacing:.08em;
  text-transform:uppercase;color:var(--dim);flex:0 0 auto;padding-top:2px}
.rtrack{position:relative;height:46px;flex:1}
.rdr{position:absolute;transform:translateX(-50%);text-align:center;transition:left .45s}
.rdr .pin{font-size:11px;line-height:1}
.rdr .who{font-size:10.5px;color:var(--dim);white-space:nowrap;margin-top:1px}

/* controls + events */
.h{font-size:11px;letter-spacing:.09em;text-transform:uppercase;color:var(--dim);font-weight:700}
.ctl{display:grid;grid-template-columns:1fr 1fr;gap:8px}
.ctl button{font:inherit;font-size:13px;font-weight:600;padding:10px 8px;border-radius:7px;
  border:1px solid var(--edge);background:var(--panel);color:var(--ink);cursor:pointer;
  transition:border-color .15s,background .15s}
.ctl button:hover{border-color:var(--safe)}
.ctl button.danger:hover{border-color:var(--doom);color:var(--doom)}
.ctl button.wide{grid-column:1/-1}
.ctl button.on{background:var(--doom);border-color:var(--doom);color:#190906}
.feed{flex:1;min-height:0;overflow:hidden;display:flex;flex-direction:column;gap:6px}
.ev{font-size:12.5px;line-height:1.35;color:var(--dim);padding-left:13px;position:relative}
.ev:first-child{color:var(--ink)}
.ev::before{content:'';position:absolute;left:0;top:7px;width:5px;height:5px;border-radius:50%;
  background:var(--edge)}
.ev:first-child::before{background:var(--safe)}

/* requirements */
footer{border-top:1px solid var(--edge);padding:11px 24px;display:grid;
  grid-template-columns:repeat(5,1fr);gap:10px}
.req{display:flex;gap:9px;align-items:flex-start}
.bx{width:15px;height:15px;border-radius:4px;border:2px solid var(--edge);flex:0 0 auto;
  margin-top:2px;display:flex;align-items:center;justify-content:center;font-size:10px;
  color:transparent;font-weight:900;transition:background .3s,border-color .3s}
.req.ok .bx{background:var(--safe);border-color:var(--safe);color:#06110E}
.req .t{font-size:12px;line-height:1.3}
.req .e{font-size:11px;color:var(--dim);margin-top:2px}
.req.ok .e{color:var(--safe)}
</style></head><body>

<header>
  <div class="brand">ORDER<i>BUS</i></div>
  <div class="seg" id="seg">
    <button data-s="0">Slow</button><button data-s="1">Steady</button><button data-s="2">Load</button><button data-s="3">Pause</button>
  </div>
  <div class="chip"><b id="rate">0</b> orders/sec</div>
  <div class="chip" id="upchip"><b id="up">3</b>/3 machines up</div>
  <div class="chip" id="modechip">confirmed = on all copies</div>
  <div class="spacer"></div>
  <div class="chip" id="stall">flowing</div>
</header>

<main>
  <div class="left">
    <div class="nums">
      <div class="num"><div class="k">orders confirmed</div><div class="v mono" id="confirmed">0</div></div>
      <div class="num"><div class="k">read back</div><div class="v mono" id="verified">0</div></div>
      <div class="num hero" id="lostbox"><div class="k">confirmed orders lost</div>
        <div class="v mono" id="lost">0</div></div>
      <div class="num"><div class="k">duplicates stopped</div><div class="v mono" id="dup">0</div></div>
    </div>

    <div class="rows" id="rows"></div>

    <div class="key">
      <span><i style="background:var(--safe-dk);border-color:var(--safe)"></i>on every machine</span>
      <span><i style="background:var(--wait-dk);border-color:var(--wait)"></i>not everywhere yet</span>
      <span><i style="background:var(--doom-dk);border-color:var(--doom)"></i>will be thrown away</span>
    </div>
  </div>

  <div class="right">
    <div class="h">Break something</div>
    <div class="ctl">
      <button class="danger" onclick="go('kill')">Kill the leader</button>
      <button class="danger" onclick="go('freeze')">Freeze a machine</button>
      <button onclick="go('restart')">Restart it</button>
      <button onclick="go('thaw')">Unfreeze</button>
      <button onclick="go('dropack')">Drop a confirmation</button>
      <button onclick="go('rewind')">Rewind a reader</button>
      <button class="wide" id="unsafebtn" onclick="go('unsafe')">Unsafe mode &mdash; confirm from one machine only</button>
    </div>
    <div class="h" style="margin-top:4px">What the cluster did</div>
    <div class="feed" id="feed"></div>
  </div>
</main>

<footer id="reqs"></footer>

<script>
const BW=26, GAP=5, SLOTS=24;
const rowEls=new Map();
const readerRow=document.createElement('div');
readerRow.className='rrow';
readerRow.innerHTML='<div class="lbl">reading</div><div class="rtrack"></div>';
function go(c){ fetch('/do/'+c).catch(()=>{}); }
document.getElementById('seg').addEventListener('click',e=>{
  const b=e.target.closest('button'); if(b) go('speed'+b.dataset.s);
});
const $=id=>document.getElementById(id);
// Assigning textContent replaces the text node even when nothing changed,
// which is pointless DOM churn on a view that repaints five times a second.
function setText(el,v){ if(el.textContent!==v) el.textContent=v; }

function ensureRow(m){
  let r=rowEls.get(m.id); if(r) return r;
  const row=document.createElement('div'); row.className='row';
  row.innerHTML='<div class="tag"><div class="nm"></div><div class="st"></div></div><div class="track"></div>';
  $('rows').appendChild(row);
  r={row,nm:row.querySelector('.nm'),st:row.querySelector('.st'),
     track:row.querySelector('.track'),blocks:new Map()};
  rowEls.set(m.id,r); return r;
}

function render(s){
  setText($('rate'),String(s.rate));
  [...$('seg').children].forEach(b=>b.setAttribute('aria-pressed', +b.dataset.s===s.speed));
  setText($('up'),String(3-s.deadCount));
  $('upchip').className='chip'+(s.deadCount?' hot':'');
  setText($('stall'),s.speed===3?'paused':s.stalled?'senders waiting':'flowing');
  $('stall').className='chip'+(s.stalled?' warn':'');
  setText($('modechip'),s.unsafe?'UNSAFE: confirmed by one machine':'confirmed = on all copies');
  $('modechip').className='chip'+(s.unsafe?' hot':'');
  $('unsafebtn').classList.toggle('on',s.unsafe);
  setText($('confirmed'),s.confirmed.toLocaleString());
  setText($('verified'),s.verified.toLocaleString());
  setText($('dup'),s.dup.toLocaleString());
  setText($('lost'),s.lost.toLocaleString());
  $('lostbox').classList.toggle('bad',s.lost>0);

  for(const m of s.machines){
    const r=ensureRow(m);
    setText(r.nm,m.name);
    const far = m.behind>0 ? ' \u00b7 '+m.behind.toLocaleString()+' behind' : '';
    setText(r.st, m.offline ? 'offline'
               : m.frozen ? 'frozen'+far
               : (m.leader?'taking orders':'copy'+far));
    r.st.className='st'+(m.offline?' gone':(m.leader?' lead':''));
    r.row.classList.toggle('off',!!m.offline);
    r.row.classList.toggle('frozen',!!m.frozen);
    // Fixed slots, recoloured in place. Keying cells by record offset meant
    // the whole window was deleted and rebuilt dozens of times a second under
    // real load, which read as violent blinking.
    if(r.track.children.length!==SLOTS){
      r.track.innerHTML='';
      for(let i=0;i<SLOTS;i++){const e=document.createElement('div');e.className='blk none';r.track.appendChild(e);}
    }
    for(let i=0;i<SLOTS;i++){
      const b=m.blocks[i];
      const cls = b===undefined ? ' none' : b===2 ? ' doom' : b===1 ? ' safe' : '';
      const e=r.track.children[i];
      const next='blk'+cls;
      if(e.className!==next) e.className=next;   // touch the DOM only on change
    }
  }
  // appendChild on a node already in the tree MOVES it: a remove plus an add
  // on every frame. Only place it once.
  if(readerRow.parentNode!==$('rows') || readerRow.nextSibling) $('rows').appendChild(readerRow);
  const rt=readerRow.querySelector('.rtrack'), placed=[];
  [['market ops',s.readerA],['compliance',s.readerB]].forEach(([nm,at],i)=>{
    let e=rt.children[i];
    if(!e){e=document.createElement('div');e.className='rdr';
           e.innerHTML='<div class="pin">&#9650;</div><div class="who"></div>';rt.appendChild(e);}
    const behind=s.from-at;
    setText(e.querySelector('.who'), behind>0
      ? nm+' \u2190 '+behind.toLocaleString()+' behind' : nm);
    const vis=Math.max(0,Math.min(at-s.from,23));
    const x=vis*(BW+GAP)+BW/2;
    const clash=placed.some(px=>Math.abs(px-x)<150);
    e.style.left=x+'px'; e.style.top=(clash?24:0)+'px';
    placed.push(x);
  });

  const fh=s.events.map(e=>'<div class="ev">'+e+'</div>').join('');
  if($('feed').dataset.h!==fh){$('feed').innerHTML=fh;$('feed').dataset.h=fh;}
  // Built once, then updated in place: the evidence carries a live counter, so
  // rebuilding the markup would recreate these five elements on every frame.
  const rq=$('reqs');
  if(rq.children.length!==s.reqs.length){
    rq.innerHTML=s.reqs.map(()=>
      '<div class="req"><span class="bx">&#10003;</span>'+
      '<span><div class="t"></div><div class="e"></div></span></div>').join('');
  }
  s.reqs.forEach((r,i)=>{
    const el=rq.children[i];
    el.classList.toggle('ok',!!r.ok);
    setText(el.querySelector('.t'),r.t);
    setText(el.querySelector('.e'),r.ev);
  });
}

async function tick(){
  try{const r=await fetch('/state',{cache:'no-store'}); if(r.ok) render(await r.json());}catch(e){}
  setTimeout(tick,200);
}
tick();
</script></body></html>
)PAGE";
