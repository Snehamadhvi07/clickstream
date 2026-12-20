"""Read-only HTTP API and a small live dashboard over the results store."""

from fastapi import FastAPI
from fastapi.responses import HTMLResponse

from clickstream.sink import Sink


def create_app(db_path: str) -> FastAPI:
    app = FastAPI(title="clickstream")
    sink = Sink(db_path)

    @app.get("/api/windows")
    def windows(limit: int = 30):
        return list(reversed(sink.windows(min(max(limit, 1), 500))))

    @app.get("/api/summary")
    def summary():
        return sink.summary()

    @app.get("/", response_class=HTMLResponse)
    def dashboard():
        return DASHBOARD

    return app


DASHBOARD = """<!doctype html>
<html><head><meta charset="utf-8"><title>clickstream</title>
<style>
 body{font:14px -apple-system,Segoe UI,Roboto,sans-serif;margin:24px;background:#0f1115;color:#e6e6e6}
 h1{font-size:18px;margin:0 0 4px} .muted{color:#8b93a1}
 .cards{display:flex;gap:12px;margin:16px 0} .card{background:#181b22;border-radius:10px;padding:12px 16px;min-width:120px}
 .card b{display:block;font-size:22px} svg{background:#181b22;border-radius:10px}
 table{border-collapse:collapse;margin-top:16px} td,th{padding:4px 10px;text-align:right;border-bottom:1px solid #262a33}
 .early{color:#f5c26b}
</style></head><body>
<h1>clickstream</h1><div class="muted">per-minute windows by event time · amber = early result, may still change</div>
<div class="cards" id="cards"></div>
<svg id="chart" width="760" height="180"></svg>
<table id="tbl"></table>
<script>
async function tick(){
  const [w,s]=await Promise.all([fetch('/api/windows?limit=30').then(r=>r.json()),fetch('/api/summary').then(r=>r.json())]);
  document.getElementById('cards').innerHTML=[['events',s.events],['purchases',s.purchases],['revenue','$'+s.revenue],
    ['late events',s.late_events],['duplicates dropped',s.duplicates_dropped]].map(([k,v])=>`<div class="card"><span class="muted">${k}</span><b>${v}</b></div>`).join('');
  const max=Math.max(1,...w.map(x=>x.active_users)),bw=760/Math.max(w.length,1);
  document.getElementById('chart').innerHTML=w.map((x,i)=>{const h=x.active_users/max*150;
    return `<rect x="${i*bw+2}" y="${170-h}" width="${bw-4}" height="${h}" fill="${x.final?'#6ea8fe':'#f5c26b'}"><title>${new Date(x.window_start*1000).toISOString().slice(11,16)} · ${x.active_users} users</title></rect>`}).join('');
  document.getElementById('tbl').innerHTML='<tr><th>minute (UTC)</th><th>users</th><th>views</th><th>carts</th><th>purchases</th><th>revenue</th><th>funnel</th></tr>'+
    w.slice().reverse().slice(0,12).map(x=>`<tr class="${x.final?'':'early'}"><td>${new Date(x.window_start*1000).toISOString().slice(11,16)}</td><td>${x.active_users}</td><td>${x.page_views}</td><td>${x.add_to_carts}</td><td>${x.purchases}</td><td>$${x.revenue}</td><td>${x.funnel_viewed} → ${x.funnel_carted} → ${x.funnel_purchased}</td></tr>`).join('');
}
tick(); setInterval(tick,2000);
</script></body></html>"""
