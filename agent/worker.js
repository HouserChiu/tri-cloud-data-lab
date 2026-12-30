// Electricity-data agent Worker — tri-cloud lab demo.
// Separate worker; does not touch the shop site.
// Data: embedded aggregates rebuilt from electricity_sample.csv by replaying
// the committed pipeline logic; totals match verified cloud gold results
// (AWS/GCP 23,673.916 kWh, Azure 23,672.621 kWh). Lab data, not production.
const MODEL = "@cf/zai-org/glm-4.7-flash";
const DATA = {
  aws: {rows:16801,total_kwh:23673.916,daily_kwh:{"2026-12-01":3378.777,"2026-12-02":3349.655,"2026-12-03":3351.512,"2026-12-04":3419.865,"2026-12-05":3409.01,"2026-12-06":3382.056,"2026-12-07":3383.041},top_meter:"M0084",top_meter_kwh:396.312},
  gcp: {rows:16801,total_kwh:23673.916,daily_kwh:{"2026-12-01":3378.777,"2026-12-02":3349.655,"2026-12-03":3351.512,"2026-12-04":3419.865,"2026-12-05":3409.01,"2026-12-06":3382.056,"2026-12-07":3383.041},top_meter:"M0084",top_meter_kwh:396.312},
  azure:{rows:16800,total_kwh:23672.621,daily_kwh:{"2026-12-01":3378.777,"2026-12-02":3349.655,"2026-12-03":3351.512,"2026-12-04":3419.865,"2026-12-05":3407.715,"2026-12-06":3382.056,"2026-12-07":3383.041},top_meter:"M0084",top_meter_kwh:396.312}
};
const SRC = "embedded aggregates from local replay of committed pipeline logic; matches verified cloud gold (README.md)";
function query_electricity(a={}) {
  const d = DATA[a.cloud];
  if (!d) return {error:"unknown cloud; use aws, gcp or azure"};
  if (a.aggregation === "total") return {cloud:a.cloud, rows:d.rows, total_kwh:d.total_kwh, source:SRC};
  if (a.aggregation === "daily") {
    let peak=null; for (const k in d.daily_kwh) if (!peak || d.daily_kwh[k]>d.daily_kwh[peak]) peak=k;
    return {cloud:a.cloud, daily_kwh:d.daily_kwh, peak_day:peak, peak_day_kwh:d.daily_kwh[peak]};
  }
  if (a.aggregation === "top_meter") return {cloud:a.cloud, top_meter:d.top_meter, top_meter_kwh:d.top_meter_kwh};
  return {error:"unknown aggregation; use total, daily or top_meter"};
}
function compare_clouds() {
  const out = {};
  for (const c of ["aws","gcp","azure"]) out[c] = query_electricity({cloud:c,aggregation:"total"});
  out.aws_gcp_identical = out.aws.rows===out.gcp.rows && out.aws.total_kwh===out.gcp.total_kwh;
  out.azure_difference = {rows:1, kwh:1.295, explanation:"Azure variant deduplicated BEFORE filtering invalid rows. Meter M0004 at 2026-12-05 08:00 has two rows sharing the key: an outlier 9999.0 and a valid 1.295 kWh. Dedup-first kept the outlier, the filter then removed it, and the valid 1.295 kWh row was lost. Filter-first (AWS/GCP) keeps it. Lesson: filter invalid rows first, then deduplicate."};
  return out;
}
function explain_pipeline(a={}) {
  const layers = {
    bronze:"Raw landing: electricity_sample.csv (16,804 rows, planted duplicates/null/negative/outlier) in ADLS Gen2 / S3 / GCS. No cleaning; schema-on-read.",
    silver:"Typed Parquet: ADF copy (Azure), Glue crawler+ETL (AWS), BigQuery load + EXPORT Parquet (GCP). Same columns, explicit types.",
    gold:"Clean Delta/native table: filter kwh in [0,100] and non-null keys, dedupe on (meter_id, reading_time), then MERGE upsert demo. Query via Synapse serverless / Athena / BigQuery. 16,801 rows post-MERGE on AWS/GCP, 16,800 on Azure variant."
  };
  return layers[a.layer] ? {layer:a.layer, description:layers[a.layer]} : {error:"unknown layer; use bronze, silver or gold"};
}
const TOOLS = {query_electricity, compare_clouds, explain_pipeline};
const TOOL_SCHEMAS = [
  {type:"function",function:{name:"query_electricity",description:"Query one cloud's gold electricity table: total kWh and row count, daily totals with peak day, or top meter.",parameters:{type:"object",properties:{cloud:{type:"string",enum:["aws","gcp","azure"]},aggregation:{type:"string",enum:["total","daily","top_meter"]}},required:["cloud","aggregation"]}}},
  {type:"function",function:{name:"compare_clouds",description:"Reconcile gold totals across AWS/GCP/Azure and explain any difference.",parameters:{type:"object",properties:{}}}},
  {type:"function",function:{name:"explain_pipeline",description:"Explain one medallion layer (bronze/silver/gold) of the tri-cloud pipeline.",parameters:{type:"object",properties:{layer:{type:"string",enum:["bronze","silver","gold"]}},required:["layer"]}}}
];
const SYSTEM = "You are an electricity-data agent for a tri-cloud data lab (Azure/AWS/GCP, free-tier lab data, not production). Answer ONLY from tool results; never invent numbers or do arithmetic the tools did not do (never sum across clouds — they hold the same data). If a tool returns an error or no data, say so. Reply ONLY in the language of the user's latest message: English question, English answer only; Chinese question, Chinese answer only. Tool results being in English does not change the reply language — translate the facts. If ambiguous, default to English. Keep answers short and cite the cloud and unit (kWh).";
const CLOUDS = ["aws","gcp","azure","all"];
function systemFor(cloud) {
  if (cloud === "all")
    return SYSTEM + " The user selected Compare all: use compare_clouds for totals/consistency questions and state each cloud's numbers separately.";
  const name = {aws:"AWS",gcp:"GCP",azure:"Azure"}[cloud];
  return SYSTEM + " The user selected " + name + " as the data source. Query " + name + " (cloud=\"" + cloud + "\") as the primary source and state that the data came from " + name + ". Only use compare_clouds if the user asks about differences or consistency across clouds.";
}
const hits = new Map();
function rateLimited(ip) {
  const now = Date.now(), win = hits.get(ip) || [];
  const recent = win.filter(t => now - t < 60000);
  recent.push(now); hits.set(ip, recent);
  return recent.length > 20;
}
const PAGE = `<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Tri-Cloud Electricity Agent</title>
<style>
*{box-sizing:border-box}
:root{--bg:#0b1020;--panel:#141b31;--panel2:#1a2340;--text:#e8ecf6;--muted:#93a0bd;--line:#263154;--aws:#ff9900;--gcp:#4285f4;--azure:#38bdf8;--all:#a78bfa;--accent:#ff9900}
body{margin:0;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,"PingFang SC","Microsoft YaHei",sans-serif;background:radial-gradient(1000px 500px at 50% -10%,#1d2a52 0%,var(--bg) 60%);color:var(--text);min-height:100vh}
.wrap{max-width:860px;margin:0 auto;padding:28px 16px 20px}
header{text-align:center;margin-bottom:20px}
h1{margin:0;font-size:30px;letter-spacing:.3px;background:linear-gradient(90deg,var(--aws),var(--gcp),var(--azure));-webkit-background-clip:text;background-clip:text;color:transparent}
.sub{color:var(--muted);margin:8px 0 0;font-size:14px}
.clouds{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin-bottom:14px}
@media(max-width:640px){.clouds{grid-template-columns:repeat(2,1fr)}h1{font-size:24px}}
.card{background:var(--panel);border:2px solid var(--line);border-radius:14px;padding:14px 12px;cursor:pointer;text-align:left;color:var(--text);transition:border-color .15s,transform .15s,background .15s;font:inherit}
.card:hover{transform:translateY(-1px)}
.card .name{font-weight:700;font-size:16px;display:flex;align-items:center;gap:7px}
.dot{width:10px;height:10px;border-radius:50%;flex:none}
.card .stat{color:var(--muted);font-size:12.5px;margin-top:6px;line-height:1.55}
.card .stat b{color:var(--text);font-weight:600}
.card[data-cloud=aws]{--c:var(--aws)}.card[data-cloud=gcp]{--c:var(--gcp)}.card[data-cloud=azure]{--c:var(--azure)}.card[data-cloud=all]{--c:var(--all)}
.card .dot{background:var(--c)}
.card.sel{border-color:var(--c);background:linear-gradient(180deg,color-mix(in srgb,var(--c) 16%,var(--panel)),var(--panel));box-shadow:0 6px 22px -8px var(--c)}
.chat{background:var(--panel);border:1px solid var(--line);border-radius:16px;padding:16px;min-height:300px;max-height:52vh;overflow-y:auto;display:flex;flex-direction:column;gap:10px}
.msg{max-width:82%;padding:10px 14px;border-radius:16px;line-height:1.55;font-size:15px;white-space:pre-wrap;word-break:break-word}
.msg.user{align-self:flex-end;background:linear-gradient(135deg,var(--accent),color-mix(in srgb,var(--accent) 65%,#000));color:#fff;border-bottom-right-radius:5px}
.msg.agent{align-self:flex-start;background:var(--panel2);border:1px solid var(--line);border-bottom-left-radius:5px}
.msg .src{display:block;margin-top:6px;font-size:11.5px;color:var(--muted)}
.typing{align-self:flex-start;background:var(--panel2);border:1px solid var(--line);border-radius:16px;border-bottom-left-radius:5px;padding:12px 16px;display:none;gap:5px}
.typing.on{display:flex}
.typing i{width:7px;height:7px;border-radius:50%;background:var(--muted);animation:b 1.2s infinite}
.typing i:nth-child(2){animation-delay:.15s}.typing i:nth-child(3){animation-delay:.3s}
@keyframes b{0%,60%,100%{transform:translateY(0);opacity:.5}30%{transform:translateY(-4px);opacity:1}}
.chips{display:flex;flex-wrap:wrap;gap:8px;margin:12px 0}
.chip{background:transparent;border:1px solid var(--line);color:var(--muted);border-radius:999px;padding:6px 13px;font-size:13px;cursor:pointer;font:inherit}
.chip:hover{color:var(--text);border-color:var(--accent)}
.bar{display:flex;gap:10px}
.bar input{flex:1;background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:13px 15px;color:var(--text);font-size:15px;outline:none;font:inherit}
.bar input:focus{border-color:var(--accent)}
.bar button{background:linear-gradient(135deg,var(--accent),color-mix(in srgb,var(--accent) 65%,#000));border:0;color:#fff;font-weight:700;border-radius:12px;padding:0 24px;cursor:pointer;font-size:15px;font:inherit}
.bar button:disabled{opacity:.5;cursor:default}
footer{text-align:center;color:var(--muted);font-size:12.5px;margin-top:16px;line-height:1.6}
</style></head>
<body><div class="wrap">
<header><h1>Tri-Cloud Electricity Agent</h1>
<p class="sub">Pick a cloud, ask about the gold layer — every number comes from a tool call, never invented.</p></header>

<div class="clouds" id="clouds">
  <button class="card sel" data-cloud="aws"><span class="name"><span class="dot"></span>AWS</span>
    <div class="stat">Athena · S3 Delta<br><b>16,801</b> rows<br><b>23,673.916</b> kWh</div></button>
  <button class="card" data-cloud="gcp"><span class="name"><span class="dot"></span>GCP</span>
    <div class="stat">BigQuery<br><b>16,801</b> rows<br><b>23,673.916</b> kWh</div></button>
  <button class="card" data-cloud="azure"><span class="name"><span class="dot"></span>Azure</span>
    <div class="stat">Synapse serverless<br><b>16,800</b> rows<br><b>23,672.621</b> kWh</div></button>
  <button class="card" data-cloud="all"><span class="name"><span class="dot"></span>Compare all</span>
    <div class="stat">Reconcile the three<br>clouds and explain<br>any difference</div></button>
</div>

<div class="chat" id="chat">
  <div class="msg agent">Hi! I answer from the tri-cloud gold layer via tool calls. Pick a cloud above, then ask — or tap a suggestion below. 你也可以用中文问。</div>
  <div class="typing" id="typing"><i></i><i></i><i></i></div>
</div>

<div class="chips" id="chips">
  <button class="chip">What is the total electricity usage?</button>
  <button class="chip">Which day had peak usage?</button>
  <button class="chip">Which meter used the most?</button>
  <button class="chip">Why does Azure differ by 1 row?</button>
  <button class="chip">Explain the gold layer of the pipeline</button>
  <button class="chip">总用电量是多少？</button>
</div>

<div class="bar">
  <input id="q" placeholder="Ask about total usage, peak day, top meter…" autocomplete="off">
  <button id="send">Send</button>
</div>

<footer>Hands-on lab data (simulated electricity readings), read-only. Personal project.<br>
Same pipeline on AWS / GCP / Azure — bronze → silver → gold, Delta MERGE, serverless SQL.</footer>
</div>
<script>
var cloud = "aws";
var NAMES = {aws:"AWS",gcp:"GCP",azure:"Azure",all:"Compare all"};
var COLORS = {aws:"#ff9900",gcp:"#4285f4",azure:"#38bdf8",all:"#a78bfa"};
var chat = document.getElementById("chat"), typing = document.getElementById("typing");
var input = document.getElementById("q"), sendBtn = document.getElementById("send");
document.getElementById("clouds").addEventListener("click", function(e){
  var card = e.target.closest(".card"); if(!card) return;
  cloud = card.dataset.cloud;
  document.querySelectorAll(".card").forEach(function(c){ c.classList.toggle("sel", c === card); });
  document.documentElement.style.setProperty("--accent", COLORS[cloud]);
  input.focus();
});
function addMsg(text, who, src){
  var d = document.createElement("div");
  d.className = "msg " + who;
  d.textContent = text;
  if(src){ var s = document.createElement("span"); s.className = "src"; s.textContent = src; d.appendChild(s); }
  chat.insertBefore(d, typing);
  chat.scrollTop = chat.scrollHeight;
  return d;
}
async function ask(text){
  var q = (text || input.value).trim();
  if(!q || sendBtn.disabled) return;
  input.value = "";
  addMsg(q, "user");
  sendBtn.disabled = true;
  typing.classList.add("on");
  chat.scrollTop = chat.scrollHeight;
  try{
    var r = await fetch("/api/electricity-agent", {method:"POST", headers:{"Content-Type":"application/json"},
      body: JSON.stringify({message:q, cloud:cloud})});
    var j = await r.json();
    typing.classList.remove("on");
    if(j.answer) addMsg(j.answer, "agent", "Source: " + NAMES[cloud] + " gold layer · tool-called, read-only");
    else addMsg("Error: " + (j.error || r.status), "agent");
  }catch(e){
    typing.classList.remove("on");
    addMsg("Network error: " + e, "agent");
  }
  sendBtn.disabled = false;
  input.focus();
}
sendBtn.addEventListener("click", function(){ ask(); });
input.addEventListener("keydown", function(e){ if(e.key === "Enter") ask(); });
document.getElementById("chips").addEventListener("click", function(e){
  if(e.target.classList.contains("chip")) ask(e.target.textContent);
});
input.focus();
</script></body></html>`;
export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (req.method === "GET" && url.pathname === "/")
      return new Response(PAGE, {headers:{"Content-Type":"text/html; charset=utf-8"}});
    if (req.method === "POST" && url.pathname === "/api/electricity-agent") {
      if (rateLimited(req.headers.get("CF-Connecting-IP") || "unknown"))
        return Response.json({error:"rate limited"}, {status:429});
      let body; try { body = await req.json(); } catch { return Response.json({error:"invalid JSON"}, {status:400}); }
      const q = String(body.message || body.question || "").slice(0, 2000).trim();
      if (!q) return Response.json({error:"message required"}, {status:400});
      const cloud = CLOUDS.includes(body.cloud) ? body.cloud : "aws";
      const messages = [{role:"system",content:systemFor(cloud)},{role:"user",content:q}];
      try {
        for (let round = 0; round <= 3; round++) {
          const res = await env.AI.run(MODEL, {messages, tools:TOOL_SCHEMAS, max_tokens:800});
          const msg = res.choices?.[0]?.message || res;
          const calls = msg.tool_calls || [];
          if (!calls.length) return Response.json({answer: msg.content || "", cloud});
          messages.push({role:"assistant", content: msg.content || null, tool_calls: calls});
          for (const call of calls) {
            let args = {}; try { args = JSON.parse(call.function.arguments || "{}"); } catch {}
            // Scope single-cloud queries to the selected cloud.
            if (call.function.name === "query_electricity" && cloud !== "all") args.cloud = cloud;
            const fn = TOOLS[call.function.name];
            const result = fn ? fn(args) : {error:"unknown tool"};
            messages.push({role:"tool", tool_call_id: call.id, name: call.function.name, content: JSON.stringify(result)});
          }
        }
        return Response.json({answer:"Tool round limit reached.", cloud});
      } catch (e) {
        return Response.json({error:"agent unavailable: " + (e.message || e)}, {status:503});
      }
    }
    return new Response("not found", {status:404});
  }
};
