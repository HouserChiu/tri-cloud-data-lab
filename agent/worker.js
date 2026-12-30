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
const hits = new Map();
function rateLimited(ip) {
  const now = Date.now(), win = hits.get(ip) || [];
  const recent = win.filter(t => now - t < 60000);
  recent.push(now); hits.set(ip, recent);
  return recent.length > 20;
}
const PAGE = `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Tri-Cloud Electricity Agent</title>
<style>body{font-family:system-ui,sans-serif;max-width:720px;margin:40px auto;padding:0 16px;line-height:1.5}textarea{width:100%;height:70px}button{padding:8px 18px;margin-top:8px}#out{white-space:pre-wrap;border:1px solid #ccc;border-radius:8px;padding:14px;margin-top:16px;min-height:60px}.muted{color:#666;font-size:14px}</style></head>
<body><h1>Tri-Cloud Electricity Agent</h1>
<p class="muted">Tool-calling Q&amp;A over the Azure/AWS/GCP gold layer (free-tier lab data, not production). Numbers come only from tools. Try: "What is the total electricity usage?", "Are the three clouds consistent?", "三云结果一致吗？"</p>
<textarea id="q" placeholder="Ask about total usage, daily peak, top meter, cloud consistency, or the pipeline..."></textarea>
<button id="b">Ask</button><div id="out"></div>
<script>
document.getElementById('b').onclick=async()=>{const out=document.getElementById('out');out.textContent='Thinking...';
try{const r=await fetch('/api/electricity-agent',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({question:document.getElementById('q').value})});
const j=await r.json();out.textContent=j.answer||j.error||JSON.stringify(j);}catch(e){out.textContent='Error: '+e;}};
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
      const q = String(body.question || "").slice(0, 2000).trim();
      if (!q) return Response.json({error:"question required"}, {status:400});
      const messages = [{role:"system",content:SYSTEM},{role:"user",content:q}];
      try {
        for (let round = 0; round <= 3; round++) {
          const res = await env.AI.run(MODEL, {messages, tools:TOOL_SCHEMAS, max_tokens:800});
          const msg = res.choices?.[0]?.message || res;
          const calls = msg.tool_calls || [];
          if (!calls.length) return Response.json({answer: msg.content || ""});
          messages.push({role:"assistant", content: msg.content || null, tool_calls: calls});
          for (const call of calls) {
            let args = {}; try { args = JSON.parse(call.function.arguments || "{}"); } catch {}
            const fn = TOOLS[call.function.name];
            const result = fn ? fn(args) : {error:"unknown tool"};
            messages.push({role:"tool", tool_call_id: call.id, name: call.function.name, content: JSON.stringify(result)});
          }
        }
        return Response.json({answer:"Tool round limit reached."});
      } catch (e) {
        return Response.json({error:"agent unavailable: " + (e.message || e)}, {status:503});
      }
    }
    return new Response("not found", {status:404});
  }
};
