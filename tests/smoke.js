// Run with Node 22 from project root: node --env-file=.env tests/smoke.js
const assert=require('node:assert/strict');const {execFileSync}=require('node:child_process');
const api=`http://localhost:${process.env.API_PORT||3000}`;
const sleep=ms=>new Promise(r=>setTimeout(r,ms));
async function until(fn,description,timeout=90000){const end=Date.now()+timeout;while(Date.now()<end){const v=await fn();if(v)return v;await sleep(500);}throw Error(`Timeout: ${description}`);}
async function create(failStock,failPayment){const r=await fetch(`${api}/orders`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({failStock,failPayment})});assert.equal(r.status,201);const {orderId}=await r.json();assert.match(orderId,/^[a-f0-9-]{36}$/);return orderId;}
function sql(query){return execFileSync('docker',['compose','exec','-T','postgres','sh','-c','psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -At -c "$1"','sh',query],{encoding:'utf8'}).trim();}
async function queue(name){const auth=Buffer.from(`${process.env.RABBITMQ_USER}:${process.env.RABBITMQ_PASSWORD}`).toString('base64');const r=await fetch(`http://localhost:15672/api/queues/%2F/${encodeURIComponent(name)}`,{headers:{Authorization:`Basic ${auth}`}});assert.equal(r.status,200);return await r.json();}
(async()=>{
 const initialStock=(await queue(process.env.STOCK_DLQ_QUEUE||'stock.dlq.queue')).messages||0;
 const initialPayment=(await queue(process.env.PAYMENT_DLQ_QUEUE||'payment.dlq.queue')).messages||0;
 const orders=await Promise.all([create(false,false),create(true,false),create(false,true)]);
 const max=Number(process.env.MAX_RETRIES||3);
 for(let i=0;i<orders.length;i++){
  const id=orders[i],expected=i===0?'NOTIFIED':'FAILED_NOTIFIED';
  await until(async()=>{const r=await fetch(`${api}/orders`);if(!r.ok)return false;return (await r.json()).find(o=>o.id===id&&o.status===expected);},`${id}: ${expected}`);
  const events=JSON.parse(sql(`SELECT COALESCE(json_agg(payload ORDER BY id),'[]') FROM order_timeline WHERE order_id='${id}'`));
  assert.equal(events.filter(e=>e.eventType==='notification.sent.v1'||e.eventType==='notification.failed.v1').length,1);
  assert.equal(events.filter(e=>e.eventType==='order.deadlettered.v1').length,i===0?0:1);
  const retryType=i===1?'stock.retrying.v1':'payment.retrying.v1';
  assert.deepEqual(events.filter(e=>e.eventType===retryType).map(e=>e.attempt),i===0?[]:Array.from({length:max},(_,j)=>j+1));
  assert.equal(sql(`SELECT count(*) FROM notifications WHERE order_id='${id}'`),'1');
  await until(()=>Number(sql(`SELECT count(*) FROM analytics_events WHERE payload->>'orderId'='${id}'`))===events.length,'analytics events');
  console.log('PASS',id,expected,events.map(e=>e.eventType).join(' -> '));
 }
 await until(async()=>(await queue(process.env.STOCK_DLQ_QUEUE||'stock.dlq.queue')).messages>=initialStock+1,'stock DLQ');
 await until(async()=>(await queue(process.env.PAYMENT_DLQ_QUEUE||'payment.dlq.queue')).messages>=initialPayment+1,'payment DLQ');
 console.log('PASS: both terminal DLQs retained messages');
})().catch(err=>{console.error(err);process.exitCode=1;});
