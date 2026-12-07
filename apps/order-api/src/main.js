const express=require('express');const cors=require('cors');const {v4:uuid}=require('uuid');
const {setupTracing,connect,pool,transaction,enqueue,timeline,makeEvent,name,consume,createMetrics}=require('./common');
const {states}=require('./logic');
const service='order-api',worker=process.env.HOSTNAME||service;
setupTracing(service);const metrics=createMetrics(service,worker),app=express();
app.use(cors({origin:process.env.FRONTEND_ORIGIN||'http://localhost:3001'}));app.use(express.json());
const clients=new Set();let cache=[];
function broadcast(event){for(const c of clients){try{c.write(`data: ${JSON.stringify(event)}\n\n`);}catch{clients.delete(c);}}}
const route=fn=>(req,res,next)=>Promise.resolve(fn(req,res)).catch(next);
app.get('/metrics',route(async(_,res)=>{res.setHeader('Content-Type',metrics.registry.contentType);res.end(await metrics.registry.metrics());}));
app.get('/orders',route(async(_,res)=>{const r=await pool.query('SELECT * FROM orders ORDER BY created_at DESC LIMIT 100');res.json(r.rows);}));
app.get('/webhooks',route(async(_,res)=>{try{const r=await fetch('http://webhook-receiver:4000/received',{signal:AbortSignal.timeout(3000)});if(!r.ok)throw Error('webhook receiver unavailable');res.json(await r.json());}catch{res.status(503).json({error:'webhook receiver unavailable'});}}));
app.get('/events/stream',(req,res)=>{res.setHeader('Content-Type','text/event-stream');res.setHeader('Cache-Control','no-cache');res.setHeader('Connection','keep-alive');res.flushHeaders();clients.add(res);for(const e of cache)res.write(`data: ${JSON.stringify(e)}\n\n`);const timer=setInterval(()=>res.write(': heartbeat\n\n'),15000);req.on('close',()=>{clearInterval(timer);clients.delete(res);});});
app.post('/orders',route(async(req,res)=>{
 const end=metrics.processingDuration.labels(service,worker,'http_create_order').startTimer();
 try{const body=req.body||{},customerId=body.customerId??'customer-1',items=body.items??[{sku:'SKU-1',qty:1}];
  if(typeof customerId!=='string'||!customerId.trim()||!Array.isArray(items)||!items.length||items.some(i=>!i||typeof i.sku!=='string'||!i.sku.trim()||!Number.isSafeInteger(i.qty)||i.qty<=0)||['failStock','failPayment'].some(k=>body[k]!==undefined&&typeof body[k]!=='boolean'))return res.status(400).json({error:'invalid order'});
  const orderId=uuid(),failStock=body.failStock===true,failPayment=body.failPayment===true;
  const event=makeEvent(orderId,'order.created.v1',service,worker,{customerId,items,failStock,failPayment});
  await transaction(async db=>{await db.query('INSERT INTO orders(id,customer_id,items,status,fail_stock,fail_payment,progress,status_rank) VALUES($1,$2,$3,$4,$5,$6,10,1)',[orderId,customerId,JSON.stringify(items),'CREATED',failStock,failPayment]);await timeline(db,event);await enqueue(db,name('ORDER_EXCHANGE'),'order.created',event,event.eventId);});
  metrics.processed.labels(service,worker,event.eventType).inc();res.status(201).json({orderId});
 }finally{end();}
}));
app.use((err,req,res,next)=>{console.error(err);metrics.failed.labels(service,worker,'http').inc();res.status(err.status===400?400:500).json({error:'request failed'});});
(async()=>{const ch=await connect();const r=await pool.query('SELECT payload FROM order_timeline ORDER BY id DESC LIMIT 100');cache=r.rows.reverse().map(x=>x.payload);
 await consume(ch,name('TIMELINE_QUEUE'),service,metrics,async(db,event)=>{
  await db.query('INSERT INTO order_timeline(order_id,event_type,payload) VALUES($1,$2,$3)',[event.orderId,event.eventType,JSON.stringify(event)]);
  const state=states[event.eventType];if(state)await db.query('UPDATE orders SET status=$2,progress=$3,status_rank=$4,updated_at=NOW() WHERE id=$1 AND status_rank <= $4',[event.orderId,...state]);
  return {kind:'success',afterCommit:async()=>{cache.push(event);if(cache.length>100)cache.shift();broadcast(event);
   // Demo webhook is best effort; do not requeue a committed DB transaction on HTTP failure.
   try{const r=await fetch(process.env.WEBHOOK_TARGET_URL||'http://webhook-receiver:4000/webhooks/order-events',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(event),signal:AbortSignal.timeout(3000)});if(!r.ok)throw Error(`HTTP ${r.status}`);}catch(err){console.error('Webhook delivery failed',err);}
  }};
 });app.listen(3000,()=>console.log('order-api listening on 3000'));
})().catch(err=>{console.error(err);process.exit(1);});
