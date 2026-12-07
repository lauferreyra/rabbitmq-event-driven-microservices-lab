
const amqp = require("amqplib");
const { Pool } = require("pg");
const client = require("prom-client");
const { NodeSDK } = require("@opentelemetry/sdk-node");
const { OTLPTraceExporter } = require("@opentelemetry/exporter-trace-otlp-http");
const { Resource } = require("@opentelemetry/resources");
const { SemanticResourceAttributes } = require("@opentelemetry/semantic-conventions");

let tracingStarted = false;
function setupTracing(serviceName) {
  if (tracingStarted) return;
  tracingStarted = true;
  const sdk = new NodeSDK({
    resource: new Resource({ [SemanticResourceAttributes.SERVICE_NAME]: serviceName }),
    traceExporter: new OTLPTraceExporter({ url: "http://otel-collector:4318/v1/traces" }),
  });
  try { sdk.start(); } catch {}
}

async function waitForRabbit() {
  while (true) {
    try { return await amqp.connect(process.env.RABBITMQ_URL || "amqp://app:app123@rabbitmq:5672"); }
    catch { await new Promise((r) => setTimeout(r, 2000)); }
  }
}

const pool = new Pool({ connectionString: process.env.DATABASE_URL });

function createMetrics(serviceName, workerName) {
  const registry = new client.Registry();
  client.collectDefaultMetrics({ register: registry });
  const processed = new client.Counter({ name:"app_messages_processed_total", help:"Processed messages", labelNames:["service_name","worker_name","event_type"], registers:[registry] });
  const failed = new client.Counter({ name:"app_messages_failed_total", help:"Failed messages", labelNames:["service_name","worker_name","stage"], registers:[registry] });
  const retries = new client.Counter({ name:"app_retries_total", help:"Retries emitted", labelNames:["service_name","worker_name","stage"], registers:[registry] });
  const processingDuration = new client.Histogram({ name:"app_processing_duration_seconds", help:"Processing duration", labelNames:["service_name","worker_name","event_type"], buckets:[0.01,0.05,0.1,0.25,0.5,1,2,5], registers:[registry] });
  return { registry, processed, failed, retries, processingDuration };
}
module.exports = { setupTracing, waitForRabbit, pool, createMetrics };

const { inboxKey, eventId, parse, attemptOf } = require('./logic');
const defaults = {ORDER_EXCHANGE:'order.events',STOCK_EXCHANGE:'stock.events',PAYMENT_EXCHANGE:'payment.events',SHIPPING_EXCHANGE:'shipping.events',NOTIFICATION_EXCHANGE:'notification.events',TIMELINE_EXCHANGE:'timeline.events',DLQ_EXCHANGE:'dlq.events',STOCK_QUEUE:'stock.queue',PAYMENT_QUEUE:'payment.queue',SHIPPING_QUEUE:'shipping.queue',NOTIFICATION_SUCCESS_QUEUE:'notification.success.queue',NOTIFICATION_FAILURE_QUEUE:'notification.failure.queue',ANALYTICS_QUEUE:'analytics.queue',TIMELINE_QUEUE:'timeline.order_api.queue',STOCK_RETRY_QUEUE:'stock.retry.queue',PAYMENT_RETRY_QUEUE:'payment.retry.queue',STOCK_DLQ_QUEUE:'stock.dlq.queue',PAYMENT_DLQ_QUEUE:'payment.dlq.queue'};
const name = key => process.env[key] || defaults[key];
const delay = ms => new Promise(r=>setTimeout(r,ms));
async function topology(ch) {
  for(const key of Object.keys(defaults).filter(k=>k.endsWith('_EXCHANGE'))) await ch.assertExchange(name(key),'topic',{durable:true});
  const bindings=[['STOCK_QUEUE','ORDER_EXCHANGE','order.created'],['PAYMENT_QUEUE','STOCK_EXCHANGE','stock.reserved'],['SHIPPING_QUEUE','PAYMENT_EXCHANGE','payment.approved'],['NOTIFICATION_SUCCESS_QUEUE','SHIPPING_EXCHANGE','shipment.created'],['NOTIFICATION_FAILURE_QUEUE','DLQ_EXCHANGE','*.dlq'],['STOCK_DLQ_QUEUE','DLQ_EXCHANGE','stock.dlq'],['PAYMENT_DLQ_QUEUE','DLQ_EXCHANGE','payment.dlq'],['ANALYTICS_QUEUE','TIMELINE_EXCHANGE','timeline.#'],['TIMELINE_QUEUE','TIMELINE_EXCHANGE','timeline.#']];
  for(const [q,x,r] of bindings){ await ch.assertQueue(name(q),{durable:true}); await ch.bindQueue(name(q),name(x),r); }
  for(const [q,x,r] of [['STOCK_RETRY_QUEUE','ORDER_EXCHANGE','order.created'],['PAYMENT_RETRY_QUEUE','STOCK_EXCHANGE','stock.reserved']]) await ch.assertQueue(name(q),{durable:true,messageTtl:Number(process.env.RETRY_DELAY_MS||4000),deadLetterExchange:name(x),deadLetterRoutingKey:r});
  await ch.assertQueue('invalid.messages.queue',{durable:true});
  await ch.assertQueue('notification.audit.queue',{durable:true,messageTtl:86400000});
  await ch.bindQueue('notification.audit.queue',name('NOTIFICATION_EXCHANGE'),'notification.*');
}
async function connect() {
  const conn=await waitForRabbit();
  const fatal=err=>{ console.error('RabbitMQ disconnected; restarting process',err||''); process.exit(1); };
  conn.on('error',fatal); conn.on('close',fatal);
  const ch=await conn.createConfirmChannel(); ch.on('error',fatal); ch.on('close',fatal);
  await topology(ch); return ch;
}
// Dedicated confirm channel for relay/parking. Mandatory return precedes broker confirm.
function confirmed(ch,exchange,routing,body,properties){
  return new Promise((resolve,reject)=>{
    const id=properties.messageId; let returned=false;
    const onReturn=msg=>{if(msg.properties.messageId===id) returned=true;};
    ch.on('return',onReturn);
    try { ch.publish(exchange,routing,body,{...properties,mandatory:true,persistent:true},err=>{
      ch.removeListener('return',onReturn); if(err||returned) reject(err||new Error(`Unroutable: ${exchange}/${routing}`)); else resolve();
    }); } catch(err){ch.removeListener('return',onReturn);reject(err);}
  });
}
async function transaction(fn){ const db=await pool.connect(); try{await db.query('BEGIN');const result=await fn(db);await db.query('COMMIT');return result;}catch(err){await db.query('ROLLBACK').catch(()=>{});throw err;}finally{db.release();} }
async function once(db,service,id,attempt){ const r=await db.query('INSERT INTO processed_messages(service_name,message_id) VALUES($1,$2) ON CONFLICT DO NOTHING RETURNING message_id',[service,inboxKey(id,attempt)]);return r.rowCount===1; }
async function enqueue(db,exchange,routing,event,id,headers={}){ await db.query('INSERT INTO message_outbox(exchange_name,routing_key,body,message_id,headers) VALUES($1,$2,$3,$4,$5) ON CONFLICT (exchange_name,routing_key,message_id) DO NOTHING',[exchange,routing,JSON.stringify(event),id,JSON.stringify(headers)]); }
function makeEvent(orderId,eventType,service,worker,extra={}){ const e={eventType,orderId,createdAt:new Date().toISOString(),source:service,worker,...extra};return {...e,eventId:eventId(orderId,eventType,e.attempt)}; }
async function timeline(db,event){ await enqueue(db,name('TIMELINE_EXCHANGE'),'timeline.event',event,event.eventId||eventId(event.orderId,event.eventType,event.attempt)); }
async function consume(ch,queue,service,metrics,handler,expected){
  await ch.prefetch(1);
  await ch.consume(queue,async msg=>{
    if(!msg)return;
    let event,attempt;
    try{event=parse(msg);attempt=attemptOf(msg);if(expected&&!expected.includes(event.eventType))throw new Error('Unexpected event type');}
    catch(err){
      try{ await confirmed(ch,'','invalid.messages.queue',msg.content,{messageId:require('crypto').randomUUID(),headers:{sourceQueue:queue,reason:err.message}});ch.ack(msg); }catch(e){console.error(e);await delay(1000);ch.nack(msg,false,true);}return;
    }
    const end=metrics.processingDuration.labels(service,process.env.HOSTNAME||service,event.eventType).startTimer();
    try{ const result=await transaction(async db=>{if(!await once(db,service,msg.properties.messageId,attempt))return null;return await handler(db,event,attempt,msg);});ch.ack(msg);
      if(result){ const worker=process.env.HOSTNAME||service; metrics.processed.labels(service,worker,event.eventType).inc();if(result.kind==='retry')metrics.retries.labels(service,worker,service).inc();if(result.kind==='dead')metrics.failed.labels(service,worker,service).inc();if(result.afterCommit)try{await result.afterCommit();}catch(err){console.error("Post-commit callback failed",err);} }
    }catch(err){console.error(service,err);metrics.failed.labels(service,process.env.HOSTNAME||service,'runtime').inc();await delay(1000);try{ch.nack(msg,false,true);}catch(e){console.error(e);process.exit(1);}}finally{end();}
  });
}
Object.assign(module.exports,{name,delay,topology,connect,confirmed,transaction,once,enqueue,makeEvent,timeline,consume});
