const express=require('express');
const {connect,name,consume,enqueue,makeEvent,timeline,setupTracing,createMetrics}=require('./common');
const service='notification-service',worker=process.env.HOSTNAME||service;
setupTracing(service);const metrics=createMetrics(service,worker),app=express();
app.get('/metrics',async(_,res)=>{res.setHeader('Content-Type',metrics.registry.contentType);res.end(await metrics.registry.metrics());});
(async()=>{const ch=await connect();for(const success of [true,false]){
 await consume(ch,name(success?'NOTIFICATION_SUCCESS_QUEUE':'NOTIFICATION_FAILURE_QUEUE'),service,metrics,async(db,event)=>{
  const next=makeEvent(event.orderId,success?'notification.sent.v1':'notification.failed.v1',service,worker,{channel:'email'});
  await db.query('INSERT INTO notifications(order_id,event_type,payload) VALUES($1,$2,$3)',[event.orderId,next.eventType,JSON.stringify(next)]);
  await timeline(db,next);await enqueue(db,name('NOTIFICATION_EXCHANGE'),success?'notification.sent':'notification.failed',next,next.eventId);return {kind:'success'};
 },[success?'shipment.created.v1':'order.deadlettered.v1']);
}app.listen(3004);})().catch(err=>{console.error(err);process.exit(1);});
