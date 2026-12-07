const express=require('express');
const {connect,name,enqueue,makeEvent,timeline,consume,setupTracing,createMetrics}=require('./common');
const {stages,plan}=require('./logic');
async function runStage(service,port){
 const stage=stages[service],worker=process.env.HOSTNAME||service;
 setupTracing(service);const metrics=createMetrics(service,worker),app=express();
 app.get('/metrics',async(_,res)=>{res.setHeader('Content-Type',metrics.registry.contentType);res.end(await metrics.registry.metrics());});
 const ch=await connect();
 await consume(ch,name(stage.queue),service,metrics,async(db,event,attempt,msg)=>{
   const make=(type,extra)=>makeEvent(event.orderId,type,service,worker,extra);
   const kind=plan(stage,event,attempt,Number(process.env.MAX_RETRIES||3));
   if(kind==='retry'){
     await timeline(db,make(`${stage.stage}.retrying.v1`,{attempt:attempt+1}));
     // Retry publication has a distinct transport ID per attempt but keeps original logical event.
     const root=msg.properties.headers?.rootId||msg.properties.messageId;
     await enqueue(db,'',name(stage.retry),event,`${root}:retry:${attempt+1}`,{attempt:attempt+1,rootId:root});
   }else if(kind==='dead'){
     const error=`${service} failed`;
     await timeline(db,make(`${stage.stage}.failed.v1`,{error}));
     const dead=make('order.deadlettered.v1',{failedStage:service,error,attempt,originalEvent:event});
     await timeline(db,dead);
     await enqueue(db,name('DLQ_EXCHANGE'),`${stage.stage}.dlq`,dead,dead.eventId);
   }else{
     const extra=service==='stock-service'?{customerId:event.customerId,items:event.items,failPayment:event.failPayment}:service==='shipping-service'?{shipmentId:`SHP-${event.orderId.slice(0,8)}`} : {};
     const next=make(stage.output,extra);
     await timeline(db,next); await enqueue(db,name(stage.exchange),stage.routing,next,next.eventId);
   }
   return {kind};
 },[stage.input]);
 app.listen(port,()=>console.log(`${service} listening on ${port}`));
}
module.exports={runStage};
