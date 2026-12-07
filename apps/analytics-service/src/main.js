const express=require('express');
const {connect,name,consume,setupTracing,createMetrics}=require('./common');
const service='analytics-service',worker=process.env.HOSTNAME||service;
setupTracing(service);const metrics=createMetrics(service,worker),app=express();
app.get('/metrics',async(_,res)=>{res.setHeader('Content-Type',metrics.registry.contentType);res.end(await metrics.registry.metrics());});
(async()=>{const ch=await connect();await consume(ch,name('ANALYTICS_QUEUE'),service,metrics,async(db,event)=>{await db.query('INSERT INTO analytics_events(event_type,payload) VALUES($1,$2)',[event.eventType,JSON.stringify(event)]);return {kind:'success'};});app.listen(3005);})().catch(err=>{console.error(err);process.exit(1);});
