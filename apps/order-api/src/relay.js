const {connect,confirmed,transaction,delay}=require('./common');
(async()=>{const ch=await connect();while(true){try{
 const sent=await transaction(async db=>{
  const {rows}=await db.query('SELECT * FROM message_outbox WHERE published_at IS NULL ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED');
  if(!rows.length)return false;const row=rows[0];
  await confirmed(ch,row.exchange_name,row.routing_key,Buffer.from(JSON.stringify(row.body)),{messageId:row.message_id,headers:row.headers,contentType:'application/json'});
  await db.query('UPDATE message_outbox SET published_at=NOW() WHERE id=$1',[row.id]);return true;
 });if(!sent)await delay(200);
}catch(err){console.error('Outbox delivery failed; will retry',err);await delay(2000);}}})().catch(err=>{console.error(err);process.exit(1);});
