const stages = {
  'stock-service': {stage:'stock', input:'order.created.v1', flag:'failStock', output:'stock.reserved.v1', exchange:'STOCK_EXCHANGE', routing:'stock.reserved', queue:'STOCK_QUEUE', retry:'STOCK_RETRY_QUEUE'},
  'payment-service': {stage:'payment', input:'stock.reserved.v1', flag:'failPayment', output:'payment.approved.v1', exchange:'PAYMENT_EXCHANGE', routing:'payment.approved', queue:'PAYMENT_QUEUE', retry:'PAYMENT_RETRY_QUEUE'},
  'shipping-service': {stage:'shipping', input:'payment.approved.v1', output:'shipment.created.v1', exchange:'SHIPPING_EXCHANGE', routing:'shipment.created', queue:'SHIPPING_QUEUE'}
};
const states = {
 'order.created.v1':['CREATED',10,1], 'stock.retrying.v1':['RETRYING_STOCK',20,2], 'stock.reserved.v1':['STOCK_RESERVED',30,3], 'payment.retrying.v1':['RETRYING_PAYMENT',45,4], 'payment.approved.v1':['PAID',60,5], 'shipment.created.v1':['SHIPPING_CREATED',80,6], 'stock.failed.v1':['STOCK_FAILED',100,7], 'payment.failed.v1':['PAYMENT_FAILED',100,7], 'order.deadlettered.v1':['DEAD_LETTER',100,8], 'notification.sent.v1':['NOTIFIED',100,9], 'notification.failed.v1':['FAILED_NOTIFIED',100,9]
};
function attemptOf(msg) { const n=msg.properties.headers?.attempt ?? 0; if (!Number.isSafeInteger(n)||n<0) throw new Error('Invalid attempt'); return n; }
function parse(msg) { const e=JSON.parse(msg.content.toString()); if(!e || typeof e.eventType!=='string' || !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(e.orderId) || typeof msg.properties.messageId!=='string' || !msg.properties.messageId) throw new Error('Invalid event envelope'); return e; }
function plan(stage,event,attempt,max) { if(stage.flag && event[stage.flag]) return attempt<max?'retry':'dead'; return 'success'; }
function inboxKey(id,attempt) { return JSON.stringify([id,attempt]); }
function eventId(orderId,type,attempt) { return `${orderId}:${type}${attempt===undefined?'':':'+attempt}`; }
module.exports={stages,states,attemptOf,parse,plan,inboxKey,eventId};
