require('./stage').runStage('payment-service',3002).catch(err=>{console.error(err);process.exit(1);});
