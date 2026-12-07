require('./stage').runStage('shipping-service',3003).catch(err=>{console.error(err);process.exit(1);});
