require('./stage').runStage('stock-service',3001).catch(err=>{console.error(err);process.exit(1);});
