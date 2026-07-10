class CheckpointStore {
  constructor() { this.store = new Map(); }
  async get(jobId) { return this.store.get(jobId) || null; }
  async set(jobId, cp) {
	this.store.set(jobId, JSON.parse(JSON.stringify(cp)));
  }
}
 
class StatsStore {
  constructor() { this.store = new Map(); }
  async save(jobId, stats) { this.store.set(jobId, { ...stats }); }
}
 
// Mock downstream API — fails if id is even
async function processRecord(record) {
  await new Promise(r => setTimeout(r, 10));
  if (parseInt(record.id) % 2 === 0)
	throw new Error(`Validation failed for ${record.id}`);
}
 
class BatchProcessor {
  constructor(checkpointStore, statsStore, processFn, batchSize, maxConcurrency) {
	this.checkpointStore = checkpointStore;
	this.statsStore = statsStore;
	this.processFn = processFn;
	this.batchSize = batchSize;
	this.maxConcurrency = maxConcurrency;
  }
  
  async MySlice(arr , start , end){
      const res = []
      for(let i = start ; i < end && i < arr.length;i++){
          res.push(arr[i])
      }
      return res
  }
 
  async run(jobId, records) {
	// so firstly i would read the data in batches and have an checkpoint some map lets suppose if some records gets failed , then we dont update in the checkpoint , so before reading we would check if this row record is already been processed by the previous run or not.
	// when reading data 
	
	const startingIndex = await this.checkpointStore.get(jobId) ||  0;
	

	let completed = 0;
	let failed = 0;
	let pending = 0;
	for(let i=startingIndex;i<records.length;i+=this.batchSize){
	    const batch = await this.MySlice(records , i , i+this.batchSize)
	    for(let j=0;j<batch.length;j++){
	        try{
	            await this.processFn(batch[j])
	           // await this.checkpointStore.set(jobid ,i);
	            completed++;
	        }catch(err){
	            failed++;
	        }
	    }
    }
    console.log(completed , failed , pending)
    let stats = {
        completed : completed,
        failed: failed,
        pending: pending
    };
    return stats;
}
}

records = [
	{id: "1"}, {id: "2"}, {id: "3"},    // batch 0: id "2" fails
	{id: "4"}, {id: "5"}, {id: "6"},    // batch 1: id "4", "6" fail
	{id: "7"},                           // batch 2: all pass
]

const processor = new BatchProcessor(new CheckpointStore() ,new StatsStore(),  processRecord, 3 , 1)
result = await processor.run("job-1", records)
console.log(result.stats)
 
// result.stats  	=> { completed: 4, failed: 3, pending: 0 }
// result.success	=> false
// result.partially_processed => true
// result.errors 	=> [
// 	{ index: 1, error: "..." },	← global index, not batch-local
// 	{ index: 3, error: "..." },
// 	{ index: 5, error: "..." },
// ]



















