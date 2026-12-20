import * as duckdb from "./vendor/duckdb.js";

const DATA_PATH=/^s[0-9]{2}[_/][0-9]{4}-[0-9]{2}-[0-9]+\.parquet$/;
const sqlText=value=>"'"+String(value).replaceAll("'","''")+"'";
const sqlName=name=>'"'+name.replaceAll('"','""')+'"';
const VENDOR=new URL("./vendor/",import.meta.url);

export class ObservationFiles {
  constructor(manifest,download) {
    this.manifest=manifest;
    this.download=download;
    this.fields=new Map(manifest.fields.map(field=>[field.id,field]));
    this.loaded=new Map();
    this.queue=Promise.resolve();
  }

  async instance() {
    if (!this.initializing) this.initializing=(async()=>{
      const worker=new Worker(new URL("duckdb-browser-mvp.worker.js",VENDOR));
      const db=new duckdb.AsyncDuckDB(new duckdb.VoidLogger(),worker);
      this.db=db;
      const asset=await fetch(new URL("duckdb-mvp.wasm.gz",VENDOR));
      if (!asset.ok || !asset.body) throw new Error("グラフ描画の準備に失敗しました。");
      const moduleBytes=await new Response(asset.body.pipeThrough(new DecompressionStream("gzip"))).arrayBuffer();
      const moduleUrl=URL.createObjectURL(new Blob([moduleBytes],{type:"application/wasm"}));
      try {
        await db.instantiate(moduleUrl);
      } finally {
        URL.revokeObjectURL(moduleUrl);
      }
      const con=await db.connect();
      await con.query("SET memory_limit='512MB'");
      return {db,con};
    })();
    return this.initializing;
  }

  async close() {
    if (this.db) await this.db.terminate();
  }

  metadata() {
    return {
      fields:this.manifest.fields,
      stations:this.manifest.stations.map(({id,first,last})=>({id,first,last}))
    };
  }

  request(route,params,signal) {
    const operation=this.queue.then(()=>this.run(route,params,signal));
    this.queue=operation.catch(()=>{});
    return operation;
  }

  async loadPart(db,part,signal) {
    if (!DATA_PATH.test(part.path)) throw new Error("観測ファイル名を確認してください。");
    const existing=this.loaded.get(part.path);
    if (existing) return existing;
    const data=await this.download(part.path,signal);
    signal?.throwIfAborted();
    if(data.byteLength!==part.bytes) throw new Error("観測ファイルのサイズが一致しません。");
    const digest=new Uint8Array(await crypto.subtle.digest("SHA-256",data));
    const hex=Array.from(digest,value=>value.toString(16).padStart(2,"0")).join("");
    if (hex!==part.sha256) throw new Error("観測ファイルの内容を照合できません。");
    const name=part.path.replace("/","_");
    await db.registerFileBuffer(name,new Uint8Array(data));
    this.loaded.set(part.path,name);
    return name;
  }

  async run(route,params,signal) {
    signal?.throwIfAborted();
    const names=[...new Set([params.station,...(route==="rows" ? [] : (params.compare||"").split(",").filter(Boolean))])];
    if (names.some(name=>!this.manifest.stations.some(station=>station.id===name))) throw new Error("観測局を確認してください。");
    const start=new Date(params.start+"Z"),end=new Date(params.end+"Z");
    if (!(start<end)) throw new Error("期間を確認してください。");
    const ids=params.fields.split(",").filter(Boolean);
    if (!ids.every(id=>this.fields.has(id))) throw new Error("測定要素を確認してください。");
    const {db,con}=await this.instance();
    const firstMonth=start.toISOString().slice(0,7);
    const lastMonth=new Date(end.getTime()-1).toISOString().slice(0,7);
    const tables=new Map();
    for(const name of names){
      const parts=this.manifest.stations.find(station=>station.id===name).parts
        .filter(part=>part.month>=firstMonth && part.month<=lastMonth);
      const files=[];
      for(const part of parts) {
        signal?.throwIfAborted();
        files.push(await this.loadPart(db,part,signal));
      }
      if(files.length) tables.set(name,
        "SELECT *,"+sqlText(name)+" AS station FROM read_parquet(["+files.map(sqlText).join(",")+"])"+
        " WHERE observed_at_jst >= "+sqlText(params.start)+"::TIMESTAMP AND observed_at_jst < "+sqlText(params.end)+"::TIMESTAMP");
    }
    signal?.throwIfAborted();

    if (route==="cursor") {
      const values=[];
      for (const name of names) {
        signal?.throwIfAborted();
        const table=tables.get(name);
        const result=table ? await con.query("SELECT "+ids.map(sqlName).join(",")+" FROM ("+table+") WHERE observed_at_jst="+sqlText(params.start)+"::TIMESTAMP LIMIT 1") : null;
        const row=result?.get(0);
        values.push({station:name,values:row ? ids.map(id=>typeof row[id]==="bigint" ? Number(row[id]) : row[id]) : null});
      }
      return values;
    }

    if (route==="rows") {
      const size=100;
      if(!tables.size || !ids.length) return {count:0,pageSize:size,rows:[]};
      const table=tables.get(names[0]);
      const raw=await con.query("SELECT count(*) AS n FROM ("+table+")");
      const offset=Math.max(0,Math.min(200000,Math.trunc(Number(params.page)||0)))*size;
      const order=params.order==="desc"?"DESC":"ASC";
      const data=await con.query("SELECT strftime(observed_at_jst,'%Y-%m-%d %H:%M:%S') AS timestamp,"+
        ids.map(sqlName).join(",")+" FROM ("+table+") ORDER BY observed_at_jst "+order+" LIMIT "+size+" OFFSET "+offset);
      return {count:Number(raw.get(0).n),pageSize:size,rows:Array.from(data,row=>[
        row.timestamp,...ids.map(id=>typeof row[id]==="bigint" ? Number(row[id]) : row[id])
      ])};
    }

    const result=[];
    if (route==="series") {
      for (const id of ids) {
        signal?.throwIfAborted();
        result.push(await this.series(con,names,tables,id,start.getTime()/1000,end.getTime()/1000));
      }
    } else if (route==="distribution") {
      for(const name of names){
        signal?.throwIfAborted();
        const table=tables.get(name);
        const data=table ? await con.query("SELECT obs_distance_mm AS distance,hk_signal_dec AS signal,"+
          " hk_st3_human_detected AS st3 FROM ("+table+") ORDER BY observed_at_jst") : null;
        result.push(this.distribution(name,data));
      }
    } else throw new Error("選択した表示を確認してください。");
    return result;
  }

  async series(con,names,tables,id,a,b) {
    const lines=names.map(station=>({station,groups:[],count:0}));
    const categories=[];
    if(!tables.size) return {id,lines,categories};
    const source=[...tables.values()].map(sql=>"("+sql+")").join(" UNION ALL ");
    const kind=this.fields.get(id).kind;
    const column=sqlName(kind==="optical_hex" ? "hk_signal_dec" : id);
    let expr="CASE WHEN isfinite("+column+") THEN "+column+" END";
    let mapping="";
    if(kind==="text") {
      expr="CASE WHEN trim("+column+")<>'' AND NOT regexp_full_match(trim("+column+"),'/+') THEN "+column+" END";
      const labels=await con.query("SELECT DISTINCT "+expr+" AS label FROM ("+source+") WHERE label IS NOT NULL ORDER BY label");
      for(const row of labels) categories.push(row.label);
      if(!categories.length) return {id,lines,categories};
      const values="["+categories.map(sqlText).join(",")+"]";
      mapping=", labels AS (SELECT unnest("+values+") AS label, generate_subscripts("+values+",1)-1 AS code)";
    }

    const query=await con.query(
      "WITH samples AS (SELECT station,epoch(observed_at_jst) AS x,"+expr+" AS value FROM ("+source+"))"+mapping+
      ", points AS (SELECT station,x,"+(mapping?"code":"value")+" AS y FROM samples "+
      (mapping?"JOIN labels ON value=label":"")+" WHERE value IS NOT NULL) "+
      "SELECT station,count(*) AS n,min(x) AS tfirst,max(x) AS tlast,"+
      " arg_min(x,x) AS t0,arg_min(y,x) AS v0,arg_max(x,x) AS t1,arg_max(y,x) AS v1,"+
      " arg_min(x,struct_pack(v:=y,t:=x)) AS tmin,min(y) AS vmin,"+
      " arg_max(x,struct_pack(v:=y,t:=x)) AS tmax,max(y) AS vmax"+
      " FROM points GROUP BY station,floor((x-"+a+")/"+Math.max(1,(b-a-0.000001)/1000)+") ORDER BY station,tfirst");
    const lineMap=new Map(lines.map(line=>[line.station,line]));
    for(const row of query){
      const line=lineMap.get(row.station);
      const n=Number(row.n);
      const pts=[[row.t0,row.v0],[row.t1,row.v1],[row.tmin,row.vmin],[row.tmax,row.vmax]]
        .map(point=>point.map(Number)).sort((x,y)=>x[0]-y[0]);
      const retained=pts.filter((point,index)=>index===0||point[0]!==pts[index-1][0]||point[1]!==pts[index-1][1]);
      line.groups.push([row.tlast-row.tfirst===(n-1)*10,retained]);
      line.count+=n;
    }
    return {id,lines,categories};
  }

  distribution(station,data) {
    const normal=Array(256).fill(0),abnormal=Array(256).fill(0),interval=Array(256).fill(0);
    const total=data?.numRows||0;
    let excluded=0,base=null,inAbnormal=false,containsSt3=false;
    const finish=()=>{
      if(!inAbnormal) return;
      for(let i=0;i<256;i++){
        if(containsSt3) excluded+=interval[i];
        else abnormal[i]+=interval[i];
        interval[i]=0;
      }
      inAbnormal=false;
      containsSt3=false;
    };
    if(data){
      const distance=data.getChild("distance"),signal=data.getChild("signal"),status=data.getChild("st3");
      for(let i=0;i<total;i++){
        const d=distance.get(i),s=signal.get(i),st3=status.get(i)===1;
        if(!Number.isFinite(d)||d<=0){
          if(inAbnormal && st3) containsSt3=true;
          continue;
        }
        const valid=Number.isInteger(s)&&s>=0&&s<=255;
        if(base===null || Math.abs(d-base)<=30){
          finish();
          base=d;
          if(valid) normal[s]++;
        }else{
          inAbnormal=true;
          containsSt3||=st3;
          if(valid) interval[s]++;
        }
      }
    }
    finish();
    return {station,normal,abnormal,excluded,total};
  }
}
