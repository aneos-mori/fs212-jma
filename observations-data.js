import {ObservationFiles} from "./observation-files.js";

const client=window.supabase.createClient(
  window.fs212Config.projectUrl,window.fs212Config.publishableKey,
  {auth:{storageKey:"fs212-jma-auth"}}
);
let reader,manifestRequest;

async function sessionOrLogin() {
  const {data}=await client.auth.getSession();
  if (!data.session) {
    location.replace("./");
    throw new Error("ログインしてください。");
  }
  return data.session;
}
async function download(file,signal) {
  const session=await sessionOrLogin();
  const path=file.split("/").map(encodeURIComponent).join("/");
  const url=window.fs212Config.projectUrl+"/storage/v1/object/authenticated/fs212-observations/"+path;
  const response=await fetch(url,{
    headers:{apikey:window.fs212Config.publishableKey,Authorization:"Bearer "+session.access_token},
    signal,cache:"no-store"
  });
  if(!response.ok) {
    if(response.status===402) throw new Error("無料枠の利用制限に達しました。管理者に連絡してください。");
    throw new Error("観測データが登録されていないか、このアカウントには閲覧権限がありません。");
  }
  return response.arrayBuffer();
}
async function instance() {
  if(reader) return reader;
  if(!manifestRequest) manifestRequest=(async()=>{
    const manifest=JSON.parse(new TextDecoder().decode(await download("manifest.json")));
    if(manifest.dataset!=="fs212-observation-v1"||!manifest.stations?.length||!manifest.fields?.length) {
      throw new Error("観測データの構成を確認してください。");
    }
    reader=new ObservationFiles(manifest,download);
    return reader;
  })().catch(error=>{manifestRequest=null;throw error;});
  return manifestRequest;
}
export async function cloudRequest(route,params,signal) {
  await sessionOrLogin();
  const source=await instance();
  if(route==="meta") return source.metadata();
  return source.request(route,params,signal);
}
client.auth.onAuthStateChange(event=>{
  if(event==="SIGNED_OUT"){
    reader?.close();
    location.replace("./");
  }
});