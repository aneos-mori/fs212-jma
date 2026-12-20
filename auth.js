"use strict";

const get = id => document.getElementById(id);
const params = new URLSearchParams(location.hash.slice(1));
const linkType = params.get("type");
const setupFlag = "fs212-jma-password-setup";
const redirectTo = new URL(".", location.href).href;
const client = window.supabase.createClient(
  window.fs212Config.projectUrl,
  window.fs212Config.publishableKey,
  {auth:{storageKey:"fs212-jma-auth"}}
);
let mustSetPassword = linkType==="invite" || linkType==="recovery" || sessionStorage.getItem(setupFlag)==="1";

function notify(text) {
  get("notice").textContent=text;
}
function show(session) {
  get("login").hidden=Boolean(session);
  get("setup").hidden=!session || !mustSetPassword;
  get("account").hidden=!session || mustSetPassword;
  get("heading").textContent=!session ? "ログイン" : mustSetPassword ? "パスワードの設定" : "ログイン済み";
  get("identity").textContent=session?.user?.email || "";
}
async function run(button,action) {
  button.disabled=true;
  try {
    const error=await action();
    if (error) notify(error);
  } catch {
    notify("接続できませんでした。時間をおいてもう一度お試しください。");
  } finally {
    button.disabled=false;
  }
}

client.auth.onAuthStateChange((event,session)=>{
  if (event==="PASSWORD_RECOVERY") mustSetPassword=true;
  if (session && mustSetPassword) sessionStorage.setItem(setupFlag,"1");
  if (event==="SIGNED_OUT") {
    mustSetPassword=false;
    sessionStorage.removeItem(setupFlag);
  }
  show(session);
});
get("login").onsubmit=event=>{
  event.preventDefault();
  run(event.submitter,async()=>{
    const {error}=await client.auth.signInWithPassword({
      email:get("email").value.trim(),
      password:get("password").value
    });
    if (error) return "メールアドレスとパスワードを確認してください。";
    get("password").value="";
    notify("");
  });
};
get("recover").onclick=event=>{
  if (!get("email").reportValidity()) return;
  run(event.currentTarget,async()=>{
    const {error}=await client.auth.resetPasswordForEmail(get("email").value.trim(),{redirectTo});
    if (error) return "再設定メールを送信できませんでした。管理者にお問い合わせください。";
    notify("登録済みのアドレスには再設定用メールが届きます。");
  });
};
get("setup").onsubmit=event=>{
  event.preventDefault();
  if (get("newPassword").value!==get("confirmPassword").value) {
    notify("確認用のパスワードが一致しません。");
    return;
  }
  run(event.submitter,async()=>{
    const {error}=await client.auth.updateUser({password:get("newPassword").value});
    if (error) return "パスワードを設定できませんでした。もう一度お試しください。";
    const {data}=await client.auth.getSession();
    mustSetPassword=false;
    sessionStorage.removeItem(setupFlag);
    get("setup").reset();
    show(data.session);
    notify("パスワードを設定しました。");
  });
};
get("logout").onclick=event=>{
  run(event.currentTarget,async()=>{
    const {error}=await client.auth.signOut({scope:"local"});
    if (error) return "ログアウトできませんでした。";
    notify("");
  });
};
if (params.has("error")) notify("リンクを開けませんでした。管理者に再送を依頼してください。");