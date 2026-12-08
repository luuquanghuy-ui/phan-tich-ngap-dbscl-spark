import fs from 'node:fs/promises';
import path from 'node:path';
import {pathToFileURL,fileURLToPath} from 'node:url';
const project=path.dirname(path.dirname(fileURLToPath(import.meta.url)));
const profile=path.join(project,'runtime','browser_checks_20261105');
let port;
for(let i=0;i<60;i++){
 try{port=Number((await fs.readFile(path.join(profile,'DevToolsActivePort'),'utf8')).split('\n')[0]);break}catch{}
 await new Promise(r=>setTimeout(r,500));
}
if(!port)throw Error('Dedicated browser did not start');
const targets=await (await fetch('http://127.0.0.1:'+port+'/json/list')).json();
const target=targets.find(t=>t.type==='page'&&t.url==='about:blank');
if(!target)throw Error('Expected dedicated blank page');
const ws=new WebSocket(target.webSocketDebuggerUrl);
await new Promise((resolve,reject)=>{ws.onopen=resolve;ws.onerror=reject});
let id=0;const pending=new Map();const errors=[];
ws.onmessage=({data})=>{const m=JSON.parse(data);if(m.id){const p=pending.get(m.id);if(p){pending.delete(m.id);m.error?p.reject(Error(JSON.stringify(m.error))):p.resolve(m.result)}}else if(m.method==='Runtime.exceptionThrown')errors.push(m.params.exceptionDetails)};
const rpc=(method,params={})=>new Promise((resolve,reject)=>{const n=++id;pending.set(n,{resolve,reject});ws.send(JSON.stringify({id:n,method,params}));setTimeout(()=>{if(pending.has(n)){pending.delete(n);reject(Error('Timeout '+method))}},60000).unref()});
const evaluate=async expression=>{const r=await rpc('Runtime.evaluate',{expression,returnByValue:true,awaitPromise:true});if(r.exceptionDetails)throw Error(JSON.stringify(r.exceptionDetails));return r.result.value};
await rpc('Page.enable');await rpc('Runtime.enable');
await rpc('Emulation.setDeviceMetricsOverride',{width:1440,height:1300,deviceScaleFactor:1,mobile:false});
await rpc('Page.navigate',{url:pathToFileURL(path.join(project,'outputs','analysis','viewer.html')).href});
for(let i=0;i<120;i++){
 const ready=await evaluate("document.readyState==='complete' && !!document.getElementById('summary')?.textContent");
 if(ready)break;if(i===119)throw Error('Viewer did not render');await new Promise(r=>setTimeout(r,500));
}
const cases=[];
cases.push({name:'initial',summary:await evaluate("document.getElementById('summary').textContent"),rows:await evaluate("document.querySelectorAll('#top tr').length")});
if(cases[0].rows===0)throw Error('Expected hotspots on default full-dataset view');
await evaluate("document.getElementById('policy').value='strict';document.getElementById('policy').dispatchEvent(new Event('change'))");
cases.push({name:'strict',summary:await evaluate("document.getElementById('summary').textContent")});
if(!cases.at(-1).summary.includes('strict'))throw Error('Policy filter failed');
await evaluate("const y=document.getElementById('year');y.value=y.options[y.options.length-1].value;y.dispatchEvent(new Event('change'))");
cases.push({name:'last_year',summary:await evaluate("document.getElementById('summary').textContent")});
if(!cases.at(-1).summary.includes('2025'))throw Error('Year filter failed');
await evaluate("document.getElementById('days').value=214;document.getElementById('days').dispatchEvent(new Event('change'))");
cases.push({name:'no_eligible_cells',summary:await evaluate("document.getElementById('summary').textContent"),rows:await evaluate("document.querySelectorAll('#top tr').length")});
if(cases.at(-1).rows!==0)throw Error('Minimum-days filter failed');
await evaluate("document.getElementById('policy').value='standard';document.getElementById('year').selectedIndex=0;document.getElementById('days').value=10;document.getElementById('days').dispatchEvent(new Event('change'))");
const shot=await rpc('Page.captureScreenshot',{format:'png',captureBeyondViewport:false});
await fs.writeFile(path.join(project,'outputs','validation','viewer_qa.png'),Buffer.from(shot.data,'base64'));
const result={passed:errors.length===0,cases,javascript_errors:errors};
await fs.writeFile(path.join(project,'outputs','validation','viewer_checks.json'),JSON.stringify(result,null,2));
console.log(JSON.stringify(result));
await rpc('Browser.close').catch(()=>{});ws.close();
if(errors.length)throw Error('Uncaught browser errors');
