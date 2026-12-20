// Node 22+, isolated Chrome profile. Test sessions are passed on stdin only.
import {spawn} from 'node:child_process'
import {existsSync, readFileSync, writeFileSync} from 'node:fs'
import {join} from 'node:path'
import {setTimeout as sleep} from 'node:timers/promises'
import assert from 'node:assert/strict'

const dir = process.env.HMDP_REGRESSION_RUN_DIR
assert.equal(process.env.HMDP_BROWSER_TEST, '1')
assert.equal(process.env.HMDP_REGRESSION_MODE, 'test')
const [owner, other, renewed] = readFileSync(0,'utf8').split('\n')
const profile = join(dir,'chrome')
const base = 'http://127.0.0.1:18080/'
const chrome = spawn('C:/Program Files/Google/Chrome/Application/chrome.exe',
  ['--headless=new','--disable-background-networking','--disable-sync','--no-first-run',
   '--disable-extensions','--no-default-browser-check','--disable-gpu','--no-proxy-server',
   '--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1','--remote-debugging-port=0',
   '--user-data-dir='+profile,'about:blank'], {stdio:'ignore',windowsHide:true})
async function until(test, name, seconds=12) {
  const end = Date.now()+seconds*1000
  while (Date.now()<end) {
    if (await test()) return
    await sleep(150)
  }
  throw Error('Timeout '+name)
}
let socket, call
try {
  const portFile = join(profile,'DevToolsActivePort')
  await until(()=>existsSync(portFile),'start Chrome')
  const port = Number(readFileSync(portFile,'utf8').split('\n')[0])
  const pages = await (await fetch('http://127.0.0.1:'+port+'/json/list')).json()
  socket = new WebSocket(pages.find(p=>p.type==='page').webSocketDebuggerUrl)
  await new Promise(resolve=>socket.onopen=resolve)
  let seq=0, polls=0, post
  const pending = new Map()
  call = (method,params={})=>new Promise((resolve,reject)=>{
    pending.set(++seq,{resolve,reject})
    socket.send(JSON.stringify({method,params,id:seq}))
  })
  socket.onmessage = event=>{
    const {id,method,params,result,error} = JSON.parse(event.data)
    if (id) {
      const task = pending.get(id)
      if (error) task.reject(Error(error.message))
      else task.resolve(result)
      pending.delete(id)
    }
    if (method==='Network.requestWillBeSent' && params.request.url.startsWith(base+'api/voucher-order/')) {
      if (params.request.method==='GET') polls++
    }
    if (method==='Fetch.requestPaused') {
      const requestId=params.requestId
      call('Fetch.getResponseBody',{requestId}).then(r=>{
        const raw = r.base64Encoded ? Buffer.from(r.body,'base64').toString() : r.body
        post=JSON.parse(raw).data
      }).catch(()=>{ post=null }).finally(()=>call('Fetch.continueRequest',{requestId}))
    }
  }
  await call('Network.enable')
  await call('Fetch.enable',{patterns:[{urlPattern:base+'api/voucher-order/seckill/*',requestStage:'Response'}]})
  await call('Emulation.setDeviceMetricsOverride',{width:390,height:844,deviceScaleFactor:1,mobile:true})
  const evaluate = async expression => (await call('Runtime.evaluate',{expression,returnByValue:true})).result.value
  const visible = text => evaluate('document.body.innerText.includes('+JSON.stringify(text)+')')
  const go = async path => {
    await call('Page.navigate',{url:base+path})
    await until(()=>evaluate('location.href==='+JSON.stringify(base+path)+' && document.readyState==="complete"'),path)
  }
  const session = async value=>{
    assert.equal(await evaluate('location.origin'),base.slice(0,-1))
    await evaluate('sessionStorage.clear();sessionStorage.setItem("token",'+JSON.stringify(value)+')')
  }
  const shot = async name=>writeFileSync(join(dir,name+'.png'),Buffer.from((await call('Page.captureScreenshot')).data,'base64'))
  await go('login.html')
  await session(owner)
  await go('shop-detail.html?id=1')
  await until(()=>visible('T06 Browser'),'voucher')
  await evaluate('[...document.querySelectorAll(".voucher-box")].find(el=>el.innerText.includes("T06 Browser")).querySelector(".voucher-btn").click()')
  await until(()=>visible('处理中'),'processing')
  const id = post
  assert.equal(typeof id,'string')
  assert.match(id,/^\d{16,19}$/)
  assert.notEqual(BigInt(id),BigInt(Number(id)))
  assert.ok(await visible(id))
  console.log('POST string and detail matched '+id)
  await until(()=>visible('仍在处理'), 'poll limit', 32)
  await sleep(2300)
  assert.equal(polls,10)
  await shot('pending')
  console.log('processing polls='+polls)
  const original = await evaluate('performance.timeOrigin')
  await call('Page.reload')
  await until(async()=>await evaluate('performance.timeOrigin') !== original && await visible(id),'refresh')
  await session(renewed)
  await go('orders.html')
  await until(()=>visible(id),'owner list')
  assert.ok(await evaluate('document.querySelector("article a").href.endsWith("?id='+id+'")'))
  assert.ok(await visible('处理中'))
  const detail='orders.html?id='+id
  await session(other)
  await go(detail)
  await until(()=>visible('订单不可见'),'other pending')
  assert.ok(!(await visible(id)))
  await session(renewed)
  await go('orders.html')
  await until(()=>visible(id),'restore owner')
  writeFileSync(join(dir,'resume'),id)
  await go(detail)
  await until(()=>visible('待付款'),'consumer resume',28)
  assert.ok(await visible(id))
  await shot('unpaid')
  await go('orders.html')
  await until(()=>visible('待付款'),'unpaid list')
  assert.equal(await evaluate('document.querySelectorAll("article").length'),1)
  assert.ok(await visible(id))
  await session(other)
  await go(detail)
  await until(()=>visible('订单不可见'),'other created')
  assert.ok(!(await visible(id)))
  await shot('denied')
  console.log('refresh, list, re-entry, resume, account isolation passed')
} finally {
  if (call) await call('Browser.close').catch(()=>{})
  socket?.close()
  if (chrome.exitCode===null) await sleep(1000)
  if (chrome.exitCode===null) chrome.kill()
}
