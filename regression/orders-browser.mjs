// Node 22+, isolated Chrome profile. Test sessions are passed on stdin only.
import {spawn,execFileSync} from 'node:child_process'
import {existsSync, readFileSync, writeFileSync} from 'node:fs'
import {join} from 'node:path'
import {setTimeout as sleep} from 'node:timers/promises'
import assert from 'node:assert/strict'

const dir = process.env.HMDP_REGRESSION_RUN_DIR
assert.equal(process.env.HMDP_BROWSER_TEST, '1')
assert.equal(process.env.HMDP_REGRESSION_MODE, 'test')
const [owner, other, renewed, merchant] = readFileSync(0,'utf8').split('\n')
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
  await go(detail)
  await until(()=>visible('剩余支付时间'),'countdown')
  const clock = await evaluate('document.querySelector("article").innerText')
  await until(()=>evaluate('document.querySelector("article").innerText !== '+JSON.stringify(clock)),'clock advances')
  await evaluate('axios.interceptors.response.use(r=>{if(r.data==="PAID")throw "模拟响应丢失";return r});document.querySelector("#pay").click()')
  await until(()=>visible('已支付'),'seckill paid despite lost response')
  assert.ok(await visible('模拟响应丢失'))
  await go(detail)
  await until(()=>visible('已支付'),'paid refreshed')
  await session(other)
  await go(detail)
  await until(()=>visible('订单不可见'),'other created')
  assert.ok(!(await visible(id)))
  await shot('denied')
  console.log('refresh, list, re-entry, resume, account isolation passed')
  await session(merchant)
  await go('info.html')
  await until(()=>evaluate('!!document.querySelector("a[href*=merchant]")'),'merchant link')
  await evaluate('document.querySelector("a[href*=merchant]").click()')
  await until(()=>visible('发布优惠券'),'merchant page')
  const publish = async type=>{
    await evaluate('(()=>{const el=document.querySelector("form select");el.value="'+type+'";el.dispatchEvent(new Event("change"))})()')
    const values=['T08 Chrome '+type,'19.90','30']
    if(type) values.push('5','2020-01-01T00:00','2035-01-01T00:00')
    await evaluate('document.querySelectorAll("form input").forEach((el,i)=>{el.value='+JSON.stringify(values)+'[i];el.dispatchEvent(new Event("input",{bubbles:true}))})')
    await evaluate('document.querySelector(".primary").click()')
    await until(()=>evaluate('document.querySelector("article")?.innerText.includes("T08 Chrome '+type+'")'),'publish '+type)
  }
  await publish(0)
  await publish(1)
  await session(other)
  const buy = async (lost=false)=>{
    await go('shop-detail.html?id=1')
    await until(()=>visible('T08 Chrome 0'),'normal card')
    for(const [title,state] of [['T08 ended','已结束'],['T08 preview','预告'],['T08 sold','售罄']]){
      assert.ok(await evaluate('[...document.querySelectorAll(".voucher-box")].some(x=>x.innerText.includes("'+title+'") && x.querySelector(".disable-btn")?.innerText.includes("'+state+'"))'))
    }
    const clickBuy='[...document.querySelectorAll(".voucher-box")].find(x=>x.innerText.includes("T08 Chrome 0")).querySelector(".voucher-btn").click()'
    if(lost){
      await evaluate('axios.interceptors.response.use(r=>{if(typeof r.data==="string"){sessionStorage.setItem("lostOrder",r.data);throw "模拟响应丢失"}return r});true')
      await evaluate(clickBuy)
      await until(()=>evaluate('!!sessionStorage.getItem("lostOrder")'),'lost response')
      await go('shop-detail.html?id=1&retry=1')
      await until(()=>visible('T08 Chrome 0'),'retry card')
    }
    await evaluate(clickBuy)
    await until(()=>visible('成交价'),'normal detail')
    assert.ok(await visible('19.90'))
    return evaluate('location.search')
  }
  const first=await buy(true)
  assert.equal(first,'?id='+await evaluate('sessionStorage.getItem("lostOrder")'))
  await call('Page.reload')
  await until(()=>visible('成交价'),'normal refresh')
  await evaluate('document.querySelector("#pay").click()')
  await until(()=>visible('已支付'),'regular paid')
  assert.notEqual(await buy(),first)
  await evaluate('window.confirm=()=>true;document.querySelector("#cancel").click()')
  await until(()=>visible('已取消'),'regular cancelled')
  await call('Page.reload')
  await until(()=>visible('已取消'),'cancelled refreshed')
  console.log('T09 countdown, lost response, seckill and regular payment, cancellation passed')
  await session(merchant)
  await go('merchant.html')
  await until(()=>visible('T08 Chrome 0'),'manage')
  await evaluate('window.confirm=()=>true;document.querySelectorAll("article button")[1].click()')
  await until(()=>evaluate('document.querySelectorAll("article")[1]?.innerText.includes("已下架")'),'off shelf')
  console.log('T08 merchant, regular orders, refresh, repeat and close passed')
  await session(other)
  await go('orders.html?usable=1')
  await until(()=>visible('T08 Chrome 0'),'usable coupons')
  await go('orders.html'+first)
  await until(()=>visible('申请模拟退款'),'refund available after off shelf')
  await evaluate('window.confirm=()=>true;axios.interceptors.response.use(r=>{if(r.data?.requestId)throw "模拟响应丢失";return r});document.querySelector("#refund").click()')
  await until(()=>visible('已退款'),'refund after response loss')
  await go('orders.html'+first)
  await until(()=>visible('已退款'),'refund persisted')
  assert.ok(!(await visible('出示核销码')))
  await session(renewed)
  await go(detail)
  await until(()=>visible('出示核销码'),'issue')
  await evaluate('document.querySelector("#issue").click()')
  await until(()=>evaluate('!!document.querySelector("#coupon")'),'code')
  const coupon=await evaluate('document.querySelector("#coupon").innerText')
  assert.equal(coupon.length,22)
  await session(merchant)
  await go('merchant.html')
  await until(()=>visible('确认核销'),'merchant ready')
  const enter='(()=>{const el=document.querySelector("#redeemCode");el.value='+JSON.stringify(coupon)+';el.dispatchEvent(new Event("input"))})()'
  await evaluate(enter)
  await evaluate('axios.interceptors.response.use(r=>{if(r.data==="已核销")throw "模拟响应丢失";return r});document.querySelector("#redeem").click()')
  await until(()=>visible('模拟响应丢失'),'lost redemption')
  await evaluate('document.querySelector("#redeem").click()')
  await until(()=>visible('已核销，请勿重复操作'),'duplicate redemption')
  await session(renewed)
  await go(detail)
  await until(()=>visible('核销时间'),'used detail')
  assert.ok(!(await visible('申请模拟退款')))
  console.log('T10 usable list, refund, code, redemption, lost responses and replay passed')
  // 使用隔离 Redis 取本轮测试码，凭证不写入截图和日志。
  await session('')
  await go('login.html')
  const phone = '13890000189'
  const fill = async (selector, value) => evaluate('(()=>{const el=document.querySelector('+JSON.stringify(selector)+');el.value='+JSON.stringify(value)+';el.dispatchEvent(new Event("input",{bubbles:true}))})()')
  await fill('input[placeholder="请输入手机号"]',phone)
  await evaluate('document.querySelector(".el-button--success").click()')
  await until(()=>evaluate('document.querySelector(".el-button--success").disabled'),'code issued')
  const project = process.env.HMDP_REGRESSION_PROJECT
  assert.match(project,/^hmdp-regression-\d{17}-\d+$/)
  const code = execFileSync('docker',['exec',project+'-redis-1','redis-cli','GET','login:code:'+phone],{encoding:'utf8',windowsHide:true}).trim()
  assert.ok(/^\d{6}$/.test(code))
  await fill('input[placeholder="请输入验证码"]',code)
  await evaluate('document.querySelector("#readed").click();[...document.querySelectorAll("button")].find(x=>x.innerText.trim()==="登录").click()')
  await until(()=>evaluate('location.pathname==="/index.html" && !!sessionStorage.getItem("token")'),'login')
  await go('blog-edit.html')
  await evaluate('axios.put("/shop",{id:1,name:"blocked"}).catch(msg=>window.denied=msg)')
  await until(()=>evaluate('window.denied==="无权管理该门店" && !!sessionStorage.getItem("token")'),'403 retained session')
  const addImage = async () => {
    await evaluate('document.createElement("canvas").toBlob(blob=>{const d=new DataTransfer();d.items.add(new File([blob],"test.png",{type:"image/png"}));const el=document.querySelector("input[type=file]");el.files=d.files;el.dispatchEvent(new Event("change"))})')
    await until(()=>evaluate('document.querySelector(".pic-box img")?.naturalWidth>0'),'image served')
  }
  await addImage()
  await evaluate('document.querySelector(".pic-box i").click()')
  await until(()=>evaluate('!document.querySelector(".pic-box")'),'delete draft')
  await addImage()
  await fill('.blog-title input','T07 Chrome')
  await fill('textarea','T07 browser upload')
  await until(()=>evaluate('!!document.querySelector(".shop-item")'),'shop choice')
  await evaluate('document.querySelector(".shop-item").click()')
  await evaluate('document.querySelector(".header-commit-btn").click()')
  await until(()=>evaluate('location.pathname==="/info.html" && !!document.querySelector(".logout-btn")'),'publish')
  await evaluate('document.querySelector(".logout-btn").click()')
  await until(()=>evaluate('!sessionStorage.getItem("token") && location.pathname==="/"'),'logout')
  await session('invalid')
  await call('Page.navigate',{url:base+'info.html'})
  await until(()=>evaluate('location.pathname==="/login.html" && !sessionStorage.getItem("token")'),'401 cleared session')
  console.log('T07 login, 403, upload, draft deletion, publish, logout and 401 passed')
} finally {
  if (call) await call('Browser.close').catch(()=>{})
  socket?.close()
  if (chrome.exitCode===null) await sleep(1000)
  if (chrome.exitCode===null) chrome.kill()
}
