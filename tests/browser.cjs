// Optional UI smoke test: npm install --no-save playwright; npx playwright install chromium
// Run after starting the local cluster: node tests/browser.cjs
const {chromium}=require('playwright');
const os=require('os'),path=require('path');
(async()=>{
 const browser=await chromium.launch({headless:true,executablePath:process.env.CHROMIUM_PATH||undefined,args:['--no-sandbox']});
 const page=await browser.newPage({viewport:{width:1440,height:1000}});
 const errors=[];page.on('pageerror',e=>errors.push(e.message));
 await page.goto('http://127.0.0.1:8001');
 await page.waitForFunction(()=>/^#\d+$/.test(document.querySelector('#leader').textContent));
 const b=await page.locator('#preview').boundingBox();
 await page.mouse.move(b.x+80,b.y+90);await page.mouse.down();
 await page.mouse.move(b.x+220,b.y+180,{steps:10});await page.mouse.up();
 await page.waitForFunction(()=>+document.querySelector('#index').textContent>=1);
 await page.waitForFunction(()=>document.querySelector('#pending').textContent==='All changes confirmed');
 const second=await browser.newPage();await second.goto('http://127.0.0.1:8002');
 await second.waitForFunction(()=>+document.querySelector('#index').textContent>=1);
 page.on('dialog',dialog=>dialog.accept());await page.locator('#clear').click();
 await second.waitForFunction(()=>+document.querySelector('#index').textContent>=2);
 await page.screenshot({path:path.join(os.tmpdir(),'codraw-desktop.png'),fullPage:true});
 await page.setViewportSize({width:390,height:844});
 await page.screenshot({path:path.join(os.tmpdir(),'codraw-mobile.png'),fullPage:true});
 if(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth))throw Error('Mobile horizontal overflow');
 if(errors.length)throw Error(errors.join('\n'));
 console.log('PASS browser: draw, commit, second client convergence, clear, mobile layout; no JS errors');
 await browser.close();
})().catch(e=>{console.error(e);process.exit(1)});
