// NODE_PATH deve conter playwright. HELP_PYTHON aponta para o Python do projeto.
// HELP_TAILWIND aponta para a cópia local de https://cdn.tailwindcss.com?plugins=forms.
const {chromium} = require('playwright');
const {spawn, execFileSync} = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const readline = require('node:readline');
const {once} = require('node:events');
const root = path.resolve(__dirname, '../..');
const python = process.env.HELP_PYTHON || path.join(root, '.venv/bin/python');
const tailwind = fs.readFileSync(process.env.HELP_TAILWIND);
const temp = fs.mkdtempSync(path.join(os.tmpdir(), 'sisfarm-frames-'));
const frames = [];
const server = spawn(python, [path.join(__dirname, 'ambiente.py')], {
    env: {PATH:process.env.PATH, LANG:'en_US.UTF-8', PYTHONDONTWRITEBYTECODE:'1'},
    stdio:['ignore','pipe','inherit']
});
let browser;
async function run() {
    const lines = readline.createInterface({input:server.stdout});
    const connection = await Promise.race([once(lines,'line').then(([line])=>JSON.parse(line)),
        once(server,'exit').then(()=>{throw Error('O ambiente de captura encerrou.')})]);
    const base = 'http://127.0.0.1:' + connection.port;
    browser = await chromium.launch({headless:true,executablePath:process.env.HELP_CHROME});
    const context = await browser.newContext({viewport:{width:1160,height:860},locale:'pt-BR',reducedMotion:'reduce',serviceWorkers:'block'});
    await context.route('**/*', route => {
        const url = new URL(route.request().url());
        if (url.origin === base) return route.continue();
        if (url.hostname === 'cdn.tailwindcss.com') return route.fulfill({body:tailwind,contentType:'application/javascript'});
        return route.abort();
    });
    const page = await context.newPage();
    page.setDefaultTimeout(7000);
    page.on("pageerror", error => console.warn(error.stack));
    const goto = async p => { const response=await page.goto(base+p); if (!response.ok()) throw Error(p+' '+response.status()); };
    const loc = sel => page.locator(sel).filter({visible:true}).first();
    async function frame(slug, file, target, caption, photo) {
        await target.scrollIntoViewIfNeeded();
        const box=await target.boundingBox();
        const image=path.join(temp,frames.length+'.png');
        await page.screenshot({path:image,animations:'disabled'});
        frames.push({slug,file,image,box,caption,photo});
    }
    const rec='recuperar-acesso', ctx='selecionar-fazenda-e-safra', plot='cadastrar-talhao', harvest='registrar-colheita', lot='conferir-lote';
    await goto('/login/recuperar-senha');
    await loc('input[name=email]').fill('ana@example.test');
    await frame(rec,null,loc('input[name=email]'),'Informe o e-mail usado para entrar','email.webp');
    await context.addCookies([{name:'help_demo',value:connection.cookie,url:base,httpOnly:true}]);
    await goto('/producao');
    const farmCard=page.getByRole('radio',{name:/Fazenda do Ipê/});
    await frame(ctx,'trocar.gif',farmCard,'Escolha a fazenda onde vai trabalhar');
    await farmCard.click();
    const season=page.getByRole('radio',{name:/Café de demonstração/});
    await season.click();
    await frame(ctx,'trocar.gif',season,'Selecione a safra da fazenda','escolha.webp');
    const enter=page.getByRole('button',{name:'Entrar na fazenda'});
    await frame(ctx,'trocar.gif',enter,'Entre na fazenda para usar este contexto');
    await enter.click();
    await loc('[data-context-picker-open]').filter({hasText:'Fazenda do Ipê'}).waitFor();
    await frame(ctx,'trocar.gif',loc('[data-context-picker-open]'),'Confira o contexto no cabeçalho');
    await page.setViewportSize({width:390,height:844});
    await loc('[data-context-picker-open]').click();
    await frame(ctx,null,loc('[data-context-picker-apply]'),'Confirme a seleção em Aplicar','celular.webp');
    await loc('.ctx-btn-secondary[data-context-picker-close]').click();
    await page.setViewportSize({width:1160,height:860});
    await goto('/setores');
    await frame(plot,'cadastro.gif',loc('[data-plots-launch-open]'),'Clique em Novo setor');
    await loc('[data-plots-launch-open]').click();
    await loc('[data-stw-name]').fill('Alto do Ipê');
    await frame(plot,'cadastro.gif',loc('[data-stw-name]'),'Dê um nome ao talhão');
    const area=loc('[data-stw-area]'); await area.focus();await area.pressSequentially('250'); await area.blur();
    await frame(plot,'cadastro.gif',area,'Informe a área em hectares','identificacao.webp');
    await loc('[data-stw-next]').click();
    await loc('[data-stw-panel="1"]').waitFor();
    await loc('[data-stw-next]').click();
    await loc('[data-stw-panel="2"]').waitFor();
    await loc('[data-stw-skip=plant][data-value=later]').click();
    await frame(plot,'cadastro.gif',loc('[data-stw-skip=plant][data-value=later]'),'O plantio pode ser completado depois');
    await loc('[data-stw-next]').click();
    await loc('[data-stw-skip=man][data-value=later]').click();
    await loc('[data-stw-next]').click();
    await frame(plot,'cadastro.gif',loc('[data-stw-submit]'),'Revise os dados e crie o setor');
    await loc('[data-stw-submit]').click();
    await page.getByRole('heading',{name:'Setor criado',level:1,exact:true}).waitFor();
    await frame(plot,'cadastro.gif',page.getByRole('heading',{name:'Setor criado',level:1,exact:true}),'Confira a confirmação do cadastro');
    await goto('/producao');
    await loc('a[href="/producao/colheitas/nova"]').click();
    const firstplot=loc('.hf-plot');
    await firstplot.click();
    await loc('input[name=harvest_date]').fill('2026-09-02');
    await frame(harvest,'colheita.gif',firstplot,'Selecione o talhão da colheita');
    await loc('[data-vw-next]').click();
    const qty=loc('[data-hf-qty]');
    await frame(harvest,'colheita.gif',qty,'Escolha a unidade usada na medição');
    await qty.fill('480');await loc('input[name=yield_factor]').fill('480');
    await frame(harvest,'colheita.gif',qty,'Informe a quantidade colhida','quantidade.webp');
    await loc('[data-vw-next]').click();
    await frame(harvest,'colheita.gif',loc('[data-vw-submit]'),'Confira e confirme a colheita');
    await loc('[data-vw-submit]').click();
    await page.waitForURL('**/producao/lotes/*');
    const balance=page.getByRole('heading',{name:'Saldo do lote',exact:true});
    await frame(harvest,'colheita.gif',balance,'A ficha mostra o saldo do lote');
    await frame(lot,null,balance,'Confira o saldo na ficha do lote','ficha.webp');
    fs.writeFileSync(path.join(temp,'frames.json'),JSON.stringify(frames));
    execFileSync(python,[path.join(__dirname,'exportar.py'),temp],{stdio:'inherit'});
    // Exercita os destinos publicados e a reprodução sob demanda na interface real.
    for (const slug of [ctx,plot,harvest,lot,rec]) {
        await goto('/ajuda/artigos/'+slug);
        const picture=loc('figure img[src]'); await picture.scrollIntoViewIfNeeded();
        await page.waitForFunction(()=>document.querySelector('figure img[src]')?.naturalWidth>0);
        const demo=page.locator('.kb-demo');
        if(await demo.count()){
            await demo.locator('summary').click();
            await page.waitForFunction(()=>document.querySelector('.kb-demo img')?.naturalWidth>0);
            await demo.locator('summary').click();
        }
    }
    await page.setViewportSize({width:390,height:844});
    await goto('/ajuda/busca?q=apanha%20de%20caf%C3%A9');
    await page.locator('.kb-row').first().click();
    if(!page.url().endsWith('/registrar-colheita'))throw Error('Busca inesperada');
    if(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth+1))throw Error('Rolagem horizontal no celular');
    console.log('Cinco tutoriais verificados no navegador, incluindo a busca no celular.');
}
run().catch(e=>{console.error(e);process.exitCode=1}).finally(async()=>{
    if(browser) await browser.close();
    server.kill();fs.rmSync(temp,{recursive:true,force:true});
});
