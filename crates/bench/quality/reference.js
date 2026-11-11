(() => {
  const root = document.querySelector(ROOT_SELECTOR);
  const norm = s => (s || '').replace(/\s+/gu, ' ').trim();
  const visible = e => {
    const s = getComputedStyle(e);
    return !!e.getClientRects().length && s.visibility !== 'hidden' && s.display !== 'none';
  };
  const nodes = (r, s) => Array.from(r.querySelectorAll(s)).slice(0, 5000);
  const sample = (a, n) => a.length <= n ? a : Array.from({length:n}, (_,i) => a[Math.floor(i*(a.length-1)/(n-1))]);
  const blockNodes = root ? nodes(root, 'h1,h2,h3,p,pre,blockquote,li,td,.quote .text,.product_pod h3')
    .filter(e => visible(e) && !e.closest('nav,aside,footer,header,[role=navigation]')) : [];
  const blocks = [...new Set(blockNodes.map(e => norm(e.innerText)).filter(s => s.length >= 25 && s.length <= 2500))];
  const links = r => nodes(r, 'a[href]').map(e => ({href:e.href,text:norm(e.innerText),visible:visible(e)}))
    .filter(e => /^(https?:|mailto:|tel:)/i.test(e.href));
  const images = r => nodes(r, 'img').filter(visible).map(e => ({src:e.src,current:e.currentSrc,alt:e.alt,srcset:e.srcset,
    lazy:e.getAttribute('data-src') || e.getAttribute('data-original') || '',loaded:e.complete && e.naturalWidth > 0}));
  return {url:location.href,title:document.title,lang:document.documentElement.lang,base:document.baseURI,viewport:[innerWidth,innerHeight],
    root_found:!!root, root_selector:ROOT_SELECTOR, blocks:sample(blocks,10),
    noise:sample([...new Set(nodes(document,'nav,header,footer,[role=navigation]').filter(visible).map(e=>norm(e.innerText)).filter(s=>s.length>20 && s.length<500))],5),
    links:root?sample(links(root).filter(e=>e.visible),20):[],all_links:links(document),
    images:root?sample(images(root),20):[],all_images:images(document),
    heading:root?nodes(root,'h1').map(e=>norm(e.innerText)):[],
    page_text:norm(document.body.innerText).slice(0,300000)};
})()
