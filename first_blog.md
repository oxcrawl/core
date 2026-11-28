很高兴能在今天宣布我们的网站正式上线。

我们是oxcrawl，名字取自rust与爬虫结合的意思，oxide和crawl。我们是一款实时、高质量、合规的爬虫API服务提供商，致力于成为最合规的采集基础设施，提供托管采集器及AI就绪的数据采集API。

### 0. 太长不读

`给oxrcawl一个URL，返回markdown格式的纯文本。`

oxcrawl的定位是成为采集基础设施，降低AI直接获取互联网数据的门槛。不同于传统爬虫，我们的目标是减少从爬虫工具处付费的比例，将大部分收入直接回馈到原网站。oxcrawl初版定位是直接回馈到原网站的收入比例是70%，之后逐步抬高这个比例，最终达到100%，以此促进一个更加繁荣的AI+互联网。（严谨点说，转账产生的手续费用oxcrawl不会支付）

何时何网站被oxcrawl爬取，这个数据会被全部公开。除非用户主动要求隐藏，否则默认公开。



## 1. AI 爬虫的现状

在互联网发展的历史上，浏览器与搜索引擎起到了至关重要的作用。浏览器提供了一种统一的互联网入口，人们可以通过这个入口来很轻松的访问到互联网上公开的资源。服务器提供网站服务，人们通过HTTP请求来向网站发送内容请求，之后网站回复内容，人们可以很轻松的获取到想要的服务。这有个前提是人们得知道互联网上有哪些是可以使用的服务，搜索引擎为此而生。搜索引擎对互联网公开的网站进行爬取并存储，人们只需要在提供了搜索服务的网站进行检索，就可以得知有哪些公开的服务。网站也乐意让搜索引擎来进行爬取，因为这会为网站带来流量，流量意味着网站就可以进一步提高曝光度，能最直接的把提供的服务推向更多人群。搜索引擎当然可以称为互联网的入口，这也因此诞生了许多著名的互联网企业，其中最大的当属Google。搜索引擎与网站是一个双向互利共赢的代表，但是随着AI时代的来临，一切都变得不一样了。

AI爬虫彻底打破了这一默契。让我们来看看 Google 和 Cloudflare 对于 AI 爬虫的介绍。

### 1.1. 数据大多只进模型，几乎不回流给网站

[Cloudflare Radar](https://blog.cloudflare.com/crawlers-click-ai-bots-training/) 按爬虫运营方披露的用途统计：过去一年里约80%的AI爬取用于训练，搜索仅约18%，用户触发的实时抓取约 2%；到 2025 年中，训练占比进一步升至约 82%（见 [按用途拆分 AI 爬虫流量](https://blog.cloudflare.com/ai-crawler-traffic-by-purpose-and-industry/)）。对于公开网站运营的一个核心指标， crawl-to-refer（爬取次数相对回流点击）是对于网站评估不同爬虫对于网站带来流量的重要依据。在 Cloudflare 观测到的站点上，传统搜索如 Google 大约每带来一次访问会爬十几页；而 AI 公司往往差几个数量级，2025 年 6 月 OpenAI 约 1700:1，Anthropic 约 73000:1（见 [managed robots.txt 与训练用途控制](https://blog.cloudflare.com/control-content-use-for-ai-training/)）；同年 7 月 Anthropic 仍高达约 38000 次爬取才对应一次回流。网站内容被AI爬虫大批量抽走，用来在自家聊天与回答产品里直接满足用户，源站却几乎拿不到曝光与广告收入。Cloudflare 把这概括为：搜索时代爬取换流量的共生关系，在 AI 训练爬虫面前已经失效。Google 也承认出版方需要更细的控制，2023 年推出 [Google-Extended](https://blog.google/innovation-and-ai/products/an-update-on-web-publisher-controls/)，让站长在保留 Googlebot 搜索收录的同时，单独限制内容是否用于 Gemini / Vertex AI 等生成式训练与 grounding；后续又在 [Search AI 控制说明](https://blog.google/products-and-platforms/products/search/search-ai-features-controls/) 与 [Search Central 对统一 AI 训练偏好信号的规划](https://developers.google.com/search/blog/2026/10/ai-training-control) 中讨论更多选择权。默认路径下，内容很容易进入模型训练，而回流与同意都不再是自动附带的。

### 1.2. 爬取强度经常压垮源站

Cloudflare 在 [From Googlebot to GPTBot](https://blog.cloudflare.com/from-googlebot-to-gptbot-whos-crawling-your-site-in-2025/) 中指出，AI 爬虫会带来内容权属、未授权使用和基础设施过载等问题；其 [AI 时代缓存博文](https://blog.cloudflare.com/rethinking-cache-ai-humans/) 进一步描述：AI 代理与爬虫常高并发、广覆盖、甚至整站扫库，访问长尾冷门页，导致缓存命中率下降、源站带宽与算力飙升。公开案例包括 Wikimedia 多媒体带宽因批量抓图激增约 50%、SourceHut 与 Fedora 镜像因 LLM 爬虫出现服务不稳、Read the Docs 等文档站因反复下载大文件产生高额带宽费用、部分社区站点因无视 robots.txt 的激进抓取而对真人用户变慢甚至宕机。对站长来说，这是真实的可用性与成本冲击。

### 1.3. 规则与身份被故意绕过

robots.txt（[RFC 9309](https://datatracker.ietf.org/doc/html/rfc9309)）本质上是访问偏好协议，遵守靠自觉，并不能当访问控制。Cloudflare 观察到有 AI 爬虫有时很激进，经常无视 robots.txt；比如其对 [Perplexity 隐匿爬虫的实验](https://blog.cloudflare.com/perplexity-is-using-stealth-undeclared-crawlers-to-evade-website-no-crawl-directives/)：在全新域名上写明全面禁止抓取，并用 WAF 封掉公开声明的 PerplexityBot / Perplexity-User 后，对方仍能答出站内细节。Cloudflare随后发现除了声明身份的爬虫外，还有伪装成 macOS 上 Chrome 的隐匿 User-Agent，配合未公开 IP、轮换 ASN，在每天数百万次请求规模上绕过禁止与封禁。Cloudflare 因此将其移出 Verified Bot，并强调合格爬虫应诚实标识、不淹没站点、不抓敏感数据、不用隐匿手段躲避检测，且绝不绕过安全防护。Google 在 [robots.txt 指南](https://developers.google.com/search/docs/crawling-indexing/robots/intro) 中也反复提醒：规则未必被所有爬虫遵守，也不等于爬到之后怎么用的约束，这也是他们单独提供 [Google-Extended 用途级信号](https://developers.google.com/crawling/docs/crawlers-fetchers/google-common-crawlers#google-extended) 的原因。

当目标从索引网页变成尽量多拿到训练与回答素材时，行为很容易滑向滥用，伪造浏览器身份、忽视站长明确禁止、用高并发把源站拖垮、在攻防对抗中轮换出口以继续抓取。AI bot 可能窃取知识产权、探测 Web 应用弱点，并由此关联到安全事件或数据暴露。对隐私与敏感内容而言，公开网上的接口、文档、用户可见页面一旦被无差别扫库，造成的危害比想象中的还要大。

AI 爬虫与当年的搜索蜘蛛在协议层看起来相似，在经济与信任层却完全不同。一边是近八成流量服务于训练、爬取与回流严重失衡；一边是过载、绕过与隐匿抓取不断出现。网站仍愿意给诚实的搜索爬虫开门，却越来越难默认信任只取不还、还不守规矩的采集方式。这也是我们坚持做合规采集基础设施的原因。

## 2. oxcrawl的特点

下面让我来详细介绍一下oxcrawl不同的地方。

### 2.1. 大部分收入直接转账给源网站

免费爬取和使用赠送额度的爬取不会向网站分成。付费模式按实际成功取得的有效内容页消耗 credit：Scrape 对单个逻辑页面结算，Crawl 对每个有效页面分别结算；失败、空页、重试、跳转及 HTTP 转 Browser 不重复扣费。每个已消耗 credit 按其购买批次的实际单价计算，默认将 70% 记入源网站应付；未消耗的 credit 留在用户余额中，月度额度仍按原期限到期，永久充值不失效。所有网站先累计，站长通过 DNS 验证所有权后查看并申请结算。当前代码实现包含签名授权、有效页完成记录、精确分成账本与人工审批对账；尚未部署上线，也不自动转账。请求签名证明授权与请求完整性，不是到账凭证。

但是我们需要明确指出，gas费用不便宜。如果每次爬取的收入连gas费用都支付不起，等于我们在白白耗费资源。所以如果每次给网站的直接转账收入连gas费用都无法覆盖，从经济学的角度来说，这次交易无法实现。那么问题就变成了，我们还能实现每次爬取都将大部分收入给到网站吗？通过批量交易来实现，有两种方式，一个是累积爬取次数，比如达到500/1000次后就自动发起转账交易，第二个是每次转账先不上到区块链上，等到了一定的转账量后再到链上交易。那么这里最显然的是信用问题。我们的做法是把成功爬取的完整 URL 和精确到毫秒的 UTC 时间公开在一块实时看板上，单独的消费者负责刷新，不占用爬取任务。未登录也可以检索最近全部记录，每一行仍然是完整 URL 和时间；登录之后才能在实时看板上看到该次爬取的签名和请求 ID。看板上没有客户信息，也没有页面正文、Markdown 或其他爬取结果。被爬取的网站仍能从请求本身看到 oxcrawl 的身份和签名。

### 2.2. 严格遵守robots.txt，限制爬取速率

即使是大规模付费爬取，我们依旧会对爬取速率进行严格的限制，以最大程度保护网站的利益。如果网站要求协商爬取速率，我们会严格遵守网站声明的爬取速率进行爬取动作。与此同时，我们会遵守robots.txt，不进行违反网站声明的爬取。对于大文件的爬取，我们谨慎进行爬取，不会长时间占用网站的带宽。

### 2.3. 主动表明身份，不做任何隐藏，每次爬取都会进行签名

1. 我们会对每次爬取任务都进行签名。每次爬取都会有独一无二的标志，网站可以很轻松的对这个签名进行验证。

2. 我们会公开的爬虫固定出口IP。以便网站可以了解某次从oxcrawl发起的。

3. 我们不会对我们的爬虫进行任何伪装。我们的爬虫会主动声明我们来自oxcrawl，且附带上对应的签名、唯一标识

4. 我们不会进行任何的绕过、内置强大的反反爬引擎。这不符合我们的理念。如果网站启用了反爬措施，我们认为我们应当且必须尊重网站的意愿，放弃对这个页面进行爬取操作，而不是借助AI等工具来网站进行非法的、未经过授权的访问。我们的爬取仅限于公开页面以及经过明确授权的非公开页面

## 3. oxcrawl的理念

### 3.1. 相信真实的价值

我们来自现实的真实世界，我们热爱真实的世界，我们相信真实世界是最具有价值的。

基于此，我们所构造出的oxcrawl定位是帮助AI来访问真实的网站，我们每次爬取都是向网站发起真实的爬取请求，每次的请求都是真实可溯源的。不会对某次请求进行缓存以直接返回结果。因为缓存是会失效的，无法代表网站目前最真实的状态。我们希望能让AI看到最真实的世界。

### 3.2. 助力构建更繁荣的互联网

oxcrawl的开发者只有两位，而我们都是z世代，我们是互联网的数字原住民，同时也是互联网的高强度冲浪选手。在见证了越来越封闭的互联网生态，各大厂商都希望将用户牢牢的锁在自家生态当中，用各种所谓的个性化推荐来不断吸引用户眼光，以最大化停留时长。各种网站都要求下载app才能进一步使用提供的服务，我们十分不乐意见到这样的互联网。我们希望看到更加开放包容健康繁荣的互联网。oxcrawl希望能助力构建更好的互联网。构建一个有自主选择权、真实、友好的互联网。

### 3.3. 积极拥抱并推进新技术发展

作为z世代，我们最直接的感受了ai对于就业市场带来的正面冲击。对于新技术，如果只是看到了媒体不断渲染新技术在初步实际应用中造成的一些破坏，而忽视新技术背后所带来的巨大的进步，那么就无异于固步自封，与时代的发展脱钩。oxcrawl绝不是一味认可AI，也绝不会盲目的反对AI。我们会充分利用新技术来构建更好的软件/应用，以此来证明新技术能带来巨大的进步。

#### 1. 拥抱io uring

#### 2. 拥抱rust

#### 3. 拥抱web 3

#### 4. 拥抱

### 3.4. 合规爬取是一件共赢的事情

## 4. FAQ

#### 4.1.  oxcrawl会隐藏某些爬取以提高利润收入吗？

这个问题的意思是oxcrawl是否会偷偷爬取而不公开。这分为两个方面。

1. oxcrawl是否会偷偷爬取？

2. oxcrawl是否会隐藏上报？

   我们前面提到，我们会对每次爬取都进行签名，如果网站收到了没有签名但是又声明是oxcrawl，说明这是一次非法伪装，请网站直接拒绝这次爬取。网站还可以检查我们的出口IP，该次爬取是否从我们的固定出口IP发起，如果不是也请直接拒绝。

   网站最主要的鉴别手段是检查爬虫的签名和来源IP，如果对不上说明不是由我们发起的爬取。我们同样是这次爬取的受害者，还请网站加强自身安全防护。

   网站可以验证签名中的页面计费 ID、免费或付费的额度来源，以及适用的网站协议、分成比例和已冻结的 credit 单价。免费及赠送额度的请求不产生网站应付；旧版仅含身份信息的签名也不是付费凭证。

   一页可能包含重试、跳转和浏览器子请求：它们各有独立请求签名，但关联同一个页面计费项。重复的请求 ID 也可能是重放，不能重复计费。签名证明请求授权，不证明请求已经送达或页面已经完成。

   对账应按区域、页面计费 ID 和最终主请求的网站核对完成记录、主请求授权与协议价格。只签名而未完成的请求、跳转中间站和第三方子资源不自动产生页面费用。存在遗漏时，应以这些证据按协议补记应付，而不能用有效签名总数直接乘以页面价格。

### 4.2. 为什么要选择付费的oxcrawl，而不是自己借助AI来实现一个强大的爬虫引擎？

这个问题同样也是个多重问题。

一次负责任的爬取，需要综合考虑各方的利益。想爬取网站的用户、爬虫、被爬取的网站三方的利益都需要进行综合统筹以达成最大经济效益。让我们来仔细考虑其中的内容，某个用户想访问某个网站，意味着网站拥有着用户需要的数据。用户直接访问是一种手段，但是以人类的操作来直接访问网站，数据是不便于直接存储的。所以需要借助爬虫来批量获取并保存来自网站的数据。如果用户直接使用爬虫将网站的数据全量获取了下来，而网站没有得到任何回馈，这对于网站来说是不可持续的。网站需要用户来持续访问，以来维持一个良性的循环，比如维持一个在合适的流量区间，而不是流量直接断层。因此网站就会对这些不会带来任何收益的爬虫进行合理的限制，而对人类则要求进行人机验证，以证明是真实用户，或者是干脆将内容藏起来要求用户进行登录才可以访问。这等价于网站封闭了自动化获取数据的渠道，以来保护网站的数据。

圈地自营，同时将用户最大限度的留在自己的生态圈当中，这是网站在利益不对称的情况所做出的应对。有了反制爬虫的措施，那么爬虫也会与时俱进，变得更加无孔不入，采用各种方法如伪装成普通浏览器、采购海量的IP来规避IP封禁、入侵家庭网络以便能获取家庭宽带IP，开发出各种强大的绕过人机验证的算法以便能进一步爬取更多的网站数据，更有甚者，当有些人机验证实在无法绕过的时候，这些违法爬虫的开发者会去购买廉价劳动力地区的人们所提供的真人互动操作，让真实人类来执行人机验证，以便能让爬虫对后续的网站进行爬取。随着AI时代的来临，这一切都变得不一样了。AI可以协助写出更加强大的绕过人机验证的算法，而这在以前是无法想象的。如果更进一步，将屏幕直接交由AI操作，AI可以以无与伦比的速度来快速完成人机验证而没有任何疲惫。那么在这种场景下，网站也就只能被迫不断强化反爬算法，给正常用户的访问带来越来越多的困扰，比如各种奇形怪状的人机验证。这个过程源于二者的利益不对称所造成，不是某个技术、某个网站、某个个人所能解决的问题。

AI公司基本上算是把整个互联网爬空了，但是他们对于互联网的回馈却远没有搜索引擎给网站带来的回馈直接有效。最为麻烦的是这个问题只会越来越严峻，随着AI公司对于高质量、实时的数据要求越来越高，只会不断开发出更加强大的爬虫来实现对于一切人机验证的绕过，以提供能满足训练出AGI所需要的数据。这种情况带来的只有日渐萎靡的互联网和AI接替搜索引擎来成为互联网的入口。就连程序员常逛的stackoverflow，流量也断崖下降。

AI统治互联网有什么不好？难道oxcrawl是反AI者？

正如前面所说，我们追求真实的世界。我们是最积极拥抱AI的开发者之一，我日常开发就没有离开过AI的时候，无论是

## 参考链接

1. Cloudflare Blog — [The crawl-to-click gap: Cloudflare data on AI bots, training, and referrals](https://blog.cloudflare.com/crawlers-click-ai-bots-training/)
2. Cloudflare Blog — [A deeper look at AI crawlers: breaking down traffic by purpose and industry](https://blog.cloudflare.com/ai-crawler-traffic-by-purpose-and-industry/)
3. Cloudflare Blog — [Control content use for AI training with Cloudflare’s managed robots.txt](https://blog.cloudflare.com/control-content-use-for-ai-training/)
4. Cloudflare Blog — [From Googlebot to GPTBot: Who’s crawling your site in 2025](https://blog.cloudflare.com/from-googlebot-to-gptbot-whos-crawling-your-site-in-2025/)
5. Cloudflare Blog — [Why we're rethinking cache for the AI era](https://blog.cloudflare.com/rethinking-cache-ai-humans/)
6. Cloudflare Blog — [Perplexity is using stealth, undeclared crawlers to evade website no-crawl directives](https://blog.cloudflare.com/perplexity-is-using-stealth-undeclared-crawlers-to-evade-website-no-crawl-directives/)
7. Google Blog — [An update on web publisher controls](https://blog.google/innovation-and-ai/products/an-update-on-web-publisher-controls/)（Google-Extended）
8. Google Blog — [Our approach to website controls for Search AI features](https://blog.google/products-and-platforms/products/search/search-ai-features-controls/)
9. Google Search Central Blog — [Supporting a shared AI training control for websites](https://developers.google.com/search/blog/2026/10/ai-training-control)
10. Google Search Central — [Robots.txt Introduction and Guide](https://developers.google.com/search/docs/crawling-indexing/robots/intro)
11. Google Crawling Infrastructure — [Google's common crawlers（含 Google-Extended）](https://developers.google.com/crawling/docs/crawlers-fetchers/google-common-crawlers)
12. IETF — [RFC 9309: Robots Exclusion Protocol](https://datatracker.ietf.org/doc/html/rfc9309)
