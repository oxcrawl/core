We're excited to launch oxcrawl today.

The name combines “oxide,” a nod to Rust, with “crawl.” oxcrawl offers a real-time crawling API with managed crawlers and AI-ready data collection. We aim to make high-quality collection easier while respecting publishers' rules.

## 0. In brief

Give oxcrawl a URL and get the page text back as Markdown.

Our goal is to lower the barrier for AI applications to retrieve data directly from the web. We want more of what customers pay for crawling to go to the original site. Our starting target is a 70% publisher share, with the goal of raising it over time to 100%. Transfer fees are separate. Successful crawls are public by default unless the user requests that they be hidden. The board shows which URL was crawled and when.

## 1. AI crawling today

Browsers gave people a common way to access the public web. Search engines made it possible to discover what was there. Their crawlers indexed public pages, and search results sent visitors back to the sites that published them. This relationship helped sites reach new audiences and helped companies such as Google become major gateways to the web. AI crawling changes that relationship.

### 1.1. Most crawling serves training and sends little traffic back

[Cloudflare Radar](https://blog.cloudflare.com/crawlers-click-ai-bots-training/) reported that, based on the purposes operators disclosed, about 80% of AI crawling in the year studied was for training, 18% for search, and 2% for user-triggered retrieval. In another snapshot from mid-2025, [training accounted for about 82%](https://blog.cloudflare.com/ai-crawler-traffic-by-purpose-and-industry/).

The number of crawls per referred visit helps publishers see what different crawlers send back. Cloudflare observed ratios in the low teens for Google search. In June 2025 it reported about 1,700 crawls per referral for OpenAI and 73,000 for Anthropic. In July, Anthropic still recorded about 38,000 crawls per referral. AI products can answer questions using publisher content while the source site receives little exposure or advertising revenue. Cloudflare described this as a breakdown of the exchange that search engines established between crawling and referrals. [Cloudflare's analysis of training controls](https://blog.cloudflare.com/control-content-use-for-ai-training/)

In 2023, Google introduced [Google-Extended](https://blog.google/innovation-and-ai/products/an-update-on-web-publisher-controls/), which lets publishers control uses such as Gemini and Vertex AI training and grounding while retaining Googlebot search indexing. Google later discussed more controls for [AI features in Search](https://blog.google/products-and-platforms/products/search/search-ai-features-controls/) and a [shared signal for AI training preferences](https://developers.google.com/search/blog/2026/10/ai-training-control).

### 1.2. Crawling can overload origin servers

Cloudflare describes concerns over content ownership, unauthorized use, and overloaded infrastructure. Highly concurrent crawlers can sweep entire sites and reach rarely visited pages, reducing cache hit rates and driving up origin bandwidth and compute costs. Public examples include Wikimedia's roughly 50% increase in multimedia bandwidth from bulk image retrieval, instability affecting SourceHut and Fedora mirrors, and high bandwidth bills at documentation sites such as Read the Docs from repeated large downloads. Aggressive crawlers that disregard robots.txt can make community sites slow or unavailable for ordinary visitors. [Cloudflare's crawler overview](https://blog.cloudflare.com/from-googlebot-to-gptbot-whos-crawling-your-site-in-2025/) [Cloudflare's caching analysis](https://blog.cloudflare.com/rethinking-cache-ai-humans/)

### 1.3. Some crawlers ignore rules or conceal their identity

[RFC 9309](https://datatracker.ietf.org/doc/html/rfc9309) defines robots.txt as a way to express crawling preferences. Crawlers have to honor it voluntarily. Cloudflare reported that Perplexity could return details from newly created test sites after the sites disallowed crawling and blocked the declared Perplexity crawler identities. It reported finding undeclared traffic and removed Perplexity from its verified bot list. Google also explains that robots.txt governs crawling and offers Google-Extended as a separate signal for certain content uses. [Cloudflare's published findings](https://blog.cloudflare.com/perplexity-is-using-stealth-undeclared-crawlers-to-evade-website-no-crawl-directives/) [Google's robots.txt guide](https://developers.google.com/search/docs/crawling-indexing/robots/intro)

As crawlers collect more material for training and generated answers, publishers face risks from disguised identities, heavy request volumes, disregard of publisher preferences, and exposure of sensitive or personal information. Search crawlers and training crawlers may use the same protocols, yet the incentives and trust relationships differ. We built oxcrawl to make responsible collection easier.

## 2. How oxcrawl works

### 2.1. Most eligible revenue goes to the source website

Free crawls and crawls using promotional credits generate no publisher share. In paid mode, credits are consumed for pages that successfully deliver usable content. Scrape settles one logical page, and Crawl settles each eligible page separately. Failed or empty pages generate no charge. Retries, redirects, and switching from HTTP to Browser do not generate duplicate charges.

Consumed credits are valued at the actual unit price of their purchase lot. By default, 70% is recorded as payable to the source site. Unused credits stay in the user's balance. Monthly credits expire on schedule, and permanent top-ups remain available. Earnings accrue for each website. Publishers verify ownership through DNS before viewing their balance and requesting settlement. At the time of this draft, the code included signed authorizations, eligible page completion records, a revenue-share ledger, and manual reconciliation. Production deployment and automatic transfers were still pending. A request signature proves authorization and integrity. Payment requires separate evidence.

Network fees can exceed the amount owed for an individual crawl. Batching transfers allows payments to accumulate before an on-chain transaction. That makes a verifiable record important. A separate consumer updates the live board with the full URL and millisecond-precision UTC timestamp for successful crawls. Recent records can be searched without signing in. Signatures and request IDs are available on the signed-in live board. The board contains no customer information, page body, Markdown, or other crawl output. The crawled website can see oxcrawl's identity and signature in the request itself.

### 2.2. We honor robots.txt and limit crawl rates

We enforce crawl rate limits even for large paid crawls. We follow publisher-declared crawl rates when a site asks us to agree on a rate, and we honor robots.txt. We fetch large files conservatively to limit bandwidth use.

### 2.3. We identify ourselves and sign crawl requests

1. Each crawl request carries a unique identifier and a signature that the receiving site can verify.
2. We publish our fixed egress IP addresses so that publishers can recognize requests from oxcrawl.
3. Our crawlers identify themselves as oxcrawl and send the associated signature and identifier.
4. When a site has measures in place to block crawlers, we honor that decision and stop. Crawling is limited to public pages and explicitly authorized private pages.

## 3. What we believe

### 3.1. The live web matters

We built oxcrawl to give AI applications access to real websites. Each crawl sends a traceable request to the source. A cached response can become stale, so we aim to show applications what the site serves at the time of the crawl.

### 3.2. The web should be open and thriving

The two oxcrawl developers are both Gen Z and grew up on the internet. We have seen more services lock users into their ecosystems, use personalized recommendations to maximize time spent, and require apps to access features that could work on the web. We want an open and welcoming internet where people have real choices.

### 3.3. We embrace and advance new technology

We have seen AI create opportunities in the job market. Early problems deserve attention, and so does the progress new technologies make possible. We use AI where it helps us build better software and assess it on its results.

#### 1. io_uring

#### 2. Rust

#### 3. Web3

### 3.4. Responsible crawling should benefit everyone

## 4. FAQ

### 4.1. Would oxcrawl conceal crawls to make more money?

This includes both whether we would crawl in secret and whether we would hide our reporting.

We sign every crawl request. If a request claims to come from oxcrawl and has no valid signature or comes from outside our published egress IPs, the site should reject it. Verify both the signature and source IP when identifying oxcrawl traffic.

Publishers can verify the page billing ID, free or paid credit source, applicable publisher agreement, revenue-share rate, and frozen credit unit price in the signature. Free and promotional credits generate no payable amount. Older identity-only signatures do not establish payment.

Retries, redirects, and browser subrequests carry separate request signatures and use the same logical page billing item. A repeated request ID can be a replay and must never be billed twice. The signature proves authorization. Delivery and page completion require separate evidence.

Reconcile by region, page billing ID, and the destination of the final main request. Compare the completion record and main request authorization against the agreed price. Signed but incomplete requests, intermediate redirect sites, and third-party subresources do not automatically incur a page charge. Use the evidence and agreement to correct an omission. Counting valid signatures and multiplying by the page price will not give a reliable amount.

### 4.2. Why pay for oxcrawl when AI can help you build a crawler?

Responsible crawling needs to account for all three parties involved: the user, the crawler operator, and the publisher. A visitor can read a page directly, but collecting and storing information at scale usually requires automation. If the collection provides no benefit to the publisher, the site may lose the traffic or revenue that makes it sustainable. Publishers may limit automated access, ask users to verify that they are human, or put content behind sign-in to protect their data.

Automation that evades publisher controls can lead sites to impose stronger restrictions, which also makes access harder for ordinary visitors. The conflict comes from a mismatch in incentives among the people collecting, publishing, and using the data. A single technology, site, or developer cannot resolve it alone.

AI companies have already collected much of the web. The referrals publishers receive are often less direct than those from search engines. Demand for high-quality, current data adds pressure, particularly if AI products take over discovery from search. Even familiar developer communities such as Stack Overflow have seen sharp traffic declines.

Does that make oxcrawl opposed to AI? We use it throughout our daily development. We built oxcrawl around the idea that AI can draw from the real web while respecting the people and sites that maintain it.

## References

1. Cloudflare Blog — [The crawl-to-click gap: Cloudflare data on AI bots, training, and referrals](https://blog.cloudflare.com/crawlers-click-ai-bots-training/)
2. Cloudflare Blog — [A deeper look at AI crawlers: breaking down traffic by purpose and industry](https://blog.cloudflare.com/ai-crawler-traffic-by-purpose-and-industry/)
3. Cloudflare Blog — [Control content use for AI training with Cloudflare’s managed robots.txt](https://blog.cloudflare.com/control-content-use-for-ai-training/)
4. Cloudflare Blog — [From Googlebot to GPTBot: Who’s crawling your site in 2025](https://blog.cloudflare.com/from-googlebot-to-gptbot-whos-crawling-your-site-in-2025/)
5. Cloudflare Blog — [Why we're rethinking cache for the AI era](https://blog.cloudflare.com/rethinking-cache-ai-humans/)
6. Cloudflare Blog — [Perplexity is using stealth, undeclared crawlers to evade website no-crawl directives](https://blog.cloudflare.com/perplexity-is-using-stealth-undeclared-crawlers-to-evade-website-no-crawl-directives/)
7. Google Blog — [An update on web publisher controls](https://blog.google/innovation-and-ai/products/an-update-on-web-publisher-controls/) (Google-Extended)
8. Google Blog — [Our approach to website controls for Search AI features](https://blog.google/products-and-platforms/products/search/search-ai-features-controls/)
9. Google Search Central Blog — [Supporting a shared AI training control for websites](https://developers.google.com/search/blog/2026/10/ai-training-control)
10. Google Search Central — [Robots.txt Introduction and Guide](https://developers.google.com/search/docs/crawling-indexing/robots/intro)
11. Google Crawling Infrastructure — [Google's common crawlers (including Google-Extended)](https://developers.google.com/crawling/docs/crawlers-fetchers/google-common-crawlers)
12. IETF — [RFC 9309: Robots Exclusion Protocol](https://datatracker.ietf.org/doc/html/rfc9309)
