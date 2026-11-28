# Terms of Use

By using the OXCRAWL HTTP API, you agree to these terms.

## Permitted use

Use your assigned API key to crawl public pages you are authorized to access and retrieve Markdown, extracted data, and any HTML, screenshots, or PDFs you requested.

## Prohibited use

- Sharing your key with other tenants or using it to read, cancel, or delete tasks or artifacts outside its scope.
- Crawling systems you are unauthorized to access, including cloud instance metadata, private addresses, and loopback addresses. The service rejects these targets.
- Bypassing a site's `robots.txt` or using the service to disrupt, flood, or impersonate a site.
- Using collected content to infringe copyright, privacy, or other rights. You are responsible for the URLs you submit and how you use the content.

## Limits

Each key has limits for concurrent jobs and pages per minute. Individual crawls also have URL count and `max_pages` limits. Requests that exceed these limits are rejected. Browser rendering and LLM extraction are billed separately by usage and require enabled access on the key.

## Data retention

TiKV stores task state and page metadata. Object storage holds Markdown, HTML, screenshots, and PDFs until the bucket lifecycle expires them. Use `DELETE /v1/tenant` to delete the tenant's tasks, usage, and artifacts. The operator deletes the tenant's remaining data when you delete the key or close the account.

## Suspension

The operator may disable a key and delete its associated data in cases of abuse, nonpayment, or requests to use the service for attacks.
