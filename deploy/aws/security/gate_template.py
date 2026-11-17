"""Pure, tested nginx admission patch; no filesystem or deployment operations."""


def pause_template(original, fixture_marker=None):
    import re
    text=original.decode()
    if 'core_security_pause' in text:
        raise ValueError('admission pause already present')
    rule='map "$request_method:$uri" $core_security_pause { default 0; ~^POST:/api/(v[12]/)?(pages?|fetch|crawl|scrape|batch|map|search|agent|monitor|preview|parse|mcp)s?(/|$) 1; }\n'
    text,count=re.subn(r'(    server_name (?:oxcrawl\.com|crawl4rs\.ffgan\.com);)',r'\1\n    if ($core_security_pause) { return 503; }',text)
    if count!=4:raise ValueError('unexpected public domain server layout')
    if fixture_marker is not None:
        if not re.fullmatch('[0-9a-f]{32}',fixture_marker):raise ValueError('invalid controlled fixture marker')
        fields={'method':'$request_method','uri':'$scheme://$host$request_uri','cf_client':'$http_cf_connecting_ip',
            'signature':'$http_signature','signature-input':'$http_signature_input','signature-agent':'$http_signature_agent','content-digest':'$http_content_digest',
            'oxcrawl-request-id':'$http_oxcrawl_request_id','oxcrawl-signer':'$http_oxcrawl_signer','oxcrawl-signature-version':'$http_oxcrawl_signature_version','oxcrawl-billing':'$http_oxcrawl_billing'}
        import json
        fmt="log_format core_security_fixture escape=json '"+json.dumps(fields,separators=(',',':'))+"';\n"
        fmt+=f'map $arg_security_fixture $core_security_log {{ default 0; {fixture_marker} 1; }}\n'
        text,count=re.subn(r'(location = /health \{\n\s*)access_log off;',r'\1access_log /var/log/nginx/core-security-fixture.log core_security_fixture if=$core_security_log;',text)
        if count!=2:raise ValueError('unexpected controlled health fixture layout')
        rule=fmt+rule
    return (rule+text).encode()
