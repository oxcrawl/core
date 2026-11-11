"""Allow only versioned release JS/CSS through the production edge whitelist."""
import pathlib
import subprocess

ROUTE = '''    location ~ "^/__releases/[a-f0-9]{64}/(?:site[.]js|admin[.]js|site[.]css)$" {
        try_files $uri =404;
        add_header Cache-Control "public, max-age=31536000, immutable";
    }

'''

def update(content):
    if '^/__releases/' in content:
        return content
    anchor = '    location = /site.css'
    if anchor not in content:
        raise ValueError('Expected production static whitelist')
    return content.replace(anchor, ROUTE + anchor)

def main():
    def run(*args, **kw):
        return subprocess.run(args, check=True, capture_output=True, **kw).stdout
    ids = run('docker', 'ps', '--filter', 'label=com.amazonaws.ecs.container-name=web', '--format', '{{.ID}}').decode().split()
    if len(ids) != 1:
        raise ValueError('Expected one web container')
    cid = ids[0]
    template = pathlib.Path('/etc/crawl4rs/nginx/default.conf.template')
    old_template = template.read_text()
    live = '/etc/nginx/conf.d/default.conf'
    old_live = run('docker', 'exec', cid, 'cat', live)
    backup = template.with_suffix('.template.before-static-routes')
    if not backup.exists():
        backup.write_text(old_template)
    try:
        template.write_text(update(old_template))
        run('docker', 'exec', '-i', cid, 'sh', '-c', 'cat > /etc/nginx/conf.d/default.conf', input=update(old_live.decode()).encode())
        run('docker', 'exec', cid, 'nginx', '-t')
        run('docker', 'exec', cid, 'nginx', '-s', 'reload')
    except Exception:
        template.write_text(old_template)
        run('docker', 'exec', '-i', cid, 'sh', '-c', 'cat > /etc/nginx/conf.d/default.conf', input=old_live)
        run('docker', 'exec', cid, 'nginx', '-t')
        run('docker', 'exec', cid, 'nginx', '-s', 'reload')
        raise
    print('Validated and hot-reloaded restricted static release routes')

if __name__ == '__main__':
    main()
