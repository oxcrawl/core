#!/bin/bash
set -euo pipefail
region=ap-northeast-1
version=2.338.2
sha=baebf204307bac6193480852732f0aba2ae97b6c5597c244f4d5558390147c40
deadline=$((SECONDS + 240))
while [[ ! -f /var/lib/oxcrawl-build-runner/bootstrapped ]]; do
    (( SECONDS < deadline )) || { tail -40 /var/log/cloud-init-output.log >&2; exit 1; }
    sleep 3
done

work=$(mktemp -d)
trap 'unlink -- "$work/runner.tgz"; rmdir -- "$work"' EXIT
curl -fsSL --retry 2 --max-time 120 -o "$work/runner.tgz" \
    "https://github.com/actions/runner/releases/download/v$version/actions-runner-linux-x64-$version.tar.gz"
printf '%s  %s\n' "$sha" "$work/runner.tgz" | sha256sum -c -

for lane in core gateway edge web; do
    case "$lane" in
        core) repo=core ;;
        gateway|edge) repo=crawl4rs-gateway ;;
        web) repo=crawl4rs-web ;;
    esac
    user="gha-$lane"
    runner="/home/$user/actions-runner"
    install -o "$user" -g "$user" -m 0600 "$work/runner.tgz" "$runner/runner.tgz"
    runuser -u "$user" -- tar -xzf "$runner/runner.tgz" -C "$runner"
    unlink -- "$runner/runner.tgz"
    if [[ "$lane" == edge && ! -x "/home/$user/.cargo/bin/rustup" ]]; then
        runuser -u "$user" -- bash -c '
            set -euo pipefail
            cd "$HOME"
            tmp=$(mktemp -d)
            trap '\''rm -rf -- "$tmp"'\'' EXIT
            cd "$tmp"
            url=https://static.rust-lang.org/rustup/dist/x86_64-unknown-linux-gnu/rustup-init
            curl -fsSL --max-time 60 "$url" -o rustup-init
            curl -fsSL --max-time 30 "$url.sha256" -o rustup-init.sha256
            sha256sum -c rustup-init.sha256
            chmod 0755 rustup-init
            ./rustup-init -y --profile minimal --default-toolchain 1.99.1 --no-modify-path
        '
    fi
    cd "$runner"
    if [[ ! -f .runner ]]; then
        token=$(aws ssm get-parameter --region "$region" --name "/oxcrawl/build-runner/bootstrap/$lane" \
            --with-decryption --query 'Parameter.Value' --output text)
        runuser -u "$user" -- ./config.sh --unattended --url "https://github.com/crawl4rs/$repo" \
            --token "$token" --name "oxcrawl-tokyo-$lane-1" --labels "oxcrawl-tokyo-$lane"
        unset token
    fi
    printf 'RUNNER_TOOL_CACHE=/home/%s/tool-cache\n' "$user" >> .env
    if [[ "$lane" == edge ]]; then
        printf '%s\n' "/home/$user/.cargo/bin:/usr/local/bin:/usr/bin:/bin" > .path
    fi
    chown "$user:$user" .env
    if [[ ! -f .service ]]; then
        ./svc.sh install "$user"
    fi
    ./svc.sh start
    if [[ "$lane" != web ]]; then
        uid=$(id -u "$user")
        runuser -u "$user" -- env "XDG_RUNTIME_DIR=/run/user/$uid" podman info --format '{{.Host.Security.Rootless}}'
    fi
done
