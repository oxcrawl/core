# Persistent release runners

Run `python3 setup-release-runners.py` as the existing runner user with GitHub
repository runner administration access. It reuses the installed official
runner binaries under `~/actions-runner`, registers two core release runners
and one gateway release runner, and enables user systemd services. Registration
tokens are kept out of logs. Private runner credentials remain in user-owned
runner directories. User lingering must already be enabled for unattended use.

Release jobs request `crawl4rs-release`; PR CI retains the original `crawl4rs`
label and cannot consume these slots. Existing Podman compiler caches are
shared by the same Unix user, with locked cache mounts protecting concurrent
builds. ECS waits run separately on GitHub-hosted runners. Three idle runner
processes are added on the existing build machine; no AWS instance is added.

Inspect with `systemctl --user status crawl4rs-release-core-1.service` (also
core-2 and gateway-1). To retire a runner, stop/disable its user service, remove
its repository registration using the GitHub runner administration API, and
retain or remove its work directory according to local retention policy.
