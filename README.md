# unkernel-docker

Run Docker in Termux (without root or QEMU) inside an isolated Debian VM powered by [unkernel](https://github.com/pithings/unkernel).

`docker-vm.mjs` manages a background VM, persists Docker images and packages on a sparse ext4 disk image in `~/.unkernel-docker`, mounts your `$HOME` directory at the same path inside the VM, exposes the Docker daemon over both a Unix socket and TCP, and automatically forwards container/guest ports to `127.0.0.1` on the host.

This is similar to https://github.com/luisdavim/termux-qemu-docker but using `unkernel` instead of `QEMU`.
The idea is to provide a similar UX to [lima](https://github.com/lima-vm/lima) and [colima](https://github.com/abiosoft/colima) but with support for Android Termux.

## Features

- **No QEMU required**: Boots a Debian VM via WebAssembly (`unkernel`).
- **Persistent storage**: Stores `/var/lib/docker` and installed runtime packages on a sparse ext4 disk image (`~/.unkernel-docker/docker-data.img`, 16 GB by default).
- **Consistent path mapping**: Mounts `$HOME` at the exact same path inside the VM so bind mounts and `docker` commands work seamlessly from your working directory.
- **Automatic port forwarding**: Discovers container `PortBindings` and guest listening TCP ports (`>= 1024`) and forwards them to `127.0.0.1` on Termux.
- **Transparent `-p` support**: Proxies both the Unix socket and TCP API, rewriting `default`/`bridge` `NetworkMode` to `host` on container creation so `-p HOST:CONTAINER` works even from the native Termux `docker` CLI.
- **Interactive shell & wrapper**: Run `exec` for a shell in the VM or `docker` to run commands without needing a local `docker` client.

## Prerequisites

- **Node.js `>= 24`** (required by `unkernel`)
- **`e2fsprogs`** (for `mkfs.ext4` and `e2fsck`)

On Termux:

```sh
pkg install -y nodejs e2fsprogs
```

Install npm dependencies in this repository:

```sh
npm install
```

Install the published package globally to use the `unkernel-docker` command:

```sh
npm install -g unkernel-docker
unkernel-docker start
```

Releases are published to npm by GitHub Actions when a `v*` tag matches the
version in `package.json` (for example, version `1.0.2` with tag `v1.0.2`).

## Quick Start

Start the VM in the background:

```sh
node ./docker-vm.mjs start
```

> **Note:** The first boot is expected to be slower (a few minutes) because it downloads the Debian image (cached in `~/.cache/unkernel`), formats and checks the sparse disk image, persists the guest system directories, and installs `socat` inside the VM. Subsequent boots restore the persisted state and start Docker.

Once healthy, connect your native `docker` CLI using either the Unix socket or TCP:

```sh
export DOCKER_HOST=unix://${HOME}/.unkernel-docker/docker.sock
```

or:

```sh
export DOCKER_HOST=tcp://localhost:2375
```

Then run Docker as usual:

```sh
docker run --rm hello-world
docker run --name some-nginx -it --rm -p 8080:80 nginx
```

Exposed ports (`>= 1024`) are automatically forwarded to `127.0.0.1:<port>` on the host (e.g. `http://127.0.0.1:8080`).

## Commands

| Command                                 | Description                                                                |
| --------------------------------------- | -------------------------------------------------------------------------- |
| `node ./docker-vm.mjs start [options]`  | Start the VM daemon in the background and wait until healthy               |
| `node ./docker-vm.mjs status`           | Show VM status, stage, PID, and forwarded ports as JSON                    |
| `node ./docker-vm.mjs exec`             | Open an interactive root shell inside the VM                               |
| `node ./docker-vm.mjs exec <cmd...>`    | Run a command inside the VM                                                |
| `node ./docker-vm.mjs docker <args...>` | Run `docker` inside the VM (passes TTY, stdin, and `$HOME`-relative `cwd`) |
| `node ./docker-vm.mjs stop`             | Gracefully stop Docker, unmount the data disk, and shut down the VM        |
| `node ./docker-vm.mjs delete [-f]`      | Stop the VM if running and delete all state in `~/.unkernel-docker`        |
| `node ./docker-vm.mjs k3s install`      | Install the pinned k3s server in the guest                                 |
| `node ./docker-vm.mjs k3s start`        | Start the single-node k3s server                                           |
| `node ./docker-vm.mjs k3s stop`         | Stop k3s and its containers                                                |
| `node ./docker-vm.mjs k3s status`       | Show whether the k3s server is running                                     |
| `node ./docker-vm.mjs k3s kubeconfig`   | Print the guest kubeconfig                                                 |

Run k3s commands while the VM is running. `/usr/local/bin` and
`/var/lib/rancher` are stored on the persistent disk; the latter holds k3s's
SQLite/Kine datastore and container data. Installation and cluster data
survive VM reboots; k3s itself does not automatically start after a VM
reboot, so run `k3s start` when needed. The k3s server requires at least 2 VM
CPUs.
`k3s install` records the cgroup v2 mount in `/etc/fstab`, so Debian's Docker
init script skips creating conflicting legacy cgroup v1 mounts on later boots.
Save a kubeconfig for host-side `kubectl` with:

```sh
mkdir -p ~/.kube
node ./docker-vm.mjs k3s kubeconfig > ~/.kube/unkernel-k3s.yaml
KUBECONFIG=~/.kube/unkernel-k3s.yaml kubectl get nodes
```

The VM's port forwarder makes the guest API available at `127.0.0.1:6443`.

`start` accepts `--cpus <count>` to set guest CPUs (default: `4`),
`--memory <MiB>` to set guest memory (default: `4096` MiB), and
`--disk <GB>` to set the persistent disk size (default: `16` GB). For example:

```sh
node ./docker-vm.mjs start --cpus 2 --memory 4096 --disk 32
```

The disk can be grown but not shrunk. Stop an already running VM before restarting it with different resource limits or disk size.

### Examples

Open a shell in the VM:

```sh
node ./docker-vm.mjs exec
```

Run a command in the VM:

```sh
node ./docker-vm.mjs exec uname -a
```

Run `docker` via the built-in wrapper (useful if you don't have the `docker` CLI installed on Termux):

```sh
node ./docker-vm.mjs docker run --name some-nginx -it --rm -p 8080:80 nginx
```

Remove the VM and all persisted Docker data (skip prompt with `-f` / `--force`):

```sh
node ./docker-vm.mjs delete
```

## State & Logs

All VM state lives in `~/.unkernel-docker/`:

- `docker-data.img` — sparse ext4 persistent disk (16 GB by default)
- `docker.sock` — Host-side Docker Unix socket (owner-only permissions)
- `ctl.sock` — Control socket for CLI commands
- `vm.pid` — Background daemon PID
- `vm.log` — Daemon and boot logs (check here if startup fails)

The ext4 disk holds Docker data, `/usr`, `/etc`, apt/dpkg state, `/var/cache/apt`, and k3s data under `/var/lib/rancher`. Docker's runtime socket is recreated on each boot, and the filesystem is checked before mounting.
