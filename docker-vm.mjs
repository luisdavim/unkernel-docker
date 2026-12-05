#!/usr/bin/env node
import { execFileSync, spawn, spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import readline from "node:readline";
import { Readable, Writable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { createKernel, directBackend, fetchDistro } from "unkernel";
import { nodeFs, openDisk } from "unkernel/node";

const HOST_HOME = path.resolve(process.env.HOME || os.homedir());
const STATE_DIR = path.join(HOST_HOME, ".unkernel-docker");
const PERSISTENT_LAYOUT = Object.freeze({
  host: Object.freeze({
    disk: path.join(STATE_DIR, "docker-data.img"),
    dockerSocket: path.join(STATE_DIR, "docker.sock"),
    controlSocket: path.join(STATE_DIR, "ctl.sock"),
    pid: path.join(STATE_DIR, "vm.pid"),
    log: path.join(STATE_DIR, "vm.log"),
    lifecycleLock: path.join(STATE_DIR, "lifecycle.lock"),
    lifecycleRecoveryLock: path.join(STATE_DIR, "lifecycle.lock.recovery"),
  }),
  guest: Object.freeze({
    mountPoint: "/mnt/docker-data",
    paths: Object.freeze([
      { guest: "/usr", disk: "state/usr", marker: "usr" },
      { guest: "/etc", disk: "state/etc", marker: "etc" },
      {
        guest: "/var/lib/dpkg",
        disk: "state/var-lib-dpkg",
        marker: "var-lib-dpkg",
      },
      {
        guest: "/var/lib/apt",
        disk: "state/var-lib-apt",
        marker: "var-lib-apt",
      },
      {
        guest: "/var/cache/apt",
        disk: "state/var-cache-apt",
        marker: "var-cache-apt",
      },
      {
        guest: "/var/lib/docker",
        disk: "state/var-lib-docker",
        marker: "var-lib-docker",
      },
      {
        guest: "/var/lib/rancher",
        disk: "state/var-lib-rancher",
        marker: "var-lib-rancher",
      },
    ]),
  }),
});
const DISK_PATH = PERSISTENT_LAYOUT.host.disk;
const UNIX_SOCK_PATH = PERSISTENT_LAYOUT.host.dockerSocket;
const CTL_SOCK_PATH = PERSISTENT_LAYOUT.host.controlSocket;
const PID_PATH = PERSISTENT_LAYOUT.host.pid;
const LOG_PATH = PERSISTENT_LAYOUT.host.log;
const DISK_SIZE_GB = 16;
const DOCKER_TCP_PORT = 2375;
const DEFAULT_CPUS = 4;
const DEFAULT_MEMORY_MIB = 4096;
const START_TIMEOUT_MS = 5 * 60 * 1000;
const SHUTDOWN_TIMEOUT_MS = 30 * 1000;
const GUEST_DOCKER_BIN = "/usr/local/bin/docker";
const K3S_VERSION = "v1.37.2+k3s1";
const K3S_SHA256 =
  "a779ccf1e5e2e33a62f5a29c2f1c0bbf99431e100579d4c10f0aa0742a6aa84b";
const K3S_DOWNLOAD_URL =
  "https://github.com/k3s-io/k3s/releases/download/" +
  encodeURIComponent(K3S_VERSION) +
  "/k3s-arm64";
const K3S_PROCESS_CHECK =
  'ps -eo stat=,comm=,args= | awk \'$1 !~ /^Z/ && ($2 == "k3s-server" || ($2 == "k3s" && $4 == "server")) { found=1 } END { exit !found }\'';
const K3S_API_CHECK =
  "/usr/local/bin/k3s kubectl get namespaces --request-timeout=5s >/dev/null 2>&1";
const K3S_SHIM_PIDS =
  'ps -eo stat=,pid=,comm=,args= | awk \'$1 !~ /^Z/ && $3 == "containerd-shim" && index($0, "/var/lib/rancher/k3s/data/") && index($0, "/run/k3s/containerd/containerd.sock") { print $2 }\'';
const K3S_CONTAINERD_PIDS =
  'ps -eo stat=,pid=,comm=,args= | awk \'$1 !~ /^Z/ && $3 == "containerd" && index($0, "/var/lib/rancher/k3s/data/") { print $2 }\'';
const K3S_STOP_FUNCTION = [
  "stop_k3s() {",
  "  wait_seconds=${1:-30}",
  `  if ! ${K3S_PROCESS_CHECK} && [ -z "$(${K3S_SHIM_PIDS})" ] && [ -z "$(${K3S_CONTAINERD_PIDS})" ]; then`,
  '    echo "k3s is already stopped."',
  "    return 0",
  "  fi",
  `  if ${K3S_PROCESS_CHECK}; then`,
  "    pkill -TERM -x k3s-server || true",
  "    pkill -TERM -f '^/usr/local/bin/k3s server' || true",
  "  fi",
  "  attempt=0",
  `  while ${K3S_PROCESS_CHECK} && [ "$attempt" -lt "$wait_seconds" ]; do sleep 1; attempt=$((attempt + 1)); done`,
  `  if ${K3S_PROCESS_CHECK}; then pkill -KILL -x k3s-server || true; pkill -KILL -f '^/usr/local/bin/k3s server' || true; fi`,
  `  if ${K3S_PROCESS_CHECK}; then echo "k3s did not stop." >&2; return 1; fi`,
  `  for p in $(${K3S_SHIM_PIDS}); do pkill -KILL -P "$p" || true; kill -KILL "$p" || true; done`,
  `  for p in $(${K3S_CONTAINERD_PIDS}); do kill -TERM "$p" || true; done`,
  "  attempt=0",
  `  while [ -n "$(${K3S_CONTAINERD_PIDS})" ] && [ "$attempt" -lt 5 ]; do sleep 1; attempt=$((attempt + 1)); done`,
  `  for p in $(${K3S_CONTAINERD_PIDS}); do kill -KILL "$p" || true; done`,
  `  if [ -n "$(${K3S_SHIM_PIDS})" ] || [ -n "$(${K3S_CONTAINERD_PIDS})" ]; then echo "k3s containers did not stop." >&2; return 1; fi`,
  "  echo 'k3s stopped.'",
  "}",
].join("\n");
const K3S_CGROUP_SETUP = [
  "touch /etc/fstab",
  'if ! awk \'$1 !~ /^#/ && ($3 == "cgroup" || $3 == "cgroup2") { found=1 } END { exit !found }\' /etc/fstab; then',
  "  printf '\\ncgroup2 /sys/fs/cgroup cgroup2 noauto,nosuid,nodev,noexec 0 0\\n' >> /etc/fstab",
  "fi",
  "for controller in cpu pids; do",
  '  path="/sys/fs/cgroup/$controller"',
  '  if mountpoint -q "$path" && grep -F " $path " /proc/self/mountinfo | grep -q " - cgroup "; then',
  '    if ! umount "$path"; then echo "Could not release legacy cgroup v1 mount: $path" >&2; fi',
  "  fi",
  "done",
].join("\n");

const FRAME = { DATA: 0, STDERR: 1, RESIZE: 2, EOF: 3, EXIT: 4 };

const guestStateSeed = PERSISTENT_LAYOUT.guest.paths
  .map(
    ({ guest, disk, marker }) =>
      `mkdir -p "$DATA/${disk}" "${guest}"\n` +
      `if [ ! -e "$DATA/.initialized/${marker}" ]; then\n` +
      `  echo "Persisting ${guest}..."\n` +
      `  cp -a "${guest}/." "$DATA/${disk}/"\n` +
      `  touch "$DATA/.initialized/${marker}"\n` +
      "fi",
  )
  .join("\n");
const guestStateMounts = PERSISTENT_LAYOUT.guest.paths
  .map(
    ({ guest, disk }) =>
      `mountpoint -q "${guest}" || mount --bind "$DATA/${disk}" "${guest}"`,
  )
  .join("\n");

const GUEST_BOOTSTRAP_SCRIPT = [
  "export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
  "set -e",
  "DATA_DEV=$(blkid -L unkernel-data 2>/dev/null || echo /dev/wdb)",
  `DATA="${PERSISTENT_LAYOUT.guest.mountPoint}"`,
  'mkdir -p "$DATA"',
  'mountpoint -q "$DATA" || mount "$DATA_DEV" "$DATA"',
  'mkdir -p "$DATA/.initialized"',
  guestStateSeed,
  guestStateMounts,
  'if [ ! -e "$DATA/.provisioned" ]; then',
  "  echo 'First boot: installing socat...'",
  "  apt-get update",
  "  DEBIAN_FRONTEND=noninteractive apt-get install -y socat",
  `  test -x "${GUEST_DOCKER_BIN}"`,
  '  touch "$DATA/.provisioned"',
  "fi",
  "echo 'Starting Docker...'",
  `"${GUEST_DOCKER_BIN}" info`,
  "test -S /var/run/docker.sock",
].join("\n");

const GUEST_PORTS_CMD =
  'for h in $(awk \'FNR>1 && $4=="0A" {split($2,a,":"); print a[2]}\' /proc/net/tcp /proc/net/tcp6 2>/dev/null); do printf "%d\\n" "0x$h" 2>/dev/null; done';

// ============================================================================
// SHARED HELPERS
// ============================================================================
function writeFrame(sock, type, payload = Buffer.alloc(0)) {
  if (sock.destroyed) return;
  const hdr = Buffer.allocUnsafe(5);
  hdr[0] = type;
  hdr.writeUInt32BE(payload.length, 1);
  sock.write(payload.length ? Buffer.concat([hdr, payload]) : hdr);
}

function writeExitFrame(sock, code) {
  const buf = Buffer.allocUnsafe(4);
  buf.writeInt32BE(code, 0);
  writeFrame(sock, FRAME.EXIT, buf);
}

function attachFrameParser(sock, initialBuf, onFrame) {
  let buf = Buffer.alloc(0);
  const feed = (chunk) => {
    if (!chunk?.length) return;
    buf = buf.length ? Buffer.concat([buf, chunk]) : chunk;
    while (buf.length >= 5) {
      const len = buf.readUInt32BE(1);
      if (buf.length < 5 + len) break;
      const type = buf[0];
      const payload = buf.subarray(5, 5 + len);
      buf = buf.subarray(5 + len);
      onFrame(type, payload);
    }
  };
  if (initialBuf?.length) feed(initialBuf);
  sock.on("data", feed);
}

function getExitCode(end) {
  if (end?.type === "exit") return end.code;
  if (end?.type === "signal") return 128 + end.signal;
  return 1;
}

function readPid() {
  try {
    const pid = Number(fs.readFileSync(PID_PATH, "utf8").trim());
    return Number.isInteger(pid) && pid > 0 ? pid : null;
  } catch {
    return null;
  }
}

function isPidAlive(pid) {
  if (!pid) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return err?.code === "EPERM";
  }
}

function isDaemonProcess(pid) {
  if (!isPidAlive(pid)) return false;
  try {
    const args = fs
      .readFileSync("/proc/" + pid + "/cmdline", "utf8")
      .split("\0");
    const scriptName = path.basename(process.argv[1] || "docker-vm.mjs");
    return (
      args.includes("_daemon") &&
      args.some((arg) => path.basename(arg) === scriptName)
    );
  } catch {
    return false;
  }
}

function processIdentity(pid) {
  try {
    const stat = fs.readFileSync("/proc/" + pid + "/stat", "utf8");
    const fields = stat
      .slice(stat.lastIndexOf(")") + 2)
      .trim()
      .split(/\s+/);
    if (!fields[0] || !fields[19] || fields[0] === "Z" || fields[0] === "X") {
      return null;
    }
    const args = fs
      .readFileSync("/proc/" + pid + "/cmdline", "utf8")
      .split("\0");
    const scriptIndex = args.findIndex(
      (arg) => path.basename(arg) === "docker-vm.mjs",
    );
    return {
      startTime: fields[19],
      script: args[scriptIndex],
      command: args[scriptIndex + 1],
    };
  } catch (err) {
    if (err?.code === "ENOENT" || err?.code === "ESRCH") return null;
    return undefined;
  }
}

function lifecycleOwnerState(owner) {
  if (
    !owner ||
    !Number.isInteger(owner.pid) ||
    typeof owner.token !== "string" ||
    typeof owner.startTime !== "string" ||
    typeof owner.script !== "string" ||
    typeof owner.command !== "string"
  ) {
    return "unknown";
  }
  const identity = processIdentity(owner.pid);
  if (identity === undefined) return "unknown";
  if (!identity) return "stale";
  return identity.startTime === owner.startTime &&
    identity.script === owner.script &&
    identity.command === owner.command
    ? "live"
    : "stale";
}

function readLifecycleOwner(lockPath) {
  try {
    return JSON.parse(fs.readFileSync(lockPath, "utf8"));
  } catch {
    return null;
  }
}

function createLifecycleOwner() {
  const identity = processIdentity(process.pid);
  if (!identity?.script || !identity.command) {
    throw new Error("Could not verify this process for lifecycle locking.");
  }
  return {
    pid: process.pid,
    token: randomUUID(),
    startTime: identity.startTime,
    script: identity.script,
    command: identity.command,
  };
}

function recoverStaleLifecycleLock(observedOwner) {
  const recoveryPath = PERSISTENT_LAYOUT.host.lifecycleRecoveryLock;
  let recoveryFd;
  const recoveryOwner = createLifecycleOwner();
  try {
    recoveryFd = fs.openSync(recoveryPath, "wx", 0o600);
    fs.writeFileSync(recoveryFd, JSON.stringify(recoveryOwner));
  } catch (err) {
    if (recoveryFd !== undefined) {
      fs.closeSync(recoveryFd);
      fs.rmSync(recoveryPath, { force: true });
    }
    if (err?.code !== "EEXIST") throw err;
    const owner = readLifecycleOwner(recoveryPath);
    const state = lifecycleOwnerState(owner);
    if (state === "stale") {
      throw new Error(
        "A stale lifecycle recovery lock exists at " +
          recoveryPath +
          "; remove it before retrying.",
      );
    }
    throw new Error("Lifecycle lock recovery is already in progress.");
  }

  try {
    const currentOwner = readLifecycleOwner(
      PERSISTENT_LAYOUT.host.lifecycleLock,
    );
    if (currentOwner?.token !== observedOwner.token) return;
    const state = lifecycleOwnerState(currentOwner);
    if (state === "stale") {
      fs.rmSync(PERSISTENT_LAYOUT.host.lifecycleLock);
      return;
    }
    if (state === "unknown") {
      throw new Error(
        "The lifecycle lock owner cannot be verified; remove the lock manually if stale.",
      );
    }
  } finally {
    fs.closeSync(recoveryFd);
    const currentRecoveryOwner = readLifecycleOwner(recoveryPath);
    if (currentRecoveryOwner?.token === recoveryOwner.token) {
      fs.rmSync(recoveryPath, { force: true });
    }
  }
}

async function withLifecycleLock(action) {
  fs.mkdirSync(STATE_DIR, { recursive: true });
  const lockPath = PERSISTENT_LAYOUT.host.lifecycleLock;
  const recoveryPath = PERSISTENT_LAYOUT.host.lifecycleRecoveryLock;
  const owner = createLifecycleOwner();
  let fd;

  if (fs.existsSync(recoveryPath)) {
    const recoveryOwner = readLifecycleOwner(recoveryPath);
    if (lifecycleOwnerState(recoveryOwner) === "stale") {
      throw new Error(
        "A stale lifecycle recovery lock exists at " +
          recoveryPath +
          "; remove it before retrying.",
      );
    }
    throw new Error("Lifecycle lock recovery is already in progress.");
  }

  try {
    fd = fs.openSync(lockPath, "wx", 0o600);
    fs.writeFileSync(fd, JSON.stringify(owner));
  } catch (err) {
    if (fd !== undefined) {
      fs.closeSync(fd);
      fs.rmSync(lockPath, { force: true });
    }
    if (err?.code !== "EEXIST") throw err;
    const currentOwner = readLifecycleOwner(lockPath);
    const state = lifecycleOwnerState(currentOwner);
    if (state === "live") {
      throw new Error(
        "Another start, stop, or delete operation is in progress (PID " +
          currentOwner.pid +
          ").",
      );
    }
    if (state === "unknown") {
      throw new Error(
        "The lifecycle lock owner cannot be verified; remove the lock manually if stale.",
      );
    }
    recoverStaleLifecycleLock(currentOwner);
    return withLifecycleLock(action);
  }

  if (fs.existsSync(recoveryPath)) {
    fs.closeSync(fd);
    const currentOwner = readLifecycleOwner(lockPath);
    if (currentOwner?.token === owner.token) fs.rmSync(lockPath);
    throw new Error("Lifecycle lock recovery is in progress; retry shortly.");
  }

  try {
    await action();
  } finally {
    fs.closeSync(fd);
    const currentOwner = readLifecycleOwner(lockPath);
    if (currentOwner?.token === owner.token) fs.rmSync(lockPath);
  }
}

function cleanupStateFiles() {
  for (const p of [UNIX_SOCK_PATH, CTL_SOCK_PATH, PID_PATH]) {
    fs.rmSync(p, { force: true });
  }
}

function appendLog(line) {
  if (!fs.existsSync(STATE_DIR)) return;
  try {
    fs.appendFileSync(LOG_PATH, new Date().toISOString() + " " + line + "\n");
  } catch {}
}

function logDaemon(msg) {
  console.log(new Date().toISOString() + " [daemon] " + msg);
}

function toGuestCwd(hostCwd) {
  if (!hostCwd) return undefined;
  return hostCwd === HOST_HOME || hostCwd.startsWith(HOST_HOME + path.sep)
    ? hostCwd
    : undefined;
}

// ============================================================================
// NETWORKING & DOCKER API PROXY
// ============================================================================
function listenOnTarget(target, label, onConnection) {
  if (typeof target === "string") fs.rmSync(target, { force: true });
  // Keep the response side writable when a client half-closes its request.
  const server = net.createServer({ allowHalfOpen: true }, onConnection);
  server.on("error", (err) => {
    console.error("[!] " + label + " error on " + target + ": " + err.message);
  });
  if (typeof target === "number") server.listen(target, "127.0.0.1");
  else server.listen(target);
  return server;
}

function waitForListening(server) {
  if (server.listening) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const onListening = () => {
      server.off("error", onError);
      resolve();
    };
    const onError = (err) => {
      server.off("listening", onListening);
      reject(err);
    };
    server.once("listening", onListening);
    server.once("error", onError);
  });
}

function createForwarder(vm, target, guestPort) {
  return listenOnTarget(target, "Forwarder", async (clientSocket) => {
    const onEarlyErr = () => clientSocket.destroy();
    clientSocket.on("error", onEarlyErr);
    try {
      const guestSock = await vm.connect(guestPort);
      clientSocket.off("error", onEarlyErr);
      if (clientSocket.destroyed) {
        guestSock.close?.().catch(() => {});
        return;
      }
      const guestReadable = Readable.fromWeb(guestSock.readable);
      const guestWritable = Writable.fromWeb(guestSock.writable);
      clientSocket.on("error", () => guestWritable.destroy());
      guestReadable.on("error", () => clientSocket.destroy());
      guestWritable.on("error", () => clientSocket.destroy());
      clientSocket.on("close", () => {
        guestReadable.destroy();
        guestWritable.destroy();
      });
      guestReadable.pipe(clientSocket);
      clientSocket.pipe(guestWritable);
    } catch {
      clientSocket.destroy();
    }
  });
}

function parseChunkedBody(buf, start) {
  let pos = start;
  const parts = [];
  while (pos < buf.length) {
    const lineEnd = buf.indexOf("\r\n", pos);
    if (lineEnd === -1) return null;
    const hex = buf
      .subarray(pos, lineEnd)
      .toString("ascii")
      .split(";")[0]
      .trim();
    if (!/^[0-9a-fA-F]+$/.test(hex)) return null;
    const sz = parseInt(hex, 16);
    if (sz === 0) {
      if (buf.subarray(lineEnd + 2, lineEnd + 4).toString("ascii") === "\r\n") {
        return { body: Buffer.concat(parts), extra: buf.subarray(lineEnd + 4) };
      }
      const end = buf.indexOf("\r\n\r\n", lineEnd + 2);
      return end === -1
        ? null
        : { body: Buffer.concat(parts), extra: buf.subarray(end + 4) };
    }
    const chunkStart = lineEnd + 2;
    if (buf.length < chunkStart + sz + 2) return null;
    parts.push(buf.subarray(chunkStart, chunkStart + sz));
    pos = chunkStart + sz + 2;
  }
  return null;
}

function rewriteDockerRequest(reqBuf) {
  const hdrEnd = reqBuf.indexOf("\r\n\r\n");
  if (hdrEnd === -1) return null;

  const headStr = reqBuf.subarray(0, hdrEnd).toString("latin1");
  const isUpgrade = /Upgrade:/i.test(headStr);

  if (!/^POST\s+\S*\/containers\/create(?:\?|\s)/i.test(headStr)) {
    const head = isUpgrade
      ? headStr
      : headStr.replace(/\r\nConnection:[^\r\n]*/gi, "") +
        "\r\nConnection: close";
    return Buffer.concat([
      Buffer.from(head, "latin1"),
      reqBuf.subarray(hdrEnd),
    ]);
  }

  const bodyStart = hdrEnd + 4;
  let bodyBuf;
  let extra;
  if (/Transfer-Encoding:\s*chunked/i.test(headStr)) {
    const parsed = parseChunkedBody(reqBuf, bodyStart);
    if (!parsed) return null;
    ({ body: bodyBuf, extra } = parsed);
  } else {
    const match = headStr.match(/Content-Length:\s*(\d+)/i);
    const len = match ? Number(match[1]) : 0;
    if (reqBuf.length < bodyStart + len) return null;
    bodyBuf = reqBuf.subarray(bodyStart, bodyStart + len);
    extra = reqBuf.subarray(bodyStart + len);
  }

  let outBody = bodyBuf;
  try {
    const json = JSON.parse(bodyBuf.toString("utf8"));
    json.HostConfig = json.HostConfig || {};
    const mode = json.HostConfig.NetworkMode;
    if (!mode || mode === "default" || mode === "bridge") {
      json.HostConfig.NetworkMode = "host";
    }
    outBody = Buffer.from(JSON.stringify(json), "utf8");
  } catch {}

  const newHead =
    headStr
      .replace(/\r\nTransfer-Encoding:\s*chunked/gi, "")
      .replace(/\r\nContent-Length:\s*\d+/gi, "")
      .replace(/\r\nConnection:[^\r\n]*/gi, "") +
    "\r\nContent-Length: " +
    outBody.length +
    (isUpgrade ? "" : "\r\nConnection: close");

  return Buffer.concat([
    Buffer.from(newHead + "\r\n\r\n", "latin1"),
    outBody,
    extra,
  ]);
}

function createDockerProxy(vm, target) {
  return listenOnTarget(target, "Docker proxy", async (clientSocket) => {
    clientSocket.pause();
    const onEarlyErr = () => clientSocket.destroy();
    clientSocket.on("error", onEarlyErr);
    try {
      const guestSock = await vm.connect(DOCKER_TCP_PORT);
      clientSocket.off("error", onEarlyErr);
      if (clientSocket.destroyed) {
        guestSock.close?.().catch(() => {});
        return;
      }
      const guestReadable = Readable.fromWeb(guestSock.readable);
      const guestWritable = Writable.fromWeb(guestSock.writable);
      let reqBuf = Buffer.alloc(0);

      const onData = (chunk) => {
        reqBuf = reqBuf.length ? Buffer.concat([reqBuf, chunk]) : chunk;
        const payload = rewriteDockerRequest(reqBuf);
        if (!payload) return;
        reqBuf = Buffer.alloc(0);
        clientSocket.off("data", onData);
        clientSocket.pause();
        if (payload.length) guestWritable.write(payload);
        clientSocket.pipe(guestWritable);
      };

      clientSocket.on("data", onData);
      clientSocket.on("error", () => guestWritable.destroy());
      guestReadable.on("error", () => clientSocket.destroy());
      guestWritable.on("error", () => clientSocket.destroy());
      clientSocket.on("close", () => {
        guestReadable.destroy();
        guestWritable.destroy();
      });
      guestReadable.pipe(clientSocket);
      clientSocket.resume();
    } catch {
      clientSocket.destroy();
    }
  });
}

// ============================================================================
// GUEST PROVISIONING, EXEC & PORT SYNC
// ============================================================================
function ensureDiskImage(setStage, diskSizeGB) {
  if (fs.existsSync(DISK_PATH)) {
    if (diskSizeGB === 0) return;
    const currentBytes = fs.statSync(DISK_PATH).size;
    const targetBytes = diskSizeGB * 1024 * 1024 * 1024;
    if (targetBytes < currentBytes) {
      throw new Error(
        "Cannot shrink the persistent disk from " +
          Math.round(currentBytes / 1024 / 1024 / 1024) +
          "GB to " +
          diskSizeGB +
          "GB.",
      );
    }
    if (targetBytes === currentBytes) return;

    setStage("Growing persistent disk to " + diskSizeGB + "GB...");
    const check = spawnSync("e2fsck", ["-f", "-p", DISK_PATH], {
      stdio: "inherit",
      timeout: 120000,
    });
    if (check.error?.code === "ENOENT") {
      throw new Error(
        "e2fsck not found. Install e2fsprogs (e.g. pkg install -y e2fsprogs).",
      );
    }
    if (check.error) throw check.error;
    if (check.status !== 0 && check.status !== 1) {
      throw new Error(
        "e2fsck failed with exit code " + String(check.status ?? check.signal),
      );
    }
    fs.truncateSync(DISK_PATH, targetBytes);
    try {
      execFileSync("resize2fs", [DISK_PATH], { stdio: "inherit" });
    } catch (err) {
      if (err?.code === "ENOENT") {
        throw new Error(
          "resize2fs not found. Install e2fsprogs (e.g. pkg install -y e2fsprogs).",
        );
      }
      throw err;
    }
    return;
  }

  const sizeGB = diskSizeGB || DISK_SIZE_GB;
  setStage("Creating " + sizeGB + "GB sparse persistent disk image...");
  const tmpDisk = DISK_PATH + ".tmp";
  fs.rmSync(tmpDisk, { force: true });
  try {
    const fd = fs.openSync(tmpDisk, "w");
    fs.ftruncateSync(fd, sizeGB * 1024 * 1024 * 1024);
    fs.closeSync(fd);
    execFileSync("mkfs.ext4", ["-F", "-L", "unkernel-data", tmpDisk], {
      stdio: "inherit",
    });
    fs.renameSync(tmpDisk, DISK_PATH);
  } catch (err) {
    fs.rmSync(tmpDisk, { force: true });
    if (err?.code === "ENOENT") {
      throw new Error(
        "mkfs.ext4 not found. Install e2fsprogs (e.g. pkg install -y e2fsprogs).",
      );
    }
    throw err;
  }
}

function checkDiskImage(setStage) {
  setStage("Checking persistent disk filesystem...");
  const result = spawnSync("e2fsck", ["-p", DISK_PATH], {
    stdio: "inherit",
    timeout: 120000,
  });
  if (result.error?.code === "ENOENT") {
    throw new Error(
      "e2fsck not found. Install e2fsprogs (e.g. pkg install -y e2fsprogs).",
    );
  }
  if (result.error) throw result.error;
  if (result.status !== 0 && result.status !== 1) {
    throw new Error(
      "e2fsck failed with exit code " + String(result.status ?? result.signal),
    );
  }
}

async function runGuestScript(vm, cmd, args) {
  const proc = await vm.spawn(cmd, args, { pty: false, user: "root" });
  const pipeOut = (stream, dest) =>
    stream
      ? pipeline(Readable.fromWeb(stream), dest, { end: false }).catch(() => {})
      : Promise.resolve();
  const pipes = [
    pipeOut(proc.stdout, process.stdout),
    pipeOut(proc.stderr, process.stderr),
  ];
  const end = await proc.ended;
  await Promise.all(pipes);
  const code = getExitCode(end);
  if (code !== 0) throw new Error("Guest command failed (exit " + code + ")");
}

async function handleExecUpgrade(getState, req, socket, head) {
  if (req.url !== "/exec") {
    socket.end("HTTP/1.1 404 Not Found\r\n\r\n");
    return;
  }

  const { vm, status, stage } = getState();
  if (status !== "Healthy" || !vm) {
    socket.end(
      "HTTP/1.1 503 Service Unavailable\r\n\r\nVM is not ready yet (" +
        stage +
        ")\r\n",
    );
    return;
  }

  let spec;
  try {
    const raw = Buffer.from(String(req.headers["x-exec"] || ""), "base64");
    spec = JSON.parse(raw.toString("utf8") || "{}");
  } catch {
    socket.end("HTTP/1.1 400 Bad Request\r\n\r\n");
    return;
  }

  const cmdLabel = spec.file
    ? [spec.file, ...(spec.args || [])].join(" ").slice(0, 20)
    : "<shell>";
  logDaemon("exec: " + cmdLabel + (spec.pty ? " (pty)" : ""));

  let proc;
  try {
    proc = await vm.spawn(spec.file, spec.args, {
      user: "root",
      cwd: toGuestCwd(spec.cwd),
      ...(spec.pty
        ? {
            pty: true,
            cols: spec.cols || 80,
            rows: spec.rows || 24,
            term: spec.term || "xterm-256color",
          }
        : { pty: false }),
    });
  } catch (err) {
    socket.end(
      "HTTP/1.1 500 Internal Server Error\r\n\r\n" +
        String(err?.message || err) +
        "\r\n",
    );
    return;
  }

  if (socket.destroyed) {
    proc.close?.().catch(() => {});
    return;
  }

  socket.on("error", (err) => {
    logDaemon("exec client socket error (" + cmdLabel + "): " + err.message);
    proc.close?.().catch(() => {});
    socket.destroy();
  });
  socket.write(
    "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: unkernel\r\n\r\n",
  );

  try {
    const stdinWriter = !spec.pty && proc.stdin ? proc.stdin.getWriter() : null;

    attachFrameParser(socket, head, (type, payload) => {
      if (type === FRAME.DATA) {
        if (spec.pty) proc.write(payload).catch(() => {});
        else stdinWriter?.write(payload).catch(() => {});
      } else if (type === FRAME.RESIZE && spec.pty && payload.length >= 4) {
        proc.resize(payload.readUInt16BE(0), payload.readUInt16BE(2));
      } else if (type === FRAME.EOF && !spec.pty) {
        stdinWriter?.close().catch(() => {});
      }
    });

    socket.on("close", () => {
      proc.close?.().catch(() => {});
    });

    const pumpStream = (stream, frameType) =>
      stream
        ? (async () => {
            for await (const chunk of stream) {
              writeFrame(socket, frameType, Buffer.from(chunk));
            }
          })().catch(() => {})
        : Promise.resolve();

    const pumps = spec.pty
      ? [pumpStream(proc.output, FRAME.DATA)]
      : [
          pumpStream(proc.stdout, FRAME.DATA),
          pumpStream(proc.stderr, FRAME.STDERR),
        ];

    const end = await proc.ended;
    await Promise.all(pumps);
    const code = getExitCode(end);
    logDaemon("exec finished (exit " + code + "): " + cmdLabel);
    writeExitFrame(socket, code);
    socket.end();
  } catch (err) {
    writeFrame(
      socket,
      FRAME.STDERR,
      Buffer.from(String(err?.message || err) + "\n"),
    );
    writeExitFrame(socket, 1);
    socket.end();
    proc.close?.().catch(() => {});
  }
}

function createPortSyncer(vm) {
  const activeForwards = new Map(); // hostPort -> net.Server
  const guestSocats = new Map(); // hostPort -> guest socat proc
  let timer = null;
  let stopped = false;
  let lastSyncError = "";

  async function sync() {
    if (stopped) return;
    try {
      const neededPorts = new Set();
      const neededBridges = new Map(); // hostPort -> containerPort

      const res = await vm.fetch(
        "http://localhost:" + DOCKER_TCP_PORT + "/containers/json",
      );
      if (res.ok) {
        for (const c of await res.json()) {
          const infoRes = await vm.fetch(
            "http://localhost:" +
              DOCKER_TCP_PORT +
              "/containers/" +
              c.Id +
              "/json",
          );
          if (!infoRes.ok) continue;
          const info = await infoRes.json();
          for (const [key, list] of Object.entries(
            info.HostConfig?.PortBindings || {},
          )) {
            if (!key.endsWith("/tcp")) continue;
            const containerPort = Number(key.split("/")[0]);
            for (const b of list || []) {
              const hostPort = Number(b.HostPort || containerPort);
              if (hostPort >= 1024) {
                neededPorts.add(hostPort);
                if (containerPort && hostPort !== containerPort) {
                  neededBridges.set(hostPort, containerPort);
                }
              }
            }
          }
        }
      }

      const tcpRes = await vm.exec("/bin/sh", ["-c", GUEST_PORTS_CMD], {
        user: "root",
      });
      if (stopped) return;
      for (const line of (tcpRes?.stdout || "").split(/\r?\n/)) {
        const port = Number(line.trim());
        if (port >= 1024 && port !== DOCKER_TCP_PORT) neededPorts.add(port);
      }

      for (const [hostPort, containerPort] of neededBridges.entries()) {
        if (stopped) return;
        if (!guestSocats.has(hostPort)) {
          const sp = await vm.spawn(
            "/usr/bin/socat",
            [
              "TCP-LISTEN:" + hostPort + ",bind=127.0.0.1,fork,reuseaddr",
              "TCP:127.0.0.1:" + containerPort,
            ],
            { pty: false, user: "root" },
          );
          if (stopped) {
            sp.close?.().catch(() => {});
            return;
          }
          guestSocats.set(hostPort, sp);
          sp.ended
            ?.then(() => {
              if (guestSocats.get(hostPort) === sp)
                guestSocats.delete(hostPort);
            })
            .catch(() => {});
        }
      }
      for (const [hostPort, sp] of guestSocats.entries()) {
        if (!neededBridges.has(hostPort)) {
          sp.close?.().catch(() => {});
          guestSocats.delete(hostPort);
        }
      }

      for (const port of neededPorts) {
        if (stopped) return;
        if (!activeForwards.has(port)) {
          const srv = createForwarder(vm, port, port);
          activeForwards.set(port, srv);
          srv.once("listening", () =>
            logDaemon("[+] Auto-forwarded port 127.0.0.1:" + port),
          );
          srv.once("error", () => activeForwards.delete(port));
        }
      }
      for (const [port, srv] of activeForwards.entries()) {
        if (!neededPorts.has(port)) {
          srv.close();
          activeForwards.delete(port);
          logDaemon("[-] Closed port 127.0.0.1:" + port);
        }
      }
      lastSyncError = "";
    } catch (err) {
      const message = err?.message || String(err);
      if (message !== lastSyncError) {
        logDaemon("Port synchronization failed: " + message);
        lastSyncError = message;
      }
    }
  }

  function schedule() {
    if (stopped) return;
    timer = setTimeout(async () => {
      await sync();
      schedule();
    }, 2000);
  }

  return {
    ports: () => [...activeForwards.keys()],
    async start() {
      let lastError = "connection refused";
      for (let attempt = 0; attempt < 50; attempt++) {
        try {
          const res = await vm.fetch(
            "http://localhost:" + DOCKER_TCP_PORT + "/_ping",
          );
          if (res.ok) {
            lastError = "";
            break;
          }
          lastError = "HTTP " + res.status;
        } catch (err) {
          lastError = err?.message || String(err);
        }
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
      if (lastError) {
        throw new Error("Docker API did not become ready: " + lastError);
      }
      await sync();
      schedule();
    },
    stop() {
      stopped = true;
      clearTimeout(timer);
      for (const srv of activeForwards.values()) srv.close();
      for (const sp of guestSocats.values()) sp.close?.().catch(() => {});
    },
  };
}

// ============================================================================
// DAEMON MODE (Background unkernel VM + Docker socket proxy + port forwarder)
// ============================================================================
async function runDaemon({ cpus, memoryMiB, diskSizeGB }) {
  fs.mkdirSync(STATE_DIR, { recursive: true });
  fs.writeFileSync(PID_PATH, String(process.pid));

  let vm = null;
  let status = "Starting";
  let stage = "Initializing...";
  let socatProc = null;
  let portSyncer = null;
  let dockerUnixForwarder = null;
  let dockerTcpForwarder = null;
  let shuttingDown = false;

  const setStage = (next) => {
    stage = next;
    logDaemon(next);
  };

  async function shutdown(reason = "unknown", exitCode = 0) {
    if (shuttingDown) return;
    shuttingDown = true;
    status = "Stopping";
    logDaemon("Stopping VM (" + reason + ")...");
    portSyncer?.stop();
    try {
      ctlServer.close();
    } catch {}
    dockerUnixForwarder?.close();
    dockerTcpForwarder?.close();
    socatProc?.close?.().catch(() => {});
    setTimeout(() => {
      logDaemon("Shutdown timed out, forcing exit.");
      cleanupStateFiles();
      process.exit(exitCode);
    }, SHUTDOWN_TIMEOUT_MS).unref();
    if (vm) {
      try {
        const result = await vm.exec(
          "/bin/sh",
          [
            "-c",
            [
              "failed=0",
              K3S_STOP_FUNCTION,
              "stop_k3s 30 || failed=1",
              "if ! service docker stop; then echo 'Docker service stop failed' >&2; failed=1; fi",
              "attempts=0",
              "until sync; do",
              "  attempts=$((attempts + 1))",
              '  if [ "$attempts" -ge 5 ]; then echo "sync failed" >&2; failed=1; break; fi',
              "  sleep 1",
              "done",
              "for mount in /var/lib/rancher /var/lib/docker /var/cache/apt /var/lib/apt /var/lib/dpkg /etc /mnt/docker-data; do",
              "  attempts=0",
              '  while mountpoint -q "$mount"; do',
              '    if umount "$mount"; then break; fi',
              "    attempts=$((attempts + 1))",
              '    if [ "$attempts" -ge 3 ]; then echo "Unable to unmount $mount" >&2; failed=1; break; fi',
              "    sleep 1",
              "  done",
              "done",
              'exit "$failed"',
            ].join("\n"),
          ],
          { user: "root" },
        );
        if (result.exitCode !== 0) {
          logDaemon(
            "Guest shutdown cleanup failed: " +
              (result.stderr || "exit " + result.exitCode),
          );
          exitCode = 1;
        }
      } catch (err) {
        logDaemon("Guest shutdown cleanup failed: " + (err?.message || err));
        exitCode = 1;
      }
      try {
        await vm.sync?.();
      } catch (err) {
        logDaemon("VM disk sync failed: " + (err?.message || err));
        exitCode = 1;
      }
      try {
        await vm.stop?.();
      } catch (err) {
        logDaemon("VM stop failed: " + (err?.message || err));
        exitCode = 1;
      }
    }
    logDaemon("VM stopped.");
    cleanupStateFiles();
    process.exit(exitCode);
  }

  fs.rmSync(CTL_SOCK_PATH, { force: true });
  const ctlServer = http.createServer((req, res) => {
    if (req.url === "/status") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(
        JSON.stringify({
          status,
          stage,
          pid: process.pid,
          forwardedPorts: portSyncer?.ports() || [],
        }) + "\n",
      );
      return;
    }
    if (req.url === "/stop" && req.method === "POST") {
      res.writeHead(200);
      res.end("Stopping VM...\n", () => shutdown("CLI stop"));
      return;
    }
    res.writeHead(404);
    res.end();
  });

  ctlServer.on("upgrade", (req, socket, head) =>
    handleExecUpgrade(() => ({ vm, status, stage }), req, socket, head),
  );
  ctlServer.on("error", (err) =>
    logDaemon("Control socket error: " + err.message),
  );
  ctlServer.listen(CTL_SOCK_PATH);
  process.on("SIGINT", () => shutdown("SIGINT"));
  process.on("SIGTERM", () => shutdown("SIGTERM"));

  try {
    await waitForListening(ctlServer);
    fs.chmodSync(CTL_SOCK_PATH, 0o600);
    ensureDiskImage(setStage, diskSizeGB);
    checkDiskImage(setStage);

    let downloadLogged = false;
    const distro = await fetchDistro("debian", {
      onProgress(p) {
        if (p.stage === "download" && !downloadLogged) {
          downloadLogged = true;
          setStage("Downloading Debian image (" + p.file + ")...");
        }
      },
    });

    setStage("Booting Debian VM...");
    vm = await createKernel({
      distro,
      net: directBackend(),
      disks: [await openDisk(DISK_PATH)],
      cpus,
      memoryMiB,
    });

    vm.exited.then((res) => {
      shutdown(
        "VM exited: " + res.reason + ", code " + res.code,
        res.code ? 1 : 0,
      );
    });

    setStage("Preparing Docker & socat in guest...");
    await runGuestScript(vm, "/bin/sh", ["-c", GUEST_BOOTSTRAP_SCRIPT]);

    setStage("Mounting " + HOST_HOME + " into VM...");
    await vm.exec("/bin/mkdir", ["-p", HOST_HOME], { user: "root" });
    await vm.mount(HOST_HOME, nodeFs(HOST_HOME));

    socatProc = await vm.spawn(
      "/usr/bin/socat",
      [
        "TCP-LISTEN:" + DOCKER_TCP_PORT + ",bind=127.0.0.1,fork,reuseaddr",
        "UNIX-CONNECT:/var/run/docker.sock",
      ],
      { pty: false, user: "root" },
    );

    dockerUnixForwarder = createDockerProxy(vm, UNIX_SOCK_PATH);
    dockerTcpForwarder = createDockerProxy(vm, DOCKER_TCP_PORT);
    await Promise.all([
      waitForListening(dockerUnixForwarder),
      waitForListening(dockerTcpForwarder),
    ]);
    fs.chmodSync(UNIX_SOCK_PATH, 0o600);

    portSyncer = createPortSyncer(vm);
    await portSyncer.start();

    status = "Healthy";
    stage = "Ready";
    logDaemon("VM is Healthy and running in background!");
  } catch (err) {
    logDaemon("Startup failed: " + (err?.message || err));
    await shutdown("startup failed", 1);
  }
}

// ============================================================================
// CLIENT CLI MODE
// ============================================================================
function ctlRequest(method, urlPath) {
  return new Promise((resolve, reject) => {
    const req = http.request(
      { socketPath: CTL_SOCK_PATH, path: urlPath, method },
      resolve,
    );
    req.on("error", reject);
    req.end();
  });
}

async function getDaemonStatus() {
  try {
    const res = await ctlRequest("GET", "/status");
    let body = "";
    for await (const chunk of res) body += chunk;
    if (res.statusCode === 200) return JSON.parse(body);
  } catch {}
  return null;
}

async function stopVm({ quiet = false } = {}) {
  const daemonStatus = await getDaemonStatus();
  const pid = daemonStatus?.pid ?? readPid();
  let stoppedViaCtl = false;

  try {
    const res = await ctlRequest("POST", "/stop");
    for await (const chunk of res) {
      if (!quiet) process.stdout.write(chunk);
    }
    stoppedViaCtl = true;
  } catch {}

  if (pid && isDaemonProcess(pid)) {
    if (!stoppedViaCtl && !quiet) {
      console.log("Stopping VM process (PID " + pid + ")...");
    }
    if (!stoppedViaCtl) {
      appendLog("[cli] sending SIGTERM to PID " + pid);
      try {
        process.kill(pid, "SIGTERM");
      } catch {}
    }
    const deadline = Date.now() + SHUTDOWN_TIMEOUT_MS + 5000;
    while (isDaemonProcess(pid) && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 200));
    }
    if (isDaemonProcess(pid)) {
      appendLog("[cli] sending SIGKILL to PID " + pid);
      try {
        process.kill(pid, "SIGKILL");
      } catch {}
      const killDeadline = Date.now() + 2000;
      while (isDaemonProcess(pid) && Date.now() < killDeadline) {
        await new Promise((r) => setTimeout(r, 100));
      }
    }
    if (isDaemonProcess(pid)) {
      throw new Error(
        "VM daemon is still running; refusing to remove its state files.",
      );
    }
  } else if (!stoppedViaCtl && !quiet) {
    console.log("VM is not running.");
  }

  cleanupStateFiles();
  try {
    execFileSync("termux-wake-unlock", [], { stdio: "ignore", timeout: 3000 });
  } catch {}
}

function runRemoteExec(file, args) {
  return new Promise((resolve, reject) => {
    const isTTY = Boolean(process.stdin.isTTY && process.stdout.isTTY);
    const spec = {
      file,
      args,
      cwd: process.cwd(),
      pty: isTTY,
      cols: process.stdout.columns || 80,
      rows: process.stdout.rows || 24,
      term: process.env.TERM || "xterm-256color",
    };

    const req = http.request({
      socketPath: CTL_SOCK_PATH,
      path: "/exec",
      method: "GET",
      headers: {
        Connection: "Upgrade",
        Upgrade: "unkernel",
        "X-Exec": Buffer.from(JSON.stringify(spec)).toString("base64"),
      },
    });

    req.on("response", (res) => {
      let msg = "";
      res.on("data", (d) => (msg += d));
      res.on("end", () =>
        reject(new Error(msg.trim() || "HTTP " + res.statusCode)),
      );
    });
    req.on("error", reject);

    req.on("upgrade", (_res, socket, head) => {
      let exitCode = 1;
      let finished = false;

      const cleanup = () => {
        if (isTTY) {
          process.stdout.off("resize", onResize);
          try {
            process.stdin.setRawMode(false);
          } catch {}
        }
        process.stdin.off("data", onStdinData);
        process.stdin.off("end", onStdinEnd);
        process.stdin.pause();
      };

      const finish = (err) => {
        if (finished) return;
        finished = true;
        cleanup();
        if (err) reject(err);
        else resolve(exitCode);
      };

      const onStdinData = (chunk) => writeFrame(socket, FRAME.DATA, chunk);
      const onStdinEnd = () => {
        if (!isTTY) writeFrame(socket, FRAME.EOF);
      };
      const onResize = () => {
        const buf = Buffer.allocUnsafe(4);
        buf.writeUInt16BE(process.stdout.columns || 80, 0);
        buf.writeUInt16BE(process.stdout.rows || 24, 2);
        writeFrame(socket, FRAME.RESIZE, buf);
      };

      attachFrameParser(socket, head, (type, payload) => {
        if (type === FRAME.DATA) {
          process.stdout.write(payload);
        } else if (type === FRAME.STDERR) {
          process.stderr.write(payload);
        } else if (type === FRAME.EXIT && payload.length >= 4) {
          exitCode = payload.readInt32BE(0);
          socket.end();
          finish();
        }
      });

      socket.on("close", () => finish());
      socket.on("error", (err) => finish(err));

      if (isTTY) {
        process.stdin.setRawMode(true);
        process.stdout.on("resize", onResize);
      }
      process.stdin.on("data", onStdinData);
      process.stdin.on("end", onStdinEnd);
      process.stdin.resume();
    });

    req.end();
  });
}

function confirm(promptText) {
  return new Promise((resolve) => {
    const rl = readline.createInterface({
      input: process.stdin,
      output: process.stdout,
    });
    rl.once("close", () => resolve(false));
    rl.question(promptText, (answer) => {
      const v = answer.trim().toLowerCase();
      resolve(v === "y" || v === "yes");
      rl.close();
    });
  });
}

function parseStartOptions(args) {
  const options = {
    cpus: DEFAULT_CPUS,
    memoryMiB: DEFAULT_MEMORY_MIB,
    diskSizeGB: 0,
  };
  for (let i = 0; i < args.length; i++) {
    const match = /^--(cpus|memory|disk|disk-size)(?:=(.*))?$/.exec(args[i]);
    if (!match) {
      throw new Error(
        "Unknown start option: " +
          args[i] +
          "\nUsage: start [--cpus <count>] [--memory <MiB>] [--disk <GB>]",
      );
    }
    const value = match[2] ?? args[++i];
    if (!/^[1-9]\d*$/.test(value || "")) {
      throw new Error("--" + match[1] + " must be a positive integer");
    }
    const number = Number(value);
    if (!Number.isSafeInteger(number)) {
      throw new Error("--" + match[1] + " must be a safe integer");
    }
    if (match[1] === "cpus") options.cpus = number;
    else if (match[1] === "memory") options.memoryMiB = number;
    else options.diskSizeGB = number;
  }
  return options;
}

async function cmdStart(scriptPath, options) {
  appendLog("[cli] start");
  const existing = await getDaemonStatus();
  if (existing?.status === "Healthy") {
    console.log("VM is already running.");
    console.log(" export DOCKER_HOST=unix://" + UNIX_SOCK_PATH);
    return;
  }
  if (existing?.status === "Stopping") {
    console.error("VM is currently stopping. Please try again in a moment.");
    process.exitCode = 1;
    return;
  }

  let daemonExited = null;
  const existingPid = readPid();
  let targetPid =
    existing?.pid ?? (isDaemonProcess(existingPid) ? existingPid : null);
  if (!existing && !targetPid) {
    cleanupStateFiles();
    const created = !fs.existsSync(STATE_DIR);
    fs.mkdirSync(STATE_DIR, { recursive: true });
    if (created) appendLog("[cli] start");
    try {
      execFileSync("termux-wake-lock", [], { stdio: "ignore", timeout: 3000 });
    } catch {}
    const logFd = fs.openSync(LOG_PATH, "a");
    const child = spawn(
      process.execPath,
      [
        scriptPath,
        "_daemon",
        "--cpus",
        String(options.cpus),
        "--memory",
        String(options.memoryMiB),
        ...(options.diskSizeGB > 0
          ? ["--disk", String(options.diskSizeGB)]
          : []),
      ],
      {
        detached: true,
        stdio: ["ignore", logFd, logFd],
      },
    );
    targetPid = child.pid;
    child.on("exit", (code, signal) => {
      daemonExited = { code, signal };
    });
    child.unref();
    fs.closeSync(logFd);
  }

  process.stdout.write("Starting unkernel Docker VM in background");
  let lastStage = "";
  const deadline = Date.now() + START_TIMEOUT_MS;
  while (Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 1000));

    if (daemonExited !== null || (targetPid && !isPidAlive(targetPid))) {
      console.error("\nVM daemon exited unexpectedly. Check logs: " + LOG_PATH);
      try {
        const tail = fs
          .readFileSync(LOG_PATH, "utf8")
          .trim()
          .split(/\r?\n/)
          .slice(-10)
          .join("\n");
        if (tail) console.error(tail);
      } catch {}
      process.exitCode = 1;
      return;
    }

    const st = await getDaemonStatus();
    if (st?.status === "Healthy") {
      console.log("\nHealthy!");
      console.log(" export DOCKER_HOST=unix://" + UNIX_SOCK_PATH);
      return;
    }
    if (st?.stage && st.stage !== lastStage) {
      lastStage = st.stage;
      process.stdout.write("\n  -> " + st.stage + " ");
    } else {
      process.stdout.write(".");
    }
  }
  console.error("\nTimed out waiting for VM. Check logs: " + LOG_PATH);
  process.exitCode = 1;
}

async function cmdStatus() {
  const st = await getDaemonStatus();
  if (st) {
    console.log(JSON.stringify(st));
    return;
  }
  const pid = readPid();
  if (isDaemonProcess(pid)) {
    console.log(JSON.stringify({ status: "Unresponsive", pid }));
  } else {
    cleanupStateFiles();
    console.log('{"status":"Stopped"}');
  }
}

async function cmdDelete(args) {
  const force = args.includes("-f") || args.includes("--force");
  if (!force) {
    const ok = await confirm(
      "This will permanently delete the VM and all data in " +
        STATE_DIR +
        ".\nAre you sure you want to proceed? (y/N): ",
    );
    if (!ok) {
      console.log("Deletion cancelled.");
      process.exitCode = 1;
      return;
    }
  }
  await stopVm({ quiet: true });
  fs.rmSync(STATE_DIR, { recursive: true, force: true });
  console.log("Deleted " + STATE_DIR);
}

async function cmdExec(scriptPath, file, args) {
  try {
    process.exitCode = await runRemoteExec(file, args);
  } catch (err) {
    if (err?.code === "ENOENT" || err?.code === "ECONNREFUSED") {
      console.error(
        "VM is not running. Start it with: node " +
          path.basename(scriptPath) +
          " start",
      );
    } else {
      console.error(err?.message || err);
    }
    process.exit(1);
  }
}

async function cmdK3s(scriptPath, action) {
  const isRunning = K3S_PROCESS_CHECK;
  const scripts = {
    install: [
      "set -eu",
      K3S_CGROUP_SETUP,
      "if ! command -v curl >/dev/null 2>&1; then",
      "  apt-get update",
      "  DEBIAN_FRONTEND=noninteractive apt-get install -y curl ca-certificates",
      "fi",
      "if [ ! -x /usr/local/bin/k3s ]; then",
      "  tmp=$(mktemp)",
      "  trap 'rm -f \"$tmp\"' EXIT",
      `  curl -fL --retry 3 -o "$tmp" "${K3S_DOWNLOAD_URL}"`,
      `  printf '%s  %s\\n' "${K3S_SHA256}" "$tmp" | sha256sum -c -`,
      '  install -m 755 "$tmp" /usr/local/bin/k3s',
      "fi",
      `echo "k3s ${K3S_VERSION} installed; /var/lib/rancher is on the persistent disk."`,
    ].join("\n"),
    start: [
      "set -eu",
      '[ -x /usr/local/bin/k3s ] || { echo "k3s is not installed; run k3s install first." >&2; exit 1; }',
      `if ${isRunning}; then echo "k3s is already running."; exit 0; fi`,
      K3S_CGROUP_SETUP,
      "attempt=0",
      'until grep -qw cpu /sys/fs/cgroup/cgroup.controllers 2>/dev/null || [ "$attempt" -ge 10 ]; do sleep 1; attempt=$((attempt + 1)); done',
      'for controller in cpu cpuset; do grep -qw "$controller" /sys/fs/cgroup/cgroup.controllers 2>/dev/null || { echo "k3s needs the cpu and cpuset cgroup v2 controllers; start the VM with 2 or more CPUs." >&2; exit 1; }; done',
      "mkdir -p /var/log",
      "touch /var/log/k3s.log",
      "setsid -f /usr/local/bin/k3s server --write-kubeconfig-mode 644 --disable traefik,servicelb,metrics-server,local-storage,gateway-api-crd >>/var/log/k3s.log 2>&1 </dev/null",
      "attempt=0",
      `until ${K3S_API_CHECK}; do`,
      `  if ! ${isRunning}; then tail -n 20 /var/log/k3s.log; echo "k3s exited before the API responded." >&2; exit 1; fi`,
      '  if [ "$attempt" -ge 150 ]; then tail -n 20 /var/log/k3s.log; echo "k3s API did not respond within 5 minutes." >&2; exit 1; fi',
      "  sleep 2",
      "  attempt=$((attempt + 1))",
      "done",
      'echo "k3s API is responding; log: /var/log/k3s.log"',
    ].join("\n"),
    stop: ["set -eu", K3S_STOP_FUNCTION, "stop_k3s"].join("\n"),
    status: [
      "set -eu",
      `if ${isRunning}; then echo "k3s is running."; else echo "k3s is stopped."; fi`,
    ].join("\n"),
    kubeconfig: [
      "set -eu",
      '[ -s /etc/rancher/k3s/k3s.yaml ] || { echo "k3s kubeconfig is not available; start the server first." >&2; exit 1; }',
      "cat /etc/rancher/k3s/k3s.yaml",
    ].join("\n"),
  };
  const script = scripts[action];
  if (!script) {
    console.error("Usage: k3s <install|start|stop|status|kubeconfig>");
    process.exitCode = 2;
    return;
  }
  await cmdExec(scriptPath, "/bin/sh", ["-c", script]);
}

async function main() {
  const [, scriptPath, subcmd, ...restArgs] = process.argv;
  if (subcmd && subcmd !== "_daemon" && subcmd !== "start") {
    appendLog("[cli] " + [subcmd, ...restArgs].join(" "));
  }
  switch (subcmd) {
    case "_daemon":
      await runDaemon(parseStartOptions(restArgs));
      break;
    case "start":
      await withLifecycleLock(() =>
        cmdStart(scriptPath, parseStartOptions(restArgs)),
      );
      break;
    case "stop":
      await withLifecycleLock(() => stopVm());
      break;
    case "status":
      await cmdStatus();
      break;
    case "delete":
      await withLifecycleLock(() => cmdDelete(restArgs));
      break;
    case "exec":
      await cmdExec(scriptPath, restArgs[0], restArgs.slice(1));
      break;
    case "docker":
      await cmdExec(scriptPath, GUEST_DOCKER_BIN, restArgs);
      break;
    case "k3s":
      await cmdK3s(scriptPath, restArgs[0]);
      break;
    default:
      console.log(
        "Usage: unkernel-docker <start [--cpus <count>] [--memory <MiB>] [--disk <GB>]|stop|status|delete [-f]|exec [cmd ...]|docker ...|k3s install|start|stop|status|kubeconfig>",
      );
  }
}

await main().catch((err) => {
  console.error(err?.message || err);
  process.exitCode = 1;
});
