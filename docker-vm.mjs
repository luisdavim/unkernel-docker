#!/usr/bin/env node
import { execFileSync, spawn } from "node:child_process";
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
const DISK_PATH = path.join(STATE_DIR, "docker-data.img");
const UNIX_SOCK_PATH = path.join(STATE_DIR, "docker.sock");
const CTL_SOCK_PATH = path.join(STATE_DIR, "ctl.sock");
const PID_PATH = path.join(STATE_DIR, "vm.pid");
const LOG_PATH = path.join(STATE_DIR, "vm.log");
const DISK_SIZE_GB = 16;
const DOCKER_TCP_PORT = 2375;
const START_TIMEOUT_MS = 5 * 60 * 1000;

const FRAME = { DATA: 0, STDERR: 1, RESIZE: 2, EOF: 3, EXIT: 4 };

const GUEST_BOOTSTRAP_SCRIPT = [
  "export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
  "set -e",
  "DATA_DEV=$(blkid -L unkernel-data 2>/dev/null || echo /dev/wdb)",
  "mkdir -p /mnt/docker-data /var/lib/docker",
  'mountpoint -q /mnt/docker-data || mount "$DATA_DEV" /mnt/docker-data',
  "mkdir -p /mnt/docker-data/var-lib-docker",
  "mountpoint -q /var/lib/docker || mount --bind /mnt/docker-data/var-lib-docker /var/lib/docker",
  'SNAP="/mnt/docker-data/docker-installed.tar"',
  'if [ -s "$SNAP" ] && tar -xf "$SNAP" -C / 2>/dev/null && [ -x /usr/bin/socat ] && [ -x /usr/local/bin/docker ]; then',
  "  echo 'Restored Docker & socat from persistent disk.'",
  "  groupadd -f docker || true",
  "  chmod +x /usr/local/bin/* /usr/local/libexec/* 2>/dev/null || true",
  "else",
  "  echo 'First boot: installing Docker & socat (this may take a few minutes)...'",
  "  apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y socat",
  "  /usr/local/bin/docker version",
  "  service docker stop >/dev/null 2>&1 || true",
  '  (dpkg -L docker.io docker-cli containerd crun runc socat libwrap0 libyajl2 libseccomp2 2>/dev/null; find /etc/docker /usr/local/bin /usr/local/libexec /var/lib/dpkg -maxdepth 4 2>/dev/null) | sort -u | tar --no-recursion -cf "$SNAP.tmp" -T - 2>/dev/null || true',
  '  mv "$SNAP.tmp" "$SNAP"',
  "fi",
  "rm -rf /var/lib/docker/runtimes /var/lib/docker/tmp* /var/run/docker.pid",
  "service docker start >/dev/null 2>&1 || /usr/local/bin/docker version",
  "for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do [ -S /var/run/docker.sock ] && break; sleep 0.5; done",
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
  const server = net.createServer(onConnection);
  server.on("error", (err) => {
    console.error("[!] " + label + " error on " + target + ": " + err.message);
  });
  if (typeof target === "number") server.listen(target, "127.0.0.1");
  else server.listen(target);
  return server;
}

function createForwarder(vm, target, guestPort) {
  return listenOnTarget(target, "Forwarder", async (clientSocket) => {
    try {
      const guestSock = await vm.connect(guestPort);
      pipeline(clientSocket, Writable.fromWeb(guestSock.writable)).catch(
        () => {},
      );
      pipeline(Readable.fromWeb(guestSock.readable), clientSocket).catch(
        () => {},
      );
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
    const sz = parseInt(
      buf.subarray(pos, lineEnd).toString("ascii").split(";")[0],
      16,
    );
    if (Number.isNaN(sz)) return null;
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

  if (!headStr.includes("/containers/create")) {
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
    try {
      const guestSock = await vm.connect(DOCKER_TCP_PORT);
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
        pipeline(clientSocket, guestWritable).catch(() => {});
      };

      clientSocket.on("data", onData);
      clientSocket.on("end", () => guestWritable.end());
      clientSocket.on("error", () => guestWritable.destroy());
      pipeline(guestReadable, clientSocket).catch(() => {});
      clientSocket.resume();
    } catch {
      clientSocket.destroy();
    }
  });
}

// ============================================================================
// GUEST PROVISIONING, EXEC & PORT SYNC
// ============================================================================
function ensureDiskImage(setStage) {
  if (fs.existsSync(DISK_PATH)) return;
  setStage("Creating " + DISK_SIZE_GB + "GB sparse persistent disk image...");
  const tmpDisk = DISK_PATH + ".tmp";
  fs.rmSync(tmpDisk, { force: true });
  try {
    const fd = fs.openSync(tmpDisk, "w");
    fs.ftruncateSync(fd, DISK_SIZE_GB * 1024 * 1024 * 1024);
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
    ? [spec.file, ...(spec.args || [])].join(" ")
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
      for (const line of (tcpRes?.stdout || "").split(/\r?\n/)) {
        const port = Number(line.trim());
        if (port >= 1024 && port !== DOCKER_TCP_PORT) neededPorts.add(port);
      }

      for (const [hostPort, containerPort] of neededBridges.entries()) {
        if (!guestSocats.has(hostPort)) {
          const sp = await vm.spawn(
            "/usr/bin/socat",
            [
              "TCP-LISTEN:" + hostPort + ",bind=127.0.0.1,fork,reuseaddr",
              "TCP:127.0.0.1:" + containerPort,
            ],
            { pty: false, user: "root" },
          );
          guestSocats.set(hostPort, sp);
        }
      }
      for (const [hostPort, sp] of guestSocats.entries()) {
        if (!neededBridges.has(hostPort)) {
          sp.close?.().catch(() => {});
          guestSocats.delete(hostPort);
        }
      }

      for (const port of neededPorts) {
        if (!activeForwards.has(port)) {
          activeForwards.set(port, createForwarder(vm, port, port));
          logDaemon("[+] Auto-forwarded port 127.0.0.1:" + port);
        }
      }
      for (const [port, srv] of activeForwards.entries()) {
        if (!neededPorts.has(port)) {
          srv.close();
          activeForwards.delete(port);
          logDaemon("[-] Closed port 127.0.0.1:" + port);
        }
      }
    } catch {}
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
async function runDaemon() {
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

  async function shutdown(reason = "unknown") {
    if (shuttingDown) return;
    shuttingDown = true;
    status = "Stopping";
    logDaemon("Stopping VM (" + reason + ")...");
    portSyncer?.stop();
    ctlServer.close();
    dockerUnixForwarder?.close();
    dockerTcpForwarder?.close();
    socatProc?.close?.().catch(() => {});
    setTimeout(() => {
      logDaemon("Shutdown timed out, forcing exit.");
      cleanupStateFiles();
      process.exit(0);
    }, 10000).unref();
    if (vm) {
      try {
        await vm.exec(
          "/bin/sh",
          [
            "-c",
            "service docker stop >/dev/null 2>&1 || true; sync && umount /var/lib/docker || true; umount /mnt/docker-data || true",
          ],
          { user: "root" },
        );
        await vm.sync?.();
        await vm.stop?.();
      } catch {}
    }
    logDaemon("VM stopped.");
    cleanupStateFiles();
    process.exit(0);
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
  ctlServer.listen(CTL_SOCK_PATH);
  process.on("SIGINT", () => shutdown("SIGINT"));
  process.on("SIGTERM", () => shutdown("SIGTERM"));

  ensureDiskImage(setStage);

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
    memoryMiB: 2048,
  });

  vm.exited.then((res) => {
    shutdown("VM exited: " + res.reason + ", code " + res.code);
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

  portSyncer = createPortSyncer(vm);
  await portSyncer.start();

  status = "Healthy";
  stage = "Ready";
  logDaemon("VM is Healthy and running in background!");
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
  const pid = readPid();
  let stoppedViaCtl = false;

  try {
    const res = await ctlRequest("POST", "/stop");
    for await (const chunk of res) {
      if (!quiet) process.stdout.write(chunk);
    }
    stoppedViaCtl = true;
  } catch {}

  if (pid && isPidAlive(pid)) {
    if (!stoppedViaCtl && !quiet) {
      console.log("Stopping VM process (PID " + pid + ")...");
    }
    if (!stoppedViaCtl) {
      appendLog("[cli] sending SIGTERM to PID " + pid);
      try {
        process.kill(pid, "SIGTERM");
      } catch {}
    }
    const deadline = Date.now() + 10000;
    while (isPidAlive(pid) && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 200));
    }
    if (isPidAlive(pid)) {
      appendLog("[cli] sending SIGKILL to PID " + pid);
      try {
        process.kill(pid, "SIGKILL");
      } catch {}
      await new Promise((r) => setTimeout(r, 200));
    }
  } else if (!stoppedViaCtl && !quiet) {
    console.log("VM is not running.");
  }

  cleanupStateFiles();
  try {
    execFileSync("termux-wake-unlock");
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
    rl.question(promptText, (answer) => {
      rl.close();
      const v = answer.trim().toLowerCase();
      resolve(v === "y" || v === "yes");
    });
  });
}

async function cmdStart(scriptPath) {
  appendLog("[cli] start");
  const existing = await getDaemonStatus();
  if (existing?.status === "Healthy") {
    console.log("VM is already running.");
    console.log(" export DOCKER_HOST=unix://" + UNIX_SOCK_PATH);
    return;
  }

  let daemonExited = null;
  const existingPid = readPid();
  let targetPid =
    existing?.pid ?? (isPidAlive(existingPid) ? existingPid : null);
  if (!existing && !targetPid) {
    cleanupStateFiles();
    const created = !fs.existsSync(STATE_DIR);
    fs.mkdirSync(STATE_DIR, { recursive: true });
    if (created) appendLog("[cli] start");
    try {
      execFileSync("termux-wake-lock");
    } catch {}
    const logFd = fs.openSync(LOG_PATH, "a");
    const child = spawn(process.execPath, [scriptPath, "_daemon"], {
      detached: true,
      stdio: ["ignore", logFd, logFd],
    });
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
      process.exit(1);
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
  process.exit(1);
}

async function cmdStatus() {
  const st = await getDaemonStatus();
  if (st) {
    console.log(JSON.stringify(st));
    return;
  }
  const pid = readPid();
  if (isPidAlive(pid)) {
    console.log(JSON.stringify({ status: "Starting", pid }));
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
      process.exit(1);
    }
  }
  await stopVm({ quiet: true });
  fs.rmSync(STATE_DIR, { recursive: true, force: true });
  console.log("Deleted " + STATE_DIR);
}

async function cmdExec(scriptPath, file, args) {
  try {
    const code = await runRemoteExec(file, args);
    process.exit(code);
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

async function main() {
  const [, scriptPath, subcmd, ...restArgs] = process.argv;
  if (subcmd && subcmd !== "_daemon" && subcmd !== "start") {
    appendLog("[cli] " + [subcmd, ...restArgs].join(" "));
  }
  switch (subcmd) {
    case "_daemon":
      await runDaemon();
      break;
    case "start":
      await cmdStart(scriptPath);
      break;
    case "stop":
      await stopVm();
      break;
    case "status":
      await cmdStatus();
      break;
    case "delete":
      await cmdDelete(restArgs);
      break;
    case "exec":
      await cmdExec(scriptPath, restArgs[0], restArgs.slice(1));
      break;
    case "docker":
      await cmdExec(scriptPath, "/usr/local/bin/docker", restArgs);
      break;
    default:
      console.log(
        "Usage: unkernel-docker <start|stop|status|delete [-f]|exec [cmd ...]|docker ...>",
      );
  }
}

await main();
