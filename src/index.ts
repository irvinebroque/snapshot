import { Container, getContainer } from "@cloudflare/containers";
import {
  generatePresignedPutUrl,
  generatePresignedGetUrl,
  type R2CredentialConfig,
} from "./s3-presign";

// Extend Env type for our needs
declare global {
  interface Env {
    MY_CONTAINER: DurableObjectNamespace<MyContainer>;
    SNAPSHOTS: R2Bucket;
    CF_ACCOUNT_ID: string;
    R2_BUCKET_NAME: string;
    R2_ACCESS_KEY_ID: string;
    R2_SECRET_ACCESS_KEY: string;
  }
}

// Type alias for container stub
type ContainerStub = DurableObjectStub<MyContainer>;

// Repository to clone - Astro blog starter template
const REPO_URL =
  "https://github.com/irvinebroque/astro-blog-starter-template.git";
const WORKSPACE = "/workspace";
const PROJECT_DIR = `${WORKSPACE}/astro-blog-starter-template`;
const STATE_FILE = `${WORKSPACE}/.sandbox-state.json`;
const SNAPSHOT_KEY = "snapshots/latest.tar.zst";

/**
 * Persistent state that survives snapshots
 */
interface SandboxState {
  visitCount: number;
  firstVisitTime: number;
  lastFreshSetupTime: number;
  lastRestoreTime: number;
  snapshotCreatedAt: number;
}

interface SnapshotConfig {
  enabled: boolean;
  volumePath: string;
  autoRestoreOnWake: boolean;
  autoSnapshotOnSleep: boolean;
}

interface StoredState {
  snapshotConfig: SnapshotConfig | null;
  r2Credentials: R2CredentialConfig | null;
  lastSnapshotTime: number | null;
}

/**
 * Helper to get R2 credentials from env
 */
function getR2Credentials(env: Env): R2CredentialConfig {
  return {
    accountId: env.CF_ACCOUNT_ID,
    bucketName: env.R2_BUCKET_NAME,
    accessKeyId: env.R2_ACCESS_KEY_ID,
    secretAccessKey: env.R2_SECRET_ACCESS_KEY,
    urlExpiry: 3600,
  };
}

export class MyContainer extends Container<Env> {
  defaultPort = 8080;
  sleepAfter = "2m";

  private storedState: StoredState = {
    snapshotConfig: null,
    r2Credentials: null,
    lastSnapshotTime: null,
  };

  private autoRestoreInProgress = false;
  private autoSnapshotInProgress = false;

  constructor(ctx: DurableObjectState<Env>, env: Env) {
    super(ctx, env);

    // Load state before processing requests
    this.ctx.blockConcurrencyWhile(async () => {
      this.storedState.snapshotConfig =
        (await this.ctx.storage.get("snapshotConfig")) ?? null;
      this.storedState.r2Credentials =
        (await this.ctx.storage.get("r2Credentials")) ?? null;
      this.storedState.lastSnapshotTime =
        (await this.ctx.storage.get("lastSnapshotTime")) ?? null;
    });
  }

  // Auto-restore on container wake
  override onStart() {
    console.log("Container started");

    if (!this.autoRestoreInProgress) {
      this.autoRestoreInProgress = true;
      this.maybeAutoRestore()
        .catch((err) => console.error("Auto-restore failed:", err))
        .finally(() => {
          this.autoRestoreInProgress = false;
        });
    }
  }

  // Auto-snapshot before container sleeps
  override async onActivityExpired() {
    console.log("Activity expired, preparing to sleep");

    if (!this.autoSnapshotInProgress) {
      this.autoSnapshotInProgress = true;
      try {
        await this.maybeAutoSnapshot();
      } catch (err) {
        console.error("Auto-snapshot failed:", err);
      } finally {
        this.autoSnapshotInProgress = false;
      }
    }

    await super.onActivityExpired();
  }

  private async maybeAutoRestore(): Promise<void> {
    const config = this.storedState.snapshotConfig;
    const creds = this.storedState.r2Credentials;

    if (!config?.enabled || !config.autoRestoreOnWake || !creds) {
      console.log("Auto-restore disabled or no credentials");
      return;
    }

    if (!this.storedState.lastSnapshotTime) {
      console.log("No snapshot to restore");
      return;
    }

    console.log("Auto-restoring snapshot from:", this.storedState.lastSnapshotTime);

    try {
      const downloadUrl = await generatePresignedGetUrl(creds, SNAPSHOT_KEY);

      const response = await this.containerFetch(
        new Request("http://container/snapshot/restore", {
          method: "POST",
          body: JSON.stringify({
            downloadUrl,
            volumePath: config.volumePath,
          }),
          headers: { "Content-Type": "application/json" },
        })
      );

      const result = await response.json();
      console.log("Auto-restore complete:", result);
    } catch (err) {
      console.error("Auto-restore error:", err);
    }
  }

  private async maybeAutoSnapshot(): Promise<void> {
    const config = this.storedState.snapshotConfig;
    const creds = this.storedState.r2Credentials;

    if (!config?.enabled || !config.autoSnapshotOnSleep || !creds) {
      console.log("Auto-snapshot disabled or no credentials");
      return;
    }

    console.log("Auto-snapshotting before sleep");

    try {
      const uploadUrl = await generatePresignedPutUrl(creds, SNAPSHOT_KEY);

      const response = await this.containerFetch(
        new Request("http://container/snapshot/create", {
          method: "POST",
          body: JSON.stringify({
            uploadUrl,
            volumePath: config.volumePath,
          }),
          headers: { "Content-Type": "application/json" },
        })
      );

      // Consume SSE stream to completion
      const reader = response.body?.getReader();
      if (reader) {
        while (true) {
          const { done } = await reader.read();
          if (done) break;
        }
      }

      this.storedState.lastSnapshotTime = Date.now();
      await this.ctx.storage.put("lastSnapshotTime", this.storedState.lastSnapshotTime);

      console.log("Auto-snapshot complete");
    } catch (err) {
      console.error("Auto-snapshot error:", err);
    }
  }

  // RPC methods for configuration
  async configureSnapshots(config: SnapshotConfig): Promise<void> {
    this.storedState.snapshotConfig = config;
    await this.ctx.storage.put("snapshotConfig", config);
  }

  async configureR2Credentials(creds: R2CredentialConfig): Promise<void> {
    this.storedState.r2Credentials = creds;
    await this.ctx.storage.put("r2Credentials", creds);
  }

  async setLastSnapshotTime(time: number): Promise<void> {
    this.storedState.lastSnapshotTime = time;
    await this.ctx.storage.put("lastSnapshotTime", time);
  }

  async resetState(): Promise<void> {
    this.storedState.snapshotConfig = null;
    this.storedState.r2Credentials = null;
    this.storedState.lastSnapshotTime = null;
    await this.ctx.storage.delete("snapshotConfig");
    await this.ctx.storage.delete("r2Credentials");
    await this.ctx.storage.delete("lastSnapshotTime");
  }

  getStoredState(): StoredState {
    return this.storedState;
  }
}

/**
 * SSE event types for setup streaming
 */
interface SetupLogEvent {
  type: "log";
  level: "debug" | "info" | "warn" | "error";
  message: string;
  timestamp: string;
  elapsed: number;
}

interface SetupCompleteEvent {
  type: "complete";
  success: true;
  restored: boolean;
  duration: number;
  state: SandboxState;
}

interface SetupErrorEvent {
  type: "error";
  message: string;
}

interface SetupRawEvent {
  type: "raw";
  data: string;
}

type SetupEvent = SetupLogEvent | SetupRawEvent | SetupCompleteEvent | SetupErrorEvent;

/**
 * Parse SSE stream from container
 */
async function* parseContainerSSE(
  response: Response
): AsyncGenerator<{ type: string; data?: string; exitCode?: number }> {
  const reader = response.body?.getReader();
  if (!reader) return;

  const decoder = new TextDecoder();
  let buffer = "";

  while (true) {
    const { done, value } = await reader.read();
    if (done) break;

    buffer += decoder.decode(value, { stream: true });
    const lines = buffer.split("\n");
    buffer = lines.pop() || "";

    for (const line of lines) {
      if (line.startsWith("data: ")) {
        try {
          yield JSON.parse(line.slice(6));
        } catch {
          // ignore parse errors
        }
      }
    }
  }
}

/**
 * Read sandbox state from file in container
 */
async function readSandboxState(
  container: ContainerStub
): Promise<SandboxState> {
  try {
    const response = await container.fetch(
      new Request("http://container/exec", {
        method: "POST",
        body: JSON.stringify({ command: `cat ${STATE_FILE}`, timeout: 5000 }),
        headers: { "Content-Type": "application/json" },
      })
    );

    let stdout = "";
    for await (const event of parseContainerSSE(response)) {
      if (event.type === "stdout" && event.data) {
        stdout += event.data;
      }
    }

    if (stdout.trim()) {
      return JSON.parse(stdout.trim()) as SandboxState;
    }
  } catch {
    // File doesn't exist or parse error
  }

  return {
    visitCount: 0,
    firstVisitTime: 0,
    lastFreshSetupTime: 0,
    lastRestoreTime: 0,
    snapshotCreatedAt: 0,
  };
}

/**
 * Write sandbox state to file in container
 */
async function writeSandboxState(
  container: ContainerStub,
  state: SandboxState
): Promise<void> {
  const json = JSON.stringify(state, null, 2);
  const escapedJson = json.replace(/'/g, "'\\''");

  await container.fetch(
    new Request("http://container/exec", {
      method: "POST",
      body: JSON.stringify({
        command: `cat > ${STATE_FILE} << 'EOFSTATE'\n${json}\nEOFSTATE`,
        timeout: 5000,
      }),
      headers: { "Content-Type": "application/json" },
    })
  );
}

/**
 * Execute command and collect result
 */
async function execCommand(
  container: ContainerStub,
  command: string,
  options?: { cwd?: string; timeout?: number }
): Promise<{ success: boolean; stdout: string; stderr: string; exitCode: number }> {
  const response = await container.fetch(
    new Request("http://container/exec", {
      method: "POST",
      body: JSON.stringify({
        command,
        cwd: options?.cwd,
        timeout: options?.timeout,
      }),
      headers: { "Content-Type": "application/json" },
    })
  );

  let stdout = "";
  let stderr = "";
  let exitCode = 0;

  for await (const event of parseContainerSSE(response)) {
    if (event.type === "stdout" && event.data) stdout += event.data;
    if (event.type === "stderr" && event.data) stderr += event.data;
    if (event.type === "complete" && event.exitCode !== undefined) exitCode = event.exitCode;
    if (event.type === "error") exitCode = 1;
  }

  return { success: exitCode === 0, stdout, stderr, exitCode };
}

/**
 * GET /setup - Clone repo, install deps, create snapshot (SSE streaming)
 */
function handleSetup(env: Env, container: ContainerStub): Response {
  const encoder = new TextEncoder();
  const stream = new TransformStream();
  const writer = stream.writable.getWriter();
  const startTime = Date.now();

  const sendEvent = async (event: SetupEvent) => {
    await writer.write(encoder.encode(`data: ${JSON.stringify(event)}\n\n`));
  };

  const log = async (level: SetupLogEvent["level"], message: string) => {
    await sendEvent({
      type: "log",
      level,
      message,
      timestamp: new Date().toISOString(),
      elapsed: Date.now() - startTime,
    });
  };

  (async () => {
    try {
      // Configure snapshots and R2
      await log("info", "Configuring snapshots...");
      await container.configureSnapshots({
        enabled: true,
        volumePath: WORKSPACE,
        autoRestoreOnWake: true,
        autoSnapshotOnSleep: true,
      });
      await container.configureR2Credentials(getR2Credentials(env));

      // Wake container
      await log("info", "Waking container...");
      await container.fetch(new Request("http://container/health"));
      await log("info", "Container ready");

      // Read existing state
      let state = await readSandboxState(container);
      const isFirstEverVisit = state.visitCount === 0;
      state.visitCount++;
      if (isFirstEverVisit) {
        state.firstVisitTime = Date.now();
      }

      await log("info", `Visit #${state.visitCount}`);

      // Check for existing snapshot
      const existingSnapshot = await env.SNAPSHOTS?.head(SNAPSHOT_KEY);

      if (existingSnapshot) {
        // Check if project already exists (auto-restored on wake)
        await log("info", "Checking for existing project...");
        const checkResult = await execCommand(
          container,
          `test -d ${PROJECT_DIR} && echo "exists"`,
          { timeout: 5000 }
        );
        const alreadyRestored = checkResult.stdout.trim() === "exists";

        if (alreadyRestored) {
          const duration = Date.now() - startTime;
          state.lastRestoreTime = duration;
          await writeSandboxState(container, state);

          await log("info", "Project restored from snapshot (auto-restore on wake)");
          await sendEvent({
            type: "complete",
            success: true,
            restored: true,
            duration,
            state,
          });
          await writer.close();
          return;
        }

        // Manual restore needed
        await log("info", "Restoring from snapshot...");
        const downloadUrl = await generatePresignedGetUrl(
          getR2Credentials(env),
          SNAPSHOT_KEY
        );

        const restoreResponse = await container.fetch(
          new Request("http://container/snapshot/restore", {
            method: "POST",
            body: JSON.stringify({
              downloadUrl,
              volumePath: WORKSPACE,
            }),
            headers: { "Content-Type": "application/json" },
          })
        );

        const restoreResult = await restoreResponse.json() as {
          success: boolean;
          filesRestored?: number;
          duration?: number;
        };

        if (restoreResult.success) {
          const duration = Date.now() - startTime;
          state = await readSandboxState(container);
          state.visitCount++;
          if (state.firstVisitTime === 0) {
            state.firstVisitTime = Date.now();
          }
          state.lastRestoreTime = duration;
          await writeSandboxState(container, state);

          await log(
            "info",
            `Restored ${restoreResult.filesRestored} files in ${restoreResult.duration}ms`
          );
          await sendEvent({
            type: "complete",
            success: true,
            restored: true,
            duration,
            state,
          });
          await writer.close();
          return;
        }

        await log("warn", "Restore failed, falling back to fresh setup");
      }

      // Fresh setup
      await log("info", "No snapshot found, performing fresh setup");

      // Clone repository
      await log("info", `Cloning ${REPO_URL}...`);
      const cloneResponse = await container.fetch(
        new Request("http://container/exec", {
          method: "POST",
          body: JSON.stringify({
            command: `git clone --progress ${REPO_URL} astro-blog-starter-template`,
            cwd: WORKSPACE,
            timeout: 120000,
          }),
          headers: { "Content-Type": "application/json" },
        })
      );

      for await (const event of parseContainerSSE(cloneResponse)) {
        if ((event.type === "stdout" || event.type === "stderr") && event.data) {
          await sendEvent({ type: "raw", data: event.data });
        }
      }
      await log("info", "Repository cloned");

      // Install dependencies
      await log("info", "Installing npm dependencies...");
      const npmResponse = await container.fetch(
        new Request("http://container/exec", {
          method: "POST",
          body: JSON.stringify({
            command: "npm install",
            cwd: PROJECT_DIR,
            timeout: 300000,
          }),
          headers: { "Content-Type": "application/json" },
        })
      );

      for await (const event of parseContainerSSE(npmResponse)) {
        if ((event.type === "stdout" || event.type === "stderr") && event.data) {
          await sendEvent({ type: "raw", data: event.data });
        }
      }
      await log("info", "Dependencies installed");

      // Update state before snapshot
      const totalDuration = Date.now() - startTime;
      state.lastFreshSetupTime = totalDuration;
      state.snapshotCreatedAt = Date.now();
      await writeSandboxState(container, state);

      // Create snapshot
      await log("info", "Creating snapshot...");
      const uploadUrl = await generatePresignedPutUrl(
        getR2Credentials(env),
        SNAPSHOT_KEY
      );

      const snapshotResponse = await container.fetch(
        new Request("http://container/snapshot/create", {
          method: "POST",
          body: JSON.stringify({
            uploadUrl,
            volumePath: WORKSPACE,
          }),
          headers: { "Content-Type": "application/json" },
        })
      );

      let snapshotFiles = 0;
      for await (const event of parseContainerSSE(snapshotResponse)) {
        if (event.type === "progress") {
          const evt = event as { type: string; phase?: string; message?: string; totalFiles?: number };
          if (evt.message) {
            await log("info", `[${evt.phase}] ${evt.message}`);
          }
          if (evt.totalFiles) {
            snapshotFiles = evt.totalFiles;
          }
        }
        if (event.type === "complete") {
          const evt = event as { type: string; totalFiles?: number };
          if (evt.totalFiles) snapshotFiles = evt.totalFiles;
        }
      }

      await container.setLastSnapshotTime(Date.now());
      await log("info", `Snapshot created with ${snapshotFiles} files`);

      await sendEvent({
        type: "complete",
        success: true,
        restored: false,
        duration: totalDuration,
        state,
      });
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      await sendEvent({ type: "error", message });
    } finally {
      await writer.close();
    }
  })();

  return new Response(stream.readable, {
    headers: {
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-cache",
      Connection: "keep-alive",
    },
  });
}

/**
 * GET /status - Check files and state
 */
async function handleStatus(
  env: Env,
  container: ContainerStub
): Promise<Response> {
  try {
    // Check for key files
    const checks = await Promise.all([
      execCommand(container, `test -f ${PROJECT_DIR}/package.json && echo "exists"`),
      execCommand(container, `test -d ${PROJECT_DIR}/node_modules && echo "exists"`),
      execCommand(container, `test -d ${PROJECT_DIR}/.git && echo "exists"`),
      execCommand(container, `ls ${PROJECT_DIR}/node_modules 2>/dev/null | wc -l`),
    ]);

    const [packageJson, nodeModules, gitDir, nodeModulesCount] = checks;
    const state = await readSandboxState(container);
    const snapshotExists = await env.SNAPSHOTS?.head(SNAPSHOT_KEY);

    return Response.json({
      sandboxId: "snapshot-demo",
      projectDir: PROJECT_DIR,
      filesExist: {
        "package.json": packageJson.stdout.includes("exists"),
        node_modules: nodeModules.stdout.includes("exists"),
        ".git": gitDir.stdout.includes("exists"),
      },
      nodeModulesPackageCount: parseInt(nodeModulesCount.stdout.trim(), 10) || 0,
      snapshotExists: !!snapshotExists,
      state,
    });
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    return Response.json({ error: message }, { status: 500 });
  }
}

/**
 * POST /sleep - Force sleep (triggers auto-snapshot)
 */
async function handleSleep(container: ContainerStub): Promise<Response> {
  try {
    const state = await readSandboxState(container);
    await writeSandboxState(container, state);
    await container.destroy();

    return Response.json({
      success: true,
      message: "Container sleeping. Next request will restore from snapshot.",
      visitCount: state.visitCount,
    });
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    return Response.json({ success: false, error: message }, { status: 500 });
  }
}

/**
 * DELETE /snapshot - Delete snapshot and reset
 */
async function handleDeleteSnapshot(
  env: Env,
  container: ContainerStub
): Promise<Response> {
  try {
    await container.destroy();
    await container.resetState();
    await env.SNAPSHOTS?.delete(SNAPSHOT_KEY);

    return Response.json({
      success: true,
      message: "Snapshot deleted and state reset",
    });
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    return Response.json({ success: false, error: message }, { status: 500 });
  }
}

/**
 * GET /run - Run npm build
 */
async function handleRun(container: ContainerStub): Promise<Response> {
  try {
    const result = await execCommand(container, "npm run build", {
      cwd: PROJECT_DIR,
      timeout: 120000,
    });

    return Response.json({
      success: result.success,
      exitCode: result.exitCode,
      stdout: result.stdout,
      stderr: result.stderr,
    });
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    return Response.json({ success: false, error: message }, { status: 500 });
  }
}

/**
 * Generate the HTML UI
 */
function getHtmlUI(): string {
  return `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Volume Snapshot Demo</title>
  <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/xterm@5.3.0/css/xterm.css" />
  <script src="https://cdn.jsdelivr.net/npm/xterm@5.3.0/lib/xterm.min.js"></script>
  <script src="https://cdn.jsdelivr.net/npm/xterm-addon-fit@0.8.0/lib/xterm-addon-fit.min.js"></script>
  <style>
    * { box-sizing: border-box; }
    body { font-family: system-ui, sans-serif; max-width: 800px; margin: 2rem auto; padding: 0 1rem; background: #111; color: #eee; }
    h1 { font-size: 1.5rem; margin-bottom: 0.5rem; }
    .subtitle { color: #888; margin-bottom: 1.5rem; }
    
    .header-info { background: #1a1a2a; border: 1px solid #333; border-radius: 6px; padding: 1rem; margin-bottom: 1.5rem; }
    .sandbox-id { font-family: monospace; font-size: 0.9rem; color: #88f; margin-bottom: 0.5rem; }
    .visit-info { display: flex; gap: 1.5rem; flex-wrap: wrap; align-items: center; }
    .visit-count { font-size: 1.5rem; font-weight: bold; color: #fff; }
    .visit-meta { font-size: 0.85rem; color: #888; }
    .status-badge { display: inline-block; padding: 0.25rem 0.75rem; border-radius: 4px; font-size: 0.85rem; font-weight: 500; }
    .status-badge.restored { background: #1a4a1a; color: #6c6; border: 1px solid #2a6a2a; }
    .status-badge.fresh { background: #4a3a1a; color: #ca6; border: 1px solid #6a5a2a; }
    
    .timing-compare { display: flex; gap: 1rem; margin-top: 0.75rem; flex-wrap: wrap; }
    .timing-item { font-size: 0.85rem; padding: 0.25rem 0.5rem; background: #222; border-radius: 4px; }
    .timing-item.highlight { background: #1a3a1a; color: #6c6; }
    .timing-speedup { color: #6c6; font-weight: bold; }
    
    .buttons { display: flex; gap: 0.5rem; flex-wrap: wrap; margin-bottom: 1rem; }
    button { padding: 0.5rem 1rem; border: 1px solid #444; background: #222; color: #eee; cursor: pointer; border-radius: 4px; }
    button:hover:not(:disabled) { background: #333; }
    button:disabled { opacity: 0.5; cursor: not-allowed; }
    button.primary { background: #234; border-color: #345; }
    button.primary:hover:not(:disabled) { background: #345; }
    button.warning { border-color: #653; }
    button.warning:hover:not(:disabled) { background: #432; }
    button.danger { border-color: #633; }
    button.danger:hover:not(:disabled) { background: #422; }
    
    .terminal-container { height: 400px; border: 1px solid #333; border-radius: 4px; margin-bottom: 1rem; overflow: hidden; }
    
    .timing { font-size: 1.25rem; margin-bottom: 1rem; padding: 0.75rem; background: #1a2a1a; border: 1px solid #2a4a2a; border-radius: 4px; }
    .timing.restored { background: #1a3a1a; border-color: #2a5a2a; }
    .timing.fresh { background: #2a2a1a; border-color: #4a4a2a; }
    
    .status { display: flex; gap: 1rem; flex-wrap: wrap; margin-bottom: 1rem; }
    .status-item { padding: 0.25rem 0.5rem; background: #222; border-radius: 4px; }
    .status-item.ok { color: #6c6; }
    .status-item.missing { color: #c66; }
    
    .hidden { display: none; }
  </style>
</head>
<body>
  <h1>Volume Snapshot Demo</h1>
  <p class="subtitle">See how snapshots restore container state in seconds instead of minutes</p>
  
  <div id="header-info" class="header-info hidden">
    <div class="sandbox-id">Container: <strong>snapshot-demo</strong></div>
    <div class="visit-info">
      <span class="visit-count" id="visit-count">Visit #1</span>
      <span id="status-badge" class="status-badge"></span>
      <span class="visit-meta" id="first-visit"></span>
    </div>
    <div class="timing-compare" id="timing-compare"></div>
  </div>
  
  <div class="buttons">
    <button id="btn-setup" class="primary">Run Setup</button>
    <button id="btn-sleep" class="warning">Force Sleep</button>
    <button id="btn-status">Check Status</button>
    <button id="btn-build">Run Build</button>
    <button id="btn-reset" class="danger">Reset</button>
  </div>
  
  <div id="timing" class="timing hidden"></div>
  <div id="status" class="status hidden"></div>
  <div id="terminal-container" class="terminal-container"></div>

  <script>
    const term = new Terminal({
      theme: { background: '#1a1a1a', foreground: '#eee', cursor: '#eee', green: '#6c6', yellow: '#ca6', red: '#f66', brightBlack: '#888' },
      fontSize: 14, fontFamily: 'monospace', cursorBlink: false, disableStdin: true, convertEol: true
    });
    const fitAddon = new FitAddon.FitAddon();
    term.loadAddon(fitAddon);
    term.open(document.getElementById('terminal-container'));
    fitAddon.fit();
    window.addEventListener('resize', () => fitAddon.fit());

    const timing = document.getElementById('timing');
    const status = document.getElementById('status');
    const headerInfo = document.getElementById('header-info');
    const visitCountEl = document.getElementById('visit-count');
    const statusBadge = document.getElementById('status-badge');
    const firstVisitEl = document.getElementById('first-visit');
    const timingCompare = document.getElementById('timing-compare');
    const btnSetup = document.getElementById('btn-setup');
    const btnSleep = document.getElementById('btn-sleep');
    const btnStatus = document.getElementById('btn-status');
    const btnBuild = document.getElementById('btn-build');
    const btnReset = document.getElementById('btn-reset');

    function clearLog() { term.clear(); timing.classList.add('hidden'); timing.className = 'timing hidden'; }
    function appendLog(msg, className) {
      if (className === 'error') term.writeln('\\x1b[31m' + msg + '\\x1b[0m');
      else if (className === 'success') term.writeln('\\x1b[32m' + msg + '\\x1b[0m');
      else term.writeln(msg);
    }
    function writeRaw(data) { term.write(data); }
    function setButtons(enabled) { [btnSetup, btnSleep, btnStatus, btnBuild, btnReset].forEach(b => b.disabled = !enabled); }
    function formatTime(ms) { return ms >= 1000 ? (ms / 1000).toFixed(1) + 's' : ms + 'ms'; }
    function formatDate(ts) { return ts ? new Date(ts).toLocaleString() : ''; }

    function appendLogEvent(level, message, elapsed, timestamp) {
      const elapsedSec = (elapsed / 1000).toFixed(1);
      const time = new Date(timestamp).toLocaleTimeString('en-US', { hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit' });
      const colors = { debug: '\\x1b[90m', info: '\\x1b[32m', warn: '\\x1b[33m', error: '\\x1b[31m' };
      const reset = '\\x1b[0m';
      const color = colors[level] || '';
      term.writeln('\\x1b[90m+' + elapsedSec + 's ' + time + reset + ' ' + color + '[' + level.toUpperCase() + ']' + reset + ' ' + message);
    }

    function updateHeaderInfo(state, restored) {
      if (!state) return;
      headerInfo.classList.remove('hidden');
      visitCountEl.textContent = 'Visit #' + state.visitCount;
      statusBadge.textContent = restored ? 'RESTORED FROM SNAPSHOT' : 'FRESH SETUP';
      statusBadge.className = 'status-badge ' + (restored ? 'restored' : 'fresh');
      if (state.firstVisitTime) firstVisitEl.textContent = 'First visit: ' + formatDate(state.firstVisitTime);
      
      timingCompare.innerHTML = '';
      if (state.lastFreshSetupTime > 0) {
        const freshItem = document.createElement('span');
        freshItem.className = 'timing-item';
        freshItem.textContent = 'Fresh setup: ' + formatTime(state.lastFreshSetupTime);
        timingCompare.appendChild(freshItem);
      }
      if (state.lastRestoreTime > 0) {
        const restoreItem = document.createElement('span');
        restoreItem.className = 'timing-item highlight';
        restoreItem.textContent = 'Last restore: ' + formatTime(state.lastRestoreTime);
        timingCompare.appendChild(restoreItem);
        if (state.lastFreshSetupTime > 0) {
          const speedup = (state.lastFreshSetupTime / state.lastRestoreTime).toFixed(1);
          const speedupItem = document.createElement('span');
          speedupItem.className = 'timing-speedup';
          speedupItem.textContent = speedup + 'x faster!';
          timingCompare.appendChild(speedupItem);
        }
      }
      if (state.snapshotCreatedAt) {
        const snapItem = document.createElement('span');
        snapItem.className = 'timing-item';
        snapItem.textContent = 'Snapshot: ' + formatDate(state.snapshotCreatedAt);
        timingCompare.appendChild(snapItem);
      }
    }

    function runSetup() {
      clearLog(); setButtons(false); appendLog('Starting setup...');
      const start = performance.now();
      const eventSource = new EventSource('/setup');
      eventSource.onmessage = (event) => {
        const data = JSON.parse(event.data);
        if (data.type === 'raw') writeRaw(data.data);
        else if (data.type === 'log') appendLogEvent(data.level, data.message, data.elapsed, data.timestamp);
        else if (data.type === 'complete') {
          const clientTime = performance.now() - start;
          appendLog('');
          updateHeaderInfo(data.state, data.restored);
          if (data.restored) {
            appendLog('Restored from snapshot', 'success');
            timing.textContent = formatTime(clientTime) + ' (restored from snapshot)';
            timing.className = 'timing restored';
          } else {
            appendLog('Fresh setup complete, snapshot created', 'success');
            timing.textContent = formatTime(clientTime) + ' (fresh setup)';
            timing.className = 'timing fresh';
          }
          timing.classList.remove('hidden');
          eventSource.close(); setButtons(true);
        } else if (data.type === 'error') {
          appendLog('Error: ' + data.message, 'error');
          eventSource.close(); setButtons(true);
        }
      };
      eventSource.onerror = () => { appendLog('Connection lost', 'error'); eventSource.close(); setButtons(true); };
    }

    async function forceSleep() {
      if (!confirm('Put container to sleep? Click "Run Setup" after to see fast restore.')) return;
      clearLog(); setButtons(false); appendLog('Putting container to sleep...');
      try {
        const res = await fetch('/sleep', { method: 'POST' });
        const data = await res.json();
        if (data.success) {
          appendLog(''); appendLog('Container is now sleeping', 'success'); appendLog('');
          appendLog('Click "Run Setup" to wake and restore from snapshot.');
        } else appendLog('Sleep failed: ' + data.error, 'error');
      } catch (err) { appendLog('Request failed: ' + err.message, 'error'); }
      setButtons(true);
    }

    async function checkStatus() {
      clearLog(); setButtons(false); appendLog('Checking status...');
      try {
        const res = await fetch('/status');
        const data = await res.json();
        if (data.error) { appendLog('Error: ' + data.error, 'error'); }
        else {
          if (data.state && data.state.visitCount > 0) updateHeaderInfo(data.state, data.state.lastRestoreTime > 0);
          status.innerHTML = '';
          const files = data.filesExist || {};
          Object.entries(files).forEach(([name, exists]) => {
            const item = document.createElement('span');
            item.className = 'status-item ' + (exists ? 'ok' : 'missing');
            item.textContent = (exists ? '' : 'x ') + name;
            status.appendChild(item);
          });
          if (data.nodeModulesPackageCount > 0) {
            const item = document.createElement('span');
            item.className = 'status-item ok';
            item.textContent = data.nodeModulesPackageCount + ' packages';
            status.appendChild(item);
          }
          status.classList.remove('hidden');
          appendLog(''); appendLog('Container ID: ' + data.sandboxId);
          appendLog('Project dir: ' + data.projectDir);
          appendLog('Snapshot exists: ' + (data.snapshotExists ? 'Yes' : 'No'));
          if (data.state && data.state.visitCount > 0) {
            appendLog(''); appendLog('Persistent State:');
            appendLog('  Visit count: ' + data.state.visitCount);
            if (data.state.firstVisitTime) appendLog('  First visit: ' + formatDate(data.state.firstVisitTime));
            if (data.state.lastFreshSetupTime) appendLog('  Last fresh setup: ' + formatTime(data.state.lastFreshSetupTime));
            if (data.state.lastRestoreTime) appendLog('  Last restore: ' + formatTime(data.state.lastRestoreTime));
          }
        }
      } catch (err) { appendLog('Request failed: ' + err.message, 'error'); }
      setButtons(true);
    }

    async function runBuild() {
      clearLog(); setButtons(false); appendLog('Running npm build...');
      const start = performance.now();
      try {
        const res = await fetch('/run');
        const data = await res.json();
        const clientTime = performance.now() - start;
        if (data.success) {
          appendLog('Build succeeded in ' + formatTime(clientTime), 'success');
          if (data.stdout) { appendLog(''); appendLog('Output:'); appendLog(data.stdout); }
        } else {
          appendLog('Build failed', 'error');
          if (data.stderr) appendLog(data.stderr, 'error');
          if (data.error) appendLog(data.error, 'error');
        }
      } catch (err) { appendLog('Request failed: ' + err.message, 'error'); }
      setButtons(true);
    }

    async function resetSnapshot() {
      if (!confirm('Delete snapshot and start fresh?')) return;
      clearLog(); setButtons(false); headerInfo.classList.add('hidden');
      appendLog('Deleting snapshot...');
      try {
        const delRes = await fetch('/snapshot', { method: 'DELETE' });
        const delData = await delRes.json();
        if (delData.success) {
          appendLog('Snapshot deleted'); appendLog(''); appendLog('Running fresh setup...');
          runSetup();
        } else { appendLog('Delete failed: ' + delData.error, 'error'); setButtons(true); }
      } catch (err) { appendLog('Request failed: ' + err.message, 'error'); setButtons(true); }
    }

    btnSetup.addEventListener('click', runSetup);
    btnSleep.addEventListener('click', forceSleep);
    btnStatus.addEventListener('click', checkStatus);
    btnBuild.addEventListener('click', runBuild);
    btnReset.addEventListener('click', resetSnapshot);
  </script>
</body>
</html>`;
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);
    const container = getContainer(env.MY_CONTAINER, "snapshot-demo");

    // Route: HTML UI
    if (url.pathname === "/" && request.method === "GET") {
      return new Response(getHtmlUI(), {
        headers: { "Content-Type": "text/html" },
      });
    }

    // Route: Setup with SSE streaming
    if (url.pathname === "/setup" && request.method === "GET") {
      return handleSetup(env, container);
    }

    // Route: Status check
    if (url.pathname === "/status" && request.method === "GET") {
      return handleStatus(env, container);
    }

    // Route: Force sleep
    if (url.pathname === "/sleep" && request.method === "POST") {
      return handleSleep(container);
    }

    // Route: Delete snapshot
    if (url.pathname === "/snapshot" && request.method === "DELETE") {
      return handleDeleteSnapshot(env, container);
    }

    // Route: Run build
    if (url.pathname === "/run" && request.method === "GET") {
      return handleRun(container);
    }

    // Route: Execute command (API)
    if (url.pathname === "/api/exec" && request.method === "POST") {
      return container.fetch(
        new Request("http://container/exec", {
          method: "POST",
          body: request.body,
          headers: { "Content-Type": "application/json" },
        })
      );
    }

    // Route: Manual snapshot create (API)
    if (url.pathname === "/api/snapshot" && request.method === "POST") {
      const uploadUrl = await generatePresignedPutUrl(
        getR2Credentials(env),
        SNAPSHOT_KEY
      );
      return container.fetch(
        new Request("http://container/snapshot/create", {
          method: "POST",
          body: JSON.stringify({ uploadUrl, volumePath: WORKSPACE }),
          headers: { "Content-Type": "application/json" },
        })
      );
    }

    // Route: Manual restore (API)
    if (url.pathname === "/api/restore" && request.method === "POST") {
      const downloadUrl = await generatePresignedGetUrl(
        getR2Credentials(env),
        SNAPSHOT_KEY
      );
      return container.fetch(
        new Request("http://container/snapshot/restore", {
          method: "POST",
          body: JSON.stringify({ downloadUrl, volumePath: WORKSPACE }),
          headers: { "Content-Type": "application/json" },
        })
      );
    }

    // Route: Health check (API)
    if (url.pathname === "/api/health") {
      return container.fetch(new Request("http://container/health"));
    }

    return new Response("Not found", { status: 404 });
  },
};
