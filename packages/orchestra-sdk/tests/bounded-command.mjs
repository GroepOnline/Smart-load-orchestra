import { spawn } from "node:child_process";

const DEFAULT_KILL_GRACE_MS = 2_000;
const DEFAULT_KILL_REAP_TIMEOUT_MS = 2_000;
const KILL_REAP_POLL_MS = 10;

const activeProcessGroups = new Set();

export function killProcessGroup(pid, signal) {
  if (!pid) return false;
  try {
    process.kill(-pid, signal);
    return true;
  } catch (err) {
    if (err && err.code === "ESRCH") return false;
    throw err;
  }
}

async function waitForProcessGroupExit(pgid, timeoutMs = DEFAULT_KILL_REAP_TIMEOUT_MS) {
  if (!pgid) return;
  if (!killProcessGroup(pgid, "SIGKILL")) return;
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, KILL_REAP_POLL_MS));
    if (!killProcessGroup(pgid, "SIGKILL")) return;
  }
}

for (const sig of ["SIGINT", "SIGTERM"]) {
  process.once(sig, () => {
    for (const pid of activeProcessGroups) {
      killProcessGroup(pid, "SIGKILL");
    }
    activeProcessGroups.clear();
    process.kill(process.pid, sig);
  });
}

export function runBoundedCommand(
  command,
  args,
  { cwd, env, timeoutMs, killGraceMs = DEFAULT_KILL_GRACE_MS, killReapTimeoutMs = DEFAULT_KILL_REAP_TIMEOUT_MS },
) {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, {
      cwd,
      env,
      detached: true,
      stdio: ["ignore", "pipe", "pipe"],
    });
    const pgid = child.pid;
    if (pgid) activeProcessGroups.add(pgid);

    let stdout = "";
    let stderr = "";
    let timedOut = false;
    let settled = false;
    let killEscalationTimer = null;

    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk) => {
      stdout += chunk;
    });
    child.stderr.on("data", (chunk) => {
      stderr += chunk;
    });

    const timeoutTimer = setTimeout(() => {
      timedOut = true;
      killProcessGroup(pgid, "SIGTERM");
      killEscalationTimer = setTimeout(() => {
        killProcessGroup(pgid, "SIGKILL");
      }, killGraceMs);
      killEscalationTimer.unref();
    }, timeoutMs);
    timeoutTimer.unref();

    const finish = async (onDone) => {
      if (settled) return;
      settled = true;
      clearTimeout(timeoutTimer);
      if (killEscalationTimer) clearTimeout(killEscalationTimer);
      try {
        if (pgid) {
          await waitForProcessGroupExit(pgid, killReapTimeoutMs);
        }
      } finally {
        if (pgid) activeProcessGroups.delete(pgid);
      }
      onDone();
    };

    child.on("error", (err) => {
      void finish(() => reject(err));
    });

    child.on("close", (status, signal) => {
      void finish(() => {
        if (timedOut) {
          reject(
            new Error(
              `${command} timed out after ${timeoutMs}ms (signal=${signal ?? "none"})\nstdout: ${stdout.slice(-500)}\nstderr: ${stderr.slice(-500)}`,
            ),
          );
          return;
        }
        resolve({ status, signal, stdout, stderr });
      });
    });
  });
}
