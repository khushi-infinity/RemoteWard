const LEVELS = { debug: 10, info: 20, warn: 30, error: 40, silent: 100 };

function serializeError(value) {
  if (value instanceof Error) {
    return { name: value.name, message: value.message, stack: value.stack, code: value.code };
  }
  return value;
}

function normalize(fields = {}) {
  const out = {};
  for (const [key, value] of Object.entries(fields)) {
    out[key] = serializeError(value);
  }
  return out;
}

/**
 * Minimal structured (JSON) logger: one line per event, ready for
 * `kubectl logs` / CloudWatch / any log shipper. No runtime dependencies.
 */
export function createLogger({ service = 'app', level = process.env.LOG_LEVEL || 'info', bindings = {} } = {}) {
  const threshold = LEVELS[level] ?? LEVELS.info;

  const write = (lvl, message, fields) => {
    if (LEVELS[lvl] < threshold) return;
    const line = JSON.stringify({
      ts: new Date().toISOString(),
      level: lvl,
      service,
      msg: message,
      ...normalize(bindings),
      ...normalize(fields),
    });
    (lvl === 'error' ? process.stderr : process.stdout).write(`${line}\n`);
  };

  return {
    level,
    debug: (msg, fields) => write('debug', msg, fields),
    info: (msg, fields) => write('info', msg, fields),
    warn: (msg, fields) => write('warn', msg, fields),
    error: (msg, fields) => write('error', msg, fields),
    child: (extra) => createLogger({ service, level, bindings: { ...bindings, ...extra } }),
  };
}
