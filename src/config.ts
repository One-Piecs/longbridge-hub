import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

export interface HubConfig {
  hosts: string[];
  port: number;
  apiToken: string | undefined;
  ratePerSec: number;
  rateBurst: number;
  maxConcurrent: number;
  maxQueue: number;
  maxSubscriptions: number;
  unsubGraceMs: number;
  quoteTtlMs: number;
  staticTtlMs: number;
  authMode: 'auto' | 'oauth' | 'apikey';
  oauthConfigPath: string;
  oauthClientId: string | undefined;
  oauthCallbackPort: number;
  appKey: string | undefined;
  appSecret: string | undefined;
  accessToken: string | undefined;
  pushCandlestickMode: 'realtime' | 'confirmed';
  language: 'zh-CN' | 'zh-HK' | 'en';
}

function readInt(env: NodeJS.ProcessEnv, name: string, fallback: number, min: number, max: number): number {
  const raw = env[name];
  if (!raw || !raw.trim()) return fallback;
  const parsed = Number(raw);
  if (!Number.isInteger(parsed) || parsed < min || parsed > max) {
    throw new Error(`Invalid environment variable ${name}=${raw} (expected ${min}..${max})`);
  }
  return parsed;
}

function readNumber(env: NodeJS.ProcessEnv, name: string, fallback: number, min: number, max: number): number {
  const raw = env[name];
  if (!raw || !raw.trim()) return fallback;
  const parsed = Number(raw);
  if (!Number.isFinite(parsed) || parsed < min || parsed > max) {
    throw new Error(`Invalid environment variable ${name}=${raw} (expected ${min}..${max})`);
  }
  return parsed;
}

function parseHosts(raw: string | undefined): string[] {
  if (!raw || !raw.trim()) return ['127.0.0.1'];
  const seen = new Set<string>();
  for (const part of raw.split(',')) {
    const trimmed = part.trim();
    if (trimmed) seen.add(trimmed);
  }
  return seen.size > 0 ? [...seen] : ['127.0.0.1'];
}

export function resolveOAuthTokenPath(clientId: string, homeDir = os.homedir()): string {
  return path.join(homeDir, '.longbridge', 'openapi', 'tokens', clientId);
}

export function readSavedOAuthClientId(oauthConfigPath: string): string | undefined {
  try {
    if (!fs.existsSync(oauthConfigPath)) return undefined;
    const data = JSON.parse(fs.readFileSync(oauthConfigPath, 'utf8')) as { clientId?: unknown };
    return typeof data.clientId === 'string' && data.clientId.trim() ? data.clientId.trim() : undefined;
  } catch {
    return undefined;
  }
}

export function saveOAuthClientId(oauthConfigPath: string, clientId: string): void {
  const dir = path.dirname(oauthConfigPath);
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  fs.writeFileSync(
    oauthConfigPath,
    JSON.stringify({ clientId, savedAt: new Date().toISOString() }, null, 2) + '\n',
    { mode: 0o600 },
  );
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): HubConfig {
  const defaultOAuthConfigPath = path.join(os.homedir(), '.config', 'longbridge-hub', 'oauth.json');
  const oauthConfigPath = env.LB_HUB_OAUTH_CONFIG_PATH?.trim() || defaultOAuthConfigPath;
  const envClientId = env.LONGBRIDGE_OAUTH_CLIENT_ID?.trim() || undefined;
  const oauthClientId = envClientId ?? readSavedOAuthClientId(oauthConfigPath);

  const authModeRaw = (env.LB_HUB_AUTH_MODE?.trim().toLowerCase() || 'auto');
  if (authModeRaw !== 'auto' && authModeRaw !== 'oauth' && authModeRaw !== 'apikey') {
    throw new Error(`Invalid LB_HUB_AUTH_MODE="${authModeRaw}" (use auto, oauth, or apikey)`);
  }

  const pushModeRaw = (env.LONGBRIDGE_PUSH_CANDLESTICK_MODE?.trim().toLowerCase() || 'realtime');
  const pushCandlestickMode = pushModeRaw === 'confirmed' ? 'confirmed' : 'realtime';

  const langRaw = env.LONGBRIDGE_LANGUAGE?.trim() || 'zh-CN';
  const language: HubConfig['language'] =
    langRaw === 'en' ? 'en' : langRaw === 'zh-HK' ? 'zh-HK' : 'zh-CN';

  return {
    hosts: parseHosts(env.LB_HUB_HOSTS),
    port: readInt(env, 'LB_HUB_PORT', 44130, 1024, 65535),
    apiToken: env.LB_HUB_API_TOKEN?.trim() || undefined,
    ratePerSec: readNumber(env, 'LB_HUB_RATE_PER_SEC', 6, 0.5, 50),
    rateBurst: readInt(env, 'LB_HUB_RATE_BURST', 6, 1, 50),
    maxConcurrent: readInt(env, 'LB_HUB_MAX_CONCURRENT', 3, 1, 10),
    maxQueue: readInt(env, 'LB_HUB_MAX_QUEUE', 200, 1, 5000),
    maxSubscriptions: readInt(env, 'LB_HUB_MAX_SUBSCRIPTIONS', 480, 1, 500),
    unsubGraceMs: readInt(env, 'LB_HUB_UNSUB_GRACE_MS', 60_000, 0, 3_600_000),
    quoteTtlMs: readInt(env, 'LB_HUB_QUOTE_TTL_MS', 2_500, 100, 60_000),
    staticTtlMs: readInt(env, 'LB_HUB_STATIC_TTL_MS', 86_400_000, 1_000, 604_800_000),
    authMode: authModeRaw,
    oauthConfigPath,
    oauthClientId,
    oauthCallbackPort: readInt(env, 'LONGBRIDGE_OAUTH_CALLBACK_PORT', 60355, 1024, 65535),
    appKey: env.LONGBRIDGE_APP_KEY?.trim() || undefined,
    appSecret: env.LONGBRIDGE_APP_SECRET?.trim() || undefined,
    accessToken: env.LONGBRIDGE_ACCESS_TOKEN?.trim() || undefined,
    pushCandlestickMode,
    language,
  };
}
