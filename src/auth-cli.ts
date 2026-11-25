import os from 'node:os';
import { Config, OAuth, QuoteContext } from 'longbridge';
import { loadConfig, resolveOAuthTokenPath, saveOAuthClientId } from './config.js';
import { buildSdkExtraParams } from './upstream-longbridge.js';

const OAUTH_REGISTER_URL = 'https://openapi.longbridge.com/oauth2/register';

async function registerOAuthClient(callbackPort: number): Promise<string> {
  const response = await fetch(OAUTH_REGISTER_URL, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      client_name: `longbridge-hub (${os.hostname()})`,
      redirect_uris: [`http://localhost:${callbackPort}/callback`],
      grant_types: ['authorization_code', 'refresh_token'],
    }),
  });
  if (!response.ok) {
    const body = await response.text();
    throw new Error(`OAuth client registration failed (${response.status}): ${body}`);
  }
  const data = (await response.json()) as { client_id?: string };
  if (!data.client_id) {
    throw new Error('OAuth registration response missing client_id');
  }
  return data.client_id;
}

async function main(): Promise<void> {
  const config = loadConfig();
  let clientId = config.oauthClientId;

  if (!clientId) {
    console.log(`[longbridge-hub:auth] Registering new OAuth 2.0 client (callback port ${config.oauthCallbackPort})...`);
    clientId = await registerOAuthClient(config.oauthCallbackPort);
    saveOAuthClientId(config.oauthConfigPath, clientId);
    console.log(`[longbridge-hub:auth] Saved client_id=${clientId} to ${config.oauthConfigPath}`);
  } else {
    console.log(`[longbridge-hub:auth] Using existing OAuth client_id=${clientId}`);
  }

  const oauth = await OAuth.build(
    clientId,
    (err, url) => {
      if (err) {
        console.error('[longbridge-hub:auth] OAuth URL generation error:', err);
        return;
      }
      console.log('');
      console.log('=== Open this URL in your browser to authorize longbridge-hub ===');
      console.log(url);
      console.log('');
      if (process.platform === 'linux') {
        const port = config.oauthCallbackPort;
        console.log(
          `If running on a headless remote host, forward the callback port from your laptop:\n  ssh -L ${port}:127.0.0.1:${port} ${os.userInfo().username}@${os.hostname()}`,
        );
        console.log('');
      }
    },
    config.oauthCallbackPort,
  );

  const sdkConfig = Config.fromOAuth(oauth, buildSdkExtraParams(config));
  const ctx = await Promise.resolve(QuoteContext.new(sdkConfig));
  const [memberId, quoteLevel, packages] = await Promise.all([
    ctx.memberId(),
    ctx.quoteLevel(),
    ctx.quotePackageDetails(),
  ]);

  console.log(`[longbridge-hub:auth] Authorization verified!`);
  console.log(`  Token Path : ${resolveOAuthTokenPath(clientId)}`);
  console.log(`  Member ID  : ${memberId}`);
  console.log(`  Quote Level: ${quoteLevel}`);
  console.log('  Activated Quote Packages:');
  for (const pkg of packages) {
    console.log(`    - ${pkg.key} (${pkg.name}) expires ${pkg.endAt.toISOString()}`);
  }

  process.exit(0);
}

main().catch((err) => {
  console.error('[longbridge-hub:auth] Failed:', err);
  process.exit(1);
});
