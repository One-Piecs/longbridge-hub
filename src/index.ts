import { loadConfig } from './config.js';
import { MarketGateway } from './gateway.js';
import { HubServer } from './server.js';
import { LongbridgeUpstream } from './upstream-longbridge.js';

async function main(): Promise<void> {
  const config = loadConfig();
  const upstream = new LongbridgeUpstream(config);
  const meta = await upstream.init();

  const gateway = new MarketGateway({ upstream, config });
  const server = new HubServer({ gateway, config });
  const addresses = await server.start();

  const listening = addresses.map((a) => `http://${a.host}:${a.port}`).join(', ');
  console.log(`[longbridge-hub] Listening on ${listening}`);
  if (meta.ready) {
    console.log(
      `[longbridge-hub] Connected (${meta.authMode}) memberId=${meta.memberId} quoteLevel=${meta.quoteLevel} packages=${meta.packages.length}`,
    );
  } else {
    console.warn(`[longbridge-hub] Started in degraded mode (${meta.status}): ${meta.reason}`);
  }

  let shuttingDown = false;
  const shutdown = async (signal: string) => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`[longbridge-hub] Received ${signal}, shutting down...`);
    await server.stop();
    process.exit(0);
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
}

main().catch((err) => {
  console.error('[longbridge-hub] Fatal startup error:', err);
  process.exit(1);
});
