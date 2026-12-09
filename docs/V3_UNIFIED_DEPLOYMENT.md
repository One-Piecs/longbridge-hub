# Unified V3 integration candidate (not production)
Parents: factor export ebbd1f89b9ce9360b59e12730cd814dc45bafc59, isolated deployment 00f9ba91e1d9582d9135480eb89290924e8d659b.
Both histories are retained. No release, provider request, or default-route change.
 
- Persistent history retains /v3/capabilities (protocol 3). The live deployment
  wrapper is separately authenticated at /v3/deployment-capabilities
  (lbh.capabilities.v1). Old deployment preflight consumers need to switch paths.
- Registered factors are advertised only when the persistent registry was
  successfully mounted. The limits describe routes, not actual data readiness.
- Managed config accepts and clears the factor and quote policy keys explicitly;
  both doctor and live startup validate quote policy before provider work.
- Existing offline backup/restore and installer acceptance is market.db-only;
  factors.db lifecycle, secure adoption, schema/owner migration, native desktop
  acceptance, actual factor authority, and continuous bar acquisition remain
  release blockers. Do not deploy this candidate to production or treat the old
  market-only backup as a complete recovery point.
- Managed Linux paired upgrades support exact market V6 and factor V1 only,
  with explicit declarations on both binaries and verified paired backups.
  Cross-schema migration and automatic data restore remain blocked.
- Both existing development CI workflows include this branch; native macOS is
  still reserved for release validation. OpenBar wire repinning is a separate gate.
