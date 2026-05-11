const http = require('http');

// Web3 v4 returns structural call results as Result objects —
// array-like with both numeric AND named keys simultaneously.
// Standard JSON.stringify sees an "array" and drops named keys.
// This recursively converts such structures to plain objects preserving both.
function toSerializable(value) {
  if (value === null || value === undefined) return value;
  if (typeof value === 'bigint') return value.toString();
  if (typeof value !== 'object') return value;

  if (Array.isArray(value)) {
    const namedKeys = Object.keys(value).filter(k => !/^\d+$/.test(k) && k !== 'length');
    if (namedKeys.length === 0) {
      return value.map(toSerializable);
    }
    const obj = {};
    for (let i = 0; i < value.length; i++) {
      obj[i] = toSerializable(value[i]);
    }
    for (const k of namedKeys) {
      obj[k] = toSerializable(value[k]);
    }
    return obj;
  }

  const out = {};
  for (const k of Object.keys(value)) {
    out[k] = toSerializable(value[k]);
  }
  return out;
}

class HealthServer {
  constructor(port, getHealthStatus, getWatchedContracts, getContractTransactions, getContractEvents, renewContractCache, triggerResync, web3, redisClient, contracts, settings = {}, watchedAddresses = new Map()) {
    this.port = port;
    this.getHealthStatus = getHealthStatus;
    this.getWatchedContracts = getWatchedContracts;
    this.getContractTransactions = getContractTransactions;
    this.getContractEvents = getContractEvents;
    this.renewContractCache = renewContractCache;
    this.triggerResync = triggerResync;
    this.web3 = web3;
    this.redisClient = redisClient;
    this.contracts = contracts;
    this.watchedAddresses = watchedAddresses;
    this.server = null;
    this.cacheTTL = settings.cacheTTL !== undefined ? settings.cacheTTL : 0;
    this._cachedRedisStats = null;
    this._redisStatsTimer = null;
    console.log(`HealthServer: cacheTTL = ${this.cacheTTL}`);
  }

  _startRedisStatsPoller() {
    const poll = async () => {
      if (!this.redisClient || !this.redisClient.isReady) return;
      try {
        const info = await this.redisClient.info('stats');
        let hits = 0, misses = 0;
        for (const line of info.split('\n')) {
          if (line.startsWith('keyspace_hits:')) hits = parseInt(line.split(':')[1]);
          else if (line.startsWith('keyspace_misses:')) misses = parseInt(line.split(':')[1]);
        }
        const total = hits + misses;
        this._cachedRedisStats = { hits, misses, total, hitRate: `${total > 0 ? ((hits / total) * 100).toFixed(2) : '0.00'}%` };
      } catch (e) {
        this._cachedRedisStats = { error: e.message };
      }
    };
    poll();
    this._redisStatsTimer = setInterval(poll, 10000);
  }

  async _scanKeys(pattern) {
    const keys = [];
    let cursor = 0;
    do {
      const r = await this.redisClient.scan(cursor, { MATCH: pattern, COUNT: 200 });
      cursor = r.cursor;
      keys.push(...r.keys);
    } while (cursor !== 0);
    return keys;
  }

  async handleRequest(req, res) {
    try {
      const url = new URL(req.url, `http://${req.headers.host}`);
      const pathname = url.pathname;

      console.log(`[${req.method}] ${pathname}`);

      if (pathname === '/health') {
        const health = this.getHealthStatus();
        health.cache = this._cachedRedisStats
          || (this.redisClient && this.redisClient.isReady ? { status: 'warming up' } : { error: 'redis not ready' });
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify(health));
        return;
      }

      if (pathname === '/ready') {
        const redisReady = !!(this.redisClient && this.redisClient.isReady);
        const payload = {
          ready: redisReady,
          redis: redisReady ? 'ready' : 'not_ready',
          timestamp: new Date().toISOString(),
        };
        res.writeHead(redisReady ? 200 : 503, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify(payload));
        return;
      }

      if (pathname === '/api/contracts') {
        const contracts = await this.getWatchedContracts();
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ contracts }));
        return;
      }

      if (pathname.startsWith('/api/transactions/')) {
        const contractAddress = pathname.split('/api/transactions/')[1];
        if (!contractAddress) {
          res.writeHead(400, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Contract address required' }));
          return;
        }

        const page = parseInt(url.searchParams.get('page') || '1');
        const limit = parseInt(url.searchParams.get('limit') || '25');
        const allowedLimits = [10, 25, 50, 100];
        const validLimit = allowedLimits.includes(limit) ? limit : 25;

        const result = await this.getContractTransactions(contractAddress.toLowerCase(), { page, limit: validLimit });
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ address: contractAddress, ...result }));
        return;
      }

      if (pathname.startsWith('/api/events/')) {
        const contractAddress = pathname.split('/api/events/')[1];
        if (!contractAddress) {
          res.writeHead(400, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Contract address required' }));
          return;
        }

        const eventName = url.searchParams.get('event') || null;
        const page = parseInt(url.searchParams.get('page') || '1');
        const limit = parseInt(url.searchParams.get('limit') || '25');
        const allowedLimits = [10, 25, 50, 100];
        const validLimit = allowedLimits.includes(limit) ? limit : 25;

        const result = await this.getContractEvents(contractAddress.toLowerCase(), eventName, { page, limit: validLimit });
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ address: contractAddress, eventName: eventName || 'all', ...result }));
        return;
      }

      if (pathname.startsWith('/api/renewCache/')) {
        if (req.method !== 'POST') {
          res.writeHead(405, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Method Not Allowed. Use POST.' }));
          return;
        }

        const contractName = pathname.split('/api/renewCache/')[1];
        if (!contractName) {
          res.writeHead(400, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Contract name/address required' }));
          return;
        }

        try {
          const result = await this.renewContractCache(contractName);
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify(result));
        } catch (error) {
          res.writeHead(404, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: error.message }));
        }
        return;
      }

      // POST /api/invalidateCache/:contractKey — clear blockpulse call cache + user-configured keys
      if (pathname.startsWith('/api/invalidateCache/')) {
        if (req.method !== 'POST') {
          res.writeHead(405, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Method Not Allowed. Use POST.' }));
          return;
        }
        const contractKey = decodeURIComponent(pathname.split('/api/invalidateCache/')[1] || '');
        if (!contractKey) {
          res.writeHead(400, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Contract key required' }));
          return;
        }
        try {
          const toDelete = [];

          // Internal blockpulse call cache
          const callKeys = await this._scanKeys(`blockpulse:call:${contractKey}:*`);
          toDelete.push(...callKeys);

          // User-configured cache key patterns for this contract
          const contractInfo = [...this.watchedAddresses.values()].find(c => c.name === contractKey);
          if (contractInfo?.cacheKeys?.length > 0) {
            for (const pattern of contractInfo.cacheKeys) {
              const keys = await this._scanKeys(pattern);
              toDelete.push(...keys);
            }
          }

          if (toDelete.length > 0) await this.redisClient.del(toDelete);
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ success: true, deleted: toDelete.length }));
        } catch (error) {
          res.writeHead(500, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: error.message }));
        }
        return;
      }

      // POST /api/resync — clear all indexes and call cache, re-run historical sync
      if (pathname === '/api/resync') {
        if (req.method !== 'POST') {
          res.writeHead(405, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Method Not Allowed. Use POST.' }));
          return;
        }
        try {
          const result = await this.triggerResync();
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify(result));
        } catch (error) {
          res.writeHead(500, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: error.message }));
        }
        return;
      }

      // GET /api/eth/getBalance?address=0x...
      if (pathname.startsWith('/api/eth/getBalance')) {
        const address = url.searchParams.get('address');

        if (!address) {
          res.writeHead(400, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Address parameter required' }));
          return;
        }

        try {
          const { value, fromCache } = await this.getEthBalance(address);
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({
            success: true,
            method: 'eth.getBalance',
            address,
            result: value,
            cached: fromCache,
            timestamp: new Date().toISOString()
          }));
        } catch (error) {
          console.error(`eth.getBalance error (${address}):`, error.message);
          res.writeHead(500, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ success: false, error: error.message }));
        }
        return;
      }

      // GET /api/call/{contractKey}/{method}?args=["arg1","arg2"]&noCache=1
      if (pathname.startsWith('/api/call/')) {
        const pathParts = pathname.split('/').filter(p => p);
        if (pathParts.length < 4) {
          res.writeHead(400, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Invalid path. Use: /api/call/{contractKey}/{method}' }));
          return;
        }

        const contractKey = pathParts[2];
        const methodName = pathParts[3];

        try {
          const argsParam = url.searchParams.get('args');
          const args = argsParam ? JSON.parse(argsParam) : [];
          const noCache = url.searchParams.get('noCache') === '1';

          const { value, fromCache } = await this.callContractMethod(contractKey, methodName, args, { noCache });

          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({
            success: true,
            contract: contractKey,
            method: methodName,
            args,
            result: value,
            cached: fromCache,
            timestamp: new Date().toISOString()
          }));
        } catch (error) {
          console.error(`Contract call error (${contractKey}.${methodName}):`, error.message);
          res.writeHead(500, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ success: false, error: error.message }));
        }
        return;
      }

      // POST /api/batch — multiple contract calls in one round-trip.
      // Body: [{ contract, method, args?, noCache? }, ...]
      // Response: [{ success, result, cached, contract, method, args }, ...]
      if (pathname === '/api/batch' && req.method === 'POST') {
        let body = '';
        req.on('data', chunk => { body += chunk; });
        await new Promise(resolve => req.on('end', resolve));

        let calls;
        try {
          calls = JSON.parse(body);
          if (!Array.isArray(calls)) throw new Error('body must be an array');
        } catch (e) {
          res.writeHead(400, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: `Invalid body: ${e.message}` }));
          return;
        }

        const results = await Promise.all(calls.map(async ({ contract, method, args = [], noCache = false }) => {
          try {
            const { value, fromCache } = await this.callContractMethod(contract, method, args, { noCache });
            return { success: true, contract, method, args, result: value, cached: fromCache };
          } catch (e) {
            return { success: false, contract, method, args, error: e.message };
          }
        }));

        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify(results));
        return;
      }

      res.writeHead(404);
      res.end('Not Found');

    } catch (error) {
      console.error('Request handling error:', error);
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: error.message }));
    }
  }

  start() {
    this.server = http.createServer(async (req, res) => {
      res.setHeader('Access-Control-Allow-Origin', '*');
      res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
      res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

      if (req.method === 'OPTIONS') {
        res.writeHead(204);
        res.end();
        return;
      }

      await this.handleRequest(req, res);
    });

    this.server.listen(this.port, () => {
      console.log(`Health server listening on port ${this.port}`);
    });
    this._startRedisStatsPoller();
  }

  async getEthBalance(address) {
    const cacheKey = `eth:balance:${address.toLowerCase()}`;

    try {
      const cached = await this.redisClient.get(cacheKey);
      if (cached) return { value: cached, fromCache: true };
    } catch (error) {
      console.error(`Cache read error for ${cacheKey}:`, error.message);
    }

    const balance = await this.web3.eth.getBalance(address);
    const balanceStr = balance.toString();

    try {
      if (this.cacheTTL > 0) {
        await this.redisClient.setEx(cacheKey, this.cacheTTL, balanceStr);
      } else {
        await this.redisClient.set(cacheKey, balanceStr);
      }
    } catch (error) {
      console.error(`Cache write error for ${cacheKey}:`, error.message);
    }

    return { value: balanceStr, fromCache: false };
  }

  async callContractMethod(contractKey, methodName, args = [], options = {}) {
    const { noCache = false } = options;

    const argsHash = args.length > 0 ? `:${args.join(':')}` : '';
    const cacheKey = `blockpulse:call:${contractKey}:${methodName}${argsHash}`;

    if (!noCache) {
      try {
        const cached = await this.redisClient.get(cacheKey);
        if (cached) {
          const result = JSON.parse(cached);
          return { value: result, fromCache: true };
        }
      } catch (error) {
        console.error(`Cache read error for ${cacheKey}:`, error.message);
      }
    }

    const contractInstance = this.contracts.get(contractKey);
    if (!contractInstance) {
      throw new Error(`Contract ${contractKey} not found`);
    }

    if (!contractInstance.methods[methodName]) {
      throw new Error(`Method ${methodName} not found in contract ${contractKey}`);
    }

    const result = await contractInstance.methods[methodName](...args).call();
    const responseResult = toSerializable(result);

    if (!noCache) {
      try {
        const serialized = JSON.stringify(responseResult);
        if (this.cacheTTL > 0) {
          await this.redisClient.setEx(cacheKey, this.cacheTTL, serialized);
        } else {
          await this.redisClient.set(cacheKey, serialized);
        }
      } catch (error) {
        console.error(`Cache write error for ${cacheKey}:`, error.message);
      }
    }

    return { value: responseResult, fromCache: false };
  }

  stop() {
    if (this._redisStatsTimer) clearInterval(this._redisStatsTimer);
    if (this.server) this.server.close();
  }
}

module.exports = HealthServer;
