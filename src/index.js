const { Web3 } = require('web3');
const redis = require('redis');
const WebSocket = require('ws');
const winston = require('winston');
const axios = require('axios');
const path = require('path');
const HealthServer = require('./health-server');

const logger = winston.createLogger({
  level: process.env.LOG_LEVEL || 'info',
  format: winston.format.combine(
    winston.format.timestamp(),
    winston.format.json()
  ),
  transports: [
    new winston.transports.Console({
      format: winston.format.combine(
        winston.format.colorize(),
        winston.format.simple()
      )
    })
  ]
});

class BlockPulse {
  constructor() {
    this.rpcWsUrl = process.env.RPC_WS_URL;
    this.rpcHttpUrl = (process.env.RPC_HTTP_URL || '').split(',')[0].trim();
    this.redisUrl = process.env.REDIS_URL;
    if (!this.redisUrl) throw new Error('REDIS_URL is required');
    this.chainId = parseInt(process.env.CHAIN_ID || '1');
    this.redisReadyTimeoutMs = parseInt(process.env.REDIS_READY_TIMEOUT_MS || '60000', 10);
    this.healthPort = process.env.HEALTH_BROADCAST_PORT || 3002;
    this.startBlock = parseInt(process.env.START_BLOCK || '0');
    this.etherscanApiKey = process.env.ETHERSCAN_API_KEY;
    this.etherscanApiUrl = process.env.ETHERSCAN_API_URL || 'https://api.etherscan.io/v2/api';

    this.watchedAddresses = new Map(); // address -> contractInfo
    this.contracts = new Map();        // contractKey -> Web3 Contract instance
    this.contractEvents = {};          // contractKey -> [eventNames]
    this.health = {
      status: 'initializing',
      lastNetworkBlock: null,
      lastNetworkBlockTime: null,
      lastRelevantBlock: null,
      lastRelevantBlockTime: null,
      lastProcessedBlock: null,
      watchedAddressesCount: 0,
      transactionsIndexed: 0,
      eventsIndexed: 0,
      historicalSyncProgress: null,
      uptime: 0,
      startTime: Date.now()
    };

    this.web3 = null;
    this.redisClient = null;
    this.subscription = null;
    this.wss = null;
    this.healthServer = null;
    this.blockTimestampCache = new Map();
    this.pollingInterval = null;
    this.watchdogInterval = null;
    this._lastBlockReceivedAt = null;
    this._restarting = false;
  }

  async init() {
    try {
      await this.connectRedis();
      await this.clearWatcherData();
      await this.connectWeb3();
      await this.loadContracts();
      this.startHealthBroadcast();
      await this.initializeSync();
      await this.subscribeToBlocks();
      this.startWatchdog();
      this.health.status = 'healthy';
      logger.info('Blockpulse initialized successfully');
    } catch (error) {
      this.health.status = 'error';
      logger.error('Failed to initialize Blockpulse:', error);
      throw error;
    }
  }

  async clearWatcherData() {
    const patterns = ['event:*', 'events:*', 'txs:*', 'tx:*', 'watcher:*', 'blockpulse:call:*', 'eth:balance:*'];
    let deleted = 0;
    for (const pattern of patterns) {
      let cursor = 0;
      do {
        const res = await this.redisClient.scan(cursor, { MATCH: pattern, COUNT: 200 });
        cursor = res.cursor;
        if (res.keys.length > 0) {
          await this.redisClient.del(res.keys);
          deleted += res.keys.length;
        }
      } while (cursor !== 0);
    }
    logger.info(`Cleared ${deleted} blockpulse Redis keys — resyncing from block ${this.startBlock}`);
  }

  async connectRedis() {
    this.redisClient = redis.createClient({
      url: this.redisUrl,
      socket: {
        reconnectStrategy: (retries) => {
          const delay = Math.min(100 * Math.pow(2, retries), 5000);
          if (retries > 0 && retries % 10 === 0) {
            logger.warn(`Redis reconnect: attempt ${retries}, delay ${delay}ms`);
          }
          return delay;
        },
        connectTimeout: 10000,
      },
    });

    this.redisClient.on('error', (err) => {
      logger.error(`Redis Client Error: ${err.message}`);
      this.health.status = 'degraded';
      this.health.redisError = err.message;
    });
    this.redisClient.on('ready', () => {
      logger.info('Redis ready');
      this.health.redisError = null;
      if (this.health.status === 'degraded') this.health.status = 'healthy';
    });
    this.redisClient.on('reconnecting', () => logger.warn('Redis reconnecting...'));
    this.redisClient.on('end', () => logger.warn('Redis connection ended'));

    await this.redisClient.connect();
    logger.info('Connected to Redis');
  }

  isRedisReady() {
    return !!(this.redisClient && this.redisClient.isReady);
  }

  async ensureRedisReady(timeoutMs = this.redisReadyTimeoutMs) {
    if (this.isRedisReady()) return;
    logger.warn(`Redis not ready, waiting up to ${timeoutMs}ms...`);
    await new Promise((resolve, reject) => {
      const onReady = () => { clearTimeout(timer); this.redisClient.off('ready', onReady); resolve(); };
      const timer = setTimeout(() => { this.redisClient.off('ready', onReady); reject(new Error(`Redis not ready after ${timeoutMs}ms`)); }, timeoutMs);
      this.redisClient.on('ready', onReady);
    });
  }

  async connectWeb3() {
    const forceWs = process.env.USE_WS === '1' || process.env.USE_WS === 'true';

    if (this.rpcWsUrl && forceWs) {
      try {
        this.web3 = new Web3(new Web3.providers.WebsocketProvider(this.rpcWsUrl, {
          reconnect: { auto: true, delay: 5000, maxAttempts: 10 }
        }));
        await this.web3.eth.getBlockNumber();
        logger.info('Connected to Ethereum via WebSocket (USE_WS=1)');
        return;
      } catch (error) {
        logger.warn('WebSocket connection failed, falling back to HTTP:', error.message);
      }
    }

    if (this.rpcHttpUrl) {
      this.web3 = new Web3(this.rpcHttpUrl);
      await this.web3.eth.getBlockNumber();
      logger.info('Connected to Ethereum via HTTP (polling mode)');
    } else if (this.rpcWsUrl) {
      this.web3 = new Web3(new Web3.providers.WebsocketProvider(this.rpcWsUrl, {
        reconnect: { auto: true, delay: 5000, maxAttempts: 10 },
      }));
      await this.web3.eth.getBlockNumber();
      logger.warn('Connected to Ethereum via WebSocket (no HTTP URL configured)');
    } else {
      throw new Error('No RPC URL configured. Set RPC_HTTP_URL or RPC_WS_URL');
    }
  }

  async loadContracts() {
    const config = require('../config/config.js');
    this.settings = config.settings || {};
    this.cacheDependencies = config.cacheDependencies || {};
    this.eventDependencies = config.eventDependencies || {};
    this.fullScanContracts = {};
    this.contractEvents = {};

    for (const contract of config.contracts) {
      const address = contract.address.toLowerCase();

      if (contract.events && contract.events.length > 0) {
        this.contractEvents[contract.name] = contract.events;
      }

      if (contract.fullScan && contract.events) {
        this.fullScanContracts[contract.name] = contract.events;
      }

      this.watchedAddresses.set(address, {
        name: contract.name,
        contractKey: contract.name,
        type: contract.type || 'contract',
        address: contract.address,
        cacheKeys: contract.cacheKeys || [],
        poolIds: contract.poolIds ? contract.poolIds.map(id => id.toLowerCase()) : null,
      });

      if (contract.abi) {
        const contractInstance = new this.web3.eth.Contract(contract.abi, contract.address);
        this.contracts.set(contract.name, contractInstance);
        logger.info(`Loaded contract ${contract.name}: ${contract.address} (with ABI)`);
      } else {
        logger.info(`Loaded contract ${contract.name}: ${contract.address} (no ABI — cache invalidation only)`);
      }
    }

    this.health.watchedAddressesCount = this.watchedAddresses.size;
    logger.info(`Watching ${this.watchedAddresses.size} addresses`);
  }

  // ===== Checkpointing =====

  async getContractsHash() {
    const addresses = Array.from(this.watchedAddresses.keys()).sort();
    const crypto = require('crypto');
    return crypto.createHash('md5').update(addresses.join(',')).digest('hex');
  }

  async loadCheckpoint() {
    try {
      const checkpoint = await this.redisClient.get('watcher:checkpoint');
      if (checkpoint) return JSON.parse(checkpoint);
    } catch (error) {
      logger.warn('Failed to load checkpoint:', error);
    }
    return null;
  }

  async saveCheckpoint(blockNumber) {
    try {
      if (!this.isRedisReady()) {
        logger.warn('Redis not ready, checkpoint not saved');
        return;
      }
      const checkpoint = {
        lastProcessedBlock: blockNumber,
        contractsHash: await this.getContractsHash(),
        timestamp: new Date().toISOString()
      };
      await this.redisClient.set('watcher:checkpoint', JSON.stringify(checkpoint));
      this.health.lastProcessedBlock = blockNumber;
    } catch (error) {
      logger.error('Failed to save checkpoint:', error);
    }
  }

  // ===== Historical Sync =====

  async initializeSync() {
    const currentBlock = Number(await this.web3.eth.getBlockNumber());
    await this.loadCountersFromRedis();

    if (this.startBlock < currentBlock) {
      this.health.status = 'syncing';
      await this.historicalSync(this.startBlock, currentBlock);
    } else {
      logger.info('Already synced to current block');
      this.health.lastProcessedBlock = currentBlock;
    }
  }

  async loadCountersFromRedis() {
    try {
      let totalTxs = 0;
      let maxRelevantBlock = 0;
      for (const [address] of this.watchedAddresses.entries()) {
        const txsListKey = `txs:${address}:list`;
        const count = await this.redisClient.zCard(txsListKey);
        totalTxs += count;

        if (count > 0) {
          const top = await this.redisClient.zRange(txsListKey, 0, 0, { REV: true });
          if (top && top.length > 0) {
            const lastTx = await this.redisClient.get(`tx:${top[0]}`);
            if (lastTx) {
              try {
                const parsed = JSON.parse(lastTx);
                const bn = Number(parsed.blockNumber);
                if (bn > maxRelevantBlock) {
                  maxRelevantBlock = bn;
                  if (parsed.blockTimestamp) {
                    this.health.lastRelevantBlockTime = new Date(Number(parsed.blockTimestamp) * 1000).toISOString();
                  }
                }
              } catch (_) {}
            }
          }
        }
      }
      this.health.transactionsIndexed = totalTxs;
      if (maxRelevantBlock > 0) this.health.lastRelevantBlock = maxRelevantBlock;

      let totalEvents = 0;
      for (const [, contractInfo] of this.watchedAddresses.entries()) {
        const eventsListKey = `events:${contractInfo.contractKey}:all:list`;
        const count = await this.redisClient.zCard(eventsListKey);
        totalEvents += count;
      }
      this.health.eventsIndexed = totalEvents;
      logger.info(`Loaded from Redis: ${totalTxs} transactions, ${totalEvents} events`);
    } catch (error) {
      logger.warn('Failed to load counters from Redis:', error.message);
    }
  }

  async historicalSync(fromBlock, toBlock) {
    logger.info(`Starting historical sync: blocks ${fromBlock} → ${toBlock}`);
    await this.ensureRedisReady();

    logger.info('=== PHASE 1: Loading transactions via Etherscan API ===');
    for (const [address, contractInfo] of this.watchedAddresses.entries()) {
      await this.ensureRedisReady();
      logger.info(`Loading transactions for ${contractInfo.name} (${address})...`);
      try {
        await this.loadTransactionsViaEtherscan(address, fromBlock, toBlock);
      } catch (error) {
        logger.error(`Failed to load transactions for ${contractInfo.name}:`, error.message);
      }
      await new Promise(resolve => setTimeout(resolve, 200));
    }

    logger.info('=== PHASE 2: Loading events via Etherscan getLogs API ===');
    await this.ensureRedisReady();
    await this.loadEventsViaEtherscan(fromBlock, toBlock);

    await this.saveCheckpoint(toBlock);
    this.health.historicalSyncProgress = null;
    this.health.status = 'healthy';
    logger.info(`Historical sync completed: ${this.health.transactionsIndexed} txs + ${this.health.eventsIndexed} events`);
  }

  async loadTransactionsViaEtherscan(address, startBlock, endBlock) {
    if (!this.etherscanApiKey) {
      logger.warn('Etherscan API key not configured, skipping historical sync');
      return;
    }

    try {
      const url = `${this.etherscanApiUrl}?chainid=${this.chainId}&module=account&action=txlist&address=${address}&startblock=${startBlock}&endblock=${endBlock}&sort=asc&apikey=${this.etherscanApiKey}`;
      const response = await axios.get(url);
      const data = response.data;

      if (data.status !== '1') {
        logger.warn(`Etherscan API error for ${address}: ${data.message}`);
        return;
      }

      const transactions = data.result || [];
      logger.info(`Loaded ${transactions.length} transactions for ${address}`);
      for (const tx of transactions) {
        await this.indexTransaction(tx, address);
      }
    } catch (error) {
      if (error.response?.status === 429) {
        logger.warn('Etherscan rate limit, waiting 1s...');
        await new Promise(resolve => setTimeout(resolve, 1000));
      } else {
        throw error;
      }
    }
  }

  async indexTransaction(tx, contractAddress) {
    try {
      if (!this.isRedisReady()) throw new Error('Redis not ready, skipping tx');

      let methodName = null;
      if (tx.input && tx.input.length >= 10) {
        const methodId = tx.input.slice(0, 10);
        const contractInfo = this.watchedAddresses.get(contractAddress.toLowerCase());
        if (contractInfo) {
          const contractInstance = this.contracts.get(contractInfo.contractKey);
          if (contractInstance) {
            try {
              const abi = contractInstance.options.jsonInterface;
              const method = abi.find(item => {
                if (item.type === 'function') {
                  try {
                    const signature = `${item.name}(${item.inputs.map(input => input.type).join(',')})`;
                    const sig = this.web3.eth.abi.encodeFunctionSignature(signature);
                    return sig === methodId;
                  } catch (e) { return false; }
                }
                return false;
              });
              if (method) methodName = method.name;
            } catch (err) {
              logger.debug(`Failed to decode method for ${tx.hash}: ${err.message}`);
            }
          }
        }
      }

      const txData = {
        hash: tx.hash,
        from: tx.from,
        to: tx.to,
        value: tx.value,
        gas: tx.gas,
        gasPrice: tx.gasPrice,
        gasUsed: tx.gasUsed,
        input: tx.input,
        method: methodName,
        blockNumber: parseInt(tx.blockNumber),
        blockTimestamp: parseInt(tx.timeStamp),
        contractAddress: contractAddress,
        isError: tx.isError,
        indexed_at: new Date().toISOString()
      };

      await this.redisClient.set(`tx:${tx.hash}`, JSON.stringify(txData), { EX: 60 * 60 * 24 * 90 });
      await this.redisClient.zAdd(`txs:${contractAddress}:list`, { score: parseInt(tx.blockNumber), value: tx.hash });
      this.health.transactionsIndexed++;

      if (!this.health.lastRelevantBlock || parseInt(tx.blockNumber) > this.health.lastRelevantBlock) {
        this.health.lastRelevantBlock = parseInt(tx.blockNumber);
        this.health.lastRelevantBlockTime = new Date(parseInt(tx.timeStamp) * 1000).toISOString();
      }
    } catch (error) {
      logger.error('Transaction indexing error:', error);
    }
  }

  async loadEventsViaEtherscan(fromBlock, toBlock) {
    if (!this.etherscanApiKey) {
      logger.warn('Etherscan API key not configured, skipping events historical sync');
      return;
    }

    for (const [address, contractInfo] of this.watchedAddresses.entries()) {
      const contractKey = contractInfo.contractKey;
      const eventNames = this.contractEvents[contractKey];
      if (!eventNames || eventNames.length === 0) continue;
      if (!this.contracts.has(contractKey)) continue;

      const contractInstance = this.contracts.get(contractKey);
      logger.info(`Loading events for ${contractInfo.name} via Etherscan (${eventNames.length} event types)...`);

      for (const eventName of eventNames) {
        await this.ensureRedisReady();
        await this.loadEventLogsViaEtherscan(contractInstance, contractKey, address, eventName, fromBlock, toBlock, contractInfo.poolIds);
        await new Promise(resolve => setTimeout(resolve, 200));
      }
    }
  }

  async loadEventLogsViaEtherscan(contractInstance, contractKey, contractAddress, eventName, fromBlock, toBlock, poolIds = null) {
    const eventAbi = contractInstance.options.jsonInterface.find(
      item => item.type === 'event' && item.name === eventName
    );
    if (!eventAbi) {
      logger.warn(`No ABI definition for event ${eventName} in ${contractKey}`);
      return;
    }

    const signature = `${eventAbi.name}(${eventAbi.inputs.map(i => i.type).join(',')})`;
    const topic0 = this.web3.utils.keccak256(signature);
    const topic1List = poolIds && poolIds.length > 0 ? poolIds : [null];
    let totalIndexed = 0;

    for (const topic1 of topic1List) {
      let page = 1;
      const pageSize = 1000;

      while (true) {
        let url = `${this.etherscanApiUrl}?chainid=${this.chainId}&module=logs&action=getLogs` +
          `&address=${contractAddress}&fromBlock=${fromBlock}&toBlock=${toBlock}` +
          `&topic0=${topic0}&page=${page}&offset=${pageSize}&apikey=${this.etherscanApiKey}`;
        if (topic1) url += `&topic0_1_opr=and&topic1=${topic1}`;

        try {
          const response = await axios.get(url);
          const data = response.data;

          if (data.status !== '1') {
            if (data.message !== 'No records found') {
              logger.warn(`Etherscan getLogs error for ${contractKey}.${eventName}: ${data.message}`);
            }
            break;
          }

          const logs = data.result || [];
          for (const log of logs) {
            try {
              const decoded = this.web3.eth.abi.decodeLog(eventAbi.inputs, log.data, log.topics.slice(1));
              await this.indexEvent({
                event: eventName,
                returnValues: decoded,
                blockNumber: parseInt(log.blockNumber, 16),
                transactionHash: log.transactionHash,
                logIndex: parseInt(log.logIndex, 16)
              }, contractKey, contractAddress);
              totalIndexed++;
            } catch (decodeError) {
              logger.warn(`Failed to decode ${eventName} log in tx ${log.transactionHash}: ${decodeError.message}`);
            }
          }

          if (logs.length < pageSize) break;
          page++;
          await new Promise(resolve => setTimeout(resolve, 200));
        } catch (error) {
          if (error.response?.status === 429) {
            logger.warn(`Etherscan rate limit on getLogs for ${contractKey}.${eventName}, retrying...`);
            await new Promise(resolve => setTimeout(resolve, 1000));
          } else {
            logger.error(`Failed to load ${eventName} for ${contractKey}: ${error.message}`);
            break;
          }
        }
      }
    }

    if (totalIndexed > 0) logger.info(`Indexed ${totalIndexed} ${eventName} events for ${contractKey}`);
  }

  serializeBigInt(obj) {
    if (obj === null || obj === undefined) return obj;
    if (typeof obj === 'bigint') return obj.toString();
    if (Array.isArray(obj)) {
      const namedKeys = Object.keys(obj).filter(k => !/^\d+$/.test(k) && k !== 'length');
      if (namedKeys.length === 0) return obj.map(item => this.serializeBigInt(item));
      const result = {};
      for (let i = 0; i < obj.length; i++) result[i] = this.serializeBigInt(obj[i]);
      for (const k of namedKeys) result[k] = this.serializeBigInt(obj[k]);
      return result;
    }
    if (typeof obj === 'object') {
      const result = {};
      for (const key in obj) result[key] = this.serializeBigInt(obj[key]);
      return result;
    }
    return obj;
  }

  async getBlockTimestamp(blockNumber) {
    const blockNum = Number(blockNumber);
    if (this.blockTimestampCache.has(blockNum)) return this.blockTimestampCache.get(blockNum);
    try {
      const block = await this.web3.eth.getBlock(blockNum);
      const timestamp = Number(block.timestamp);
      this.blockTimestampCache.set(blockNum, timestamp);
      if (this.blockTimestampCache.size > 1000) {
        const firstKey = this.blockTimestampCache.keys().next().value;
        this.blockTimestampCache.delete(firstKey);
      }
      return timestamp;
    } catch (error) {
      logger.warn(`Failed to get block timestamp for ${blockNum}: ${error.message}`);
      return null;
    }
  }

  async indexEvent(event, contractKey, contractAddress) {
    try {
      if (!this.isRedisReady()) throw new Error('Redis not ready, skipping event');
      const serializedEvent = this.serializeBigInt(event);
      const blockTimestamp = await this.getBlockTimestamp(serializedEvent.blockNumber);

      const eventData = {
        event: serializedEvent.event,
        returnValues: serializedEvent.returnValues,
        blockNumber: Number(serializedEvent.blockNumber),
        blockTimestamp,
        transactionHash: serializedEvent.transactionHash,
        logIndex: serializedEvent.logIndex,
        contractAddress,
        contractKey,
        indexed_at: new Date().toISOString()
      };

      const eventKey = `event:${contractKey}:${eventData.event}:${eventData.transactionHash}:${eventData.logIndex}`;
      await this.redisClient.set(eventKey, JSON.stringify(eventData), { EX: 60 * 60 * 24 * 90 });
      await this.redisClient.zAdd(`events:${contractKey}:${event.event}:list`, { score: Number(event.blockNumber), value: eventKey });
      await this.redisClient.zAdd(`events:${contractKey}:all:list`, { score: Number(event.blockNumber), value: eventKey });
      this.health.eventsIndexed = (this.health.eventsIndexed || 0) + 1;
    } catch (error) {
      logger.error('Event indexing error:', error);
    }
  }

  // ===== Real-time Block Monitoring =====

  async subscribeToBlocks() {
    if (this.web3.currentProvider.constructor.name === 'WebsocketProvider') {
      const provider = this.web3.currentProvider;

      provider.on('connect', async () => {
        logger.info('WebSocket connected');
        const currentBlock = Number(await this.web3.eth.getBlockNumber());
        const lastProcessed = this.health.lastProcessedBlock || 0;

        if (currentBlock > lastProcessed + 1) {
          const missedBlocks = currentBlock - lastProcessed;
          logger.warn(`Detected ${missedBlocks} missed blocks, catching up...`);
          const catchUpFrom = Math.max(lastProcessed + 1, currentBlock - 100);
          for (let blockNum = catchUpFrom; blockNum < currentBlock; blockNum++) {
            try {
              const blockHeader = await this.web3.eth.getBlock(blockNum);
              if (!blockHeader) continue;
              await this.processBlockHeader(blockHeader);
              if ((blockNum - catchUpFrom) % 10 === 9) await new Promise(resolve => setImmediate(resolve));
            } catch (error) {
              logger.error(`Failed to catch up block ${blockNum}:`, error.message);
            }
          }
        }
      });

      provider.on('disconnect', (error) => {
        logger.warn('WebSocket disconnected:', error?.message || 'Unknown reason');
        this.health.status = 'degraded';
      });

      this.subscription = await this.web3.eth.subscribe('newBlockHeaders');
      this.subscription.on('data', async (blockHeader) => { await this.processBlockHeader(blockHeader); });
      this.subscription.on('error', (error) => { logger.error('Subscription error:', error); this.health.status = 'degraded'; });
      logger.info('Subscribed to new block headers (WebSocket)');
    } else {
      logger.warn('Using polling mode (HTTP provider)');
      let lastPolledBlock = Number(await this.web3.eth.getBlockNumber());
      logger.info(`Polling starting from current block ${lastPolledBlock}`);
      this.pollingInterval = setInterval(async () => {
        try {
          const latest = Number(await this.web3.eth.getBlockNumber());
          if (latest <= lastPolledBlock) return;
          const catchUpTo = Math.min(latest, lastPolledBlock + 5);
          for (let n = lastPolledBlock + 1; n <= catchUpTo; n++) {
            const blockHeader = await this.web3.eth.getBlock(n);
            if (!blockHeader) { logger.warn(`getBlock(${n}) returned null, will retry`); return; }
            await this.processBlockHeader(blockHeader);
            lastPolledBlock = n;
          }
        } catch (error) {
          logger.error('Polling error:', error.message);
        }
      }, 5000);
    }
  }

  async processBlockHeader(blockHeader) {
    const blockNumber = Number(blockHeader.number);
    const blockTimestamp = Number(blockHeader.timestamp);

    this._lastBlockReceivedAt = Date.now();
    this.health.lastNetworkBlock = blockNumber;
    this.health.lastNetworkBlockTime = new Date(blockTimestamp * 1000).toISOString();
    logger.debug(`New block: ${blockNumber}`);

    const block = await this.web3.eth.getBlock(blockNumber, true);
    if (!block.transactions || block.transactions.length === 0) {
      await this.saveCheckpoint(blockNumber);
      return;
    }

    let hasRelevantTx = false;

    for (const tx of block.transactions) {
      const toAddress = tx.to?.toLowerCase();
      if (toAddress && this.watchedAddresses.has(toAddress)) {
        const contractInfo = this.watchedAddresses.get(toAddress);
        const needsEventCheck = !!contractInfo.poolIds;
        if (!needsEventCheck) hasRelevantTx = true;

        logger.info(`New transaction to ${contractInfo.name}: ${tx.hash}`);

        const fullTxData = {
          hash: tx.hash,
          from: tx.from,
          to: tx.to,
          value: tx.value?.toString() || '0',
          gas: tx.gas?.toString() || '0',
          gasPrice: tx.gasPrice?.toString() || '0',
          input: tx.input,
          blockNumber,
          timeStamp: blockTimestamp.toString(),
          contractAddress: toAddress,
          indexed_at: new Date().toISOString()
        };

        try {
          const receipt = await this.web3.eth.getTransactionReceipt(tx.hash);
          fullTxData.gasUsed = receipt.gasUsed?.toString() || '0';
          fullTxData.isError = receipt.status ? '0' : '1';

          const eventsIndexed = await this.processReceiptEvents(receipt, contractInfo, toAddress, blockNumber);
          if (needsEventCheck && eventsIndexed > 0) hasRelevantTx = true;

          // Invalidate cache for other watched contracts that emitted logs in this tx
          const extraAddresses = new Set(
            (receipt.logs || [])
              .map(l => l.address?.toLowerCase())
              .filter(a => a && a !== toAddress && this.watchedAddresses.has(a))
          );
          await Promise.all([...extraAddresses].map(a => this.invalidateCache(a)));
        } catch (error) {
          logger.warn(`Failed to get receipt for ${tx.hash}: ${error.message}`);
        }

        await this.indexTransaction(fullTxData, toAddress);
        await this.invalidateCache(toAddress);
      }
    }

    if (hasRelevantTx) {
      this.health.lastRelevantBlock = blockNumber;
      this.health.lastRelevantBlockTime = new Date(blockTimestamp * 1000).toISOString();

      await Promise.all(
        Array.from(this.watchedAddresses.entries()).map(([watchedAddress, watchedInfo]) =>
          this.indexBlockEventsForContract(watchedInfo, watchedAddress, blockNumber)
            .catch(error => logger.warn(`Backup-index for ${watchedInfo.name} at block ${blockNumber} failed: ${error.message}`))
        )
      );
    }

    if (!hasRelevantTx) {
      await Promise.all(
        Object.entries(this.fullScanContracts).map(([contractKey, eventNames]) => {
          const contractInstance = this.contracts.get(contractKey);
          if (!contractInstance) return Promise.resolve();
          const contractAddress = contractInstance.options.address?.toLowerCase();
          if (!contractAddress) return Promise.resolve();
          const contractInfo = this.watchedAddresses.get(contractAddress) || { contractKey, name: contractKey };
          return this.indexBlockEventsForContract(contractInfo, contractAddress, blockNumber, eventNames)
            .catch(error => logger.warn(`Full-scan ${contractKey} at block ${blockNumber} failed: ${error.message}`));
        })
      );
    }

    await this.saveCheckpoint(blockNumber);
  }

  async processReceiptEvents(receipt, contractInfo, contractAddress, blockNumber) {
    if (!receipt.logs || receipt.logs.length === 0) return 0;

    let indexedCount = 0;
    for (const log of receipt.logs) {
      const logAddress = log.address.toLowerCase();
      const logContractInfo = this.watchedAddresses.get(logAddress);
      if (!logContractInfo) continue;

      const logContractInstance = this.contracts.get(logContractInfo.contractKey);
      if (!logContractInstance) continue;

      try {
        const decodedEvent = logContractInstance._decodeEventABI.call({
          name: 'ALLEVENTS',
          jsonInterface: logContractInstance.options.jsonInterface
        }, log);

        if (!decodedEvent || !decodedEvent.event) continue;

        if (logContractInfo.poolIds) {
          const eventPoolId = decodedEvent.returnValues?.id?.toLowerCase();
          if (!eventPoolId || !logContractInfo.poolIds.includes(eventPoolId)) continue;
        }

        await this.indexEvent({
          event: decodedEvent.event,
          returnValues: decodedEvent.returnValues,
          blockNumber,
          transactionHash: receipt.transactionHash,
          logIndex: Number(log.logIndex)
        }, logContractInfo.contractKey, logAddress);
        indexedCount++;
      } catch (decodeError) {
        logger.warn(`Failed to decode log for ${logContractInfo.name}: ${decodeError.message}`);
      }
    }
    return indexedCount;
  }

  async indexBlockEventsForContract(contractInfo, contractAddress, blockNumber, eventNamesOverride = null) {
    const contractKey = contractInfo.contractKey;
    const eventNames = eventNamesOverride || this.contractEvents[contractKey];
    if (!eventNames || eventNames.length === 0) return;

    const contractInstance = this.contracts.get(contractKey);
    if (!contractInstance) return;

    for (const eventName of eventNames) {
      try {
        const events = await contractInstance.getPastEvents(eventName, { fromBlock: blockNumber, toBlock: blockNumber });
        for (const event of events) {
          await this.indexEvent(event, contractKey, contractAddress);
        }
        if (events.length > 0) logger.info(`Backup-indexed ${events.length} ${eventName} events for ${contractInfo.name} at block ${blockNumber}`);
      } catch (error) {
        logger.warn(`Backup getPastEvents failed for ${contractKey}.${eventName} @${blockNumber}: ${error.message}`);
      }
    }
  }

  async scanKeys(pattern) {
    const keys = [];
    let cursor = 0;
    do {
      const result = await this.redisClient.scan(cursor, { MATCH: pattern, COUNT: 200 });
      cursor = result.cursor;
      keys.push(...result.keys);
    } while (cursor !== 0);
    return keys;
  }

  async invalidateCache(address) {
    try {
      const contractInfo = this.watchedAddresses.get(address);
      if (!contractInfo) return;

      const contractKey = contractInfo.contractKey;
      const toDelete = [];

      // 1. User-configured cache key patterns for this contract
      for (const pattern of contractInfo.cacheKeys || []) {
        const keys = await this.scanKeys(pattern);
        toDelete.push(...keys);
      }

      // 2. Blockpulse internal call cache
      const callCacheKeys = await this.scanKeys(`blockpulse:call:${contractKey}:*`);
      toDelete.push(...callCacheKeys);

      // 3. ETH balance
      toDelete.push(`eth:balance:${address}`);

      // 4. Cache dependencies — also invalidate related contracts
      const deps = this.cacheDependencies?.[contractKey] || [];
      for (const depKey of deps) {
        const depInfo = Array.from(this.watchedAddresses.values()).find(c => c.contractKey === depKey);
        if (depInfo) {
          for (const pattern of depInfo.cacheKeys || []) {
            const keys = await this.scanKeys(pattern);
            toDelete.push(...keys);
          }
          const depCallKeys = await this.scanKeys(`blockpulse:call:${depKey}:*`);
          toDelete.push(...depCallKeys);
        }
      }

      if (toDelete.length > 0) {
        await this.redisClient.del(toDelete);
        logger.info(`Invalidated ${toDelete.length} cache keys for ${contractInfo.name}`);
      }
    } catch (error) {
      logger.error('Cache invalidation error:', error);
    }
  }

  // ===== Resync =====

  async resync() {
    logger.info('Full resync requested');
    this.health.status = 'syncing';
    try {
      await this.clearWatcherData();

      // Clear all user-configured cache keys
      for (const [, contractInfo] of this.watchedAddresses.entries()) {
        for (const pattern of contractInfo.cacheKeys || []) {
          const keys = await this.scanKeys(pattern);
          if (keys.length > 0) await this.redisClient.del(keys);
        }
      }

      this.health.transactionsIndexed = 0;
      this.health.eventsIndexed = 0;
      this.health.lastProcessedBlock = null;
      this.health.lastRelevantBlock = null;

      const currentBlock = Number(await this.web3.eth.getBlockNumber());
      await this.historicalSync(this.startBlock, currentBlock);
      this.health.lastProcessedBlock = currentBlock;
      this.health.status = 'healthy';
      logger.info(`Full resync complete — synced to block ${currentBlock}`);
      return { success: true, syncedTo: currentBlock };
    } catch (error) {
      this.health.status = 'error';
      logger.error('Full resync failed:', error);
      throw error;
    }
  }

  async reindexContractEvents(contractKey, fromBlock, toBlock) {
    const contract = this.contracts.get(contractKey);
    if (!contract) return 0;
    const eventNames = this.contractEvents[contractKey];
    if (!eventNames || eventNames.length === 0) return 0;
    if (!this.etherscanApiKey) return 0;

    const contractAddress = contract.options.address?.toLowerCase();
    if (!contractAddress) return 0;

    const countBefore = this.health.eventsIndexed;
    for (const eventName of eventNames) {
      await this.loadEventLogsViaEtherscan(contract, contractKey, contractAddress, eventName, fromBlock, toBlock);
    }
    return this.health.eventsIndexed - countBefore;
  }

  async renewContractCache(contractNameOrAddress) {
    try {
      let contractInfo = null;
      let contractAddress = null;

      if (contractNameOrAddress.startsWith('0x')) {
        contractAddress = contractNameOrAddress.toLowerCase();
        contractInfo = this.watchedAddresses.get(contractAddress);
      } else {
        for (const [addr, info] of this.watchedAddresses.entries()) {
          if (info.name.toLowerCase() === contractNameOrAddress.toLowerCase() || info.contractKey === contractNameOrAddress) {
            contractAddress = addr;
            contractInfo = info;
            break;
          }
        }
      }

      if (!contractInfo) throw new Error(`Contract not found: ${contractNameOrAddress}`);

      const contractKey = contractInfo.contractKey;
      logger.info(`Renewing cache for ${contractInfo.name} (${contractAddress})`);

      // Clear tx index
      const txsListKey = `txs:${contractAddress}:list`;
      const txHashes = await this.redisClient.zRange(txsListKey, 0, -1);
      for (const hash of txHashes) await this.redisClient.del(`tx:${hash}`);
      await this.redisClient.del(txsListKey);

      // Clear event index
      const eventsKeys = [
        ...await this.scanKeys(`events:${contractKey}:*`),
        ...await this.scanKeys(`events:${contractAddress}:*`),
      ];
      for (const eventKey of eventsKeys) {
        if (eventKey.endsWith(':list')) {
          const eventItemKeys = await this.redisClient.zRange(eventKey, 0, -1);
          for (const itemKey of eventItemKeys) await this.redisClient.del(itemKey);
        }
        await this.redisClient.del(eventKey);
      }

      // Clear user-configured cache keys
      for (const pattern of contractInfo.cacheKeys || []) {
        const keys = await this.scanKeys(pattern);
        if (keys.length > 0) await this.redisClient.del(keys);
      }

      // Clear blockpulse call cache
      const callCacheKeys = await this.scanKeys(`blockpulse:call:${contractKey}:*`);
      if (callCacheKeys.length > 0) await this.redisClient.del(callCacheKeys);

      // Clear cache dependencies
      for (const depKey of this.cacheDependencies?.[contractKey] || []) {
        const depInfo = Array.from(this.watchedAddresses.values()).find(c => c.contractKey === depKey);
        if (depInfo) {
          for (const pattern of depInfo.cacheKeys || []) {
            const keys = await this.scanKeys(pattern);
            if (keys.length > 0) await this.redisClient.del(keys);
          }
          const depCallKeys = await this.scanKeys(`blockpulse:call:${depKey}:*`);
          if (depCallKeys.length > 0) await this.redisClient.del(depCallKeys);
        }
      }

      await this.redisClient.del(`eth:balance:${contractAddress}`);

      const currentBlock = Number(await this.web3.eth.getBlockNumber());
      const txCountBefore = this.health.transactionsIndexed;
      const eventsCountBefore = this.health.eventsIndexed;

      await this.loadTransactionsViaEtherscan(contractAddress, this.startBlock, currentBlock);

      const eventNames = this.contractEvents[contractKey];
      const contractInstance = this.contracts.get(contractKey);
      if (eventNames && eventNames.length > 0 && contractInstance) {
        for (const eventName of eventNames) {
          await this.loadEventLogsViaEtherscan(contractInstance, contractKey, contractAddress, eventName, this.startBlock, currentBlock);
        }
      }

      // Re-index event dependencies
      const depsEventsBefore = this.health.eventsIndexed;
      for (const depKey of this.eventDependencies?.[contractKey] || []) {
        try {
          await this.reindexContractEvents(depKey, this.startBlock, currentBlock);
        } catch (error) {
          logger.warn(`Dep-reindex ${depKey} failed: ${error.message}`);
        }
      }

      const result = {
        success: true,
        contract: contractInfo.name,
        address: contractAddress,
        transactionsAdded: this.health.transactionsIndexed - txCountBefore,
        eventsAdded: this.health.eventsIndexed - eventsCountBefore
      };
      logger.info(`Cache renewed for ${contractInfo.name}: +${result.transactionsAdded} txs, +${result.eventsAdded} events`);
      return result;
    } catch (error) {
      logger.error(`Failed to renew cache for ${contractNameOrAddress}:`, error);
      throw error;
    }
  }

  // ===== Watchdog =====

  startWatchdog(staleThresholdMs = 60_000, checkIntervalMs = 30_000) {
    const startupGraceMs = 2 * 60_000;
    this.watchdogInterval = setInterval(async () => {
      if (this._restarting) return;
      if (!this._lastBlockReceivedAt) {
        if (this.health.historicalSyncProgress === null) {
          const elapsed = Date.now() - this.health.startTime;
          if (elapsed > startupGraceMs) {
            logger.warn('Watchdog: no blocks received since startup — restarting');
            await this.restartSubscription();
          }
        }
        return;
      }
      const staleMs = Date.now() - this._lastBlockReceivedAt;
      if (staleMs < staleThresholdMs) return;
      logger.warn(`Watchdog: no new blocks for ${Math.floor(staleMs / 1000)}s — restarting subscription`);
      await this.restartSubscription();
    }, checkIntervalMs);
  }

  async restartSubscription() {
    if (this._restarting) return;
    this._restarting = true;
    try {
      if (this.subscription) { try { await this.subscription.unsubscribe(); } catch (_) {} this.subscription = null; }
      if (this.pollingInterval) { clearInterval(this.pollingInterval); this.pollingInterval = null; }
      await new Promise(r => setTimeout(r, 2000));
      await this.subscribeToBlocks();
      this.health.status = 'healthy';
      logger.info('Watchdog: subscription restarted successfully');
    } catch (err) {
      logger.error('Watchdog: failed to restart subscription:', err.message);
      this.health.status = 'degraded';
    } finally {
      this._restarting = false;
    }
  }

  // ===== Health =====

  startHealthBroadcast() {
    this.healthServer = new HealthServer(
      this.healthPort,
      () => this.getHealthStatus(),
      () => this.getWatchedContracts(),
      (addr, options) => this.getContractTransactions(addr, options),
      (addr, eventName, options) => this.getContractEvents(addr, eventName, options),
      (contractNameOrAddress) => this.renewContractCache(contractNameOrAddress),
      () => this.resync(),
      this.web3,
      this.redisClient,
      this.contracts,
      this.settings,
      this.watchedAddresses
    );
    this.healthServer.start();

    const wsPort = parseInt(this.healthPort) + 1;
    this.wss = new WebSocket.Server({ port: wsPort });
    this.wss.on('connection', (ws) => { ws.send(JSON.stringify(this.getHealthStatus())); });

    const interval = this.settings?.healthBroadcastInterval || 5000;
    setInterval(() => { this.broadcastHealth(); }, interval);
    logger.info(`Health HTTP server on port ${this.healthPort}, WebSocket on ${wsPort}`);
  }

  getHealthStatus() {
    const h = { ...this.health, uptime: Date.now() - this.health.startTime, timestamp: new Date().toISOString() };
    if (h.status === 'healthy' && this._lastBlockReceivedAt) {
      const staleMs = Date.now() - this._lastBlockReceivedAt;
      if (staleMs > 60_000) { h.status = 'degraded'; h.staleFor = `${Math.floor(staleMs / 1000)}s`; }
    }
    return h;
  }

  broadcastHealth() {
    const health = this.getHealthStatus();
    this.wss.clients.forEach((client) => {
      if (client.readyState === WebSocket.OPEN) client.send(JSON.stringify(health));
    });
  }

  async getWatchedContracts() {
    return Array.from(this.watchedAddresses.entries()).map(([address, info]) => ({
      address, name: info.name, type: info.type
    }));
  }

  async getContractTransactions(contractAddress, options = {}) {
    const { page = 1, limit = 25 } = options;
    try {
      const listKey = `txs:${contractAddress}:list`;
      const total = await this.redisClient.zCard(listKey);
      if (total === 0) return { transactions: [], pagination: { total: 0, page, limit, totalPages: 0 } };

      const start = (page - 1) * limit;
      const end = start + limit - 1;
      const txHashes = await this.redisClient.zRange(listKey, start, end, { REV: true });
      const txDataList = await Promise.all(txHashes.map(hash => this.redisClient.get(`tx:${hash}`)));
      return {
        transactions: txDataList.filter(Boolean).map(d => JSON.parse(d)),
        pagination: { total, page, limit, totalPages: Math.ceil(total / limit) }
      };
    } catch (error) {
      logger.error('Error fetching contract transactions:', error);
      return { transactions: [], pagination: { total: 0, page, limit, totalPages: 0 } };
    }
  }

  async getContractEvents(contractAddressOrKey, eventName = null, options = {}) {
    const { page = 1, limit = 25 } = options;
    try {
      let contractKey = contractAddressOrKey;
      if (contractAddressOrKey.startsWith('0x')) {
        const contractInfo = this.watchedAddresses.get(contractAddressOrKey.toLowerCase());
        if (!contractInfo) return { events: [], pagination: { total: 0, page, limit, totalPages: 0 } };
        contractKey = contractInfo.contractKey;
      }

      const listKey = eventName ? `events:${contractKey}:${eventName}:list` : `events:${contractKey}:all:list`;
      const total = await this.redisClient.zCard(listKey);
      if (total === 0) return { events: [], pagination: { total: 0, page, limit, totalPages: 0 } };

      const start = (page - 1) * limit;
      const end = start + limit - 1;
      const eventKeys = await this.redisClient.zRange(listKey, start, end, { REV: true });
      const eventDataList = await Promise.all(eventKeys.map(key => this.redisClient.get(key)));
      return {
        events: eventDataList.filter(Boolean).map(d => JSON.parse(d)),
        pagination: { total, page, limit, totalPages: Math.ceil(total / limit) }
      };
    } catch (error) {
      logger.error('Error fetching contract events:', error);
      return { events: [], pagination: { total: 0, page, limit, totalPages: 0 } };
    }
  }

  async shutdown() {
    logger.info('Shutting down Blockpulse...');
    if (this.watchdogInterval) clearInterval(this.watchdogInterval);
    if (this.pollingInterval) clearInterval(this.pollingInterval);
    if (this.subscription) await this.subscription.unsubscribe();
    if (this.redisClient) await this.redisClient.quit();
    if (this.wss) this.wss.close();
    if (this.healthServer) this.healthServer.stop();
    logger.info('Blockpulse stopped');
    process.exit(0);
  }
}

const blockpulse = new BlockPulse();

blockpulse.init().catch((error) => {
  logger.error('Fatal error:', error);
  process.exit(1);
});

process.on('SIGTERM', () => blockpulse.shutdown());
process.on('SIGINT', () => blockpulse.shutdown());
