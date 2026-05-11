// Copy this file to config.js and fill in your contracts
// config.js is gitignored — keep your contract addresses and ABIs private if needed

module.exports = {
  contracts: [
    {
      address: "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48",  // USDC
      name: "usdc",
      abi: require("./abis/usdc.json"),       // optional: enables event decoding + /api/call/
      events: ["Transfer", "Approval"],        // optional: events to index
      fullScan: false,                         // true = index events on every block (for tokens transferred via DEX)
      cacheKeys: [                             // Redis patterns to invalidate on any tx to this contract
        "myapp:balance:*",
        "myapp:token:usdc:*"
      ]
    },
    {
      address: "0x...",
      name: "myPool",
      abi: require("./abis/pool.json"),
      events: ["Swap", "Mint", "Burn"],
      cacheKeys: ["myapp:pool:*", "myapp:liquidity:*"],
      poolIds: [                               // optional: filter by specific pool IDs (Uniswap V4 style)
        "0xabc123..."
      ]
    }
  ],

  // When contract A changes → also invalidate cache keys of contracts B, C
  cacheDependencies: {
    "myPool": ["usdc"]
  },

  // After renewCache(A) → re-index events from contracts B, C
  // (for cases where tx to A triggers events on B, e.g. DEX swap triggers token Transfer)
  eventDependencies: {
    "myPool": ["usdc"]
  },

  settings: {
    blockConfirmations: 1,
    reconnectDelay: 5000,
    healthBroadcastInterval: 5000,
    cacheTTL: 0                              // 0 = no TTL, event-driven invalidation only
  }
};
