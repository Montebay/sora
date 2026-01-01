# SORA Cross-Chain Bridge Event Listener 🚀

[![Python](https://img.shields.io/badge/Python-3.8%2B-blue)](https://www.python.org/)
[![License](https://img.shields.io/badge/License-MIT-green)](LICENSE)

**Production-grade event listener for the SORA federated bridge** connecting Polkadot parachains with EVM-compatible chains (Ethereum, BSC, Polygon, etc.). This simulator demonstrates a complete cross-chain monitoring system with fault tolerance, metrics, and multi-chain support.

## Concept 🤔

The **SORA Cross-Chain Bridge Listener** monitors bridge contracts across multiple EVM chains, detects critical events (deposits, withdrawals, signatures), validates them, and forwards them to the SORA parachain for federated processing.

**Key Features:**
- **Multi-chain monitoring** (Ethereum, BSC, Polygon, etc.)
- **Real-time event detection** with block polling
- **Event validation & decoding** using proper ABI decoding
- **Signature aggregation** (2/3 threshold)
- **Fault tolerance** with retry mechanisms
- **Metrics & logging** for production monitoring
- **Thread-safe state management**

This simulates the **SORA2 Federated Bridge** architecture connecting Polkadot ecosystem with EVM chains [1].

## Code Architecture 🏗️

```
CrossChainBridgeListener (Main orchestrator)
├── ChainConfig (Web3 connections)
├── EventDecoder (ABI decoding)
├── BridgeStateManager (State & metrics)
└── ThreadPoolExecutor (Concurrent processing)
```

**Core Classes:**

| Class | Responsibility | Key Methods |
|-------|----------------|-------------|
| `CrossChainBridgeListener` | Main orchestrator | `start_listening()`, `stop()` |
| `BridgeStateManager` | Event state & metrics | `add_event()`, `aggregate_signatures()` |
| `EventDecoder` | ABI decoding | `decode_deposit_event()`, `decode_signature_event()` |
| `ChainConfig` | Chain connections | `connect()`, Web3 wrapper |

**Design Patterns:**
- **Observer Pattern**: Event listening
- **State Pattern**: Bridge state management
- **Thread Pool**: Concurrent chain monitoring
- **Data Classes**: Immutable event structures

## How it Works 🔄

1. **Initialization**: Loads chain configs and establishes Web3 connections
2. **Block Polling**: Monitors new blocks (~12s intervals per chain)
3. **Event Detection**: Filters bridge contract transactions
4. **Event Decoding**: ABI-decodes Deposit/Withdrawal/Signature events
5. **Validation**: Checks amounts, addresses, nonces
6. **State Management**: Thread-safe event storage & signature aggregation
7. **SORA Submission**: Forwards validated events to SORA parachain
8. **Metrics**: Tracks processing stats

```
EVM Chain 1 ──(Deposit Event)──┐
EVM Chain 2 ──(Signature)──────┼─── BridgeStateManager ─── SORA Parachain
EVM Chain N ──(Withdrawal)─────┘
                                    ↑
                               Metrics & Logging
```

## Usage Example 📖

### 1. Install Dependencies
```bash
pip install -r requirements.txt
```

### 2. Run the Listener
```bash
python sora_cross_chain_bridge_listener.py
```

### 3. Expected Output
```
2026-04-01 11:00:01 [INFO] Connected to Ethereum Mainnet (Chain ID: 1)
2026-04-01 11:00:02 [INFO] Connected to BSC Mainnet (Chain ID: 56)
2026-04-01 11:00:03 [INFO] 🚀 Starting SORA Bridge Listener on 2 chains
2026-04-01 11:00:15 [INFO] 📥 New Deposit event added: 0xabc123...
2026-04-01 11:00:17 [INFO] 🔄 Processing Deposit: 0xabc123...
2026-04-01 11:00:19 [INFO] ✅ Event submitted to SORA: 0xabc123...
```

### 4. Configuration (Optional)
Create `bridge_config.json`:
```json
{
  "chains": [
    {
      "name": "Ethereum",
      "rpc_url": "https://eth.llamarpc.com",
      "chain_id": 1,
      "bridge_address": "0xYourBridgeAddress"
    }
  ]
}
```

### 5. Monitoring
Check `sora_bridge_listener.log` and console metrics.

## Production Deployment 🛠️

```bash
# Using systemd
sudo cp sora-listener.service /etc/systemd/system/
sudo systemctl enable sora-listener
sudo systemctl start sora-listener

# Docker
docker build -t sora-bridge-listener .
docker run -d --name listener sora-bridge-listener
```

## Error Handling & Reliability 🔒

✅ **Connection retries** with exponential backoff
✅ **Event validation** (amounts, addresses)
✅ **Thread safety** with locks
✅ **Graceful shutdown** on SIGINT
✅ **Metrics tracking**
✅ **Comprehensive logging**

## External Integrations 🌐

- **SORA Parachain**: Event forwarding endpoint
- **Web3.py**: EVM chain connections
- **ETH-ABI**: Event decoding
- **Requests**: HTTP submissions

## License
MIT License - see [LICENSE](LICENSE) file.

---
*Built for the SORA network - Designing a Better World Through Blockchain*
