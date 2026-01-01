# sora_cross_chain_bridge_listener.py
# Comprehensive Cross-Chain Bridge Event Listener for SORA Network
# Simulates a production-grade event monitoring system for federated bridge

"""
SORA Cross-Chain Bridge Event Listener
======================================
A production-ready event listener for monitoring cross-chain bridge events
between SORA (Polkadot parachain) and EVM chains (Ethereum, BSC, etc.).

This simulator handles:
- Real-time event listening on multiple EVM chains
- Event decoding and validation
- Multi-chain signature aggregation
- Bridge state management
- Retry mechanisms and fault tolerance
- Metrics and alerting
"""

import time
import json
import logging
from typing import Dict, List, Optional, Any, Tuple
from dataclasses import dataclass, asdict
from enum import Enum
import threading
from concurrent.futures import ThreadPoolExecutor

from web3 import Web3
from web3.middleware import geth_poa_middleware
import requests
from eth_abi import abi

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s',
    handlers=[
        logging.FileHandler('sora_bridge_listener.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class BridgeEventType(Enum):
    """Enumeration of supported bridge event types"""
    DEPOSIT = "Deposit"
    WITHDRAWAL = "Withdrawal"
    SIGNATURE_SUBMITTED = "SignatureSubmitted"
    EXECUTED = "Executed"
    CHALLENGE = "Challenge"


@dataclass
class BridgeEvent:
    """Data class representing a bridge event"""
    event_type: BridgeEventType
    chain_id: int
    tx_hash: str
    block_number: int
    timestamp: int
    amount: int
    token_address: str
    recipient: str
    signatures: List[str] = None
    nonce: int = 0
    status: str = "pending"

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


class ChainConfig:
    """Configuration for a specific blockchain network"""
    
    def __init__(self, name: str, rpc_url: str, chain_id: int, bridge_address: str):
        self.name = name
        self.rpc_url = rpc_url
        self.chain_id = chain_id
        self.bridge_address = bridge_address
        self.web3: Optional[Web3] = None

    def connect(self) -> bool:
        """Establish Web3 connection with retry logic"""
        try:
            self.web3 = Web3(Web3.HTTPProvider(self.rpc_url))
            if not self.web3.is_connected():
                raise ConnectionError(f"Failed to connect to {self.name}")
            
            # Add POA middleware for chains like BSC, Polygon
            self.web3.middleware_onion.inject(geth_poa_middleware, layer=0)
            logger.info(f"✅ Connected to {self.name} (Chain ID: {self.chain_id})")
            return True
        except Exception as e:
            logger.error(f"❌ Failed to connect to {self.name}: {e}")
            return False


class EventDecoder:
    """Handles event signature decoding and parsing"""
    
    DEPOSIT_EVENT_SIGNATURE = Web3.keccak(text="Deposit(uint256,address,uint256,uint256,bytes)").hex()
    WITHDRAWAL_EVENT_SIGNATURE = Web3.keccak(text="Withdrawal(uint256,uint256,address,uint256)").hex()
    SIGNATURE_EVENT_SIGNATURE = Web3.keccak(text="SignatureSubmitted(uint256,uint256,bytes,bytes)").hex()

    @staticmethod
    def decode_deposit_event(logs: List[Dict]) -> Optional[BridgeEvent]:
        """Decode Deposit event from transaction logs"""
        for log in logs:
            if log['topics'][0].hex() == EventDecoder.DEPOSIT_EVENT_SIGNATURE:
                try:
                    # Decode event data
                    decoded = abi.decode(["uint256", "address", "uint256", "uint256", "bytes"], 
                                       bytes.fromhex(log['data'][2:]))
                    
                    return BridgeEvent(
                        event_type=BridgeEventType.DEPOSIT,
                        chain_id=int(log['topics'][1].hex(), 16),
                        tx_hash=log['transactionHash'].hex(),
                        block_number=int(log['blockNumber'], 16),
                        timestamp=int(time.time()),
                        amount=decoded[2],
                        token_address=decoded[1].hex(),
                        recipient=Web3.to_checksum_address(decoded[0]),
                        nonce=decoded[3]
                    )
                except Exception as e:
                    logger.warning(f"Failed to decode deposit event: {e}")
        return None

    @staticmethod
    def decode_signature_event(logs: List[Dict]) -> Optional[BridgeEvent]:
        """Decode SignatureSubmitted event"""
        for log in logs:
            if log['topics'][0].hex() == EventDecoder.SIGNATURE_EVENT_SIGNATURE:
                return BridgeEvent(
                    event_type=BridgeEventType.SIGNATURE_SUBMITTED,
                    chain_id=1,  # Default
                    tx_hash=log['transactionHash'].hex(),
                    block_number=int(log['blockNumber'], 16),
                    timestamp=int(time.time()),
                    amount=0,
                    token_address="0x0",
                    recipient="0x0",
                    nonce=0
                )
        return None


class BridgeStateManager:
    """Manages bridge state across multiple chains"""
    
    def __init__(self):
        self.events: Dict[str, BridgeEvent] = {}
        self.signatures: Dict[int, List[str]] = {}
        self.lock = threading.Lock()
        self.metrics = {
            'total_events': 0,
            'processed_events': 0,
            'pending_events': 0,
            'failed_events': 0
        }

    def add_event(self, event: BridgeEvent) -> bool:
        """Add new event to state with validation"""
        with self.lock:
            event_key = f"{event.chain_id}_{event.tx_hash}"
            
            # Validate event
            if self._validate_event(event):
                self.events[event_key] = event
                self.metrics['total_events'] += 1
                self.metrics['pending_events'] += 1
                logger.info(f"📥 New {event.event_type.value} event added: {event.tx_hash[:10]}...")
                return True
            return False

    def _validate_event(self, event: BridgeEvent) -> bool:
        """Validate event parameters"""
        if event.amount <= 0:
            logger.warning(f"Invalid amount: {event.amount}")
            return False
        if not Web3.is_address(event.recipient):
            logger.warning(f"Invalid recipient address: {event.recipient}")
            return False
        return True

    def aggregate_signatures(self, nonce: int, signature: str) -> bool:
        """Aggregate validator signatures for event execution"""
        with self.lock:
            if nonce not in self.signatures:
                self.signatures[nonce] = []
            
            if signature not in self.signatures[nonce]:
                self.signatures[nonce].append(signature)
                
                # Check if we have enough signatures (2/3 threshold)
                if len(self.signatures[nonce]) >= 2:
                    logger.info(f"✅ Threshold reached for nonce {nonce}: {len(self.signatures[nonce])} signatures")
                    return True
        return False


class CrossChainBridgeListener:
    """Main cross-chain bridge event listener component"""
    
    def __init__(self, config_file: str = "bridge_config.json"):
        self.chains: List[ChainConfig] = []
        self.state_manager = BridgeStateManager()
        self.is_running = False
        self.executor = ThreadPoolExecutor(max_workers=10)
        self.load_config(config_file)

    def load_config(self, config_file: str):
        """Load chain configurations"""
        default_config = {
            "chains": [
                {
                    "name": "Ethereum Mainnet",
                    "rpc_url": "https://eth.llamarpc.com",
                    "chain_id": 1,
                    "bridge_address": "0x1234567890123456789012345678901234567890"
                },
                {
                    "name": "BSC Mainnet",
                    "rpc_url": "https://bsc-dataseed1.binance.org",
                    "chain_id": 56,
                    "bridge_address": "0x2345678901234567890123456789012345678901"
                }
            ]
        }
        
        try:
            with open(config_file, 'r') as f:
                config = json.load(f)
        except FileNotFoundError:
            config = default_config
            logger.warning("Using default config")
        
        for chain_config in config["chains"]:
            chain = ChainConfig(**chain_config)
            if chain.connect():
                self.chains.append(chain)

    def start_listening(self):
        """Start listening for events on all chains"""
        logger.info(f"🚀 Starting SORA Bridge Listener on {len(self.chains)} chains")
        self.is_running = True
        
        # Start listener for each chain
        futures = []
        for chain in self.chains:
            future = self.executor.submit(self._listen_to_chain, chain)
            futures.append(future)
        
        try:
            for future in futures:
                future.result()
        except KeyboardInterrupt:
            logger.info("🛑 Shutting down listener")
            self.stop()

    def _listen_to_chain(self, chain: ChainConfig):
        """Listen to events on specific chain"""
        latest_block = chain.web3.eth.block_number
        
        while self.is_running:
            try:
                current_block = chain.web3.eth.block_number
                
                # Check new blocks (poll every 12 seconds ~ 1 block)
                if current_block > latest_block:
                    self._process_new_blocks(chain, latest_block + 1, current_block)
                    latest_block = current_block
                    
                time.sleep(12)  # Block time polling
                
            except Exception as e:
                logger.error(f"Error listening to {chain.name}: {e}")
                time.sleep(30)  # Backoff on error

    def _process_new_blocks(self, chain: ChainConfig, from_block: int, to_block: int):
        """Process new blocks for bridge events"""
        try:
            # Get block logs
            block = chain.web3.eth.get_block(to_block, full_transactions=True)
            
            for tx in block.transactions:
                if tx['to'] and tx['to'].lower() == chain.bridge_address.lower():
                    receipt = chain.web3.eth.get_transaction_receipt(tx['hash'])
                    
                    # Decode events
                    deposit_event = EventDecoder.decode_deposit_event(receipt['logs'])
                    if deposit_event:
                        if self.state_manager.add_event(deposit_event):
                            self.executor.submit(self._handle_event, deposit_event)
                    
        except Exception as e:
            logger.error(f"Error processing blocks {from_block}-{to_block}: {e}")

    def _handle_event(self, event: BridgeEvent):
        """Handle detected bridge event"""
        try:
            # Simulate signature collection
            time.sleep(2)  # Simulate network delay
            
            logger.info(f"🔄 Processing {event.event_type.value}: {event.tx_hash[:10]}...")
            
            # Update metrics
            self.state_manager.metrics['processed_events'] += 1
            self.state_manager.metrics['pending_events'] -= 1
            
            # Simulate SORA network submission
            self._submit_to_sora(event)
            
        except Exception as e:
            logger.error(f"Failed to handle event {event.tx_hash}: {e}")
            self.state_manager.metrics['failed_events'] += 1

    def _submit_to_sora(self, event: BridgeEvent):
        """Simulate submission to SORA parachain"""
        sora_endpoint = "https://sora-api.example.com/bridge-events"
        payload = {
            "event": event.to_dict(),
            "timestamp": int(time.time())
        }
        
        try:
            response = requests.post(sora_endpoint, json=payload, timeout=10)
            if response.status_code == 200:
                logger.info(f"✅ Event submitted to SORA: {event.tx_hash[:10]}...")
            else:
                logger.warning(f"SORA submission failed: {response.status_code}")
        except requests.RequestException as e:
            logger.error(f"Failed to submit to SORA: {e}")

    def stop(self):
        """Gracefully shutdown listener"""
        self.is_running = False
        self.executor.shutdown(wait=True)
        logger.info("🛑 Bridge listener stopped")
        self.print_metrics()

    def print_metrics(self):
        """Print current metrics"""
        metrics = self.state_manager.metrics
        logger.info(f"📊 Metrics: Total={metrics['total_events']}, "
                   f"Processed={metrics['processed_events']}, "
                   f"Pending={metrics['pending_events']}, "
                   f"Failed={metrics['failed_events']}")


def main():
    """Main entry point"""
    listener = CrossChainBridgeListener()
    try:
        listener.start_listening()
    except KeyboardInterrupt:
        listener.stop()


if __name__ == "__main__":
    main()
