#!/usr/bin/env python3
"""
Reliable EVM native-coin batch sender v7.

Design goals:
- one payment is never silently re-sent with a new nonce after broadcasting;
- transactions from the same source address are serialized in deterministic input order;
- EIP-1559 and legacy fee support with explicit fee caps;
- append-only JSONL journal (no O(n²) rewrites);
- crash-safe resumable runs using deterministic payment IDs, chain-bound journals and pre-broadcast journaling;
- unresolved resumed payments block later payments from the same source;
- graceful shutdown and clear "pending/unknown" outcomes;
- private keys are never written to logs or result files.

Input wallets.json example:
[
  {
    "from_address": "0x...",
    "to_address": "0x...",
    "private_key": "0x...",
    "value": "0.01",
    "id": "optional-external-id"
  }
]
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import logging
import math
import os
import random
import re
import tempfile
import signal
import threading
import time
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field, replace
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from web3 import Web3
from eth_account import Account
from web3.exceptions import TransactionNotFound
from web3.providers.rpc import HTTPProvider


# =============================================================================
# CONFIG
# =============================================================================


def env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    value = raw.strip().lower()
    if value in {"1", "true", "yes", "on"}:
        return True
    if value in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"{name} must be one of: 1/0, true/false, yes/no, on/off")


@dataclass(frozen=True)
class Config:
    # Network
    chain_id: int = int(os.getenv("CHAIN_ID", "1"))
    network: str = os.getenv("NETWORK", "mainnet")
    rpc_url: Optional[str] = os.getenv("RPC_URL")
    infura_project_id: Optional[str] = os.getenv("INFURA_PROJECT_ID")

    # Concurrency
    max_workers: int = int(os.getenv("MAX_WORKERS", "20"))

    # Sending / replacement
    max_replacements: int = int(os.getenv("MAX_REPLACEMENTS", "4"))
    replacement_bump_percent: int = int(os.getenv("REPLACEMENT_BUMP_PERCENT", "15"))
    min_bump_gwei: Decimal = Decimal(os.getenv("MIN_BUMP_GWEI", "1"))
    broadcast_retries: int = int(os.getenv("BROADCAST_RETRIES", "3"))

    # Fees
    priority_fee_gwei: Decimal = Decimal(os.getenv("PRIORITY_FEE_GWEI", "2"))
    max_fee_multiplier: Decimal = Decimal(os.getenv("MAX_FEE_MULTIPLIER", "2"))
    max_fee_cap_gwei: Decimal = Decimal(os.getenv("MAX_FEE_CAP_GWEI", "200"))

    # Gas
    gas_safety_multiplier: Decimal = Decimal(os.getenv("GAS_SAFETY_MULTIPLIER", "1.15"))
    allow_gas_fallback: bool = env_bool("ALLOW_GAS_FALLBACK", False)
    gas_limit_fallback: int = int(os.getenv("GAS_LIMIT_FALLBACK", "21000"))

    # Receipt / pending tracking
    receipt_timeout: float = float(os.getenv("RECEIPT_TIMEOUT", "180"))
    receipt_poll: float = float(os.getenv("RECEIPT_POLL", "2"))
    confirmations: int = int(os.getenv("CONFIRMATIONS", "2"))
    final_pending_wait: float = float(os.getenv("FINAL_PENDING_WAIT", "30"))

    # RPC
    rpc_timeout: float = float(os.getenv("RPC_TIMEOUT", "30"))
    rpc_retries: int = int(os.getenv("RPC_RETRIES", "3"))
    session_pool_size: int = int(os.getenv("SESSION_POOL_SIZE", "100"))

    # Files
    wallets_file: str = os.getenv("WALLETS_FILE", "wallets.json")
    journal_file: str = os.getenv("JOURNAL_FILE", "sender_journal.jsonl")
    summary_file: str = os.getenv("SUMMARY_FILE", "sender_summary.json")

    # Runtime / safety
    dry_run: bool = env_bool("DRY_RUN", False)
    resume: bool = env_bool("RESUME", True)
    fail_on_duplicate_payment: bool = env_bool("FAIL_ON_DUPLICATE_PAYMENT", True)
    retry_unresolved: bool = env_bool("RETRY_UNRESOLVED", False)
    log_level: str = os.getenv("LOG_LEVEL", "INFO").upper()

    def validate(self) -> None:
        for name in (
            "min_bump_gwei", "priority_fee_gwei", "max_fee_multiplier",
            "max_fee_cap_gwei", "gas_safety_multiplier",
        ):
            if not getattr(self, name).is_finite():
                raise SafeError(f"{name.upper()} must be finite")
        for name in ("receipt_timeout", "receipt_poll", "final_pending_wait", "rpc_timeout"):
            if not math.isfinite(getattr(self, name)):
                raise SafeError(f"{name.upper()} must be finite")
        if self.chain_id <= 0:
            raise SafeError("CHAIN_ID must be positive")
        if self.max_workers <= 0:
            raise SafeError("MAX_WORKERS must be positive")
        if self.max_replacements < 0:
            raise SafeError("MAX_REPLACEMENTS cannot be negative")
        if self.broadcast_retries <= 0:
            raise SafeError("BROADCAST_RETRIES must be positive")
        if self.replacement_bump_percent < 10:
            raise SafeError("REPLACEMENT_BUMP_PERCENT should be at least 10")
        if self.min_bump_gwei <= 0:
            raise SafeError("MIN_BUMP_GWEI must be positive")
        if self.priority_fee_gwei < 0:
            raise SafeError("PRIORITY_FEE_GWEI cannot be negative")
        if self.max_fee_multiplier < 1:
            raise SafeError("MAX_FEE_MULTIPLIER must be >= 1")
        if self.max_fee_cap_gwei <= 0:
            raise SafeError("MAX_FEE_CAP_GWEI must be positive")
        if self.gas_safety_multiplier < 1:
            raise SafeError("GAS_SAFETY_MULTIPLIER must be >= 1")
        if self.receipt_timeout <= 0 or self.receipt_poll <= 0:
            raise SafeError("receipt timeout/poll values must be positive")
        if self.confirmations <= 0:
            raise SafeError("CONFIRMATIONS must be positive")
        if self.final_pending_wait < 0:
            raise SafeError("FINAL_PENDING_WAIT cannot be negative")
        if self.rpc_timeout <= 0 or self.rpc_retries < 0:
            raise SafeError("RPC_TIMEOUT must be positive and RPC_RETRIES cannot be negative")
        if self.session_pool_size <= 0:
            raise SafeError("SESSION_POOL_SIZE must be positive")
        if self.gas_limit_fallback < 21_000:
            raise SafeError("GAS_LIMIT_FALLBACK must be at least 21000")
        journal = Path(self.journal_file).resolve()
        paths = [Path(self.wallets_file).resolve(), journal, Path(self.summary_file).resolve(),
                 journal.with_name(journal.name + ".lock").resolve()]
        for index, path in enumerate(paths):
            for previous in paths[:index]:
                if path == previous or (path.exists() and previous.exists() and path.samefile(previous)):
                    raise SafeError("Wallet, journal, summary and journal lock must be different files")


CONFIG = Config()


# =============================================================================
# LOGGING / GLOBAL STATE
# =============================================================================

logging.basicConfig(
    level=getattr(logging, CONFIG.log_level, logging.INFO),
    format="%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s",
)
logger = logging.getLogger("evm_sender")
# RPC debug logs can contain credentials, signed payloads and request URLs.
for library in ("web3", "urllib3", "requests", "eth_account"):
    logging.getLogger(library).setLevel(logging.WARNING)


class JournalError(RuntimeError):
    """Persistence failed: no further broadcasts should be initiated."""


class SafeError(RuntimeError):
    """An application-generated error safe to include in logs and outcomes."""


def error_description(exc: Exception) -> str:
    # Never persist arbitrary RPC/signing exceptions; they may echo secrets.
    if isinstance(exc, (SafeError, JournalError)):
        return str(exc)
    message = str(exc).lower()
    for phrase in ("nonce too low", "insufficient funds", "replacement transaction underpriced",
                   "execution reverted", "rate limit", "too many requests"):
        if phrase in message:
            return f"{type(exc).__name__}: {phrase}"
    return type(exc).__name__

STOP = threading.Event()
JOURNAL_LOCK = threading.Lock()
SUMMARY_LOCK = threading.Lock()
THREAD_LOCAL = threading.local()
ADDRESS_LOCKS: dict[str, threading.Lock] = {}
ADDRESS_LOCKS_GUARD = threading.Lock()
BLOCKED_SOURCES: set[str] = set()
BLOCKED_SOURCES_GUARD = threading.Lock()


# =============================================================================
# MODELS
# =============================================================================

@dataclass(frozen=True)
class Payment:
    payment_id: str
    source_index: int
    from_address: str
    to_address: str
    private_key: str = field(repr=False)
    value_eth: Decimal
    value_wei: int


@dataclass(frozen=True)
class ResumeInfo:
    payment_id: str
    chain_id: Optional[int]
    last_state: str
    nonce: Optional[int]
    tx_hashes: tuple[str, ...]
    last_fees: Optional[dict[str, int]]
    last_replacement_index: int
    from_address: Optional[str]
    to_address: Optional[str]
    value_wei: Optional[int]
    last_gas: Optional[int] = None
    # Highest settled nonce, even if a later retry failed before signing.
    highest_settled_nonce: Optional[int] = None


@dataclass(frozen=True)
class Outcome:
    payment_id: str
    ok: bool
    state: str
    reason: str
    from_address: str
    to_address: str
    value_eth: str
    value_wei: int
    nonce: Optional[int] = None
    tx_hash: Optional[str] = None
    tx_hashes: tuple[str, ...] = ()
    receipt: Optional[dict[str, Any]] = None
    dry_run_tx: Optional[dict[str, Any]] = None
    elapsed_seconds: Optional[float] = None
    timestamp: float = field(default_factory=time.time)


# =============================================================================
# HELPERS
# =============================================================================


def interruptible_sleep(seconds: float) -> bool:
    """Return True when interrupted by STOP."""
    return STOP.wait(max(0.0, seconds))


def backoff(attempt: int, cap: float = 20.0) -> float:
    # Saturate the exponent: an extreme retry count must not overflow a float.
    return min(cap, 0.75 * (2 ** min(max(attempt, 0), 20))) + random.uniform(0.05, 0.5)


def short(address: str) -> str:
    return f"{address[:6]}...{address[-4:]}" if len(address) >= 12 else address


def jsonable(value: Any) -> Any:
    if isinstance(value, bytes):
        return Web3.to_hex(value)
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, Mapping):
        return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [jsonable(v) for v in value]
    return value


def raw_transaction(signed_tx: Any) -> bytes:
    raw = getattr(signed_tx, "raw_transaction", None)
    if raw is None:
        raw = getattr(signed_tx, "rawTransaction", None)
    if raw is None:
        raise AttributeError("Signed transaction has no raw transaction field")
    return raw


def normalize_tx_hash(tx_hash: Any) -> str:
    value = tx_hash if isinstance(tx_hash, str) else Web3.to_hex(tx_hash)
    if not re.fullmatch(r"(?:0[xX])?[0-9a-fA-F]{64}", value):
        raise ValueError("Invalid transaction or block hash")
    return "0x" + value.removeprefix("0x").removeprefix("0X").lower()


def ceil_scaled(value: Decimal, scale: int) -> int:
    """Multiply and round upward without the ambient Decimal precision limit."""
    numerator, denominator = value.as_integer_ratio()
    return -(-(numerator * scale) // denominator)


def gwei_to_wei(value: Decimal) -> int:
    return ceil_scaled(value, 10**9)


def address_lock(address: str) -> threading.Lock:
    key = address.lower()
    with ADDRESS_LOCKS_GUARD:
        lock = ADDRESS_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            ADDRESS_LOCKS[key] = lock
        return lock


def mark_source_blocked(address: str) -> None:
    with BLOCKED_SOURCES_GUARD:
        BLOCKED_SOURCES.add(address.lower())


def source_is_blocked(address: str) -> bool:
    with BLOCKED_SOURCES_GUARD:
        return address.lower() in BLOCKED_SOURCES


def payment_fingerprint(chain_id: int, from_address: str, to_address: str, value_wei: int, external_id: str = "") -> str:
    canonical = f"{chain_id}|{from_address.lower()}|{to_address.lower()}|{value_wei}|{external_id.strip()}"
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


# =============================================================================
# RPC / WEB3 (THREAD-LOCAL SESSION)
# =============================================================================


def get_rpc_url(config: Config) -> str:
    if config.rpc_url:
        return config.rpc_url
    if config.infura_project_id:
        return f"https://{config.network}.infura.io/v3/{config.infura_project_id}"
    raise SafeError("Set RPC_URL or INFURA_PROJECT_ID")


class InterruptibleRetry(Retry):
    """Honor server retry delays, but allow shutdown to interrupt backoff."""

    def sleep(self, response: Any = None) -> None:
        delay = self.get_retry_after(response) if response is not None and self.respect_retry_after_header else None
        if delay is None:
            delay = self.get_backoff_time()
        if interruptible_sleep(delay):
            raise InterruptedError("shutdown requested during RPC retry")


def create_session(config: Config) -> requests.Session:
    retry = InterruptibleRetry(
        total=config.rpc_retries,
        connect=config.rpc_retries,
        read=config.rpc_retries,
        status=config.rpc_retries,
        backoff_factor=0.4,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"POST"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    adapter = HTTPAdapter(
        pool_connections=config.session_pool_size,
        pool_maxsize=config.session_pool_size,
        max_retries=retry,
        pool_block=True,
    )
    session = requests.Session()
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


def make_provider(config: Config, session: requests.Session) -> HTTPProvider:
    # web3.py v6/v7 accepts `session=`. Older releases may not, so fall back.
    try:
        return HTTPProvider(
            endpoint_uri=get_rpc_url(config),
            request_kwargs={"timeout": config.rpc_timeout},
            session=session,
        )
    except TypeError:
        return HTTPProvider(
            endpoint_uri=get_rpc_url(config),
            request_kwargs={"timeout": config.rpc_timeout},
        )


def web3(config: Config) -> Web3:
    client = getattr(THREAD_LOCAL, "web3", None)
    if client is not None and getattr(THREAD_LOCAL, "config", None) == config:
        return client
    old_session = getattr(THREAD_LOCAL, "session", None)
    if old_session is not None:
        old_session.close()
    THREAD_LOCAL.web3 = None
    THREAD_LOCAL.session = None
    session = create_session(config)
    try:
        client = Web3(make_provider(config, session))
        # eth_chainId itself verifies connectivity without an extra web3_clientVersion request.
        actual_chain_id = int(client.eth.chain_id)
        if actual_chain_id != config.chain_id:
            raise SafeError(f"Wrong chain connected: expected={config.chain_id}, got={actual_chain_id}")
    except BaseException:
        session.close()
        raise
    THREAD_LOCAL.session = session
    THREAD_LOCAL.web3 = client
    THREAD_LOCAL.config = config
    return client


def verify_connection(config: Config) -> None:
    client = web3(config)
    latest = int(client.eth.block_number)
    logger.info(
        "Connected | chain_id=%s | network=%s | latest_block=%s",
        config.chain_id,
        config.network,
        latest,
    )


# =============================================================================
# JOURNAL / RESUME
# =============================================================================


@contextmanager
def journal_run_lock(journal_path: Path) -> Iterable[None]:
    """Hold a cross-process, crash-released lock for the whole run.

    A separate lock file is used so append-only journal writes stay independent.
    On both Windows and POSIX, the operating system releases the lock after a crash.
    """
    lock_path = journal_path.with_name(journal_path.name + ".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+b") as handle:
        if os.name == "nt":
            import msvcrt

            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                handle.write(b"1")
                handle.flush()
            handle.seek(0)
            try:
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError as exc:
                raise SafeError(f"Journal is already in use: {journal_path}") from exc
            try:
                yield
            finally:
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                raise SafeError(f"Journal is already in use: {journal_path}") from exc
            try:
                yield
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def fsync_directory(path: Path) -> None:
    if os.name == "nt":
        return
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def append_jsonl(path: Path, record: Mapping[str, Any]) -> None:
    try:
        line = json.dumps(jsonable(dict(record)), ensure_ascii=True, separators=(",", ":"), allow_nan=False)
        with JOURNAL_LOCK:
            path.parent.mkdir(parents=True, exist_ok=True)
            new_file = not path.exists()
            with path.open("a+b") as fh:
                # A complete last record without a newline is legal JSONL. A partial
                # record is rejected by resume loading before any real send.
                if fh.seek(0, os.SEEK_END):
                    fh.seek(-1, os.SEEK_END)
                    if fh.read(1) != b"\n":
                        fh.write(b"\n")
                fh.write((line + "\n").encode("utf-8"))
                fh.flush()
                os.fsync(fh.fileno())
            if new_file:
                fsync_directory(path.parent)
    except Exception as exc:
        STOP.set()
        raise JournalError("Journal write failed; broadcasts stopped") from exc


def persist_outcome(config: Config, outcome: Outcome) -> None:
    if not config.dry_run:
        append_jsonl(Path(config.journal_file),
                     {"record_type": "outcome", "chain_id": config.chain_id, **asdict(outcome)})


def journal_uint(value: Any, field_name: str, line_no: int) -> int:
    # Numeric strings are accepted for compatibility with older journal files.
    if type(value) is int:
        result = value
    elif isinstance(value, str) and re.fullmatch(r"[0-9]+", value):
        result = int(value)
    else:
        raise SafeError(f"Invalid {field_name} in journal line {line_no}")
    if not 0 <= result < 2**256:
        raise SafeError(f"Invalid {field_name} in journal line {line_no}")
    return result


def load_resume_index(path: Path) -> dict[str, ResumeInfo]:
    """Build conservative recovery metadata for the payment's latest nonce only.

    A payment may legitimately get a fresh nonce after a *reverted* transaction. Hashes
    from that old nonce must never be mixed with a later unresolved attempt.
    """
    if not path.exists():
        return {}

    grouped: dict[str, dict[str, Any]] = {}
    with path.open("r", encoding="utf-8") as fh:
        for line_no, line in enumerate(fh, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                item = json.loads(line)
            except json.JSONDecodeError as exc:
                # Skipping a damaged payment record can cause a duplicate on resume.
                raise SafeError(f"Invalid JSON in journal line {line_no}; inspect before resuming") from exc
            if not isinstance(item, dict):
                raise SafeError(f"Invalid journal record at line {line_no}: expected object")

            if item.get("state") == "dry_run":
                continue  # Older versions wrote simulations into the live journal.
            payment_id = item.get("payment_id")
            if not payment_id:
                raise SafeError(f"Journal record at line {line_no} has no payment_id")
            payment_id = str(payment_id)
            bucket = grouped.setdefault(
                payment_id,
                {
                    "last": None,
                    "highest_settled_nonce": None,
                    "chain_id": None,
                    "by_nonce": {},
                    "from_address": None,
                    "to_address": None,
                    "value_wei": None,
                },
            )
            # Never let a later entry silently change the chain or identity of an
            # existing payment. The previous behavior trusted the last value,
            # potentially treating a mixed/corrupt journal as safely completed.
            if item.get("chain_id") is None:
                raise SafeError(f"Journal record at line {line_no} has no chain_id")
            chain_id = journal_uint(item["chain_id"], "chain_id", line_no)
            if chain_id <= 0:
                raise SafeError(f"Invalid chain_id in journal line {line_no}")
            if bucket["chain_id"] is not None and bucket["chain_id"] != chain_id:
                raise SafeError(f"Conflicting chain_id for payment {payment_id!r} at line {line_no}")
            bucket["chain_id"] = chain_id

            for key in ("from_address", "to_address", "value_wei"):
                value = item.get(key)
                if value is None:
                    continue
                if key == "value_wei":
                    value = journal_uint(value, key, line_no)
                    if value == 0:
                        raise SafeError(f"Invalid value_wei in journal line {line_no}")
                else:
                    if not isinstance(value, str) or not Web3.is_address(value):
                        raise SafeError(f"Invalid {key} in journal line {line_no}")
                    value = value.lower()
                if bucket[key] is not None and bucket[key] != value:
                    raise SafeError(f"Conflicting {key} for payment {payment_id!r} at line {line_no}")
                bucket[key] = value
            state = item.get("state")
            if state not in {"signed", "broadcast", "confirmed", "reverted", "failed", "stopped", "pending", "unknown"}:
                raise SafeError(f"Invalid state in journal line {line_no}")
            previous = bucket["last"]
            nonce_value = item.get("nonce")
            nonce = journal_uint(nonce_value, "nonce", line_no) if nonce_value is not None else None
            item["nonce"] = nonce
            listed_hashes = item.get("tx_hashes", [])
            if not isinstance(listed_hashes, (list, tuple)):
                raise SafeError(f"Invalid hash list at journal line {line_no}")
            hashes = [normalize_tx_hash(h) for h in
                      [*listed_hashes, item.get("expected_hash"), item.get("tx_hash")] if h is not None]
            if state in {"signed", "broadcast", "confirmed", "reverted"} and (nonce is None or not hashes):
                raise SafeError(f"Missing nonce or hash for {state} in journal line {line_no}")
            if nonce is None and hashes:
                # v6 could log a recovery RPC error before assigning the already
                # journaled nonce. Accept only hashes linked to that known attempt.
                old_nonce = previous.get("nonce") if previous else None
                old_hashes = bucket["by_nonce"].get(old_nonce, {}).get("hashes", [])
                if old_nonce is None or not set(hashes).issubset(old_hashes) or state not in {"unknown", "pending", "stopped", "failed"}:
                    raise SafeError(f"Transaction hash without known nonce in journal line {line_no}")
                nonce = item["nonce"] = old_nonce
            if previous:
                previous_nonce = previous.get("nonce")
                previous_state = previous["state"]
                previous_hashes = bucket["by_nonce"].get(previous_nonce, {}).get("hashes", [])
                if previous_state == "confirmed":
                    if nonce is None and state in {"stopped", "failed", "unknown", "pending"}:
                        continue
                    if state != "confirmed" or nonce != previous_nonce:
                        raise SafeError(f"Conflicting record after confirmation at journal line {line_no}")
                previous_unresolved = previous_state in {"signed", "broadcast", "pending", "unknown"} or (
                    bool(previous_hashes) and previous_state not in {"confirmed", "reverted"}
                )
                if previous_unresolved:
                    if nonce is None and previous_nonce is not None:
                        # A stopped/error outcome without a nonce cannot erase a known attempt.
                        continue
                    if nonce != previous_nonce:
                        raise SafeError(f"Unresolved payment changed nonce at journal line {line_no}")
                    if state in {"stopped", "failed"} and not previous_hashes:
                        continue  # An ambiguous hashless attempt still needs manual review.
                if nonce is None and state == "stopped":
                    continue
            highest = bucket["highest_settled_nonce"]
            if nonce is not None and highest is not None and nonce <= highest:
                repeated_settlement = (previous is not None and previous.get("nonce") == nonce
                                       and previous["state"] == state and state in {"confirmed", "reverted"})
                if not repeated_settlement:
                    # v6 could record a stale RPC nonce in a pre-signing failure.
                    if state in {"failed", "stopped"} and not hashes:
                        continue
                    raise SafeError(f"Previously settled nonce reused in journal line {line_no}")
            if state in {"confirmed", "reverted"}:
                highest = bucket["highest_settled_nonce"]
                bucket["highest_settled_nonce"] = max(highest if highest is not None else -1, nonce)
            bucket["last"] = item
            if nonce is not None:
                nonce_bucket = bucket["by_nonce"].setdefault(
                    nonce,
                    {"hashes": [], "last_fees": None, "last_replacement_index": -1, "last_gas": None},
                )
                for tx_hash in hashes:
                    if tx_hash not in nonce_bucket["hashes"]:
                        nonce_bucket["hashes"].append(tx_hash)
                if item.get("fees") is not None:
                    nonce_bucket["last_fees"] = validate_fee_fields(item["fees"])
                if item.get("replacement_index") is not None:
                    nonce_bucket["last_replacement_index"] = max(
                        int(nonce_bucket["last_replacement_index"]),
                        journal_uint(item["replacement_index"], "replacement_index", line_no),
                    )
                if item.get("gas") is not None:
                    gas = journal_uint(item["gas"], "gas", line_no)
                    if gas < 21_000:
                        raise SafeError(f"Invalid gas limit in journal line {line_no}")
                    nonce_bucket["last_gas"] = gas

    result: dict[str, ResumeInfo] = {}
    for payment_id, bucket in grouped.items():
        last = bucket["last"] or {}
        nonce = int(last["nonce"]) if last.get("nonce") is not None else None
        nonce_bucket = bucket["by_nonce"].get(nonce, {}) if nonce is not None else {}
        result[payment_id] = ResumeInfo(
            payment_id=payment_id,
            chain_id=bucket.get("chain_id"),
            last_state=str(last.get("state", "")),
            nonce=nonce,
            tx_hashes=tuple(nonce_bucket.get("hashes", [])),
            last_fees=nonce_bucket.get("last_fees"),
            last_replacement_index=int(nonce_bucket.get("last_replacement_index", -1)),
            from_address=str(bucket["from_address"]) if bucket["from_address"] is not None else None,
            to_address=str(bucket["to_address"]) if bucket["to_address"] is not None else None,
            value_wei=int(bucket["value_wei"]) if bucket["value_wei"] is not None else None,
            last_gas=nonce_bucket.get("last_gas"),
            highest_settled_nonce=bucket["highest_settled_nonce"],
        )
    return result


def payment_matches_resume(payment: Payment, info: ResumeInfo, config: Config) -> bool:
    """Protect an external payment ID from being accidentally reused for new payment data."""
    return (
        info.chain_id == config.chain_id
        and info.from_address is not None and info.from_address.lower() == payment.from_address.lower()
        and info.to_address is not None and info.to_address.lower() == payment.to_address.lower()
        and info.value_wei == payment.value_wei
    )


def resume_class(info: ResumeInfo) -> str:
    if info.last_state == "confirmed":
        return "completed"
    if info.last_state == "reverted":
        return "retryable"
    # A signed or ambiguous attempt remains unresolved until a receipt settles it.
    if info.tx_hashes or info.last_state in {"signed", "broadcast", "pending", "unknown"}:
        return "unresolved"
    return "retryable"


def append_attempt_event(
    config: Config,
    payment: Payment,
    *,
    state: str,
    nonce: int,
    tx_hash: str,
    fees: Mapping[str, int],
    gas: int,
    replacement_index: int,
    detail: str,
) -> None:
    """Persist transaction identity before/after RPC broadcast.

    The raw transaction and private key are intentionally never stored.
    """
    append_jsonl(
        Path(config.journal_file),
        {
            "record_type": "attempt",
            "chain_id": config.chain_id,
            "payment_id": payment.payment_id,
            "state": state,
            "detail": detail,
            "from_address": payment.from_address,
            "to_address": payment.to_address,
            "value_eth": str(payment.value_eth),
            "value_wei": payment.value_wei,
            "nonce": nonce,
            "tx_hash": tx_hash,
            "fees": dict(fees),
            "gas": gas,
            "replacement_index": replacement_index,
            "timestamp": time.time(),
        },
    )


def atomic_write_json(path: Path, data: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp: Optional[Path] = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", newline="\n",
                                         dir=path.parent, prefix=f".{path.name}.",
                                         suffix=".tmp", delete=False) as fh:
            temp = Path(fh.name)
            json.dump(jsonable(dict(data)), fh, ensure_ascii=True, indent=2, allow_nan=False)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(temp, path)
        try:
            fsync_directory(path.parent)
        except OSError:
            pass  # The journal is authoritative; this is only the summary.
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)


# =============================================================================
# INPUT VALIDATION
# =============================================================================


def parse_payment(item: Any, index: int, config: Config) -> Payment:
    if not isinstance(item, dict):
        raise SafeError("item must be a JSON object")

    required = ("from_address", "to_address", "private_key", "value")
    missing = [key for key in required if key not in item]
    if missing:
        raise SafeError(f"missing fields: {', '.join(missing)}")

    try:
        from_address = Web3.to_checksum_address(str(item["from_address"]).strip())
        to_address = Web3.to_checksum_address(str(item["to_address"]).strip())
    except Exception as exc:
        raise SafeError("invalid address") from exc

    try:
        value_eth = Decimal(str(item["value"]).strip())
    except (InvalidOperation, ValueError) as exc:
        raise SafeError("invalid payment value") from exc
    if not value_eth.is_finite() or value_eth <= 0:
        raise SafeError("value must be a finite positive number")

    # Convert exactly, without Decimal's default 28-digit arithmetic context
    # silently rounding very large or high-precision transfer amounts.
    if value_eth.adjusted() > 59:
        raise SafeError("value exceeds the maximum EVM uint256 amount")
    if value_eth.adjusted() < -18:
        raise SafeError("value is smaller than one wei")
    numerator, denominator = value_eth.as_integer_ratio()
    value_wei, remainder = divmod(numerator * 10**18, denominator)
    if remainder:
        raise SafeError("value has more than 18 decimal places")
    if value_wei >= 2**256:
        raise SafeError("value exceeds the maximum EVM uint256 amount")

    private_key = str(item["private_key"]).strip()
    try:
        account = Account.from_key(private_key)
    except Exception as exc:
        raise SafeError("invalid private key") from exc
    if account.address.lower() != from_address.lower():
        raise SafeError("private key does not match from_address")

    external = item.get("id")
    if external is not None and type(external) not in (str, int):
        raise SafeError("id must be a string or integer")
    external_id = str(external).strip() if external is not None else ""
    payment_id = external_id or payment_fingerprint(config.chain_id, from_address, to_address, value_wei)

    return Payment(
        payment_id=payment_id,
        source_index=index,
        from_address=from_address,
        to_address=to_address,
        private_key=private_key,
        value_eth=value_eth,
        value_wei=value_wei,
    )


def load_payments(config: Config) -> list[Payment]:
    path = Path(config.wallets_file)
    if not path.exists():
        raise SafeError(f"Wallet file not found: {path}")

    with path.open("r", encoding="utf-8-sig") as fh:
        raw = json.load(fh, parse_float=Decimal)
    if not isinstance(raw, list):
        raise SafeError("wallets file must contain a JSON list")

    payments: list[Payment] = []
    errors = 0
    for index, item in enumerate(raw):
        try:
            payments.append(parse_payment(item, index, config))
        except Exception as exc:
            errors += 1
            logger.error("Invalid payment index=%s: %s", index, error_description(exc))

    duplicates: dict[str, list[int]] = {}
    for payment in payments:
        duplicates.setdefault(payment.payment_id, []).append(payment.source_index)
    duplicate_groups = {pid: indexes for pid, indexes in duplicates.items() if len(indexes) > 1}
    if duplicate_groups:
        message = "; ".join(f"{pid[:12]}... at indexes {indexes}" for pid, indexes in duplicate_groups.items())
        if config.fail_on_duplicate_payment:
            raise SafeError(f"Duplicate payment IDs detected: {message}")
        unique: dict[str, Payment] = {}
        for payment in payments:
            prior = unique.setdefault(payment.payment_id, payment)
            if (prior.from_address, prior.to_address, prior.value_wei) != (
                payment.from_address, payment.to_address, payment.value_wei
            ):
                raise SafeError("Duplicate payment ID has conflicting payment data")
        logger.warning("Duplicate payment IDs detected; keeping first: %s", message)
        payments = list(unique.values())

    logger.info("Loaded %s valid payments (%s invalid)", len(payments), errors)
    if errors:
        raise SafeError(f"Input contains {errors} invalid payment(s); fix them before sending")
    return payments


# =============================================================================
# FEES / TRANSACTION BUILDING
# =============================================================================


def fee_cap_wei(config: Config) -> int:
    # A fractional-wei cap must be rounded DOWN, never exceeded by rounding up.
    numerator, denominator = config.max_fee_cap_gwei.as_integer_ratio()
    return numerator * 10**9 // denominator


def validate_fee_fields(fees: Mapping[str, int]) -> dict[str, int]:
    if not isinstance(fees, Mapping):
        raise SafeError("Invalid fee fields")
    keys = set(fees)
    if keys not in ({"gasPrice"}, {"type", "maxPriorityFeePerGas", "maxFeePerGas"}):
        raise SafeError("Invalid fee field names")
    if any(type(value) is not int or not 0 <= value < 2**256 for value in fees.values()):
        raise SafeError("Invalid fee field value")
    if "type" in fees and (fees["type"] != 2 or fees["maxPriorityFeePerGas"] > fees["maxFeePerGas"]):
        raise SafeError("Invalid EIP-1559 fees")
    return dict(fees)


def enforce_fee_cap(fees: Mapping[str, int], config: Config) -> None:
    fees = validate_fee_fields(fees)
    effective = int(fees.get("maxFeePerGas", fees.get("gasPrice", 0)))
    if effective > fee_cap_wei(config):
        raise SafeError(
            f"fee cap exceeded: proposed={Web3.from_wei(effective, 'gwei')} gwei, "
            f"cap={config.max_fee_cap_gwei} gwei"
        )


def initial_fees(client: Web3, config: Config) -> dict[str, int]:
    latest = client.eth.get_block("latest")
    base_fee = latest.get("baseFeePerGas")
    if base_fee is None:
        fees = {"gasPrice": int(client.eth.gas_price)}
    else:
        base_fee_int = int(base_fee)
        priority = gwei_to_wei(config.priority_fee_gwei)
        max_fee = ceil_scaled(config.max_fee_multiplier, base_fee_int) + priority
        fees = {
            "type": 2,
            "maxPriorityFeePerGas": priority,
            "maxFeePerGas": max_fee,
        }
    enforce_fee_cap(fees, config)
    return fees


def bump_fees(client: Web3, previous: Mapping[str, int], config: Config) -> dict[str, int]:
    previous = validate_fee_fields(previous)
    factor = 100 + config.replacement_bump_percent
    minimum_bump = gwei_to_wei(config.min_bump_gwei)

    if "gasPrice" in previous:
        old = int(previous["gasPrice"])
        fees = {"gasPrice": max((old * factor + 99) // 100, old + minimum_bump)}
        enforce_fee_cap(fees, config)
        return fees

    latest = client.eth.get_block("latest")
    base_fee = int(latest.get("baseFeePerGas") or 0)
    old_priority = int(previous["maxPriorityFeePerGas"])
    old_max = int(previous["maxFeePerGas"])
    priority = max((old_priority * factor + 99) // 100, old_priority + minimum_bump)
    max_fee = max(
        (old_max * factor + 99) // 100,
        old_max + minimum_bump,
        ceil_scaled(config.max_fee_multiplier, base_fee) + priority,
    )
    fees = {
        "type": 2,
        "maxPriorityFeePerGas": priority,
        "maxFeePerGas": max_fee,
    }
    enforce_fee_cap(fees, config)
    return fees


def estimate_gas(client: Web3, tx: Mapping[str, Any], config: Config) -> int:
    try:
        estimated = int(client.eth.estimate_gas(dict(tx)))
    except Exception as exc:
        if not config.allow_gas_fallback:
            raise SafeError(f"gas estimation failed: {error_description(exc)}") from exc
        logger.warning("Gas estimation failed; using fallback=%s: %s", config.gas_limit_fallback, error_description(exc))
        estimated = config.gas_limit_fallback

    if estimated < 21_000:
        raise SafeError("RPC returned invalid gas estimate")
    return ceil_scaled(config.gas_safety_multiplier, estimated)


def build_transaction(
    client: Web3,
    payment: Payment,
    nonce: int,
    fees: Mapping[str, int],
    config: Config,
    gas_limit: Optional[int] = None,
) -> dict[str, Any]:
    enforce_fee_cap(fees, config)
    tx: dict[str, Any] = {
        "chainId": config.chain_id,
        "nonce": nonce,
        "from": payment.from_address,
        "to": payment.to_address,
        "value": payment.value_wei,
        **dict(fees),
    }
    # Replacements of a previously signed transaction retain its gas limit.
    # Re-estimating a pending same-nonce transaction can fail at some RPC nodes,
    # and paying to estimate again adds needless RPC traffic.
    tx["gas"] = gas_limit if gas_limit is not None else estimate_gas(client, tx, config)
    return tx


def maximum_cost(tx: Mapping[str, Any]) -> int:
    fee_per_gas = int(tx.get("maxFeePerGas", tx.get("gasPrice", 0)))
    return int(tx["value"]) + int(tx["gas"]) * fee_per_gas


# =============================================================================
# RECEIPT / BROADCAST SAFETY
# =============================================================================


def get_receipt(client: Web3, tx_hash: str) -> Optional[dict[str, Any]]:
    try:
        return jsonable(dict(client.eth.get_transaction_receipt(tx_hash)))
    except TransactionNotFound:
        return None


def receipt_confirmations(client: Web3, receipt: Mapping[str, Any]) -> int:
    number = int(receipt["blockNumber"])
    count = int(client.eth.block_number) - number + 1
    if count <= 0:
        return 0
    canonical = client.eth.get_block(number)
    if normalize_tx_hash(canonical["hash"]) != normalize_tx_hash(receipt["blockHash"]):
        return 0
    return count


def receipt_is_settled(client: Web3, tx_hash: str, receipt: Mapping[str, Any], config: Config) -> bool:
    if normalize_tx_hash(receipt["transactionHash"]) != normalize_tx_hash(tx_hash):
        return False
    # Missing/invalid status is not evidence of a reverted payment.
    if type(receipt.get("status")) is not int or receipt["status"] not in (0, 1):
        return False
    return receipt_confirmations(client, receipt) >= config.confirmations


def wait_for_receipt(
    client: Web3,
    tx_hashes: Iterable[str],
    timeout: float,
    config: Config,
) -> tuple[Optional[str], Optional[dict[str, Any]]]:
    hashes = list(dict.fromkeys(tx_hashes))
    deadline = time.monotonic() + timeout

    first = True
    while not STOP.is_set() and (first or time.monotonic() < deadline):
        first = False
        for tx_hash in reversed(hashes):
            if STOP.is_set():
                return None, None
            try:
                receipt = get_receipt(client, tx_hash)
                if receipt and receipt_is_settled(client, tx_hash, receipt, config):
                    return tx_hash, receipt
            except Exception as exc:
                logger.warning("Receipt poll failed for %s: %s", tx_hash, error_description(exc))
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        interruptible_sleep(min(config.receipt_poll, remaining))
    return None, None


def nonce_consumed(client: Web3, address: str, nonce: int) -> bool:
    # latest > nonce means a transaction with this nonce is already mined.
    return int(client.eth.get_transaction_count(address, "latest")) > nonce


def nonce_present_in_pending_chain(client: Web3, address: str, nonce: int) -> bool:
    return int(client.eth.get_transaction_count(address, "pending")) > nonce


def broadcast_signed(
    client: Web3,
    raw_tx: bytes,
    expected_hash: str,
    config: Config,
) -> str:
    last_error: Optional[Exception] = None
    for attempt in range(config.broadcast_retries):
        if STOP.is_set():
            raise InterruptedError("shutdown requested")
        try:
            returned = normalize_tx_hash(client.eth.send_raw_transaction(raw_tx))
            if returned.lower() != expected_hash.lower():
                raise RuntimeError(f"RPC returned unexpected tx hash {returned}, expected {expected_hash}")
            return returned
        except Exception as exc:
            last_error = exc
            message = str(exc).lower()
            if re.search(r"\b(?:already known|known transaction|already imported)\b", message) and not re.search(
                r"\b(?:not (?:a |an |already )?known|not (?:already )?imported|unknown transaction)\b", message
            ):
                return expected_hash
            # A timeout may happen after RPC accepted the tx. Check by deterministic hash.
            try:
                if client.eth.get_transaction(expected_hash):
                    return expected_hash
            except Exception:
                pass
            if "nonce too low" in message:
                raise
            if attempt + 1 < config.broadcast_retries:
                interruptible_sleep(backoff(attempt))
    assert last_error is not None
    raise last_error


# =============================================================================
# SEND LOGIC
# =============================================================================


def make_outcome(payment: Payment, started: float, **kwargs: Any) -> Outcome:
    state = str(kwargs.get("state", ""))
    if state in {"pending", "unknown"}:
        # Do not let later payments from the same source advance to higher nonces while
        # the previous broadcast has an unresolved chain state.
        mark_source_blocked(payment.from_address)
    return Outcome(
        payment_id=payment.payment_id,
        from_address=payment.from_address,
        to_address=payment.to_address,
        value_eth=str(payment.value_eth),
        value_wei=payment.value_wei,
        elapsed_seconds=round(time.monotonic() - started, 3),
        **kwargs,
    )


def find_known_receipt(
    client: Web3, tx_hashes: Iterable[str], config: Config
) -> tuple[Optional[str], Optional[dict[str, Any]]]:
    """Check all known replacements immediately, newest first."""
    for tx_hash in reversed(list(dict.fromkeys(tx_hashes))):
        try:
            receipt = get_receipt(client, tx_hash)
            if receipt and receipt_is_settled(client, tx_hash, receipt, config):
                return tx_hash, receipt
        except Exception as exc:
            logger.warning("Recovery receipt check failed for %s: %s", tx_hash, error_description(exc))
    return None, None


def send_payment(
    payment: Payment,
    config: Config,
    resume_info: Optional[ResumeInfo] = None,
    minimum_nonce: Optional[int] = None,
) -> Outcome:
    started = time.monotonic()
    # Serializing by source address eliminates local nonce races and balance races.
    with address_lock(payment.from_address):
        if STOP.is_set():
            return make_outcome(payment, started, ok=False, state="stopped", reason="shutdown_requested")
        if source_is_blocked(payment.from_address):
            return make_outcome(
                payment, started, ok=False, state="stopped",
                reason="source_blocked_by_previous_unresolved_payment_in_this_run",
            )

        recovering = resume_info is not None and resume_class(resume_info) == "unresolved"
        nonce: Optional[int] = resume_info.nonce if recovering else None
        tx_hashes: list[str] = list(resume_info.tx_hashes) if recovering else []
        try:
            client = web3(config)
            if resume_info and not payment_matches_resume(payment, resume_info, config):
                return make_outcome(
                    payment, started, ok=False, state="failed",
                    reason="payment_id_reused_with_different_payment_data",
                    nonce=resume_info.nonce, tx_hashes=tuple(tx_hashes),
                )

            # Recovery is always same-nonce.  Never turn an unresolved payment into a
            # second fresh-nonce payment after restart.
            if resume_info and resume_class(resume_info) == "unresolved":
                if resume_info.nonce is None:
                    return make_outcome(
                        payment, started, ok=False, state="unknown",
                        reason="unresolved_journal_entry_without_nonce; manual_check_required",
                        tx_hash=tx_hashes[-1] if tx_hashes else None,
                        tx_hashes=tuple(tx_hashes),
                    )
                nonce = resume_info.nonce

                found_hash, receipt = find_known_receipt(client, tx_hashes, config)
                if receipt:
                    status = int(receipt.get("status", 0))
                    return make_outcome(
                        payment, started, ok=status == 1,
                        state="confirmed" if status == 1 else "reverted",
                        reason="recovered_confirmed_receipt" if status == 1 else "recovered_reverted_receipt",
                        nonce=nonce, tx_hash=found_hash, tx_hashes=tuple(tx_hashes), receipt=receipt,
                    )

                # If latest nonce has moved beyond ours, some transaction already consumed
                # the nonce.  Without a known receipt we cannot prove whether value moved.
                if (minimum_nonce is not None and nonce < minimum_nonce) or nonce_consumed(client, payment.from_address, nonce):
                    return make_outcome(
                        payment, started, ok=False, state="unknown",
                        reason="resume_nonce_already_consumed_but_known_receipt_missing; manual_check_required",
                        nonce=nonce, tx_hash=tx_hashes[-1] if tx_hashes else None, tx_hashes=tuple(tx_hashes),
                    )

                if not config.retry_unresolved:
                    return make_outcome(
                        payment, started, ok=False, state="pending",
                        reason="unresolved_previous_attempt_not_rebroadcast",
                        nonce=nonce, tx_hash=tx_hashes[-1] if tx_hashes else None, tx_hashes=tuple(tx_hashes),
                    )

                if not tx_hashes or resume_info.last_fees is None or resume_info.last_gas is None:
                    return make_outcome(
                        payment, started, ok=False, state="unknown",
                        reason="cannot_replace_unresolved_attempt_without_journaled_hash_fees_and_gas",
                        nonce=nonce, tx_hash=tx_hashes[-1] if tx_hashes else None, tx_hashes=tuple(tx_hashes),
                    )

                fees = dict(resume_info.last_fees)
                first_replacement_index = resume_info.last_replacement_index + 1
                # Every recovery transmission is a fee bump over the last signed attempt.
                bump_before_first = True
                gas_limit = resume_info.last_gas
            else:
                nonce = int(client.eth.get_transaction_count(payment.from_address, "pending"))
                if minimum_nonce is not None and nonce < minimum_nonce:
                    mark_source_blocked(payment.from_address)
                    return make_outcome(payment, started, ok=False, state="failed",
                                        reason="rpc_pending_nonce_below_previously_settled_nonce")
                fees = initial_fees(client, config)
                first_replacement_index = 0
                bump_before_first = False
                gas_limit = None

            if first_replacement_index > config.max_replacements:
                pending = nonce_present_in_pending_chain(client, payment.from_address, nonce)
                return make_outcome(
                    payment, started, ok=False, state="pending" if pending else "unknown",
                    reason="replacement_limit_already_reached_before_resume",
                    nonce=nonce, tx_hash=tx_hashes[-1] if tx_hashes else None, tx_hashes=tuple(tx_hashes),
                )

            for replacement_index in range(first_replacement_index, config.max_replacements + 1):
                if STOP.is_set():
                    return make_outcome(
                        payment, started, ok=False,
                        state="pending" if tx_hashes or recovering else "stopped",
                        reason="shutdown_requested_after_broadcast" if tx_hashes else "shutdown_requested",
                        nonce=nonce, tx_hash=tx_hashes[-1] if tx_hashes else None, tx_hashes=tuple(tx_hashes),
                    )

                if bump_before_first or replacement_index > first_replacement_index:
                    fees = bump_fees(client, fees, config)
                bump_before_first = False

                tx = build_transaction(client, payment, nonce, fees, config, gas_limit)
                gas_limit = int(tx["gas"])

                # Use pending balance for fresh sends to account for queued spending.
                # A replacement uses latest balance to avoid double-counting itself.
                balance = int(client.eth.get_balance(payment.from_address, "latest" if tx_hashes else "pending"))
                required = maximum_cost(tx)
                if balance < required:
                    return make_outcome(
                        payment, started, ok=False,
                        state="unknown" if tx_hashes else "failed",
                        reason=f"insufficient_funds_for_max_cost: need={required}, have={balance}",
                        nonce=nonce, tx_hash=tx_hashes[-1] if tx_hashes else None, tx_hashes=tuple(tx_hashes),
                    )

                if config.dry_run:
                    return make_outcome(
                        payment, started, ok=True, state="dry_run",
                        reason="transaction_built_not_broadcast", nonce=nonce, dry_run_tx=jsonable(tx),
                    )

                if STOP.is_set():
                    raise InterruptedError("shutdown requested")
                if tx_hashes:
                    found_hash, receipt = find_known_receipt(client, tx_hashes, config)
                    if receipt:
                        status = receipt["status"]
                        return make_outcome(payment, started, ok=status == 1,
                                            state="confirmed" if status == 1 else "reverted",
                                            reason="receipt_found_before_replacement", nonce=nonce,
                                            tx_hash=found_hash, tx_hashes=tuple(tx_hashes), receipt=receipt)
                    if nonce_consumed(client, payment.from_address, nonce):
                        return make_outcome(payment, started, ok=False, state="unknown",
                                            reason="nonce_consumed_before_replacement", nonce=nonce,
                                            tx_hash=tx_hashes[-1], tx_hashes=tuple(tx_hashes))
                signed = client.eth.account.sign_transaction(tx, payment.private_key)
                raw = raw_transaction(signed)
                expected_hash = normalize_tx_hash(Web3.keccak(raw))

                if expected_hash not in tx_hashes:
                    tx_hashes.append(expected_hash)
                append_attempt_event(
                    config, payment, state="signed", nonce=nonce, tx_hash=expected_hash,
                    fees=fees, gas=int(tx["gas"]), replacement_index=replacement_index,
                    detail="signed_before_broadcast",
                )

                try:
                    tx_hash = broadcast_signed(client, raw, expected_hash, config)
                    append_attempt_event(
                        config, payment, state="broadcast", nonce=nonce, tx_hash=tx_hash,
                        fees=fees, gas=int(tx["gas"]), replacement_index=replacement_index,
                        detail="rpc_acknowledged_or_transaction_known",
                    )
                except JournalError:
                    raise
                except Exception as exc:
                    message = str(exc).lower()
                    found_hash, receipt = find_known_receipt(client, tx_hashes, config)
                    if receipt:
                        status = int(receipt.get("status", 0))
                        return make_outcome(
                            payment, started, ok=status == 1,
                            state="confirmed" if status == 1 else "reverted",
                            reason="confirmed_after_broadcast_error" if status == 1 else "transaction_reverted",
                            nonce=nonce, tx_hash=found_hash, tx_hashes=tuple(tx_hashes), receipt=receipt,
                        )
                    if "nonce too low" in message or nonce_consumed(client, payment.from_address, nonce):
                        found_hash, receipt = wait_for_receipt(
                            client, tx_hashes, config.final_pending_wait, config
                        )
                        if receipt:
                            status = int(receipt.get("status", 0))
                            return make_outcome(
                                payment, started, ok=status == 1,
                                state="confirmed" if status == 1 else "reverted",
                                reason="confirmed_after_nonce_advance" if status == 1 else "transaction_reverted",
                                nonce=nonce, tx_hash=found_hash, tx_hashes=tuple(tx_hashes), receipt=receipt,
                            )
                        return make_outcome(
                            payment, started, ok=False, state="unknown",
                            reason="nonce_consumed_but_known_receipt_missing; do_not_resend_automatically",
                            nonce=nonce, tx_hash=tx_hashes[-1], tx_hashes=tuple(tx_hashes),
                        )
                    # Once a transaction is signed and journaled, an ambiguous RPC failure
                    # is unresolved. Do not advance to another fee/nonce automatically.
                    return make_outcome(
                        payment, started, ok=False, state="unknown",
                        reason=f"broadcast_uncertain: {error_description(exc)}",
                        nonce=nonce, tx_hash=expected_hash, tx_hashes=tuple(tx_hashes),
                    )

                if tx_hash not in tx_hashes:
                    tx_hashes.append(tx_hash)
                logger.info(
                    "%s -> %s | value=%s | nonce=%s | broadcast=%s/%s | hash=%s",
                    short(payment.from_address), short(payment.to_address), payment.value_eth, nonce,
                    replacement_index + 1, config.max_replacements + 1, tx_hash,
                )

                found_hash, receipt = wait_for_receipt(client, tx_hashes, config.receipt_timeout, config)
                if receipt:
                    status = int(receipt.get("status", 0))
                    return make_outcome(
                        payment, started, ok=status == 1,
                        state="confirmed" if status == 1 else "reverted",
                        reason="confirmed" if status == 1 else "transaction_reverted",
                        nonce=nonce, tx_hash=found_hash, tx_hashes=tuple(tx_hashes), receipt=receipt,
                    )

                if nonce_consumed(client, payment.from_address, nonce):
                    found_hash, receipt = wait_for_receipt(client, tx_hashes, config.final_pending_wait, config)
                    if receipt:
                        status = int(receipt.get("status", 0))
                        return make_outcome(
                            payment, started, ok=status == 1,
                            state="confirmed" if status == 1 else "reverted",
                            reason="confirmed_after_delayed_receipt" if status == 1 else "transaction_reverted",
                            nonce=nonce, tx_hash=found_hash, tx_hashes=tuple(tx_hashes), receipt=receipt,
                        )
                    return make_outcome(
                        payment, started, ok=False, state="unknown",
                        reason="nonce_mined_but_known_receipt_missing; manual_check_required",
                        nonce=nonce, tx_hash=tx_hashes[-1], tx_hashes=tuple(tx_hashes),
                    )

                if replacement_index < config.max_replacements:
                    logger.warning(
                        "%s | receipt timeout; replacing same nonce=%s with higher fee",
                        short(payment.from_address), nonce,
                    )

            pending = nonce_present_in_pending_chain(client, payment.from_address, nonce)
            return make_outcome(
                payment, started, ok=False, state="pending" if pending else "unknown",
                reason=(
                    "replacement_limit_reached; transaction_still_pending"
                    if pending else "replacement_limit_reached; transaction_not_visible"
                ),
                nonce=nonce, tx_hash=tx_hashes[-1] if tx_hashes else None, tx_hashes=tuple(tx_hashes),
            )

        except JournalError:
            raise
        except InterruptedError:
            return make_outcome(
                payment, started, ok=False, state="pending" if tx_hashes or recovering else "stopped",
                reason="shutdown_requested_after_broadcast" if tx_hashes else "shutdown_requested",
                nonce=nonce, tx_hash=tx_hashes[-1] if tx_hashes else None, tx_hashes=tuple(tx_hashes),
            )
        except Exception as exc:
            logger.error("%s | payment failed: %s", short(payment.from_address), error_description(exc))
            return make_outcome(
                payment, started, ok=False, state="unknown" if tx_hashes or (resume_info and resume_class(resume_info) == "unresolved") else "failed",
                reason=error_description(exc), nonce=nonce,
                tx_hash=tx_hashes[-1] if tx_hashes else None, tx_hashes=tuple(tx_hashes),
            )


# =============================================================================
# RUNNER
# =============================================================================


def run_source_batch(
    source_payments: list[Payment],
    config: Config,
    resume_map: Mapping[str, ResumeInfo],
    minimum_nonce: Optional[int] = None,
) -> list[Outcome]:
    """Process one source in input order; different sources may run concurrently."""
    outcomes: list[Outcome] = []
    for payment in source_payments:
        if STOP.is_set():
            outcome = make_outcome(
                payment, time.monotonic(), ok=False, state="stopped",
                reason="shutdown_requested_before_payment",
            )
        else:
            try:
                outcome = send_payment(payment, config, resume_map.get(payment.payment_id), minimum_nonce)
            except JournalError:
                raise
            except Exception as exc:
                # An unexpected worker error can happen after a successful RPC
                # broadcast. Without proof of non-broadcast, fail closed.
                logger.error("Unexpected error sending payment index=%s: %s", payment.source_index, error_description(exc))
                outcome = make_outcome(
                    payment, time.monotonic(), ok=False, state="unknown",
                    reason=f"unexpected_sender_error: {error_description(exc)}",
                )

        # Persist each outcome before allowing the next payment of this source
        # to advance its nonce; do not defer persistence until the batch ends.
        persist_outcome(config, outcome)
        outcomes.append(outcome)
        if outcome.state in {"confirmed", "reverted"} and outcome.nonce is not None:
            minimum_nonce = max(minimum_nonce or 0, outcome.nonce + 1)
        if outcome.state in {"pending", "unknown"}:
            mark_source_blocked(payment.from_address)
    return outcomes


def run(payments: list[Payment], config: Config) -> dict[str, Any]:
    # Lock before reading resume state: concurrent runs must never choose a nonce
    # from the same journal based on a stale snapshot.
    config.validate()
    with journal_run_lock(Path(config.journal_file).resolve()):
        return _run_locked(payments, config)


def _run_locked(payments: list[Payment], config: Config) -> dict[str, Any]:
    journal_path = Path(config.journal_file)
    skipped_completed = 0
    skipped_unresolved = 0
    resume_map: dict[str, ResumeInfo] = {}
    minimum_nonces: dict[str, int] = {}

    with BLOCKED_SOURCES_GUARD:
        BLOCKED_SOURCES.clear()
    if not config.resume and not config.dry_run and journal_path.exists() and journal_path.stat().st_size:
        raise SafeError("--no-resume requires a new or empty journal for real sends")
    if config.resume:
        resume_index = load_resume_index(journal_path)
        # A journal belongs to exactly one chain. Reusing it for another chain
        # can hide earlier broadcasts and lead to duplicate or incorrect sends.
        other_chains = {
            info.chain_id for info in resume_index.values()
            if info.chain_id is not None and info.chain_id != config.chain_id
        }
        if other_chains:
            raise SafeError(
                f"Journal belongs to chain(s) {sorted(other_chains)}, not CHAIN_ID={config.chain_id}"
            )

        # A pending transaction from an earlier batch may no longer be present
        # in the current wallets file. Fail closed instead of moving its sender's
        # nonce forward. Also require recovery attempts to precede new payments.
        indexed_by_id = {payment.payment_id: payment for payment in payments}
        active_groups: dict[str, list[Payment]] = {}
        for payment in sorted(payments, key=lambda p: p.source_index):
            active_groups.setdefault(payment.from_address.lower(), []).append(payment)
        active_sources = set(active_groups)
        unresolved_by_source: dict[str, list[ResumeInfo]] = {}
        for info in resume_index.values():
            settled = info.highest_settled_nonce
            if settled is not None:
                if not info.from_address:
                    raise SafeError("Settled journal payment lacks source identity")
                source = info.from_address.lower()
                minimum_nonces[source] = max(minimum_nonces.get(source, 0), settled + 1)
            if resume_class(info) != "unresolved":
                continue
            if not info.from_address or info.chain_id is None:
                raise SafeError(
                    f"Unresolved journal payment {info.payment_id!r} lacks chain/source identity"
                )
            source = info.from_address.lower()
            if source in active_sources:
                if info.payment_id not in indexed_by_id:
                    raise SafeError(
                        f"Unresolved previous payment {info.payment_id!r} from {info.from_address} "
                        "is absent from wallets file; restore it before sending from that source"
                    )
                unresolved_by_source.setdefault(source, []).append(info)

        for source, infos in unresolved_by_source.items():
            source_payments = [
                p for p in active_groups[source]
                if (p.payment_id not in resume_index
                     or resume_class(resume_index[p.payment_id]) != "completed")
            ]
            unresolved_ids = {info.payment_id for info in infos}
            leading_ids = {p.payment_id for p in source_payments[:len(unresolved_ids)]}
            if leading_ids != unresolved_ids:
                raise SafeError(
                    f"Unresolved payments from {source} must appear before new payments "
                    "from that address in wallets file"
                )
            if len(infos) > 1:
                ordered = [p.payment_id for p in source_payments if p.payment_id in unresolved_ids]
                expected = [info.payment_id for info in sorted(infos, key=lambda i: (i.nonce is None, i.nonce or 0))]
                if ordered != expected or any(info.nonce is None for info in infos) or len({info.nonce for info in infos}) != len(infos):
                    raise SafeError(
                        f"Multiple unresolved payments from {source} need manual nonce/order review"
                    )

        runnable: list[Payment] = []
        for payment in payments:
            info = resume_index.get(payment.payment_id)
            if info is None:
                runnable.append(payment)
                continue
            if not payment_matches_resume(payment, info, config):
                raise SafeError(
                    f"Payment ID {payment.payment_id!r} already exists in journal with different "
                    "from/to/value data; use a new external id or a different journal"
                )
            cls = resume_class(info)
            if cls == "completed":
                skipped_completed += 1
                continue
            runnable.append(payment)
            if cls == "unresolved":
                # Always route unresolved entries through send_payment. With
                # retry_unresolved=False it performs chain checks but does not rebroadcast,
                # then blocks later payments from the same source in this run.
                resume_map[payment.payment_id] = info
                if not config.retry_unresolved:
                    skipped_unresolved += 1

        payments = runnable
        logger.info(
            "Resume: skipped completed=%s unresolved_not_rebroadcast=%s retry_unresolved=%s",
            skipped_completed, skipped_unresolved, config.retry_unresolved,
        )
        if skipped_unresolved:
            logger.warning(
                "%s unresolved payment(s) will be checked but not resent automatically. "
                "Use --retry-unresolved only to replace the SAME nonce after chain verification.",
                skipped_unresolved,
            )

    total_planned = len(payments)
    counters: dict[str, int] = {}
    dry_run_outcomes: list[dict[str, Any]] = []
    started = time.monotonic()

    if total_planned == 0:
        logger.info("Nothing to send")
        summary = {
            "total": 0, "submitted": 0, "duration_seconds": 0.0, "states": {},
            "skipped_completed": skipped_completed, "skipped_unresolved": skipped_unresolved,
            "journal_file": str(journal_path), "dry_run": config.dry_run, "stopped": STOP.is_set(), "timestamp": time.time(),
        }
        with SUMMARY_LOCK:
            atomic_write_json(Path(config.summary_file), summary)
        return summary

    logger.info(
        "Starting | payments=%s | workers=%s | dry_run=%s | journal=%s",
        total_planned, config.max_workers, config.dry_run, journal_path,
    )

    # One future per source preserves deterministic nonce order while still
    # allowing independent source wallets to run in parallel.
    grouped: dict[str, list[Payment]] = {}
    for payment in payments:
        grouped.setdefault(payment.from_address.lower(), []).append(payment)
    for group in grouped.values():
        group.sort(key=lambda p: p.source_index)

    executor = concurrent.futures.ThreadPoolExecutor(
        max_workers=min(config.max_workers, max(1, len(grouped))),
        thread_name_prefix="sender",
    )
    futures: dict[concurrent.futures.Future[list[Outcome]], list[Payment]] = {}
    submitted = 0
    try:
        for source_payments in grouped.values():
            if STOP.is_set():
                break
            minimum_nonce = minimum_nonces.get(source_payments[0].from_address.lower())
            future = executor.submit(run_source_batch, source_payments, config, resume_map, minimum_nonce)
            futures[future] = source_payments
            submitted += len(source_payments)

        completed = 0
        cancellation_requested = False
        for future in concurrent.futures.as_completed(futures):
            source_payments = futures[future]
            if future.cancelled():
                # Cancelled futures never started and therefore contain no
                # transaction. Journal them as stopped rather than failed.
                outcomes = [
                    make_outcome(
                        payment, time.monotonic(), ok=False, state="stopped",
                        reason="shutdown_requested_before_source_started",
                    )
                    for payment in source_payments
                ]
                for outcome in outcomes:
                    persist_outcome(config, outcome)
            else:
                # Journal I/O failure in a worker is fatal. Do not fabricate
                # "failed" outcomes that could hide previously signed attempts.
                outcomes = future.result()

            for outcome in outcomes:
                if config.dry_run:
                    dry_run_outcomes.append(asdict(outcome))
                completed += 1
                counters[outcome.state] = counters.get(outcome.state, 0) + 1
                elapsed = time.monotonic() - started
                rate = completed / elapsed if elapsed > 0 else 0.0
                eta = (submitted - completed) / rate if rate > 0 else 0.0
                logger.info(
                    "Progress %s/%s | state=%s | rate=%.2f/s | eta=%.1fs | counts=%s",
                    completed, submitted, outcome.state, rate, eta, counters,
                )

            if STOP.is_set() and not cancellation_requested:
                cancellation_requested = True
                for pending_future in futures:
                    pending_future.cancel()
    except BaseException:
        STOP.set()
        raise
    finally:
        executor.shutdown(wait=True, cancel_futures=True)

    summary = {
        "total": total_planned,
        "submitted": submitted,
        "duration_seconds": round(time.monotonic() - started, 3),
        "states": dict(sorted(counters.items())),
        "skipped_completed": skipped_completed,
        "skipped_unresolved": skipped_unresolved,
        "journal_file": str(journal_path),
        "dry_run": config.dry_run,
        "stopped": STOP.is_set(),
        "timestamp": time.time(),
    }
    if config.dry_run:
        summary["outcomes"] = dry_run_outcomes
    with SUMMARY_LOCK:
        atomic_write_json(Path(config.summary_file), summary)
    logger.info("Finished | %s", {k: v for k, v in summary.items() if k != "outcomes"})
    return summary


# =============================================================================
# CLI / SHUTDOWN
# =============================================================================


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Reliable EVM native-coin batch sender")
    parser.add_argument("--wallets", help="Input wallets JSON file")
    parser.add_argument("--journal", help="Append-only JSONL result journal")
    parser.add_argument("--summary", help="Run summary JSON file")
    parser.add_argument("--workers", type=int, help="Maximum worker count")
    parser.add_argument("--dry-run", action="store_true", help="Build and validate without broadcasting")
    parser.add_argument("--no-resume", action="store_true", help="Start without resume; real sends require a new or empty journal")
    parser.add_argument(
        "--retry-unresolved",
        action="store_true",
        help="Recover unresolved payments by replacing the SAME nonce only; never allocates a fresh nonce",
    )
    parser.add_argument("--log-level", choices=("DEBUG", "INFO", "WARNING", "ERROR"))
    return parser.parse_args()


def apply_args(config: Config, args: argparse.Namespace) -> Config:
    updates: dict[str, Any] = {}
    if args.wallets:
        updates["wallets_file"] = args.wallets
    if args.journal:
        updates["journal_file"] = args.journal
    if args.summary:
        updates["summary_file"] = args.summary
    if args.workers is not None:
        updates["max_workers"] = args.workers
    if args.dry_run:
        updates["dry_run"] = True
    if args.no_resume:
        updates["resume"] = False
    if args.retry_unresolved:
        updates["retry_unresolved"] = True
    if args.log_level:
        updates["log_level"] = args.log_level
    return replace(config, **updates)


def shutdown_handler(signum: int, _frame: Any) -> None:
    STOP.set()  # Avoid logging locks inside a signal handler.


def install_signal_handlers() -> None:
    signal.signal(signal.SIGINT, shutdown_handler)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, shutdown_handler)


def main() -> int:
    install_signal_handlers()
    config = apply_args(CONFIG, parse_args())

    try:
        config.validate()
        logging.getLogger().setLevel(getattr(logging, config.log_level, logging.INFO))
        payments = load_payments(config)
        verify_connection(config)
        if not payments:
            logger.error("No valid payments loaded")
            return 2
        summary = run(payments, config)
        # Pending/unknown/reverted/failed are intentionally non-zero.
        bad = sum(summary["states"].get(state, 0) for state in ("failed", "reverted", "unknown", "pending", "stopped"))
        return 1 if bad or summary["stopped"] or summary["submitted"] != summary["total"] else 0
    except KeyboardInterrupt:
        STOP.set()
        logger.warning("Interrupted")
        return 130
    except Exception as exc:
        logger.error("Fatal error: %s", error_description(exc))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
