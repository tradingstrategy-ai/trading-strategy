"""Integration tests for vault metadata loading."""

import datetime
import os
from dataclasses import replace

from pathlib import Path
from unittest.mock import Mock

import pandas as pd
import pytest

from tradingstrategy.chain import ChainId
from tradingstrategy.alternative_data.vault import convert_vaults_to_trading_pairs, load_vault_database_with_metadata
from tradingstrategy.exchange import ExchangeUniverse
from tradingstrategy.pair import PandasPairUniverse
from tradingstrategy.vault import VaultProtocolRules, Vault, VaultDepositPermission, VaultDepositStatus, VaultMetadata, VaultRedemptionStatus, VaultUniverse
from tradingstrategy.vault_data_client import VaultDataClient, VAULT_PRO_API_KEY_ENV_VAR


def test_vault_metadata_parses_estimated_settlement_seconds() -> None:
    """Retain producer timing data through the normal metadata loader.

    1. Load published settlement seconds alongside ordinary vault metadata.
    2. Check the loader exposes the typed duration used by executor translation.
    """
    # 1. Load published settlement seconds alongside ordinary vault metadata.
    vaults = load_vault_database_with_metadata({"vaults": [_make_vault_entry(
        "0x0000000000000000000000000000000000000001", "Lagoon USDC", estimated_settlement=86400)]})
    # 2. Check the loader exposes the typed duration used by executor translation.
    assert next(iter(vaults.export_all_vaults())).metadata.estimated_settlement == datetime.timedelta(days=1)


def test_vault_metadata_converts_published_lockup_seconds_to_days() -> None:
    """Convert published lockups without mistaking sub-day durations for days.

    1. Load rows with long, short, zero, unknown and malformed lockups.
    2. Verify that the loader preserves each row and exposes durations in days.
    """
    # 1. Load representative values from the published JSON schema.
    cases = (
        ("30-day estimate", {"lockup": 2_592_000.0}, 30.0),
        ("5-minute estimate", {"lockup": 300}, 300 / 86_400),
        ("No lockup", {"lockup": 0.0}, 0.0),
        ("Unknown lockup", {"lockup": None}, None),
        ("Missing lockup", {}, None),
        ("Invalid lockup", {"lockup": "unknown"}, None),
    )
    rows = [_make_vault_entry(f"0x{index:040x}", name, **fields) for index, (name, fields, _) in enumerate(cases, start=1)]
    vaults = load_vault_database_with_metadata({"vaults": rows})

    # 2. Verify the units and keep otherwise usable rows with unknown durations.
    assert {vault.name: vault.metadata.lockup_days for vault in vaults.iterate_vaults()} == {
        name: expected for name, _, expected in cases
    }


def _make_vault(chain_id, denomination_token_address, denomination_token_symbol="USDC", name="TestVault", vault_address=None):
    """Build a minimal Vault for unit testing."""
    addr = vault_address or f"0x{chain_id:040x}"
    return Vault(
        chain_id=ChainId(chain_id),
        vault_address=addr,
        denomination_token_address=denomination_token_address,
        denomination_token_symbol=denomination_token_symbol,
        denomination_token_decimals=6,
        share_token_address=f"0xshare{addr[6:]}",
        share_token_symbol="sVault",
        share_token_decimals=6,
        protocol_name="test",
        protocol_slug="test",
        name=name,
        token_symbol="sVault",
    )


def _make_vault_entry(address: str, name: str, **extra) -> dict:
    """Build a minimal vault metadata JSON entry."""
    entry = {
        "chain_id": ChainId.ethereum.value,
        "address": address,
        "name": name,
    }
    entry.update(extra)
    return entry


def test_vault_metadata_preserves_transaction_cost_observations() -> None:
    """Keep directional cost evidence usable alongside older catalogue entries.

    1. Load a published cost observation with legacy and malformed entries.
    2. Verify pair metadata carries the original successful and failed attempts.
    """
    # 1. Load a published cost observation with legacy and malformed entries.
    costs = {"default": {"entry": {
        "last_success": {"status": "success", "route": "direct_investor", "steps": [{"chargeable_gas": 100_000}]},
        "last_attempt": {"status": "failed", "steps": []},
    }}}
    vaults = load_vault_database_with_metadata({"vaults": [
        _make_vault_entry("0x" + "1" * 40, "Measured", transaction_costs=costs),
        _make_vault_entry("0x" + "2" * 40, "Legacy"),
        _make_vault_entry("0x" + "3" * 40, "Malformed", transaction_costs=[]),
    ]})

    # 2. Verify pair metadata carries the original successful and failed attempts.
    by_name = {v.name: v.export_as_trading_pair()["token_metadata"] for v in vaults.iterate_vaults()}
    assert by_name["Measured"].transaction_costs == costs
    assert by_name["Legacy"].transaction_costs is None
    assert by_name["Malformed"].transaction_costs is None


@pytest.mark.skipif(
    os.environ.get(VAULT_PRO_API_KEY_ENV_VAR) is None,
    reason=f"Set {VAULT_PRO_API_KEY_ENV_VAR} environment variable to run this test",
)
def test_vault_universe_with_metadata(tmp_path: Path) -> None:
    """Test vault universe loading with full metadata.

    1. Download vault metadata into a pytest-provided temporary location.
    2. Confirm vault metadata is attached correctly to the returned universe.
    3. Confirm the downloaded JSON was stored under the requested root.
    """
    download_root = tmp_path / "vault-downloads"

    # 1. Download vault metadata into a pytest-provided temporary location.
    vault_universe = VaultDataClient(download_root=download_root).fetch_vault_universe()
    assert isinstance(vault_universe, VaultUniverse)
    assert vault_universe.get_vault_count() > 0

    # 2. Confirm vault metadata is attached correctly to the returned universe.
    for vault in vault_universe.iterate_vaults():
        assert isinstance(vault, Vault)
        assert vault.metadata is not None
        assert isinstance(vault.metadata, VaultMetadata)

        metadata = vault.metadata
        assert metadata.vault_name is not None
        assert metadata.protocol_slug is not None
        assert metadata.address is not None
        assert metadata.chain_id is not None
        assert metadata.period_results is not None or metadata.cagr is not None

        assert vault.get_metadata() is vault.metadata

        pair_data = vault.export_as_trading_pair()
        assert pair_data["token_metadata"] is vault.metadata

        break

    # 3. Confirm the downloaded JSON was stored under the requested root.
    assert (download_root / "vault-metadata.json").exists()


@pytest.mark.skipif(
    os.environ.get(VAULT_PRO_API_KEY_ENV_VAR) is None,
    reason=f"Set {VAULT_PRO_API_KEY_ENV_VAR} environment variable to run this test",
)
def test_dex_pair_get_vault_metadata() -> None:
    """Test DEXPair.get_vault_metadata() accessor.

    1. Download the vault universe and convert it to trading pairs.
    2. Walk the pairs until one carries vault metadata.
    3. Confirm the metadata is exposed through the pair accessor.
    """

    # 1. Download the vault universe and convert it to trading pairs.
    vault_universe = VaultDataClient().fetch_vault_universe()
    exchanges, pairs_df = convert_vaults_to_trading_pairs(
        vault_universe.export_all_vaults()
    )

    exchange_universe = ExchangeUniverse({e.exchange_id: e for e in exchanges})
    pair_universe = PandasPairUniverse(pairs_df, exchange_universe=exchange_universe)

    # 2. Walk the pairs until one carries vault metadata.
    for pair in pair_universe.iterate_pairs():
        metadata = pair.get_vault_metadata()
        if metadata is not None:
            # 3. Confirm the metadata is exposed through the pair accessor.
            assert isinstance(metadata, VaultMetadata)
            assert metadata.vault_name is not None
            break


def test_vault_trade_minimums_reach_pair_metadata() -> None:
    """Preserve the minimums omitted when ECO sized its December 2026 Accountable deposit.

    ECO tried to deposit 235.608859 USDC into aHYPERLOOP despite the published
    1,000 USDC floor. Feed the producer fields through the normal JSON loader
    and pair mapping, including older rows that did not publish these limits.

    1. Load representative JSON rows through the published metadata loader.
    2. Carry the incident values through the normal pair conversion.
    3. Restore a saved metadata record created before these fields existed.
    """
    # 1. Load the incident row and exercise fallback, zero and malformed values.
    address = "0x23b148d8f389c5821739381f1ff87bb7e1162566"
    accountable = _make_vault_entry(
        address,
        "aHYPERLOOP",
        chain_id=143,
        protocol="Accountable",
        protocol_slug="accountable",
        denomination_token_address="0x754704bc059f8c67012fed69bc8a327a5aafb603",
        denomination="USDC",
        denomination_decimals=6,
        share_token_address=address,
        share_token="aHYPERLOOP",
        share_token_decimals=6,
        minimum_deposit=1000.0,
        minimum_deposit_raw="1000000000",
        deposit_manager={"min_deposit": 1000.0, "min_deposit_raw": "1000000000"},
    )
    cases = (
        ({"deposit_manager": {"min_deposit": 1.25, "min_deposit_raw": 1250000}, "minimum_redemption": 2.5},
         (1.25, "1250000", 2.5)),
        ({"minimum_deposit": 0, "minimum_deposit_raw": "0", "minimum_redemption": 0,
          "deposit_manager": {"min_deposit": 10, "min_deposit_raw": 10000000}}, (0.0, "0", 0.0)),
        ({"minimum_deposit": True, "minimum_deposit_raw": 1.5, "minimum_redemption": -1,
          "deposit_manager": "unknown"}, (None, None, None)),
        ({"minimum_deposit": 0, "deposit_manager": {"min_deposit_raw": "10000000"}}, (0.0, None, None)),
        ({"minimum_deposit_raw": "100000000000000000001"}, (None, "100000000000000000001", None)),
        ({"minimum_deposit": 10**400, "minimum_redemption": 10**400}, (None, None, None)),
        ({}, (None, None, None)),
    )
    rows = [accountable]
    for index, (fields, _) in enumerate(cases, start=1):
        rows.append(_make_vault_entry(f"0x{index:040x}", f"Vault {index}", **fields))
    vaults = load_vault_database_with_metadata({"vaults": rows})
    by_name = {v.name: v.metadata for v in vaults.iterate_vaults()}
    for index, (_, expected) in enumerate(cases, start=1):
        metadata = by_name[f"Vault {index}"]
        assert (metadata.minimum_deposit, metadata.minimum_deposit_raw, metadata.minimum_redemption) == expected

    # 2. Read the typed fields through the normal pair accessor.
    exchanges, pairs_df = convert_vaults_to_trading_pairs([vaults.get_by_vault_spec((143, address))])
    universe = PandasPairUniverse(
        pairs_df, exchange_universe=ExchangeUniverse({e.exchange_id: e for e in exchanges}),
    )
    metadata = next(iter(universe.iterate_pairs())).get_vault_metadata()
    assert metadata.minimum_deposit == 1000.0
    assert metadata.minimum_deposit_raw == "1000000000"
    assert metadata.minimum_redemption is None

    # 3. Saved universes serialise slotted metadata as a positional field list.
    legacy = object.__new__(VaultMetadata)
    legacy.__setstate__(metadata.__getstate__()[:-4])
    assert legacy.vault_name == "aHYPERLOOP"
    assert legacy.transaction_costs is None
    assert (legacy.minimum_deposit, legacy.minimum_deposit_raw, legacy.minimum_redemption) == (None, None, None)
    assert replace(legacy, minimum_deposit=1000.0, minimum_deposit_raw="1000000000") == metadata


def test_limit_to_native_usdc():
    """Verify address-aware native USDC filtering on VaultUniverse.

    Vaults with symbol "USDC" but a non-native or missing denomination
    address must be excluded when CCTP bridge generation is active.
    """
    from eth_defi.token import USDC_NATIVE_TOKEN

    native_addr = USDC_NATIVE_TOKEN[1]  # Ethereum native USDC
    vault_a = _make_vault(1, native_addr, name="NativeUSDC", vault_address="0xaaa0000000000000000000000000000000000001")
    vault_b = _make_vault(1, "0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef", name="BridgedUSDC", vault_address="0xbbb0000000000000000000000000000000000002")
    vault_c = _make_vault(1, None, name="MissingAddr", vault_address="0xccc0000000000000000000000000000000000003")

    # All three together — only vault_a should survive
    universe = VaultUniverse([vault_a, vault_b, vault_c])
    filtered = universe.limit_to_native_usdc()
    assert filtered.get_vault_count() == 1
    remaining = list(filtered.iterate_vaults())
    assert remaining[0].name == "NativeUSDC"

    # Only non-native vaults — should raise
    universe_bad = VaultUniverse([vault_b, vault_c])
    with pytest.raises(AssertionError, match="No vaults with native USDC"):
        universe_bad.limit_to_native_usdc()


def test_load_vault_metadata_decimals_no_default_18() -> None:
    """Decimals are read from the JSON blob and missing ones stay None.

    Regression: a missing ``denomination_decimals`` used to default to 18,
    which silently scaled raw amounts by 10**12 for 6-decimal tokens like
    USDC and reverted on-chain transfers (e.g. CCTP bridge depositForBurn).

    1. Build one vault entry that carries denomination/share decimals.
    2. Build one vault entry that omits the decimals keys.
    3. Load both via ``load_vault_database_with_metadata()``.
    4. Assert present decimals are read and missing ones are ``None`` — never
       silently defaulted to 18.
    """
    from tradingstrategy.alternative_data.vault import load_vault_database_with_metadata

    # 1. + 2. Build a JSON blob with one full and one decimals-less entry.
    json_data = {
        "vaults": [
            {
                "chain_id": ChainId.arbitrum.value,
                "address": "0x1111111111111111111111111111111111111111",
                "name": "USDC Vault",
                "denomination": "USDC",
                "denomination_token_address": "0xaf88d065e77c8cc2239327c5edb3a432268e5831",
                "denomination_decimals": 6,
                "share_token": "sUSDC",
                "share_token_address": "0x2222222222222222222222222222222222222222",
                "share_token_decimals": 18,
            },
            {
                "chain_id": ChainId.base.value,
                "address": "0x3333333333333333333333333333333333333333",
                "name": "Legacy Vault",
                "denomination": "USDC",
                "denomination_token_address": "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913",
                "share_token": "sLEG",
                # no decimals keys — must NOT default to 18
            },
        ]
    }

    # 3. Load the universe.
    universe = load_vault_database_with_metadata(json_data)
    vaults = {v.vault_address: v for v in universe.iterate_vaults()}

    # 4. Present decimals are read; missing ones are None, never 18.
    usdc_vault = vaults["0x1111111111111111111111111111111111111111"]
    assert usdc_vault.denomination_token_decimals == 6
    assert usdc_vault.share_token_decimals == 18

    legacy_vault = vaults["0x3333333333333333333333333333333333333333"]
    assert legacy_vault.denomination_token_decimals is None
    assert legacy_vault.share_token_decimals is None


def test_load_vault_metadata_preserves_curator_metadata() -> None:
    """Curator metadata round-trips from the vault JSON into ``VaultMetadata``.

    The producer calculates curator identity while building
    ``top_vaults_by_chain.json``. The loader must retain that authoritative
    JSON data without re-identifying the curator from the vault name.
    """
    from tradingstrategy.alternative_data.vault import load_vault_database_with_metadata

    json_data = {
        "vaults": [
            _make_vault_entry(
                "0x1111111111111111111111111111111111111111",
                "Gauntlet USDC Core",
                protocol="Morpho",
                protocol_slug="morpho",
                curator_slug="gauntlet",
                curator_name="Gauntlet",
                protocol_curator=False,
            ),
        ],
    }

    universe = load_vault_database_with_metadata(json_data)
    vault = next(universe.iterate_vaults())

    assert vault.metadata.curator_slug == "gauntlet"
    assert vault.metadata.curator_name == "Gauntlet"
    assert vault.metadata.protocol_curator is False


def test_load_vault_metadata_preserves_lifecycle_status_contract() -> None:
    """Vault lifecycle status, permission and provenance round-trip without inference.

    1. Build legacy, unknown, open and closed vault JSON entries.
    2. Load them through the normal vault universe metadata parser.
    3. Verify typed status values, provenance and legacy absence remain distinct.
    """
    # 1. Build legacy, unknown, open and closed vault JSON entries.
    json_data = {
        "vaults": [
            _make_vault_entry(
                "0x1111111111111111111111111111111111111111",
                "Legacy vault",
            ),
            _make_vault_entry(
                "0x2222222222222222222222222222222222222222",
                "Unknown vault",
                deposit_status="unknown",
                redemption_status="unknown",
                deposit_permission="unknown",
            ),
            _make_vault_entry(
                "0x3333333333333333333333333333333333333333",
                "Open permissioned vault",
                deposit_status="open",
                redemption_status="closed",
                deposit_permission="whitelisted",
                deposit_status_source="eth_defi",
                deposit_status_observed_at="2026-07-29T12:34:56Z",
                deposit_status_observed_block=12345678,
                generated_at="2026-07-29T12:35:00Z",
            ),
            _make_vault_entry(
                "0x4444444444444444444444444444444444444444",
                "Closed vault",
                deposit_status="closed",
                redemption_status="open",
                deposit_permission="permissionless",
                deposit_closed_reason="Deposit cap reached",
            ),
        ],
    }

    # 2. Load the entries through the normal parser.
    universe = load_vault_database_with_metadata(json_data)
    vaults = {vault.vault_address: vault for vault in universe.iterate_vaults()}

    # 3. Verify typed values, provenance and legacy absence remain distinct.
    legacy = vaults["0x1111111111111111111111111111111111111111"].metadata
    assert legacy.deposit_status is None
    assert legacy.redemption_status is None
    assert legacy.deposit_permission is None

    unknown = vaults["0x2222222222222222222222222222222222222222"].metadata
    assert unknown.deposit_status is VaultDepositStatus.unknown
    assert unknown.redemption_status is VaultRedemptionStatus.unknown
    assert unknown.deposit_permission is VaultDepositPermission.unknown

    open_vault = vaults["0x3333333333333333333333333333333333333333"].metadata
    assert open_vault.deposit_status is VaultDepositStatus.open
    assert open_vault.redemption_status is VaultRedemptionStatus.closed
    assert open_vault.deposit_permission is VaultDepositPermission.whitelisted
    assert open_vault.deposit_status_source == "eth_defi"
    assert open_vault.deposit_status_observed_at == pd.Timestamp("2026-07-29T12:34:56")
    assert open_vault.deposit_status_observed_block == 12345678
    assert open_vault.generated_at == pd.Timestamp("2026-07-29T12:35:00")

    closed = vaults["0x4444444444444444444444444444444444444444"].metadata
    assert closed.deposit_status is VaultDepositStatus.closed
    assert closed.redemption_status is VaultRedemptionStatus.open
    assert closed.deposit_permission is VaultDepositPermission.permissionless
    assert closed.deposit_closed_reason == "Deposit cap reached"


def test_load_vault_metadata_handles_future_lifecycle_enum_values(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Future producer enum values do not break the whole vault universe.

    1. Build a vault JSON entry containing unrecognised status and permission values.
    2. Load it through the normal vault universe metadata parser.
    3. Verify all values safely degrade to unknown and identify the vault in a warning.
    """
    # 1. Build a vault JSON entry containing unrecognised status and permission values.
    address = "0x1111111111111111111111111111111111111111"
    json_data = {
        "vaults": [
            _make_vault_entry(
                address,
                "Future vault",
                deposit_status="paused",
                redemption_status="queued",
                deposit_permission="kyc",
            ),
        ],
    }

    # 2. Load it through the normal vault universe metadata parser.
    universe = load_vault_database_with_metadata(json_data)
    metadata = next(universe.iterate_vaults()).metadata

    # 3. Verify all values degrade to unknown and identify the vault in a warning.
    assert metadata.deposit_status is VaultDepositStatus.unknown
    assert metadata.redemption_status is VaultRedemptionStatus.unknown
    assert metadata.deposit_permission is VaultDepositPermission.unknown
    assert f"{ChainId.ethereum.value}-{address}" in caplog.text


def test_load_vault_metadata_vault_display_flags() -> None:
    """Generic vault display flags are loaded from the JSON data contract.

    1. Build vault entries with top-level flags, ``other_data`` flags, an
       explicit empty top-level override and no flags.
    2. Load the entries via ``load_vault_database_with_metadata()``.
    3. Assert each metadata object carries the expected display flag value.
    """
    from tradingstrategy.alternative_data.vault import load_vault_database_with_metadata

    red_flags = [
        {"severity": "red", "type": "bad_debt_unrealized", "source": "morpho"},
    ]
    yellow_flags = [
        {"severity": "yellow", "type": "not_whitelisted", "source": "morpho"},
    ]

    # 1. Build vault entries covering all supported flag sources.
    json_data = {
        "vaults": [
            _make_vault_entry(
                "0x1111111111111111111111111111111111111111",
                "Top-level flags",
                vault_display_flags=red_flags,
            ),
            _make_vault_entry(
                "0x2222222222222222222222222222222222222222",
                "Other data flags",
                other_data={"vault_display_flags": yellow_flags},
            ),
            _make_vault_entry(
                "0x3333333333333333333333333333333333333333",
                "Explicit no flags",
                vault_display_flags=[],
                other_data={"vault_display_flags": yellow_flags},
            ),
            _make_vault_entry("0x4444444444444444444444444444444444444444", "No flags"),
        ]
    }

    # 2. Load the universe.
    universe = load_vault_database_with_metadata(json_data)
    vaults = {v.vault_address: v for v in universe.iterate_vaults()}

    # 3. Top-level flags win, ``other_data`` fallback works and missing flags stay None.
    assert vaults["0x1111111111111111111111111111111111111111"].metadata.vault_display_flags == red_flags
    assert vaults["0x2222222222222222222222222222222222222222"].metadata.vault_display_flags == yellow_flags
    assert vaults["0x3333333333333333333333333333333333333333"].metadata.vault_display_flags == []
    assert vaults["0x4444444444444444444444444444444444444444"].metadata.vault_display_flags is None


def test_load_vault_metadata_supports_eth_defi_vault_chain_ids() -> None:
    """Vault metadata accepts all chain ids emitted by eth_defi vault exports.

    1. Build vault JSON entries for Tempo, Robinhood and ApeX.
    2. Load the entries via ``load_vault_database_with_metadata()``.
    3. Assert all entries survive parsing with typed ``ChainId`` values.
    """
    # 1. Build vault JSON entries for Tempo, Robinhood and ApeX.
    json_data = {
        "vaults": [
            _make_vault_entry(
                "0x1111111111111111111111111111111111111111",
                "Tempo USDC",
                chain_id=ChainId.tempo.value,
            ),
            _make_vault_entry(
                "0x2222222222222222222222222222222222222222",
                "Robinhood USDC",
                chain_id=ChainId.robinhood.value,
            ),
            _make_vault_entry(
                "0x3333333333333333333333333333333333333333",
                "ApeX USDT",
                chain_id=ChainId.apex.value,
            ),
        ],
    }

    # 2. Load the entries via ``load_vault_database_with_metadata()``.
    universe = load_vault_database_with_metadata(json_data)
    vaults = list(universe.iterate_vaults())

    # 3. Assert all entries survive parsing with typed ``ChainId`` values.
    assert len(vaults) == 3
    assert {vault.chain_id for vault in vaults} == {ChainId.tempo, ChainId.robinhood, ChainId.apex}


def test_load_vault_metadata_supports_arc_plume_and_world(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Keep Arc, Plume and World Chain vault entries with recognised chain ids.

    1. Build vault JSON entries for Arc, Plume and World Chain.
    2. Parse the entries through the vault metadata loader.
    3. Check all three vaults and their metadata survive without parsing warnings.
    """
    # 1. Build vault JSON entries for Arc, Plume and World Chain.
    json_data = {
        "vaults": [
            _make_vault_entry(
                "0x1111111111111111111111111111111111111111",
                "Arc USDC",
                chain_id=5042,
            ),
            _make_vault_entry(
                "0x2222222222222222222222222222222222222222",
                "Plume USDC",
                chain_id=98866,
            ),
            _make_vault_entry(
                "0x3333333333333333333333333333333333333333",
                "World Chain USDC",
                chain_id=480,
            ),
        ],
    }

    # 2. Parse the entries through the vault metadata loader.
    universe = load_vault_database_with_metadata(json_data)
    vaults = list(universe.iterate_vaults())

    # 3. Check all three vaults and their metadata survive without parsing warnings.
    assert len(vaults) == 3
    assert {vault.chain_id for vault in vaults} == {ChainId.arc, ChainId.plume, ChainId.world}
    assert {vault.metadata.chain_id for vault in vaults} == {5042, 98866, 480}
    assert {vault.name for vault in vaults} == {"Arc USDC", "Plume USDC", "World Chain USDC"}
    assert "Failed to parse vault entry" not in caplog.text


def test_load_vault_metadata_skips_malformed_entries() -> None:
    """Malformed vault entries are skipped while valid entries load.

    The vault JSON can contain chains this client does not know yet or
    wrongly typed fields. One bad entry must not prevent loading the rest.

    1. Build entries with a valid vault, an unknown chain id and a non-string address.
    2. Load the entries via ``load_vault_database_with_metadata()``.
    3. Assert only the valid vault survives.
    """
    # 1. Build entries with a valid vault, an unknown chain id and a non-string address.
    json_data = {
        "vaults": [
            _make_vault_entry("0x1111111111111111111111111111111111111111", "Valid vault"),
            _make_vault_entry("0x2222222222222222222222222222222222222222", "Unknown chain", chain_id=987_654_321),
            _make_vault_entry(12345, "Bad address"),
        ],
    }

    # 2. Load the entries via load_vault_database_with_metadata().
    universe = load_vault_database_with_metadata(json_data)

    # 3. Assert only the valid vault survives.
    assert [v.vault_address for v in universe.iterate_vaults()] == ["0x1111111111111111111111111111111111111111"]


def test_load_vault_metadata_propagates_environment_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """An environment failure while parsing must raise, not drop every vault.

    ``_parse_period_metrics()`` lazily imports ``eth_defi.research.vault_metrics``,
    which can pull in native libraries. When eth_defi 2026-10-06 added a
    module-level CairoSVG import, a missing libcairo raised ``OSError`` for each
    entry and the loader skipped all vaults with a warning.

    1. Mock ``_parse_period_metrics()`` to raise ``OSError``, because reproducing
       a missing native library would require uninstalling libcairo.
    2. Load an entry with period results.
    3. Assert the ``OSError`` propagates.
    """
    import tradingstrategy.alternative_data.vault as vault_module

    # 1. Mock _parse_period_metrics() to raise OSError.
    def _raise_missing_library(pm_dict: dict):
        raise OSError('no library called "cairo-2" was found')

    monkeypatch.setattr(vault_module, "_parse_period_metrics", _raise_missing_library)

    # 2. Load an entry with period results.
    json_data = {
        "vaults": [
            _make_vault_entry(
                "0x1111111111111111111111111111111111111111",
                "Vault with metrics",
                period_results=[{"period": "1M"}],
            ),
        ],
    }

    # 3. Assert the OSError propagates.
    with pytest.raises(OSError, match="cairo-2"):
        load_vault_database_with_metadata(json_data)


def test_derived_protocol_rules_travel_with_vault_metadata() -> None:
    """Preserve withdrawal timing rules when vaults become trading pairs.

    Losing these rules would make downstream simulations ignore deposit locks
    or wait until oracle prices expire. Supply resolved rules directly because
    this test checks their transport, not how the executor chooses them.

    1. Attach typed rules to metadata whose optional field initially has no value.
    2. Export the vault through the ordinary trading-pair conversion.
    3. Check the DEXPair accessor retains the enriched metadata.
    """
    # 1. Attach typed rules to metadata whose optional field initially has no value.
    metadata = VaultMetadata(vault_name="Test", protocol_name="test", protocol_slug="test", features=[])
    assert metadata.vault_protocol_rules is None
    assert not VaultProtocolRules().redemption_delay_is_deposit_lock
    assert VaultProtocolRules().simulation_max_holding_seconds is None
    rules = VaultProtocolRules(redemption_fee=0.005, redemption_fee_supported=True,
                               redemption_queued=True, redemption_delay_seconds=604800,
                               redemption_delay_is_deposit_lock=True, simulation_max_holding_seconds=1800)
    vault = replace(_make_vault(42161, "0xaf88d065e77c8cc2239327c5edb3a432268e5831"),
                    metadata=replace(metadata, vault_protocol_rules=rules))
    # 2. Export the vault through the ordinary trading-pair conversion.
    exchanges, pairs = convert_vaults_to_trading_pairs([vault])
    universe = PandasPairUniverse(pairs, exchange_universe=ExchangeUniverse({e.exchange_id: e for e in exchanges}))
    pair = next(universe.iterate_pairs())
    # 3. Check the DEXPair accessor retains the enriched metadata.
    assert pair.get_vault_metadata().vault_protocol_rules is rules


def test_unsupported_protocol_permission_survives_metadata_loading() -> None:
    """Do not downgrade explicit unsupported status to unknown during parsing."""
    address = '0x1111111111111111111111111111111111111111'
    data = {'vaults': [_make_vault_entry(address, 'Unsupported vault', deposit_permission='unsupported_protocol', whitelist={'status':'unsupported_protocol','notes':None})]}
    universe = load_vault_database_with_metadata(data)
    vault = next(universe.iterate_vaults())
    assert vault.metadata.deposit_permission is VaultDepositPermission.unsupported_protocol
