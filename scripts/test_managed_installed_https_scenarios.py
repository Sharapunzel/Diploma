"""Address selection for the installed agent API check."""

import pytest

from scripts.managed_installed_https_scenarios import _https_origin


def test_installed_api_origin_for_development() -> None:
    assert _https_origin({"DEV_HTTPS_BIND": "127.0.0.1:18443:8443"}) == (
        "https://localhost:18443"
    )


def test_installed_api_origin_for_production() -> None:
    assert _https_origin({
        "HTTPS_BIND": "127.0.0.1:19443:443",
        "PUBLIC_ORIGIN": "https://localhost:19443",
    }) == "https://localhost:19443"


def test_installed_api_origin_rejects_plain_http() -> None:
    with pytest.raises(ValueError, match="HTTPS origin"):
        _https_origin({
            "HTTPS_BIND": "127.0.0.1:19443:443",
            "PUBLIC_ORIGIN": "http://localhost:19443",
        })
