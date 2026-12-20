from types import SimpleNamespace

import pytest

from src import download_bixi


URLS_BY_SEASON = {
    2021: "https://cdn.bixi.com/wp-content/uploads/2023/06/Historique-BIXI-2021.zip",
    2023: "https://cdn.bixi.com/wp-content/uploads/2024/01/DonneesOuvertes2023_12.zip",
    2024: "https://cdn.bixi.com/wp-content/uploads/2025/01/DonneesOuvertes2024_010203040506070809101112.zip",
    2026: "https://cdn.bixi.com/wp-content/uploads/2026/11/DonneesOuvertes2026_01020304050607080910.zip",
}


def test_discover_uses_season_in_zip_filename(monkeypatch):
    html = " ".join(f'<a href="{url}">download</a>' for url in URLS_BY_SEASON.values())
    monkeypatch.setattr(
        download_bixi.requests,
        "get",
        lambda *args, **kwargs: SimpleNamespace(text=html),
    )

    assert download_bixi.discover() == URLS_BY_SEASON


def test_explicit_url_uses_season_in_zip_filename(monkeypatch):
    url = URLS_BY_SEASON[2021]
    downloaded = []
    monkeypatch.setattr(download_bixi, "download", lambda actual_url, season: downloaded.append((actual_url, season)))
    monkeypatch.setattr("sys.argv", ["download_bixi", "--urls", url])

    download_bixi.main()

    assert downloaded == [(url, 2021)]


@pytest.mark.parametrize("filename", ["archive.zip", "archive2024-2025.zip"])
def test_explicit_url_without_unique_filename_year_is_rejected(monkeypatch, filename):
    url = f"https://cdn.bixi.com/wp-content/uploads/2025/01/{filename}"
    monkeypatch.setattr("sys.argv", ["download_bixi", "--urls", url])

    with pytest.raises(SystemExit) as exc_info:
        download_bixi.main()

    assert exc_info.value.code == 2
