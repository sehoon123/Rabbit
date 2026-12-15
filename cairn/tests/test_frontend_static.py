import hashlib
import json
from pathlib import Path

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from cairn.server.app import _FixedStaticFiles, _mount_frontend


def _write_build(directory: Path, tag: str) -> str:
    entry = f"assets/{tag}.js"
    chunk = f"assets/{tag}-chunk.js"
    css = f"assets/{tag}.css"
    index = f'<script type="module" src="/static/{entry}"></script><link rel="stylesheet" href="/static/{css}">'
    contents = {entry: f'import "./{tag}-chunk.js";', chunk: f"// {tag} chunk", css: f"/* {tag} */"}
    (directory / "assets").mkdir(parents=True, exist_ok=True)
    for name, text in contents.items():
        (directory / name).write_bytes(text.encode())
    (directory / "index.html").write_bytes(index.encode())
    manifest = json.dumps({
        "index.html": {"file": entry, "isEntry": True, "css": [css], "dynamicImports": ["chunk.js"]},
        "chunk.js": {"file": chunk, "isDynamicEntry": True},
    }).encode()
    (directory / ".vite").mkdir(exist_ok=True)
    (directory / ".vite/manifest.json").write_bytes(manifest)
    (directory / ".ui-build.json").write_text(json.dumps({
        "entry": entry,
        "index_sha256": hashlib.sha256(index.encode()).hexdigest(),
        "manifest_sha256": hashlib.sha256(manifest).hexdigest(),
        "assets": {name: hashlib.sha256(text.encode()).hexdigest() for name, text in contents.items()},
    }), encoding="utf-8")
    return index


def _client(packaged: Path, local: Path | None) -> TestClient:
    app = FastAPI()
    _mount_frontend(app, packaged, local)
    return TestClient(app)


def test_root_and_index_use_the_same_local_build_and_keep_fixed_icons(tmp_path: Path) -> None:
    packaged, local = tmp_path / "packaged", tmp_path / "local"
    _write_build(packaged, "packaged")
    index = _write_build(local, "local")
    (packaged / "favicon.svg").write_bytes(b"<svg/>")
    with _client(packaged, local) as client:
        for path in ("/", "/static/index.html"):
            response = client.get(path)
            assert response.status_code == 200
            assert response.text == index
            assert "no-store" in response.headers["cache-control"]
        assert client.get("/static/assets/local.js").status_code == 200
        assert client.get("/static/assets/local-chunk.js").status_code == 200
        assert client.get("/static/assets/local.css").status_code == 200
        assert client.get("/static/assets/packaged.js").status_code == 404
        assert client.get("/static/favicon.svg").content == b"<svg/>"


@pytest.mark.parametrize("damage", [
    "missing_chunk", "omitted_chunk", "changed_chunk", "unmatched_index", "outside_asset", "relative_alias",
])
def test_incomplete_local_build_falls_back_to_packaged(tmp_path: Path, damage: str) -> None:
    packaged, local = tmp_path / "packaged", tmp_path / "local"
    index = _write_build(packaged, "packaged")
    _write_build(local, "local")
    if damage in {"missing_chunk", "omitted_chunk"}:
        (local / "assets/local-chunk.js").unlink()
        if damage == "omitted_chunk":
            receipt = local / ".ui-build.json"
            metadata = json.loads(receipt.read_text(encoding="utf-8"))
            del metadata["assets"]["assets/local-chunk.js"]
            receipt.write_text(json.dumps(metadata), encoding="utf-8")
    elif damage == "changed_chunk":
        (local / "assets/local-chunk.js").write_bytes(b"// incomplete")
    elif damage == "unmatched_index":
        (local / "index.html").write_bytes(b"Mismatched HTML")
    else:
        receipt = local / ".ui-build.json"
        metadata = json.loads(receipt.read_text(encoding="utf-8"))
        if damage == "outside_asset":
            metadata["assets"]["assets/../index.html"] = metadata["index_sha256"]
        else:
            (local / "assets/sub").mkdir()
            metadata["assets"]["assets/sub/../local.js"] = metadata["assets"]["assets/local.js"]
        receipt.write_text(json.dumps(metadata), encoding="utf-8")
    with _client(packaged, local) as client:
        assert client.get("/").text == index
        assert client.get("/static/index.html").text == index
        assert client.get("/static/assets/packaged.js").status_code == 200
        assert client.get("/static/assets/local.js").status_code == 404


def test_unverified_build_is_not_served_and_fixed_files_still_work(tmp_path: Path) -> None:
    packaged, local = tmp_path / "packaged", tmp_path / "local"
    _write_build(packaged, "packaged")
    (packaged / ".ui-build.json").unlink()
    (packaged / "favicon.svg").write_bytes(b"<svg/>")
    with _client(packaged, local) as client:
        for path in ("/", "/static/index.html"):
            response = client.get(path)
            assert response.status_code == 503
            assert "no-store" in response.headers["cache-control"]
        assert client.get("/static/assets/packaged.js").status_code == 404
        assert client.get("/static/favicon.svg").content == b"<svg/>"


def test_fixed_static_files_reject_aliases_to_reserved_build_paths(tmp_path: Path) -> None:
    packaged = tmp_path / "packaged"
    _write_build(packaged, "packaged")
    fixed = _FixedStaticFiles(directory=packaged)
    alias = Path("..", packaged.name, "index.html")
    assert fixed.lookup_path(str(alias)) == ("", None)


def test_no_static_directory_still_handles_both_entry_routes(tmp_path: Path) -> None:
    with _client(tmp_path / "missing", None) as client:
        assert client.get("/").status_code == 503
        assert client.get("/static/index.html").status_code == 503
        assert client.get("/static/assets/missing.js").status_code == 404


def test_running_app_keeps_matching_assets_after_non_destructive_rebuild(tmp_path: Path) -> None:
    packaged, local = tmp_path / "packaged", tmp_path / "local"
    packaged.mkdir()
    first = _write_build(local, "first")
    with _client(packaged, local) as current:
        assert current.get("/").text == first
        second = _write_build(local, "second")
        with _client(packaged, local) as restarted:
            assert current.get("/").text == first
            assert current.get("/static/assets/first-chunk.js").status_code == 200
            assert restarted.get("/").text == second
            assert restarted.get("/static/assets/second-chunk.js").status_code == 200
