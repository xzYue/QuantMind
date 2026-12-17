"""ModelScope 初始化数据（魔搭 → 本地 QuantDB 覆盖）的单元测试。

网络全部用 fake httpx.Client 拦截：tree 枚举走 .get()，文件下载走 .stream()，
校验 sha256/size 后原子落盘并写同步状态库。
"""

import hashlib
import sqlite3
import sys
from pathlib import Path
from urllib.parse import parse_qs, urlparse

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from backend.services.engine.data_platform import modelscope_dataset_sync as ms
from backend.shared.quantdb_datasets import DATASETS


# ---------------------------------------------------------------------------
# fake httpx
# ---------------------------------------------------------------------------
class _JsonResp:
    def __init__(self, body):
        self._body = body

    def raise_for_status(self):
        return None

    def json(self):
        return self._body


class _StreamResp:
    def __init__(self, content: bytes):
        self._content = content

    def raise_for_status(self):
        return None

    def iter_bytes(self, chunk_size=0):
        step = chunk_size or len(self._content) or 1
        for i in range(0, len(self._content), step):
            yield self._content[i : i + step]


class _StreamCtx:
    def __init__(self, resp):
        self._resp = resp

    def __enter__(self):
        return self._resp

    def __exit__(self, *exc):
        return False


class _FakeClient:
    tree_pages: list = []
    payloads: dict = {}
    stream_calls: int = 0
    requests: list = []

    def __init__(self, *args, **kwargs):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def get(self, url, params=None):
        type(self).requests.append(dict(params or {}))
        page = int((params or {}).get("PageNumber", 1))
        return _JsonResp(self.tree_pages[page - 1])

    def stream(self, method, url):
        path = parse_qs(urlparse(url).query)["FilePath"][0]
        type(self).stream_calls += 1
        return _StreamCtx(_StreamResp(self.payloads[path]))


def _blob(path: str, content: bytes) -> dict:
    return {
        "Type": "blob",
        "Path": path,
        "Size": len(content),
        "Sha256": hashlib.sha256(content).hexdigest(),
    }


# ---------------------------------------------------------------------------
# 纯函数
# ---------------------------------------------------------------------------
def test_classify_maps_rel_dir_and_layout():
    assert ms._classify("1_kline_data/daily_forward/dt=20260101/data.parquet") == (
        "daily_forward",
        "v2_daily_partition",
    )
    assert ms._classify("3_financial_data/income/000001.SZ.parquet") == (
        "income",
        "v1_symbol",
    )
    assert ms._classify("README.md") == (None, "v2_manifest")
    assert ms._classify("1_kline_data/daily_forward") == (None, "v2_manifest")


def test_classify_covers_all_dataset_specs():
    for spec in DATASETS:
        dataset, layout = ms._classify(f"{spec.rel_dir}/x/data.parquet")
        assert dataset == spec.dataset
        expected = "v2_daily_partition" if spec.layout == "partition" else "v1_symbol"
        assert layout == expected


def test_target_path_rejects_traversal(tmp_path):
    import pytest

    with pytest.raises(ValueError):
        ms._target_path(tmp_path, "../evil.parquet")
    with pytest.raises(ValueError):
        ms._target_path(tmp_path, "/etc/passwd")
    assert ms._target_path(tmp_path, "1_kline_data/a.parquet").is_relative_to(tmp_path)


def test_local_breakdown(tmp_path):
    content = b"x" * 32
    remote = ms.RemoteFile(
        path="1_kline_data/daily_forward/dt=20260101/data.parquet",
        size=len(content),
        sha256=hashlib.sha256(content).hexdigest(),
        dataset="daily_forward",
        layout="v2_daily_partition",
    )
    missing = ms.RemoteFile(
        path="1_kline_data/daily_forward/dt=20260102/data.parquet",
        size=8,
        sha256="",
        dataset="daily_forward",
        layout="v2_daily_partition",
    )
    changed = ms.RemoteFile(
        path="1_kline_data/daily_forward/dt=20260103/data.parquet",
        size=16,
        sha256="",
        dataset="daily_forward",
        layout="v2_daily_partition",
    )
    # 未落地：全部计入 missing
    assert ms._local_breakdown(tmp_path, [remote, missing, changed]) == (
        0,
        32 + 8 + 16,
        0,
    )

    target = tmp_path / remote.path
    target.parent.mkdir(parents=True)
    target.write_bytes(content)  # size 一致 → present
    stale = tmp_path / changed.path
    stale.parent.mkdir(parents=True, exist_ok=True)
    stale.write_bytes(b"y")  # size 不同 → changed

    assert ms._local_breakdown(tmp_path, [remote, missing, changed]) == (32, 8, 16)


def test_scan_local_one_pass_matches_split_and_breakdown(tmp_path):
    content = b"x" * 32
    remote = ms.RemoteFile(
        path="1_kline_data/daily_forward/dt=20260101/data.parquet",
        size=len(content),
        sha256=hashlib.sha256(content).hexdigest(),
        dataset="daily_forward",
        layout="v2_daily_partition",
    )
    changed = ms.RemoteFile(
        path="1_kline_data/daily_forward/dt=20260103/data.parquet",
        size=16,
        sha256="stale",
        dataset="daily_forward",
        layout="v2_daily_partition",
    )
    missing = ms.RemoteFile(
        path="1_kline_data/daily_forward/dt=20260102/data.parquet",
        size=8,
        sha256="",
        dataset="daily_forward",
        layout="v2_daily_partition",
    )
    target = tmp_path / remote.path
    target.parent.mkdir(parents=True)
    target.write_bytes(content)
    stale = tmp_path / changed.path
    stale.parent.mkdir(parents=True, exist_ok=True)
    stale.write_bytes(b"y")

    state = {remote.path: remote.sha256, changed.path: "stale"}
    skippable, present, missing_bytes, changed_bytes = ms._scan_local(
        tmp_path, [remote, changed, missing], state
    )
    assert [f.path for f in skippable] == [remote.path]
    assert (present, missing_bytes, changed_bytes) == (32, 8, 16)

    # 状态库 sha 不一致 → 即使本地 size 相同也不能跳过
    skippable, *_ = ms._scan_local(tmp_path, [remote], {remote.path: "other"})
    assert skippable == []


# ---------------------------------------------------------------------------
# list_remote_files
# ---------------------------------------------------------------------------
def test_list_remote_files_paginates_and_dedupes(monkeypatch):
    page1 = {
        "Code": 200,
        "Data": {
            "TotalCount": 3,
            "Files": [
                {"Type": "tree", "Path": "1_kline_data/daily_forward"},
                _blob("1_kline_data/daily_forward/dt=20260101/data.parquet", b"aa"),
            ],
        },
    }
    page2 = {
        "Code": 200,
        "Data": {
            "TotalCount": 3,
            "Files": [_blob("3_financial_data/income/000001.SZ.parquet", b"bb")],
        },
    }
    _FakeClient.tree_pages = [page1, page2]
    _FakeClient.payloads = {}
    monkeypatch.setattr(ms.httpx, "Client", _FakeClient)

    files = ms.list_remote_files(endpoint="https://example.test", repo_id="ns/repo")
    paths = sorted(f.path for f in files)
    assert paths == [
        "1_kline_data/daily_forward/dt=20260101/data.parquet",
        "3_financial_data/income/000001.SZ.parquet",
    ]
    assert files[0].dataset == "daily_forward"
    assert files[1].dataset == "income"


def test_list_remote_files_fetches_remaining_pages_concurrently(monkeypatch):
    """TotalCount > 单页大小时，首屏后其余页并发拉取且不丢条目。"""
    monkeypatch.setattr(ms, "TREE_PAGE_SIZE", 2)
    monkeypatch.setattr(ms, "TREE_WORKERS", 2)
    pages = [
        {
            "Code": 200,
            "Data": {
                "TotalCount": 5,
                "Files": [
                    _blob("1_kline_data/daily_forward/dt=20260101/data.parquet", b"a"),
                    {"Type": "tree", "Path": "1_kline_data/daily_forward"},
                ],
            },
        },
        {
            "Code": 200,
            "Data": {
                "TotalCount": 5,
                "Files": [
                    _blob("1_kline_data/daily_forward/dt=20260102/data.parquet", b"bb"),
                    _blob("3_financial_data/income/000001.SZ.parquet", b"ccc"),
                ],
            },
        },
        {
            "Code": 200,
            "Data": {
                "TotalCount": 5,
                "Files": [
                    _blob("6_ml_datasets/l1_factors/dt=20260101/data.parquet", b"dddd")
                ],
            },
        },
    ]
    _FakeClient.tree_pages = pages
    _FakeClient.payloads = {}
    monkeypatch.setattr(ms.httpx, "Client", _FakeClient)

    progress: list[tuple[int, int]] = []
    files = ms.list_remote_files(
        endpoint="https://example.test",
        repo_id="ns/repo",
        progress_cb=lambda _stage, done, total: progress.append((done, total)),
    )
    assert len(files) == 4
    assert progress[-1] == (5, 5)


# ---------------------------------------------------------------------------
# list_remote_files：tree API 10 万条上限 → Root= 分段枚举
# ---------------------------------------------------------------------------
class _RootedFakeClient:
    """按 (Root, Recursive, PageNumber) 路由的 tree API 假实现。

    routes: {(root, recursive): (TotalCount, [page1_entries, ...])}
    """

    routes: dict = {}
    calls: list = []

    def __init__(self, *args, **kwargs):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def get(self, url, params=None):
        params = params or {}
        root = params.get("Root") or ""
        recursive = params.get("Recursive", "true") == "true"
        page = int(params.get("PageNumber", 1))
        type(self).calls.append((root, recursive, page))
        total, pages = type(self).routes.get((root, recursive), (0, []))
        files = pages[page - 1] if page - 1 < len(pages) else []
        return _JsonResp({"Code": 200, "Data": {"TotalCount": total, "Files": files}})


def _seg_tree(path):
    return {"Type": "tree", "Path": path, "Name": path.rsplit("/", 1)[-1]}


def test_list_remote_files_splits_by_root_when_total_hits_limit(monkeypatch):
    """全仓 TotalCount 触顶（10 万）时不能只用前 100 页，须按 Root= 分段枚举。"""
    monkeypatch.setattr(ms, "TREE_PAGE_SIZE", 2)
    monkeypatch.setattr(ms, "TREE_TOTAL_LIMIT", 5)
    full_page1 = [
        _blob("1_kline_data/daily_forward/dt=20260101/data.parquet", b"a"),
        _seg_tree("1_kline_data/daily_forward"),
    ]
    _RootedFakeClient.routes = {
        ("", True): (5, [full_page1]),  # 触顶：TotalCount=5 == 上限
        ("", False): (
            3,
            [
                [
                    _seg_tree("1_kline_data"),
                    _seg_tree("6_ml_datasets"),
                    {"Type": "blob", "Path": "README.md", "Size": 1, "Sha256": ""},
                ]
            ],
        ),
        ("1_kline_data", True): (
            3,
            [
                [
                    _blob("1_kline_data/daily_forward/dt=20260101/data.parquet", b"a"),
                    _seg_tree("1_kline_data/daily_forward"),
                ],
                [_blob("1_kline_data/daily_forward/dt=20260102/data.parquet", b"bb")],
            ],
        ),
        ("6_ml_datasets", True): (
            3,
            [
                [
                    _blob("6_ml_datasets/l1_factors/dt=20260101/data.parquet", b"c"),
                    _seg_tree("6_ml_datasets/l1_factors"),
                ],
                [_blob("6_ml_datasets/l1_factors/dt=20260102/data.parquet", b"dd")],
            ],
        ),
    }
    _RootedFakeClient.calls = []
    monkeypatch.setattr(ms.httpx, "Client", _RootedFakeClient)

    progress: list[tuple[int, int]] = []
    files = ms.list_remote_files(
        endpoint="https://example.test",
        repo_id="ns/repo",
        progress_cb=lambda _stage, done, total: progress.append((done, total)),
    )
    paths = sorted(f.path for f in files)
    assert paths == [
        "1_kline_data/daily_forward/dt=20260101/data.parquet",
        "1_kline_data/daily_forward/dt=20260102/data.parquet",
        "6_ml_datasets/l1_factors/dt=20260101/data.parquet",
        "6_ml_datasets/l1_factors/dt=20260102/data.parquet",
        "README.md",
    ]
    # 被截断的全仓页 2 起不再请求（前 100 页本来就拿不全）
    assert not [c for c in _RootedFakeClient.calls if c[0] == "" and c[1] and c[2] > 1]
    # 两个顶层目录都单独枚举过
    assert ("1_kline_data", True, 1) in _RootedFakeClient.calls
    assert ("6_ml_datasets", True, 1) in _RootedFakeClient.calls
    # 数据集分类照常：6_ml_datasets 的 l1_factors 不会因截断丢失
    l1 = [f for f in files if f.path.startswith("6_ml_datasets")]
    assert [f.dataset for f in l1] == ["l1_factors", "l1_factors"]
    # 进度口径与旧路径一致（含 tree 条目）：单调、done<=total、最终到 100%
    assert progress
    assert all(done <= total for done, total in progress)
    assert all(
        a[0] <= b[0] and a[1] <= b[1]
        for a, b in zip(progress, progress[1:], strict=False)
    )
    assert progress[-1][0] == progress[-1][1] > 0


def test_list_remote_files_below_limit_keeps_single_pass(monkeypatch):
    """未触顶时仍走原全仓递归分页，不发 Recursive=false / Root 请求。"""
    monkeypatch.setattr(ms, "TREE_PAGE_SIZE", 2)
    monkeypatch.setattr(ms, "TREE_TOTAL_LIMIT", 100)
    pages = [
        {
            "Code": 200,
            "Data": {
                "TotalCount": 3,
                "Files": [
                    _blob("1_kline_data/daily_forward/dt=20260101/data.parquet", b"a")
                ],
            },
        },
        {
            "Code": 200,
            "Data": {
                "TotalCount": 3,
                "Files": [
                    _blob("1_kline_data/daily_forward/dt=20260102/data.parquet", b"bb"),
                    _blob("3_financial_data/income/000001.SZ.parquet", b"ccc"),
                ],
            },
        },
    ]
    _FakeClient.tree_pages = pages
    _FakeClient.payloads = {}
    _FakeClient.requests = []
    monkeypatch.setattr(ms.httpx, "Client", _FakeClient)
    files = ms.list_remote_files(endpoint="https://example.test", repo_id="ns/repo")
    assert sorted(f.path for f in files) == [
        "1_kline_data/daily_forward/dt=20260101/data.parquet",
        "1_kline_data/daily_forward/dt=20260102/data.parquet",
        "3_financial_data/income/000001.SZ.parquet",
    ]
    # 未触顶时不得带 Root，也不得降级为 Recursive=false
    assert [r["PageNumber"] for r in _FakeClient.requests] == [1, 2]
    assert all(
        r.get("Recursive") == "true" and "Root" not in r for r in _FakeClient.requests
    )


def _deeper_split_routes():
    return {
        ("", True): (4, [[_seg_tree("6_ml_datasets"), _blob("README.md", b"r")]]),
        ("", False): (2, [[_seg_tree("6_ml_datasets"), _blob("README.md", b"r")]]),
        ("6_ml_datasets", True): (4, [[_seg_tree("6_ml_datasets/l1_factors")]]),
        ("6_ml_datasets", False): (
            3,
            [
                [
                    _seg_tree("6_ml_datasets/l1_factors"),
                    _seg_tree("6_ml_datasets/etf_factors"),
                    _blob("6_ml_datasets/index.json", b"i"),
                ]
            ],
        ),
        ("6_ml_datasets/l1_factors", True): (
            2,
            [
                [
                    _blob("6_ml_datasets/l1_factors/dt=20260101/data.parquet", b"a"),
                    _blob("6_ml_datasets/l1_factors/dt=20260102/data.parquet", b"bb"),
                ]
            ],
        ),
        ("6_ml_datasets/etf_factors", True): (
            1,
            [
                [
                    _blob("6_ml_datasets/etf_factors/dt=20260101/data.parquet", b"c"),
                ]
            ],
        ),
    }


def test_list_remote_files_root_segment_capped_splits_deeper(monkeypatch):
    """子树本身也触顶时，继续按它的直接子目录下钻（不只拆一层）。"""
    monkeypatch.setattr(ms, "TREE_PAGE_SIZE", 2)
    monkeypatch.setattr(ms, "TREE_TOTAL_LIMIT", 4)
    _RootedFakeClient.routes = _deeper_split_routes()
    _RootedFakeClient.calls = []
    monkeypatch.setattr(ms.httpx, "Client", _RootedFakeClient)
    files = ms.list_remote_files(endpoint="https://example.test", repo_id="ns/repo")
    assert sorted(f.path for f in files) == [
        "6_ml_datasets/etf_factors/dt=20260101/data.parquet",
        "6_ml_datasets/index.json",
        "6_ml_datasets/l1_factors/dt=20260101/data.parquet",
        "6_ml_datasets/l1_factors/dt=20260102/data.parquet",
        "README.md",
    ]
    assert ("6_ml_datasets/l1_factors", True, 1) in _RootedFakeClient.calls
    assert ("6_ml_datasets/etf_factors", True, 1) in _RootedFakeClient.calls


def test_list_remote_files_root_split_stops_when_cancelled(monkeypatch):
    """子树下钻过程中取消后，不得再为剩余子目录发请求。"""
    monkeypatch.setattr(ms, "TREE_PAGE_SIZE", 2)
    monkeypatch.setattr(ms, "TREE_TOTAL_LIMIT", 4)
    _RootedFakeClient.routes = _deeper_split_routes()
    _RootedFakeClient.calls = []
    cancel = {"flag": False}

    class _CancellingClient(_RootedFakeClient):
        def get(self, url, params=None):
            resp = super().get(url, params)
            # 第 4 次请求 = 6_ml_datasets 的 Recursive=false 直接子项那页
            if len(_RootedFakeClient.calls) >= 4:
                cancel["flag"] = True
            return resp

    monkeypatch.setattr(ms.httpx, "Client", _CancellingClient)
    files = ms.list_remote_files(
        endpoint="https://example.test",
        repo_id="ns/repo",
        should_cancel=lambda: cancel["flag"],
    )
    assert len(_RootedFakeClient.calls) == 4
    assert _RootedFakeClient.calls[-1] == ("6_ml_datasets", False, 1)
    # 取消后不得再为 l1_factors / etf_factors 发请求
    assert not any(c[0].startswith("6_ml_datasets/") for c in _RootedFakeClient.calls)
    assert sorted(f.path for f in files) == [
        "6_ml_datasets/index.json",
        "README.md",
    ]


# ---------------------------------------------------------------------------
# init_from_modelscope
# ---------------------------------------------------------------------------
def _make_remote():
    c1 = b"parquet-one" * 4
    c2 = b"parquet-two" * 8
    return (
        c1,
        c2,
        [
            ms.RemoteFile(
                path="1_kline_data/daily_forward/dt=20260101/data.parquet",
                size=len(c1),
                sha256=hashlib.sha256(c1).hexdigest(),
                dataset="daily_forward",
                layout="v2_daily_partition",
            ),
            ms.RemoteFile(
                path="1_kline_data/daily_forward/dt=20260102/data.parquet",
                size=len(c2),
                sha256=hashlib.sha256(c2).hexdigest(),
                dataset="daily_forward",
                layout="v2_daily_partition",
            ),
        ],
    )


def test_init_downloads_and_writes_state(tmp_path, monkeypatch):
    root = tmp_path / "quantdb"
    monkeypatch.setenv("QM_QUANTDB_DATA_DIR", str(root))
    monkeypatch.setenv("QUANTDB_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("MODELSCOPE_SYNC_WORKERS", "2")

    c1, c2, remote = _make_remote()
    _FakeClient.payloads = {remote[0].path: c1, remote[1].path: c2}
    _FakeClient.stream_calls = 0
    monkeypatch.setattr(ms.httpx, "Client", _FakeClient)
    monkeypatch.setattr(ms, "list_remote_files", lambda **kw: remote)

    summary = ms.init_from_modelscope(["daily_forward"])

    assert summary["downloaded"] == 2
    assert summary["errors"] == 0
    assert (root / remote[0].path).read_bytes() == c1
    assert (root / remote[1].path).read_bytes() == c2
    assert summary["state"]["status"] == "ok"

    from backend.scripts.quantdb_daily_sync import _state_path

    conn = sqlite3.connect(str(_state_path(root)))
    rows = conn.execute(
        "SELECT key, sha256, size FROM objects WHERE dataset='daily_forward' ORDER BY key"
    ).fetchall()
    conn.close()
    assert [r[0] for r in rows] == [remote[0].path, remote[1].path]
    assert rows[0][1] == remote[0].sha256
    assert rows[0][2] == remote[0].size


def test_init_redownloads_without_state(tmp_path, monkeypatch):
    """状态库无登记（或内容不符）时不跳过，重下并原地覆盖。"""
    root = tmp_path / "quantdb"
    monkeypatch.setenv("QM_QUANTDB_DATA_DIR", str(root))
    monkeypatch.setenv("QUANTDB_STATE_DIR", str(tmp_path / "state"))

    c1, c2, remote = _make_remote()
    # 预先放好第一个文件，内容为旧数据（且状态库无登记）
    target = root / remote[0].path
    target.parent.mkdir(parents=True)
    target.write_bytes(b"old-content")

    _FakeClient.payloads = {remote[0].path: c1, remote[1].path: c2}
    _FakeClient.stream_calls = 0
    monkeypatch.setattr(ms.httpx, "Client", _FakeClient)
    monkeypatch.setattr(ms, "list_remote_files", lambda **kw: remote)

    summary = ms.init_from_modelscope(["daily_forward"])

    assert summary["downloaded"] == 2
    assert summary["skipped"] == 0
    assert _FakeClient.stream_calls == 2
    assert target.read_bytes() == c1  # 已被魔搭内容覆盖


def test_init_resumes_skipping_completed_files(tmp_path, monkeypatch):
    """断点续传：size 一致且状态库 sha256 == 远端 sha256 的文件跳过。"""
    root = tmp_path / "quantdb"
    monkeypatch.setenv("QM_QUANTDB_DATA_DIR", str(root))
    monkeypatch.setenv("QUANTDB_STATE_DIR", str(tmp_path / "state"))

    c1, c2, remote = _make_remote()
    # 文件 1 已完整下载：本地存在且 size 一致 + 状态库登记 sha256 与远端一致
    t1 = root / remote[0].path
    t1.parent.mkdir(parents=True)
    t1.write_bytes(c1)
    ms._upsert_state_rows(
        root,
        [
            (
                remote[0].path,
                remote[0].sha256,
                remote[0].sha256,
                remote[0].size,
                str(t1),
                remote[0].layout,
                "daily_forward",
            )
        ],
    )

    # 文件 2 缺失 → 需下载
    _FakeClient.payloads = {remote[1].path: c2}
    _FakeClient.stream_calls = 0
    monkeypatch.setattr(ms.httpx, "Client", _FakeClient)
    monkeypatch.setattr(ms, "list_remote_files", lambda **kw: remote)

    summary = ms.init_from_modelscope(["daily_forward"])

    assert summary["skipped"] == 1
    assert summary["downloaded"] == 1
    assert _FakeClient.stream_calls == 1
    assert summary["datasets"]["daily_forward"]["skipped"] == 1


def test_init_redownloads_when_state_sha_differs(tmp_path, monkeypatch):
    """状态库 sha256 与远端不一致 → 不跳过，重下覆盖。"""
    root = tmp_path / "quantdb"
    monkeypatch.setenv("QM_QUANTDB_DATA_DIR", str(root))
    monkeypatch.setenv("QUANTDB_STATE_DIR", str(tmp_path / "state"))

    c1, c2, remote = _make_remote()
    t1 = root / remote[0].path
    t1.parent.mkdir(parents=True)
    t1.write_bytes(c1)
    # 状态库登记的是旧的 sha256（与远端不同）
    ms._upsert_state_rows(
        root,
        [
            (
                remote[0].path,
                "0" * 64,
                "0" * 64,
                remote[0].size,
                str(t1),
                remote[0].layout,
                "daily_forward",
            )
        ],
    )

    _FakeClient.payloads = {remote[0].path: c1, remote[1].path: c2}
    _FakeClient.stream_calls = 0
    monkeypatch.setattr(ms.httpx, "Client", _FakeClient)
    monkeypatch.setattr(ms, "list_remote_files", lambda **kw: remote)

    summary = ms.init_from_modelscope(["daily_forward"])

    assert summary["skipped"] == 0
    assert summary["downloaded"] == 2


def test_init_rejects_unknown_dataset(tmp_path, monkeypatch):
    import pytest

    root = tmp_path / "quantdb"
    monkeypatch.setenv("QM_QUANTDB_DATA_DIR", str(root))
    monkeypatch.setenv("QUANTDB_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setattr(ms, "list_remote_files", lambda **kw: [])

    with pytest.raises(ValueError):
        ms.init_from_modelscope(["not_a_dataset"])


def test_classify_per_share():
    assert ms._classify("3_financial_data/per_share/000001.SZ.parquet") == (
        "per_share",
        "v1_symbol",
    )


def test_preflight_orders_by_spec_and_has_repo_url(tmp_path, monkeypatch):
    root = tmp_path / "quantdb"
    monkeypatch.setenv("QM_QUANTDB_DATA_DIR", str(root))
    monkeypatch.setenv("QUANTDB_STATE_DIR", str(tmp_path / "state"))

    # 故意乱序、跨类别，验证输出按 DATASETS 规格顺序（即 6 大类分组）
    remote = [
        ms.RemoteFile(
            path="5_technical_derived/valuation/dt=20260101/data.parquet",
            size=1,
            sha256="a",
            dataset="valuation",
            layout="v2_daily_partition",
        ),
        ms.RemoteFile(
            path="1_kline_data/daily_forward/dt=20260101/data.parquet",
            size=1,
            sha256="b",
            dataset="daily_forward",
            layout="v2_daily_partition",
        ),
        ms.RemoteFile(
            path="3_financial_data/per_share/000001.SZ.parquet",
            size=1,
            sha256="c",
            dataset="per_share",
            layout="v1_symbol",
        ),
        ms.RemoteFile(
            path="6_ml_datasets/l1_factors/dt=20260101/data.parquet",
            size=1,
            sha256="d",
            dataset="l1_factors",
            layout="v2_daily_partition",
        ),
    ]
    monkeypatch.setattr(ms, "list_remote_files", lambda **kw: remote)

    # 本地已存在 daily_forward 的 1 字节文件，且状态库登记了与远端一致的 sha256
    local = root / "1_kline_data" / "daily_forward" / "dt=20260101" / "data.parquet"
    local.parent.mkdir(parents=True)
    local.write_bytes(b"x")
    ms._upsert_state_rows(
        root,
        [
            (
                "1_kline_data/daily_forward/dt=20260101/data.parquet",
                "b",
                "b",
                1,
                str(local),
                "v2_daily_partition",
                "daily_forward",
            )
        ],
    )

    pf = ms.preflight_modelscope()
    assert [d["dataset"] for d in pf["datasets"]] == [
        "daily_forward",
        "per_share",
        "valuation",
        "l1_factors",
    ]
    assert (
        pf["repo_url"]
        == "https://www.modelscope.cn/datasets/qusong0627/LightGBM_Alpha300"
    )
    assert pf["total_bytes"] == 4
    assert pf["skip_files"] == 1  # size 一致 + 状态库 sha256 一致
    assert pf["skip_bytes"] == 1
    assert pf["missing_bytes"] == 3
    assert pf["changed_bytes"] == 0
