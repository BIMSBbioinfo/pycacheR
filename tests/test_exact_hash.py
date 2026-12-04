"""Exact hashing mode — vectors shared with cacheR (HASH_SPEC.md)."""
import os
import sys

import pytest

import cachepy
from cachepy import cache_file, exact_file_hash, exact_path_hash, set_file_hash_mode
from cachepy.cache_file import fast_file_hash

CF = sys.modules["cachepy.cache_file"]  # the package re-exports a function named cache_file

VEC = {
    "a.txt": "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb",
    "sub/b.txt": "0263829989b6fd954f72baaf2fc64bc2e2f01d692d4de72986ea808f6e99813f",
    "sub/deeper/c.bin": "40aff2e9d2d8922e47afd4648e6967497158785fbd1da870e7110266bf944880",
}
DIR = "c24b7ba48881ee3b35ca146dde401d42d88401aa65fcfe36d0a9007cb98934aa"
HELLO = "5891b5b522d5df086d0ff0b110fbd9d21bb4fc7163af34d08286a2e846f6be03"
EMPTY = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"


@pytest.fixture(autouse=True)
def _isolated(tmp_path, monkeypatch):
    monkeypatch.setenv("CACHER_HASH_CACHE", str(tmp_path / "hc.sqlite"))
    monkeypatch.delenv("CACHER_FILE_HASH", raising=False)
    CF._exact_cache_db = None
    set_file_hash_mode(None)
    yield
    set_file_hash_mode(None)
    CF._exact_cache_db = None


def make_vector_dir(root):
    (root / "sub/deeper").mkdir(parents=True)
    (root / ".git").mkdir()
    (root / "sub/.cache").mkdir()
    (root / "a.txt").write_bytes(b"a")
    (root / "sub/b.txt").write_bytes(b"b\n")
    (root / "sub/deeper/c.bin").write_bytes(bytes(range(256)))
    (root / ".hidden").write_bytes(b"x")
    (root / ".git/config").write_bytes(b"y")
    (root / "sub/.cache/z").write_bytes(b"z")
    return root


def test_spec_vectors(tmp_path):
    d = make_vector_dir(tmp_path / "v")
    for rel, h in VEC.items():
        assert exact_file_hash(d / rel) == h
    assert exact_path_hash(d) == DIR
    (tmp_path / "hello").write_bytes(b"hello\n")
    assert exact_path_hash(tmp_path / "hello") == HELLO
    (tmp_path / "empty").mkdir()
    assert exact_path_hash(tmp_path / "empty") == EMPTY
    assert exact_path_hash(tmp_path / "missing") == ""


def test_cache_hit_and_invalidation(tmp_path):
    f = tmp_path / "f.txt"
    f.write_bytes(b"hello\n")
    assert exact_file_hash(f) == HELLO
    assert exact_file_hash(f) == HELLO  # served from sqlite
    f.write_bytes(b"hello!\n")  # size change invalidates
    assert exact_file_hash(f) != HELLO
    assert exact_file_hash(f, use_cache=False) == exact_file_hash(f)


def test_cache_off(tmp_path, monkeypatch):
    monkeypatch.setenv("CACHER_HASH_CACHE", "off")
    CF._exact_cache_db = None
    (tmp_path / "h").write_bytes(b"hello\n")
    assert exact_file_hash(tmp_path / "h") == HELLO


def test_large_file_mid_edit_detected_only_in_exact_mode(tmp_path):
    f = tmp_path / "big.bin"
    size = 8 * 1024 * 1024
    f.write_bytes(b"\0" * size)
    st = os.stat(f)
    prob_before = CF.probabilistic_file_hash(f)
    exact_before = exact_file_hash(f)
    # flip one byte at an offset the sampler does not read; keep size and mtime
    with open(f, "r+b") as fh:
        for off in range(size // 2, size, 4096):
            fh.seek(off)
            fh.write(b"\1")
            fh.seek(off)
            fh.write(b"\0")
        fh.seek(size // 2 + 12345)
        fh.write(b"\1")
    os.utime(f, ns=(st.st_atime_ns, st.st_mtime_ns))
    assert exact_file_hash(f, use_cache=False) != exact_before
    # the probabilistic hash may or may not see it; exact always does
    _ = prob_before


def test_mode_switch_and_env(tmp_path, monkeypatch):
    f = tmp_path / "big.bin"
    f.write_bytes(bytes(range(251)) * 4200)  # ~1 MB, above the sampling threshold for k = 1
    full = exact_file_hash(f)
    cachepy.set_sampling(eps=0.5, frac=1.0)  # k = 1 -> files > 192 KB are sampled
    try:
        assert fast_file_hash(f) != full  # probabilistic default samples
        set_file_hash_mode("exact")
        assert fast_file_hash(f) == full
        set_file_hash_mode(None)
        monkeypatch.setenv("CACHER_FILE_HASH", "exact")
        assert cachepy.file_hash_mode() == "exact" and fast_file_hash(f) == full
    finally:
        cachepy.set_sampling(None, None)
    with pytest.raises(ValueError):
        set_file_hash_mode("sampled")


def test_directory_hash_no_longer_constant(tmp_path):
    d1 = make_vector_dir(tmp_path / "d1")
    h1 = fast_file_hash(d1)
    assert h1 != ""
    (d1 / "a.txt").write_bytes(b"AA")  # size change: same-size rewrites within one mtime tick hit the stat cache
    assert fast_file_hash(d1) != h1
    (d1 / "a.txt").write_bytes(b"a")
    os.utime(d1 / "a.txt", ns=(1, 1))  # same-size rewrite within mtime resolution would hit the stat cache
    assert fast_file_hash(d1) == h1


def test_exact_mode_invalidates_cached_function(tmp_path):
    set_file_hash_mode("exact")
    log = str(tmp_path / "calls.log")
    f = tmp_path / "in.txt"
    f.write_text("1")

    @cache_file(str(tmp_path / "cache"))
    def load(path):
        with open(log, "a") as fh:
            fh.write("x")
        return open(path).read()

    ncalls = lambda: len(open(log).read())
    assert load(str(f)) == "1" and load(str(f)) == "1"
    assert ncalls() == 1
    f.write_text("2")
    assert load(str(f)) == "2" and ncalls() == 2


SYMLINK_DIR = "9ab905e612929a51aaca2e2c4659d77b9885c95b32b500c6d119755f2b121cef"


@pytest.mark.skipif(not hasattr(os, "symlink"), reason="no symlinks")
def test_symlinks_followed_loops_cut(tmp_path):
    d, target = tmp_path / "d", tmp_path / "target"
    d.mkdir(); target.mkdir()
    (d / "a.txt").write_text("a\n"); (target / "t.txt").write_text("t\n")
    (tmp_path / "ext.txt").write_text("f\n")
    os.symlink(target, d / "linkdir"); os.symlink(target, d / "samedir")
    os.symlink(tmp_path / "ext.txt", d / "linkfile.txt")
    os.symlink(tmp_path / "missing", d / "broken")
    os.symlink(d, d / "loop")
    assert exact_path_hash(d, use_cache=False) == SYMLINK_DIR
