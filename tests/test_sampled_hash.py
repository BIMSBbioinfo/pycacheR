"""Sampled (probabilistic) hash v1 — spec and vectors shared with cacheR (HASH_SPEC.md)."""
import hashlib
import shutil

import pytest

from cachepy import exact_file_hash, sample_blocks, set_sampling
from cachepy.cache_file import _sample_offsets, probabilistic_file_hash

PAT = bytes(range(251))
BIG_SMALLK = "5cb810bad57f8f88bb91cabc756e817781bb9676c0d0399f44bd8836c5087e57"  # 3 MiB+17, eps=.01 frac=.5
BIG100_DEFAULT = "4ccf7fe931b6f0500573fa6dae2c52755a0f62c43fa8ffe065b14cbfc88ca91f"  # 1e8 bytes, defaults
OFFS = [0, 157259, 815918, 1127009, 1714323, 2090196, 2257641, 2728794, 3080209]


def patfile(path, n):
    path.write_bytes((PAT * (n // 251 + 1))[:n])
    return path


@pytest.fixture(autouse=True)
def _reset(monkeypatch):
    monkeypatch.delenv("CACHER_SAMPLE_EPS", raising=False)
    monkeypatch.delenv("CACHER_SAMPLE_FRAC", raising=False)
    set_sampling(None, None)
    yield
    set_sampling(None, None)


def test_block_counts():
    assert sample_blocks() == 1375
    assert [sample_blocks(e, f) for e, f in [(1e-6, .1), (1e-9, .01), (1e-9, .1), (.01, .5), (.5, 1)]] == \
        [132, 2062, 197, 7, 1]
    for e, f in [(1e-6, .01), (1e-3, .05), (1e-12, .2)]:
        k = sample_blocks(e, f)
        assert (1 - f) ** k <= e < (1 - f) ** (k - 1)
    with pytest.raises(ValueError):
        sample_blocks(0, .1)
    with pytest.raises(ValueError):
        set_sampling(frac=1.5)


def test_env_and_setter(monkeypatch):
    monkeypatch.setenv("CACHER_SAMPLE_EPS", "1e-9")
    monkeypatch.setenv("CACHER_SAMPLE_FRAC", "0.1")
    assert sample_blocks() == 197
    set_sampling(eps=0.01, frac=0.5)
    assert sample_blocks() == 7


def test_vectors(tmp_path):
    k = sample_blocks(.01, .5)
    small = patfile(tmp_path / "small", (k + 2) * 65536)  # boundary -> full hash
    assert probabilistic_file_hash(small, eps=.01, frac=.5) == exact_file_hash(small, use_cache=False)
    big = patfile(tmp_path / "big", 3 * 1024 * 1024 + 17)
    assert _sample_offsets(3 * 1024 * 1024 + 17, k) == OFFS
    assert probabilistic_file_hash(big, eps=.01, frac=.5) == BIG_SMALLK


def test_default_vector_100mb(tmp_path):
    big = patfile(tmp_path / "big100", 100_000_000)
    assert probabilistic_file_hash(big) == BIG100_DEFAULT


def test_path_independent(tmp_path):
    a = patfile(tmp_path / "a.bin", 3 * 1024 * 1024)
    b = tmp_path / "sub" / "other_name.bin"
    b.parent.mkdir()
    shutil.copy(a, b)
    assert probabilistic_file_hash(a, eps=.01, frac=.5) == probabilistic_file_hash(b, eps=.01, frac=.5)


def test_size_change_always_detected(tmp_path):
    f = patfile(tmp_path / "f", 3 * 1024 * 1024)
    h = probabilistic_file_hash(f, eps=.01, frac=.5)
    with open(f, "ab") as fh:
        fh.write(b"\0")
    assert probabilistic_file_hash(f, eps=.01, frac=.5) != h


def test_spread_change_detected_and_local_edit_rate(tmp_path):
    """frac=10% of blocks rewritten -> always caught at k=132; a 1-byte edit is caught
    only when it lands in a sampled block (rate ~ read fraction)."""
    n = 64 * 1024 * 2000  # 2000 blocks, 125 MiB
    f = patfile(tmp_path / "f", n)
    h0 = probabilistic_file_hash(f, eps=1e-6, frac=.1)
    data = bytearray(f.read_bytes())
    for blk in range(0, 2000, 10):  # every 10th block
        data[blk * 65536 + 100] ^= 0xFF
    f.write_bytes(bytes(data))
    assert probabilistic_file_hash(f, eps=1e-6, frac=.1) != h0
    # single-byte edits: detected iff inside a sampled block
    offs = _sample_offsets(n, 132)
    covered = lambda pos: any(o <= pos < o + 65536 for o in offs)
    assert covered(0) and covered(n - 1)
    rate = sum(covered(p) for p in range(0, n, n // 997)) / 998
    assert 0.03 < rate < 0.12  # (132+2)/2000 = 6.7 %
