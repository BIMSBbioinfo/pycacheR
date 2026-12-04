# Exact file-hash specification (cacheR / cachepy / prov)

Identical in R (`cacheR`), Python (`cachepy`) and `prov`. Any change here must be made in all
three, together with the shared test vectors below.

## Modes

| mode | how selected | file hash |
|---|---|---|
| `probabilistic` (default) | — | sampled hash v1 below: full SHA-256 up to (k+2)·64 KB (~86 MiB by default), else sampled blocks with a stated miss bound |
| `exact` | R: `options(cacheR.file_hash = "exact")`; Python: `cachepy.set_file_hash_mode("exact")`; both: env `CACHER_FILE_HASH=exact` | spec below |

## Exact hash

- **File**: lowercase hex SHA-256 of the raw bytes.
- **Directory**: lowercase hex SHA-256 of the UTF-8 text formed by concatenating
  `<relpath>\t<file sha256>\n` for every regular file below the directory (recursive), where
  - `relpath` uses `/` separators and is relative to the directory,
  - any file or directory whose name starts with `.` is skipped (with everything below it),
  - symbolic links are followed (to files and directories), except that a directory whose real path is the
    directory being listed or one of its ancestors in the current walk is not entered (loop guard; a directory
    reachable by two non-looping paths is listed under both); broken links, sockets, FIFOs and devices are skipped,
  - lines are sorted by `relpath` in byte (C-locale) order.
  An empty directory hashes to SHA-256 of the empty string.
- **Missing path**: no hash (R `NA` / `NULL`, Python `""`).

## Sampled hash v1 (probabilistic mode)

Parameters: `eps` (default `1e-6`) and `frac` (default `0.01`). Set them in R with options `cacheR.sample_eps` /
`cacheR.sample_frac`, in Python with `set_sampling(eps, frac)`, or in both with env `CACHER_SAMPLE_EPS` /
`CACHER_SAMPLE_FRAC`. B = 65536 bytes. N = file size in bytes (the logical length, the same on every filesystem).

- **k** = `ceil(round(ln(eps) / ln(1 - frac), 9))`, with `k = 1` when `frac = 1`. This is the smallest k with
  `(1 - frac)^k ≤ eps`. Defaults give k = 1375.
- If `N ≤ (k + 2)·B`: the result is SHA-256 of the whole file, identical to the exact hash.
- Otherwise the result is SHA-256 of the bytes `"cacheR-sample-v1\n" + N + "\n" + k + "\n"` (decimal) followed by the
  B-byte blocks at these offsets:
  - `0`
  - for i = 0..k-1: `floor(i·N/k + u_i·(N/k − B))`, where `u_i = int(first 7 hex digits of sha256("N:i"), 16) / 2^28`
    (IEEE double arithmetic, evaluated in that order)
  - `N − B`
- Positions depend only on N, so identical bytes hash identically at any path or on any filesystem.
- **Directories** (probabilistic mode): SHA-256 of the sorted `relpath\tfilehash\n` lines, as in exact mode, but
  using the sampled file hashes.

**Guarantees:**
1. Any change of size is detected, because N is part of the hashed bytes.
2. A change touching at least `frac` of the 64 KB blocks, at positions not chosen with knowledge of the sample
   offsets, is missed with probability ≤ `eps` (each stratum's block is hit independently).
3. A localized same-size edit is detected only if it overlaps a sampled block: P(detect) ≈ (k+2)·B / N. No sampling
   scheme can do better than reading a fraction r of the file, which misses a random 1-byte edit with
   probability ≥ 1 − r. Use exact mode when such edits matter.

| eps | frac | k | bytes read (sampled) |
|---|---|---|---|
| 1e-6 | 0.01 | 1375 | 86 MiB |
| 1e-6 | 0.10 | 132 | 8.4 MiB |
| 1e-9 | 0.01 | 2062 | 129 MiB |
| 1e-9 | 0.10 | 197 | 12.4 MiB |

## Persistent cache (exact mode only)

Results are cached in SQLite at `$CACHER_HASH_CACHE`, default
`${XDG_CACHE_HOME:-~/.cache}/cacheR/exact_hashes.sqlite`. Set `CACHER_HASH_CACHE=off` to disable it.
An entry is reused only while the file's real path, size and mtime are unchanged. Python
also checks the inode and R the ctime, and each language keeps its own table. If the cache is
unavailable, the hash is computed without it. A cache problem never changes a result.

## Test vectors (exact)

Directory with `a.txt` = `a`, `sub/b.txt` = `b\n`, `sub/deeper/c.bin` = bytes 0..255, plus skipped
`.hidden` = `x`, `.git/config` = `y`, `sub/.cache/z` = `z`:

| path | sha256 |
|---|---|
| `a.txt` | `ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb` |
| `sub/b.txt` | `0263829989b6fd954f72baaf2fc64bc2e2f01d692d4de72986ea808f6e99813f` |
| `sub/deeper/c.bin` | `40aff2e9d2d8922e47afd4648e6967497158785fbd1da870e7110266bf944880` |
| directory | `c24b7ba48881ee3b35ca146dde401d42d88401aa65fcfe36d0a9007cb98934aa` |
| file `hello\n` | `5891b5b522d5df086d0ff0b110fbd9d21bb4fc7163af34d08286a2e846f6be03` |
| empty directory | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |

## Test vectors (sampled v1)

Pattern files: byte i = `i mod 251`.

| file | eps, frac | k | result |
|---|---|---|---|
| (k+2)·65536 = 589824 bytes | 0.01, 0.5 | 7 | equals exact SHA-256 |
| 3145745 bytes (3 MiB + 17) | 0.01, 0.5 | 7 | `5cb810bad57f8f88bb91cabc756e817781bb9676c0d0399f44bd8836c5087e57` |
| 100000000 bytes | defaults | 1375 | `4ccf7fe931b6f0500573fa6dae2c52755a0f62c43fa8ffe065b14cbfc88ca91f` |

Offsets for N = 3145745, k = 7: `0, 157259, 815918, 1127009, 1714323, 2090196, 2257641, 2728794, 3080209`.
