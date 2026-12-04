# Changelog

## Unreleased

### New features

- **Exact file hashing (opt-in)**: `set_file_hash_mode("exact")` or env
  `CACHER_FILE_HASH=exact` makes file-dependency hashes a full SHA-256 of the
  bytes (default stays block-sampled `"probabilistic"`). Directory hash = SHA-256
  of sorted `relpath<TAB>sha256` lines, dot-names skipped, symlinks followed with a loop guard, broken links skipped. Spec in
  `HASH_SPEC.md`, identical to cacheR and prov with shared test vectors, so R
  and Python produce the same hash. Persistent SQLite hash cache
  (`CACHER_HASH_CACHE`, `off` to disable). New exports: `set_file_hash_mode`,
  `file_hash_mode`, `exact_file_hash`, `exact_path_hash`.

- **Sampled hash v1 with a stated guarantee (changes the default hash)**:
  `probabilistic_file_hash` samples k = ceil(ln(eps)/ln(1-frac)) stratified
  64 KB blocks plus first/last block and hashes the file size; any size change
  is detected and a change touching >= `frac` of blocks is missed with
  probability <= `eps` (defaults 1e-6, 1 % -> k = 1375, ~86 MiB; smaller files
  hashed in full). `set_sampling(eps, frac)`, env `CACHER_SAMPLE_EPS` /
  `CACHER_SAMPLE_FRAC`, `sample_blocks()`. Positions depend only on size
  (path no longer seeds the sampler). SHA-256, identical to cacheR.
  Existing cache entries with file dependencies miss once.

### Bug fixes

- `fast_file_hash()` returned `""` for directories, so changes inside a
  `track_file()`-ed directory were never reported by
  `cache_tree_changed_files()`. Directories now hash their contents.

## 1.0.0

### Breaking changes

- None (first stable release).

### New features

- **Cross-ported features from cacheR (A1–A8)**:
  - Export public inspection APIs: `cache_info`, `cache_list`, `cache_stats`,
    `cache_prune`, `cache_default_dir`, `cache_tree_for_file`,
    `cache_tree_sync`.
  - `cache_file_state_info()` and `cache_file_state_clear()` for managing the
    in-memory file hash cache.
  - Per-function breakdown in `cache_stats()`.
  - Detailed verbose miss reasons comparing 8 hash components (arguments,
    closure, file contents, env vars, version, depends_on_files,
    depends_on_vars, package versions).
  - Enhanced file path auto-detection with dict recursion and path heuristics.
  - Automatic graph disk persistence with optional filelock (`graph.pkl`).
  - `cache_tree_sync()` to merge graph from disk into memory.
  - Full-hash threshold: files <= 5 MB are hashed in full for exact results.

- **Sentinel waiting logic**: Concurrent processes detect `.computing` sentinel
  files and poll/wait instead of redundantly computing the same result.

- **`cache_list()` fname fallback**: Extracts function name from filename
  pattern when not stored in metadata.

### Tests

- Added 33 new tests (116 → 149 total):
  - `test_recursive_deps.py`: closure hash, cycle detection, scope isolation.
  - `test_cache_env.py`: dict/list mutation, file tracking, env var tracking.
  - `test_metadata.py`: cache format, `cache_info`, `cache_list`,
    `cache_stats`, file state API.
- Fixed test file counts to exclude `graph.pkl`.

## 0.1.0

- Initial release: Python port of cacheR.
- `@cache_file` decorator with pickle backend.
- Recursive closure hashing with cycle detection.
- Automatic file path detection in arguments.
- `plot_cache_graph()` for DAG visualisation.
- Cache tree tracking (`cache_tree_nodes`, `cache_tree_save`, `cache_tree_load`,
  `cache_tree_changed_files`).
- `track_file()` for explicit file dependency registration.
- `_find_path_specs()` AST scanning for file-reading calls.
- Package version tracking.
- `.cacheR.yml` / YAML config loading.
- MkDocs documentation site with Material theme.
