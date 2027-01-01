# Changelog

## [0.4.3](https://github.com/traffical/python-sdk/compare/v0.4.2...v0.4.3) (2027-01-01)


### Documentation

* name the right key for deduplicating assignment rows across processes ([#12](https://github.com/traffical/python-sdk/issues/12)) ([cf174ca](https://github.com/traffical/python-sdk/commit/cf174cab2229d6c32db95f2cbd3e0d458d3916a6))

## [0.4.2](https://github.com/traffical/python-sdk/compare/v0.4.1...v0.4.2) (2027-01-01)


### Bug Fixes

* **events:** stop dropping control-group decisions as duplicates ([db91a87](https://github.com/traffical/python-sdk/commit/db91a87ba2b2734266a4ec88afb464b43c1fba2e))

## [0.4.1](https://github.com/traffical/python-sdk/compare/v0.4.0...v0.4.1) (2026-12-12)


### Bug Fixes

* **config:** ignore config_cache_path with a custom config_source ([b629ff8](https://github.com/traffical/python-sdk/commit/b629ff8ed7ddc9d8911fcfca598f58e42fc83d63))
* **events:** give an assignment row the same id every time it is produced ([a099dea](https://github.com/traffical/python-sdk/commit/a099dea99747acd5ae6d25aa02b2bdd9f3f7f8a2))
* **sinks:** deliver full batches while items keep arriving ([b7564e7](https://github.com/traffical/python-sdk/commit/b7564e7b91c6359fccf368654bb4626f4b35077c))


### Documentation

* correct dedup sizing and describe sink batching, row ids and per-process dedup ([dcf4ef1](https://github.com/traffical/python-sdk/commit/dcf4ef1da7313ed1838d3f34de04d96cfd1ef868))

## [0.4.0](https://github.com/traffical/python-sdk/compare/v0.3.2...v0.4.0) (2026-12-12)


### Features

* add dedup_max_entries and close_timeout_seconds options ([35b351d](https://github.com/traffical/python-sdk/commit/35b351d3a61db774b76cfd78a58598f4b70f60bb))
* add event_logger, assignment_entries() and BatchingSink ([35b351d](https://github.com/traffical/python-sdk/commit/35b351d3a61db774b76cfd78a58598f4b70f60bb))
* **config:** add refresh_config() and a file cache for the last fetched bundle ([35b351d](https://github.com/traffical/python-sdk/commit/35b351d3a61db774b76cfd78a58598f4b70f60bb))
* **engine:** validate config bundles and bound numeric inputs ([3fbbcbd](https://github.com/traffical/python-sdk/commit/3fbbcbd173366f4517213462d1c80a3c44da154e))
* report contained errors through diagnostics, on_error and logs ([6d19620](https://github.com/traffical/python-sdk/commit/6d196202c81f6b34de1a7597b58cb28f3f08c3fb))


### Bug Fixes

* accept numeric scalars of numeric libraries in the context and in metric values ([35b351d](https://github.com/traffical/python-sdk/commit/35b351d3a61db774b76cfd78a58598f4b70f60bb))
* **config:** do not report a fetch that shutdown interrupted ([35b351d](https://github.com/traffical/python-sdk/commit/35b351d3a61db774b76cfd78a58598f4b70f60bb))
* **config:** report failed fetches and bound the refresh cadence ([6d19620](https://github.com/traffical/python-sdk/commit/6d196202c81f6b34de1a7597b58cb28f3f08c3fb))
* **config:** return from wait_for_ready() once the first fetch has finished ([6d19620](https://github.com/traffical/python-sdk/commit/6d196202c81f6b34de1a7597b58cb28f3f08c3fb))
* **events:** bound close() as a whole and cap a batch at 1,000 events ([35b351d](https://github.com/traffical/python-sdk/commit/35b351d3a61db774b76cfd78a58598f4b70f60bb))
* **events:** deliver events tracked from another thread on the async client ([35b351d](https://github.com/traffical/python-sdk/commit/35b351d3a61db774b76cfd78a58598f4b70f60bb))
* **events:** take a track event's unit key from its decision and warn when it is missing ([35b351d](https://github.com/traffical/python-sdk/commit/35b351d3a61db774b76cfd78a58598f4b70f60bb))
* **events:** write non-finite numbers as null and retry HTTP 408 ([6d19620](https://github.com/traffical/python-sdk/commit/6d196202c81f6b34de1a7597b58cb28f3f08c3fb))
* open new HTTP connections in a forked child ([6d19620](https://github.com/traffical/python-sdk/commit/6d196202c81f6b34de1a7597b58cb28f3f08c3fb))


### Performance Improvements

* **engine:** encode event ids with the standard library's base32 ([c8081c6](https://github.com/traffical/python-sdk/commit/c8081c606f2bdd14a095ed2be2a10fdd95256d20))
* **events:** evict expired dedup entries without scanning the cache ([0c54f73](https://github.com/traffical/python-sdk/commit/0c54f739670893e7b78a96843f1f0a3335b3222a))


### Documentation

* describe error handling, diagnostics and fork behaviour ([4fd5885](https://github.com/traffical/python-sdk/commit/4fd5885d545842a81576e45f5f4d25650300d7a4))
* describe event logging, the config cache, server sizing and shutdown ([ac5583d](https://github.com/traffical/python-sdk/commit/ac5583d3f9485cd4aba717774ccafb3864a21211))

## [0.3.2](https://github.com/traffical/python-sdk/compare/v0.3.1...v0.3.2) (2026-09-12)


### Bug Fixes

* flat-key-first condition field lookup (spec conformance) ([5a42292](https://github.com/traffical/python-sdk/commit/5a42292e8899dea29c5dc5331804e0c9576468e4))


### Documentation

* terminology v3 alignment (allocation, assignment/decision/exposure events) ([e03ee9b](https://github.com/traffical/python-sdk/commit/e03ee9b1bf11ce69b5323af6a3f08c2d114249de))
* use the real Traffical key format in README examples ([6230000](https://github.com/traffical/python-sdk/commit/6230000a092e77b9ba33a627fc09746de7b4c144))

## [0.3.1](https://github.com/traffical/python-sdk/compare/v0.3.0...v0.3.1) (2026-07-27)


### Bug Fixes

* **engine:** resolve contextual coefficients by allocation key, not display name ([e3b32d6](https://github.com/traffical/python-sdk/commit/e3b32d6607a6e008a9d21c93706bda9619041c88))

## [0.3.0](https://github.com/traffical/python-sdk/compare/v0.2.0...v0.3.0) (2026-07-15)


### ⚠ BREAKING CHANGES

* adopt 0.7.0 public API contract (A1) + exposure dedup (S4) + track options

### Features

* adopt 0.7.0 public API contract (A1) + exposure dedup (S4) + track options ([eccbf9d](https://github.com/traffical/python-sdk/commit/eccbf9d929a4a8392a203c6aae31e2772391271b))
* **config:** honor suggestedRefreshMs from the config response ([1862de9](https://github.com/traffical/python-sdk/commit/1862de95bc613834ff326003ec0ad2d8cc9ba032))
* emit propensity, modelVersion, configVersion per sdk-spec 0.6.0 ([d7eb8de](https://github.com/traffical/python-sdk/commit/d7eb8de5683b7b6b37dfe0c2cd9f07d614b3df95))


### Bug Fixes

* **ci:** use uv sync --frozen; release pre-1.0 (bump-minor-pre-major) ([#3](https://github.com/traffical/python-sdk/issues/3)) ([fc99d8a](https://github.com/traffical/python-sdk/commit/fc99d8aed53496b73e39a21e817d65b79cdd43cb))
* **config:** discard malformed bundles at ingest (S8) ([255858c](https://github.com/traffical/python-sdk/commit/255858c1f93b4601c8160ab57ecdf1fb75fe898d))
* **engine:** align condition/stringify/exposure semantics with spec 0.7.0 ([2c00c7b](https://github.com/traffical/python-sdk/commit/2c00c7bc4b625f60b7bef839e1e652bfdd529ba7))
* **events:** exposure event carries full assignment map (S4) ([2b01705](https://github.com/traffical/python-sdk/commit/2b01705354230d8c71bf491d5c0bbe91b3ce3229))


### Documentation

* **ci:** pin sdk-spec 0.7.0, add stale-pin gate, SECURITY.md, README refresh ([ff01a73](https://github.com/traffical/python-sdk/commit/ff01a735d3ae436368d7da24ee97df0cf9fbe342))
