# Changelog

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
