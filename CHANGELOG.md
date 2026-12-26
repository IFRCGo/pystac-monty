# Changelog

## [0.5.1](https://github.com/IFRCGo/pystac-monty/compare/v0.5.0...v0.5.1) (2026-12-26)


### Bug Fixes

* **pdc:** accept records that end before they start ([2306137](https://github.com/IFRCGo/pystac-monty/commit/2306137cad5c6b35787366ab94c3e52894a45e7e))
* **pdc:** read "has been observed" as an observed hazard ([0d32c44](https://github.com/IFRCGo/pystac-monty/commit/0d32c44f92284042de97e95eb5d9c5e6288cf911))

## [0.5.0](https://github.com/IFRCGo/pystac-monty/compare/v0.4.0...v0.5.0) (2026-12-18)


### Features

* **pdc:** write the PDC end date as the expiry of the record, not as the end of the hazard ([ef03f57](https://github.com/IFRCGo/pystac-monty/commit/ef03f5765e19b793f74615a1f8efc72345cd053d))
* **pdc:** write the rank of the PDC alert level as hazard severity ([#317](https://github.com/IFRCGo/pystac-monty/issues/317)) ([b8a5774](https://github.com/IFRCGo/pystac-monty/commit/b8a5774af1b030868d2b43439d3017daf1940025))


### Bug Fixes

* **emdat:** handle when the hazard mapping is not found ([#320](https://github.com/IFRCGo/pystac-monty/issues/320)) ([751ae84](https://github.com/IFRCGo/pystac-monty/commit/751ae84871cd95024d6c6ffb25cf26b138faa643))
* keep one JSON type per property in USGS, GLIDE and Charter items ([#311](https://github.com/IFRCGo/pystac-monty/issues/311)) ([b1b5cee](https://github.com/IFRCGo/pystac-monty/commit/b1b5cee59de0bf04fbe247e265ebad0becc109a0))
* make openpyxl a runtime dependency ([#329](https://github.com/IFRCGo/pystac-monty/issues/329)) ([dcf9fe7](https://github.com/IFRCGo/pystac-monty/commit/dcf9fe78d16e556bb9680043e6212435ca3e45bd))
* **pdc:** handle different categories of EXTREME TEMPERATURE hazard type ([#319](https://github.com/IFRCGo/pystac-monty/issues/319)) ([3b3946e](https://github.com/IFRCGo/pystac-monty/commit/3b3946ee2c333868d787aa9b4534f33ba214277d))
* **pdc:** make no item for a hazard that is not an event ([#316](https://github.com/IFRCGo/pystac-monty/issues/316)) ([c567bbe](https://github.com/IFRCGo/pystac-monty/commit/c567bbe16991c1d87ec298078c152df499d93ccc))
* **pdc:** read the PDC dates as UTC on each machine ([#323](https://github.com/IFRCGo/pystac-monty/issues/323)) ([151227a](https://github.com/IFRCGo/pystac-monty/commit/151227ae403da464cc10f3512705706ab8e5ea5a))
* **pdc:** use the severe weather row of the crosswalk for SEVEREWEATHER ([#322](https://github.com/IFRCGo/pystac-monty/issues/322)) ([8e2f8f0](https://github.com/IFRCGo/pystac-monty/commit/8e2f8f0aa57f798432a2d5c6153a6e360fdd85df))

## [0.4.0](https://github.com/IFRCGo/pystac-monty/compare/v0.3.0...v0.4.0) (2026-11-30)


### Features

* **emdat:** add a batch exporter and correct titles, keywords and impact units ([#305](https://github.com/IFRCGo/pystac-monty/issues/305)) ([85084eb](https://github.com/IFRCGo/pystac-monty/commit/85084eb533a951497f0e4919756528e40ab244e7))
* **pdc:** add a batch exporter; mark impacts as modelled exposure with their own title and keywords ([#306](https://github.com/IFRCGo/pystac-monty/issues/306)) ([1bb2c70](https://github.com/IFRCGo/pystac-monty/commit/1bb2c70b5861fdb2ee558ba5bef2712c969069b4))
* **pdc:** make items only for observed hazards (temporary rule) ([#307](https://github.com/IFRCGo/pystac-monty/issues/307)) ([513e044](https://github.com/IFRCGo/pystac-monty/commit/513e044e89dfb81a3eda358abdd45ad4e654d56e))
* **usgs:** expose the documented ShakeMap files as STAC assets ([#246](https://github.com/IFRCGo/pystac-monty/issues/246)) ([165afb7](https://github.com/IFRCGo/pystac-monty/commit/165afb74521f7c212175aca07c5374c5a50c5631)), closes [#241](https://github.com/IFRCGo/pystac-monty/issues/241)


### Bug Fixes

* **charter:** use the full dataset id in eo-dat response ids ([#290](https://github.com/IFRCGo/pystac-monty/issues/290)) ([5e89fbd](https://github.com/IFRCGo/pystac-monty/commit/5e89fbd8366b3a6a6fd8f42e6809df3de0842b1c))
* **doc:** remove obsolete information ([824a1e7](https://github.com/IFRCGo/pystac-monty/commit/824a1e749fc8c3cfcb9884dba00254d38e101f14))
* **exporter:** drop items with a duplicate id before writing a batch ([#257](https://github.com/IFRCGo/pystac-monty/issues/257)) ([fb34147](https://github.com/IFRCGo/pystac-monty/commit/fb341476e4e034f2e03f34189bd3f8e4c64819d9))
* **gfd:** read the source epoch times as UTC ([d4241d5](https://github.com/IFRCGo/pystac-monty/commit/d4241d5808cbbd2380ca430961fff06610482c95))
* **glide:** use the country geometry when a record has no coordinates ([#292](https://github.com/IFRCGo/pystac-monty/issues/292)) ([b3477b6](https://github.com/IFRCGo/pystac-monty/commit/b3477b68ab177d12ac5d3f1b87ad9597ec888c2c))
* **hazard-codes:** replace the 2020 codes in the DesInventar and GDACS mappings ([#299](https://github.com/IFRCGo/pystac-monty/issues/299)) ([cfc8c0b](https://github.com/IFRCGo/pystac-monty/commit/cfc8c0b7aadb2cc85edff3cda5a673f84119a4a1))
* **keywords:** skip ambiguous keywords for generic hazard codes ([#295](https://github.com/IFRCGo/pystac-monty/issues/295)) ([1567d08](https://github.com/IFRCGo/pystac-monty/commit/1567d08cbd42821f34344cd21dbe9404a44af989))
* **pdc:** correct the hazard codes and make no item for types with no 2025 code ([#301](https://github.com/IFRCGo/pystac-monty/issues/301)) ([d11226e](https://github.com/IFRCGo/pystac-monty/commit/d11226e5e469ffada4dd29a35f2a5c76215536fc))

## [0.3.0](https://github.com/IFRCGo/pystac-monty/compare/v0.2.8...v0.3.0) (2026-11-24)


### Features

* **export:** batch exporters for IDMC GIDD and IDU ([#285](https://github.com/IFRCGo/pystac-monty/issues/285)) ([9566ff8](https://github.com/IFRCGo/pystac-monty/commit/9566ff863bd8958da6cd9cd37f05230b841f5800))


### Bug Fixes

* **emdat:** handle when start date is later than end date ([2e31c9c](https://github.com/IFRCGo/pystac-monty/commit/2e31c9c4e43243c6adcf8b5542f92829ba79c4d5))
* **gdacs,pdc:** keep the source order of country codes so monty:corr_id is stable ([#273](https://github.com/IFRCGo/pystac-monty/issues/273)) ([5f7a8be](https://github.com/IFRCGo/pystac-monty/commit/5f7a8be9cf0bb32ee448daae92bb85775fd65e3d))
* **gdacs:** link GDACS events to their GLIDE and USGS events; fix the CEMS link to GDACS ([#272](https://github.com/IFRCGo/pystac-monty/issues/272)) ([0bbcb82](https://github.com/IFRCGo/pystac-monty/commit/0bbcb82761c11dff20c19bfda1d033356b114bfc))
* **idmc:** GIDD impact id and type, impact items describe their own record ([#268](https://github.com/IFRCGo/pystac-monty/issues/268)) ([b0b0ff4](https://github.com/IFRCGo/pystac-monty/commit/b0b0ff4655ea5fd32160904a555dc90a818eba86))
* **idu:** triangulation figures are secondary estimates ([a83bfc8](https://github.com/IFRCGo/pystac-monty/commit/a83bfc886c5f574d353372519b9579c268824d82)), closes [#277](https://github.com/IFRCGo/pystac-monty/issues/277)
* **pdc:** create event, hazard items despite no exposure information ([#274](https://github.com/IFRCGo/pystac-monty/issues/274)) ([1c4092e](https://github.com/IFRCGo/pystac-monty/commit/1c4092ed130f529f3c7fc1dba8fc117c7c28759a))
* **pdc:** process collection exposure data per hazard; not to use tim… ([#276](https://github.com/IFRCGo/pystac-monty/issues/276)) ([a781fc9](https://github.com/IFRCGo/pystac-monty/commit/a781fc97dc4075fe2302ef808d65ab58e8c22b7e))
* **usgs:** remove alert related stuffs and do not create alert items ([#287](https://github.com/IFRCGo/pystac-monty/issues/287)) ([b831436](https://github.com/IFRCGo/pystac-monty/commit/b831436a02deedbee6effaf5a3d1a1d76ddd3000))

## [0.2.8](https://github.com/IFRCGo/pystac-monty/compare/v0.2.7...v0.2.8) (2026-10-28)


### Bug Fixes

* **gdacs:** use try-except per impact item; use fallback for description field ([7b9bdf9](https://github.com/IFRCGo/pystac-monty/commit/7b9bdf98f99c6cccf0f8f2b799dbaba51e87bdc4))
* **usgs:** handle assets url; update tests ([07711ea](https://github.com/IFRCGo/pystac-monty/commit/07711ea83fc4e41e0c79342f12ea2dc52a8a9b7a))

## [0.2.7](https://github.com/IFRCGo/pystac-monty/compare/v0.2.6...v0.2.7) (2026-09-25)


### Bug Fixes

* **ifrc:** fix geometry for Kosovo ([e8ea9f7](https://github.com/IFRCGo/pystac-monty/commit/e8ea9f7df6acbba714ba2f031f10b7c30deee63a))

## [0.2.6](https://github.com/IFRCGo/pystac-monty/compare/v0.2.5...v0.2.6) (2026-09-22)


### Bug Fixes

* **cems:** hazard mappings fixtures ([#249](https://github.com/IFRCGo/pystac-monty/issues/249)) ([6e15b5c](https://github.com/IFRCGo/pystac-monty/commit/6e15b5c955baf84469dbffb06b62169b049a5292))
* **cems:** key acquisition item id off image fileName, dedup within an AOI ([#251](https://github.com/IFRCGo/pystac-monty/issues/251)) ([e298b27](https://github.com/IFRCGo/pystac-monty/commit/e298b276d3d347be54fcd1368833222337fe3c94))
* **cems:** lowercase the acquisition item id ([#253](https://github.com/IFRCGo/pystac-monty/issues/253)) ([c8055d4](https://github.com/IFRCGo/pystac-monty/commit/c8055d4768ef6fa51b88b80489317a04f9265aea))

## [0.2.5](https://github.com/IFRCGo/pystac-monty/compare/v0.2.4...v0.2.5) (2026-09-18)


### Bug Fixes

* **cems:** dedupe hazard item_ids that collapse to the same slug. ([#238](https://github.com/IFRCGo/pystac-monty/issues/238)) ([448e45f](https://github.com/IFRCGo/pystac-monty/commit/448e45facf3c708a3e36500700676052485eda8b))
* **cems:** fix test case ([100c5c7](https://github.com/IFRCGo/pystac-monty/commit/100c5c7328a6402af336683588aada0e9160d9c9))
* **cems:** images metadata. ([#219](https://github.com/IFRCGo/pystac-monty/issues/219)) ([8fe834c](https://github.com/IFRCGo/pystac-monty/commit/8fe834c241a12957682aa931379cc073a25cfc97))
* **charter:** fix test case ([6149083](https://github.com/IFRCGo/pystac-monty/commit/61490833ae3469549be7c02b506a0172a79d734f))
* **charter:** handle calibrated datasets with no datetime value ([60f3235](https://github.com/IFRCGo/pystac-monty/commit/60f323500079a8be51ef4e75ac045705f690235f))
* **GIDD, IDU:** use partition files to handle transformations ([4f37749](https://github.com/IFRCGo/pystac-monty/commit/4f3774910aec4c9308587bc741f6dee9fdf23847))
* **tests:** avoid ifrc db connection for unit tests. ([#239](https://github.com/IFRCGo/pystac-monty/issues/239)) ([4d5f5bf](https://github.com/IFRCGo/pystac-monty/commit/4d5f5bfd3f06ca4d49b3b07418430ba74e64e064))
* update the hazard code mappings ([f723aad](https://github.com/IFRCGo/pystac-monty/commit/f723aadafd022a239cb88f7ed351362775caa996))
* update the ids for IDU and GIDD ([d66aa5a](https://github.com/IFRCGo/pystac-monty/commit/d66aa5a918b64d8be5f456703af26b7f1c44bae0))

## [0.2.4](https://github.com/IFRCGo/pystac-monty/compare/v0.2.3...v0.2.4) (2026-09-11)


### Bug Fixes

* **cems:** handle null geometry in response item creation ([37cd704](https://github.com/IFRCGo/pystac-monty/commit/37cd704f4214b51e9984464566d183ce8c91534d))
* **collections-href:** use the GitHub href for collection links in STAC items, regardless of how collections are fetched ([b2690ea](https://github.com/IFRCGo/pystac-monty/commit/b2690eaa8b676cf539b8bf9131c9a4f795b3f95e))
* **emdat:** update the hazard code mappings ([503648b](https://github.com/IFRCGo/pystac-monty/commit/503648b4ba3cb604e6c5187610f0fa15ca15641b))
* restore monty-stac-extension submodule pointer to current main ([11e7566](https://github.com/IFRCGo/pystac-monty/commit/11e756680344cd2b5752f19f73ade9ef497c8b3f))
* simplify assertion error message formatting ([fe35ab9](https://github.com/IFRCGo/pystac-monty/commit/fe35ab9814edcd37068a1955310a3750b4e78b89))

## [0.2.3](https://github.com/IFRCGo/pystac-monty/compare/v0.2.2...v0.2.3) (2026-09-10)


### Bug Fixes

* **cems:** fix cems stac href link ([ab1ba92](https://github.com/IFRCGo/pystac-monty/commit/ab1ba92935e99cd759f1b2d2e7389d270284d730))

## [0.2.2](https://github.com/IFRCGo/pystac-monty/compare/v0.2.1...v0.2.2) (2026-09-09)


### Bug Fixes

* **cems:** missing hazard rules. ([8b603af](https://github.com/IFRCGo/pystac-monty/commit/8b603af7062e150c5c35470e69b133d921fff739))

## [0.2.1](https://github.com/IFRCGo/pystac-monty/compare/v0.2.0...v0.2.1) (2026-09-08)


### Bug Fixes

* **CEMS:** add country name mapping for geocoder mismatches ([33cea6e](https://github.com/IFRCGo/pystac-monty/commit/33cea6eb49d7d013f7b7b24f38f884fbf4a001e9))

## [0.2.0](https://github.com/IFRCGo/pystac-monty/compare/v0.1.1...v0.2.0) (2026-09-08)


### Features

* add the transformer versions to all the sources ([af27d3e](https://github.com/IFRCGo/pystac-monty/commit/af27d3e2597bd21a6608f01752e2a91fb7fcc41f))
* **test-cases:** update the test cases for tranformer versions for all ([4c4501f](https://github.com/IFRCGo/pystac-monty/commit/4c4501fc93eb8bc22da98c36a824d77f62177e1b))

## [0.1.1](https://github.com/IFRCGo/pystac-monty/compare/v0.1.0...v0.1.1) (2026-09-01)


### Bug Fixes

* **cems:** fix test case due to change in stac-item links ([fb33f3a](https://github.com/IFRCGo/pystac-monty/commit/fb33f3a5f2fb0fac1c3a1a5b62a1fca5af926e68))
* **copernicus:** fix stac item related link ([4eee834](https://github.com/IFRCGo/pystac-monty/commit/4eee8342ab97735d9661bb2bc47d7a7bacfc6f0e))
* **desinventar:** update the hazard names mapping and hazard codes ma… ([#201](https://github.com/IFRCGo/pystac-monty/issues/201)) ([0163b3e](https://github.com/IFRCGo/pystac-monty/commit/0163b3e391fdc18e1f001ecb188e0d3b3bfa7cb0))
* **ibtracs:** general fixes and improvements to the transformer ([#203](https://github.com/IFRCGo/pystac-monty/issues/203)) ([765c9e2](https://github.com/IFRCGo/pystac-monty/commit/765c9e2197968fbbc0e795207f959148de144588))
