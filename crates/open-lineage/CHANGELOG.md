# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.0.14](https://github.com/datafusion-contrib/datafusion-openlineage/compare/datafusion-openlineage-v0.0.13...datafusion-openlineage-v0.0.14) - 2026-12-03

### Added

- emit events for dataset-free queries (#25)

## [0.0.13](https://github.com/datafusion-contrib/datafusion-openlineage/compare/datafusion-openlineage-v0.0.12...datafusion-openlineage-v0.0.13) - 2026-11-25

### Added

- [**breaking**] upgrade to DataFusion 56 (#19)

## [0.0.12](https://github.com/datafusion-contrib/datafusion-openlineage/compare/datafusion-openlineage-v0.0.11...datafusion-openlineage-v0.0.12) - 2026-10-24

### Added

- add column lineage support for MERGE INTO (#17)

## [0.0.11](https://github.com/datafusion-contrib/datafusion-openlineage/compare/datafusion-openlineage-v0.0.10...datafusion-openlineage-v0.0.11) - 2026-10-19

### Added

- [**breaking**] upgrade to DataFusion 55 (#15)

## [0.0.10](https://github.com/datafusion-contrib/datafusion-openlineage/compare/datafusion-openlineage-v0.0.9...datafusion-openlineage-v0.0.10) - 2026-10-12

### Added

- [**breaking**] defer output lineage until successful completion (#12)

## [0.0.9](https://github.com/datafusion-contrib/datafusion-openlineage/compare/datafusion-openlineage-v0.0.8...datafusion-openlineage-v0.0.9) - 2026-10-10

### Added

- add pluggable facet builder API (#10)

## [0.0.8](https://github.com/datafusion-contrib/datafusion-openlineage/compare/datafusion-openlineage-v0.0.7...datafusion-openlineage-v0.0.8) - 2026-10-09

### Added

- support symlinks in dataset resolvers (#4)
- add pluggable dataset identity resolvers (#3)

### Fixed

- *(ci)* repair release workflows and remove Headwaters leftovers (#5)
- update ci and repo files after carve-out (#1)

### Added

- Pluggable async dataset resolvers, registered in order through the builder,
  with shared canonical identities for table and column lineage and compatible
  fallback naming. Custom planners can use `extract_with_resolvers` or
  `begin_lineage_with_resolvers` directly.

## [0.0.7](https://github.com/open-lakehouse/headwaters/compare/datafusion-openlineage-v0.0.6...datafusion-openlineage-v0.0.7) - 2026-07-03

### Added

- expose begin_lineage as a reusable planning-time step (#61)

## [0.0.6](https://github.com/open-lakehouse/headwaters/compare/datafusion-openlineage-v0.0.5...datafusion-openlineage-v0.0.6) - 2026-06-29

### Fixed

- capture CTAS / CREATE VIEW lineage (#54)

## [0.0.5](https://github.com/open-lakehouse/headwaters/compare/datafusion-openlineage-v0.0.4...datafusion-openlineage-v0.0.5) - 2026-06-29

### Fixed

- input-statistics row counting + CREATE VIEW lineage (#47)

## [0.0.4](https://github.com/open-lakehouse/headwaters/compare/datafusion-openlineage-v0.0.3...datafusion-openlineage-v0.0.4) - 2026-06-28

### Added

- cloud-provider auth for HeadwatersClient (#42)

## [0.0.3](https://github.com/open-lakehouse/headwaters/compare/datafusion-openlineage-v0.0.2...datafusion-openlineage-v0.0.3) - 2026-06-28

### Build

- *(deps)* bump DataFusion 53.1 -> 54 (#41)
