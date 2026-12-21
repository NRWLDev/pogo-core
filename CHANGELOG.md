# Changelog

## v0.2.5 - 2026-12-21

### Bug fixes

- Roll back migrations latest applied first [#42](https://github.com/NRWLDev/pogo-core/issues/42) [[1daf485](https://github.com/NRWLDev/pogo-core/commit/1daf48597cb1bd4e07e65d872ac616921338d4f5)]

## v0.2.4 - 2026-12-21

### Features and Improvements

- Find the definition of a dropped view for restoring it [#41](https://github.com/NRWLDev/pogo-core/issues/41) [#43](https://github.com/NRWLDev/pogo-core/issues/43) [[6fc84ed](https://github.com/NRWLDev/pogo-core/commit/6fc84ed940637568396da61886f234cd0dde8748)]
- Find the current definition of a view and the indexes on it [#38](https://github.com/NRWLDev/pogo-core/issues/38) [[ac28861](https://github.com/NRWLDev/pogo-core/commit/ac288613a0a7273f8f9dddcb614a615dcd93303a)]

## v0.2.3 - 2026-12-19

### Features and Improvements

- Search migrations for text, and order migrations as they were applied [#8](https://github.com/NRWLDev/pogo-core/issues/8) [[6404f93](https://github.com/NRWLDev/pogo-core/commit/6404f93c49c235f6c623170bfe089acc1c31ed67)]

## v0.2.2 - 2026-12-19

### Features and Improvements

- Record the plugin name when applying a plugin's migrations with migrate.apply [#36](https://github.com/NRWLDev/pogo-core/issues/36) [[20b6b3d](https://github.com/NRWLDev/pogo-core/commit/20b6b3de0954478efd8ca0305f99bf9c3944edc0)]

## v0.2.1 - 2026-12-19

### Bug fixes

- Report every sqlglot parse error as a ParseError [#32](https://github.com/NRWLDev/pogo-core/issues/32) [[61dfdc0](https://github.com/NRWLDev/pogo-core/commit/61dfdc02bda9d675336a11e9b8ae3e6190e911ba)]

### Features and Improvements

- Let the testing helpers apply plugin migrations and take a logger [#81](https://github.com/NRWLDev/pogo-core/issues/81) [#34](https://github.com/NRWLDev/pogo-core/issues/34) [[fcd8858](https://github.com/NRWLDev/pogo-core/commit/fcd8858a4c27c9e190f5f7261521c92e6e9f0498)]

## v0.2.0 - 2026-12-18

### Bug fixes

- Handle unknown statements when squashing and rewrite only dependency declarations [#23](https://github.com/NRWLDev/pogo-core/issues/23) [[6bddd42](https://github.com/NRWLDev/pogo-core/commit/6bddd428115604c864f35d2ea1c93845584130e0)]
- Apply and record plugin migrations in the plugin's own schema [#24](https://github.com/NRWLDev/pogo-core/issues/24) [#22](https://github.com/NRWLDev/pogo-core/issues/22) [[6635730](https://github.com/NRWLDev/pogo-core/commit/663573000fd13246e4575f4d3cfceddfa6382af3)]
- Serialise migration runs, quote schema names and load migrations once [#21](https://github.com/NRWLDev/pogo-core/issues/21) [[fc3d2e4](https://github.com/NRWLDev/pogo-core/commit/fc3d2e4dc70da6dc8966550ddad7dbfbaceb27f0)]
- Restore correct docker compose usage. [[18a357a](https://github.com/NRWLDev/pogo-core/commit/18a357a3257d76955ba607f13446dc296db8d797)]

### Features and Improvements

- **Breaking** Drop support for Python 3.10 [[0a77461](https://github.com/NRWLDev/pogo-core/commit/0a77461d6ef22f65ec33bbee585af09ce8f42b1d)]

### Miscellaneous

- Refresh uv.lock dependencies and add Dependabot [[7682193](https://github.com/NRWLDev/pogo-core/commit/7682193c52c1a1884f64be984b5820d2761d8c1a)]
- Bump the package version in uv.lock on release [[7401404](https://github.com/NRWLDev/pogo-core/commit/7401404b6283a3d283efcacdc6567421a709d2d4)]
- Drop redundant ruff ignores [[74b3f25](https://github.com/NRWLDev/pogo-core/commit/74b3f25593dc30013d60797998439cce7a4a8a56)]
- Update ty to 1.5.0 [[e3648e7](https://github.com/NRWLDev/pogo-core/commit/e3648e7ec077bdcb883178bfe5e52b770df581fb)]
- Align ruff versions and drop preview formatting [[a03a03d](https://github.com/NRWLDev/pogo-core/commit/a03a03d7ed1a983345687dc741b4d15e2a9f831c)]
- Migrate changelog generation from changelog-gen to git-cliff [[afd06d2](https://github.com/NRWLDev/pogo-core/commit/afd06d2b2f75a3b367f2ebd66aed25ffc2f7b154)]
- Give local test infrastructure unique ports and names [[de113d4](https://github.com/NRWLDev/pogo-core/commit/de113d483683e5280c136c9568428380f00a55c8)]
- Move dev dependencies to a dependency group [[06999c2](https://github.com/NRWLDev/pogo-core/commit/06999c28f72a971b0b4e1d3d5df2c351949463e2)]
- Migrate from pre-commit to prek [[7907ba4](https://github.com/NRWLDev/pogo-core/commit/7907ba4e0f9695ad0afeacffe072bf0954c158ab)]
- Drop macOS from most test matrices and cancel superseded runs [[1e95493](https://github.com/NRWLDev/pogo-core/commit/1e95493c57262ee9076a6384cde88198dfe9693c)]
- Update GitHub Actions to current releases [[eed22b7](https://github.com/NRWLDev/pogo-core/commit/eed22b73ee3fc99e92b363e7253e8a5396e73242)]
- Update ty to 1.x release. [[ba71de7](https://github.com/NRWLDev/pogo-core/commit/ba71de75accaa5967a81d6e58fea6d742bc63f92)]

### Refactor

- **Breaking** Remove the global migration registry and tidy migration parsing [#24](https://github.com/NRWLDev/pogo-core/issues/24) [[19d1a00](https://github.com/NRWLDev/pogo-core/commit/19d1a002032adf9f0042533c302f6ba42b064399)]
- Apply pogo table upgrades from versioned SQL files [#28](https://github.com/NRWLDev/pogo-core/issues/28) [[1bd3704](https://github.com/NRWLDev/pogo-core/commit/1bd3704970111069670f8d3dfafaf8a6a3fe7cbe)]

## v0.1.6 - 2026-09-23

### Bug fixes

- Promote asyncpg minimum pin to a core dependency, as it is used in code. [[78355e2](https://github.com/NRWLDev/pogo-core/commit/78355e25bfe88cf984961ef7290f6f5b0b1a6273)]

## v0.1.5 - 2026-09-21

### Features and Improvements

- Support packages defining pogo plugins to provide additional schema management. [[f5a33bd](https://github.com/NRWLDev/pogo-core/commit/f5a33bd695f1a9727604ff004abee7efea1eddbe)]

## v0.1.4 - 2026-04-17

### Bug fixes

- Wrap internal migrations in transactions to handle errors. [#4](https://github.com/NRWLDev/pogo-core/issues/4) [[2bcb471](https://github.com/NRWLDev/pogo-core/commit/2bcb47118f58e4e56b57a3ccb537a022604a5305)]

## v0.1.3 - 2026-04-16

### Bug fixes

- Upgrade sqlparse and relax pin restraints. [[c22b34c](https://github.com/NRWLDev/pogo-core/commit/c22b34c870891eaaf7e445a69499dca2c568154f)]

### Miscellaneous

- Remove manual ty check in pipeline [[68af830](https://github.com/NRWLDev/pogo-core/commit/68af830f28f3aa585eec2d33410515e50369f956)]
- Add ty pre-commit [[96fb113](https://github.com/NRWLDev/pogo-core/commit/96fb1132114b2eff11b71e5c30635f13dfd07f68)]
- Update tooling, run type checks in pipeline and add py3.14 to pipeline tests [[2c7711e](https://github.com/NRWLDev/pogo-core/commit/2c7711ed443286377fe8bcc17661f881bef5ce96)]

## v0.1.2 - 2026-01-20

### Bug fixes

- Expose schema parameter through testing module. [[7d29ba5](https://github.com/NRWLDev/pogo-core/commit/7d29ba5233ba2722f4ed2a65f03510d0edad5431)]

## v0.1.1 - 2026-01-17

### Features and Improvements

- Support multiple schemas. [[2c5b8d3](https://github.com/NRWLDev/pogo-core/commit/2c5b8d3a92be02f349169cf1f9ed5eace874598a)]

## v0.1.0 - 2026-01-10

### Features and Improvements

- **Breaking** Extract core library functionality out of pogo-migrate. [[9a00ead](https://github.com/NRWLDev/pogo-core/commit/9a00ead4e35833263e9f354d197e6235a1a4da37)]

### Miscellaneous

- Improve test coverage. [[a11d7c2](https://github.com/NRWLDev/pogo-core/commit/a11d7c2c38769335d60a2cd6e052a6aa33c21aa4)]
