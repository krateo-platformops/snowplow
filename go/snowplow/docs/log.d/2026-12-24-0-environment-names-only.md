## 2026-12-24: the environment line names the variables, without their values

`environment variables` (DEBUG, once) carries in `env` the sorted list of the names. It listed the values too.

The log guard (`TestLogGuard_NoOutputCarriesAnAPIServersTextOrABody`) fails the build when the environment, read whole, reaches an output.
