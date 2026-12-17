# Vendored python packages

## ftrack_api
- Source: [ftrack-python-api](https://pypi.org/project/ftrack-python-api/) 3.1.0 wheel.
- Local changes (re-apply when updating):
  - `ftrack_api/event/expression.py` uses pyparsing 3 snake_case API
    (`one_of`, `Opt`, `quoted_string`, `remove_quotes`, `set_parse_action`,
    `parse_string`, `get_name`) instead of camelCase names that are
    deprecated in pyparsing 3.3 and planned for removal. Requires
    `pyparsing>=3.0.0`.
- License: Apache-2.0 (`ftrack_api/LICENSE.txt`, `ftrack_api/LICENSE.python`).
- Why vendored: the published package pins `websocket-client<1`, `pyparsing<3`,
  `arrow<1` and `clique==1.6.1`, which conflict with other addons when the
  dependency package is created. Its dependencies are listed in
  `client/pyproject.toml` with relaxed ranges instead.
- The folder is added to `sys.path` in `ayon_ftrack/__init__.py`, so
  `import ftrack_api` keeps working for addon and studio code.

To update, replace the `ftrack_api` folder with the content of a newer wheel,
keep the license files, re-apply local changes, and update the version here
and the dependencies in `client/pyproject.toml`.
