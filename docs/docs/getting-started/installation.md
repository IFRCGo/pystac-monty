# Installation

## Requirements

- Python >= 3.11

## Installation Methods

### Using pip

```bash
pip install pystac-monty           # core: every transformer, from local files
pip install "pystac-monty[all]"    # core and all the extras below
```

### Extras

The core install has what every transformer needs. Some features need an extra:

| Extra | Installs | Needed for |
| --- | --- | --- |
| `http` | requests | Fetches over the network: a collection from an http(s) `base_collection_url`, the GDACS episode lookup of the CEMS transformer, `DesinventarDataSource.from_url`, and `TheirGeocoder`. |
| `geocoding` | fiona | `WorldAdministrativeBoundariesGeocoder` and `GAULGeocoder`. |
| `desinventar` | geopandas | The DesInventar transformer. |
| `all` | all of the above | |

Without the extra, the feature raises an `ImportError` that names the extra to install, for example `pip install 'pystac-monty[geocoding]'`.

### From Source

```bash
git clone --recurse-submodules https://github.com/IFRCGo/pystac-monty.git
cd pystac-monty
pip install -e ".[all]"
```

## Development Installation

```bash
uv sync --all-extras
uv run pytest tests
```

This installs all the extras and the `dev` dependency group:
- Testing tools (pytest, coverage)
- Code quality tools (ruff, mypy)
- Documentation tools (mkdocs)
