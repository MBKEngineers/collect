# collect
Web scraping utilties for DWR, USACE, USGS, CNRFC, CVO and SacALERT data repositories.

## Setup instructions
### Create a virtual environment, specifying Python version 3.11

#### With pure Python (3+)
Create a virtual environment with Python 3's built-in `venv` library.  
```
$ python -m venv ~/.virtualenvs/myenv
```
Activate with 
```$ myenv\Scripts\activate.bat``` (Windows)
or ```$ source myenv/bin/activate``` (MacOS).

#### Other virtualenv managers
- _pyenv_
- _virtualenvwrapper_

### Install the latest version directly from GitHub
If you are setting up `collect` for direct use in another project, you can install it directly from GitHub.

```
$ python -m pip install "git+https://github.com/MBKEngineers/collect.git@main" 
```

Specify a particular version number
```
$ python -m pip install "git+https://github.com/MBKEngineers/collect.git@v0.0.6" 
```

Specify a particular commit
```
$ python -m pip install "git+https://github.com/MBKEngineers/collect.git@1fc560e82ec542c39121a858f76cd02f60f488f5" 
```

#### Upgrading
Upgrade to a particular version
```
$ python -m pip install --upgrade "collect @ git+https://github.com/MBKEngineers/collect.git@v0.0.6"
```

### Download the source code for this package.
If you are setting up `collect` for a development environment, follow these steps to download the source code and install
the library in editable mode.

```$ git clone https://github.com/MBKEngineers/collect.git```

#### Install `collect` as a Python package available for local use.
Use the "editable" flag (-e) flag to make sure changes in your repo are propagated to any use of your virtualenv.
```
$ cd collect
$ python -m pip install -e .
```

### Optional extras
Some modules depend on packages that are not installed by default. Install them as extras:

| Extra | Installs | Needed for | System requirements |
|---|---|---|---|
| `cvo` | `tabula-py` | `collect.cvo` (CVO monthly report PDFs) | Java ([tabula-py setup](https://tabula-py.readthedocs.io/en/latest/getting_started.html)) |
| `swp` | `pdftotext` | `collect.dwr.swp.get_raw_text`, `collect.dwr.swp.get_oco_tabular_data` | Poppler ([pdftotext setup](https://github.com/jalan/pdftotext#os-dependencies)) |
| `filters` | `scipy` | `collect.utils.filters` | |
| `docs` | Sphinx and themes | Building the documentation | |

From a local clone:
```
$ python -m pip install -e ".[cvo]"
```

From GitHub:
```
$ python -m pip install "collect[cvo] @ git+https://github.com/MBKEngineers/collect.git@main"
```

Combine extras with commas, e.g. `".[cvo,swp,filters]"`.

#### SWP reports on Windows

For a prebuilt Python extension and its Poppler DLLs, follow the
[Windows setup for SWP reports](docs/installation.rst#swp-reports-on-windows)
before installing `.[swp]`.

### Updating Documentation
The `collect` module uses Sphinx to generate documentation from doc-strings in the project.  To update and access documentation files, make sure that Sphinx is installed:
```
$ python -m pip install -e ".[docs]"
```

### Namespace
Note, there is one other Python package on PyPi named  `collect`.  However, it is not maintained and is dated 2011, so not expecting MBK codebase to use that tool.

### Adding new modules
`collect` now includes a command line interface for starting a new module called `collect-start`. Initialize a new module from a template with
```
$ collect-start modulename
```
