.. role:: bash(code)
   :language: bash

Setup instructions
================================================================


Create a virtual environment
----------------------------------------
Create a virtual environment, specifying Python version >=3.11::

   $ python -m venv ~/.virtualenvs/collect

.. note:: This depends on the location/name of your Python 3 executable. On windows, check the location of your Python installation with ``where``. On MacOS, use ``which``.


Install the latest version directly from GitHub
------------------------------------------------
If you are setting up ``collect`` for direct use in another project, you can install it directly from GitHub::

   $ python -m pip install "git+https://github.com/MBKEngineers/collect.git@main"

Specify a particular version number::

   $ python -m pip install "git+https://github.com/MBKEngineers/collect.git@v0.0.6"

Specify a particular commit::

   $ python -m pip install "git+https://github.com/MBKEngineers/collect.git@1fc560e82ec542c39121a858f76cd02f60f488f5"


Upgrading
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
Upgrade to a particular version::

   $ python -m pip install --upgrade "collect @ git+https://github.com/MBKEngineers/collect.git@v0.0.6"


Download source code
----------------------------------------
If you are setting up ``collect`` for a development environment, follow these steps to download the source code and install the library in editable mode.

Download the project source code from https://github.com/MBKEngineers/collect.git::

   $ git clone https://github.com/MBKEngineers/collect.git


Install ``collect``
----------------------------------------
Install ``collect`` to the active virtual environment as a Python package available for local use. The editable flag (``-e``) ensures any changes made to your local repository propagate to the virtual environment::

   $ cd collect
   $ python -m pip install -e .


Optional extras
----------------------------------------
Some modules depend on packages that are not installed by default. Install them as extras:

.. list-table::
   :header-rows: 1

   * - Extra
     - Installs
     - Needed for
     - System requirements
   * - ``cvo``
     - ``tabula-py``
     - ``collect.cvo`` (CVO monthly report PDFs)
     - Java (see `tabula-py setup <https://tabula-py.readthedocs.io/en/latest/getting_started.html>`_)
   * - ``swp``
     - ``pdftotext``
     - ``collect.dwr.swp.get_raw_text``, ``collect.dwr.swp.get_oco_tabular_data``
     - Poppler (see `pdftotext setup <https://github.com/jalan/pdftotext#os-dependencies>`_)
   * - ``filters``
     - ``scipy``
     - ``collect.utils.filters``
     -
   * - ``docs``
     - Sphinx and themes
     - Building the documentation
     -

From a local clone::

   $ python -m pip install -e ".[cvo]"

From GitHub::

   $ python -m pip install "collect[cvo] @ git+https://github.com/MBKEngineers/collect.git@main"

Combine extras with commas, e.g. ``".[cvo,swp,filters]"``.


SWP reports on Windows
----------------------------------------
The SWP PDF readers import the Python module ``pdftotext``. Having
``pdftotext.exe`` on your PATH alone won't satisfy that import.
If you don't use the SWP PDF readers, you can skip this section.

On 64-bit Windows, use the
`prebuilt conda-forge package <https://anaconda.org/conda-forge/pdftotext>`_
to install the Python extension and its Poppler libraries together.
Use this environment in place of the virtual environment above.
From a Miniforge Prompt in the directory containing ``pyproject.toml``, run::

   conda create -n collect-swp -c conda-forge python=3.12 pip pdftotext=2.2.2
   conda activate collect-swp
   python -m pip install -e ".[swp]"

The version matches the project's ``swp`` extra, so pip can reuse the installed
extension without compiling it. Check both imports without downloading a report::

   python -c "import pdftotext; from collect.dwr import swp; print(pdftotext.__file__)"

If you see ``ModuleNotFoundError`` or ``DLL load failed``, run ``where python``
and ``conda list pdftotext`` in the same prompt. The first Python path should
point to ``collect-swp``. Reactivate it in each new terminal and select that
interpreter in your IDE.


Updating Documentation
----------------------------------------
The collect module uses Sphinx to generate documentation from doc-strings in the project. This dependency is included as an extra. To update and access documentation files, make sure that Sphinx is installed::

   $ python -m pip install -e ".[docs]"


Namespace
----------------------------------------
Note, there is one other Python package on PyPi named  ``collect``.  However, it is not maintained and is dated 2011, so not expecting MBK codebase to use that tool.


Adding new modules
----------------------------------------
``collect`` now includes a command line interface for starting a new module called ``collect-start``. Initialize a new module from a template with::

   $ collect-start modulename
