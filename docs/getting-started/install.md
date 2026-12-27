# Install GraphArrow

Use Python 3.11 or later. For a local graph, the base package includes
the embedded Python API, Cypher, REST, ANA and Bolt.

## From a release wheel

Download the `.whl` file from the [latest stable release](https://github.com/PaoloAlbano/grapharrow/releases/latest).
Open a terminal in the directory containing the wheel and run these commands
on macOS or Linux.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install ./grapharrow-*-py3-none-any.whl
python -c "import grapharrow; print(grapharrow.__version__)"
```

The final command prints the installed version. If you have multiple wheels
in the directory, use the exact filename of the one you downloaded.

??? note "Windows PowerShell"

    ```powershell
    py -3 -m venv .venv
    .\.venv\Scripts\Activate.ps1
    $wheel = Get-Item .\grapharrow-*-py3-none-any.whl
    python -m pip install $wheel.FullName
    python -c "import grapharrow; print(grapharrow.__version__)"
    ```

## From source

Use Git and [uv](https://docs.astral.sh/uv/) to install the checkout with
its locked runtime dependencies.

```bash
git clone https://github.com/PaoloAlbano/grapharrow.git
cd grapharrow
uv sync --locked --no-dev
uv run --locked --no-dev python -c "import grapharrow"
```

If the import succeeds, run Python examples from the checkout with
`uv run --locked --no-dev python`.

??? note "Delta Lake and cloud storage"

    Install the `delta` extra for Delta Lake. Use `s3`, `azure` or `gcs`
    for the corresponding cloud SDK, or `cloud` for all three.

    ```bash
    uv sync --locked --no-dev --extra delta
    ```

    For a wheel, append the extra to the exact filename, for example
    `python -m pip install './grapharrow-X.Y.Z-py3-none-any.whl[delta]'`.
    Replace `X.Y.Z` with the downloaded version.

    See [dependency details](../dependency-compatibility.md) and
    [storage setup](../storage-backends.md) for provider-specific options.

[Run your first query](first-query.md){ .md-button .md-button--primary }
[Start a server](server.md){ .md-button }
