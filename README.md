# Fabric User data functions Samples 
You can find these sample code snippets for functions that can be used in Fabric User data functions.  These functions can also be available to users in Fabric portal and VS Code. The text in the sample file will be inserted at the end of the function_app.py file.

>![NOTE] These are not complete runnable samples. They are snippets that are inserted in User data function item in Fabric. 


**Fabric portal**
1. Open User data functions in the portal and select  **Insert samples** to add your code snippet. 
    ![Sample code snippet for Fabric User data functions in portal](images/sample-code-snippet-functions-fabric-portal.png)

**Fabric User data functions in VS Code**
1. Select ~**Local folder** and open **Functions**. Select **+** to add a new function from a sample. 
    ![Add function](images/add-function-in-VS-Code.png)
2. View all the sample categories to select a sample to add within function_app.py.
    ![View code samples in VS Code](images/view-code-samples-in-VS-Code.png)

 

## How to contribute

You can contribute to more function samples here. Follow the structure and checklist below:

Before submitting your sample function, ensure you complete all the following steps:

### 1. Code Preparation
- Write your sample function with proper docstring following the format to provide guidance to the user what the function does and how to use it. 
  ```python
  def functionname(<arguments>)-><output>:
  '''
  Description: Brief description of what the function does
  
  Args:
  - param1 (type): Description of parameter
  
  Returns: type: Description of return value
  '''
  ```
  - Include clear examples in your docstring
  - Document any special setup requirements in comments
- **DO NOT** include these lines in your code (they may exist in the base function_app.py):
  ```python
  import fabric.functions as fn
  udf = fn.UserDataFunctions()
  ```
- Include necessary import statements for libraries used in your function
- Use appropriate decorators `@udf.function()` before your function definition. 
- Use `@udf.connection()` decorator for any Fabric data source connections that your sample requires. 

### 2. File Organization
- Create your sample file as `<sample_name>.py` in the `PYTHON` folder
- Choose an appropriate subfolder or create a new one if existing subfolders don't match your content:
  - `Warehouse/` - Functions working with Fabric warehouses
  - `Lakehouse/` - Functions working with Fabric lakehouses  
  - `SQLDB/` - Functions working with SQL databases
  - `DataManipulation/` - Functions for data transformation and analysis
  - `UDFDataTypes/` - Functions demonstrating UDF SDK data types
  - Create new subfolder if your sample doesn't fit existing categories

### 3. Index.json Update
- Update the appropriate `PYTHON/index.json` file
- Add your sample entry with:
  - Descriptive `name` (shown in bold in QuickPick)
  - Clear `description` (shown at end of first line)
  - Optional `detail` (shown on second line)
  - Current `dateAdded` in ISO format (e.g., "2024-12-07T00:00:00Z")
  - Correct `data` path relative to PYTHON folder
- Ensure JSON syntax is valid (no trailing commas, proper brackets)

### 4. Testing and Validation
Test and validate your function code and share the conclusions of the test in the PR you submit. 
- Verify your function follows Fabric UDF patterns
- Test that required libraries are commonly available or document special requirements
- Ensure function handles errors appropriately

### Templates with packaged artifacts
- After editing a template's `function_app.py` (for example `Templates/Python/ConnectorFunction/HelloFabric`), run `python tools/repack.py` to regenerate `functions.metadata`, `Deploy.zip` and `SourceCode.zip`, and commit the result. CI runs `python tools/repack.py --check` and fails if they are stale.

### Prebuilt packages for the ConnectorFunction template
- `Templates/Python/ConnectorFunction/HelloFabric/Python-<version>/` holds a package that deploys without remote build on that Python version: `dependencies.zip` (the template's requirements installed for that version, with the connector SDK wheel from `wheels/` in place of the full SDK, unused `azure-connectors` clients removed, native libraries stripped and modules precompiled), `manifest.json` (what it was built from and what it contains) and `Deploy.zip` (the template plus that layer, without `requirements.txt`).
- The folder is the opt-in. To add a Python version, commit `Python-<version>/manifest.json` containing `{}`; to drop one, delete its folder. Whether deployments use a folder is decided by the workload, per environment.
- The `Build connector packages` workflow (`.github/workflows/build-connector-packages.yml`) runs on pull requests into `connector-*` branches that touch the template. It rebuilds a layer with `tools/build_connector_layer.py` in the Azure Functions image when the requirements in `SourceCode.zip`, `_ACN_CONNECTORS` in `function_app.py` or the wheel in `wheels/` no longer match its `manifest.json`, reruns `tools/repack.py` under each prebuilt Python version and commits the result to the pull request. Runs that its push triggers on the pull request wait for a maintainer's approval, so it starts the validation workflows for that commit itself; approving the waiting runs is optional because they repeat those checks. Pull requests from forks are skipped.
- To move the template to a new connector SDK, replace the wheel in `wheels/` with the one from the SDK's official build; the workflow rebuilds every layer. CI runs `python tools/build_connector_layer.py check` and fails while a layer does not match its inputs.
- `function_app.py`'s bytecode in `Python-<version>/Deploy.zip` can only be compiled by that Python version. `python tools/repack.py` on another version keeps the committed bytecode while it still matches `function_app.py` and otherwise skips that `Deploy.zip` with a message; the workflow fills it in.

### Ring branches for the ConnectorFunction template
- `connector-function-v1` (TEST/EDOG) and `connector-function-daily` (Daily) are kept identical except for one line: the default in `_POWERBI_BASE = os.environ.get("POWERBI_API_BASE", "...")` in `Templates/Python/ConnectorFunction/HelloFabric/function_app.py`, plus `Deploy.zip` and `SourceCode.zip`, which embed that file, and each prebuilt `Python-<version>/Deploy.zip`. `connector-function-prod` releases independently and is not part of this sync.
- To set a branch's default, run `python tools/sync_ring.py --ring <v1|daily>`. It rewrites that one line and reruns `tools/repack.py`. CI runs `python tools/sync_ring.py --check --branch <base branch>` and fails if a ring branch has the other ring's default.
- The `Sync ring branches` workflow (`.github/workflows/sync-rings.yml`) runs on every push to either ring branch. It copies the pushed branch's tree onto the other ring branch, restores that ring's default, validates the result and opens or updates a pull request from `automation/sync-<source>-to-<target>`. A maintainer reviews and merges it, so each ring still releases on its own schedule. When the trees already match, it closes any open sync pull request instead, which is why merging a sync pull request does not bounce back.
- Known limits: the organization does not allow GitHub Actions to open pull requests, so the workflow pushes and validates the sync branch, then writes a prefilled "Create the pull request" link to the run summary for a maintainer to open. Pushes made with `GITHUB_TOKEN` do not trigger workflows, so the sync job runs the same validations itself; after it updates an open sync pull request, close and reopen the pull request to run the normal CI. The sync copies the whole tree, so a change that lands on the target ring while a sync pull request is open shows up in the next sync pull request as a revert; merge or update pending sync pull requests before landing changes on the other ring.

### 5. Submission
- Submit a Pull Request (PR) to the repository
- Include a clear description of what your sample does
- Mention any new dependencies or requirements
- Wait for product team review and address any feedback

### Sample code snippet example

```python

import pandas as pd

@udf.function()
def my_sample_function(data: list) -> dict:
    '''
    Description: Process input data and return summary statistics
    
    Args:
    - data (list): List of dictionaries containing numeric data
    
    Returns: dict: Summary statistics including mean and count
    '''
    df = pd.DataFrame(data)
    return {"mean": df.mean().to_dict(), "count": len(df)}
```



