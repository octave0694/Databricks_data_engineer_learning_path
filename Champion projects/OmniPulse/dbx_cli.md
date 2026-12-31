
---
#### Mise à jour de Databricks CLI

```bash
databricks -v
```

```bash
winget upgrade Databricks.DatabricksCLI
```
---

#### Authentication for the Databricks CLI U2M
```bash
databricks auth login --host https://dbc-fac7b9b8-bbb6.cloud.databricks.com/
```

```bash
databricks auth login --host <account-console-url> --account-id <account-id>
```
```bash
databricks auth profiles
```

```bash
databricks auth describe --profile dbx_builder
```

```bash
databricks clusters spark-versions -p dbx_builder
```
---
#### Initialize bundle project

```bash
databricks bundle init default-minimal --branch main --output-dir "D:\Projects\dbx_omnipulse"
```


#### Manage bundle
```bash
databricks bundle plan
```

```bash
databricks bundle validate
```

```bash
databricks bundle deploy -t dev
```

```bash
databricks bundle run -t dev op_init_env_job
```

```bash
bundle destroy -t dev
```


