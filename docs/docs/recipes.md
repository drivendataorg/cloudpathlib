# File recipes

These examples build on one another. After [setting up authentication](authentication.md),
replace `example-bucket` with an existing S3 bucket and choose an unused prefix. The examples
write two small files.

## Use an explicit client

Pass a client when constructing a path to use its settings instead of the default client's.
Child paths inherit the same client.

```python
from cloudpathlib import S3Client, S3Path

client = S3Client()
project = S3Path("s3://example-bucket/project", client=client)
```

## Write text files

`write_text` creates the file or replaces its contents. On S3 you can write to a new
prefix without creating directories first.

```python
notes = project / "notes.txt"
notes.write_text("First draft\n", encoding="utf-8")
(project / "raw" / "sample.txt").write_text("Sample\n", encoding="utf-8")
```

## List the immediate children

`iterdir` returns both files and directories. Here it lists `notes.txt` and `raw`.

```python
entries = list(project.iterdir())
for entry in entries:
    print(entry.name)
```

## Find files recursively

Use `glob("**/*")` to include nested paths. Filter out directories to get only
`notes.txt` and `raw/sample.txt`.

```python
files = [path for path in project.glob("**/*") if path.is_file()]
for path in files:
    print(path.relative_to(project))
```

## Read and update a file

With the default cache, open an existing file in `r+` mode. Reading to the end leaves
the cursor ready to append. Closing the handle uploads the updated file, including the
original text.

```python
with notes.open("r+", encoding="utf-8") as handle:
    print(handle.read())
    handle.write("Reviewed\n")
```

## Keep a local cache between runs

Set `local_cache_dir` on a client to keep downloaded files after the process exits.
Use the same directory on subsequent runs to reuse the [cache](caching.ipynb).

```python
from pathlib import Path

cache_dir = Path.home() / ".cache" / "cloudpathlib-example"
client = S3Client(local_cache_dir=cache_dir)
cached = S3Path(str(notes), client=client)
print(cached.read_text(encoding="utf-8"))
```
