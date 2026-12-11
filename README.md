# download-records

用 SQLite 保存资源的下载结果，跳过已成功或已达到失败上限的资源。需要 Python 3.13 或更高版本。

## 安装

发布到 PyPI 后，可在调用方的项目目录中安装。

```powershell
uv add download-records
```

## 使用示例

资源列表 `assets` 和下载函数 `download` 由调用方提供。示例中每批的资源 ID 唯一。先把 ID 转成字符串，再批量查出应跳过的资源。已有的字符串 ID 会保留前导零，例如 `"0042"`。

```python
from download_records import DownloadStore

store = DownloadStore("downloads.sqlite3", namespace="release-assets", max_failures=3)

asset_batch = [(str(asset["id"]).strip(), asset) for asset in assets]
skip_keys = store.get_skip_keys(ikey for ikey, _ in asset_batch)

for ikey, asset in asset_batch:
    if ikey in skip_keys:
        continue

    try:
        download(asset)
    except OSError as error:
        store.save(ikey=ikey, status="failed", msg=str(error))
    else:
        store.save(
            ikey=ikey,
            status="success",
            msg="下载完成",
            metadata={"filename": asset["filename"]},
        )
```

### 单独测试失败资源

`get_failed_keys()` 返回尚可重试的资源 ID（`failed`）。`get_exhausted_keys()` 返回已达到失败上限的资源 ID（`skip`）。两个方法都返回当前 `namespace` 的 ID 集合，也可以传入候选 ID 限定查询范围。

把两类 ID 合并，就可以从 `assets` 中选出要测试的资源。

```python
failure_keys = store.get_failed_keys() | store.get_exhausted_keys()
failed_assets = [asset for asset in assets if str(asset["id"]).strip() in failure_keys]
```

## 记录规则

- 第一次初始化时会创建 SQLite 文件和记录表。
- 同一 `(namespace, ikey)` 只保留一条记录，更新时保留自增 `id`。不同项目可指定同一个数据库路径，用 `namespace` 区分来源。
- `save()` 接收实际下载结果 `success` 或 `failed`。每保存一次，`count` 加一，首次保存为 `1`。`fail_count` 记录连续失败次数，成功后清零。
- `max_failures` 默认是 `3`，可设为其他正整数。连续失败达到上限时，该次记录的状态变为 `skip`，并保存最后一次失败的 `msg`。`should_skip()` 对 `success` 和 `skip` 返回 `True`。
- `get_skip_keys()` 一次取出当前 `namespace` 中所有应跳过的资源 ID，返回 `set[str]`。传入 `get_skip_keys(ikeys)` 可限定候选范围。集合反映查询时的状态。
- `msg` 可保存成功或失败信息，省略时清空旧消息。
- `metadata` 保存可变字段。省略时保留现有内容，传入字典时整体替换，传入 `{}` 时清空。
- `get(ikey=...)` 用于读取完整记录，资源还没有记录时返回 `None`。
- `delete(ikey=...)` 删除当前 `namespace` 中的记录，返回是否删到了记录。删除后可重新尝试下载，下一次保存会分配新的 `id` 并重新计数。

初始化旧库时会保留已有记录、自增 ID 和元数据，并将旧的 `key` 列改名为 `ikey`。首次补充计数字段时，已有记录的 `count` 为 `1`。原状态为 `failed` 的记录其 `fail_count` 为 `1`，其余为 `0`。
