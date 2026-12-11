"""用 SQLite 保留每个资源最近一次下载结果。"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import batched
from pathlib import Path
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, StringConstraints, TypeAdapter

type DownloadStatus = Literal["success", "failed", "skip"]
type _ResultStatus = Literal["success", "failed"]
type _Identifier = Annotated[str, StringConstraints(strict=True, strip_whitespace=True, min_length=1)]

_IDENTIFIER: TypeAdapter[str] = TypeAdapter(_Identifier)
_IDENTIFIERS: TypeAdapter[set[str]] = TypeAdapter(set[_Identifier])
_FAILURE_LIMIT: TypeAdapter[int] = TypeAdapter(Annotated[int, Field(strict=True, ge=1)])

_CREATE_TABLE = """
CREATE TABLE {table} (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    namespace TEXT NOT NULL,
    ikey TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('success', 'failed', 'skip')),
    count INTEGER NOT NULL DEFAULT 1 CHECK (count >= 1),
    fail_count INTEGER NOT NULL DEFAULT 0 CHECK (fail_count BETWEEN 0 AND count),
    msg TEXT,
    metadata TEXT NOT NULL DEFAULT '{{}}',
    updated_at TEXT NOT NULL,
    UNIQUE (namespace, ikey)
)
"""

_SELECT_KEYS = "SELECT ikey FROM download_records WHERE namespace = ?"
_SELECT_SKIP_KEYS = f"{_SELECT_KEYS} AND status IN ('success', 'skip')"
_SELECT_FAILED_KEYS = f"{_SELECT_KEYS} AND status = 'failed'"
_SELECT_EXHAUSTED_KEYS = f"{_SELECT_KEYS} AND status = 'skip'"

_SAVE_RECORD = """
INSERT INTO download_records (namespace, ikey, status, fail_count, msg, metadata, updated_at)
VALUES (
    :namespace,
    :ikey,
    CASE WHEN :status = 'failed' AND :max_failures = 1 THEN 'skip' ELSE :status END,
    CASE WHEN :status = 'failed' THEN 1 ELSE 0 END,
    :msg,
    COALESCE(:metadata, '{}'),
    :updated_at
)
ON CONFLICT (namespace, ikey) DO UPDATE SET
    status = CASE
        WHEN :status = 'failed' AND download_records.fail_count + 1 >= :max_failures THEN 'skip'
        ELSE :status
    END,
    count = download_records.count + 1,
    fail_count = CASE WHEN :status = 'failed' THEN download_records.fail_count + 1 ELSE 0 END,
    msg = excluded.msg,
    metadata = COALESCE(:metadata, download_records.metadata),
    updated_at = excluded.updated_at
"""


class _RecordUpdate(BaseModel):
    model_config = ConfigDict(strict=True, allow_inf_nan=False)

    status: _ResultStatus
    msg: str | None = None
    metadata: dict[str, JsonValue] | None = None


@dataclass(frozen=True, slots=True)
class DownloadRecord:
    """单个资源最近一次下载的快照。

    Attributes:
        id: SQLite 分配的全局自增 ID。更新记录时保留原来的 ID。
        namespace: 资源来源或标识范围。
        ikey: 在当前 namespace 内唯一的资源标识。
        status: 当前下载状态。连续失败达到上限后标记为 skip。
        count: 已记录的下载结果次数。
        fail_count: 连续失败次数，成功后归零。
        msg: 成功说明或失败原因。
        metadata: 调用方提供的可选 JSON 字段。
        updated_at: 带 UTC 时区的更新时间。
    """

    id: int
    namespace: str
    ikey: str
    status: DownloadStatus
    count: int
    fail_count: int
    msg: str | None
    metadata: dict[str, JsonValue]
    updated_at: datetime


class DownloadStore:
    """读写一个来源的下载记录，多个来源可以共用数据库文件。"""

    def __init__(self, db_path: str | Path, *, namespace: str, max_failures: int = 3) -> None:
        """初始化记录数据库，并设置连续失败的跳过上限。

        Args:
            db_path: SQLite 文件路径。相对路径在初始化时按当前目录解析。
            namespace: 资源来源。需要共同去重的调用方使用相同路径和来源。
            max_failures: 连续失败多少次后标记为 skip，默认 3 次。

        Raises:
            pydantic.ValidationError: 来源为空，或失败上限不是正整数。
            OSError: 无法创建数据库的父目录。
            sqlite3.Error: 无法打开数据库或初始化表。
        """
        self._namespace = _IDENTIFIER.validate_python(namespace)
        self._max_failures = _FAILURE_LIMIT.validate_python(max_failures)
        self._db_path = Path(db_path).expanduser().resolve()
        self._db_path.parent.mkdir(parents=True, exist_ok=True)

        with closing(self._connect()) as connection:
            # 把检查和升级放在同一事务里，多个调用方同时打开旧库时只迁移一次。
            connection.execute("BEGIN IMMEDIATE")
            columns = {row["name"] for row in connection.execute("PRAGMA table_info(download_records)")}
            if not columns:
                connection.execute(_CREATE_TABLE.format(table="download_records"))
            elif not {"ikey", "count", "fail_count"}.issubset(columns):
                _upgrade_table(connection, columns)
            connection.execute("COMMIT")

    def _connect(self) -> sqlite3.Connection:
        # 每次操作使用短连接，一条写入语句就能原子更新记录。
        connection = sqlite3.connect(self._db_path, autocommit=True)
        connection.row_factory = sqlite3.Row
        return connection

    def get(self, ikey: str) -> DownloadRecord | None:
        """读取资源的最近下载结果。

        Args:
            ikey: 来源内的资源标识。

        Returns:
            下载记录。资源还没有记录时返回 None。
        """
        identifier = _IDENTIFIER.validate_python(ikey)
        with closing(self._connect()) as connection:
            row = connection.execute(
                """SELECT id, namespace, ikey, status, count, fail_count, msg, metadata, updated_at
                FROM download_records WHERE namespace = ? AND ikey = ?""",
                (self._namespace, identifier),
            ).fetchone()

        if row is None:
            return None
        return DownloadRecord(
            id=row["id"],
            namespace=row["namespace"],
            ikey=row["ikey"],
            status=row["status"],
            count=row["count"],
            fail_count=row["fail_count"],
            msg=row["msg"],
            metadata=json.loads(row["metadata"]),
            updated_at=datetime.fromisoformat(row["updated_at"]),
        )

    def should_skip(self, ikey: str) -> bool:
        """根据数据库中的状态判断是否跳过下载。

        Args:
            ikey: 来源内的资源标识。

        Returns:
            状态为 success 或 skip 时返回 True。
        """
        identifier = _IDENTIFIER.validate_python(ikey)
        with closing(self._connect()) as connection:
            row = connection.execute(f"{_SELECT_SKIP_KEYS} AND ikey = ?", (self._namespace, identifier)).fetchone()
        return row is not None

    def get_skip_keys(self, ikeys: Iterable[str] | None = None) -> set[str]:
        """批量读取当前来源中状态为 success 或 skip 的资源标识。

        Args:
            ikeys: 要查询的资源标识，会去除首尾空白。省略或传入 None 时查询整个来源。单个字符串视为一个标识。

        Returns:
            查询时应跳过的标识集合。传入空的候选集合时返回空集合。

        Raises:
            pydantic.ValidationError: 候选标识不是字符串，或去除首尾空白后为空。
        """
        return self._get_keys(_SELECT_SKIP_KEYS, ikeys)

    def get_failed_keys(self, ikeys: Iterable[str] | None = None) -> set[str]:
        """批量读取当前来源中仍可重试的失败标识（状态为 failed）。

        传入 ikeys 可限定候选范围。省略时查询整个来源。
        """
        return self._get_keys(_SELECT_FAILED_KEYS, ikeys)

    def get_exhausted_keys(self, ikeys: Iterable[str] | None = None) -> set[str]:
        """批量读取当前来源中已达到失败上限的标识（状态为 skip）。

        传入 ikeys 可限定候选范围。省略时查询整个来源。
        """
        return self._get_keys(_SELECT_EXHAUSTED_KEYS, ikeys)

    def _get_keys(self, query: str, ikeys: Iterable[str] | None) -> set[str]:
        """执行固定的状态查询，并按需限定候选标识范围。"""
        identifiers = None
        if ikeys is not None:
            if isinstance(ikeys, str):
                ikeys = (ikeys,)
            identifiers = _IDENTIFIERS.validate_python(iter(ikeys))
            if not identifiers:
                return set()

        with closing(self._connect()) as connection:
            if identifiers is None:
                return {row["ikey"] for row in connection.execute(query, (self._namespace,))}

            # 为 namespace 留一个参数位。分批时共用同一个读取快照。
            batch_size = connection.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER) - 1
            if len(identifiers) > batch_size:
                connection.execute("BEGIN")

            matched_keys: set[str] = set()
            for batch in batched(identifiers, batch_size):
                placeholders = ", ".join("?" for _ in batch)
                rows = connection.execute(f"{query} AND ikey IN ({placeholders})", (self._namespace, *batch))
                matched_keys.update(row["ikey"] for row in rows)
            return matched_keys

    def save(
        self,
        ikey: str,
        *,
        status: _ResultStatus,
        msg: str | None = None,
        metadata: dict[str, JsonValue] | None = None,
    ) -> None:
        """记录一次下载结果，原子更新状态、次数和其他字段。

        Args:
            ikey: 来源内的资源标识。
            status: 下载结果，取 success 或 failed。达到连续失败上限时自动保存为 skip。
            msg: 当前结果的说明。省略时将旧消息清空。
            metadata: 需要保存的 JSON 对象。省略时保留已有对象，传入空字典会清空。

        Raises:
            pydantic.ValidationError: 标识、状态、消息或元数据格式不合法。
            ValueError: 元数据包含无法写入 JSON 的值。
            sqlite3.Error: 数据库写入失败。
        """
        identifier = _IDENTIFIER.validate_python(ikey)
        update = _RecordUpdate(status=status, msg=msg, metadata=metadata)
        metadata_json = None if update.metadata is None else json.dumps(update.metadata, ensure_ascii=False, allow_nan=False)
        with closing(self._connect()) as connection:
            connection.execute(
                _SAVE_RECORD,
                {
                    "namespace": self._namespace,
                    "ikey": identifier,
                    "status": update.status,
                    "max_failures": self._max_failures,
                    "msg": update.msg,
                    "metadata": metadata_json,
                    "updated_at": datetime.now(UTC).isoformat(),
                },
            )

    def delete(self, ikey: str) -> bool:
        """删除当前来源的一条记录，使资源可以重新下载。

        Args:
            ikey: 来源内的资源标识。

        Returns:
            删除了记录时返回 True，资源没有记录时返回 False。
        """
        identifier = _IDENTIFIER.validate_python(ikey)
        with closing(self._connect()) as connection:
            deleted = connection.execute(
                "DELETE FROM download_records WHERE namespace = ? AND ikey = ?",
                (self._namespace, identifier),
            ).rowcount
        return deleted > 0


def _upgrade_table(connection: sqlite3.Connection, columns: set[str]) -> None:
    """重建旧表以更新状态约束，同时保留记录和自增序列。"""
    connection.execute(_CREATE_TABLE.format(table="download_records_upgrade"))
    sequence = connection.execute("SELECT seq FROM sqlite_sequence WHERE name = 'download_records'").fetchone()
    # 旧库只有最后一次结果。缺少计数时，只能把这条结果计为一次。
    ikey = "ikey" if "ikey" in columns else '"key"'
    count = "count" if "count" in columns else "1"
    fail_count = "fail_count" if "fail_count" in columns else "CASE WHEN status = 'failed' THEN 1 ELSE 0 END"
    connection.execute(
        f"""INSERT INTO download_records_upgrade (id, namespace, ikey, status, count, fail_count, msg, metadata, updated_at)
        SELECT id, namespace, {ikey}, status, {count}, {fail_count}, msg, metadata, updated_at FROM download_records"""
    )
    connection.execute("DROP TABLE download_records")
    connection.execute("ALTER TABLE download_records_upgrade RENAME TO download_records")
    if sequence is not None:
        update = connection.execute(
            "UPDATE sqlite_sequence SET seq = MAX(seq, ?) WHERE name = 'download_records'",
            (sequence["seq"],),
        )
        if update.rowcount == 0:
            connection.execute("INSERT INTO sqlite_sequence (name, seq) VALUES ('download_records', ?)", (sequence["seq"],))
