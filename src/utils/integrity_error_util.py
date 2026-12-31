"""识别数据库完整性错误中的指定唯一约束冲突，供保存点内并发创建的回退判断共用。"""

from sqlalchemy.exc import IntegrityError

# PostgreSQL 唯一约束冲突的 SQLSTATE。
_UNIQUE_VIOLATION = "23505"


class IntegrityErrorUtil:
    """无状态判断；只有指定约束或唯一索引的冲突才视为并发已创建，其他完整性错误须原样传播。"""

    @staticmethod
    def is_unique_violation(error: IntegrityError, *, constraint: str) -> bool:
        """错误为 constraint（约束或唯一索引名）的唯一冲突时返回 True。

        外键、非空、检查约束及其他唯一约束的失败都返回 False，避免把数据错误误判为并发冲突。
        依赖 psycopg 异常提供的 sqlstate 与 diag.constraint_name。
        """
        orig = error.orig
        return (
            getattr(orig, "sqlstate", None) == _UNIQUE_VIOLATION
            and getattr(getattr(orig, "diag", None), "constraint_name", None)
            == constraint
        )
