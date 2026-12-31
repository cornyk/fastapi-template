"""完整性错误识别：只有指定约束的唯一冲突才视为并发已创建。"""

import unittest
from types import SimpleNamespace

from sqlalchemy.exc import IntegrityError

from src.utils.integrity_error_util import IntegrityErrorUtil


def error(*, sqlstate, constraint):
    original = Exception("fixture")
    original.sqlstate = sqlstate
    original.diag = SimpleNamespace(constraint_name=constraint)
    return IntegrityError("fixture", {}, original)


class IntegrityErrorUtilTests(unittest.TestCase):
    def test_only_the_named_unique_constraint_matches(self):
        check = IntegrityErrorUtil.is_unique_violation
        self.assertTrue(
            check(error(sqlstate="23505", constraint="uq_a"), constraint="uq_a")
        )
        for other in (
            # 其他唯一约束、外键、非空与检查约束都不是本次并发首建的冲突。
            error(sqlstate="23505", constraint="uq_b"),
            error(sqlstate="23503", constraint="uq_a"),
            error(sqlstate="23502", constraint=None),
            error(sqlstate="23514", constraint="ck_a"),
        ):
            self.assertFalse(check(other, constraint="uq_a"))
        bare = IntegrityError("fixture", {}, Exception("no diagnostics"))
        self.assertFalse(check(bare, constraint="uq_a"))
