"""查询参数契约：网址中的参数都是文本，Query 模型的整数、布尔等字段必须能从文本转换。

严格类型（strict=True）用在 Query 模型上时，"1" 会被判为类型错误，接口对任何真实请求都返回 422；
直接调用 Service 或模拟接口的测试发现不了，因此在这里逐个核对全部 Controller。
"""

import importlib
import inspect
import typing
import unittest
from collections.abc import Iterator
from pathlib import Path

from fastapi import params
from pydantic import BaseModel, Field, ValidationError

from tests.support import BACKEND

# 文本无法转成数字等属于正常校验（*_parsing）；以下错误表示根本不接受文本。
_TYPE_ERRORS = {"int_type", "bool_type", "float_type", "date_type", "decimal_type"}


def sample(annotation: object) -> tuple[str, bool]:
    """字段的一个文本取值，以及它是否必须被接受（数字枚举的合法选项写成文本）。

    Literal[20, 50] 按值比较，不会把 "20" 转成 20，同样会让接口对任何请求返回 422。
    """
    if typing.get_origin(annotation) is typing.Literal:
        option = typing.get_args(annotation)[0]
        return str(option), not isinstance(option, str)
    for part in typing.get_args(annotation):
        text, required = sample(part)
        if required:
            return text, True
    return "1", False


def query_models() -> Iterator[tuple[str, type[BaseModel]]]:
    """全部 Controller 方法中以 Query() 声明的模型（方法全名、模型）。"""
    for path in sorted((BACKEND / "src/controllers").rglob("*_controller.py")):
        module = importlib.import_module(
            ".".join(Path(path).relative_to(BACKEND).with_suffix("").parts)
        )
        for _, controller in inspect.getmembers(module, inspect.isclass):
            if controller.__module__ != module.__name__:
                continue
            for name, member in vars(controller).items():
                method = getattr(member, "__func__", member)
                if not inspect.isfunction(method):
                    continue
                hints = typing.get_type_hints(method, include_extras=True)
                for hint in hints.values():
                    if typing.get_origin(hint) is not typing.Annotated:
                        continue
                    model = hint.__origin__
                    if (
                        any(
                            isinstance(item, params.Query) for item in hint.__metadata__
                        )
                        and inspect.isclass(model)
                        and issubclass(model, BaseModel)
                    ):
                        yield f"{controller.__qualname__}.{name}", model


def refused_fields(model: type[BaseModel]) -> list[tuple[int | str, ...]]:
    """返回模型中不接受文本取值的字段；格式、范围等正常校验失败不计入。"""
    samples = {
        field: sample(info.annotation) for field, info in model.model_fields.items()
    }
    # 列表字段由 FastAPI 收集为文本列表，其余为单个文本。
    values = {
        field: [samples[field][0]]
        if "list[" in str(info.annotation)
        else samples[field][0]
        for field, info in model.model_fields.items()
    }
    try:
        model.model_validate(values)
    except ValidationError as error:
        return [
            item["loc"]
            for item in error.errors()
            if item["type"] in _TYPE_ERRORS
            or (item["type"] == "literal_error" and samples[str(item["loc"][0])][1])
        ]
    return []


class QueryContractTests(unittest.TestCase):
    def test_query_models_accept_values_as_text(self):
        for name, model in query_models():
            with self.subTest(method=name, model=model.__name__):
                self.assertEqual(refused_fields(model), [])

    def test_checker_rejects_strict_fields_and_accepts_convertible_ones(self):
        class Accepted(BaseModel):
            page: int = Field(default=1, ge=1)
            ids: list[int] = []
            enabled: bool | None = None

        class Refused(BaseModel):
            page: int = Field(default=1, strict=True)
            page_size: typing.Literal[20, 50] = 20

        self.assertEqual(refused_fields(Accepted), [])
        self.assertEqual(refused_fields(Refused), [("page",), ("page_size",)])


if __name__ == "__main__":
    unittest.main()
