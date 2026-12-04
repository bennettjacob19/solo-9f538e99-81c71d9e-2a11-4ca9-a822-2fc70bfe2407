"""K8s 风格 ``labelSelector`` 解析与 SQL 下推。

本次优化把列表接口的标签筛选从“读出命名空间全部 Job 完整清单后在
Python 里逐条比对”改为“把标签谓词下推到 SQLite，只反序列化命中行的
完整清单”。选择器语法（逗号并列 = AND，所有条件必须由同一个 Job 满足）：

* 等值：``key=value`` 与 ``key==value``；
* 不等值：``key!=value``（与 K8s equality-based 语义一致：键缺失时按
  空串参与比较）；
* 标签存在：``key``；
* 标签不存在：``!key``；
* 多个子句用逗号并列，例如
  ``drill/schedule=new-york-daily-0130,drill/fold=1``。

标签存放在 Job 清单 JSON 的 ``metadata.labels`` 中，因此 SQL 谓词直接对
同一行的 ``manifest`` 列做 ``json_extract``——标签判定与返回的完整清单
来自同一条已提交记录（同一 SQL 语句、同一快照），不存在“标签来自新状态、
清单来自旧状态”的错位。

解析结果同时提供 :meth:`LabelRequirement.matches_labels` 纯 Python 参考
匹配，用于单元测试交叉校验，以及极旧 SQLite 缺少 JSON1 时的降级路径。
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

# 标签键允许的字符：K8s label key 的 name 段（字母数字/``-``/``_``/``.``）
# 与可选前缀（DNS 子域，含 ``.``）及分隔符 ``/``。演练实际使用
# ``drill/slot-uid``、``app.kubernetes.io/name`` 这类键。
_KEY_RE = re.compile(r"^[A-Za-z0-9_./-]+$")

# 一个“键 + 可选操作符 + 值”子句；键字符类不含 ``=``/``!``，
# 因而操作符一定在键之后第一次出现的位置。
_CLAUSE_RE = re.compile(
    r"^\s*([A-Za-z0-9_./-]+?)\s*(?:(==|!=|=)\s*(.*?)\s*)?$"
)
_NOT_EXISTS_RE = re.compile(r"^\s*!\s*([A-Za-z0-9_./-]+)\s*$")

OP_EQ = "eq"
OP_NEQ = "neq"
OP_EXISTS = "exists"
OP_NOT_EXISTS = "not_exists"


class LabelSelectorError(ValueError):
    """labelSelector 语法无法解析（API 层映射为 400 BadRequest）。"""


@dataclass(frozen=True)
class LabelRequirement:
    """单个标签条件。"""

    key: str
    operator: str
    value: str | None = None

    # --------------------------------------------------------- Python 参考
    def matches_labels(self, labels: dict[str, Any] | None) -> bool:
        labels = labels or {}
        if self.operator == OP_EQ:
            return labels.get(self.key) == self.value
        if self.operator == OP_NEQ:
            # 与 K8s labels.Requirement(NotEquals).Matches 一致：
            # 键缺失时 labels.Get 返回 ""。
            return str(labels.get(self.key, "")) != (self.value or "")
        if self.operator == OP_EXISTS:
            return self.key in labels
        if self.operator == OP_NOT_EXISTS:
            return self.key not in labels
        raise LabelSelectorError(f"未知选择器操作符: {self.operator!r}")

    # ------------------------------------------------------------ SQL 下推
    def json_path(self) -> str:
        """构造 SQLite JSON 路径；键段用双引号包裹以支持 ``.``/``/``。

        路径整体作为绑定参数传给 ``json_extract``，不拼进 SQL 文本，
        因此不存在注入面。
        """
        escaped = self.key.replace('"', '\\"')
        return f'$.metadata.labels."{escaped}"'

    def sql_predicate(self, manifest_column: str = "manifest") -> tuple[str, list[Any]]:
        """返回 ``(SQL 片段, 绑定参数)``；片段只引用给定 manifest 列。"""
        path = self.json_path()
        je = f"json_extract({manifest_column}, ?)"
        if self.operator == OP_EQ:
            return f"{je} = ?", [path, self.value]
        if self.operator == OP_NEQ:
            return f"COALESCE({je}, '') != ?", [path, self.value or ""]
        if self.operator == OP_EXISTS:
            return f"{je} IS NOT NULL", [path]
        if self.operator == OP_NOT_EXISTS:
            return f"{je} IS NULL", [path]
        raise LabelSelectorError(f"未知选择器操作符: {self.operator!r}")


def _validate_key(key: str, raw_clause: str) -> str:
    if not key or not _KEY_RE.match(key):
        raise LabelSelectorError(
            f"非法标签键 {key!r}（子句 {raw_clause!r}）："
            "键只能包含字母、数字、'_'、'.'、'-'、'/'，且须以字母或数字开头/结尾"
        )
    return key


def parse_clause(clause: str) -> LabelRequirement:
    """解析单个逗号子句。"""
    raw = clause.strip()
    if not raw:
        raise LabelSelectorError("空的标签选择器子句")

    not_match = _NOT_EXISTS_RE.match(raw)
    if not_match:
        key = _validate_key(not_match.group(1), raw)
        return LabelRequirement(key=key, operator=OP_NOT_EXISTS)

    match = _CLAUSE_RE.match(raw)
    if not match:
        raise LabelSelectorError(f"无法解析标签选择器子句 {raw!r}")

    key = _validate_key(match.group(1), raw)
    operator = match.group(2)
    if operator is None:
        # 没有操作符：裸键 = 存在性要求
        return LabelRequirement(key=key, operator=OP_EXISTS)

    value = match.group(3) or ""
    if operator == "==" or operator == "=":
        return LabelRequirement(key=key, operator=OP_EQ, value=value)
    if operator == "!=":
        return LabelRequirement(key=key, operator=OP_NEQ, value=value)
    raise LabelSelectorError(f"不支持的操作符 {operator!r}（子句 {raw!r}）")  # pragma: no cover


def parse_selector(selector: str | None) -> list[LabelRequirement]:
    """把整个 labelSelector 解析为条件列表（逗号并列，AND）。

    ``None``/空串返回空列表（表示无筛选，沿用旧行为）。
    """
    if selector is None:
        return []
    text = selector.strip()
    if not text:
        return []
    requirements: list[LabelRequirement] = []
    for clause in text.split(","):
        if not clause.strip():
            # 容忍首尾/连续逗号产生的空子句（与旧实现一致）
            continue
        requirements.append(parse_clause(clause))
    if not requirements:
        raise LabelSelectorError(f"labelSelector 没有有效条件: {selector!r}")
    return requirements


def selector_matches(selector: str | list[LabelRequirement],
                     labels: dict[str, Any] | None) -> bool:
    """纯 Python 参考判定：所有条件须由同一个 Job 的标签同时满足。"""
    reqs = parse_selector(selector) if isinstance(selector, str) else selector
    return all(r.matches_labels(labels) for r in reqs)


def build_sql_where(requirements: list[LabelRequirement],
                    manifest_column: str = "manifest") -> tuple[str, list[Any]]:
    """把条件列表翻译成 `` AND ...`` 形式的 WHERE 片段与参数。

    无条件时返回 ``("", [])``。
    """
    if not requirements:
        return "", []
    fragments: list[str] = []
    params: list[Any] = []
    for req in requirements:
        fragment, req_params = req.sql_predicate(manifest_column)
        fragments.append(f"({fragment})")
        params.extend(req_params)
    return " AND " + " AND ".join(fragments), params
