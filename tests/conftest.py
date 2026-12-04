"""pytest 会话级环境隔离：

把两个 SQLite 库都指到 /tmp 下的临时目录，避免测试导入 ``app.api_server``
时在仓库内创建 ``data/``（``data/`` 虽在 .gitignore 中，仍保持工作区干净）。
必须在任何 ``app.*`` 模块导入前设置环境变量。
"""

from __future__ import annotations

import os
import tempfile

_TEST_DATA_DIR = tempfile.mkdtemp(prefix="cron-drill-pytest-", dir="/tmp")

os.environ.setdefault("DRILL_DB_DIR", _TEST_DATA_DIR)
os.environ.setdefault("DRILL_API_DB", os.path.join(_TEST_DATA_DIR, "k8s_api.db"))
os.environ.setdefault(
    "DRILL_CONTROLLER_DB", os.path.join(_TEST_DATA_DIR, "controller.db")
)
