"""后端 request_metrics.sqlite3 上游指标只读模块。

仅保留 Overstats-main 实际写入的 ``request_url_stats`` 表查询（上游 API 统计）。

路径探测（manual 独立链接模式）：
从 ``sqlite_db_path``（后端 match_stats.sqlite3 路径）的父目录取
``request_metrics.sqlite3``；未配置或文件不存在时返回 None，不影响核心功能。
"""

from __future__ import annotations

import sqlite3
import logging
from pathlib import Path

logger = logging.getLogger("astrbot")


class BackendMetricsReader:
    """后端 request_metrics.sqlite3 只读查询器（静态方法，按需创建/关闭连接）。"""

    @staticmethod
    def resolve_db_path(sqlite_db_path: str = "") -> Path | None:
        """从 sqlite_db_path 推导同目录下的 request_metrics.sqlite3 路径。"""
        raw = str(sqlite_db_path or "").strip()
        if not raw:
            return None
        try:
            candidate = Path(raw).expanduser().parent / "request_metrics.sqlite3"
        except Exception:
            return None
        if candidate.is_file():
            return candidate
        logger.debug(f"[backend_metrics] 未找到: {candidate}")
        return None

    @staticmethod
    def get_upstream_stats(db_path: str, limit: int = 30) -> dict:
        """读取上游接口调用量与成功率（request_url_stats 表）。"""
        path = Path(db_path)
        if not path.is_file():
            return {"items": [], "table_exists": False}

        try:
            conn = sqlite3.connect(str(path))
            conn.row_factory = sqlite3.Row
            tbl = conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='request_url_stats'"
            ).fetchone()
            if not tbl:
                conn.close()
                return {"items": [], "table_exists": False}
            rows = conn.execute(
                """SELECT url, source_type,
                          total_requests, successful_requests, failed_requests,
                          ROUND(success_rate, 4) AS success_rate,
                          updated_at
                   FROM request_url_stats
                   ORDER BY total_requests DESC
                   LIMIT ?""",
                (limit,),
            ).fetchall()
            conn.close()
            return {"items": [dict(r) for r in rows], "table_exists": True}
        except Exception as e:
            logger.warning(f"[backend_metrics] 查询 request_url_stats 失败: {e}")
            return {"items": [], "table_exists": False}
