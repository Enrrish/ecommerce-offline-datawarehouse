# DIM 用户首活日

按用户保存已入仓历史中的最早活跃日期，供 DWS 用户日表、ADS 留存和 RFM 共用。

| 文件或子目录 | 用途 |
| --- | --- |
| [dim_ddl.sql](dim_ddl.sql) | 创建 `dim_user_first_active`，每个用户一行，使用 ORC 存储。 |
| [dim_user_first_active.sql](dim_user_first_active.sql) | 从已装载的 DWD 按非空 `user_id` 计算 `MIN(dt)`，覆盖写入首活维表并检查日期范围与人数。 |
