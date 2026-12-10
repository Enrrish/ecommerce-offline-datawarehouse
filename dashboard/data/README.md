# 看板数据

ADS 导出文件由 [Spark 批处理入口](../../scripts/spark/run.py) 生成。JSON 便于核对与独立读取，JavaScript 将相同内容写到 `window.DATA_*`，供 [看板页面](../index.html) 直接加载。

| JSON | JavaScript | 内容 |
| --- | --- | --- |
| [overview.json](overview.json) | [overview.js](overview.js) | 交易概览，含每日活跃用户、购买事件和成交金额。 |
| [funnel.json](funnel.json) | [funnel.js](funnel.js) | 行为漏斗和新老客成交统计。 |
| [retention.json](retention.json) | [retention.js](retention.js) | 按首活日期组织的多周期留存。 |
| [products.json](products.json) | [products.js](products.js) | 每日商品成交金额榜。 |
| [categories.json](categories.json) | [categories.js](categories.js) | 按业务日期和品类汇总成交。 |
| [brands.json](brands.json) | [brands.js](brands.js) | 每日品牌成交金额榜。 |
| [rfm.json](rfm.json) | [rfm.js](rfm.js) | 供看板展示的 RFM 人群统计。 |
| [meta.json](meta.json) | [meta.js](meta.js) | 报表生成时间、业务日期范围、覆盖天数和数据库名。 |
