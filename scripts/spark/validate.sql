WITH product_daily AS (
    SELECT dt, SUM(total_gmv) AS gmv, SUM(purchase_cnt) AS orders
    FROM dws_product_action_day GROUP BY dt
), category_daily AS (
    SELECT dt, SUM(total_gmv) AS gmv
    FROM ads_category_sales_day GROUP BY dt
), user_daily AS (
    SELECT dt, SUM(total_gmv) AS gmv, SUM(purchase_cnt) AS orders
    FROM dws_user_action_day GROUP BY dt
)
SELECT o.dt, '日订单数或 GMV 不一致' AS issue
FROM ads_trade_overview_day o
LEFT JOIN product_daily p ON o.dt = p.dt
LEFT JOIN category_daily c ON o.dt = c.dt
LEFT JOIN user_daily u ON o.dt = u.dt
WHERE NOT (o.total_gmv <=> p.gmv AND o.total_gmv <=> c.gmv AND o.total_gmv <=> u.gmv
           AND o.purchase_pv <=> p.orders AND o.purchase_pv <=> u.orders)
UNION ALL
SELECT dt, '新老客支付人数不一致'
FROM ads_user_funnel_day WHERE new_pay_users + old_pay_users <> pay_users
UNION ALL
SELECT COALESCE(o.dt, f.dt), '漏斗与交易概览日期或人数不一致'
FROM ads_trade_overview_day o
FULL OUTER JOIN (
    SELECT dt, COUNT(*) AS n, MAX(active_users) AS active_users, MAX(pay_users) AS pay_users
    FROM ads_user_funnel_day GROUP BY dt
) f ON o.dt = f.dt
WHERE o.dt IS NULL OR f.dt IS NULL OR f.n <> 1
      OR NOT (f.active_users <=> o.active_users AND f.pay_users <=> o.pay_users);

SELECT 'RFM 与首活日维表用户数不一致' AS issue
WHERE (SELECT COUNT(*) FROM ads_user_value_rfm) <> (SELECT COUNT(*) FROM dim_user_first_active);
