# 第一步验收：固定基线 → openGauss → HTTP 查询

验收日期：2026-12-12（Asia/Shanghai）。范围为 `pilot_3_movies`，不是全量迁移或性能实验。

## 结果

- 完整读取基线文件计算 SHA256，与包内 manifest 精确一致；源数据库以只读方式使用。
- 实际运行 openGauss 6.0.0 build aee4abd5，独立容器 `amazon-movie-a-db`。
- 成功装载 3 个作品、9 个商品、328 个用户、313 个评论日期、857 条逻辑评论及其正文、859 条原始评论映射。
- 相同 payload 第二次装载报告 `already_loaded=true`，全部表数量不变。
- 实际 HTTP 服务在 `http://127.0.0.1:8001`；两类查询均与固定基线对账通过。

| 作品 | 商品版本数（ASIN） | 逻辑评论数 | 有效评分总和 |
|---|---:|---:|---:|
| Carousel | 3 | 414 | 1917 |
| White Oleander | 3 | 240 | 951 |
| Bandits | 3 | 203 | 842 |

评分均来自去重后的 canonical 评论。评分查询独立聚合事实表，版本查询独立枚举关系，避免 JOIN 扇出。

## 已运行的验证

- 5 项单元测试通过：去重/合集/UTC/精度/血缘、歧义映射拒绝、基线差异拒绝、COPY 编码、重复导出文件稳定性。
- 真实 openGauss COPY 往返验证中文、引号、换行、NULL、空字符串和字面量 `\N`。
- 真实主键冲突拒绝重复事实；真实 `a_reader` 账号无 UPDATE 权限。
- HTTP：三部电影版本数、评论数、有效评分数、评分总和逐项一致；未知电影 404、未知查询 422、SQL 注入字符串按普通 ID 处理。

报告位于 `output/baseline-lock.json`、`load-verification.json`、`database-verification.json`、`api-verification.json`、`unit-tests.xml`、`environment.json`。

## 下一阶段

完成全量模型与迁移，加入人物和类型维度，统一 A/B/C 查询协议，再实现分区、汇总和优化前后实验。当前毫秒计时仅验证接口字段，不支持对全量性能作结论。
