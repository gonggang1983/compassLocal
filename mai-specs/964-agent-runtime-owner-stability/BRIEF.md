# 964: Compass Agent 运行时所有权稳定性

| 项         | 值         |
| ---------- | ---------- |
| Phase      | done     |
| Profile    | standard   |
| 优先级     | P1         |
| 负责人     | gonggang   |
| 目标日期   | 待填       |
| 涉及子系统 | apps/agent |

## 一句话描述

修复 PostgreSQL 所有权获取、心跳和停机释放的连接生命周期，保障依赖恢复后可重新领取运行任务。

## 背景

静态诊断发现异常锁查询可跳过连接关闭，停机解锁失败可跳过连接回收，取消维护任务时后台所有权 SQL 仍可能访问连接。

## 关键决策

- 完整 SDD：PRD → 技术设计与评审 → 业务测试计划 → 实现 → 代码评审 → 实际验收。
- 改动范围仅 Agent 所有权连接和生命周期；不调整公开契约、表结构或 Run 恢复规则。

## 上下文索引

- [素材索引](context/_INDEX.md)
- [PRD（需求与 AC 唯一维护源）](spec/PRD.md)
- [技术方案与实施任务](design/TECH_DESIGN.md)
- [方案评审与复评](review/design_review.md)
- [业务测试计划](test/TEST_PLAN.md)
- [代码评审](review/code_review.md)
- [实施与验证记录](IMPLEMENTATION.md)
- [作业二：第 23 课指定基线评测](test/evaluation/REPORT.md) · [独立作业分支](https://github.com/gonggang1983/compassLocal/tree/assignment-2-feature-964-lesson23/assignment-2/feature-964) · [GitHub Pages 单入口](https://gonggang1983.github.io/compassLocal/)
