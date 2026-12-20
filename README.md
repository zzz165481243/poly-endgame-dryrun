# Polymarket 铁规则尾盘扫货监控 + 0资金模拟盘

专为小资金（默认 **1,000 人民币 ≈ $140 USDC**）设计的 **0 本金空跑验证工具**。在真金白银充值前，先跑 3–7 天模拟盘，用真实订单簿深度与官方结算数据验证：
- 每天真实能扫到几笔可成交机会
- 扣完 Taker 动态手续费后的净收益（同时对比 Maker 0 费收益）
- 历史胜率是否接近 100%（有没有踩到结算规则雷）

## 内置 4 道防踩雷风控

1. **UMA 争议黑名单**：自动拦截所有 `umaResolutionStatuses` 含 `disputed` 的盘口。
2. **直播盘隔离**：自动识别体育 `live=True` 且 `ended!=True` 的进行中赛事，严防把“第三节领先 20 分”误当成“已完赛尾盘”。
3. **高危政治/主观条款过滤**：自动屏蔽战争、言论、选举、模糊裁定词（`consensus of credible`、`sole discretion` 等），只放行官方体育比分、交易所喂价、气象与官方宏观数据。
4. **CLOB 真实卖盘深度 + 动态费率核算**：绝不轻信 Gamma 中间价，直接拉取 CLOB 卖盘计算 `$140` 真实吃单均价（VWAP），并按官方 `feeSchedule` 扣除 Taker 手续费。

## 快速上手（0 资金、免 API Key）

默认模式**只扫描并记录「已完赛 / 已过截止时间」的真正尾盘**（不会把尚未到期的末日期权赌盘混进模拟盘）。

```powershell
# 1. 单次扫描「真·已结束尾盘」并写入 0 资金模拟盘 paper_trades.db
python d:\Downloads\套利\poly-endgame-scanner\scanner.py --budget 140 --record --show-rules

# 2. 隔几小时/隔天自动回查官方结算结果，输出模拟盘胜率与实赚金额
python d:\Downloads\套利\poly-endgame-scanner\scanner.py --settle

# 3. 24小时挂机空跑（每 10 分钟自动扫描 + 记账 + 结算）
python d:\Downloads\套利\poly-endgame-scanner\scanner.py --budget 140 --loop 600

# 4. 如需顺带观察尚未到期的临期高胜率盘（仅观察，不入模拟盘）
python d:\Downloads\套利\poly-endgame-scanner\scanner.py --budget 140 --include-near
```

## 什么条件下才值得充 1,000 元真跑？

空跑 **5–7 天** 后执行 `--settle`，同时满足以下 3 条再考虑真金白银入场：
1. 累计已结算模拟单 **≥ 15 笔**，且 **0 笔翻车（胜率 100%）**；
2. 扣费后单笔平均净收益率 **≥ 0.8%–1.5%**，周转效率折算月化收益能让你接受；
3. 每一笔准备真下的单子，实盘前仍需花 10 秒点开 `url` 人工瞄一眼官方比赛/数据是否已最终落定（防极端取消/改判）。
