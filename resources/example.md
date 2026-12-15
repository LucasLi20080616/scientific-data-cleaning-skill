# 最小调用示例（示意）

> ⚠️ 本节输出全部为**示意示例**，用于说明接口与完整使用流程，**不是任何正式案例的结果**。
> 示例输入即 `resources/sample_dirty.csv`（脱敏样例，可直接运行）。

## 输入

`sample_dirty.csv`（脱敏脏数据，含各类注入故障）：

```csv
sample_id,time,conc_mgL,recovery_pct
S01,2024-01-01,1.25,98.5
S02,2024-01-01,-999,95
S03,2024-01-01,<LOD,88.2%
s01 ,2024-01-01,"1,234.5",99
S04,2024-01-01,(12.3),87
S05,2024-01-01,0,92
S06,2024-01-01,12.3±1.2,90
S07,2024-01-01,１２.5,89
```

`rules.example.json`：字段级规则（主键 `sample_id`；`conc_mgL` 数值、单位 mg/L、上下限 0~100、缺失映射 `-999→missing`/`<LOD→below_lod`、0 有效；`recovery_pct` 数值、单位 %）。

## 调用方式

```bash
python resources/clean_pipeline.py \
  --data resources/sample_dirty.csv \
  --rules resources/rules.example.json \
  --out work/out --seed 0
```

## 示意输出

`cleaned_data.csv`（数值可解析，缺失类别由状态列保留）：

| sample_id | time | conc_mgL | recovery_pct | conc_mgL_status | conc_mgL_outlier |
|---|---|---|---|---|---|
| S01 | 2024-01-01 | 1.25 | 98.5 | present | 0 |
| S02 | 2024-01-01 | (空) | 95.0 | missing | 0 |
| S03 | 2024-01-01 | (空) | 0.882 | below_lod | 0 |
| s01 | 2024-01-01 | 1234.5 | 99.0 | present | 1 |
| S04 | 2024-01-01 | -12.3 | 87.0 | present | 1 |
| S05 | 2024-01-01 | 0.0 | 92.0 | zero | 0 |
| S06 | 2024-01-01 | 12.3 | 90.0 | present | 0 |
| S07 | 2024-01-01 | 12.5 | 89.0 | present | 0 |

说明（逐条对应注入故障）：
- `-999` → `missing`（录入缺失），不填补；
- `<LOD` → `below_lod`（低于检出限），不填补，与真值 0 区分；
- `"1,234.5"` → 1234.5（千分位去除），但超出上限 100，标记 `outlier=1`；
- `(12.3)` → -12.3（括号负数），低于下限 0，标记 `outlier=1`；
- `0` → `zero`（真值 0）；
- `12.3±1.2` → 12.3（取主值，误差项按工单另存）；
- `１２.5` → 12.5（全角转半角）；
- `88.2%` → 0.882（百分号转小数）；
- `S01` 与 `s01 `（尾随空格）识别为同一近似重复组。

`audit.jsonl`（示意，一行一条，保留原值与规则）：

```json
{"column":"conc_mgL","row_index":1,"original_value":"-999","action":"mark_missing","rule":"dictionary","reason":"缺失类别=missing，不填补"}
{"column":"conc_mgL","row_index":2,"original_value":"<LOD","action":"mark_missing","rule":"dictionary","reason":"缺失类别=below_lod，不填补"}
```

## 接口小结

- 输入：`--data`（表）、`--rules`（字段级规则 JSON）、`--out`（输出目录）、`--seed`（可复现）。
- 输出：`cleaned_data.csv`、`audit.jsonl`、`quality_report.md`、`rules_snapshot.json`、`raw_snapshot.csv`。
- 完成标准：清洗结果与数据字典/规则/工单一致，报告数字可被结果表复算。
