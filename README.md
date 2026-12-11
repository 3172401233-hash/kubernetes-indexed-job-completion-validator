# Kubernetes Indexed Job Completion Validator

零第三方依赖的 Python 确定性参考运行时与对抗验收器，用于验证 Indexed Job 在
**节点故障、控制器重启、并发重试、迟到 Pod 结果、结果丢失、取消和 Finalizer 清理**
交错发生时，能否保证每个 completion index 只有一个有效执行代次、一个已确认结果和
零重复外部副作用。

它不是只写文档的设计稿：仓库包含可执行的安全状态机、故意不安全的负对照控制器、
15 个 `unittest`、75 项严格验收、8 种子混沌战役、极小内存预算压力和吞吐 SLO 门禁。
本机 `./run_checks.sh` 最近一次结果为 `15 tests OK`、`75/75 acceptance checks passed`。

> 本项目不连接真实 Kubernetes API，也不创建 Pod；它把 Job、Pod、completion index、
> 租约代次、结果提交、外部效果账本、Finalizer 和等待任务建模为可重复执行的状态机。
> 这套协议可直接映射到真实 Job 控制器的 resourceVersion CAS、Pod 状态对账、
> `batch.kubernetes.io/job-completion-index` 标签和 `batch.kubernetes.io/job-tracking`
> Finalizer。

## 快速运行

要求 Python 3.10+（当前验证环境为 Python 3.14.4），不需要安装依赖。

```bash
./run_checks.sh

# 只运行单元测试
python3 -m unittest discover -s tests -p 'test_*.py' -v

# 运行题面事故的确定性安全剧本
python3 -m indexed_job_completion_validator demo \
  --output artifacts/demo-report.json

# 完整严格验收并写 JSON 报告
python3 -m indexed_job_completion_validator acceptance \
  --strict \
  --profile standard \
  --output artifacts/indexed-job-completion-report.json

# 混沌、容量和 SLO
python3 -m indexed_job_completion_validator chaos \
  --seeds 8 --events 120 \
  --output artifacts/chaos-report.json
python3 -m indexed_job_completion_validator capacity \
  --json \
  --output artifacts/capacity-report.json
python3 -m indexed_job_completion_validator benchmark \
  --rounds 5 --iterations 2000 --real-iterations 200 \
  --output artifacts/slo-report.json

# 根目录等价入口
python3 validate.py demo
```

已生成的证据文件：

- `artifacts/indexed-job-completion-report.json`：75 项验收、canonical 轨迹、Oracle、
  容量、混沌和 SLO 全量报告。
- `artifacts/demo-report.json` / `artifacts/demo-output.txt`：题面事故安全剧本结果。
- `artifacts/chaos-report.json`：8 个种子、4350 个事件/状态操作、322 项种子检查。
- `artifacts/capacity-report.json`：四类必需状态表面的硬上限和回滚/拒绝证据。
- `artifacts/slo-report.json`：配对成本模型与真实协调器热循环数据。
- `artifacts/run-checks.log`：一键检查的完整日志。

## 题面事故与实现对应

| 题面风险 / 硬性要求 | 根因防护 | 自动证据 |
| --- | --- | --- |
| 两个 Pod 同时使用相同 completion index 成功，各自执行外部写入 | 每个 index 的认领是带 `generation`、`lease_id`、Pod UID 和节点的 CAS 租约；已有 active lease 时第二个 `launch_pod` 抛 `LeaseConflict`。外部写使用稳定 effect key，账本对同键同摘要只允许一个 backend write，重复调用返回同一 receipt 并累计 dedup | `test_concurrent_same_index_claims_have_one_winner`、`test_effect_ledger_deduplicates_concurrent_same_key`、canonical `concurrent-same-index-claim-rejected`、Oracle `single-active-generation-per-index` |
| 失败尝试反复重建并错误消费 index | 只有 `SUCCEEDED` 且结果与当前租约/效果绑定后才写入 `job.confirmed[index]` 并从 pending store 移除；失败只递增 attempt、结束旧租约、安排退避重试，不增加 confirmed count | `test_failed_attempt_does_not_consume_index`、canonical `failed-attempt-did-not-consume-index` 事件和 `primary-index-1-retry-confirmed` |
| 一个 index 已标记完成但实际结果丢失 | 禁止“先更新 Job status 再落结果”的非原子路径；完成数只从 durable `confirmed` 映射派生。重启后从权威 Pod 终态和外部效果账本重建结果，生成 `result-recovered-<pod>` 并只确认一次 | `test_restart_recovers_lost_result_from_pod_and_ledger`、canonical `lost-index-result-rebuilt-from-pod-and-ledger` |
| 旧 Pod 恢复后提交结果，Job 已 Complete，状态被重开 | Job 进入 `Complete` 后相位单调；旧 generation 的结果返回 `late-result-fenced`，不修改 `confirmed`、`resourceVersion` 或完成时间。同一赢家的重复提交按 Pod+generation 幂等处理；重启和取消尝试均不能改变终态签名 | `test_late_old_result_cannot_reopen_complete_job`、canonical `late-old-result-fenced-without-reopening-complete-job`、`restart-does-not-change-complete-terminal-state` |
| Complete 后旧延迟结果覆盖成功结果或永久卡在 Finalizer | 终态分支先比较赢家 `result_id` 或 `pod_uid+generation`；即使旧尝试使用相同 effect key，只要 generation/Pod 不同也按陈旧代次 fence。Finalizer 只在全部 index confirmed、无 active lease、陈旧 Pod 已 reap/有删除时间后移除；等待任务和清理都有 deadline | Oracle `no-finalizer-stuck-on-terminal-jobs`、`exactly-one-external-effect-*`、canonical `primary-job-complete-and-finalizer-removed` |
| 节点故障、控制器重启和并发重试导致 Pod 反复重建 | `fail_node` 递增 node epoch，fence 该节点全部租约和 Pod；`restart_controller` 递增 controller incarnation 并重放恢复逻辑；新尝试单调递增 index generation，旧 lease interval 被 Oracle 检测重叠 | canonical index 3/7 双故障剧本、`run_chaos_campaign` 5 类随机故障、Oracle lease interval 扫描 |
| 取消和重试产生重复外部副作用 | 取消按稳定 `job_uid` 和当前 pending index 清理等待任务与租约；已提交 effect 不回滚也不重复写；取消后的新 launch 被 `TerminalJobError` 拒绝；重试任务随 Job 取消从有界队列移除 | `test_cancellation_removes_retry_and_finalizer`、canonical `cancellation-removes-retries-finalizer-and-does-not-duplicate-effects` |
| 故障恢复不超过 5 秒 | 所有剧本使用确定性虚拟时钟记录 `faultAtMs -> convergedAtMs`；Oracle 强制 latency ≤ 5000ms，同时用 `time.perf_counter()` 测真实恢复代码墙钟 | canonical 最大恢复延迟 `600ms`；标准混沌最大逻辑恢复 `484ms`，真实重启恢复墙钟低于 `1ms` |
| Job 完成吞吐保持基线 75% | 固定种子配对阶段成本模型比较朴素控制器与带身份/栅栏/幂等/记账/Quorum 的安全路径；另跑真实 `JobCoordinator` 热循环作为观测 | 报告 `medianThroughputRatio=0.9237`（门禁 `>=0.75`），P99 比值约 `1.0847`；真实热循环约 6k ops/s（随机器负载变化） |
| 待完成 index、Pod 结果、Finalizer、等待任务内存都有真实上限 | 四类状态均使用同时限制条目数和估算字节的容器；超限要么拒绝并回滚 Job 创建，要么对诊断环做有界淘汰。容量测试用 `ResourceLimits.tiny()` 主动打满并验证溢出 | `test_bounded.py`、capacity 6 项检查；tiny 预算下 pending=16、pod results=64、finalizers=8、waiting tasks=32 均硬拒绝第 17/65/9/33 项 |
| 未受影响 Job 保持运行 | 每个 Job 有独立 UID、index key、effect key、Finalizer key 和等待任务；主 Job 故障/混沌期间，`job-unaffected-batch` 独立完成并移除 Finalizer | canonical `unaffected-job-remains-complete-and-isolated`；混沌每个种子都包含 neighbor Job |

## 核心协议

### 1. 身份分层

- `job_uid`：Job 的稳定身份，例如 `job-indexed-primary`；真实系统对应
  `namespace/name` 与 Job UID。
- `index`：Indexed Job 的 completion index，范围 `[0, completions)`；真实系统对应
  `batch.kubernetes.io/job-completion-index`。
- `generation`：同一 index 的执行代次，每次成功认领新尝试单调递增。
- `lease_id`：`lease-{job_uid}-index-{index}-g{generation}`，绑定 Pod UID、节点、
  controller incarnation 和认领时间。
- `effect_key`：稳定外部副作用键
  `effect:{job_uid}:index-{index}:completion`，不包含 Pod 名或 attempt 代次，因此
  同一 index 的重试不会产生新的外部效果键。

### 2. 认领与栅栏

`launch_pod` 是 index 执行权的唯一入口：

1. Job 必须处于可执行相位；Complete/Cancelled/Failed/Cancelling 拒绝新 Pod。
2. index 必须仍在 `pending_indexes` 中；已 confirmed 的 index 不能再次认领。
3. 若存在 active lease，并发或重复认领抛出 `LeaseConflict` 并记录
   `duplicate_claim_rejected`。
4. 新代次创建不可变 `Lease` 和 `PodRecord`，然后更新 index record。
5. 节点故障时，该节点上的 active lease 全部结束并 fence；控制器重启不回退已确认
   结果，只执行对账恢复。

结果提交必须同时匹配 `result.job_uid/index/pod_uid/generation` 与当前 active lease。
不匹配的结果进入 `pod_results` 审计存储，但不会修改 index 或 Job。

### 3. 外部效果幂等

`ExternalEffectLedger.apply(key, digest, writer...)` 模拟外部系统的原子幂等写入：

- 新 key：记录一个 `ExternalEffect`，`backend_writes=1`。
- 同 key 同 digest：返回已有效果，`dedup_hits += 1`，不增加后端写入。
- 同 key 不同 digest：抛出 `EffectKeyConflict`，防止同一 index 被两个不同结果覆盖。
- 真实实现中可把该 key 作为外部存储/事务的幂等令牌；若外部系统不支持，应先查询效果
  账本，再决定是否执行写操作。

### 4. 结果确认与 Job 终态

安全完成路径是：

```text
Pod Running
  -> 外部效果提交并取得 effect receipt
  -> Pod Succeeded
  -> submit_completion(Succeeded, digest, effect_key)
  -> lease/generation/effect 校验
  -> ConfirmedIndex 写入 JobRecord.confirmed[index]
  -> 从 pending_indexes 移除该 index
  -> 若全部 index confirmed，Job 相位单调变为 Complete
  -> 调度 finalizer-cleanup 等待任务
  -> 所有当前 Pod 终结或陈旧 Pod 被 fence/reap
  -> 删除 Finalizer
```

以下情况不会完成 index：

- Pod 失败：记录失败尝试和退避任务，index 仍可重试。
- 结果未知：index 进入 `Uncertain`，由 `reconcile_uncertain` 查询效果账本。
- Pod 已成功但控制器结果事件丢失：重启恢复扫描 `PodPhase.SUCCEEDED` 和效果账本，
  重建结果并确认。
- 结果缺少有效 effect：进入不确定对账，而不是伪装成功。

Job `Complete` 是单向终态。之后到达的结果只有两种安全处理：

- 同一赢家（相同 result ID，或相同 Pod UID + generation）：幂等重复，不改变状态。
- 旧代次/旧 Pod：记录 `late_result_fenced`，拒绝覆盖。

### 5. Finalizer 与等待任务

- 创建 Job 时添加 `batch.kubernetes.io/job-tracking` Finalizer 记录。
- Complete 时不立即删除 Finalizer，而是创建有 5 秒 deadline 的清理任务。
- `reconcile_finalizer` 要求全部 index confirmed、没有 active lease、没有未终结且未
  标记删除的 Pod。
- 节点故障产生的陈旧 Pod 先被 `reap_stale_pods` 标记 fence 和 deletion timestamp；
  旧 Pod 延迟恢复只进入结果栅栏，不阻止清理。
- 取消时移除该 Job 的全部等待任务，结束 active lease，取消后的清理在 Pod 终结后删除
  Finalizer，并把 Job 收敛为 `Cancelled`。

### 6. 有界内存

`AccountedMap` 和 `BoundedQueue` 同时维护条目数与估算字节数：

| 状态表面 | standard 条目上限 | standard 字节预算 | tiny 条目上限 |
| --- | ---: | ---: | ---: |
| Job | 128 | 4 MiB | 4 |
| 待完成 index（`pending_indexes`） | 4096 | 4 MiB | 16 |
| Pod | 16384 | 8 MiB | 64 |
| Pod 结果 | 32768 | 16 MiB | 64 |
| Finalizer | 8192 | 2 MiB | 8 |
| 等待任务 | 8192 | 4 MiB | 32 |
| 外部效果 | 32768 | 8 MiB | 64 |
| Trace/事件环 | 20000 | 4 MiB | 64 |

权威表面超限时抛 `MemoryLimitError`；创建 Job 中途失败会回滚已写入的 Job、Finalizer
和 index。诊断事件环超限时按最旧事件淘汰并计数 `dropped`。容量测试使用 tiny 预算验证
硬拒绝，而不是依赖“测试数据很少”。

## 目录结构

```text
indexed_job_completion_validator/
  models.py          # JobSpec/Job/Pod/Result/Lease/Finalizer/Task/Effect 模型
  limits.py          # standard/tiny 条目与字节预算、5s 恢复和 75% SLO 门禁
  bounded.py         # AccountedMap、BoundedQueue、BoundedRing
  ledger.py          # 稳定 effect key 与并发安全幂等外部效果账本
  coordinator.py     # 认领 CAS、栅栏、结果确认、Complete、取消、重启、Finalizer
  oracle.py          # 独立不变量扫描和检查结果
  legacy.py          # 故意不安全的 NaiveIndexedJobController 负对照
  canonical.py       # 题面事故确定性剧本
  chaos.py           # 多种子故障/重启/迟到/取消混沌战役
  capacity.py        # 四类内存表面硬上限压力
  performance.py     # 配对 SLO 成本模型和真实热循环
  acceptance.py      # 75 项验收聚合与 JSON 报告
  cli.py             # demo/acceptance/chaos/capacity/benchmark 命令
  timing.py          # 确定性虚拟时钟和真实墙钟辅助
tests/
  test_bounded.py
  test_contract.py
  test_acceptance.py
run_checks.sh        # compileall + unittest + strict acceptance + 摘要断言
validate.py          # 根目录 CLI 入口
```

## 验证结果摘要

- 单元测试：`15/15` 通过。
- 严格验收：`75/75` 通过，`failedChecks=0`。
- Canonical：`54` 项检查/不变量通过；Naive 负对照成功复现双写、结果丢失、终态重开和
  Finalizer 卡死。
- 混沌：`8/8` 种子通过，`4350` 个事件/操作，`322` 项种子检查，`0` 违规；最大逻辑恢复
  延迟 `484ms`。
- 容量：`6/6` 检查通过；四类必需存储均在 tiny 预算下验证第 `上限+1` 项被拒绝。
- SLO：配对吞吐比中位数 `0.9237 >= 0.75`；P99 比值约 `1.0847 <= 1.25`；真实协调器
  热循环可观测到数千 ops/s。

## 映射到真实控制器的建议

1. 用 Job UID + namespace/name + completion index 作为稳定身份，不要用 Pod 名或
   重试序号作为完成身份。
2. 认领 index 时使用 Job/status 或独立完成记录的 resourceVersion/CAS；为每次尝试维护
   单调 generation 和 fencing token。
3. Pod 结果以 API Server 中的 Pod 状态和控制器持久化的完成记录为准；控制器重启后先
   list Pod/Result，再决定是否创建替代 Pod。
4. 外部写入必须携带稳定幂等键；无法查询结果时进入显式 uncertain/reconcile，而不是把
   未知当成功或失败。
5. Job `Complete` 条件应来自全部 index 的已确认结果集合，而不是仅累加乐观 status 计数。
6. Finalizer 清理要有“当前代次 Pod 已终结或陈旧代次已 fence”的收敛条件和超时对账，
   不能无限等待已丢失节点上的旧 Pod UID。
7. 为 index、Pod result、Finalizer、等待队列和审计历史设置显式容量与背压；跨 Job 状态
   必须按 Job UID 隔离。
