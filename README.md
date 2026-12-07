# logobj · 日志结构对象库：索引代际发布与引用确认协议

一个仅依赖 **Python 3.11 标准库**的日志结构（log-structured）对象库原型，重点实现
**后台合并换索引** 场景下的一套 **索引代际发布 + 引用确认（ACK）协议**，并附带
确定性故障演练与自动化测试，正面回答两个安全性问题：

1. **快副本会不会拿到下一代索引却找不到对象？** —— 不会。新代索引在副本侧只是
   `pending`，必须把该代 `refs` 引用闭包中的全部段拉到本地、`size + sha256`
   校验通过并原子落盘后，才原子切换本地 `CURRENT` 并回 ACK；切换前读请求一直由
   旧代索引 + 本地旧段服务。
2. **慢副本会不会永远挡住旧段回收？** —— 不会。每次合并换代建立一个带宽限截止
   时间的 `RetentionHold`：所有副本确认越过后继代则**引用归零、提前回收**（快路径）；
   宽限到期则**无条件回收**（有界兜底）。迟到的旧代 ACK 只作观测记录，不重新钉段、
   不延长宽限、不回滚发布。

题目要求的三个故障主题均有可运行、可断言的演示与测试：**复制落后、晚回报、索引文件只写一半**，
并在输出中显式展示**恢复选择**（增量链 vs 压缩快照）与**各代保留空间**。

---

## 1. 快速开始

```bash
# 环境：Python 3.11+，无第三方依赖（不需要 pip install / pytest）

# 六幕全场景中文演练（37 项断言），产物写入 ./.demo-run/
python3 demo.py

# 一键自检：编译 + 22 个 unittest + 完整演示
bash run_checks.sh

# 只跑测试
python3 -m unittest discover -s tests -v

# 演示也可以指定产物目录
python3 demo.py /tmp/logobj-demo
```

最近一次完整运行的实测结果：

- `python3 demo.py` → 退出码 `0`，**共 37 项断言，通过 37 项**；
- `python3 -m unittest discover -s tests` → **22 tests OK**（多次重复运行稳定）；
- 演示与测试共用同一个剧本 `logobj/scenario.py`，因此测试自动守护演示中的全部不变量
  （`tests/test_scenario.py` 还校验两次运行的检查项完全一致，即确定性）。

---

## 2. 代码地图

| 路径 | 职责 |
| --- | --- |
| `logobj/framing.py` | 段帧二进制格式（magic + 大端头 + CRC32）、整段扫描、`sha256`、临时文件 + fsync + `os.replace` 的原子写、目录 fsync |
| `logobj/segments.py` | `SegmentWriter`（只追加、封段 fsync + 扫尾）、`SegmentMeta`、`SegmentCatalog`（`catalog.json` 持久化 + 磁盘扫描重建）、段三态 `active/retired/deleted` |
| `logobj/index.py` | `IndexGeneration`（canonical JSON + `@lobj-sha256:` 校验尾）、`SegmentRef/RetiredRef`、`CURRENT` 指针、代际扫描、崩溃恢复选择、半写注入器 |
| `logobj/store.py` | `ObjectStore`：`put/delete`（tombstone）、按大小自动滚段、`seal_active`、`compact`（按 key 取最大 seq 去重合并、重映射索引、退役旧段、发代）、`publish_generation`、`segment_bytes/reclaim_segment`、闭包校验、`rebuild_index_from_segments`、`recover_store` |
| `logobj/space.py` | 按**引入代际**归集段字节的空间快照与中文各代表格渲染、`ReclaimEvent` |
| `logobj/protocol.py` | 协议核心：`Clock`、消息/作业/`Ack`、`Coordinator`（保留持有与双触发回收、晚 ACK）、`CatchupPlanner`（段号空缺裁决 + chain/delta/snapshot 路线）、`SimNetwork`（可滞留/扣 ACK/单次字节损坏/流量计量）、`Replica`（闭包门禁状态机）、`Cluster` 门面 |
| `logobj/scenario.py` | 六幕确定性剧本 `run_demo()`，被 `demo.py` 与 `tests/test_scenario.py` 共用 |
| `demo.py` | 演示入口（中文报告，退出码反映断言成败） |
| `run_checks.sh` | 编译 + 测试 + 演示一键自检 |
| `tests/test_framing_index.py` | 帧/CRC/半帧、索引编解码与校验尾、恢复选择（8 项） |
| `tests/test_store.py` | 读写删封段、自动滚段、子集合并保留集外新版本、两级合并链、半写索引回退重建、CURRENT 与索引文件不一致（6 项） |
| `tests/test_protocol.py` | 闭包门禁期间旧代继续服务、损坏段哈希失败重试、全确认提前回收、宽限兜底 + 晚 ACK、**链执行中撞回收→运行时降级快照**、副本重启从盘恢复（6 项） |
| `tests/test_scenario.py` | 完整剧本回归 + 跨运行确定性（2 项） |

---

## 3. 存储模型与磁盘布局

### 3.1 段（Segment）

段是只追加、封段后不可变的日志文件，文件名 `seg-000001.seg` …。数据段（`kind=data`）
与后台合并产出的压缩段（`kind=compact`）**共用同一个单调段编号空间**。

每一帧的 wire 格式（大端，见 `framing.py` 模块 docstring）：

```
MAGIC(8)=b"LOBJSEG1" | FLAGS(1, bit0=tombstone) | SEQ(u64) | KEYLEN(u16)
| VALLEN(u32) | KEY | VALUE | CRC32(4, 覆盖 FLAGS..VALUE)
```

- 写入每条记录后 `flush`，`seal()` 时 `fsync` 文件并立即整段扫描：若尾部不是完整帧
  （半写/损坏），封段直接失败，不会把坏段登记进 catalog。
- 扫描器遇到首个坏位置即停止，但**此前的完整帧仍可解析**（`SegmentScan.records/clean/torn_offset`），
  这是段级半写可检测、可部分恢复的基础。
- 读路径按索引给出的 `(offset, length)` 定位单帧并复验 CRC。

### 3.2 Catalog 与段生命周期

`catalog.json` 是段编号 → `SegmentMeta`（id、kind、file、size、sha256、seq 范围、
state、`superseded_by`、`introduced_gen`、删除时间/原因）的原子持久目录；catalog 丢失时
可从 `seg-*.seg` 扫描重建。段三态：

```
active   被当前/历史代际引用，文件在盘
retired  已被某个压缩段取代；保留窗口内文件仍在盘（仍可能被慢副本的旧代闭包需要）
deleted  保留触发回收后：文件 unlink，catalog 标记 deleted（编号空缺的权威解释之一）
```

### 3.3 索引代际（Index Generation）

每次 `publish_generation()` 产生一个不可变代际文件 `index-gen-00000N.json`：

- payload 是 canonical JSON（`sort_keys=True`、无多余空白），包含 `format=lobj-index-gen/1`、
  `gen/created_at/max_seq/parent`、全部 `entries`（键的 hex、seq、`seg/off/len`）、
  **`refs`（本代读取所需的完整引用闭包：每个段的 id/kind/size/sha256）**、
  **`retired`（旧段 id → 取代它的压缩段 id 映射）**；
- 文件尾部追加 `\n@lobj-sha256:<payload sha256 hex>\n`。解码时先定位校验尾、常量时间比较
  摘要，再解析 JSON 并校验 format/gen；任何不符一律 `IndexCorrupt`。截断到 40% 的半写文件
  因缺少/不匹配校验尾必然被拒。
- `index/CURRENT` 是一个独立的原子 JSON 指针（`gen/file/sha256/updated_at`），
  **它的原子切换才是发布点**。

一个主端根目录的布局：

```
<root>/
  catalog.json                  # 段元数据与 next_segment_id
  segments/seg-000001.seg ...  # 数据段 / 压缩段（同一编号空间）
  index/index-gen-000001.json   # 不可变代际（带校验尾）
  index/CURRENT                 # 原子发布指针
  quarantine/                   # 恢复时隔离的坏索引、遗留 tmp（各附 .reason.txt）
```

副本有同构的本地根目录 `replicas/<rid>/{segments,index}`，其 `CURRENT` 是副本自己的
安装点，与主端发布点相互独立。

---

## 4. 协议设计

### 4.1 主端发布流水线（崩溃安全顺序）

`ObjectStore.publish_generation()` 与 `compact()` 严格按以下顺序推进：

1. 所有被引用段已 `seal()`：帧完整扫描通过、`fsync`、元数据（size/sha256）登记 catalog；
2. 构造代际（entries + refs 闭包 + 全量 retired 映射），`IndexGeneration.save_atomic()`
   经 **同目录临时文件 → flush → fsync → `os.replace` → 目录 fsync** 落为
   `index-gen-00000N.json`；
3. `publish_current()` 用同样的原子写切换 `CURRENT` —— 代际此刻才对读者可见；
4. 保存 catalog。

因此正常运行中不存在“索引文件写一半被读到”的窗口；`CURRENT` 要么指旧代、要么指完整新代。
崩溃发生在步骤 2/3 之间时，会留下“完整但未被 CURRENT 指向的新代文件”或“原子写遗留 tmp”，
由恢复扫描处理（见 4.6）。

后台合并 `compact(ids)`：封活动段 → 扫描输入段并按 `(key, max seq)` 去重（tombstone 保留，
保证后续合并语义正确）→ 按 key 排序写确定性的 compact 段（分配**新的单调段号**）→
把内存索引图中落在输入段上的活条目重映射到新段的 `(offset,length)` → 旧段置
`retired` 并记 `superseded_by=compact_id` → 发布新一代。演示中
`[2,3,4]（1416 B）→ C6（1298 B）`、`[1,5,6,7]（2596 B）→ C8（2006 B）` 两轮合并
都真实发生并可在空间账中核对。

### 4.2 引用闭包门禁：快副本绝不“索引先于对象”（安全目标 1）

副本状态机（`protocol.Replica`）把“收到索引”和“安装代际”严格分开：

```
Announce(gen) ──► desired_gen = gen
      │
      ▼
CatchupPlanner.plan() 选择路线并生成 stages
      │
      ▼
请求并接收 IndexMsg ──► decode（校验尾+gen）──► 原子写入本地 index-gen-*.json
      │                                            └─ 仅当该索引正是当前 stage：pending_index = g
      ▼
按 pending_index.refs 逐个请求缺失段
      │  每段到达：sha256(bytes) 与 size 对 ref 比对
      │   ├─ 不符：记 segment_bad_hash，不写盘，下一轮重新请求（演示注入 1 次字节翻转）
      │   └─ 相符：atomic_write_bytes 落盘后再对文件算一次 sha256（防写坏），加入 have
      ▼
闭包无缺失 ──► _install_stage()：再次逐 ref 检查 have（最后一道闸）
      │          原子写本地 CURRENT（本地发布点）
      │          active_gen/active 切换 ──► 此后 get() 才走新代索引
      │          net.post_ack(Ack(rid, gen, sorted(have), ts))
      ▼
事件 installed（★ 原子切换本地 CURRENT -> genN）
```

关键性质：

- **切换前** `self.active` 仍指旧代，`Replica.get()` 继续用旧代索引读本地旧段；
  新索引即使已落盘也只是 `pending_index`，不参与读路径。测试
  `test_pending_generation_keeps_serving_old_generation` 在“公告排队 / 索引已到段未到 /
  段传输中”三个时点断言 `active_gen` 不变且旧值可读。
- 传输损坏不会污染本地：哈希不符的段直接丢弃并重试；`SimNetwork.corrupt_next_segment`
  对 C6 注入一次末字节翻转，演示中可见 `segment_bad_hash` → 重传 → `segment_ready` →
  `installed gen4`。
- 对照实验（剧本第三幕 3a）显式演示被消除的故障：在 fast 本地尚无 C6 时用 gen4 索引
  “朴素地立即读 `k01`”，直接 `FileNotFoundError: seg-000006.seg`。

### 4.3 引用确认与有界保留：慢副本不是全局障碍（安全目标 2）

主端协调器 `Coordinator` 为每次合并换代登记一个 `RetentionHold`：

```python
RetentionHold(successor_gen=gen, segment_ids=被退役的输入段,
              published_at=t, grace=30.0, deadline=t+30.0)
```

副本每次安装成功都发 `Ack(replica, gen, sorted(local_segments), ts)`；协调器维护
`ReplicaState.last_confirmed_gen = max(...)`。保留缺口有**两条独立回收触发**：

1. **引用归零快路径 `all_replicas_confirmed`**：评估时所有已登记副本的
   `last_confirmed_gen >= successor_gen`，立即删除 hold 中的段。演示第二轮 gen6：
   t=1055 三副本全部安装 gen6 并 ACK，立刻回收 `[1,5,6,7]`（2596 B），早于其
   deadline t=1085。
2. **宽限兜底 `grace_expired`**：只要 `now >= deadline`，无论还有谁落后，都回收；
   回收事件的 `blockers` 如实记录当时的落后副本及其确认代。演示第一轮 gen4：slow 停在
   gen1，gen4 的 deadline=t=1033；t=1034 评估回收 `[2,3,4]`（1416 B），
   `blockers={'slow': 1}`。

回收执行 `ObjectStore.reclaim_segment`：unlink 文件 + catalog 置 `deleted` + 保存，
并产生带 `bytes_freed/reason/blockers` 的 `ReclaimEvent`；hold 关闭，后续评估不再重复删除。

**晚回报（late ACK）语义**：`receive_ack` 发现 `ack.gen < store.current_gen` 时，
ACK 照常进入观测（`last_confirmed_gen` 取 max，演示中 slow 观测位 0→1），但被加入
`late_acks` 并记录一条 `late_ack` 事件，明确：

- 不重新钉住已回收段（不会因为一条旧 ACK 让段复活）；
- 不延长/重置任何 hold 的 deadline；
- 不回滚主端 `CURRENT`；
- 也不会再触发新的回收事件。

测试 `test_grace_expiry_reclaims_despite_slow_replica` 在回收之后投递一条 gen1 ACK，
断言段文件仍不存在、回收事件仍只有 1 条、`last_confirmed_gen == 1`。

### 4.4 段编号空缺的裁决

段号是全局单调空间，“缺号”本身有两种完全不同的含义。`CatchupPlanner.gap_analysis`
对照主端 catalog 状态、目标代 `refs` 与代际 `retired` 映射，对副本视角的每个缺号给出裁决：

| 裁决 `kind` | 判定条件 | 含义 |
| --- | --- | --- |
| `reclaimed` | catalog 状态 `deleted` | 已被压缩段取代并在保留到期/全确认后回收，**无需再复制**（演示中的 #4，`→6`） |
| `retired` | catalog 状态 `retired` | 已被压缩段取代、仍在保留窗口；目标代闭包不引用它 |
| `pending` | 段仍在目标代 `refs` 中且副本 `have` 不含 | **仍是当前闭包成员、只是尚未复制**（演示恢复时的 #5、#6） |
| `local_legacy` | 副本本地有、目标闭包不再引用 | 副本自己的旧段痕迹，旧代索引仍可读，切换后不再需要（slow 本地的 #2/#3） |
| `unknown` | 其他状态 | 需向主端核实 |

剧本第五幕对 slow（目标 gen4）打印的裁决与上表一一对应，直接回应题目中
“段编号的空缺可能表示尚未复制”的歧义。

### 4.5 两种追赶模式与恢复选择

`CatchupPlanner.plan(replica, target_gen, strategy, force_direct=False)` 同时构造两个候选
并给出选择：

- **候选 A · 旧段追增量（`chain`/`delta`）**：沿 `active+1 … target` 逐代检查每代
  `refs`，本地已验证段直接复用，只补拉差异段。只有一个代际跨度时路线名 `delta`
  （fast 的实际路径：gen1→2 只拉 `[4]`，gen2→3 只拉 `[5]`，gen3→4 只拉 `[6]`）；
  跨多代时为 `chain`。规划器在**规划时**做预飞：链条上任一缺失段在主端已
  `deleted`/文件缺失，就标记 `chain_blocked_at` 并直接返回快照路线。
- **候选 B · 压缩段直取（`snapshot`）**：直接取目标代完整闭包，`reuse = 本地 ∩ refs`，
  `fetch = refs - 本地`；`strategy="snapshot"` 的新副本 snap 首次加入即走此路
  （`fetch=[1,5,6]`，含压缩段 C6）。

**执行期运行时降级**（预飞之后仍可能发生的竞态：计划制定时段还在，执行请求时已被宽限回收）：
副本按 chain 执行到 gen2 阶段请求段 #4，模拟网络在**作业执行时刻**读取主端当前状态，
`store.segment_bytes(4)` 抛 `SegmentReclaimed`，网络把它包成 `ErrorMsg(kind="reclaimed",
seg_id=4)` 投回副本 inbox；`Replica._on_error` 记录 `fetch_error` 与 `replan`，清空当前
计划/阶段/请求集合，置 `_force_direct=True`；reconcile 循环随即用
`force_direct=True` 重新规划为目标代快照（演示与
`test_slow_recovers_via_compacted_path_after_reclaim` 都真实走过这条路径，事件序列为
`plan(chain) → index_ready → fetch_error(segment 4 reclaimed) → replan →
plan(snapshot) → index_ready → segment_ready #5/#6 → installed genN`）。

恢复选择因此是显式、可观测的：剧本打印两个候选的中文描述、链断点
（`gen2 闭包需要的段 #4 已回收`）与最终选定路线及原因；测试断言最终
`active_gen == 4/3`、全部键读与主端一致、ACK 到达协调器。

### 4.6 索引只写一半与崩溃恢复

`recover_store(root)` 的恢复流程（`index.recover_generations` + `store.closure_available`）：

1. 打开 store（不依赖 CURRENT 正确性）；扫描 `index/index-gen-*.json`，逐个做校验尾 +
   JSON + format + 文件名/代际号一致性校验，得到 `valid` 与 `corrupt`；同时收集
   `.index-gen-*` 与 `index-gen-*.tmp*` 遗留临时文件。
2. 读 `CURRENT`（损坏也记录）。选择规则（顺序）：
   - CURRENT 指向的代际**校验通过且引用闭包在盘、size+sha256 一致** → 选它
     （正常重启 / `CURRENT` 与文件一致）；
   - 否则在所有有效代际中选**代际号最大且闭包完整**者 —— 即回退到上一完好代
     （半写 gen3、CURRENT 仍指 gen3 时，实测选择 **gen2**）；
   - 没有任何闭包完整的好代 → `selected=None`，调用
     `rebuild_index_from_segments()` 扫描全部 `seg-*.seg`，按 key 取最大 seq
     （tombstone 跳过）重建索引图，再 `publish_generation()` 重发。
3. 把损坏索引与孤儿 tmp `os.replace` 到 `quarantine/`，每个坏文件附
   `<name>.reason.txt` 写明拒绝原因；然后把恢复决策原子回写 `CURRENT`。
4. 代际号复用：坏的 gen3 被隔离后，重建重发仍得到 gen3（`current_gen` 从所选 gen2
   起算 +1）；再次恢复时新 gen3 校验+闭包通过，选择 gen3，10 个键全部可读。

剧本第六幕的故障注入是 `inject_torn_write(gen3, 0.4)`（把完整索引直接截断到 40% 并
fsync，模拟非原子半写/掉电）外加一个手写的半截 tmp。实测半写文件 402 B、无校验尾，
扫描结果 `有效代际: [1, 2]`，拒绝原因“缺少 sha256 校验尾（索引文件可能只写了一半）”；
回退 gen2 后可读出合并段中的 `c01=v2`，而 gen3 才发布的 `c09/c10` 不可见 ——
即**最后完好点 RPO**。另一个测试
`test_crash_between_index_rename_and_current_switch` 覆盖“索引文件完整但 CURRENT 还指
旧代”的崩溃窗口：恢复以 CURRENT 为准选 gen1，把 CURRENT 重指 gen2 后再次恢复即选 gen2。

---

## 5. 各代保留空间（空间账）

`space.snapshot_space(store, now, reclaim_events)` 把每个段按其
`SegmentMeta.introduced_gen`（首次进入某代 `refs` 的代际）归到代际行，结合 catalog 状态
与磁盘实际存在性，输出每个代的：索引字节、引入段明细（号/类型/状态/字节/被谁取代/是否在盘）、
**在盘合计 `retained_bytes`、其中保留 `hold_bytes`（retired 且在盘）、已回收
`reclaimed_bytes`（deleted）**，以及全局的磁盘总计、当前代工作集、保留占用、累计回收与
回收事件时间线。`render_space_report()` 渲染中文表格，剧本在三个时点各打印一次。

剧本规模下的真实账本（逻辑时钟，字节为帧后实际大小）：

| 时点 | 当前代 | 磁盘总计 | 当前工作集 | 保留窗口占用 | 累计回收 |
| --- | --- | --- | --- | --- | --- |
| 第三幕末 t=1003（gen4 刚发布，宽限未到） | gen4 | 8.9 KiB | 3.6 KiB | **1416 B（S2/S3/S4）** | 0 |
| 第四幕末 t=1034（宽限回收 `[2,3,4]` 后） | gen4 | 7.5 KiB | 3.6 KiB | 0 | **1416 B** |
| 第五幕末 t=1055（gen6 全确认回收 `[1,5,6,7]` 后） | gen6 | 10.0 KiB | 3.3 KiB（仅 C8=2006 B + 索引） | 0 | **3912 B（{1..7}）** |

两次回收的对照正好展示协议的两条路径：

```
t=1034 gen4: grace_expired          段[2, 3, 4] 释放 1416 B；当时落后副本=[slow@gen1]
t=1055 gen6: all_replicas_confirmed 段[1, 5, 6, 7] 释放 2596 B；当时落后副本=[无]
```

最终主端 `segments/` 只剩当前代闭包 `seg-000008.seg`（C8，2006 B），而 6 个索引代际文件
全部保留（索引很小，且是恢复选择与链规划的依据）。各副本流量账也体现两种追赶风格：
fast（纯增量）接收 15588 B/15 次传输，slow（经历一次链失败后快照恢复）10891 B/11 次，
snap（始终快照）8908 B/8 次（含索引字节与损坏重传）。

---

## 6. 确定性模拟与故障注入

协议层不依赖真实网络/时钟，全部行为可重复、可断言：

- `Clock(now)` 可脚本化 `advance(seconds)`；主端与所有副本共享同一逻辑时钟，
  保留截止时间、ACK 时间戳、恢复时间都确定。
- `SimNetwork` 为每个副本维护入站作业队列（`Job(announce/index/segment)`）：
  - `stall(rid)`：该副本的新作业全部排队不执行（模拟网络分区/副本停滞）；
  - `pump(rid)`：按 FIFO 执行队列；**作业在执行时刻才读取主端状态**，所以回收之后才
    投递的旧段请求会真实得到 `SegmentReclaimed`（剧本第五幕那个排队的 #4 探针正是如此）；
  - `hold_acks(rid)/release_acks/flush_acks`：扣留出站 ACK 后批量送达（晚回报）；
  - `corrupt_next_segment(rid, seg)`：下一次该段传输把末字节翻转（一次哈希失败重试）；
  - `transfer_log / bytes_delivered / fetch_count`：流量与次数计量。
- `Cluster` 门面把 `ObjectStore + Coordinator + SimNetwork + 若干 Replica` 组装在一个
  工作目录下，副本是**真实磁盘上的独立目录**（真实写段、真实原子写索引、真实 CURRENT），
  只是网络与时钟被模拟；`Replica` 还可以用同一根目录重新构造来验证重启恢复
  （`test_replica_reloads_installed_generation_from_disk`）。

因此演示不是“打印预设台词”：所有事件都由真实代码路径产生，`run_demo` 的 37 项检查与
`tests/` 的 22 个测试共享同一套实现与剧本。

---

## 7. 三个题目故障主题 → 验证位置

| 题目主题 | 演示中的展示 | 自动化测试 |
| --- | --- | --- |
| **复制落后** | 第二幕：slow 被滞留停在 gen1，期间读 `k01=v2`（旧段 S2）而主端已是 `k01=v3`（S4）；fast 逐代只拉差异段 `[4]→[5]→[6]`；第五幕 slow 恢复后 15→17 键全部追平 | `test_pending_generation_keeps_serving_old_generation`（三时点旧代可读）、`test_demo_script_all_checks_pass`（最终三副本均 gen6、17 键一致） |
| **晚回报** | 第一幕扣留 slow 的 gen1 ACK；第四幕 t=1020（当前 gen4）才送达 → `late_ack` 记录，观测位仅到 gen1，不触发回收/不延期；t=1034 宽限照常回收 | `test_grace_expiry_reclaims_despite_slow_replica`（回收后投递旧 ACK：不复活、不新增回收、`last_confirmed_gen=1`） |
| **索引文件只写一半** | 第六幕：gen3 截断 40% + 遗留 tmp → 扫描拒绝、选择 gen2、隔离 `quarantine/` 并写 reason、gen2 数据可读而 gen3 新键不可见（RPO）、重建 10 键重发 gen3、二次恢复选 gen3 | `test_torn_latest_index_falls_back_and_rebuilds`、`test_torn_index_rejected`、`test_scan_picks_latest_valid_with_closure`、`test_demo_script_all_checks_pass`（断言 `selected_gen==2` 且隔离文件存在） |
| 恢复选择（增量链 vs 压缩直取） | 第五幕打印候选 A/B、链断点 `gen2/#4 已回收`、选定 snapshot 并复用 `[1]` 拉 `[5,6]`；排队的 #4 探针产出真实 `fetch_error → replan` | `test_slow_recovers_via_compacted_path_after_reclaim`（回收前先建立可行 chain 计划，回收后执行撞错→降级快照→6 键可读→ACK gen3） |
| 各代保留空间 | 第三/四/五幕末三张中文空间表 + 回收时间线 + 流量账 | `test_all_acks_confirmed_reclaims_before_grace`、`test_grace_expiry_reclaims_despite_slow_replica`、场景测试断言回收集合 `{1..7}` 与两种 reason |
| 索引先行风险 / 损坏传输 | 第三幕 3a 朴素读法 `FileNotFoundError: seg-000006.seg` 对照；C6 字节翻转 → 哈希拒收 → 重试成功 | `test_corrupt_segment_is_rejected_and_retried` |
| 崩溃窗口（rename 后、CURRENT 前） | 第六幕附带说明 | `test_crash_between_index_rename_and_current_switch` |
| 副本重启 | —（协议层能力） | `test_replica_reloads_installed_generation_from_disk` |

---

## 8. 接到真实网络时的映射

模拟器的每个方法都对应真实部署中的一个 RPC/存储接口，状态机与协议语义无需改动：

| 本原型（进程内） | 真实系统对应 |
| --- | --- |
| `SimNetwork.broadcast_announce(gen)` | 主端发布 gen 后向副本推 `Announce`（或副本 long-poll / watch CURRENT） |
| `SimNetwork.request_index/request_segment` → 执行器读 `store.index_wire/segment_bytes` | `GET /generations/N`（返回带校验尾的索引字节）、`GET /segments/<id>`（按 catalog 鉴权/存在性） |
| `ErrorMsg(kind="reclaimed")` | 段已回收时服务端返回 404/410 + 段号；副本据此走 `_on_error` 降级 |
| `SimNetwork.post_ack` → `Coordinator.receive_ack` | 副本安装后上报 `Ack{replica, gen, segments, ts}`（可经消息队列/重试） |
| `Clock` / grace 逻辑时钟 | 真实 `time.time()` 与调度器周期 `evaluate()`；宽限可按 SLA 配置 |
| `atomic_write_bytes` + `os.replace` + dir fsync | 本地磁盘上已按崩溃安全方式实现，可直接用于副本与主端 |

落地时还需要补充的工程项（原型刻意保持在可在单进程内完整验证的规模）：索引图加载时建
`dict[key, entry]`（当前 `entry_for` 为线性查找）、段传输的断点续传/流式哈希、ACK 与公告
的持久化去重、多主/共识下的代际号分配、catalog 与索引的快照备份、以及把 `grace` 与副本
SLA/存储容量联动的回收策略。协议的两条核心不变量（**闭包不齐不切 CURRENT**、
**保留回收必须有全确认或宽限之一作为授权**）不依赖这些工程项。

---

## 9. 运行产物与复现实验

- 演示默认产物目录 `/workspace/.demo-run/`（已加入 `.gitignore`），内含：
  - `cluster/primary/`：主端真实库（catalog、6 个索引代际、最终 C8 段）；
  - `cluster/replicas/{fast,slow,snap}/`：三个副本各自的段与索引/CURRENT；
  - `crash/`：第六幕灾备库，含被隔离的 `quarantine/index-gen-000003.json` 与
    `.reason.txt`、遗留 tmp。
- 想单独观察某一机制，可在 Python 中直接组合 `Cluster`：`stall/unstall/pump`、
  `hold_acks/flush_acks`、`corrupt_next_segment`、`clock.advance`、
  `evaluate_retention()`、`space_report()`、`gap_report(rid, gen)`。
- 测试不依赖 pytest 或任何网络/外部服务，全部使用 `tempfile.TemporaryDirectory()`，
  可离线、可重复运行。
