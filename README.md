# 事件时间接合裁决台

冷链装车月台用手持扫码器记录货箱交接，用两台独立磅秤记录复磅。月台班长可以按最可信的近时读数安排暂存，门岗负责人必须拿到已定案的唯一读数才能开出放行许可。读数可能乱序到达，磅秤也可能暂时失联。撤回暂存指令和确认门岗账本使用各自的投递进度。

运行需要 Python 3.11+、标准库和本地 SQLite。仓库包含 `joinbench` 包、建库 SQL 和两个合成录制文件。在仓库根目录运行即可。

```sh
python -B -c "import joinbench; print(joinbench.__file__)"
python -B -m joinbench --db dock.sqlite demo
python -B -m joinbench --db dock.sqlite producer show refrigerated
python -B -m joinbench --db dock.sqlite contract show gate-clearance
python -B -m joinbench --db dock.sqlite delivery show dock-radio
python -B -m joinbench --db dock.sqlite delivery show gate-ledger
python -B -m joinbench --db dock.sqlite audit
python -B -m unittest discover -s tests -v
```

主场景输入在 `joinbench/fixtures/cold-dock.jsonl`。从空盘库运行后，`dock-radio` 和 `dock-record` 的最终动作是 `stage_at_dock`，`gate-ledger` 的动作是 `hold_at_gate`。门岗看到的冲突是东秤来件时刻 96、质量 1020 克与西秤来件时刻 102、质量 980 克。扫码时刻为 100，时间窗是闭区间 `[94, 105]`，两份证据的质量都合格。月台先引用东秤，随后撤回且改用更近的西秤，门岗则保留两个合格时间候选的标识。

## 三套工作入口

| 子系统 | 命令组 | 持久对象 | 独立决定 |
| --- | --- | --- | --- |
| 生产者覆盖控制 | `producer` | 通道、生产者、世代、已接纳证据、隔离记录、水位历史 | 接纳或隔离、世代切换、公示可封闭的事件时间 |
| 接合契约 | `contract` | 授权、版本、接合结论、独占称重保留、发布序列 | 签发版次、分配磅单、暂定撤回、定案、待核或满足条件 |
| 订阅投递 | `delivery` | 路线、意图、尝试、下游收据、下游当前动作 | 接收何种发布、释放队头、确认、停放及重派 |

各组可单独调用。覆盖运行不依赖契约。契约可先安装并评估空通道。投递路线可在任何接合发生前建立并轮询，已有接合发布时可独立补收并操作租约。`show` 以当前数据库的单一读取事务返回 JSON。

用以下查询可以逐页检查闭界记录和接合变更，或按具体发布编号核对投递证据。

```sh
python -B -m joinbench --db dock.sqlite producer history refrigerated --limit 1
python -B -m joinbench --db dock.sqlite contract feed dock-advice --after 1 --limit 3
python -B -m joinbench --db dock.sqlite delivery trace dock-radio 3
```

查询返回的 `after` 可作为下一页的位置。生产者记录按操作序号翻页，接合发布按发布 ID 翻页。投递追踪可核对发布 3 的第 1 次尝试过期、第 2 次尝试确认和第 1 次尝试的原收据。

### 命令输入

每次变更需要一个操作 ID。单次命令写法如下，`--file` 读取一份 JSON 对象，`--json` 可直接传同样的对象。

```sh
python -B -m joinbench --db dock.sqlite producer advance --op tick-9 --json '{"lane":"refrigerated","at":9}'
python -B -m joinbench --db dock.sqlite contract evaluate --op eval-9 --json '{"contract":"dock-advice","actor":"dock-chief"}'
python -B -m joinbench --db dock.sqlite delivery sync --op sync-9 --json '{"route":"dock-radio","limit":100}'
```

批输入使用 UTF-8 JSONL，每行一个 `op`、`system`、`action`、`data` 对象。可以查看场景文件中全部请求。数字均为整数，质量为克，时间为人工逻辑刻度。事件时间 `time`、通道观察时间 `at`、各路线执行时间 `at` 各有自己的含义。提供者在命令里传入刻度，因此相同原始输入可独立重算。

| 生产者动作 | `data` 字段 | 决定依据 |
| --- | --- | --- |
| `create` | `lane at roster`，名册条目有 `producer role disorder idle_after` | 通道至少有一个 `scan` 和一个 `weigh`，生产者名在通道内唯一 |
| `event` | `lane producer epoch sequence at time cargo dock grams` | 扫码的 `grams` 为 `null`，称重为正整数 |
| `progress` | `lane producer epoch at through` | 声明此生产者已覆盖 `through` 及以前的时刻 |
| `rotate` | `lane producer epoch at` | 以当前世代作为预期值，签发下一个世代 |
| `advance` | `lane at` | 写入活跃贡献者、空闲名单、前后水位与推进原因 |

| 契约动作 | `data` 字段 | 决定依据 |
| --- | --- | --- |
| `grant` | `grant lane owner purpose contract` | 固定授权主体、通道、契约名和用途 |
| `install` | `contract actor version starts earlier later min_grams max_grams` | 为扫码时间轴加入不可变窗口及质量范围 |
| `evaluate` | `contract actor` | 使用当前可见证据和通道水位，提交发布和保留 |

| 投递动作 | `data` 字段 | 决定依据 |
| --- | --- | --- |
| `create` | `route contract actor mode lease_ticks retry_ticks max_attempts` | 所有者同意订阅，门岗只接受 `final` |
| `sync` | `route limit` | 读取有界发布历史，原子推进路线游标并登记意图 |
| `claim` | `route worker at` | 回收本路线过期租约，发出一项可运行队头 |
| `accept` | `route worker publication attempt at` | 在下游比较前置修订并提交动作与收据 |
| `ack` | `route worker publication attempt at` | 使用当前租约和已有收据确认队头 |
| `fail` | `route worker publication attempt at` | 当前工作者报告失败，由尝试预算决定重试或停放 |
| `redrive` | `route actor publication at` | 所有者为指定停放意图重置失败预算，保留尝试历史 |

录制文件可用 `apply PATH` 装载，也可运行 `demo --fixture roster-restart` 只复现生产者侧的未知覆盖、世代接棒和全空闲冻结。重复载入录制使用已有操作结果。业务拒绝随原始命令落账，接纳动作内部的局部写入已回滚。单次拒绝和审计不匹配退出码是 1，命令或文件错误为 2，录制返回逐项结果。JSONL 在开工前整体解析，业务事务按行提交。

## 事件接纳与闭界

通道创建时固定名册，所有生产者起始活跃且覆盖未知。每个生产者的有效覆盖取三者的最大值，分别为 `max_seen - disorder - 1`、显式 `through`、上一世代继承的覆盖。因而当最大事件时间为 100、乱序预算为 10，90 仍可接纳，89 已封闭。

`advance` 以 `at - last_activity >= idle_after` 判空闲。活跃生产者都有覆盖时取最小值，且通道水位只能前进。未知覆盖阻塞。如果全员空闲，保留旧水位。有效事件、显式覆盖声明和世代换挡可刷新活跃。复读、冲突和越界证据均不能刷新生产者活跃时间。

事件的稳定身份是 `lane:producer:epoch:sequence`。复读以业务字段判断，原观察时间和生产者活跃状态保持原样。同一身份异载荷归入序号冲突。其他新事件依次校验当前世代、通道水位和生产者自己的覆盖，时刻必须高于相应已知闭界。已空闲西秤回传 105 时，水位正好是 105，该记录隔离并保留界限证据。106 或更晚的新证据可以使生产者恢复活跃，水位不会倒退。

## 契约版次、分配与发布

`dock_hint` 授权可撤回的月台操作。`gate_permit` 是独立门岗授权，其业务动作来自最终发布。两类审批可绑定同一通道而各自保留已签版本、预留证据和下游动作。这里的授权是合成业务数据，运行程序的人拥有本地操作权。

- 契约 v1 从扫码时刻 0 起生效。新版必须连续追加，生效时刻严格大于旧生效点、当前通道水位以及已接收扫码证据的最大时刻。按扫码事件时间查有效版。
- 扫码按事件时间、生产者名、世代、序号排序。候选磅单须同通道、同货箱、同月台，并在 `[scan_time - earlier, scan_time + later]` 中。窗两端均可取证。
- 每份磅单在一个契约内只能分给一个扫码。已定案预留先排除，剩余磅单按扫码顺序临时分配。月台用途选距离最小者，同距选时间更早者，再按生产者、世代、序号选择。门岗用途要求恰好一个未占用候选；有多个则整条待复核且暂不占用。选定过重或过轻读数仍占用其证据并产生 `hold_weight`。
- 只有水位达到该扫码的窗口右端，且同货箱/月台此前扫码均可定案，才定案。老版本窗口更宽时，短窗口的新版也必须等前缀封闭。不同货箱或月台独立定案。定案保存证据保留、版次和当时水位。
- 在暂定证据换手时，先发布所有被替代的修订撤回，再发布替代结果。同一载荷定案可以直接从活跃修订升级；不同载荷在定案前须撤回。最终结论查询保留一个当前行，完整发布序列保留所有变化。

## 独立投递与失败恢复

一个契约可有多个订阅。`live` 接收暂定、撤回和定案。`final` 只创建定案意图，过滤期间仍读取和推进自己的游标。每个订阅从完整契约历史起步。发布 ID 在数据库中全局递增，路线按自身契约读取分页。

在同一订阅内，货箱/月台是队列顺序域。一个失败的撤回必须先处理，依赖同份磅单的其他扫码才可取得替代动作。停放只冻结这个队列的后续意图，其他货箱、月台和订阅仍可处理自己的队头。

租约有效区间为 `[claimed_at, lease_until)`，工作者和尝试号都参与校验。过期时从租约期限计算重试刻度，主动失败从报告时刻计算。第 `n` 次失败退避 `retry_ticks * 2**(n-1)`。达到预算会停放；重派提高下一次尝试号，以免旧工作者消费新租约。`accept` 提交下游当前动作和按路线、发布唯一的收据；`ack` 属于另一笔事务。工作进程在两者之间退出时，新尝试可以读取原收据并确认，撤回只应用一次。下游必须同时匹配前置修订号和阶段，替代值要求已有对应的撤回标记。`withdrawn` 行保留撤回证据，但不再承载可执行的暂存指令。

## 复核、导出与重建

```sh
python -B -m joinbench --db dock.sqlite export
python -B -m joinbench --db dock.sqlite audit
python -B -m joinbench --db dock.sqlite replay --target restored.sqlite
python -B -m joinbench --db restored.sqlite audit
```

`export` 输出原始命令的规范 JSONL。`audit` 在临时空磁盘库逐条执行原始命令，将所有物化表和命令决定与当前快照比较。少一条收据、尝试、决策或结果均可报告对应差异表。`replay` 仅从原始命令重建到新路径，可在源物化表缺失记录时恢复。目标路径须不存在。命令顺序、每份记录的身份以及显式时钟是复算的一部分。

## 并发评价：快照勘验与同组范围权

`contract evaluate` 不再用一个写事务包住扫描、挑秤和发布。一次评价拆成五段短事务，慢的勘验阶段只持有 WAL 只读快照，不持数据库写锁，因此门岗核对多组旧称重时，另一条连接的扫码、进度、水位推进和下游接收确认都能并发提交。

1. 注册：短写事务写入命令 journal 与 `evaluation_runs`，取得命令序号。注册先于任何读，该序号即本次勘验可见世界的锚点。
2. 发现：只读事务校验授权并列出本次触及的 `(契约, 货箱, 月台)` 同组键。
3. 申请范围权：短写事务在 `evaluation_scopes` 上按同组键占位。仅当另一次评价持有同一契约的同一货箱/月台组时才等待，等待有界（`SCOPE_WAIT_SECONDS`），冲突原因可识别为 `evaluation_scope_busy`。不同组、不同契约以及生产者/投递子系统从不被这里阻塞，因此不会持全库写锁做慢计算。
4. 勘验：单个延迟只读事务提供一份一致 WAL 快照，完成扫描、候选、分配并冻结发布计划。其它连接在此期间的提交对本快照不可见，发布时也不回扫源末尾，所以暂停后恢复只会发布快照里已经核完的结论。
5. 发布：短写事务核对持有的范围权仍在，然后只按冻结计划写决策、预留、发布和勘验读集，释放范围权。

每个已生效的旧范围权都会束缚后来写同一组的评价：后发工作必须等待同组旧工作有限完成或失效，拿到范围权后在新快照下只能交付无冲突的完整前缀。一份磅单在一个契约内仍只能分给一个扫码，因此即使后发工作的窗口包含旧扫码已证明的磅单，它也不能重复占用，只能落到自己的候选。证据尚未取齐时不会先发门岗许可；崩溃或放弃的运行在同一操作 ID 重试时被接管，仅释放真正阻塞的组。

`evaluation_reads` 持久化每次勘验实际读过的扫码、窗口内磅单、版次、既有决策、预留和当时水位，证据行附带接纳命令序号（`events.accepted_seq`）。审计据此可以分别核出某次水位变化之前实际读过哪些证据，以及之后的写入、发布顺序和下游收件。`publications.published_seq` 记录每条发布由哪条命令提交，`command_journal.read_horizon` 记录每条命令运行时已提交发布的最高序号。空库重放时，`delivery sync` 按该重放水位过滤发布，精确复现交错执行时每个订阅游标真正看到的前缀；按最终落盘顺序直接重算而不施加水位，会让暂停期间运行的同步多看到尚未发布的结论，审计会如实报出差异而不是跳过。

SQLite 使用 WAL、全同步和外键。普通命令以一个写事务提交原始命令、业务决定和物化结果；评价命令按上面的多事务边界提交，其 journal 注册先于只读快照。事务中断可用同一操作 ID 重试；同一 ID 的不同请求会被拒绝。本项目的三类操作服务共用本地 SQLite，其中下游动作和投递确认是两笔可独立观察的事务。项目面向合成业务复盘，使用手动逻辑时钟和受信本地 CLI。接合扫描和原始输入保留面向可审阅的小规模录制。
