# Umbra REDO 重构方案与实施计划

设计基线为 `5749543288`。本文描述目标行为和分阶段验收条件。

当前实现已接入 P1、P2 的共享切槽和写回路径，以及 P3 的并行数据页写回。Startup 用恢复入口的 LSN 和时间线识别基准。后续 Start 先等上一轮后台写回结束，再提交本轮请求。Checkpointer 选页后通知 Startup 继续重放，复用 BufferSync 写回。单进程恢复在匹配的 End 同步调用 CreateRestartPoint，尾轮没有 End 时仍由恢复结束路径处理。

此阶段的选页确认只表示写回范围已固定。它不授权发布 MAP、推进本地恢复入口或释放物理版本。P4 和 P5 已接入 Restartpoint 发布路径。P6 复用同步 End-of-Recovery Checkpoint 收尾，在建立本地恢复基准之后开放正常 Remap。061 验证已物化的 Source，070 验证并发重放与发布屏障，071 验证未配对 Start、提升和二次崩溃。

**Normal execution and REDO follow the same physical page lifecycle.**

正常运行与 REDO 遵循相同的物理页面生命周期。WAL 生成与重放各自保留入口，共享版本切换、写回和释放契约。沿用现有 checkpoint 批次标识，不增加 Buffer Capture Epoch 或独立的 Recovery Storage Manager。范围限定在使用 Umbra 映射的页面，FSM、VM 继续直接存储。

| 层次 | 责任 | 主要改动位置 |
| --- | --- | --- |
| Buffer | 判断、绑定、履行物理版本写回义务 | storage/buffer/bufmgr.c |
| Storage Manager | MAP、Active Slot、物理读写和同步请求 | storage/smgr/umbra.c |
| Checkpoint / Recovery | 识别恢复入口、协调持久化、发布和释放 | access/transam/xlog.c、xlogrecovery.c、postmaster/checkpointer.c |
| REDO 调用点 | 接入共享切换流程，维护 Invalid Page 引用 | access/transam/xlogutils.c |

路径相对 src/backend。全局不变量是任意崩溃点都能从最近持久发布的入口重放。写回完成只表明物理写成功，Sync 完成才满足相应持久化要求。只有新入口持久可用后才能复用旧基准占用的版本。

## 1. 先统一写回契约

当前 bufmgr.c 已有 active_materialized、writeback_lsn 和 source_pending，切换时的判断受 capture_epoch 条件限制，刷写时通过 UmbraPreviousActiveSlot 推导 Old。先抽取共同操作，核实以下约束，再迁移 REDO。

| 状态 | 设置与清除规则 |
| --- | --- |
| WritebackLSN | 从正常 Buffer Read 读到的有效物理页初始化。实际写成功后按写出镜像的 LSN 更新。未物化、换槽或复用时不得继承旧值 |
| SourcePending | 固定 Old 的写回义务。仅在对应写成功或对象按既有生命周期合法失效时解除 |
| BM_DIRTY | Active 的写回义务。写回期间再次修改时保留 |
| BM_CHECKPOINT_NEEDED | 本轮仍需履行的写回义务。完成 Source 后仍须检查本轮其他义务，不能连带清除 Active 的脏标记 |

在持有内容锁、切换与并发写回互斥的条件下执行以下步骤。用 Buffer header lock 保护描述符状态，避免持有该锁等待 I/O。

1. 在 Delta 改写 PageLSN 前确定 Old 的必要覆盖位置 required_lsn。正常路径复用切换前的有效 PageLSN，REDO 使用同一语义。命中缓存时保留已有物化证据，零初始化或无法证明覆盖时保守处理。
2. 对受保护的 Old，仅当已物化且 WritebackLSN 有效并覆盖 required_lsn 才免写。否则登记 SourcePending 和本轮写回义务。固定 BufferTag、Old slot、所属批次及覆盖要求，禁止用后续 New.PageLSN 重算。
3. 切换 MAP 和 Buffer 的 Active，重置 New 的物化状态与 WritebackLSN，标记 New DIRTY。观察者不能看到新映射配旧写回状态。重复应用已生效的切换不得覆盖未完成义务。
4. Victim、Bgwriter、Checkpointer 共用写回路径。分别确认 Source 和 Active 写入结果，分别登记同步请求。迟到的完成通知不得清除其他版本的义务。淘汰或再次切换前必须处理仍受保护的 Source。

优先沿用每轮最多切换一次的约束。只有证明 Old 可唯一推导且未完成期间不会再切换时，才可省略显式槽号。若约束不成立，保存实际 Old 身份并在覆盖前等待前轮完成。绑定的是写回要求，允许写入哪些镜像由恢复契约决定。复用当前页补写 Old 前必须证明该镜像可从旧入口安全重放，包括后续 Delta、页 LSN 跳过和再次崩溃。若证明不成立，保留切换前可写镜像直至履约。此项是取消强刷的前置验收条件。

## 2. Remap REDO

xlogutils.c 的 Source 读取分支当前在 UmRedoSlotShift 前执行 MarkBufferDirty 和 FlushOneBuffer。仅替换这对强刷操作及相关状态交接，保留其他用途的 FlushOneBuffer。

1. 按原路径定位并读取 Source，保留 cleanup lock、缺页、整页恢复和零页模式的既有语义。缺失的必需 Source 仍走 Invalid Page 处理。
2. 用共享逻辑判定并登记 Source 义务，执行幂等 MAP 切换，安装 Target 并标脏。已切换时核对当前映射及记录位置，避免回退或重复登记。
3. 独立决定 Delta 是否需要执行。BLK_DONE 仅跳过 Delta，不能因此取消 Target 写回。BLK_NEEDS_REDO 继续由资源管理器应用增量。

验证时分别统计 Remap 调用点同步刷写次数、实际 Old 和 New 写次数。已覆盖的 Old 不补写，未覆盖的 Old 可延迟写，淘汰后再读及二次崩溃均须得到正确结果。

## 3. 恢复入口与本地屏障

以持久控制信息中选定的 checkpoint 和 redo 指针为依据，结合时间线历史校验归属。在线 Start 对应 XLOG_CHECKPOINT_REDO，End 对应 XLOG_CHECKPOINT_ONLINE，通过 checkpoint.redo 配对。XLOG_CHECKPOINT_SHUTDOWN 沿用独立语义，不虚构 Start。跨时间线、从备份进入或缺少配对时必须先验证本地基准，禁止按记录计数跳过 Start。

| 事件 | Startup | Checkpointer 或现有同步执行路径 |
| --- | --- | --- |
| 命中已发布基准的 Start | 使用已加载状态，不新增本轮义务 | 无新增工作 |
| 后续 Start | 固定候选入口、Invalid Page 快照和本轮写回范围，确认登记后继续 REDO | 异步执行本轮选择、写回和可提前完成的同步 |
| 匹配 End | 提交完整 checkpoint 信息，等待对应批次发布和释放确认 | 补齐剩余工作，按下列顺序提交 |
| 已发布基准的重复 End | 验证身份后幂等通过 | 不重复释放 |

Start 的登记必须先于下一条 WAL 的 Remap，不能把边界推迟到后台扫描时。以候选身份关联请求、完成和失败通知，在共享锁下检查条件并循环等待，等待期间释放页面和 MAP 锁。串行化定时 restartpoint 与候选发布，禁止无关请求提前推进入口。核实各恢复模式下 Checkpointer 的可用性，无后台执行者时由现有 checkpoint 公共路径在 End 补齐工作，避免自等待。

End 的顺序不可交换。

1. 封闭本轮义务并完成必要物理写回，包括后台扫描后新增的本轮 Source。
2. 完成 Data、MAP、Invalid Page 快照和其他必要恢复状态的 Sync，覆盖最后一次写产生的请求。已确认完成的工作无需重复等待。
3. 复用 CreateRestartPoint 的控制文件更新与持久化流程，校验 WAL 可用性、时间线、minRecoveryPoint 和恢复一致性约束，原子发布本地入口。
4. Release 旧基准，唤醒等待者。崩溃后按持久入口重建释放资格，重复清理必须安全。
5. Startup 收到成功确认后继续 REDO。

现有 CreateRestartPoint 依赖已重放的 checkpoint 信息。Start 只启动可提前执行的 CheckPointGuts 工作，不能提前伪造 End。区分“已完成”和“跳过或不具备发布条件”，后者不能授权 Release。若既有安全条件阻止推进，保留旧基准并阻止冲突槽复用，无法安全完成屏障时进入失败路径。

### 已实现的 End 屏障

匹配在线 End 后，Startup 先等待本轮 Start 选中的数据页写回完成，再在 XLogCtl 的 info_lck 下发布 checkpoint 记录位置、结束位置、checkpoint 内容与快照标志。Checkpointer 通过原有请求队列处理 FAST 和 WAIT 请求。即使并发定时请求先处理了候选，Startup 也会核对 pg_control 中的记录位置、redo LSN、时间线、快照标志及共享 RedoRecPtr。仅收到请求完成通知不允许继续重放。

CreateRestartPoint 在 End 再扫描脏页，补齐 Start 后的写回义务。CheckPointGuts 先处理数据页，再处理 MAP 和同步请求。若有快照，随后同步文件和目录。控制文件持久化后，在 WAL 插入锁下推进共享 RedoRecPtr。当前的 Release 通过恢复边界推进及 Startup 串行重放约束下一次切槽，不额外遍历并清空旧槽。Start 阶段已经写净且没有再次修改的页面无需重复写出。End 仍有全池扫描和 Restartpoint 收尾开销。

普通 Checkpoint 和 Restartpoint 共用错误处理，执行中的 ERROR 升级为 PANIC。跳过空闲请求仍正常返回。基准 End 核对入口后幂等通过。没有匹配 Start 且不属于基准的在线 End 会触发 PANIC。SHUTDOWN 记录沿用独立处理。

070 测试在文件同步开启时暂停发布和释放，确认已接收的后续 WAL 在两个暂停点都尚未生效。分别在选页后、文件同步调用前、控制文件发布前、发布后释放前注入 ERROR，检查重启实际使用的入口。041 和 046 在 Umbra 下从主库触发新的 End，以覆盖备库提升和复制槽同步期间的屏障。

## 4. Invalid Page 持久化

在 Startup 处理 Start 时复制当时的引用集合，交给后台的副本不可变。End 时的活动哈希表继续反映当前重放进度。Start 后的新增、DROP 和 TRUNCATE 由再次重放恢复。

### 已实现的持久化契约

- 后续 Start 在 Startup 进程内逐项写出非空引用集合，关闭临时文件后再继续重放。文件位于 `global/umbra_invalid_<TLI>_<redo>.tmp`。头部记录格式版本、集群标识、时间线、redo LSN 和条目数。每项包含表空间、数据库、关系编号、fork、block 和首次观察到的存在性标志。文件尾的 CRC32C 覆盖头部和全部条目。
- 匹配 End 时把快照标志同 checkpoint 一起复制到共享内存。所有匹配的在线 End 均请求同步 Restartpoint。Checkpointer 在 CheckPointGuts 完成后执行 durable_rename，再将恢复入口及快照标志一起写入 pg_control。没有匹配 Start 时保留原有未解决引用检查。空集合由控制文件中的 0 表示，不生成空文件。
- 恢复在首次一致性检查前加载指定文件。身份、长度、条目、重复键或 CRC 校验失败将阻止启动。DROP 和 TRUNCATE 继续清除引用。早期 Restartpoint 在热备尚未可用时跳过依赖事务可见性状态的 SUBTRANS 清理。
- Umbra 构建的控制文件版本从 1902 升至 1903。新标志使用 CRC 前的填充字节，编译期检查 CRC 偏移。服务端校验旧 CRC 后按无快照读取 1902，下一次控制文件更新写入新版本。旧二进制无法读取 1903。非 Umbra 构建仍使用 1902。
- 备份开始时与恢复入口一起保存快照标志，需要快照时写入 backup_label。新入口持久化后才清理先前的快照。备份进行中保留旧文件。下次捕获快照或本地恢复基准发布后，Startup 清理本轮已知的临时文件。跨进程遗留的孤立文件和因备份保留的旧文件尚未实现统一回收。
- 058 覆盖引用清除与旧文件回收。066 在 Start 后、End 前执行 DROP，验证重启先加载三条引用，再由 DROP 消除一条，其余引用继续触发原有错误。另验证必需文件缺失、CRC 错误和尾部多余数据。

## 5. 失败与恢复结束

Checkpoint 执行失败统一 PANIC。失败批次禁止 Release，禁止同一运行周期再启动下一轮。后台失败必须传递到全局失败路径，不能只唤醒 Startup 后继续。PANIC 不构成 Release。

| 中断位置 | 重启依据 |
| --- | --- |
| Start 后至新入口持久发布前 | 旧入口及其快照，忽略孤立候选，保留旧版本 |
| 发布过程中 | 仅接受完整、可验证的持久入口，无法确认时停止恢复 |
| 发布后至 Release 完成前 | 新入口及对应快照，幂等完成清理 |
| WAL 结束仍无匹配 End | 保留未完成义务，转入本地 End-of-Recovery 流程 |

### 恢复结束与正常 Remap

1. Startup 退出重放前等待在途的 Start 写回结束，随后执行原有的资源管理器清理和 Invalid Page 检查。没有主库 End 时，保留旧入口，不把未配对的 Start 提交给 Restartpoint。
2. 切换时间线时，先写出并刷盘 `XLOG_END_OF_RECOVERY`，将新时间线及其最低恢复位置持久写入控制文件。这样在本地 Checkpoint 中途崩溃，重启仍能从旧入口跟随 WAL 切换到新时间线。此记录不等同于主库 Checkpoint End。
3. Umbra 的崩溃恢复、归档恢复和备库提升均同步请求 `CHECKPOINT_END_OF_RECOVERY | CHECKPOINT_FAST | CHECKPOINT_WAIT`。全量选页路径覆盖尾轮未写的 Active 及 SourcePending。时间线切换已由前一条恢复结束记录表达，后续本地 shutdown 型 checkpoint 的两个时间线字段都记录当前时间线。
4. Startup 核对控制文件的 checkpoint 位置、redo 指针、时间线和快照标志，清理本轮候选。持久写入 DB_IN_PRODUCTION 后才设置共享恢复状态为 DONE。UmChooseSlotShift 同时检查进程本地 InRecovery 和共享 RecoveryInProgress()。不新增 Buffer 状态。
5. 备库提升需要等待本地 Checkpoint 完成。提升延迟受剩余脏页及 Sync 工作量影响，尚未做负载基准测试。非 Umbra 构建继续使用原来的提升流程。

071 让主库 Checkpoint 停在选页之后，并在 Start 后更新数据。第一台备库在最终同步后、发布前验证仍处于恢复状态、控制文件保留旧入口且 MAP 和目标物理槽已写入。提升后用 pg_waldump 核对首次切槽，立即停机重启后再核对数据和槽号。第二台备库在相同发布窗口立即停机，重启后验证数据和时间线。

## 6. 实施顺序和合入门槛

每个阶段独立提交代码与测试。失败保护须随相应路径一同接入。完整屏障和崩溃测试通过前，不默认启用新的恢复生命周期。

| 阶段 | 交付 | 验收 |
| --- | --- | --- |
| P1 | 抽取共享切换与写回操作，验证 Old 身份及镜像 | 扩展 064，覆盖已物化且覆盖、LSN 落后、未物化、并发重脏、淘汰与复用 |
| P2 | 接入 Remap REDO，移除调用点无条件强刷 | 扩展 058、061、066、069，覆盖 BLK_DONE、重复 MAP、缺页、Delta 后崩溃再恢复 |
| P3 | 实现候选批次、Start 登记、后台执行和失败通知 | 扩展 062、067，暂停后台证明 REDO 可越过 Start，验证基准识别、扫描竞争与定时请求串行化 |
| P4 | 实现 Invalid Page 快照、加载和兼容策略，可与 P3 并行开发 | 新增 TAP，覆盖跨 Start 增删、空集合、文件损坏、旧格式、备份恢复和一致性报错 |
| P5 | 集成 End 屏障、持久发布、Release 和 PANIC | 注入写回、Sync、发布故障，验证 End 不提前通过，已完成 I/O 不重复等待，失败后无新轮次 |
| P6 | 收尾未配对 Start，接通 Recovery End 和正常 Remap | 测试崩溃恢复、备库提升、时间线切换、连续两次崩溃及恢复后首次 Remap |

在 Start 登记后、Source 写前后、最终 Sync 后、入口发布前后、Release 前后设置可控暂停点。每次重启核对实际入口、快照身份、MAP 指向、物理槽内容和 SQL 结果。对同一 WAL 比较连续重放与中断重放的最终数据和 Invalid Page 检查结果。另跑 036、全部 Umbra recovery TAP 和非 Umbra 回归，确认 DROP/TRUNCATE、unlogged、FSM/VM 及普通 PostgreSQL 路径不退化。

性能验收以同一数据集、WAL 和缓存配置对比基线，记录每次 Remap 同步刷写数、Source 补写比例、REDO 吞吐、Start 登记耗时和 End 等待分布。正确性通过后再评估收益。
