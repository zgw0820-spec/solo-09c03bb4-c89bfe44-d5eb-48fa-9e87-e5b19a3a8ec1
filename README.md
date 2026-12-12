# Kafka magic=2 日志段工作台（Log Segment Workbench）

一个用于安全检查与压实 Kafka magic v2（`RecordBatch` / `DefaultRecord`）
日志段（`.log`）的工具。坏批次会中断 Kafka 恢复、直接压实又会破坏未读
位点与在途事务；本工作台把“分析 → 规划 → 安全导出”做成显式、可审计的
流程，并提供网页界面与命令行。

## 能力范围与约束

- 仅支持 **magic = 2**；单批 **≤ 8 MiB**；压缩仅支持 **无压缩 / gzip**。
- 所有记录必须带 **非空键**（空键/`null` 键按致命错误拒绝）。
- 解析是防御式的：遇到损坏批次即停止，并给出**批号、偏移、字节位置和
  机器可读原因**；进程保持存活、已挂载状态不被修改。
- 提供确定性样本：交错事务/墓碑合法样本，以及坏魔数、CRC32C 失配、越界、
  位移倒挂、坏控制批、断尾、gzip 损坏等样本。

## 事务可见性规则

同一生产者（producer id）：

- 仅当同 epoch 的事务收到 `COMMIT` 控制标记时，其数据才进入已提交视图。
- 更高 epoch 出现后，旧 epoch 的已提交数据标记为 `SUPERSEDED`（不可见），
  迟到的旧 epoch 批次另产生非致命告警 `LOW_PRODUCER_EPOCH`。
- `ABORT` 的事务数据标记为 `ABORTED`，不可见。
- 没有控制标记的在途事务标记为 `PENDING`，不可见。
- 普通（非事务）数据始终按已提交处理；墓碑在键值视图中保留展示。

## 安全压实规则

压实上界 = min（最早消费组待读位移，所有跨界或未决事务的首偏移）。

- 仅处理**完全位于上界之前**的批次；上界及之后为尾批，原样保留。
- 上界之前删除作废事务（ABORTED / SUPERSEDED / PENDING 的数据）。
- 同键只保留**最高偏移的已提交非墓碑**记录；更晚的墓碑会把该键整体删除。
- 空事务（无存活数据）连同其 `COMMIT` 标记一起删除。
- **未删减批与尾批逐字节复制**；删减批重新封装修复后的批次，保留原基偏移
  与头部字段（producer id/epoch/sequence、时间戳、leader epoch 等），
  仅重算 length、lastOffsetDelta、maxTimestamp 与 CRC32C。
- 导出文件可再次导入，解析无致命错误且偏移严格递增。

## 内存与下载保证

- 段文件以 `mmap` 零拷贝持有；批次只保留文件位置（3 个整数），头部字段
  按需读取，恢复阶段逐条流式校验、不缓存记录。
- 32 MiB 段（约 10 万个小批次）解析 + 压实的 `tracemalloc` 峰值增量
  **小于 16 MiB**（见 `tests/test_workbench.py::MemoryTests`）。
- 压实作业**不再各存一份完整文件**。挂载段会以**硬链接**钉选进不可变的
  内容寻址片段库（`data/fragments/blobs`），与 `mounts/` 共享磁盘块；
  导出作业只持久化一份很小的**片段清单**（`data/fragments/jobs/*.json`）：
  - 未删减批与整段尾批 → 指向钉选源 blob 的 `range` 片段（**零额外块**，
    任意数量的导出共享同一份 31 MiB 尾批）；
  - 重封批 → 按 SHA-256 去重的小 blob（仅压实上界之前的前缀会产生新字节）。
  - 对 32 MiB / 32 批、尾批约 31 MiB 的段连做三份不同压实，服务端额外占盘
    稳态与峰值（含临时文件）均 **小于 4 MiB**，由
    `FragmentExportTests` 实测守护。
- 作业在后台线程生成：**第三份导出写入期间，前两份仍可随时 Range 续传**，
    互不阻塞。下载按片段清单即时拼装逻辑文件，HTTP Range 跨过重封 gzip 批
    与原样尾批的接缝时，返回字节与完整下载的对应区间**逐字节一致**。
- 所有写入（blob、清单、作业元数据）都走“临时文件 + 原子 rename + fsync”。
    强停服务后重启：已发布（DONE）的作业凭原链接继续下载；只写了一半、
    清单未发布的作业恢复为 `INTERRUPTED`，**不可下载**，临时文件在启动时
    清掉；多次重启结论不变（见 `HardKillRestartTests`，含真实 SIGKILL）。
- **卸载分区**只删除挂载目录项；仍被作业清单引用的钉选 blob 保留，因此
    已 DONE 的作业卸载后仍能用原链接续传。
- 下载支持 HTTP Range（断点续传），按 1 MiB 分块流式传输。

## 快速开始（Docker Compose）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8080
```

数据（样本、上传、挂载、导出作业）持久化在命名卷 `workbench-data`。
运行时只依赖 Python 3.11 标准库，无需联网安装第三方包。
可选安装 `requirements-accelerated.txt` 中的 `google-crc32c` 以加速 CRC。

## 本地运行（无 Docker）

```bash
pip install -r requirements.txt            # 实际为空依赖
PYTHONPATH=. python -m app.server \
  --host 0.0.0.0 --port 8080 \
  --data-dir ./data --sample-dir ./data/samples
```

## 命令行

```bash
# 生成全部样本
PYTHONPATH=. python -m app.samples_cli --output-dir ./data/samples

# 检查一个段（打印致命错误、批次状态、已提交键值）
PYTHONPATH=. python -m app.cli inspect path/to/segment.log

# 按最早待读位移 16 安全压实
PYTHONPATH=. python -m app.cli compact segment.log compacted.log \
  --unread-offset 16
```

## HTTP API 摘要

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/health` | 存活探针 |
| GET | `/api/samples` | 样本清单 |
| POST | `/api/samples/{name}/mount` | 挂载样本分区 |
| POST | `/api/uploads` | 上传 `.log`（multipart 或原始字节）并挂载 |
| GET | `/api/mounts` / `/api/mounts/{id}` | 挂载列表 / 详情 |
| GET | `/api/mounts/{id}/batches` | 批次视图（含状态与告警） |
| GET | `/api/mounts/{id}/kv` | 已提交键值视图 |
| GET | `/api/mounts/{id}/transactions` | 事务视图 |
| GET | `/api/mounts/{id}/plan?group=default` | 压实计划预览 |
| PUT | `/api/mounts/{id}/groups/{group}` | 设置待读位移 `{"offset":N}` |
| POST | `/api/mounts/{id}/compact` | 创建压实导出作业 |
| GET | `/api/jobs` / `/api/jobs/{id}` | 作业列表 / 详情 |
| GET | `/api/jobs/{id}/download` | 下载压实 `.log`（支持 Range） |
| DELETE | `/api/mounts/{id}` | 卸载分区（不影响进行中的下载） |

## 代码结构

```
app/
  crc32c.py      纯 Python CRC32C（可选 google-crc32c 加速）
  codec.py       magic v2 批/记录编解码、零拷贝 Batch、gzip
  segment.py     防御式段解析、校验、事务分析
  compaction.py  压实上界、动作规划、流式导出（整文件 / 片段清单）
  fragments.py   内容寻址片段库、硬链接钉选、清单流式 Range 读取
  samples.py     合法与损坏样本生成器
  store.py       挂载/消费组/作业注册表、后台作业、崩溃恢复
  server.py      标准库 HTTP API + 静态网页
  cli.py         命令行 inspect / compact
  web/index.html 单页工作台界面
tests/           unittest 端到端测试（含 SIGKILL 强停恢复）
scripts/         容器入口
```

## 测试

```bash
python3 -I -m unittest discover -s tests -v
```

覆盖：varint/CRC 向量、编解码往返、全部损坏样本原因、事务可见性与低 epoch
告警、压实上界/删除/去重/空事务/逐字复制、重导入一致性、HTTP 上传与 Range
下载、卸载不中断下载、32 MiB 内存增幅上限，以及片段化导出的额外占盘 < 4 MiB、
跨片段 Range 逐字节一致、后台并发续传、SIGKILL 强停后多次重启恢复。
