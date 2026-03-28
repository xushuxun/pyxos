# pyxos: Python 实现的 Paxos KV Storage

使用 Python 自带的 `xmlrpc` 实现的 Paxos 共识算法 KV 存储。

参考：
- Go 版本: https://github.com/openacid/paxoskv
- 教程: https://blog.openacid.com/algo/paxoskv/

## 特点

- **纯 Python 实现**：使用 Python 标准库 `xmlrpc`，无需外部依赖
- **核心约 200 行代码**：最简洁的形式展示 Paxos 如何运行
- **完整实现**：包含 Phase 1、Phase 2 和完整的 RunPaxos
- **支持读写**：通过 Paxos 实现安全的读写操作

## 快速开始

```bash
# 运行示例
python main.py

# 运行测试
python -m unittest test_paxoskv -v
```

## 使用方法

### 基本读写

```python
from pyxoskv import (
    BallotNum, Value, PaxosInstanceId, Proposer,
    serve_acceptors, ProposerClient
)

# 启动 3 个 Acceptor 服务器
acceptor_ids = [0, 1, 2]
servers = serve_acceptors(acceptor_ids)

# 设置 foo_0 = 5
proposer = Proposer(
    id=PaxosInstanceId(key="foo", ver=0),
    bal=BallotNum(n=0, proposer_id=2),
)
client = ProposerClient(proposer)
v = client.run_paxos(acceptor_ids, Value(vi64=5))
print(f"written: {v.vi64}")  # written: 5

# 获取 foo_0（读取操作）
proposer = Proposer(
    id=PaxosInstanceId(key="foo", ver=0),
    bal=BallotNum(n=0, proposer_id=2),
)
client = ProposerClient(proposer)
v = client.run_paxos(acceptor_ids, None)  # val=None 表示读取
print(f"read: {v.vi64}")  # read: 5

# 停止服务器
for s in servers:
    s.stop()
```

## 数据链路详解

### 1. 存储层数据结构

```
KVServer._storage: Dict[str, Versions]     # key -> 所有版本
    └── Versions: Dict[int, Version]        # ver -> 版本数据
            └── Version: Acceptor + Lock    # Paxos 状态 + 并发锁
                    └── Acceptor:
                            ├── last_bal: BallotNum  # 最后知道的选票号
                            ├── val: Value           # 已投票的值
                            └── vbal: BallotNum      # 投票时的选票号
```

数据定位路径：`(key, ver) → Versions → Version → Acceptor`

### 2. 写入操作数据流

```
┌─────────────┐     Phase 1 (Prepare)      ┌──────────────┐
│  Proposer   │ ───────────────────────────> │  Acceptor 0  │
│             │                              │  Acceptor 1  │
│ - id        │ ───────────────────────────> │  Acceptor 2  │
│ - bal       │                              └──────────────┘
│ - val=None  │                                    │
└─────────────┘                                    │
      │                                            │
      │ <──────────────────────────────────────────┘
      │              Promise (Acceptor 状态)
      │              - last_bal
      │              - val (已投票值)
      │              - vbal
      ▼
┌─────────────┐     Phase 2 (Accept)       ┌──────────────┐
│  Proposer   │ ───────────────────────────> │  Acceptor 0  │
│             │    - id                      │  Acceptor 1  │
│ - id        │    - bal                     │  Acceptor 2  │
│ - bal       │    - val (要写入的值)        └──────────────┘
│ - val       │                                    │
└─────────────┘                                    │
      │                                            │
      │ <──────────────────────────────────────────┘
      │              Accepted (last_bal)
      ▼
   返回确定的值
```

#### Phase 1 数据变换

| 步骤 | 数据方向 | 数据内容 |
|-----|---------|---------|
| 发送 | Proposer → Acceptor | `Proposer {id, bal, val=None}` |
| Acceptor 处理 | 内部 | 如果 `bal >= last_bal`，更新 `last_bal = bal` |
| 返回 | Acceptor → Proposer | `Acceptor {last_bal, val, vbal}` |
| Proposer 处理 | 内部 | 收集回复，找最大 `vbal` 对应的 `val` |

#### Phase 2 数据变换

| 步骤 | 数据方向 | 数据内容 |
|-----|---------|---------|
| 发送 | Proposer → Acceptor | `Proposer {id, bal, val}` |
| Acceptor 处理 | 内部 | 如果 `bal >= last_bal`，接受值：`val=val`, `vbal=bal`, `last_bal=bal` |
| 返回 | Acceptor → Proposer | `Acceptor {last_bal}` |
| Proposer 处理 | 内部 | 统计成功数，达到 quorum 则成功 |

### 3. 读取操作数据流

读取是特殊的 Paxos 运行（`val=None`）：

```
Proposer 发送 Prepare → 收集 Acceptor 回复
         │
         ▼
   检查是否有 voted value
         │
    ┌────┴────┐
    │         │
  有值      无值
    │         │
    ▼         ▼
执行 Phase 2  返回 None
传播该值
```

### 4. 数据序列化链路

Python 对象 ↔ Dictionary ↔ XML-RPC ↔ Dictionary ↔ Python 对象

```
Proposer/Acceptor
      │
      ▼
   to_dict()          # 对象转字典
      │
      ▼
   {dict} ───────────> xmlrpc.client ───> XML over HTTP
      │                                     │
      ▼                                     ▼
   from_dict()        <──────────────────────
      │
      ▼
Proposer/Acceptor
```

### 5. Acceptor 状态机

```
初始状态:
  last_bal = (0, 0), val = None, vbal = (0, 0)

Prepare(bal):
  IF bal >= last_bal:
    last_bal = bal
  RETURN (last_bal, val, vbal)

Accept(bal, val):
  IF bal >= last_bal:
    last_bal = bal
    val = val
    vbal = bal
  RETURN last_bal
```

### 6. 冲突处理数据流

```
场景: Proposer X (bal=1) 和 Y (bal=2) 竞争

1. X Phase1 → 获得 Promise (last_bal=1)
2. Y Phase1 → 获得 Promise (last_bal=2, 覆盖 X)
3. X Phase2 → 发现 last_bal=2 > bal=1, 失败
4. Y Phase2 → last_bal=2 == bal=2, 成功写入 val=200
5. X 重试 (bal=3) → Phase1 看到 voted val=200
6. X Phase2 → 传播 val=200（而不是自己的值）

最终: 所有 Acceptor 都同意 val=200
```

### 7. Quorum 机制

```
假设 N 个 Acceptor, quorum = N/2 + 1

Phase 1: 需要 quorum 个 Promise
Phase 2: 需要 quorum 个 Accepted

关键性质: 任意两个 quorum 必有交集
         → 确保不会有两个不同值同时被选定

示例 (N=3, quorum=2):
  {A, B} 和 {B, C} 必有交集 B
  {A, B} 和 {A, C} 必有交集 A
  {A, C} 和 {B, C} 必有交集 C
```

## 数据结构

| 类 | 字段 | 说明 |
|---|------|------|
| `BallotNum` | `n`, `proposer_id` | 选票编号，比较时先比 n，再比 proposer_id |
| `Value` | `vi64` | 键值对的值 |
| `PaxosInstanceId` | `key`, `ver` | 标识一个 Paxos 实例 |
| `Acceptor` | `last_bal`, `val`, `vbal` | Acceptor 状态 |
| `Proposer` | `id`, `bal`, `val` | Proposer 状态 |

## 核心方法

### Acceptor
- `prepare(proposer_dict)` - 处理 Prepare 请求
- `accept(proposer_dict)` - 处理 Accept 请求

### Proposer
- `phase1(acceptor_ids, quorum)` - 发送 Prepare，收集 Promise
- `phase2(acceptor_ids, quorum)` - 发送 Accept，收集 Accepted
- `run_paxos(acceptor_ids, val)` - 完整 Paxos 流程（循环直到成功）

## 目录结构

```
pyxoskv/
├── __init__.py    - 包入口
├── types.py       - 数据类型定义
├── acceptor.py    - Acceptor 服务端实现
└── proposer.py    - Proposer 客户端实现

main.py            - 基本使用示例
example.py         - 完整示例（含冲突场景）
test_paxoskv.py    - 单元测试
```

## Paxos 算法简介

Paxos 算法解决分布式系统中的一致性问题（共识问题）：

1. **Phase 1 (Prepare)**：Proposer 向 Acceptor 发送 Prepare 请求，获取 Promise
2. **Phase 2 (Accept)**：Proposer 向 Acceptor 发送 Accept 请求，请求接受值

**关键特性**：
- 安全：只有一个值能被选定
- 活性：如果大多数 Acceptor 可用，最终能选定一个值
- 容错：能容忍少数节点故障（f 个故障需要 2f+1 个节点）

## 与 Go 版本对比

| 特性 | Go 版本 | Python 版本 |
|-----|---------|------------|
| RPC | gRPC | xmlrpc |
| 序列化 | protobuf | dict/json |
| 并发 | goroutine | threading |
| 代码量 | ~200 行 | ~250 行 |

## 许可证

MIT
