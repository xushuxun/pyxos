#!/usr/bin/env python3
"""
PaxosKV 使用示例
演示如何使用 pyxos 进行基本的 set/get 操作
"""
import time
import logging

from pyxoskv import (
    BallotNum,
    Value,
    PaxosInstanceId,
    Proposer,
    serve_acceptors,
    ProposerClient,
)

# 配置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(message)s')


def example_set_and_get():
    """示例：设置和获取键值"""
    
    acceptor_ids = [0, 1, 2]
    
    # 启动 Acceptor 服务器
    servers = serve_acceptors(acceptor_ids)
    
    try:
        # 等待服务器启动
        time.sleep(0.5)
        
        # 设置 foo_0 = 5
        print("\n=== 设置 foo_0 = 5 ===")
        proposer = Proposer(
            id=PaxosInstanceId(key="foo", ver=0),
            bal=BallotNum(n=0, proposer_id=2),
        )
        client = ProposerClient(proposer)
        v = client.run_paxos(acceptor_ids, Value(vi64=5))
        print(f"written: {v.vi64 if v else None};")
        
        # 获取 foo_0
        print("\n=== 获取 foo_0 ===")
        proposer = Proposer(
            id=PaxosInstanceId(key="foo", ver=0),
            bal=BallotNum(n=0, proposer_id=2),
        )
        client = ProposerClient(proposer)
        v = client.run_paxos(acceptor_ids, None)
        print(f"read:    {v.vi64 if v else None};")
        
        # 设置 foo_1 = 6
        print("\n=== 设置 foo_1 = 6 ===")
        proposer = Proposer(
            id=PaxosInstanceId(key="foo", ver=1),
            bal=BallotNum(n=0, proposer_id=2),
        )
        client = ProposerClient(proposer)
        v = client.run_paxos(acceptor_ids, Value(vi64=6))
        print(f"written: {v.vi64 if v else None};")
        
        # 获取 foo_1
        print("\n=== 获取 foo_1 ===")
        proposer = Proposer(
            id=PaxosInstanceId(key="foo", ver=1),
            bal=BallotNum(n=0, proposer_id=2),
        )
        client = ProposerClient(proposer)
        v = client.run_paxos(acceptor_ids, None)
        print(f"read:    {v.vi64 if v else None};")
        
        print("\n=== 期望输出 ===")
        print("written: 5;")
        print("read:    5;")
        print("written: 6;")
        print("read:    6;")
        
    finally:
        # 停止服务器
        for s in servers:
            s.stop()


def example_two_proposers():
    """示例：两个 Proposer 竞争（冲突场景）"""
    
    acceptor_ids = [0, 1, 2]
    quorum = 2
    
    # 启动 Acceptor 服务器
    servers = serve_acceptors(acceptor_ids)
    
    try:
        time.sleep(0.5)
        
        print("\n=== 测试场景：两个 Proposer 竞争 ===")
        
        # Proposer X 在 Acceptor 0, 1 上 prepare，使用 ballot (1, 10)
        print("\n--- Proposer X 执行 Phase 1 ---")
        px = Proposer(
            id=PaxosInstanceId(key="i", ver=0),
            bal=BallotNum(n=1, proposer_id=10),
        )
        client_x = ProposerClient(px)
        max_voted_val, higher_bal, err = client_x.phase1([0, 1], quorum)
        assert err is None, "应该形成 quorum"
        assert higher_bal is None, "不应该看到其他 proposer"
        assert max_voted_val is None, "不应该有投票值"
        print("Proposer X Phase 1 成功")
        
        # Proposer Y 在 Acceptor 1, 2 上 prepare，使用更高的 ballot (2, 11)
        print("\n--- Proposer Y 执行 Phase 1（更高 ballot） ---")
        py = Proposer(
            id=PaxosInstanceId(key="i", ver=0),
            bal=BallotNum(n=2, proposer_id=11),
        )
        client_y = ProposerClient(py)
        max_voted_val, higher_bal, err = client_y.phase1([1, 2], quorum)
        assert err is None, "应该形成 quorum"
        assert higher_bal is None, "不应该看到其他 proposer"
        assert max_voted_val is None, "不应该有投票值"
        print("Proposer Y Phase 1 成功")
        
        # Proposer X 不知道 Y，执行 Phase 2，应该失败
        print("\n--- Proposer X 执行 Phase 2（应该失败） ---")
        client_x.proposer.val = Value(vi64=100)
        higher_bal, err = client_x.phase2([0, 1], quorum)
        assert err is not None, "Proposer X 应该失败"
        assert higher_bal is not None, "应该看到更高 ballot"
        assert higher_bal.n == 2 and higher_bal.proposer_id == 11, "X 应该看到 Y 的 ballot"
        print(f"Proposer X Phase 2 失败，看到更高 ballot: {higher_bal}")
        
        # Proposer Y 有更高 ballot，Phase 2 应该成功
        print("\n--- Proposer Y 执行 Phase 2（应该成功） ---")
        client_y.proposer.val = Value(vi64=200)
        higher_bal, err = client_y.phase2([1, 2], quorum)
        assert err is None, "Proposer Y 应该成功"
        assert higher_bal is None, "Y 不应该看到更高 ballot"
        print("Proposer Y Phase 2 成功，写入值: 200")
        
        # Proposer X 重试，使用更高 ballot (3, 10)，应该看到 Y 的值
        print("\n--- Proposer X 重试 Phase 1 ---")
        client_x.proposer.val = None
        client_x.proposer.bal = BallotNum(n=3, proposer_id=10)
        max_voted_val, higher_bal, err = client_x.phase1([0, 1], quorum)
        assert err is None, "应该形成 quorum"
        assert higher_bal is None, "X 不应该看到其他 ballot"
        assert max_voted_val is not None and max_voted_val.vi64 == 200, "X 应该看到 Y 的值"
        print(f"Proposer X 重试 Phase 1 成功，看到投票值: {max_voted_val.vi64}")
        
        # Proposer X 提出看到的值，完成 Phase 2
        print("\n--- Proposer X 执行 Phase 2（提出看到的值） ---")
        client_x.proposer.val = max_voted_val
        higher_bal, err = client_x.phase2([0, 1], quorum)
        assert err is None, "Proposer X 应该成功"
        assert higher_bal is None, "X 应该成功"
        print("Proposer X Phase 2 成功（但没有提出自己想要的值）")
        
        # 最终读取值
        print("\n--- 最终读取值 ---")
        proposer = Proposer(
            id=PaxosInstanceId(key="i", ver=0),
            bal=BallotNum(n=0, proposer_id=99),
        )
        client = ProposerClient(proposer)
        v = client.run_paxos(acceptor_ids, None)
        print(f"最终值: {v.vi64 if v else None}（应该是 200）")
        
    finally:
        for s in servers:
            s.stop()


if __name__ == "__main__":
    print("=" * 50)
    print("PaxosKV Python 实现示例")
    print("=" * 50)
    
    example_set_and_get()
    example_two_proposers()
    
    print("\n" + "=" * 50)
    print("所有示例完成！")
    print("=" * 50)
