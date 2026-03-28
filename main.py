#!/usr/bin/env python3
"""
pyxos: Python 实现的 Paxos KV Storage

参考：
- https://github.com/openacid/paxoskv
- https://blog.openacid.com/algo/paxoskv/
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


def main():
    """主函数：演示基本的 set/get 操作"""
    
    acceptor_ids = [0, 1, 2]
    
    # 启动 Acceptor 服务器
    print("启动 Acceptor 服务器...")
    servers = serve_acceptors(acceptor_ids)
    
    try:
        # 等待服务器启动
        time.sleep(0.5)
        
        # 设置 foo_0 = 5
        print("\n设置 foo_0 = 5")
        proposer = Proposer(
            id=PaxosInstanceId(key="foo", ver=0),
            bal=BallotNum(n=0, proposer_id=2),
        )
        client = ProposerClient(proposer)
        v = client.run_paxos(acceptor_ids, Value(vi64=5))
        print(f"written: {v.vi64 if v else None}")
        
        # 获取 foo_0
        print("\n获取 foo_0")
        proposer = Proposer(
            id=PaxosInstanceId(key="foo", ver=0),
            bal=BallotNum(n=0, proposer_id=2),
        )
        client = ProposerClient(proposer)
        v = client.run_paxos(acceptor_ids, None)
        print(f"read:    {v.vi64 if v else None}")
        
        # 设置 foo_1 = 6
        print("\n设置 foo_1 = 6")
        proposer = Proposer(
            id=PaxosInstanceId(key="foo", ver=1),
            bal=BallotNum(n=0, proposer_id=2),
        )
        client = ProposerClient(proposer)
        v = client.run_paxos(acceptor_ids, Value(vi64=6))
        print(f"written: {v.vi64 if v else None}")
        
        # 获取 foo_1
        print("\n获取 foo_1")
        proposer = Proposer(
            id=PaxosInstanceId(key="foo", ver=1),
            bal=BallotNum(n=0, proposer_id=2),
        )
        client = ProposerClient(proposer)
        v = client.run_paxos(acceptor_ids, None)
        print(f"read:    {v.vi64 if v else None}")
        
    finally:
        # 停止服务器
        print("\n停止 Acceptor 服务器...")
        for s in servers:
            s.stop()
        print("完成！")


if __name__ == "__main__":
    main()
