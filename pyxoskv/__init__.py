"""
pyxos: Python 实现的 Paxos KV Storage

参考：
- https://github.com/openacid/paxoskv
- https://blog.openacid.com/algo/paxoskv/

这是一个基于 Paxos 的 KV 存储系统的简单实现，使用 Python 自带的 xmlrpc。
"""

from .types import BallotNum, Value, PaxosInstanceId, Acceptor, Proposer
from .acceptor import KVServer, AcceptorServer, serve_acceptors
from .proposer import ProposerClient, NotEnoughQuorum

__all__ = [
    # 数据类型
    "BallotNum",
    "Value", 
    "PaxosInstanceId",
    "Acceptor",
    "Proposer",
    # 服务端
    "KVServer",
    "AcceptorServer",
    "serve_acceptors",
    # 客户端
    "ProposerClient",
    "NotEnoughQuorum",
]

__version__ = "0.1.0"
