"""
PaxosKV 数据类型定义
对应 Go 版本中的 protobuf 数据结构
"""
from dataclasses import dataclass, field
from typing import Optional, Dict, Any


@dataclass
class BallotNum:
    """选票编号，由单调递增数字和全局唯一 ProposerId 组成"""
    n: int = 0
    proposer_id: int = 0

    def ge(self, other: "BallotNum") -> bool:
        """比较两个选票编号，返回 self >= other"""
        if self.n > other.n:
            return True
        if self.n < other.n:
            return False
        return self.proposer_id >= other.proposer_id

    def to_dict(self) -> Dict[str, Any]:
        return {"n": self.n, "proposer_id": self.proposer_id}

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "BallotNum":
        return cls(n=d.get("n", 0), proposer_id=d.get("proposer_id", 0))


@dataclass
class Value:
    """键值对的值部分，在这个演示中只是一个 int64"""
    vi64: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return {"vi64": self.vi64}

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "Value":
        return cls(vi64=d.get("vi64", 0))


@dataclass
class PaxosInstanceId:
    """
    Paxos 实例 ID，指定运行在哪个 paxos 实例上。
    一个 paxos 实例用于确定一条记录的特定版本。
    """
    key: str = ""
    ver: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return {"key": self.key, "ver": self.ver}

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "PaxosInstanceId":
        return cls(key=d.get("key", ""), ver=d.get("ver", 0))


@dataclass
class Acceptor:
    """
    Acceptor 的状态，也用作 Prepare/Accept 的回复。
    
    Attributes:
        last_bal: 实例知道的最后一个选票编号
        val: Acceptor 投票的值
        vbal: Acceptor 投票时的选票编号
    """
    last_bal: BallotNum = field(default_factory=BallotNum)
    val: Optional[Value] = None
    vbal: BallotNum = field(default_factory=BallotNum)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "last_bal": self.last_bal.to_dict(),
            "val": self.val.to_dict() if self.val else None,
            "vbal": self.vbal.to_dict(),
        }

    @classmethod
    def from_dict(cls, d) -> "Acceptor":
        val = d.get("val")
        return cls(
            last_bal=BallotNum.from_dict(d.get("last_bal", {})),
            val=Value.from_dict(val) if val else None,
            vbal=BallotNum.from_dict(d.get("vbal", {})),
        )


@dataclass
class Proposer:
    """
    Proposer 的状态，也用作 Prepare/Accept 的请求。
    
    Attributes:
        id: 运行在哪个 paxos 实例上
        bal: Proposer 的选票编号
        val: Proposer 选择的值
    """
    id: PaxosInstanceId = field(default_factory=PaxosInstanceId)
    bal: BallotNum = field(default_factory=BallotNum)
    val: Optional[Value] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id.to_dict(),
            "bal": self.bal.to_dict(),
            "val": self.val.to_dict() if self.val else None,
        }

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "Proposer":
        val = d.get("val")
        return cls(
            id=PaxosInstanceId.from_dict(d.get("id", {})),
            bal=BallotNum.from_dict(d.get("bal", {})),
            val=Value.from_dict(val) if val else None,
        )
