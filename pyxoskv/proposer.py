"""
Paxos Proposer 客户端实现
使用 Python 自带的 xmlrpc.client
"""
import logging
from typing import List, Optional, Tuple
from xmlrpc.client import ServerProxy

from .types import BallotNum, Value, Acceptor, Proposer
from .acceptor import AcceptorServer

logger = logging.getLogger(__name__)


class NotEnoughQuorum(Exception):
    """没有足够的 quorum"""
    pass


class ProposerClient:
    """Paxos Proposer 客户端"""

    def __init__(self, proposer: Proposer):
        self.proposer = proposer

    def _rpc_to_all(self, acceptor_ids: List[int], action: str) -> List[Acceptor]:
        """
        向所有指定的 Acceptors 发送 Prepare 或 Accept RPC
        
        Args:
            acceptor_ids: Acceptor ID 列表
            action: "prepare" 或 "accept"
            
        Returns:
            Acceptor 回复列表
        """
        replies = []
        proposer_dict = self.proposer.to_dict()

        for aid in acceptor_ids:
            address = f"http://127.0.0.1:{AcceptorServer.BASE_PORT + aid}"
            try:
                with ServerProxy(address, allow_none=True) as proxy:
                    if action == "prepare":
                        reply_dict = proxy.prepare(proposer_dict)
                    else:  # accept
                        reply_dict = proxy.accept(proposer_dict)

                    reply = Acceptor.from_dict(reply_dict)
                    logger.info(f"Proposer: recv {action} reply from: Acceptor-{aid}: {reply}")
                    replies.append(reply)
            except Exception as e:
                logger.warning(f"Proposer: {action} failure from Acceptor-{aid}: {e}")

        return replies

    def phase1(self, acceptor_ids: List[int], quorum: int) -> Tuple[Optional[Value], Optional[BallotNum], Optional[Exception]]:
        """
        运行 Paxos Phase 1
        
        Args:
            acceptor_ids: Acceptor ID 列表
            quorum: 法定多数
            
        Returns:
            (max_voted_val, higher_bal, error)
            - max_voted_val: 最高投票值（如果有）
            - higher_bal: 看到的更高选票编号（如果失败）
            - error: 错误（如果没有达到 quorum）
        """
        replies = self._rpc_to_all(acceptor_ids, "prepare")

        ok = 0
        higher_bal = BallotNum(n=self.proposer.bal.n, proposer_id=self.proposer.bal.proposer_id)
        max_voted = Acceptor(vbal=BallotNum())

        for r in replies:
            logger.info(f"Proposer: handling Prepare reply: {r}")
            if not self.proposer.bal.ge(r.last_bal):
                if r.last_bal.ge(higher_bal):
                    higher_bal = BallotNum(n=r.last_bal.n, proposer_id=r.last_bal.proposer_id)
                continue

            # 找到投票值中最高的 vbal
            if r.vbal.ge(max_voted.vbal):
                max_voted = r

            ok += 1
            if ok == quorum:
                return max_voted.val, None, None

        return None, higher_bal, NotEnoughQuorum()

    def phase2(self, acceptor_ids: List[int], quorum: int) -> Tuple[Optional[BallotNum], Optional[Exception]]:
        """
        运行 Paxos Phase 2
        
        Args:
            acceptor_ids: Acceptor ID 列表
            quorum: 法定多数
            
        Returns:
            (higher_bal, error)
            - higher_bal: 看到的更高选票编号（如果失败）
            - error: 错误（如果没有达到 quorum）
        """
        replies = self._rpc_to_all(acceptor_ids, "accept")

        ok = 0
        higher_bal = BallotNum(n=self.proposer.bal.n, proposer_id=self.proposer.bal.proposer_id)

        for r in replies:
            logger.info(f"Proposer: handling Accept reply: {r}")
            if not self.proposer.bal.ge(r.last_bal):
                if r.last_bal.ge(higher_bal):
                    higher_bal = BallotNum(n=r.last_bal.n, proposer_id=r.last_bal.proposer_id)
                continue
            ok += 1
            if ok == quorum:
                return None, None

        return higher_bal, NotEnoughQuorum()

    def run_paxos(self, acceptor_ids: List[int], val: Optional[Value]) -> Optional[Value]:
        """
        执行完整的 Paxos 协议（Phase 1 + Phase 2）来确定一个值
        
        Args:
            acceptor_ids: Acceptor ID 列表
            val: 调用者想要提议的值，如果为 None 则作为读取操作
            
        Returns:
            确定的值（可能是 voted value，不一定是提议的值）
        """
        quorum = len(acceptor_ids) // 2 + 1

        while True:
            self.proposer.val = None

            max_voted_val, higher_bal, err = self.phase1(acceptor_ids, quorum)
            if err:
                logger.info(f"Proposer: fail to run phase-1: highest ballot: {higher_bal}, increment ballot and retry")
                assert higher_bal is not None, "应该看到更高 ballot"
                self.proposer.bal.n = higher_bal.n + 1
                continue

            if max_voted_val is None:
                logger.info(f"Proposer: no voted value seen, propose my value: {val}")
            else:
                val = max_voted_val

            if val is None:
                logger.info("Proposer: no value to propose in phase-2, quit")
                return None

            self.proposer.val = val
            logger.info(f"Proposer: proposer chose value to propose: {self.proposer.val}")

            higher_bal, err = self.phase2(acceptor_ids, quorum)
            if err:
                logger.info(f"Proposer: fail to run phase-2: highest ballot: {higher_bal}, increment ballot and retry")
                assert higher_bal is not None, "应该看到更高 ballot"
                self.proposer.bal.n = higher_bal.n + 1
                continue

            logger.info(f"Proposer: value is voted by a quorum and has been safe: {self.proposer.val}")
            return self.proposer.val
